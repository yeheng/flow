#!/usr/bin/env bash
# 把部署仓库应用到 kubectl 当前指向的集群。在部署仓库里运行：
#   channels/stable/rollout.sh --check     只检查，不连集群（合并前跑，要有 docker）
#   channels/stable/rollout.sh             先 canary，再其余工作区，最后网关
#   channels/stable/rollout.sh team-a …    只处理点名的工作区
# 可以重复运行，不删除任何东西。原来好好的工作区这次起不来，就停下，不动后面的。
set -euo pipefail
SELF=$(cd "$(dirname "$0")" && pwd)/rollout.sh
cd "$(dirname "$SELF")/../.."
TIMEOUT=${FLOW_ROLLOUT_TIMEOUT:-5m}

# 应用一个目录，等里面的 StatefulSet 就绪。返回 1：本来就没就绪，现在还是没有。
# 返回 255：这次弄坏的，xargs 见到它就不再开始新的。
apply() { # 命名空间 StatefulSet 目录
  local before out token
  before=$(kubectl -n "$1" get statefulset "$2" -o 'jsonpath={.status.readyReplicas}' 2>/dev/null) || before=
  out=$(kubectl kustomize "$3" | kubectl apply -f - 2>&1) || { echo "$out"; return 255; }
  if [ "$2" = flow ]; then
    # 管理令牌在集群里生成，不经过仓库，也不出现在流水线里。已经有了就不动。
    token=$(openssl rand -hex 32) || return 255
    printf %s "$token" | kubectl -n "$1" create secret generic flow-token --from-file=token=/dev/stdin 2>&1 |
      grep -v -e ' already exists$' -e ' created$' || true
    # 只改了成员时 Pod 不重启。碰一下它，kubelet 就马上更新挂进去的文件，否则最慢约 90 秒。
    case $out in
      *"configmap/flow-config configured"*)
        kubectl -n "$1" annotate pod flow-0 "flow/config-at=$(date +%s)" --overwrite >/dev/null 2>&1 || true ;;
    esac
  fi
  kubectl -n "$1" rollout status "statefulset/$2" --timeout="$TIMEOUT" >/dev/null 2>&1 && return 0
  kubectl -n "$1" get pod "$2-0" -o 'jsonpath={range .status.containerStatuses[*]}{.state}{"\n"}{end}{range .status.conditions[?(@.message)]}{.message}{"\n"}{end}' 2>&1 || true
  if [ "$before" = 1 ]; then return 255; else return 1; fi
}

workspace() { # 名称
  local dir
  apply "flow-ws-$1" flow "workspaces/$1" || return
  for dir in "workspaces/$1"/runner-*/; do
    [ ! -d "$dir" ] || apply "flow-ws-$1" "$(basename "$dir")" "$dir" || return
  done
}

# 复制目录后忘了改名，会把这份配置和成员名单应用到别人的工作区，所以先对一遍名字。
check_names() {
  local name dir found bad=0
  for name in "$@"; do
    if ! [[ $name =~ ^[a-z0-9]([a-z0-9-]{0,53}[a-z0-9])?$ ]]; then
      echo "${name}：名称只能用小写字母、数字和连字符，最长 55 个字符"; bad=1; continue
    fi
    if [ ! -d "workspaces/$name" ]; then echo "没有 workspaces/$name"; bad=1; continue; fi
    for dir in "workspaces/$name" "workspaces/$name"/runner-*/; do
      [ -d "$dir" ] || continue
      found=$(kubectl kustomize "$dir" | awk '
        /^kind:/ { kind = $2 }
        /^[^ ]/ { meta = ($1 == "metadata:") }
        meta && (/^  namespace:/ || kind == "Namespace" && /^  name:/) { print $2 }' | sort -u | xargs)
      if [ "$found" != "flow-ws-$name" ]; then
        echo "${dir}：应该全部在命名空间 flow-ws-$name 里，实际是「${found:-没写 namespace}」"; bad=1
      fi
    done
  done
  return "$bad"
}

# 写坏的 flow.toml 不影响正在运行的进程，要到下次重启才起不来。用将要部署的那个镜像先查。
check_configs() {
  local image
  [ $# -gt 0 ] || return 0
  image=$(kubectl kustomize "workspaces/$1" | awk '$1 == "image:" { image = $2 } END { print image }')
  # shellcheck disable=SC2016  # 在容器里展开
  docker run --rm --network none -v "$PWD/workspaces:/workspaces:ro" "$image" sh -c '
    bad=0; for name; do flow-journal-server --check --config "/workspaces/$name/flow.toml" || bad=1; done; exit $bad' sh "$@"
}

# 同时处理 10 个。每个工作区的结果记在 $REPORT 里，最后汇总。
rollout() {
  [ $# -eq 0 ] || printf '%s\n' "$@" | xargs -P 10 -n 1 "$SELF" --one || true
}

if [ "${1-}" = --one ]; then
  code=0; began=$SECONDS
  out=$(workspace "$2") || code=$?
  case $code in
    0) echo "$2：就绪，$((SECONDS - began)) 秒" ;;
    1) echo "$2" >> "$REPORT/down"; printf '%s：没有就绪，部署前就是这样\n%s\n' "$2" "$out" ;;
    *) echo "$2" >> "$REPORT/broken"; printf '%s：部署失败\n%s\n' "$2" "$out" ;;
  esac
  exit "$code"
fi

check=
if [ "${1-}" = --check ]; then check=1; shift; fi
if [ $# -gt 0 ]; then only=1; names=$*; else only=; names=$(cd workspaces && echo */ | tr -d /); fi
canary=; stable=
for name in $names; do
  if grep -qs 'channels/canary/workspace' "workspaces/$name/kustomization.yaml"; then canary="$canary $name"; else stable="$stable $name"; fi
done
# 名称里没有空格，下面都靠空格分开。
# shellcheck disable=SC2086
check_names $names
if [ -n "$check" ]; then
  # shellcheck disable=SC2086
  check_configs $canary && check_configs $stable && echo "检查通过：$(echo $names | wc -w | xargs) 个工作区"
  exit
fi

echo "部署到 $(kubectl config current-context)"
REPORT=$(mktemp -d); export REPORT; trap 'rm -rf "$REPORT"' EXIT
# shellcheck disable=SC2086
rollout $canary
if [ -e "$REPORT/broken" ] || [ -e "$REPORT/down" ]; then
  echo "停在 canary：$(cat "$REPORT"/* | xargs)。其余工作区和网关都没动。"; exit 1
fi
# shellcheck disable=SC2086
rollout $stable
if [ -e "$REPORT/broken" ]; then
  echo "已停下：$(xargs < "$REPORT/broken") 这次没起来。还没轮到的工作区和网关都没动。"; exit 1
fi
if [ -z "$only" ]; then
  # 网关带着前端页面，最后升：新页面不会遇到旧服务。
  kubectl kustomize gateway | kubectl apply -f - > /dev/null
  kubectl -n flow-gateway rollout status deployment/gateway --timeout="$TIMEOUT"
  for name in $(kubectl get namespaces -l flow/workspace=true -o name | sed 's|^namespace/flow-ws-||'); do
    [ -d "workspaces/$name" ] || echo "集群里还有工作区 ${name}，仓库里已经没有。不会自动删除。"
  done
fi
if [ -e "$REPORT/down" ]; then
  echo "其余都部署完了，但 $(xargs < "$REPORT/down") 仍然没有就绪。"; exit 1
fi
