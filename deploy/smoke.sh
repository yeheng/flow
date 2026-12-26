#!/usr/bin/env bash
# 部署冒烟：用发布清单和部署仓库模板，在一次性的 kind 集群里真部署一遍，再走一遍日常操作。
#   deploy/smoke.sh <flow 镜像> <flow-gateway 镜像>
# 要有 docker、kubectl、openssl 和 kind 0.33 以上。只用自己的 kubeconfig，不碰已有的集群。
set -euo pipefail
FLOW=$1 GATEWAY=$2 CLUSTER=flow-smoke
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d); SITE=$WORK/site
export KUBECONFIG=$WORK/admin

finish() {
  code=$?; set +e   # 打印现场时出错也要接着清理
  if [ "$code" != 0 ]; then
    echo; echo "== 失败，现场如下"; tail -50 "$WORK/out" 2>/dev/null
    kubectl get pods -A -o wide; kubectl get events -A --sort-by=.lastTimestamp | tail -30
    kubectl logs -n flow-ws-team-a flow-0 --tail=30; kubectl logs -n flow-ws-team-a runner-a-0 --tail=30
  fi 2>&1
  kind delete cluster --name "$CLUSTER"
  rm -rf "$WORK"
  exit "$code"
}
trap finish EXIT

step() { printf '\n== %s（%s 秒）\n' "$*" "$SECONDS"; }
fail() { echo "失败：$*"; exit 1; }
edit() { local file=$1; shift; sed "$@" "$file" > "$file.new" && mv "$file.new" "$file"; }
# 命令必须成功，而且输出里要有给定的文字。
expect() {
  local text=$1; shift
  "$@" > "$WORK/out" 2>&1 || fail "$*"
  grep -q -- "$text" "$WORK/out" || fail "输出里没有「${text}」：$*"
}
# 返回失败让 eventually 能等到权限变更生效，单独调用时由 set -e 终止脚本。
refuse() {
  local why=$1; shift
  if "$@" > "$WORK/refused" 2>&1; then
    echo "本应被拒绝：$*" >&2
  elif grep -q -- "$why" "$WORK/refused"; then
    return 0
  else
    echo "失败原因里没有「${why}」：$*" >&2
  fi
  cat "$WORK/refused" >&2
  return 1
}
eventually() { for _ in $(seq 1 30); do if "$@" > "$WORK/out" 2>&1; then return; fi; sleep 0.5; done; fail "等不到：$*"; }
# 流水线怎么部署，这里就怎么部署：用没有删除权限的账号。
rollout() { KUBECONFIG=$WORK/deployer "$SITE/channels/stable/rollout.sh" "$@"; }
release() { for channel in stable canary; do rm -rf "$SITE/channels/$channel"; "$ROOT/deploy/bundle.sh" "$1" "$GATEWAY" "$SITE/channels/$channel"; done; }
token() { kubectl -n "flow-ws-$1" get secret flow-token -o 'jsonpath={.data.token}' | base64 -d; }
uid() { kubectl -n "flow-ws-$1" get pod flow-0 -o 'jsonpath={.metadata.uid}'; }
# 从集群外经 TLS 网关访问，和用户走同一条路。KEY 不给就用管理令牌。
outside() { # 工作区 镜像 命令…
  local host=$1.flow.test image=$2; shift 2
  docker run --rm -i --network kind --add-host "$host:$NODE" -v "$WORK/tls.crt:/ca.crt:ro" -e SSL_CERT_FILE=/ca.crt \
    -e "FLOW_RPC=wss://$host:$PORT/rpc" -e FLOW_JOURNAL_TOKEN --entrypoint "$1" "$image" "${@:2}"
}
cli() { local ws=$1; shift; FLOW_JOURNAL_TOKEN=${KEY-$(token "$ws")} outside "$ws" "$FLOW" flow-cli "$@"; }
page() { FLOW_JOURNAL_TOKEN='' outside "$1" "$GATEWAY" curl -sS --cacert /ca.crt "https://$1.flow.test:$PORT$2"; }
doubled() { expect '"n": 42' cli "$1" run start "$2" --input '{"n": 21}' --json --timeout 60; }
workflow() { # 名称 附加字段
  printf '{"name":"%s","definition":{"semantics":2,%s"nodes":[{"id":"s","type":"start"},{"id":"x","type":"script","params":{"code":"return {n: input.n * 2};"}},{"id":"e","type":"end"}],"edges":[{"from":"s","to":"x"},{"from":"x","to":"e"}]}}' "$1" "${2-}"
}

step "准备部署仓库，照手册新建第二个工作区，让它走 canary"
cp -R "$ROOT/deploy/site" "$SITE"
release "$FLOW"
edit "$SITE/common/kustomization.yaml" 's/encrypted-block/standard/'
mv "$SITE/workspaces/team-a/runner-a" "$WORK/runner-a"
cp -R "$SITE/workspaces/team-a" "$SITE/workspaces/team-b"
edit "$SITE/workspaces/team-b/kustomization.yaml" -e 's/team-a/team-b/g' -e 's|channels/stable|channels/canary|'
rollout --check

step "合并前的检查拦得住复制后忘了改名和写坏的配置"
cp -R "$SITE/workspaces/team-a" "$SITE/workspaces/team-c"
refuse 'flow-ws-team-c 里，实际是「flow-ws-team-a」' rollout --check
rm -r "$SITE/workspaces/team-c"
echo '[[api_keys]' > "$SITE/workspaces/team-b/flow.toml"
refuse '/workspaces/team-b/flow.toml' rollout --check
: > "$SITE/workspaces/team-b/flow.toml"

step "建集群"
kind create cluster --name "$CLUSTER" --wait 2m
kind load docker-image "$FLOW" "$GATEWAY" --name "$CLUSTER"
NODE=$(docker inspect -f '{{.NetworkSettings.Networks.kind.IPAddress}}' "$CLUSTER-control-plane")
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=flow-smoke -addext 'subjectAltName=DNS:*.flow.test' \
  -addext 'basicConstraints=critical,CA:FALSE' -keyout "$WORK/tls.key" -out "$WORK/tls.crt" 2>/dev/null
kubectl create namespace flow-gateway --save-config
kubectl -n flow-gateway create secret tls gateway-tls --cert="$WORK/tls.crt" --key="$WORK/tls.key"
# 集群里把 *.flow.test 指到网关，相当于真实环境的公网域名。
kubectl -n kube-system get configmap coredns -o yaml | awk '{ print } $1 == "ready" {
  sub(/ready.*/, "rewrite stop name regex .*\\.flow\\.test\\. gateway.flow-gateway.svc.cluster.local. answer auto"); print }' |
  kubectl apply -f - 2>/dev/null
kubectl -n kube-system rollout restart deployment/coredns
kubectl apply -f "$SITE/deployer.yaml"
"$SITE/bind-workspace.sh" --gateway team-a team-b | kubectl apply -f -
eventually "$SITE/deployer-kubeconfig.sh"
(umask 077; "$SITE/deployer-kubeconfig.sh" > "$WORK/deployer")

step "部署"
rollout
PORT=$(kubectl -n flow-gateway get service gateway -o 'jsonpath={.spec.ports[?(@.name=="https")].nodePort}')
# 流水线只在开通的命名空间里操作：不能删东西，读不到管理令牌，也碰不到集群里别的命名空间。
can() { KUBECONFIG=$WORK/deployer kubectl auth can-i "$@" -q; }
if can delete namespaces; then fail "部署账号能删命名空间"; fi
if can get secrets -n flow-ws-team-a; then fail "部署账号能读管理令牌"; fi
if can create statefulsets -n kube-system; then fail "部署账号能在 kube-system 里部署"; fi
if can patch pods -n kube-system; then fail "部署账号能改 kube-system 的 Pod"; fi
can create statefulsets -n flow-ws-team-a || fail "部署账号不能在自己的工作区里部署"
can create statefulsets -n flow-gateway || fail "部署账号不能在网关命名空间里部署"

step "经网关打开页面、运行工作流；一个工作区的令牌打不开另一个"
eventually page team-a /   # 网关刚就绪时，节点端口要过一两秒才通
expect '<div id=' page team-a /
expect '"rpcUrl":"wss://team-a.flow.test/rpc"' page team-a /config.json
for ws in team-a team-b; do workflow double | cli "$ws" workflow import -; doubled "$ws" double; done
KEY=$(token team-a) refuse '-32001' cli team-b workflow list

step "增删成员：不重启，几秒内生效"
before=$(uid team-a); alice=$(openssl rand -hex 32)
cat > "$SITE/workspaces/team-a/flow.toml" <<TOML
[[api_keys]]
id = "user:alice"
token_hash = "$(printf %s "$alice" | openssl dgst -sha256 | awk '{ print $NF }')"
scopes = ["read"]
TOML
rollout team-a
KEY=$alice eventually cli team-a workflow list
KEY=$alice refuse '-32020' cli team-a workflow create --name nope
: > "$SITE/workspaces/team-a/flow.toml"
rollout team-a
KEY=$alice eventually refuse '-32001' cli team-a workflow list
[ "$(uid team-a)" = "$before" ] || fail "增删成员让 Pod 重启了"

step "加一台 Runner，把整次 Run 交给它"
cli team-a journal agents invite runner-a-0 --label pool:build --slots 2 > "$WORK/invite"
kubectl -n flow-ws-team-a create secret generic runner-enrollment \
  --from-literal=token="$(sed -n 's/.*"enrollment_token": "\(.*\)".*/\1/p' "$WORK/invite")"
kubectl -n flow-ws-team-a create configmap flow-ca --from-file=ca.crt="$WORK/tls.crt"
mv "$WORK/runner-a" "$SITE/workspaces/team-a/runner-a"
edit "$SITE/workspaces/team-a/runner-a/kustomization.yaml" 's/flow\.example\.com/flow.test/'
cat >> "$SITE/workspaces/team-a/runner-a/kustomization.yaml" <<'YAML'
  # 只有冒烟需要：信任自签证书。
  - patch: |-
      apiVersion: apps/v1
      kind: StatefulSet
      metadata:
        name: runner
      spec:
        template:
          spec:
            containers:
              - name: runner
                env: [{name: SSL_CERT_FILE, value: /etc/flow-ca/ca.crt}]
                volumeMounts: [{name: ca, mountPath: /etc/flow-ca, readOnly: true}]
            volumes: [{name: ca, configMap: {name: flow-ca}}]
YAML
rollout team-a
workflow remote '"runs_on":{"tags":["pool:build"]},' | cli team-a workflow import - > "$WORK/import" 2>&1
cli team-a journal agents permission runner-a-0 "$(sed -n 's/.* workflow \([0-9a-f-]*\) .*/\1/p' "$WORK/import")" --allow true
doubled team-a remote

step "工作区之间网络不通"
reach() { kubectl -n flow-ws-team-a exec "$1" -- timeout 3 bash -c "exec 3<>/dev/tcp/$2/$3 && echo open"; }
# 先对照：允许走的路是通的。上面 Runner 跑通不能代替它，kind 的网络插件对刚启动的 Pod 会先放行一会儿。
reach runner-a-0 team-a.flow.test 443 || fail 'Runner 连不上网关'
for pod in flow-0 runner-a-0; do refuse '' reach "$pod" flow.flow-ws-team-b.svc.cluster.local 9802; done

step "升级到起不来的版本：停在 canary，退回就恢复，数据还在"
release flow:no-such-version
FLOW_ROLLOUT_TIMEOUT=20s refuse '停在 canary：team-b' rollout
[ "$(uid team-a)" = "$before" ] || fail "canary 没起来，却动了 stable 的工作区"
release "$FLOW"
rollout
doubled team-b double

step "从快照恢复的流程：停下、冻结启动、放行"
# 每一步都是改仓库再部署，和手册一样。这里没有快照可用，停下之后不换卷。
team=$SITE/workspaces/team-a/kustomization.yaml
cp "$team" "$WORK/normal"
awk '{ print } $2 == "../../common" { print "  - ../../channels/stable/frozen" }' "$WORK/normal" > "$WORK/frozen"
{ cat "$WORK/frozen"; echo 'replicas: [{name: flow, count: 0}]'; } > "$team"
rollout team-a
kubectl -n flow-ws-team-a wait --for=delete pod/flow-0 --timeout=60s
cp "$WORK/frozen" "$team"; rollout team-a
expect double cli team-a workflow list
refuse '-32012' cli team-a run start double --input '{"n": 21}'
cp "$WORK/normal" "$team"; rollout team-a
doubled team-a remote

step "全部通过"
