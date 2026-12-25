#!/bin/sh
# 集群管理员用：给流水线开通一个命名空间。打印 Namespace 和 RoleBinding，用 kubectl apply -f - 应用。
#   ./bind-workspace.sh team-a team-b   工作区，名称就是域名第一段
#   ./bind-workspace.sh --gateway       网关（所有工作区共用）
# 流水线只在自己开通的命名空间里操作。重复执行没有副作用。
set -eu
[ $# -gt 0 ] || { sed -n 2,5p "$0"; exit 64; }

# 先把名字全部查一遍，再输出：有一个不合法就什么都不打印，不会输出到一半才报错。
for name in "$@"; do
  [ "$name" = --gateway ] && continue
  if ! printf %s "$name" | grep -Eq '^[a-z0-9]([a-z0-9-]{0,53}[a-z0-9])?$'; then
    echo "${name}：名称只能用小写字母、数字和连字符，最长 55 个字符" >&2
    exit 64
  fi
done

# 第一份前面不加分隔符，之后每份前面都加：少了它，两份会并成一个对象。
sep=
for name in "$@"; do
  if [ "$name" = --gateway ]; then
    namespace=flow-gateway labels=''
  else
    namespace=flow-ws-$name
    labels='    flow/workspace: "true"
'
  fi
  cat <<YAML
${sep}apiVersion: v1
kind: Namespace
metadata:
  name: $namespace
  labels:
    pod-security.kubernetes.io/enforce: restricted
${labels}---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: flow-deployer
  namespace: $namespace
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: flow-deployer
subjects:
  - {kind: ServiceAccount, name: deployer, namespace: flow-deployer}
YAML
  sep='---
'
done
