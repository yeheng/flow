#!/bin/sh
# 用 deployer.yaml 建的账号生成一份 kubeconfig，打印到标准输出。用管理员身份运行：
#   ./deployer-kubeconfig.sh | gh secret set KUBECONFIG --env production
set -eu
get() { kubectl -n flow-deployer get secret deployer -o "jsonpath={.data.$1}"; }
server=$(kubectl config view --minify -o 'jsonpath={.clusters[0].cluster.server}')
ca=$(get 'ca\.crt')
token=$(get token | base64 -d)
cat <<YAML
apiVersion: v1
kind: Config
current-context: flow
clusters:
  - {name: flow, cluster: {server: "$server", certificate-authority-data: "$ca"}}
users:
  - {name: deployer, user: {token: "$token"}}
contexts:
  - {name: flow, context: {cluster: flow, user: deployer}}
YAML
