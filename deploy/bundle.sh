#!/usr/bin/env bash
# 生成一个版本的部署清单：复制 deploy/k8s，把镜像换成实际地址。解开后放进部署仓库的 channels/<通道>。
#   deploy/bundle.sh <flow 镜像> <flow-gateway 镜像> <输出目录>
set -euo pipefail
[ $# -eq 3 ] || { sed -n 2,3p "$0"; exit 64; }
mkdir -p "$3"
cp -R "$(dirname "$0")/k8s/." "$3"
for file in "$3"/*/*.yaml; do
  sed -e "s|image: flow\$|image: $1|" -e "s|image: flow-gateway\$|image: $2|" "$file" > "$file.new"
  mv "$file.new" "$file"
done
