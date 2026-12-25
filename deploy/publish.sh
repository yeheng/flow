#!/usr/bin/env bash
# 把冒烟通过的镜像推到仓库，再生成钉住这份镜像的部署清单。由 CI 在打 v* tag 时运行：
#   deploy/publish.sh <仓库前缀，如 ghcr.io/me> <版本> <放着 amd64.tar、arm64.tar 的目录> <输出目录>
# 两个归档都是 `docker save flow:ci flow-gateway:ci` 的产物。要先 docker login。
set -euo pipefail
[ $# -eq 4 ] || { sed -n 2,4p "$0"; exit 64; }
REPO=$1 VERSION=$2 ARCHIVES=$3 OUT=$4

for arch in amd64 arm64; do
  docker load --quiet --input "$ARCHIVES/$arch.tar"
  for image in flow flow-gateway; do
    docker tag "$image:ci" "$REPO/$image:$VERSION-$arch"
    docker push --quiet "$REPO/$image:$VERSION-$arch"
  done
done

# 合成一个多架构镜像，打印带摘要的地址。集群按摘要拉取，tag 以后被覆盖也不受影响。
merge() { # 在 $( ) 里 set -e 不起作用，所以逐步检查
  local name=$REPO/$1:$VERSION digest
  docker buildx imagetools create --tag "$name" "$name-amd64" "$name-arm64" >&2 || return
  digest=$(docker buildx imagetools inspect "$name" --format '{{.Manifest.Digest}}') || return
  echo "$name@$digest"
}
FLOW=$(merge flow)
GATEWAY=$(merge flow-gateway)

mkdir -p "$OUT"
STAGE=$(mktemp -d); trap 'rm -rf "$STAGE"' EXIT
"$(dirname "$0")/bundle.sh" "$FLOW" "$GATEWAY" "$STAGE/flow-k8s-$VERSION"
tar -C "$STAGE" -czf "$OUT/flow-k8s-$VERSION.tar.gz" "flow-k8s-$VERSION"
printf '%s\n%s\n' "$FLOW" "$GATEWAY"
