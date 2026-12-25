# 两个镜像，都在仓库根目录构建：
#   docker build -f deploy/Dockerfile --target flow -t flow:dev .
#   docker build -f deploy/Dockerfile --target gateway -t flow-gateway:dev .

FROM rust:1-bookworm AS bins
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    set -eu; \
    bins="flow-journal-server flow-executor flow-harness-node flow-llm-node flow-agent flow-cli flow-journal-tool"; \
    cargo build --release --locked \
      -p flow-rpc -p flow-node-runtime -p flow-harness-node -p flow-llm-node \
      -p flow-agent -p flow-cli -p flow-journal \
      $(printf -- '--bin %s ' $bins); \
    mkdir /out; \
    for bin in $bins; do cp "target/release/$bin" /out/; done

FROM node:22-alpine AS web
WORKDIR /src
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY web .
RUN npm run build

# Master 和 Runner 共用：执行器、内置自定义节点必须和主程序同目录、同版本。
FROM debian:bookworm-slim AS flow
# tini 当 1 号进程：执行器被回收后，它启动的工具进程会挂到 1 号进程名下，得有人收尸。
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*
COPY --from=bins /out /opt/flow/bin
ENV PATH=/opt/flow/bin:$PATH FLOW_HOME=/data
USER 10001:10001
ENTRYPOINT ["tini", "--"]
CMD ["flow-journal-server"]

FROM nginx:stable-alpine AS gateway
COPY --from=web /src/dist /usr/share/nginx/html
USER 101:101
