# Rust 版 NAS 服务端镜像。
#
# 在容器里编译而不是交叉编译：WSL 的 Ubuntu 24.04 给的是 glibc 2.39，编出来的二进制
# 只能在同等或更新的 libc 上跑；`rust:1-slim-bookworm` 编出来的只要求 2.36，
# 运行镜像用同一个 Debian 版本，这个组合最省心。
#
# 构建（在 NAS 上）：
#   docker build -f deploy/rust-server/Dockerfile -t stt-hub-rs:dev .
#
# 运行（旁路，独立端口 + 独立库，不碰生产容器）：
#   docker run -d --name stt-hub-rs --restart unless-stopped \
#     -p 8189:8080 \
#     -v /volume1/docker/stt-hub-rs:/data \
#     --env-file /volume1/docker/stt-hub-rs/server.env \
#     stt-hub-rs:dev

FROM rust:1-slim-bookworm AS build
WORKDIR /src

# 先只拷清单再拷源码：依赖层能缓存住，改业务代码不必重编所有 crate。
COPY rust-server/Cargo.toml rust-server/Cargo.lock ./
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs \
    && cargo build --release \
    && rm -rf src

COPY rust-server/src ./src
# 让 cargo 重新编译本 crate（上面那次只是预热依赖）
RUN touch src/main.rs && cargo build --release

FROM debian:bookworm-slim

# 非 root 运行。数据库与产物目录都由挂载卷提供，容器内不写系统目录。
RUN apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends ca-certificates tzdata curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m -d /home/app app \
    && mkdir -p /data && chown app:app /data

COPY --from=build /src/target/release/stt-hub-server /usr/local/bin/stt-hub-server

USER app
WORKDIR /home/app

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["curl", "-fsS", "http://127.0.0.1:8080/healthz"]

# 容器里必须显式绑定 0.0.0.0，否则端口映射拿不到。
ENV STT_RUST_PORT=8080 \
    STT_RUST_BIND=0.0.0.0 \
    STT_RUST_STORE=sqlite \
    STT_RUST_DB=/data/jobs.db \
    STT_RUST_STORAGE=/data/storage

# 健康检查用镜像内的 curl 访问 /healthz；不用 python，也不依赖 /dev/tcp。
ENTRYPOINT ["/usr/local/bin/stt-hub-server"]
