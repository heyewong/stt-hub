#!/bin/bash
# NAS 切流前检查。只读：不创建容器、不改文件、不打印任何 token 值。
#
# 用法：
#   sudo bash deploy/rust-server/preflight.sh
#
# 主入口是 compose.yaml；本脚本只做只读检查，deploy.sh 保留为应急手工路径。
#   SRC=/volume1/docker/stt-hub/src
#   DATA=/volume1/docker/stt-hub/data-prod
#   ENV_FILE=/volume1/docker/stt-hub/server.env
set -euo pipefail

DOCKER=${DOCKER:-/usr/local/bin/docker}
SRC=${SRC:-/volume1/docker/stt-hub/src}
DATA=${DATA:-/volume1/docker/stt-hub/data-prod}
ENV_FILE=${ENV_FILE:-/volume1/docker/stt-hub/server.env}
IMAGE=${IMAGE:-stt-hub-server:0.2.2}
NAME=${NAME:-stt-hub-server}
PORT=${PORT:-8188}

FAIL=0
say() { printf '%s\n' "$*"; }
ok() { say "OK   $*"; }
bad() { say "FAIL $*"; FAIL=1; }
warn() { say "WARN $*"; }

say "== Rust Server 切流前置检查 =="
say "src=$SRC"
say "data=$DATA"
say "env=$ENV_FILE"
say "image=$IMAGE container=$NAME port=$PORT"
say

if [[ -x "$DOCKER" ]]; then ok "docker: $DOCKER"; else bad "docker 不存在或不可执行: $DOCKER"; fi
if [[ -d "$SRC" ]]; then ok "源码目录存在"; else warn "源码目录不存在（compose 运行不依赖源码）"; fi
if [[ -d "$DATA" ]]; then ok "数据目录存在"; else bad "数据目录不存在（deploy.sh 会创建，但先确认挂载）"; fi
if [[ -f "$ENV_FILE" ]]; then ok "server.env 存在"; else bad "server.env 不存在"; fi

if [[ -f "$ENV_FILE" ]]; then
  for key in \
    STT_RUST_STORE STT_RUST_DB STT_RUST_STORAGE STT_RUST_NATS_URL \
    STT_RUST_NATS_CONSUMER STT_RUST_NATS_SUBJECT \
    STT_RUST_NATS_CPU_CONSUMER STT_RUST_NATS_CPU_SUBJECT \
    STT_RUST_WORKERS STT_RUST_GRANT_KEY_FILE STT_RUST_GRANT_KEY; do
    if grep -q "^${key}=" "$ENV_FILE"; then
      ok "已配置 $key"
    else
      warn "未配置 $key"
    fi
  done
  if grep -q '^STT_RUST_WORKERS=' "$ENV_FILE" || grep -q '^STT_RUST_WORKER_TOKEN=' "$ENV_FILE"; then
    ok "至少有一套 worker 凭据"
  else
    bad "没有 STT_RUST_WORKERS 或旧 STT_RUST_WORKER_TOKEN"
  fi
  if grep -q '^STT_RUST_WORKERS=' "$ENV_FILE" && ! grep -q '^STT_RUST_WORKERS={"' "$ENV_FILE"; then
    warn "STT_RUST_WORKERS 不是 JSON 形式；token 若含逗号/冒号会解析失败"
  fi
  grant_file=$(grep '^STT_RUST_GRANT_KEY_FILE=' "$ENV_FILE" | head -1 | cut -d= -f2- || true)
  if [[ -n "${grant_file:-}" ]]; then
    if [[ -f "$grant_file" ]]; then
      ok "grant key 文件存在"
    else
      bad "STT_RUST_GRANT_KEY_FILE 指向的文件不存在: $grant_file"
    fi
  fi
fi

if "$DOCKER" inspect "$NAME" >/dev/null 2>&1; then
  ok "容器 $NAME 已存在（compose 会原地重建）"
else
  warn "容器 $NAME 不存在（首次部署）"
fi

if "$DOCKER" image inspect "$IMAGE" >/dev/null 2>&1; then
  ok "镜像 $IMAGE 已存在"
else
  warn "镜像 $IMAGE 不存在；先构建或加载制品"
fi

if command -v curl >/dev/null 2>&1; then
  if curl -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    ok "当前端口 $PORT 的 /healthz 可访问"
  else
    warn "当前端口 $PORT 的 /healthz 不可访问（切流前可能正常）"
  fi
else
  warn "宿主没有 curl；deploy.sh 的健康检查会尝试 wget"
fi

if [[ -d "$DATA" ]]; then
  avail=$(df -Pk "$DATA" | awk 'NR==2 {print $4}')
  if [[ -n "${avail:-}" ]] && (( avail > 1048576 )); then
    ok "数据卷可用空间 > 1 GiB"
  else
    warn "数据卷可用空间不足 1 GiB，先确认备份与制品空间"
  fi
fi

if [[ -f "$SRC/deploy/rust-server/Dockerfile.prebuilt" ]]; then
  ok "prebuilt Dockerfile 存在"
else
  warn "源码目录里没有 deploy/rust-server/Dockerfile.prebuilt"
fi

say
if (( FAIL )); then
  say "结果：有阻断项，先修复再部署"
  exit 1
fi
say "结果：前置检查通过。部署命令："
say "  cd $(dirname "$DATA") && docker compose config >/dev/null && docker compose up -d"
say "回滚："
say "  STT_HUB_SERVER_IMAGE=stt-hub-server:0.2.0 docker compose up -d"
