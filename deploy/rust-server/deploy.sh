#!/bin/bash
# NAS 上的应急手工部署脚本；正式入口是同目录的 compose.yaml。
#
# 这是**切流动作**：会替换同名容器 stt-hub-server。默认要求显式确认，避免把
# 一次演练误变成生产替换。构建请优先用仓库里的 scripts/build_rust_server.sh
# 产出 linux/amd64 制品，再在 NAS 上构建 prebuilt 镜像。
#
# 用法：
#   CONFIRM_CUTOVER=1 sudo bash deploy/rust-server/deploy.sh [--build]
#
# 环境：
#   SRC=/volume1/docker/stt-hub/src         仓库 checkout
#   DATA=/volume1/docker/stt-hub/data-prod  持久库与产物
#   ENV_FILE=/volume1/docker/stt-hub/server.env
set -euo pipefail

DOCKER=${DOCKER:-/usr/local/bin/docker}
SRC=${SRC:-/volume1/docker/stt-hub/src}
DATA=${DATA:-/volume1/docker/stt-hub/data-prod}
ENV_FILE=${ENV_FILE:-/volume1/docker/stt-hub/server.env}
IMAGE=${IMAGE:-stt-hub-server:0.2.2}
NAME=${NAME:-stt-hub-server}
PORT=${PORT:-8188}

if [[ "${CONFIRM_CUTOVER:-}" != "1" ]]; then
  echo "这是切流动作。设置 CONFIRM_CUTOVER=1 后重试。" >&2
  exit 2
fi
[[ -f "$ENV_FILE" ]] || { echo "缺少 $ENV_FILE" >&2; exit 1; }
mkdir -p "$DATA"

if [[ "${1:-}" == "--build" ]]; then
  echo "== 构建 linux/amd64 镜像 =="
  "$DOCKER" build --platform linux/amd64 \
    -f "$SRC/deploy/rust-server/Dockerfile" \
    -t "$IMAGE" "$SRC"
fi

OLD="$NAME.previous"
rollback() {
  echo "== 切流失败，回滚到 $OLD ==" >&2
  "$DOCKER" logs --tail 80 "$NAME" >&2 || true
  "$DOCKER" rm -f "$NAME" >/dev/null 2>&1 || true
  if "$DOCKER" inspect "$OLD" >/dev/null 2>&1; then
    "$DOCKER" rename "$OLD" "$NAME"
    "$DOCKER" start "$NAME" >/dev/null
    echo "== 已回滚到旧容器 $NAME ==" >&2
  else
    echo "== 没有可回滚的 $OLD ==" >&2
  fi
}

if "$DOCKER" inspect "$NAME" >/dev/null 2>&1; then
  echo "== 保留上一容器为 $OLD（不删除，便于回滚） =="
  if [[ "$("$DOCKER" inspect -f '{{.State.Running}}' "$NAME")" == "true" ]]; then
    echo "== 停止旧容器，释放端口 $PORT =="
    "$DOCKER" stop --time 15 "$NAME" >/dev/null
  fi
  "$DOCKER" rm -f "$OLD" >/dev/null 2>&1 || true
  "$DOCKER" rename "$NAME" "$OLD"
fi

"$DOCKER" rm -f "$NAME" >/dev/null 2>&1 || true
echo "== 启动 $NAME（端口 $PORT） =="
if ! "$DOCKER" run -d --name "$NAME" --restart unless-stopped \
    --network stt-hub_default \
    -p "$PORT:8080" \
    -v "$DATA:/data-prod" \
    --env-file "$ENV_FILE" \
    "$IMAGE"; then
  rollback
  exit 1
fi

echo "== 等待健康 =="
HEALTHY=0
for _ in $(seq 1 60); do
  sleep 1
  if command -v curl >/dev/null 2>&1; then
    curl -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1 && HEALTHY=1
  elif command -v wget >/dev/null 2>&1; then
    wget -q -O /dev/null "http://127.0.0.1:${PORT}/healthz" && HEALTHY=1
  else
    echo "宿主没有 curl/wget，无法做健康探测；请手工验证 /healthz" >&2
    HEALTHY=2
    break
  fi
  if [[ "$HEALTHY" == "1" ]]; then
    echo "健康检查通过"
    break
  fi
done

if [[ "$HEALTHY" == "0" ]]; then
  echo "60 秒内 /healthz 未通过，保留容器日志供排查：" >&2
  rollback
  exit 1
fi

"$DOCKER" ps --filter "name=$NAME" --format '{{.Names}} | {{.Image}} | {{.Status}} | {{.Ports}}'
"$DOCKER" stats --no-stream --format '内存: {{.MemUsage}} | CPU: {{.CPUPerc}}' "$NAME"

echo "== 回滚 =="
echo "  docker rm -f $NAME && docker rename $OLD $NAME && docker start $NAME"
