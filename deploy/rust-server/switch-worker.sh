#!/bin/bash
# 把一台既有 Worker 切到某条能力 lane。
#
# 只改四个路由变量，不动模型、显存、HF 缓存等环境相关配置。身份与 token
# 必须由调用方保证已经存在于 Server 的 STT_RUST_WORKERS 里。
#
# 用法：
#   sudo STT_HUB_WORKER_ID=mac-cpu bash switch-worker.sh cpu
#   sudo STT_HUB_WORKER_ID=w1      bash switch-worker.sh gpu
set -euo pipefail

LANE="${1:-}"
ENV_FILE="${ENV_FILE:-}"

case "$LANE" in
  gpu)
    CONSUMER=stt-worker
    SUBJECT=stt.tasks.command
    ;;
  cpu)
    CONSUMER=stt-worker-cpu
    SUBJECT=stt.tasks.cpu
    ;;
  *)
    echo "用法: $0 gpu|cpu" >&2
    exit 2
    ;;
esac

[[ -n "$ENV_FILE" ]] || { echo "ENV_FILE is required" >&2; exit 2; }
[[ -f "$ENV_FILE" ]] || { echo "找不到 $ENV_FILE" >&2; exit 1; }
cp -a "$ENV_FILE" "$ENV_FILE.bak.$(date +%Y%m%d%H%M%S)"

set_var() {
  local key="$1" value="$2"
  if grep -q "^${key}=" "$ENV_FILE"; then
    sed -i "s|^${key}=.*|${key}=${value}|" "$ENV_FILE"
  else
    printf '%s=%s\n' "$key" "$value" >> "$ENV_FILE"
  fi
}

set_var STT_HUB_NATS_CONSUMER "$CONSUMER"
set_var STT_HUB_NATS_SUBJECT "$SUBJECT"

echo "已把 $ENV_FILE 切到 $LANE lane：consumer=$CONSUMER subject=$SUBJECT"
echo "请重启 Worker 使配置生效；回滚用同目录的 .bak.* 文件。"
