#!/usr/bin/env bash
# 构建与 NAS 同架构的 Rust Server 制品。
#
# 用法：
#   scripts/build_rust_server.sh                 # linux/amd64，输出 dist/rust-server/
#   scripts/build_rust_server.sh linux/arm64     # 其他架构
#
# 约束：默认在 Docker 里编译，不把 macOS 二进制当 Linux 制品。构建完成后会从
# 镜像里提取裸二进制，供 Dockerfile.prebuilt 或手工部署使用。
set -euo pipefail

PLATFORM="${1:-linux/amd64}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="stt-hub-server:0.2.0-${PLATFORM//\//-}"
OUT="$ROOT/dist/rust-server"

mkdir -p "$OUT"

echo "== docker build ($PLATFORM) =="
docker build --platform "$PLATFORM" \
  -f "$ROOT/deploy/rust-server/Dockerfile" \
  -t "$IMAGE" "$ROOT"

echo "== extract binary =="
CID="$(docker create --platform "$PLATFORM" "$IMAGE")"
trap 'docker rm -f "$CID" >/dev/null 2>&1 || true' EXIT
docker cp "$CID:/usr/local/bin/stt-hub-server" "$OUT/stt-hub-server-${PLATFORM//\//-}"
chmod 0755 "$OUT/stt-hub-server-${PLATFORM//\//-}"

echo "== result =="
file "$OUT/stt-hub-server-${PLATFORM//\//-}"
ls -lh "$OUT/stt-hub-server-${PLATFORM//\//-}"
