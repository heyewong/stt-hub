# stt-hub-server（Rust NAS 控制面）

这是 NAS 上的正式 Server：canonical Job、SQLite WAL、outbox 派发、JetStream
投递、worker 内部协议、只读公开 API 与同步兼容入口都在这个进程里。

它不加载 torch/WhisperX；推理仍是独立 Python Worker。语言与运行时边界见
[ADR-0005](../docs/decisions/0005-language-and-runtime-selection.md)，能力 lane
与多 Worker 第一档见 [ADR-0007](../docs/decisions/0007-worker-capability-lanes.md)。

## 规模与依赖

| 项 | 数值 |
|---|---|
| release 二进制约 | 4.8 MB（linux/amd64，stripped） |
| 镜像 idle 内存 | 约 5.3 MiB（`docker stats`，sqlite 默认配置） |
| 进程模型 | 单 Server 进程；JetStream 是唯一任务投递机制 |
| 推理依赖 | 无；Worker 侧仍用 WhisperX/pyannote/ffmpeg |

## 构建与测试

```bash
cd rust-server
cargo fmt --check
cargo test
cargo build --release
```

构建 Linux/amd64 制品（NAS 架构）：

```bash
scripts/build_rust_server.sh
# 输出 dist/rust-server/stt-hub-server-linux-amd64
```

不要在 macOS 上直接把本地二进制当 NAS 制品；默认脚本用 Docker 在目标架构内编译。

## 关键配置

```dotenv
STT_RUST_STORE=sqlite
STT_RUST_DB=/data/jobs.db
STT_RUST_STORAGE=/data/storage
STT_RUST_NATS_URL=nats://stt-hub-nats:4222
STT_RUST_NATS_STREAM=STT_TASKS

# 默认 GPU lane
STT_RUST_NATS_CONSUMER=stt-worker
STT_RUST_NATS_SUBJECT=stt.tasks.command

# CPU lane
STT_RUST_NATS_CPU_CONSUMER=stt-worker-cpu
STT_RUST_NATS_CPU_SUBJECT=stt.tasks.cpu

# 多 Worker 身份（JSON 最稳；也支持 id:token,id:token）
STT_RUST_WORKERS={"w1":"<token>","mac-cpu":"<token>"}

# 兼容旧单 token 配置
# STT_RUST_WORKER_TOKEN=<token>
# STT_RUST_WORKER_ID=w1
```

`lane` 是命令的路由提示，缺省 `gpu`；`required_capabilities` 仍是 Worker 能否
接单的权威判据。升级旧 stream 时 Server 以加法方式补 CPU subject，不重建 stream。

## API

公开面与 Python 参考实现保持一致，核心入口：

- `POST /v1/transcriptions`（multipart，202 + canonical Job）
- `POST /v1/transcriptions/from-url`、`/from-object`
- `GET /v1/transcriptions[/{id}]`、`/result`、`/artifact/{json,txt,srt}`
- `POST /v1/transcriptions/{id}/cancel`
- `POST /v1/audio/transcriptions`（OpenAI-shaped async subset）
- `POST /v1/speech_to_text`（MiniMax 风格同步 `verbose_json` profile）

`/v1/speech_to_text` 复用 canonical Job：严格字段 allowlist、`response_format`
只接受 `verbose_json`、`timestamp_level` 只接受 `sentence`、`stream=true` 拒绝、
`diarize` 默认 true、有界等待；超时不会取消已接受的 Job。

结果契约是 canonical result v2（`schema_version="2"`）：
`segments[].words[]` 可携带真实词级 timing 与 speaker；Server 接受结果时校验 v2 的
闭集形状，v1 或伪造 `alignment_precision=word` 的结果被拒绝。OpenAI 入口的
`timestamp_granularities[]=word` 会被翻译为 `word_timestamps` 能力需求，没有对齐能力的
Worker 在 begin 阶段失败，不降级。

## 验证

```bash
# 公开 HTTP 契约（需要被测服务已启动）
python ../conformance/runner.py --base-url http://127.0.0.1:8288 \
  --token-file /path/to/token --allow-mutate

# 内部 attempt 协议
python ../conformance/internal_sim.py --base-url http://127.0.0.1:8288 \
  --client-token-file /path/to/client.token \
  --worker-token-file /path/to/worker.token \
  --worker-id sim-worker
```

2026-12-07 的隔离 LAN 真机验证：4070（`w1`）与 Mac CPU（`mac-cpu`）同时
`active`，两条真实中文语音均 completed；Mac 在无 HF token 时用本地缓存完成
diarization。证据见
[Rust 转正与多 Worker 第一档](../docs/program/20261207-rust-promotion-and-worker-lanes.md)。

## 边界

- 单 Server、单 active outbox publisher；不建第二任务队列或通用调度器。
- 第一档多 Worker 只做独立 lane，不做共享池、动态负载均衡、跨机接管或 GPU fencing。
- at-least-once 执行；不承诺 exactly-once GPU。
- Python Server 在 parity 稳定前保留为参考实现/测试 oracle，不是生产入口。
