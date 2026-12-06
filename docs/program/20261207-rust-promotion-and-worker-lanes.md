# Rust Server 转正与多 Worker 第一档

状态：candidate（`891cd38`，2026-12-07）；真机并行实验室验证 PASS，独立复审与
NAS 切流 pending。候选证据见
[`20261207-rust-promotion-worker-lanes.md`](../evidence/program/20261207-rust-promotion-worker-lanes.md)。

## 目标

1. 把已验证的 Rust Server 从 `spike/rust-host-agent` 提升为主线正式 NAS 控制面。
2. 补齐与 Python 参考实现的关键 API parity，至少包括 `/v1/speech_to_text`。
3. 建立 Linux/amd64 的可重复构建、镜像 smoke 与部署路径。
4. 实现多 Worker 第一档：GPU/CPU 独立 consumer/subject、独立 Worker 身份，
   让 4070 与 Mac 同时接单。
5. 用真实 Worker 与真实语音验证并行、说话人分离和同步兼容入口。
6. 更新 ADR、WI、README、部署手册与状态账本。

## 非目标

- 不实现共享 consumer 池、动态负载均衡、抢占、跨机接管或 GPU lease/fencing。
- 不把 Python Worker 重写成 Rust；推理仍由 WhisperX/pyannote 承担。
- 不删除 Python Server 参考实现；清理必须另立包并证明测试不再依赖。
- 不在本轮完成 new-api/CLIProxyAPI 插件；它们保留为触发式 WI。
- 不把 NAS 切流写成 PASS，除非实际部署、重启、契约与真实 Worker 都跑过。

## 实现摘要

- 主线新增 `rust-server/`、`deploy/rust-server/`、`conformance/` 与 `docs/spec/`。
- Rust Server 正式名为 `stt-hub-server`，版本 `0.2.0`。
- 多 Worker 身份使用 `STT_RUST_WORKERS`（JSON 或 `id:token` 列表），兼容旧
  `STT_RUST_WORKER_TOKEN`/`STT_RUST_WORKER_ID`。
- 默认 lane：consumer `stt-worker`、subject `stt.tasks.command`。
- CPU lane：consumer `stt-worker-cpu`、subject `stt.tasks.cpu`。
- 命令 payload 增加可选 `lane`；缺失时按默认 GPU lane 发布。
- 请求侧 `lane=gpu|cpu` 为可选扩展，参与幂等指纹。
- `/v1/speech_to_text` 复用 canonical Job：严格字段 allowlist、`verbose_json`、
  `timestamp_level=sentence`、`stream=false` 拒绝、`diarize` 默认 true、有界等待。
- stream 升级以加法方式补 subject，不重建 stream、不丢积压消息。

## 验收证据

### 构建与单元测试

- `cargo fmt`、`cargo test`：19 passed。
- `cargo build --release`：通过。
- `docker build --platform linux/amd64`：通过；镜像 smoke `/healthz` 返回
  `{"status":"ok"}`。
- 提取制品：`dist/rust-server/stt-hub-server-linux-amd64`，ELF x86-64，约 4.8 MB。

### 黑盒契约

- 本机 Rust memory 模式：183 通过 / 11 跳过（缺第二租户/禁用 token）/
  1 个环境失败为 `from-object` 未配置对象存储（503），不是行为回归。
- 新增 `conformance/cases/087-speech.json`：7/7 PASS。
- `conformance/internal_sim.py`：44/44 PASS（多身份 `sim-worker` + `mac-cpu`）。
- `conformance/lane_probe.py`（真实 NATS）：GPU/CPU 各取到正确 subject 与 `lane`，
  ack 后另一条 lane 无串消息，4/4 PASS。
- 两真实 Python Worker 进程（synthetic backend）分别以 `w1`/`mac-cpu` 启动：
  各自 `begin` 200、各自 ACK `delivery_count=1`，两条 lane 的任务均 `completed`。

### 真机并行（2026-12-07，隔离 LAN 实验）

环境：Rust Server + 本地 NATS JetStream；RTX 4070（`w1`）与 Apple M1 Pro
（`mac-cpu`，CPU/int8）同时在线；Mac 使用本地 HF 缓存，无 HF token。

- 两条真实中文 TTS 语音同时提交，`diarize=true`；
- 数据库观测 `attempts.state='active'` 并发数为 **2**，worker 分别为
  `mac-cpu` 与 `w1`；
- GPU Job 约 4 秒完成，CPU Job 约 16 秒完成，二者均 `completed`；
- 两条结果都返回 `SPEAKER_00`，证明 Mac 本地缓存的说话人分离可用；
- `/v1/speech_to_text` 走 CPU lane：HTTP 200，约 17 秒，返回
  `text/language/duration/segments/n_speakers`，`n_speakers=1`。

注意：该实验通过 SSH 反向隧道访问 Mac 回环地址，原因是 macOS 应用防火墙拦截
局域网入站 HTTP；NATS 直连可用。该限制属于实验环境，不是 Server 行为。

## 未完成 / 后续

- NAS 上新二进制切流：当前 NAS 仍运行旧 Spike Rust 二进制；NAS SSH 公钥当前
  被拒绝，无法在本次会话内替换。需要一次明确授权的 NAS 部署窗口。
- NAS 切流后需重跑：三 token conformance、`internal_sim`、真实 4070 + Mac
  并行、重启恢复与回滚。
- Mac 的生产生命周期（launchd/托盘/自启）仍不在本包；当前只验证 Worker 进程。
- Python Server 清理、new-api/CLIProxyAPI 插件、MLX backend 各自另立 WI。
