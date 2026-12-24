# Rust Server 转正与多 Worker 第一档

状态：candidate（实现 `891cd38`，运维修复 `ffe5700`、`5494629`，2026-12-07）；
NAS 生产切流 PASS，真实 4070 与 Mac 已在生产并行接单；独立隔离复审仍
pending。证据见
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
- 不把 NAS 切流扩大成 clean-machine、重启断电或多机 GPU fencing 的 PASS。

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

### NAS 生产切流（2026-12-07）

目标机：`<nas-host>`（Synology DS216，Tailscale `<nas-host>` / `<nas-tailnet-ip>`），部署目录
`/volume1/docker/stt-hub-rs`，数据为 `data-prod/jobs.db` 与 `data-prod/storage`。
切流前已备份数据库与 `server.env`，备份时间由 `.last-cutover-backup` 记录。

- 镜像：`stt-hub-server:0.2.0`，linux/amd64，导入后 NAS 镜像 ID
  `0d1586020474`，约 93.6 MB；导入 tar 的 SHA-256 为
  `6f2c595c91d7ce86a5efb5658cf40e737b9bec50402c8fc523051070696034e9`。
- 生产容器：`stt-hub-rs`，端口 `8188->8080`，`/healthz` 返回
  `{"status":"ok"}`。
- 旧容器保留为 `stt-hub-rs.previous`（`Exited (137)`），回滚路径未删除。
- 启动日志确认：SQLite `/data-prod/jobs.db`；`internal: 2 worker identity(ies)
  configured`；stream 以加法方式补 `stt.tasks.cpu`；`stt-worker` 与
  `stt-worker-cpu` 两个 durable consumer 建立；两条 advisory 均已订阅。
- NAS 三 token 完整契约：**195/195 PASS，0 失败，0 跳过**。
- 真实 4070 生产 Worker（`w1`）已在新 Server 上完成
  command fetch → `begin 200` → `source 200` → `complete 200` → ACK；
  后续 `worker/status 200` 持续。

第一次切流失败并已恢复：旧版 `deploy.sh` 只把运行中的旧容器 `rename` 成
`.previous`，没有先停止，8188 仍被占用，新容器绑定端口失败；旧容器继续在
`.previous` 中运行，服务未中断。随后修复 `deploy.sh`：切流前停止旧容器释放端口，
启动前清理同名目标容器，`docker run` 或健康检查失败时自动回滚 `.previous`。
修复后第二次切流成功。该失败与恢复过程保留在这里，不改写为一次通过。

契约套件同时暴露并修复了一个真实可移植性问题：NAS 前置 HTTP 栈返回
`Content-Type`（首字母大写），而 `conformance/runner.py` 原实现按大小写敏感
查找响应头，导致 6 个 header 断言误报。修复为大小写不敏感后复跑 195/195。

`internal_sim` 与 `lane_probe` 没有对生产运行：前者依赖未开启的 admin endpoint，
后者会与真实 Worker 抢消息。两者的本地证据仍有效，不能用生产 195/195 代替。

### Mac 生产侧与双 Worker 并行（2026-12-07）

Mac（Apple M1 Pro / 16 GB）用独立 `/tmp` venv、Python 3.12.16 与
whisperx 3.8.5 / pyannote-audio 4.0.4 / torch 2.8.0，以 `mac-cpu` 身份连接
生产 Server 与 NATS；`HF_HOME` 指向本机缓存，无 HF token。Worker 启动日志确认
`whisperx.diarization_no_token_using_local_cache` 与 `worker.started`。

- 双人样本 `tr_83eae4cab5065d227c2eb26f339cfcf6` completed，3 segments：
  `SPEAKER_01` 0.03–12.79s（含“测试甲”），`SPEAKER_00` 14.00–24.90s
  （含“另一段话/说话人分离”）。
- 生产并行：GPU `tr_975d03605e70050450062e18b287e9f8` 与 CPU
  `tr_a563a851c4ea7f519a3cab6a8cc3f672` 的 `started_at` 同为
  `2026-12-07T03:40:55Z`；GPU `03:40:59Z` completed 时 CPU 仍在 processing，
  CPU 于 `03:41:52Z` completed，结果仍含两个 speaker。
- <dev-pc> `w1` 与 Mac `mac-cpu` 日志各自出现 `begin 200`、`source 200`、
  `complete 200`、ACK，`delivery_count=1`。

边界：这是手动 Worker 进程，不是 launchd/托盘；ASR 在 macOS 走 CPU。
本机 `torchcodec` 因 ffmpeg 库版本不匹配告警，但该路径把内存波形交给
pyannote，未使用 torchcodec 解码。

## 未完成 / 后续

- 独立隔离复审：本会话没有独立 reviewer，状态保持 candidate，不写 accepted。
- NAS 二次重启恢复与积压恢复：新容器启动和 Worker 重连已发生，但没有单独制造
  带积压的重启场景；该项保持未单独验证。
- Mac 的生产生命周期（launchd/托盘/自启）仍不在本包；当前只验证 Worker 进程。
- Python Server 清理、new-api/CLIProxyAPI 插件、MLX backend 各自另立 WI。
