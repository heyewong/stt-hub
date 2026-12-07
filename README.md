# stt-hub

**NAS 上几乎不占资源的语音转录控制面。** Rust Server 常驻 NAS（实测 idle 约
5.3 MiB），GPU 工作站与 Mac 按能力 lane 各自执行；任务可跨重启恢复，多个产品
共用同一条 durable 转录链路，并原生支持匿名说话人分离。

它解决的不是“怎么在本地跑 Whisper”，而是“多个产品如何可靠地共用一组异构 Worker
做转录，而消费者不需要理解 CUDA、队列与重试”。

## 为什么需要它

单机推理服务器已经很多，真正缺的是它们不负责的那一层：

- **任务不会因为 GPU 关机而消失。** Worker 离线时照常接收，恢复后继续执行；
  Server/Worker 重启不丢 canonical Job、幂等记录或已接受结果。
- **真幂等。** 同一 client 与 Idempotency-Key 对应同一个 Job；重试、并发和重启
  不会产生第二份结果。
- **多个消费者共用一条链路。** PlugScribe、Barn bridge、CLI 与未来产品只配置
  endpoint 与 API key，不需要各自理解 CUDA、WhisperX、ffmpeg、队列与重试。
- **控制面很轻。** Rust Server 镜像实测 idle 约 5.3 MiB，二进制约 4.8 MB，
  不携带 Python 运行时；积压与上传流式落盘，不在内存里堆任务。
- **说话人分离是执行侧能力。** 4070 上真实跑过 WhisperX + pyannote：76 个 segment
  全部带 speaker label，2 个说话人、15 次切换。speaker 是匿名标签，不是真实身份。
- **GPU 显存可以按需归还。** 可选的进程级空闲退出在无任务时真正释放 CUDA 上下文；
  新任务到达时由轻量 gate 自动拉起 Worker，不需要用户手动开机或点“启动”。
- **托盘是状态面板，不只是开关。** 图标颜色跟随 idle/working/loading/paused/asleep，
  右键可暂停、恢复、排空退出；Quit UI 只关托盘，Worker 继续接单。

一句话：**它把“转录”变成一个有状态、可恢复、可观察的服务，而不是一次 HTTP 调用。**

## 它不是什么

先把边界说清楚，避免把它和相邻方案混为一谈：

- **不是模型服务器。** 它不追求成为“语音界的 Ollama”；推理仍由 Worker 侧的成熟库执行。
- **不是实时听写。** 当前是批量/异步 Job；实时流式不在 Alpha 范围。
- **不是单机推理 API 的替代品。** 如果你只需要一台机器上的同步转录接口，speaches
  这类项目更简单。stt-hub 的价值在“多消费者 + 离线恢复 + 可观察 + 说话人分离”。
- **不是多租户 SaaS，也不是通用调度器。** 当前单 Server、两条能力 lane
  （GPU/CPU），每个 lane 执行并发 1；不引入第二队列、Redis/Celery、阶段微服务。
- **不是“多机显卡池”。** 第一档用独立 consumer/subject 做能力分流，不做共享池、
  动态负载均衡、跨机接管或 GPU lease/fencing；这些必须另立 ADR 与真实验收。

## 架构

```text
客户端 / 网关 / 产品
        │  Bearer + Idempotency-Key
        ▼
┌──────────────────────────────┐
│ Server（NAS，常驻）           │
│ 认证 / owner scope / 幂等     │
│ SQLite WAL / outbox / 结果    │
│ 只读面板 / 健康检查           │
└──────────────┬───────────────┘
               │ NATS JetStream（durable 投递、ACK、重投）
               ▼
        ┌─────────────────────┐        ┌─────────────────────┐
        │ GPU lane（4070）     │        │ CPU lane（Mac）      │
        │ consumer: stt-worker │        │ consumer: stt-worker-cpu │
        │ subject: .command    │        │ subject: .cpu            │
        │ WhisperX + pyannote  │        │ WhisperX CPU + pyannote  │
        └─────────────────────┘        └─────────────────────┘
```

关键事实：Server 是唯一 writer；Worker 不访问 SQLite、不直接改 canonical result；
broker 不传音频、正文或私有路径。lane 是路由提示，不是能力声明；
`required_capabilities` 仍决定 Worker 能否接单。执行语义是 at-least-once，
不承诺 exactly-once GPU。

## API 能力

| 入口 | 语义 | 说明 |
| --- | --- | --- |
| `POST /v1/transcriptions` | 异步 | multipart 上传，返回 `202` + Job |
| `POST /v1/transcriptions/from-url` | 异步 | 受控下载后落盘，不长期排队第三方临时 URL |
| `POST /v1/transcriptions/from-object` | 异步 | Garage source |
| `GET /v1/transcriptions/{id}` | 查询 | 状态、阶段、错误类别 |
| `GET /v1/transcriptions/{id}/result` | 结果 | canonical JSON |
| `GET /v1/transcriptions/{id}/artifact/{json,txt,srt}` | 制品 | 持久化结果 |
| `POST /v1/transcriptions/{id}/cancel` | 取消 | queued 可靠阻止 begin；processing 为 best-effort |
| `POST /v1/audio/transcriptions` | OpenAI-shaped | 默认 `202` Job；`STT_OPENAI_SYNC_MODE=sync` 时同步返回 transcript |
| `POST /v1/speech_to_text` | MiniMax 风格**同步** | `verbose_json + sentence + stream=false` 受控 profile |

异步创建入口支持可选的 `lane=gpu|cpu`（缺省 `gpu`）。这是本实现的加法扩展，
不改变主流消费方不传该字段时的行为；`lane` 参与幂等指纹。

结果包含 `text/language/segments`，segment 带 `start/end/speaker`。当前 canonical result
**没有 public words 数组**，因此不能对消费者声称 word timestamps；char 是稳定的
`unsupported_option`。

## 直接接入

兼容消费方可以直连 stt-hub，不需要网关：

1. 服务端设置 `STT_OPENAI_SYNC_MODE=sync`；
2. base URL 指向 `http://<nas>:8080/v1`；
3. 用 OpenAI 兼容客户端调用 `/v1/audio/transcriptions`。

已用官方 `openai==3.63.0` 验证 `json/text/verbose_json/srt` 与 400 错误形状，证据见
[SDK 兼容记录](docs/evidence/program/20261205-openai-sdk-compat.md)。new-api 是远期
分发通道，本地 Docker 已验证字段转发与正文/Content-Type 透传，见
[new-api 记录](docs/evidence/program/20261205-new-api-gateway-compat.md)。

CLIProxyAPI 没有批量音频转录路由，只有 `/v1/audio/speech` 与 realtime sessions；
按需插件卡保持 `deferred`，需求出现前不维护 fork。`/v1/models` 与 `diarized_json`
尚未实现，按真实消费方需求再补。

## 实测与状态

- 资源：Rust Server 镜像 idle 约 5.3 MiB；NATS 约 9 MiB；积压与上传流式落盘。
  历史 Python Server 测量见 [NAS 部署 runbook](docs/program/runbook-nas-deploy.md)。
- 推理：RTX 4070 上完成 WhisperX 真实样本、pin 校验与 pyannote diarization；
  证据见 [B10 记录](docs/evidence/program/b10-2026-09-14.md)。
- 模型资源：4070 上 large-v3 + 中文对齐 + pyannote 常驻约 5.1–5.2 GiB，
  进程冷加载 p50 约 15.7 秒。进程内 `close()` 不回收显存，因此实现的是
  “空闲退出进程 + gate 按需拉起”，默认关闭（`0`），证据见
  [TTL 测量](docs/evidence/program/20261205-worker-ttl-coldstart.md)。
  <dev-pc> 以 120 秒阈值实测：显存从 8147 MiB 降到 3047 MiB，休眠期间提交任务
  24.9 秒 completed，投递 `delivery_count=1`。
- 版本：`v0.1.0-alpha.1` 已冻结，J0–J11 完成其声明范围。2026-12-07 起 Rust
  Server（`0.2.0`）转正，并已在 NAS 生产切流：三 token 契约 **195/195 PASS**，
  真实 4070 Worker 已在新 Server 完成 `begin → source → complete → ACK`。
  生产侧也已用真实 4070 与 Mac 验证同一秒并行接单：GPU 4 秒完成时 CPU 仍在
  processing，CPU 随后返回 `SPEAKER_00/SPEAKER_01` 两个说话人；Mac 无 HF token
  使用本地缓存完成 diarization。证据见
  [Rust 转正与多 Worker 第一档](docs/program/20261207-rust-promotion-and-worker-lanes.md)。
  独立隔离复审仍 pending，不写成 accepted。
  Tray 的 IPC/CLI 已在真实 Windows 验证；Tray GUI 已在 2026-12-05 的隔离实机会话
  通过（含高 DPI 菜单清晰度与 Pause/Resume/Stop/Quit UI 点击审计）。图标颜色按
  idle=绿、working=蓝、loading=橙、paused=灰、asleep=浅灰、stop_requested=红；
  Desktop 模式会同时创建 Startup 与桌面 `stt-hub Tray` 快捷方式，Quit UI 后可双击重开。
- Windows 生命周期已收口：安装器默认离线使用本地模型缓存（`-AllowModelDownload`
  显式切换下载），`-Force` 重装会停旧进程并清理旧形态快捷方式/服务，支持
  Desktop↔Service 切换；卸载默认删除全部 stt-hub 快捷方式、凭据、运行时与 state，
  保留 `data`/`logs`，`-Purge` 才删除安装目录，安装目录外的模型缓存始终保留。
  默认缓存位于安装目录内，因此 `-Purge` 会一并删除默认模型缓存。

## 快速开始

当前面向内部 Homelab，**没有通用安装器**；不要把它当成一条已验证的跨平台安装命令。
按目标环境选择：

- NAS Server + NATS：[Rust 部署手册](docs/deploy-playbook.md)
- 历史 J8/Python 现场记录：[旧 runbook](docs/program/runbook-nas-deploy.md)
- Worker 环境与模型 pin：[WhisperX pin](docs/program/whisperx-pin.md)
- Windows Worker 安装器草案：[deploy/windows/README.md](deploy/windows/README.md)
  （隔离结构已验证，**真实干净机 gate 仍 pending**）
- Windows 分发包构建：`python scripts/build_windows_bundle.py`，输出
  `dist/stt-hub-worker-<version>.zip`（部署 bundle，不是离线 exe）
- Windows 卸载：`.\uninstall.ps1`（默认保留数据与日志）；`-Purge` 彻底删除安装目录
- 运维与回滚边界：[operations](docs/operations.md)

最小请求：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/transcriptions \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Idempotency-Key: recording-001' \
  -F 'file=@sample.wav' \
  -F 'model=whisperx-large-v3' \
  -F 'diarize=true'
```

## 文档

- [权威开发入口](docs/program/README.md)
- [ADR-0002：NAS + Server/Worker + JetStream](docs/decisions/0002-nas-jetstream-server-worker.md)
- [ADR-0004：API-first 与 Worker Agent/Tray](docs/decisions/0004-api-first-product-and-worker-agent-ux.md)
- [ADR-0005：编程语言与运行时选择](docs/decisions/0005-language-and-runtime-selection.md)
- [ADR-0006：Worker 空闲退出与按需唤醒](docs/decisions/0006-worker-idle-exit-and-wake.md)
- [ADR-0007：能力 lane 与多 Worker 第一档](docs/decisions/0007-worker-capability-lanes.md)
- [Rust 转正与多 Worker 第一档](docs/program/20261207-rust-promotion-and-worker-lanes.md)
- [PRD](docs/program/prd.md)、[冻结契约](docs/program/contracts.md)、[public API](docs/api.md)
- [状态账本](docs/program/status.md)、[执行计划](docs/program/execution-plan.md)
- [里程碑](docs/roadmap.md)、[运维边界](docs/operations.md)
- [Agent 协作与发布治理](docs/agents/README.md)

许可证 [GPL-3.0-only](LICENSE)，第三方许可见 [licensing](docs/licensing.md)。
