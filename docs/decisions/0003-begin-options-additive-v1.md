# ADR-0003：per-request 执行选项经 begin 响应下发（v1 加法）

- 日期：2026-09-14
- 状态：**APPROVED（lead 决策：B10 复审的「方案 B」；本批实现并需增量复审）**。
  这不是用户级架构变更，也不改变 ADR-0002 的拓扑/冻结边界。
- 触发：B10 独立复核 issue **B10-R1-01**（`docs/reviews/program/b10-826753a-r1.md`
  §「第 6 项裁决」）与 J8 遗留批次任务清单（`docs/program/status.md`）。
- 影响面：`src/stt_hub/server/internal_api.py`（begin 响应）、
  `src/stt_hub/worker/{harness,backends,whisperx_backend}.py`；
  文档 `protocol-v1.md`、`public-compat-table.md`、`whisperx-pin.md`。

## 问题

public API 接受 `min_speakers`/`max_speakers`（并据其推导 `diarization` 能力需求、
写入 fingerprint 与 Job 文档），但数值**到不了 backend**：protocol v1 的 command 体
（§2）不含数字边界，Worker 只用自己的 `STT_HUB_WHISPERX_MIN/MAX_SPEAKERS`（真机 1/10）。
于是"请求恰好 3 个说话人"会静默按 Worker 配置执行，客户端**没有任何信号**——这既是
C01「speaker options」契约的缺口，也违反 PRD §2「不得静默丢弃」。

## 决策

采纳**方案 B：内部协议的加法扩展**（不做"直接 400 拒绝"——那会破坏已文档化的公开契约）。

1. **数字放在 `begin` 响应，不放 command 消息。** JetStream command 体保持 §2 的最小
   路由元数据（J1 的本意：消息只含 schema/version/command_id/job_id/source_type/
   capabilities/model/language）。`begin` 200 响应在 `action="execute"` 时新增**可选**
   `options` 对象，取自 Job 行：
   `{"diarize": bool, "min_speakers": int|null, "max_speakers": int|null,
     "model": str|null, "language": str|null}`。
2. **纯加法，`protocol_version` 不变（仍为 `"1"`）。** 旧 Worker 忽略未知字段；旧 Server
   不发送该字段，新 Worker 回退到自身配置。`X-Protocol-Version: 1` 的协商语义与
   `version_unsupported` 拒绝路径**逐字不变**（有回归测试）。
3. **请求值优先，env 仅作缺省回退。** Worker 把 `options` 传入 `BackendRequest`
   （新增 `min_speakers`/`max_speakers` 字段）；WhisperX adapter 逐字段解析：
   请求给了就用请求值，没给才用 `WhisperXConfig` 的配置；两者在同一次 diarization 上
   矛盾时（只可能由"一侧来自请求、另一侧来自回退"产生，Server 已拒绝 `min > max` 的请求）
   **丢弃冲突的回退值**，而不是覆盖请求或抛错。
4. **`diarize=false` 不做说话人。** 无 diarization 能力需求时（即请求未点名任何
   speaker 选项）`BackendRequest.diarize` 为 false，backend 不调用 diarizer、结果
   `speaker` 为 `null`。注意 §6.5 的冻结映射不变：`min_speakers`/`max_speakers` 仍然
   **隐含** `diarization` 能力需求（worker 不支持 → durable
   `failed(unsupported_option)`），所以"点名了边界"的请求依旧被视为要求说话人标签。

## 为什么不选其他方案

- **A：公开声明"边界只是能力/审计提示"，对数字返回 `400 unsupported_option`。**
  不再是"接受但忽略"的静默，但会让**已经文档化并被实现接受**的公开选项由 keep 变成
  拒绝，属 public 语义收紧；lead 明确不采纳。
- **把数字塞进 command 消息（协议 v2）。** 需要新的版本协商与旧 publisher/consumer
  兼容矩阵，扩大 broker 消息面，且与 J1 "消息最小" 的意图相悖；收益与 v1 加法相同。
- **继续只用 Worker env。** 客户端无信号，缺口保留，不满足本批目标。

## 兼容性与验证

- **public 语义不变**：六状态、幂等/fingerprint、error envelope、result schema、
  OpenAPI、base 路径均未改；`min_speakers`/`max_speakers` 的接受/校验/回显不变。
- **拓扑不变**：无第二队列/lease/DLQ/第二消费者；`begin` 仍走既有 internal HTTP。
- **可失败回归**（本批新增，回退修复即失败）：
  - `tests/server/test_internal_api.py`：public create（`diarize=true,min=3,max=3,
    language=zh`）→ begin 响应 `options` 为 3/3；无边界时为显式 `null`；
    协议版本仍为 `"1"`，v2 头仍 `version_unsupported` 且不带 `options`；
    command 体**不含**数字（消息仍最小）。
  - `tests/worker/test_harness.py`：begin `options` → `BackendRequest.min/max` 原值；
    无 `options`（旧 Server）时行为与修复前一致（None + 能力推导 diarize）；
    `diarize=false` 无边界时无数字；畸形值退化为缺省而非编造。
  - `tests/worker/test_whisperx_backend.py`：请求 3/3 时 pipeline 实际收到 3/3（胜过
    env 的 1/10）；请求无边时用 env；请求与 env 冲突时请求胜出。
  - `tests/integration/test_worker_e2e.py`：真实 JetStream + 真实 Server 进程上，
    3/3 经 `begin` 到达 backend 的 `BackendRequest`。

## 边界与后续

- 本 ADR 只覆盖**数值边界**。`J6-R1-04`（`alignment_precision="word"` 的诚实性/word
  数组）与 `word_timestamps` 是否升为硬需求不在本决策内。
- `options` 的 schema 若未来需要 `word_timestamps` 等更多字段，仍按同一"v1 可选加法"
  规则扩展；任何**语义**变更（例如让 `diarize=false` 取消能力需求）需要新的 decision。
