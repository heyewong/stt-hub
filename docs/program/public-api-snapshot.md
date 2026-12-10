# Public API / schema 快照（J0，2026-09-13）

- 来源：当前 `src/stt_hub/` 实现（非 `docs/api.md` 的历史样例）。
- 性质：B01 的"公共基线"事实快照，不是新协议设计；J1 在此之上做规范映射。
- 依据：`src/stt_hub/contracts.py`、`src/stt_hub/server/app.py`、
  `src/stt_hub/server/intake.py`、`src/stt_hub/openai_compat.py`、
  `src/stt_hub/server/errors.py`、`src/stt_hub/server/auth.py`。

## 1. HTTP Surface

所有 Job 路由要求 `Authorization: Bearer <token>`（`clients.token_hash` 查表 +
`hmac.compare_digest`，owner scope 由 store 的 `get_job_for_client` 强制）。

| 方法 | 路径 | 作用 | 认证 |
| --- | --- | --- | --- |
| POST | `/v1/transcriptions` | canonical create（multipart upload） | client bearer |
| POST | `/v1/audio/transcriptions` | OpenAI-compatible **async** create | client bearer |
| POST | `/v1/speech_to_text` | J10 MiniMax-style **sync** compatibility profile | client bearer |
| POST | `/v1/transcriptions/from-url` | canonical URL 源（facade 自行受控下载） | client bearer |
| POST | `/v1/transcriptions/from-object` | canonical Garage 对象源 | client bearer |
| GET | `/v1/transcriptions` | 列表，`status`/`limit`/`cursor` | client bearer |
| GET | `/v1/transcriptions/{job_id}` | canonical Job 文档 | client bearer |
| POST | `/v1/transcriptions/{job_id}/cancel` | 取消（reliable / best-effort 两路） | client bearer |
| GET | `/v1/transcriptions/{job_id}/result` | canonical result JSON | client bearer |
| GET | `/v1/transcriptions/{job_id}/artifact/{artifact}` | `json`/`txt`/`srt` | client bearer |
| GET | `/healthz` | 存活 | 公开 |
| GET | `/readyz` | readiness 分解 | 公开 |
| GET | `/metrics` | 指标 | 公开 |

- 列表 `limit` 默认 50，范围 1..100；`cursor` 不透明。
- 请求 id：入站 `X-Request-ID` 仅当匹配 `^[A-Za-z0-9._-]{1,64}$` 才回显，否则生成 `req_` id。
- `artifact` 未知值 → `400 invalid_request`。
- 结果内容按保留窗（默认 30 天）保存；到期后 `/result` 与 `/artifact/*` 返回 404，
  Job 行仍可查询。STT-Hub 不是长期归档系统，调用方应在窗口内取走并自行持久化。

## 2. 公共状态与迁移（C01）

六状态：`queued` / `submitting` / `processing` / `completed` / `failed` / `cancelled`。
终态不可逆。

| 源 | 合法目标 |
| --- | --- |
| queued | submitting, cancelled |
| submitting | queued, processing, failed, cancelled |
| processing | processing, completed, failed, cancelled |
| completed / failed / cancelled | （无） |

取消语义（现状）：
- `queued`/`submitting` → 可靠取消，同事务退休 outbox 命令，之后无法再 submit；
- `processing` → best-effort，本地记录决定并丢弃迟到观测（上游无 cancel 端点，
  上游请求仍会继续运行，属已记录限制）；
- 已 `cancelled` → 200 幂等，返回原 `cancelled_at`；
- `completed`/`failed` → `409 invalid_state`。

## 3. 幂等（C01）

- `(client_id, Idempotency-Key)` + canonical `request_fingerprint` 唯一对应 Job。
- 同内容并发/重启/完成后返回同一 Job；同 key 不同内容 → `409 idempotency_conflict`。
- 无 key 可创建新 Job；失败/cancelled Job 不原地重试，需新 key 新 Job。
- 指纹序列化：`contracts.canonical_json`（sort_keys、紧凑分隔、ensure_ascii=False）。

## 4. 请求选项

canonical：`file`、`model`、`language`、`diarize`、`min_speakers`、`max_speakers`、
`metadata`。
OpenAI async：`file`、`model`、`language`、`diarize`、`response_format`、
`timestamp_granularities[]`。

J10 speech profile：`file`、`model`、`language`、`diarize`、`min_speakers`、
`max_speakers`、`metadata`、`response_format=verbose_json`、
`timestamp_level=sentence`、`stream=false`；同步等待有界，终态映射不创建第二 Job。

- `metadata`：可选 JSON **object**，UTF-8 编码后 ≤8192 字节；回显在每个 Job 文档中
  （客户端记账用途，非正文）。

- `response_format` ∈ {`json`(默认), `verbose_json`, `text`, `srt`}；其余 `400 invalid_request`。
- `timestamp_granularities[]` ∈ {`segment`, `word`}；**`char` → `400 unsupported_option`**
  （M2 `return_char_alignments` 属未来范围）。
- `model` ≤128 字符，`language` ≤32 字符。
- `min_speakers`/`max_speakers`：可选正整数，范围 1..1000；同时给出时须 `min ≤ max`。
- 上传上限 `max_upload_bytes` = 262,144,000；URL 上限 `max_url_bytes` = 2,147,483,648。

## 5. 错误 envelope（C01）

`{"error": {"code", "message", "retryable", "request_id"}}`。

| code | HTTP | retryable |
| --- | --- | --- |
| unauthorized | 401 | false |
| forbidden | 403 | false |
| not_found | 404 | false |
| invalid_request | 400 | false |
| unsupported_option | 400 | false |
| payload_too_large | 413 | false |
| idempotency_conflict | 409 | false |
| invalid_state | 409 | false |
| upstream_unavailable | 502 | true |
| upstream_timeout | 504 | true |
| upstream_failed | 502 | false |
| source_unreachable | 502 | true |
| storage_full | 507 | false |
| internal_error | 500 | false |

`message` 永不含 URL/token/路径/正文。`STATUS_TO_CODE` 覆盖路由层 404/405/415/422/503。

## 6. Job 文档暴露字段

公共 Job 视图暴露 `id`、`status`、`progress`、`created_at`/`updated_at` 等，
以及 `upstream` 子对象——**仅** `provider`（当前硬编码常量 `"nyralei"`）与
`request_id`（`jobs.upstream_request_id`，非字符串时为 null）。
`upstream_phase`、`reconcile_after`、`last_observed_at`、`upstream_status_json`
等内部列**不作为公共 status 暴露**。

> J1 动作：`upstream.provider="nyralei"` 是 C01 明确要求列入兼容表的字段
> （允许历史/null/弃用，但不伪造 Nyralei）；新链路不得继续把该常量当作真实 provider。

**progress 的诚实性缺口（实测）**：`jobs.progress` 为 `REAL NOT NULL DEFAULT 0`，
`Database.set_status(progress=None)` 不写该列，而公共 Job 视图渲染
`float(row.get("progress") or 0.0)`。因此"上游未报告进度"与"真实 0%"在公共响应中
**不可区分**，`reconciler._move_to_processing` 的注释虽声明"missing stays missing"，
但 API 层把它变成了 `0.0`。PRD §3 要求"没有真实阶段进度时不伪造百分比"。
→ J1 兼容表/协议须明确 progress 的 unknown 表示（例如省略字段/`null`），
J5 落实；本快照只记录当前实测行为，不修改它。

## 7. Canonical result（C01 / C04）

`contracts.validate_canonical_result` 校验的顶层字段：
`text`、`language`、`segments`、`alignment_precision`、`backend`、`model`、
`schema_version`（`SCHEMA_VERSION = "1"`）。

- `alignment_precision` ∈ {`none`, `segment`, `word`}（`char` 不支持）。
- segment：`text` 必需；`start`/`end` 缺失或 `null` 均表示"timing 未知"，
  **永不伪造为 0**；`speaker` 为 string 或 null。
- 未知 key 不进入 canonical 文档（显式重建）。

## 8. 源类型与安全（C04）

`SOURCE_TYPES = {upload, url, garage}`。

- `upload`：202 前 durable 落盘。
- `url`：scheme 仅 http/https；空 allowlist 拒绝一切；受控解析 + pinned transport，
  禁 `127.0.0.1`/内网/allowlist 外主机；不跟随跨跳未复验重定向。
- `garage`：默认 `passthrough` 模式只存对象身份，submit 时短期 presign；
  Worker 侧未来不得持有 Garage admin 凭据。

## 9. Schema / 版本

- DB schema 版本由 `schema_meta.version` 记录（现为 2）；迁移文件 append-only。
- canonical result `schema_version = "1"`；`jobs.result_schema_version` 默认 `'1'`。
- 尚无 internal Worker 协议版本、command schema、attempt schema（J1/J2 新增）。
