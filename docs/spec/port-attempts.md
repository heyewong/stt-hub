# worker ↔ server 内部 attempt 协议 — 移植规格

只读提取自 `stt-hub` 仓库。所有路径为相对 URL；服务端与 Worker 共用 `protocol_version="1"`。

## 1. 路由前缀

- `INTERNAL_BASE = "/internal/v1"`，`router = APIRouter(include_in_schema=False)`（不进公开 OpenAPI）。
- 常量：`PROTOCOL_VERSION="1"`、`COMMAND_SCHEMA="stt.command"`、`SMALL_JSON_MAX_BYTES=8192`、
  `SOURCE_CONTENT_PATH="/attempts/{attempt_id}/source-content"`；请求头 `X-Worker-Id`、`X-Protocol-Version`。
- 体积上限：`internal_json_max_bytes=65536`（begin/source/complete/fail）、`SMALL_JSON_MAX_BYTES=8192`（progress、worker/status）、
  `max_inline_result_bytes=1048576`、`max_result_artifact_bytes=8388608`。每个 JSON 请求体顶层**必须**带 `"protocol_version": "1"`，否则 `version_unsupported`。

来源：internal_api.py:86-97,150-156,776-1368；config.py:356-394；source_grants.py:54

## 2. 端点逐条

通用：所有 `POST` 都是 JSON body（除 `result-artifact` 是裸字节）；鉴权见 §7；错误体见 §4。

### 2.1 `POST /internal/v1/attempts/begin` — 唯一创建 attempt 的入口
- 鉴权：Worker。
- 请求体：
  - `command_id` str 必填 `^cmd_[0-9a-f]{32}$`
  - `job_id` str 必填 `^tr_[0-9a-f]{32}$`
  - `incarnation` str 必填 `^inc_[0-9a-f]{32}$`
  - `start_request_id` str 必填 `^[A-Za-z0-9._-]{1,64}$`（Worker 侧生成为 `"sr_" + uuid4().hex`）
  - `worker_id` str 必填 `^[A-Za-z0-9._-]{1,64}$`，必须等于 `X-Worker-Id`
  - `capabilities` obj 选填，键只允许 `word_timestamps`/`diarization`（bool）/`models`（str 数组），未知键即 400；
    `broker` obj **必填**：`delivery_count` int≥1、`redelivered` bool、`stream` str?、`consumer` str?
- 200 响应：`action`（`execute`|`skip`）、`attempt_id`（`skip` 时为 null）、`command_id`、`job_id`、
  `job_state`、`command_state`、`reason`（`terminal`|`replay`|`same_delivery`|`new_delivery`）；
  `action=="execute"` 时另加 `source`（不可签发则省略）与 `options`：`{diarize, min_speakers, max_speakers, model, language}`。
- 状态码：200 成功；400 `invalid_payload`（形状错、command 不属于该 job、command/job 未知、`start_request_id` 被别的 command 复用 →
  额外 `reason="start_request_id_reused_for_other_command"`）；400 `version_unsupported`；400 `capability_unsupported`（服务端已先写入
  durable failure，body 额外带 `action:"reject"`、`attempt_id`、`job_state:"failed"`、`command_state:"failed"`、`unsupported_capabilities[]`）；
  401 `unauthorized`；413 `invalid_payload`（体超限）；500 `internal_error`。**begin 不返回 409**。

来源：internal_api.py:776-872,305-344,416-469；execution_store.py:1174-1340

### 2.2 `POST /internal/v1/attempts/{attempt_id}/source` — 重新签发源授权
- 鉴权：Worker。
- 请求体：`attempt_id` 选填，若给出必须等于路径值。
- 200：`{attempt_id, source}`，`source` 字段见 §6。
- 状态码：200；400 `invalid_payload`/`version_unsupported`；401；409 `stale_attempt` 或 `terminal_job`（额外 `attempt_id`）；
  409 `source_unavailable`（无可签发 locator、无签名密钥、Garage 预签失败）。

来源：internal_api.py:875-898,555-627

### 2.3 `POST /internal/v1/attempts/{attempt_id}/source-content` — 取源字节
- 鉴权：**SourceGrant**（`Authorization: SourceGrant <token>`），不是 Worker bearer。
- 请求体：无（不读 body）。
- 200：原始字节，`Content-Type: application/octet-stream`、`Cache-Control: no-store`。
- 状态码：200；409 `source_unavailable`（grant 缺失/伪造/过期/绑定别的 attempt、`source_type` 不是 `upload`/`url`、
  locator 不可解析或路径逃逸）；409 `stale_attempt`/`terminal_job`（attempt 不再 current）。
  `source_type=="garage"` 时本路由一律 `source_unavailable`，走 presigned URL。

来源：internal_api.py:923-976,630-643,901-920；source_grants.py:126-199

### 2.4 `POST /internal/v1/attempts/{attempt_id}/progress` — 只写观测
- 鉴权：Worker。请求体：`progress` number 必填，范围 0..1；体上限 8192。
- 200：`{attempt_id, progress}`。
- 状态码：200；400 `invalid_payload`（非数字/越界）；401；409 `stale_attempt`/`terminal_job`（额外 `attempt_id`）。
- 语义：不改授权、不续 broker、不阻止 stall 判定；写 `attempts.reported_progress` + `last_activity_at`。

来源：internal_api.py:979-999；execution_store.py:1348-1386

### 2.5 `POST /internal/v1/attempts/{attempt_id}/result-artifact` — 上传结果字节
- 鉴权：Worker。请求体：**裸 canonical result JSON 字节**（无 multipart、无 base64、非 S3 直传）；客户端设
  `Content-Type: application/json`，服务端不校验该头。
- 大小：`min(settings.max_result_artifact_bytes, 8388608)`，超限 413；空体 400。
- 200：`{attempt_id, artifact_id（art_+32hex）, sha256（hex64）, size_bytes}`。
- 状态码：200；400 `invalid_payload`（空体、canonical 门禁不过）；413 `invalid_payload`；401；409 `stale_attempt`/`terminal_job`。
- 副作用：写 `results/<job_id>/<artifact_id>.json`（temp→fsync→atomic rename），并派生 `result.txt`、可选 `result.srt`；
  **此步不写数据库行**，只有 `complete` 才落 committed artifact。

来源：internal_api.py:1002-1044；execution_store.py:484-535,1509-1561,680-689

### 2.6 `POST /internal/v1/attempts/{attempt_id}/complete` — 提交 canonical 结果（幂等）
- 鉴权：Worker。请求体二选一，二者同时出现或都不出现 → 400：
  - `result`：canonical 结果文档（内联），编码后 ≤ `min(max_inline_result_bytes, 1048576)`，否则 413；
  - `artifact`：`{artifact_id: ^art_[0-9a-f]{32}$, sha256: ^[0-9a-f]{64}$, size_bytes: int≥0}` 三项必填。
- 200：`{action（accepted|already_accepted|skip）, attempt_id, job_state, command_state, status: 200}`，
  已知结果时另带 `artifact_id`/`sha256`/`size_bytes`。
- 状态码：200；400 `invalid_payload`（形状错、hash 形状错、上传文件缺失或 hash 不符 → "uploaded result artifact is unavailable"）；
  409 `stale_attempt`；409 `terminal_job`；409 `conflict_result`（同一 attempt 已 committed 且 sha256 不同）；413。
- 提交顺序固定：字节先落盘 → 一个短事务写 artifact 行 + Job 结果列 + command 结算 + attempt `done`。

来源：internal_api.py:1047-1120；execution_store.py:1394-1508,1564-1608,1618-1691

### 2.7 `POST /internal/v1/attempts/{attempt_id}/fail` — 报告失败并分类
- 鉴权：Worker。请求体：`error_class` str 必填；`message` str 选填（默认 ""）；体上限 65536。
- 三类分支：
  - `error_class=="delivery_exhausted"` → `settle_exhausted`（按 attempt 的 command），200 `{action: accepted|skip, ...}`；
  - 永久类 `{unsupported_option, capability_unsupported, invalid_input, source_unavailable, model_load_failed}` →
    200 `{action:"accepted", attempt_id, job_state:"failed", command_state:"failed", status:200}`；
  - 其余（瞬时）→ **不写任何状态**，200 `{action:"retry", retryable:true, attempt_id, job_state:null, command_state:null}`
    （先校验 current，非 current 则 409）。
- 状态码：200；400 `invalid_payload`/`version_unsupported`；401；409 `stale_attempt`（attempt 未知或已非 active）；
  409 `terminal_job`（Job 已终态）。公开错误码映射：`unsupported_option|capability_unsupported→unsupported_option`、
  `invalid_input→invalid_request`、`source_unavailable→source_unreachable`、`model_load_failed→upstream_failed`。

来源：internal_api.py:1123-1190,176-199；execution_store.py:1809-1877,1955-2033

### 2.8 `POST /internal/v1/worker/status` — 心跳/观测
- 鉴权：Worker。请求体：`worker_id` 必填（=header）、`incarnation` 必填 `^inc_`、`phase` 必填
  （`loading|idle|working|error`）、`capabilities` 选填、`current_command_id` 选填 `^cmd_`、
  `reported_progress` 选填 0..1（**只做形状校验，不写 attempts**）、`error_class` 选填 `^[a-z][a-z0-9_]{0,63}$`
  （`phase=="error"` 时必填）、`gpu` 选填 `{vram_free_bytes?, vram_total_bytes?}`；体上限 8192。
- 200：`{worker_id, incarnation, phase, last_seen_at, current_command_id}`。
- 状态码：200；400 `invalid_payload`；400 `version_unsupported`；401。
- 语义：只 upsert 一行 `worker_observations`；不授权、不续期、不改 Job/command/attempt，不构成 ACK/NAK 理由。

来源：internal_api.py:1193-1259,1267-1279；execution_store.py:2140-2229

### 2.9 `GET /internal/v1/commands/{command_id}` — 崩溃恢复只读查询
- 鉴权：Worker。无请求体，`command_id` 必须匹配 `^cmd_[0-9a-f]{32}$`。
- 200：`{command_id, job_id, command_state, job_state, action（skip|execute）, current_attempt_id|null,
  accepted_result: {attempt_id, artifact_id, sha256, size_bytes}|null, attempts: [{attempt_id, state, worker_id, incarnation, created_at}]}`。
- 状态码：200；400 `invalid_payload`（id 形状错或 command 不存在）；401。
  `action=="skip"` 当 command 已终态或 Job 已终态；`accepted_result` 从 history 倒序找已 committed artifact。

来源：internal_api.py:1282-1345

## 3. attempt 状态机

- 状态集合：`active | superseded | done | failed`；终态 = `superseded|done|failed`。
- 允许转移：∅→`active`（begin）；`active`→`superseded`（新 begin 覆盖）；`active`→`done`（result commit）；
  `active`→`failed`（`fail_attempt` 永久类，或 `settle_exhausted`）。终态不再转出。
- "current" 定义：attempt 存在且 `state=="active"`、是其 command 的唯一 active attempt、且 Job 非终态。
  **没有时间比较**。
- 重复 begin 语义（判定顺序不可重排）：
  1. command 或 Job 已终态 → `action="skip"`，**不建 attempt 行**，`reason="terminal"`；
  2. `(worker_id, incarnation, start_request_id)` 重放 → 返回同一 `attempt_id`，`reason="replay"`；
     若该 id 属于别的 command/job → 400 `invalid_payload`；
  3. 已有 active attempt 且 `worker_id`+`incarnation` 相同、且记录的 `broker_delivery_count`/`broker_redelivered`
     **完全相等** → 复用该 attempt，`reason="same_delivery"`；
  4. 否则 → 同一事务里把旧 active 置 `superseded` 并插入新 active，`reason="new_delivery"`。
  **所以同一 job 会产生第二个 attempt**：只要 broker 重投递的 `delivery_count` 变了（或 incarnation 变了）。
  数据库 partial unique index `attempts_one_active_per_command` 保证同时最多一个 active。
- 租约：**不存在**。代码明确"没有 lease/expiry 列、没有时钟输入、没有超时接管、没有重试/延迟队列/调度器/后台扫描"。
  租约时长与续期方式：**未找到（设计上不存在），需确认**——不要移植定时器。唯一带 TTL 的凭据是 source grant：
  默认 `source_grant_ttl_seconds=300`，续期方式 = 重新调用 `POST /attempts/{id}/source`。
- "租约过期后服务端怎么处理"：**未找到**——服务端不会因超时改变 attempt 状态；只有新的已认证 `begin`（重投递）才能 supersede。
  stall 判定在 Worker 侧（`stall_timeout_seconds=1800`，`heartbeat_interval_seconds=10`），结果以 `pipeline_stalled` 走 `fail`（瞬时）。

来源：execution_store.py:11-32,127-150,1104-1203,1204-1340,986-1005；internal_api.py:1123-1174；worker/config.py:76-96

## 4. 幂等

- **可安全重复**：`begin`（按 `start_request_id` 或相同 delivery facts 幂等）；`complete` 内联分支（同 sha256 重复提交 →
  200 `already_accepted`）；`worker/status`（单行 upsert）；`commands/{id}`（纯读）；`progress`（current 期间重复写同值无害）；
  `fail` 的瞬时类（每次 200 `action="retry"`，不落状态）。
- **会 409**：`complete` 同 attempt 不同 sha256 → `conflict_result`；任何写路由对已 superseded/done/failed 的 attempt →
  `stale_attempt`；对已终态 Job → `terminal_job`；`source`/`source-content` 对非 current attempt → `stale_attempt`/`terminal_job`；
  `fail` 永久类**第二次**调用 → `stale_attempt`（attempt 已 failed）或 `terminal_job`，不是 200。
- `result-artifact` 每次调用生成**新** `artifact_id`（不复用），重传安全但必须用最后一次返回的 id/hash 去 `complete`。
- 错误体形状（内部 API 专用词汇，11 个码：`unauthorized, version_unsupported, capability_unsupported, invalid_payload, stale_attempt, terminal_job, already_accepted, conflict_result, source_unavailable, broker_pressure, internal_error`）：
  ```json
  {"error": {"code": "...", "message": "<固定文案>", "retryable": false, "request_id": "..."},
   "attempt_id": "...", "job_state": "...", "command_state": "...", "action": "...", "...": "..."}
  ```
  `extra` 字段**平铺在顶层**，不在 `error` 里。响应头带 `X-Request-Id` 与 `X-Internal-Error: <code>`。
  HTTP 状态映射：`unauthorized→401`、`version_unsupported|capability_unsupported|invalid_payload→400`（超限时同码 413）、
  `stale_attempt|terminal_job|conflict_result|source_unavailable→409`、`broker_pressure→503`、`internal_error→500`。

来源：internal_api.py:103-148,237-276,713-762；execution_store.py:1650-1691

## 5. 结果回传

- 形式：**裸字节 POST**（`application/json` 语义），非 multipart、非 JSON+base64、非 S3 直传、无 presigned 上传 URL。
- 两步：`result-artifact` 落盘拿 `{artifact_id, sha256, size_bytes}` → `complete` 用 `artifact` 引用提交；
  小结果（≤1 MiB）可跳过第一步，直接 `complete` 内联 `result`。
- artifact 名字取值：canonical 文件固定 `result.json`（路径 `results/<job_id>/<artifact_id>.json`）；
  派生文件 `result.txt` 与可选 `result.srt` 由**服务端**从同一 canonical 文档渲染，Worker 不上传。
- 大小限制：artifact 8 MiB（`MAX_RESULT_ARTIFACT_BYTES` 与 settings 取小）；内联 1 MiB；`complete`/`fail` JSON 体 64 KiB。
- 服务端会重算 locator（由 `job_id` + `artifact_id`），并校验磁盘字节的 sha256；不符即 400，不信任请求里的路径。

来源：internal_api.py:1002-1120；execution_store.py:512-535,1509-1608；worker/harness.py:691-724

## 6. source 下发

**两者都有**，由 `job.source_type` 决定（`source_type` 不在 `c.SOURCE_TYPES` 时回落 `"upload"`）：

| source_type | 下发内容 | Worker 取字节方式 |
|---|---|---|
| `upload` / `url` | `content_url = "/attempts/{id}/source-content"` + `authorization.token` | POST 该路径，头 `Authorization: SourceGrant <token>`，服务端流字节 |
| `garage` | `presigned_url` + `presigned_expires_at`（服务端自己的凭证签名，TTL 同上） | 直接 GET/POST 对象存储 URL，不带 Worker 凭据 |

`source` 文档字段：`source_type`、`attempt_id`、`expires_at`、`identity{sha256, size_bytes}`、
`authorization{scheme:"source-grant", token, expires_at}`，再加 `content_url` **或** `presigned_url`。
- `identity.sha256` 是**locator JSON 文本**的 sha256，不是媒体字节的 hash——不要拿它校验音频。
- 客户端优先级：`presigned_url` 存在则用之，否则 `content_url`（两者不会同时出现）；grant 绑定 `(job_id, attempt_id, source_type)`，
  `verify` 只校验 `att` 与过期时间；过期/伪造 → 409 `source_unavailable`（Worker 的刷新触发器）。

来源：internal_api.py:555-627,875-976；source_grants.py:54,126-199；worker/client.py:291-329

## 7. 鉴权

- 内部 API 与公开 API 凭据**不同**，且不共用解析路径：
  - 内部：`X-Worker-Id: <worker_id>`（必须与配置值常量时间相等）+ `Authorization: Bearer <worker_token>` +
    `X-Protocol-Version: 1`。未配置 `worker_token` 时 fail-closed 拒绝一切。先验身份后验版本。
  - 公开：`Authorization: Bearer <client token>` → sha256 查 `clients.token_hash`；无 worker 分支。
  - 取源字节：第三种凭据 `Authorization: SourceGrant <token>`（HMAC 签名，密钥 `source_grant_secret`，未设则回落 `worker_token`）。
- header 名字相同（都叫 `Authorization`），靠 `X-Worker-Id` 与 `/internal/v1` 前缀区分；`auth.py` 里**没有** worker token 逻辑，内部鉴权只在 `internal_api.authorize_worker`。
- 401 统一 `WWW-Authenticate: Bearer realm="stt-hub"`（公开侧）；内部侧只回 `error.code="unauthorized"`。

来源：internal_api.py:305-357,92-93；auth.py:1-20,47-60,81-128；source_grants.py:110-122

## 8. Rust 实现必须注意的 3 个坑

1. **`broker.delivery_count`/`redelivered` 必须原样上报，`start_request_id` 必须每次 begin 新生成**：这两组字段是
   `begin` 的幂等/覆盖判据（`_delivery_matches` 只比这两个值）；报错或漏报会把同一次投递判成 `new_delivery`，服务端把旧
   `active` attempt 置 `superseded` 并新建第二个 attempt，旧 attempt 之后的 `progress`/`complete` 全部变 409 `stale_attempt`。
2. **错误体不是纯 `{"error":...}`，终态判定必须读顶层 `job_state`/`command_state`**：`extra` 被平铺到顶层；
   `begin` 的 `capability_unsupported` 还带 `job_state:"failed"`、`command_state:"failed"`、`action:"reject"`，
   Rust 端要按"终态优先"把这些 4xx 当成 ACK（永久失败）而不是 NAK 重投，否则能力不匹配会无限重投。
3. **没有租约，且 `result-artifact`→`complete` 是两段式且 locator 服务端重算**：不要实现 expiry/takeover 定时器（服务端无
   `*_expires_at` 列、无时钟输入）；`complete` 的 `artifact` 分支必须回传上传返回的 `sha256`/`size_bytes`，locator 由服务端用
   `(job_id, artifact_id)` 重算，hash 不符是 **400 `invalid_payload`**（需重传）而非 409，不要把它当成 `stale_attempt` 去重投整条流水线。

来源：execution_store.py:1165-1171,1204-1340,1564-1608,29-32；internal_api.py:713-762,818-846；worker/harness.py:441-483,794-830
