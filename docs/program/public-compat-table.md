# Public v1 兼容映射表（J1 冻结设计）

- 包：J1 / R0；验收：B02 设计映射；日期：2026-09-13。
- 前置：J0 accepted（集成 `7a6c383`）。基线见 [baseline](baseline.md)、
  [public API 快照](public-api-snapshot.md)、[reuse-inventory](reuse-inventory.md)。
- 配套：[protocol v1](protocol-v1.md)、[schema 设计](schema-design.md)、
  [PRD](prd.md)、[冻结契约](contracts.md)、[验收矩阵](acceptance-matrix.md)。
- 性质：**设计冻结**，不是实现。本文只规定 public v1 每个字段/行为的处置与 J5 动作；
  不改 `src/`、`tests/`、`deploy/`。本包不运行新测试，也不宣称 J5 已实现。
- 术语一律以 [protocol v1](protocol-v1.md) §0 为准：`job_id`/`command_id`/`attempt_id`/
  `start_request_id`/`delivery_count`/`redelivered`/`dispatch_attempts`（旧 facade 计数）。

## 0. 范围与不变式

覆盖 [public API 快照](public-api-snapshot.md) 的全部 public surface：HTTP 路由、Job 文档
字段、`upstream` 子对象、状态与转移、取消语义、error envelope 与 14 个错误码、
result/artifact schema、source types、cursor/limit、以及全部请求选项（含 `metadata`）。

三条不变式（C01，任何行都不得违反）：

1. **不放宽也不改变冻结语义**：C01 允许的是「历史保留 / 返回 null / 弃用 / 移出公共面」，
   **不是**把新链路的数字或身份伪装成旧字段的值（尤其不得伪造 Nyralei）。
2. **不新增原 Job retry**：失败/取消的 Job 不原地重试；再执行 = 新 Job + 新 key（C01）。
3. **计数隔离**：`dispatch_attempts`（旧 facade 投递次数）与 protocol v1 §0 的
   `command_id`/`attempt_id`/`delivery_count` 三个计数永不互相冒充（C02、baseline §9.2）。

## 1. 处置分类

| 处置 | 含义 | 允许的值/行为变化 |
| --- | --- | --- |
| `keep` | 字段、状态码、形状与语义都不变 | 无 |
| `keep-semantics-change` | 字段/形状保留，语义按 PRD 变更 | 只按 PRD §3/§9 明文变更；须有断言 |
| `deprecate-null` | 字段保留在响应中，但新链路写 `null`（或不再增长），标注弃用 | 不得伪造一个假值 |
| `historical-readonly` | 只在查询/回放旧数据时出现真实历史值 | 新写入不得再产生该值 |
| `out-of-scope` | 不属于 Alpha public v1（未来范围/仅 internal） | 不得出现在 public OpenAPI 契约中 |

约定：**「新 Job」= 由新 Server/Worker 链路创建的 Job；「历史 Job」= 迁移前已 durable 的 Job。**

## 2. HTTP 路由

| 项目 | 当前实测形状（快照 §1） | 处置 | 理由 | J5 实现动作 |
| --- | --- | --- | --- | --- |
| `POST /v1/transcriptions` | multipart canonical create，client bearer | keep | C01 保留 Job ID/owner scope；PRD §2 必须项 | 路由保留，只把写路径从旧 dispatcher 换到新 store/outbox |
| `POST /v1/audio/transcriptions` | OpenAI-compatible **async** create | keep | C01；PRD §2 必须项 | 保留；不得新增同步模式（PRD §2 后续） |
| `POST /v1/speech_to_text` | MiniMax-style sync compatibility profile（J10） | keep-semantics-change | ADR-0004；首个真实 consumer 入口，复用 canonical async core | 新增受控 validation/translation/有界等待/response mapping；不新建 Job/队列/推理路径 |
| `POST /v1/transcriptions/from-url` | canonical URL 源（受控下载） | keep | C01；C04 | 保留受控下载与 allowlist 语义 |
| `POST /v1/transcriptions/from-object` | canonical Garage 对象源 | keep | C01；C04 | 保留对象身份语义，见 §9 |
| `GET /v1/transcriptions` | 列表，`status`/`limit`/`cursor` | keep | C01 保留 cursor | 保留响应 `{"data", "next_cursor"}` |
| `GET /v1/transcriptions/{job_id}` | canonical Job 文档 | keep | C01 | 保留；字段处置见 §3 |
| `POST /v1/transcriptions/{job_id}/cancel` | 取消（reliable / best-effort） | keep | C01；C05 | 保留两路语义，见 §5 |
| `GET /v1/transcriptions/{job_id}/result` | canonical result JSON | keep | C01 result API | 保留；读取仍校验 hash（C04） |
| `GET /v1/transcriptions/{job_id}/artifact/{artifact}` | `json`/`txt`/`srt` | keep | C01 artifact API | 保留三种制品与 `srt` 可选语义 |
| `GET /healthz` | 存活，公开 | keep | C05 健康分离 | 保留 |
| `GET /readyz` | readiness 分解，公开 | keep | C05；PRD §7 | 保留分解形状；检查项改为 DB/storage/intake/publisher/broker（J5/J7） |
| `GET /metrics` | 指标，公开 | keep | C05；PRD §7 | 保留；指标标签不得新增 secret/私有路径（B12） |
| 未知 `artifact` 值 | `400 invalid_request` | keep | 快照 §1 | 保留 |
| `POST /internal/v1/attempts/*`、`GET /internal/v1/commands/{command_id}` | protocol v1 §3 | out-of-scope | 协议 §3「不属于 public v1」 | **不**加入 public 路由/OpenAPI；client/operator 凭据不得访问（C03） |
| `webhook_deliveries` 对应的事件推送/重投 | 表已存在但无 public 路由 | out-of-scope | PRD §2 后续 webhook；baseline §3 | J2 保留旧表、不接新执行链路；Alpha 不新增 webhook 端点 |
| `Authorization: Bearer` + owner scope | `token_hash` 查表 + `hmac.compare_digest` | keep | C01 owner scope；C03 权限分离 | 保留；`/internal/*` 用独立 Worker 身份（协议 §3） |
| `X-Request-ID` 回显 | 匹配 `^[A-Za-z0-9._-]{1,64}$` 才回显，否则生成 `req_` | keep | 快照 §1；错误 envelope 依赖它 | 保留同一规则与生成前缀 |

## 3. Job 文档字段

响应形状为 `_job_view` 实测字段（快照 §6）。

| 字段 | 当前实测形状 | 处置 | 理由 | J5 实现动作 |
| --- | --- | --- | --- | --- |
| `id` | `tr_` + 32 hex | keep | C01 保留 Job ID | 保留；迁移不得改历史 id |
| `object` | 常量 `"transcription"` | keep | 快照 §6 | 保留 |
| `status` | 六状态之一 | keep | C01；PRD §3 | 保留集合不变；语义见 §4 |
| `progress` | `float(row.get("progress") or 0.0)`，未报告与真实 0% 不可区分 | keep-semantics-change | **PRD §3「不伪造百分比」**；J0 §9.6；协议 §12 | 未报告渲染 `null`，见 §6.2；同步修正现有 e2e 的 `progress == 0.0` 断言 |
| `source` | `{type, filename, size_bytes, sha256}`（+类型附加） | keep | C01；C04 | 保留；见 §9 |
| `model` | string 或 null | keep | C01 model option | 保留；Worker 请求的 model 必须真实传给 backend（C06 能力诚实） |
| `language` | string 或 null | keep | C01 language option | 保留 |
| `diarize` | bool | keep | C01 diarize option；PRD §2「不得静默丢弃」 | 保留；无能力时 durable `failed(unsupported_option)`，不降级（协议 §11） |
| `min_speakers` | int 或 null | keep | C01 speaker options | 保留，语义不变；**数值经 `begin` 响应的 `options` 下发并生效于 backend**（B10-R1-01，协议 §3/§4/§11，[ADR-0003](../decisions/0003-begin-options-additive-v1.md)），不再是"接受但数值不到 backend" |
| `max_speakers` | int 或 null | keep | C01 speaker options | 保留，语义不变；同 `min_speakers`（经 begin `options` 下发，请求值优先于 Worker 配置） |
| `metadata` | JSON object，回显，≤8192 字节 | keep | C01；快照 §4 | 保留；继续参与 fingerprint，且不得进入日志/metrics/broker 消息（C05、协议 §2） |
| `dispatch_attempts` | `int(row.get("dispatch_attempts") or 0)` | keep-semantics-change（字段保留，值对新 Job 恒 `0`，**不是** null；与 §6.3 一致） | C02 计数隔离；baseline §9.2；协议 §0 | 新 Job 恒为 `0`（不再增长）；历史 Job 返回历史只读值；**禁止**把 `delivery_count`/attempt 数写进该列，见 §6.3 |
| `upstream` | `{provider, request_id}` | deprecate-null | C01 允许历史/null/弃用；不伪造 Nyralei | 子对象保留、值按 §6.1 处置 |
| `result` | `{json, txt, srt}` locator 或全 `null` | keep | C01 result API；快照 §6 | 保留「只公示真实存在的制品」语义 |
| `error` | `{code, message, retryable}` 或 null | keep | C01 error envelope 子集 | 保留；code 限 14 个错误码，message 继续为安全摘要（C05/B12） |
| `created_at`/`updated_at` | ISO 时间戳 | keep | C01 | 保留 |
| `started_at`/`completed_at`/`cancelled_at` | ISO 时间戳或 null | keep | C01；PRD §3 取消语义 | 保留；`cancelled_at` 幂等返回原值 |
| 运行时长 / age（**非 Job 文档字段**，面板派生量） | 客户端自算 | keep（说明行，非字段映射） | PRD §7 面板按 age 展示 | 不改字段；`_job_view` 无此键；新内部观测提供真实阶段/age（J7 面板消费） |
| `upstream_phase`/`reconcile_after`/`last_observed_at`/`upstream_status_json` | 内部列，**不在响应中** | out-of-scope | 快照 §6；C05 | 继续不外露；列处置见 §6.4 |

## 4. 状态与转移

| 项目 | 当前实测形状（快照 §2） | 处置 | 理由 | J5 实现动作 |
| --- | --- | --- | --- | --- |
| 状态集合 | `queued`/`submitting`/`processing`/`completed`/`failed`/`cancelled` | keep | C01 六状态；PRD §3 | 集合不变；不新增/不删公共状态 |
| `queued → submitting` | 合法 | keep-semantics-change | PRD §3 `submitting` = 本地投递准备/等待 broker ACK | 触发点从「HTTP submit 开始」改为「publisher 取得发布权」；见 §6.4 |
| `submitting → processing` | 合法 | keep-semantics-change | PRD §3 | 触发点改为「Worker 已获 begin 授权并开始执行」（协议 §4） |
| `submitting → queued` | 合法 | keep | C02「Broker 不可达可有界缓冲」 | 保留为「尚未发布/发布失败回到待发布」；**不得**变成新的重试队列 |
| `submitting → failed` | 合法 | keep | C05 permanent failure | 保留（含能力不支持等永久失败） |
| `queued → cancelled` | 合法（可靠取消） | keep | C05；PRD §3 | 保留 |
| `submitting → cancelled` | 合法（可靠取消） | keep | C05；PRD §3 | 保留：同事务终结本地 command/outbox |
| `processing → processing` | 合法（自环） | keep | 快照 §2 | 保留为进度/观测更新 |
| `processing → completed/failed/cancelled` | 合法 | keep | C01 | 保留 |
| 终态无出边 | `completed`/`failed`/`cancelled` 无目标 | keep | C01 不可逆终态；C05 迟到不覆盖 | 保留；`jobs_idem`/终态保护继续由 store 强制 |
| broker 重投递 | 旧实现无此概念 | keep | PRD §3「重投递不回退公共 processing」 | 新 attempt 不改变已前进的 public 状态；attempt 状态只存在于 internal |
| internal `command_state`（`pending`/`sent`/`satisfied`/`failed`/`cancelled`/`exhausted`） | 无 | out-of-scope | 协议 §2/§4/§5 | **不**映射为公共状态；不得作为 `status` 取值 |
| internal `attempt_state`（`active`/`superseded`/`done`/`failed`） | 无 | out-of-scope | 协议 §4/§5；schema-design §3.2 CHECK 词表 | **不**映射为公共状态；注意 `exhausted` 是 **command** 状态，**不是** attempt 状态 |

## 5. 取消语义

| 项目 | 当前实测形状（快照 §2） | 处置 | 理由 | J5 实现动作 |
| --- | --- | --- | --- | --- |
| `queued` 取消 | 可靠：同事务退休 outbox 命令 | keep | C05「queued cancel 阻止 begin」；PRD §3 | 保留：终结 pending command，Worker begin 得 `skip` |
| `submitting` 取消 | 可靠：同事务退休 outbox 命令 | keep | C05；PRD §3 | 保留：即使已 publish，也要让 begin 看到终态并 `skip`+ACK（协议 §4/§6） |
| `processing` 取消 | best-effort，本地记录决定并丢弃迟到观测 | keep | C05；PRD §3「不承诺终止 CUDA」 | 保留；迟到 result/complete → `409 terminal_job` 且不覆盖终态（协议 §5） |
| 已 `cancelled` 再取消 | `200` 幂等，返回原 `cancelled_at` | keep | 快照 §2；C01 | 保留（store 是 `cancelled_at` 权威） |
| `completed`/`failed` 取消 | `409 invalid_state` | keep | C01 不可逆终态 | 保留 |
| 取消 webhook 重投 | 无 public 语义 | out-of-scope | PRD §2 后续 | 不进 public 契约 |

## 6. J0 §9 六项专项处理

### 6.1 `upstream.provider` / `upstream.request_id`

| 项目 | 当前实测形状 | 处置 | 理由 | J5 实现动作 |
| --- | --- | --- | --- | --- |
| `upstream.provider`（新 Job） | 硬编码常量 `"nyralei"` | deprecate-null | C01「允许兼容保留为历史/null/弃用，不伪造 Nyralei」；baseline §9.1 | 新链路返回 `null`；删除硬编码常量（`_job_view`） |
| `upstream.provider`（历史 Job） | `"nyralei"` | historical-readonly | 同上；历史回放可追溯 | 只有行本身携带旧标记时才回显；不得由代码常量推导 |
| `upstream.request_id`（新 Job） | `jobs.upstream_request_id` | deprecate-null | 同上；新链路无 Nyralei 请求 id | 新 Job 返回 `null`；`jobs_upstream` 唯一索引不再作为关联身份（J2 定替代身份） |
| `upstream.request_id`（历史 Job） | 字符串或 null | historical-readonly | 同上 | 保留真实历史值，仅查询/回放路径返回 |
| `upstream`（整字段移除） | — | 不在 J1 移除 | C01 保留既有字段；移除须走版本/兼容策略 | Alpha 内保持字段形状；移除排期见 §12 |

> 关键判定：**不得**给新 Job 编造一个「新 provider 名」或把 JetStream stream/command_id
> 填进 `upstream.provider`/`request_id`。弃用的正确表现是 `null`，不是换个假名字。

### 6.2 progress unknown（J0 §9.6，PRD §3 诚实性缺口）

| 项目 | 当前实测形状 | 处置 | 理由 | J5 实现动作 |
| --- | --- | --- | --- | --- |
| 存储（历史 facade Job） | `jobs.progress REAL NOT NULL DEFAULT 0` | keep-semantics-change | J0 §9.6；协议 §12「未报告即未知」 | 历史 Job 的 `progress` 仍读 `jobs.progress`（历史只读值，不改旧 migration） |
| 存储（新链路 Job） | — | keep-semantics-change | PRD §3「不伪造百分比」 | 新链路 Job 的 public `progress` **不**读 `jobs.progress`（该列 `NOT NULL DEFAULT 0`，对新 Job 恒为默认 `0`，无法表达 unknown），改读 `attempts.reported_progress`（可空，`NULL`=unknown；schema-design §3.2） |
| **读路径（必须显式实现）** | 当前 `_job_view` 只读 Job 行 | keep-semantics-change | J1-R1-01：不给出来源则新 Job 恒 `0.0`，§11.3 断言必失败 | store 读取时按**行级 plane** 选择来源：新链路 Job（有 `execution_commands` 行）→ 当前/最近 attempt 的 `reported_progress`（无观测 → `None`）；历史 Job → `jobs.progress`。`_job_view` 渲染该解析后的值，**不再** `or 0.0` |
| 公共视图 | `float(row.get("progress") or 0.0)` | keep-semantics-change | **PRD §3「没有真实阶段进度时不伪造百分比」**；J0 §9.6 | 未报告 → 响应 `progress: null`；真实 `0.0` → `0.0`；两者必须可区分 |
| unknown 的 public 表示 | 当前不可区分 | 定案：**`null`**（不省略字段） | 省略会与「字段被移除」混淆并破坏 OpenAPI required/optional 稳定性；`null` 是 PRD 已认可的「未知」编码（同 segment timing 诚实标记，C04） | 对解析后的值渲染（`None` → `null`），不再 `or 0.0` |
| 合法值域 | 任意实数（未校验 0..1） | keep-semantics-change | PRD §3「progress 为 0..1 的可选观测值」 | 写入侧校验 `0.0 ≤ p ≤ 1.0`（J2/J4）；读取侧对越界历史值不做伪造，按原值/或按 §12 处理 |
| 兼容影响 | 现有 e2e 断言 `body["progress"] == 0.0` | keep-semantics-change | 断言与 PRD 诚实性冲突，须随实现更新 | J5 把「queued/无观测」断言改为 `is None`，并新增「unknown ≠ 0.0」契约断言（见 §11） |

> **J1-R1-01 闭合**：新 Job 的 `progress` 来源是 `attempts.reported_progress`（可空），
> 由 `_job_view` 的**行级 plane 解析**得到；`jobs.progress` 对新 Job 不再是读取来源。
> 因此 §11.3 的 `progress is None`（无观测）与 `== 0.0`（真实 0%）两条路径**都可被观测到**，
> 不存在「新 Job 恒 0.0」的必然失败。

### 6.3 计数命名隔离（J0 §9.2 / C02）

| 名称 | 含义 | 权威方 | 处置 | J5 动作 |
| --- | --- | --- | --- | --- |
| `dispatch_attempts` | 旧 facade 的投递计数（public 兼容字段） | 旧 dispatcher | keep-semantics-change（字段保留，值对新 Job 恒 `0`，**不是** null） | 新 Job 恒 `0`；**不**再被新 publisher/Worker 写入 |
| `command_id` | 一个 Job 的一个逻辑执行命令；publish 重试用同一 ID | Server | out-of-scope（internal） | 只存在于 command/outbox/store，不进 Job 文档 |
| `attempt_id` | 一次被授权的执行 | Server | out-of-scope（internal） | 只在 `/internal/v1` 与面板（J7）出现 |
| `delivery_count` / `redelivered` | broker 对该消息的投递次数/是否重投 | JetStream | out-of-scope（internal） | 由 Worker 在 begin 上报，仅用于 attempt 决策（协议 §4） |

不变式（协议 §0）：`job_id != command_id != attempt_id`；消息投递次数 **不等于**
public `dispatch_attempts`，也 **不等于** attempt 数。J5 契约测试必须能因把
`delivery_count` 写进 `dispatch_attempts` 而失败，见 §11。

### 6.4 `submitting` 语义变更与旧观测列共存/弃用

`submitting` 从「Nyralei HTTP 结果不确定」改为「本地投递准备/等待 broker ACK」（PRD §3）。

| 项目 | 当前用途 | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| `jobs.upstream_phase` | Nyralei 阶段观测 | deprecate-null | C01 允许弃用；J0 §9.4；baseline §3 | 新 Job 不写（保持旧默认/`null`）；新观测走 Worker phase 列/表（J2） |
| `jobs.reconcile_after` | Nyralei 对账时点 | deprecate-null | 同上；新架构无 Nyralei reconcile scanner | 新 Job 不写；索引 `jobs_reconcile` 不再被新链路使用 |
| `jobs.last_observed_at` | 上游最后观测时间 | deprecate-null | 同上；新观测 = Worker 观测（协议 §12） | 新 Job 不写；`last seen` 语义改由 Worker 观测提供（J7 面板） |
| `jobs.upstream_status_json` | 上游原始状态快照 | deprecate-null | 同上；且可能含非 public 正文 | 新 Job 不写；**绝不**外露为公共 status，即使历史行存在 |
| `submit_started_at`/`submit_acknowledged_at` | 旧 submit 时间戳 | keep-semantics-change | 字段可继续表达「本地投递开始/发布已确认」 | 语义改为 publish 开始/`sent`（puback 成功）时间；旧值保持只读 |
| `submitting → processing` 触发 | Nyralei 已接受 | keep-semantics-change | PRD §3 | 改为 Worker begin 授权成功（协议 §4） |
| 共存规则 | — | 定案 | 避免双写与双语义 | **单向**：新链路只写新观测；旧列只读、只保留历史值；同一 Job 不得同时由旧 dispatcher 与新 publisher 消费（baseline §6） |

### 6.5 旧 outbox `kind='submit'` 到 JetStream command 的类型映射（J0 §9.5）

| 旧 outbox | 新 command v1 | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| `outbox.kind = 'submit'`（`OUTBOX_KIND_SUBMIT = "submit"`） | —（**不映射**） | historical-readonly | C02；PRD §9「旧非终态不自动迁入新执行队列」；schema-design §2.4/§6（**永远不进入 JetStream**） | **既有 `submit` 行不被翻译为 command、不被发布到 JetStream、不被新 publisher 消费**；J5 起**新** public create 在同一 Job+outbox 事务写 `kind='command'`。旧 `submit` 行作历史保留（J7 定查询/显式重提） |
| 概念映射（新旧字段对照，**仅用于设计新行**） | `schema="stt.command"`, `protocol_version="1"`（协议 §2） | keep-semantics-change | C02；J0 §9.5 | 该对照只描述"新 public create 写什么"，**不是**对既有旧行的数据迁移 |
| `payload_json.job_id` | `command_id`（独立生成，≠`job_id`）+ `job_id` | keep-semantics-change | C02「同 Job 一次逻辑执行命令」；协议 §0 | 新增稳定 `command_id` 列/字段；publish 重试复用同一 ID |
| `payload_json.source.type` | `source_type` | keep | 协议 §2 | 保留枚举 `upload`/`url`/`garage` |
| `payload_json.source.rel_path`/`size_bytes`/`sha256` | **不得**进消息 | keep-semantics-change | C02/协议 §2 禁止私有路径；C04 取源授权在 begin 后短期生成 | 路径/hash 只留 Server 侧 store；消息只留 `source_type` 等路由提示 |
| `payload_json.model`/`language` | `model`/`language` | keep | 协议 §2 | 保留；新增 `required_capabilities`（不再只靠字段存在性） |
| `payload_json.diarize`/`min_speakers`/`max_speakers` | `required_capabilities: ["diarization", ...]` | keep-semantics-change | 协议 §2/§11；PRD §2 不得静默丢弃 | 由选项推导能力需求；不支持 → permanent `failed(unsupported_option)`。**注意**：能力需求仍在 command 消息里（最小路由元数据），而**数字边界**自 B10-R1-01 起走 `begin` 响应的加法 `options`（协议 §3/§4，ADR-0003），二者分工不同、都不静默丢弃 |
| `outbox.attempts`/`next_attempt_at` | broker 重投递 | out-of-scope（不复用语义） | C05「不用第二套 DLQ/队列」；协议 §14 | 不得把 outbox 重试计数当 broker 投递计数；J2/J3 由 JetStream 承担重投 |
| `outbox.status`/`sent_at` | 「Job+outbox 同事务；puback 后记 sent」 | keep | C02；PRD §5 | 保留原子性与 sent 语义 |
| 消费者切换时序 | 无 | 新增约束（不放宽任何 public 语义） | C02「单 active outbox 消费者」；baseline §6；协议 §2 H1 | J2：public 仍写 `submit`、legacy dispatcher 仍是唯一消费者；J3：新 publisher **不在生产启动路径激活**；J5：**原子切换**（移除 legacy + 激活新 publisher + public 改写）；**任何时刻不得两个消费者同时 active**，readiness fail-closed |

> **J1-R1-04 闭合**：既有 `kind='submit'` 行**仅历史只读**，与 `schema-design.md` §2.4/§6 及
> PRD §9 一致；上文"概念映射"只是新行设计对照，不构成数据迁移，也不产生 J3–J5 无消费者窗口
> （窗口处置见 `protocol-v1.md` §2 的 J2/J3/J5 时序）。

### 6.6 非终态旧 Job 迁移边界与 `jobs_idem` 幂等保真（J0 §9.3）

| 项目 | 当前事实 | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| 旧 terminal Job（`completed`/`failed`/`cancelled`） | 结果/幂等 durable | keep | C01；PRD §9「保持查询与 replay 语义」 | 查询/回放路径保持；`/result`、artifact 继续按 hash 校验（C04） |
| 旧非终态 Job（`queued`/`submitting`/`processing`） | 关联 Nyralei `upstream_request_id` | historical-readonly | PRD §9「旧非终态不自动迁入新执行队列」；baseline §6/§9.3 | **不**自动转投 JetStream、**不**自动转 `failed`；以历史状态只读呈现，J7 定隔离/显式重提策略 |
| 非终态显式重提 | 无 | out-of-scope（新 Job） | C01「不新增原 Job retry」；PRD §3 | 用户以**新 key 新 Job**重提；旧 Job 保留审计与重复执行风险声明 |
| `jobs_idem`（`(client_id, idempotency_key)` + fingerprint 唯一） | partial unique 索引 | keep | C01；J0 §9.3「必须跨迁移保留」 | 迁移不得重建/丢失该索引；J5 断言重放仍返回同一 Job |
| 同 key 不同内容 | `409 idempotency_conflict` | keep | C01 | 保留 |
| 无 key 创建 | 允许 | keep | C01；PRD §3（集成客户端应给 key） | 保留 |
| 指纹序列化 | `contracts.canonical_json`（sort_keys/紧凑/ensure_ascii=False） | keep | 快照 §3；C01 | **不得**更换序列化方式；元数据/选项参与项若变化必须走新 key 语义 |
| `jobs_upstream` 唯一索引 | Nyralei 专属关联 | deprecate-null | baseline §3 | 不再作为新 Job 的身份；J2 决定替代身份（不重写旧 migration） |
| 迁移原子性 | 迁移文件 append-only，`schema_meta.version`（现 2） | keep | 快照 §9；C04 | 新迁移不可变；失败不得留半迁移（J2 验收） |

## 7. 错误 envelope 与 14 个错误码

Envelope 形状 `{"error": {"code", "message", "retryable", "request_id"}}` 与
code→HTTP/retryable 单一映射整体 keep（C01；`server/errors.py` 为唯一权威）。

| code | HTTP / retryable | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| `unauthorized` | 401 / false | keep | C01；C03 | 保留 |
| `forbidden` | 403 / false | keep | C01 | 保留 |
| `not_found` | 404 / false | keep | C01 owner scope | 保留（他人 Job 与本不存在同响应） |
| `invalid_request` | 400 / false | keep | C01 | 保留；路由层 405/415/422 亦映射此码 |
| `unsupported_option` | 400 / false | keep | C01「char 仍 400 unsupported_option」；PRD §2/§6 | 保留；能力不足的 Job 也以此码 durable `failed`（协议 §11） |
| `payload_too_large` | 413 / false | keep | C01 | 保留 |
| `idempotency_conflict` | 409 / false | keep | C01 幂等 | 保留 |
| `invalid_state` | 409 / false | keep | C01；PRD §3 | 保留（包含终态取消、result 未就绪） |
| `upstream_unavailable` | 502 / true（store 故障时 503 / true） | keep-semantics-change | C05 无第二队列；新链路无 Nyralei | 语义改为「本地 durable store / 新 transport 暂不可用」；502/503 与 retryable 不变，避免客户端契约破坏 |
| `upstream_timeout` | 504 / true | keep | C01 错误码表 | 保留；新链路用于后端/transport 超时分类 |
| `upstream_failed` | 502 / false | keep-semantics-change | C01 字段保留；协议 §9 `delivery_exhausted` → `upstream_failed, retryable=false` | 语义改为「永久后端/pipeline 失败（含 delivery_exhausted）」；不改为新码 |
| `source_unreachable` | 502 / true | keep | C04 受控取源 | 保留（含对象被覆盖/version 缺失的确定不可恢复分支用 `invalid_request`/permanent fail，按协议 §7） |
| `storage_full` | 507 / false | keep | PRD §7/§8 容量拒绝 | 保留 |
| `internal_error` | 500 / false | keep | C05 脱敏 | 保留 |
| `message` 字段 | 固定安全摘要，无 URL/token/路径/正文 | keep | C05；B12 | 保留；新失败类别的 message 同样不得引用源 URL/私有路径 |
| `STATUS_TO_CODE` 路由层映射 | 404/405/415/422/503 等 | keep | 快照 §5 | 保留（`/internal/*` 用**独立** internal 错误码，协议 §6，不得混入 public 词汇） |

## 8. Canonical result v2 与 artifact schema

| 项目 | 当前实测形状（快照 §7） | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| 顶层字段 | `text`/`language`/`segments`/`alignment_precision`/`backend`/`model`/`schema_version` | keep | C01 result API；C04 | 保留；`contracts.validate_canonical_result` 继续为唯一校验器 |
| `schema_version` | 常量 `"2"`；新结果 `jobs.result_schema_version='2'`，历史行可保留 `'1'` | change | C04「canonical schema_version 保留」 | 2026-12-19 硬切换：只接受 v2，不做 v1/v2 双跑或回退 |
| `alignment_precision` | `none`/`segment`/`word` | keep | C01 segment/word granularity | 保留；有带完整 start/end 的 word 时必须是 `word`，`word` 必须有这样的 word |
| segment `text` | 必需 string | keep | C04 | 保留 |
| segment `start`/`end` | 缺失或 `null` = timing 未知，**永不伪造为 0** | keep | C04；PRD §6「不伪造 timing」 | 保留；新 backend 同样不得补 0 |
| segment `speaker` | string 或 null | keep | C01 speaker；C04 诚实标记 | 保留（无 diarize 时 `null`，不编造标签） |
| segment `words` | 可选数组；word 必填 `text`/`start`/`end`，可选 `speaker` | add | canonical v2 词级 timing 与 word speaker | 仅在真实产出带完整时轴的词级 alignment 时出现；无 word 数据不伪造 |
| `backend` | provider-neutral 字符串 | keep-semantics-change | C04/C06 能力必须真实 | 新链路填真实后端标识（如 whisperx adapter 名），**不**填 `nyralei` |
| `model` | 规范 model 标识 | keep | C06 provenance | 保留并 pin 可追踪（C04 provenance） |
| 未知 key | 显式重建，不进入 canonical 文档 | keep | 快照 §7 | 保留 |
| `/result` 读取 | completed 才 200；读取时校验 `result_sha256`；缺失 → 500/404（cleanup） | keep | C04「绝不出现 completed 但 artifact 不存在」 | 保留 |
| `/artifact/json`、`/artifact/txt` | 必有（缺失=内部故障 500） | keep | 快照 §1；C04 | 保留 |
| `/artifact/srt` | 可选：无 timing 时不生成 → 404 | keep | 快照 §7；PRD §6 | 保留「未生成就是 404，不伪造内容」 |
| inline vs artifact 结果传输 | inline ≤1 MiB / 流式制品 | out-of-scope（internal） | 协议 §3/§8 | 仅 internal；public 仍只有 `/result` + `/artifact/*` |

## 9. Source types 与安全

| 项目 | 当前实测形状（快照 §8） | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| `SOURCE_TYPES` | `{upload, url, garage}` | keep | C01；C04 | 保留三值，不新增 |
| `upload` | 202 前 durable 落盘 | keep | PRD §4；C04 | 保留 |
| `url` | scheme 仅 http/https；空 allowlist 拒绝一切；受控解析 + pinned transport；禁内网；跨跳重定向不复验不跟随 | keep | PRD §4「不放宽到任意内网取源」；C04 | 保留全部限制（bounded，不放宽） |
| `garage` | 默认 `passthrough` 只存对象身份，submit 时短期 presign | keep | C04；PRD §4 | 保留；Worker 不持 Garage admin 凭据 |
| `source.bucket`/`key`/`version_id` | 从 locator 回显 | keep-semantics-change | C04「不假定 key 永不可变」；协议 §7 | 保留字段；`version_id` 纳入 fingerprint，缺失/被覆盖 → 不静默用错对象 |
| `source.host`（url） | 只回显 host | keep | C05 不泄露 URL/签名 | 保留（不回显完整 URL/query） |
| `source.size_bytes`/`sha256` | 未见过字节时为 `null` | keep | 快照 §6；C04 诚实 | 保留「宁可 null 不伪造 digest」 |
| `X-Request-ID`/凭据/secret 脱敏 | 无 token/URL/路径/正文 | keep | C05；B12 | 保留；新链路 logs/metrics/evidence 同标准 |

## 10. 请求选项、cursor/limit 与幂等

| 项目 | 当前实测形状（快照 §3/§4） | 处置 | 理由 | J5 动作 |
| --- | --- | --- | --- | --- |
| canonical `file`/`model`/`language`/`diarize`/`min_speakers`/`max_speakers`/`metadata` | 见快照 §4 | keep | C01 | 保留 |
| `model` ≤128 字符，`language` ≤32 字符 | 校验 | keep | 快照 §4 | 保留 |
| `min_speakers`/`max_speakers` | 可选正整数 1..1000；同时给出须 `min ≤ max` | keep | C01 speaker options | 保留校验与回显；数值经 internal `begin` 响应的 `options` 传到 backend 的 diarizer，请求值优先、Worker 配置仅为缺省回退（B10-R1-01，协议 §3/§4/§11） |
| `metadata` | 可选 JSON object，UTF-8 ≤8192 字节 | keep | C01；快照 §4 | 保留；继续参与 fingerprint，且不得进队列/日志（C05、协议 §2） |
| OpenAI `response_format` | `json`(默认)/`verbose_json`/`text`/`srt`，其余 `400 invalid_request` | keep | C01；快照 §4 | 保留 |
| OpenAI `timestamp_granularities[]` | `segment`/`word` | keep | C01 | 保留 |
| `timestamp_granularities[]=char` | **`400 unsupported_option`** | keep | C01 明文；PRD §6 | 保留拒绝；不得因缺字段而静默降级为 word |
| 上传/URL 上限 | `max_upload_bytes`=262,144,000；`max_url_bytes`=2,147,483,648 | keep | C04 大小限制 | 保留 |
| 列表 `limit` | 默认 50，范围 1..100 | keep | C01 cursor/limit | 保留 |
| `cursor` | 不透明字符串 | keep | C01 | 保留；不得改为可解析的公开格式 |
| 列表响应 | `{"data": [...], "next_cursor": ...}` | keep | C01 | 保留 |
| `(client_id, Idempotency-Key)` + fingerprint | 唯一对应 Job；并发/重启/完成后返回同一 Job | keep | C01；PRD §3 | 保留；迁移不得改指纹算法 |
| 同 key 不同内容 | `409 idempotency_conflict` | keep | C01 | 保留 |
| 失败/cancelled 原地重试 | 不允许 | keep | C01「不新增原 Job retry」；PRD §3 | 保留；**不**新增 retry 端点 |
| 结果幂等（`already_accepted`/`conflict_result`） | internal 概念，public 不可见 | out-of-scope | 协议 §8 | 只在 `/internal/v1` 与面板暴露 |

## 11. 兼容断言清单（J5 契约测试必须断言）

按 B02 与协议 §13，J5 必须把下列行为写成可失败断言（§7 baseline 允许本地契约测试）：

1. `contracts.FACADE_STATES` 恰为六状态；`LEGAL_TRANSITIONS` 与本文 §4 逐条一致；
   终态无出边；`processing → processing` 自环仍合法。
2. `submitting` 语义：进入条件为本地 publish，`submitting → processing` 只在
   Worker begin 授权成功后发生；`submitting → queued` 只表示尚未发布/发布失败，不创建重试队列。
3. **progress 诚实性**：未报告观测时 Job 文档 `progress is None`；真实 0% 时 `progress == 0.0`；
   两者同时断言且互不相等；不存在把 unknown 写成 `0.0` 的路径。
   读路径断言：新链路 Job 的 `progress` 来自 `attempts.reported_progress`（无观测 → `null`），
   **不**来自 `jobs.progress`；历史 Job 仍读 `jobs.progress`（历史只读值）。
   即两条路径必须**分别可观测**（一个 Job 无观测 → `null`；另一个上报 `0.0` → `0.0`）。
4. **`dispatch_attempts` 隔离**：新 Job 恒 `0`；即使 broker 多次投递/多 attempt，
   该字段不增长；把 `delivery_count`/attempt 数写进该字段的实现必须失败。
5. **`upstream` 不伪造**：新 Job `upstream.provider is None` 且 `upstream.request_id is None`；
   响应中**不**出现字面量 `"nyralei"`（除非该行是历史 Job）；不出现任何新造的 provider 名。
6. **历史只读**：历史 terminal Job 可查询、可 replay `/result`，且幂等键重放返回同一 Job；
   历史非终态 Job 不被自动转投 JetStream、不被自动置 `failed`。
7. **`jobs_idem` 保真**：同 key 同指纹 → 同一 Job（含并发、重启、`completed` 之后）；
   同 key 不同指纹 → `409 idempotency_conflict`；无 key 可建新 Job；不新增原 Job retry 端点。
8. **error envelope 单一性**：14 个错误码的 code→HTTP/retryable 与本文 §7 完全一致；
   `contracts.ERROR_CODES == ERROR_SPECS.keys()`；envelope 恰含
   `code`/`message`/`retryable`/`request_id`；`message` 不含 URL/token/路径/正文。
9. **result/artifact schema**：`validate_canonical_result` 与
   `tests/contracts/fixtures/program/result-v2.schema.json` 一致；v1 文档拒绝；
   segment 缺 timing 或 `null` 都保持未知（不补 0）；`speaker` 为 string|null；
   `words[]` 的 timing 与 speaker 只在真实数据存在时出现；`alignment_precision`
   不含 `char`；未知顶层 key 不进入 canonical 文档。
10. **options 冻结**：`char` → `400 unsupported_option`；`response_format`/granularity 枚举与
    上限/`limit` 范围/`cursor` 不透明性；`metadata` ≤8192 字节且回显一致。
11. **source 安全**：空 allowlist 拒绝一切；内网/回环/allowlist 外拒绝；
    Garage 只回显身份（bucket/key/version_id），不回显 presigned URL。
12. **取消**：`queued`/`submitting` 可靠（同事务终结 command，begin 得 `skip` 并 ACK）；
    `processing` best-effort 且迟到 result 不覆盖终态；重复取消 200 且 `cancelled_at` 不变；
    终态取消 `409 invalid_state`。
13. **internal 词汇隔离**：`/internal/v1/*` 不出现在 public OpenAPI；
    internal 错误码（`stale_attempt`/`terminal_job`/`already_accepted`/`conflict_result`/
    `version_unsupported`/…）不进入 public `ERROR_CODES`；client/operator 凭据不能访问
    `/internal/*`，Worker 凭据不能调用 public Job 写路由。
14. **迁移映射**：旧 `outbox.kind='submit'` 行**仅历史只读**——**不**被翻译为 command、
    **不**发布到 JetStream、**不**被新 publisher 消费（§6.5；PRD §9「旧非终态不自动迁入
    新执行队列」）；J5 原子切换后新 public create 写 `kind='command'`。旧 dispatcher 与新
    publisher **任何时刻不得同时 active**（无双写、无双消费）；
    command 消息中不含音频字节/transcript/私有路径/预签名 URL/token。

## 12. 弃用时间线

| 阶段 | 保持（keep / keep-semantics-change） | 弃用/只读（deprecate-null / historical-readonly） | 移除前置条件 |
| --- | --- | --- | --- |
| Alpha 设计（J1，本文） | 全部 C01 语义 | 仅记录规则，不改 runtime | — |
| J2–J4 落地 | 新链路只写新观测（command/attempt/Worker 观测） | 旧列新 Job 不写；历史值只读 | 旧 dispatcher 不再作为目标启动路径 |
| J5 兼容实现 | public 面保持 §2–§10；`progress` 未报告 = `null` | `upstream.provider`/`request_id` 新 Job = `null`；`dispatch_attempts` 新 Job 恒 0 | B02 契约断言全绿；旧专用测试已明确隔离 |
| J7 迁移/面板 | 历史查询/回放；面板显示 unknown/stale | 旧非终态 Job 只读隔离；`upstream_*` 列仅历史 | 备份校验 + 回滚演练 + 迁移验收（B13） |
| Alpha 发布后（未来包） | 若客户端仍依赖 `upstream`/`dispatch_attempts`，须先给弃用通告窗口 | 才可提案移除字段/列 | 新 decision proposal + 版本/兼容策略 + 独立复审 PASS（C01/C06） |

- **Alpha 内不移除任何 public 字段**（包括 `upstream` 与 `dispatch_attempts`）：C01 只授权
  「保留为历史/null/弃用」，移除需要版本化兼容策略与决定提案。
- 旧列（`upstream_phase`/`reconcile_after`/`last_observed_at`/`upstream_status_json`）
  在 Alpha 内**可保留但不再写入**；物理删列必须等 J7 迁移/回滚演练证明不再需要
  （baseline §6：旧部署只作短期回退资产）。
- 旧 migration 永不被重写；任何新表/新列都是 append-only 新 migration（快照 §9）。

## 13. 开放项 / 需 lead 决策

| ID | 事项 | 影响 | 建议 |
| --- | --- | --- | --- |
| CB-OPEN-01 | `progress` 未报告的 public 表示取 `null` 还是省略字段 | 决定 OpenAPI required/optional 与客户端解析 | 本文按 **`null`** 定案（与 timing 的诚实标记一致）；若 lead 选省略，须同步改 §6.2/§11 断言 |
| CB-OPEN-02 | `dispatch_attempts` 对新 Job 恒 `0` 还是直接移出响应 | 影响既有客户端与 B02 断言 | 本文按 C01 保留字段值恒 `0`；移除须走版本策略 |
| CB-OPEN-03 | `upstream.provider` 历史 Job 的识别依据（行级标记 vs id 前缀 vs 迁移时间） | 决定 J2 迁移是否需新列 | 需 J2 在 schema 设计中给出可判定依据；无依据时历史值与新 `null` 无法区分 |
| CB-OPEN-04 | `upstream_timeout`/`upstream_failed` 在新链路的具体触发分类 | 影响错误码语义映射与面板分类 | 本文只固定码与 retryable 不变，触发分类由 J4/J5 在协议 §9 分类表内落实 |
| CB-OPEN-05 | `jobs.progress` 旧列 `NOT NULL DEFAULT 0` 与新 unknown 表示的共存方式（新列 vs 新表） | 影响 J2 迁移形状 | 属 schema 设计范围（`docs/program/schema-design.md`）；本文只固定 public 表示 |
| CB-OPEN-06 | 现有 e2e `progress == 0.0` 断言与文档声明（若 `docs/api.md` 写死 0.0）需要随实现更新 | 影响 J5 测试改动范围 | J5 一并修正并新增 unknown≠0 断言；不修改本设计以迁就旧断言 |

### 13.1 lead 决策（2026-09-13，J1 包内）

| ID | 决策 | 依据 | 交接 |
| --- | --- | --- | --- |
| CB-OPEN-01 | **采纳 `progress: null`**（不省略字段）。字段保持存在，类型成为 `number \| null`；真实 `0.0` 仍为 `0.0` | PRD §3「可选观测值、不伪造百分比」；与 C04 segment timing 的"未知=null"编码一致；省略字段会与"字段被移除"混淆并破坏响应形状稳定性 | J5 更新既有 `progress == 0.0` 断言为 `is None`，并新增"unknown ≠ 0.0"契约断言 |
| CB-OPEN-02 | **保留 `dispatch_attempts` 字段**，新 Job 恒为 `0`；不得写入 `delivery_count`/attempt 数 | C01 要求保持既有字段；移除属公开面收缩，须走版本/兼容策略 | J5 断言"把 broker 计数写进该列"必须失败；J2 保证新链路不写该列 |
| CB-OPEN-03 | 历史与新 Job 用**行级事实**区分：历史 facade Job 携带 `upstream_request_id`（非 NULL），新链路 Job 永不为该列赋值；`_job_view` 必须**按行**渲染 `upstream`，不得由代码常量推导 | C01「不伪造 Nyralei」；baseline §9.1 | J2 在 schema 设计确认该判据（可用现有列，无需专为新旧加标记列）；J5 删除 `"nyralei"` 硬编码常量 |
| CB-OPEN-04 | 触发分类由 J4/J5 在协议 §9 分类表内落实；**不改** 14 个 public 错误码与 `retryable` 取值 | C01 错误 envelope 冻结 | J4/J5 |
| CB-OPEN-05 | progress unknown 的**存储**表示由 schema 设计定（新列/新表均可，旧列与旧 migration 不改） | 属 J2 schema 范围 | schema-design / J2 |
| CB-OPEN-06 | J5 一并修正旧断言并补 unknown≠0；不为迁就旧断言放宽设计 | PRD §3 | J5 |

CB-OPEN-01/02/03 属冻结边界内的实现细节选择（不改变拓扑、public 六状态、幂等或存储安全），
由 lead 在包内定案；若未来要**移除** public 字段或改错误码语义，须另提 decision proposal。
