# 执行协议 v1（J1 冻结设计）

- 包：J1 / R0；验收：B02/B03 设计映射；日期：2026-09-13。
- 前置：J0 accepted（集成 `7a6c383`）。基线见 [baseline](baseline.md)、
  [public-api-snapshot](public-api-snapshot.md)、[reuse-inventory](reuse-inventory.md)。
- 配套：[schema 设计](schema-design.md)、[公共兼容表](public-compat-table.md)。
- 性质：**设计冻结**，不是 transport/Worker/DB 实现。本文固定 internal wire 与
  状态/授权/计数语义；实现分别落 J2（store）、J3（JetStream）、J4（Worker）。

## J1 开工范围

目标：把 C01–C05 具体化为可执行、可测试的 wire/状态/数据设计，使得 J2–J5 不再需要
"以后决定"的语义空洞。

非目标：生产 transport/Worker/DB 实现、真实 broker/GPU/NAS 操作、修改冻结 public 语义、
引入第二任务/重试队列或 lease/超时抢占调度器。

输入：`contracts.py`、`server/db.py`、`migrations/001–002`、`server/intake.py`、
`server/app.py`、J0 三份基线文档与 §9 六项 J1 处理项。

可改区域：`docs/program/`、`docs/evidence/program/`、`tests/contracts/`（新增契约测试/
fixtures）。**不改** `src/` 生产实现、`migrations/001–002`、`deploy/`。

依赖：J0 accepted。风险：wire 语义若与旧 facade 观测列冲突，需明确弃用而非双写。

| 验收 | 内容 | 本文位置 |
| --- | --- | --- |
| B02 设计 | public v1 兼容/保留/弃用映射 | [public-compat-table](public-compat-table.md) |
| B03 设计 | 协议版本/认证、begin 重放/重投/撤销、ACK 动作、source/result/计数定义 | §2–§11 |

测试（本包，无 GPU）：状态迁移、"协议版本/能力"、internal 错误码与 ACK 动作表、
public 兼容表一致性、command/result JSON schema fixtures。

## 0. 术语与计数（C02）

| 名称 | 含义 | 权威方 |
| --- | --- | --- |
| `job_id` | canonical Job，`tr_` + 32 hex | Server |
| `command_id` | 一个 Job 的**一个逻辑执行命令**；publish 重试用同一 ID | Server |
| `attempt_id` | 一次被授权的执行；同 command 可先后多个 attempt | Server |
| `start_request_id` | Worker begin 请求幂等键（Worker 生成） | Worker |
| `delivery_count` | broker 对该消息的投递次数 | JetStream |
| `redelivered` | 本次投递是否为重投 | JetStream |
| `dispatch_attempts` | **旧 facade** 的投递计数（public 兼容字段，见兼容表） | 弃用，不复用为新计数 |

不变式：`job_id != command_id != attempt_id`；消息投递次数 **不等于** public
`dispatch_attempts`，也 **不等于** attempt 数。三个计数不得互相冒充。

ID 形状（可测试）：`job_id` = `tr_` + 32 位小写 hex（既有 `contracts.new_job_id`）；
`command_id` = `cmd_` + 32 位小写 hex；`attempt_id` = `att_` + 32 位小写 hex；
`artifact_id` = `art_` + 32 位小写 hex；
`start_request_id` = Worker 作用域内非空字符串（≤64 字符，`[A-Za-z0-9._-]`）；
`incarnation` = `inc_` + 32 位小写 hex。以上互不复用同一生成器输出。

## 1. 组件与边界

- Server 是唯一 canonical 权威：Job、command、attempt 接受/撤销、source 授权、result 接受。
- JetStream 是唯一投递/重投机制；Server **不**自建重试队列或 lease 扫描器。
- attempt 校验只表达"**当前 attempt 才有权写 canonical 结果**"，**不是** GPU fencing，
  也不阻止旧 GPU 进程继续运行。
- Worker 不访问 SQLite，不持有 Garage 管理凭据。

## 2. Command v1（JetStream 消息）

发布：Job 与 outbox 同一 SQLite 事务；publisher 以固定 `command_id` 发布，puback 成功才记
sent；puback 不确定时**重发同一 command_id**（不换 ID）。

stream/consumer：一个 task stream + 一个 durable pull consumer（C02）。
消费：Worker `prefetch=1`、`MaxAckPending=1`、执行并发 1。

消息体（JSON，UTF-8，≤ `STT_HUB_COMMAND_MAX_BYTES`=4096）：

```json
{
  "schema": "stt.command",
  "protocol_version": "1",
  "command_id": "cmd_...",
  "job_id": "tr_...",
  "source_type": "upload|url|garage",
  "required_capabilities": ["word_timestamps", "diarization"],
  "model": "...",
  "language": "..."
}
```

**禁止**出现在消息中：音频/视频字节、transcript 正文、私有文件路径、预签名 URL、
token/secret、任何凭据。`source_type` 与 capability 是路由提示，不是取源授权。

command 状态集（与 Job 状态**分离**，J2 落库同义）：
`pending`（已与 Job 同事务写入，待发布）→ `sent`（puback 成功）；
终结集合 `{satisfied, failed, cancelled, exhausted}`：
- `satisfied`：结果被 durable 接受（或 Job 已满足）；
- `failed`/`cancelled`：与 Job 终态同事务结算；
- `exhausted`：投递次数耗尽后由 Server 结算（§9）。
`begin` 的 skip 谓词 = **command ∈ 终结集合 或 Job ∈ 终态**。

去重：`Nats-Msg-Id = command_id` 是有限窗口优化；窗口外重复由 §4 的 durable
command/attempt 规则兜底，不靠 broker 去重保证正确性。

**单一 publisher 约束与消费者切换（J2/J3/J5，来自 J1 schema 设计风险 H1）**：Alpha 只有
一个 active outbox 消费者。旧 facade dispatcher 对不认识的 `kind` 会直接标记完成
（`server/outbox.py` 的 `read_retry_plan` → `unsupported_kind`），因此 `kind='submit'`
与 `kind='command'` 都**不得**落进"错的"消费者。切换时序（消除 J3–J5 无消费者窗口）：

- **J2**：只加 schema/store 与 internal 接口；public create 仍写 `kind='submit'`，
  唯一消费者仍是 legacy dispatcher。**不得**在启动/公开路径启用新命令创建。
- **J3**：加入 JetStream transport 与 command publisher，但**不在生产启动路径激活**它
  （command 行只由隔离测试/内部驱动产生）；生产 outbox 消费者仍是 legacy dispatcher。
  于是 J3–J5 之间不存在"有 submit 行却无消费者"的窗口。
- **J5**：**原子切换**——同一次改动内停止并移除 legacy dispatcher、激活新 publisher、
  把 public create 改写为在同一 Job+outbox 事务写 `kind='command'`。
  **任何时刻不允许两个 outbox 消费者同时 active**；readiness 在检测到两者同启时 fail-closed。
- 切换时残留的 `kind='submit'` 行**不**翻译为 command、**不**发布到 JetStream、**不**被
  新 publisher 消费；按 PRD §9 作历史处理（旧非终态不自动迁入新执行队列），J7 给出历史
  查询/显式重提策略。这与 `schema-design.md` §2.4/§6 一致。

这是"不双写两个执行面"的落点，不是新增调度语义。

## 3. Internal Worker HTTP v1

Base path：`/internal/v1`。**不属于 public v1**，不出现在 public OpenAPI 契约中。

认证：Worker identity + secret，与 client/operator scope 分离。
- `X-Worker-Id: <id>` + `Authorization: Bearer <worker token>`；
- Server 按 `worker_token_hash` 常量时间比对；
- `incarnation` 标识一次 Worker 进程启动，随 begin 提交。
- client/operator 凭据不得访问 `/internal/*`；worker 凭据不得访问 public Job 写路由。

版本：请求头 `X-Protocol-Version: 1` 与消息内 `protocol_version` 必须同时为 `1`；
不支持 → `400 version_unsupported`（internal 错误码）。

**v1 内的加法字段（B10-R1-01 决策）**：v1 允许**可选**的新增字段，只要旧实现忽略它
即可保持行为不变；这类加法**不**改变 `protocol_version`，也**不**是新版本。当前只有
一个：`begin` 200 响应在 `action="execute"` 时携带的 `options`（§4）。它把 Job 行上
已经 durable 的执行选项（`diarize`/`min_speakers`/`max_speakers`/`model`/`language`）
交给 Worker，从而让 public 的 `min_speakers`/`max_speakers` 真正到达 backend——而不是
把数字塞进 command 消息（§2 的 command 体保持最小）。旧 Worker 忽略该字段并使用自身
配置回退；旧 Server 不发送该字段，新 Worker 同样回退。理由、兼容性与可失败回归见
[ADR-0003](../decisions/0003-begin-options-additive-v1.md)。

请求/响应体上限：普通 JSON ≤ `STT_HUB_INTERNAL_JSON_MAX_BYTES`=65536；
`progress`/`worker/status` body ≤ 8192；inline result ≤ `STT_HUB_MAX_INLINE_RESULT_BYTES`=1048576。

路由：

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| POST | `/internal/v1/attempts/begin` | 取当前状态 + attempt 授权（幂等） |
| POST | `/internal/v1/attempts/{attempt_id}/source` | 取可刷新短期取源授权 |
| POST | `/internal/v1/attempts/{attempt_id}/progress` | 上报进度（可选观测） |
| POST | `/internal/v1/attempts/{attempt_id}/result-artifact` | 流式上传大结果制品 |
| POST | `/internal/v1/attempts/{attempt_id}/complete` | 提交结果（幂等） |
| POST | `/internal/v1/attempts/{attempt_id}/fail` | 上报失败（分类） |
| POST | `/internal/v1/worker/status` | Worker 心跳/阶段/能力/GPU 观测上报（**观测性**，见 §3.1） |
| GET | `/internal/v1/commands/{command_id}` | 崩溃后恢复查询 |

### 3.1 Worker 状态/心跳上报（C03 的 internal `status`；C05/PRD §7）

`POST /internal/v1/worker/status` body：

```json
{
  "protocol_version": "1",
  "worker_id": "w1",
  "incarnation": "inc_...",
  "phase": "loading|idle|working|error",
  "accepting_load": true,
  "capabilities": {"word_timestamps": true, "diarization": false, "models": ["..."]},
  "current_command_id": "cmd_...|null",
  "reported_progress": 0.42,
  "error_class": "pipeline_stalled|null",
  "gpu": {"vram_free_bytes": 0, "vram_total_bytes": 0}
}
```

语义：
- 写入 `worker_observations`（schema-design §3.4）；`last_seen_at` 在每次被接受的 status
  重置。`phase` 取值与 schema CHECK 一致：`loading`/`idle`/`working`/`error`。
- `accepting_load` 是向后兼容的可选布尔观测；缺省为 `true`。它只表示本机 pull loop
  是否接受新 delivery，不授予 attempt、不改变 ACK/NAK。`false` 且有当前 attempt 时面板
  派生为 `draining`，无当前 attempt 时派生为 `paused`。
- Worker 在正常运行的 pull loop 中按 `status_interval_seconds` 周期发送最近阶段的 status，
  包括 broker 暂无消息时的 `idle`；该 cadence 只维持进程观测，不授予授权、不续 broker
  in-progress，也不把 `error` 改写成 `idle`。一次较长的 pull wait 不能让下一次 status
  超过 cadence 才发送。
- **职责分离**：该路由是**观测**入口。它不授予、也不延续 attempt 授权，**不**续 broker
  in-progress，**不**改变任何 Job/command/attempt 的 canonical 状态，也不影响 broker
  ACK/NAK 处置（status 失败不是 ACK/NAK 的理由）。
- `last_seen_at` 与 `attempts.last_activity_at`（§10 的 stall 判定依据）分工不同：
  `last_activity_at` 由 attempt 的 `progress`/结果路径更新，用于**执行健康**；
  `last_seen_at` 只表示 Worker 进程在报活，**不得**用它证明 pipeline 健康。
- stale/unknown 派生：`now - last_seen_at > STT_HUB_WORKER_STALE_SECONDS`（默认 60，可配置）
  或无任何观测 → 面板显示 `offline`/`unknown`，**不**显示 healthy/0。
- 同样受 Worker 认证与 `X-Protocol-Version` 协商约束；`phase=error` 时 `error_class` 为安全枚举值。

## 4. begin 与 attempt 生命周期（C03 核心）

`begin` body：

```json
{
  "protocol_version": "1",
  "command_id": "cmd_...",
  "job_id": "tr_...",
  "worker_id": "w1",
  "incarnation": "inc_...",
  "start_request_id": "sr_...",
  "capabilities": {"word_timestamps": true, "diarization": false, "models": ["..."]},
  "broker": {"stream": "...", "consumer": "...", "delivery_count": 2, "redelivered": true}
}
```

`broker.delivery_count` 与 `broker.redelivered` **必填**（Worker 从 JetStream 投递元数据取得）；
缺任一项 → `400 invalid_payload`。**不允许**把"未提供投递事实"当作"同一次投递"。
`start_request_id` 每次 begin **必须新生成**，在 `(worker_id, incarnation)` 内唯一。

`begin` 200 body：`{"action": "execute"|"skip"|"reject", "attempt_id": "...", "job_state": "...",
"command_state": "...", "source": {...}?, "options": {...}?}`。

`options` 是 §3 描述的 **v1 可选加法**，仅在 `action="execute"` 时出现（`skip`/`reject`
不携带），形状固定为：

```json
{
  "diarize": true,
  "min_speakers": 3,
  "max_speakers": 3,
  "model": "...",
  "language": "zh"
}
```

语义（B10-R1-01 / [ADR-0003](../decisions/0003-begin-options-additive-v1.md)）：
每个值逐字取自 Job 行（`jobs.diarize`/`min_speakers`/`max_speakers`/`model`/`language`），
未命名时为 `null`（诚实未知，不是 0）；Worker 用它构造 backend 请求，且**请求值优先于
Worker 自身配置**（配置只作缺省回退）。该对象**不改变** begin 的授权/幂等/决策顺序，
也不进入 command 消息（§2）。

决策顺序（**唯一**创建/复用 attempt 的规则）：

1. command 已满足或终结（§2 终结集合 `{satisfied, failed, cancelled, exhausted}`）
   或 Job 已终结（`completed`/`failed`/`cancelled`）→
   `action=skip`，不创建 attempt。Worker 直接 ACK，不下载/不执行。
2. 同 `(worker_id, incarnation, start_request_id)` 已有 attempt → **先校验**该 attempt 的
   `command_id`/`job_id` 与本次 begin 一致：一致则返回**同一** `attempt_id`（begin 重放幂等，
   不新建）；不一致 → `400 invalid_payload`（`start_request_id_reused_for_other_command`）。
3. 现有 active attempt **且其 `worker_id`、`incarnation` 与本次 begin 相同**，且
   `broker.delivery_count` 与 `broker.redelivered` **均存在且与创建该 attempt 时记录的
   投递事实相等** → 返回该 active attempt（同一次投递的重投重放，不新建）。
4. 否则（新投递 / 崩溃后的重投 / **不同 incarnation** / **投递事实缺失或不等**）→
   **supersede**：将旧 active attempt 置 `superseded`，创建新 attempt 为 `active`。
5. 同 command 任意时刻**至多一个** active attempt。

边界规则：
- **新 attempt 只响应合法 broker 投递**。Server 不靠定时扫描/lease 超时创建 attempt；
  `broker.*` 仅由已认证 Worker 提供，Server 用它决定是否 supersede，不作为"任意 public
  输入可伪造的 redelivery 凭证"。
- **incarnation 是授权边界**：不同 `incarnation` 的 begin **永不**命中规则 3（不得复用旧
  incarnation 名下的 active attempt），一律走规则 4 supersede。规则 2 的幂等键重放同样受
  §2 的 command/job 一致性校验约束。
- **Server crash 后恢复**：attempt 已 durable；重放同 `start_request_id` 按规则 2 返回同一
  attempt；已 supersede 的 attempt 按 §5 拒绝写入。
- **重复/迟到 begin**：对旧 incarnation 的 begin 返回**新** attempt 或 `action=skip`，
  不复活已 supersede 的 attempt，也不复用旧 incarnation 的 active attempt。

## 5. attempt 授权与 stale 规则（C03/C05）

`is_current(attempt_id)` ⇔ attempt 状态为 `active` 且是该 command 的最新 active，
且 Job 非终态。

- `source`/`progress`/`complete`/`fail` 仅接受 **current** attempt。
  非 current → `409 stale_attempt`，附 `action`（§6）。
- stale 拒绝**不**等于阻止旧 GPU 继续计算；它只拒绝写入 canonical 结果。
- Job 进入终态后，任何 attempt 的写请求 → `409 terminal_job`（`cancelled` 后迟到结果
  **不得**覆盖终态）。
- `progress` **必须来自 current attempt 才会被接受**（与 `source`/`complete`/`fail` 同一
  current 判定）；被接受后它**只影响观测**（§12）——不参与 attempt/Job 级授权决策、不改变
  `is_current`、不续 broker in-progress、也不单独阻止 stall 判定。
  即："需 current attempt 才被接受"与"不影响授权结果"并不矛盾。

## 6. internal 错误码与 ACK/NAK 动作表（C03/C05）

internal 错误码（**不是** public `ERROR_CODES`）：`unauthorized`、`version_unsupported`、
`capability_unsupported`、`invalid_payload`、`stale_attempt`、`terminal_job`、
`already_accepted`、`conflict_result`、`source_unavailable`、`broker_pressure`、
`internal_error`。

Worker 收到响应后的 broker 动作（**必须**按下表，不得自由发挥）：

**终态优先规则（先于下表所有行求值）**：若 Job 已终态或 command ∈ 终结集合，
Worker **一律 ACK**，不尝试写 canonical 结果、不把 `conflict_result`/耗尽等分支解释为
"再写一次失败"。下表的失败分支只在 **Job 非终态且 command 非终结** 时适用。

| 情况 | Server 响应/状态 | Worker 动作 |
| --- | --- | --- |
| Job 已完成/已取消/已失败（无需执行） | `skip` | **ACK**（不下载、不执行） |
| Job/command 已终态（终态优先） | 任意 | **ACK**；不写 canonical |
| 获得执行授权 | `execute` | 执行 pipeline |
| 结果被 durable 接受 | `200 accepted` | **ACK** |
| 重复 complete 且内容相同 | `200 already_accepted` | **ACK**（跳过 GPU） |
| 结果与已接受内容冲突 | `409 conflict_result` | **ACK**（命令实际已满足）；对本地该 attempt 记 permanent fail（§9），不重投 |
| 非 current attempt | `409 stale_attempt` | 停止提交；见下"stale ACK 规则" |
| Job 已终态 | `409 terminal_job` | **ACK**；按终态处理 |
| Worker 凭据缺失/无效 | `401 unauthorized` | 不 ACK；Worker 配置错误，上报运维，不自旋重试 |
| 请求体非法 | `400 invalid_payload` | 不 ACK；按 permanent fail 上报（`error_class=invalid_input`），不做无限重投 |
| 版本不受支持 | `400 version_unsupported` | 不 ACK；上报运维（部署错误） |
| 能力不受支持 | `400 capability_unsupported` | 不 ACK；按 permanent fail 处理（§11） |
| 取源授权不可用 | `409/503 source_unavailable` | 可刷新→重取；确定不可恢复→permanent fail；否则 NAK+delay |
| broker 压力 | `503 broker_pressure` | **NAK + delay** |
| Server 内部错误 | `500 internal_error` | **NAK + delay**（瞬时，受 MaxDeliver 约束） |
| 其它瞬时错误（Server 5xx/超时） | `5xx`/超时 | **NAK + delay**，不 ACK |
| 结果接受失败（未 durable） | 任意失败响应（非 409 conflict/终态） | **绝不 ACK**；重试提交，重投后按"已完成则跳过 GPU" |
| 投递次数耗尽（Job 非终态） | broker advisory | `fail(error_class=delivery_exhausted)`（§9） |

**stale ACK 规则（必须用真实 broker 测试，J3/J4）**：stale attempt 收到明确拒绝后必须停止
提交，但其 ACK/NAK 动作**不得删除仍需当前 attempt 完成的 command**。由于 Alpha 单 Worker、
并发 1，active attempt 至多一个；实现须：
- 仅当确认 command 已满足/终结（`skip`/`terminal_job`/`already_accepted`）才 ACK；
- 收到 `stale_attempt` 时**不 ACK 当前投递**，交由 broker 重投给当前 attempt。
该竞态不能只靠验证 HTTP 409 通过，必须在真实 broker 上观察 ACK/in-progress 行为。

## 7. source 授权与刷新（C04）

- `source` 仅在 `begin` 获得授权后可用；返回**短期**授权，不写入队列/日志。
- `upload`：Server 受控流式提供（或一次性受限下载 URL）。
- `garage`：Server 生成短期 presign URL；Worker 使用最小权限，不持管理凭据。
- 授权可刷新：过期 → `409 source_unavailable` 或重取；Worker 不得缓存到 Job 之外。
- Worker 只使用隔离 task cache 路径，**不接受**任意本地路径。

对象身份与覆盖（C04 明确项）：
- Garage locator 记录 `bucket/key/version_id`（有 version 时）。
- fingerprint 纳入 `version_id`；**不假定 key 永不可变**。
- version 缺失/对象被覆盖：Server 在接收时校验 size/hash（有声明时），
  不匹配 → permanent `source_unavailable`（不静默用错对象）。

## 8. result 提交、原子写与崩溃点（C04/B09）

两条路径：
- inline：`complete` 携带 result JSON（≤1 MiB）。
- 制品：先 `result-artifact` 流式上传，得到 `artifact_id` + `sha256`，再 `complete` 引用。
  不通过 broker 广播 transcript。

Server 处理顺序（**固定**）：
1. 校验 attempt current、schema/大小/hash；
2. 写临时文件 → `fsync` → 原子 `rename` 到 artifact 目标位置；
3. **短** DB 事务：记 `result_locator_json`、`result_sha256`、`result_schema_version`、
   `status=completed`、`completed_at`，command 置满足、attempt 置 `done`；
4. 返回 200（此后 Worker 才允许 ACK）。

崩溃点与恢复：

| 崩溃点 | 结果 | 恢复 |
| --- | --- | --- |
| rename 前 | 无 artifact、Job 仍 processing | 重投 → 新 attempt 重新执行 |
| rename 后、DB commit 前 | 孤儿 artifact，Job 仍 processing | 重投产生**新 attempt**，结果提交为该 attempt 生成**新的 `artifact_id`/locator**（不覆盖旧文件）；崩溃 attempt 的孤儿文件按 retention 回收 |
| DB commit 后、响应/ACK 前 | Job completed，消息未 ACK | 重投 → `complete` 返回 `already_accepted` → ACK，**不再调用 backend** |
| DB commit 前进程崩溃但 artifact 部分写 | temp 未 rename | temp 清理；不产生"completed 但无 artifact" |

幂等：同 attempt + 同内容 hash → `already_accepted`；同 attempt 已被接受后不同内容 →
`conflict_result`（Worker 一律 ACK，见 §6 终态优先规则）。

**`conflict_result` 与终态优先的收敛（J1-R3-L2）**：canonical 结果被接受与 Job 进入
`completed` 是同一个事务（§8 第 3 步），所以"同一 attempt 已有已接受结果"在实践中
**总是**伴随 Job 终态；此后任何迟到写入按 §5 返回 `409 terminal_job`。因此
`conflict_result` 是可被实现检出、但在正常路径上**不可达**的防御分支（只有当"已接受结果 +
Job 仍非终态"这一不应存在的库内状态出现时才返回）。两个分支的 Worker 动作**完全一致**：
**ACK**、不写 canonical、本地记 permanent fail、不重投——所以无论 Server 返回哪一个，
Worker 行为与 ACK 结果都相同，不存在"该 ACK 却重投"的歧义。

不变量：**绝不出现 `completed` 但 artifact 不存在**；`/result` 读取时校验 hash。

## 9. 失败分类、重投与 MaxDeliver 处置（C05）

`fail` body：`{"error_class": "...", "message": "..."}`（message 为安全摘要，无路径/URL/正文）。

- **permanent**（如 `unsupported_option`、`capability_unsupported`、`invalid_input`、
  `source_unavailable` 确定不可恢复）：Server **先 durable `failed`**，再允许 ACK。
- **transient**（如 `pipeline_stalled`、`broker_pressure`、上游瞬时错误）：
  Worker **NAK + delay**；次数由 broker `MaxDeliver` 约束。
- **delivery_exhausted**：broker advisory（`delivery_count >= MaxDeliver`）触发 Worker
  `fail(error_class=delivery_exhausted)` → Server durable：command `exhausted`，
  Job `failed`（public `error.code = "upstream_failed"`, `retryable=false`，
  internal reason `delivery_exhausted`），面板可见。
  **前置条件**：耗尽结算**只作用于非终态 Job**。若 Job 已 `completed`/`failed`/`cancelled`
  （或 command 已终结），则不写 Job，只把 command 结算为 `exhausted`/保持已终结，
  并按 §6 终态优先规则 **ACK**——**绝不**把 `completed` 覆盖为 `failed`。
- Worker 离线导致 broker 侧耗尽而无人上报：Server 通过 consumer advisory 做**有界**
  "投递耗尽核对"，**只写终态处置**，不创建 attempt、不重新投递（因此不是 retry/lease
  scheduler），且同样受上面"只作用于非终态 Job"的前置条件约束。
- **不使用** DLQ consumer / 第二队列；超限消息处置与保留按 §9 与 J3 stream 保留策略。

## 10. stall 预算与进程终止（C05）

- `STT_HUB_STALL_TIMEOUT_SECONDS`（默认 1800，可配置）：自最后一次成功进度/活动起，
  超过该窗口无有效进展即判定 stall。
- Worker 判定 stall → 终止本地 pipeline 进程（尽力，**不承诺**硬中断 CUDA）→
  `fail(error_class=pipeline_stalled)`（transient，受 MaxDeliver 约束）。
- Server **不**无限延长 broker in-progress 来掩盖挂起；broker in-progress 续期由 Worker
  独立负责，与执行心跳职责分离。
- 续期窗口与 stall 预算独立配置，二者任一不得单独证明 pipeline 健康。

## 11. 版本与能力协商

- `protocol_version="1"`；command `schema="stt.command"`。
- begin 提交 `capabilities`；Server 持久化 Worker 最新能力观测。
- Job 需要而 Worker 不支持的能力 → Server durable `failed`（permanent，
  public `unsupported_option`）并指示 ACK；**不静默降级**（例如不得因无 diarize 而
  丢掉 `diarize=true` 请求）。
- **per-request 数值边界**（B10-R1-01）：public 的 `min_speakers`/`max_speakers` 经
  `begin` 响应的 `options`（§3/§4）到达 Worker 的 backend 请求，并**覆盖** Worker 的
  `STT_HUB_WHISPERX_MIN/MAX_SPEAKERS` 配置；配置只是未命名边界时的缺省回退。能力需求
  仍由 command 的 `required_capabilities` 表达（§2），二者不互相替代。
- 未知 `protocol_version` → `400 version_unsupported`，不消耗投递语义。

## 12. 观测与脱敏（C05/B12）

- Worker 上报来源：**`POST /internal/v1/worker/status`（§3.1）** 负责 incarnation、phase、
  能力、GPU 观测、`last_seen_at`；**attempt 的 `progress` 路由**负责该 attempt 的进度与
  `last_activity_at`。两者分工见 §3.1。
- `progress` unknown 语义（J0 发现项）：**未报告即未知**。internal/wire 用"字段缺省"
  表示 unknown；public 兼容表规定用 `progress: null` 表示未知，且**读路径**来自新链路的
  可空观测（见 `public-compat-table.md` §6.2、`schema-design.md` §3.2），不再把 unknown
  渲染为 `0.0`。
- **不**把"心跳在线"当作 pipeline 健康：`last_seen_at` 只表示进程报活；执行健康看
  `last_activity_at`/stall 预算。stale 心跳或无观测显示 offline/unknown，**不**显示 healthy/0。
- logs/metrics/evidence 无 token/source URL/私有路径/正文；仅有安全 ID、状态、计数、
  hash、版本、耗时与错误类别。

## 13. C 条款映射与交接

| 条款 | 本文落点 | 实现包 |
| --- | --- | --- |
| C02 command/计数/一 stream 一 consumer | §0, §2 | J2/J3 |
| C03 internal 认证/begin/attempt/ACK | §3, §4, §5, §6 | J2/J4 |
| C04 source/result/对象身份/崩溃 | §7, §8 | J2/J4/J5 |
| C05 失败/重投/MaxDeliver/cancel/stall/观测 | §6, §9, §10, §12 | J3/J4 |
| C01 public 兼容/弃用 | [public-compat-table](public-compat-table.md) | J5 |

数据落地（新增不可变迁移、无 lease/retry 表）见 [schema-design](schema-design.md)。

## 14. 显式非目标（避免"以后决定"）

不在 v1：第二 queue/DLQ、lease/超时抢占、多 Worker fencing、跨 backend 路由、
stage DAG、业务 event stream、public webhook/sync、exactly-once GPU。
这些若要引入，须新 decision proposal 与验收，不得由实现自由扩展。
