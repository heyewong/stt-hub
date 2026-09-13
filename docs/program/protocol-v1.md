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

**单一 publisher 约束（J2/J3，来自 J1 schema 设计风险 H1）**：Alpha 只有一个 active
outbox publisher。旧 facade dispatcher 对不认识的 `kind` 会直接标记完成
（`server/outbox.py` 的 `read_retry_plan` → `unsupported_kind`），因此：
- J2 **不得**在启动/公开路径启用新命令创建（public create 直到 J5 仍写旧 `kind='submit'`）；
- J3 替换消费者时**必须同时**移除 legacy dispatcher，并让 readiness 在两者同启时
  fail-closed，而不是让两条消费者并存。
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

请求/响应体上限：普通 JSON ≤ `STT_HUB_INTERNAL_JSON_MAX_BYTES`=65536；
`progress`/`fail` body ≤ 8192；inline result ≤ `STT_HUB_MAX_INLINE_RESULT_BYTES`=1048576。

路由：

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| POST | `/internal/v1/attempts/begin` | 取当前状态 + attempt 授权（幂等） |
| POST | `/internal/v1/attempts/{attempt_id}/source` | 取可刷新短期取源授权 |
| POST | `/internal/v1/attempts/{attempt_id}/progress` | 上报进度（可选观测） |
| POST | `/internal/v1/attempts/{attempt_id}/result-artifact` | 流式上传大结果制品 |
| POST | `/internal/v1/attempts/{attempt_id}/complete` | 提交结果（幂等） |
| POST | `/internal/v1/attempts/{attempt_id}/fail` | 上报失败（分类） |
| GET | `/internal/v1/commands/{command_id}` | 崩溃后恢复查询 |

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

`begin` 200 body：`{"action": "execute"|"skip"|"reject", "attempt_id": "...", "job_state": "...",
"command_state": "...", "source": {...}?}`。

决策顺序（**唯一**创建/复用 attempt 的规则）：

1. command 已满足或终结（§2 终结集合 `{satisfied, failed, cancelled, exhausted}`）
   或 Job 已终结（`completed`/`failed`/`cancelled`）→
   `action=skip`，不创建 attempt。Worker 直接 ACK，不下载/不执行。
2. 同 `(worker_id, incarnation, start_request_id)` 已有 attempt → 返回**同一**
   `attempt_id`（begin 重放幂等，不新建）。
3. 现有 active attempt 且属于同一次 broker 投递（`delivery_count` 与 `redelivered`
   与创建时一致）→ 返回该 active attempt（重投重放，不新建）。
4. 否则（新投递 / 崩溃后的重投 / 旧 incarnation 遗留）→ **supersede**：将旧 active
   attempt 置 `superseded`，创建新 attempt 为 `active`。
5. 同 command 任意时刻**至多一个** active attempt。

边界规则：
- **新 attempt 只响应合法 broker 投递**。Server 不靠定时扫描/lease 超时创建 attempt；
  `broker.*` 仅由已认证 Worker 提供，Server 用它决定是否 supersede，不作为"任意 public
  输入可伪造的 redelivery 凭证"。
- **Server crash 后恢复**：attempt 已 durable；重放同 `start_request_id` 按规则 2 返回同一
  attempt；已 supersede 的 attempt 按 §5 拒绝写入。
- **重复/迟到 begin**：对旧 incarnation 的 begin 返回新 attempt 或 `action=skip`，
  不复活已 supersede 的 attempt。

## 5. attempt 授权与 stale 规则（C03/C05）

`is_current(attempt_id)` ⇔ attempt 状态为 `active` 且是该 command 的最新 active，
且 Job 非终态。

- `source`/`progress`/`complete`/`fail` 仅接受 **current** attempt。
  非 current → `409 stale_attempt`，附 `action`（§6）。
- stale 拒绝**不**等于阻止旧 GPU 继续计算；它只拒绝写入 canonical 结果。
- Job 进入终态后，任何 attempt 的写请求 → `409 terminal_job`（`cancelled` 后迟到结果
  **不得**覆盖终态）。
- `progress` 只影响观测（§12），不参与授权、不续 broker ACK、不阻止 stall 判定。

## 6. internal 错误码与 ACK/NAK 动作表（C03/C05）

internal 错误码（**不是** public `ERROR_CODES`）：`unauthorized`、`version_unsupported`、
`capability_unsupported`、`invalid_payload`、`stale_attempt`、`terminal_job`、
`already_accepted`、`conflict_result`、`source_unavailable`、`broker_pressure`、
`internal_error`。

Worker 收到响应后的 broker 动作（**必须**按下表，不得自由发挥）：

| 情况 | Server 响应/状态 | Worker 动作 |
| --- | --- | --- |
| Job 已完成/已取消/已失败（无需执行） | `skip` | **ACK**（不下载、不执行） |
| 获得执行授权 | `execute` | 执行 pipeline |
| 结果被 durable 接受 | `200 accepted` | **ACK** |
| 重复 complete 且内容相同 | `200 already_accepted` | **ACK**（跳过 GPU） |
| complete 内容与已接受结果冲突 | `409 conflict_result` | 不 ACK；记 permanent fail（§9） |
| 非 current attempt | `409 stale_attempt` | 停止提交；见下"stale ACK 规则" |
| Job 已终态 | `409 terminal_job` | 停止提交；按终态处理 |
| Worker 凭据缺失/无效 | `401 unauthorized` | 不 ACK；Worker 配置错误，上报运维，不自旋重试 |
| 请求体非法 | `400 invalid_payload` | 不 ACK；按 permanent fail 上报（`error_class=invalid_input`），不做无限重投 |
| 版本不受支持 | `400 version_unsupported` | 不 ACK；上报运维（部署错误） |
| 能力不受支持 | `400 capability_unsupported` | 不 ACK；按 permanent fail 处理（§11） |
| 取源授权不可用 | `409/503 source_unavailable` | 可刷新→重取；确定不可恢复→permanent fail；否则 NAK+delay |
| broker 压力 | `503 broker_pressure` | **NAK + delay** |
| Server 内部错误 | `500 internal_error` | **NAK + delay**（瞬时，受 MaxDeliver 约束） |
| 其它瞬时错误（Server 5xx/超时） | `5xx`/超时 | **NAK + delay**，不 ACK |
| 结果接受失败（未 durable） | 任意失败响应 | **绝不 ACK**；重试提交，重投后按"已完成则跳过 GPU" |
| 投递次数耗尽 | broker advisory | `fail(error_class=delivery_exhausted)`（§9） |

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
| rename 后、DB commit 前 | 孤儿 artifact，Job 仍 processing | 重投重执行覆盖同一 locator；孤儿按 retention 回收 |
| DB commit 后、响应/ACK 前 | Job completed，消息未 ACK | 重投 → `complete` 返回 `already_accepted` → ACK，**不再调用 backend** |
| DB commit 前进程崩溃但 artifact 部分写 | temp 未 rename | temp 清理；不产生"completed 但无 artifact" |

幂等：同 attempt + 同内容 hash → `already_accepted`；已接受后不同内容 → `conflict_result`。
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
- Worker 离线导致 broker 侧耗尽而无人上报：Server 通过 consumer advisory 做**有界**
  "投递耗尽核对"，**只写终态处置**，不创建 attempt、不重新投递（因此不是 retry/lease
  scheduler）。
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
- 未知 `protocol_version` → `400 version_unsupported`，不消耗投递语义。

## 12. 观测与脱敏（C05/B12）

- Worker 上报：incarnation、phase、`progress`（可选）、last activity、能力、错误类别。
- `progress` unknown 语义（J0 发现项）：**未报告即未知**。internal/wire 用"字段缺省"
  表示 unknown；public 兼容表规定不再把 unknown 渲染为 `0.0`（见兼容表）。
- **不**把"心跳在线"当作 pipeline 健康；stale 心跳显示 offline/unknown。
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
