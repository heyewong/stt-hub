# Schema 与迁移设计（J1 冻结设计，新增 003/004）

- 包：J1 / R0；验收：B03/B04/B05 **设计映射**；日期：2026-09-13。
- 前置：J0 accepted（集成 `7a6c383`）。基线见 [baseline](baseline.md)、
  [public-api-snapshot](public-api-snapshot.md)、[reuse-inventory](reuse-inventory.md)。
- 配套：[protocol-v1](protocol-v1.md)（wire/attempt/ACK 语义权威）、
  [public-compat-table](public-compat-table.md)（B02 public 保留/弃用映射）、
  [contracts](contracts.md)（C02/C04/C05）、[prd](prd.md) §4–§6、
  [execution-plan](execution-plan.md) J2、[acceptance-matrix](acceptance-matrix.md)、
  [ADR-0002](../decisions/0002-nas-jetstream-server-worker.md)。
- 性质：**设计冻结**。本文只写持久结构与迁移设计，不是 J2 存储实现；不含已运行测试结论，
  不含真实库/真实 broker/GPU/NAS 操作。DDL 为草案（§3），J2 按此落地并用新契约测试证明 §9。
- 边界：本文不改 `src/`、`migrations/001–002`、`deploy/`；旧迁移 append-only、不重写。

## 0. 术语与计数（与 protocol-v1 §0 逐条对齐）

| 名称 | 本设计中的落点 | 权威方 | 不得混用为 |
| --- | --- | --- | --- |
| `job_id` | `jobs.id`（`tr_` + 32 hex） | Server | command/attempt 身份 |
| `command_id` | `execution_commands.id`（`cmd_` + 32 hex） | Server | `job_id`、broker 序号 |
| `attempt_id` | `attempts.id`（`att_` + 32 hex） | Server | `job_id`、`command_id` |
| `start_request_id` | `attempts.start_request_id`（Worker 生成） | Worker | 投递计数 |
| `delivery_count` | `attempts.broker_delivery_count`（**创建 attempt 时观测到的值**） | JetStream | 发布尝试次数、attempt 数、`dispatch_attempts` |
| 发布尝试次数 | `outbox.attempts`（puback 未确认时重发同一 `command_id` 的次数） | Server | broker `delivery_count`、attempt 数 |
| attempt 数 | `attempts` 行数（同 command 可多次） | Server | 投递计数 |
| `dispatch_attempts` | `jobs.dispatch_attempts`（**旧 facade 投递计数，弃用**） | 旧 facade | 上述任何新计数 |

不变式：四个计数（`outbox.attempts`、`delivery_count`、attempt 行数、`dispatch_attempts`）
互不冒充。新执行面**永不**写入 `jobs.dispatch_attempts`（见 §6）。
`attempt_id`/`artifact_id` 的 `att_`/`art_` 前缀是本文新增命名（`tr_`/`cmd_` 已由
[public-api-snapshot](public-api-snapshot.md) 与 protocol-v1 §2 冻结）。

## 1. 范围与禁止项

### 1.1 本设计新增的持久结构

1. `execution_commands`：一个 Job 的**一个逻辑执行命令**（canonical），承载
   command 生命周期与 begin 的 skip/execute 判定（protocol-v1 §2 command 状态集、§4 规则 1）。
2. `attempts`：一次**被授权执行**，承载 begin 幂等、当前性判定与结果写权限
   （protocol-v1 §4 规则 2–5、§5）。
3. `outbox` 扩展：新执行面在既有 outbox 表上增加 `command_id` 与 `kind='command'` 发布意图，
   保持"Job 与 outbox 同一 SQLite 事务"（C02/B04）字面成立（§3.3、§5.1）。
4. `worker_observations`：Worker **最新观测**（incarnation/phase/capabilities/last_seen/
   error_class），供面板与能力协商（protocol-v1 §11/§12）。
5. `result_artifacts`：result artifact 的 locator/hash/schema_version 上传与提交落点，
   支撑"绝不出现 completed 但 artifact 不存在"（protocol-v1 §8）。
6. `protocol_meta`：protocol/schema 版本记录，供 J2 启动断言与 J7 迁移回滚（§7）。

### 1.2 明确禁止（本设计不新增、J2 不得以任何理由补上）

- 不新增 `lease_token`、`lease_expires_at`、attempt/Job 归属过期时间、抢占或超时字段；
- 不新增第二任务队列、通用重试队列、延迟队列、DLQ/死信表；
- 不新增通用调度器表（时间轮、到期扫描队列、scheduler/worker registry 表）；
- 不新增多 Worker fencing 表（epoch/fence token）；单 Worker 是 ADR-0002 冻结边界；
- 不新增 processing lease 或任何"到期即接管"的状态列。

### 1.3 为什么 attempt 校验不是另一套超时抢占或投递调度器

这是 AGENTS.md / ADR-0002 / C03 的核心边界，本设计用以下可核查的事实满足它：

1. **没有时钟输入**：`is_current(attempt_id)` 只读 `attempts.state`、所属 command 是否
   active、以及 `jobs.status` 是否终态。schema 中不存在任何 `*_expires_at`/`*_deadline`
   列，判定不比较当前时间，也不存在"超时即 supersede"的分支。
2. **没有后台扫描器**：新 attempt 只由**已认证 Worker 的 `begin`**创建；Server 没有任何
   定时器把 attempt 置为 `superseded`/`failed`，也不因 Job 长时间 `processing` 而创建 attempt。
3. **supersede 由投递事实驱动**：protocol-v1 §4 规则 3/4 的 supersede 输入是已认证 Worker 提交的
   `delivery_count`/`redelivered`（新投递/重投/旧 incarnation 遗留），不是超时。
4. **投递、重投、MaxDeliver、延迟全在 JetStream**：Server 只有"发布意图"（outbox）与
   "command 生命周期"（`execution_commands`），没有自己的重投递机制（C02/§9）。
5. **attempt 校验只 gate 结果写权限**：它决定 `source`/`progress`/`complete`/`fail` 是否
   被接受（protocol-v1 §5），不改 Job 之外的任何执行进程，也不承诺 GPU exactly-once。
6. **唯一的 Server 主动动作（投递耗尽核对）只写终态**：见本文 §3.7 与 §4.3，它只读 `sent` 且
   未结的 command，写 Job `failed` + command `exhausted`，**不创建 attempt、不重新投递、
   不按时间重复调度**，因此不是 retry/lease scheduler。

## 2. 迁移策略与编号

| 序号 | 文件 | 内容 | 落地包 |
| --- | --- | --- | --- |
| 003 | `003_execution_plane_core.sql` | `execution_commands`、`attempts`、`outbox.command_id` 与相关索引、`protocol_meta` | J2 |
| 004 | `004_observation_and_artifacts.sql` | `worker_observations`、`result_artifacts` 与相关索引 | J2 |

规则：

1. **append-only**：001/002 文件字节不变；新结构只能以新编号迁移引入（与
   `src/stt_hub/server/db.py` 的 `discover_migrations` / `run_migrations` 一致）。
2. **一个迁移一个事务**：每份文件由现有执行器在 `BEGIN IMMEDIATE` 内逐语句执行，并与
   `schema_meta` 插入同事务提交；失败即整体回滚，不存在半迁移（既有实现，J2 直接复用）。
3. **文件内只有 DDL 与常量 INSERT**：不含 `PRAGMA`/`BEGIN`/`COMMIT`（PRAGMA 由
   `Database._apply_pragmas` 负责）、不含 `CREATE TRIGGER`（语句切分器明确拒绝）。
4. **无数据迁移**：003/004 **不包含任何**针对 `jobs`/`clients`/`outbox`/
   `webhook_deliveries` 已有行的 `INSERT`/`UPDATE`/`DELETE`。唯一的 INSERT 是向
   `protocol_meta` 写版本常量。由此得到两条硬性质：
   - 旧 terminal Job/幂等/结果行不被触碰；
   - **旧非终态 Job 不会被自动迁入新执行队列**——它们没有 `execution_commands` 行，
     而新 publisher 只取 `outbox.kind='command'` 的行，所以旧 `kind='submit'` 行永远
     不会进入 JetStream（PRD §9、ADR-0002 迁移与回滚）。
5. **不删旧对象**：不 `DROP` 001/002 建立的表/列/索引。`jobs_upstream` 与
   `jobs_reconcile` 在新执行面下不再被写入或用于新查询，但保留以服务 J7 的旧数据
   历史查询；是否在旧数据策略确定后删除，留待 J7 之后的新迁移单独决定，不进 003/004。
6. **单事务边界与文件系统无关**：迁移只改 SQLite；artifact 目录布局由 J2/J7 的
   retention 逻辑管理，不由迁移创建。

## 3. DDL 草案

以下 DDL 是 J2 要落地的草案，时间列沿用既有时间约定（RFC3339 UTC `...Z` 文本列）。
`--` 注释在落地文件中保留说明用途；SQLite 语法、SQLite-WAL 友好。

> 自查（非 J2 证据）：本文的 SQL 块已用仓库既有迁移执行器在**本地临时目录**试应用过一次
> （001+002+003+004 → `applied_versions=[1,2,3,4]`、WAL 生效），并逐条验证了 §3 声称的
> 唯一约束与 CHECK 域会拒绝非法行（一个 Job 一条 command、一个 command 一个 active
> attempt、begin 幂等键唯一、一条发布意图、一个 attempt 一条 committed artifact、
> state/phase/progress 域）。这是**设计草案**的可应用性与不变式自查，不是迁移测试，
> 也不构成 B03/B04/B05 的任何证据；J2 必须用 §9 的新契约测试重新证明。

### 3.1 `execution_commands`（canonical 逻辑执行命令）

```sql
CREATE TABLE execution_commands(
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id),
  protocol_version TEXT NOT NULL DEFAULT '1',
  required_capabilities_json TEXT NOT NULL DEFAULT '[]',
  state TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  sent_at TEXT,
  settled_at TEXT,
  settle_reason TEXT,
  CHECK (state IN ('pending','sent','satisfied','failed','cancelled','exhausted')),
  CHECK (json_valid(required_capabilities_json))
);
CREATE UNIQUE INDEX execution_commands_job ON execution_commands(job_id);
CREATE INDEX execution_commands_state ON execution_commands(state, updated_at, id);
```

要点：

- `id` 即 `command_id`；`command_schema` 固定 `"stt.command"`、消息体其余字段
  （`source_type`/`model`/`language`/`required_capabilities`）只在 outbox 的不可变
  `payload_json` 里保存一份，避免同一 wire 体存在两份可漂移的副本（§3.3）。
- `UNIQUE(job_id)` 是 C02"同 Job 一次逻辑执行命令"的**数据库级**保证：publish 重试、
  进程重启、窗口外重复都不能为同一 Job 造出第二条命令。
- `required_capabilities_json` 是 begin 时能力协商（protocol-v1 §11）的输入；不支持即
  durable `failed`（permanent，public `unsupported_option`），不静默降级。
- `state` 域与 protocol-v1 §2 command 状态集的对应见本文 §4.1。

### 3.2 `attempts`（每次被授权执行）

```sql
CREATE TABLE attempts(
  id TEXT PRIMARY KEY,
  command_id TEXT NOT NULL REFERENCES execution_commands(id),
  job_id TEXT NOT NULL REFERENCES jobs(id),
  worker_id TEXT NOT NULL,
  incarnation TEXT NOT NULL,
  start_request_id TEXT NOT NULL,
  state TEXT NOT NULL,
  broker_stream TEXT,
  broker_consumer TEXT,
  broker_delivery_count INTEGER,
  broker_redelivered INTEGER NOT NULL DEFAULT 0,
  reported_progress REAL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  last_activity_at TEXT,
  settled_at TEXT,
  failure_class TEXT,
  CHECK (state IN ('active','superseded','done','failed')),
  CHECK (broker_redelivered IN (0,1)),
  CHECK (reported_progress IS NULL OR (reported_progress >= 0.0 AND reported_progress <= 1.0))
);
CREATE UNIQUE INDEX attempts_begin_idempotency
  ON attempts(worker_id, incarnation, start_request_id);
CREATE UNIQUE INDEX attempts_one_active_per_command
  ON attempts(command_id) WHERE state='active';
CREATE INDEX attempts_command ON attempts(command_id, created_at, id);
CREATE INDEX attempts_job ON attempts(job_id, created_at, id);
```

要点与协议对应：

- `attempts_begin_idempotency`：protocol-v1 §4 规则 2"同 `(worker_id, incarnation,
  start_request_id)` 返回同一 `attempt_id`"的数据库级保证；重放走
  `INSERT`→`IntegrityError`→回读既有行（与 `jobs_idem` 的"输者回读胜者"同一模式），
  因此 Server crash 后重放不会新建 attempt。
- `attempts_one_active_per_command`：protocol-v1 §4 规则 5"同 command 任意时刻至多一个 active
  attempt"由**部分唯一索引**强制，而不是只靠应用逻辑。supersede 因此是一次同事务的
  `UPDATE ... SET state='superseded'` + `INSERT ... state='active'`。
- `broker_delivery_count`/`broker_redelivered`：记录**创建时观测到的投递事实**，供本文 §4.3
  的"同一次 broker 投递重放"判定在 Server 重启后仍然可复现；它们不是公开计数，
  也不写入 `jobs.dispatch_attempts`。
- `reported_progress REAL` **可空**：`NULL` = 未报告 = unknown（protocol-v1 §12、
  baseline §9 第 6 项）。本设计不在存储层把 unknown 变成 `0.0`；public 呈现已由
  [public-compat-table](public-compat-table.md) §6.2 定案为 `progress: null`
  （真实 `0.0` 仍是 `0.0`），写入侧值域由本表的 CHECK 约束为 `[0.0, 1.0]`。
  `jobs.progress` 是 `NOT NULL DEFAULT 0` 的旧列（001/002 不可改、不做重建式迁移），
  它是旧投影列而不是 attempt 进展的权威（见 §6）。
- `last_activity_at` 与 `worker_observations.last_seen_at` 分工：前者是"执行进展"，
  后者是"认证接触/心跳"；二者都不参与授权，也不续 broker in-progress（protocol-v1 §10/§12）。
- 没有"归属过期/续期"列：attempt 状态只由 begin（新建/supersede）与结果/失败路径改变。

### 3.3 `outbox` 扩展（发布意图，保持 Job+outbox 同事务）

```sql
ALTER TABLE outbox ADD COLUMN command_id TEXT;
CREATE UNIQUE INDEX outbox_command ON outbox(command_id) WHERE command_id IS NOT NULL;
CREATE INDEX outbox_command_due ON outbox(kind, status, next_attempt_at);
```

- 新执行面为每个 Job 写**一行** `kind='command'` 的 outbox 意图，
  `command_id` 指向 `execution_commands.id`，`payload_json` 是**不可变**的
  `stt.command` v1 消息体（字段与 `tests/contracts/fixtures/program/command-v1.schema.json`
  一致）。`command_id` 一旦写入不再更改：这就是"publish 重试用同一 ID"（C02）。
- 该行**只承载发布记账**（`status`/`attempts`/`next_attempt_at`/`last_error`/`sent_at`），
  **不承载** command 生命周期（在 `execution_commands`），**不承载** attempt 授权
  （在 `attempts`）。因此不是"两个执行面"，而是"一个执行面的两个职责"。
- `UNIQUE(command_id) WHERE command_id IS NOT NULL`：一个 command 只有一条发布意图；
  旧 `kind='submit'` 行 `command_id` 为 `NULL`，不受影响，保持历史原样。
- 既有索引 `outbox_due(status, next_attempt_at)` 保留；`outbox_command_due` 让新 publisher
  的取件谓词 `kind='command' AND status='pending' AND (next_attempt_at IS NULL OR
  next_attempt_at<=now)` 直接走索引，无需扫描旧行。
- 旧 `kind='submit'` 行**不被新 publisher 消费**，也不与新执行面双写（§7）。

### 3.4 `worker_observations`（Worker 最新观测）

```sql
CREATE TABLE worker_observations(
  worker_id TEXT PRIMARY KEY,
  incarnation TEXT NOT NULL,
  phase TEXT NOT NULL,
  protocol_version TEXT NOT NULL DEFAULT '1',
  capabilities_json TEXT NOT NULL DEFAULT '{}',
  last_attempt_id TEXT REFERENCES attempts(id),
  last_seen_at TEXT,
  last_activity_at TEXT,
  error_class TEXT,
  error_at TEXT,
  gpu_vram_free_bytes INTEGER,
  gpu_vram_total_bytes INTEGER,
  accepting_load INTEGER NOT NULL DEFAULT 1,
  updated_at TEXT NOT NULL,
  CHECK (phase IN ('loading','idle','working','error')),
  CHECK (json_valid(capabilities_json)),
  CHECK (gpu_vram_free_bytes IS NULL OR gpu_vram_free_bytes >= 0),
  CHECK (gpu_vram_total_bytes IS NULL OR gpu_vram_total_bytes >= 0)
  ,CHECK (accepting_load IN (0, 1))
);
CREATE INDEX worker_observations_seen ON worker_observations(last_seen_at, worker_id);
```

- 一 Worker 一行（最新 incarnation）；**每次启动的历史留在 `attempts`**，不建心跳时序表
  （时序表既无当前需求，也容易被误当成租约/续期存储）。
- **唯一 writer（J1-R1-02）**：`POST /internal/v1/worker/status`（protocol-v1 §3.1）写入本表
  并重置 `last_seen_at`；`phase`/`capabilities_json`/`error_class`/`last_activity_at` 均来自
  该已认证 internal 请求（或由 attempt 的 `progress` 路径派生 `last_activity_at`）。
  本表**没有**其他 writer，也不由任何扫描器写入。
- 存的是**上报事实**：`phase`/`capabilities_json`/`error_class` 来自已认证 internal 请求。
  `offline`/`unknown` 是**读取时派生**（`last_seen_at` 过期——阈值
  `STT_HUB_WORKER_STALE_SECONDS`——或缺失），不是写入的状态、不是过期列、没有扫描器把行改成
  offline（protocol-v1 §3.1/§12）。
- 与 `attempts.last_activity_at` 分工：`last_seen_at` 只表示进程报活，`last_activity_at`
  表示执行进展；**不得**用 `last_seen_at` 证明 pipeline 健康（protocol-v1 §3.1）。
- **GPU/VRAM 观测**：`gpu_vram_free_bytes`/`gpu_vram_total_bytes` 可空列，由 status 路由的
  `gpu` 字段写入（PRD §7 面板需要）；**NULL = 未观测/unknown**，不是 `0`——面板须按 unknown
  显示，不得把缺失渲染为 0。DDL 的 CHECK 只约束非负，不强制存在。
- **负载控制观测**：`accepting_load` 由已认证 status 上报，SQLite 以 `0/1` 持久化，旧行
  由迁移 005 默认 `1`。它是 Agent pull loop 的本机事实，不是 attempt 授权、重试调度或
  GPU fencing；面板据此在在线时派生 `paused`/`draining`。
- 不含任何 secret 字段：Worker 身份与 secret 由配置（secret 文件）提供，
  `worker_id` 是身份字符串，本表不存 token/hash。单 Worker 下这是 ADR-0002
  "配置固定 Worker identity + secret"的最小落地；将来多 Worker 若要库内身份表，
  需新 ADR + 新迁移（不在本轮）。
- 能力协商输入：本表是"最新观测"，`begin` 请求体的 `capabilities` 仍以当次请求为准。

### 3.5 `result_artifacts`（result locator/hash/schema_version 落点）

```sql
CREATE TABLE result_artifacts(
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id),
  attempt_id TEXT NOT NULL REFERENCES attempts(id),
  state TEXT NOT NULL,
  storage_locator_json TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  result_schema_version TEXT NOT NULL DEFAULT '1',
  created_at TEXT NOT NULL,
  committed_at TEXT,
  CHECK (state IN ('staged','committed','orphan')),
  CHECK (length(sha256) = 64),
  CHECK (size_bytes >= 0)
);
CREATE UNIQUE INDEX result_artifacts_attempt_hash ON result_artifacts(attempt_id, sha256);
CREATE UNIQUE INDEX result_artifacts_committed_attempt
  ON result_artifacts(attempt_id) WHERE state='committed';
CREATE INDEX result_artifacts_job ON result_artifacts(job_id, created_at, id);
CREATE INDEX result_artifacts_state ON result_artifacts(state, created_at, id);
```

- `storage_locator_json` 是 **Server 自有相对 locator**（结果正文的目标位置），
  永不含预签名 URL、私有绝对路径或凭据（C04、PRD §4）。
- inline（`complete` 携带 ≤1 MiB JSON）与流式 `result-artifact` 两条路径**统一**：
  Server 始终自己把结果写成 artifact 文件并登记一行，因此"Job completed"总是对应一行
  已提交 artifact，`already_accepted`/`conflict_result` 判定不需要第三处状态。
- `committed` 行是 `jobs.result_locator_json`/`result_sha256`/`result_schema_version`
  的**同事务镜像**：提交事务同时写 Job 三列与 artifact 行（§5.2）。
- `staged` 是上传完成但尚未成为 canonical 结果的行；attempt 结算时同事务把该 attempt
  未提交的 staged 行置 `orphan`，作为 retention/GC 的候选（J7），不影响 canonical 读取。
- `UNIQUE(attempt_id, sha256)`：同 attempt 同内容重复上传幂等；
  `UNIQUE(attempt_id) WHERE state='committed'`：一个 attempt 至多一行 canonical 结果。

### 3.6 `protocol_meta`（版本记录）

```sql
CREATE TABLE protocol_meta(
  name TEXT PRIMARY KEY,
  version TEXT NOT NULL,
  recorded_at TEXT NOT NULL
);
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('internal_worker_http', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('command', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('begin', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('canonical_result', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
```

`schema_meta` **语义不变**：一行一个已应用迁移版本，`schema_version()` = 最高版本
（003 后为 3，004 后为 4）。protocol 版本不塞进 `schema_meta`，避免混淆
"迁移版本"与"wire 版本"（§7）。

### 3.7 索引与查询映射

| 用途 | 谓词/访问路径 | 索引 |
| --- | --- | --- |
| begin 重放幂等 | `attempts(worker_id, incarnation, start_request_id)` | `attempts_begin_idempotency`（UNIQUE） |
| 当前 attempt 判定 | `attempts(command_id) WHERE state='active'` | `attempts_one_active_per_command`（UNIQUE 部分） |
| attempt 详情、按 id 授权 | `attempts(id)` | 主键 |
| begin skip 判定 | `execution_commands(id)` / `execution_commands(job_id)` | 主键 / `execution_commands_job`（UNIQUE） |
| 投递耗尽核对（未结 command） | `execution_commands(state, updated_at, id)` | `execution_commands_state` |
| command 的 attempt 历史 / `GET /internal/v1/commands/{command_id}` | `attempts(command_id, created_at, id)` | `attempts_command` |
| publisher 取件 | `outbox(kind, status, next_attempt_at)` | `outbox_command_due`（旧 `outbox_due` 保留） |
| command ↔ 发布意图关联 | `outbox(command_id)` | `outbox_command`（UNIQUE 部分） |
| 面板任务列表/过滤 | `jobs(client_id, created_at, id)`、`jobs(status, updated_at, id)` | `jobs_client_created`、`jobs_dispatch`（既有） |
| 面板 Job 时间线 | `attempts(job_id, created_at, id)` | `attempts_job` |
| 面板 Worker 状态 | `worker_observations(worker_id)`、`(last_seen_at, worker_id)` | 主键、`worker_observations_seen` |
| 结果读取/幂等校验 | `result_artifacts(attempt_id, sha256)`、`(attempt_id) WHERE committed` | `result_artifacts_attempt_hash`、`result_artifacts_committed_attempt` |
| artifact 回收候选 | `result_artifacts(state, created_at, id)` | `result_artifacts_state` |

没有"lease/到期"索引，因为不存在这类列，也不存在按到期时间扫描的查询。
所有读（含面板）都走既有 `Database._read`（同一连接 + `RLock`），
**不引入第二连接、只读副本或竞争 writer**；面板只是既有读路径的另一个调用方。

## 4. 状态域与 protocol-v1 的逐条映射

### 4.1 command 状态与 begin 的 skip 集合

| `execution_commands.state` | 含义 | Job 公共状态 | begin 判定 |
| --- | --- | --- | --- |
| `pending` | 已 durable 创建，尚未观测到 puback | `queued`/`submitting` | 可 execute（见下） |
| `sent` | publisher 已记录 puback（或 begin 观测到合法投递，本文 §4.2 的 `pending`→`sent` 补记） | `queued`/`submitting`/`processing` | execute |
| `satisfied` | canonical 结果已 durable 接受 | `completed` | **skip** |
| `failed` | permanent 失败已 durable | `failed` | **skip** |
| `cancelled` | Job 取消（queued/submitting 可靠；processing best-effort） | `cancelled` | **skip** |
| `exhausted` | 投递耗尽且无结果（protocol-v1 §9） | `failed`（`upstream_failed`/`retryable=false`） | **skip** |

protocol-v1 §2 的 command 状态集与 §4 的 skip 谓词（"command ∈
`satisfied`/`failed`/`cancelled`/`exhausted` 或 Job 终态"）在本设计中落为下表：
`completed` Job → command `satisfied`，其余同名对应。两种写法判定结果相同
（都不创建 attempt）；本文把它写死，消除"以后决定"的空洞。

### 4.2 begin 决策（唯一创建/复用 attempt 的规则，§4 顺序不变量）

1. skip 谓词成立 → `action=skip`，**不插入** attempt。
2. 命中 `attempts_begin_idempotency` `(worker_id, incarnation, start_request_id)` →
   **先校验**命中 attempt 的 `command_id`/`job_id` 与本次 begin 一致：一致 → 返回同一
   `attempt_id`（不新建）；不一致 → `400 invalid_payload`
   （`start_request_id_reused_for_other_command`）。`start_request_id` 每次 begin 必须新生成。
3. 已有 active attempt **且 `worker_id`/`incarnation` 与本次 begin 相同**，且其
   `broker_delivery_count`/`broker_redelivered` 与本次 begin 上报**均存在且相等** →
   返回该 attempt（同一次投递重投重放）。投递事实缺失 → 不满足本规则（走规则 4）；
   `broker_delivery_count`/`broker_redelivered` 在 begin 请求中**必填**。
4. 否则（新投递 / 崩溃后重投 / **不同 incarnation** / **投递事实缺失或不等**）→
   同事务 supersede 旧 active + 新建 active。**不同 incarnation 永不命中规则 3。**
5. 部分唯一索引保证任意时刻至多一个 active。

`pending` → `sent` 的补记：若 puback 已发生但 Server 在记账前崩溃，消息仍会投递，
已认证 Worker 的 begin 观测到合法投递——begin 授权事务内允许把 command
`pending`→`sent` 并记 `sent_at`（幂等，只此一个方向，**绝不**从终态回升）。
这不是信任任意 public 输入：`broker.*` 只来自已认证 Worker（§4 边界规则）。

### 4.3 Job 六状态与存储的对应（不改变冻结 public 语义）

| 时刻 | 一个事务内写 | Job |
| --- | --- | --- |
| public create | `jobs` + `execution_commands(state='pending')` + `outbox(kind='command')` | `queued` |
| publisher 认领后发布 | `jobs` 状态迁移 + outbox claim | `submitting` |
| puback 记账 | `outbox.status='done'` + command `pending`→`sent` | `submitting` |
| begin 授权 | attempt（新建/复用）+ command 补记 `sent` | `submitting`→`processing` |
| progress 上报 | `attempts.reported_progress`/`last_activity_at`（观测） | 不变 |
| complete 接受 | artifact 行 + `jobs.result_*` + `status='completed'` + command `satisfied` + attempt `done` | `completed` |
| permanent fail | `jobs.error_json` + `status='failed'` + command `failed` + attempt `failed` | `failed` |
| cancel | `jobs.status='cancelled'` + command `cancelled` + attempt supersede | `cancelled` |
| 投递耗尽核对 | `jobs.error_json` + `status='failed'` + command `exhausted`（**仅 Job 非终态**；Job 已终态时只结算 command/忽略，绝不把 `completed` 覆盖为 `failed`） | `failed` |

不变式：**任何把 Job 写入终态的路径，必须在同一事务内把 command 结算为终态**
（`satisfied`/`failed`/`cancelled`/`exhausted`）；不允许出现"Job 终态但 command 仍 pending/sent"。
既有 `set_status`/`cancel_job` 已同事务退休 outbox 行，J2 在该事务内一并结算 command。

### 4.4 结果写权限与 stale/终态（§5、§6）

- `is_current(attempt_id)` ⇔ `state='active'` 且所属 command 的 active 行就是它
  （由部分唯一索引保证唯一）且 `jobs.status` 非终态。
- 非 current（`superseded`/`done`/`failed`）→ `409 stale_attempt`；
  Job 终态 → `409 terminal_job`。两者都不触碰 canonical 行。
- `source`/`progress`/`complete`/`fail` 全部先做同一 current 判定，再写任何持久状态。
- 重复 `complete` 同 `sha256` → `already_accepted`（读 `result_artifacts` + Job 三列，
  无新写）；不同 `sha256` → `conflict_result`（Job 非终态时；按 protocol-v1 §6 **终态优先**
  规则：Job/command 已终结一律 **ACK**，不重投、不写 canonical；本地该 attempt 记 permanent fail）。

## 5. 原子性与崩溃恢复

### 5.1 Job + command + outbox 同一事务

- public create 在同一 `BEGIN IMMEDIATE` 内插入三行：`jobs`、`execution_commands`、
  `outbox(kind='command', command_id=...)`；任一句失败则整体回滚（实现路径为既有
  `Database._write` 单连接 + `RLock`，别无第二个写连接）。
- 幂等仲裁仍是 `jobs_idem` 唯一索引：输者回读胜者的 Job 并返回，其整个事务（含 command
  与 outbox）被回滚，因此**不产生第二个 Job，也不产生第二条 command/发布意图**（B04）。
  `execution_commands_job` 与 `outbox_command` 是第二、第三道防线。
- 重启/去重窗口外重复投递不会创建第二 canonical Job：begin 走本文 §4.2 的规则 2–4，结果走本文 §4.4。

### 5.2 result 提交顺序与各崩溃点（protocol-v1 §8）

固定顺序（J2 实现，不得调换）：

1. 校验 current attempt、result schema、大小、`sha256`（流式上传时边写边算）；
2. 写临时文件 → `fsync` → 原子 `rename` 到目标 locator；
3. **一个短事务**：`result_artifacts` 行 → `committed` + 同 attempt 未提交 staged 行 → `orphan`
   + `jobs.result_locator_json`/`result_sha256`/`result_schema_version` + `status='completed'`
   + `completed_at` + command `satisfied` + attempt `done`（+ `settled_at`）；
4. 提交后才返回 200，Worker 才允许 ACK。

| 崩溃点（protocol-v1 §8） | 库内可见状态 | 文件系统 | 恢复 |
| --- | --- | --- | --- |
| rename 前 | Job `processing`，attempt `active`，无 committed artifact | 临时文件 | 重投 → 新 attempt（supersede）→ 重执行；临时文件由 retention 清理 |
| rename 后、DB commit 前 | 同上（DB 未变），可能有一行 `staged` | 孤儿文件/孤儿 staged 行 | 重投产生**新 attempt**，结果提交为该 attempt 生成**新的 `artifact_id`/locator**（**不覆盖**旧文件，与 protocol-v1 §8 一致）；孤儿按 retention 回收（§3.5） |
| DB commit 后、200/ACK 前 | Job `completed`，artifact `committed`，command `satisfied` | 已提交文件存在 | 重投 → begin 得 `skip`，或 `complete` 得 `already_accepted` → ACK，**不再调用 backend** |
| artifact 部分写入 | 无行、无 rename | 临时文件（不可见） | 清理临时文件；不产生"completed 但无 artifact" |

**"绝不出现 `completed` 但 artifact 不存在"** 由三层保证：
(i) 通用 `Database.set_status(..., 'completed')` 对**带 `execution_commands` 行的 Job**
由守卫 `require_committed_artifact_for_completion` 拒绝（`CompletedWithoutArtifactError`，
J2-R1-01）：要求同一事务内已存在 committed artifact 行与 `result_locator_json`/
`result_sha256`，否则整笔不写、也**不**把 command 结算为 `satisfied`。因此新执行面 Job 的
`completed` 实际只能由 §5.2 的结果提交事务写入；legacy（无 command 行）Job 行为不变。
(ii) 事务开始前文件已 `fsync` 并原子 rename 到
最终 locator；(iii) canonical 读取路径按 `result_sha256` 校验
（`result_artifacts_attempt_hash` 可直接定位被接受的内容，供 `already_accepted` 判定）。
SQLite 的 CHECK 不能跨表表达该不变式，因此它在 J2 以存储不变量测试固定（§8）。

### 5.3 单进程 / 单 writer / publisher guard

- **落库**：不设 publisher-owner/lease 行。guard 是既有的原子性机制：
  `claim_due_outbox` 在同一事务内 `pending`→`processing`（多调用者只有一个能改到），
  `recover_processing_outbox` 在进程启动时把遗留 `processing` 归还 `pending`
  （是按次恢复，不是按时间抢占）；写入只有 `Database._write` 一条路径。
- **落配置**：单 Server 进程（一个容器/一个服务单元）、单 publisher，
  由部署配置与启动路径保证；legacy dispatcher 与新 publisher **互斥**：
  同一进程不得同时启动两者，readiness 在两者同时启用时 fail-closed。
  **切换时点是 J5 的原子切换**（不是 J3）：J3 只引入 transport，**不在生产启动路径激活**
  新 publisher，生产消费者仍是 legacy dispatcher；J5 才移除 legacy dispatcher、
  激活新 publisher 并改写 public create（动机见 §8 交接风险 H1，时序见 §6 汇总规则 2）。
- 多 writer/多 Server 属 ADR-0002 冻结范围之外，不靠 schema 声称安全；
  J7/J8 以"单进程 + 单 publisher"为部署前提做 readiness 与资源验收。

## 6. 旧列与旧数据规则（保留 / 弃用 / 历史只读）

| 旧对象 | 类别 | 新执行面是否写入 | 规则 |
| --- | --- | --- | --- |
| `jobs.upstream_request_id` + `jobs_upstream` | **历史只读** | 否 | 旧 Nyralei 关联，新 Job 恒为 `NULL`；public `upstream.request_id` 的处置见 [public-compat-table](public-compat-table.md) §6.1 |
| `jobs.upstream_phase` | **弃用** | 否 | 旧 reconciler 观测；不再有 reconciler 扫描器写入或消费 |
| `jobs.reconcile_after` | **弃用** | 否 | 同上；Job 终态仍会被旧写路径置 `NULL`，不影响新链路 |
| `jobs.submit_started_at`/`submit_acknowledged_at` | 历史只读 | 否 | `submitting` 语义改由 outbox/command 发布记账表达（PRD §3） |
| `jobs.last_observed_at` | **弃用** | 否 | 由 `attempts.last_activity_at` + `worker_observations.last_seen_at` 取代 |
| `jobs.dispatch_attempts` | **弃用** | **禁止写入** | 语义固定为"旧 facade 投递计数"；新 Job 恒 `0` 且不再增长；`increment_dispatch_attempts`/`record_submit_started` 不再出现在新链路（[public-compat-table](public-compat-table.md) §6.3） |
| `jobs.upstream_status_json` | 历史只读 | 否 | 旧 Nyralei 原始状态快照，仅历史查询 |
| `jobs.progress` | 保留（旧列，形状不可改） | 新链路不直接写 | attempt 进展的权威是 `attempts.reported_progress`（`NULL`=unknown）。**读路径（J1-R1-01）**：store 读取时按**行级 plane** 解析——新链路 Job（存在 `execution_commands` 行）的 public `progress` 取自其当前/最近 attempt 的 `reported_progress`（无观测 → `None`）；历史 Job 仍取 `jobs.progress`。`_job_view` 渲染解析后的值，**不得**再用 `or 0.0`。public 呈现见 [public-compat-table](public-compat-table.md) §6.2 |
| `jobs.result_locator_json`/`result_sha256`/`result_schema_version` | **保留（canonical）** | 是（同一提交事务） | 既有定位语义与 hash 校验继续有效；与 `result_artifacts.committed` 行同事务一致 |
| `outbox`（核心列） | 保留 | 是 | 新链路只新增 `kind='command'` 行与 `command_id` 关联 |
| `outbox` 中 `kind='submit'` 行 | 历史只读 | 否 | 不被新 publisher 消费；不与新执行面双写、不双消费（baseline §6） |
| `webhook_deliveries` | 保留（Alpha 范围外） | 否 | 不进新链路，无新 writer（PRD 后续 webhook） |
| `clients`/`schema_meta` | 保留 | 是（clients 由启动配置轮换；schema_meta 由迁移写） | 不变 |

汇总规则：

1. 旧列一律**不 DROP**、不重写、不回填；新执行面只写新结构（加 `outbox` 的两个新对象）。
2. **不双写两个执行面，且不留无消费者窗口（J1-R1-04）**：新 publisher 只消费
   `kind='command'`，旧 dispatcher 只认识 `kind='submit'`；两者**任何时刻不得同时 active**，
   readiness 在检测到两者同启时 fail-closed。切换时序（与 protocol-v1 §2 一致）：
   J2 public 仍写 `submit`（legacy dispatcher 是唯一消费者）；J3 新 publisher **不在生产
   启动路径激活**（command 行只由隔离测试/内部驱动产生），故 J3–J5 无"有 submit 行却无
   消费者"的窗口；J5 **原子切换**（移除 legacy dispatcher + 激活新 publisher + public 改写）。
   旧 `submit` 行**不被翻译**成 JetStream command，也不被新 publisher 消费。
3. **旧非终态 Job 不自动迁入新执行队列**：003/004 无数据迁移，旧 Job 没有 command 行；
   J7 为它们指定历史查询/显式重新提交策略（ADR-0002 迁移与回滚）。
4. 旧 terminal Job/幂等/结果保持查询与 replay 语义（`jobs_idem` 不动）。

## 7. 版本记录与回滚（J2 / J7）

- **schema 版本**：`schema_meta`（行 = 已应用迁移）；`Database.schema_version()` 003 后为 3、
  004 后为 4。迁移执行器保证幂等与整体回滚（既有实现）。
- **protocol 版本**：`protocol_meta`（`internal_worker_http`/`command`/`begin`/
  `canonical_result` × `'1'`）。J2 启动时读取并与编译期常量比对：
  不一致则 `/internal/v1` fail-closed（`400 version_unsupported` 语义，protocol-v1 §3/§11），
  不静默降级；public v1 不受影响。
- **result schema 版本**：`jobs.result_schema_version`（002 引入，保留）与
  `result_artifacts.result_schema_version`（同事务同值）；canonical `schema_version='1'`。
- **J7 回滚**：回滚工具以 `schema_meta` 为唯一权威账本，只允许按版本逆序回退到显式声明的
  目标版本；不得改写 001/002；对 `execution_commands`/`attempts`/`result_artifacts`
  仍有活动数据（非终态 command 或 `active` attempt）的库必须先完成处置/备份校验，
  否则拒绝回退。`protocol_meta` 指明该库期望的 wire 版本，回退后必须与回退目标一致。
  具体备份/恢复演练在 J7 验收（B13）。

## 8. J2 交接清单（存储侧不变式，B03/B04/B05）

J2 必须用**新契约测试**证明以下存储侧不变式（每条给出可测形式）：

1. **B03·begin 幂等**：同 `(worker_id, incarnation, start_request_id)` 两次 begin 插入
   → 只有一行 attempt，第二次返回同一 `attempt_id`（含并发/重启后重放）。
2. **B03·至多一个 active**：对已有 active attempt 的 command 直接插入第二个 active
   → 唯一索引拒绝；supersede 路径在一次事务内旧行 `superseded` + 新行 `active`。
3. **B03·skip 不建 attempt**：Job 终态或 command ∈ 终态集合时 begin 返回 skip 且
   `attempts` 行数不变；Job 非终态但 command `satisfied` 同样 skip。
4. **B04·Job+command+outbox 同事务**：在三个 INSERT 中任一处注入失败 →
   `jobs`/`execution_commands`/`outbox` 三表都不留行；同 `(client_id, idempotency_key)`
   并发 create 只有一个赢家，且只有一行 command、一行 `kind='command'` 发布意图。
5. **B04·同 ID 重发**：puback 未确认时重复发布用同一 `command_id`；`outbox.attempts`
   递增但 `outbox` 行数、`execution_commands` 行数、`jobs` 行数都不变。
6. **B04·不做数据迁移**：在 001/002 已建立的库上应用 003/004 前后，
   `jobs`/`clients`/`webhook_deliveries` 行逐字不变，旧 `outbox` 行（含 `kind='submit'`）
   逐字不变；旧非终态 Job 没有 `execution_commands` 行。
7. **B05·当前 attempt 才能写**：supersede 后对旧 `attempt_id` 写
   progress/complete/fail → 拒绝，且 `jobs` canonical 列与 command 状态不变。
8. **B05·重复完成幂等 / 冲突拒绝**：同 attempt 同 `sha256` → `already_accepted` 且无新写；
   不同 `sha256` → `conflict_result`；Job 终态后的迟到 complete → `terminal_job`。
9. **B05/B09·completed ⇒ artifact 存在**：对每个 `status='completed'` 的 Job，
   `result_locator_json`/`result_sha256` 非空、存在一行 `state='committed'` 且三值一致、
   文件存在且 `sha256` 匹配；不存在"completed 但无 artifact"的行。
   **跨路径负向测试（J2-R1-01）**：对带 command 行的 Job 直接走通用
   `set_status(..., 'completed')` 必须被 `CompletedWithoutArtifactError` 拒绝，且 Job 状态、
   command 状态、artifact 行数、各表计数**均不变**；无 command 行的 legacy Job 仍可完成。
10. **崩溃点**（§5.2 四行）：临时文件未 rename、rename 后未 commit、commit 后未 ACK、
    部分写；每点可用文件/DB 中间态直接建模断言。
11. **终态结算**：任何 Job→终态写都在同事务把 command 结算为终态；
    不存在"Job 终态 + command pending/sent"的行。
12. **禁止项扫描**：新迁移与库内 DDL 不含 lease/到期/第二队列/调度器词汇（§1.2）。
13. **单一 outbox 消费者（H1，见下）**：`kind='command'` 行只能被新 publisher 消费；
    必须有一条测试证明 legacy 消费者不会改变它。

### 交接风险 H1：legacy dispatcher 会"退休"不认识的 kind

`src/stt_hub/server/outbox.py` 的 `read_retry_plan` 对 `kind != 'submit'` 返回
`ClaimOutcome(DONE, "unsupported_kind")`（第 261 行附近），即**旧 dispatcher 一旦认领
`kind='command'` 行就把它标记为 done 并退休**（不重试、不发布）。因此：

- J2 只落地 schema/store 与内部接口，**不得**在 `server/intake.py` 等启动路径上启用新
  命令创建（public create 继续写 `kind='submit'`，直到 J5 接线）；否则在旧 dispatcher
  仍在运行时，新命令的发布意图会被静默退休。
- J3 引入新 publisher，但**不在生产启动路径激活**它（command 行只由隔离测试/内部驱动
  产生），生产 outbox 消费者仍是 legacy dispatcher；因此 J3–J5 之间**不存在**"有 submit 行
  却无消费者"的窗口。
- **J5 做原子切换**：必须在同一次改动中移除/停用 legacy dispatcher 的启动、激活新 publisher、
  并改写 public create；readiness 在"两者同时启用"时 fail-closed。J3 的证据需证明隔离测试中
  `kind='command'` 行不会被 legacy 路径改写状态；J5 的证据需证明切换后不再有 submit 生产。
- 这条不是语义变更，而是两个消费者在同一张表上的互斥约束；若不接受该约束，
  备选是让新执行面不使用 `outbox`（见开放项 O2），但那会改变 B04 的措辞解释。

同时要求（**需要 lead 明确确认，见开放项 O1**）：以下既有 M1 测试把"facade 库只有 5 张表、
无 `worker_id`"写成硬断言，J2 必须**重定范围**而不是让它们红着集成：

- `tests/server/test_db.py`：`test_empty_database_migrates_to_latest_version`、
  `test_jobs_columns_match_prd_m1_001_exactly`、`test_002_adds_only_result_schema_version_and_query_indexes`、
  `test_no_worker_or_lease_vocabulary_anywhere_in_the_database`、`test_concurrent_first_open_and_migrate_converges`
  （`applied_versions() == [1, 2]`、`table_names() == FACADE_TABLES`、
  `BANNED_TOKENS` 含 `worker_id`）。
- `tests/server/test_migration_contention.py`：多处 `applied_versions() == [1, 2]` 与
  `len(_schema_meta_rows(path)) == 2`。
- 重定范围的原则：**只放宽"表集合/版本号/词汇"断言到 ADR-0002 边界**
  （允许 `worker_id` 观测列与新表；仍禁止 lease/到期/第二队列/DLQ/调度器），
  不放宽任何 public 语义或幂等/终态断言。

## 9. 显式非目标与开放项

不在本设计内：第二 queue/延迟队列/重投递表、lease/超时抢占、通用调度器、
多 Worker fencing、stage DAG、业务 event stream、public webhook/sync、exactly-once GPU、
把 `jobs.progress` 改成可空的重建式迁移、SQLite 之外的第二存储。

开放项（需 lead 决策，均不阻塞 J2 的可逆部分）：

- **O1（测试范围）**：§8 末尾的 M1 测试重定范围属于"superseded facade-only 边界的测试演进"
  还是"改变冻结语义"？本设计判定为前者（ADR-0002 已把执行面移入 Server），
  但该判定应由 lead 在 J2 开工前确认，避免复审争议。
- **O2（outbox 复用 vs 独立队列表）**：本设计让新执行面复用 `outbox` 以保持
  "Job+outbox 同事务"（B04/C02）字面成立（§3.3）。若 lead 倾向让
  `execution_commands` 自身充当发布队列（outbox 仅供旧面），需明确 B04 的措辞解释。
- **O3（command 终态集合）**：`failed`/`cancelled` 是本设计对 protocol-v1 §2
  command 状态集"终结集合"的落库澄清（skip 行为不变）。**已由 §9.1 决策采纳**
  （含 `failed`/`cancelled`）。以下为当时保留的备选分析：若 protocol-v1 只冻结为
  `{pending, sent, satisfied, exhausted}`，begin 的 skip 谓词需改为同时看 Job 终态——
  行为等价，但两文档必须同时修订。
- **O4（新 id 前缀）**：`attempt_id`=`att_`+32 hex、`artifact_id`=`art_`+32 hex 为本文新增；
  `cmd_`/`tr_` 已冻结。若 lead 希望统一开前缀清单，请在 J2 前追加到 protocol-v1。
- **O5（Worker 身份存储）**：本设计不建凭据表，Worker 身份与 secret 由配置注入（§3.4）。
  若 J2 倾向复用 `clients` 式库内 `token_hash` 表，需新迁移与本设计的词汇/测试同步调整。

### 9.1 lead 决策（2026-09-13，J1 包内）

| ID | 决策 | 交接约束 |
| --- | --- | --- |
| H1 | **确认风险成立**，按"单一 publisher、不双写两个执行面"处理：J2 不在启动/公开路径启用新命令创建；J3 引入 transport 但**不在生产启动路径激活**新 publisher（生产消费者仍是 legacy dispatcher）；**J5 原子切换**（移除 legacy dispatcher + 激活新 publisher + public 改写），readiness 在两者同启时 fail-closed | J2/J3/J5；已同步 `protocol-v1.md` §2、本文件 §5.3/§6 规则2/§8、`public-compat-table.md` §6.5 |
| O1 | **确认属测试演进，不是语义放宽**。旧 M1 测试把"facade-only 边界"（5 张表、`applied_versions==[1,2]`、`BANNED_TOKENS` 含 `worker_id`）写成硬断言，ADR-0002 已把执行面移入 Server，故 J2 必须重定其范围。**条件**：只能放宽"表集合/schema 版本/执行面词汇"，必须保留 lease/DLQ/第二队列/通用调度器禁令，且**不得**放宽幂等、终态、SSRF、result/artifact 原子性等语义断言 | J2；重定后的测试须在 evidence 中逐条列出"放宽了什么、保留了什么" |
| O2 | **采纳复用 `outbox`**（新增 `kind='command'` + `command_id`），保持 B04/C02"Job+outbox 同事务"字面成立；不新建第二个发布队列。代价是必须执行 H1 的单一消费者约束 | J2/J3 |
| O3 | **采纳落库澄清**：command 状态集含 `failed`/`cancelled`。已同步修订 `protocol-v1.md` §2（新增 command 状态集与 skip 谓词）与 §4，两文档一致 | 已在 J1 内修订 |
| O4 | **采纳** `att_`/`art_` 前缀并统一登记：`protocol-v1.md` §0 已加入 `artifact_id = art_`+32 hex | 已在 J1 内修订 |
| O5 | **保持配置注入** Worker 身份/secret（C03"配置固定 Worker identity + secret"）；Alpha 不建凭据表，避免扩大权限面与迁移面 | J4；若将来需要，走新迁移 + decision |

以上均属冻结边界内的实现细节选择，未改变拓扑、public 六状态/幂等、存储安全或
"无 lease/无第二队列"禁令；无需 decision proposal。
