# 运维 runbook：只读面板、备份/恢复与兼容回滚（J7 / R3）

- 包：J7 / R3；验收：B11 / B12 / B13；日期：2026-09-13。
- 配套：[PRD](prd.md) §7/§8/§9、[protocol v1](protocol-v1.md) §3.1/§12、
  [schema 设计](schema-design.md) §7、[公共兼容表](public-compat-table.md) §6.6/§12、
  [验收矩阵](acceptance-matrix.md)。
- 性质：**运行手册**。命令、前置、失败模式与回滚入口都写在这里；真实 NAS/GPU 操作需要
  单独授权（见 `docs/program/status.md` 的"真实 gate 未授权"）。

本文只描述 J7 交付的三样东西：只读 operator 面板（`/operator`）、
在线备份/恢复工具（`python -m stt_hub.operator_ops`）、以及兼容回滚演练路径。
它不改变任何冻结语义；所有命令都在 NAS 本机、以服务用户身份、对本地路径执行。

---

## 1. 凭据与权限（B11 / B12）

三个 principal，互不替代：

| principal | 凭据 | 可访问 | 拒绝时 |
| --- | --- | --- | --- |
| client | `STT_HUB_CLIENT_TOKEN`（或 `_FILE`） | `POST/GET /v1/transcriptions*`（**owner scope**：只能看自己的 Job） | `401 unauthorized` |
| Worker | `STT_HUB_WORKER_TOKEN` + `X-Worker-Id` | `/internal/v1/*`（begin/source/progress/complete/fail/status/commands） | `401 unauthorized` |
| **operator** | `STT_HUB_OPERATOR_TOKEN`（或 `_FILE`） | `/operator`、`/operator/jobs/{job_id}`、`/operator.json`、`/operator.json/jobs/{job_id}`（**全部 GET**） | `401` / 错 principal `403 forbidden` |

规则（每条都有可失败测试，见 `tests/server/test_operator_panel.py`）：

1. **未配置就是关闭**：不设置 `STT_HUB_OPERATOR_TOKEN` 时，所有 `/operator` 请求 `401`。
   不存在"没配凭据所以放行"的分支。
2. **空值是启动拒绝**：`STT_HUB_OPERATOR_TOKEN=`（或空的 `_FILE`）让进程启动失败，
   而不是静默关闭面板。
3. **client 凭据访问 `/operator` → `403`**（凭据有效、principal 不对）；operator 凭据访问
   公开 Job 写路由或 `/internal/v1` → `401`；Worker 凭据访问 `/operator` → `403`。
4. 凭据**只**经 `Authorization: Bearer` 头。面板不把凭据写进页面、URL、query 或 cookie，
   页面带 `Cache-Control: no-store`（JSON）且不引用任何外部资源。

凭据注入优先级（与其余 secret 一致，见 `stt_hub.secrets`）：
`STT_HUB_OPERATOR_TOKEN` > `STT_HUB_OPERATOR_TOKEN_FILE` > `$CREDENTIALS_DIRECTORY/stt_hub_operator_token`。
轮换 = 换文件 + 重启；`repr`/日志只有 `sha256:<12hex>` 指纹。

## 2. 只读面板（B11）

```
GET /operator                        # HTML，服务端渲染，无 JS、无外部资源
GET /operator?status=processing&limit=50&cursor=<opaque>
GET /operator/jobs/{job_id}          # 任务详情：阶段时间线 / attempts / artifacts / 错误类别
GET /operator.json                   # 同页面的机器可读镜像（stt.operator.v1）
GET /operator.json/jobs/{job_id}     # 单任务镜像（stt.operator.job.v1）
```

查看方式（NAS 本机；面板不绑定公网）：

```sh
# 只读查询，凭据只在头里，绝不进 URL
curl -sS -H "Authorization: Bearer $STT_HUB_OPERATOR_TOKEN" \
  http://127.0.0.1:8080/operator.json | python -m json.tool | head -60
```

**面板覆盖的字段**

| 分区 | 字段 |
| --- | --- |
| 任务列表/详情 | `job_id`、`client_id`、`status`、`plane`（new/legacy）、`source_type`、`age_seconds`、`command_state`、`attempt_count`、当前 attempt、错误 `category`/`retryable` |
| 阶段与 age | `created_at`/`updated_at`/`started_at`/`completed_at`/`cancelled_at`、`last_activity_at` + `last_activity_age_seconds` |
| artifact | `committed`/`staged`/`orphan` 计数、`sha256`、`size_bytes`、`result_schema_version`、`committed_at` |
| Worker | `state`（`loading`/`idle`/`working`/`error`/`offline`/`unknown`）、`reported_phase`、`stale`、`last_seen_at` + age、`last_activity_at`、`error_class`、`incarnation`、capabilities |
| GPU/VRAM | `gpu_vram_free_bytes`/`gpu_vram_total_bytes`（未观测 = `null`，不是 0） |
| broker | `reachable`、`error_class`、`sampled_at`/`age_seconds`/`stale`、stream `messages`/`bytes`、consumer `pending`/`ack_pending`/`redelivered`/`waiting` |
| outbox | `kind='command'` 的 `pending`/`processing`/`done`/`failed` 计数、`limit`、`at_limit` |
| storage | `used_bytes`、`high_water_bytes`、`over_high_water`、retention 天数 |
| 迁移 | `planes`（new plane total/active、legacy terminal/non-terminal）、`schema_meta` 版本、`protocol_meta` 版本 |

**诚实性（不可放宽）**

- 缺失指标显示 `unknown` / `null`，**绝不**显示 `0`；`progress` 未上报显示 unknown，
  真实 `0.0` 仍显示 0%（J5 行级 plane 语义）。
- `now - last_seen_at > STT_HUB_OPERATOR_STALE_SECONDS`（默认 60，通常等于
  `STT_HUB_WORKER_STALE_SECONDS`）或无任何观测 → `offline`/`unknown`，**不**显示 healthy。
  `offline` 是读取时判定，DB 行不被改写（protocol-v1 §3.1）。
- broker 采样失败会把计数清回 `null` 并记 `error_class`，不把上一次读数当新读数用。
- 未配置 broker / publisher 时 broker 段显示 `not sampled`。

**隐私（不可放宽）**

面板投影逐字段构造，**不包含**：`filename`、`source_locator_json`、对象 key、presigned URL、
`metadata_json`、`upstream_request_id`、`upstream_status_json`、`result_locator_json`、
transcript 正文、任何 token。列表/详情只给安全 ID、状态、计数、hash、字节数、时间与错误类别。

**只读边界**

面板路由全部 `GET`；页面无 `<form>`/`<script>`/`<link>`/`<img>`，无 `javascript:`，
无任何 `http(s)://` 引用（NAS 离线可用）。浏览器**不能**发布/ACK/cancel/改 Worker。
运维动作仍走 shell + 本 runbook，且真实 NAS 写入需单独授权。

### 2.1 broker 观测的边界

面板的 broker 数字来自 `stt_hub.operator_broker.BrokerObserver`：它用**自己的 NATS 客户端连接**
周期性调用只读的 `stream_info`/`consumer_info`（`stream_state`/`consumer_state`），
**不发布、不认领、不 ACK/NAK、不声明 stream/consumer、不写任何 DB 行**。
`STT_HUB_OPERATOR_BROKER_SAMPLE_SECONDS=0` 关闭采样（面板显示 `unknown`）。
它不是一个消费者，也不是第二条队列/lease。

## 3. 旧数据与迁移策略（B13 的查询部分）

`planes` 与 `legacy_nonterminal` 分区呈现旧 facade 面（没有 `execution_commands` 行）的 Job：

| 旧数据 | 面板表现 | 允许的运维动作 |
| --- | --- | --- |
| 旧 **terminal** Job（completed/failed/cancelled） | 历史只读，可查询；public `/result`、`/artifact/*` 仍按 hash 校验回放 | 只读；retention 到期后由 cleanup 回收内容（行保留） |
| 旧 **非终态** Job（queued/submitting/processing） | 历史只读，标 `(isolated)`；面板给出策略文字 | **不**自动迁入新执行队列、**不**自动置 failed；要重跑就**以新 `Idempotency-Key` 提交新 Job**（旧 Job 保留审计） |

保真事实（可复现验证）：

- `jobs_idem` 索引跨迁移不变：同 `(client_id, Idempotency-Key)` + 同指纹重放仍返回原 Job；
  同 key 不同内容仍 `409 idempotency_conflict`。
- 新 publisher **只**取 `outbox.kind='command'`；旧 `kind='submit'` 行永远不进 JetStream。
- `schema_meta`（迁移版本）与 `protocol_meta`（wire 版本）都在面板与
  `/operator.json` → `versions` 里可见，用于判定库处于哪一面。

显式重提（不新增 retry 端点，C01）：

```sh
curl -sS -X POST http://127.0.0.1:8080/v1/transcriptions \
  -H "Authorization: Bearer $STT_HUB_CLIENT_TOKEN" \
  -H "Idempotency-Key: redo-$(date +%s)" \
  -F file=@/path/to/audio.wav
```

## 4. 在线备份（B13）

**前置**：能读 `STT_HUB_DB` 与 `STT_HUB_STORAGE` 的本地路径；目标目录在另一个卷/主机上
（备份与生产同盘不是备份）。Server **可以继续运行**：数据库用 SQLite 在线备份 API 取一致快照，
存储树逐文件复制并计算 hash。

```sh
python -m stt_hub.operator_ops backup \
  --db      /var/lib/stt-hub/stt-hub.sqlite3 \
  --storage /var/lib/stt-hub/storage \
  --out     /var/backups/stt-hub/$(date -u +%Y%m%dT%H%M%SZ)
```

产物：

```
<out>/manifest.json     # schema/created_at/database_facts/files[{path,sha256,size_bytes}]/content_sha256
<out>/db.sqlite3        # 在线快照（先写 .partial，fsync 后 rename）
<out>/storage/...       # 与 storage root 同相对布局（符号链接不跟随）
```

`manifest.json` 记录数据库结构事实（`schema_meta` 版本、`protocol_meta`、各表行数）与
每个文件的 sha256/size，因此"这份备份是哪一个库"是可判定的，而不是靠文件名猜。

**校验（每次备份后立刻做）**：

```sh
python -m stt_hub.operator_ops verify --backup /var/backups/stt-hub/<stamp>
# ok:true 才继续；ok:false 时 problems[] 给出缺失文件/大小不符/sha256 不符/
# integrity_check 失败/行数不符/清单被改 的具体条目
```

四类独立校验：文件存在与大小、文件 sha256、清单自身 `content_sha256`、
数据库 `PRAGMA integrity_check` + 结构事实。**损坏或截断的备份一定被检出**，
`restore` 在校验失败时**拒绝执行**。

`inventory` 用于盘点（只给目录与计数，不列私有文件名）：

```sh
python -m stt_hub.operator_ops inventory --backup /var/backups/stt-hub/<stamp>
```

**失败模式**

| 现象 | 含义 | 处理 |
| --- | --- | --- |
| `database does not exist` | `--db` 路径写错或库还没建 | 先确认 `STT_HUB_DB` |
| `source database failed PRAGMA integrity_check` | **生产库已损坏** | 停写、立刻按 §5 从最近一份 `ok` 的备份恢复；不要继续跑 |
| `<out> is not empty` | 目标目录里有别的东西 | 换目录，或确认后 `--overwrite` |
| `verify` 报 sha256/size mismatch | 备份介质损坏或被改动 | 丢弃该备份，用更早一份并复盘介质 |
| `verify` 报 `row count mismatch` | 快照与清单不是同一时刻 | 丢弃（正常情况下不会发生） |

## 5. 恢复（B13）

**前置**：Server 已停止（恢复是文件系统操作；Server 运行时换库会让写连接指向旧 inode）；
目标 `--db`/`--storage` 路径明确。

```sh
# 1) 先验证要恢复的备份
python -m stt_hub.operator_ops verify --backup /var/backups/stt-hub/<stamp>

# 2) 停 Server（systemd 示例）
sudo systemctl stop stt-hub

# 3) 恢复（--overwrite 才会覆盖已存在的 db；storage 逐文件复制回去）
python -m stt_hub.operator_ops restore \
  --backup  /var/backups/stt-hub/<stamp> \
  --db      /var/lib/stt-hub/stt-hub.sqlite3 \
  --storage /var/lib/stt-hub/storage \
  --overwrite

# 4) 启动并观察
sudo systemctl start stt-hub
curl -sS http://127.0.0.1:8080/readyz
curl -sS -H "Authorization: Bearer $STT_HUB_OPERATOR_TOKEN" \
  http://127.0.0.1:8080/operator.json | python -m json.tool | head -40
```

`restore` 的成功判据是**恢复后重新校验**：数据库 `integrity_check == ok`、
`schema_meta` 版本与清单一致、各表行数与清单一致，否则命令以非 0 退出并说明差异。
只恢复数据库而不动存储用 `--skip-storage`（例如只回滚 DB 状态、保留当前媒体）。

**恢复后必须确认**（J7 集成切片自动覆盖）：

1. `/readyz` 的 `database`/`storage`/`publisher`/`operator_panel` 检查符合预期；
2. `/operator.json` 的 `versions` 与备份清单一致；
3. 之前创建过的 Job 仍在（新面/旧面按行判定），`progress` 未上报仍是 `null`；
4. Worker 观测恢复后若心跳已过期，面板显示 `offline` 而非它最后一次上报的 phase；
5. broker 采样在重启后自行重连（`reachable` 回到 `true`）。

## 6. 兼容回滚（B13）

回滚有两条路，**优先第一条**。

### 6.1 主路径：恢复升级前的备份

只要在升级前按 §4 做过一次 `ok` 的备份，回滚就是"停服务 → `restore` → 用旧版本二进制启动"。
这条路径不依赖任何回滚工具逻辑，是 `docs/program/schema-design.md` §7 指定的语义。

### 6.2 就地回滚（演练/无可恢复备份时）

```sh
# 前置判断：这个库能不能回退？会给出全部拒绝理由，而不是只报第一条
python -m stt_hub.operator_ops rollback-preflight \
  --db /var/lib/stt-hub/stt-hub.sqlite3 \
  --to 2 \
  --confirm-backup /var/backups/stt-hub/<stamp>
```

拒绝条件（任一命中即 `ok:false`）：

- `--to` 不是本仓库发布过的版本（1/2/3/4）；
- `--to` 不低于当前 `schema_meta` 版本；
- **有活动执行数据**：`execution_commands` 存在非终态行，或 `attempts` 存在 `active` 行
  （回退会让 Worker 可能仍在执行的任务悬空）；
- `--confirm-backup` 缺失或该目录 `verify` 不通过。

通过后执行（两个显式确认，缺一不可）：

```sh
python -m stt_hub.operator_ops rollback-apply \
  --db /var/lib/stt-hub/stt-hub.sqlite3 \
  --to 2 \
  --confirm-backup /var/backups/stt-hub/<stamp> \
  --allow-downgrade \
  --drop-newer-tables          # --to < 3 时必须：新版本迁移无法在旧表存在时重建
```

行为与边界：

- 删除 `schema_meta` 中高于 `--to` 的行；`--to < 3` 时另外删除
  `result_artifacts`/`attempts`/`execution_commands`/`worker_observations`/`protocol_meta`
  与 `outbox.command_id`（**且仅这些**）。
- **不**改 `001–004` 迁移文件，**不**动 `jobs`/`clients`/`outbox`/`webhook_deliveries` 的旧行。
- `--to >= 3` 时需要执行面为空（否则再升级会撞 "table already exists"），
  `rollback-apply` 会直接拒绝并提示改用恢复备份或降到 3 以下。
- 演练可复现：回退后重新用新版本启动，迁移会重新应用（`schema_meta` 回到 `[1,2,3,4]`），
  旧的 terminal / 非终态 Job 逐字保留（`tests/server/test_operator_ops.py::test_rollback_rehearsal_keeps_every_old_row`）。

### 6.3 回到旧 facade 形状所需配置（显式步骤）

回滚的目标形状是"不再有 Nyralei/Kafka 消费、旧 dispatcher 只作短期回退资产"之前的部署姿态。
以环境变量显式声明（不要靠默认值）：

```sh
STT_HUB_SINGLE_PROCESS=true
STT_HUB_JS_PUBLISHER_ENABLED=false   # 显式只读/回退姿态：不发布任何 command
# 旧 facade 回退需要旧版本二进制（自带 legacy dispatcher 启动路径）。
# 新版本二进制在 publisher=false 时 /readyz 报告 "no outbox consumer" 并保持 not-ready，
# 这是设计上的 fail-closed，不是故障。
```

注意：**任何时刻不得两个 outbox 消费者同时 active**（旧 dispatcher 与新 publisher）。
`create_app` 在两者同启时直接拒绝启动（H1）。

## 7. 容量、retention 与 SIGTERM（B12/B13）

- **retention 只删 terminal 且过期**：`RetentionCleaner` 的候选查询只取
  `completed`/`failed`/`cancelled`，且 `_consider` 再有一道独立守卫；活动 Job（含 queue 中
  有 pending/processing outbox 的 Job）**永不删除**。DB 行永不删除，只回收 input/result/
  artifact 文件并把 locator 标 `cleaned_at`（此后 `/artifact/*` 是诚实的 `404`）。
- **disk-full / backpressure 仍是 `507 storage_full`**：超过 `STT_HUB_STORAGE_HIGH_WATER_BYTES`
  时新上传/取源被拒；`0` 表示不限。broker 容量压力由 publisher 暂停认领（`at_capacity`），
  面板 `outbox.at_limit` 显示"到界"。
- **SIGTERM**：uvicorn 收到 SIGTERM 后走 lifespan 关闭路径——先停 broker 采样线程，再停
  cleanup、publisher、dispatcher，最后关 DB；进程以 `-15` 退出，**不需要 kill**。
  重启后面板数据完整（Job/Worker 观测/broker 采样），见
  `tests/integration/test_operator_e2e.py`。
- **readiness 叙述（J5-R1-05 复核）**：目标拓扑下 `nyralei`/`nyralei_config` 为 informational；
  门禁项是 `database`/`storage`/`publisher`（生产入口必须有 outbox 消费者）；
  `cleanup`/`garage_config`/`operator_panel` informational。

## 8. 故障排查速查

| 症状 | 先看 | 常见原因 |
| --- | --- | --- |
| `/operator` 返回 401 | 服务端是否设置了 `STT_HUB_OPERATOR_TOKEN`；`/readyz` 的 `operator_panel` | 未配置（设计如此）；或空值启动拒绝 |
| `/operator` 返回 403 | 你用的是 client/Worker 凭据 | 三 principal 不通用；换 operator 凭据 |
| broker 段长期 `unknown` | `STT_HUB_NATS_URL`、publisher 是否启用、`STT_HUB_OPERATOR_BROKER_SAMPLE_SECONDS` | 未配 broker / 采样被设为 0 / broker 不可达（看 `error_class`） |
| Worker 显示 `offline` 但有 phase | `last_seen_at` 与 `STT_HUB_OPERATOR_STALE_SECONDS`，再核对 Worker 进程/日志 | 正常运行的 Worker 应按 `status_interval_seconds` 周期报活；若仍过期，先按进程托管/网络故障处理；`last_seen_at` 只表示报活，不代表 pipeline 健康 |
| `progress` 是 unknown | 该 Job 是否真的上报过 `reported_progress` | 未上报就是未知；只有 attempt 上报真实值才显示百分比 |
| `legacy non-terminal` 不为 0 | `planes` 与 `rollback-preflight` | 旧面残留；按 §3 显式新 key 重提，不要原地改状态 |
| `restore` 退出非 0 | `verify` 的 `problems[]` | 备份损坏/清单被改/行数不符 |
| `rollback-preflight` 拒绝 | `reasons[]` 与 `execution_plane` | 有活动执行未结算，或没有验证过的备份 |

## 9. 未完成 / 需要授权的部分

- 真实 NAS 上的 systemd/卷/端口落地、真实备份介质与恢复演练：**J8**（无授权，本 runbook
  的命令与校验口径已就绪）。
- 真实 4070/WhisperX 的 stage/GPU 观测数值：**B10 真实 gate = pending → J8**。
- 浏览器渲染 gate（Playwright 等）：本机无该工具链，**not_run**；J7 改用 HTTP 层
  UI smoke（真实 GET + 解析实际渲染内容 + 断言必需元素/字段/脱敏），见 evidence §UI。
