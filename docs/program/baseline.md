# J0 迁移基线（R0）

- 包：J0 / baseline；验收：B01；日期：2026-09-13。
- 状态：candidate（本文档为设计/清点产出，不是 runtime 迁移验收）。
- J0 base commit：`2f4f22f`（分支 `m1/facade-alpha`）。
- 本文只描述既有事实与清点，不改变任何冻结语义。配套：
  [public-api-snapshot](public-api-snapshot.md)、[reuse-inventory](reuse-inventory.md)。

## 1. 包边界

目标：把"当前实际代码/测试/部署资产"与"ADR-0002 目标架构"的差距变成可执行的迁移清单，
使 J1 能直接在冻结契约上具体化 wire/状态/数据设计。

非目标（本包明确不做）：
Worker/JetStream/attempt 实现、恢复旧 WP、真实 NAS/GPU/音频操作、凭据读取、
旧 migrations 重写、旧 evidence/review 改写、旧组件的删除或切流。

输入：`src/`、`tests/`、`deploy/`、`scripts/`、`legacy/`、`poc/`（只读）、
旧 M1 evidence/reviews（只读）、ADR-0002/PRD/contracts/execution-plan。

可改区域：`docs/program/`、`docs/evidence/program/`；本包未改 `src/`、`deploy/`、
`pyproject.toml`、`.env.example`（见 §7 门禁的 runtime-untouched 检查）。

## 2. Git 与工作树基线

| 事实 | 值 |
| --- | --- |
| 分支 | `m1/facade-alpha` |
| 切换前 HEAD | `313ff7d`（工作树当时 clean） |
| 架构文档切换 commit | `2f4f22f` docs: switch the authoritative plan to the NAS Server-Worker architecture |
| J0 base | `2f4f22f` |
| base 时工作树 | clean |
| runtime 实现状态 | 旧 Nyralei facade，**NOT MIGRATED** |
| 发布状态 | JS Alpha **NOT RELEASED** |

本轮文档切换由 lead 以独立 commit `2f4f22f` 保留（未 push、未切流）。该候选的 manifest
指纹 `69004b51477e08b77defb3f1b9c0a42096b0c168ec148d6d47ad2714c82cabab`
与 `docs/evidence/program/architecture-transition-2026-09-13.md` 记录值**逐字一致**，
证明待审文档内容自切换证据写下后未被改动。

复核命令（本环境无 `rg`，改用 `grep`；结果与证据记录值相同）：

```sh
git ls-files --modified --others --exclude-standard | sort \
  | grep -v '^docs/evidence/program/architecture-transition-2026-09-13\.md$' \
  | xargs shasum -a 256 | shasum -a 256
```

存档快照核对：`docs/archive/nyralei-facade-2026-09-13/` 下 22 份文档对其
`git show 313ff7d:<path>`（即 `2f4f22f^`，本文档切换前的原路径内容）逐个 sha256
比对全部相同（22/22）；`INDEX.md` 为新增索引。
锚点必须用切换前 commit `313ff7d`：用切换后 HEAD 会得到 0/22。

**不伪造实现/集成 SHA**：J0 无 runtime 改动，因此本包不存在"实现候选 SHA"，
只有文档/清点候选（见 J0 evidence）。

## 3. Schema 快照（当前实际）

迁移文件不可变、由 `src/stt_hub/server/db.py` 在单事务内应用；`schema_meta.version`
为当前 schema 版本（现为 2）。

`001_facade_core.sql`：
- `schema_meta(version PK, applied_at)`
- `clients(id PK, token_hash UNIQUE, enabled)`
- `jobs(id PK, client_id FK, idempotency_key, request_fingerprint, source_type,
  source_locator_json, filename, size_bytes, input_sha256, model, language, diarize,
  min_speakers, max_speakers, metadata_json, status, progress, dispatch_attempts,
  submit_started_at, submit_acknowledged_at, reconcile_after, upstream_phase,
  last_observed_at, upstream_request_id, upstream_status_json, error_json,
  result_locator_json, result_sha256, schema_version, created_at, updated_at,
  started_at, completed_at, cancelled_at)`
- `outbox(id PK, job_id FK, kind, payload_json, attempts, next_attempt_at, status,
  last_error, created_at, sent_at)`
- `webhook_deliveries(event_id PK, job_id FK, event_type, payload_json, attempts,
  next_attempt_at, status, last_error, created_at, delivered_at)`
- 索引：`jobs_idem`(partial unique), `jobs_upstream`(partial unique), `jobs_dispatch`

`002_facade_extensions.sql`：
- `jobs.result_schema_version`（默认 `'1'`）
- 索引：`jobs_client_created`、`outbox_due`、`jobs_reconcile`

对新架构的差距（J1/J2 处理，**不重写旧迁移**）：
- 无 `execution_commands`/`attempts`/Worker 观测表 → J2 用新不可变迁移新增；
- `jobs_upstream.upstream_request_id` 唯一索引是 Nyralei 专属关联 → J1 决定替代身份；
- `outbox.kind` 现有 `submit` 一种，语义由 dispatcher 消费 → J2/J3 改为唯一 publisher；
- `webhook_deliveries` 属 Alpha 范围外（PRD 后续 webhook）→ J2 保留表、不进新执行链路；
- `dispatch_attempts` 语义（facade 投递次数）不得与 C02 的 attempt/投递计数混用 → J1 命名。

## 4. 公共 API 与兼容

完整 surface 见 [public-api-snapshot.md](public-api-snapshot.md)。要点：
public v1（canonical + OpenAI async）已实现且被 275+85 项 e2e 覆盖；
`upstream.provider` 当前硬编码 `"nyralei"`，是 C01 兼容表必须显式处置的字段。

## 5. 复用 / 替换 / 隔离清单

见 [reuse-inventory.md](reuse-inventory.md)。结论：provider-neutral 的
contracts/auth/errors/idempotency/source/observability/retention 可复用；
Nyralei 执行耦合（client/models/dispatcher/reconciler/cancel 上游部分/outbox wiring）
必须替换；`legacy/`、`poc/` 执行器、`tests/nyralei`、`tests/fakes/fake_nyralei`
只作历史或隔离，不直接复活。

## 6. 旧数据与非终态处理分类

| 类别 | 现有事实 | 新架构处置（J1/J2/J7） |
| --- | --- | --- |
| terminal Job（completed/failed/cancelled） | 结果/幂等已 durable | 保留查询与 replay 语义；J7 历史只读视图 |
| 非终态 Job（queued/submitting/processing） | 关联 Nyralei `upstream_request_id` | **不自动转投 JetStream**；J7 定隔离/显式重提策略 |
| 幂等记录 `(client_id, idempotency_key) + fingerprint` | `jobs_idem` 唯一索引 | 必须跨迁移保留，否则 C01 幂等语义破坏 |
| `outbox` 未发送项 | dispatcher 消费 | 不得被新 publisher 与旧 dispatcher 同时消费（不双写） |
| artifact（input/result locator + hash） | 文件在 storage，DB 存 locator/hash | locator 语义保留；J2 结果原子写方案要兼容旧布局 |

关键约束：旧部署只作短期回退资产，**不同时消费同一个 Job**；迁移与回滚在 J7 验收。

## 7. Test 分层与 J0 运行证据

计划分层（后续包按此收集证据，不把下层冒充上层）：

| 层 | 内容 | 引入包 |
| --- | --- | --- |
| L0 local unit/contract | `tests/` 全量，无真实网络/GPU | 已有 |
| L1 isolated real broker | 真实本地 nats-server + 临时卷 | J3 |
| L2 synthetic backend E2E | 真实 broker + Server 进程 + synthetic backend | J4/J5 |
| L3 approved single 4070 | 真实 WhisperX GPU | J6（可提前）/J8（必须关闭 B10） |
| L4 approved real NAS | 真实平台部署/资源/RPO | J8 |

本次 J0 运行（local）（完整记录见 J0 evidence）：

| 检查 | 命令 | 结果 |
| --- | --- | --- |
| 完整本地套件（首次） | `.venv/bin/python -m pytest -o addopts='' -q` | 1；**11 failed, 1897 passed**（见 §8） |
| 完整本地套件（修正 PATH 后） | `PATH="$PATH:/usr/local/bin" .venv/bin/python -m pytest -o addopts='' -q` | 0；**1908 passed, 2 warnings**, 73.20s |
| compileall | `.venv/bin/python -m compileall -q src tests` | exit 0 |
| diff 空白 | `git diff --check` | exit 0 |
| 运行制品 | 变更集文件名扫描 db/audio/model/env | 无命中 |
| secret 形状 | 变更文本扫描 token/private key/签名 URL | 无命中 |
| runtime 未改 | `git diff --name-only -- src deploy pyproject.toml scripts .env.example` | 空 |

1908 passed 与 `architecture-transition-2026-09-13.md` 记录一致，说明本次未引入回归。

## 8. 已知失败归属

- **11 项 `tests/deploy/test_entrypoint.py` 失败**：这些测试断言公布制品由**真实**
  `docker compose config` 渲染；本 Harness 沙箱的 PATH 只有
  `runtime-commands/bin:/usr/bin:/bin:/usr/sbin:/sbin`，不含 `/usr/local/bin`，
  因此 `shutil.which("docker")` 返回 None，`_docker_compose_command()` 断言失败。
  机器上 `docker` 实为 `/usr/local/bin/docker -> OrbStack xbin/docker`（v5.1.2，可用）。
  → 归属：**环境/PATH 差异，不是代码回归**。修正 PATH 后同命令 1908 passed。
- **工具依赖事实**：切换证据中的 manifest 复现命令使用 `rg`，本环境无 `rg`
  （`rg: command not found`）；用 `grep -v` 等价命令得到同一指纹。
  → 归属：证据文档的复现命令工具依赖，非 gate 失败；不改写旧证据，在此记录等价命令。
- 无其他已知失败。旧 M1 RC1 仍 HOLD（G08/G12）、Garage 条件 claim/fencing 未证明，
  该历史结论原样保留，不因 J0 重跑而改变。

## 9. J0 暴露的 J1 处理项

1. C01 兼容表须显式处置 `upstream.provider`（现硬编码 `"nyralei"`）与
   `upstream.request_id`（Nyralei 请求 id）：历史保留/null/弃用，不伪造 Nyralei。
2. C02 计数命名：现有 `dispatch_attempts` 不得与新 attempt/broker delivery 计数混用。
3. 非终态 Job 迁移边界与 `jobs_idem` 幂等跨迁移保真。
4. `submitting` 语义从"Nyralei HTTP 不确定"改为"本地投递准备/等待 broker ACK"时，
   与旧 `upstream_phase/reconcile_after` 列的共存/弃用规则。
5. 现有 `outbox.kind='submit'` 到 JetStream command 的类型映射与 single-publisher guard。
6. **progress unknown 表示**：`jobs.progress` 为 `REAL NOT NULL DEFAULT 0` 且公共视图渲染
   `float(... or 0.0)`，"未报告进度"与"真实 0%"不可区分；PRD §3 要求不伪造百分比。
   J1 兼容表须明确 unknown 表示，J5 落实（详见 public-api-snapshot §6）。

## 10. 唯一下一包

J0 通过隔离复审并集成后，唯一下一包为 **J1：冻结 wire/状态/数据设计（R0）**
（前置 J0；产出 `docs/program/protocol-v1.md`、schema/migration design、公共兼容表、
OpenAPI/JSON schema fixtures 与契约测试）。在 J1 复审 PASS 前不集成依赖它的 J2。
