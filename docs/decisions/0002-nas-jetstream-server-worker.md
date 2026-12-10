# ADR-0002：NAS + 自有 Server/Worker + JetStream

- 日期：2026-09-13（2026-12-11 原地重构，修正结果制品的存储归属）
- 状态：Accepted
- 覆盖：旧 Nyralei facade-only/Gen8/Kafka 产品架构与旧 M1 实施计划。
- 历史事实：PoC 与旧 M1 evidence/reviews 原位保留，禁止改写失败。
- 实施入口：[program](../program/README.md)。

## 决策与理由

NAS 是长期常驻目标，不依赖将控制面迁到 Gen8 Debian VM。负载基线为每天十几到上百条，
保留几千条/天的增长空间；GPU 工时/媒体存储与消息吞吐分开评估。
目标是低资源、易部署、可恢复、后端可替换、可观察，不是大规模 streaming 平台。

采用自有应用级 Server/Worker harness + JetStream；集成 WhisperX/pyannote/ffmpeg，
不开发模型、broker 或通用分布式执行平台。Nyralei 完成了 PoC 的复用使命，但其 Kafka
耦合、非持久原生 status、缺 public 幂等/cancel、双状态关联与 JetStream fork 成本，
不适合作为本目标长期必需依赖。此为架构取舍，未做两种实现工时/资源实测。

## 冻结边界

NAS：一个 Server 进程（API + SQLite WAL + outbox publisher + 小型只读面板）、
一个 NATS Server 开 JetStream FileStore、持久卷；不部署 Nyralei API/Kafka。
4070 工作站：一个自有 Worker、并发 1，CPU 取源/ffmpeg 与 GPU pipeline 在 Worker 侧。
SQLite 和 JetStream 使用目标设备本地持久卷，不默认使用 NFS/SMB 共享挂载。

Server 为唯一 canonical Job 权威。JetStream 为唯一任务投递/重投递机制。
HTTP internal 协议承担执行授权、刷新 source、阶段报告与 durable result 接受；
不是第二任务分发 API。Worker 不访问 SQLite，不持有 Garage 管理凭据。
一个逻辑执行命令可多次投递；Server 维护 attempt 接受与终态，拒绝已撤销 attempt 的写入。
这不是阻止旧 GPU 进程继续运行的 fencing，也不是一个 processing lease scheduler。

公共 v1 保持异步 Job、client 幂等与 canonical result；provider-neutral Worker/backend。
公开六状态保留，包括 submitting（准备/等待 broker 接受阶段），不是旧 HTTP uncertainty。
只读面板在首个可用 Alpha 内；Windows tray、质量新特性、多 backend/Worker 后续分包。

## 结果与源数据的存储归属

STT-Hub 是转录执行服务，不是长期归档系统。计算与存储分离的边界是：进程、SQLite、
JetStream 和临时文件留在 NAS 本地盘；**结果在保留窗内由 Server 持久化并作为唯一
权威副本**，保留窗结束后由调用方负责长期保存。

- **结果制品**：JSON、TXT、SRT 写入本地 durable storage，SQLite 记录 hash 与
  locator。保留窗（默认 30 天，可配）内 `/result` 与 `/artifact/{fmt}` 可读；
  到期回收后返回 404，Job 行保留用于状态与审计。
- **原始音频**：不归档。`upload`/`url` 源只在本地 `sources/` 暂存，供 Worker 在
  执行期取源；任务进入终态后按独立的 input retention（默认 7 天）回收。`garage`
  源本来就只存对象身份，Server 签发短期 GET，不复制第二份音频。
- **调用方责任**：在结果保留窗内取走并自行持久化。需要长期保存、版本、备份或
  跨系统共享时，由 media-archive/social-archive 等资产库负责，而不是把转录控制面
  变成资产库。
- **可选 Garage 输入**：`from-object` 只是输入适配器，让已有对象免于重复上传；
  它不使 STT-Hub 成为对象存储的用户或结果归档者。
- **单一权威**：保留窗内本地结果是唯一权威；不做本地与对象存储双写，也不承诺
  窗口外可恢复。到期删除是保留策略，不是故障。

这样做的理由不是“对象存储不重要”，而是职责边界：结果只有很小的 JSON/TXT/SRT，
1908 个历史 Job 合计约 11.5 MiB；本地保留窗足以覆盖客户端取结果、重试和短期回看。
把结果改存 Garage 会额外引入对象写入、locator、回源读取、历史 backfill、缓存一致性
和对象存储不可用时的 503 语义，却只重复资产库已经负责的长期保存能力。真正的
“存储与程序分离”属于 media-archive 这类资产库；转录执行服务只需要有界本地存储。

Garage 仍可经现有私有路径作为可选输入源访问，localhost/Tailscale 绑定不变。

## 可靠性与资源

接受 at-least-once；消息去重不是 GPU exactly-once。publish ACK 不确定时重发同一 command ID；
Worker 完成报告幂等，Server durable 接受结果后才 ACK。
broker 续期与执行状态心跳职责分离；不靠“心跳在线”无限掩盖 pipeline 卡死。
单节点可暂时不可用；UPS/fsync/RPO/备份须在 NAS 部署前实测并声明，不能承诺断电零丢失。
max_memory_store 不是 NATS RSS 限额。

结果在保留窗内可恢复；窗口外由调用方负责。NAS 单盘或整机故障可能丢失窗口内的
结果，这是执行服务的边界，不是归档承诺。需要更强 RPO 的消费方应在拿到结果后立即
持久化；Server 侧备份至少覆盖 SQLite、幂等记录与保留窗内的结果。

单 Worker 限制继续有效；Garage claim/fencing 未证明。未来增加 Worker 必须新 ADR，验证
消息重投递重叠、旧执行者迟到、结果竞争和存储 fencing，不能沿用失败门禁为 PASS。

## 替代方案

- 保留 Nyralei、增加 NATS transport：保留部分执行复用，但维护更深 fork 与双状态体系，未选。
- SQLite + HTTP polling：当前负载可能足够，但把投递/续期/重投责任重新放回应用；
  本轮选 JetStream，避免另写持久任务队列。
- 结果以 Garage 为唯一主存储：把转录执行服务变成半个归档系统，增加对象写入、
  locator、回源、backfill 与缓存一致性，重复资产库职责；不选。
- 结果只存本地盘且不设保留窗：实现最省事，但会让结果无限累积；不选。本项目采用
  本地存储 + 独立 result retention，窗口内可读、到期回收。
- 结果存入 SQLite BLOB：会把大对象和事务/WAL 绑在一起，放大 checkpoint 与备份
  成本；不选。
- Celery/Redis 或 Kafka：无当前必需能力足以抵消额外常驻/维护组件，未选。
- 从零开发推理/复杂分布式调度：不符合“胶水 + 最小自有产品层”，禁止纳入本轮。

## 迁移与回滚

保留已有 public API/auth/source/idempotency/store/result/security 测试中仍适用的部分。
替换 Nyralei client/reconcile 与执行出口；不直接复活 legacy Worker。
旧部署只作短期回退资产，不同时消费同一个 Job；不双写两执行面。
旧非终态 Job 不自动转投 JetStream；备份后保留旧关联，由历史只读视图或旧只读库查询，
显式新 key 才创建新链路 Job。迁移与兼容回滚在 J7 验收，旧不可变 migrations 不重写。
下线旧组件只在新链路 J9 PASS、切流授权明确、旧任务处理方案落实后执行。

从“结果长期归档”方案回退不需要数据迁移：对象写入尚未实现，现有本地结果继续按
result retention 到期回收。若未来某个消费方需要对象导出，应在其侧或独立导出适配器
实现，不改变 Server 的 canonical 存储与公共 API。

## 变更治理

lead 可在冻结边界内决定内部路由/布局、选库与测试工具、参数调优、委派方式。
改变 NAS/单 Worker/唯一任务 broker/public 终态与幂等/存储安全等语义，需要带影响与
迁移计划的 decision proposal 及负责人批准。等待决定只限制相关动作，不停止安全施工。
