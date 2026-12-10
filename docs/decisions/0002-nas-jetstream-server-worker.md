# ADR-0002：NAS + 自有 Server/Worker + JetStream

- 日期：2026-09-13（2026-12-10 原地重构，纳入结果制品的存储归属）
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

计算与存储分离：进程、SQLite、JetStream 和临时文件留在 NAS 本地盘；**用户要长期
保留的结果制品以 Garage（S3 兼容）为唯一主存储**。本地 `results/` 只是短期缓存，
不是第二份权威副本。

- **结果制品**：canonical result 的 JSON、TXT、SRT 在任务完成时写入对象存储；
  Server 在 SQLite 记录对象 locator、hash 与写入时间。客户端仍走现有
  `/result` 与 `/artifact/{fmt}`，由 Server 代理读取或签发短期下载地址；公共 API
  的形状不因底层存储变化而改变。
- **原始音频**：不归档。`upload`/`url` 源只在本地 `sources/` 暂存，供 Worker 在
  执行期取源；任务进入终态后按独立的 input retention 回收。`garage` 源本来就只存
  对象身份，Server 签发短期 GET，不复制第二份音频。
- **本地缓存**：结果写入对象存储成功后，本地副本可以在独立的 result retention
  到期后删除。缓存丢失不影响 canonical 结果；本地命中只是省一次对象读取。
- **单一权威**：同一个结果不能同时以本地盘和对象存储为权威。对象写入成功是任务
  进入 `completed` 的持久化前提；归档失败不得伪装成完成。反过来，缓存缺失也不能
  被当成结果丢失——读取应回源对象存储。

这样做的理由不是“对象存储更时髦”，而是三个具体故障模式：NAS 系统盘扩容/迁移会
把结果和容器绑死；本地目录没有版本、校验和生命周期，清理只能靠自定义脚本；多个
消费方要各自找文件，而不是共用一套 locator。把结果收进对象存储后，本地盘只承担
可重建的缓存与执行期暂存，备份、迁移和配额都可以按对象存储来做。

Garage 仍经现有私有路径访问，localhost/Tailscale 绑定不变。对象存储与 Server
在同一台 NAS 上，解决的是“数据只在一处维护”，**不是**异地容灾；RPO/备份边界仍按
下面的可靠性条款单独声明。

## 可靠性与资源

接受 at-least-once；消息去重不是 GPU exactly-once。publish ACK 不确定时重发同一 command ID；
Worker 完成报告幂等，Server durable 接受结果后才 ACK。
broker 续期与执行状态心跳职责分离；不靠“心跳在线”无限掩盖 pipeline 卡死。
单节点可暂时不可用；UPS/fsync/RPO/备份须在 NAS 部署前实测并声明，不能承诺断电零丢失。
max_memory_store 不是 NATS RSS 限额。

结果进入对象存储后，本地盘损坏不再等于结果丢失；但单节点 Garage 仍可能和 NAS
一起损坏。备份必须覆盖对象存储中的结果与 SQLite 的 locator/幂等记录，并验证
“只恢复对象 + 数据库”能重建可读结果。只备份本地缓存不算备份。

单 Worker 限制继续有效；Garage claim/fencing 未证明。未来增加 Worker 必须新 ADR，验证
消息重投递重叠、旧执行者迟到、结果竞争和存储 fencing，不能沿用失败门禁为 PASS。

## 替代方案

- 保留 Nyralei、增加 NATS transport：保留部分执行复用，但维护更深 fork 与双状态体系，未选。
- SQLite + HTTP polling：当前负载可能足够，但把投递/续期/重投责任重新放回应用；
  本轮选 JetStream，避免另写持久任务队列。
- 结果只存本地盘：实现最省事，但把备份、迁移、扩容和生命周期全部绑在 NAS 卷上，
  且无法给多个消费方一个稳定的对象定位；不选。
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

从“本地结果为权威”迁到“对象存储为权威”必须先做 backfill：把已有终态结果上传
对象存储，逐条校验 hash 后再切换读取路径；backfill 完成前，历史 Job 的本地副本
仍是权威，retention 不得先删。切换后保留本地缓存一个保留窗，作为回滚与回源证据。

## 变更治理

lead 可在冻结边界内决定内部路由/布局、选库与测试工具、参数调优、委派方式。
改变 NAS/单 Worker/唯一任务 broker/public 终态与幂等/存储安全等语义，需要带影响与
迁移计划的 decision proposal 及负责人批准。等待决定只限制相关动作，不停止安全施工。
