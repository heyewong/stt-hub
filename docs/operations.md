# NAS JS Alpha 运维边界

当前仅批准架构/文档，尚无新部署证据。以 [ADR](decisions/0002-nas-jetstream-server-worker.md)、
[PRD](program/prd.md)、[J7/J8](program/execution-plan.md) 为准；本页不是已验证安装命令。

## 部署与秘密

目标NAS单Server+NATS FileStore，4070单Worker并发1；不依赖Gen8或Nyralei/Kafka。
按真实NAS平台选择容器/二进制，pin版本/digest与GPU依赖。
DB与JetStream用本机持久卷，不默认NFS/SMB；备份一致性/权限/owner在J7/J8实测。
NATS客户端/monitor/internal HTTP只在受控私有路径开放；8222等监控不直接暴露公网。
client/operator/Worker/broker/source权限分离；secret file注入，missing/blank fail-closed。
不从旧转录脚本复制HF token、proxy和私有路径；旧凭据撤销由owner负责，不自动操作账号。
Garage localhost/Tailscale方式不变，不发放admin凭据给Worker。

## 健康、恢复与容量

health=存活；readiness区分DB/storage/intake/publisher/broker；Worker离线/loading单独显示。
broker暂不可达时durable outbox有界缓冲；达到上限/磁盘高水位拒绝新任务，不静默丢旧命令。
明确message/stream/outbox/caches限额、MaxDeliver/延迟重投、离线保留窗和终态清理。
长任务broker in-progress与Worker状态心跳分开；pipeline stall有界，失败可诊断。
Worker result经Serverdurable接受后ACK；重复完成/未ACK重投有测试。
Server/Worker/broker/SIGTERM重启与磁盘故障都不以清空DB恢复。

## 备份、迁移与发布

J7提供实际runbook/脚本：SQLite backup API、artifact manifest/hash、restore前全校验、
migration失败无半迁移、兼容rollback、旧terminal与幂等历史查询、旧非终态不自动转投。
旧任务需要重跑时显式newkey/newJob；不同时让旧新执行面消费同Job。
J8验证真实NAS资源/备份恢复与Garage原服务，声明fsync/UPS/RPO边界；
不能把process restart当断电验证，max_memory_store不是RSS限额。
J9独立PASS后按明确切流授权发布；旧服务/卷删除另有精确范围与可恢复办法。
无授权继续本地制品/演练/文档，对应real gate pending，不全项目停机或假报released。

## 证据

见 [evidence contract](agents/evidence-contract.md)，记录hash/计数/状态/耗时，
不保存credentials、presignedURL、私有媒体名/正文或原始生产日志。
旧PoC/RC1事实仍有效于其原范围，不证明新NAS/GPU链路。
