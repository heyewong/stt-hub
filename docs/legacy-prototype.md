# Legacy 与历史方案处置

当前目标见 [ADR-0002](decisions/0002-nas-jetstream-server-worker.md)。
重新选择自有Worker，不意味着恢复Gate A前未完成的协议或scheduler。

- 旧prototype：已隔离的Worker/backend/lease与测试，只可抽取经新C/B契约证明适用的通用片段。
- 旧Nyralei facade：已有public/auth/source/idempotency/SQLite/result/security资产，
  J0建立复用清单；J5替换执行出口，J7保留历史数据/幂等/结果查询并演练回滚。
- 旧规范快照：[archive INDEX](archive/nyralei-facade-2026-09-13/INDEX.md)，不是当前实施命令。
- PoC/evidence/reviews：原位保留，旧failed/HOLD不改PASS。
- deploy/poc旧制品：J0清点标识，J7/J8建立新制品；本轮不移动/删除运行制品或改代码。
- 旧M1文档入口只导向存档，不重新执行WP0或旧fake Nyralei验收新Worker。

新测试：单元fake transport、真实隔离JetStream+synthetic backend集成、
真实单4070功能、真实NAS部署分开。fake Nyralei可留作历史adapter回归，
不能作为JS Alpha执行验收。
