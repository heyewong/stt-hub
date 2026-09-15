# stt-hub

面向低负载 Homelab 的自托管异步语音转录服务：NAS 常驻轻量 Server，
4070 工作站运行一个 Worker；NATS JetStream 提供可靠任务投递，WhisperX 等成熟库执行推理。

客户端只依赖稳定 v1 API。Server 负责认证、SQLite durable Job/幂等、source、结果、
运维与只读面板；Worker/backend 可独立演进。执行 at-least-once，不承诺零重复 GPU。

## 状态与入口

当前版本：`v0.1.0-alpha.1`，面向内部 Homelab 日常使用的 NAS JS Alpha。
新架构已在真实 NAS + 4070 上完成发布验收；旧 RC1、旧 PoC 和 Garage fencing 记录只作历史/边界参考。

- [权威开发入口](docs/program/README.md)
- [架构决定 ADR-0002](docs/decisions/0002-nas-jetstream-server-worker.md)
- [PRD](docs/program/prd.md)、[冻结契约](docs/program/contracts.md)
- [唯一下一工作包与状态](docs/program/status.md)、[执行计划](docs/program/execution-plan.md)
- [里程碑](docs/roadmap.md)、[运维边界](docs/operations.md)
- [版本冻结与 Agent 协作规范](docs/agents/release-governance.md)
- [Technical lead 协议](docs/agents/README.md)
- [历史快照](docs/archive/nyralei-facade-2026-09-13/INDEX.md)

原则：单 Server、单 Worker/并发 1；业务状态只认 SQLite；broker 不传媒体/正文；
不引入 Kubernetes、Redis/Celery、第二队列或阶段微服务；Garage 私有暴露方式不变。
许可证 [GPL-3.0-only](LICENSE)，见 [第三方许可说明](docs/licensing.md)。
