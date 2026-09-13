# 当前架构

权威决策：[ADR-0002](decisions/0002-nas-jetstream-server-worker.md)；
产品行为：[PRD](program/prd.md)；冻结边界：[contracts](program/contracts.md)。

```text
clients / read-only dashboard
             │ v1 API
             ▼
NAS: stt-hub Server ─── SQLite WAL + durable input/result storage
             │                  │
             │ outbox           └── Garage source adapter（既有私有路径）
             ▼
NATS JetStream FileStore
             │ durable pull / ACK / in-progress / redelivery
             ▼
4070: one Worker ── backend adapter ── WhisperX / align / diarize
             │
             └── authenticated internal HTTP → Server
                 begin/source refresh/progress/result/failure/status
```

Server 是 Job 权威，Worker 不访问数据库；消息只有 ID/协议版本，无 URL secret/媒体/正文。
Server 独立存储 canonical result，不依赖 Worker cache 或短期 URL。
JetStream 是唯一任务投递系统，Server outbox 只是 SQLite→broker 原子桥，不是第二任务队列。
attempt 是结果/阶段提交权限；无自建 lease scanner、retry queue 或 Stage DAG scheduler。
Worker 固定身份与每次启动 incarnation；一次执行的 start/complete 请求可安全重放。
internal auth 与 client auth 分离；面板只读，凭据不进浏览器持久存储或 URL。

Worker/模型未 ready 不影响 Server 接收低负载任务，但必须可见；磁盘满/DB 或必要存储故障
拒绝接收。Broker 暂停时可由 durable outbox 缓冲至限额，并在 readiness 中如实区分退化状态。
一个 Server 进程/一个 active publisher；不默认多 uvicorn worker/replica。

新 Worker 仍可在 WSL/Linux 运行；GPU 环境由 J0/J6 核对并 pin，不把 Windows 原生与 WSL
兼容配置混用。旧 Nyralei 是迁移参考，不在目标运行拓扑。
