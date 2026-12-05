# ADR-0006：Worker 进程级空闲退出与按需唤醒

- 日期：2026-12-05
- 状态：Accepted（Desktop 已实现并实测；24h soak 进行中；Service gate 未接线）
- 依赖：ADR-0002 的单 Worker/JetStream 拓扑、ADR-0004 的 Agent 生命周期
- 覆盖：GPU 显存回收方式、Worker 进程生命周期、唤醒责任边界

## 背景

4070 实测（WI-007）：完整模型常驻约 5.1–5.2 GiB；进程内 `close()` 回收
0 MiB，close 后仍有 578 个 torch module；只有进程退出才真正释放显存。
机器同时用于达芬奇等 GPU 工作，长期常驻 5 GiB 有实际代价。

## 决策

采用“空闲退出进程 + 新任务按需拉起”，不做进程内模型卸载。

1. **空闲退出**：Worker 增加可选
   `STT_HUB_WORKER_IDLE_EXIT_SECONDS`，默认 `0`（关闭）。仅当没有 active
   attempt、未处于 pause、且连续空闲达到阈值时，进程以 0 退出。
2. **按需唤醒**：一个不加载 torch 的轻量 gate 定时读取 JetStream consumer
   `num_pending`；有积压且 Worker 不在时拉起 Worker。Desktop 形态用
   Startup 快捷方式运行 gate，并由 gate 启动 `run-worker.cmd`；Service 形态
   设计为 `sc start`，但独立 gate service 尚未接线。
3. **默认关闭**：安装器不默认开启；需要显存回收的机器显式设置阈值。
4. **不改变任务语义**：任务仍在 JetStream 中排队，唤醒只是缩短等待；
   at-least-once、attempt、幂等与结果提交规则不变。

## 被拒绝的方案

- 进程内 `model.close()` / `torch.cuda.empty_cache()`：实测不归还显存，
  只会制造“已卸载”的假象。
- 常驻一个“模型 host”子进程再卸载模型：仍然无法可靠归还 CUDA 上下文，
  复杂度高于直接退出进程。
- 由 Server 主动拉起 Worker：Server 在 NAS，跨机进程控制会引入新的权限与
  故障面；唤醒应留在 Worker 主机本地。

## 代价与边界

- 唤醒延迟 = gate 轮询间隔 + 冷加载（实测 p50 15.7s）；目标 60s 内开始执行。
- 退出后 Agent 状态文件被删除，托盘只能显示“休眠/不可用”；这是可接受的
  自用形态。gate 会写 `<worker>.asleep`/`<worker>.gate.json`，托盘据此显示
  `asleep` 而不是笼统的 `unavailable`。
- pause 期间不退出，保证 resume 仍有进程可控制。
- 休眠时托盘 pause 写 `<worker>.paused`，gate 看到后不唤醒；resume 删除
  marker，下一次轮询按积压决定是否拉起。
- 单 Worker 边界不变；多 Worker 仍需另立 ADR。

## 验证门禁

1. 空闲退出后 `nvidia-smi` 显存降到 CUDA 基线（<500 MiB）；
2. 休眠期间提交任务，60s 内开始执行并 completed，attempt=1；
3. active attempt 期间不触发退出；
4. 24h  soak 无丢单、无重复执行；
5. 关闭开关（默认 0）时行为与当前完全一致。
