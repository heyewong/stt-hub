# ADR-0006：Worker 进程级空闲退出与按需唤醒

- 日期：2026-12-05
- 状态：Accepted（Desktop 已实现；gate 静默退出已修复；2026-12-10 10h soak
  30/30 completed、0 timeout、0 重投，wake p95 7.5s；两次慢轮次定位为游戏
  占用 GPU 导致冷加载 9–19.5 分钟；观测口径已拆分 wake/load；Service gate
  按本 ADR 保持未接线）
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
   `num_pending` 与 `num_ack_pending` 之和；有未完成投递且 Worker 不在时拉起
   Worker。只数 `num_pending` 会漏掉“Worker 取走消息后死亡、消息滞留到
   `ack_wait` 过期”的情况：此时队列为空但投递未完成，gate 不应继续睡。
   Desktop 形态由操作系统计划任务托管 gate（登录触发 + 周期重复 + 任务级
   `IgnoreNew`），gate 自身另持单实例锁；Service 形态设计为 `sc start`，但独立
   gate service 尚未接线。
3. **默认关闭**：安装器不默认开启；需要显存回收的机器显式设置阈值。
4. **不改变任务语义**：任务仍在 JetStream 中排队，唤醒只是缩短等待；
   at-least-once、attempt、幂等与结果提交规则不变。
5. **gate 必须可观测地活着**：单次轮询、broker 断线或状态文件写入失败都只能
   让该轮降级，不能结束进程；任何退出都要留下停止记录。仅靠“进程通常不出错”
   不够——gate 是整个按需唤醒链路的唯一唤醒者，它静默退出等价于全部任务悬挂。

## 被拒绝的方案

- 进程内 `model.close()` / `torch.cuda.empty_cache()`：实测不归还显存，
  只会制造“已卸载”的假象。
- 常驻一个“模型 host”子进程再卸载模型：仍然无法可靠归还 CUDA 上下文，
  复杂度高于直接退出进程。
- 由 Server 主动拉起 Worker：Server 在 NAS，跨机进程控制会引入新的权限与
  故障面；唤醒应留在 Worker 主机本地。

## 代价与边界

- 唤醒延迟与冷加载必须分开计量：wake = 任务创建到 Worker 写出第一份新心跳，
  目标是 60 秒内；load = 心跳开始到模型可接单，取决于 GPU 竞争，不能承诺固定
  上限。4070 空闲时冷加载实测 p50 15.7 秒；被游戏占满显存时可拉长到 9–19.5
  分钟。把后者算作“gate 漏唤醒”会掩盖真正的生命周期故障。
- gate 的监督粒度是“分钟级”：硬杀死、被安全软件终止或会话异常后，恢复时间
  由计划任务的重复周期决定，而不是即时重启。对自用场景这是够用的成本取舍；
  若将来要求秒级恢复，应另立决策引入常驻看护进程，而不是把两个 gate 互相监督。
- 退出后 Agent 状态文件被删除，托盘只能显示“休眠/不可用”；这是可接受的
  自用形态。gate 会写 `<worker>.asleep`/`<worker>.gate.json`，托盘据此显示
  `asleep` 而不是笼统的 `unavailable`。
- pause 期间不退出，保证 resume 仍有进程可控制。
- 休眠时托盘 pause 写 `<worker>.paused`，gate 看到后不唤醒；resume 删除
  marker，下一次轮询按积压决定是否拉起。
- 单 Worker 边界不变；多 Worker 仍需另立 ADR。

## 验证门禁

1. 空闲退出后 `nvidia-smi` 显存降到 CUDA 基线（<500 MiB）；
2. 休眠期间提交任务，60s 内写出新心跳并拉起 Worker，attempt=1；开始执行还
   取决于冷加载，soak 单独记录 `wake_s` 与 `load_s`，GPU 竞争导致的慢加载
   不判为唤醒失败；
3. active attempt 期间不触发退出；
4. soak 无丢单、无重复执行，且 gate 在断线或异常后仍能继续唤醒（用户
   2026-12-05 批准由 24h 降为 10h；首轮 10h 因 gate 静默退出失败，修复后
   先跑 2–3h 复验，通过后再决定是否重跑长 soak）；
5. 关闭开关（默认 0）时行为与当前完全一致。

## 修订记录

- 2026-12-05：用户批准把 soak 门禁从 24h 降为 10h。理由是自用场景下 24h
  成本过高，而 10h、20 分钟一单仍能覆盖 20+ 次退出/唤醒循环、NATS 重连、
  pause marker、Windows 会话与显存回收。soak 期间允许正常使用 GPU（包括
  游戏）；显存竞争导致的模型加载失败单独记为资源竞争边界，不伪装成
  生命周期 PASS，也不直接判为生命周期回归。
- 2026-12-10：复核 10h soak 的两次“超时”。Worker 日志显示 gate 在任务创建后
  5–6 秒即拉起进程，随后模型加载分别耗时 19.5 与 9 分钟，两个 Job 最终都
  completed、`delivery_count=1`。据此把验收拆成 wake 与 load 两个指标，并修正
  soak 的进程匹配（入口是 `stt_hub.worker.boot`，原匹配 `run` 恒为 0）与 gate
  状态观测；不把 GPU 竞争误记为生命周期失败。进程匹配改为 `boot|run` 后还
  发现 <dev-pc> 的 venv `python.exe` 是会再拉起 base 解释器的 trampoline，一个
  逻辑 Worker 会呈现父子两个进程；计数按根进程去重，避免把 1 个 Worker 误报
  成 2。
- 2026-12-10 23:00：新口径 10h soak 收口。30/30 completed、0 timeout、0 丢单、
  0 重复执行，wake p50 4.95s / p95 7.5s / max 9.5s，load p50 70.8s /
  p95 77.3s / max 111.5s，前后 asleep 30/30。summary 的
  `worker_processes_max=2` 是 soak 启动后脚本才更新造成的旧计数口径：该 run
  13:00 启动，根进程去重 13:22 才落盘；3 次异常采样都在任务完成后的退出窗口。
  23:50 用当前脚本单轮复现为 2 个进程 / 1 个根进程（venv launcher → base
  Python），`ok=true`，不是双 Worker。10h 功能门禁成立。
