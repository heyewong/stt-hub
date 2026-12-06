# ADR-0005：编程语言与运行时选择

- 日期：2026-12-07
- 状态：Accepted
- 依赖：ADR-0002 的 NAS Server/Worker 拓扑、ADR-0004 的 Worker Agent/Tray 生命周期、
  ADR-0007 的能力 lane 与多 Worker 第一档。
- 覆盖：Server、Worker Agent、控制面与桌面附件的实现语言；推理引擎的接入边界。

## 背景

项目最初用 Python 实现 Server 与 Worker。Python 让 WhisperX、pyannote、torch 与
ffmpeg 的集成成本最低，也让 Worker Agent、托盘、gate 和测试共用同一套运行时。

但 NAS 控制面长期常驻，资源与部署形态和推理进程完全不同。Rust 参考实现先在旁路
容器中验证：同一套黑盒契约、同一套 JetStream 投递、同一批真实 Worker 都能工作，
且常驻内存和镜像启动成本明显低于带 Python 运行时的控制面。2026-12-07 用户决定
把 Rust 参考实现转正，而不是继续维持“Python 是生产、Rust 是实验”的双正式状态。

这个决定不改变一个更早的事实：项目的价值集中在推理侧。语言选择只覆盖控制面与
附件，不覆盖模型、对齐、说话人分离或 GPU 执行。

## 决策

**Rust 是 NAS Server 的正式实现；Python 是 Worker、推理适配、gate、托盘与测试
参考实现的正式语言。**

具体边界：

1. NAS 上只运行一个正式 Server 进程，由 Rust 实现；Python Server 不再作为生产入口。
2. Worker 仍是独立的 Python 进程，继续承载 WhisperX、pyannote、ffmpeg、模型加载、
   托盘、唤醒 gate 与空闲退出。Rust Server 不加载 torch，也不承担推理。
3. Python Server 代码在 parity 稳定前保留为参考实现与黑盒测试 oracle，不是死代码；
   删除它必须另立清理包，并证明契约套件、内部协议模拟与迁移工具不再依赖它。
4. 公共 API、canonical Job、幂等、attempt、结果与错误语义不因语言变化而变化。
   Rust Server 必须通过同一套 conformance、内部 attempt 模拟与真实 Worker 验证。
5. 部署制品是 Linux 控制面二进制/容器；Worker 仍是带锁定依赖的 Python 环境。
   两者可以独立升级，但不能各自维护一套任务语义。

## 理由

- **负载形态不同。** 控制面是 I/O、SQLite、JetStream 与状态机；推理是重依赖、
  大模型与 GPU。把两者放在同一运行时里，控制面被迫承担推理生态的安装与内存成本。
- **NAS 是长期常驻目标。** 低资源不是唯一理由，但它是真实约束：控制面不应为了
  几十条/天的任务常驻一整套推理运行时。
- **Rust 实现已经过生产形态验证。** 旁路容器、真实 NAS、真实 4070 Worker 与
  黑盒契约都跑过；转正不是“从零重写”，而是把已验证的实现提升为唯一生产入口。
- **Python 的推理价值不可替代。** WhisperX/pyannote 的成熟度、模型缓存与故障
  分类仍在 Python 侧；把 Worker 重写成 Rust 会把复杂度转移到最不值得重写的地方。
- **双运行时是明确接受的成本。** 我们接受“Rust 控制面 + Python Worker”的发布、
  排障与版本协同成本，用它换取控制面轻量和推理侧稳定。

## 代价与边界

- 构建与发布必须能重复产出目标 NAS 架构的 Linux 制品；不能把开发机的二进制
  直接当部署制品。
- Rust Server 与 Python Worker 的协议漂移是长期风险。缓解手段是同一套黑盒契约、
  内部协议模拟和真机并行验证，而不是靠“两边都叫 stt-hub”来假设一致。
- Python Server 保留期间，任何公共行为变更必须同时改参考实现或明确记录它不再是
  oracle；不能让它悄悄腐烂成第二套错误语义。
- Rust 不进入推理路径；不以“统一语言”为由重写 WhisperX/pyannote 适配层。
- 本决定不承诺 Rust 永久正确。出现以下任一条件时，另立 ADR 重新评估：
  1. Rust 控制面无法在不增加第二调度器的前提下满足正式多 Worker 语义；
  2. Python Worker 被非 Python 引擎替代，双运行时不再带来分工收益；
  3. 发布/排障成本持续高于控制面资源收益，且有可验证的替代方案。

## 影响

- `docs/program/status.md` 的正式 Server 指针改为 Rust；Python Server 只作参考/测试。
- NAS 部署、构建脚本与回滚手册以 Rust 制品为准；旧 Python 容器只作短期回退资产。
- 语言选择仍不进入公共 API 契约；消费者只看到 endpoint、认证、Job 与结果语义。
- 多 Worker 的运行时边界由 ADR-0007 约束：Rust Server 负责路由，Python Worker
  负责执行，能力 lane 不改变推理实现。
