# ADR-0007：能力 lane 与多 Worker 第一档

- 日期：2026-12-07
- 状态：Accepted
- 依赖：ADR-0002 的 NAS + JetStream 拓扑、ADR-0006 的 Worker 空闲退出与唤醒。
- 范围：多个 Worker 同时在线时的**第一档**分流；不包含共享池、动态调度与 GPU fencing。

## 背景

ADR-0002 把“单 Worker、执行并发 1”写成了冻结边界，并明确要求增加 Worker
必须另立 ADR。实际环境里已经有第二台可用机器：RTX 4070 工作站负责 GPU 推理，
Apple Silicon Mac 能跑 CPU 推理并完成说话人分离。两台机器同时在线时，单 Worker
契约会把 Mac 变成“只能等 Windows 关机才能用”的备胎，架构价值被浪费。

第一档的目标不是做通用分布式调度，而是回答一个更窄的问题：**两类能力不同的
Worker 能否各自独立接单，并行完成两条 canonical Job，而互不抢同一条消息。**

## 决策

引入**能力 lane**，第一档只定义两条：

- `gpu`：默认 lane，保留现有 durable consumer、subject 与 Worker 身份。
- `cpu`：轻载 lane，使用独立的 durable consumer、独立 subject 与独立 Worker 身份。

每个 lane 的 consumer 都保持 `MaxAckPending=1`。因此：

- 同一个 lane 内仍然只有一个 Worker 能持有并执行一条消息；
- 不同 lane 之间可以并行，因为它们消费的是不同的 subject/consumer；
- Server 仍是唯一 canonical Job 权威，lane 只决定命令发布到哪个 subject。

命令可以携带可选的 `lane`；缺省为 `gpu`。这是加法式协议扩展：升级前积压的
outbox 行没有 lane 时继续走默认 lane，不需要迁移。请求侧的 `lane` 字段是
可选扩展，参与幂等指纹，避免同一个 Idempotency-Key 在 GPU/CPU 之间被误判为
重放。

Worker 身份与 lane 分离：Server 接受多组 `worker id → token`，身份只用于鉴权与
观测；路由由命令的 lane 决定，不由 Worker 自己声明“我是 GPU”来决定。这样
同一台机器可以换 lane，而不需要改 Server 的路由表。

## 为什么不是共享池

共享同一个 consumer 让多个 Worker 抢消息，看起来更“自动”，但第一档没有能力
回答以下问题：

- Worker A 取走一条需要 8 GB 显存的任务，Worker B 是 CPU 机器，谁来判断它能接？
- 一条消息被慢 Worker 取走后，另一台空闲机器要不要抢？抢了之后旧执行者迟到
  的结果怎么处理？
- 任务重投递时，如何避免两台机器同时执行同一条命令？

这些问题需要 lease、epoch、取消传播、旧执行者迟到与结果竞争处理。把它们塞进
第一档，会变成第二套调度器，违反 ADR-0002 的边界。能力 lane 用“物理分开的
队列”换取可解释性：不共享，就不会有共享带来的所有权问题。

## 第一档的边界

本 ADR 只批准：

- 两个独立 consumer/subject 的声明与加法式升级；
- 多 Worker 身份鉴权；
- 命令按显式 lane 路由；
- 4070 与 Mac 同时在线、各自完成一条 Job 的真实验收。

明确不包含：

- 动态负载均衡、自动按积压扩容、抢占或迁移；
- 同一 consumer 的共享池；
- 跨机接管、GPU lease、epoch/fencing、旧执行者强制终止；
- 同一 Job 的重叠执行语义；
- 自动探测硬件能力并把任务“猜”到某条 lane。

lane 不是能力声明。`required_capabilities` 仍是 Worker 是否接单的权威判据；
把一条需要 diarization 的任务放进 CPU lane，不会让没有该能力的 Worker 变得能接。

## 兼容与迁移

- 旧 stream 只有默认 subject 时，Server 以**加法**方式补上 CPU subject，不重建
  stream、不丢消息；容量参数仍严格校验。
- 旧 Worker 只配置默认 consumer/subject 时行为不变；新 Worker 显式配置 CPU
  consumer/subject 与独立身份。
- 旧单 token 配置仍可解析为默认 Worker 身份；新部署可以用 worker 身份表。
- 公共 Job 形状不因 lane 改变；消费者看到的仍是同一个 canonical Job/result。

## 验收与证据

第一档以真实并行证据为准，不以“代码里有两个 consumer”作为完成：

- RTX 4070（`w1`）与 Mac CPU（`mac-cpu`）同时在线；
- 两条真实语音 Job 同时处于 active attempt，数据库观测到并发数为 2；
- GPU 任务由 `w1` 完成，CPU 任务由 `mac-cpu` 完成；
- 两条任务都返回 canonical result，Mac 在无 HF token、使用本地缓存的情况下
  完成说话人分离；
- `/v1/speech_to_text` 走 CPU lane 时返回 `verbose_json` 形状；
- 旧默认 lane 的 Worker 不掉线、不需要迁移。

## 后续档位的前置条件

如果未来需要“同一个 lane 内多台 Worker 共享负载”，必须先另立 ADR，定义：
Worker 能力与身份、消息所有权、lease/epoch、取消传播、旧执行者迟到、结果幂等、
GPU fencing 与跨机故障恢复。不得用 JetStream ACK、SQLite 原子更新或 attempt
token 直接宣称严格 GPU fencing。
