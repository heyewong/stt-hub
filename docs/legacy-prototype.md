# Gate A 前的自研原型说明

本仓库在 Nyralei PoC 完成前已经存在一套未完成的 SQLite Control Plane、内部
Worker API、lease、fake/WhisperX backend 和相关测试。它证明了一些契约想法，但
不再代表当前架构。

## 仍可评估复用的内容

- 公共错误 envelope、request ID 和 owner scoping 的测试思路。
- `Idempotency-Key` + request fingerprint 的冲突检测思路。
- provider-neutral result、SRT 格式化和无 CUDA fixture。
- SQLite WAL、原子文件落盘、重启恢复的测试用例。

每一项都必须先按 M1 PRD 写契约测试，再决定抽取或重写；不能因为旧代码已经存在
就保留旧协议。

## M1 不再采用的内容

- `stt-hub` 自己注册、心跳、调度或租约管理 GPU Worker。
- `stt-hub` 自己实现 claim、redelivery、retry queue 或 DLQ。
- `stt-hub` Worker 直接加载 WhisperX/backend。
- 以 NAS 作为 Control Plane 计算节点。

这些职责已经由通过 PoC 的 Nyralei API + Kafka + Worker 执行面承担。M1 的测试
替身应是 fake Nyralei HTTP server，不是 fake stt-hub Worker。

## 现有路径的处置

- `src/stt_hub/worker/`、`src/stt_hub/backends/whisperx.py`：Gate A 前原型，M1
  WP0 中隔离或移除。
- `src/stt_hub/server/app.py`：同时包含可复用的 HTTP/SQLite 片段与已经废弃的
  worker scheduler；M1 WP0 不允许在其上继续堆功能，先拆分边界。
- `tests/test_worker_*` 和旧 worker e2e：作为历史设计证据保留到 WP0，由新的
  Nyralei adapter contract tests 替换后再移除。
- `poc/`：保留为验证资产和事实记录，不迁移成生产调度代码。

权威实现范围以 [M1 PRD](m1/prd.md) 和
[M1 执行计划](m1/execution-plan.md) 为准。

## 初始提交时的测试基线

2026-09-11 使用隔离环境运行旧测试：7 项通过、3 项失败。失败均位于
`tests/e2e/test_m1_control_plane.py` 的自研 Worker/lease 路径，表现为内部 mutation
认证返回 401；这不是当前 Nyralei PoC 的失败，也不应通过继续修补旧 Worker 协议来
解决。M1 WP0 应先用 fake Nyralei contract tests 替换这组测试，再建立新的绿色基线。
