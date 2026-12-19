# 冻结契约与设计自由度

日期：2026-09-13。冻结行为，不预设所有 internal 路由、文件布局或执行者。
J1 完成 wire schema/OpenAPI/schema migration 设计并隔离复审后固定 protocol v1，
此后语义变化须版本/兼容策略。本文当前即为约束，不能以“J1 尚未冻结”放宽安全/幂等。

## C01 Public v1

沿用已实现 canonical async / OpenAI async 的实测契约，而非旧 docs/api 的冲突样例。
J0 对当前实现与 tests 建立 snapshot，J1 明确规范映射；如实现偏离本 PRD，修复实现或提出决定。
保持 Job ID、owner scope、Idempotency-Key/fingerprint、六状态、不可逆终态、error envelope、
cursor、result/artifact API、model/language/diarize/speaker options、segment/word granularity。
char 请求仍 400 unsupported_option。不新增原 Job retry；再次执行新 Job/new key。
upstream.provider/request_id 等既有字段列兼容表，允许兼容保留为历史/null/弃用，不伪造 Nyralei。
generated OpenAPI 是规范的实现证据，不允许反过来覆盖 PRD。

## C02 Command v1

消息只含 schema/protocol_version、稳定 command_id、job_id 和必要不敏感路由属性。
同 Job 一次逻辑执行命令；publish retry 不换 ID。消息投递次数 != public dispatch_attempts，
attempt_id != job_id != broker sequence；各计数在 J1 给明确含义。
消息 ID 去重是有限窗口优化；durable Job/command 规则覆盖窗口外重复。
Job→outbox 原子；outbox sent 仅在 puback 成功后。Broker 不可达可有界缓冲。
一个 task stream/一个 durable pull consumer 为基线；不拿 WorkQueue 作业务事件重放流。
结果/心跳通过 internal HTTP；本轮不新增业务 event stream。

## C03 Worker/internal v1

配置固定 Worker identity + secret，启动 incarnation；client/operator/Worker/broker 权限分离。
internal begin、source refresh、progress、complete、fail、status 接口不属于 public v1。
Worker begin 先获得 Server 当前状态与 attempt 授权，才下载/执行。
J1 明确 start_request_id 重放、同 command 重投的新 attempt 条件、上一 attempt 撤销、
重复/迟到 begin、Server crash 后恢复与兼容版本协商。
数据库原子接受保证“只有当前 attempt 可以修改 canonical Job”，不保证 GPU 单执行。
新 attempt 仅响应合法 broker delivery，不靠 Server lease scanner 创建重试；消息 delivery
metadata 的校验/信任边界在 J1 明确，不能把任意 public 输入当 redelivery 凭证。
complete/fail/progress 绑定 job/command/attempt/Worker incarnation；重复 complete 同内容返回
已接受，冲突拒绝；cancelled/failed/completed 不被迟到请求覆盖。
worker lost connectivity 时不自己宣告 canonical completed；Server 确认 durable result 后 ACK。
stale attempt 收到明确拒绝后停止提交；其 broker ACK/NAK 动作不得误删仍需当前 attempt 完成的命令。
此竞态必须用真实 broker 测试，而不只是验证 HTTP 返回 409。

## C04 Source/result

source identity durable；可刷新的短期授权在 begin/需要时生成，不进队列/日志。
上传与受控第三方 URL在 202 前持久化；Garage locator受授权及对象身份规则约束，
J1 明确对象覆盖/版本缺失处理与 fingerprint，不假定 key 永远不可变。
worker 下载校验大小/hash（有声明时）；路径只使用隔离 task cache，不接受任意本地路径。
Server 接受 result 时 schema/大小/hash 校验、原子 artifact 和短 DB transaction；
DB commit/文件 rename 各崩溃点可恢复，不留下“completed 但 artifact 不存在”。
canonical schema_version 保留（当前 v2）；`segments[].words[]` 只在真实 word timing 存在时
出现，`alignment_precision=word` 必须由带完整时轴的 word 支撑；segment/word/speaker 缺失
诚实标记，provenance pin 可追踪。
结果在配置的保留窗内是唯一权威副本；到期后只回收内容，Job 行与幂等记录保留，
result/artifact 读取返回 404。STT-Hub 不承担长期归档；调用方必须在窗口内取走并
自行持久化，资产级的存储与版本由消费方负责。

## C05 Failure/cancel/observability

permanent failure durable failed 再 ACK；transient 使用 broker backoff/NAK delay，
MaxDeliver/advisory 后必须 durable 终态/可操作处置，不默认自动 DLQ。
pipeline stall 的时间预算/取消检查/进程终止策略由 J1/J4定义，有界且可配置，
不让 in-progress 自动续期掩盖无限挂起；不承诺硬中断 CUDA。
queued cancel 阻止 begin；processing best-effort，迟到 result 不覆盖终态。
health/readiness/Worker status 分离，offlining 不改变 Job 到 failed，重投行为由 broker 决定。
logs/metrics/evidence 无 token/source URL/私有路径/正文；结果正文只经授权 result API/传输。

## C06 Extension与授权边界

未来 backend adapter 的 capabilities 必须真实；不把跨 backend 路由、多 Worker、stage DAG
塞进 Alpha。面板首版只读。公开文档/本地隔离测试可继续；生产/真机写操作按指定包申请。
lead 可选择实现语言细节/路由命名/目录/测试组织/委派方式，不可改变上述业务语义来让测试通过。
