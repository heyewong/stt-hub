# stt-hub 架构师审核简报与提示词

这份简报用于在继续 J10 之前进行独立的架构、产品目标和发布门禁审核。
请先审核，不要直接改生产 NAS、4070 Worker、Garage、NATS 或 Tailscale；如
需要修缮，请先给出问题清单、建议 diff 和需要的授权。

## 给架构师的任务

你是 stt-hub 的独立架构师和产品技术审核人。请基于本简报和仓库事实，回答：

1. `v0.1.0-alpha.1` 是否已经达到“内部 Homelab 日常可用”的功能基线，是否可以
   保持该版本冻结；
2. J0–J9 的架构、实现、证据和状态账本是否互相一致，有没有过度声称、遗漏或
   不应放行的风险；
3. “内部用户少、没有外部发行渠道，因此功能基线达成后可以快速发布，非核心覆盖
   可以延期”的门禁提议是否合理，以及哪些门禁无论内部使用都必须保留；
4. J10 Worker tray、`online`/`accepting_load`、pause/draining 和 NAS 观察一致性
   的目标是否正确，是否会破坏现有协议或可靠性语义；
5. 未来 Homelab 里两台电脑承担 Worker 的路线应该如何拆包，哪些内容必须先做
   ADR，哪些可以在 J10 预留但不能提前声称完成；
6. 当前 Windows Task Scheduler + Highest 的运行方式、重启/登录/无人值守恢复风险
   是否足以支持 Alpha 日常使用；
7. 已记录的 `whisperx↔torch` 冲突、`torchcodec` fallback、没有 CER/DER 基准、
   没有真机 rollback/RPO 实测等限制，是否应改变版本定位或只作为明确限制保留。

请给出明确结论：`GO`、`GO WITH LIMITATIONS` 或 `NO-GO`。如果是
`GO WITH LIMITATIONS`，请列出使用前必须知道的限制和下一版本必须修复的事项。

## 当前版本事实

- 版本：`v0.1.0-alpha.1`，Python package `0.1.0a1`；冻结 tag target 为
  `8759f01`。版本只面向内部 Homelab，不发布到公共包仓库、不提供外部安装器。
- NAS Gitea 已接收正式 refs：冻结 tag `v0.1.0-alpha.1` 指向 `8759f01`；其后的
  `m1/facade-alpha` 架构审核交接提交为 `1376cbe`，`main` 为 `efe0ac4`。
- J0–J8 已在声明范围内 accepted/closed；J9 发布评审包有独立 PASS，J9 A1
  已完成并记录 RELEASED。
- NAS 当前运行已审计的 `stt-hub-server:j8`，镜像 digest 为
  `sha256:faf25fbaa2b4ba3e90e9235977f1e65ed728102d4ed6e53e74dfa294ecd06822`；
  `j8-prev` 保留为回退入口。
- 正式 Windows `STT-Hub Worker` 任务是 `InteractiveToken + RunLevel Highest`；
  当前运行一条 Worker 进程链。原 launcher SHA-256 为
  `bc6875a794190c32b7154eca1e39ab8178dd34b32d79bd70c6ee1c5bea7b31df`。
- 真实 Job `tr_315f012557f44814a78beb5227520723` 已完成
  `queued → processing → completed`，`attempt_count=1`，结果 hash prefix
  `98dee9a43c95`；最终 `readyz=200`、`failures=[]`、`worker_count=1`、
  `idle/stale=false`、无活动 Job。
- 当前产品拥有异步 API、认证/owner scope、幂等、SQLite WAL/outbox、JetStream、
  真实 WhisperX/VAD/4070 backend、结果持久化、取消/重投递/恢复和 NAS 只读观察窗口。
- 冻结前全量测试第二次运行通过；第一次全量运行出现一次已有 broker observer
  集成测试瞬时超时，单测重跑和第二次全量运行通过，未修改代码绕过失败。

## 已完成与未完成的边界

已完成并可以作为 Alpha 功能基线：

- NAS Server + SQLite WAL + durable storage + JetStream；
- 单个真实 4070 Worker 的生产执行链；
- 上传/受控 source、异步 Job、幂等、状态、结果和只读 operator panel；
- 基本的 Server/Worker 重启恢复、备份校验和权限边界；
- NAS→Worker→WhisperX/VAD→结果提交的真实端到端路径。

尚未完成或不应误称为完成：

- Worker Windows tray；
- `accepting_load` 勾选状态、暂停接单和安全 draining；
- 断电/UPS/RPO 量化；
- 真实 NAS rollback 演练；
- 浏览器像素级 UI 验收；
- CER/DER 等真实语料质量基准；
- `whisperx↔torch` 依赖冲突的根治，当前保留为部署事实；
- `torchcodec` 当前走 FFmpeg fallback；
- legacy 组件下线；
- 第二 Worker 的生产启用、分配、能力匹配、结果竞争和 fencing 证明；
- Windows 重启、注销和无人值守恢复的完整证明。

## 对“内部发布门禁可以宽松”的提议

请重点评估以下分层是否合理。

### 无论内部还是外部都应是硬门禁

- 核心用户路径真实可用：create/upload → queued → processing → completed → result；
- 认证、owner scope、secret hygiene、私有 source/正文不泄露；
- canonical Job、幂等、终态保护和结果持久化不破坏；
- NAS + 真实 4070 的最小端到端样本通过；
- 正常 Server/Worker 重启后不丢 Job/结果；
- 有可验证的备份和明确回退入口；
- 失败、离线、stale、容量上限能被观察，不把未知写成健康；
- 所有延期项目都明确标为 limitation/not_run，不写成 PASS。

### 内部 Alpha 可以延期的门禁

- 浏览器像素级视觉验收；
- 大规模故障矩阵和极端压力覆盖；
- 断电/UPS/RPO 的量化实验；
- 真机 rollback 演练；
- CER/DER 和大规模语料质量基准；
- tray、Webhook、Barn/PlugScribe adapter；
- legacy 下线；
- 两 Worker 或自动扩展。

前提是这些延期项不能改变当前版本的产品承诺，也不能隐藏数据完整性、权限、
安全、恢复和核心功能风险。请审核是否需要增加“内部 Alpha 可接受风险”模板和
明确的 owner sign-off 字段。

## J10 候选目标

J10 计划为 Worker UX 与安全负载控制：

- 独立 Windows tray，只消费只读状态，不嵌入推理进程；
- 展示 `offline/loading/idle/working/error`；
- 将 `online` 和 `accepting_load` 分开；
- 取消接单时进入 paused/draining，不拉取新任务，让当前任务安全完成；
- NAS `/operator` 与 `/operator.json` 展示同一事实；
- 不新增 broker、第二队列或通用 scheduler；
- 为未来两台电脑的 Worker 预留 identity/status/能力扩展，但本包不启用第二 Worker。

请审核 `accepting_load` 应由谁控制、断线/控制失败如何 fail-safe、暂停状态如何
映射到 JetStream pull、是否需要 internal protocol/version 变化，以及 NAS 面板
是否仍应保持浏览器只读。

## 未来两 Worker 的独立问题

未来最可能的产品形态是同一个 Homelab 中有两台电脑承担 Worker。请不要把这个
需求直接塞进 J10 实现。建议另立 J11/ADR，至少审查：

- Worker identity/incarnation 与能力匹配；
- Server/JetStream 如何分配任务；
- Worker 重投递时旧执行者仍在运行的竞争；
- 结果提交和终态保护；
- drain、断线、重启、能力变化；
- GPU fencing 是否真实成立；
- 如果 fencing 不能证明，如何诚实保留 at-least-once；
- NAS 面板如何聚合两个 Worker 的状态和负载。

## 审核输出格式

请按以下顺序输出：

1. 一页结论：当前版本能否日常使用，版本冻结是否成立；
2. 架构一致性：PASS / issue / severity；
3. PRD 和产品门禁：哪些必须保留，哪些可延期；
4. J10 目标修订：目标、非目标、验收、风险；
5. 两 Worker 路线：是否需要新 ADR，建议拆成哪些 package；
6. 完工问题复盘：哪些是实现问题、文档问题、环境问题或授权边界；
7. 建议修缮清单：按 P0/P1/P2，给出可直接改文档或代码的建议；
8. 最终判定：`GO` / `GO WITH LIMITATIONS` / `NO-GO`，以及继续开发前的必要条件。

审核期间请使用安全 ID、计数、hash、状态和错误类别；不要读取或回显凭据、生产
音频、转录正文、私有 URL 或 secret 文件内容。
