# ADR-0004：API-first 产品入口与 Worker Agent / Tray 生命周期

- 日期：2026-09-15
- 状态：APPROVED（用户确认产品目标、API 优先级与文档落地；实现仍需按 package 验收）
- 依赖：ADR-0002 的 NAS + Server/Worker + JetStream 核心保持不变。
- 覆盖：Alpha 之后的消费者入口优先级、首个兼容 profile，以及桌面 Worker 的进程与托盘语义。

## 产品目标

stt-hub 是易用、可视化的 Homelab 本地推理转录服务。NAS Server 对消费端隐藏模型、
CUDA、ffmpeg、消息系统、重试和结果持久化细节；Barn bridge、PlugScribe 及未来客户端只需
配置本地 endpoint 与 API key 即可提交转录。产品需要说话人分离、GPU 优先执行、任务与
Worker 可观察，并逐步把 Windows 4070、Apple Silicon 和其他电脑纳入可安装的 Worker。

“说话人识别”在当前契约中指 diarization：给片段分配稳定的 speaker label。把声音映射到
已知真实姓名属于 speaker identification/enrolment，是另一项涉及声纹数据与隐私的产品能力，
未在本决定中承诺。

## 决策一：先建立真实消费者，再做 Tray

J10 优先冻结并实现消费者 API，而不是先开发 Worker tray。理由是没有可直接接入的消费者
契约，Worker UX 无法形成端到端产品闭环，也难以验证接口是否真正降低了使用复杂度。

现有 canonical async API 继续作为 durable 核心；兼容 API 是同一 intake、canonical Job、
outbox、JetStream、Worker 与 result 的翻译/等待层，不新建任务表、队列、推理路径或重试系统。
同步请求可以等待 canonical Job 终态，但不得绕开现有幂等、权限、容量、取消与结果接受规则。

首个受支持 profile 是 PlugScribe 当前已经使用的 MiniMax 风格
`POST /v1/speech_to_text`：multipart、Bearer、同步响应，优先覆盖 `model`、`language`、
`response_format=verbose_json`、`timestamp_level=sentence`、`stream=false`，以及
`text`、`duration`、`segments[].speaker`、`n_speakers`。精确字段、拒绝语义和 timeout
在 J10 契约 fixture 中冻结，以真实 PlugScribe parser 为第一个 consumer gate。

OpenAI/ElevenLabs 风格是后续兼容 profile 的输入，不把“路径相似”写成完整兼容声明。
当前 `/v1/audio/transcriptions` 仍是返回 `202` Job 的异步子集，不是 OpenAI SDK 的同步
drop-in replacement；J10 不得用营销名称掩盖这一差异。

Barn 保持被动资产/结果存储。由 Shion 或独立 bridge 调 stt-hub，再把 transcript 与
provenance 写回 Barn；不得把队列、模型运行或调度职责塞进 Barn Core。跨库改动仍需独立授权。

## 决策二：Worker 是后台 Agent，Tray 是本机控制与观察面

长期产品模型是“后台 Worker Agent + 可替换控制面”，不是把推理生命周期绑死在一个窗口上：

- Agent 拥有 broker 连接、模型、任务执行、心跳和本地状态；
- Tray/Menu Bar UI 只展示状态并发出受控命令，不保存 secret、不嵌入推理；
- 关闭窗口或 Tray UI 崩溃不终止 Agent；
- 菜单里的 `Stop Worker` 是明确的运维动作：先停止接收新任务，当前任务进入 draining，
  排空后退出 Agent；若用户选择强制终止，必须单独确认并说明 at-least-once 重投风险；
- `Pause new jobs` 只把 `accepting_load` 置为 false，不伪装成 offline，也不强杀当前 CUDA；
- 本机和 NAS 都应显示 online、accepting_load、idle/working/draining/error、CPU/GPU 执行模式
  以及可获得的负载；缺失指标显示 unknown。

Windows 4070 近期默认可采用“登录后自动启动的 per-user Agent + Tray”，兼顾 GPU 桌面会话与
普通用户可控性；无人值守机器才提供 system service 安装模式。macOS 对应后台 agent/daemon +
menu bar UI；Linux headless 以 service + CLI/Web 观察为主，桌面发行版可以另加 tray。
平台机制不同，但控制协议和状态语义应一致。

## 安全退出与接单语义

`online` 与 `accepting_load` 是两个独立事实。用户正在游戏或需要机器资源时，必须能暂停接单；
这属于 Worker 的核心产品能力，不只是 tray 装饰。默认退出路径为 drain，不创建应用级第二队列，
不改变 canonical Job/attempt，也不把 broker ACK 或 attempt token 宣称为 GPU fencing。

Tray 的 `Quit UI` 与 `Stop Worker` 必须是两个不同动作；系统重启、注销、UI 崩溃和 Agent 崩溃
分别验收。Server 的观察窗仍默认只读；远程改变 Worker 是否接单属于独立、受权控制契约，
不能借 operator GET 接口偷偷加入写操作。

## 演进边界

J10 仍只服务当前一个 Worker，不启用第二台机器。真正的多 Worker、异构能力匹配、分配、
旧执行者与重投递重叠、结果竞争和 GPU fencing 必须新立 ADR 与验收包。Apple Silicon 与通用
安装体验也按平台 package 推进；当前决定只冻结产品方向和跨平台状态/生命周期语义。

## 影响

- 原 tray-first J10 计划归档，不能继续作为实施入口；
- 新 J10 是 Consumer API v1 与 PlugScribe compatibility profile；
- Worker Agent/Tray 顺延为 J11 候选，需在 J10 获得真实消费者闭环后开包；
- `v0.1.0-alpha.1` tag、历史 evidence 和发布结论不变，新能力从冻结基线后的 package 产生。

## 外部接口与平台参考

以下只用于校准兼容 profile 与平台 UX，不等于 stt-hub 已完整兼容：

- [MiniMax Speech to Text](https://platform.minimax.cn/docs/api-reference/speech-to-text)
- [ElevenLabs Speech to Text](https://elevenlabs.io/docs/api-reference/speech-to-text/convert)
- [OpenAI Audio API](https://developers.openai.com/api/reference/resources/audio)
- [Microsoft Windows services](https://learn.microsoft.com/en-us/windows/win32/services/about-services)
- [Apple Daemons and Services Programming Guide](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/DesigningDaemons.html)
