# Windows Worker 打包与安装方案对比

更新：2026-12-05。状态：`PROPOSED / ISOLATED PASS`。本文不是“已验证安装命令”，
真实干净机 gate 仍 pending。隔离验证见
`docs/evidence/program/20261205-windows-installer-dryrun.md`。

## 目标

让非开发用户在一台干净的 Windows 10/11 x64 + NVIDIA 机器上完成：

1. 安装 Worker 运行时与固定依赖；
2. 配置 Server/JetStream/凭据，不把密钥写进仓库或安装包；
3. 注册开机自启的 Worker 服务；
4. 在交互式桌面启动可选 Tray，能 Pause/Resume/Stop/Quit UI；
5. 可回滚/卸载，默认不删除用户数据与模型缓存。

## 现状约束

- 生产参考安装是“用户目录 venv + WinSW 服务 + 交互式 Tray”，不是通用安装器。
  该组合目前有一个未闭合的账户问题：服务是 `LocalSystem`，而 Agent 的命名管道
  是 per-user 的，交互式 Tray 不能直接连接。
- Worker 依赖 torch/CUDA、whisperx、pyannote、ctranslate2、ffmpeg，体积和动态库都重。
- J11 已踩过三类问题：venv 写入后的 ACL、pystray namespace 导入、Session 0 无桌面。
- Tray 是可选 UI，不是 Worker 生命周期所有者；安装器不能把两者绑成一个进程。
- 当前生产 venv 与 2026-12-05 TTL 测量使用 Python `3.11.9`；B10 记录的
  Python `3.13.2` 是历史 capture，不是安装器目标。包版本与 pin 一致。

## 三个候选

| 方案 | 用户形态 | 优点 | 主要风险 | 结论 |
| --- | --- | --- | --- | --- |
| A. uv/venv + PowerShell 安装器 | 安装脚本创建 per-user venv、装 pinned wheels、注册服务/快捷方式 | 最接近已验证生产形态；依赖来自官方 wheels；可离线 wheel 包；排障路径清晰 | 仍需 Python 运行时；首次安装要下载数 GB；ACL 必须由脚本统一处理 | **首选，先做** |
| B. PyInstaller one-folder | 目录 + exe，用户双击 | 不要求系统 Python；目录可整体复制 | torch/CUDA/ctranslate2/pyannote 隐藏导入与 DLL 收集复杂；体积可能 8–12 GB；杀软误报；升级要整包替换 | 第二阶段评估，不作为首版 |
| C. Nuitka | 编译为原生 exe | 启动/代码保护更好 | 构建慢、CUDA/ctranslate2 兼容性风险最高、三端签名成本高 | 暂不考虑 |

## 推荐

先做 **A：uv/venv + 安装器**。理由不是“它最漂亮”，而是它复用当前已经跑通的
进程形态和 pinned wheels，能把风险集中在安装脚本，而不是重新证明 torch/CUDA 打包。

默认形态改为 **Desktop：当前用户登录自启 + Tray**。这样 Agent、命名管道和
Tray 属于同一个用户，不需要挑战 Windows 服务账户与 pipe ACL。`Service` 模式
保留给无头 Worker，但明确不创建 Tray；服务账户 + Tray 必须另立契约并实测。

安装器建议拆成五个可回滚步骤：

1. `preflight`：Windows x64、NVIDIA 驱动、磁盘空间、ffmpeg、服务名/现有安装冲突；
2. `runtime`：固定 Python 3.11，创建 `%LOCALAPPDATA%\stt-hub\venv`，优先安装
   `deploy/worker/requirements-whisperx-win311-lock.txt`（`--no-deps`），并允许
   `-Wheelhouse` 预装本地 torch wheel；
3. `desktop`：在用户 Startup 放 Tray，以及 Worker 或 Gate 快捷方式；
4. `service`（可选）：写 WinSW XML（服务名、工作目录、日志滚动、失败重启），
   注册并启动，仅用于无头部署；
5. `tray`：Tray 通过命名管道连 Agent，
   `Quit UI` 不停止服务。

Desktop 形态的快捷方式约定：

- Startup 固定写 `stt-hub Tray.lnk`；
- `-IdleExitSeconds = 0` 时写 `stt-hub Worker.lnk`；否则不写 Worker 快捷方式，
  改注册 `stt-hub Gate` 计划任务（登录触发 + 每 5 分钟重复，`IgnoreNew`），
  由 gate 按需拉起 Worker；gate 自身再持 `<worker>.gate.lock` 单实例锁；
- 桌面写 `stt-hub Tray.lnk`，供 Quit UI 后重新打开；`-NoDesktopShortcut`
  可关闭；
- Tray 只允许一个实例（`<worker>.tray.lock`），重复点击快捷方式不会再叠图标；
- 安装/重装前先清掉上述全部旧快捷方式并注销旧的 Gate 计划任务，避免
  Worker/Gate/Tray 跨形态残留。

Worker 通过 `STT_HUB_WORKER_LOG` 自己写 `logs\worker.log`（10 MB 轮转），
并在导入重依赖前写 `booting` 心跳；加载期间持续刷新 `loading`。Desktop
launcher 的解释器级 stderr 追加到 `logs\worker-launcher.log`，这样即使
Python logging 尚未启动，DLL/import 级失败也有独立证据。Service 模式的
stdout 仍交给 WinSW 的 rolling log。

当 Worker 持有 `<worker>.lock` 但启动心跳超过
`STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS`（默认 180 秒）不前进时，gate 写
`watchdog_killed`，用任务树终止该进程并重拉；已经到达
`idle`/`working`/`error` 的 Worker 不受启动看门狗影响。Windows 字节锁会
隐藏 `<worker>.lock` 自身的字节，因此 Worker 另写不参与加锁的
`<worker>.lock.pid`，供 gate 定位进程树。

密钥：

- Worker/HF token 只写入 `%LOCALAPPDATA%\stt-hub\worker.env`；
- 文件 ACL 只给当前用户（Service 模式额外给 SYSTEM 只读）；
- token 不进入 launcher、WinSW XML、快捷方式或命令行参数。

卸载：

- 默认注销 `stt-hub Gate` 计划任务，停止 Agent/服务，删除 `worker.env`、
  launcher、venv、WinSW 与全部 stt-hub 快捷方式（含旧版 Startup Gate 与桌面 Tray）；
- 默认删除 Worker discovery/state 文件（`<worker>.json`、`.lock`、`.lock.pid`、
  `.asleep`、`.gate.json`、`.gate.lock`、`.paused`、`.tray.lock`、
  `worker-heartbeat.json`），
  保证下次安装从干净状态开始；
  Worker ID 默认从 `worker.env` 读取，显式传 `-WorkerId` 时以参数为准；
- 默认保留 `%LOCALAPPDATA%\stt-hub\data`、`logs` 和未列入删除清单的文件
  （包括默认的 `models` 缓存）；`-Purge` 删除整个安装目录，因此默认缓存也会被删；
- 安装目录外的模型缓存任何卸载路径都不删除；
- 不删除 NAS 数据、不撤销凭据。

## 生命周期矩阵

| 场景 | 命令 | 行为 |
| --- | --- | --- |
| 首次安装 Desktop | `install.ps1 -WorkerId ... -ServerUrl ... -NatsUrl ...` | 建 venv/env/launcher，写 Tray + Worker/Gate + 桌面 Tray |
| 首次安装 Service | 追加 `-Mode Service -WinswPath <WinSW.exe>` | 注册并启动 WinSW 服务，不写 Tray |
| 升级 Desktop | `-ReuseRuntime -Force` | 停旧 Gate/Tray/Worker，清全部旧快捷方式，重装 wheel 并重建快捷方式 |
| 升级 Service | `-ReuseRuntime -Force` | 停旧服务（45s 超时后终止进程树），重写 XML 并重启 |
| Desktop → Service | `-Mode Service -Force` | 删除旧 Desktop 快捷方式，注册服务 |
| Service → Desktop | `-Force` | 删除旧服务，写 Desktop 快捷方式 |
| 默认卸载 | `uninstall.ps1` | 停进程/服务，删快捷方式、运行时、凭据与 state（Worker ID 从 `worker.env` 读取）；保留 data/logs |
| 彻底卸载 | `uninstall.ps1 -Purge` | 在上面的基础上删除整个安装目录 |

默认 `-CacheDir` 是 `%LOCALAPPDATA%\stt-hub\models`，位于默认安装目录内，
所以 `-Purge` 会连同模型缓存一起删除；默认卸载只删运行时、凭据和 state，
不会删 `models`。安装目录外的缓存任何路径都不删。`-DryRun` 只打印步骤；
`-NoStop` 跳过优雅停止，但仍清理服务、进程、快捷方式和文件。

## 真实 gate（未完成）

- 一台没有 Python/没有 stt-hub 缓存的干净 Windows 10/11 x64 + NVIDIA；
- 按文档完成安装 → Tray 可见 → Pause/Resume → 重启开机自启 → 卸载；
- 安装包/目录不含 `.env`、token、模型缓存、数据库或运行结果；
- 失败可回滚；代码签名未完成时明确标注 SmartScreen/企业分发限制。

在 clean-machine gate 通过前，README 只能写“参考安装步骤”，不能写“通用安装器已支持”。

## 已完成的隔离验证（2026-12-05）

- 在 <dev-pc> 隔离目录完成 dry-run、生成物、ACL、token 隔离和 launcher 启动；
- 从 bundle 完成**完整运行时安装**：Python 3.11.9、torch 2.6.0+cu124、
  CUDA 可用、RTX 4070、whisperx/pyannote/ctranslate2/faster-whisper 与 lock 一致；
- 用本地隔离 `nats-server` 完成 Agent 状态文件、named pipe、
  Tray CLI `status/pause/resume/stop` 闭环；
- 默认卸载与 `-Purge` 均通过，生产 `stt-hub-worker` 服务在测试前后保持
  `Running`；
- 修复了 Windows `os.fchmod` 缺失、卸载器 `-and` 优先级和 lock 解析冲突。
- 2026-12-05 生命周期收口：安装器写入 `HF_HOME`/`HF_HUB_OFFLINE`/
  `TRANSFORMERS_OFFLINE`，`-AllowModelDownload` 切换下载模式；重装 `-Force`
  会停旧 Gate/Tray/Worker、清理全部旧快捷方式并支持 Desktop↔Service 切换；
  卸载器删除全部四个快捷方式与 Worker state，保留 `data`/`logs`；安装目录
  不存在时仍能清理快捷方式、服务与 state。<dev-pc> 隔离测试全部通过，证据见
  `docs/evidence/program/20261205-windows-lifecycle-cleanup.md`。

仍未完成：真正干净机安装、生成安装的 Tray 图标点击与重启自启、Service
模式/WinSW 真实注册升级、代码签名、完全离线包。

## 分发包形态

首版分发包是“部署 bundle”，不是自包含 exe：

- `scripts/build_windows_bundle.py` 构建
  `dist/stt-hub-worker-<version>.zip`；
- 包内只放 `install.ps1`、`uninstall.ps1`、`lifecycle.ps1`、WinSW 模板、`stt-hub` wheel、
  pinned `requirements-whisperx.txt`、Python 3.11 lock、`bundle.json`、
  `VERSION`、`LICENSE`、`README.md` 与 `SHA256SUMS`；
- 安装器优先使用 `payload\*.whl`、lock 与 `payload\requirements-whisperx.txt`，
  没有源码 checkout 也能安装；
- 不包含 Python 运行时、ffmpeg、NVIDIA 驱动、模型、密钥、数据库或日志；
- 首次安装仍从 Python index 下载 torch/CUDA 等 wheel，因此不是离线
  wheelhouse；
- 构建固定 `SOURCE_DATE_EPOCH`，同一源码输入连续构建的 wheel/zip SHA-256
  一致。

2026-12-05 已在 <dev-pc> 隔离目录验证 bundle 的 `SHA256SUMS`、wheel 内 5 个 SQL
migration，以及“`-RepoRoot Z:\does-not-exist` 仍能从 payload 预检通过”。

## 与 007 的关系

TTL 若未来采用进程级 model host，安装器需要把它作为 Worker 的一个子进程/服务形态，
不能在安装器里假定“一个 Python 进程常驻所有模型”。本文先固定 A 方案的安装边界，
TTL 实现另立 ADR。
