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

安装器建议拆成四个可回滚步骤：

1. `preflight`：Windows x64、NVIDIA 驱动、磁盘空间、ffmpeg、服务名/现有安装冲突；
2. `runtime`：固定 Python 3.11，创建 `%LOCALAPPDATA%\stt-hub\venv`，优先安装
   `deploy/worker/requirements-whisperx-win311-lock.txt`（`--no-deps`），并允许
   `-Wheelhouse` 预装本地 torch wheel；
3. `desktop`：在用户 Startup 放 Worker 与 Tray 两个快捷方式；
4. `service`（可选）：写 WinSW XML（服务名、工作目录、日志滚动、失败重启），
   注册并启动，仅用于无头部署；
5. `tray`：Tray 通过命名管道连 Agent，
   `Quit UI` 不停止服务。

Desktop launcher 把输出追加到 `logs\worker.log`，超过 10 MB 轮转为
`logs\worker.1.log`；Service 模式的 stdout 交给 WinSW 的 rolling log。

密钥：

- Worker/HF token 只写入 `%LOCALAPPDATA%\stt-hub\worker.env`；
- 文件 ACL 只给当前用户（Service 模式额外给 SYSTEM 只读）；
- token 不进入 launcher、WinSW XML、快捷方式或命令行参数。

卸载：

- 默认停止 Agent/服务，删除 `worker.env`、launcher、venv、WinSW 与快捷方式；
- 保留 `%LOCALAPPDATA%\stt-hub\data`、state、模型缓存和日志，除非用户显式 `-Purge`；
- 不删除 NAS 数据、不撤销凭据。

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

仍未完成：真正干净机安装、生成安装的 Tray 图标点击与重启自启、Service
模式/WinSW 真实注册升级、代码签名、完全离线包。

## 分发包形态

首版分发包是“部署 bundle”，不是自包含 exe：

- `scripts/build_windows_bundle.py` 构建
  `dist/stt-hub-worker-<version>.zip`；
- 包内只放 `install.ps1`、`uninstall.ps1`、WinSW 模板、`stt-hub` wheel、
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
