# WhisperX Worker 版本/模型 pin 与 backend 语义（J6 → B10 真机校准）

状态：**B10 真机校准完成（2026-09-14，单 4070）**。§2 的 pin 从 J6 的“声明目标”改为
**实测值**：它是 `pip freeze` 在用户已验证的 4070 环境
（`<worker-venv>\Scripts\python.exe`，Python 3.13.2）里测到的版本，也就是本仓库
Worker 真实跑过的栈。执行链路、结构/能力诚实性、失败分类、重启复用与指标见
[`docs/evidence/program/b10-2026-09-14.md`](../evidence/program/b10-2026-09-14.md)。
2026-12-06 追加 **macOS arm64 CPU profile**（§2.2），与 CUDA pin 独立；
证据见 [`20261206-mac-worker-feasibility.md`](../evidence/program/20261206-mac-worker-feasibility.md)。
配套：[执行计划 J6/J8](execution-plan.md)、[protocol-v1](protocol-v1.md)、
[验收矩阵 B10](acceptance-matrix.md)、[requirements](../../deploy/worker/requirements-whisperx.txt)、
[host lock](../../deploy/worker/requirements-whisperx-lock.txt)。

## 1. 为什么需要本文

PRD §6 要求 WhisperX/pyannote/ffmpeg 的版本、模型与 cache 配置、兼容补丁被 pin，且不得复制旧
PoC 脚本里的凭据/代理硬编码。实现落在 `src/stt_hub/worker/whisperx_backend.py`；本文是它的
**版本与语义说明书**：pin 从哪来、启动时怎么校验、capability 从哪来、失败怎么分类、哪些是旧 PoC
可复用的结论。

## 2. 固定依赖（B10 实测，替换 J6 声明）

`deploy/worker/requirements-whisperx.txt`（GPU Worker 专用环境；NAS Server 环境**不装**）：

| 发行包 | J6 声明值 | **B10 实测 pin** | 依据 |
| --- | --- | --- | --- |
| `whisperx` | 3.8.6 | `3.8.5` | 4070 环境实测；PyPI 上 3.8.5 存在 |
| `pyannote-audio` | 4.0.0 | `4.0.4` | 4070 环境实测 |
| `torch` | 2.8.0 | `2.6.0+cu124` | 4070 环境实测（官方 CUDA 12.4 wheel index） |
| `torchaudio` | 2.8.0 | `2.6.0+cu124` | 同上 |
| `torchvision` | 0.23.0 | `0.21.0+cu124` | 同上 |
| `faster-whisper` | 1.2.0 | `1.2.1` | 4070 环境实测 |
| `ctranslate2` | 4.5.0 | `4.7.1` | 4070 环境实测 |
| `nltk` | 3.9.1 | `3.9.4` | 4070 环境实测；仍 `<3.10`，见 §6 |

同一组数字以 `WHISPERX_PIN` 常量存在于 `whisperx_backend.py`，并有测试断言两边一致
（`tests/worker/test_whisperx_pin.py`）。

### 2.1 与 J6 声明值的差异（逐条）

1. **所有 8 个包都不同**：J6 的 pin 从未在任何环境安装过，是解析器目标；真机上是另一组。
   一个照 J6 声明安装的环境**会被 Worker 拒绝**（`verify_pinned_versions()` →
   `model_load_failed`），这正是该 gate 的设计意图。
2. **`+cu124` 本地版本段是 pin 的一部分**：`importlib.metadata.version("torch")` 在真机返回
   `2.6.0+cu124`，因此 pin 必须写全串。requirements 文件因此显式命名**官方** PyTorch CUDA-12.4
   index（`--extra-index-url https://download.pytorch.org/whl/cu124`）——这是 PyTorch 项目自己的
   分发渠道，不是镜像、也不含凭据；对应的测试从“禁止任何 index”改成“只允许这一个官方 index”，
   规则意图（不依赖本仓库不控制的镜像/凭据）不变。
3. **记录的依赖冲突（不改写为 PASS）**：`whisperx==3.8.5` 的 METADATA 声明 `torch~=2.8.0`，
   真机却是 `torch==2.6.0+cu124`。pin 记录**真实跑过的栈**，而不是解析器会装的栈；`pip check`
   报的是 **5 行** torch 家族冲突（不是 1 行）：`whisperx 3.8.5` →
   `torch`/`torchaudio`/`torchvision`（3 行），`pyannote-audio 4.0.4` →
   `torch`/`torchaudio`（2 行）。根因同一个（torch 家族版本），逐行输出记在
   [B10 证据 §2.2](../evidence/program/b10-2026-09-14.md)。这是实测事实，不是被 pin 隐藏的问题。
4. **`torchcodec` 装了但加载失败**：真机 `torchcodec==0.7.0` 找不到可用的 FFmpeg 桥
   （`libtorchcodec_core{4..7}.dll` 均加载失败），WhisperX 走**非 torchcodec 的解码回退**才完成
   了 B10 的音频解码与 pyannote 输入。B10 证据里如实记录，不据此声明 torchcodec 可用。
5. **完整传递闭包**：真机 `pip freeze` 捕获（**113 个发行包 / 139 行**，其中 26 行为注释与
   出处说明）落在 `deploy/worker/requirements-whisperx-lock.txt`（J6 遗留的 transitive-pin 项）。
   它是**环境捕获**，不是解析器 lock；其中还包含与该 Worker 无关的同解释器工具。

### 2.2 macOS arm64 CPU profile（2026-12-06）

`WHISPERX_PIN_CPU_DARWIN` 与
`deploy/worker/requirements-whisperx-macos-arm64.txt` 是**独立于 CUDA 的第二套 pin**，
只用于 `device=cpu` 的 Apple Silicon Worker。原因是 `ctranslate2` 在 macOS 上没有
MPS/Core ML 后端，ASR 只能走 CPU（`compute_type=int8`）；PyTorch 的 MPS 设备存在，
但不被这条 ASR 路径使用。把 Mac 版本混进 CUDA pin 会让 Windows 的启动校验失效，
所以两者必须分开，并由 `pin_profile_for()` 显式选择。

| 发行包 | macOS arm64 CPU pin |
| --- | --- |
| `whisperx` | `3.8.5` |
| `pyannote-audio` | `4.0.4` |
| `torch` | `2.8.0` |
| `torchaudio` | `2.8.0` |
| `torchvision` | `0.23.0` |
| `faster-whisper` | `1.2.1` |
| `ctranslate2` | `4.7.1` |
| `nltk` | `3.9.4` |

实测（Apple M1 Pro，16 GB，macOS 26.7.3，Python 3.12.16）：`large-v3` + `int8`
在 9.57 秒双说话人合成音频上，常驻后单 Job 约 10.9 秒，首次加载约 14.4 秒，
峰值 RSS 约 2.17 GiB，输出 `SPEAKER_00/01` 交替。证据见
[`docs/evidence/program/20261206-mac-worker-feasibility.md`](../evidence/program/20261206-mac-worker-feasibility.md)。
这不是 GPU/ANE 加速的结论，也不改变 CUDA Worker 的 pin。

**为什么不是 `pyproject.toml` 依赖**：torch/whisperx 会把 2–3 GB（CUDA wheel 更多）拉进
**每个**开发/测试环境，而 ADR-0002 明确 GPU 栈只在 4070。放进 requirements 文件 + 运行时校验，
既固定了版本，又让本地无 GPU 套件保持轻量。

## 3. 模型与 cache

| 项 | 值 | 说明 |
| --- | --- | --- |
| ASR | `STT_HUB_WHISPERX_ASR_MODEL`，默认 `large-v3` → HF `Systran/faster-whisper-large-v3` | WhisperX 的模型名，不是 facade 的 `whisperx-large-v3` |
| facade 默认模型别名 | `whisperx-large-v3` → `large-v3` | 客户端不传 `model` 时命令体里是 facade 默认值，必须被解析而不是被拒 |
| 对齐 | `STT_HUB_WHISPERX_ALIGNMENT_MODELS`（`{"zh": "<model>"}` 或 `zh=<model>`）+ `STT_HUB_WHISPERX_LANGUAGE` | 语言特定 wav2vec2；`zh` 的 WhisperX 默认是 `jonatasgrosman/wav2vec2-large-xlsr-53-chinese-zh-cn`；**只有**能解析出语言时才能在启动时预载并据此声明能力 |
| 说话人 | `STT_HUB_WHISPERX_DIARIZATION_MODEL`，默认 `pyannote/speaker-diarization-community-1` | 需要 `STT_HUB_WHISPERX_HF_TOKEN(_FILE)`，且该 HF 账号已接受模型条款（该 repo 为 `gated: auto`；B10 实测账号可读） |
| VAD | `STT_HUB_WHISPERX_VAD_METHOD`，默认 `pyannote` | **B10 起真的传给 `whisperx.load_model`**；参考服务用 `silero` |
| 批/解码 | `STT_HUB_WHISPERX_BATCH_SIZE`、`STT_HUB_WHISPERX_BEAM_SIZE`、`STT_HUB_WHISPERX_COMPUTE_TYPE` | beam size 现在经 `asr_options` 真正生效（WhisperX 与自身默认值合并） |
| 说话人数 | `STT_HUB_WHISPERX_MIN_SPEAKERS` / `MAX_SPEAKERS`（B10 新增，可选正整数） | **Worker 级缺省回退**；public 请求自己的边界经 begin `options` 下发并优先，见 §3.1 |
| 模型 cache | `STT_HUB_WHISPERX_CACHE_DIR`（默认平台 HF cache） | **不得**位于仓库内、不得入库；`LOCAL_FILES_ONLY=true` 时缺模型是显式永久失败，不是静默下载 |
| 任务 scratch | `STT_HUB_WHISPERX_TASK_CACHE_DIR` | 每次 attempt 的媒体字节写成 0600 临时文件，运行后删除；Worker **不接受**调用方给的本地路径 |

`.env.example` / `deploy/env.example` 的 J6 块逐条文档化这些变量（默认注释，不激活）。

### 3.1 B10 修的 adapter 与真实 API 的差异

真机 API（whisperx 3.8.5）核对后，J6 adapter 有三处“配置存在但没生效”或“不可配置”的缺口，
在包内修正（保持 provider-neutral，未改任何线上协议）：

1. `vad_method` 之前只在启动摘要里被报告，从未传给 `whisperx.load_model` → 现在传。
2. `beam_size` 之前同样只被报告 → 现在经 `asr_options={"beam_size": …}` 传给真实 loader
   （WhisperX 把它与自身默认值合并，见其 `default_asr_options.update(asr_options)`）。
3. `min_speakers`/`max_speakers` 之前没有环境变量（永远是 `None`）→ 新增
   `STT_HUB_WHISPERX_MIN_SPEAKERS`/`MAX_SPEAKERS`，并拒绝 `min > max`。
   B10 当时如实记录了一个缺口：protocol-v1 §2 的 command body 只有
   `required_capabilities`、没有数字说话人边界，所以 public 请求里的数字到不了 backend。
   **该缺口已由 B10-R1-01 关闭**（见 §8）：数字**不**进 command 消息，而是随 internal
   `begin` 响应的加法 `options`（`diarize`/`min_speakers`/`max_speakers`/`model`/
   `language`，源自 Job 行）下发给 Worker，再由 `BackendRequest` 传给 diarizer。
   请求值**优先**，本节的环境变量只是未命名边界时的缺省回退；`diarize=false` 的 Job
   不跑说话人。决策与兼容性记录在
   [`docs/decisions/0003-begin-options-additive-v1.md`](../decisions/0003-begin-options-additive-v1.md)。

`.env.example` / `deploy/env.example` 的 J6 块逐条文档化这些变量（默认注释，不激活）。

## 4. 启动校验

`WhisperXBackend.load()`（由 harness 在 `phase=loading` 内调用一次）：

1. `verify_pinned_versions()` 用 `importlib.metadata` 比对所选 profile 的**每个**发行包；
   `device=cpu` 的 Apple Silicon 选 §2.2 的 CPU profile，其余组合选 §2 的 CUDA profile。
   不等即抛 `BackendError(model_load_failed, retryable=False)`，消息只含包名与版本，
   不含路径/凭据。**B10 实测：4070 CUDA 8/8 通过；2026-12-06 Mac CPU 8/8 通过。**
2. 默认 loader 导入 whisperx、加载 ASR（常驻）+（可解析语言时）对齐模型 +（有 token 时）pyannote。
3. 任一环节失败按 §5 分类；`gpu_oom` 是 transient，**不缓存为成功**，VRAM 释放后重试会真的重试。

模型**只加载一次并复用**：`load()` 幂等，`transcribe()` 不再加载；进程重启 = 新 backend 实例 =
从 cache 重新加载。`close()` 之后再次 `load()` 也是重新加载。该语义有本地单测（注入 stub loader），
真实复用由 B10 重投/重启计数证据覆盖。

## 5. 失败分类表

| 条件 | `error_class` | 协议类别（§9） | Server 处置 |
| --- | --- | --- | --- |
| pin 不符 / whisperx 未安装 / 权重缺失 / pipeline 构造失败 | `model_load_failed` | permanent | durable `failed`（public `upstream_failed`）后 ACK |
| CUDA/host 显存耗尽（加载或推理期） | `gpu_oom` | transient | NAK + delay，受 `MaxDeliver` 约束 |
| 其它推理期异常（CUDA/cuDNN/库内部） | `inference_error` | transient | NAK + delay |
| 媒体无法解码 / 无音轨 | `invalid_input` | permanent | durable `failed`（public `invalid_request`）后 ACK |
| 请求需要本 Worker 未加载的能力（`word_timestamps`/`diarization`） | `capability_unsupported` | permanent | durable `failed`（public `unsupported_option`）后 ACK |
| 请求的能力名不在 §11 词表内 | `capability_unsupported` | permanent | 同上 |
| 请求的 model 本 Worker 不服务 | `unsupported_option` | permanent | durable `failed`（public `unsupported_option`）后 ACK |
| attempt 到达 backend 但没有媒体字节（取源瞬时失败） | `upstream_unavailable` | transient | NAK + delay |
| pipeline 被 harness 取消（stall） | `pipeline_stalled` | transient | NAK + delay |

无法识别的异常**默认 transient**（`inference_error`），与 harness “未知类别按 transient” 的既有
原则一致：猜测绝不能把可重试的 pipeline 变成 durable 失败。

`GPU OOM 为什么是 transient`：多进程占用 VRAM 时重试可能成功，且 `MaxDeliver` 有界；真正的
“这台机器就是装不下”会表现为反复 `gpu_oom` 而不是静默成功。运维手段是调低
`STT_HUB_WHISPERX_BATCH_SIZE` / 换 `compute_type`，无需改协议。

B10 用**受控注入**在真机上实测了 `gpu_oom`（transient，重投）与 `model_load_failed`（permanent）
两类，见证据文件；注入方式不改变 §5 的映射，也不进入任何生产路径。

## 6. 已知问题与旧 PoC 复用边界

**复用（仅配置/参数/已知问题，不作为本次 PASS）**：

- 旧 PoC 的 NLTK 3.10 `punkt_tab` 兼容补丁（`poc/patches/README.md`、`poc/patches/whisperx-nltk-3.10-punkt-tab.patch`）记录了
  WhisperX 对齐代码与 NLTK 3.10 的资源布局冲突。**B10 实测环境用 `nltk==3.9.4`（`<3.10`）规避
  该冲突**，且真实对齐跑通——规避在真机上成立；补丁本身仍未启用。
- 旧 PoC 用显式中文对齐模型（`ALIGNMENT__MODELS={"zh": ...}`）而非自动选择，本实现的
  `STT_HUB_WHISPERX_ALIGNMENT_MODELS`/`LANGUAGE` 语义与之一致。
- 旧 PoC 的 150s 音频/结果、Gen8 部署、旧 Windows/WSL 代理与凭据硬编码**不复用、不作为证据**；
  新实现不读取、不复制任何凭据/代理/私有路径（B10 运行临时借用宿主已有凭据，绝不落盘/入库）。

**已知限制（诚实记录）**：

- whisperx 的 wav2vec2 对齐模型是语言特定的；无对应语言模型时该语言拿不到 word timing（结果是
  `alignment_precision="segment"`/`"none"`，不是伪造）。
- 中文 Punkt 句界模型缺失，WhisperX 内部对 `zh` 仍走英文回退；本 pin 不改变这一点，也不据此声明
  中文断句质量。
- pyannote/whisperx 的 ffmpeg/torchcodec 解码依赖宿主 ffmpeg；真机上 torchcodec 加载失败而回退
  路径可用（§2.1 第 4 条）。

## 7. capability 来源与 `word_timestamps` 决策

### 7.1 capability 形状与来源

- 形状 = 冻结的 §11/§3.1 三元组 `{"word_timestamps": bool, "diarization": bool, "models": [str]}`。
- 来源 = **加载后的运行时事实**，不是配置意图：`load()` 成功前一律 `false`；成功后取
  “对齐模型真的加载了 / pyannote pipeline 真的构造了”。未加载的能力**不宣称**，于是 §11 会让
  Server 在 begin 时就 durable `failed(unsupported_option)`，而不是让 backend 静默丢参数。
- Server 侧不支持时的路径（已由 J4 实现、本次仅复核）：`internal_api.begin` 计算
  `required_capabilities - worker capabilities`，非空即 `fail_attempt(..., public_code="unsupported_option")`
  并回 `capability_unsupported`；Worker 按 §6 终态优先 ACK。本条**未改动**。
- 更细的本地 stage（`unloaded/loading/ready/transcribing/aligning/diarizing/error`）是**本地观测**：
  §3.1 的 body 没有 `stage` 字段、phase 词表被 CHECK 冻结，因此 stage 只进 harness 属性与日志，
  GPU 观测才按 `gpu.vram_free_bytes`/`gpu.vram_total_bytes` 上线（unknown = `None`，绝不写 0）。
  给 wire 加 `stage` 属于未版本化的 internal 扩展，需要 decision，本轮不做。

### 7.2 `word_timestamps` **NOT a hard requirement**（J5 evidence §8 未决项收敛）

**结论：不把 `word_timestamps` 升为硬需求（`intake._command_capabilities` 继续不产生它），并加断言固定当前语义。**

证据化理由：

1. **canonical result v1 没有 word 数组**：`contracts.validate_canonical_result` 只保留
   `text/language/segments[{text,start,end,speaker}]/alignment_precision/backend/model/schema_version`。
   客户端请求 word granularity，响应里也拿不到 word 级结构；把它变成硬需求是在为一个永不返回的
   字段拒绝 Job。
2. **segment timing 是可选诚实观测**：`alignment_precision` 已经承担“到底用了哪种对齐”的表达；
   `openai_compat` 把 `timestamp_granularities[]=word` 记作 Job 的 artifact **preference**，不是
   Worker 能力需求。J5 已按此实现并有契约测试。
3. **升为硬需求会阻塞哪些 backend**：任何没有语言对齐模型的 Worker —— 包括**唯一本地 backend**
   `SyntheticBackend`（刻意不宣称 word timing）。结果是本地链路永久 `failed(unsupported_option)`，
   与 acceptance-matrix “R2 本地范围可 accepted” 的预定分层直接冲突。
4. 真要做 word 级输出，正确路径是**新契约**（canonical schema v2 的 words 数组 + golden 对比），
   不是把现在的选项偷偷变成必填。

**固定语义的断言**（`tests/contracts/test_word_timestamps_semantics.py`）：
- `_command_capabilities` 对任何 canonical `Options`（含 `diarize`/`min_speakers`/`max_speakers`）
  都不返回 `word_timestamps`；
- canonical `Options` 没有 word granularity 字段（word 只是 OpenAI 兼容层的 preference）；
- internal capability 词表 `_CAPABILITY_KEYS` 仍是闭集 `("word_timestamps","diarization","models")`；
- `SyntheticBackend` 永不宣称 `word_timestamps`；
- WhisperX adapter 在“请求 word 但没有对齐模型”时**拒绝**（`capability_unsupported`）而不是
  降级；反过来，真的跑了对齐且有真实 timing 时才写 `alignment_precision="word"`；
- 本文必须仍写明该决策（改语义前必须先改这里的记录）。

B10 在真机上验证了这条语义的两侧：加载了 zh 对齐模型的 Worker 在 `begin` 里广告
`word_timestamps=true`，且真实对齐产物带数值 timing（`alignment_precision="word"`）；而公共 API
（`_command_capabilities` 不产生 word）无法把 word 变成硬需求，于是“请求 word”的拒绝路径用**直接
adapter 调用**验证，不是伪造一条线上链路。

## 8. B10 真机结论与未决项

**已完成（证据：`docs/evidence/program/b10-2026-09-14.md`）**：

- pin 的 8 个包在真机 `pip freeze` 实测并全量核对；`verify_pinned_versions()` 实跑通过。
- 真实 whisper large-v3 + wav2vec2(zh) + pyannote(`speaker-diarization-community-1`) 在单 4070
  上加载并执行真实音频；Worker 经 NAS JetStream 端到端完成 Job。
- `word`/`diarize` 真实结构、`alignment_precision` 诚实性、unsupported 拒绝、失败分类（真机受控
  注入）、重启后模型复用、以及“complete durable 后重投不再调用 backend”的计数证据。

**未决 / 需 decision（不在 B10 伪造完成）**：

- ~~**数字说话人边界不上 wire**（§3.1 第 3 条）~~ → **B10-R1-01 已决策并实现**：采用
  "begin 响应的 v1 加法 `options`"，公开语义与拓扑不变（
  [`docs/decisions/0003-begin-options-additive-v1.md`](../decisions/0003-begin-options-additive-v1.md)）。
  本项不再是未决项，等待增量复审。
- **`pip check` 的 whisperx↔torch 冲突**（§2.1 第 3 条）：要么把环境升级到 whisperx 3.8.6 +
  torch 2.8，要么把冲突写成长期接受的部署事实。都需要真机重装与重新验证，B10 未做。
- **torchcodec 解码桥**（§2.1 第 4 条）：回退路径可用，但 torchcodec 本身在本机不可用。
- **断电/UPS/RPO**：与 GPU 无关，B10 **未验证**，不做任何声明。
- **模型质量**：B10 只给出 n=2 的基线指标（CER/WER/说话人结构/时轴），**不等于**语料级
  production-ready 质量声明。
