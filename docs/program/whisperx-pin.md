# WhisperX Worker 版本/模型 pin 与 backend 语义（J6）

状态：J6 本地范围实现记录。真实 4070 运行**未授权**，本文的 pin 是**声明并由启动校验强制执行**的
目标版本，不是已安装/已跑通的证明；`B10 真实 gate = pending`（见末节）。
配套：[执行计划 J6](execution-plan.md)、[protocol-v1](protocol-v1.md)、[验收矩阵 B10](acceptance-matrix.md)、
[requirements](../../deploy/worker/requirements-whisperx.txt)。

## 1. 为什么需要本文

PRD §6 要求 WhisperX/pyannote/ffmpeg 的版本、模型与 cache 配置、兼容补丁被 pin，且不得复制旧
PoC 脚本里的凭据/代理硬编码。实现落在 `src/stt_hub/worker/whisperx_backend.py`；本文是它的
**版本与语义说明书**：pin 从哪来、启动时怎么校验、capability 从哪来、失败怎么分类、哪些是旧 PoC
可复用的结论、哪些必须留到 J8。

## 2. 固定依赖

`deploy/worker/requirements-whisperx.txt`（GPU Worker 专用环境；NAS Server 环境**不装**）：

| 发行包 | pin | 依据 |
| --- | --- | --- |
| `whisperx` | `3.8.6` | 当前稳定版；Python `>=3.10,<3.14`，与本机 3.12 兼容 |
| `pyannote-audio` | `4.0.0` | whisperx 3.8.6 要求 `>=4.0.0`；提供 `speaker-diarization-community-1` |
| `torch` | `2.8.0` | whisperx `~=2.8.0`，pyannote `>=2.8.0` |
| `torchaudio` | `2.8.0` | whisperx `~=2.8.0` |
| `torchvision` | `0.23.0` | 与 torch 2.8.0 同一发行系列 |
| `faster-whisper` | `1.2.0` | whisperx `>=1.2.0`（3.8.2 曾因 `<1.2.0` 不兼容被 yank） |
| `ctranslate2` | `4.5.0` | whisperx `>=4.5.0` |
| `nltk` | `3.9.1` | whisperx `>=3.9.1`；**刻意停在 3.10 以下**，见 §6 |

同一组数字以 `WHISPERX_PIN` 常量存在于 `whisperx_backend.py`，并有测试断言两边一致
（`tests/worker/test_whisperx_pin.py`）。

**未 pin 的传递依赖**：torchcodec / lightning / opentelemetry / transformers / huggingface-hub 等由
解析器带入，不在“声明并校验”的 pin 内。J8 在目标机 `pip freeze` 产出的完整 lock 才是部署制品，
不得把本表当作完整 lock。

**为什么不是 `pyproject.toml` 依赖**：torch/whisperx 会把 2–3 GB（CUDA wheel 更多）拉进
**每个**开发/测试环境，而 ADR-0002 明确 GPU 栈只在 4070。放进 requirements 文件 + 运行时校验，
既固定了版本，又让本地无 GPU 套件保持轻量。

## 3. 模型与 cache

| 项 | 值 | 说明 |
| --- | --- | --- |
| ASR | `STT_HUB_WHISPERX_ASR_MODEL`，默认 `large-v3` | WhisperX 的模型名，不是 facade 的 `whisperx-large-v3` |
| facade 默认模型别名 | `whisperx-large-v3` → `large-v3` | 客户端不传 `model` 时命令体里是 facade 默认值，必须被解析而不是被拒 |
| 对齐 | `STT_HUB_WHISPERX_ALIGNMENT_MODELS`（`{"zh": "<model>"}` 或 `zh=<model>`）+ `STT_HUB_WHISPERX_LANGUAGE` | 语言特定 wav2vec2；**只有**能解析出语言时才能在启动时预载并据此声明能力 |
| 说话人 | `STT_HUB_WHISPERX_DIARIZATION_MODEL`，默认 `pyannote/speaker-diarization-community-1` | 需要 `STT_HUB_WHISPERX_HF_TOKEN(_FILE)`，且该 HF 账号已接受模型条款 |
| 模型 cache | `STT_HUB_WHISPERX_CACHE_DIR`（默认平台默认位置） | **不得**位于仓库内、不得入库；`LOCAL_FILES_ONLY=true` 时缺模型是显式永久失败，不是静默下载 |
| 任务 scratch | `STT_HUB_WHISPERX_TASK_CACHE_DIR` | 每次 attempt 的媒体字节写成 0600 临时文件，运行后删除；Worker **不接受**调用方给的本地路径 |

`.env.example` / `deploy/env.example` 的 J6 块逐条文档化这些变量（默认注释，不激活）。

## 4. 启动校验

`WhisperXBackend.load()`（由 harness 在 `phase=loading` 内调用一次）：

1. `verify_pinned_versions()` 用 `importlib.metadata` 比对 §2 的**每个**发行包；不等即抛
   `BackendError(model_load_failed, retryable=False)`，消息只含包名与版本，不含路径/凭据。
2. 默认 loader 导入 whisperx、加载 ASR（常驻）+（可解析语言时）对齐模型 +（有 token 时）pyannote。
3. 任一环节失败按 §5 分类；`gpu_oom` 是 transient，**不缓存为成功**，VRAM 释放后重试会真的重试。

模型**只加载一次并复用**：`load()` 幂等，`transcribe()` 不再加载；进程重启 = 新 backend 实例 =
从 cache 重新加载。`close()` 之后再次 `load()` 也是重新加载。该语义有本地单测（注入 stub loader）。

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

## 6. 已知问题与旧 PoC 复用边界

**复用（仅配置/参数/已知问题，不作为本次 PASS）**：

- 旧 PoC 的 NLTK 3.10 `punkt_tab` 兼容补丁（`poc/patches/README.md`、`poc/patches/whisperx-nltk-3.10-punkt-tab.patch`）记录了
  WhisperX 对齐代码与 NLTK 3.10 的资源布局冲突。**本 pin 通过停在 `nltk==3.9.1` 规避该冲突**，
  而不是把补丁当已解决问题——该规避本身**未在真机验证**（B10）。
- 旧 PoC 用显式中文对齐模型（`ALIGNMENT__MODELS={"zh": ...}`）而非自动选择，本实现的
  `STT_HUB_WHISPERX_ALIGNMENT_MODELS`/`LANGUAGE` 语义与之一致。
- 旧 PoC 的 150s 音频/结果、Gen8 部署、旧 Windows/WSL 代理与凭据硬编码**不复用、不作为证据**；
  新实现不读取、不复制任何凭据/代理/私有路径。

**已知限制（诚实记录，未验证前不声明质量）**：

- whisperx 的 wav2vec2 对齐模型是语言特定的；无对应语言模型时该语言拿不到 word timing（结果是
  `alignment_precision="segment"`/`"none"`，不是伪造）。
- 中文 Punkt 句界模型缺失，WhisperX 内部对 `zh` 仍走英文回退；本 pin 不改变这一点，也不据此声明
  中文断句质量。
- pyannote/whisperx 的 ffmpeg/torchcodec 解码依赖宿主 ffmpeg；缺失会在推理期表现为
  `invalid_input`/`inference_error`，按 §5 分类。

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

## 8. 真实 gate：B10 pending

- **`B10 真实 gate = pending（未授权）`**：本轮**没有**单 4070 授权，未加载真实权重、未跑真实音频、
  未读 HF token、未下载模型。J6 只按**预定本地范围**验收（adapter 契约/能力诚实性/unsupported 拒绝/
  失败分类/stage+GPU 观测字段/重启复用语义），本地证据见 `docs/evidence/program/j6-2026-09-13.md`。
- synthetic/注入 stub 的结果**不是**模型质量、CER/DER 或真实 GPU 结论；也不把旧 PoC 的 150s 结果
  当本轮 PASS。
- J8 必须补（缺失授权范围）：真实单 4070 上安装本 pin、`verify_pinned_versions()` 实跑通过、
  `word`/`diarize` 真实结构、失败分类（含 OOM）、重启后模型复用、result 传回端到端，并产出脱敏的
  结构/质量声明；届时才可关闭 B10。
