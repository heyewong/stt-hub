"""WhisperX backend adapter: the real GPU execution seam (J6 / R2).

This module is the concrete :class:`~stt_hub.worker.backends.Backend` a single
4070 Worker uses. It is **provider-neutral at the protocol boundary**: the
harness hands it a :class:`~stt_hub.worker.backends.BackendRequest` and receives
the frozen canonical result document (``contracts.validate_canonical_result``),
never a WhisperX-shaped object. Everything WhisperX-specific - model names, the
loader, the alignment/diarization stages, the pinned versions - stays inside.

Honesty rules the adapter is built around (PRD section 6, contracts C04/C06):

* **Capabilities come from the loaded pipeline, not from configuration intent.**
  Before :meth:`WhisperXBackend.load` succeeds the adapter claims nothing
  (``word_timestamps=False``, ``diarization=False``); afterwards it claims
  exactly what the loaded pipeline reported (an alignment model that really
  loaded, a diarization pipeline that really constructed). A capability the
  pipeline did not load is never advertised, so the Server's capability
  negotiation (protocol-v1 section 11) can fail a Job it could not honour instead
  of the backend silently dropping an option.
* **Timing is never fabricated.** Segment ``start``/``end`` are the values the
  pipeline produced, or ``None`` (unknown). ``alignment_precision`` is
  ``"word"`` only when word alignment actually ran *and* numeric timing exists;
  a lying/partial pipeline is downgraded rather than trusted.
* **Unsupported means refused, not degraded.** A request that needs word
  alignment or diarization this Worker does not have, an unknown model, or an
  unknown capability name raises a permanent ``BackendError`` (protocol-v1
  sections 6/9/11). Nothing is dropped quietly.
* **Failures are classified.** :func:`classify_exception` maps the real
  exception families onto the protocol's permanent/transient vocabulary
  (:data:`FAILURE_CLASS_TABLE`); an unknown failure defaults to **transient** so
  a guess can never turn a retryable pipeline into a durable Job failure.

Dependency policy: the GPU stack is pinned by exact version in
``deploy/worker/requirements-whisperx.txt`` and in :data:`WHISPERX_PIN`, and
:meth:`WhisperXBackend.load` refuses to run a stack other than the pinned one.
The pin is the **measured** stack of the verified 4070 environment (B10,
2026-09-14), not the J6 declaration; rationale, the model/cache configuration,
the J6->B10 deltas and the reused PoC findings (including the NLTK
``punkt_tab`` compatibility issue) are recorded in
``docs/program/whisperx-pin.md``. Nothing here copies a credential, a proxy or a
private path from the old PoC scripts: the Hugging Face token is a secret
variable, the cache directory is configuration, and log/observation output is
redacted.

**Real-GPU boundary**: the isolated unit tests inject a stub pipeline through the
``loader`` seam; they never load real weights. The adapter's structure,
capability honesty, refusal paths, failure classification, observation fields and
model-reuse semantics are what the local gate proves. The real whisper large-v3 /
wav2vec2 / pyannote execution on the single 4070 was measured in B10 - see
``docs/evidence/program/b10-2026-09-14.md`` - and is *structural* evidence: it is
not a corpus-quality claim (CER/WER on n=2 samples is a baseline, not a
production-quality statement).
"""

from __future__ import annotations

import inspect
import json
import math
import logging
import os
import platform as platform_module
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from importlib import metadata as importlib_metadata
from collections.abc import Sequence
from typing import Any, Callable, Mapping, Protocol, runtime_checkable

from stt_hub import contracts as c
from stt_hub import secrets as secrets_module
from stt_hub.worker.backends import (
    BackendCancelled,
    BackendCapabilities,
    BackendError,
    BackendRequest,
)

__all__ = [
    "WHISPERX_BACKEND_NAME",
    "WHISPERX_PIN",
    "WHISPERX_PIN_CUDA",
    "WHISPERX_PIN_CPU_DARWIN",
    "PIN_PROFILE_CUDA",
    "PIN_PROFILE_CPU_DARWIN",
    "pin_profile_for",
    "pin_for_profile",
    "pin_for_config",
    "DEFAULT_ASR_MODEL",
    "DEFAULT_DIARIZATION_MODEL",
    "DEFAULT_PUBLIC_MODEL_ALIAS",
    "WHISPERX_STAGES",
    "STAGE_UNLOADED",
    "STAGE_LOADING",
    "STAGE_READY",
    "STAGE_TRANSCRIBING",
    "STAGE_ALIGNING",
    "STAGE_DIARIZING",
    "STAGE_ERROR",
    "FAILURE_CLASS_TABLE",
    "SUPPORTED_REQUEST_CAPABILITIES",
    "classify_exception",
    "installed_versions",
    "verify_pinned_versions",
    "prepare_torch_dll_path",
    "PipelineOutput",
    "WhisperXPipeline",
    "WhisperXConfig",
    "WhisperXConfigError",
    "WhisperXBackend",
    "new_whisperx_backend",
]

logger = logging.getLogger("stt_hub.worker.whisperx")

#: ``backend`` value written into the canonical result provenance.
WHISPERX_BACKEND_NAME = "whisperx"

#: The pinned GPU stack. Exact versions, checked at load time by
#: :func:`verify_pinned_versions`; the distribution names are the PyPI names
#: (``pyannote-audio``, not the import path ``pyannote.audio``). The pin is kept
#: in code *and* in ``deploy/worker/requirements-whisperx.txt`` so the two can be
#: cross-checked by a test and neither can drift silently.
#:
#: **Provenance (B10, 2026-09-14)**: these are the versions measured by
#: ``pip freeze`` in the verified GPU environment on the single 4070 host
#: (``<worker-venv>``), which is the stack this Worker really ran
#: on. They replace the J6 *declared* pin (``whisperx==3.8.6`` /
#: ``pyannote-audio==4.0.0`` / ``torch==2.8.0`` / ``faster-whisper==1.2.0`` /
#: ``ctranslate2==4.5.0`` / ``nltk==3.9.1``), which was never installed anywhere
#: and which the host does not satisfy. The old numbers and every delta are
#: recorded in ``docs/program/whisperx-pin.md``; the real-run evidence is
#: ``docs/evidence/program/b10-2026-09-14.md``.
#:
#: The ``+cu124`` local version tags are part of the measured identity: the host's
#: CUDA build comes from the official PyTorch CUDA 12.4 wheel index, so the
#: requirements file documents that index. Note the recorded dependency conflict
#: this pin encodes honestly: ``whisperx 3.8.5`` metadata asks for
#: ``torch~=2.8.0`` while the verified host runs ``torch==2.6.0+cu124``; the
#: Worker is pinned to what actually ran, not to what the resolver would install.
#: Transitive packages the solver adds (torchcodec, lightning, opentelemetry,
#: ...) are not listed here: they are not part of the declared, checked pin. The
#: full host ``pip freeze`` is captured in
#: ``deploy/worker/requirements-whisperx-lock.txt``.
WHISPERX_PIN_CUDA: Mapping[str, str] = {
    "whisperx": "3.8.5",
    "pyannote-audio": "4.0.4",
    "torch": "2.6.0+cu124",
    "torchaudio": "2.6.0+cu124",
    "torchvision": "0.21.0+cu124",
    "faster-whisper": "1.2.1",
    "ctranslate2": "4.7.1",
    "nltk": "3.9.4",
}

#: The measured macOS arm64 CPU stack (2026-12-06, Apple M1 Pro, Python 3.12).
#: ctranslate2 has no MPS backend, so this profile is CPU-only: ``device=cpu``
#: and ``compute_type=int8``. The versions are what the real probe installed
#: and ran; they are deliberately separate from the CUDA pin so neither host
#: can silently weaken the other's verification.
WHISPERX_PIN_CPU_DARWIN: Mapping[str, str] = {
    "whisperx": "3.8.5",
    "pyannote-audio": "4.0.4",
    "torch": "2.8.0",
    "torchaudio": "2.8.0",
    "torchvision": "0.23.0",
    "faster-whisper": "1.2.1",
    "ctranslate2": "4.7.1",
    "nltk": "3.9.4",
}

#: Backward-compatible alias for the original CUDA pin. Existing callers and
#: tests that only know ``WHISPERX_PIN`` keep checking the GPU stack.
WHISPERX_PIN: Mapping[str, str] = WHISPERX_PIN_CUDA

PIN_PROFILE_CUDA = "cuda"
PIN_PROFILE_CPU_DARWIN = "cpu-darwin"


def pin_profile_for(
    device: str,
    *,
    platform: str | None = None,
    machine: str | None = None,
) -> str:
    """Select the pin that matches this host/device combination.

    Only an explicit CPU worker on Apple Silicon gets the CPU profile. A CUDA
    worker, a Windows CPU worker, or a macOS ``mps`` request keeps the CUDA pin
    and therefore fails closed: there is no measured pin for those combinations.
    """
    host_platform = sys.platform if platform is None else platform
    host_machine = platform_module.machine() if machine is None else machine
    if (
        str(device).strip().lower() == "cpu"
        and host_platform == "darwin"
        and host_machine in {"arm64", "aarch64"}
    ):
        return PIN_PROFILE_CPU_DARWIN
    return PIN_PROFILE_CUDA


def pin_for_profile(profile: str) -> Mapping[str, str]:
    if profile == PIN_PROFILE_CPU_DARWIN:
        return WHISPERX_PIN_CPU_DARWIN
    return WHISPERX_PIN_CUDA


def pin_for_config(config: "WhisperXConfig") -> Mapping[str, str]:
    return pin_for_profile(pin_profile_for(config.device))

#: The WhisperX ASR checkpoint actually loaded. ``large-v3`` is a WhisperX model
#: name (the facade's own default model string is different; see
#: :data:`DEFAULT_PUBLIC_MODEL_ALIAS`).
DEFAULT_ASR_MODEL = "large-v3"

#: The diarization pipeline released with pyannote.audio 4.x.
DEFAULT_DIARIZATION_MODEL = "pyannote/speaker-diarization-community-1"

#: The facade's public default model (``stt_hub.config.DEFAULT_MODEL_NAME``).
#: It is accepted as an alias for :data:`DEFAULT_ASR_MODEL` so a client that
#: omits ``model`` (and therefore receives the facade default in its command
#: payload) is served rather than refused. The mapping is configuration, not a
#: hidden rewrite: the concrete model is recorded in the pin document.
DEFAULT_PUBLIC_MODEL_ALIAS = "whisperx-large-v3"

#: Local (pre-wire) pipeline stages. protocol-v1 section 3.1's frozen phase
#: vocabulary is ``loading``/``idle``/``working``/``error`` and its body has no
#: ``stage`` field, so these finer stages are a **local observation** (harness
#: attribute + log line); the wire-visible coarse stage is ``phase``. Adding a
#: wire field would be an unversioned internal-protocol extension (C06).
STAGE_UNLOADED = "unloaded"
STAGE_LOADING = "loading"
STAGE_READY = "ready"
STAGE_TRANSCRIBING = "transcribing"
STAGE_ALIGNING = "aligning"
STAGE_DIARIZING = "diarizing"
STAGE_ERROR = "error"
WHISPERX_STAGES = frozenset(
    {
        STAGE_UNLOADED,
        STAGE_LOADING,
        STAGE_READY,
        STAGE_TRANSCRIBING,
        STAGE_ALIGNING,
        STAGE_DIARIZING,
        STAGE_ERROR,
    }
)

#: Error classes this adapter can report, mapped to the protocol-v1 section 9
#: classification and to the concrete condition that produces them. The table is
#: the specification the tests assert against: every class here must classify
#: exactly as declared, and the Server settles the permanent ones durably before
#: allowing an ACK.
#:
#: * ``model_load_failed`` - the pinned stack is absent/mismatched, weights are
#:   missing, the pipeline cannot be constructed. **Permanent**: retrying this
#:   Worker cannot fix a broken deployment; an operator must.
#: * ``gpu_oom`` - CUDA/host memory exhausted while loading or inferring.
#:   **Transient**: another process may release VRAM, and the broker's
#:   ``MaxDeliver`` bounds the retries; the operator remedy (smaller batch,
#:   lighter compute type) is a configuration change.
#: * ``inference_error`` - any other failure raised from inside the pipeline
#:   (CUDA runtime, cudnn, a library bug). **Transient** by default.
#: * ``invalid_input`` - the media could not be decoded / carries no usable
#:   audio, or the pipeline produced a non-canonical document. **Permanent**.
#: * ``capability_unsupported`` - the request needs a capability this Worker did
#:   not load. **Permanent** (protocol-v1 section 11).
#: * ``unsupported_option`` - an option value (an unknown model name) this
#:   Worker does not serve. **Permanent**.
#: * ``upstream_unavailable`` - the attempt reached the backend with no media
#:   bytes (a source fetch that failed transiently). **Transient**.
#: * ``pipeline_stalled`` - the harness cancelled the pipeline. **Transient**.
FAILURE_CLASS_TABLE: Mapping[str, str] = {
    "model_load_failed": "permanent",
    "gpu_oom": "transient",
    "inference_error": "transient",
    "invalid_input": "permanent",
    "capability_unsupported": "permanent",
    "unsupported_option": "permanent",
    "upstream_unavailable": "transient",
    "pipeline_stalled": "transient",
}

#: The capability vocabulary a request may require. It is protocol-v1 section
#: 11's closed set; anything else is refused rather than ignored.
SUPPORTED_REQUEST_CAPABILITIES = frozenset({"word_timestamps", "diarization"})

#: Environment variable names (read by :meth:`WhisperXConfig.from_env`). They are
#: constants so a test can prove every one is registered in the strict env-file
#: grammar (``stt_hub.secrets``) and documented in the templates.
ENV_ASR_MODEL = "STT_HUB_WHISPERX_ASR_MODEL"
ENV_SERVED_MODELS = "STT_HUB_WHISPERX_SERVED_MODELS"
ENV_ALIGNMENT_MODELS = "STT_HUB_WHISPERX_ALIGNMENT_MODELS"
ENV_ALIGNMENT_ENABLED = "STT_HUB_WHISPERX_ALIGNMENT_ENABLED"
ENV_DIARIZATION_ENABLED = "STT_HUB_WHISPERX_DIARIZATION_ENABLED"
ENV_DIARIZATION_MODEL = "STT_HUB_WHISPERX_DIARIZATION_MODEL"
#: Speaker-count bounds handed to the diarization pipeline. These are the
#: **Worker default**, not the only source: since B10-R1-01 a Job's own
#: ``min_speakers``/``max_speakers`` reach this adapter on the internal ``begin``
#: response's additive ``options`` field (protocol-v1 section 3), are carried on
#: ``BackendRequest``, and take precedence over these values. The environment
#: stays the fallback for a Job that names no bound (and for an old Server that
#: sends no ``options`` at all), so a request can never be silently widened or
#: narrowed by the Worker's own configuration.
ENV_MIN_SPEAKERS = "STT_HUB_WHISPERX_MIN_SPEAKERS"
ENV_MAX_SPEAKERS = "STT_HUB_WHISPERX_MAX_SPEAKERS"
ENV_LANGUAGE = "STT_HUB_WHISPERX_LANGUAGE"
ENV_DEVICE = "STT_HUB_WHISPERX_DEVICE"
ENV_COMPUTE_TYPE = "STT_HUB_WHISPERX_COMPUTE_TYPE"
ENV_BATCH_SIZE = "STT_HUB_WHISPERX_BATCH_SIZE"
ENV_BEAM_SIZE = "STT_HUB_WHISPERX_BEAM_SIZE"
ENV_VAD_METHOD = "STT_HUB_WHISPERX_VAD_METHOD"
ENV_CACHE_DIR = "STT_HUB_WHISPERX_CACHE_DIR"
ENV_TASK_CACHE_DIR = "STT_HUB_WHISPERX_TASK_CACHE_DIR"
ENV_LOCAL_FILES_ONLY = "STT_HUB_WHISPERX_LOCAL_FILES_ONLY"
ENV_HF_TOKEN = "STT_HUB_WHISPERX_HF_TOKEN"

#: Every environment name this module reads, for the grammar/documentation
#: consistency test.
WHISPERX_ENV_NAMES: tuple[str, ...] = (
    ENV_ASR_MODEL,
    ENV_SERVED_MODELS,
    ENV_ALIGNMENT_MODELS,
    ENV_ALIGNMENT_ENABLED,
    ENV_DIARIZATION_ENABLED,
    ENV_DIARIZATION_MODEL,
    ENV_MIN_SPEAKERS,
    ENV_MAX_SPEAKERS,
    ENV_LANGUAGE,
    ENV_DEVICE,
    ENV_COMPUTE_TYPE,
    ENV_BATCH_SIZE,
    ENV_BEAM_SIZE,
    ENV_VAD_METHOD,
    ENV_CACHE_DIR,
    ENV_TASK_CACHE_DIR,
    ENV_LOCAL_FILES_ONLY,
    ENV_HF_TOKEN,
)


class WhisperXConfigError(ValueError):
    """The WhisperX worker configuration is incomplete or malformed.

    The message names the variable and the rule, never a value: a start-up
    traceback must not leak the Hugging Face token or a private cache path.
    """


# --------------------------------------------------------------------------- #
# Pin / version verification
# --------------------------------------------------------------------------- #


def installed_versions(distributions: Mapping[str, str] | None = None) -> dict[str, str | None]:
    """The installed version of every pinned distribution (``None`` if absent).

    Reads package metadata only - it never imports WhisperX or torch, so it is
    safe to call from a unit test in an environment that has neither.
    """
    names = WHISPERX_PIN if distributions is None else distributions
    found: dict[str, str | None] = {}
    for name in names:
        try:
            found[name] = importlib_metadata.version(name)
        except importlib_metadata.PackageNotFoundError:
            found[name] = None
        except Exception:  # pragma: no cover - defensive metadata failure
            found[name] = None
    return found


def verify_pinned_versions(
    installed: Mapping[str, str | None] | None = None,
    *,
    pin: Mapping[str, str] | None = None,
) -> None:
    """Refuse to run a stack that is not exactly the selected pinned one.

    ``installed`` is injectable so the check is testable without installing a
    multi-gigabyte stack; the default probes real package metadata. Raises a
    **permanent** :class:`BackendError` (``model_load_failed``) naming the
    packages that differ - never a path, a token or a value.

    ``pin`` defaults to the original CUDA pin. The production loader passes the
    profile selected by :func:`pin_for_config`, so a macOS CPU worker checks the
    CPU versions while a CUDA worker keeps checking the CUDA versions.
    """
    selected = WHISPERX_PIN_CUDA if pin is None else pin
    versions = installed_versions() if installed is None else dict(installed)
    mismatched = [
        name for name, pinned in selected.items() if versions.get(name) != pinned
    ]
    if not mismatched:
        return
    summary = ", ".join(f"{name}={versions.get(name) or 'missing'}" for name in sorted(mismatched))
    raise BackendError(
        "model_load_failed",
        f"installed worker stack does not match the pinned versions ({summary})",
        retryable=False,
    )


# --------------------------------------------------------------------------- #
# Failure classification
# --------------------------------------------------------------------------- #

#: Exception type names that mean "the GPU/host allocator is exhausted".
_OOM_TYPE_NAMES = frozenset(
    {"OutOfMemoryError", "CudaOutOfMemoryError", "CUDAOutOfMemoryError", "MemoryError"}
)

#: Messages that mean the media could not be decoded. A decode failure is a
#: property of the input, so retrying it on this Worker cannot help.
_DECODE_MARKERS = (
    "could not decode",
    "failed to decode",
    "failed to open",
    "invalid data found",
    "no audio",
    "audio stream",
    "ffmpeg",
    "torchcodec",
)

#: Messages that mean the GPU runtime failed (as opposed to a decode problem).
_GPU_MARKERS = ("cuda", "cudnn", "cublas", "cufft", "device-side", "nvml")


#: 流式解码开关。默认开；置 0 可以退回 whisperx 的整段 ``load_audio``。
ENV_STREAM_DECODE = "STT_HUB_WHISPERX_STREAM_DECODE"

#: 16 kHz 单声道 float32 的采样率，与 whisperx.SAMPLE_RATE 一致。
_DECODE_SAMPLE_RATE = 16_000

#: 逐块转 float32 时的块大小（采样点数）。1 MiB / 4 字节 = 262144 点 ≈ 16 秒，
#: 这个粒度下临时文件的写入是顺序的，峰值只跟块有关，跟音频总长无关。
_DECODE_CHUNK_SAMPLES = 262_144


def _sweep_stale_decode_dirs(max_age_seconds: float = 86_400.0) -> None:
    """清理过期的解码临时目录。

    临时文件的生命周期挂在 memmap 上：任务结束、数组被回收，文件就可以删了。但我们没有在
    每处 return/异常路径上加 finally（那样要重排整个 ``run``），所以用「下次任务顺手清理」
    的策略：留下一天以内的文件，避免误删正在被别的任务使用的目录。
    """
    import time

    root = tempfile.gettempdir()
    now = time.time()
    try:
        entries = os.listdir(root)
    except OSError:  # pragma: no cover - 临时目录不可读时不影响主流程
        return
    for name in entries:
        if not name.startswith("stt-decode-"):
            continue
        path = os.path.join(root, name)
        try:
            if now - os.path.getmtime(path) < max_age_seconds:
                continue
            for entry in os.listdir(path):
                os.remove(os.path.join(path, entry))
            os.rmdir(path)
        except OSError:  # pragma: no cover - 正在使用中，跳过
            continue


def _stream_decode_to_memmap(audio_path: str, workdir: str) -> Any:
    """把音频流式解码成 ``np.memmap``，而不是整段读进进程内存。

    为什么需要它：``whisperx.load_audio`` 是
    ``subprocess.run(ffmpeg, capture_output=True)`` + ``np.frombuffer(...).astype(float32)``，
    意味着同一段音频在进程里同时存在 int16 字节串和 float32 数组两份，且随音频时长线性
    增长（30 分钟 ≈ 115 MB，1 小时 ≈ 230 MB）。这里改成：ffmpeg 把 PCM 直接写进临时文件，
    再逐块转成 float32 落盘，最后用 ``np.memmap`` 打开。``memmap`` 是 ``np.ndarray`` 的
    子类，whisperx 的 ``audio[f1:f2]`` 切片照常工作，但每批只把实际用到的那一小段读进
    内存。

    返回 ``(audio, cleanup_paths)``；调用方负责在任务结束后删除临时文件。
    """
    import numpy as np  # 延迟导入：模块加载时不要求 numpy 存在

    raw_path = os.path.join(workdir, "decode.s16le")
    f32_path = os.path.join(workdir, "decode.f32le")
    cmd = [
        "ffmpeg",
        "-nostdin",
        "-threads",
        "0",
        "-i",
        audio_path,
        "-f",
        "s16le",
        "-ac",
        "1",
        "-acodec",
        "pcm_s16le",
        "-ar",
        str(_DECODE_SAMPLE_RATE),
        "-y",
        raw_path,
    ]
    completed = subprocess.run(cmd, capture_output=True)
    if completed.returncode != 0:  # pragma: no cover - 走 ffmpeg 的原始报错
        raise RuntimeError(f"Failed to load audio: {completed.stderr.decode()}")

    total = 0
    with open(raw_path, "rb") as source, open(f32_path, "wb") as sink:
        while True:
            block = source.read(_DECODE_CHUNK_SAMPLES * 2)
            if not block:
                break
            samples = np.frombuffer(block, np.int16)
            total += samples.size
            sink.write((samples.astype(np.float32) / 32768.0).tobytes())
    audio = np.memmap(f32_path, dtype=np.float32, mode="r", shape=(total,))
    return audio, (raw_path, f32_path)


def classify_exception(exc: BaseException) -> BackendError:
    """Map a real pipeline exception onto the protocol's failure vocabulary.

    The mapping is intentionally explicit and tested; the fallback is
    **transient** ``inference_error`` because an unrecognised failure must never
    be guessed into a durable Job failure (harness ``classify_failure`` treats
    unknown classes as transient for the same reason).
    """
    if isinstance(exc, BackendError):
        return exc
    name = type(exc).__name__
    text = str(exc).lower()

    if name in _OOM_TYPE_NAMES or "out of memory" in text or "cuda oom" in text:
        return BackendError("gpu_oom", "gpu memory exhausted", retryable=True)
    if isinstance(exc, (ImportError, ModuleNotFoundError)):
        return BackendError(
            "model_load_failed", "a required backend dependency is missing", retryable=False
        )
    if isinstance(exc, (FileNotFoundError, IsADirectoryError)):
        return BackendError(
            "model_load_failed", "a required model or media file is missing", retryable=False
        )
    if any(marker in text for marker in _DECODE_MARKERS):
        return BackendError(
            "invalid_input", "the media could not be decoded", retryable=False
        )
    if any(marker in text for marker in _GPU_MARKERS):
        return BackendError("inference_error", "the gpu runtime failed", retryable=True)
    return BackendError("inference_error", "backend inference failed", retryable=True)


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #


def _text(env: Mapping[str, str], name: str, *, required: bool = False) -> str | None:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        if required:
            raise WhisperXConfigError(f"{name} must be set and non-empty")
        return None
    return str(raw).strip()


def _positive_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = _text(env, name)
    if raw is None:
        return default
    try:
        value = int(raw, 10)
    except ValueError as exc:
        raise WhisperXConfigError(f"{name} must be an integer") from exc
    if value < 1:
        raise WhisperXConfigError(f"{name} must be >= 1")
    return value


def _boolean(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = _text(env, name)
    if raw is None:
        return default
    token = raw.lower()
    if token in {"true", "1", "on", "yes"}:
        return True
    if token in {"false", "0", "off", "no"}:
        return False
    raise WhisperXConfigError(f"{name} must be true or false")


def _name_list(env: Mapping[str, str], name: str) -> tuple[str, ...]:
    raw = _text(env, name)
    if raw is None:
        return ()
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def _optional_positive_int(env: Mapping[str, str], name: str) -> int | None:
    """An optional positive integer: absent is ``None`` (pipeline default)."""
    raw = _text(env, name)
    if raw is None:
        return None
    try:
        value = int(raw, 10)
    except ValueError as exc:
        raise WhisperXConfigError(f"{name} must be an integer") from exc
    if value < 1:
        raise WhisperXConfigError(f"{name} must be >= 1")
    return value


def _language_model_map(env: Mapping[str, str], name: str) -> tuple[tuple[str, str], ...]:
    """Parse a per-language alignment-model map.

    Two shapes are accepted because both are natural in a secret-free env file:
    a JSON object (``{"zh": "path-or-name"}``) and a comma list of
    ``lang=model`` pairs. An invalid shape is a configuration refusal, not a
    silent empty map - a typo here would otherwise look like "alignment is
    configured" while advertising nothing.
    """
    raw = _text(env, name)
    if raw is None:
        return ()
    stripped = raw.strip()
    if stripped.startswith("{"):
        try:
            parsed = json.loads(stripped)
        except ValueError as exc:
            raise WhisperXConfigError(f"{name} must be valid JSON") from exc
        if not isinstance(parsed, Mapping):
            raise WhisperXConfigError(f"{name} must be a JSON object")
        items = []
        for key, value in parsed.items():
            if not isinstance(key, str) or not isinstance(value, str) or not value.strip():
                raise WhisperXConfigError(f"{name} must map language codes to model names")
            items.append((key.strip(), value.strip()))
        return tuple(sorted(items))
    items = []
    for part in stripped.split(","):
        token = part.strip()
        if not token:
            continue
        language, separator, model = token.partition("=")
        if not separator or not language.strip() or not model.strip():
            raise WhisperXConfigError(f"{name} entries must be lang=model")
        items.append((language.strip(), model.strip()))
    return tuple(sorted(items))


@dataclass(frozen=True)
class WhisperXConfig:
    """Everything the GPU Worker needs to load and run WhisperX.

    ``hf_token`` is a secret: it is ``repr=False`` and never appears in a
    redacted summary. ``model_cache_dir``/``task_cache_dir`` are paths, so they
    are reported as "configured"/"default" rather than echoed.
    """

    asr_model: str = DEFAULT_ASR_MODEL
    #: Extra public model names this Worker serves, all resolved to
    #: :attr:`asr_model`. ``DEFAULT_PUBLIC_MODEL_ALIAS`` is always included so the
    #: facade's default model string is not refused.
    served_models: tuple[str, ...] = ()
    device: str = "cuda"
    compute_type: str = "float16"
    batch_size: int = 8
    beam_size: int = 5
    language: str | None = None
    vad_method: str = "pyannote"
    alignment_enabled: bool = True
    #: Explicit ``(language_code, model_name_or_path)`` pairs. When set, the
    #: language named by :attr:`language` (or the single entry) is preloaded so
    #: the adapter can honestly advertise word alignment.
    alignment_models: tuple[tuple[str, str], ...] = ()
    diarization_enabled: bool = True
    diarization_model: str = DEFAULT_DIARIZATION_MODEL
    min_speakers: int | None = None
    max_speakers: int | None = None
    hf_token: str | None = field(default=None, repr=False)
    model_cache_dir: str | None = None
    task_cache_dir: str | None = None
    local_files_only: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.asr_model, str) or not self.asr_model.strip():
            raise WhisperXConfigError("the ASR model must be a non-empty name")
        if not isinstance(self.device, str) or not self.device.strip():
            raise WhisperXConfigError("the device must be a non-empty name")
        if self.batch_size < 1:
            raise WhisperXConfigError("the batch size must be >= 1")
        if self.beam_size < 1:
            raise WhisperXConfigError("the beam size must be >= 1")
        if self.alignment_enabled and not self.alignment_models and not self.language:
            # Honest capability requires a resolvable alignment language; without
            # one the adapter cannot preload a model and therefore must not claim
            # word alignment. This is a warning-grade configuration, not a
            # refusal: transcribe-only serving is a legitimate deployment.
            logger.warning("whisperx.alignment_configured_without_language")
        if self.diarization_enabled and not self.hf_token:
            # A cached pyannote snapshot can be loaded offline without a token.
            # Keep the token optional and let the real load decide whether the
            # capability is available; failing to load still degrades honestly.
            logger.info("whisperx.diarization_no_token_using_local_cache")
        if self.min_speakers is not None and self.min_speakers < 1:
            raise WhisperXConfigError("min_speakers must be >= 1")
        if self.max_speakers is not None and self.max_speakers < 1:
            raise WhisperXConfigError("max_speakers must be >= 1")
        if (
            self.min_speakers is not None
            and self.max_speakers is not None
            and self.min_speakers > self.max_speakers
        ):
            # Same rule the Server applies to the public request: a contradictory
            # bound cannot be silently swapped for the other one.
            raise WhisperXConfigError("min_speakers must not be greater than max_speakers")

    # -- derived facts ------------------------------------------------------ #

    @property
    def alias_map(self) -> dict[str, str]:
        """Public model name -> the concrete WhisperX checkpoint."""
        mapping = {name: self.asr_model for name in self.served_models if name}
        mapping[DEFAULT_PUBLIC_MODEL_ALIAS] = self.asr_model
        mapping[self.asr_model] = self.asr_model
        return mapping

    @property
    def advertised_models(self) -> tuple[str, ...]:
        """The served model names, in a stable order."""
        return tuple(self.alias_map)

    def preload_language(self) -> str | None:
        """The language whose alignment model is loaded at start-up, if any."""
        if not self.alignment_enabled:
            return None
        if self.language:
            return self.language
        if len(self.alignment_models) == 1:
            return self.alignment_models[0][0]
        return None

    def alignment_model_for(self, language: str) -> str | None:
        for code, model in self.alignment_models:
            if code == language:
                return model
        return None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "WhisperXConfig":
        """Build the configuration from the strict environment grammar.

        The mapping is run through :func:`stt_hub.secrets.load_environ`, so the
        ``_FILE``/``$CREDENTIALS_DIRECTORY`` indirection works for the Hugging
        Face token exactly as it does for every other credential. Values are
        never echoed in a refusal.
        """
        merged = secrets_module.load_environ(os.environ if environ is None else environ)
        served = _name_list(merged, ENV_SERVED_MODELS) or _name_list(merged, "STT_HUB_WORKER_MODELS")
        hf_token = secrets_module.load_secret(ENV_HF_TOKEN, merged, required=False)
        return cls(
            asr_model=_text(merged, ENV_ASR_MODEL) or DEFAULT_ASR_MODEL,
            served_models=served,
            device=_text(merged, ENV_DEVICE) or "cuda",
            compute_type=_text(merged, ENV_COMPUTE_TYPE) or "float16",
            batch_size=_positive_int(merged, ENV_BATCH_SIZE, 8),
            beam_size=_positive_int(merged, ENV_BEAM_SIZE, 5),
            language=_text(merged, ENV_LANGUAGE),
            vad_method=_text(merged, ENV_VAD_METHOD) or "pyannote",
            alignment_enabled=_boolean(merged, ENV_ALIGNMENT_ENABLED, True),
            alignment_models=_language_model_map(merged, ENV_ALIGNMENT_MODELS),
            diarization_enabled=_boolean(merged, ENV_DIARIZATION_ENABLED, True),
            diarization_model=_text(merged, ENV_DIARIZATION_MODEL) or DEFAULT_DIARIZATION_MODEL,
            min_speakers=_optional_positive_int(merged, ENV_MIN_SPEAKERS),
            max_speakers=_optional_positive_int(merged, ENV_MAX_SPEAKERS),
            hf_token=hf_token,
            model_cache_dir=_text(merged, ENV_CACHE_DIR),
            task_cache_dir=_text(merged, ENV_TASK_CACHE_DIR),
            local_files_only=_boolean(merged, ENV_LOCAL_FILES_ONLY, True),
        )

    def redacted(self) -> dict[str, Any]:
        """A log/evidence-safe summary: no token, no path."""
        return {
            "asr_model": self.asr_model,
            "served_models": list(self.advertised_models),
            "device": self.device,
            "compute_type": self.compute_type,
            "pin_profile": pin_profile_for(self.device),
            "batch_size": self.batch_size,
            "beam_size": self.beam_size,
            "language": self.language,
            "vad_method": self.vad_method,
            "alignment_enabled": self.alignment_enabled,
            "alignment_languages": [code for code, _ in self.alignment_models],
            "diarization_enabled": self.diarization_enabled,
            "diarization_model": self.diarization_model,
            "min_speakers": self.min_speakers,
            "max_speakers": self.max_speakers,
            "model_cache_dir": "configured" if self.model_cache_dir else "default",
            "task_cache_dir": "configured" if self.task_cache_dir else "default",
            "local_files_only": self.local_files_only,
            "hf_token": "configured" if self.hf_token else "unset",
        }

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        return f"WhisperXConfig({self.redacted()!r})"


# --------------------------------------------------------------------------- #
# Pipeline seam
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class PipelineOutput:
    """The provider-neutral facts one pipeline run produced.

    ``alignment`` is the pipeline's own claim (``"none"``/``"segment"``/
    ``"word"``). The adapter re-checks it against the timings that actually came
    back before it reaches the canonical document.
    """

    text: str
    language: str
    segments: tuple[Mapping[str, Any], ...]
    alignment: str


@runtime_checkable
class WhisperXPipeline(Protocol):
    """The loaded model set, behind one injectable seam.

    A test substitutes a stub so every adapter decision (capability honesty,
    refusal, canonical mapping, failure classification, reuse) is exercised
    without CUDA or model weights. The production implementation is
    :class:`_PinnedWhisperXPipeline`.
    """

    @property
    def word_alignment(self) -> bool: ...

    @property
    def diarization(self) -> bool: ...

    def run(
        self,
        audio_path: str,
        *,
        language: str | None,
        diarize: bool,
        word_timestamps: bool,
        on_stage: Callable[[str], None],
        on_progress: Callable[[float], None],
        cancel: Callable[[], bool],
        min_speakers: int | None = None,
        max_speakers: int | None = None,
    ) -> PipelineOutput: ...

    def gpu_observation(self) -> Mapping[str, int | None]: ...

    def abort(self) -> None: ...

    def close(self) -> None: ...


def _gpu_observation_or_unknown() -> dict[str, int | None]:
    """Real VRAM probe. **Unknown stays ``None``, never ``0``.**

    The probe is deliberately lazy: importing torch is only attempted when a
    status heartbeat actually asks for an observation, and any failure (no
    torch, no driver, no CUDA) degrades to "unknown" rather than a fabricated
    number (protocol-v1 sections 3.1/12).
    """
    unknown: dict[str, int | None] = {"vram_free_bytes": None, "vram_total_bytes": None}
    try:  # pragma: no cover - requires torch + a GPU
        import torch
    except Exception:
        return unknown
    try:  # pragma: no cover - requires torch + a GPU
        if not torch.cuda.is_available():
            return unknown
        free, total = torch.cuda.mem_get_info()
        return {"vram_free_bytes": int(free), "vram_total_bytes": int(total)}
    except Exception:
        return unknown


def prepare_torch_dll_path() -> str | None:
    """Windows: make torch's bundled CUDA/cuDNN DLLs findable before use.

    Measured on the real 4070 host (B10): without this, a torch CUDA op fails
    with ``Could not load symbol cudnnGetLibConfig. Error code 127`` because the
    process's DLL search path does not contain ``<site-packages>/torch/lib``.
    The verified reference deployment on that host does exactly this
    (``os.add_dll_directory(<torch>/lib)`` before any model work), so the Worker
    performs the same step instead of inheriting an undocumented environment
    requirement.

    It is a no-op off Windows and never raises: an environment where the call is
    unavailable must fail later in the loader with a classified error, not here.
    Returns the directory when one was added (for a redacted log field).
    """
    if sys.platform != "win32":  # pragma: no cover - Windows-only path
        return None
    try:  # pragma: no cover - Windows-only path
        import torch
    except Exception:
        return None
    library = os.path.join(os.path.dirname(torch.__file__), "lib")
    if not os.path.isdir(library):
        return None
    try:  # pragma: no cover - Windows-only path
        os.add_dll_directory(library)
    except Exception:
        return None
    return library


def _cache_keyword(func: Callable[..., Any], candidates: tuple[str, ...]) -> str | None:
    """The cache-directory keyword this WhisperX build actually accepts.

    WhisperX renamed this argument across releases (``model_dir`` ->
    ``download_root`` on some calls). Probing the signature and passing the
    supported name keeps the pin's cache configuration effective instead of
    silently passing an argument the callee would reject or drop.
    """
    try:
        parameters = inspect.signature(func).parameters
    except (TypeError, ValueError):  # pragma: no cover - builtins/C callables
        return candidates[0]
    if any(item.kind == inspect.Parameter.VAR_KEYWORD for item in parameters.values()):
        return candidates[0]
    for candidate in candidates:
        if candidate in parameters:
            return candidate
    return None


def resolve_speaker_bounds(
    *,
    request_min: int | None,
    request_max: int | None,
    fallback_min: int | None,
    fallback_max: int | None,
) -> tuple[int | None, int | None]:
    """The bounds one diarization run actually uses (B10-R1-01).

    The **request wins per field**; the Worker's configured values only fill a
    field the Job left unset. That ordering is the whole point of the fix: a Job
    that asks for exactly three speakers must not be silently widened to the
    Worker's configured maximum, and a Job that names no bound must still get the
    Worker's operational default.

    A contradiction can only arise *between* the two sources (the Server already
    refuses a request whose own ``min > max``). When the request pins one side
    and the Worker's fallback on the other side conflicts with it, the fallback
    is dropped rather than allowed to override the request or to raise: dropping
    an upper (or lower) bound leaves pyannote's own free inference, which is the
    honest "the request won" outcome instead of a fabricated value.
    """
    resolved_min = fallback_min if request_min is None else request_min
    resolved_max = fallback_max if request_max is None else request_max
    if resolved_min is not None and resolved_max is not None and resolved_min > resolved_max:
        if request_min is not None and request_max is None:
            resolved_max = None
        elif request_max is not None and request_min is None:
            resolved_min = None
    return resolved_min, resolved_max


class _PinnedWhisperXPipeline:
    """The production pipeline: WhisperX ASR + optional align + optional pyannote.

    Loaded once by :meth:`WhisperXBackend.load` and reused for every Job
    (PRD section 6: the model is resident in the Worker). Each ``run`` performs
    only the stages the request asked for, checks cancellation between stages,
    and reports its stage on the local observation channel. It never invents a
    progress percentage: ``on_progress`` is only called with values WhisperX
    really produced, and today that means it is not called at all.
    """

    def __init__(
        self,
        config: WhisperXConfig,
        *,
        whisperx: Any,
        asr: Any,
        align: Any = None,
        align_metadata: Any = None,
        diarize: Any = None,
        align_language: str | None = None,
    ) -> None:
        self._config = config
        self._whisperx = whisperx
        self._asr = asr
        self._align = align
        self._align_metadata = align_metadata
        #: Which language the resident alignment model was loaded for. A model is
        #: only reusable for the language it was trained on: aligning English with
        #: the Chinese wav2vec2 model emits one "word" per character (measured
        #: 2026-11-04: "H e l l o, t h i s i s ...").
        self._align_language = align_language
        self._diarize = diarize

    @property
    def word_alignment(self) -> bool:
        return self._align is not None

    @property
    def diarization(self) -> bool:
        return self._diarize is not None

    def gpu_observation(self) -> Mapping[str, int | None]:
        return _gpu_observation_or_unknown()

    def abort(self) -> None:
        """Best-effort stall response: free cached allocator blocks only.

        Crucially this does **not** drop the resident model set: a stall is a
        transient failure and the broker redelivers, so the retry must find the
        model still loaded. Hard interruption of an in-flight CUDA kernel is not
        promised (protocol-v1 section 10).
        """
        try:  # pragma: no cover - requires torch
            import torch

            if torch.cuda.is_available():
                torch.cuda.empty_cache()
        except Exception:
            return

    def close(self) -> None:
        """Release the resident model set. No claim about hard CUDA interruption."""
        self._asr = None
        self._align = None
        self._diarize = None
        try:  # pragma: no cover - requires torch
            import torch

            torch.cuda.empty_cache()
        except Exception:
            return

    def _align_model_for(self, language: str) -> tuple[Any, Any]:
        if self._align is not None and self._align_language in (None, language):
            return self._align, self._align_metadata
        model_name = self._config.alignment_model_for(language)
        kwargs: dict[str, Any] = {}
        cache_key = _cache_keyword(self._whisperx.load_align_model, ("model_dir", "download_root"))
        if self._config.model_cache_dir and cache_key:
            kwargs[cache_key] = self._config.model_cache_dir
        if self._config.local_files_only:
            kwargs["model_cache_only"] = True
        model, metadata = self._whisperx.load_align_model(
            language_code=language,
            device=self._config.device,
            model_name=model_name,
            **kwargs,
        )
        self._align = model
        self._align_metadata = metadata
        self._align_language = language
        return model, metadata

    def _alignment_available_for(self, language: str) -> bool:
        """这个语言有没有可用的对齐模型（复用的或配置里现成的）。

        没有就**不做**对齐：``load_align_model(model_name=None)`` 会去下载该语言的
        默认模型，而本机是 ``local_files_only``；更糟的是拿别的语言的模型硬对齐，
        会得到按字符切的"词"。
        """
        if self._align is not None and self._align_language in (None, language):
            return True
        return self._config.alignment_model_for(language) is not None

    def run(
        self,
        audio_path: str,
        *,
        language: str | None,
        diarize: bool,
        word_timestamps: bool,
        on_stage: Callable[[str], None],
        on_progress: Callable[[float], None],
        cancel: Callable[[], bool],
        min_speakers: int | None = None,
        max_speakers: int | None = None,
    ) -> PipelineOutput:
        if cancel():
            raise BackendCancelled()
        on_stage(STAGE_TRANSCRIBING)
        # 流式解码：整段 load_audio 会把 int16 字节串与 float32 数组同时留在内存里，
        # 峰值随时长线性增长。这里用 memmap，切片照常工作但每批只读用到的片段。
        stream_enabled = os.environ.get(ENV_STREAM_DECODE, "1") not in {"0", "false", "no"}
        if stream_enabled:
            _sweep_stale_decode_dirs()
        decode_dir: str | None = None
        cleanup_paths: tuple[str, ...] = ()
        if stream_enabled:
            decode_dir = tempfile.mkdtemp(prefix="stt-decode-")
            try:
                audio, cleanup_paths = _stream_decode_to_memmap(audio_path, decode_dir)
            except Exception:  # 解码路径出问题就退回原实现，不因为优化而丢任务
                logger.warning("stream decode failed, falling back to whisperx.load_audio")
                audio = self._whisperx.load_audio(audio_path)
        else:
            audio = self._whisperx.load_audio(audio_path)
        # ``language`` is the Job's request. The *configured* language is a
        # deployment hint for which alignment model to load; it must never be
        # forced onto the ASR call. Doing that makes ``result["language"]`` echo
        # the configuration, so the result claims a language the audio never
        # spoke. Measured 2026-11-04: with STT_HUB_WHISPERX_LANGUAGE=zh an
        # English-only recording came back as "language": "zh" while its text was
        # English - the two halves of one document disagreed.
        result = self._asr.transcribe(
            audio,
            batch_size=self._config.batch_size,
            language=language,
        )
        if cancel():
            raise BackendCancelled()
        # Reported language: what the Job asked for, else what the model detected,
        # else unknown. Never the configuration.
        detected = language or result.get("language") or "und"
        segments = [dict(segment) for segment in result.get("segments") or []]
        alignment = "segment" if _has_timing(segments) else "none"

        # Diarization is applied by ``assign_word_speakers``, which needs word
        # timings: without them every segment collapses onto a single speaker.
        # Measured 2026-11-04: two different voices, one Job -> one segment,
        # one SPEAKER_01 covering the whole file. A diarization request therefore
        # implies the alignment pass even when the caller did not ask for word
        # timestamps. The *reported* precision still follows the request
        # (``_canonical`` downgrades it), so this costs time, not honesty.
        align_for_diarization = diarize and self._alignment_available_for(str(detected))
        if word_timestamps or align_for_diarization:
            on_stage(STAGE_ALIGNING)
            model, metadata = self._align_model_for(str(detected))
            aligned = self._whisperx.align(
                segments,
                model,
                metadata,
                audio,
                self._config.device,
                return_char_alignments=False,
            )
            segments = [dict(segment) for segment in aligned.get("segments") or []]
            alignment = "word" if _has_timing(segments) else "none"
            if cancel():
                raise BackendCancelled()

        if diarize:
            on_stage(STAGE_DIARIZING)
            speaker_turns = self._diarize(
                audio,
                min_speakers=min_speakers,
                max_speakers=max_speakers,
            )
            labelled = self._whisperx.assign_word_speakers(
                speaker_turns, {"segments": segments, "language": detected}
            )
            # ``assign_word_speakers`` labels words and picks one speaker per
            # segment; it does not split a segment that spans a speaker change.
            # An ASR segment covering two voices would still collapse to one
            # speaker, so the split happens here.
            labelled_segments = [dict(segment) for segment in labelled.get("segments") or []]
            segments = _split_segments_by_speaker(labelled_segments)
            if not any(segment.get("words") for segment in segments):
                # 没有词级时间戳（该语言没有对齐模型，或对齐失败）：
                # 用 diarization 的 turn 边界按时间比例切文本。
                segments = _split_segments_by_turns(segments, _diarization_turns(speaker_turns))

        text = " ".join(
            str(segment.get("text", "")).strip() for segment in segments if segment.get("text")
        )
        return PipelineOutput(
            text=text, language=str(detected), segments=tuple(segments), alignment=alignment
        )


def _is_cjk(char: str) -> bool:
    """CJK 与全角标点：中文相邻字符之间不该补空格。"""
    code = ord(char)
    return (
        0x3000 <= code <= 0x9FFF
        or 0xFF00 <= code <= 0xFFEF
        or 0x3040 <= code <= 0x30FF
    )


def _is_punctuation_only(text: str) -> bool:
    stripped = text.strip()
    return bool(stripped) and not any(char.isalnum() for char in stripped)


def _join_words(words: Sequence[Mapping[str, Any]]) -> str:
    """Reassemble a word run without destroying the spacing.

    WhisperX word entries do **not** reliably carry a leading space (the aligned
    path strips it), so ``"".join`` produced ``"Hello,thisisthefirstspeaker"`` in
    the first split (measured 2026-11-04). A space is inserted only where one
    belongs: not before punctuation, not next to CJK, not when a side already has
    whitespace.
    """
    text = ""
    for word in words:
        piece = str(word.get("word", ""))
        if not piece:
            continue
        if not text:
            text = piece
            continue
        if piece[0].isspace() or text[-1].isspace():
            text += piece
        elif _is_cjk(text[-1]) or _is_cjk(piece[0]):
            text += piece
        elif _is_punctuation_only(piece):
            text += piece
        else:
            text += " " + piece
    return text.strip()


def _diarization_turns(turns: Any) -> list[tuple[float, float, str]]:
    """把 pyannote 的 Annotation（或等价的 mapping）摊平成 ``(start, end, speaker)``。

    两种形状都见过：``{(start, end): speaker}`` 的 mapping，以及带 ``itertracks``
    的 Annotation 对象。认不出来就返回空列表——宁可退回"一个说话人"，也不要猜。
    """
    flat: list[tuple[float, float, str]] = []
    if isinstance(turns, (list, tuple)):
        for item in turns:
            if isinstance(item, (list, tuple)) and len(item) == 3:
                start, end, speaker = item
                if _is_number(start) and _is_number(end) and isinstance(speaker, str):
                    flat.append((float(start), float(end), speaker))
    elif isinstance(turns, Mapping):
        for key, speaker in turns.items():
            if not isinstance(speaker, str):
                continue
            if isinstance(key, tuple) and len(key) == 2:
                start, end = key
                if _is_number(start) and _is_number(end):
                    flat.append((float(start), float(end), speaker))
            elif hasattr(key, "start") and hasattr(key, "end"):
                if _is_number(key.start) and _is_number(key.end):
                    flat.append((float(key.start), float(key.end), speaker))
    elif hasattr(turns, "iterrows"):
        # whisperx 3.x 的 DiarizationPipeline 返回 pandas DataFrame
        # (speaker/start/end)，不是 pyannote Annotation。只认第一种形状时，
        # turn 列表永远是空的，双说话人会被静默降级成"一个说话人"（实测 2026-11-04）。
        try:
            for _index, row in turns.iterrows():
                start, end, speaker = row.get("start"), row.get("end"), row.get("speaker")
                if _is_number(start) and _is_number(end) and isinstance(speaker, str):
                    flat.append((float(start), float(end), speaker))
        except Exception:
            return []
    elif hasattr(turns, "itertracks"):
        try:
            for turn, _track, speaker in turns.itertracks(yield_label=True):
                if isinstance(speaker, str):
                    flat.append((float(turn.start), float(turn.end), speaker))
        except Exception:
            return []
    flat.sort()
    return flat


def _split_segments_by_turns(
    segments: list[dict[str, Any]], turns: list[tuple[float, float, str]]
) -> list[dict[str, Any]]:
    """按 diarization 的时间边界切开一个整段文本。

    Whisper 常把整段录音吐成一个 segment；没有词级时间戳时，能用的边界只有
    diarization 的 turn。切点在「按各 turn 时长占比算出的字符位置」附近，并吸附到
    最近的词边界上（拉丁文吸到空格，中日韩按字符切）。

    **不留丢字**：第一版按比例直接切，把 "and" 切成 "an" + "d"，再吸空格就把 d
    丢了（实测 2026-11-04）。现在切点单调递增、覆盖整串文本，只裁剪两端空白。

    这仍是近似：切点不保证正好落在真实换人处。所以只在没有词级时间戳时使用；
    有词的路径永远优先（见 ``_split_segments_by_speaker``）。
    """
    if not turns:
        return segments
    out: list[dict[str, Any]] = []
    for segment in segments:
        start, end, text = segment.get("start"), segment.get("end"), segment.get("text")
        if not (_is_number(start) and _is_number(end) and isinstance(text, str) and text.strip()):
            out.append(segment)
            continue
        overlaps: list[tuple[float, float, float, str]] = []
        for turn_start, turn_end, speaker in turns:
            low = max(float(start), turn_start)
            high = min(float(end), turn_end)
            if high > low:
                overlaps.append((high - low, low, high, speaker))
        if len({speaker for *_span, speaker in overlaps}) < 2:
            out.append(segment)
            continue
        total = sum(shared for shared, *_rest in overlaps) or 1.0
        cuts = [0]
        consumed = 0.0
        for shared, *_rest in overlaps[:-1]:
            consumed += shared
            target = round(len(text) * consumed / total)
            cuts.append(_snap_to_word_boundary(text, target, cuts[-1]))
        cuts.append(len(text))
        produced = 0
        for index, (_shared, low, high, speaker) in enumerate(overlaps):
            chunk = text[cuts[index] : cuts[index + 1]]
            if not chunk.strip():
                continue
            out.append(
                {
                    "text": chunk.strip(),
                    "speaker": speaker,
                    "start": float(low),
                    "end": float(high),
                }
            )
            produced += 1
        if produced == 0:
            out.append(segment)
    return out


def _snap_to_word_boundary(text: str, target: int, floor: int) -> int:
    """把切点挪到最近的词边界，保证严格大于 floor、小于文本长度。"""
    limit = len(text) - 1
    target = max(floor + 1, min(target, limit))
    for distance in range(0, 8):
        for candidate in (target - distance, target + distance):
            if floor < candidate < len(text) and text[candidate - 1].isspace():
                return candidate
    # 没有空格（中日韩）：按字符切
    return target


def _peel_leading_punctuation(text: str) -> tuple[str, str]:
    """把开头的标点与后面的正文分开。

    ``align`` 会把一个孤立句号判给"下一个"说话人，于是直接按词分组会得到以
    标点开头的段落（". And then…"）。句号属于上一句，先剥下来再归位。
    """
    index = 0
    while index < len(text) and not text[index].isalnum() and text[index] not in "\u4e00\u9fff":
        index += 1
    return text[:index], text[index:]


def _split_segments_by_speaker(segments: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Split ASR segments wherever the diarizer changed speaker.

    ``assign_word_speakers`` labels every word with a speaker but leaves the
    segment boundaries as the ASR produced them. Whisper routinely emits one
    segment for a whole file (short pauses are not always segment breaks), so a
    Job with two voices came back as a single segment carrying one speaker.
    Measured 2026-11-04: two different TTS voices, ``min=max=2`` -> one segment,
    ``SPEAKER_01``, 8.7 s of audio.

    Words are the only place the speaker boundaries exist, so the split is done
    on words. A segment without words, without speakers, or already uniform is
    returned untouched - this never invents a boundary that the diarizer did not
    report.
    """
    out: list[dict[str, Any]] = []
    for segment in segments:
        words = segment.get("words")
        if not isinstance(words, list) or not words:
            out.append(segment)
            continue
        speakers = [word.get("speaker") for word in words if isinstance(word, Mapping)]
        if len({s for s in speakers if isinstance(s, str)}) <= 1:
            out.append(segment)
            continue
        runs: list[list[Mapping[str, Any]]] = []
        for word in words:
            if not isinstance(word, Mapping):
                continue
            speaker = word.get("speaker")
            if not isinstance(speaker, str):
                speaker = None
            if runs and (runs[-1][0].get("speaker") or None) == speaker:
                runs[-1].append(word)
            else:
                runs.append([word])
        for run in runs:
            text = _join_words(run)
            if not text.strip():
                continue
            entry: dict[str, Any] = {"text": text, "speaker": run[0].get("speaker")}
            start = next((w.get("start") for w in run if _is_number(w.get("start"))), None)
            end = next(
                (w.get("end") for w in reversed(run) if _is_number(w.get("end"))), None
            )
            if start is not None:
                entry["start"] = float(start)
            if end is not None:
                entry["end"] = float(end)
            # 句首标点归上一段：实测（2026-11-04）出现过只有 "." 的一段、以及
            # ". And…" 这样以标点开头的段，因为对齐把句号判给了下一个说话人。
            leading, text = _peel_leading_punctuation(text)
            if leading and out:
                out[-1]["text"] = f"{out[-1]['text']}{leading.rstrip()}"
            if not text:
                if "end" in entry and out:
                    out[-1]["end"] = entry["end"]
                continue
            entry["text"] = text
            entry["words"] = list(run)
            out.append(entry)
    return out


def _canonical_words(raw_words: Any, *, diarize: bool) -> list[dict[str, Any]]:
    """Map raw WhisperX words onto the canonical v2 word shape.

    The raw aligned shape uses ``word`` for the token text and may also carry
    scores/metadata. The public v2 word requires ``text``, ``start`` and ``end``
    plus optional ``speaker``; unknown raw fields are dropped. A word without a
    usable text or both finite endpoints is skipped, never padded with 0.
    """
    if not isinstance(raw_words, (list, tuple)):
        return []
    out: list[dict[str, Any]] = []
    for raw in raw_words:
        if not isinstance(raw, Mapping):
            continue
        text = raw.get("word")
        if not isinstance(text, str):
            text = raw.get("text")
        if not isinstance(text, str) or not text:
            continue
        entry: dict[str, Any] = {"text": text}
        for field_name in ("start", "end"):
            value = raw.get(field_name)
            if value is None or not _is_number(value):
                continue
            number = float(value)
            if not math.isfinite(number):
                continue
            entry[field_name] = number
        if "start" not in entry or "end" not in entry:
            # A word without both endpoints is not word-level alignment; v2 only
            # publishes timed words. Do not fill a missing side with 0.
            continue
        if diarize:
            speaker = raw.get("speaker")
            if isinstance(speaker, str):
                entry["speaker"] = speaker
        out.append(entry)
    return out


def _has_word_timing(word: Mapping[str, Any]) -> bool:
    start = word.get("start")
    end = word.get("end")
    return (
        _is_number(start)
        and _is_number(end)
        and math.isfinite(float(start))
        and math.isfinite(float(end))
    )


def _has_timing(segments: Any) -> bool:
    """True when at least one segment carries a finite numeric ``start``/``end``."""
    if not isinstance(segments, (list, tuple)):
        return False
    for segment in segments:
        if not isinstance(segment, Mapping):
            continue
        start = segment.get("start")
        end = segment.get("end")
        if _is_number(start) and _is_number(end):
            return True
    return False


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _load_pinned_pipeline(config: WhisperXConfig) -> _PinnedWhisperXPipeline:
    """The production loader: import WhisperX, load the resident model set.

    This is the only place that imports WhisperX, and it is never reached by the
    local (no-GPU) tests - they inject their own loader. It is the code path the
    real 4070 run exercised (B10); see
    ``docs/evidence/program/b10-2026-09-14.md``.
    """
    verify_pinned_versions(pin=pin_for_config(config))
    dll_dir = prepare_torch_dll_path()
    if dll_dir is not None:
        logger.info("whisperx.torch_dll_path_added", extra={"dirname": os.path.basename(dll_dir)})
    try:
        import whisperx  # noqa: F401 - imported for the attribute seam below
    except ImportError as exc:
        raise BackendError(
            "model_load_failed",
            "whisperx is not installed in this worker environment",
            retryable=False,
        ) from exc

    cache_kwargs: dict[str, Any] = {}
    cache_key = _cache_keyword(whisperx.load_model, ("download_root", "model_dir"))
    if config.model_cache_dir and cache_key:
        cache_kwargs[cache_key] = config.model_cache_dir
    if config.local_files_only:
        cache_kwargs["local_files_only"] = True
    # `vad_method` and `beam_size` are configuration, so they must reach the real
    # call: WhisperX merges `asr_options` into its own defaults, so setting only
    # `beam_size` changes exactly that one option. A configuration value the
    # loader ignores would be reported by `redacted()` as if it were in effect.
    if _cache_keyword(whisperx.load_model, ("vad_method",)) is not None:
        cache_kwargs["vad_method"] = config.vad_method
    if _cache_keyword(whisperx.load_model, ("asr_options",)) is not None:
        cache_kwargs["asr_options"] = {"beam_size": config.beam_size}
    asr = whisperx.load_model(
        config.asr_model,
        config.device,
        compute_type=config.compute_type,
        **cache_kwargs,
    )

    align = None
    align_metadata = None
    preload_language = config.preload_language()
    if preload_language:
        align_kwargs: dict[str, Any] = {}
        align_cache_key = _cache_keyword(
            whisperx.load_align_model, ("model_dir", "download_root")
        )
        if config.model_cache_dir and align_cache_key:
            align_kwargs[align_cache_key] = config.model_cache_dir
        if config.local_files_only:
            align_kwargs["model_cache_only"] = True
        align, align_metadata = whisperx.load_align_model(
            language_code=preload_language,
            device=config.device,
            model_name=config.alignment_model_for(preload_language),
            **align_kwargs,
        )

    diarize = None
    if config.diarization_enabled:
        try:
            diarize = _load_diarization_pipeline(config)
        except Exception as exc:  # noqa: BLE001 - capability honesty, not startup failure
            logger.warning(
                "whisperx.diarization_unavailable",
                extra={"error_class": type(exc).__name__},
            )

    return _PinnedWhisperXPipeline(
        config,
        whisperx=whisperx,
        asr=asr,
        align=align,
        align_metadata=align_metadata,
        diarize=diarize,
        align_language=preload_language,
    )


def _load_diarization_pipeline(config: WhisperXConfig) -> Any:
    """Load pyannote, allowing an already-cached snapshot without a token.

    ``token=None`` is deliberate: Hugging Face caches the gated pyannote
    snapshot, and the production Worker runs with ``HF_HUB_OFFLINE=1`` plus
    ``local_files_only``. Requiring a token here would disable a capability
    whose weights are already present on disk.
    """
    try:
        from whisperx.diarize import DiarizationPipeline
    except ImportError:  # pragma: no cover - older WhisperX layout
        from whisperx import DiarizationPipeline  # type: ignore[attr-defined]

    parameters = inspect.signature(DiarizationPipeline).parameters
    kwargs: dict[str, Any] = {}
    if "model_name" in parameters:
        kwargs["model_name"] = config.diarization_model
    if "token" in parameters:
        kwargs["token"] = config.hf_token
    elif "use_auth_token" in parameters:  # pragma: no cover - old pyannote shape
        kwargs["use_auth_token"] = config.hf_token
    if "device" in parameters:
        kwargs["device"] = config.device
    if "cache_dir" in parameters and config.model_cache_dir:
        kwargs["cache_dir"] = config.model_cache_dir
    return DiarizationPipeline(**kwargs)


# --------------------------------------------------------------------------- #
# The backend
# --------------------------------------------------------------------------- #


class WhisperXBackend:
    """The provider-neutral backend the harness drives on the GPU Worker.

    The model set is loaded **once** (:meth:`load`) and reused for every Job;
    ``load`` is idempotent, so a restart reloads from the configured cache while
    a running process never reloads. ``terminate`` is best-effort only - the
    protocol does not promise CUDA interruption (protocol-v1 section 10).
    """

    name = WHISPERX_BACKEND_NAME

    def __init__(
        self,
        config: WhisperXConfig | None = None,
        *,
        loader: Callable[[WhisperXConfig], WhisperXPipeline] | None = None,
        gpu_probe: Callable[[], Mapping[str, int | None]] | None = None,
        version_probe: Callable[[], Mapping[str, str | None]] | None = None,
        media_writer: Callable[[bytes, WhisperXConfig], str] | None = None,
    ) -> None:
        self._config = config or WhisperXConfig()
        self._loader = loader or _load_pinned_pipeline
        #: The version check runs inside the default loader; an injected loader
        #: may still supply a probe so the pin gate is testable on its own.
        self._version_probe = version_probe
        self._gpu_probe = gpu_probe or _gpu_observation_or_unknown
        self._media_writer = media_writer or _write_media_to_task_cache
        self._pipeline: WhisperXPipeline | None = None
        self._load_error: BackendError | None = None
        self._closed = False
        self._stage = STAGE_UNLOADED
        #: Observation counters (asserted by tests; safe to log).
        self.load_calls = 0
        self.transcribe_calls = 0

    # -- observation -------------------------------------------------------- #

    @property
    def stage(self) -> str:
        """The current local pipeline stage (never a wire field; see module doc)."""
        return self._stage

    @property
    def resolved_model(self) -> str:
        """The concrete WhisperX checkpoint this Worker serves (local, not wire)."""
        return self._config.asr_model

    def observation(self) -> Mapping[str, Any]:
        """Stage + GPU observation for the harness heartbeat.

        The ``gpu`` sub-mapping is exactly protocol-v1 section 3.1's
        ``gpu.vram_free_bytes``/``gpu.vram_total_bytes`` shape, so the harness can
        forward it unchanged; unknown stays ``None``.
        """
        return {"stage": self._stage, "gpu": dict(self._gpu_probe()), "resolved_model": self.resolved_model}

    # -- capabilities ------------------------------------------------------- #

    @property
    def capabilities(self) -> BackendCapabilities:
        """What the backend can really do *right now*.

        Before a successful :meth:`load` this claims nothing beyond the model
        names it intends to serve. A capability is advertised only after the
        corresponding model set actually loaded: claiming word alignment or
        diarization from configuration alone is exactly the lie protocol-v1
        section 11 has no way to correct.
        """
        pipeline = self._pipeline
        return BackendCapabilities(
            word_timestamps=bool(pipeline is not None and pipeline.word_alignment),
            diarization=bool(pipeline is not None and pipeline.diarization),
            models=self._config.advertised_models,
        )

    @property
    def requires_source(self) -> bool:
        """WhisperX needs the media bytes; the Worker fetches them per attempt."""
        return True

    @property
    def config(self) -> WhisperXConfig:
        return self._config

    @property
    def loaded(self) -> bool:
        return self._pipeline is not None

    # -- lifecycle ---------------------------------------------------------- #

    def load(self) -> None:
        """Load the resident model set once; idempotent after success.

        Raises a classified :class:`BackendError`: a broken pin/dependency/weight
        set is a **permanent** ``model_load_failed``; an out-of-memory failure is
        a **transient** ``gpu_oom``. A failed load is *not* cached as success, so
        a retry after the operator frees VRAM tries again.
        """
        if self._pipeline is not None:
            return
        self._stage = STAGE_LOADING
        self.load_calls += 1
        if self._version_probe is not None:
            try:
                verify_pinned_versions(self._version_probe(), pin=pin_for_config(self._config))
            except BackendError as exc:
                self._stage = STAGE_ERROR
                self._load_error = exc
                raise
        try:
            self._pipeline = self._loader(self._config)
        except BackendError as exc:
            self._stage = STAGE_ERROR
            self._load_error = exc
            raise
        except BaseException as exc:  # noqa: BLE001 - every loader failure is classified
            classified = classify_exception(exc)
            self._stage = STAGE_ERROR
            self._load_error = classified
            raise classified from exc
        self._load_error = None
        self._closed = False
        self._stage = STAGE_READY
        logger.info("whisperx.loaded", extra=self._config.redacted())

    def close(self) -> None:
        """Release the pipeline (best effort) so a later ``load`` reloads it."""
        pipeline, self._pipeline = self._pipeline, None
        self._closed = True
        self._stage = STAGE_UNLOADED
        if pipeline is not None:
            try:
                pipeline.close()
            except Exception as exc:  # pragma: no cover - best effort by contract
                logger.warning("whisperx.close_failed", extra={"error_type": type(exc).__name__})

    def terminate(self) -> None:
        """Best-effort local termination hook; no CUDA-interruption claim.

        A stall is transient: this frees cached allocator blocks so a redelivery
        has a chance, and deliberately keeps the resident model set loaded so the
        retry does not pay (or fail) a reload.
        """
        pipeline = self._pipeline
        if pipeline is None:
            return
        abort = getattr(pipeline, "abort", None)
        if not callable(abort):  # pragma: no cover - protocol-complete pipelines have it
            return
        try:
            abort()
        except Exception as exc:  # pragma: no cover - best effort by contract
            logger.warning("whisperx.terminate_failed", extra={"error_type": type(exc).__name__})

    # -- execution ---------------------------------------------------------- #

    def transcribe(
        self,
        request: BackendRequest,
        *,
        cancel: Callable[[], bool],
        progress: Callable[[float], None],
    ) -> Mapping[str, Any]:
        if self._pipeline is None:
            self.load()
        pipeline = self._pipeline
        assert pipeline is not None  # load() either sets it or raises
        self.transcribe_calls += 1
        self._refuse_unsupported(request)
        if request.media is None:
            # The harness deliberately does not fail the Job when a media fetch
            # blips; reaching the backend with no bytes is therefore a
            # *transient* source problem, not a permanent one.
            raise BackendError(
                "upstream_unavailable", "no media bytes were supplied for this attempt", retryable=True
            )

        try:
            audio_path = self._media_writer(bytes(request.media), self._config)
        except BaseException as exc:  # noqa: BLE001 - the scratch write is classified too
            self._stage = STAGE_ERROR
            raise classify_exception(exc) from exc
        try:
            # B10-R1-01: the Job's own bounds win; the Worker's configuration is
            # the fallback for a bound the Job did not name (and for an old
            # Server that sends no ``options`` at all). The resolution lives here,
            # next to ``self._config``, so the pipeline seam receives the numbers
            # that will really be used.
            effective_min, effective_max = resolve_speaker_bounds(
                request_min=request.min_speakers,
                request_max=request.max_speakers,
                fallback_min=self._config.min_speakers,
                fallback_max=self._config.max_speakers,
            )
            output = pipeline.run(
                audio_path,
                language=request.language,
                diarize=bool(request.diarize or "diarization" in request.required_capabilities),
                word_timestamps=bool(
                    request.word_timestamps or "word_timestamps" in request.required_capabilities
                ),
                min_speakers=effective_min,
                max_speakers=effective_max,
                on_stage=self._note_stage,
                on_progress=progress,
                cancel=cancel,
            )
        except BackendError:
            self._stage = STAGE_ERROR
            raise
        except BaseException as exc:  # noqa: BLE001 - classified, never re-raised raw
            self._stage = STAGE_ERROR
            raise classify_exception(exc) from exc
        finally:
            _remove_quietly(audio_path)
        self._stage = STAGE_READY
        return self._canonical(output, request)

    def _note_stage(self, stage: str) -> None:
        if stage in WHISPERX_STAGES:
            self._stage = stage
            logger.debug("whisperx.stage", extra={"stage": stage})

    def _refuse_unsupported(self, request: BackendRequest) -> None:
        """Refuse anything this loaded model set cannot honour, loudly.

        Nothing here degrades an option: a request that needs word alignment or
        diarization this Worker did not load, names an unknown model, or asks for
        a capability outside protocol-v1 section 11's vocabulary is a permanent
        failure the Server settles durably - never a silently thinner result.
        """
        capabilities = self.capabilities
        required = set(request.required_capabilities)
        unknown = sorted(required - SUPPORTED_REQUEST_CAPABILITIES)
        if unknown:
            raise BackendError(
                "capability_unsupported",
                f"request requires an unknown capability ({', '.join(unknown)})",
                retryable=False,
            )
        if (request.diarize or "diarization" in required) and not capabilities.diarization:
            raise BackendError(
                "capability_unsupported",
                "diarization was requested but no diarization pipeline is loaded",
                retryable=False,
            )
        wants_words = bool(request.word_timestamps or "word_timestamps" in required)
        if wants_words and not capabilities.word_timestamps:
            raise BackendError(
                "capability_unsupported",
                "word alignment was requested but no alignment model is loaded",
                retryable=False,
            )
        model = request.model
        if isinstance(model, str) and model and model not in self._config.alias_map:
            raise BackendError(
                "unsupported_option",
                "the requested model is not served by this worker",
                retryable=False,
            )

    def _canonical(self, output: PipelineOutput, request: BackendRequest) -> Mapping[str, Any]:
        """Map a pipeline result onto the canonical v2 document.

        The honesty gates live here, so a partial or lying pipeline cannot put a
        false claim on the wire:

        * a non-string segment text is dropped (never coerced);
        * ``start``/``end`` are passed through only when they are finite numbers -
          ``None``/missing stays unknown, never ``0``;
        * word timing is copied only from real pipeline words; a request for word
          alignment without timed words fails rather than silently returning
          segment-only data;
        * ``alignment_precision`` reflects the timing actually emitted;
        * ``speaker`` is kept only when diarization was requested.
        """
        diarize = bool(request.diarize or "diarization" in request.required_capabilities)
        word_requested = bool(
            request.word_timestamps or "word_timestamps" in request.required_capabilities
        )
        segments: list[dict[str, Any]] = []
        for segment in output.segments:
            if not isinstance(segment, Mapping):
                continue
            text = segment.get("text")
            if not isinstance(text, str):
                continue
            entry: dict[str, Any] = {"text": text}
            for field_name in ("start", "end"):
                value = segment.get(field_name)
                if value is None:
                    continue
                if not _is_number(value):
                    raise BackendError(
                        "invalid_input",
                        f"pipeline produced a non-numeric segment {field_name}",
                        retryable=False,
                    )
                entry[field_name] = float(value)
            speaker = segment.get("speaker")
            entry["speaker"] = speaker if diarize and isinstance(speaker, str) else None
            words = _canonical_words(segment.get("words"), diarize=diarize)
            if words:
                entry["words"] = words
            segments.append(entry)

        has_word_timing = any(
            _has_word_timing(word) for segment in segments for word in segment.get("words", [])
        )
        if word_requested and not has_word_timing:
            raise BackendError(
                "invalid_input",
                "word alignment was requested but the pipeline produced no timed words",
                retryable=False,
            )
        alignment = (
            "word" if has_word_timing else ("segment" if _has_timing(segments) else "none")
        )

        document = {
            "text": output.text,
            "language": output.language or "und",
            "segments": segments,
            "alignment_precision": alignment,
            "backend": WHISPERX_BACKEND_NAME,
            # The canonical result carries the Job's model (the same rule the
            # synthetic backend and the legacy normalizer follow); the concrete
            # WhisperX checkpoint is pinned in configuration and recorded in
            # docs/program/whisperx-pin.md.
            "model": request.model or self._config.asr_model,
            "schema_version": c.SCHEMA_VERSION,
        }
        try:
            return c.validate_canonical_result(document)
        except ValueError as exc:
            raise BackendError(
                "invalid_input", "the pipeline produced a non-canonical document", retryable=False
            ) from exc


# --------------------------------------------------------------------------- #
# Media handling
# --------------------------------------------------------------------------- #


def _write_media_to_task_cache(media: bytes, config: WhisperXConfig) -> str:
    """Write the attempt's bytes into an isolated task-cache file.

    The Worker never accepts a caller-supplied local path (protocol-v1 section
    7): the media arrives as bytes and is written to a fresh file inside the
    configured task cache (or the platform temp directory). The file is mode
    0600 by construction and removed after the run.

    The configured directory is created when absent. Measured on the real 4070
    host (B10): ``STT_HUB_WHISPERX_TASK_CACHE_DIR`` named a directory that did not
    exist yet, ``NamedTemporaryFile`` raised ``FileNotFoundError``, and the
    classifier turned that into a **permanent** ``model_load_failed`` for an
    otherwise good Job. The J6 unit tests never caught it because they inject a
    media writer; the real deployment path is the one that has to create its own
    scratch space.
    """
    directory = config.task_cache_dir
    if directory:
        os.makedirs(directory, mode=0o700, exist_ok=True)
    handle = tempfile.NamedTemporaryFile(  # noqa: SIM115 - closed explicitly below
        mode="wb", prefix="stt-hub-attempt-", suffix=".media", dir=directory, delete=False
    )
    try:
        handle.write(media)
        handle.flush()
        os.fsync(handle.fileno())
    finally:
        handle.close()
    return handle.name


def _remove_quietly(path: str | None) -> None:
    if not path:
        return
    try:
        os.unlink(path)
    except OSError:  # pragma: no cover - already gone
        return


def new_whisperx_backend(config: WhisperXConfig | None = None) -> WhisperXBackend:
    """Convenience constructor used by the Worker entrypoint."""
    return WhisperXBackend(config)
