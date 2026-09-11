"""Optional WhisperX backend for the Windows RTX worker.

All heavyweight imports are lazy so the Control Plane, fake backend, and unit
tests remain usable without CUDA.  Configuration comes from the environment;
this module intentionally does not set proxies, tokens, or machine paths.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from typing import Any

from .protocol import (
    BackendCapabilities,
    BackendError,
    ProgressCallback,
    Segment,
    TranscriptionOptions,
    TranscriptionResult,
    Word,
)
from .srt import chunks_to_srt, make_srt_chunks


class WhisperXBackend:
    """Warm, single-process WhisperX pipeline.

    The Worker runtime owns concurrency (MVP is one job at a time).  The backend
    owns model lifetime and caches one alignment model per language.
    """

    name = "whisperx"
    version = "1"

    def __init__(
        self,
        *,
        model_name: str | None = None,
        device: str | None = None,
        compute_type: str | None = None,
        diarization_model: str | None = None,
    ) -> None:
        self.model_name = model_name or os.getenv("STT_HUB_WHISPERX_MODEL", "large-v3")
        self.device = device or os.getenv("STT_HUB_WHISPERX_DEVICE", "cuda")
        self.compute_type = compute_type or os.getenv("STT_HUB_WHISPERX_COMPUTE_TYPE", "float16")
        self.diarization_model = diarization_model or os.getenv(
            "STT_HUB_WHISPERX_DIARIZATION_MODEL", "pyannote/speaker-diarization-community-1"
        )
        self._whisper_model: Any | None = None
        self._diarizer: Any | None = None
        self._align_models: dict[str, tuple[Any, Any]] = {}
        self._load_lock = threading.RLock()

    @property
    def capabilities(self) -> BackendCapabilities:
        configured_languages = os.getenv("STT_HUB_WHISPERX_LANGUAGES", "")
        languages = tuple(item.strip() for item in configured_languages.split(",") if item.strip())
        return BackendCapabilities(
            backend=self.name,
            models=(f"whisperx-{self.model_name}", self.model_name),
            languages=languages,
            diarization=True,
            alignment=True,
            device=self.device,
            features=("word_timestamps", "speaker_labels", "srt"),
        )

    def _load_whisper_model(self) -> Any:
        if self._whisper_model is None:
            try:
                import whisperx  # type: ignore[import-not-found]
            except ImportError as exc:
                raise BackendError(
                    "WhisperX is not installed; install the Windows worker dependencies",
                    code="backend_unavailable",
                    retryable=False,
                ) from exc
            with self._load_lock:
                if self._whisper_model is None:
                    self._whisper_model = whisperx.load_model(
                        self.model_name,
                        device=self.device,
                        compute_type=self.compute_type,
                        vad_method="silero",
                    )
        return self._whisper_model

    def _load_alignment_model(self, language: str) -> tuple[Any, Any]:
        with self._load_lock:
            if language not in self._align_models:
                try:
                    import whisperx  # type: ignore[import-not-found]
                except ImportError as exc:
                    raise BackendError("WhisperX is not installed", code="backend_unavailable") from exc
                try:
                    self._align_models[language] = whisperx.load_align_model(
                        language_code=language,
                        device=self.device,
                    )
                except Exception as exc:  # library-specific errors vary by language/model
                    raise BackendError(
                        f"No WhisperX alignment model is available for language {language!r}",
                        code="alignment_unavailable",
                        retryable=False,
                    ) from exc
            return self._align_models[language]

    def _load_diarizer(self) -> Any:
        if self._diarizer is None:
            try:
                import torch  # type: ignore[import-not-found]
                from pyannote.audio import Pipeline  # type: ignore[import-not-found]
            except ImportError as exc:
                raise BackendError(
                    "pyannote and torch are required for diarization",
                    code="backend_unavailable",
                    retryable=False,
                ) from exc
            with self._load_lock:
                if self._diarizer is None:
                    try:
                        diarizer = Pipeline.from_pretrained(self.diarization_model)
                        diarizer.to(torch.device(self.device))
                        self._diarizer = diarizer
                    except Exception as exc:
                        raise BackendError(
                            "Unable to load the WhisperX diarization model",
                            code="diarization_unavailable",
                            retryable=False,
                        ) from exc
        return self._diarizer

    def transcribe(
        self,
        audio_path: str,
        options: TranscriptionOptions,
        progress: ProgressCallback | None = None,
    ) -> TranscriptionResult:
        if not os.path.isfile(audio_path):
            raise BackendError(f"Audio file does not exist: {audio_path}", code="input_not_found", retryable=False)
        language = options.language or "zh"
        started = time.monotonic()

        def report(value: float, stage: str) -> None:
            if progress:
                progress(max(0.0, min(1.0, value)), stage)

        try:
            import torch  # type: ignore[import-not-found]
            import whisperx  # type: ignore[import-not-found]
        except ImportError as exc:
            raise BackendError(
                "WhisperX and torch are required for the WhisperX backend",
                code="backend_unavailable",
                retryable=False,
            ) from exc

        report(0.02, "loading_audio")
        audio = whisperx.load_audio(audio_path)
        duration_s = len(audio) / 16000.0
        report(0.10, "transcribing")
        raw = self._load_whisper_model().transcribe(audio, language=language)

        report(0.42, "aligning")
        align_model, align_meta = self._load_alignment_model(language)
        aligned = whisperx.align(raw["segments"], align_model, align_meta, audio, device=self.device)

        if options.diarize:
            report(0.60, "diarizing")
            audio_tensor = torch.from_numpy(audio).float().unsqueeze(0)
            try:
                diarized = self._load_diarizer()(
                    {"waveform": audio_tensor, "sample_rate": 16000},
                    min_speakers=options.min_speakers,
                    max_speakers=options.max_speakers,
                )
                annotation = diarized.speaker_diarization
                rows = [
                    {"start": float(segment.start), "end": float(segment.end), "speaker": str(label)}
                    for segment, _, label in annotation.itertracks(yield_label=True)
                ]
                import pandas as pd  # type: ignore[import-not-found]

                aligned = whisperx.assign_word_speakers(pd.DataFrame(rows), aligned, fill_nearest=True)
            except BackendError:
                raise
            except Exception as exc:
                raise BackendError(
                    "WhisperX diarization failed",
                    code="diarization_failed",
                    retryable=True,
                ) from exc
        report(0.86, "formatting")
        canonical_segments, words, speakers = _canonical_segments(aligned.get("segments", ()))
        chunks = make_srt_chunks(aligned.get("segments", ()))
        text = " ".join(segment.text for segment in canonical_segments).strip()
        result = TranscriptionResult(
            text=text,
            language=language,
            duration_s=round(duration_s, 3),
            processing_time_s=round(time.monotonic() - started, 3),
            segments=tuple(canonical_segments),
            words=tuple(words),
            speakers=tuple(speakers),
            backend=self.name,
            model=self.model_name,
            backend_version=self.version,
            alignment_precision="word",
            srt=chunks_to_srt(chunks),
        )
        report(1.0, "completed")
        return result


def _canonical_segments(raw_segments: Any) -> tuple[list[Segment], list[Word], list[str]]:
    segments: list[Segment] = []
    all_words: list[Word] = []
    speakers: set[str] = set()
    for raw in raw_segments or ():
        segment_words: list[Word] = []
        for raw_word in raw.get("words", ()) or ():
            word = Word(
                text=str(raw_word.get("word", "")).strip(),
                start=_float_or_none(raw_word.get("start")),
                end=_float_or_none(raw_word.get("end")),
                speaker=_string_or_none(raw_word.get("speaker")),
            )
            if word.text:
                segment_words.append(word)
                all_words.append(word)
                if word.speaker:
                    speakers.add(word.speaker)
        speaker = _string_or_none(raw.get("speaker"))
        if speaker:
            speakers.add(speaker)
        text = str(raw.get("text", "")).strip()
        if not text:
            text = "".join(word.text for word in segment_words).strip()
        segments.append(
            Segment(
                text=text,
                start=_float_or_none(raw.get("start")),
                end=_float_or_none(raw.get("end")),
                speaker=speaker,
                words=tuple(segment_words),
            )
        )
    return segments, all_words, sorted(speakers)


def _float_or_none(value: Any) -> float | None:
    return None if value is None else float(value)


def _string_or_none(value: Any) -> str | None:
    return None if value is None else str(value)
