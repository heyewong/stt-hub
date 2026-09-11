"""Provider-neutral contracts shared by the worker and transcription backends.

This module deliberately has no Torch/WhisperX imports.  It is safe to import on
the NAS and in unit tests that do not have CUDA installed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Protocol, Sequence


ProgressCallback = Callable[[float, str | None], None]


@dataclass(frozen=True)
class TranscriptionOptions:
    """Normalized options passed from a Job to a backend."""

    model: str = "whisperx-large-v3"
    language: str | None = "zh"
    diarize: bool = True
    min_speakers: int = 1
    max_speakers: int = 10
    metadata: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any] | None) -> "TranscriptionOptions":
        value = value or {}
        return cls(
            model=str(value.get("model", cls.model)),
            language=(None if value.get("language") is None else str(value.get("language", cls.language))),
            diarize=bool(value.get("diarize", cls.diarize)),
            min_speakers=int(value.get("min_speakers", cls.min_speakers)),
            max_speakers=int(value.get("max_speakers", cls.max_speakers)),
            metadata=dict(value.get("metadata") or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "language": self.language,
            "diarize": self.diarize,
            "min_speakers": self.min_speakers,
            "max_speakers": self.max_speakers,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class BackendCapabilities:
    """Features advertised during worker registration."""

    backend: str
    models: tuple[str, ...] = ()
    languages: tuple[str, ...] = ()
    diarization: bool = False
    alignment: bool = False
    device: str | None = None
    protocol_version: str = "1"
    features: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "backend": self.backend,
            "models": list(self.models),
            "languages": list(self.languages),
            "diarization": self.diarization,
            "alignment": self.alignment,
            "device": self.device,
            "protocol_version": self.protocol_version,
            "features": list(self.features),
        }


@dataclass(frozen=True)
class Word:
    text: str
    start: float | None = None
    end: float | None = None
    speaker: str | None = None

    def to_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {"text": self.text}
        if self.start is not None:
            value["start"] = self.start
        if self.end is not None:
            value["end"] = self.end
        if self.speaker is not None:
            value["speaker"] = self.speaker
        return value


@dataclass(frozen=True)
class Segment:
    text: str
    start: float | None = None
    end: float | None = None
    speaker: str | None = None
    words: tuple[Word, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {"text": self.text, "words": [word.to_dict() for word in self.words]}
        if self.start is not None:
            value["start"] = self.start
        if self.end is not None:
            value["end"] = self.end
        if self.speaker is not None:
            value["speaker"] = self.speaker
        return value


@dataclass(frozen=True)
class TranscriptionResult:
    """Canonical result returned by every backend."""

    text: str
    language: str | None
    duration_s: float | None
    processing_time_s: float | None
    segments: tuple[Segment, ...] = ()
    words: tuple[Word, ...] = ()
    speakers: tuple[str, ...] = ()
    backend: str = "unknown"
    model: str | None = None
    backend_version: str | None = None
    alignment_precision: str = "none"
    srt: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {
            "text": self.text,
            "language": self.language,
            "duration_s": self.duration_s,
            "processing_time_s": self.processing_time_s,
            "segments": [segment.to_dict() for segment in self.segments],
            "words": [word.to_dict() for word in self.words],
            "speakers": list(self.speakers),
            "backend": self.backend,
            "model": self.model,
            "backend_version": self.backend_version,
            "alignment_precision": self.alignment_precision,
            "metadata": dict(self.metadata),
        }
        if self.srt is not None:
            value["srt"] = self.srt
        return value


class BackendError(RuntimeError):
    """A structured backend failure suitable for a Job failure response."""

    def __init__(self, message: str, *, code: str = "backend_error", retryable: bool = False):
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class TranscriptionBackend(Protocol):
    """Minimal backend interface used by :class:`WorkerRuntime`."""

    @property
    def capabilities(self) -> BackendCapabilities: ...

    def transcribe(
        self,
        audio_path: str,
        options: TranscriptionOptions,
        progress: ProgressCallback | None = None,
    ) -> TranscriptionResult: ...


def result_from_mapping(value: Mapping[str, Any]) -> TranscriptionResult:
    """Decode a canonical result returned by a remote/fake backend."""

    def decode_word(item: Mapping[str, Any]) -> Word:
        return Word(
            text=str(item.get("text", item.get("word", ""))),
            start=_optional_float(item.get("start")),
            end=_optional_float(item.get("end")),
            speaker=_optional_str(item.get("speaker")),
        )

    segments: list[Segment] = []
    for item in value.get("segments", ()) or ():
        words = tuple(decode_word(word) for word in item.get("words", ()) or ())
        segments.append(
            Segment(
                text=str(item.get("text", "")),
                start=_optional_float(item.get("start")),
                end=_optional_float(item.get("end")),
                speaker=_optional_str(item.get("speaker")),
                words=words,
            )
        )
    return TranscriptionResult(
        text=str(value.get("text", "")),
        language=_optional_str(value.get("language")),
        duration_s=_optional_float(value.get("duration_s")),
        processing_time_s=_optional_float(value.get("processing_time_s", value.get("process_time_s"))),
        segments=tuple(segments),
        words=tuple(decode_word(word) for word in value.get("words", ()) or ()),
        speakers=tuple(str(item) for item in value.get("speakers", ()) or ()),
        backend=str(value.get("backend", "unknown")),
        model=_optional_str(value.get("model")),
        backend_version=_optional_str(value.get("backend_version")),
        alignment_precision=str(value.get("alignment_precision", "none")),
        srt=_optional_str(value.get("srt")),
        metadata=dict(value.get("metadata") or {}),
    )


def _optional_float(value: Any) -> float | None:
    return None if value is None else float(value)


def _optional_str(value: Any) -> str | None:
    return None if value is None else str(value)
