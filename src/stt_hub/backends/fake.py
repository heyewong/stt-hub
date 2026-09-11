"""Deterministic backend used by worker tests and local protocol smoke tests."""

from __future__ import annotations

import hashlib
import os
from collections.abc import Callable

from .protocol import (
    BackendCapabilities,
    ProgressCallback,
    Segment,
    TranscriptionBackend,
    TranscriptionOptions,
    TranscriptionResult,
    Word,
)


class FakeBackend:
    """A small, dependency-free backend.

    It never interprets the media bytes.  The basename is used to make output
    useful in tests while keeping the result deterministic and non-sensitive.
    """

    name = "fake"
    version = "1"

    def __init__(self, *, text: str | None = None, duration_s: float = 1.0, delay: float = 0.0):
        self._text = text
        self._duration_s = float(duration_s)
        self._delay = float(delay)
        self.calls: list[tuple[str, TranscriptionOptions]] = []

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend=self.name,
            models=("fake",),
            languages=(),
            diarization=False,
            alignment=False,
            device="cpu",
            features=("test",),
        )

    def transcribe(
        self,
        audio_path: str,
        options: TranscriptionOptions,
        progress: ProgressCallback | None = None,
    ) -> TranscriptionResult:
        self.calls.append((audio_path, options))
        if progress:
            progress(0.0, "started")
        if self._delay:
            import time

            time.sleep(self._delay)
        basename = os.path.basename(audio_path) or "audio"
        digest = hashlib.sha256(basename.encode("utf-8")).hexdigest()[:8]
        text = self._text if self._text is not None else f"fake transcript ({digest})"
        word = Word(text=text, start=0.0, end=self._duration_s)
        segment = Segment(text=text, start=0.0, end=self._duration_s, words=(word,))
        if progress:
            progress(1.0, "completed")
        return TranscriptionResult(
            text=text,
            language=options.language,
            duration_s=self._duration_s,
            processing_time_s=0.0,
            segments=(segment,),
            words=(word,),
            speakers=(),
            backend=self.name,
            model=options.model,
            backend_version=self.version,
            alignment_precision="word",
            metadata={"fake": True},
        )
