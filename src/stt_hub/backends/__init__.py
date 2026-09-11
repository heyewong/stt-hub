"""Transcription backends and the provider-neutral result model."""

from .protocol import (
    BackendCapabilities,
    BackendError,
    TranscriptionBackend,
    TranscriptionOptions,
    TranscriptionResult,
)

__all__ = [
    "BackendCapabilities",
    "BackendError",
    "TranscriptionBackend",
    "TranscriptionOptions",
    "TranscriptionResult",
]
