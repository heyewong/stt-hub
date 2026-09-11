"""Wire and domain contracts shared by the control plane and workers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

JOB_STATES = frozenset({"queued", "assigned", "processing", "completed", "failed", "cancelled"})
TERMINAL_STATES = frozenset({"completed", "failed", "cancelled"})
SOURCE_TYPES = frozenset({"upload", "url"})


@dataclass(frozen=True)
class Job:
    id: str
    status: str
    progress: float
    source_type: str
    model: str
    language: str | None
    diarize: bool
    min_speakers: int | None
    max_speakers: int | None
    attempt: int
    max_attempts: int
    worker_id: str | None
    error: dict[str, Any] | None
    metadata: dict[str, Any]
    created_at: str
    updated_at: str
    started_at: str | None = None
    completed_at: str | None = None


def normalize_result(value: Any) -> dict[str, Any]:
    """Validate the provider-neutral result without imposing backend details."""
    if not isinstance(value, dict):
        raise ValueError("result must be an object")
    text = value.get("text", "")
    if not isinstance(text, str):
        raise ValueError("result.text must be a string")
    segments = value.get("segments", [])
    if not isinstance(segments, list):
        raise ValueError("result.segments must be an array")
    for segment in segments:
        if not isinstance(segment, dict) or not isinstance(segment.get("text", ""), str):
            raise ValueError("each segment must be an object with string text")
        if "start" in segment and segment["start"] is not None and not isinstance(segment["start"], (int, float)):
            raise ValueError("segment.start must be numeric or null")
        if "end" in segment and segment["end"] is not None and not isinstance(segment["end"], (int, float)):
            raise ValueError("segment.end must be numeric or null")
    result = dict(value)
    result["text"] = text
    result["segments"] = segments
    result.setdefault("alignment_precision", "none")
    return result
