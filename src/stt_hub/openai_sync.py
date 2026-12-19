"""Synchronous rendering for the OpenAI-shaped transcription entry point.

This module is a response-shaping layer only.  It never accepts a Job, touches
the store or starts inference: the route hands it an already-committed canonical
result document, and it produces the response body the caller asked for.

The synchronous profile is opt-in.  Its default ``response_format=json`` returns
``{"text": ...}``; ``text`` returns plain text, ``srt`` renders persisted
segments, and ``verbose_json`` keeps only fields the canonical result can
honestly supply, including optional word timing carried by canonical v2.
Missing segment timing stays ``null`` in ``verbose_json`` and is a hard refusal
for ``srt`` - a zero timestamp would be fabricated.
"""

from __future__ import annotations

import math
from typing import Any, Mapping

from stt_hub import speech_compat

__all__ = [
    "OPENAI_SYNC_FORMATS",
    "render_response",
    "render_srt",
]


#: Response formats the synchronous profile can render from a canonical result.
OPENAI_SYNC_FORMATS = frozenset({"json", "text", "srt", "verbose_json"})


def _srt_timestamp(value: float) -> str:
    total_ms = int(round(max(0.0, float(value)) * 1000.0))
    hours, remainder = divmod(total_ms, 3_600_000)
    minutes, remainder = divmod(remainder, 60_000)
    seconds, milliseconds = divmod(remainder, 1_000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d},{milliseconds:03d}"


def _finite(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _normalised(document: Mapping[str, Any]) -> dict[str, Any]:
    """Reuse the MiniMax profile's canonical-to-response normalisation."""

    return speech_compat.speech_response_from_canonical(document)


def render_srt(document: Mapping[str, Any]) -> str:
    """Render persisted segments as SubRip.

    Every cue needs a finite start and end.  A segment without usable timing is
    refused rather than rendered with invented zeros; callers map the
    ``ValueError`` to a safe server-side error.
    """

    body = _normalised(document)
    blocks: list[str] = []
    for index, segment in enumerate(body["segments"], start=1):
        start = _finite(segment.get("start"))
        end = _finite(segment.get("end"))
        if start is None or end is None:
            raise ValueError("canonical result has no usable segment timing for srt")
        text = segment["text"].strip()
        blocks.append(
            f"{index}\n{_srt_timestamp(start)} --> {_srt_timestamp(end)}\n{text}"
        )
    return "\n\n".join(blocks) + ("\n" if blocks else "")


def render_response(
    document: Mapping[str, Any], response_format: str
) -> tuple[str, Any]:
    """Return ``(media_type, payload)`` for one canonical result.

    ``payload`` is a string for ``text``/``srt`` and a JSON object otherwise.
    No field is invented: probabilities, token counts and seek offsets that the
    canonical result does not carry are simply absent from ``verbose_json``.
    """

    body = _normalised(document)

    if response_format == "json":
        return "application/json", {"text": body["text"]}
    if response_format == "text":
        return "text/plain; charset=utf-8", body["text"]
    if response_format == "srt":
        return "application/x-subrip; charset=utf-8", render_srt(document)
    if response_format == "verbose_json":
        segments: list[dict[str, Any]] = []
        for segment in body["segments"]:
            rendered: dict[str, Any] = {
                "id": segment["id"],
                "start": segment["start"],
                "end": segment["end"],
                "text": segment["text"],
            }
            if segment["speaker"] is not None:
                rendered["speaker"] = segment["speaker"]
            if "words" in segment:
                rendered["words"] = segment["words"]
            segments.append(rendered)
        return "application/json", {
            "task": "transcribe",
            "language": body["language"],
            "duration": body["duration"],
            "text": body["text"],
            "segments": segments,
        }
    raise ValueError(f"unsupported response format: {response_format}")
