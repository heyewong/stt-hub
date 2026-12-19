"""MiniMax-style synchronous consumer compatibility profile (J10).

The profile is intentionally a small translation layer around the canonical
async execution plane.  It validates the consumer's multipart options and
maps a durable canonical v2 result document into the response shape PlugScribe
already parses.  It does not own a Job, queue, retry loop, or inference path.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Mapping

from stt_hub.server.errors import ApiError

__all__ = [
    "SPEECH_TO_TEXT_PATH",
    "SPEECH_ALLOWED_FIELDS",
    "SpeechCompatibilityError",
    "SpeechOptions",
    "normalise_speech_form",
    "speech_response_from_canonical",
    "unsupported_profile_error",
]


SPEECH_TO_TEXT_PATH = "/v1/speech_to_text"

# ``file`` is included because the form is inspected before the shared intake
# consumes it.  The remaining names are the complete P0 compatibility allowlist;
# unknown fields are rejected instead of being silently ignored.
SPEECH_ALLOWED_FIELDS = frozenset(
    {
        "file",
        "model",
        "language",
        "response_format",
        "timestamp_level",
        "stream",
        "diarize",
        "min_speakers",
        "max_speakers",
        "metadata",
    }
)


class SpeechCompatibilityError(Exception):
    """A stable, safe refusal for the MiniMax-style input contract."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


@dataclass(frozen=True)
class SpeechOptions:
    """The normalized P0 profile options that are translated to canonical intake."""

    response_format: str
    timestamp_level: str
    stream: bool
    # MiniMax's existing PlugScribe request does not send ``diarize``.  The
    # compatibility profile therefore enables anonymous diarization by default
    # so the first consumer receives the speaker labels it already handles;
    # clients that do not want labels may explicitly send ``diarize=false``.
    diarize: bool


_TRUE = frozenset({"true", "1", "on", "yes"})
_FALSE = frozenset({"false", "0", "off", "no"})


def _value(form: Mapping[str, Any], name: str) -> Any:
    value = form.get(name)
    if isinstance(value, str) and value == "":
        return None
    return value


def _bool(value: Any, *, field: str, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if not isinstance(value, str):
        raise SpeechCompatibilityError("invalid_request", f"{field} must be a boolean")
    token = value.strip().lower()
    if token in _TRUE:
        return True
    if token in _FALSE:
        return False
    raise SpeechCompatibilityError("invalid_request", f"{field} must be true or false")


def normalise_speech_form(form: Mapping[str, Any]) -> tuple[dict[str, Any], SpeechOptions]:
    """Validate P0 fields and return a form suitable for shared canonical intake.

    ``response_format`` and ``timestamp_level`` are deliberately narrowed to
    the one response the profile can honestly produce.  ``word``/``char`` and
    SRT requests are explicit 400 refusals, never silent downgrades.
    """

    unknown = set(form.keys()) - SPEECH_ALLOWED_FIELDS
    if unknown:
        raise SpeechCompatibilityError("invalid_request", "request contains unsupported fields")

    response_format = _value(form, "response_format") or "verbose_json"
    if not isinstance(response_format, str) or response_format != "verbose_json":
        raise SpeechCompatibilityError(
            "unsupported_option", "response_format supports verbose_json only"
        )

    timestamp_level = _value(form, "timestamp_level") or "sentence"
    if not isinstance(timestamp_level, str) or timestamp_level != "sentence":
        raise SpeechCompatibilityError(
            "unsupported_option", "timestamp_level supports sentence only"
        )

    stream = _bool(_value(form, "stream"), field="stream", default=False)
    if stream:
        raise SpeechCompatibilityError(
            "unsupported_option", "streaming responses are not supported"
        )

    diarize = _bool(_value(form, "diarize"), field="diarize", default=True)
    normalized = dict(form)
    normalized["response_format"] = response_format
    normalized["timestamp_level"] = timestamp_level
    normalized["stream"] = "false"
    normalized["diarize"] = "true" if diarize else "false"
    return normalized, SpeechOptions(response_format, timestamp_level, False, diarize)


def speech_response_from_canonical(document: Mapping[str, Any]) -> dict[str, Any]:
    """Map canonical result v2 to the P0 ``verbose_json`` response.

    Timing is copied only when it is a finite number.  Missing timing is
    represented explicitly as ``null`` and produces ``duration: null`` when no
    segment has a usable end; no zero timestamp or guessed duration is created.
    Speaker labels are opaque diarization labels, and ``n_speakers`` counts
    distinct non-null labels (or is ``null`` when none were returned). Word
    timing is passed through when the canonical segment actually carries it.
    """

    if not isinstance(document, Mapping):
        raise ValueError("canonical result must be an object")
    text = document.get("text")
    language = document.get("language")
    raw_segments = document.get("segments")
    if not isinstance(text, str) or not isinstance(language, str) or not isinstance(raw_segments, list):
        raise ValueError("canonical result is malformed")

    segments: list[dict[str, Any]] = []
    speakers: set[str] = set()
    ends: list[float] = []
    for index, raw in enumerate(raw_segments):
        if not isinstance(raw, Mapping) or not isinstance(raw.get("text"), str):
            raise ValueError("canonical segment is malformed")
        start = raw.get("start")
        end = raw.get("end")
        start_value = float(start) if isinstance(start, (int, float)) and not isinstance(start, bool) and math.isfinite(float(start)) else None
        end_value = float(end) if isinstance(end, (int, float)) and not isinstance(end, bool) and math.isfinite(float(end)) else None
        raw_speaker = raw.get("speaker")
        speaker = raw_speaker if isinstance(raw_speaker, str) and raw_speaker else None
        if speaker is not None:
            speakers.add(speaker)
        if end_value is not None and end_value >= 0:
            ends.append(end_value)
        segment: dict[str, Any] = {
            "id": index,
            "text": raw["text"],
            "start": start_value,
            "end": end_value,
            "speaker": speaker,
        }
        if "words" in raw:
            word_items: list[dict[str, Any]] = []
            raw_words = raw.get("words")
            if isinstance(raw_words, list):
                for word in raw_words:
                    if not isinstance(word, Mapping) or not isinstance(word.get("text"), str):
                        continue
                    word_entry: dict[str, Any] = {"text": word["text"]}
                    for field_name in ("start", "end"):
                        value = word.get(field_name)
                        if (
                            isinstance(value, (int, float))
                            and not isinstance(value, bool)
                            and math.isfinite(float(value))
                        ):
                            word_entry[field_name] = float(value)
                    word_speaker = word.get("speaker")
                    if isinstance(word_speaker, str) and word_speaker:
                        word_entry["speaker"] = word_speaker
                    word_items.append(word_entry)
            segment["words"] = word_items
        segments.append(segment)

    return {
        "text": text,
        "language": language,
        "duration": max(ends) if ends else None,
        "segments": segments,
        "n_speakers": len(speakers) if speakers else None,
    }


def unsupported_profile_error(exc: SpeechCompatibilityError) -> ApiError:
    """Convert a parser refusal into the shared public error type."""

    return ApiError(exc.code, exc.message)
