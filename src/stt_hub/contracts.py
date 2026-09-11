"""M1 facade contracts: public states, error envelope, canonical result.

This module is the single source of truth for the public `stt-hub` contract.
It is deliberately standard-library only and free of FastAPI/Pydantic imports so
that CLI tools, workers-free tests and offline fixtures can reuse it.

Architecture boundary (see `AGENTS.md` and `docs/m1/prd.md`):

* Nyralei API + Kafka is the execution plane. `stt-hub` is a thin northbound
  facade and never exposes or implements worker register/heartbeat/claim/lease/
  start/progress/complete/fail semantics.
* The external job state set is exactly :data:`FACADE_STATES`. There is no
  `assigned` state, no `worker_id`, no lease and no attempt/max_attempts
  semantics in the public contract.
* Retry bookkeeping stays internal. `dispatch_attempts` counts facade
  dispatches, not upstream Worker attempts, and is not part of this module.
"""

from __future__ import annotations

import json
import math
import uuid
from typing import Any

__all__ = [
    "FACADE_STATES",
    "TERMINAL_STATES",
    "LEGAL_TRANSITIONS",
    "SOURCE_TYPES",
    "ERROR_CODES",
    "SCHEMA_VERSION",
    "ALIGNMENT_PRECISIONS",
    "is_legal_transition",
    "validate_transition",
    "error_envelope",
    "new_job_id",
    "validate_canonical_result",
    "canonical_json",
]

# --------------------------------------------------------------------------- #
# Job states
# --------------------------------------------------------------------------- #

#: States observable by a public client. Anything else is an internal detail.
FACADE_STATES = frozenset(
    {"queued", "submitting", "processing", "completed", "failed", "cancelled"}
)

TERMINAL_STATES = frozenset({"completed", "failed", "cancelled"})

#: Legal state transitions. Terminal states map to an empty set: M1 never
#: resurrects a terminal job (a new attempt is a new job with a new
#: `Idempotency-Key`).
LEGAL_TRANSITIONS: dict[str, frozenset[str]] = {
    "queued": frozenset({"submitting", "cancelled"}),
    "submitting": frozenset({"queued", "processing", "failed", "cancelled"}),
    "processing": frozenset({"processing", "completed", "failed", "cancelled"}),
    "completed": frozenset(),
    "failed": frozenset(),
    "cancelled": frozenset(),
}


def is_legal_transition(src: str, dst: str) -> bool:
    """Return True when ``src -> dst`` is a legal facade transition.

    A no-op transition is legal only where :data:`LEGAL_TRANSITIONS` says so
    (only ``processing -> processing`` is a self-loop). Unknown states are
    never legal.
    """
    if src not in LEGAL_TRANSITIONS or dst not in FACADE_STATES:
        return False
    return dst in LEGAL_TRANSITIONS[src]


def validate_transition(src: str, dst: str) -> None:
    """Assert-style check: raise :class:`ValueError` for an illegal transition."""
    if not is_legal_transition(src, dst):
        raise ValueError(f"illegal state transition: {src!r} -> {dst!r}")


# --------------------------------------------------------------------------- #
# Sources
# --------------------------------------------------------------------------- #

SOURCE_TYPES = frozenset({"upload", "url", "garage"})

# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #

#: Public error codes. Retryability is a per-response flag, not a code property.
ERROR_CODES = frozenset(
    {
        "unauthorized",
        "forbidden",
        "not_found",
        "invalid_request",
        "unsupported_option",
        "payload_too_large",
        "idempotency_conflict",
        "invalid_state",
        "upstream_unavailable",
        "upstream_timeout",
        "upstream_failed",
        "source_unreachable",
        "storage_full",
        "internal_error",
    }
)


def error_envelope(
    code: str,
    message: str,
    request_id: str,
    retryable: bool = False,
) -> dict[str, Any]:
    """Build the single public error envelope.

    ``{"error": {"code", "message", "retryable", "request_id"}}``.

    ``message`` must be a safe summary: it never carries upstream URLs, tokens,
    audio paths or transcript text.
    """
    if code not in ERROR_CODES:
        raise ValueError(f"unknown error code: {code!r}")
    if not isinstance(message, str):
        raise ValueError("error message must be a string")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("request_id must be a non-empty string")
    return {
        "error": {
            "code": code,
            "message": message,
            "retryable": bool(retryable),
            "request_id": request_id,
        }
    }


# --------------------------------------------------------------------------- #
# Canonical result
# --------------------------------------------------------------------------- #

SCHEMA_VERSION = "1"

#: M1 alignment precisions. `char` belongs to M2 (`return_char_alignments`).
ALIGNMENT_PRECISIONS = frozenset({"none", "segment", "word"})

#: Top-level canonical result fields. Nyralei's nested
#: `segments.segments` / `segments.word_segments` envelope is adapted in WP6;
#: this module only validates the facade-owned canonical shape.
_REQUIRED_RESULT_FIELDS = (
    "text",
    "segments",
    "language",
    "backend",
    "model",
    "alignment_precision",
    "schema_version",
)

def _check_timing(segment: dict[str, Any], field: str) -> None:
    """Validate one segment timing value in place.

    A missing ``start``/``end`` key and an explicit ``null`` are both valid and
    mean "timing unknown". Unknown timing is never coerced to ``0``: faking a
    timestamp would be silently wrong for subtitle output. Callers keep the
    original value and decide what to persist; this helper only rejects.
    """
    if field not in segment:
        return
    value = segment[field]
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"segment.{field} must be a number or null")
    if not math.isfinite(value):
        raise ValueError(f"segment.{field} must be finite")


def validate_canonical_result(value: Any) -> dict[str, Any]:
    """Validate and normalize a facade canonical result document.

    Returns a new dict with every documented field present. Raises
    :class:`ValueError` for anything that is not the M1 canonical shape.
    The input mapping is never mutated.
    """
    if not isinstance(value, dict):
        raise ValueError("canonical result must be an object")

    for field in _REQUIRED_RESULT_FIELDS:
        if field not in value:
            raise ValueError(f"canonical result is missing required field: {field}")

    text = value["text"]
    if not isinstance(text, str):
        raise ValueError("result.text must be a string")

    if value["schema_version"] != SCHEMA_VERSION:
        raise ValueError(f"result.schema_version must be {SCHEMA_VERSION!r}")

    precision = value["alignment_precision"]
    if precision not in ALIGNMENT_PRECISIONS:
        raise ValueError(
            "result.alignment_precision must be one of "
            f"{sorted(ALIGNMENT_PRECISIONS)}, got {precision!r}"
        )

    for field in ("language", "backend", "model"):
        item = value[field]
        if not isinstance(item, str):
            raise ValueError(f"result.{field} must be a string")

    segments = value["segments"]
    if not isinstance(segments, list):
        raise ValueError("result.segments must be an array")

    normalized_segments: list[dict[str, Any]] = []
    for index, segment in enumerate(segments):
        if not isinstance(segment, dict):
            raise ValueError(f"segments[{index}] must be an object")
        if "text" not in segment:
            raise ValueError(f"segments[{index}].text is required")
        segment_text = segment["text"]
        if not isinstance(segment_text, str):
            raise ValueError(f"segments[{index}].text must be a string")
        _check_timing(segment, "start")
        _check_timing(segment, "end")

        speaker = segment.get("speaker")
        if speaker is not None and not isinstance(speaker, str):
            raise ValueError(f"segments[{index}].speaker must be a string or null")

        # Rebuild explicitly: missing timing stays missing (never 0), and no
        # unknown keys are propagated into the canonical document.
        normalized_segment: dict[str, Any] = {"text": segment_text}
        for field in ("start", "end"):
            if field in segment and segment[field] is not None:
                normalized_segment[field] = segment[field]
        normalized_segment["speaker"] = speaker
        normalized_segments.append(normalized_segment)

    return {
        "text": text,
        "language": value["language"],
        "segments": normalized_segments,
        "alignment_precision": precision,
        "backend": value["backend"],
        "model": value["model"],
        "schema_version": value["schema_version"],
    }


# --------------------------------------------------------------------------- #
# Identifiers and stable serialization
# --------------------------------------------------------------------------- #


def new_job_id() -> str:
    """Return a new canonical job id: ``tr_`` + 32 lowercase hex characters."""
    return "tr_" + uuid.uuid4().hex


def canonical_json(value: Any) -> str:
    """Serialize ``value`` deterministically for request fingerprints.

    Key order in the input never changes the output; any value change does.
    ``ensure_ascii=False`` keeps UTF-8 text stable instead of escaping it.
    """
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
