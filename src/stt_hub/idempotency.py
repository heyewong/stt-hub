"""Public ``Idempotency-Key`` validation and the canonical request fingerprint.

Scope (docs/m1/prd.md sections 4.2 and 5, docs/m1/execution-plan.md WP2/WP3,
A06):

* :func:`validate_idempotency_key` implements the frozen key rule: 1..200
  *printable ASCII* characters. Real client traces carry keys that were pasted
  into a shell, a JSON body or a header by hand, so the accepted alphabet is the
  conservative RFC 7230 ``VCHAR`` set (visible US-ASCII, ``0x21``..``0x7E``).
  Space, tab, newlines, other control characters, DEL and every non-ASCII code
  point are rejected. The rule is a pure function of the string: no trimming, no
  normalization, so two keys that differ only by a trailing space are two
  different keys and can never collide.
* :func:`request_fingerprint` is the canonical hash of the *business* fields of
  a create request. It is computed with :func:`stt_hub.contracts.canonical_json`
  (sorted keys, compact separators), so mapping key order and Python dict order
  cannot change the result, while any change to a business field must.

Privacy rules that this module exists to enforce:

* The fingerprint is derived data that goes **only** into
  ``jobs.request_fingerprint``. It is never logged, never returned to a client
  and never used as an idempotency key itself.
* The raw ``Idempotency-Key`` is equally private: this module returns the
  validated value to the caller and never stores it in a module-level cache,
  emits a log record or raises an exception carrying it.

Standard library only; no network, no FastAPI and no store import, so the same
functions are usable from the HTTP layer, from tests and (later) from a CLI.
"""

from __future__ import annotations

import hashlib
from typing import Any, Mapping

from stt_hub.contracts import canonical_json

__all__ = [
    "IDEMPOTENCY_KEY_MIN_CHARS",
    "IDEMPOTENCY_KEY_MAX_CHARS",
    "UPLOAD_SOURCE_TYPE",
    "validate_idempotency_key",
    "request_fingerprint",
    "upload_source_identity",
]

#: Frozen key length bounds (PRD section 5): 1..200 printable characters.
IDEMPOTENCY_KEY_MIN_CHARS = 1
IDEMPOTENCY_KEY_MAX_CHARS = 200

#: ``source_type`` value the upload adapter stores (``contracts.SOURCE_TYPES``).
UPLOAD_SOURCE_TYPE = "upload"

#: Printable characters accepted in a key: RFC 7230 ``VCHAR``. Space is *not*
#: included even though RFC 7230 lists it as a legitimate header value
#: character: an interior space survives HTTP framing but not every client's
#: shell/CLI handling, so accepting it would create silent key collisions
#: between "a b" and "a  b" for clients that collapse whitespace.
_ALLOWED_KEY_CHARS = frozenset(chr(code) for code in range(0x21, 0x7F))


def validate_idempotency_key(value: Any) -> str:
    """Validate ``value`` as an ``Idempotency-Key`` and return it unchanged.

    Raises :class:`ValueError` when the value is not a string, is empty, is
    longer than 200 characters, contains a character outside visible US-ASCII
    (control characters, DEL, space, any non-ASCII letter) or has surrounding
    whitespace - the last check is what stops a client from believing two
    different wire values are the same key.

    The error message never quotes the rejected value: a key is a credential-like
    identifier and must not end up in a log line through an exception string.
    """
    if not isinstance(value, str):
        raise ValueError("Idempotency-Key must be a string")
    length = len(value)
    if length < IDEMPOTENCY_KEY_MIN_CHARS:
        raise ValueError("Idempotency-Key must not be empty")
    if length > IDEMPOTENCY_KEY_MAX_CHARS:
        raise ValueError(
            f"Idempotency-Key must be at most {IDEMPOTENCY_KEY_MAX_CHARS} characters"
        )
    if value != value.strip() or any(char not in _ALLOWED_KEY_CHARS for char in value):
        raise ValueError("Idempotency-Key must be 1..200 printable ASCII characters")
    return value


def upload_source_identity(
    *, filename: Any, size_bytes: Any, sha256: Any
) -> dict[str, Any]:
    """Identity of an upload source for fingerprinting (PRD section 5).

    The uploaded bytes are represented by their digest, the original filename
    and the size - never by a storage path, which would make the fingerprint
    depend on where the facade happened to write the file.
    """
    return {"filename": filename, "size_bytes": size_bytes, "sha256": sha256}


def _fingerprint_payload(
    *,
    source_type: str,
    source_identity: Mapping[str, Any],
    model: str,
    language: str | None,
    diarize: bool,
    min_speakers: int | None,
    max_speakers: int | None,
    metadata: Mapping[str, Any],
) -> dict[str, Any]:
    """Canonical *business* view of a create request.

    Only documented, client-controllable business fields appear here. Internal
    bookkeeping (job id, timestamps, storage paths, outbox ids, retry counters)
    is deliberately absent: two retries of the same request differ in all of
    those and must still produce the same fingerprint.
    """
    return {
        "source_type": source_type,
        "source_identity": dict(source_identity),
        "model": model,
        "language": language,
        "diarize": bool(diarize),
        "min_speakers": min_speakers,
        "max_speakers": max_speakers,
        "metadata": dict(metadata),
    }


def request_fingerprint(
    *,
    source_type: str,
    source_identity: Mapping[str, Any],
    model: str,
    language: str | None,
    diarize: bool,
    min_speakers: int | None,
    max_speakers: int | None,
    metadata: Mapping[str, Any],
) -> str:
    """SHA-256 hex digest of the canonical business fields of a create request.

    Deterministic by construction: the payload is serialized with
    :func:`stt_hub.contracts.canonical_json`, which sorts keys and drops
    insignificant whitespace, so the same request written with a different key
    order or a different dict insertion order yields the same digest. Every
    business field participates, so changing any one of them - including
    ``metadata`` *content* - yields a different digest.

    The digest is a plain 64-character lowercase hex string, which is exactly
    what ``jobs.request_fingerprint`` stores. This function performs no I/O and
    holds no lock; callers must not log its result.
    """
    payload = _fingerprint_payload(
        source_type=source_type,
        source_identity=source_identity,
        model=model,
        language=language,
        diarize=diarize,
        min_speakers=min_speakers,
        max_speakers=max_speakers,
        metadata=metadata,
    )
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
