"""Frozen value types for the Nyralei upstream channel (WP4, PRD section 7).

This module holds *data only*: no HTTP client, no configuration, no logging and
no import of ``httpx``. Two reasons for the split:

* the dispatcher/reconciler (WP5) needs to reason about an observation - "the
  upstream is still working", "the upstream is gone", "we cannot tell" - without
  dragging a client, a base URL or a token into its imports;
* the classification rules below are the contract A09 rests on, and a value type
  is easier to test exhaustively than a method on a client that also performs
  I/O.

Everything here obeys one rule: **an unknown upstream state is never guessed**.
The pinned upstream vocabulary (``docs/evidence/m1/wp0.md``, capability row
"status") is ``queued`` / ``in_progress`` / ``completed`` / ``failed``. Anything
else - including a future state a newer upstream adds, an empty string, a
number, or a missing field - maps to :attr:`UpstreamPhase.UNKNOWN` with the raw
value preserved, because "I do not recognise this" and "this failed" lead to
opposite facade decisions ("keep reconciling" versus "mark the job failed and
stop polling"). Conflating them would turn an upstream rename into data loss.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping

__all__ = [
    "ACCEPTED_STATUS",
    "SUBMIT_PATH",
    "STATUS_PATH_TEMPLATE",
    "RESULT_PATH_TEMPLATE",
    "VERBOSE_JSON",
    "ASYNC_FORM_FIELD",
    "AUDIO_URL_FORM_FIELD",
    "FILE_FORM_FIELD",
    "RESULT_TOP_LEVEL_KEYS",
    "UpstreamPhase",
    "phase_for_status",
    "SubmitAccepted",
    "StatusObservation",
]


# --------------------------------------------------------------------------- #
# Pinned upstream wire constants
# --------------------------------------------------------------------------- #
#
# These are transcribed from the pinned contract that WP0 verified read-only
# (`docs/evidence/m1/wp0.md`, "Pinned Nyralei capability 结论") and mirrored by
# `tests/contracts/fixtures/*.json` and `tests/contracts/test_nyralei_contract.py`.
# They are constants rather than configuration: a capability change is a new pin
# with new dated evidence, never something this process discovers at runtime.

#: Submit endpoint (POST, multipart/form-data).
SUBMIT_PATH = "/v1/audio/transcriptions"

#: Status endpoint. ``status_url`` from the 202 body is used when present; this
#: template is the recorded shape and the fallback for a body that omits it.
STATUS_PATH_TEMPLATE = "/v1/audio/transcriptions/{request_id}/status"

#: Result endpoint. ``result_url`` from the 202 body is used when present.
RESULT_PATH_TEMPLATE = "/v1/audio/transcriptions/{request_id}/result"

#: Form field that selects the asynchronous submission mode. ``async`` is a
#: Python keyword, hence the constant instead of a literal at each call site.
ASYNC_FORM_FIELD = "async"

#: Multipart field carrying a plain **string** URL (the Garage presigned
#: passthrough channel, PRD section 4.2).
AUDIO_URL_FORM_FIELD = "audio_url"

#: Multipart field carrying an uploaded file.
FILE_FORM_FIELD = "file"

#: The exact body published by the 202 response of an async submit. Asserted by
#: `tests/contracts/test_nyralei_contract.py::test_async_accepted_response_is_202_with_exact_body`.
ACCEPTED_STATUS = "accepted"

#: The one result format the facade reads (PRD section 4.3).
VERBOSE_JSON = "verbose_json"

#: Top-level keys a ``verbose_json`` result must carry. ``segments`` is an
#: **object** holding the ``segments`` and ``word_segments`` arrays, not an
#: array: the WP0 evidence records that nesting explicitly, and a client that
#: assumed the OpenAI shape would silently read zero segments.
RESULT_TOP_LEVEL_KEYS = ("language", "text", "segments")


class UpstreamPhase(Enum):
    """What the facade can honestly say about one upstream request.

    The five members are exhaustive by construction; the facade state machine
    (``contracts.py``) is mapped from these by WP5, not by this module.
    """

    #: 202 accepted: the upstream took the request and gave it an id.
    ACCEPTED = "accepted"
    #: The upstream reports work in progress (pinned ``queued``/``in_progress``).
    PROCESSING = "processing"
    #: The upstream reports the transcription finished.
    COMPLETED = "completed"
    #: The upstream reports the request failed terminally.
    FAILED = "failed"
    #: The upstream answered, but with a state this pin does not define.
    #: Never collapsed into ``FAILED``: see the module docstring.
    UNKNOWN = "unknown"


#: Pinned upstream status token -> phase.
#:
#: ``queued`` and ``in_progress`` both mean "not finished" to the facade, which
#: is why they share :attr:`UpstreamPhase.PROCESSING`; the distinction is kept in
#: ``StatusObservation.raw`` for logs and evidence, not in the phase.
_PHASE_BY_STATUS: dict[str, UpstreamPhase] = {
    "queued": UpstreamPhase.PROCESSING,
    "in_progress": UpstreamPhase.PROCESSING,
    "completed": UpstreamPhase.COMPLETED,
    "failed": UpstreamPhase.FAILED,
}


def phase_for_status(raw: Any) -> UpstreamPhase:
    """Classify a raw upstream status token.

    Total by design: any value that is not one of the pinned tokens - a missing
    field, ``None``, a number, a list, ``"cancelled"``, ``"partial"`` - is
    :attr:`UpstreamPhase.UNKNOWN`. Nothing raises, because a status poll must not
    fail on an upstream vocabulary this pin has not seen; the caller keeps the
    raw value and decides.

    Matching is exact after ``str.strip()`` and **no** case folding: the tokens
    are machine identifiers, and accepting ``"COMPLETED"`` would mean accepting
    something the pin never promised.
    """
    if isinstance(raw, str):
        return _PHASE_BY_STATUS.get(raw.strip(), UpstreamPhase.UNKNOWN)
    return UpstreamPhase.UNKNOWN


@dataclass(frozen=True)
class SubmitAccepted:
    """A successful asynchronous submit (HTTP 202).

    ``status_url``/``result_url`` are the **relative** paths the upstream
    returned. They are stored exactly as received and re-resolved against the
    configured base URL at call time (``NyraleiClient``); no absolute URL, and
    therefore no upstream host, is ever derived from this object by a call that
    hands it back to the client.

    ``raw_status`` is the token from the body. It is always ``"accepted"`` for
    an object that exists at all - the client raises
    ``NyraleiProtocolError`` for any other value - but it is kept so a future pin
    with a second acceptance token does not need a new field.
    """

    request_id: str
    status: str
    status_url: str
    result_url: str
    raw_status: str

    def status_observation(self) -> "StatusObservation":
        """The phase implied by the acceptance itself (``ACCEPTED``)."""
        return StatusObservation(
            phase=UpstreamPhase.ACCEPTED, progress=None, raw=self.raw_status
        )


@dataclass(frozen=True)
class StatusObservation:
    """One answer to "what is the upstream doing with this request?".

    Only produced for a **200** status response: a 404 is reported by the client
    as ``None`` ("this pin does not know that request id") and never as an
    observation, because ``unknown request id``, ``TTL expired`` and ``the
    upstream restarted`` are indistinguishable in the pinned upstream and all
    three mean "ask again later", not "failed" (PRD section 7, A09).

    ``progress`` is whatever the upstream reported and is ``None`` when it
    reported nothing. A missing progress is never rendered as ``0.0``: an
    upstream that says nothing is not an upstream that says zero.
    """

    phase: UpstreamPhase
    progress: float | None
    raw: Any

    @property
    def is_terminal(self) -> bool:
        """True only for ``COMPLETED``/``FAILED``.

        ``UNKNOWN`` is deliberately **not** terminal: an unrecognised state is a
        reason to keep reconciling, not a reason to finish a job.
        """
        return self.phase in (UpstreamPhase.COMPLETED, UpstreamPhase.FAILED)

    @property
    def is_ambiguous(self) -> bool:
        """True when the phase tells the facade nothing actionable either way."""
        return self.phase is UpstreamPhase.UNKNOWN

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> "StatusObservation":
        """Build an observation from a decoded 200 status body.

        Tolerant on purpose: the only field that carries meaning is ``status``,
        and everything else is optional metadata. A body without a ``status``
        key produces an ``UNKNOWN`` observation rather than an error, so a
        structurally odd - but successful - answer degrades to "keep
        reconciling" instead of failing the job.

        ``progress`` accepts an ``int`` or a ``float`` but not a ``bool``
        (``True`` is not progress ``1.0``), and never a string: a numeric string
        is a different wire type and coercing it would be guessing.
        """
        raw = payload.get("status")
        progress = payload.get("progress")
        if isinstance(progress, bool) or not isinstance(progress, (int, float)):
            progress = None
        else:
            progress = float(progress)
        return cls(phase=phase_for_status(raw), progress=progress, raw=raw)
