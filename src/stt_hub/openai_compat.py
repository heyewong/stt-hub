"""OpenAI-compatible option semantics for ``POST /v1/audio/transcriptions``
(WP6, PRD section 4.4).

The OpenAI wire surface is a *translation layer*, not a second job pipeline:
a request that passes these checks is handed to exactly the same intake as
``POST /v1/transcriptions``, so idempotency, owner scope, payload limits and the
canonical Job document cannot drift between the two entry points.

What this module owns:

* the **accepted field set** - ``file``, ``model``, ``language``, ``diarize``,
  ``response_format``, ``timestamp_granularities[]``;
* **``response_format``** - ``json`` (default) | ``verbose_json`` | ``text`` |
  ``srt``; anything else is ``400 invalid_request``;
* **``timestamp_granularities[]``** - ``segment`` | ``word`` only. ``char`` -
  and any other value - is ``400 unsupported_option`` (PRD section 4.4 is
  explicit): character alignment belongs to M2's ``return_char_alignments``
  fork and must say so rather than silently degrade. A ``word`` request later
  becomes a required ``word_timestamps`` capability; canonical result v2
  exposes the real word timing it asked for;
* the **artifact preference** the request implies, which is recorded on the job
  so the artifacts a client asked for are visible in the Job document and in
  storage;
* the **``STT_OPENAI_SYNC_ENABLED`` refusal**. The normal async route returns a
  canonical Job; the server's opt-in ``STT_OPENAI_SYNC_MODE=sync`` profile is
  rendered separately by ``openai_sync``. A deployment that sets the legacy
  switch to ``true`` gets a ``400 unsupported_option`` for every OpenAI-shaped
  request rather than a silent fallback to async - a client that asked for a
  synchronous response and received a queued Job would be a wire contract
  violation.

Nothing here reads a file, opens a socket or touches the store: the module is
pure validation plus a small description of what the caller must persist.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from stt_hub.contracts import ERROR_CODES

__all__ = [
    "DEFAULT_RESPONSE_FORMAT",
    "RESPONSE_FORMATS",
    "TIMESTAMP_GRANULARITIES",
    "CHAR_GRANULARITY",
    "OPENAI_METADATA_KEY",
    "OPENAI_SYNC_UNSUPPORTED_MESSAGE",
    "CHAR_UNSUPPORTED_MESSAGE",
    "OpenAICompatibilityError",
    "OpenAIOptions",
    "parse_openai_options",
    "job_metadata",
    "artifact_preference",
    "is_default",
]

#: ``response_format`` values M1 accepts. ``job`` is deliberately **not** one of
#: them: it appears in PRD section 4.4 as an alternative way to ask for the async
#: canonical Job, which is what every accepted request already returns, so
#: accepting it as a wire value would promise an OpenAI-compatible shape the
#: facade does not produce.
RESPONSE_FORMATS = frozenset({"json", "verbose_json", "text", "srt"})

DEFAULT_RESPONSE_FORMAT = "json"

#: Timestamp granularities M1 supports.
TIMESTAMP_GRANULARITIES = frozenset({"segment", "word"})

#: The one granularity PRD section 4.4 calls out by name. It is *recognised* (so
#: the refusal can be specific) and *refused* (M2 work).
CHAR_GRANULARITY = "char"

#: Message used for the ``char`` refusal and for the sync-switch refusal. A
#: fixed string: it names the capability and the milestone, never a request value.
OPENAI_SYNC_UNSUPPORTED_MESSAGE = (
    "synchronous OpenAI wire compatibility is not implemented in M1; "
    "STT_OPENAI_SYNC_ENABLED must be false and requests are answered with an "
    "asynchronous canonical Job (202)"
)

CHAR_UNSUPPORTED_MESSAGE = (
    "timestamp_granularities 'char' is not supported in M1; character-level "
    "alignment is planned for M2"
)


class OpenAICompatibilityError(Exception):
    """An OpenAI-shaped request the facade refuses.

    Carries the public error code (``invalid_request`` or
    ``unsupported_option``) so the route can raise the matching ``ApiError``
    without re-deriving it, plus a safe message that never echoes a client
    value (A15).
    """

    def __init__(self, code: str, message: str) -> None:
        if code not in ERROR_CODES:
            raise ValueError(f"unknown error code: {code!r}")
        super().__init__(message)
        self.code = code
        self.message = message


# --------------------------------------------------------------------------- #
# Parsed options
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class OpenAIOptions:
    """Validated OpenAI-compatible options of one request.

    ``granularities`` is the *effective* set: when the field is absent it
    defaults to ``("segment",)``, matching the OpenAI default of
    segment-level timestamps.
    """

    response_format: str
    granularities: tuple[str, ...]
    granularities_given: bool

    @property
    def wants_srt(self) -> bool:
        return self.response_format == "srt"

    @property
    def wants_text(self) -> bool:
        return self.response_format == "text"

    @property
    def wants_word_timestamps(self) -> bool:
        return "word" in self.granularities

    def preference(self) -> dict[str, Any]:
        """Artifact preference recorded on the job."""
        return artifact_preference(self)


def _normalise(value: Any, *, field: str) -> str:
    if not isinstance(value, str):
        raise OpenAICompatibilityError("invalid_request", f"{field} must be a string")
    token = value.strip()
    if not token:
        raise OpenAICompatibilityError("invalid_request", f"{field} must not be empty")
    return token


def _granularity_values(raw: Any) -> tuple[list[str], bool]:
    """Read ``timestamp_granularities[]`` from a parsed form or JSON body.

    Both wire spellings are accepted because both really occur: multipart forms
    send repeated ``timestamp_granularities[]`` parts, and JSON clients send a
    list. A repeated *form* field arrives as a list from Starlette's parser, a
    single one as a bare string, and a comma-separated string is what several
    OpenAI SDKs emit for repeated query/form parameters - all three are read the
    same way. Whether the field was present at all is reported separately,
    because "absent" (default: segment) and "present but empty" (a client error)
    are different requests.
    """
    if raw is None:
        return [], False
    values: list[str] = []
    items = raw if isinstance(raw, (list, tuple)) else [raw]
    for item in items:
        if not isinstance(item, str):
            raise OpenAICompatibilityError(
                "invalid_request", "timestamp_granularities must be strings"
            )
        for piece in item.split(","):
            token = piece.strip()
            if not token:
                continue
            values.append(token)
    return values, True


def parse_openai_options(
    form: Mapping[str, Any],
    *,
    sync_enabled: bool,
) -> OpenAIOptions:
    """Validate the OpenAI-specific fields of one create request.

    Raises :class:`OpenAICompatibilityError` for the first problem found; the
    returned object is the caller's record of what the job was asked to produce.
    The general business options (``model``/``language``/``diarize``/...) are
    validated by the shared intake, so this function deliberately touches only
    the fields the OpenAI surface adds.

    ``sync_enabled`` is ``Settings.openai_sync_enabled``. When it is true the
    request is refused **before** anything else is examined: M1 has no synchronous
    path at all, and the honest answer is a refusal rather than a queued Job the
    client will misread as the transcript.
    """
    if sync_enabled:
        raise OpenAICompatibilityError(
            "unsupported_option", OPENAI_SYNC_UNSUPPORTED_MESSAGE
        )

    raw_format = form.get("response_format")
    if raw_format is None or (isinstance(raw_format, str) and not raw_format.strip()):
        response_format = DEFAULT_RESPONSE_FORMAT
    else:
        response_format = _normalise(raw_format, field="response_format")
    if response_format not in RESPONSE_FORMATS:
        raise OpenAICompatibilityError(
            "invalid_request",
            "response_format must be one of "
            + ", ".join(sorted(RESPONSE_FORMATS)),
        )

    raw_granularities = form.get("timestamp_granularities[]")
    if raw_granularities is None:
        # Some clients send the field without the ``[]`` suffix.
        raw_granularities = form.get("timestamp_granularities")
    values, given = _granularity_values(raw_granularities)

    if given and not values:
        raise OpenAICompatibilityError(
            "invalid_request", "timestamp_granularities must not be empty"
        )

    for value in values:
        if value == CHAR_GRANULARITY:
            # Recognised, refused, and named: PRD section 4.4 requires exactly
            # this code, so the client learns the capability is M2 rather than
            # guessing whether the field was misspelled.
            raise OpenAICompatibilityError("unsupported_option", CHAR_UNSUPPORTED_MESSAGE)
        if value not in TIMESTAMP_GRANULARITIES:
            raise OpenAICompatibilityError(
                "unsupported_option",
                "timestamp_granularities supports 'segment' and 'word' only",
            )

    # Order-preserving dedupe: a client that lists ``segment`` twice asked for
    # one thing, and a stable order keeps the recorded preference reproducible.
    effective: list[str] = []
    for value in values:
        if value not in effective:
            effective.append(value)
    if not effective:
        effective = ["segment"]
    return OpenAIOptions(
        response_format=response_format,
        granularities=tuple(effective),
        granularities_given=given,
    )


# --------------------------------------------------------------------------- #
# Artifact preference
# --------------------------------------------------------------------------- #

#: Metadata key under which the OpenAI artifact preference is recorded. The job
#: schema is frozen by M1-001/M1-002 and WP6 is not allowed to add a column, so
#: the preference lives inside ``jobs.metadata_json`` under a namespaced key
#: that cannot collide with client metadata (the intake copies a client's
#: ``metadata`` object in and this key is written by the facade).
OPENAI_METADATA_KEY = "openai"


def artifact_preference(options: OpenAIOptions) -> dict[str, Any]:
    """What the request asked the facade to produce.

    Semantics, fixed and testable:

    * ``json`` / ``verbose_json`` -> the canonical JSON artifact, which is
      **always** produced for every job regardless of this preference;
    * ``text`` -> the TXT artifact is the one the client asked for;
    * ``srt`` -> the SRT artifact is requested, and it is produced whenever at
      least one segment carries timing (a result with no timing has no SRT, and
      the artifact route then answers 404 rather than inventing one).

    The canonical JSON artifact is produced unconditionally: it is the facade's
    own result document and the object ``GET .../result`` serves, so no
    ``response_format`` can remove it.
    """
    return {
        "response_format": options.response_format,
        "timestamp_granularities": list(options.granularities),
        "timestamp_granularities_given": options.granularities_given,
        "artifacts": {
            "json": True,
            "txt": options.wants_text or options.wants_srt,
            "srt": options.wants_srt,
        },
    }


def is_default(options: OpenAIOptions) -> bool:
    """Whether the request asked for exactly what the canonical route produces.

    A plain OpenAI request - no ``response_format``, no
    ``timestamp_granularities[]`` - means "transcribe this and give me the JSON",
    which is precisely what ``POST /v1/transcriptions`` does. Recording a
    preference for it would change the request's canonical business fields and
    therefore its idempotency fingerprint, breaking the PRD section 4.4 rule that
    the two entry points share one idempotency scope: the same
    ``Idempotency-Key`` would answer 409 instead of returning the same Job just
    because the client used the OpenAI path.

    So the preference is recorded **only** when the request is not the default
    one. The default is already the facade's behaviour, and a job whose metadata
    says nothing about OpenAI artifacts is exactly a job that asked for the
    canonical set.
    """
    return (
        options.response_format == DEFAULT_RESPONSE_FORMAT
        and not options.granularities_given
    )


def job_metadata(client_metadata: Mapping[str, Any], options: OpenAIOptions) -> dict[str, Any]:
    """Job metadata with the OpenAI preference merged in.

    A client's own metadata is preserved verbatim; only the ``openai`` key is
    facade-owned, and it overwrites a client-supplied value of the same name so
    the recorded preference cannot be forged through the metadata field.

    A request that asked for nothing beyond the default records nothing (see
    :func:`is_default`), which is what keeps the two create entry points on one
    idempotency fingerprint.
    """
    merged: dict[str, Any] = dict(client_metadata)
    if is_default(options):
        merged.pop(OPENAI_METADATA_KEY, None)
        return merged
    merged[OPENAI_METADATA_KEY] = artifact_preference(options)
    return merged
