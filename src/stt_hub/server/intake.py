"""Create-intake routes: ``POST /v1/transcriptions``,
``POST /v1/transcriptions/from-url``, ``POST /v1/audio/transcriptions`` and
the J10 MiniMax-style ``POST /v1/speech_to_text``
(PRD sections 4.1, 4.2, 4.4 and 5; A04/A05/A06/A07).

The two *upload* entry points share **one** intake implementation. A second,
parallel copy of "validate → spool → fingerprint → create job" is exactly how an
idempotency or payload-limit rule drifts between two surfaces, so the
OpenAI-compatible route differs only in which form fields it accepts.

The URL entry point shares the same *decision* order and the same store call; it
differs only in where the bytes come from. PRD section 4.2 requires that:

1. the facade must not assume the execution plane accepts an arbitrary URL, so
   **every** URL source is relayed through the facade's own storage
   (``source_adapters.fetch_url``) and submitted as a facade-managed source.
   Passing a client URL upstream is the Garage/``from-object`` story (WP3 part 2)
   and is not done here;
2. the URL must pass the SSRF rules *before* anything is fetched: allowlisted
   host, public address only, no userinfo, http/https only, bounded length;
3. redirects are followed only by the relay itself, which re-validates every hop
   with the same rules.

Ordering is part of the contract (identical in spirit for both channels):

1. authenticate, resolve the route, validate the request body and the
   ``Idempotency-Key`` header - no network request happens before this;
2. if a key was supplied, read ``(client_id, key)`` once to short-circuit a
   replay of *this exact* request. This is a plain read: it holds the store lock
   for one query, and it answers only when the stored fingerprint proves the
   request is the same one;
3. fetch the source into durable storage (no lock held, no transaction open);
4. compute the fingerprint from the *stored* identity;
5. create job + outbox command in one short transaction.

Step 2 keeping its read-only role is what stops a conflicting request from
downloading a whole audio file before it is told 409.

The 202 response is only produced after step 3 has durably committed the input:
after the response there is no further write, and a client that retries with the
same key can never observe a Job whose input is missing.

The store's ``jobs_idem`` unique index - not the step-2 lookup - is the
arbiter of idempotency: the lookup is an optimisation that avoids writing a
second copy of the bytes, and a lost race is resolved by
``Database.create_job`` returning the winner's row.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, replace
from typing import Any, Mapping
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import JSONResponse

from stt_hub import openai_compat, source_adapters
from stt_hub import speech_compat
from stt_hub.idempotency import (
    IDEMPOTENCY_KEY_MAX_CHARS,
    request_fingerprint,
    upload_source_identity,
    validate_idempotency_key,
)
from stt_hub.server import auth as auth_module
from stt_hub.server import db as store
from stt_hub.server import execution_store as exec_store
from stt_hub.server.errors import ApiError

__all__ = [
    "CANONICAL_CREATE_PATH",
    "FROM_OBJECT_PATH",
    "FROM_URL_PATH",
    "OPENAI_CREATE_PATH",
    "SPEECH_TO_TEXT_PATH",
    "router",
]

#: Canonical create entry point (PRD section 4.2).
CANONICAL_CREATE_PATH = "/v1/transcriptions"

#: Canonical **URL source** entry point (PRD section 4.2). The facade relays the
#: bytes itself; the client's URL never reaches the execution plane.
FROM_URL_PATH = "/v1/transcriptions/from-url"

#: Canonical **Garage object source** entry point (PRD section 4.2). In the
#: default ``passthrough`` mode the facade downloads nothing at all: it stores the
#: object identity and the dispatcher (WP5) presigns a short-lived URL at submit
#: time, which is the ``audio_url`` form WP0 pinned as supported upstream.
FROM_OBJECT_PATH = "/v1/transcriptions/from-object"

#: OpenAI-compatible **asynchronous** entry point (PRD section 4.4).
OPENAI_CREATE_PATH = "/v1/audio/transcriptions"

# J10 MiniMax-style synchronous compatibility profile.  It is a bounded wait
# and response mapping over the same canonical async intake, not a second
# execution surface.
SPEECH_TO_TEXT_PATH = speech_compat.SPEECH_TO_TEXT_PATH

#: Header carrying the idempotency key. Case-insensitive on the wire (HTTP), so
#: it is read through Starlette's header mapping.
IDEMPOTENCY_HEADER = "Idempotency-Key"

#: Legacy outbox kind. Kept as a named constant for the *historical* rows only:
#: the J5 cutover made every public create path write ``kind='command'``, and a
#: residual ``submit`` row is never translated, published or consumed by the new
#: publisher (public-compat-table section 6.5).
OUTBOX_KIND_SUBMIT = "submit"

#: Maximum accepted length of ``model`` and ``language``. Both end up in a Job
#: document and, for ``model``, in the upstream submit payload, so they are
#: bounded rather than arbitrarily long.
MAX_MODEL_CHARS = 128
MAX_LANGUAGE_CHARS = 32

#: Bounds for the diarization speaker counts. PRD 4.1 shows ``min_speakers: 1``
#: and ``max_speakers: 10``; the upper bound keeps an obviously absurd request
#: out of the execution plane.
MIN_SPEAKERS_FLOOR = 1
MAX_SPEAKERS_CEILING = 1000

#: Largest accepted ``metadata`` document (after UTF-8 encoding). Metadata is
#: echoed back in every Job document, so it must not be an unbounded payload.
MAX_METADATA_BYTES = 8192

#: ``Retry-After`` value (seconds) sent with the 503 that an unconfigured or
#: unusable Garage produces. Short, because the only fix is an operator action;
#: it exists so a client backs off instead of hammering a capability the facade
#: has already said it cannot serve.
GARAGE_RETRY_AFTER_SECONDS = "30"

_TRUE_LITERALS = frozenset({"true", "1", "on", "yes"})
_FALSE_LITERALS = frozenset({"false", "0", "off", "no"})


@dataclass(frozen=True)
class Options:
    """Validated business options of one create request."""

    model: str
    language: str | None
    diarize: bool
    min_speakers: int | None
    max_speakers: int | None
    metadata: dict[str, Any]
    idempotency_key: str | None


def _invalid(message: str) -> ApiError:
    return ApiError("invalid_request", message)


def _has_control_characters(value: str) -> bool:
    return any(ord(char) < 0x20 or ord(char) == 0x7F for char in value)


def _clean_text(value: Any, *, field: str, max_chars: int, required: bool) -> str | None:
    """Validate a short free-text option (``model``/``language``)."""
    if value is None:
        if required:
            raise _invalid(f"{field} is required")
        return None
    if not isinstance(value, str):
        raise _invalid(f"{field} must be a string")
    if value == "":
        if required:
            raise _invalid(f"{field} must not be empty")
        return None
    if value != value.strip():
        raise _invalid(f"{field} must not have surrounding whitespace")
    if len(value) > max_chars:
        raise _invalid(f"{field} must be at most {max_chars} characters")
    if _has_control_characters(value):
        raise _invalid(f"{field} must not contain control characters")
    return value


def _parse_bool(value: Any, *, field: str) -> bool:
    """Parse a boolean form field.

    Multipart carries text, so ``true``/``false`` (any case) and the
    ``1``/``0``/``on``/``off``/``yes``/``no`` spellings are accepted. Anything
    else - including ``"maybe"`` and ``"2"`` - is a client error rather than a
    silent coercion of a truthy string, which is what a bare ``bool(value)``
    would do.
    """
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if not isinstance(value, str):
        raise _invalid(f"{field} must be a boolean")
    token = value.strip().lower()
    if token in _TRUE_LITERALS:
        return True
    if token in _FALSE_LITERALS:
        return False
    raise _invalid(f"{field} must be true or false")


def _parse_speakers(value: Any, *, field: str) -> int | None:
    """Parse ``min_speakers``/``max_speakers``: optional positive integers."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise _invalid(f"{field} must be an integer")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str):
        text = value.strip()
        if not text or not text.lstrip("+").isdigit():
            raise _invalid(f"{field} must be an integer")
        number = int(text, 10)
    else:
        raise _invalid(f"{field} must be an integer")
    if number < MIN_SPEAKERS_FLOOR or number > MAX_SPEAKERS_CEILING:
        raise _invalid(
            f"{field} must be an integer between {MIN_SPEAKERS_FLOOR} and {MAX_SPEAKERS_CEILING}"
        )
    return number


def _parse_metadata(value: Any) -> dict[str, Any]:
    """Parse ``metadata``: an optional JSON **object**.

    A JSON array, string, number or ``null`` is rejected, as is malformed JSON.
    The parsing is total (no schema is imposed on the object's contents) because
    metadata is client bookkeeping, but its shape must be an object so the Job
    document always renders a mapping.
    """
    if value is None:
        return {}
    if isinstance(value, (bytes, bytearray)):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError as exc:  # pragma: no cover - defensive
            raise _invalid("metadata must be a JSON object") from exc
    if isinstance(value, Mapping):
        parsed: Any = dict(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return {}
        if len(text.encode("utf-8")) > MAX_METADATA_BYTES:
            raise _invalid("metadata is too large")
        try:
            parsed = json.loads(text)
        except (ValueError, TypeError) as exc:
            raise _invalid("metadata must be a JSON object") from exc
    else:
        raise _invalid("metadata must be a JSON object")
    if not isinstance(parsed, dict):
        raise _invalid("metadata must be a JSON object")
    if len(json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")) > MAX_METADATA_BYTES:
        raise _invalid("metadata is too large")
    try:
        json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    except (TypeError, ValueError) as exc:  # pragma: no cover - exotic input
        raise _invalid("metadata must be a JSON object") from exc
    return parsed


def _parse_idempotency_key(raw: Any) -> str | None:
    """Validate the ``Idempotency-Key`` header (PRD section 5).

    An absent header means "no deduplication guarantee" and is allowed; a present
    but illegal one is a client error. The rejected value is never echoed - not
    even a prefix or a hash.
    """
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise _invalid(
            f"Idempotency-Key must be 1..{IDEMPOTENCY_KEY_MAX_CHARS} printable ASCII characters"
        )
    try:
        return validate_idempotency_key(raw)
    except ValueError as exc:
        raise _invalid(str(exc)) from exc


def _form_value(form: Mapping[str, Any], name: str) -> Any:
    """Read a single value from the parsed form, ignoring empty text fields.

    HTTP clients that build forms programmatically sometimes send an empty
    string for "not set". Treating ``""`` as absent is the behaviour such a
    client expects, and it cannot smuggle a value past validation because every
    option is validated again after this point.
    """
    if name not in form:
        return None
    value = form[name]
    if isinstance(value, str) and value == "":
        return None
    return value


def parse_options(
    form: Mapping[str, Any],
    *,
    default_model: str,
    idempotency_key_header: Any = None,
    require_model: bool = False,
) -> Options:
    """Validate every option of a create request and return them together.

    ``idempotency_key_header`` is the raw ``Idempotency-Key`` *header* value; it
    is deliberately not read out of ``form`` - a client must not be able to set
    the deduplication key through the body.

    Raises :class:`ApiError` (400 ``invalid_request``) for the first problem
    found. Nothing is written, so a rejected request leaves no trace.
    """
    model = _clean_text(
        _form_value(form, "model"),
        field="model",
        max_chars=MAX_MODEL_CHARS,
        required=require_model,
    )
    if model is None:
        model = default_model

    language = _clean_text(
        _form_value(form, "language"), field="language", max_chars=MAX_LANGUAGE_CHARS, required=False
    )
    diarize = _parse_bool(_form_value(form, "diarize"), field="diarize")
    min_speakers = _parse_speakers(_form_value(form, "min_speakers"), field="min_speakers")
    max_speakers = _parse_speakers(_form_value(form, "max_speakers"), field="max_speakers")
    if min_speakers is not None and max_speakers is not None and min_speakers > max_speakers:
        raise _invalid("min_speakers must not be greater than max_speakers")

    metadata = _parse_metadata(_form_value(form, "metadata"))
    return Options(
        model=model,
        language=language,
        diarize=diarize,
        min_speakers=min_speakers,
        max_speakers=max_speakers,
        metadata=metadata,
        idempotency_key=_parse_idempotency_key(idempotency_key_header),
    )


def _wants_word_timestamps(options: Options) -> bool:
    """True when the OpenAI compatibility preference asks for word timing.

    The vendor-neutral Options object deliberately has no word flag; the OpenAI
    `timestamp_granularities[]=word` preference is facade-owned and stored under
    ``metadata.openai``. A word request must become a capability requirement, not
    a silent hope, because canonical result v2 exposes real word timing.
    """
    preference = options.metadata.get("openai")
    if not isinstance(preference, Mapping):
        return False
    granularities = preference.get("timestamp_granularities")
    return isinstance(granularities, list) and "word" in granularities


def _command_capabilities(options: Options) -> list[str]:
    """The capability set a create request's options require (protocol-v1 section 11).

    Derived from the **business options**, so a request that asks for speaker
    labels or word timestamps cannot be silently downgraded by a Worker that
    lacks the capability:

    * ``diarization`` - requested explicitly (``diarize=true``) or implicitly by
      naming speaker bounds;
    * ``word_timestamps`` - requested by the OpenAI compatibility preference
      ``timestamp_granularities[]=word``. Canonical v2 exposes word timing when
      the Worker actually produced it, so a missing alignment capability is a
      permanent failure rather than a thinner result.
    """
    capabilities: list[str] = []
    if _wants_word_timestamps(options):
        capabilities.append("word_timestamps")
    if (
        options.diarize
        or options.min_speakers is not None
        or options.max_speakers is not None
    ):
        capabilities.append("diarization")
    return capabilities


def _command_payload_json(*, command_id: str, job_id: str, options: Options, source_type: str) -> str:
    """The immutable ``stt.command`` v1 publish payload for one create request.

    Routing metadata only (protocol-v1 section 2): no audio/video bytes, no
    transcript text, no private file path, no presigned URL, no token or
    credential. ``source_locator_json``/``size_bytes``/``sha256`` stay on the
    Server side in the Job row; the Worker receives a short-lived authorization
    from ``/internal/v1/attempts/{attempt_id}/source`` after ``begin`` instead
    (C04, protocol-v1 section 7).
    """
    return exec_store.command_payload_json(
        command_id=command_id,
        job_id=job_id,
        source_type=source_type,
        required_capabilities=_command_capabilities(options),
        model=options.model,
        language=options.language,
    )


def _enforce_storage_high_water(deps: Any) -> None:
    """Refuse *new* intake with ``507 storage_full`` above the high-water line.

    PRD section 9 requires the high-water answer to be ``507 storage_full`` in
    the unified envelope. The check lives here - at the top of every create path
    and *before* any byte is read, spooled or fetched - rather than deep in the
    adapters, because the whole point of a high-water line is to stop writing
    **before** the disk fills:

    * the upload route is checked before the request body is copied, so an
      over-water facade does not spool a multi-gigabyte file to find out;
    * the URL and Garage routes are checked before the relay starts, so no
      download happens either;
    * **only** intake is checked. A read, a cancel, a reconcile and an artifact
      fetch all keep working while the threshold is crossed, because an existing
      job must still be able to finish and its result must still be readable.
      Refusing reads would turn a disk-space problem into a data-availability
      problem.

    The import is local (as elsewhere in this module) so the intake module does
    not pull in ``server.app`` at import time.
    """
    from stt_hub.server.app import _enforce_storage_high_water as check

    check(deps)


def _stream_to_storage(
    *, upload: Any, deps: Any, job_id: str, filename: str | None
) -> source_adapters.UploadResult:
    """Run the streaming copy, mapping adapter failures onto public errors.

    Storage exhaustion (``ENOSPC``, ``EDQUOT``, read-only filesystem) is
    reported as ``507 storage_full``; every other adapter failure is a defect in
    the uploaded input and becomes ``400``. The adapter already removed its
    temporary file by the time the exception is observed here, so no error path
    in this function has to clean up.
    """
    source = getattr(upload, "file", None)
    if source is None:  # pragma: no cover - defensive
        raise _invalid("file is required")
    _seek_start(source)
    try:
        return source_adapters.store_upload(
            source,
            storage_root=deps.storage_root,
            job_id=job_id,
            max_bytes=deps.settings.max_upload_bytes,
            filename=filename,
        )
    except source_adapters.PayloadTooLargeError as exc:
        raise ApiError("payload_too_large", str(exc)) from exc
    except source_adapters.InvalidSourceError as exc:
        raise _invalid(str(exc)) from exc
    except source_adapters.StorageWriteError as exc:
        raise ApiError("storage_full", "storage is not writable") from exc


def _discard_upload(upload: Any) -> None:
    """Close (and therefore delete) a spooled upload we decided not to keep.

    Called only on a replay, where the winner's input file already exists. The
    temporary file belongs to the request and is removed by Starlette's form
    cleanup; closing it here makes that immediate and explicit.
    """
    close = getattr(upload, "close", None)
    if not callable(close):  # pragma: no cover - defensive
        return
    try:
        result = close()
    except OSError:  # pragma: no cover - best effort
        return
    if hasattr(result, "__await__"):  # pragma: no cover - async variant
        result.close()


def _intake(
    *,
    request: Request,
    deps: Any,
    upload: Any,
    form: Mapping[str, Any],
    job_namespace: str,
    require_model: bool = False,
    openai: bool = False,
    return_row: bool = False,
) -> JSONResponse | dict[str, Any]:
    """Shared create path for both upload entry points.

    Returns the ``202`` response with the canonical Job document. See the module
    docstring for the ordering guarantees.

    ``openai`` selects the OpenAI-compatible field set (WP6): the same upload,
    fingerprint, idempotency and store call as the canonical route, plus the
    validation of ``response_format``/``timestamp_granularities[]`` and the
    recording of the requested artifact preference. It is a *parameter* rather
    than a second implementation on purpose - a parallel copy of "validate →
    spool → fingerprint → create job" is how an idempotency rule drifts between
    two surfaces that are documented to share it (PRD section 4.4: "与 canonical
    入口共享幂等语义").
    """
    from stt_hub.server.app import _job_view  # local import: app imports this module

    if upload is None or isinstance(upload, str):
        raise _invalid("file is required")
    # High-water refusal happens before a single byte of the body is copied:
    # see ``_enforce_storage_high_water``.
    _enforce_storage_high_water(deps)
    if not getattr(upload, "filename", None):
        # A file part without a filename is not a file upload. The name itself
        # is only metadata, but its absence means the client sent a field.
        raise _invalid("file must be uploaded as a file part")

    # The OpenAI-specific fields are validated *before* the shared options so a
    # request the facade cannot serve is refused before any bytes are read or
    # any source resolved. The sync switch is checked inside, which is what makes
    # `STT_OPENAI_SYNC_ENABLED=true` a refusal rather than a silent async answer.
    openai_options = None
    if openai:
        sync_mode = getattr(deps.settings, "openai_sync_mode", "async")
        refuse_sync = sync_mode == "refuse" or (
            sync_mode == "async" and bool(deps.settings.openai_sync_enabled)
        )
        try:
            openai_options = openai_compat.parse_openai_options(
                form,
                sync_enabled=refuse_sync,
            )
        except openai_compat.OpenAICompatibilityError as exc:
            raise ApiError(exc.code, exc.message) from exc

    options = parse_options(
        form,
        default_model=deps.settings.default_model,
        idempotency_key_header=request.headers.get(IDEMPOTENCY_HEADER),
        require_model=require_model,
    )
    client_id = auth_module.client_id_of(request)
    database = deps.database

    filename = upload.filename
    metadata = options.metadata
    if openai_options is not None:
        # The artifact preference is facade-owned and namespaced, so a client
        # cannot forge it through the ``metadata`` field, and it participates in
        # the request fingerprint like every other business field: the same
        # Idempotency-Key with a different ``response_format`` is a different
        # request and therefore a 409, not a silent 202 for artifacts the client
        # did not ask for.
        metadata = openai_compat.job_metadata(metadata, openai_options)
        options = replace(options, metadata=metadata)
    metadata_json = json.dumps(
        metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )

    # Step 2: one short read, used only to short-circuit a replay before any
    # bytes are copied. The unique index below is what actually decides.
    #
    # The comparison is deliberately a *fast path with a proof*: only a record
    # whose ``request_fingerprint`` equals the fingerprint of this request may
    # be answered with 202. The fingerprint needs the stored digest, which the
    # bytes on this request can supply, so the upload is still hashed - hashing
    # is cheap compared with writing, and it is the only way to keep the
    # following guarantees simultaneous:
    #
    #   * same key + same bytes -> no second copy is written (A06);
    #   * same key + different business request -> 409, never a silent 202 for
    #     a body the client did not send.
    #
    # A record that does *not* match is left to the store, where
    # ``jobs_idem`` + fingerprint comparison raise ``IdempotencyConflictError``
    # in the create transaction. That is what makes the lookup an optimisation
    # rather than the arbiter.
    if options.idempotency_key is not None:
        existing = database.find_job_by_idempotency_key(client_id, options.idempotency_key)
        if existing is not None and _replay_matches(
            existing, request=request, upload=upload, options=options, deps=deps
        ):
            _discard_upload(upload)
            if return_row:
                return existing
            return _created(request, existing, deps=deps)

    job_id = job_namespace + _new_job_suffix()
    stored = _stream_to_storage(
        upload=upload, deps=deps, job_id=job_id, filename=filename
    )

    fingerprint = request_fingerprint(
        source_type="upload",
        source_identity=upload_source_identity(
            filename=filename, size_bytes=stored.size_bytes, sha256=stored.sha256
        ),
        model=options.model,
        language=options.language,
        diarize=options.diarize,
        min_speakers=options.min_speakers,
        max_speakers=options.max_speakers,
        metadata=options.metadata,
    )

    command_id = exec_store.new_command_id()
    try:
        accepted = exec_store.accept_command(
            database,
            client_id=client_id,
            source_type="upload",
            source_locator_json=json.dumps(stored.locator(), sort_keys=True),
            model=options.model,
            metadata_json=metadata_json,
            required_capabilities=_command_capabilities(options),
            outbox_payload_json=_command_payload_json(
                command_id=command_id,
                job_id=job_id,
                options=options,
                source_type="upload",
            ),
            command_id=command_id,
            filename=filename,
            size_bytes=stored.size_bytes,
            input_sha256=stored.sha256,
            language=options.language,
            diarize=options.diarize,
            min_speakers=options.min_speakers,
            max_speakers=options.max_speakers,
            idempotency_key=options.idempotency_key,
            request_fingerprint=fingerprint,
            job_id=job_id,
        )
        row = accepted["job"]
    except store.IdempotencyConflictError:
        # Same key, different business request. Nothing was inserted (the store
        # rolled its transaction back) and the input we just wrote belongs to no
        # job, so it must not be left behind.
        _remove_stored_input(deps, stored)
        raise
    except BaseException:
        # Any other store failure (or a client disconnect while we were away):
        # the job row is not committed, so the input file is an orphan.
        _remove_stored_input(deps, stored)
        raise

    if row["id"] != job_id:
        # A concurrent writer won the idempotent race and the store returned its
        # job. Our own input file belongs to no job: remove it, leaving exactly
        # one input for exactly one job (A06).
        _remove_stored_input(deps, stored)
    if return_row:
        return row
    return _created(request, row, deps=deps)


def _replay_matches(
    existing: Mapping[str, Any],
    *,
    request: Request,
    upload: Any,
    options: "Options",
    deps: Any,
) -> bool:
    """True only when ``existing`` is provably the job this request describes.

    The identity halves are cheap and ordered cheapest-first:

    1. the stored ``model``/``language``/``diarize``/speaker bounds must equal
       the request's (this alone rejects most conflicts without touching the
       bytes);
    2. the uploaded bytes are hashed and compared with the stored
       ``input_sha256`` - the digest is the only honest description of the
       content, and a size check is not enough (same length, different bytes);
    3. the *stored* metadata/filename must rebuild exactly the stored
       ``request_fingerprint``.

    Step 3 is what makes this a proof rather than a heuristic: the fingerprint
    is compared, not recomputed from request-side state alone, so any business
    field this function forgot to model still fails the match and the request
    falls through to the store's conflict path.
    """
    if existing.get("model") != options.model:
        return False
    if existing.get("language") != options.language:
        return False
    if bool(existing.get("diarize")) != options.diarize:
        return False
    if existing.get("min_speakers") != options.min_speakers:
        return False
    if existing.get("max_speakers") != options.max_speakers:
        return False

    source = getattr(upload, "file", None)
    if source is None:  # pragma: no cover - defensive
        return False
    # Re-read from the start: parsing the form leaves the stream at EOF, and the
    # stream is a plain (seekable) file object here.
    _seek_start(source)
    digest = hashlib.sha256()
    size = 0
    try:
        for chunk in source_adapters.read_chunks(source):
            digest.update(chunk)
            size += len(chunk)
    except (OSError, source_adapters.SourceError):
        return False
    if size != existing.get("size_bytes"):
        return False
    if digest.hexdigest() != existing.get("input_sha256"):
        return False

    stored_metadata: Any = {}
    raw_metadata = existing.get("metadata_json")
    if isinstance(raw_metadata, str) and raw_metadata:
        try:
            stored_metadata = json.loads(raw_metadata)
        except (TypeError, ValueError):  # pragma: no cover - corrupt row
            return False
    if not isinstance(stored_metadata, dict):  # pragma: no cover - corrupt row
        return False
    if stored_metadata != options.metadata:
        # Metadata only has to *agree*; the fingerprint below is the formal
        # check, but comparing it directly keeps a metadata-only difference from
        # reaching even that step.
        return False

    expected = request_fingerprint(
        source_type="upload",
        source_identity=upload_source_identity(
            filename=existing.get("filename"),
            size_bytes=existing.get("size_bytes"),
            sha256=existing.get("input_sha256"),
        ),
        model=options.model,
        language=options.language,
        diarize=options.diarize,
        min_speakers=options.min_speakers,
        max_speakers=options.max_speakers,
        metadata=stored_metadata,
    )
    return existing.get("request_fingerprint") == expected


def _seek_start(source: Any) -> None:
    """Rewind a spooled upload stream to its first byte.

    Every consumer of the request body (the replay check and the streaming
    store) must read from offset 0: FastAPI's form parsing has already consumed
    the stream once, so a reader that assumes position 0 silently sees an empty
    file. Rewinding is idempotent and cheap for a spooled temporary file.
    """
    seek = getattr(source, "seek", None)
    if callable(seek):
        seek(0)


def _new_job_suffix() -> str:
    """Lowercase hex suffix for a canonical job id (``contracts.new_job_id``)."""
    import uuid

    return uuid.uuid4().hex


# --------------------------------------------------------------------------- #
# URL source intake (WP3 part 1, PRD section 4.2)
# --------------------------------------------------------------------------- #


def _json_body(raw: Any) -> Mapping[str, Any]:
    """The request body must be a JSON **object**; anything else is a 400."""
    if isinstance(raw, Mapping):
        return raw
    raise _invalid("request body must be a JSON object")


def _source_object(body: Mapping[str, Any]) -> Mapping[str, Any]:
    """Read the required ``source`` object from a from-url body."""
    if "source" not in body:
        raise _invalid("source is required")
    source = body["source"]
    if not isinstance(source, Mapping):
        raise _invalid("source must be an object")
    return source


def parse_url_source(
    body: Mapping[str, Any],
    *,
    allowed_hosts: Any,
    resolver: Any = None,
) -> str:
    """Validate a from-url request body and return the canonical source URL.

    Every check happens here, before any handler is allowed to make a network
    request: ``source.type`` must be ``"url"``, ``source.url`` must be a string,
    and the URL itself must satisfy every rule in
    :func:`stt_hub.source_adapters.validate_source_url` (http/https only, no
    userinfo, allowlisted host, public address only, no DNS failure, bounded
    length).

    The refusal message never echoes the URL or any part of it: the client
    already knows what it sent, and a reflected URL is exactly the thing A15
    forbids in a log/response.

    ``resolver`` is the address-lookup seam: ``None`` means the adapter's
    production resolver (``socket.getaddrinfo``), any callable taking the host
    name and returning its addresses replaces it. The route passes
    ``settings.source_resolver`` here, so an application can be built with a
    deterministic resolver and the whole URL path stays offline-capable without
    patching the standard library.

    Options are validated by :func:`parse_options` - but note that the URL
    checks run *first* for ``source.url`` errors, and the caller performs options
    parsing too. Both orders are safe here because neither touches the network.
    """
    source = _source_object(body)
    if "type" not in source:
        raise _invalid("source.type is required")
    source_type = source["type"]
    if not isinstance(source_type, str) or source_type.strip().lower() != "url":
        raise _invalid("source.type must be 'url'")
    if "url" not in source:
        raise _invalid("source.url is required")
    url = source["url"]
    if not isinstance(url, str):
        raise _invalid("source.url must be a string")
    try:
        return source_adapters.validate_source_url(
            url, allowed_hosts=allowed_hosts, resolver=resolver
        )
    except source_adapters.UrlTooLongError as exc:
        raise _invalid(
            f"source.url must be at most {source_adapters.MAX_URL_CHARS} characters"
        ) from exc
    except source_adapters.UrlNotAllowedError as exc:
        # The adapter's message names the *rule* that failed ("scheme must be
        # http or https", "host is not in the allowed source host list", ...)
        # and never the value. That distinction is what makes it safe to relay.
        raise _invalid(str(exc)) from exc


def _fetch_url_to_storage(
    *, url: str, deps: Any, job_id: str
) -> source_adapters.UrlResult:
    """Run the controlled relay, mapping adapter failures onto public errors.

    The mapping is the public contract of PRD section 8: an unreachable source
    is ``502 source_unreachable`` (retryable, because the same request can
    succeed later), an over-sized source is ``413 payload_too_large``, and a
    storage failure is ``507 storage_full``.

    DNS failures and refused URLs are *not* handled here: they were already
    decided by :func:`parse_url_source` before any request was made. The adapter
    re-raises :class:`UrlNotAllowedError` for a hostile **redirect target**,
    which is the one URL refusal that can only be discovered mid-transfer.
    """
    settings = deps.settings
    try:
        return source_adapters.fetch_url(
            url,
            storage_root=deps.storage_root,
            job_id=job_id,
            max_bytes=settings.max_url_bytes,
            allowed_hosts=settings.allowed_source_hosts,
            connect_timeout=settings.source_connect_timeout_seconds,
            total_timeout=settings.source_timeout_seconds,
            client=getattr(deps, "source_client", None),
            resolver=settings.source_resolver,
        )
    except source_adapters.PayloadTooLargeError as exc:
        raise ApiError("payload_too_large", str(exc)) from exc
    except source_adapters.UrlTooLongError as exc:  # pragma: no cover - pre-checked
        raise _invalid(str(exc)) from exc
    except source_adapters.UrlNotAllowedError as exc:
        raise _invalid(str(exc)) from exc
    except source_adapters.FetchFailedError as exc:
        raise ApiError("source_unreachable", str(exc)) from exc
    except source_adapters.InvalidSourceError as exc:
        raise _invalid(str(exc)) from exc
    except source_adapters.StorageWriteError as exc:
        raise ApiError("storage_full", "storage is not writable") from exc


def _url_replay_matches(
    existing: Mapping[str, Any],
    *,
    options: "Options",
    source_identity: Mapping[str, Any],
) -> bool:
    """True only when ``existing`` is provably the job this URL request means.

    Unlike the upload path this needs no byte reading at all: the identity of a
    URL source is derived entirely from the request, so the proof is a pure
    comparison of the stored row against the request's business fields:

    1. the stored model/language/diarize/speaker bounds must match;
    2. the stored metadata must match;
    3. the stored ``source_type`` must be ``url`` and the stored locator's host
       must match this URL's host (a cheap guard that the row is even the right
       *kind* of source);
    4. the stored row's identity, rebuilt from the stored locator plus the
       request's normalized URL, must reproduce the stored fingerprint exactly.

    Step 4 is the formal check; steps 1-3 exist only to avoid recomputing a
    fingerprint for an obvious mismatch. Because the fingerprint is compared and
    not merely recomputed from request-side state, any business field this
    function fails to model still falls through to the store's conflict path
    rather than producing a wrong 202.
    """
    if existing.get("model") != options.model:
        return False
    if existing.get("language") != options.language:
        return False
    if bool(existing.get("diarize")) != options.diarize:
        return False
    if existing.get("min_speakers") != options.min_speakers:
        return False
    if existing.get("max_speakers") != options.max_speakers:
        return False
    if existing.get("source_type") != "url":
        return False

    stored_locator: Any = {}
    raw_locator = existing.get("source_locator_json")
    if isinstance(raw_locator, str) and raw_locator:
        try:
            stored_locator = json.loads(raw_locator)
        except (TypeError, ValueError):  # pragma: no cover - corrupt row
            return False
    if not isinstance(stored_locator, dict):  # pragma: no cover - corrupt row
        return False
    if stored_locator.get("host") != source_identity.get("host"):
        return False

    stored_metadata: Any = {}
    raw_metadata = existing.get("metadata_json")
    if isinstance(raw_metadata, str) and raw_metadata:
        try:
            stored_metadata = json.loads(raw_metadata)
        except (TypeError, ValueError):  # pragma: no cover - corrupt row
            return False
    if not isinstance(stored_metadata, dict):  # pragma: no cover - corrupt row
        return False
    if stored_metadata != options.metadata:
        return False

    expected = request_fingerprint(
        source_type="url",
        source_identity=dict(source_identity),
        model=options.model,
        language=options.language,
        diarize=options.diarize,
        min_speakers=options.min_speakers,
        max_speakers=options.max_speakers,
        metadata=stored_metadata,
    )
    return existing.get("request_fingerprint") == expected


def _from_url(
    *,
    request: Request,
    deps: Any,
    body: Mapping[str, Any],
) -> JSONResponse:
    """Shared implementation of ``POST /v1/transcriptions/from-url``."""
    payload = _json_body(body)
    options = parse_options(
        payload,
        default_model=deps.settings.default_model,
        idempotency_key_header=request.headers.get(IDEMPOTENCY_HEADER),
    )
    # High-water refusal comes before the SSRF resolution and before any fetch,
    # so a facade over its threshold transfers nothing.
    _enforce_storage_high_water(deps)

    # Step 1 of the URL rules: full validation before anything is fetched.
    # Real resolution is *reached through* the settings seam and is not hardcoded
    # here: ``source_resolver`` is ``None`` in production (the adapter then uses
    # ``socket.getaddrinfo``) and an injected fake in tests, so no test ever
    # needs to touch ``socket`` to exercise this path. The fetch itself is
    # likewise driven by the injected transport.
    url = parse_url_source(
        payload,
        allowed_hosts=deps.settings.allowed_source_hosts,
        resolver=deps.settings.source_resolver,
    )
    host = urlsplit(url).hostname or ""
    identity = source_adapters.source_url_identity(url)
    # The locator and the fingerprint must agree on what "the source" is; both
    # are built from the normalized URL, never from the raw client text.
    identity["host"] = host.lower()

    client_id = auth_module.client_id_of(request)
    database = deps.database
    metadata_json = json.dumps(
        options.metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )

    fingerprint = request_fingerprint(
        source_type="url",
        source_identity=identity,
        model=options.model,
        language=options.language,
        diarize=options.diarize,
        min_speakers=options.min_speakers,
        max_speakers=options.max_speakers,
        metadata=options.metadata,
    )

    # Step 2: one short read that can answer a replay *or* a conflict without any
    # download. Both decisions are made here, and both are proofs:
    #
    #   * the request fingerprint is computed from the request alone, and the
    #     stored row carries its own ``request_fingerprint``, so equality of the
    #     two is exactly the condition ``jobs_idem`` + ``create_job`` would apply
    #     later. Answering 409 here is therefore not a second opinion, it is the
    #     same decision reached earlier - which is what stops a conflicting
    #     request from downloading a whole audio file before being refused.
    #   * a *replay* additionally requires that the stored row really describes
    #     this source, because the store's own rule is key+fingerprint and the
    #     fingerprint of an upload could in principle collide with a URL
    #     request's. ``_url_replay_matches`` checks the row's ``source_type`` and
    #     host as well.
    #
    # The unique index remains the arbiter: a lost race still ends in
    # ``create_job`` returning the winner's row (replay) or raising
    # ``IdempotencyConflictError`` (conflict), and the input we downloaded is
    # removed in either case.
    if options.idempotency_key is not None:
        existing = database.find_job_by_idempotency_key(client_id, options.idempotency_key)
        if existing is not None:
            if _url_replay_matches(existing, options=options, source_identity=identity):
                return _created(request, existing, deps=deps)
            # Same key, a different (or differently shaped) request: the store
            # would answer 409 after we downloaded. Answer it now instead, so a
            # conflicting request never transfers a byte. The envelope comes
            # from the frozen error table, so this is the same 409 the store
            # path produces, not a second error path.
            raise ApiError("idempotency_conflict")

    # Step 3: only now, once it is known that a new job is (probably) needed, is
    # the source downloaded. A conflicting request therefore never transfers a
    # single byte.
    job_id = "tr_" + _new_job_suffix()
    stored = _fetch_url_to_storage(url=url, deps=deps, job_id=job_id)

    command_id = exec_store.new_command_id()
    try:
        accepted = exec_store.accept_command(
            database,
            client_id=client_id,
            source_type="url",
            source_locator_json=json.dumps(stored.locator(), sort_keys=True),
            model=options.model,
            metadata_json=metadata_json,
            required_capabilities=_command_capabilities(options),
            outbox_payload_json=_command_payload_json(
                command_id=command_id,
                job_id=job_id,
                options=options,
                source_type="url",
            ),
            command_id=command_id,
            filename=stored.filename_hint,
            size_bytes=stored.size_bytes,
            input_sha256=stored.sha256,
            language=options.language,
            diarize=options.diarize,
            min_speakers=options.min_speakers,
            max_speakers=options.max_speakers,
            idempotency_key=options.idempotency_key,
            request_fingerprint=fingerprint,
            job_id=job_id,
        )
        row = accepted["job"]
    except store.IdempotencyConflictError:
        # Same key, different request: the store rolled back, so the input we
        # downloaded belongs to no job and must not survive the refusal.
        _remove_stored_input(deps, stored)
        raise
    except BaseException:
        _remove_stored_input(deps, stored)
        raise

    if row["id"] != job_id:
        # A concurrent writer won the idempotent race; our download is an orphan.
        _remove_stored_input(deps, stored)
    return _created(request, row, deps=deps)


def _remove_stored_input(deps: Any, stored: Any) -> None:
    """Delete a committed input that ended up not being referenced by a job.

    Every stored-input result type carries the same ``relative_path`` field, so
    one implementation of "remove the orphan" serves the upload, URL and Garage
    channels. A result that downloaded nothing (Garage passthrough, where
    ``relative_path`` is ``None``) has nothing to remove, and this is a no-op.
    """
    relative = getattr(stored, "relative_path", None)
    if not relative:
        return
    target = deps.storage_root / relative
    try:
        target.unlink()
    except OSError:
        pass
    directory = target.parent
    try:
        directory.rmdir()
    except OSError:
        pass



def _created(request: Request, row: Mapping[str, Any], *, deps: Any) -> JSONResponse:
    """Render a ``202`` create response: the canonical Job, nothing else.

    The progress read path is resolved through the same row-level plane decision
    the read routes use (``_annotate_progress``), so a freshly created new-plane
    Job answers ``progress: null`` (no attempt has reported yet) instead of the
    legacy ``0.0`` - and a replayed historical Job keeps its historical value.
    """
    from stt_hub.server.app import _annotate_progress, _job_view

    annotated = _annotate_progress(deps, [dict(row)])[0]
    return JSONResponse(status_code=202, content=_job_view(annotated, request))


router = APIRouter()


@router.post(CANONICAL_CREATE_PATH)
def create_transcription(
    request: Request,
    file: UploadFile = File(...),  # noqa: A002 - the public wire field name
    model: str | None = Form(None),
    language: str | None = Form(None),
    diarize: str | None = Form(None),
    min_speakers: str | None = Form(None),
    max_speakers: str | None = Form(None),
    metadata: str | None = Form(None),
    client: dict[str, Any] = Depends(auth_module.require_client),
) -> JSONResponse:
    """``POST /v1/transcriptions``: multipart upload, always ``202``.

    Declared with ``def`` (not ``async def``) so the blocking spooled-file copy
    and the blocking SQLite calls run in AnyIO's thread pool instead of stalling
    the event loop - the same rule every other facade route follows. The form
    has already been parsed by the framework and the spooled file is re-read
    from its start by the adapter.

    This docstring is published verbatim in the generated OpenAPI document, so
    it describes only the request contract; the route-scan test in
    ``tests/e2e/test_m1_public_api.py`` rejects the execution-plane vocabulary
    anywhere in that document, and that guard includes these descriptions.
    """
    deps = request.app.state.deps
    form = request._form  # parsed by FastAPI for the declared Form/File fields
    return _intake(
        request=request,
        deps=deps,
        upload=_form_value(form, "file"),
        form=form,
        job_namespace="tr_",
    )


@router.post(OPENAI_CREATE_PATH)
def create_openai_transcription(
    request: Request,
    file: UploadFile = File(...),  # noqa: A002 - the public wire field name
    model: str | None = Form(None),
    language: str | None = Form(None),
    diarize: str | None = Form(None),
    response_format: str | None = Form(None),
    client: dict[str, Any] = Depends(auth_module.require_client),
) -> JSONResponse:
    """``POST /v1/audio/transcriptions``: OpenAI-compatible **asynchronous** entry.

    Accepts ``file``, ``model``, ``language``, ``diarize``, ``response_format``
    and ``timestamp_granularities[]`` (PRD section 4.4) and answers ``202`` with
    the canonical Job. The OpenAI-specific fields are validated by
    ``stt_hub.openai_compat``; everything else is the *same* intake the canonical
    route uses, so idempotency, owner scope, payload limits and the Job document
    cannot drift between the two surfaces.

    ``response_format`` is one of ``json`` (default), ``verbose_json``, ``text``
    or ``srt``; anything else is ``400 invalid_request``. A
    ``timestamp_granularities[]`` value other than ``segment``/``word`` - and
    ``char`` in particular - is ``400 unsupported_option``, because character
    alignment belongs to M2's ``return_char_alignments`` work and M1 must say so
    rather than silently ignore the request.

    The accepted ``response_format`` is recorded on the job as an artifact
    preference (inside the frozen ``metadata_json`` column, under the
    facade-owned ``openai`` key), so "which artifacts did this client ask for"
    is answerable from the Job document alone.

    **Synchronous mode is not implemented.** M1 ships the asynchronous
    OpenAI-compatible Core surface; standard synchronous wire compatibility is
    Extended (acceptance matrix E02). When ``STT_OPENAI_SYNC_ENABLED`` is
    explicitly ``true`` every request here is refused with ``400
    unsupported_option`` - the facade neither pretends to answer synchronously
    nor quietly falls back to async, because a client that asked for a
    synchronous transcript and received a queued Job would be reading a
    different contract than the one it requested.

    Errors use the facade envelope (PRD section 4), never an OpenAI-shaped error
    object.

    ``file`` is declared here as well as in ``_intake`` only so FastAPI parses
    the multipart body; the shared implementation re-reads it from
    ``request._form`` like the canonical route does.
    """
    deps = request.app.state.deps
    form = request._form  # parsed by FastAPI for the declared Form/File fields
    if getattr(deps.settings, "openai_sync_mode", "async") != "sync":
        return _intake(
            request=request,
            deps=deps,
            upload=_form_value(form, "file"),
            form=form,
            job_namespace="tr_",
            openai=True,
        )

    from stt_hub.server.app import wait_for_openai_result

    try:
        options = openai_compat.parse_openai_options(form, sync_enabled=False)
    except openai_compat.OpenAICompatibilityError as exc:
        raise ApiError(exc.code, exc.message) from exc
    row = _intake(
        request=request,
        deps=deps,
        upload=_form_value(form, "file"),
        form=form,
        job_namespace="tr_",
        openai=True,
        return_row=True,
    )
    if not isinstance(row, dict):
        raise ApiError("internal_error", "synchronous intake did not return a Job")
    return wait_for_openai_result(
        request,
        deps=deps,
        row=row,
        response_format=options.response_format,
    )


@router.post(SPEECH_TO_TEXT_PATH)
def create_speech_to_text(
    request: Request,
    file: UploadFile = File(...),  # noqa: A002 - the public wire field name
    model: str | None = Form(None),
    language: str | None = Form(None),
    response_format: str | None = Form(None),
    timestamp_level: str | None = Form(None),
    stream: str | None = Form(None),
    diarize: str | None = Form(None),
    min_speakers: str | None = Form(None),
    max_speakers: str | None = Form(None),
    metadata: str | None = Form(None),
    client: dict[str, Any] = Depends(auth_module.require_client),
) -> JSONResponse:
    """J10 MiniMax-style synchronous ``verbose_json`` compatibility profile.

    The request is first accepted by the canonical async intake.  This route
    then waits for a bounded period and maps the durable canonical result into
    the response shape already parsed by PlugScribe.  A timeout, disconnect or
    unavailable execution plane never cancels or fails the accepted Job.
    """

    from stt_hub.server.app import wait_for_speech_result

    deps = request.app.state.deps
    form = request._form  # parsed by FastAPI for the declared multipart fields
    try:
        normalized, _profile = speech_compat.normalise_speech_form(form)
    except speech_compat.SpeechCompatibilityError as exc:
        raise speech_compat.unsupported_profile_error(exc) from exc
    row = _intake(
        request=request,
        deps=deps,
        upload=_form_value(normalized, "file"),
        form=normalized,
        job_namespace="tr_",
        require_model=True,
        return_row=True,
    )
    if not isinstance(row, dict):  # pragma: no cover - defensive typing guard
        raise ApiError("internal_error", "synchronous intake did not return a Job")
    return wait_for_speech_result(request, deps=deps, row=row)


@router.post(FROM_URL_PATH)
def create_transcription_from_url(
    request: Request,
    body: dict[str, Any],
    client: dict[str, Any] = Depends(auth_module.require_client),
) -> JSONResponse:
    """``POST /v1/transcriptions/from-url``: JSON URL source, always ``202``.

    The body is ``{"source": {"type": "url", "url": "..."}, "model": ...,
    "language": ..., "diarize": ..., "min_speakers": ..., "max_speakers": ...,
    "metadata": ...}``.

    The facade **relays** the bytes into its own storage and submits a
    facade-managed source. It never forwards the client's URL to the execution
    plane: M1 does not assume the upstream accepts an arbitrary URL, which is
    exactly the caution PRD section 4.2 requires.

    Only allowlisted hosts are accepted, every resolved address must be publicly
    routable, and redirects are followed at most three times with the full set of
    checks reapplied to each hop. The response is the canonical Job; the source
    block reports the host and the stored digest, never the URL.

    Declared with ``def`` like every other facade route, so the blocking relay
    and the SQLite calls run in AnyIO's thread pool rather than on the event
    loop.
    """
    deps = request.app.state.deps
    return _from_url(request=request, deps=deps, body=body)


# --------------------------------------------------------------------------- #
# Garage object source intake (WP3 part 2, PRD section 4.2)
# --------------------------------------------------------------------------- #
#
# Ordering is the same decision order as the URL channel, with one extra step
# that only exists in ``relay`` mode:
#
#   1. authenticate, validate the JSON body, the ``source`` object and the
#      options - nothing here touches the network or the disk;
#   2. check that Garage is configured at all (503 when it is not);
#   3. compute the fingerprint from the request alone (pure, no I/O);
#   4. if a key was supplied, one **read-only** lookup: a replay returns the same
#      Job, a conflict returns 409 - both **without** presigning or downloading
#      anything;
#   5. only when a new job is really needed: presign + (relay mode only) download;
#   6. ``create_job`` (one short transaction, job + outbox together).
#
# ``passthrough`` never reaches step 5's download half, which is what makes the
# default mode free of any object transfer and what the e2e test asserts by
# checking that the storage tree holds no input file.


def parse_object_source(
    body: Mapping[str, Any],
    *,
    configured_bucket: str | None,
) -> dict[str, Any]:
    """Validate a from-object request body and return the object identity.

    Performs no I/O and no presigning: this is the "step 2" gate that a request
    must pass before anything is signed or fetched. See
    :func:`stt_hub.source_adapters.validate_garage_object` for the exact rules;
    as there, no refusal ever echoes the bucket, the key or the version id.
    """
    source = _source_object(body)
    if "type" not in source:
        raise _invalid("source.type is required")
    source_type = source["type"]
    if not isinstance(source_type, str) or source_type.strip().lower() != "garage":
        raise _invalid("source.type must be 'garage'")
    try:
        return source_adapters.validate_garage_object(
            source, configured_bucket=configured_bucket
        )
    except source_adapters.GarageNotConfiguredError as exc:
        # The route checks configuration before this point; reaching here means
        # the bucket is unset, which is the same deployment state.
        raise _garage_not_configured(str(exc)) from exc
    except source_adapters.InvalidSourceError as exc:
        raise _invalid(str(exc)) from exc


def _garage_not_configured(message: str) -> ApiError:
    """The deployment-state error for an unusable Garage configuration.

    The code is ``upstream_unavailable`` but the status is **503**, not the
    code's 502 default: 502 means "a gateway got a bad answer from an upstream",
    while this is "the facade cannot serve this capability at all because an
    operator has not configured it". 503 (plus ``retryable=true`` and
    ``Retry-After``) is what a client, a proxy and a load balancer all act on
    correctly for that situation, and it is the same status
    :func:`stt_hub.server.errors.map_store_error` already uses for "this
    deployment's critical dependency is not usable". ``ApiError`` supports an
    explicit ``status_code`` for exactly this reason, so no second error path or
    new code is introduced.
    """
    return ApiError(
        "upstream_unavailable",
        message,
        status_code=503,
        retryable=True,
        headers={"Retry-After": GARAGE_RETRY_AFTER_SECONDS},
    )


def _garage_presigner(deps: Any) -> Any:
    """The presigner for this deployment, or ``None`` when it is unusable.

    Read from ``deps.garage_presigner`` first: that slot is the injection seam
    (``None`` in production, a fake in tests) and exists so the Garage channel can
    be exercised without credentials and without a signing implementation. When it
    is ``None`` the production presigner is built from settings, and a credential
    that the signer refuses becomes ``None`` here - the caller then answers the
    documented ``503``.
    """
    injected = getattr(deps, "garage_presigner", None)
    if injected is not None:
        return injected
    settings = deps.settings
    if not settings.garage_configured:
        return None
    try:
        return source_adapters.make_presigner(
            endpoint=settings.garage_endpoint,
            region=settings.garage_region,
            access_key=settings.garage_access_key,
            secret_key=settings.garage_secret_key,
            session_token=settings.garage_session_token,
            path_style=settings.garage_path_style,
        )
    except Exception:  # pragma: no cover - a misconfigured endpoint/credential
        return None


def _fetch_garage_to_storage(
    *, identity: Mapping[str, Any], deps: Any, job_id: str
) -> source_adapters.GarageObjectResult:
    """Run the Garage channel, mapping adapter failures onto public errors.

    The mapping is the PRD section 8 contract: an unreachable object store is
    ``502 source_unreachable`` (retryable), an over-sized object is ``413
    payload_too_large``, a facade-side failure is ``503 upstream_unavailable``,
    and a storage failure is ``507 storage_full``.

    ``400 invalid_request`` cannot originate here: the identity was validated by
    :func:`parse_object_source` before this call, and nothing on this path can be
    changed by a later request field.
    """
    settings = deps.settings
    try:
        return source_adapters.fetch_garage_object(
            identity=identity,
            storage_root=deps.storage_root,
            job_id=job_id,
            mode=settings.garage_mode,
            endpoint=settings.garage_endpoint,
            presign=_garage_presigner(deps),
            presign_ttl_seconds=settings.garage_presign_ttl_seconds,
            max_bytes=settings.max_url_bytes,
            connect_timeout=settings.source_connect_timeout_seconds,
            total_timeout=settings.source_timeout_seconds,
            client=getattr(deps, "source_client", None),
        )
    except source_adapters.GaragePresignError as exc:
        # A facade-side signing failure is the same "this deployment cannot serve
        # the capability right now" answer, so it shares 503 and the same hint.
        raise _garage_not_configured(str(exc)) from exc
    except source_adapters.PayloadTooLargeError as exc:
        raise ApiError("payload_too_large", str(exc)) from exc
    except source_adapters.FetchFailedError as exc:
        raise ApiError("source_unreachable", str(exc)) from exc
    except source_adapters.InvalidSourceError as exc:
        raise _invalid(str(exc)) from exc
    except source_adapters.StorageWriteError as exc:
        raise ApiError("storage_full", "storage is not writable") from exc


def _garage_replay_matches(
    existing: Mapping[str, Any],
    *,
    options: "Options",
    identity: Mapping[str, Any],
) -> bool:
    """True only when ``existing`` is provably the job this object request means.

    A Garage identity is ``(bucket, key, version_id)`` and is derived entirely
    from the request, so - exactly as for a URL source - the proof needs no bytes
    at all:

    1. the stored model/language/diarize/speaker bounds must match;
    2. the stored metadata must match;
    3. the stored row must be a ``garage`` source whose locator carries the *same*
       identity (a cheap guard that the row is even the right kind of source);
    4. the stored row's fingerprint, rebuilt through
       :func:`stt_hub.source_adapters.garage_object_identity`, must reproduce
       ``existing["request_fingerprint"]`` exactly.

    Step 4 is the formal check. Steps 1-3 only avoid recomputing a fingerprint
    for an obvious mismatch, and because the comparison is against the *stored*
    fingerprint - not against a value recomputed from request-side state alone -
    any business field this function fails to model still falls through to the
    store's conflict path instead of producing a wrong 202.
    """
    if existing.get("model") != options.model:
        return False
    if existing.get("language") != options.language:
        return False
    if bool(existing.get("diarize")) != options.diarize:
        return False
    if existing.get("min_speakers") != options.min_speakers:
        return False
    if existing.get("max_speakers") != options.max_speakers:
        return False
    if existing.get("source_type") != source_adapters.GARAGE_SOURCE_TYPE:
        return False

    stored_locator = _stored_locator(existing)
    if stored_locator is None:  # pragma: no cover - corrupt row
        return False
    for field in ("bucket", "key", "version_id"):
        if stored_locator.get(field) != identity.get(field):
            return False

    stored_metadata = _stored_metadata(existing)
    if stored_metadata is None:  # pragma: no cover - corrupt row
        return False
    if stored_metadata != options.metadata:
        return False

    expected = request_fingerprint(
        source_type=source_adapters.GARAGE_SOURCE_TYPE,
        source_identity=source_adapters.garage_object_identity(stored_locator),
        model=options.model,
        language=options.language,
        diarize=options.diarize,
        min_speakers=options.min_speakers,
        max_speakers=options.max_speakers,
        metadata=stored_metadata,
    )
    return existing.get("request_fingerprint") == expected


def _stored_locator(existing: Mapping[str, Any]) -> dict[str, Any] | None:
    """The job's source locator as a mapping, or ``None`` when unreadable."""
    raw = existing.get("source_locator_json")
    if isinstance(raw, str) and raw:
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if isinstance(parsed, dict):
            return parsed
    return None


def _stored_metadata(existing: Mapping[str, Any]) -> dict[str, Any] | None:
    """The job's metadata as a mapping, or ``None`` when unreadable."""
    raw = existing.get("metadata_json")
    if isinstance(raw, str) and raw:
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if isinstance(parsed, dict):
            return parsed
    return {}


def _from_object(
    *,
    request: Request,
    deps: Any,
    body: Mapping[str, Any],
) -> JSONResponse:
    """Shared implementation of ``POST /v1/transcriptions/from-object``."""
    payload = _json_body(body)
    options = parse_options(
        payload,
        default_model=deps.settings.default_model,
        idempotency_key_header=request.headers.get(IDEMPOTENCY_HEADER),
    )

    # Step 2 of the Garage rules: an unconfigured deployment answers the frozen
    # 503 *before* the request is parsed any further. "Not configured" is a
    # deployment state, so it is retryable and says so; the message names the
    # missing setting and never a value.
    if not deps.settings.garage_configured:
        raise _garage_not_configured(
            "garage source is not configured on this facade"
        )

    # High-water refusal before the object identity is even validated further:
    # the only mode that writes to facade storage is ``relay``, but the
    # passthrough mode still creates a job whose upstream fetch will cost the
    # client nothing and the facade nothing - so the check is applied uniformly
    # rather than making the answer depend on a configuration switch a client
    # cannot see.
    _enforce_storage_high_water(deps)

    identity = parse_object_source(
        payload, configured_bucket=deps.settings.garage_bucket
    )

    client_id = auth_module.client_id_of(request)
    database = deps.database
    metadata_json = json.dumps(
        options.metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )

    fingerprint = request_fingerprint(
        source_type=source_adapters.GARAGE_SOURCE_TYPE,
        source_identity=source_adapters.garage_object_identity(identity),
        model=options.model,
        language=options.language,
        diarize=options.diarize,
        min_speakers=options.min_speakers,
        max_speakers=options.max_speakers,
        metadata=options.metadata,
    )

    # Step 4: one short read. A replay answers 202 with the same Job; any other
    # stored row under this key answers 409. Both happen *before* the presigner is
    # asked for anything, so a conflicting request neither signs nor downloads.
    if options.idempotency_key is not None:
        existing = database.find_job_by_idempotency_key(
            client_id, options.idempotency_key
        )
        if existing is not None:
            if _garage_replay_matches(existing, options=options, identity=identity):
                return _created(request, existing, deps=deps)
            raise ApiError("idempotency_conflict")

    job_id = "tr_" + _new_job_suffix()
    served = _fetch_garage_to_storage(identity=identity, deps=deps, job_id=job_id)

    command_id = exec_store.new_command_id()
    try:
        accepted = exec_store.accept_command(
            database,
            client_id=client_id,
            source_type=source_adapters.GARAGE_SOURCE_TYPE,
            source_locator_json=json.dumps(served.locator(), sort_keys=True),
            model=options.model,
            metadata_json=metadata_json,
            required_capabilities=_command_capabilities(options),
            outbox_payload_json=_command_payload_json(
                command_id=command_id,
                job_id=job_id,
                options=options,
                source_type=source_adapters.GARAGE_SOURCE_TYPE,
            ),
            command_id=command_id,
            filename=served.filename_hint,
            size_bytes=served.size_bytes,
            input_sha256=served.sha256,
            language=options.language,
            diarize=options.diarize,
            min_speakers=options.min_speakers,
            max_speakers=options.max_speakers,
            idempotency_key=options.idempotency_key,
            request_fingerprint=fingerprint,
            job_id=job_id,
        )
        row = accepted["job"]
    except store.IdempotencyConflictError:
        # Same key, different request: the store rolled back, so a relayed input
        # belongs to no job and must not survive the refusal.
        if served.downloaded:
            _remove_stored_input(deps, served)
        raise
    except BaseException:
        if served.downloaded:
            _remove_stored_input(deps, served)
        raise

    if row["id"] != job_id and served.downloaded:
        # A concurrent writer won the idempotent race; our download is an orphan.
        _remove_stored_input(deps, served)
    return _created(request, row, deps=deps)


@router.post(FROM_OBJECT_PATH)
def create_transcription_from_object(
    request: Request,
    body: dict[str, Any],
    client: dict[str, Any] = Depends(auth_module.require_client),
) -> JSONResponse:
    """``POST /v1/transcriptions/from-object``: JSON Garage object source.

    The body is ``{"source": {"type": "garage", "bucket": ..., "key": ...,
    "version_id": ...}, "model": ..., "language": ..., "diarize": ...,
    "min_speakers": ..., "max_speakers": ..., "metadata": ...}``. ``bucket``
    must be the bucket this facade is configured to read and ``version_id`` is
    optional; the response is the canonical Job with ``202``.

    In the default configuration the facade **downloads nothing**. It records the
    object's identity (bucket, key and version) and the dispatcher presigns a
    short-lived URL for it when the job is submitted upstream. The facade falls
    back to downloading the object itself only when it is configured to
    (``STT_HUB_GARAGE_MODE=relay``), and that download goes to the configured
    endpoint host only - never to an address a client named.

    An unconfigured Garage answers ``503 upstream_unavailable``: the request is
    well formed and would succeed once the deployment is configured, so it is
    retryable rather than a client error.

    Declared with ``def`` like every other facade route, so the blocking relay
    (relay mode only) and the SQLite calls run in AnyIO's thread pool rather than
    on the event loop.
    """
    deps = request.app.state.deps
    return _from_object(request=request, deps=deps, body=body)
