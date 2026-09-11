"""Create-intake routes: ``POST /v1/transcriptions`` and
``POST /v1/audio/transcriptions`` (PRD sections 4.1, 4.2, 4.4 and 5; A04/A06/A07).

Both entry points share **one** intake implementation. A second, parallel copy
of "validate → spool → fingerprint → create job" is exactly how an idempotency
or payload-limit rule drifts between two surfaces, so the OpenAI-compatible
route differs only in which form fields it accepts.

Ordering is part of the contract:

1. authenticate, resolve the route, validate the form and the
   ``Idempotency-Key`` header;
2. if a key was supplied, read ``(client_id, key)`` once to short-circuit a
   replay - this read holds the store lock for one query and touches no file;
3. stream the upload to durable storage (no lock held, no transaction open);
4. compute the fingerprint from the *stored* identity;
5. create job + outbox command in one short transaction.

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
from dataclasses import dataclass
from typing import Any, Mapping

from fastapi import APIRouter, Depends, File, Form, Request, UploadFile
from fastapi.responses import JSONResponse

from stt_hub import source_adapters
from stt_hub.idempotency import (
    IDEMPOTENCY_KEY_MAX_CHARS,
    request_fingerprint,
    upload_source_identity,
    validate_idempotency_key,
)
from stt_hub.server import auth as auth_module
from stt_hub.server import db as store
from stt_hub.server.errors import ApiError

__all__ = ["CANONICAL_CREATE_PATH", "OPENAI_CREATE_PATH", "router"]

#: Canonical create entry point (PRD section 4.2).
CANONICAL_CREATE_PATH = "/v1/transcriptions"

#: OpenAI-compatible **asynchronous** entry point (PRD section 4.4).
OPENAI_CREATE_PATH = "/v1/audio/transcriptions"

#: Header carrying the idempotency key. Case-insensitive on the wire (HTTP), so
#: it is read through Starlette's header mapping.
IDEMPOTENCY_HEADER = "Idempotency-Key"

#: Outbox command kind for a new job (PRD section 6: outbox and job in one
#: transaction; the dispatcher consumes it in WP5).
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
    if not isinstance(value, str):
        raise _invalid("metadata must be a JSON object")
    text = value.strip()
    if not text:
        return {}
    if len(text.encode("utf-8")) > MAX_METADATA_BYTES:
        raise _invalid("metadata is too large")
    try:
        parsed = json.loads(text)
    except (ValueError, TypeError) as exc:
        raise _invalid("metadata must be a JSON object") from exc
    if not isinstance(parsed, dict):
        raise _invalid("metadata must be a JSON object")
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


def _dispatch_payload(
    *,
    job_id: str,
    rel_path: str,
    options: Options,
    size_bytes: int,
    sha256: str,
) -> str:
    """Canonical outbox command for a new job.

    It carries the facade's own job id and the *relative* storage locator - the
    dispatcher (WP5) decides how to present the source upstream. No absolute
    path, no upstream credential and no client filename is part of it.
    """
    return json.dumps(
        {
            "job_id": job_id,
            "kind": OUTBOX_KIND_SUBMIT,
            "source": {"type": "upload", "rel_path": rel_path},
            "model": options.model,
            "language": options.language,
            "diarize": options.diarize,
            "min_speakers": options.min_speakers,
            "max_speakers": options.max_speakers,
            "size_bytes": size_bytes,
            "sha256": sha256,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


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
) -> JSONResponse:
    """Shared create path for both upload entry points.

    Returns the ``202`` response with the canonical Job document. See the module
    docstring for the ordering guarantees.
    """
    from stt_hub.server.app import _job_view  # local import: app imports this module

    if upload is None or isinstance(upload, str):
        raise _invalid("file is required")
    if not getattr(upload, "filename", None):
        # A file part without a filename is not a file upload. The name itself
        # is only metadata, but its absence means the client sent a field.
        raise _invalid("file must be uploaded as a file part")

    options = parse_options(
        form,
        default_model=deps.settings.default_model,
        idempotency_key_header=request.headers.get(IDEMPOTENCY_HEADER),
        require_model=require_model,
    )
    client_id = auth_module.client_id_of(request)
    database = deps.database

    filename = upload.filename
    metadata_json = json.dumps(
        options.metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=False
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
            return _created(request, existing)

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

    try:
        row = database.create_job(
            client_id=client_id,
            source_type="upload",
            source_locator_json=json.dumps(stored.locator(), sort_keys=True),
            model=options.model,
            metadata_json=metadata_json,
            outbox_kind=OUTBOX_KIND_SUBMIT,
            outbox_payload_json=_dispatch_payload(
                job_id=job_id,
                rel_path=stored.relative_path,
                options=options,
                size_bytes=stored.size_bytes,
                sha256=stored.sha256,
            ),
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
    return _created(request, row)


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


def _remove_stored_input(deps: Any, stored: source_adapters.UploadResult) -> None:
    """Delete a committed input that ended up not being referenced by a job."""
    target = deps.storage_root / stored.relative_path
    try:
        target.unlink()
    except OSError:
        pass
    directory = target.parent
    try:
        directory.rmdir()
    except OSError:
        pass


def _new_job_suffix() -> str:
    """Lowercase hex suffix for a canonical job id (``contracts.new_job_id``)."""
    import uuid

    return uuid.uuid4().hex


def _created(request: Request, row: Mapping[str, Any]) -> JSONResponse:
    """Render a ``202`` create response: the canonical Job, nothing else."""
    from stt_hub.server.app import _job_view

    return JSONResponse(status_code=202, content=_job_view(dict(row), request))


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
    client: dict[str, Any] = Depends(auth_module.require_client),
) -> JSONResponse:
    """``POST /v1/audio/transcriptions``: OpenAI-compatible **asynchronous** entry.

    This work package accepts exactly ``file``, ``model``, ``language`` and
    ``diarize``. ``response_format``, ``timestamp_granularities[]`` and the
    ``char`` rejection are WP6, together with the ``STT_OPENAI_SYNC_ENABLED``
    synchronous wait (which is Extended). Until then an unknown field is ignored
    rather than honoured, which is why no OpenAI-shaped request can change the
    response: the answer is always a canonical Job with ``status=queued``.

    Errors use the facade envelope (PRD section 4), never an OpenAI-shaped error
    object.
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
