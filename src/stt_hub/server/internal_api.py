"""Internal Worker HTTP v1 (J4): the Server side of the execution protocol.

Scope: ``docs/program/execution-plan.md`` J4, ``docs/program/contracts.md``
C03/C04/C05, ``docs/program/protocol-v1.md`` sections 3/3.1/4/5/6/7/8/9/11/12,
``docs/program/schema-design.md`` sections 3.2/3.4/4/5.

What this module is
-------------------

* **The authenticated internal surface**, mounted at ``/internal/v1``: ``begin``,
  ``source``, ``progress``, ``result-artifact``, ``complete``, ``fail``, the
  observation-only ``worker/status`` heartbeat and the crash-recovery
  ``GET /commands/{command_id}``. It is *not* public v1 and never appears in the
  public OpenAPI contract.
* **A thin protocol layer over the J2 store.** Every canonical decision -
  attempt creation/supersede/idempotency, currentness, result commit, durable
  failure, exhaustion settlement, Worker observation - is a call into
  ``execution_store``. This module validates wire shape, authenticates, maps
  store outcomes to the frozen internal error codes of protocol-v1 section 6 and
  never keeps a second copy of the state machine.
* **Observation separated from authorization.** ``worker/status`` writes only
  ``worker_observations`` (``last_seen_at`` and the reported facts) through
  ``record_worker_observation``. It grants no attempt authorization, renews no
  broker delivery, changes no Job/command/attempt state and is never a reason to
  ACK or NAK (protocol-v1 section 3.1) - which is also why the ``reported_progress``
  field of that body is accepted and **not** written into ``attempts``: attempt
  progress is the ``progress`` route's job (section 12).

H1 (J1 section 2 / schema-design section 9.1) is unchanged by this module:
mounting the internal routes activates nothing. No JetStream publisher is
started, the public create path still writes ``kind='submit'`` and readiness is
untouched - the J5 atomic cutover is what changes any of that.

Safety: every response body and log line carries ids, states, counts, hashes and
fixed reason tokens only. Source locators, tokens, payload bytes, private paths
and transcript text never appear in an error, a log line or a metric.
"""

from __future__ import annotations

import functools
import hashlib
import hmac
import json
import logging
import re
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping

import anyio
from fastapi import APIRouter, FastAPI, Request
from fastapi.responses import JSONResponse

from stt_hub import contracts as c
from stt_hub.server import db as store
from stt_hub.server import execution_store as exec_store
from stt_hub.server.auth import hash_token
from stt_hub.server.errors import REQUEST_ID_HEADER, request_id_of

__all__ = [
    "INTERNAL_BASE",
    "PROTOCOL_VERSION",
    "WORKER_ID_HEADER",
    "PROTOCOL_VERSION_HEADER",
    "SMALL_JSON_MAX_BYTES",
    "INTERNAL_ERROR_CODES",
    "STATUS_FOR_INTERNAL_CODE",
    "InternalApiError",
    "router",
    "install_internal_api",
]

logger = logging.getLogger("stt_hub.server.internal")

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

#: Base path of the internal Worker surface (protocol-v1 section 3).
INTERNAL_BASE = "/internal/v1"

PROTOCOL_VERSION = exec_store.PROTOCOL_VERSION
COMMAND_SCHEMA = exec_store.COMMAND_SCHEMA

#: Request headers carrying the Worker identity and the negotiated version.
WORKER_ID_HEADER = "X-Worker-Id"
PROTOCOL_VERSION_HEADER = "X-Protocol-Version"

#: ``progress``/``worker/status`` body ceiling (protocol-v1 section 3). They are
#: small observation documents; a larger body is a caller bug, not a big result.
SMALL_JSON_MAX_BYTES = 8192

#: The frozen internal error vocabulary (protocol-v1 section 6). Deliberately
#: *not* ``contracts.ERROR_CODES``: an internal code must never be rendered by
#: the public envelope, and the public vocabulary must never grow an internal
#: name.
INTERNAL_ERROR_CODES = frozenset(
    {
        "unauthorized",
        "version_unsupported",
        "capability_unsupported",
        "invalid_payload",
        "stale_attempt",
        "terminal_job",
        "already_accepted",
        "conflict_result",
        "source_unavailable",
        "broker_pressure",
        "internal_error",
    }
)

#: HTTP status per internal code. ``invalid_payload`` is 400 as the table says;
#: an over-budget body is the same *code* with 413, because the code is what the
#: Worker's ACK/NAK table is keyed on and the status is the honest HTTP answer.
STATUS_FOR_INTERNAL_CODE = {
    "unauthorized": 401,
    "version_unsupported": 400,
    "capability_unsupported": 400,
    "invalid_payload": 400,
    "stale_attempt": 409,
    "terminal_job": 409,
    "conflict_result": 409,
    "source_unavailable": 409,
    "broker_pressure": 503,
    "internal_error": 500,
}

#: Fixed, non-leaking messages. The internal surface never echoes a submitted
#: value (not even an id) back with the reason.
_MESSAGES = {
    "unauthorized": "worker authentication required",
    "version_unsupported": "protocol version is not supported",
    "capability_unsupported": "worker does not support a required capability",
    "invalid_payload": "invalid internal request payload",
    "stale_attempt": "attempt is not current",
    "terminal_job": "job is already terminal",
    "conflict_result": "accepted result differs from the submitted result",
    "source_unavailable": "source authorization is unavailable",
    "broker_pressure": "request cannot be accepted right now",
    "internal_error": "internal error",
}

_WORKER_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_INCARNATION_RE = re.compile(r"^inc_[0-9a-f]{32}$")
_START_REQUEST_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_COMMAND_ID_RE = re.compile(r"^cmd_[0-9a-f]{32}$")
_JOB_ID_RE = re.compile(r"^tr_[0-9a-f]{32}$")
_ARTIFACT_ID_RE = re.compile(r"^art_[0-9a-f]{32}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

#: Canonical result v1 is closed on both levels (``tests/contracts/fixtures/
#: program/result-v1.schema.json``): unknown top-level or segment keys are a
#: caller bug, not a forward-compatibility hint.
_RESULT_KEYS = frozenset(
    {
        "text",
        "language",
        "segments",
        "alignment_precision",
        "backend",
        "model",
        "schema_version",
    }
)
_SEGMENT_KEYS = frozenset({"text", "start", "end", "speaker"})
_REQUIRED_RESULT_KEYS = _RESULT_KEYS
_REQUIRED_SEGMENT_KEYS = frozenset({"text", "speaker"})

#: Worker phase vocabulary (protocol-v1 section 3.1, 004 CHECK domain).
_PHASES = exec_store.WORKER_PHASES

#: Capability vocabulary the Worker may report. ``models`` is the one extra key;
#: anything else is refused rather than stored as an unknown capability.
_CAPABILITY_KEYS = ("word_timestamps", "diarization", "models")

#: Local (Worker-side) failure classes the ``fail`` route durably settles. These
#: are the permanent outcomes of protocol-v1 sections 9/11; everything else is
#: transient and must not become canonical state, so ``fail`` answers "retry"
#: instead of writing (the Worker then NAKs with a delay).
_PERMANENT_FAILURE_CLASSES = frozenset(
    {
        "unsupported_option",
        "capability_unsupported",
        "invalid_input",
        "source_unavailable",
        "model_load_failed",
    }
)

#: The exhaustion report (protocol-v1 section 9). Settled through the store's
#: ``settle_exhausted``, never through the permanent-failure path.
_EXHAUSTION_CLASS = "delivery_exhausted"

#: Public error envelope code used for a durable internal failure. The internal
#: reason stays in the Worker's report; the public Job carries the frozen
#: vocabulary.
_PUBLIC_CODE_FOR_FAILURE = {
    "unsupported_option": "unsupported_option",
    "capability_unsupported": "unsupported_option",
    "invalid_input": "invalid_request",
    "source_unavailable": "source_unreachable",
    "model_load_failed": "upstream_failed",
}


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #


class InternalApiError(Exception):
    """One internal failure, rendered with the frozen internal vocabulary.

    ``extra`` is merged into the response body so an action-oriented answer can
    carry the facts the Worker's ACK/NAK decision needs (the Job/command state,
    the ``action`` the beginning of a request already produced, the unsupported
    capability names). Only fixed tokens and ids may be put there.
    """

    def __init__(
        self,
        code: str,
        *,
        status_code: int | None = None,
        message: str | None = None,
        retryable: bool = False,
        extra: Mapping[str, Any] | None = None,
    ) -> None:
        if code not in INTERNAL_ERROR_CODES:
            raise ValueError(f"unknown internal error code: {code!r}")
        self.code = code
        self.status_code = (
            STATUS_FOR_INTERNAL_CODE.get(code, 500) if status_code is None else int(status_code)
        )
        self.message = message or _MESSAGES.get(code, "internal error")
        self.retryable = bool(retryable)
        self.extra = dict(extra or {})
        super().__init__(f"{code}: {self.message}")


def _error_body(request: Request, error: InternalApiError) -> dict[str, Any]:
    """The internal error envelope. Same shape as the public one, own codes."""
    body: dict[str, Any] = {
        "error": {
            "code": error.code,
            "message": error.message,
            "retryable": error.retryable,
            "request_id": request_id_of(request),
        }
    }
    body.update(error.extra)
    return body


def install_internal_error_handlers(app: FastAPI) -> None:
    """Register the internal error renderer before the public catch-all.

    Starlette resolves a handler by walking the exception's MRO, so registering
    :class:`InternalApiError` on the app is enough to keep internal codes out of
    ``contracts.error_envelope`` (whose vocabulary they deliberately are not
    part of) and to keep the public ``Exception`` handler out of this path.
    """

    @app.exception_handler(InternalApiError)
    async def _internal_error(request: Request, exc: InternalApiError) -> JSONResponse:
        logger.info(
            "internal.request_refused code=%s status=%s route=%s request_id=%s",
            exc.code,
            exc.status_code,
            getattr(request.state, "route_template", "unknown"),
            request_id_of(request),
        )
        return JSONResponse(
            status_code=exc.status_code,
            content=_error_body(request, exc),
            headers={
                REQUEST_ID_HEADER: request_id_of(request),
                "X-Internal-Error": exc.code,
            },
        )


# --------------------------------------------------------------------------- #
# Request plumbing
# --------------------------------------------------------------------------- #


def _settings(request: Request) -> Any:
    settings = getattr(request.app.state, "settings", None)
    if settings is None:  # pragma: no cover - create_app always sets it
        raise InternalApiError("internal_error")
    return settings


def _database(request: Request) -> store.Database:
    database = getattr(request.app.state, "database", None)
    if database is None:  # pragma: no cover - create_app always sets it
        raise InternalApiError("internal_error")
    return database


def _file_store(request: Request) -> exec_store.ResultFileStore:
    file_store = getattr(request.app.state, "internal_file_store", None)
    if file_store is None:  # pragma: no cover - install_internal_api sets it
        file_store = exec_store.ResultFileStore(_settings(request).storage_dir)
    return file_store


def authorize_worker(request: Request) -> str:
    """Authenticate the Worker and check the negotiated protocol version.

    Order is deliberate: identity first, version second. An unauthenticated
    caller learns nothing about which protocol versions this Server speaks.
    The token is hashed immediately and compared hash-to-hash with
    :func:`hmac.compare_digest`; an unconfigured ``worker_token`` refuses
    everything (fail closed) instead of accepting any bearer value.

    Scope separation (protocol-v1 section 3) is structural: this function only
    ever looks at the configured Worker identity/secret, so a client credential
    cannot open ``/internal/*`` - and the reverse direction is handled by the
    public routes, which only consult ``clients``.
    """
    settings = _settings(request)
    expected_id = getattr(settings, "worker_id", None)
    expected_token = getattr(settings, "worker_token", None)
    presented_id = request.headers.get(WORKER_ID_HEADER)
    if (
        not isinstance(expected_id, str)
        or not expected_id
        or not isinstance(expected_token, str)
        or not expected_token
    ):
        raise InternalApiError("unauthorized")
    if not isinstance(presented_id, str) or not _WORKER_ID_RE.match(presented_id):
        raise InternalApiError("unauthorized")
    if not hmac.compare_digest(presented_id, expected_id):
        raise InternalApiError("unauthorized")
    authorization = request.headers.get("authorization")
    token_hash = _token_hash(authorization)
    if token_hash is None:
        raise InternalApiError("unauthorized")
    if not hmac.compare_digest(token_hash, hash_token(expected_token)):
        raise InternalApiError("unauthorized")

    version = request.headers.get(PROTOCOL_VERSION_HEADER)
    if version != PROTOCOL_VERSION:
        raise InternalApiError("version_unsupported")
    return expected_id


def _token_hash(authorization: Any) -> str | None:
    """``sha256`` of a bearer credential, or ``None`` when unusable."""
    if not isinstance(authorization, str):
        return None
    scheme, separator, credentials = authorization.partition(" ")
    if not separator or scheme.lower() != "bearer":
        return None
    token = credentials.strip()
    if not token or len(token) > 4096:
        return None
    return hash_token(token)


async def _read_body(request: Request, *, max_bytes: int) -> bytes:
    """Read the body with a hard byte ceiling.

    The ceiling is enforced while the body is read, so an over-sized internal
    request is refused instead of being buffered. ``invalid_payload`` is the
    frozen code; 413 is the status.
    """
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > max_bytes:
            raise InternalApiError("invalid_payload", status_code=413)
        chunks.append(chunk)
    return b"".join(chunks)


async def _read_json(request: Request, *, max_bytes: int) -> dict[str, Any]:
    raw = await _read_body(request, max_bytes=max_bytes)
    if not raw:
        raise InternalApiError("invalid_payload")
    try:
        body = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise InternalApiError("invalid_payload") from exc
    if not isinstance(body, dict):
        raise InternalApiError("invalid_payload")
    if body.get("protocol_version") != PROTOCOL_VERSION:
        raise InternalApiError("version_unsupported")
    return body


async def _run_sync(function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Run a blocking store call off the event loop.

    Every canonical decision is a blocking SQLite transaction on the store's
    single connection; the rest of the application keeps that work off the event
    loop, and so does this surface.
    """
    return await anyio.to_thread.run_sync(functools.partial(function, *args, **kwargs))


# --------------------------------------------------------------------------- #
# Payload validation (shape only; the store owns the semantics)
# --------------------------------------------------------------------------- #


def _require_text(body: Mapping[str, Any], field: str, *, pattern: re.Pattern[str] | None = None) -> str:
    value = body.get(field)
    if not isinstance(value, str) or not value:
        raise InternalApiError("invalid_payload")
    if pattern is not None and not pattern.match(value):
        raise InternalApiError("invalid_payload")
    return value


def _require_broker_facts(body: Mapping[str, Any]) -> tuple[int, bool, str | None, str | None]:
    """``broker.*`` is mandatory at begin (protocol-v1 section 4).

    Missing facts are refused: they must never be read as "the same delivery".
    """
    broker = body.get("broker")
    if not isinstance(broker, Mapping):
        raise InternalApiError("invalid_payload")
    delivery_count = broker.get("delivery_count")
    redelivered = broker.get("redelivered")
    if isinstance(delivery_count, bool) or not isinstance(delivery_count, int) or delivery_count < 1:
        raise InternalApiError("invalid_payload")
    if not isinstance(redelivered, bool):
        raise InternalApiError("invalid_payload")
    stream = broker.get("stream")
    consumer = broker.get("consumer")
    if stream is not None and not isinstance(stream, str):
        raise InternalApiError("invalid_payload")
    if consumer is not None and not isinstance(consumer, str):
        raise InternalApiError("invalid_payload")
    return delivery_count, redelivered, stream, consumer


def _worker_capabilities(value: Any) -> tuple[list[str], dict[str, Any]]:
    """Normalize a Worker capabilities object.

    Returns ``(supported_names, stored_mapping)``. ``supported_names`` is what
    the J2 store's begin takes (the capabilities this Worker actually has), so
    the negotiation input and the stored observation are derived from one
    validated object instead of two parallel interpretations.
    """
    if value is None:
        return [], {}
    if not isinstance(value, Mapping):
        raise InternalApiError("invalid_payload")
    for key in value:
        if key not in _CAPABILITY_KEYS:
            raise InternalApiError("invalid_payload")
    names: list[str] = []
    for name in ("word_timestamps", "diarization"):
        flag = value.get(name, False)
        if not isinstance(flag, bool):
            raise InternalApiError("invalid_payload")
        if flag:
            names.append(name)
    models = value.get("models", [])
    if not isinstance(models, list) or any(not isinstance(item, str) or not item for item in models):
        raise InternalApiError("invalid_payload")
    stored = {
        "word_timestamps": bool(value.get("word_timestamps", False)),
        "diarization": bool(value.get("diarization", False)),
        "models": list(models),
    }
    return names, stored


def _validate_result(document: Any) -> str:
    """Validate a canonical result and return its canonical JSON text.

    Two layers, because they answer different questions: the closed key sets of
    the frozen ``result-v1`` schema (an unknown key is a caller bug) and
    :func:`contracts.validate_canonical_result` (the facade-owned canonical
    shape). Unknown timing stays unknown - nothing here invents ``start``/``end``
    or coerces ``null`` to ``0``.
    """
    if not isinstance(document, Mapping):
        raise InternalApiError("invalid_payload")
    keys = set(document)
    if not _REQUIRED_RESULT_KEYS <= keys or not keys <= _RESULT_KEYS:
        raise InternalApiError("invalid_payload")
    segments = document.get("segments")
    if not isinstance(segments, list):
        raise InternalApiError("invalid_payload")
    for segment in segments:
        if not isinstance(segment, Mapping):
            raise InternalApiError("invalid_payload")
        segment_keys = set(segment)
        if not _REQUIRED_SEGMENT_KEYS <= segment_keys or not segment_keys <= _SEGMENT_KEYS:
            raise InternalApiError("invalid_payload")
    try:
        normalized = c.validate_canonical_result(dict(document))
    except ValueError as exc:
        raise InternalApiError("invalid_payload") from exc
    return c.canonical_json(normalized)


# --------------------------------------------------------------------------- #
# Source authorization
# --------------------------------------------------------------------------- #


#: A safe error-category token (no path/URL/body): the permanent classes plus the
#: transient ones the Worker reports through status.
_SAFE_ERROR_CLASS = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def issue_source(request: Request, *, job: Mapping[str, Any], attempt_id: str) -> dict[str, Any] | None:
    """A short-lived, refreshable source authorization for ``attempt_id``.

    C04/protocol-v1 section 7: the authorization is generated at begin/when
    needed, is **never** queued, logged or written to the database, and carries
    a short expiry the Worker must respect. What is returned is an *identity*
    (kind + a hash of the server-owned locator) and an opaque one-time grant -
    never the locator itself, never a path, never a long-lived URL.

    J4 scope note (explicit handoff to J5): this route issues, expires and
    refreshes the grant; the byte-serving/presign endpoint that *consumes* it is
    the public source wiring of J5. A missing locator is the honest
    ``source_unavailable``.
    """
    locator = job.get("source_locator_json")
    if not isinstance(locator, str) or not locator:
        return None
    settings = _settings(request)
    ttl = float(getattr(settings, "source_grant_ttl_seconds", 300.0) or 300.0)
    moment = datetime.now(timezone.utc)
    expires_at = _iso(moment + timedelta(seconds=ttl))
    source_type = job.get("source_type")
    if source_type not in c.SOURCE_TYPES:
        source_type = "upload"
    size_bytes = job.get("size_bytes")
    return {
        "source_type": source_type,
        "attempt_id": attempt_id,
        "expires_at": expires_at,
        "identity": {
            "sha256": hashlib.sha256(locator.encode("utf-8")).hexdigest(),
            "size_bytes": size_bytes if isinstance(size_bytes, int) else None,
        },
        "authorization": {
            "scheme": "internal-worker",
            "token": secrets.token_hex(16),
            "expires_at": expires_at,
        },
    }


def _required_capabilities(database: store.Database, command_id: str) -> list[str]:
    command = exec_store.read_command(database, command_id)
    if command is None:  # pragma: no cover - begin already resolved the command
        return []
    raw = command.get("required_capabilities_json") or "[]"
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):  # pragma: no cover - CHECK json_valid guarantees this
        return []
    if not isinstance(parsed, list):
        return []
    return [item for item in parsed if isinstance(item, str)]


# --------------------------------------------------------------------------- #
# Response builders
# --------------------------------------------------------------------------- #


def _job_plane(database: store.Database, job_id: str | None) -> tuple[str | None, str | None]:
    if job_id is None:
        return None, None
    job = database.get_job(job_id)
    command = exec_store.read_command_for_job(database, job_id)
    return (
        str(job["status"]) if job is not None else None,
        str(command["state"]) if command is not None else None,
    )


def _outcome_body(
    database: store.Database, outcome: exec_store.ResultOutcome
) -> tuple[int, dict[str, Any]]:
    """Map a J2 ``ResultOutcome`` to an internal status + body."""
    job_state, command_state = _job_plane(database, outcome.job_id)
    if outcome.kind in {"accepted", "already_accepted"}:
        body: dict[str, Any] = {
            "action": "accepted" if outcome.kind == "accepted" else "already_accepted",
            "attempt_id": outcome.attempt_id,
            "job_state": job_state,
            "command_state": command_state,
        }
        if outcome.artifact_id is not None:
            body["artifact_id"] = outcome.artifact_id
        if outcome.sha256 is not None:
            body["sha256"] = outcome.sha256
        if outcome.size_bytes is not None:
            body["size_bytes"] = outcome.size_bytes
        return 200, body
    if outcome.kind == "exhausted":
        return 200, {
            "action": "accepted",
            "attempt_id": outcome.attempt_id,
            "job_state": job_state,
            "command_state": command_state,
        }
    if outcome.kind == "already_terminal":
        return 200, {
            "action": "skip",
            "attempt_id": outcome.attempt_id,
            "job_state": job_state,
            "command_state": command_state,
        }
    if outcome.kind == "failed":
        return 200, {
            "action": "accepted",
            "attempt_id": outcome.attempt_id,
            "job_state": job_state,
            "command_state": command_state,
        }
    if outcome.kind in {"stale_attempt", "terminal_job", "conflict_result"}:
        raise InternalApiError(
            outcome.kind,
            extra={
                "attempt_id": outcome.attempt_id,
                "job_state": job_state,
                "command_state": command_state,
            },
        )
    raise InternalApiError("internal_error")  # pragma: no cover - closed set


# --------------------------------------------------------------------------- #
# Routes
# --------------------------------------------------------------------------- #

#: ``include_in_schema=False`` is the executable form of protocol-v1 section 3's
#: "not part of public v1": the internal surface is mounted on the same
#: application but is advertised in no public OpenAPI document, so the public
#: contract (and the M1 route-set snapshot) is byte-for-byte what it was.
router = APIRouter(include_in_schema=False)


@router.post(f"{INTERNAL_BASE}/attempts/begin")
async def begin(request: Request) -> Any:
    """protocol-v1 section 4: the ONLY place an attempt is authorized/created."""
    worker_id = authorize_worker(request)
    body = await _read_json(request, max_bytes=int(_settings(request).internal_json_max_bytes))
    command_id = _require_text(body, "command_id", pattern=_COMMAND_ID_RE)
    job_id = _require_text(body, "job_id", pattern=_JOB_ID_RE)
    incarnation = _require_text(body, "incarnation", pattern=_INCARNATION_RE)
    start_request_id = _require_text(body, "start_request_id", pattern=_START_REQUEST_RE)
    submitted_worker = _require_text(body, "worker_id", pattern=_WORKER_ID_RE)
    if submitted_worker != worker_id:
        raise InternalApiError("invalid_payload")
    capabilities, _stored = _worker_capabilities(body.get("capabilities"))
    delivery_count, redelivered, stream, consumer = _require_broker_facts(body)

    database = _database(request)

    def work() -> dict[str, Any]:
        try:
            outcome = exec_store.begin_attempt(
                database,
                command_id=command_id,
                job_id=job_id,
                worker_id=worker_id,
                incarnation=incarnation,
                start_request_id=start_request_id,
                delivery_count=delivery_count,
                redelivered=redelivered,
                capabilities=capabilities,
                broker_stream=stream,
                broker_consumer=consumer,
            )
        except exec_store.AttemptIdentityReusedError as exc:
            raise InternalApiError(
                "invalid_payload",
                extra={"reason": "start_request_id_reused_for_other_command"},
            ) from exc
        except store.JobNotFoundError as exc:
            raise InternalApiError("invalid_payload") from exc
        except store.InvalidInputError as exc:
            raise InternalApiError("invalid_payload") from exc

        if outcome.action == "execute" and outcome.attempt_id is not None:
            unsupported = sorted(
                set(_required_capabilities(database, command_id)) - set(capabilities)
            )
            if unsupported:
                # protocol-v1 sections 6/11: a capability the Job needs and the
                # Worker does not have is a PERMANENT failure. The Server writes
                # the durable failure itself (through the J2 store, on the
                # attempt it just authorized) and answers with the terminal
                # facts, so the Worker's terminal-priority rule turns the
                # refusal into an ACK instead of a retry loop.
                exec_store.fail_attempt(
                    database,
                    attempt_id=outcome.attempt_id,
                    error_class="capability_unsupported",
                    retryable=False,
                    public_code="unsupported_option",
                    message="worker does not support a required capability",
                )
                raise InternalApiError(
                    "capability_unsupported",
                    extra={
                        "action": "reject",
                        "attempt_id": outcome.attempt_id,
                        "job_state": "failed",
                        "command_state": "failed",
                        "unsupported_capabilities": unsupported,
                    },
                )

        response: dict[str, Any] = {
            "action": outcome.action,
            "attempt_id": outcome.attempt_id,
            "command_id": outcome.command_id,
            "job_id": outcome.job_id,
            "job_state": outcome.job_state,
            "command_state": outcome.command_state,
            "reason": outcome.reason,
        }
        if outcome.action == "execute":
            job = database.get_job(outcome.job_id)
            if job is not None:
                source = issue_source(request, job=job, attempt_id=str(outcome.attempt_id))
                if source is not None:
                    response["source"] = source
        return response

    return await _run_sync(work)


@router.post(f"{INTERNAL_BASE}/attempts/{{attempt_id}}/source")
async def source_authorization(request: Request, attempt_id: str) -> Any:
    """protocol-v1 section 7: a fresh short-lived source authorization."""
    authorize_worker(request)
    body = await _read_json(request, max_bytes=int(_settings(request).internal_json_max_bytes))
    if body.get("attempt_id") not in (None, attempt_id):
        raise InternalApiError("invalid_payload")
    database = _database(request)

    def work() -> dict[str, Any]:
        permission = exec_store.attempt_authorization(database, attempt_id)
        if permission.kind != "accepted":
            raise InternalApiError(permission.kind, extra={"attempt_id": attempt_id})
        job = database.get_job(str(permission.job_id))
        if job is None:  # pragma: no cover - the attempt's FK guarantees it
            raise InternalApiError("stale_attempt")
        source = issue_source(request, job=job, attempt_id=attempt_id)
        if source is None:
            # No durable source identity: an honest, permanent
            # source_unavailable (the Worker stops submitting and reports it).
            raise InternalApiError("source_unavailable", extra={"attempt_id": attempt_id})
        return {"attempt_id": attempt_id, "source": source}

    return await _run_sync(work)


@router.post(f"{INTERNAL_BASE}/attempts/{{attempt_id}}/progress")
async def progress(request: Request, attempt_id: str) -> Any:
    """protocol-v1 sections 5/12: observation only, current attempt only."""
    authorize_worker(request)
    body = await _read_json(request, max_bytes=SMALL_JSON_MAX_BYTES)
    value = body.get("progress")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InternalApiError("invalid_payload")
    database = _database(request)

    def work() -> dict[str, Any]:
        try:
            outcome = exec_store.report_progress(database, attempt_id=attempt_id, progress=float(value))
        except store.InvalidInputError as exc:
            raise InternalApiError("invalid_payload") from exc
        if outcome.kind == "accepted":
            return {"attempt_id": attempt_id, "progress": float(value)}
        _outcome_body(database, outcome)  # raises for stale/terminal
        raise InternalApiError("internal_error")  # pragma: no cover - accepted handled

    return await _run_sync(work)


@router.post(f"{INTERNAL_BASE}/attempts/{{attempt_id}}/result-artifact")
async def result_artifact(request: Request, attempt_id: str) -> Any:
    """protocol-v1 section 8 artifact path: stream bytes, then reference them.

    The body is the raw result document. It is written through the store's
    ``stage_result_upload`` (temp -> ``fsync`` -> atomic rename at the
    deterministic locator) and answered with the ``artifact_id``/``sha256`` the
    following ``complete`` must reference. No transcript ever crosses the broker.
    """
    authorize_worker(request)
    settings = _settings(request)
    cap = min(
        int(settings.max_result_artifact_bytes),
        int(exec_store.MAX_RESULT_ARTIFACT_BYTES),
    )
    data = await _read_body(request, max_bytes=cap)
    if not data:
        raise InternalApiError("invalid_payload")
    database = _database(request)
    file_store = _file_store(request)

    def work() -> dict[str, Any]:
        try:
            outcome = exec_store.stage_result_upload(
                database, attempt_id=attempt_id, data=data, file_store=file_store
            )
        except store.InvalidInputError as exc:
            raise InternalApiError("invalid_payload", status_code=413) from exc
        if outcome.kind != "staged":
            _outcome_body(database, outcome)  # raises stale/terminal
            raise InternalApiError("internal_error")  # pragma: no cover
        return {
            "attempt_id": attempt_id,
            "artifact_id": outcome.artifact_id,
            "sha256": outcome.sha256,
            "size_bytes": outcome.size_bytes,
        }

    return await _run_sync(work)


@router.post(f"{INTERNAL_BASE}/attempts/{{attempt_id}}/complete")
async def complete(request: Request, attempt_id: str) -> Any:
    """protocol-v1 sections 6/8: submit the canonical result (idempotent).

    Two mutually exclusive payload shapes: an inline ``result`` document, or an
    ``artifact`` reference produced by ``result-artifact``. Both end in the
    store's fixed commit order - bytes durable first, then ONE short transaction
    that writes the committed artifact row, the Job result columns, the command
    settlement and the attempt settlement - and only a 200 lets the Worker ACK.
    """
    authorize_worker(request)
    settings = _settings(request)
    body = await _read_json(request, max_bytes=int(settings.internal_json_max_bytes))
    has_result = "result" in body
    has_artifact = "artifact" in body
    if has_result == has_artifact:
        raise InternalApiError("invalid_payload")
    database = _database(request)
    file_store = _file_store(request)

    if has_result:
        canonical = _validate_result(body.get("result"))
        encoded = canonical.encode("utf-8")
        if len(encoded) > min(int(settings.max_inline_result_bytes), exec_store.MAX_INLINE_RESULT_BYTES):
            raise InternalApiError("invalid_payload", status_code=413)

        def work() -> dict[str, Any]:
            try:
                outcome = exec_store.submit_result(
                    database,
                    attempt_id=attempt_id,
                    file_store=file_store,
                    inline_result_json=encoded,
                )
            except store.InvalidInputError as exc:
                raise InternalApiError("invalid_payload", status_code=413) from exc
            status, payload = _outcome_body(database, outcome)
            payload["status"] = status
            return payload

        return await _run_sync(work)

    artifact = body.get("artifact")
    if not isinstance(artifact, Mapping):
        raise InternalApiError("invalid_payload")
    artifact_id = artifact.get("artifact_id")
    sha256 = artifact.get("sha256")
    size_bytes = artifact.get("size_bytes")
    if not isinstance(artifact_id, str) or not _ARTIFACT_ID_RE.match(artifact_id):
        raise InternalApiError("invalid_payload")
    if not isinstance(sha256, str) or not _HEX64_RE.match(sha256):
        raise InternalApiError("invalid_payload")
    if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
        raise InternalApiError("invalid_payload")

    def work_artifact() -> dict[str, Any]:
        try:
            outcome = exec_store.complete_uploaded_result(
                database,
                attempt_id=attempt_id,
                file_store=file_store,
                artifact_id=artifact_id,
                sha256=sha256,
                size_bytes=size_bytes,
            )
        except store.InvalidInputError as exc:
            raise InternalApiError("invalid_payload") from exc
        status, payload = _outcome_body(database, outcome)
        payload["status"] = status
        return payload

    return await _run_sync(work_artifact)


@router.post(f"{INTERNAL_BASE}/attempts/{{attempt_id}}/fail")
async def fail(request: Request, attempt_id: str) -> Any:
    """protocol-v1 sections 6/9/10: report a failure with its classification.

    * a **permanent** class becomes durable canonical state through the J2
      store (Job failed + command failed + attempt failed in one transaction);
    * ``delivery_exhausted`` is settled by ``settle_exhausted``, which refuses to
      touch an already-terminal Job (``completed`` is never downgraded);
    * a **transient** class (a stall, an upstream blip) writes nothing and
      answers ``action="retry"``: the Worker NAKs with a delay and the broker's
      ``MaxDeliver`` bounds the retries. A transient failure must never become
      canonical "failed" state.
    """
    authorize_worker(request)
    body = await _read_json(request, max_bytes=SMALL_JSON_MAX_BYTES)
    error_class = _require_text(body, "error_class")
    message = body.get("message", "")
    if not isinstance(message, str):
        raise InternalApiError("invalid_payload")
    database = _database(request)

    def work() -> dict[str, Any]:
        attempt = exec_store.read_attempt(database, attempt_id)
        if attempt is None:
            raise InternalApiError("stale_attempt", extra={"attempt_id": attempt_id})
        command_id = str(attempt["command_id"])

        if error_class == _EXHAUSTION_CLASS:
            outcome = exec_store.settle_exhausted(database, command_id=command_id)
            status, payload = _outcome_body(database, outcome)
            payload["status"] = status
            return payload

        if error_class not in _PERMANENT_FAILURE_CLASSES:
            # Transient: nothing durable here. The Worker's action is NAK+delay.
            permission = exec_store.attempt_authorization(database, attempt_id)
            if permission.kind != "accepted":
                raise InternalApiError(permission.kind, extra={"attempt_id": attempt_id})
            return {
                "action": "retry",
                "retryable": True,
                "attempt_id": attempt_id,
                "job_state": None,
                "command_state": None,
            }

        try:
            outcome = exec_store.fail_attempt(
                database,
                attempt_id=attempt_id,
                error_class=error_class,
                retryable=False,
                public_code=_PUBLIC_CODE_FOR_FAILURE.get(error_class, "upstream_failed"),
                message="pipeline reported a permanent failure",
            )
        except store.InvalidInputError as exc:
            raise InternalApiError("invalid_payload") from exc
        status, payload = _outcome_body(database, outcome)
        payload["status"] = status
        return payload

    return await _run_sync(work)


@router.post(f"{INTERNAL_BASE}/worker/status")
async def worker_status(request: Request) -> Any:
    """protocol-v1 section 3.1: Worker observation, and nothing else.

    Writes the single latest ``worker_observations`` row (``last_seen_at`` and
    the reported facts). It does **not** grant or renew attempt authorization,
    does **not** renew the broker's in-progress window, changes no
    Job/command/attempt state and is never a reason to ACK or NAK. The body's
    optional ``reported_progress`` is accepted for shape compatibility and is
    deliberately not written into ``attempts``: that column is the ``progress``
    route's observation (section 12).
    """
    worker_id = authorize_worker(request)
    body = await _read_json(request, max_bytes=SMALL_JSON_MAX_BYTES)
    submitted_worker = _require_text(body, "worker_id", pattern=_WORKER_ID_RE)
    if submitted_worker != worker_id:
        raise InternalApiError("invalid_payload")
    incarnation = _require_text(body, "incarnation", pattern=_INCARNATION_RE)
    phase = body.get("phase")
    if not isinstance(phase, str) or phase not in _PHASES:
        raise InternalApiError("invalid_payload")
    _names, stored_capabilities = _worker_capabilities(body.get("capabilities"))
    current_command_id = body.get("current_command_id")
    if current_command_id is not None:
        if not isinstance(current_command_id, str) or not _COMMAND_ID_RE.match(current_command_id):
            raise InternalApiError("invalid_payload")
    reported_progress = body.get("reported_progress")
    if reported_progress is not None:
        if isinstance(reported_progress, bool) or not isinstance(reported_progress, (int, float)):
            raise InternalApiError("invalid_payload")
        if not 0.0 <= float(reported_progress) <= 1.0:
            raise InternalApiError("invalid_payload")
    error_class = body.get("error_class")
    if error_class is not None and (not isinstance(error_class, str) or not _SAFE_ERROR_CLASS.match(error_class)):
        raise InternalApiError("invalid_payload")
    if phase == "error" and not error_class:
        raise InternalApiError("invalid_payload")
    gpu_free, gpu_total = _gpu_observation(body.get("gpu"))
    database = _database(request)

    def work() -> dict[str, Any]:
        last_attempt_id: str | None = None
        if isinstance(current_command_id, str):
            for history_row in exec_store.read_attempt_history(database, current_command_id):
                if history_row.get("state") == "active":
                    last_attempt_id = str(history_row["id"])
                    break
        row = exec_store.record_worker_observation(
            database,
            worker_id=worker_id,
            incarnation=incarnation,
            phase=phase,
            capabilities=stored_capabilities,
            last_attempt_id=last_attempt_id,
            error_class=error_class if phase == "error" else None,
            gpu_vram_free_bytes=gpu_free,
            gpu_vram_total_bytes=gpu_total,
        )
        return {
            "worker_id": worker_id,
            "incarnation": incarnation,
            "phase": phase,
            "last_seen_at": row.get("last_seen_at"),
            "current_command_id": current_command_id,
        }

    return await _run_sync(work)


# --------------------------------------------------------------------------- #
# GPU observation (unknown stays NULL, never 0)
# --------------------------------------------------------------------------- #


def _gpu_observation(value: Any) -> tuple[int | None, int | None]:
    if value is None:
        return None, None
    if not isinstance(value, Mapping):
        raise InternalApiError("invalid_payload")
    free = value.get("vram_free_bytes")
    total = value.get("vram_total_bytes")
    for item in (free, total):
        if item is None:
            continue
        if isinstance(item, bool) or not isinstance(item, int) or item < 0:
            raise InternalApiError("invalid_payload")
    return free, total


@router.get(f"{INTERNAL_BASE}/commands/{{command_id}}")
async def command_recovery(request: Request, command_id: str) -> Any:
    """Crash-recovery query: what does the durable plane already know?

    Read-only. It answers the same facts ``begin`` would act on - terminal
    command/Job, the active attempt, whether a result is already accepted - plus
    the attempt history, so a Worker that lost its state can decide *without*
    executing and without a second interpretation of the rules. No payload,
    locator or transcript text is returned.
    """
    authorize_worker(request)
    if not _COMMAND_ID_RE.match(command_id):
        raise InternalApiError("invalid_payload")
    database = _database(request)

    def work() -> dict[str, Any]:
        command = exec_store.read_command(database, command_id)
        if command is None:
            raise InternalApiError("invalid_payload")
        job_id = str(command["job_id"])
        job = database.get_job(job_id)
        history = exec_store.read_attempt_history(database, command_id)
        active = next((row for row in history if row.get("state") == "active"), None)
        # The accepted result belongs to the attempt that committed it, which is
        # `done` by then - so the lookup walks the history (newest first) rather
        # than only the active attempt. This is the fact a crashed Worker needs:
        # "a result for this command is already durable, do not execute again".
        accepted = None
        for row in reversed(history):
            artifact = exec_store.read_committed_artifact(database, str(row["id"]))
            if artifact is not None:
                accepted = {
                    "attempt_id": str(row["id"]),
                    "artifact_id": str(artifact["id"]),
                    "sha256": str(artifact["sha256"]),
                    "size_bytes": int(artifact["size_bytes"]),
                }
                break
        command_state = str(command["state"])
        job_state = str(job["status"]) if job is not None else None
        terminal = command_state in exec_store.COMMAND_TERMINAL_STATES or (
            job_state in c.TERMINAL_STATES
        )
        return {
            "command_id": command_id,
            "job_id": job_id,
            "command_state": command_state,
            "job_state": job_state,
            "action": "skip" if terminal else "execute",
            "current_attempt_id": str(active["id"]) if active is not None else None,
            "accepted_result": accepted,
            "attempts": [
                {
                    "attempt_id": str(row["id"]),
                    "state": str(row["state"]),
                    "worker_id": str(row["worker_id"]),
                    "incarnation": str(row["incarnation"]),
                    "created_at": row.get("created_at"),
                }
                for row in history
            ],
        }

    return await _run_sync(work)


# --------------------------------------------------------------------------- #
# Mounting (H1: routes only - nothing is activated)
# --------------------------------------------------------------------------- #


def install_internal_api(app: FastAPI) -> None:
    """Mount ``/internal/v1`` on ``app`` and register its error renderer.

    Mounting this surface is explicitly allowed by the J4 boundary and activates
    nothing: the JetStream publisher stays off, the public create path keeps
    writing ``kind='submit'`` and readiness is unchanged. The routes are appended
    one by one (like ``intake``'s) so ``app.routes`` stays a static, honest
    table for the route-set assertions.
    """
    install_internal_error_handlers(app)
    settings = getattr(app.state, "settings", None)
    if settings is not None:  # pragma: no cover - create_app always sets it
        app.state.internal_file_store = exec_store.ResultFileStore(settings.storage_dir)
    for route in router.routes:
        app.router.routes.append(route)
