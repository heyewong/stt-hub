"""M1 facade public HTTP API (PRD section 4, WP2).

Routes implemented here:

    GET  /healthz
    GET  /readyz
    GET  /metrics
    GET  /v1/transcriptions
    POST /v1/transcriptions
    POST /v1/transcriptions/from-url
    GET  /v1/transcriptions/{job_id}
    POST /v1/transcriptions/{job_id}/cancel
    GET  /v1/transcriptions/{job_id}/result
    GET  /v1/transcriptions/{job_id}/artifact/{artifact}
    POST /v1/audio/transcriptions
    POST /v1/speech_to_text

The create routes are assembled in ``stt_hub.server.intake`` and included
here, so the application object still owns exactly one route table.

Deliberately **not** implemented in this work package (see
``docs/evidence/m1/wp3.md``): ``POST /v1/transcriptions/from-object`` (the
Garage/presigned-passthrough channel, WP3 part 2), the Nyralei client, the
dispatcher, result normalization, cleanup and webhooks. There is no
``/internal/*`` route, no worker register/heartbeat/claim/lease/start/progress/
complete/fail route, no worker token and no ``workers`` table anywhere in the
facade.

Non-negotiable invariants encoded here:

* The public status is always one of ``contracts.FACADE_STATES``. The internal
  ``upstream_phase`` column is never exposed as a status; the only upstream
  detail a client sees is ``{"provider", "request_id"}``.
* Result artifacts are addressed by *relative* paths inside the storage root.
  Traversal, absolute paths and symlink escapes are rejected before any file
  is opened.
* Every store call is a short, self-contained transaction; no file or network
  I/O happens while a store transaction is open, and none happens while the
  store lock is held. This binds the WP3 URL relay as much as the WP2 upload:
  the download completes *before* ``create_job`` is called.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Iterator, Sequence

from fastapi import FastAPI, Request
from fastapi.param_functions import Depends
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, Response
from starlette.routing import Match

from stt_hub import contracts as c
from stt_hub.cleanup import CLEANED_LOCATOR_KEY, is_over_high_water
from stt_hub.config import ConfigError, Settings
from stt_hub.observability import (
    Metrics,
    route_label,
    render_prometheus,
    log_event,
)
from stt_hub.server import auth as auth_module
from stt_hub.server import errors as errors_module
from stt_hub.server import db as store
from stt_hub.server import execution_store as exec_store
from stt_hub.operator_api import install_operator_api
from stt_hub.operator_broker import BrokerObserver
from stt_hub.server import intake as intake_module
from stt_hub.server import internal_api
from stt_hub.server import jetstream as jetstream_module
from stt_hub.server.errors import (
    _STORE_EXCEPTIONS,
    ApiError,
    install_error_handlers,
    map_store_error,
)

__all__ = ["create_app", "JobViewDeps", "ARTIFACT_SPECS", "REQUEST_ID_HEADER"]

#: The provider name a **historical** facade Job was recorded with. It is only
#: ever rendered from a row that actually carries an ``upstream_request_id``
#: (public-compat-table section 6.1 / CB-OPEN-03); a Job of the new execution
#: plane has no upstream correlation and answers ``upstream.provider: null``.
HISTORICAL_UPSTREAM_PROVIDER = "nyralei"

#: Public response headers are owned by ``errors`` (its single envelope builder
#: stamps them on every error response) and re-exported here for the success
#: path and for tests.
REQUEST_ID_HEADER = errors_module.REQUEST_ID_HEADER

#: Generated request ids carry this prefix (PRD section 4). A client-supplied
#: id is echoed verbatim but only when it is already safe.
REQUEST_ID_PREFIX = "req_"

#: An inbound ``X-Request-ID`` is accepted only if it matches this exactly.
#: Anything else (control characters, header-injection attempts, absurd length)
#: is ignored and replaced by a generated id.
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

#: Artifact name -> (canonical locator key, media type).
ARTIFACT_SPECS: dict[str, tuple[str, str]] = {
    "json": ("json", "application/json"),
    "txt": ("txt", "text/plain; charset=utf-8"),
    "srt": ("srt", "application/x-subrip"),
}

DEFAULT_LIST_LIMIT = 50
MIN_LIST_LIMIT = 1
MAX_LIST_LIMIT = 100

#: Log/metric labels for requests that never reach a route (proxy probes).
UNMATCHED_ROUTE = errors_module.UNMATCHED_ROUTE

#: Response header carrying the resolved route template. Useful for operators
#: and for tests that must prove a real job id never becomes a metric label.
ROUTE_HEADER = errors_module.ROUTE_HEADER

_ARTIFACT_KEYS = {"json", "txt", "srt"}

#: The one artifact that may legitimately not exist for a completed job. The
#: canonical JSON and the TXT rendering are produced for every result; the SRT
#: only exists when at least one segment carries complete timing (WP6), so its
#: absence is answered with ``404 not_found`` and never with a fabricated body.
OPTIONAL_ARTIFACT = "srt"


# --------------------------------------------------------------------------- #
# Request-scoped state helpers
# --------------------------------------------------------------------------- #


def _error_status_of(exc: BaseException) -> int:
    """Public status the error path uses for ``exc`` (metrics/logging only).

    Never used to build a response - the exception handlers own that - but the
    metric and the log line must agree with the envelope instead of hard-coding
    500 for every failure that crosses the worker-thread boundary.
    """
    if isinstance(exc, ApiError):
        return exc.status_code
    if isinstance(exc, _STORE_EXCEPTIONS):
        return map_store_error(exc).status_code
    return 500


def _error_code_of(exc: BaseException) -> str:
    """Public error code for ``exc``, mirroring the handler's choice."""
    if isinstance(exc, ApiError):
        return exc.code
    if isinstance(exc, _STORE_EXCEPTIONS):
        return map_store_error(exc).code
    return "internal_error"


def _request_id(request: Request) -> str:
    value = getattr(request.state, "request_id", None)
    return value if isinstance(value, str) and value else "req_unassigned"


def _client_id(request: Request) -> str:
    return auth_module.client_id_of(request)


def _clip(text: Any, limit: int) -> float:
    """Coerce a numeric query parameter into ``[0, limit]`` seconds."""
    try:
        value = float(text)
    except (TypeError, ValueError):
        return limit
    if value != value or value < 0:  # NaN or negative
        return limit
    return min(value, limit)


# --------------------------------------------------------------------------- #
# Job rendering (canonical Job, PRD section 4.1)
# --------------------------------------------------------------------------- #


def _relative_locator(raw: str | None, request: Request) -> str | None:
    """Turn a stored locator into a stable relative API URL.

    A locator is an internal pointer. This function is defensive: it never
    returns a value that could be an absolute URL, a presigned URL or a
    filesystem path. Anything unparseable is reported as "no locator" rather
    than leaked.
    """
    if not raw:
        return None
    parsed: Any
    try:
        import json as _json

        parsed = _json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    job_id = parsed.get("job_id")
    if not isinstance(job_id, str) or not job_id:
        job_id = request.path_params.get("job_id")
    if not isinstance(job_id, str) or not job_id:
        return None
    # The job prefix, not the result route: every artifact lives under
    # /v1/transcriptions/{id}/{result,artifact/...}. Returning "/result" here made
    # the txt/srt links point at /result/artifact/txt, which has never existed
    # (DEF-001) - the links were the only place that route was ever named.
    return f"/v1/transcriptions/{job_id}"


def _result_block(request: Request, locator_raw: str | None) -> dict[str, Any]:
    """``result`` object: facade locators only, never an upstream URL or a path.

    Only artifacts the locator actually names are advertised. The SRT entry is
    therefore ``null`` for a result the upstream produced without timing - it was
    never generated, and a client that follows a locator the facade published
    must never be sent to a file that does not exist (WP6; PRD section 4.1's
    three-key shape is preserved, with ``null`` meaning "not available").
    """
    base = _relative_locator(locator_raw, request)
    if base is None:
        return {"json": None, "txt": None, "srt": None}
    block: dict[str, Any] = {
        "json": f"{base}/result",
        "txt": f"{base}/artifact/txt",
        "srt": None,
    }
    if _locator_names_artifact(locator_raw, "srt"):
        block["srt"] = f"{base}/artifact/srt"
    return block


def _locator_names_artifact(locator_raw: str | None, artifact: str) -> bool:
    """Whether a stored locator actually carries ``artifact``.

    Reads the same ``{"artifacts": {...}}`` shape ``_artifact_relative_path``
    resolves, so the advertised locators and the served artifacts cannot
    disagree: an artifact absent from the document is neither published in the
    Job view nor servable through the artifact route.
    """
    if not isinstance(locator_raw, str) or not locator_raw:
        return False
    try:
        import json as _json

        parsed = _json.loads(locator_raw)
    except (TypeError, ValueError):
        return False
    if not isinstance(parsed, dict):
        return False
    artifacts = parsed.get("artifacts")
    if not isinstance(artifacts, dict):
        return False
    value = artifacts.get(artifact)
    return isinstance(value, str) and bool(value)


def _progress_value(row: dict[str, Any]) -> float | None:
    """The public ``progress`` value for one Job row (``None`` = unknown).

    The read path is a **row-level plane decision** (public-compat-table
    sections 6.2/6.3, CB-OPEN-01/03), resolved before rendering by
    :func:`_annotate_progress` and carried on the row as
    ``progress_resolved``:

    * new-plane Job -> the latest attempt's ``reported_progress``
      (never reported -> ``None``);
    * historical facade Job -> its ``jobs.progress`` value (historical only).

    ``None`` is rendered as JSON ``null`` and is **never** coerced to ``0.0``:
    "not reported" and "really 0%" are different facts (PRD section 3).
    """
    if "progress_resolved" in row:
        return row["progress_resolved"]
    # A row rendered without the batch annotation (an internal caller that
    # already holds a freshly committed row, e.g. the create response): the
    # historical column is the only value available, and a newly created
    # new-plane Job has no attempt yet, so the honest answer is ``None``.
    raw = row.get("progress")
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):  # pragma: no cover - the column is REAL
        return None


def _annotate_progress(deps: Any, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Resolve a page's progress values in one store read, for rendering.

    Every Job document is rendered from a row that carries
    ``progress_resolved``, so ``_job_view`` itself never performs a store read:
    the plane decision happens once per page (``read_job_progress_map``), inside
    one short lock hold.
    """
    if not rows:
        return []
    resolved = exec_store.read_job_progress_map(
        deps.database, [str(row.get("id")) for row in rows]
    )
    annotated: list[dict[str, Any]] = []
    for row in rows:
        copy = row.copy()
        copy["progress_resolved"] = resolved.get(str(row.get("id")))
        annotated.append(copy)
    return annotated


def _job_view(row: dict[str, Any], request: Request) -> dict[str, Any]:
    """Render the canonical Job document for one stored row.

    ``upstream`` only exposes ``provider`` (a constant) and ``request_id``. The
    Nyralei base URL, its token, the Kafka topic and internal reconciliation
    fields (``upstream_phase``, ``reconcile_after``, ``last_observed_at``,
    ``upstream_status_json``) never cross this boundary.
    """
    status = row.get("status")
    if status not in c.FACADE_STATES:  # pragma: no cover - store keeps this domain
        status = "queued"

    # ``upstream`` is rendered from the **row**, never from a code constant
    # (CB-OPEN-03 / public-compat-table section 6.1): the one row-level fact that
    # distinguishes the planes is ``jobs.upstream_request_id`` - only a historical
    # facade Job ever carries one (``jobs_upstream`` was its unique index, and the
    # new plane never writes it). A Job with that correlation keeps the historical
    # provider it was recorded with; a Job of the new execution plane has no
    # upstream correlation at all and answers ``null``. Inventing a provider name
    # for the new plane (or filling in a JetStream/command id) is exactly the
    # fabrication C01 forbids.
    upstream_request_id = row.get("upstream_request_id")
    correlated = isinstance(upstream_request_id, str) and bool(upstream_request_id)
    upstream = {
        "provider": HISTORICAL_UPSTREAM_PROVIDER if correlated else None,
        "request_id": upstream_request_id if correlated else None,
    }

    error: Any = None
    raw_error = row.get("error_json")
    if isinstance(raw_error, str) and raw_error:
        try:
            import json as _json

            parsed = _json.loads(raw_error)
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, dict):
            error = {
                "code": parsed.get("code") if isinstance(parsed.get("code"), str) else "internal_error",
                "message": parsed.get("message")
                if isinstance(parsed.get("message"), str)
                else "job failed",
                "retryable": bool(parsed.get("retryable", False)),
            }

    source_locator: Any = {}
    raw_locator = row.get("source_locator_json")
    if isinstance(raw_locator, str) and raw_locator:
        try:
            import json as _json

            parsed_locator = _json.loads(raw_locator)
        except (TypeError, ValueError):
            parsed_locator = None
        if isinstance(parsed_locator, dict):
            source_locator = parsed_locator

    source: dict[str, Any] = {
        "type": row.get("source_type"),
        "filename": row.get("filename"),
        "size_bytes": row.get("size_bytes"),
        "sha256": row.get("input_sha256"),
    }
    # A URL/garage source is described by identity, never by the URL itself:
    # a source URL can carry a presigned signature and is a secret.
    if row.get("source_type") == "garage":
        # A Garage source is published as its identity and nothing else. The
        # bucket and key are what the client itself supplied (an object it owns
        # in a bucket it is allowed to use), while the presigned URL that will
        # eventually authorise a read of that object is *never* part of a Job
        # document: it is generated per submit and never stored.
        source["bucket"] = source_locator.get("bucket")
        source["key"] = source_locator.get("key")
        source["version_id"] = source_locator.get("version_id")
        # ``bucket``/``key``/``version_id`` are the identity; ``type``,
        # ``filename``, ``size_bytes`` and ``sha256`` are already set above.
        # ``size_bytes``/``sha256`` stay ``None`` in the default passthrough mode,
        # because the facade has genuinely never seen the bytes and a fabricated
        # digest would be worse than an honest null (PRD section 4.1).
    elif row.get("source_type") == "url":
        source["host"] = source_locator.get("host")

    metadata: Any = {}
    raw_metadata = row.get("metadata_json")
    if isinstance(raw_metadata, str) and raw_metadata:
        try:
            import json as _json

            parsed_metadata = _json.loads(raw_metadata)
        except (TypeError, ValueError):
            parsed_metadata = None
        if isinstance(parsed_metadata, dict):
            metadata = parsed_metadata

    return {
        "id": row.get("id"),
        "object": "transcription",
        "status": status,
        "progress": _progress_value(row),
        "source": source,
        "model": row.get("model"),
        "language": row.get("language"),
        "diarize": bool(row.get("diarize")),
        "min_speakers": row.get("min_speakers"),
        "max_speakers": row.get("max_speakers"),
        "dispatch_attempts": int(row.get("dispatch_attempts") or 0),
        "upstream": upstream,
        "result": _result_block(request, row.get("result_locator_json")),
        "error": error,
        "metadata": metadata,
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
        "started_at": row.get("started_at"),
        "completed_at": row.get("completed_at"),
        "cancelled_at": row.get("cancelled_at"),
    }


def _not_found() -> ApiError:
    """The one and only 404.

    Another client's job and a job that does not exist produce the same code,
    the same message and the same status, so the response cannot be used to
    probe for the existence of another client's jobs (A03).
    """
    return ApiError("not_found")


# --------------------------------------------------------------------------- #
# J10 synchronous compatibility wait
# --------------------------------------------------------------------------- #


def _speech_publisher_available(deps: Any) -> bool:
    """Return the current publisher fact without opening a second connection."""

    if not bool(getattr(deps, "publisher_enabled", False)):
        return False
    if getattr(deps, "publisher_error", None):
        return False
    loop = getattr(deps, "publisher_loop", None)
    return bool(loop is not None and loop.running and loop.connected)


def _speech_worker_available(deps: Any) -> bool:
    """Check the latest single-worker observation, treating stale as offline."""

    def read(connection: Any) -> dict[str, Any] | None:
        row = connection.execute(
            "SELECT * FROM worker_observations"
            " ORDER BY COALESCE(last_seen_at, updated_at) DESC, worker_id LIMIT 1"
        ).fetchone()
        return dict(row) if row is not None else None

    try:
        row = deps.database._read(read)
    except Exception:
        return False
    if not isinstance(row, dict):
        return False
    raw_seen = row.get("last_seen_at")
    if not isinstance(raw_seen, str) or not raw_seen:
        return False
    try:
        value = raw_seen[:-1] + "+00:00" if raw_seen.endswith("Z") else raw_seen
        seen = datetime.fromisoformat(value)
        if seen.tzinfo is None:
            seen = seen.replace(tzinfo=timezone.utc)
        age = (datetime.now(timezone.utc) - seen).total_seconds()
    except (TypeError, ValueError, OverflowError):
        return False
    return age <= float(deps.settings.worker_stale_seconds)


def _speech_result_document(deps: Any, row: Mapping[str, Any]) -> dict[str, Any]:
    """Read the already-committed canonical result with the normal safety gates."""

    relative = _artifact_relative_path(dict(row), "json")
    if not relative:
        raise ApiError("internal_error", "result locator is missing")
    try:
        path = _resolve_artifact_path(deps.settings.storage_dir, relative)
    except _LocatorRejected:
        raise ApiError("internal_error", "result locator is not usable") from None
    try:
        data = path.read_bytes()
    except OSError:
        raise ApiError("internal_error", "result artifact is missing") from None
    expected = row.get("result_sha256")
    if (
        not isinstance(expected, str)
        or not expected
        or hashlib.sha256(data).hexdigest() != expected
    ):
        raise ApiError("internal_error", "result artifact failed its integrity check")
    try:
        document = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ApiError("internal_error", "result artifact is not valid JSON") from None
    if not isinstance(document, dict):
        raise ApiError("internal_error", "result artifact is not a JSON object")
    return document


def _speech_terminal_response(request: Request, deps: Any, row: Mapping[str, Any]) -> JSONResponse:
    """Render one terminal Job or its translated result."""

    status = row.get("status")
    if status == "completed":
        from stt_hub import speech_compat

        document = _speech_result_document(deps, row)
        try:
            body = speech_compat.speech_response_from_canonical(document)
        except ValueError:
            raise ApiError("internal_error", "result artifact is not a canonical result") from None
        return JSONResponse(status_code=200, content=body)
    if status == "failed":
        raise ApiError("upstream_failed", "transcription failed")
    if status == "cancelled":
        raise ApiError("invalid_state", "transcription was cancelled")
    raise ApiError("internal_error", "unknown terminal job state")


def _wait_for_terminal_job(
    *,
    deps: Any,
    client_id: str,
    job_id: str,
    row: Mapping[str, Any],
    timeout: float,
    render: Any,
) -> Any:
    """Shared bounded wait for a durable Job terminal state.

    Every read is a short SQLite transaction and the sleep is outside the
    store.  A known unavailable publisher/Worker returns a retryable public
    error while leaving the accepted Job queued; an ordinary deadline returns
    ``upstream_timeout``.  Neither path writes or cancels the Job.
    """

    deadline = time.monotonic() + max(0.0, float(timeout))
    current: Mapping[str, Any] = row
    while True:
        status = current.get("status")
        if status in c.TERMINAL_STATES:
            return render(current)
        if status in {"queued", "submitting"}:
            if not _speech_publisher_available(deps) or not _speech_worker_available(deps):
                raise ApiError(
                    "upstream_unavailable",
                    "transcription execution is currently unavailable",
                    headers={"X-STT-Job-ID": job_id},
                )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ApiError(
                "upstream_timeout",
                "transcription did not complete before the synchronous wait limit",
                headers={"X-STT-Job-ID": job_id},
            )
        time.sleep(min(0.1, remaining))
        current = deps.database.get_job_for_client(job_id, client_id)
        if current is None:
            raise _not_found()


def wait_for_speech_result(
    request: Request, *, deps: Any, row: Mapping[str, Any]
) -> JSONResponse:
    """Wait for a durable Job terminal state, then map its canonical result."""

    client_id = auth_module.client_id_of(request)
    job_id = row.get("id")
    if not isinstance(job_id, str) or not job_id:
        raise ApiError("internal_error", "synchronous intake returned an invalid Job")
    return _wait_for_terminal_job(
        deps=deps,
        client_id=client_id,
        job_id=job_id,
        row=row,
        timeout=float(deps.settings.speech_sync_wait_seconds),
        render=lambda current: _speech_terminal_response(request, deps, current),
    )


def _openai_terminal_response(
    deps: Any, row: Mapping[str, Any], response_format: str
) -> Response:
    """Render one terminal OpenAI-shaped Job in the requested format."""

    status = row.get("status")
    if status == "completed":
        from stt_hub import openai_sync

        document = _speech_result_document(deps, row)
        try:
            media_type, payload = openai_sync.render_response(document, response_format)
        except ValueError:
            raise ApiError(
                "upstream_failed",
                "canonical result cannot be rendered in the requested format",
            ) from None
        if isinstance(payload, str):
            return Response(content=payload, media_type=media_type)
        return JSONResponse(status_code=200, content=payload, media_type=media_type)
    if status == "failed":
        raise ApiError("upstream_failed", "transcription failed")
    if status == "cancelled":
        raise ApiError("invalid_state", "transcription was cancelled")
    raise ApiError("internal_error", "unknown terminal job state")


def wait_for_openai_result(
    request: Request,
    *,
    deps: Any,
    row: Mapping[str, Any],
    response_format: str,
) -> Response:
    """Wait for a durable Job terminal state, then render the OpenAI profile."""

    client_id = auth_module.client_id_of(request)
    job_id = row.get("id")
    if not isinstance(job_id, str) or not job_id:
        raise ApiError("internal_error", "synchronous intake returned an invalid Job")
    return _wait_for_terminal_job(
        deps=deps,
        client_id=client_id,
        job_id=job_id,
        row=row,
        timeout=float(deps.settings.openai_sync_wait_seconds),
        render=lambda current: _openai_terminal_response(
            deps, current, response_format
        ),
    )


# --------------------------------------------------------------------------- #
# Artifact locator safety
# --------------------------------------------------------------------------- #


class _LocatorRejected(Exception):
    """Raised when a stored locator points outside the storage root."""


def _safe_relative_parts(relative: str) -> tuple[str, ...]:
    """Validate a stored relative artifact path.

    Rejects - before touching the filesystem - anything that is not a plain
    relative path: absolute paths, ``..`` traversal, drive letters, NUL bytes
    and backslash separators (which Windows deployments would treat as
    separators while POSIX would not).
    """
    if not isinstance(relative, str) or not relative:
        raise _LocatorRejected("empty artifact path")
    if "\x00" in relative or "\\" in relative:
        raise _LocatorRejected("illegal character in artifact path")
    if relative.startswith("/") or relative.startswith("~"):
        raise _LocatorRejected("absolute artifact path")
    parts = tuple(part for part in relative.split("/") if part not in ("", "."))
    if not parts:
        raise _LocatorRejected("empty artifact path")
    if any(part == ".." for part in parts):
        raise _LocatorRejected("artifact path escapes the storage root")
    return parts


def _resolve_artifact_path(
    storage_root: Path, relative: str, *, root_resolved: Path | None = None
) -> Path:
    """Resolve a stored locator to a real file inside ``storage_root``.

    Two independent defences:

    1. syntactic: :func:`_safe_relative_parts` rejects traversal and absolute
       paths;
    2. structural: the resolved path (``Path.resolve``, which follows symlinks)
       must still be inside the resolved storage root, so a symlink *inside*
       the root that points outside is rejected even though its syntax is
       clean.
    """
    parts = _safe_relative_parts(relative)
    root = root_resolved if root_resolved is not None else storage_root.resolve()
    candidate = storage_root.joinpath(*parts)
    resolved = candidate.resolve()
    if resolved != root and root not in resolved.parents:
        raise _LocatorRejected("artifact path escapes the storage root")
    return resolved


def _locator_was_cleaned(row: dict[str, Any]) -> bool:
    """Whether cleanup has reclaimed this job's stored result content (WP7).

    Reads the marker ``cleanup.RetentionCleaner`` writes onto the locator. It is
    the one signal that separates two otherwise identical situations:

    * the artifacts were **deleted by retention cleanup** - the resource
      genuinely does not exist, so the honest answer is ``404 not_found``;
    * the artifacts were **never written**, or the locator is corrupt - the job
      claims ``completed`` with nothing behind it, which is an internal
      inconsistency and must stay a ``500``.

    Without this distinction a routine cleanup would turn every completed job's
    artifact route into a ``500``: an operator-visible fault manufactured by a
    housekeeping task that did exactly what it was configured to do.
    """
    raw = row.get("result_locator_json")
    if not isinstance(raw, str) or not raw:
        return False
    try:
        import json as _json

        parsed = _json.loads(raw)
    except (TypeError, ValueError):
        return False
    if not isinstance(parsed, dict):
        return False
    return bool(parsed.get(CLEANED_LOCATOR_KEY))


def _artifact_relative_path(row: dict[str, Any], artifact: str) -> str | None:
    """Locator key for ``artifact`` from a stored ``result_locator_json``."""
    raw = row.get("result_locator_json")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        import json as _json

        parsed = _json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    artifacts = parsed.get("artifacts")
    if isinstance(artifacts, dict):
        value = artifacts.get(artifact)
        if isinstance(value, str) and value:
            return value
    value = parsed.get(artifact)
    if isinstance(value, str) and value:
        return value
    return None


def _directory_bytes(root: Path) -> int | None:
    """Total size of regular files under ``root`` (``None`` when unavailable)."""
    try:
        if not root.is_dir():
            return None
        total = 0
        for base, _dirs, files in os.walk(root):
            for name in files:
                try:
                    total += (Path(base) / name).stat().st_size
                except OSError:
                    continue
        return total
    except OSError:
        return None


# --------------------------------------------------------------------------- #
# Application
# --------------------------------------------------------------------------- #


class JobViewDeps:
    """Static, per-application dependencies shared by the routes.

    Built once by :func:`create_app`. It is intentionally a plain object rather
    than module-level globals so that two applications with different settings
    can coexist in one test process.

    ``source_client`` is the HTTP client the URL source relay uses. It is
    ``None`` in production, where ``source_adapters`` builds a short-lived client
    per fetch from the configured timeouts. Tests replace it with a client built
    on an ``httpx.MockTransport``, which is what makes the entire SSRF suite run
    without ever opening a socket.

    Address resolution has no separate slot: it is read from
    ``settings.source_resolver`` at the point of use (``intake._from_url``), so
    there is exactly one place a caller injects it and no path in this module
    hardcodes real resolution. ``None`` there - the production value - means the
    adapter's own ``socket.getaddrinfo`` resolver.

    ``garage_presigner`` is the Garage object channel's equivalent seam: a
    callable ``(bucket, key, expires_in, version_id) -> url``. It is ``None`` in
    production, where ``intake`` builds the SigV4 presigner from settings, and a
    fake in tests - which is what lets the whole Garage channel be tested without
    a credential, without a signing implementation and without a network.

    ``nyralei_client`` is the upstream channel's seam (WP4). It is built once
    here from settings, so a single instance (and therefore a single connection
    pool) is shared by ``/readyz`` and, in WP5, by the dispatcher - the
    dispatcher must use *this* object rather than constructing its own, which is
    what keeps one process talking to the upstream one way. Tests inject a client
    built on ``httpx.MockTransport`` (or over the fake upstream server, see
    ``tests/fakes/fake_nyralei.py``) so no test reaches a real upstream.
    ``None`` means "the upstream is not configured", which ``/readyz`` reports as
    a failed ``nyralei`` check rather than constructing a client for an empty
    base URL.
    """

    __slots__ = (
        "settings",
        "database",
        "metrics",
        "storage_root",
        "source_client",
        "garage_presigner",
        "nyralei_client",
        "dispatcher",
        "result_recorder",
        "result_normalizer",
        "dispatcher_error",
        "dispatcher_enabled",
        "cancel_service",
        "cleaner",
        "cleanup_task",
        "cleanup_error",
        "cleanup_enabled",
        "publisher",
        "publisher_loop",
        "publisher_error",
        "publisher_enabled",
        "publisher_required",
        "broker_observer",
    )

    def __init__(self, settings: Settings, database: store.Database, metrics: Metrics):
        self.settings = settings
        self.database = database
        self.metrics = metrics
        self.storage_root = settings.storage_dir
        self.source_client: Any = None
        self.garage_presigner: Any = None
        self.nyralei_client: Any = None
        #: The process's single dispatcher, when one was started (WP5). ``None``
        #: means "this application does not dispatch" - the default for tests and
        #: for an embedded/CLI use of the app - and ``/readyz`` then reports the
        #: dispatcher check as unavailable rather than claiming a healthy loop
        #: that does not exist.
        self.dispatcher: Any = None
        #: Result normalization recorder (WP6). ``create_app`` wires the real
        #: ``ResultNormalizer`` here; a caller may inject its own. ``None`` means
        #: "not wired", and the reconciler then refuses to mark a job completed -
        #: see ``reconciler._no_recorder``.
        self.result_recorder: Any = None
        #: The normalizer instance behind ``result_recorder`` when this module
        #: built it. Kept separately so the model-binding wrapper below can
        #: attach a per-job model without reaching into an injected object.
        self.result_normalizer: Any = None
        #: Why the dispatcher is not running, when it was asked to run and could
        #: not. A fixed token; never an exception message.
        self.dispatcher_error: str | None = None
        #: Whether ``create_app`` was asked to run a dispatcher. Read by
        #: ``/readyz`` so "not enabled" (informational) is distinguishable from
        #: "enabled but not running" (a real readiness failure).
        self.dispatcher_enabled = False
        #: Cancel decisions (WP7). Built eagerly: it is inert (no thread, no
        #: socket) and the cancel route must never be the place a facade decides
        #: whether cancellation exists.
        self.cancel_service: Any = None
        #: Retention cleanup (WP7). ``cleaner`` is the policy object and
        #: ``cleanup_task`` is its thread; a test drives ``cleaner.run_once()``
        #: or ``cleanup_task.run_once()`` directly instead of waiting on a timer.
        self.cleaner: Any = None
        self.cleanup_task: Any = None
        #: Why cleanup is not running, when it was asked to run and could not.
        #: A fixed token; never an exception message (mirrors
        #: ``dispatcher_error``).
        self.cleanup_error: str | None = None
        #: Whether ``create_app`` was asked to run the cleanup task. Read by
        #: ``/readyz``'s *informational* cleanup check.
        self.cleanup_enabled = False
        #: The J5 production outbox consumer: the JetStream command publisher.
        #: ``None`` means "this application does not publish" (a test/CLI shape,
        #: or a deployment with the publisher switched off); ``/readyz`` then
        #: reports the check as informational instead of claiming a healthy
        #: drain loop that does not exist.
        self.publisher: Any = None
        #: The asyncio task running the publisher's pass loop (lifespan-owned).
        self.publisher_loop: Any = None
        #: Why the publisher is not running when it was asked to run. A fixed
        #: token or class name; never an exception message.
        self.publisher_error: str | None = None
        #: Whether ``create_app`` was asked to run the new publisher.
        self.publisher_enabled = False
        #: Whether this application *must* have an outbox consumer (the
        #: production entrypoint). ``False`` keeps the test/CLI/read-only shape
        #: informational; ``True`` makes "no consumer" a readiness failure.
        self.publisher_required = False
        #: The J7 read-only broker observer behind the operator panel. ``None``
        #: means "this application does not observe the broker" (no broker
        #: configured, the publisher disabled, or a test): the panel then reports
        #: broker metrics as ``unknown``/``not sampled`` rather than zeros. The
        #: observer is started by the lifespan and stopped with it.
        self.broker_observer: Any = None

    def build_nyralei_client(self) -> Any:
        """Construct the production Nyralei client from settings.

        Called by :func:`create_app` only when the deployment actually
        configured a base URL; an unconfigured deployment gets ``None`` so
        ``/readyz`` answers 503 for a missing configuration instead of an
        unreachable-host reason. The import is local so importing ``app`` does
        not pull in the upstream client for a process that never calls it.
        """
        from stt_hub.nyralei_client import NyraleiClient

        if not self.settings.nyralei_base_url:
            return None
        return NyraleiClient(
            base_url=self.settings.nyralei_base_url,
            token=self.settings.nyralei_token,
            version=self.settings.nyralei_version,
            read_timeout=self.settings.nyralei_timeout_seconds,
        )

    def build_result_recorder(self) -> Any:
        """Build the production result recorder (WP6).

        Returns the callable the reconciler stores results through. It is a thin
        bound method of :class:`stt_hub.result_normalizer.ResultNormalizer` with
        the job's ``model`` resolved from the store, because the canonical result
        must carry **the job's** model (PRD section 4.3) while the pinned upstream
        result body carries no model field at all.

        Wiring it here rather than inside the reconciler is deliberate: the
        reconciler owns state transitions and never file I/O (WP5's design), and
        the normalizer owns file I/O and never state transitions. The two meet at
        exactly this boolean seam.
        """
        from stt_hub.result_normalizer import ResultNormalizer

        normalizer = ResultNormalizer(
            storage_root=self.storage_root,
            metrics=self.metrics,
            default_model=self.settings.default_model,
        )
        self.result_normalizer = normalizer
        database = self.database

        def record(job_id: str, document: Any) -> bool:
            """Bind the job's model, normalize, persist artifacts, record locator.

            Three steps, and the verdict is only ``True`` when all three stuck:

            1. read the job row (short store call) to learn its ``model``, which
               the canonical document must carry and the upstream body does not;
            2. normalize and write the artifacts - **all** file I/O, no store
               transaction open (the WP5 invariant: the recorder does the I/O
               *between* the reconciler's short transactions);
            3. persist the locator and the canonical hash on the job row.

            A failure in step 3 is a failure of the whole call: a job marked
            ``completed`` whose locator never landed would answer ``500`` on
            ``GET .../result`` forever. Returning ``False`` keeps it reconciling,
            and the artifacts already on disk are simply rewritten next pass -
            the write is idempotent.
            """
            try:
                row = database.get_job(job_id)
            except Exception:  # pragma: no cover - store failure is not a result
                return False
            if row is None:
                return False
            model = row.get("model")
            if isinstance(model, str) and model:
                normalizer.bind_model(job_id, model)

            if not normalizer(job_id, document):
                return False

            normalized = normalizer.last
            if normalized is None:  # pragma: no cover - a True verdict set it
                return False
            try:
                database.record_result(
                    job_id,
                    normalized.locator_json(),
                    normalized.sha256,
                    normalized.document.get("schema_version", "1"),
                )
            except Exception:
                # The store refused (a cancelled job, a vanished row, a write
                # failure). The artifacts are real but no job points at them, so
                # the honest verdict is "not stored".
                return False
            return True

        return record

    def build_dispatcher(self) -> Any:
        """Construct the process's single dispatcher from the shared seams.

        The dispatcher reuses ``self.nyralei_client`` - the *same* object the
        readiness probe and the routes use - so one process talks to the upstream
        through exactly one connection pool and one configuration. Building a
        second client here is the failure mode this method exists to make
        impossible.

        When no recorder was injected, the production one is built here (WP6) so
        that a deployed facade completes jobs with real artifacts. ``None`` is
        only ever passed through for a caller that explicitly wants the
        reconciler's honest refusal (``reconciler._no_recorder``): a job that
        keeps reconciling is recoverable, a job that says ``completed`` with a
        missing artifact is not.
        """
        from stt_hub.dispatcher import Dispatcher

        if self.nyralei_client is None:
            return None
        recorder = self.result_recorder
        if recorder is None:
            try:
                recorder = self.build_result_recorder()
            except Exception:  # pragma: no cover - construction is inert
                recorder = None
            else:
                self.result_recorder = recorder
        return Dispatcher(
            database=self.database,
            client=self.nyralei_client,
            settings=self.settings,
            result_recorder=recorder,
            metrics=self.metrics,
            garage_presigner=self.garage_presigner,
        )

    def build_cancel_service(self) -> Any:
        """Construct the WP7 cancel decision service.

        It gets ``self.nyralei_client`` - the *same* object the dispatcher and
        ``/readyz`` use - so "the upstream cancel was attempted" is a statement
        about one client, one configuration and one connection pool. The current
        pin has no cancel route, so the call is a guaranteed-no-I/O capability
        refusal (``NyraleiClient.cancel`` raises before building a request); the
        object is still handed over so a future pin that gains the route needs no
        change here (PRD section 3: "若 Nyrale 有 cancel API 则调用").
        """
        from stt_hub.cancel import CancelService

        return CancelService(
            database=self.database,
            client=self.nyralei_client,
            metrics=self.metrics,
        )

    def build_cleaner(self) -> Any:
        """Construct the WP7 retention cleaner and its thread.

        The cleaner is built even when the task is not started, so a test (and an
        operator's one-off script) can run exactly one deterministic pass with
        ``deps.cleaner.run_once()``.
        """
        from stt_hub.cleanup import CleanupTask, RetentionCleaner

        cleaner = RetentionCleaner(
            database=self.database,
            settings=self.settings,
            metrics=self.metrics,
        )
        task = CleanupTask(
            cleaner=cleaner,
            metrics=self.metrics,
            interval_seconds=float(self.settings.cleanup_interval_seconds),
        )
        self.cleaner = cleaner
        self.cleanup_task = task
        return task


# --------------------------------------------------------------------------- #
# J5: the production outbox consumer (JetStream command publisher)
# --------------------------------------------------------------------------- #


class CommandPublisherLoop:
    """Run the J3 :class:`~stt_hub.server.jetstream.CommandPublisher` in-process.

    This is the J5 cutover's production outbox consumer, and the *only* one: the
    legacy facade dispatcher is no longer started by the target entrypoint, and
    ``assert_single_active_consumer`` refuses the combination where both would
    run.

    The loop is deliberately small and deliberate about its boundaries:

    * it owns one event loop task; every pass is one bounded store claim plus the
      broker calls for the rows it claimed (never a store lock held across the
      network - the publisher's own contract);
    * a broker outage is **not** a crash and **not** a terminal state. A failed
      connect is retried with a bounded, capped backoff and the loop keeps
      ticking; a failed publish pass records ``retry`` bookkeeping on the rows it
      could not publish and the next pass tries again. The publisher's own
      ``connect()``-before-probe path re-establishes the connection, so no second
      reconnect state machine lives here - but the **task never exits** while the
      process is alive. This is PRD section 5/7's "degrade within the outbox
      bound" property: an unreachable broker must not permanently stop a Server
      that is still accepting work.
    * ``running`` therefore means "the loop is alive", not "the broker is up".
      ``connected`` is the current connection fact and ``last_error`` the last
      failure class, which is what :func:`_publisher_check` reports.
    * the loop never creates a Job, an attempt or a second queue. It only moves
      an existing ``kind='command'`` publish intent to the broker.
    """

    def __init__(
        self,
        publisher: Any,
        *,
        interval_seconds: float,
        reconnect_wait_seconds: float = 0.5,
        max_backoff_seconds: float = 30.0,
    ) -> None:
        self._publisher = publisher
        self._interval = max(0.01, float(interval_seconds))
        self._base_backoff = max(0.05, float(reconnect_wait_seconds))
        self._max_backoff = max(self._base_backoff, float(max_backoff_seconds))
        self._task: Any = None
        self._stop = threading.Event()
        self._backoff = self._base_backoff
        self.started = False
        self.connected = False
        self.connect_attempts = 0
        self.passes = 0
        self.failures = 0
        self.last_error: str | None = None

    @property
    def running(self) -> bool:
        """Whether the loop task is alive (never "the broker is reachable")."""
        return bool(self._task is not None and not self._task.done())

    async def _connect(self) -> None:
        await self._publisher.start()

    def _connection_fact(self) -> bool:
        """The transport's own connection state when it exposes one."""
        try:
            transport = getattr(self._publisher, "_transport", None)
            connected = getattr(transport, "connected", None)
            if isinstance(connected, bool):
                return connected
        except Exception:  # pragma: no cover - defensive
            pass
        return self.connected

    async def _try_connect(self) -> bool:
        """One connect attempt. Never raises; records the outcome."""
        self.connect_attempts += 1
        try:
            await self._connect()
        except Exception as exc:
            self.connected = False
            self.last_error = type(exc).__name__
            log_event("publisher.connect_failed", error_class=type(exc).__name__)
            return False
        self.connected = True
        self.started = True
        self.last_error = None
        self._backoff = self._base_backoff
        return True

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.sleep(seconds)
        except asyncio.CancelledError:  # pragma: no cover - shutdown
            raise

    async def _run(self) -> None:
        """Stay alive forever; reconnect with a bounded capped backoff.

        The one property that matters here: **this task never returns while the
        process is running**. A broker that is down at start-up (or that goes
        down later) is a degraded state the Server buffers through, not a reason
        to stop being a publisher.
        """
        while not self._stop.is_set():
            if not self._connection_fact():
                await self._try_connect()
            if not self._connection_fact():
                # Bounded, capped backoff: a dead broker must not become a hot
                # loop, and a broker that comes back must be picked up without a
                # restart. The delay resets on the first successful connect.
                delay = self._backoff
                self._backoff = min(self._backoff * 2.0, self._max_backoff)
                await self._sleep(delay)
                continue
            try:
                await self._publisher.publish_due()
                self.passes += 1
                self.last_error = None
            except Exception as exc:  # pragma: no cover - defensive
                self.failures += 1
                self.last_error = type(exc).__name__
                self.connected = False
                log_event("publisher.pass_failed", error_class=type(exc).__name__)
                await self._sleep(self._backoff)
                self._backoff = min(self._backoff * 2.0, self._max_backoff)
                continue
            await self._sleep(self._interval)

    def start(self) -> "CommandPublisherLoop":
        """Schedule the loop on the running event loop (lifespan-owned)."""
        self._task = asyncio.ensure_future(self._run())
        return self

    async def stop(self) -> None:
        self._stop.set()
        task = self._task
        if task is None:
            return
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):  # pragma: no cover - shutdown
            pass
        try:
            await self._publisher.aclose()
        except Exception:  # pragma: no cover - best effort during shutdown
            pass
        self._task = None


def _build_publisher(deps: JobViewDeps) -> Any:
    """Construct the command publisher from settings, or ``None`` when unusable.

    ``None`` (no broker URL configured, a missing client library, an invalid
    transport contract) is recorded in ``deps.publisher_error`` and surfaced by
    ``/readyz`` rather than raised out of start-up: an instance that cannot
    publish still serves reads and accepts work, and an operator needs
    ``/readyz`` to say *why* the execution plane is not draining.
    """
    from stt_hub.server.jetstream import CommandPublisher, NatsTaskTransport

    try:
        config = deps.settings.jetstream_config()
        transport = NatsTaskTransport(config)
        publisher = CommandPublisher(deps.database, transport, config)
    except Exception as exc:
        deps.publisher_error = type(exc).__name__
        log_event("publisher.build_failed", error_class=type(exc).__name__)
        return None
    deps.publisher_error = None
    return publisher


def _build_broker_observer(deps: JobViewDeps, *, enabled: bool) -> Any:
    """Build the J7 read-only broker observer, or ``None`` when inapplicable.

    Three cases produce ``None``, and each one means "the panel says unknown"
    rather than "the panel says zero":

    * no broker is configured at all (there is nothing to observe);
    * the execution-plane publisher is not running for this application (a test,
      a CLI, an explicit read-only instance) - the panel then has no execution
      plane to report on either;
    * the sampling cadence is configured to ``0`` (an operator who does not want
      the extra connection).

    The observer gets its **own** transport instance. It must not share the
    publisher's: the publisher owns its connection on the application's event
    loop, while the observer samples from its own thread, and two threads
    driving one asyncio transport is exactly the kind of coupling that turns a
    diagnostic feature into an outage.
    """
    if not enabled:
        return None
    if float(getattr(deps.settings, "operator_broker_sample_seconds", 0.0)) <= 0:
        return None
    if not (deps.settings.nats_url or "").strip():
        return None

    from stt_hub.server.jetstream import NatsTaskTransport

    try:
        config = deps.settings.jetstream_config()
        transport = NatsTaskTransport(config)
    except Exception as exc:
        # A broker observation that cannot be built is not a start-up failure:
        # the panel reports "unknown" and the Server keeps serving. Recorded as a
        # fixed token (never an exception message).
        log_event("operator.broker_observer_unavailable", error_class=type(exc).__name__)
        return None
    return BrokerObserver(
        transport,
        interval_seconds=float(deps.settings.operator_broker_sample_seconds),
    )


def _start_publisher(deps: JobViewDeps, *, enabled: bool) -> CommandPublisherLoop | None:
    """Start the new outbox consumer, or report why it is not running."""
    if not enabled:
        return None
    publisher = deps.publisher or _build_publisher(deps)
    if publisher is None:
        return None
    deps.publisher = publisher
    loop = CommandPublisherLoop(
        publisher,
        interval_seconds=float(deps.settings.nats_publish_interval_seconds),
        reconnect_wait_seconds=float(deps.settings.nats_reconnect_time_wait_seconds),
    )
    try:
        loop.start()
    except Exception as exc:  # pragma: no cover - no running loop
        deps.publisher_error = type(exc).__name__
        return None
    deps.publisher_loop = loop
    return loop


def _publisher_check(deps: JobViewDeps, *, enabled: bool) -> dict[str, Any]:
    """``/readyz`` view of the J5 execution-plane consumer, per PRD sections 5/7.

    Readiness here answers one question: **can this instance keep accepting work
    within its declared bounds?** - not "is the broker reachable this instant".
    PRD section 7 is explicit that a Worker being offline (and, by the same
    bounded-buffer rule, a broker being offline) must not stop intake while the
    outbox/storage budgets hold, while a broken database/storage must refuse.

    Four states:

    * **not enabled, and this application does not need a consumer** (a test, a
      CLI, an explicitly read-only instance) -> informational ``ok``;
    * **not enabled, but this is the production entrypoint** (no outbox consumer
      at all) -> **gates**: the load-bearing J5/H1 failure mode. A Server that
      writes ``kind='command'`` rows nobody consumes would leave every Job in
      ``queued`` while claiming to be ready;
    * **enabled, loop alive**: healthy when the broker is connected; **still
      ready** (``ok``, degraded detail) when the broker is currently unreachable
      but the ``kind='command'`` outbox is under its configured bound - that is
      the bounded degrade of PRD section 7, and the publisher retries with
      backoff rather than exiting;
    * **enabled but the outbox is at its configured bound**
      (``STT_HUB_OUTBOX_MAX_PENDING``) -> **gates**: the declared "stop accepting
      more work" signal. A build failure or a dead loop also gates, because then
      nothing can drain at all.
    """
    if not enabled:
        if getattr(deps, "publisher_required", False):
            return {
                "check": "publisher",
                "ok": False,
                "detail": "no outbox consumer is enabled for this application",
            }
        return {
            "check": "publisher",
            "ok": True,
            "informational": True,
            "detail": "publisher is not enabled for this application",
        }
    if deps.publisher_error:
        return {
            "check": "publisher",
            "ok": False,
            "detail": f"publisher failed to start ({deps.publisher_error})",
        }
    loop = deps.publisher_loop
    publisher = deps.publisher
    if publisher is None or loop is None or not loop.running:
        return {
            "check": "publisher",
            "ok": False,
            "detail": "publisher is not running",
        }
    try:
        pressure = publisher.outbox_pressure()
    except Exception as exc:  # pragma: no cover - defensive
        return {"check": "publisher", "ok": False, "detail": type(exc).__name__}
    if not bool(pressure.get("under_limit", True)):
        return {
            "check": "publisher",
            "ok": False,
            "detail": "command outbox is at its configured backlog bound",
        }
    if not bool(loop.connected):
        return {
            "check": "publisher",
            "ok": True,
            "degraded": True,
            "detail": "broker unreachable / outbox buffering",
        }
    return {"check": "publisher", "ok": True, "detail": "publisher is running"}


# --------------------------------------------------------------------------- #
# Idempotent-replay lookup (WP2 part 2)
# --------------------------------------------------------------------------- #
#
# The store API is frozen by WP1, so the one read the upload intake needs -
# "does ``(client_id, idempotency_key)`` already exist?" - is expressed here as
# a *read-only observer* over ``Database``. It is not a second implementation of
# anything: the partial unique index ``jobs_idem`` remains the arbiter of
# idempotency (``Database.create_job`` handles the lost race by returning the
# winner's row), and this helper exists only to avoid writing a second copy of
# the bytes before that race is resolved.
#
def _jobs_by_status(database: store.Database) -> dict[str, int] | None:
    """Live job counts per public status, or ``None`` when unreadable.

    Delegates to the store's public, locked read; never runs inside a write
    transaction and never interleaves file or network I/O.
    """
    try:
        return database.count_jobs_by_status()
    except Exception:  # pragma: no cover - store failure is reported by /readyz
        return None


def create_app(
    settings: Settings,
    *,
    nyralei_client: Any = None,
    run_dispatcher: bool = False,
    result_recorder: Any = None,
    run_cleanup: bool = False,
    run_publisher: bool = False,
    require_publisher: bool = False,
) -> FastAPI:
    """Build the facade application from an explicit :class:`Settings`.

    The environment is *not* read here: a caller (production entrypoint or a
    test) decides where settings come from. The database is opened and migrated
    eagerly so a broken deployment fails at start-up rather than on the first
    request; ``ConfigError``/``StoreError`` propagate to the caller.

    ``nyralei_client`` is the upstream seam (WP4). When it is omitted the client
    is built from settings - so production and the default test path share one
    construction rule - and an injected value replaces it wholesale. WP5's
    dispatcher takes the dispatcher-facing client from
    ``app.state.deps.nyralei_client`` rather than building its own, which is why
    the instance is held in exactly one place. Passing ``nyralei_client`` is the
    only supported way for a test to reach the upstream channel without a
    network: a client built over ``httpx.MockTransport`` or over the fake
    upstream server in ``tests/fakes/fake_nyralei.py``.

    ``run_dispatcher`` (WP5) decides whether the application starts the
    single active dispatcher on lifespan startup. It defaults to **False** so
    that building an application never starts a background thread implicitly:
    the production entrypoint opts in, and a test that wants dispatch drives
    ``app.state.deps.dispatcher.run_once()`` itself - deterministic, no sleeps,
    no ordering races between a background loop and the test's own store writes.
    When it is True the lifespan starts the dispatcher after start-up recovery
    and stops it on shutdown; a failure to acquire the single-active-dispatcher
    lock is recorded in ``deps.dispatcher_error`` and surfaces through
    ``/readyz`` rather than killing the HTTP layer (a facade that can still
    answer reads and accept jobs while a human fixes the duplicate process is
    more useful than one that refuses to boot).

    ``result_recorder`` is the WP6 result seam, passed through to the
    dispatcher. ``None`` means "not wired yet": see
    :meth:`JobViewDeps.build_dispatcher`.

    ``run_cleanup`` (WP7) is the retention task's equivalent of
    ``run_dispatcher``, and follows the same rule for the same reason: nothing
    is started unless the deployment asks, so a test or a CLI can build an
    application without acquiring a timer. A running cleanup task **never** gates
    ``/readyz`` - see :func:`_cleanup_check` - because a facade that cannot clean
    up yet can still serve work, and the failure mode worth alarming on ("cleanup
    stopped") is published as a metric and a log line instead.
    """
    if not isinstance(settings, Settings):  # pragma: no cover - defensive
        raise TypeError("create_app requires a Settings instance")

    # H1: exactly one outbox consumer may ever be active in one process. The
    # legacy facade dispatcher and the JetStream command publisher are
    # mutually exclusive, and the combination is refused *before* anything is
    # constructed - a deployment cannot be "switched over" by simply turning the
    # new one on while the old one still runs.
    jetstream_module.assert_single_active_consumer(
        jetstream_publisher_enabled=bool(run_publisher),
        legacy_dispatcher_active=bool(run_dispatcher),
    )

    settings.storage_dir.mkdir(parents=True, exist_ok=True)
    database = store.Database(settings.db_path)
    database.ensure_client(settings.client_id, auth_module.hash_token(settings.client_token))

    metrics = Metrics()
    deps = JobViewDeps(settings, database, metrics)
    deps.result_recorder = result_recorder
    deps.dispatcher_enabled = bool(run_dispatcher)
    deps.cleanup_enabled = bool(run_cleanup)
    deps.publisher_enabled = bool(run_publisher)
    deps.publisher_required = bool(require_publisher)
    deps.nyralei_client = (
        nyralei_client if nyralei_client is not None else deps.build_nyralei_client()
    )
    # Cancel and cleanup are built eagerly. Both constructions are inert - no
    # thread, no socket, no store call - so building them here means the routes
    # and ``/metrics`` never depend on the lifespan having run, which is what
    # makes ``TestClient(app)`` without a context manager a supported shape.
    deps.cancel_service = deps.build_cancel_service()
    deps.build_cleaner()
    # J7: the read-only broker observation behind the operator panel. Built
    # eagerly (it opens no socket until the lifespan starts it) so the panel's
    # route never depends on the lifespan having run, and so a test can inject
    # its own observer before driving one sample.
    deps.broker_observer = _build_broker_observer(deps, enabled=bool(run_publisher))

    @asynccontextmanager
    async def _lifespan(application: FastAPI) -> AsyncIterator[None]:
        """Own the background tasks' lifetime: start after boot, stop on shutdown.

        Both tasks are blocking loops, so they run in their own threads rather
        than on the event loop - a loop that polls SQLite and blocks on HTTP
        would stall every request. Starting them here (rather than in
        ``create_app``) is what makes the application object safe to construct in
        a test or a CLI without spawning anything.
        """
        started = _start_dispatcher(deps, enabled=run_dispatcher)
        publisher_loop = _start_publisher(deps, enabled=run_publisher)
        cleanup = _start_cleanup(deps, enabled=run_cleanup)
        # The J7 broker sampler is a read-only observer on its own connection and
        # its own thread. It is started last and stopped first: it must never be
        # the reason another component cannot come up, and a shutdown must not
        # wait for it.
        if deps.broker_observer is not None:
            deps.broker_observer.start()
        try:
            yield
        finally:
            if deps.broker_observer is not None:
                deps.broker_observer.stop()
            if cleanup is not None:
                cleanup.stop()
            if publisher_loop is not None:
                await publisher_loop.stop()
            if started is not None:
                started.stop()
            database.close()

    app = FastAPI(
        title="stt-hub facade",
        version="1.0.0",
        docs_url=None,
        redoc_url=None,
        lifespan=_lifespan,
    )
    app.state.deps = deps
    app.state.settings = settings
    app.state.database = database
    # Top-level mirrors of the two loop switches. The authoritative flags live on
    # ``deps`` (the lifespan and /readyz consult those), but a release check or an
    # operator must be able to ask the app itself whether it was asked to run the
    # dispatcher and the cleanup loop without knowing the internal container, so
    # the same booleans are published here too.
    app.state.dispatcher_enabled = bool(run_dispatcher)
    app.state.cleanup_enabled = bool(run_cleanup)
    app.state.publisher_enabled = bool(run_publisher)
    app.state.publisher_required = bool(require_publisher)
    # An eager dispatcher is exposed on the state even when the lifespan has not
    # run yet (``TestClient`` without a context manager, for instance), so a test
    # always has one object to call ``run_once`` on.
    if not run_dispatcher:
        deps.dispatcher = _build_dispatcher_safely(deps)

    # The J7 read-only panel reads its broker facts from the observer's last
    # sample (never from the broker directly), so the observer is published on
    # the application state where the routes can find it.
    app.state.broker_observer = deps.broker_observer

    install_error_handlers(app)

    # -- create routes ------------------------------------------------------ #
    #
    # ``POST /v1/transcriptions`` and ``POST /v1/audio/transcriptions`` share one
    # intake implementation (``server/intake.py``): the same validation, the same
    # idempotency semantics and the same 202 canonical Job. Both are declared as
    # sync endpoints there, for the same reason as every other route below.
    #
    # The routes are registered one by one rather than through
    # ``app.include_router``: this FastAPI version stores an included router as a
    # lazy ``_IncludedRouter`` wrapper and only expands it when the stack is
    # built, so ``app.routes`` - which the route-set tests inspect - would not
    # contain the create paths at all, and neither would ``app.openapi()`` until
    # something else happened to build the stack. Registering each ``APIRoute``
    # directly keeps the application's route table static and honest.
    for _route in intake_module.router.routes:
        app.router.routes.append(_route)

    # -- middleware --------------------------------------------------------- #

    @app.middleware("http")
    async def _request_context(request: Request, call_next: Callable[..., Any]) -> Response:  # type: ignore[valid-type]
        """Assign a request id, time the request, and record one metric.

        The id is bound before anything else can fail, so every error path
        (including authentication) carries it. The route template is resolved
        from the matched route after the response, which is what keeps real job
        ids out of metric labels.

        This middleware also stamps the response itself. FastAPI wraps every
        route in ``wrap_app_handling_exceptions``, which has two consequences
        that shape the code below:

        * an ``ApiError`` raised in a *sync* endpoint's worker thread is
          converted into the documented envelope by the registered handler and
          sent from inside ``call_next``, so it comes back here as an ordinary
          response - nothing special is needed for the usual case;
        * an exception that is *not* handled (or that a handler re-raises)
          propagates out of ``call_next`` after that handler already sent its
          envelope. ``call_next`` then raises and the response never reaches the
          stamping below, so the ``except`` branch stamps the already-sent
          response by wrapping ``send``.

        Both paths therefore end up with the same headers, which is what
        ``test_response_always_carries_a_request_id`` and the sync-envelope
        tests in ``tests/e2e/test_m1_public_api.py`` require.
        """
        inbound = request.headers.get(REQUEST_ID_HEADER)
        if isinstance(inbound, str) and _REQUEST_ID_RE.match(inbound):
            request_id = inbound
        else:
            request_id = REQUEST_ID_PREFIX + secrets.token_hex(16)
        request.state.request_id = request_id
        request.state.client_id = None
        # Resolve the route template *before* calling the next handler: an error
        # raised (or handler response returned) inside must still be attributable
        # to the right route, and the exception handlers read this label.
        request.state.route_template = _resolve_route_template(request)

        started = time.perf_counter()
        try:
            response = await call_next(request)
        except BaseException as exc:
            elapsed = time.perf_counter() - started
            route = _matched_route_template(request)
            status_code = _error_status_of(exc)
            metrics.observe_request(request.method, route, status_code, elapsed)
            log_event(
                "request.failed",
                request_id=request_id,
                method=request.method,
                route=route,
                status_code=status_code,
                duration_ms=round(elapsed * 1000.0, 3),
                error_code=_error_code_of(exc),
            )
            raise

        elapsed = time.perf_counter() - started
        route = _matched_route_template(request)
        request.state.route_template = route
        status_code = int(getattr(response, "status_code", 500))
        response.headers[REQUEST_ID_HEADER] = request_id
        response.headers[ROUTE_HEADER] = route
        metrics.observe_request(request.method, route, status_code, elapsed)
        log_event(
            "request.completed",
            request_id=request_id,
            client_id=getattr(request.state, "client_id", None),
            method=request.method,
            route=route,
            status_code=status_code,
            duration_ms=round(elapsed * 1000.0, 3),
        )
        return response

    # -- health, readiness, metrics ----------------------------------------- #

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        """Liveness only: no dependency is checked here (PRD section 8)."""
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> Response:
        return _readiness_response(deps)

    @app.get("/metrics")
    def metrics_endpoint() -> Response:
        return _metrics_response(deps)

    # -- canonical job API -------------------------------------------------- #
    #
    # Every route below is declared with ``def`` rather than ``async def`` on
    # purpose: FastAPI then runs the body in AnyIO's worker thread pool. The
    # durable store is a *blocking* stdlib sqlite3 connection (WP1) and the
    # artifact handlers touch the filesystem, so running them on the event loop
    # would stall every concurrent request - and, once WP5 adds the dispatcher,
    # its store writes too. Blocking work belongs off the loop; the sync form
    # is the documented way to get that in FastAPI.

    @app.get("/v1/transcriptions")
    def list_transcriptions(
        request: Request,
        status: str | None = None,
        limit: int = DEFAULT_LIST_LIMIT,
        cursor: str | None = None,
        client: dict[str, Any] = Depends(auth_module.require_client),
    ) -> dict[str, Any]:
        client_id = _client_id(request)
        if status is not None and status not in c.FACADE_STATES:
            raise ApiError("invalid_request", "status must be a facade job state")
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ApiError("invalid_request", "limit must be an integer")
        if limit < MIN_LIST_LIMIT or limit > MAX_LIST_LIMIT:
            raise ApiError(
                "invalid_request",
                f"limit must be between {MIN_LIST_LIMIT} and {MAX_LIST_LIMIT}",
            )
        if cursor is not None and not isinstance(cursor, str):
            raise ApiError("invalid_request", "cursor must be a string")

        rows, next_cursor = database.list_jobs(
            client_id, status=status, limit=limit, cursor=cursor
        )
        return {
            "data": [
                _job_view(row, request) for row in _annotate_progress(deps, rows)
            ],
            "next_cursor": next_cursor,
        }

    @app.get("/v1/transcriptions/{job_id}")
    def get_transcription(
        request: Request,
        job_id: str,
        client: dict[str, Any] = Depends(auth_module.require_client),
    ) -> dict[str, Any]:
        row = database.get_job_for_client(job_id, _client_id(request))
        if row is None:
            raise _not_found()
        return _job_view(_annotate_progress(deps, [row])[0], request)

    @app.post("/v1/transcriptions/{job_id}/cancel")
    def cancel_transcription(
        request: Request,
        job_id: str,
        client: dict[str, Any] = Depends(auth_module.require_client),
    ) -> dict[str, Any]:
        """Cancel a job (PRD section 3, A13).

        The response is always ``200`` with the canonical Job document, and the
        body is the row that was actually committed. Four cases, and the
        difference between them is the whole point of the endpoint:

        * ``queued`` / ``submitting`` -> **reliable** cancellation: the job is
          terminal ``cancelled`` and its outbox command is retired in the same
          store transaction, so no submit can follow (the dispatcher's own guards
          make that hold even across a restart);
        * ``processing`` -> **best-effort** cancellation: the pinned upstream has
          no cancel endpoint, so the facade records the client's decision
          locally and discards every late observation - a late result cannot
          overwrite the status, the locator, the hash or the timestamps. The
          upstream request itself keeps running, which is a recorded limitation,
          not a hidden one;
        * already ``cancelled`` -> ``200`` with the same Job and the *original*
          ``cancelled_at`` (idempotent, no write);
        * ``completed`` / ``failed`` -> ``409 invalid_state``: terminal states
          are irreversible and a finished job has nothing left to cancel.

        Another client's job, and a job that does not exist, both answer ``404``
        through the same envelope, so the response cannot be used to probe for
        the existence of another client's work (A03).
        """
        row = database.get_job_for_client(job_id, _client_id(request))
        if row is None:
            raise _not_found()

        outcome = deps.cancel_service.cancel(row)
        if outcome.is_terminal_rejection:
            raise ApiError(
                "invalid_state",
                f"job in state {outcome.status!r} cannot be cancelled",
            )
        # Re-read rather than rendering the pre-decision row: for the idempotent
        # case the store is the authority on ``cancelled_at``, and for the
        # cancelled case the row the store returned *is* what was committed.
        return _job_view(
            _annotate_progress(deps, [_reload_or(database, job_id, row)])[0], request
        )

    @app.get("/v1/transcriptions/{job_id}/result")
    def get_transcription_result(
        request: Request,
        job_id: str,
        client: dict[str, Any] = Depends(auth_module.require_client),
    ) -> Response:
        """Canonical result document.

        ``409 invalid_state`` while the job is not completed; ``500
        internal_error`` when the job claims to be completed but has no stored
        locator (an inconsistency that must not look like "no result yet").
        """
        row = database.get_job_for_client(job_id, _client_id(request))
        if row is None:
            raise _not_found()
        if row["status"] != "completed":
            raise ApiError("invalid_state", "result not ready")

        relative = _artifact_relative_path(row, "json")
        if not relative:
            if _locator_was_cleaned(row):
                # Retention cleanup reclaimed the result; the job row remains (by
                # design) so the Job document and the listing still work, but the
                # content is gone and saying so is the honest answer.
                raise ApiError("not_found", "result was removed by retention cleanup")
            raise ApiError("internal_error", "result locator is missing")
        try:
            path = _resolve_artifact_path(settings.storage_dir, relative)
        except _LocatorRejected:
            raise ApiError("internal_error", "result locator is not usable") from None
        if not path.is_file():
            if _locator_was_cleaned(row):
                raise ApiError("not_found", "result was removed by retention cleanup")
            raise ApiError("internal_error", "result artifact is missing")

        body = path.read_bytes()
        expected = row.get("result_sha256")
        if isinstance(expected, str) and expected and hashlib.sha256(body).hexdigest() != expected:
            # Integrity check: a stored artifact that no longer matches its
            # recorded hash is a fault, not a valid result.
            raise ApiError("internal_error", "result artifact failed its integrity check")
        return Response(content=body, media_type="application/json")

    @app.get("/v1/transcriptions/{job_id}/artifact/{artifact}")
    def get_transcription_artifact(
        request: Request,
        job_id: str,
        artifact: str,
        client: dict[str, Any] = Depends(auth_module.require_client),
    ) -> Response:
        """Stream one artifact (``json``/``txt``/``srt``)."""
        if artifact not in ARTIFACT_SPECS:
            raise ApiError("invalid_request", "unknown artifact name")

        row = database.get_job_for_client(job_id, _client_id(request))
        if row is None:
            raise _not_found()
        if row["status"] != "completed":
            raise ApiError("invalid_state", "artifact not ready")

        key, media_type = ARTIFACT_SPECS[artifact]
        relative = _artifact_relative_path(row, key)
        if not relative:
            # `json` and `txt` are written for every normalized result, so a
            # missing locator for them is an internal inconsistency (500).
            # `srt` is *optional*: WP6 generates it only when at least one
            # segment carries both timestamps, and a result without timing
            # legitimately has no SRT at all. That is a 404 - the artifact does
            # not exist - not a fault, and certainly not fabricated content.
            #
            # WP7 adds the third case: retention cleanup removed the content
            # (the locator carries the cleaned marker). That is also a 404 - the
            # artifact really is gone - and *not* the 500 an unmarked missing
            # locator would be, which keeps a configured cleanup from
            # manufacturing an operator-visible fault.
            if artifact == OPTIONAL_ARTIFACT or _locator_was_cleaned(row):
                raise ApiError("not_found", "artifact was not generated for this result")
            raise ApiError("internal_error", "artifact locator is missing")
        try:
            path = _resolve_artifact_path(settings.storage_dir, relative)
        except _LocatorRejected:
            raise ApiError("internal_error", "artifact locator is not usable") from None
        if not path.is_file():
            # A locator that names a file which is gone is a fault for the
            # artifacts that must exist; for the optional one it is the same
            # "was never generated" answer as above, which keeps a crash
            # between "generate" and "record" honest instead of a 500. After a
            # cleanup pass it is a genuine 404 as well (WP7).
            if artifact == OPTIONAL_ARTIFACT or _locator_was_cleaned(row):
                raise ApiError("not_found", "artifact was not generated for this result")
            raise ApiError("internal_error", "artifact is missing")

        return FileResponse(path, media_type=media_type)

    # -- internal Worker surface (J4) --------------------------------------- #
    #
    # ``/internal/v1`` is mounted here and nowhere else. Mounting is the *whole*
    # J4 runtime change: it activates no publisher, rewrites no public create
    # path and touches no readiness check (H1 - J5 owns the atomic cutover). The
    # API is authenticated against the configured Worker identity/secret only, so
    # a client credential cannot reach it, and its canonical decisions are calls
    # into the J2 store rather than a second state machine.
    internal_api.install_internal_api(app)

    # -- read-only operator panel (J7) -------------------------------------- #
    #
    # ``/operator`` is mounted here and nowhere else, with the *operator*
    # credential (never the client or Worker one) and read-only ``GET`` routes
    # only. Mounting it starts nothing: the broker observer is created above and
    # started by the lifespan, and the page renders from stored facts plus that
    # observer's last sample. Nothing on this surface writes a row, publishes a
    # message or touches a Worker (PRD section 7).
    install_operator_api(app, settings)

    # The header stamping middleware has to sit *outside* everything Starlette
    # builds, including `ServerErrorMiddleware`, because an exception handler
    # sends its envelope from deep inside the router and then lets the exception
    # keep propagating. Only a wrapper around the finished stack sees that
    # response. `middleware=[...]` cannot do this: Starlette inserts user
    # middleware *inside* `ServerErrorMiddleware`.

    return app


def _reload_or(
    database: store.Database, job_id: str, fallback: dict[str, Any]
) -> dict[str, Any]:
    """Re-read a job row after a cancel decision, falling back to ``fallback``.

    The fallback is the row the route already read, so a store read that fails
    at this point degrades to the pre-decision document rather than turning a
    successful cancel into a ``503``. That is the right direction: the decision
    has already been committed, and the client can always re-read the Job.
    """
    try:
        row = database.get_job(job_id)
    except Exception:  # pragma: no cover - a store failure is not a cancel failure
        return fallback
    return row if row is not None else fallback


def _build_dispatcher_safely(deps: JobViewDeps) -> Any:
    """Build the dispatcher, or return ``None`` when the upstream is unconfigured.

    Construction is inert (no thread, no socket), so this can run at
    ``create_app`` time for every application, including the ones a test builds
    purely to exercise the HTTP layer. A failure is recorded as a fixed token in
    ``deps.dispatcher_error`` and never propagated: an application that cannot
    dispatch can still serve reads, and failing construction would turn a
    dispatcher problem into a boot failure.
    """
    try:
        return deps.build_dispatcher()
    except Exception as exc:  # pragma: no cover - construction is inert
        deps.dispatcher_error = type(exc).__name__
        return None


def _start_dispatcher(deps: JobViewDeps, *, enabled: bool) -> Any:
    """Start the single active dispatcher for this application, if enabled.

    Returns the started dispatcher (so the lifespan can stop it) or ``None``.
    When ``enabled`` is false, or no upstream client is configured, the
    dispatcher is simply not started - a facade with no execution plane has
    nothing to dispatch to, and ``/readyz`` already fails for that reason.

    A failure to start (most importantly :class:`AlreadyRunningError`, which
    means a second dispatcher already holds the process lock) is recorded in
    ``deps.dispatcher_error`` and reported by ``/readyz``. It is deliberately not
    fatal to the HTTP layer: refusing to serve reads and rejects is a worse
    outcome than serving them while loudly reporting that dispatching is off.
    """
    deps.dispatcher_error = None
    if not enabled:
        if deps.dispatcher is None:
            deps.dispatcher = _build_dispatcher_safely(deps)
        return None
    dispatcher = deps.dispatcher or _build_dispatcher_safely(deps)
    if dispatcher is None:
        return None
    try:
        dispatcher.start(background=True)
    except Exception as exc:
        deps.dispatcher_error = type(exc).__name__
        return None
    deps.dispatcher = dispatcher
    return dispatcher


def _start_cleanup(deps: JobViewDeps, *, enabled: bool) -> Any:
    """Start the retention cleanup task for this application, if enabled.

    Mirrors :func:`_start_dispatcher` exactly, including the refusal to make a
    background-task problem a boot problem: a failure is recorded as a fixed
    class name in ``deps.cleanup_error`` and reported by ``/readyz`` as an
    **informational** check. Unlike the dispatcher, cleanup never gates
    readiness - a facade that has fallen behind on retention can still serve
    every request correctly, and taking it out of rotation over disk hygiene
    would turn a housekeeping delay into an outage.
    """
    deps.cleanup_error = None
    if not enabled:
        return None
    task = deps.cleanup_task
    if task is None:  # pragma: no cover - always built by create_app
        try:
            task = deps.build_cleaner()
        except Exception as exc:  # pragma: no cover - construction is inert
            deps.cleanup_error = type(exc).__name__
            return None
    try:
        task.start(background=True)
    except Exception as exc:  # pragma: no cover - thread start rarely fails
        deps.cleanup_error = type(exc).__name__
        return None
    return task


def _cleanup_check(deps: JobViewDeps, *, enabled: bool) -> dict[str, Any]:
    """``/readyz`` view of the retention task (WP7).

    Three states, none of which ever gates readiness:

    * not requested for this application -> informational ("not enabled"),
      which is the test/CLI shape and a legitimate embedded shape;
    * requested and running -> informational, ``ok``;
    * requested and not running, or a pass has failed -> **informational and
      not ok**. The document says so plainly (an operator reading ``/readyz``
      should see it) while ``ready`` stays true. The ``detail`` names a fixed
      vocabulary - a failure class name at most - and never a path, a job id or
      an exception message.
    """
    if not enabled:
        return {
            "check": "cleanup",
            "ok": True,
            "informational": True,
            "detail": "cleanup is not enabled for this application",
        }
    if deps.cleanup_error:
        return {
            "check": "cleanup",
            "ok": False,
            "informational": True,
            "detail": f"cleanup failed to start ({deps.cleanup_error})",
        }
    task = deps.cleanup_task
    if task is not None and bool(getattr(task, "running", False)):
        last_error = getattr(task, "last_error", None)
        if last_error:
            return {
                "check": "cleanup",
                "ok": False,
                "informational": True,
                "detail": f"last cleanup pass failed ({last_error})",
            }
        return {
            "check": "cleanup",
            "ok": True,
            "informational": True,
            "detail": "cleanup is running",
        }
    return {
        "check": "cleanup",
        "ok": False,
        "informational": True,
        "detail": "cleanup is not running",
    }


def _dispatcher_check(deps: JobViewDeps, *, enabled: bool) -> dict[str, Any]:
    """``/readyz`` view of the dispatcher (PRD section 8).

    Three states, each with a safe fixed detail vocabulary:

    * no dispatcher was requested for this application -> informational, does
      **not** gate readiness. This is the test/e2e shape and also a legitimate
      embedded shape; failing readiness for it would take a facade that is
      explicitly not dispatching out of rotation.
    * a dispatcher was requested and is running -> healthy;
    * a dispatcher was requested and is not running -> **gates** readiness, and
      the detail names the failure class (``AlreadyRunningError`` and friends)
      but never a message, a path or a job id.
    """
    if not enabled:
        # This application was never asked to dispatch. That is a legitimate
        # shape (a test, a CLI, an embedded app serving reads), so the check is
        # informational and does not gate readiness: failing it would take a
        # facade that is explicitly not dispatching out of rotation.
        return {
            "check": "dispatcher",
            "ok": True,
            "informational": True,
            "detail": "dispatcher is not enabled for this application",
        }
    if deps.dispatcher_error:
        return {
            "check": "dispatcher",
            "ok": False,
            "detail": f"dispatcher failed to start ({deps.dispatcher_error})",
        }
    dispatcher = deps.dispatcher
    if dispatcher is not None and bool(getattr(dispatcher, "running", False)):
        return {
            "check": "dispatcher",
            "ok": True,
            "detail": "dispatcher is running",
        }
    return {
        "check": "dispatcher",
        "ok": False,
        "detail": "dispatcher is not running",
    }


def _resolve_route_template(request: Request) -> str:
    """Template path for the request, resolved *before* routing runs.

    ``request.scope["route"]`` is only populated once the router has matched, so
    the middleware cannot read it up front. Matching the router explicitly is
    what makes the label available to the exception handlers (which is where
    most 4xx lines are produced). The match is read-only and has no side
    effects; the router performs the same match again when it dispatches.

    A request that matches no route collapses to a constant: the raw path is
    client data and may contain a job id, a filename or worse.
    """
    for route in request.app.router.routes:
        try:
            match, _child = route.matches(request.scope)
        except Exception:  # pragma: no cover - defensive
            continue
        if match == Match.FULL:
            path_format = getattr(route, "path_format", None)
            if isinstance(path_format, str) and path_format.startswith("/"):
                return path_format
    return UNMATCHED_ROUTE


def _matched_route_template(request: Request) -> str:
    """Template path of the route that actually handled the request.

    Preferred over :func:`_resolve_route_template` once a response exists: it
    reflects what really ran (including a 405 from a path that matched with the
    wrong method).
    """
    route = request.scope.get("route")
    path_format = getattr(route, "path_format", None)
    if isinstance(path_format, str) and path_format.startswith("/"):
        return path_format
    return _resolve_route_template(request)


def _readiness_response(deps: JobViewDeps) -> JSONResponse:
    """``/readyz``: SQLite migrated+queryable, storage writable, Nyralei usable.

    Nyralei is reported in two separate checks, and the split matters:

    * ``nyralei_config`` is a pure configuration statement (is a base URL set?)
      and is always cheap;
    * ``nyralei`` is the **reachability probe** WP4 adds: one short-timeout
      request through the injected client. It gates readiness **only while the
      legacy channel is still the target** (J5-R1-05): once the JetStream
      execution plane is active, a Server whose topology has no Nyralei must
      still be able to accept work, so the probe is reported as informational
      instead of taking the instance out of rotation. A facade that still relies
      on the legacy channel keeps the original meaning - the whole point of a
      readiness endpoint is to take such an instance out of rotation before a
      client hands it a job.

    The probe is deliberately bounded and non-fatal: ``check_reachable()`` never
    raises and uses a short timeout, so a dark upstream costs at most that
    timeout rather than hanging a probe loop. When no client is configured at
    all (an empty base URL) the check fails for the configuration reason and no
    request is attempted.

    The body lists check names, a coarse boolean and a fixed reason vocabulary -
    never a filesystem path, a hostname, a port, a token or an upstream URL. A
    readiness document is public.
    """
    checks: list[dict[str, Any]] = []

    try:
        versions = deps.database.applied_versions()
        migrated = bool(versions)
        checks.append(
            {
                "check": "database",
                "ok": migrated,
                "detail": "migrations applied" if migrated else "migrations not applied",
            }
        )
    except Exception as exc:
        checks.append({"check": "database", "ok": False, "detail": type(exc).__name__})

    storage_ok = False
    try:
        storage_ok = _storage_writable(deps.storage_root)
    except Exception as exc:  # pragma: no cover - defensive
        checks.append({"check": "storage", "ok": False, "detail": type(exc).__name__})
    else:
        checks.append(
            {
                "check": "storage",
                "ok": storage_ok,
                "detail": "storage root is writable" if storage_ok else "storage root is not writable",
            }
        )

    # The legacy Nyralei channel gates readiness only while it is the target
    # execution path. Once the J5 publisher/execution plane is enabled, this Server
    # completes work through the internal Worker surface and the broker, so the
    # old upstream is no longer a dependency: leaving it as a gate would make the
    # target topology permanently "not ready". Both checks stay in the document
    # (an operator still sees the leftover configuration), but as informational.
    nyaralei_gates = not bool(getattr(deps, "publisher_enabled", False))
    configured = bool(deps.settings.nyralei_base_url)
    checks.append(
        {
            "check": "nyralei_config",
            "ok": configured,
            "informational": not nyaralei_gates,
            "detail": "upstream configuration present"
            if configured
            else "upstream configuration missing",
        }
    )

    checks.append(
        _nyralei_reachability_check(deps, configured=configured, gates=nyaralei_gates)
    )

    # The dispatcher (WP5). Reported in its own check so an operator can tell
    # "this facade does not dispatch" (informational) from "this facade was
    # supposed to dispatch and is not" (a refusal). See
    # ``_dispatcher_check`` for the three states.
    checks.append(
        _dispatcher_check(deps, enabled=bool(deps.dispatcher_enabled))
    )

    # The J5 execution-plane consumer. This is the outbox consumer the target
    # startup path runs; the legacy dispatcher above is only enabled by an
    # explicit ``run_dispatcher`` (a compatibility/rollback shape), and the two
    # can never be enabled together (``create_app`` refuses it up front).
    checks.append(_publisher_check(deps, enabled=bool(deps.publisher_enabled)))

    # The retention cleanup task (WP7) is reported and is *informational* in
    # every state, including "failed to start" and "the last pass failed".
    # Rationale: readiness answers "can this instance serve a client request
    # correctly", and a facade whose disk hygiene is behind serves every request
    # exactly as well as one whose is not. Taking it out of rotation would turn a
    # housekeeping delay into an outage, and the failure an operator actually
    # needs to act on ("cleanup stopped") is published as a metric
    # (``stt_hub_cleanup_last_run_epoch``) and a log line where it belongs.
    checks.append(_cleanup_check(deps, enabled=bool(deps.cleanup_enabled)))

    # The J7 read-only operator panel (PRD section 7). Informational in every
    # state, for the same reason ``cleanup`` is: a deployment without an operator
    # credential is a perfectly healthy Server that simply has no panel - every
    # ``/operator`` request answers 401 - and taking such an instance out of
    # rotation over a missing *diagnostic* surface would turn a monitoring gap
    # into an outage. The check exists so an operator can see the fact
    # (``configured`` vs ``not configured``) rather than infer it from a 401, and
    # its detail names no value.
    checks.append(
        {
            "check": "operator_panel",
            "ok": bool(getattr(deps.settings, "operator_token", None)),
            "informational": True,
            "detail": (
                "operator credential is configured"
                if getattr(deps.settings, "operator_token", None)
                else "no operator credential: the panel answers 401"
            ),
        }
    )

    # Garage is reported but does *not* gate readiness. A facade with no Garage
    # configured is a perfectly healthy deployment that serves uploads and
    # allowlisted URLs and answers 503 for object sources - failing /readyz would
    # take a working facade out of a load balancer over an optional capability.
    # The detail names which setting is missing and never a value, a bucket name
    # or an endpoint host.
    garage_configured = bool(deps.settings.garage_configured)
    checks.append(
        {
            "check": "garage_config",
            "ok": garage_configured,
            "detail": f"garage source mode {deps.settings.garage_mode} is configured"
            if garage_configured
            else "garage source is not configured",
        }
    )

    # ``garage_config`` is informational: see above. ``dispatcher`` is only
    # informational when this application was never asked to dispatch; once a
    # dispatcher is enabled and not running, readiness must fail. ``cleanup`` is
    # informational in every state (see ``_cleanup_check``).
    ready = all(
        bool(check["ok"])
        for check in checks
        if check["check"] != "garage_config" and not check.get("informational")
    )
    return JSONResponse(
        status_code=200 if ready else 503,
        content={"ready": ready, "checks": checks},
    )


def _nyralei_reachability_check(
    deps: JobViewDeps, *, configured: bool, gates: bool = True
) -> dict[str, Any]:
    """Probe the upstream through the injected client (WP4).

    A missing client means the deployment has no upstream configured, which is
    already reported by ``nyralei_config``; repeating it here without a request
    keeps the check list uniform and avoids asking a client-less facade to dial
    an empty URL.

    Every failure mode collapses to one safe detail string. The reason is *not*
    propagated: the client's exception messages are already secret-free, but a
    readiness body is the wrong place to publish which failure occurred (it would
    tell an unauthenticated caller whether a name resolves, whether a port is
    open, and so on).
    """
    informational = not gates
    client = getattr(deps, "nyralei_client", None)
    if client is None:
        return {
            "check": "nyralei",
            "ok": False,
            "informational": informational,
            "detail": "upstream configuration missing"
            if not configured
            else "upstream client is unavailable",
        }
    try:
        reachable = bool(client.check_reachable())
    except Exception as exc:  # pragma: no cover - check_reachable never raises
        # Defence in depth: an injected client that violates the contract must
        # degrade readiness, never crash the endpoint.
        return {
            "check": "nyralei",
            "ok": False,
            "informational": informational,
            "detail": type(exc).__name__,
        }
    return {
        "check": "nyralei",
        "ok": reachable,
        "informational": informational,
        "detail": "upstream is reachable" if reachable else "upstream is not reachable",
    }


def _storage_writable(root: Path) -> bool:
    """Probe ``root`` by creating and immediately removing a probe file.

    A probe is the only honest test of writability (``os.access`` lies for
    root and for read-only filesystems), so it is created with ``O_EXCL`` under
    a fixed prefix and removed in a ``finally`` block: a readiness check must
    not accumulate garbage in the deployment's storage root.
    """
    root.mkdir(parents=True, exist_ok=True)
    probe = root / ".readyz-probe"
    try:
        fd = os.open(str(probe), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        # A stale probe from a crashed process: remove and retry once.
        try:
            probe.unlink()
        except OSError:
            return False
        try:
            fd = os.open(str(probe), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except OSError:
            return False
    except OSError:
        return False
    try:
        os.write(fd, b"ok")
    except OSError:  # pragma: no cover - disk full during probe
        return False
    finally:
        os.close(fd)
        try:
            probe.unlink()
        except OSError:  # pragma: no cover - best effort cleanup
            pass
    return True


def _metrics_response(deps: JobViewDeps) -> Response:
    """``/metrics``: HTTP, jobs, dispatcher/outbox, upstream error, reconcile,
    storage bytes, cancel and cleanup (PRD section 8, A14/A15).

    The storage measurement is published as a gauge *as well as* being passed to
    the renderer, so the value an operator reads is the same one the high-water
    decision used. Every label value comes from a closed set (route template,
    facade status, fixed decision token); no job id, URL, token or filename is
    ever a label.
    """
    jobs = _jobs_by_status(deps.database)
    storage_bytes = _directory_bytes(deps.storage_root)
    if storage_bytes is not None:
        deps.metrics.set_gauge("storage_bytes", storage_bytes)
    deps.metrics.set_gauge(
        "storage_high_water_bytes", int(deps.settings.storage_high_water_bytes)
    )
    body = render_prometheus(
        deps.metrics, jobs_by_status=jobs, storage_bytes=storage_bytes
    )
    return PlainTextResponse(body, media_type="text/plain; version=0.0.4; charset=utf-8")


def _storage_high_water_reached(deps: JobViewDeps) -> bool:
    """Whether the facade must refuse *new* work with ``507 storage_full``.

    PRD section 9: "高水位返回 507 storage_full". Two deliberate properties:

    * **only new work is refused.** The check is made on the write paths
      (upload, URL relay, Garage relay) and never on a read, a cancel or a
      reconcile: an existing job must keep flowing to completion, and refusing
      to *read* a result because the disk is full would be a self-inflicted
      data-availability bug;
    * **an unmeasurable or unconfigured storage is not "full".** A threshold of
      ``0`` means unlimited, and a measurement failure returns ``False`` - the
      adapter's own ``ENOSPC`` handling is the honest place for "the write really
      did fill the disk", and inventing exhaustion from a failed ``stat`` would
      take a working facade offline.
    """
    limit = int(deps.settings.storage_high_water_bytes)
    if limit <= 0:
        return False
    used = _directory_bytes(deps.storage_root)
    if used is None:
        return False
    if used < int(deps.settings.storage_high_water_floor_bytes):
        return False
    if not is_over_high_water(used, limit):
        return False
    deps.metrics.bump("storage_high_water_rejections")
    log_event(
        "storage.high_water",
        status="rejected",
        error_code="storage_full",
        count=1,
    )
    return True


def _enforce_storage_high_water(deps: JobViewDeps) -> None:
    """Raise the public ``507 storage_full`` when the high-water line is crossed.

    Called by the create routes *before* any bytes are read or fetched, so an
    over-water facade refuses the request without writing anything to disk -
    which is the entire point of a high-water line.
    """
    if _storage_high_water_reached(deps):
        raise ApiError("storage_full", "storage capacity exhausted")
