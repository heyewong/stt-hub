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

import hashlib
import os
import re
import secrets
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Iterator, Sequence

from fastapi import FastAPI, Request
from fastapi.param_functions import Depends
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, Response
from starlette.routing import Match

from stt_hub import contracts as c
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
from stt_hub.server import intake as intake_module
from stt_hub.server.errors import (
    _STORE_EXCEPTIONS,
    ApiError,
    install_error_handlers,
    map_store_error,
)

__all__ = ["create_app", "JobViewDeps", "ARTIFACT_SPECS", "REQUEST_ID_HEADER"]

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
    return f"/v1/transcriptions/{job_id}/result"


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
        "json": base,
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

    upstream_request_id = row.get("upstream_request_id")
    upstream = {
        "provider": "nyralei",
        "request_id": upstream_request_id if isinstance(upstream_request_id, str) else None,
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
        "progress": float(row.get("progress") or 0.0),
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
    """
    if not isinstance(settings, Settings):  # pragma: no cover - defensive
        raise TypeError("create_app requires a Settings instance")

    settings.storage_dir.mkdir(parents=True, exist_ok=True)
    database = store.Database(settings.db_path)
    database.ensure_client(settings.client_id, auth_module.hash_token(settings.client_token))

    metrics = Metrics()
    deps = JobViewDeps(settings, database, metrics)
    deps.result_recorder = result_recorder
    deps.dispatcher_enabled = bool(run_dispatcher)
    deps.nyralei_client = (
        nyralei_client if nyralei_client is not None else deps.build_nyralei_client()
    )

    @asynccontextmanager
    async def _lifespan(application: FastAPI) -> AsyncIterator[None]:
        """Own the dispatcher's lifetime: start after boot, stop on shutdown.

        The dispatcher is a blocking loop, so it runs in its own thread rather
        than on the event loop - a loop that polls SQLite and blocks on HTTP
        would stall every request. Starting it here (rather than in
        ``create_app``) is what makes the application object safe to construct in
        a test or a CLI without spawning anything.
        """
        started = _start_dispatcher(deps, enabled=run_dispatcher)
        try:
            yield
        finally:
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
    # An eager dispatcher is exposed on the state even when the lifespan has not
    # run yet (``TestClient`` without a context manager, for instance), so a test
    # always has one object to call ``run_once`` on.
    if not run_dispatcher:
        deps.dispatcher = _build_dispatcher_safely(deps)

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
            "data": [_job_view(row, request) for row in rows],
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
        return _job_view(row, request)

    @app.post("/v1/transcriptions/{job_id}/cancel")
    def cancel_transcription(
        request: Request,
        job_id: str,
        client: dict[str, Any] = Depends(auth_module.require_client),
    ) -> dict[str, Any]:
        """Cancel a ``queued``/``submitting`` job.

        Idempotent: cancelling an already cancelled job returns the same Job
        with ``200`` rather than an error. ``completed``/``failed`` are terminal
        and answer ``409 invalid_state``.

        ``processing`` also answers ``409 invalid_state`` in WP2. Best-effort
        upstream cancellation (and local cancellation with late-result discard)
        is WP7 work; see ``docs/evidence/m1/wp2.md``. There is deliberately no
        "pretend cancelled locally" path yet, because a locally cancelled job
        whose upstream request keeps running would make the visible result
        inconsistent with the execution plane.
        """
        client_id = _client_id(request)
        row = database.get_job_for_client(job_id, client_id)
        if row is None:
            raise _not_found()

        current = row["status"]
        if current == "cancelled":
            return _job_view(row, request)
        if current in ("completed", "failed", "processing"):
            raise ApiError("invalid_state", f"job in state {current!r} cannot be cancelled")

        cancelled = database.cancel_job(job_id)
        return _job_view(cancelled, request)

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
            raise ApiError("internal_error", "result locator is missing")
        try:
            path = _resolve_artifact_path(settings.storage_dir, relative)
        except _LocatorRejected:
            raise ApiError("internal_error", "result locator is not usable") from None
        if not path.is_file():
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
            if artifact == OPTIONAL_ARTIFACT:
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
            # between "generate" and "record" honest instead of a 500.
            if artifact == OPTIONAL_ARTIFACT:
                raise ApiError("not_found", "artifact was not generated for this result")
            raise ApiError("internal_error", "artifact is missing")

        return FileResponse(path, media_type=media_type)

    # The header stamping middleware has to sit *outside* everything Starlette
    # builds, including `ServerErrorMiddleware`, because an exception handler
    # sends its envelope from deep inside the router and then lets the exception
    # keep propagating. Only a wrapper around the finished stack sees that
    # response. `middleware=[...]` cannot do this: Starlette inserts user
    # middleware *inside* `ServerErrorMiddleware`.

    return app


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
      request through the injected client. It gates readiness, because a facade
      that cannot reach its execution plane cannot accept work it can never
      finish - the whole point of a readiness endpoint is to take such an
      instance out of rotation before a client hands it a job.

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

    configured = bool(deps.settings.nyralei_base_url)
    checks.append(
        {
            "check": "nyralei_config",
            "ok": configured,
            "detail": "upstream configuration present"
            if configured
            else "upstream configuration missing",
        }
    )

    checks.append(_nyralei_reachability_check(deps, configured=configured))

    # The dispatcher (WP5). Reported in its own check so an operator can tell
    # "this facade does not dispatch" (informational) from "this facade was
    # supposed to dispatch and is not" (a refusal). See
    # ``_dispatcher_check`` for the three states.
    checks.append(
        _dispatcher_check(deps, enabled=bool(deps.dispatcher_enabled))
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
    # dispatcher is enabled and not running, readiness must fail.
    ready = all(
        bool(check["ok"])
        for check in checks
        if check["check"] != "garage_config" and not check.get("informational")
    )
    return JSONResponse(
        status_code=200 if ready else 503,
        content={"ready": ready, "checks": checks},
    )


def _nyralei_reachability_check(deps: JobViewDeps, *, configured: bool) -> dict[str, Any]:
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
    client = getattr(deps, "nyralei_client", None)
    if client is None:
        return {
            "check": "nyralei",
            "ok": False,
            "detail": "upstream configuration missing"
            if not configured
            else "upstream client is unavailable",
        }
    try:
        reachable = bool(client.check_reachable())
    except Exception as exc:  # pragma: no cover - check_reachable never raises
        # Defence in depth: an injected client that violates the contract must
        # degrade readiness, never crash the endpoint.
        return {"check": "nyralei", "ok": False, "detail": type(exc).__name__}
    return {
        "check": "nyralei",
        "ok": reachable,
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
    jobs = _jobs_by_status(deps.database)
    storage_bytes = _directory_bytes(deps.storage_root)
    body = render_prometheus(
        deps.metrics, jobs_by_status=jobs, storage_bytes=storage_bytes
    )
    return PlainTextResponse(body, media_type="text/plain; version=0.0.4; charset=utf-8")
