"""Read-only operator panel and its read-only JSON surface (J7, PRD section 7).

This module is the whole of B11's runtime: a server-rendered HTML page plus two
read-only JSON documents, all authenticated by the **operator** credential
(:mod:`stt_hub.operator_auth`) and all built from the same snapshot function, so
the page and the machine-readable view can never disagree about a fact.

What the panel covers (acceptance B11):

* **jobs**: id, owner, public status, source *type*, age, and - for jobs on the
  new execution plane - the command state, the attempt timeline, the current
  attempt's phase, the reported progress and the artifact inventory;
* **workers**: the reported phase (``loading``/``idle``/``working``/``error``),
  ``last seen``, the derived ``offline``/``unknown`` verdict, and the GPU/VRAM
  observation;
* **broker**: stream/consumer backlog, redelivery and ACK-pending, from
  :mod:`stt_hub.operator_broker`'s read-only sampler;
* **outbox**: ``kind='command'`` backlog by status and the declared bound;
* **storage**: bytes used, the configured high-water line and its state;
* **migration**: how many jobs belong to the old facade plane, split into
  terminal (historical query/replay) and non-terminal (never migrated).

Five invariants are load-bearing, and each is a test:

1. **Read-only.** Every route is ``GET``. There is no POST/PUT/DELETE anywhere
   on ``/operator``, no action button that changes state, and no code path here
   that writes a row, publishes a message, ACKs a delivery or touches a Worker.
   The page is a *view*; operating the system stays a shell/runbook activity
   with its own authorization (PRD section 7: "默认不允许从浏览器操作
   broker/Worker").
2. **Honest.** A missing metric is ``unknown``/``null``; a stale Worker
   heartbeat is ``offline``; an unobserved progress is ``null`` (never ``0.0``);
   a broker that has never been sampled is ``reachable: null``. The rendering
   layer turns every ``None`` into the word ``unknown`` rather than into a
   number, and no default fills a gap.
3. **Redacted.** No private filename, no source URL, no object key, no locator
   path, no transcript text and no token appears in either the page or the JSON.
   ``filename``/``source_locator_json``/``upstream_request_id``/
   ``metadata_json``/``upstream_status_json`` are read from the row but never
   copied into the operator document - the projection is built field by field,
   not by filtering a row.
4. **Scoped.** The panel spans clients because that is what an operator surface
   is; the *public* API's owner scope is untouched, and a client credential
   cannot reach any of these routes (see :mod:`stt_hub.operator_auth`).
5. **Offline.** The page is a single self-contained HTML document with an inline
   stylesheet and **no JavaScript, no image, no font and no stylesheet fetched
   from anywhere**. It renders on a NAS with no egress and no CDN.
"""

from __future__ import annotations

import html
import json
import time
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, JSONResponse

from stt_hub import contracts as c
from stt_hub.cleanup import directory_bytes, is_over_high_water
from stt_hub.config import Settings
from stt_hub.observability import log_event
from stt_hub.operator_auth import (
    OperatorAuthenticator,
    authenticate_operator,
    install_operator_authenticator,
)
from stt_hub.server import db as store
from stt_hub.server import execution_store as exec_store

__all__ = [
    "OPERATOR_BASE",
    "OPERATOR_JSON_BASE",
    "OPERATOR_PATHS",
    "build_snapshot",
    "install_operator_api",
    "render_panel",
    "render_job_detail",
    "router",
]

#: HTML panel and its read-only JSON mirror. Both live under one prefix so the
#: route table stays scannable, and neither is advertised in the public OpenAPI
#: document (``include_in_schema=False``), exactly like ``/internal/v1``.
OPERATOR_BASE = "/operator"
OPERATOR_JSON_BASE = "/operator.json"

#: The frozen operator route set. A test pins this so an accidental new route -
#: especially a mutating one - fails the suite.
OPERATOR_PATHS: dict[str, set[str]] = {
    OPERATOR_BASE: {"get"},
    f"{OPERATOR_BASE}/jobs/{{job_id}}": {"get"},
    OPERATOR_JSON_BASE: {"get"},
    f"{OPERATOR_JSON_BASE}/jobs/{{job_id}}": {"get"},
}

#: Panels render a bounded page. The bound is the operator's own
#: (``Settings.operator_max_jobs``); the public list contract is unchanged.
DEFAULT_PAGE = 50

#: Statuses shown on the panel, in the public six-state order.
_STATUS_ORDER = ("queued", "submitting", "processing", "completed", "failed", "cancelled")

#: Phase vocabulary a *derived* worker state may take. ``offline`` and
#: ``unknown`` are read-time verdicts and never stored (protocol-v1 section 3.1).
_DERIVED_WORKER_STATES = ("offline", "unknown")

router = APIRouter(include_in_schema=False)


# --------------------------------------------------------------------------- #
# Projection: row/record -> operator document (field by field, never a filter)
# --------------------------------------------------------------------------- #


def _iso_age(created_at: Any, *, now: float) -> float | None:
    """Age in seconds from an RFC3339 text timestamp, or ``None`` if unreadable."""
    moment = _parse_iso(created_at)
    if moment is None:
        return None
    return max(0.0, now - moment)


def _parse_iso(value: Any) -> float | None:
    if not isinstance(value, str) or not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _error_block(raw: Any) -> dict[str, Any] | None:
    """The Job's public error, reduced to its safe category fields.

    ``error_json`` already carries only the frozen envelope subset
    (``code``/``message``/``retryable``) and its message is a fixed safe summary
    (C05/B12). Only ``code`` and ``retryable`` are surfaced, because those are
    the *category* the panel needs; the free-text ``message`` is deliberately
    dropped - a panel does not need prose to group failures, and dropping it
    removes the one field a future writer could put a URL into.
    """
    if not isinstance(raw, str) or not raw:
        return None
    try:
        document = json.loads(raw)
    except ValueError:
        return {"category": "unknown", "retryable": None}
    if not isinstance(document, Mapping):
        return {"category": "unknown", "retryable": None}
    code = document.get("code")
    retryable = document.get("retryable")
    return {
        "category": code if isinstance(code, str) and code else "unknown",
        "retryable": retryable if isinstance(retryable, bool) else None,
    }


def _progress_value(raw: Any) -> float | None:
    """A reported progress, with unknown staying ``None``.

    Mirrors ``app._progress_value``'s honesty rule: an absent observation is
    ``None`` (rendered ``unknown``), a real ``0.0`` is ``0.0``. The operator
    projection must not re-introduce the ``or 0.0`` the public view removed.
    """
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        return float(raw)
    return None


def _job_progress(
    row: Mapping[str, Any], plane: str, progress_source: Mapping[str, Any] | None
) -> float | None:
    """Row-level plane resolution for ``progress`` (public-compat-table 6.2).

    A job on the **new** execution plane takes its progress from the current (or
    most recent) attempt's nullable ``reported_progress``: no observation means
    *unknown*, not ``0.0``. A job on the **old facade** plane keeps its
    historical ``jobs.progress`` value, which is a real recorded observation of
    that plane. Getting this backwards would either invent a ``0.0`` for a new
    job or hide a legacy job's real number behind "unknown" - so the panel
    resolves it exactly the way ``_job_view`` does, and says which plane it used.
    """
    if plane == "new":
        if progress_source is None:
            return None
        return _progress_value(progress_source.get("reported_progress"))
    return _progress_value(row.get("progress"))


def _job_summary(
    row: Mapping[str, Any],
    *,
    now: float,
    stale_seconds: float,
    command: Mapping[str, Any] | None,
    attempts: list[dict[str, Any]],
    artifacts: list[dict[str, Any]],
    plane: str,
) -> dict[str, Any]:
    """One panel row. Never includes a filename, locator, URL or metadata."""
    status = row.get("status")
    created_at = row.get("created_at")
    age = _iso_age(created_at, now=now)
    terminal = isinstance(status, str) and status in c.TERMINAL_STATES
    active_attempt = next(
        (attempt for attempt in attempts if attempt.get("state") == "active"), None
    )
    latest_attempt = attempts[-1] if attempts else None
    progress_source = active_attempt or latest_attempt
    progress = _job_progress(row, plane, progress_source)
    last_activity_at = (
        progress_source.get("last_activity_at") if progress_source is not None else None
    )
    activity_age = _iso_age(last_activity_at, now=now) if last_activity_at else None
    return {
        "job_id": row.get("id"),
        "client_id": row.get("client_id"),
        "status": status,
        "terminal": terminal,
        "plane": plane,
        "created_at": created_at,
        "updated_at": row.get("updated_at"),
        # Public-plane age of the job, and the age of the executing attempt's
        # last recorded activity. Both are real measurements or None.
        "age_seconds": None if age is None else round(age, 3),
        "source_type": row.get("source_type"),
        "model": row.get("model"),
        "language": row.get("language"),
        "diarize": bool(row.get("diarize")),
        "size_bytes": row.get("size_bytes"),
        "input_sha256": row.get("input_sha256"),
        "progress": progress,
        "progress_source": (
            "attempt" if plane == "new" else "legacy_job_row"
        ),
        "command_state": command.get("state") if command is not None else None,
        "attempt_count": len(attempts),
        "active_attempt_id": active_attempt.get("id") if active_attempt else None,
        "active_attempt_phase": (
            active_attempt.get("state") if active_attempt is not None else None
        ),
        "last_activity_at": last_activity_at,
        "last_activity_age_seconds": (
            None if activity_age is None else round(activity_age, 3)
        ),
        "error": _error_block(row.get("error_json")),
        "artifacts": {
            "committed": sum(1 for a in artifacts if a.get("state") == "committed"),
            "staged": sum(1 for a in artifacts if a.get("state") == "staged"),
            "orphan": sum(1 for a in artifacts if a.get("state") == "orphan"),
            "has_json": isinstance(row.get("result_locator_json"), str)
            and bool(row.get("result_locator_json")),
            "result_sha256": row.get("result_sha256"),
            "result_schema_version": row.get("result_schema_version"),
        },
        "historical_upstream": bool(row.get("upstream_request_id")),
        "worker_stale": (
            activity_age is not None and activity_age > float(stale_seconds)
        ),
    }


def _attempt_document(attempt: Mapping[str, Any]) -> dict[str, Any]:
    """One attempt. Delivery counts are broker facts, never public counters."""
    return {
        "attempt_id": attempt.get("id"),
        "state": attempt.get("state"),
        "worker_id": attempt.get("worker_id"),
        "incarnation": attempt.get("incarnation"),
        "created_at": attempt.get("created_at"),
        "updated_at": attempt.get("updated_at"),
        "last_activity_at": attempt.get("last_activity_at"),
        "settled_at": attempt.get("settled_at"),
        "progress": _progress_value(attempt.get("reported_progress")),
        "failure_class": attempt.get("failure_class"),
        "broker_delivery_count": attempt.get("broker_delivery_count"),
        "broker_redelivered": _as_bool(attempt.get("broker_redelivered")),
        "broker_stream": attempt.get("broker_stream"),
        "broker_consumer": attempt.get("broker_consumer"),
    }


def _artifact_document(artifact: Mapping[str, Any]) -> dict[str, Any]:
    """One artifact. The **hash and size** are evidence; the locator is not.

    ``storage_locator_json`` is a Server-owned relative locator and is never
    copied here: the panel's job is to show that a canonical artifact with a
    given hash exists, not to hand out a path (C04, B12).
    """
    return {
        "artifact_id": artifact.get("id"),
        "attempt_id": artifact.get("attempt_id"),
        "state": artifact.get("state"),
        "sha256": artifact.get("sha256"),
        "size_bytes": artifact.get("size_bytes"),
        "result_schema_version": artifact.get("result_schema_version"),
        "created_at": artifact.get("created_at"),
        "committed_at": artifact.get("committed_at"),
    }


def _as_bool(value: Any) -> bool | None:
    if value is None:
        return None
    return bool(value)


def _worker_document(
    observation: Mapping[str, Any] | None,
    *,
    now: float,
    stale_seconds: float,
) -> dict[str, Any]:
    """One Worker's derived status. Missing observation = ``unknown``.

    The derivation is the protocol's (section 3.1 / 12): the stored ``phase`` is
    a *reported fact*, and ``offline``/``unknown`` are read-time verdicts. A
    heartbeat that has gone quiet does **not** become ``idle`` or ``healthy``.
    """
    if observation is None:
        return {
            "worker_id": None,
            "incarnation": None,
            "phase": None,
            "state": "unknown",
            "lifecycle_state": "unknown",
            "online": None,
            "accepting_load": None,
            "reported_phase": None,
            "stale": None,
            "last_seen_at": None,
            "last_seen_age_seconds": None,
            "last_activity_at": None,
            "error_class": None,
            "capabilities": None,
            "current_attempt_id": None,
            "gpu_vram_free_bytes": None,
            "gpu_vram_total_bytes": None,
            "gpu_observed": False,
        }
    last_seen_at = observation.get("last_seen_at")
    age = _iso_age(last_seen_at, now=now) if last_seen_at else None
    stale = age is None or age > float(stale_seconds)
    reported_phase = observation.get("phase")
    accepting_load = bool(observation.get("accepting_load", 1))
    current_attempt_id = observation.get("last_attempt_id")
    if stale:
        state = "offline"
    elif not accepting_load:
        state = "draining" if current_attempt_id else "paused"
    else:
        state = reported_phase or "unknown"
    return {
        "worker_id": observation.get("worker_id"),
        "incarnation": observation.get("incarnation"),
        # ``None`` phase with a stale heartbeat is impossible in practice (the
        # phase column is NOT NULL), but the verdict stays explicit so a row
        # written by a future schema cannot silently read as healthy.
        "phase": "offline" if stale else reported_phase,
        "state": state,
        "lifecycle_state": state,
        "online": not stale,
        "accepting_load": accepting_load,
        "reported_phase": reported_phase,
        "stale": stale,
        "last_seen_at": last_seen_at,
        "last_seen_age_seconds": None if age is None else round(age, 3),
        "last_activity_at": observation.get("last_activity_at"),
        "error_class": observation.get("error_class"),
        "capabilities": _json_object(observation.get("capabilities_json")),
        "current_attempt_id": current_attempt_id,
        # NULL is "not observed" and stays None, never 0 (schema-design 3.4).
        "gpu_vram_free_bytes": observation.get("gpu_vram_free_bytes"),
        "gpu_vram_total_bytes": observation.get("gpu_vram_total_bytes"),
        "gpu_observed": observation.get("gpu_vram_free_bytes") is not None
        or observation.get("gpu_vram_total_bytes") is not None,
    }


def _json_object(raw: Any) -> Any:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    return value if isinstance(value, Mapping) else None


# --------------------------------------------------------------------------- #
# The snapshot: one read of every source, shared by HTML and JSON
# --------------------------------------------------------------------------- #


def _legacy_nonterminal_lanes(
    database: store.Database,
    rows: list[dict[str, Any]],
    *,
    now: float,
    stale_seconds: float,
) -> list[dict[str, Any]]:
    """The old-plane, non-terminal rows of ``rows``, as panel lanes.

    Read-only and *deliberately passive*: nothing here migrates a job, fails it
    or queues it. The rows keep their historical status and are rendered by the
    same projection as every other lane (one code path, so the isolated list can
    never drift from the main list). ``list_legacy_jobs`` is the only query, and
    the caller passes the base job rows it already read.
    """
    lanes: list[dict[str, Any]] = []
    for row in rows:
        if row.get("status") in c.TERMINAL_STATES:
            continue
        lanes.append(
            _job_lane(database, row, now=now, stale_seconds=stale_seconds)
        )
    return lanes


def _outbox_document(database: store.Database, settings: Settings) -> dict[str, Any]:
    """The ``kind='command'`` publish backlog, by status."""
    by_status: dict[str, int] = {}
    unknown: list[str] = []
    for status_name in ("pending", "processing", "done", "failed"):
        try:
            by_status[status_name] = int(
                database.count_outbox(status=status_name, kind="command")
            )
        except Exception:  # pragma: no cover - a store failure is reported
            unknown.append(status_name)
    pending = by_status.get("pending")
    limit = int(settings.nats_outbox_max_pending)
    under_limit = None if pending is None else pending < limit
    return {
        "kind": "command",
        "by_status": by_status,
        "unknown_statuses": unknown or None,
        "pending": pending,
        "limit": limit,
        "under_limit": under_limit,
        "at_limit": None if pending is None else pending >= limit,
    }


def _attempt_redelivery_counts(database: store.Database) -> dict[str, Any]:
    """Redelivery facts from the attempt rows (broker-reported, internal only)."""

    def work(connection: Any) -> dict[str, int]:
        row = connection.execute(
            "SELECT COUNT(*) AS total,"
            " SUM(CASE WHEN broker_redelivered=1 THEN 1 ELSE 0 END) AS redelivered,"
            " SUM(CASE WHEN state='active' THEN 1 ELSE 0 END) AS active,"
            " SUM(CASE WHEN state='superseded' THEN 1 ELSE 0 END) AS superseded"
            " FROM attempts"
        ).fetchone()
        return {
            "attempts_total": int(row["total"] or 0),
            "attempts_redelivered": int(row["redelivered"] or 0),
            "attempts_active": int(row["active"] or 0),
            "attempts_superseded": int(row["superseded"] or 0),
        }

    try:
        return database._read(work)
    except Exception:  # pragma: no cover - a store failure is reported as unknown
        return {"attempts_total": None, "attempts_redelivered": None}


def _versions(database: store.Database) -> dict[str, Any]:
    """Schema and protocol versions, for the migration section.

    ``schema_meta`` (applied migration versions) and ``protocol_meta`` (the wire
    versions the repository expects) are the two ledgers the J7 rollback tool
    reads. They are shown separately on purpose: "migration version" and "wire
    version" are different facts (schema-design section 7).
    """

    def work(connection: Any) -> dict[str, Any]:
        protocol: dict[str, str] = {}
        try:
            rows = connection.execute(
                "SELECT name, version FROM protocol_meta ORDER BY name"
            ).fetchall()
        except Exception:
            rows = []
        for row in rows:
            protocol[str(row["name"])] = str(row["version"])
        return {"schema_versions": store.applied_versions(connection), "protocol": protocol}

    try:
        return database._read(work)
    except Exception:  # pragma: no cover - a store failure is reported as unknown
        return {"schema_versions": None, "protocol": None}


def _storage_document(settings: Settings, database: store.Database) -> dict[str, Any]:
    """Storage bytes and the high-water verdict.

    ``used_bytes`` is ``None`` (unknown) when the walk fails - never ``0``. The
    high-water line is reported from configuration, and
    ``is_over_high_water(None, limit)`` is deliberately ``False``: an
    unmeasurable filesystem is not evidence of exhaustion (WP7).
    """
    used = directory_bytes(settings.storage_dir)
    limit = int(settings.storage_high_water_bytes)
    return {
        "used_bytes": used,
        "high_water_bytes": limit,
        "unlimited": limit <= 0,
        "over_high_water": is_over_high_water(used, limit),
        "inputs_retention_days": int(settings.input_retention_days),
        "results_retention_days": int(settings.result_retention_days),
    }


def build_snapshot(
    request: Request,
    *,
    status: str | None = None,
    limit: int = DEFAULT_PAGE,
    cursor: str | None = None,
    include_jobs: bool = True,
) -> dict[str, Any]:
    """Build the operator document for one request.

    Every read is the store's own locked read through the existing public
    methods; the only non-store source is the broker observer's immutable
    snapshot, which never performs I/O. Unknown values stay ``None``; nothing
    here fills a gap with a default.
    """
    settings: Settings = request.app.state.settings
    database: store.Database = request.app.state.database
    now = time.time()
    stale_seconds = float(getattr(settings, "operator_stale_seconds", 60.0))
    observations = getattr(request.app.state, "worker_observations", None)
    broker = getattr(request.app.state, "broker_observer", None)

    document: dict[str, Any] = {
        "generated_at": now,
        "operator": {
            "scope": "operator",
            "read_only": True,
            "stale_after_seconds": stale_seconds,
        },
        "versions": _versions(database),
        "counts": _safe(database.count_jobs_by_status),
        "planes": _safe(database.count_jobs_by_plane),
        "outbox": _safe(lambda: _outbox_document(database, settings)),
        "storage": _storage_document(settings, database),
        "worker": _worker_document(
            _current_worker_observation(database, observations),
            now=now,
            stale_seconds=stale_seconds,
        ),
        "broker": (
            broker.snapshot.as_document(now=now, stale_after=stale_seconds * 4)
            if broker is not None
            else None
        ),
        "attempt_redelivery": _safe(lambda: _attempt_redelivery_counts(database)),
        "legacy_policy": {
            "terminal": "historical read-only: query and result replay keep working",
            "non_terminal": (
                "not migrated into the new execution queue and never automatically"
                " failed; historical read-only. Re-run by submitting a NEW job with a"
                " new Idempotency-Key (the old Job is kept for audit)."
            ),
            "idempotency": (
                "jobs_idem is preserved across migrations: replaying the same"
                " (client_id, Idempotency-Key) and fingerprint still returns the"
                " original Job."
            ),
        },
    }
    if include_jobs:
        jobs, next_cursor = _safe(
            lambda: database.list_jobs_for_operator(
                status=status, limit=limit, cursor=cursor
            ),
            fallback=([], None),
        )
        document["jobs"] = [
            _job_lane(database, row, now=now, stale_seconds=stale_seconds)
            for row in jobs
        ]
        document["next_cursor"] = next_cursor
        legacy_rows, legacy_next_cursor = _safe(
            lambda: database.list_legacy_jobs(limit=limit), fallback=([], None)
        )
        legacy_lanes = _legacy_nonterminal_lanes(
            database, legacy_rows, now=now, stale_seconds=stale_seconds
        )
        document["legacy_nonterminal"] = legacy_lanes
        # J7-R1-02: the isolated list is bounded by the page limit, while the
        # count card reports the true total. Saying only the count invited the
        # reader to assume the list was the whole set, so the truncation is now
        # explicit: the document carries the total and a boolean, and the page
        # renders "showing N of M". The legacy cursor is exposed too, even though
        # this panel has no second cursor parameter to follow it with.
        legacy_total = (document.get("planes") or {}).get("legacy_nonterminal")
        document["legacy_nonterminal_total"] = legacy_total
        document["legacy_nonterminal_shown"] = len(legacy_lanes)
        document["legacy_nonterminal_truncated"] = (
            isinstance(legacy_total, int) and len(legacy_lanes) < legacy_total
        )
        document["legacy_nonterminal_next_cursor"] = legacy_next_cursor
    return document


def _job_lane(
    database: store.Database,
    row: Mapping[str, Any],
    *,
    now: float,
    stale_seconds: float,
) -> dict[str, Any]:
    """The per-job part of the snapshot: plane, command, attempts, artifacts.

    The one projection every job list uses (the main page, the legacy-isolated
    list and the detail view), so a fact can never be shown one way in one list
    and another way in the next. Reads only: three readers and no writer.
    """
    job_id = row.get("id")
    command = None
    attempts: list[dict[str, Any]] = []
    artifacts: list[dict[str, Any]] = []
    plane = "legacy"
    if isinstance(job_id, str) and job_id:
        command = _safe(lambda: exec_store.read_command_for_job(database, job_id))
        if command is not None:
            plane = "new"
            command_id = command.get("id")
            if isinstance(command_id, str):
                attempts = _safe(
                    lambda: exec_store.read_attempt_history(database, command_id),
                    fallback=[],
                )
        artifacts = _safe(
            lambda: database._read(
                lambda connection: exec_store.list_artifacts(connection, job_id)
            ),
            fallback=[],
        )
    return _job_summary(
        row,
        now=now,
        stale_seconds=stale_seconds,
        command=command,
        attempts=attempts,
        artifacts=artifacts,
        plane=plane,
    )


def _safe(call: Any, *, fallback: Any = None) -> Any:
    """Run a read, degrading to ``None`` (unknown) instead of a 500.

    A panel whose store read fails must say ``unknown`` for that section, not
    take itself out with a generic error: the operator is looking at the panel
    *because* something may be wrong.
    """
    try:
        return call()
    except Exception:
        return fallback


def _current_worker_observation(database: store.Database, observations: Any) -> Any:
    """The latest Worker observation row, or ``None`` when there is none.

    Prefers an injected provider (tests) and otherwise reads the single
    ``worker_observations`` row over the store's read path. The table is
    one-row-per-Worker (single Worker, ADR-0002); when it ever holds more than
    one, the most recently seen row wins - the panel shows *the* Worker, and the
    alternative (a list) would claim a multi-Worker topology that does not exist.
    """
    if observations is not None:
        try:
            return observations()
        except Exception:
            return None

    def work(connection: Any) -> dict[str, Any] | None:
        row = connection.execute(
            "SELECT * FROM worker_observations"
            " ORDER BY COALESCE(last_seen_at, updated_at) DESC, worker_id LIMIT 1"
        ).fetchone()
        return dict(row) if row is not None else None

    return _safe(lambda: database._read(work))


# --------------------------------------------------------------------------- #
# Routes (all GET; nothing here writes)
# --------------------------------------------------------------------------- #


def _resolve_query(
    settings: Settings,
    *,
    status: str | None,
    limit: int | None,
    cursor: str | None,
) -> tuple[str | None, int, str | None]:
    """Validate the panel's own query parameters.

    The panel does **not** inherit the public list contract, so an unknown
    ``status`` is an error here rather than a silent empty page: a typo in a
    bookmark must not look like "no such jobs". The bound is the operator's own
    ``operator_max_jobs``.
    """
    if status is not None and status not in c.FACADE_STATES:
        raise _OperatorBadRequest("status must be a facade job state")
    if cursor is not None and not isinstance(cursor, str):
        raise _OperatorBadRequest("cursor must be a string")
    if limit is None:
        resolved = min(DEFAULT_PAGE, int(settings.operator_max_jobs))
    else:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise _OperatorBadRequest("limit must be a positive integer")
        resolved = min(int(limit), int(settings.operator_max_jobs))
    return status, resolved, cursor


class _OperatorBadRequest(Exception):
    """A malformed operator query parameter (400, never a 500)."""


def _bad_request_response(request: Request, message: str, *, json_mode: bool) -> Any:
    log_event(
        "operator.bad_request",
        route=str(getattr(request.state, "route_template", "operator")),
        status_code=400,
        detail=message,
    )
    if json_mode:
        return JSONResponse(
            status_code=400,
            content={"error": {"code": "invalid_request", "message": message}},
        )
    return HTMLResponse(
        status_code=400,
        content=_page_shell(
            title="request rejected",
            body=f"<p class='error'>request rejected: {html.escape(message)}</p>",
        ),
    )


def _not_found_response(*, json_mode: bool) -> Any:
    if json_mode:
        return JSONResponse(
            status_code=404,
            content={"error": {"code": "not_found", "message": "no such job"}},
        )
    return HTMLResponse(
        status_code=404,
        content=_page_shell(title="not found", body="<p class='error'>no such job</p>"),
    )


@router.get(OPERATOR_BASE)
def operator_panel(
    request: Request,
    status: str | None = None,
    limit: int | None = None,
    cursor: str | None = None,
    _principal: dict[str, Any] = Depends(authenticate_operator),
) -> Any:
    """The read-only HTML panel."""
    settings: Settings = request.app.state.settings
    try:
        status, resolved, cursor = _resolve_query(
            settings, status=status, limit=limit, cursor=cursor
        )
    except _OperatorBadRequest as exc:
        return _bad_request_response(request, str(exc), json_mode=False)
    document = build_snapshot(
        request, status=status, limit=resolved, cursor=cursor
    )
    return HTMLResponse(content=render_panel(document, status=status, limit=resolved))


@router.get(f"{OPERATOR_BASE}/jobs/{{job_id}}")
def operator_job_detail(
    request: Request,
    job_id: str,
    _principal: dict[str, Any] = Depends(authenticate_operator),
) -> Any:
    """One job's detail page: phase timeline, attempts, artifacts, error."""
    database: store.Database = request.app.state.database
    row = _safe(lambda: database.get_job(job_id))
    if row is None:
        return _not_found_response(json_mode=False)
    document = build_snapshot(request, include_jobs=False)
    settings: Settings = request.app.state.settings
    lane = _job_lane(
        database,
        row,
        now=time.time(),
        stale_seconds=float(settings.operator_stale_seconds),
    )
    detail = _job_detail(database, row, lane)
    return HTMLResponse(content=render_job_detail(document, detail))


@router.get(OPERATOR_JSON_BASE)
def operator_json(
    request: Request,
    status: str | None = None,
    limit: int | None = None,
    cursor: str | None = None,
    _principal: dict[str, Any] = Depends(authenticate_operator),
) -> Any:
    """The panel's document as JSON (same facts, machine-readable)."""
    settings: Settings = request.app.state.settings
    try:
        status, resolved, cursor = _resolve_query(
            settings, status=status, limit=limit, cursor=cursor
        )
    except _OperatorBadRequest as exc:
        return _bad_request_response(request, str(exc), json_mode=True)
    document = build_snapshot(request, status=status, limit=resolved, cursor=cursor)
    document["schema"] = "stt.operator.v1"
    return JSONResponse(content=document, headers={"Cache-Control": "no-store"})


@router.get(f"{OPERATOR_JSON_BASE}/jobs/{{job_id}}")
def operator_json_job(
    request: Request,
    job_id: str,
    _principal: dict[str, Any] = Depends(authenticate_operator),
) -> Any:
    """One job's operator document (no filename, URL, locator or transcript)."""
    database: store.Database = request.app.state.database
    settings: Settings = request.app.state.settings
    row = _safe(lambda: database.get_job(job_id))
    if row is None:
        return _not_found_response(json_mode=True)
    lane = _job_lane(
        database,
        row,
        now=time.time(),
        stale_seconds=float(settings.operator_stale_seconds),
    )
    detail = _job_detail(database, row, lane)
    detail["schema"] = "stt.operator.job.v1"
    return JSONResponse(content=detail, headers={"Cache-Control": "no-store"})


def _job_detail(
    database: store.Database, row: Mapping[str, Any], lane: dict[str, Any]
) -> dict[str, Any]:
    """Everything the detail view needs, from the same projections as the list."""
    job_id = row.get("id")
    command = _safe(lambda: exec_store.read_command_for_job(database, job_id or ""))
    attempts: list[dict[str, Any]] = []
    if command is not None and isinstance(command.get("id"), str):
        attempts = _safe(
            lambda: exec_store.read_attempt_history(database, str(command["id"])),
            fallback=[],
        )
    artifacts = _safe(
        lambda: database._read(
            lambda connection: exec_store.list_artifacts(connection, str(job_id))
        ),
        fallback=[],
    )
    return {
        "job": lane,
        "command": (
            {
                "command_id": command.get("id"),
                "state": command.get("state"),
                "created_at": command.get("created_at"),
                "updated_at": command.get("updated_at"),
                "sent_at": command.get("sent_at"),
                "settled_at": command.get("settled_at"),
                "settle_reason": command.get("settle_reason"),
                "required_capabilities": _json_list(
                    command.get("required_capabilities_json")
                ),
                "protocol_version": command.get("protocol_version"),
            }
            if command is not None
            else None
        ),
        "attempts": [_attempt_document(attempt) for attempt in attempts],
        "artifacts": [_artifact_document(artifact) for artifact in artifacts],
        "timestamps": {
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "started_at": row.get("started_at"),
            "completed_at": row.get("completed_at"),
            "cancelled_at": row.get("cancelled_at"),
            "submit_started_at": row.get("submit_started_at"),
            "submit_acknowledged_at": row.get("submit_acknowledged_at"),
        },
    }


def _json_list(raw: Any) -> list[Any] | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    return value if isinstance(value, list) else None


# --------------------------------------------------------------------------- #
# Rendering (self-contained HTML: no JS, no external stylesheet, no CDN)
# --------------------------------------------------------------------------- #

_STYLE = """
:root { color-scheme: light dark; }
body { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
       margin: 0; padding: 1.25rem; line-height: 1.45; }
h1 { font-size: 1.15rem; margin: 0 0 .25rem 0; }
h2 { font-size: .95rem; margin: 1.5rem 0 .4rem 0; text-transform: uppercase;
     letter-spacing: .04em; opacity: .75; }
.readonly { display: inline-block; border: 1px solid currentColor; border-radius: .25rem;
            padding: .05rem .4rem; font-size: .75rem; text-transform: uppercase; }
.grid { display: flex; flex-wrap: wrap; gap: .75rem; margin: .75rem 0; }
.card { border: 1px solid rgba(128,128,128,.45); border-radius: .35rem;
        padding: .5rem .7rem; min-width: 9rem; }
.card dt { font-size: .7rem; text-transform: uppercase; opacity: .7; margin: 0; }
.card dd { margin: 0 0 .3rem 0; font-size: 1rem; }
table { border-collapse: collapse; width: 100%; font-size: .82rem; }
th, td { text-align: left; padding: .28rem .5rem;
         border-bottom: 1px solid rgba(128,128,128,.3); vertical-align: top; }
th { font-size: .72rem; text-transform: uppercase; opacity: .75; }
.unknown { opacity: .6; font-style: italic; }
.stale { font-weight: 700; }
.ok { }
.bad { font-weight: 700; }
footer { margin-top: 2rem; font-size: .75rem; opacity: .7; }
a { color: inherit; }
.error { border: 1px solid currentColor; padding: .5rem; border-radius: .35rem; }
"""


def _page_shell(*, title: str, body: str, generated_at: float | None = None) -> str:
    """A complete, dependency-free HTML document.

    No ``<script>``, no ``<link>``, no remote ``<img>``: the panel must render on
    an isolated NAS and must never give a browser a reason to make a request the
    Server did not authorize.
    """
    stamp = (
        ""
        if generated_at is None
        else f"<p class='unknown'>snapshot generated at {html.escape(_fmt_time(generated_at))}</p>"
    )
    return (
        "<!doctype html><html lang='en'><head><meta charset='utf-8'>"
        "<meta name='referrer' content='no-referrer'>"
        "<meta name='robots' content='noindex'>"
        f"<title>stt-hub operator - {html.escape(title)}</title>"
        f"<style>{_STYLE}</style></head><body>"
        f"{body}{stamp}"
        "<footer>read-only panel: no broker, Worker or Job action is available from"
        " this page. Credentials are never stored in this page or in its URLs.</footer>"
        "</body></html>"
    )


def _fmt(value: Any, *, unknown: str = "unknown") -> str:
    """Render a value, turning ``None`` into the word ``unknown``.

    This is the single place the panel's honesty rule is enforced: a missing
    number must never be printed as ``0``, and a missing timestamp must never be
    printed as an epoch.
    """
    if value is None:
        return f"<span class='unknown'>{unknown}</span>"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return html.escape(f"{value:g}")
    return html.escape(str(value))


def _fmt_bytes(value: Any) -> str:
    if value is None:
        return _fmt(None)
    try:
        size = float(value)
    except (TypeError, ValueError):
        return _fmt(None)
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    index = 0
    while size >= 1024 and index < len(units) - 1:
        size /= 1024.0
        index += 1
    return html.escape(f"{size:.1f} {units[index]}")


def _fmt_time(value: Any) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    return str(value)


def _fmt_age(value: Any) -> str:
    if value is None:
        return _fmt(None)
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        return _fmt(None)
    if seconds < 60:
        return html.escape(f"{seconds:.0f}s")
    if seconds < 3600:
        return html.escape(f"{seconds / 60.0:.1f}m")
    if seconds < 86400:
        return html.escape(f"{seconds / 3600.0:.1f}h")
    return html.escape(f"{seconds / 86400.0:.1f}d")


def _card(label: str, value: str) -> str:
    return f"<div class='card'><dt>{html.escape(label)}</dt><dd>{value}</dd></div>"


def render_panel(
    document: Mapping[str, Any], *, status: str | None = None, limit: int = DEFAULT_PAGE
) -> str:
    """Render the whole panel from one snapshot document."""
    counts = document.get("counts") or {}
    planes = document.get("planes") or {}
    outbox = document.get("outbox") or {}
    storage = document.get("storage") or {}
    worker = document.get("worker") or {}
    broker = document.get("broker")
    redelivery = document.get("attempt_redelivery") or {}
    versions = document.get("versions") or {}

    body: list[str] = [
        "<h1>stt-hub operator panel "
        "<span class='readonly'>read only</span></h1>",
        "<p class='unknown'>Operator scope. Every value below is either a real"
        " measurement or the word <em>unknown</em>; nothing is defaulted.</p>",
    ]

    # -- jobs --------------------------------------------------------------- #
    body.append("<h2>jobs by public status</h2><div class='grid'>")
    for state in _STATUS_ORDER:
        body.append(_card(state, _fmt(counts.get(state))))
    body.append(_card("total", _fmt(planes.get("total"))))
    body.append("</div>")

    # -- migration / planes -------------------------------------------------- #
    body.append("<h2>execution plane and migration</h2><div class='grid'>")
    body.append(_card("new plane (total)", _fmt(planes.get("new_plane_total"))))
    body.append(_card("new plane (active)", _fmt(planes.get("new_plane_active"))))
    body.append(_card("legacy terminal", _fmt(planes.get("legacy_terminal"))))
    legacy_nonterminal = planes.get("legacy_nonterminal")
    body.append(
        _card(
            "legacy non-terminal",
            _fmt(legacy_nonterminal)
            + (" <span class='stale'>(isolated)</span>" if legacy_nonterminal else ""),
        )
    )
    schema_versions = versions.get("schema_versions")
    body.append(
        _card(
            "schema_meta",
            _fmt(",".join(str(v) for v in schema_versions) if schema_versions else None),
        )
    )
    protocol = versions.get("protocol")
    body.append(
        _card(
            "protocol_meta",
            _fmt(
                ", ".join(f"{k}={v}" for k, v in sorted(protocol.items()))
                if protocol
                else None
            ),
        )
    )
    body.append("</div>")

    # -- worker -------------------------------------------------------------- #
    body.append("<h2>worker</h2><div class='grid'>")
    state = worker.get("state")
    state_html = _fmt(state)
    if worker.get("stale"):
        state_html = f"<span class='stale'>{state_html}</span>"
    body.append(_card("state", state_html))
    body.append(_card("online", _fmt(worker.get("online"))))
    body.append(_card("accepting load", _fmt(worker.get("accepting_load"))))
    body.append(_card("reported phase", _fmt(worker.get("reported_phase"))))
    body.append(_card("last seen", _fmt(worker.get("last_seen_at"))))
    body.append(_card("last seen age", _fmt_age(worker.get("last_seen_age_seconds"))))
    body.append(_card("last activity", _fmt(worker.get("last_activity_at"))))
    body.append(_card("error class", _fmt(worker.get("error_class"))))
    body.append(_card("incarnation", _fmt(worker.get("incarnation"))))
    body.append("</div>")
    body.append("<div class='grid'>")
    if worker.get("gpu_observed"):
        body.append(_card("vram free", _fmt_bytes(worker.get("gpu_vram_free_bytes"))))
        body.append(_card("vram total", _fmt_bytes(worker.get("gpu_vram_total_bytes"))))
    else:
        body.append(_card("vram free", _fmt(None)))
        body.append(_card("vram total", _fmt(None)))
    body.append("</div>")

    # -- broker -------------------------------------------------------------- #
    body.append("<h2>broker</h2><div class='grid'>")
    # The cards are always rendered, even when nothing was ever sampled: an
    # absent metric is *shown as unknown*, never omitted. A panel that hides a
    # field it cannot measure invites the reader to assume the field is fine.
    if broker is None:
        body.append(_card("reachability", _fmt(None, unknown="not sampled")))
        body.append(_card("sampled at", _fmt(None, unknown="not sampled")))
    else:
        reachable = broker.get("reachable")
        label = (
            "unknown"
            if reachable is None
            else ("reachable" if reachable else f"unreachable ({broker.get('error_class')})")
        )
        reachable_html = _fmt(label)
        if broker.get("stale"):
            reachable_html = f"<span class='stale'>{reachable_html} (stale)</span>"
        body.append(_card("reachability", reachable_html))
        body.append(_card("sampled at", _fmt_time(broker.get("sampled_at"))))
        body.append(_card("sample age", _fmt_age(broker.get("age_seconds"))))
    body.append(_card("stream", _fmt(None if broker is None else broker.get("stream"))))
    body.append(_card("consumer", _fmt(None if broker is None else broker.get("consumer"))))
    body.append(
        _card("stream messages", _fmt(None if broker is None else broker.get("stream_messages")))
    )
    body.append(
        _card("stream bytes", _fmt_bytes(None if broker is None else broker.get("stream_bytes")))
    )
    body.append(
        _card(
            "consumer pending",
            _fmt(None if broker is None else broker.get("consumer_pending")),
        )
    )
    body.append(
        _card("ack pending", _fmt(None if broker is None else broker.get("consumer_ack_pending")))
    )
    body.append(
        _card("redelivered", _fmt(None if broker is None else broker.get("consumer_redelivered")))
    )
    body.append(
        _card("waiting", _fmt(None if broker is None else broker.get("consumer_waiting")))
    )
    body.append("</div>")

    # -- outbox / redelivery / storage --------------------------------------- #
    body.append("<h2>outbox and storage</h2><div class='grid'>")
    body.append(_card("outbox pending", _fmt(outbox.get("pending"))))
    body.append(_card("outbox bound", _fmt(outbox.get("limit"))))
    at_limit = outbox.get("at_limit")
    limit_html = _fmt(None if at_limit is None else ("at bound" if at_limit else "under bound"))
    if at_limit:
        limit_html = f"<span class='stale'>{limit_html}</span>"
    body.append(_card("outbox state", limit_html))
    body.append(_card("attempts redelivered", _fmt(redelivery.get("attempts_redelivered"))))
    body.append(_card("attempts superseded", _fmt(redelivery.get("attempts_superseded"))))
    body.append(_card("storage used", _fmt_bytes(storage.get("used_bytes"))))
    body.append(
        _card(
            "high water",
            _fmt(None, unknown="unlimited")
            if storage.get("unlimited")
            else _fmt_bytes(storage.get("high_water_bytes")),
        )
    )
    body.append(
        _card(
            "storage state",
            (
                "<span class='stale'>over high water</span>"
                if storage.get("over_high_water")
                else "under high water"
            )
            if storage.get("used_bytes") is not None
            else _fmt(None),
        )
    )
    body.append("</div>")

    # -- legacy non-terminal ------------------------------------------------- #
    legacy_jobs = document.get("legacy_nonterminal") or []
    policy = document.get("legacy_policy") or {}
    body.append("<h2>legacy non-terminal jobs (isolated)</h2>")
    body.append(
        "<p class='unknown'>"
        + html.escape(str(policy.get("non_terminal", "")))
        + "</p>"
    )
    body.append(_jobs_table(legacy_jobs, empty="no legacy non-terminal jobs"))
    if document.get("legacy_nonterminal_truncated"):
        # J7-R1-02: never let a bounded list read as the whole set. The count
        # card above already has the true total; this says it in the list.
        body.append(
            "<p class='stale'>showing "
            + html.escape(str(document.get("legacy_nonterminal_shown")))
            + " of "
            + html.escape(str(document.get("legacy_nonterminal_total")))
            + " legacy non-terminal jobs (page size "
            + html.escape(str(int(limit)))
            + "); the list is truncated</p>"
        )

    # -- jobs ---------------------------------------------------------------- #
    body.append("<h2>jobs</h2>")
    filter_note = f"filter: status={html.escape(status)}" if status else "filter: none"
    body.append(
        "<p class='unknown'>"
        + filter_note
        + f" | page size {int(limit)} | "
        + "credentials are never placed in these URLs"
        + "</p>"
    )
    body.append(_jobs_table(document.get("jobs") or [], empty="no jobs"))
    if document.get("next_cursor"):
        # J7-R1-01: build the query from raw values, then escape the whole href
        # exactly once. The old code wrote `&amp;` into the string and ran it
        # through `html.escape` again, producing `&amp;amp;`: a browser decoded
        # that to a parameter literally named `amp;cursor`, so `cursor` was lost
        # and "next page" re-served page 1. The JSON mirror was unaffected, which
        # is why the pagination test (JSON path) never caught it.
        parameters: dict[str, str] = {
            "limit": str(int(limit)),
            "cursor": str(document["next_cursor"]),
        }
        if status:
            parameters["status"] = status
        href = f"{OPERATOR_BASE}?{urlencode(parameters)}"
        body.append("<p><a href='" + html.escape(href, quote=True) + "'>next page</a></p>")
    if status:
        body.append(f"<p><a href='{OPERATOR_BASE}'>clear filter</a></p>")

    body.append(
        f"<footer>snapshot generated at {html.escape(_fmt_time(document.get('generated_at')))}</footer>"
    )
    return _page_shell(title="panel", body="".join(body))


def _jobs_table(jobs: Iterable[Mapping[str, Any]], *, empty: str) -> str:
    rows = list(jobs)
    if not rows:
        return f"<p class='unknown'>{html.escape(empty)}</p>"
    head = (
        "<tr><th>job</th><th>client</th><th>status</th><th>plane</th><th>source</th>"
        "<th>progress</th><th>age</th><th>attempts</th><th>command</th>"
        "<th>artifacts</th><th>error</th></tr>"
    )
    body: list[str] = []
    for job in rows:
        job_id = str(job.get("job_id") or "")
        error = job.get("error") or {}
        artifacts = job.get("artifacts") or {}
        progress = job.get("progress")
        progress_html = (
            _fmt(None)
            if progress is None
            else html.escape(f"{float(progress) * 100:.1f}%")
        )
        attempts_html = _fmt(job.get("attempt_count"))
        if job.get("worker_stale"):
            attempts_html += " <span class='stale'>stale</span>"
        body.append(
            "<tr>"
            f"<td><a href='{OPERATOR_BASE}/jobs/{html.escape(job_id)}'>"
            f"{html.escape(job_id)}</a></td>"
            f"<td>{_fmt(job.get('client_id'))}</td>"
            f"<td>{_fmt(job.get('status'))}</td>"
            f"<td>{_fmt(job.get('plane'))}</td>"
            f"<td>{_fmt(job.get('source_type'))}</td>"
            f"<td>{progress_html}</td>"
            f"<td>{_fmt_age(job.get('age_seconds'))}</td>"
            f"<td>{attempts_html}</td>"
            f"<td>{_fmt(job.get('command_state'))}</td>"
            f"<td>{_fmt(artifacts.get('committed'))}</td>"
            f"<td>{_fmt(error.get('category') if error else None)}</td>"
            "</tr>"
        )
    return f"<table>{head}{''.join(body)}</table>"


def render_job_detail(document: Mapping[str, Any], detail: Mapping[str, Any]) -> str:
    """Render one job's detail page (timeline, attempts, artifacts, error)."""
    job = detail.get("job") or {}
    command = detail.get("command")
    timestamps = detail.get("timestamps") or {}
    body: list[str] = [
        "<h1>job "
        f"{html.escape(str(job.get('job_id') or 'unknown'))} "
        "<span class='readonly'>read only</span></h1>",
        f"<p><a href='{OPERATOR_BASE}'>&larr; back to the panel</a></p>",
    ]

    body.append("<h2>status</h2><div class='grid'>")
    body.append(_card("status", _fmt(job.get("status"))))
    body.append(_card("plane", _fmt(job.get("plane"))))
    body.append(_card("client", _fmt(job.get("client_id"))))
    body.append(_card("source type", _fmt(job.get("source_type"))))
    body.append(_card("model", _fmt(job.get("model"))))
    body.append(_card("language", _fmt(job.get("language"))))
    body.append(_card("diarize", _fmt(job.get("diarize"))))
    body.append(_card("size", _fmt_bytes(job.get("size_bytes"))))
    body.append(_card("input sha256", _fmt(job.get("input_sha256"))))
    body.append("</div>")

    body.append("<h2>age and progress</h2><div class='grid'>")
    body.append(_card("age", _fmt_age(job.get("age_seconds"))))
    progress = job.get("progress")
    body.append(
        _card(
            "progress",
            _fmt(None) if progress is None else html.escape(f"{float(progress) * 100:.1f}%"),
        )
    )
    body.append(_card("last activity", _fmt(job.get("last_activity_at"))))
    body.append(_card("last activity age", _fmt_age(job.get("last_activity_age_seconds"))))
    body.append(_card("command state", _fmt(job.get("command_state"))))
    body.append(_card("attempts", _fmt(job.get("attempt_count"))))
    body.append("</div>")

    body.append("<h2>timeline</h2><div class='grid'>")
    for key in ("created_at", "submit_started_at", "submit_acknowledged_at", "started_at"):
        body.append(_card(key, _fmt(timestamps.get(key))))
    for key in ("updated_at", "completed_at", "cancelled_at"):
        body.append(_card(key, _fmt(timestamps.get(key))))
    body.append("</div>")

    body.append("<h2>error category</h2>")
    error = job.get("error")
    if not error:
        body.append("<p class='unknown'>none recorded</p>")
    else:
        body.append("<div class='grid'>")
        body.append(_card("category", _fmt(error.get("category"))))
        body.append(_card("retryable", _fmt(error.get("retryable"))))
        body.append("</div>")

    body.append("<h2>command</h2>")
    if not command:
        body.append(
            "<p class='unknown'>no execution command: this is a job of the old facade"
            " plane. It is historical read-only and is not migrated.</p>"
        )
    else:
        body.append("<div class='grid'>")
        body.append(_card("command id", _fmt(command.get("command_id"))))
        body.append(_card("state", _fmt(command.get("state"))))
        body.append(_card("protocol", _fmt(command.get("protocol_version"))))
        body.append(_card("created", _fmt(command.get("created_at"))))
        body.append(_card("sent", _fmt(command.get("sent_at"))))
        body.append(_card("settled", _fmt(command.get("settled_at"))))
        body.append(_card("reason", _fmt(command.get("settle_reason"))))
        capabilities = command.get("required_capabilities")
        body.append(
            _card(
                "capabilities",
                _fmt(", ".join(str(item) for item in capabilities) if capabilities else None),
            )
        )
        body.append("</div>")

    body.append("<h2>attempts</h2>")
    attempts = detail.get("attempts") or []
    if not attempts:
        body.append("<p class='unknown'>no attempts recorded</p>")
    else:
        head = (
            "<tr><th>attempt</th><th>state</th><th>worker</th><th>created</th>"
            "<th>last activity</th><th>progress</th><th>broker deliveries</th>"
            "<th>redelivered</th><th>failure</th></tr>"
        )
        rows = []
        for attempt in attempts:
            progress = attempt.get("progress")
            rows.append(
                "<tr>"
                f"<td>{_fmt(attempt.get('attempt_id'))}</td>"
                f"<td>{_fmt(attempt.get('state'))}</td>"
                f"<td>{_fmt(attempt.get('worker_id'))}</td>"
                f"<td>{_fmt(attempt.get('created_at'))}</td>"
                f"<td>{_fmt(attempt.get('last_activity_at'))}</td>"
                f"<td>{_fmt(None) if progress is None else html.escape(f'{float(progress) * 100:.1f}%')}</td>"
                f"<td>{_fmt(attempt.get('broker_delivery_count'))}</td>"
                f"<td>{_fmt(attempt.get('broker_redelivered'))}</td>"
                f"<td>{_fmt(attempt.get('failure_class'))}</td>"
                "</tr>"
            )
        body.append(f"<table>{head}{''.join(rows)}</table>")

    body.append("<h2>artifacts</h2>")
    artifacts = detail.get("artifacts") or []
    if not artifacts:
        body.append("<p class='unknown'>no artifact rows (locators are never shown)</p>")
    else:
        head = (
            "<tr><th>artifact</th><th>state</th><th>bytes</th><th>sha256</th>"
            "<th>schema</th><th>committed</th></tr>"
        )
        rows = []
        for artifact in artifacts:
            rows.append(
                "<tr>"
                f"<td>{_fmt(artifact.get('artifact_id'))}</td>"
                f"<td>{_fmt(artifact.get('state'))}</td>"
                f"<td>{_fmt_bytes(artifact.get('size_bytes'))}</td>"
                f"<td>{_fmt(artifact.get('sha256'))}</td>"
                f"<td>{_fmt(artifact.get('result_schema_version'))}</td>"
                f"<td>{_fmt(artifact.get('committed_at'))}</td>"
                "</tr>"
            )
        body.append(f"<table>{head}{''.join(rows)}</table>")
    body.append(
        "<p class='unknown'>Locators, filenames, source URLs and result bodies are"
        " never shown by the panel; the hash and size above are the evidence that"
        " the canonical artifact exists.</p>"
    )

    body.append(
        f"<footer>snapshot generated at {html.escape(_fmt_time(document.get('generated_at')))}</footer>"
    )
    return _page_shell(title="job", body="".join(body))


# --------------------------------------------------------------------------- #
# Mounting
# --------------------------------------------------------------------------- #


def install_operator_api(app: Any, settings: Settings) -> None:
    """Append the operator routes to ``app`` and bind its authenticator.

    Routes are appended one by one (like ``intake``/``internal_api``) so
    ``app.routes`` stays a static, honest table. Nothing is started here: the
    broker observer is created by ``create_app`` and started by the lifespan.
    """
    install_operator_authenticator(app, OperatorAuthenticator.from_settings(settings))
    for route in router.routes:
        app.router.routes.append(route)
