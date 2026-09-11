"""Minimal observability kernel: metric registry, Prometheus text renderer and
the structured logging helper (PRD section 8, A14/A15).

Scope of this file in WP2: just enough that ``server/app.py`` never has to be
rewritten when WP7 adds the log scrubber, dispatcher/outbox counters and
cleanup metrics.

* :class:`Metrics` is a process-local registry. M1 runs one process (PRD
  section 1.1), so no multiprocess mode, no client library and no new runtime
  dependency is introduced.
* Label names are constants and every label value is supplied by the caller
  from a fixed set (route templates, facade states, method names, status
  classes). Job ids, URLs, tokens and filenames are never metric labels - the
  cardinality argument and the secrecy argument agree here (PRD section 8).
* :func:`render_prometheus` renders ``text/plain; version=0.0.4`` and is
  deterministic: series are sorted so a diff between two scrapes is meaningful.
* :func:`log_event` is the only logging entry point used by the HTTP layer. It
  takes an explicit field allowlist, so a caller cannot accidentally pass a
  whole request body, an ``Authorization`` header or a filesystem path.
"""

from __future__ import annotations

import logging
import math
import threading
from dataclasses import dataclass, field
from typing import Any, ClassVar, Iterable, Mapping, Sequence

__all__ = [
    "CONTENT_TYPE",
    "DURATION_BUCKETS",
    "ALLOWED_LOG_FIELDS",
    "Metrics",
    "log_event",
    "render_prometheus",
    "route_label",
    "status_class",
]

logger = logging.getLogger("stt_hub")

#: Prometheus text exposition content type (version 0.0.4).
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

#: Duration histogram buckets in seconds. Chosen for an HTTP facade serving
#: SQLite-backed reads: sub-millisecond to multi-second.
DURATION_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)

#: Fields a log record may carry, mirroring PRD section 8 (request_id, job_id,
#: upstream_request_id, status, dispatch_attempts, duration, error_code) plus
#: the routing/HTTP context needed to read the line. Anything else - bodies,
#: headers, paths, tokens, transcript text - is rejected rather than silently
#: logged.
ALLOWED_LOG_FIELDS: frozenset[str] = frozenset(
    {
        "request_id",
        "client_id",
        "job_id",
        "upstream_request_id",
        "method",
        "route",
        "status",
        "status_code",
        "duration_ms",
        "dispatch_attempts",
        "error_code",
        "event",
        "reason",
        "count",
        "problems",
        "check",
        "ready",
        "unknown",
        "detail",
    }
)


def route_label(request: Any) -> str:
    """Template path for metrics/logs (``/v1/transcriptions/{job_id}``).

    Uses Starlette's matched route, so a real job id never becomes a label
    value. Unmatched requests (404 before routing) collapse to ``unmatched``
    instead of leaking the raw path - the raw path is client-controlled and may
    contain anything.
    """
    route = getattr(request.scope, "get", lambda *_: None)("route")
    path_format = getattr(route, "path_format", None) or getattr(route, "path", None)
    if not isinstance(path_format, str) or not path_format:
        return "unmatched"
    if not path_format.startswith("/"):
        return "unmatched"
    return path_format


def status_class(status_code: int) -> str:
    """Prometheus-style status class label (``2xx``, ``4xx``, ...)."""
    try:
        return f"{int(status_code) // 100}xx"
    except (TypeError, ValueError):  # pragma: no cover - defensive
        return "0xx"


@dataclass
class Metrics:
    """Process-local counters and one duration histogram.

    Thread-safe: HTTP handlers run in AnyIO worker threads and the dispatcher
    runs in its own thread, so every mutation holds the registry lock. The lock
    is never held while doing I/O or while waiting on the store.

    Besides the HTTP series, WP5 publishes the dispatcher/outbox/reconcile
    counters PRD section 8 asks for. They are **counters of decisions**, never of
    job identities: no label anywhere carries a job id, an upstream request id, a
    URL or a path, so cardinality stays bounded and nothing secret can be read out
    of ``/metrics`` (A15). The counter names are the ones the dispatcher and
    reconciler call by attribute, which keeps the call sites free of string
    literals that could drift from the renderer below.
    """

    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    requested: dict[tuple[str, str, str], int] = field(default_factory=dict, repr=False)
    duration_count: dict[tuple[str, str], int] = field(default_factory=dict, repr=False)
    duration_sum: dict[tuple[str, str], float] = field(default_factory=dict, repr=False)
    duration_buckets: dict[tuple[str, str, float], int] = field(
        default_factory=dict, repr=False
    )
    #: Dispatcher/outbox/reconcile counters (WP5). Initialised to zero so a
    #: ``/metrics`` scrape before the first pass shows a real zero rather than an
    #: absent series - "nothing dispatched yet" is a fact an operator wants.
    dispatcher_submitted: int = 0
    dispatcher_retried: int = 0
    dispatcher_failed: int = 0
    dispatcher_uncertain: int = 0
    dispatcher_attempts_exhausted: int = 0
    dispatcher_recovered: int = 0
    dispatcher_ack_late: int = 0
    outbox_retired: int = 0
    outbox_raced: int = 0
    outbox_claimed: int = 0
    reconcile_processing: int = 0
    reconcile_completed: int = 0
    reconcile_upstream_failed: int = 0
    reconcile_upstream_unknown: int = 0
    reconcile_unknown: int = 0
    reconcile_unextinguished: int = 0
    reconcile_uncertain_failed: int = 0
    reconcile_result_missing: int = 0
    reconcile_result_error: int = 0
    reconcile_result_invalid: int = 0
    reconcile_result_not_stored: int = 0
    reconcile_result_pending: int = 0
    reconcile_status_error: int = 0
    reconcile_both_missing: int = 0
    reconcile_rescheduled: int = 0
    reconcile_requeued: int = 0
    reconcile_late: int = 0
    reconcile_completed_late: int = 0

    #: Counter names the dispatcher/reconciler may call, in the order they are
    #: rendered. Keeping the list here (rather than discovering names with
    #: ``dir()``) means a typo in a call site is a silently-ignored no-op *and*
    #: a visible gap in ``/metrics``; a test asserts every name below is a real
    #: attribute.
    DISPATCH_COUNTERS: ClassVar[tuple[str, ...]] = (
        "dispatcher_submitted",
        "dispatcher_retried",
        "dispatcher_failed",
        "dispatcher_uncertain",
        "dispatcher_attempts_exhausted",
        "dispatcher_recovered",
        "dispatcher_ack_late",
        "outbox_retired",
        "outbox_raced",
        "reconcile_processing",
        "reconcile_completed",
        "reconcile_upstream_failed",
        "reconcile_upstream_unknown",
        "reconcile_unextinguished",
        "reconcile_uncertain_failed",
        "reconcile_result_missing",
        "reconcile_result_error",
        "reconcile_result_invalid",
        "reconcile_result_not_stored",
        "reconcile_result_pending",
        "reconcile_status_error",
        "reconcile_both_missing",
        "reconcile_rescheduled",
        "reconcile_requeued",
        "reconcile_late",
        "reconcile_completed_late",
    )

    # -- dispatcher / outbox / reconcile ------------------------------------ #

    def bump(self, name: str, amount: int = 1) -> None:
        """Increment one dispatcher/outbox/reconcile counter.

        An unknown name is ignored rather than creating a new series: a
        dynamically-named counter would be an unbounded label by another route,
        and the dispatcher must never be able to widen the metric surface by
        accident.
        """
        if name not in self.DISPATCH_COUNTERS:
            return
        try:
            value = int(amount)
        except (TypeError, ValueError):  # pragma: no cover - defensive
            return
        if value == 0:
            return
        with self._lock:
            setattr(self, name, getattr(self, name) + value)

    def dispatch_snapshot(self) -> dict[str, int]:
        """Copy of the dispatcher/outbox/reconcile counters."""
        with self._lock:
            return {name: int(getattr(self, name)) for name in self.DISPATCH_COUNTERS}

    # -- http --------------------------------------------------------------- #

    def observe_request(
        self, method: str, route: str, status_code: int, duration_seconds: float
    ) -> None:
        """Record one completed HTTP request."""
        status = str(int(status_code))
        value = float(duration_seconds)
        if not math.isfinite(value) or value < 0:
            value = 0.0
        with self._lock:
            key = (method, route, status)
            self.requested[key] = self.requested.get(key, 0) + 1
            dkey = (method, route)
            self.duration_count[dkey] = self.duration_count.get(dkey, 0) + 1
            self.duration_sum[dkey] = self.duration_sum.get(dkey, 0.0) + value
            for bucket in DURATION_BUCKETS:
                if value <= bucket:
                    bkey = (method, route, bucket)
                    self.duration_buckets[bkey] = self.duration_buckets.get(bkey, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        """Copy of the registry, for tests and diagnostics."""
        with self._lock:
            return {
                "http_requests_total": dict(self.requested),
                "duration_count": dict(self.duration_count),
                "duration_sum": dict(self.duration_sum),
                "duration_buckets": dict(self.duration_buckets),
            }


def _escape_label(value: str) -> str:
    """Escape a Prometheus label value (backslash, quote, newline only)."""
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _format_labels(labels: Sequence[tuple[str, str]]) -> str:
    return "{" + ",".join(f'{name}="{_escape_label(value)}"' for name, value in labels) + "}"


def _format_number(value: float) -> str:
    if isinstance(value, int) or float(value).is_integer():
        return str(int(value))
    return repr(float(value))


def render_prometheus(
    metrics: Metrics,
    *,
    jobs_by_status: Mapping[str, int] | None = None,
    storage_bytes: int | None = None,
) -> str:
    """Render the Prometheus text exposition body.

    ``jobs_by_status`` and ``storage_bytes`` are read from the durable store and
    the filesystem by the caller and passed in, so this function stays pure and
    has no I/O of its own. Missing/negative values are simply omitted rather
    than reported as zero: an unavailable measurement must not look like an
    empty system.
    """
    lines: list[str] = []

    lines.append("# HELP http_requests_total Completed HTTP requests by route template.")
    lines.append("# TYPE http_requests_total counter")
    snapshot = metrics.snapshot()
    for (method, route, status), count in sorted(snapshot["http_requests_total"].items()):
        labels = _format_labels(
            [("method", method), ("route", route), ("status", status)]
        )
        lines.append(f"http_requests_total{labels} {count}")

    lines.append(
        "# HELP http_request_duration_seconds HTTP request latency by route template."
    )
    lines.append("# TYPE http_request_duration_seconds histogram")
    for (method, route) in sorted(snapshot["duration_count"]):
        count = snapshot["duration_count"][(method, route)]
        total = snapshot["duration_sum"][(method, route)]
        for bucket in DURATION_BUCKETS:
            bucket_count = snapshot["duration_buckets"].get((method, route, bucket), 0)
            labels = _format_labels(
                [("method", method), ("route", route), ("le", _format_number(bucket))]
            )
            lines.append(f"http_request_duration_seconds_bucket{labels} {bucket_count}")
        inf_labels = _format_labels([("method", method), ("route", route), ("le", "+Inf")])
        lines.append(f"http_request_duration_seconds_bucket{inf_labels} {count}")
        count_labels = _format_labels([("method", method), ("route", route)])
        lines.append(f"http_request_duration_seconds_count{count_labels} {count}")
        lines.append(
            f"http_request_duration_seconds_sum{count_labels} {_format_number(total)}"
        )

    lines.append("# HELP jobs_by_status Durable facade jobs by public status.")
    lines.append("# TYPE jobs_by_status gauge")
    if jobs_by_status:
        for status, count in sorted(jobs_by_status.items()):
            lines.append(
                f"jobs_by_status{_format_labels([('status', status)])} {int(count)}"
            )

    # Dispatcher/outbox/reconcile counters (PRD section 8). A single counter
    # family with the decision name as the label, rather than a family per
    # decision: the names are a closed set (``Metrics.DISPATCH_COUNTERS``), so
    # cardinality is bounded by the code, not by traffic, and one
    # ``sum by (event)`` query answers "what is the dispatcher doing".
    lines.append(
        "# HELP stt_hub_dispatcher_events_total Dispatcher, outbox and reconcile "
        "decisions by event."
    )
    lines.append("# TYPE stt_hub_dispatcher_events_total counter")
    for name, count in sorted(metrics.dispatch_snapshot().items()):
        lines.append(
            f"stt_hub_dispatcher_events_total"
            f"{_format_labels([('event', name)])} {int(count)}"
        )

    lines.append("# HELP storage_bytes Bytes used by the facade storage root.")
    lines.append("# TYPE storage_bytes gauge")
    if storage_bytes is not None and storage_bytes >= 0:
        lines.append(f"storage_bytes {int(storage_bytes)}")

    return "\n".join(lines) + "\n"


def log_event(event: str, level: int = logging.INFO, **fields: Any) -> None:
    """Emit one structured log line with a fixed, safe field allowlist.

    Unsupported field names and non-scalar values are dropped (and counted in
    the line) instead of being serialized: a scrubber that silently stringifies
    an object is how bodies and paths end up in logs.
    """
    safe: dict[str, Any] = {}
    rejected = 0
    for name, value in fields.items():
        if name not in ALLOWED_LOG_FIELDS:
            rejected += 1
            continue
        if value is None:
            continue
        if isinstance(value, bool) or isinstance(value, (int, float, str)):
            safe[name] = value
        else:
            rejected += 1

    parts = [f"event={event}"]
    parts.extend(f"{name}={safe[name]!r}" for name in sorted(safe))
    if rejected:
        parts.append(f"dropped_fields={rejected}")
    logger.log(level, " ".join(parts))


def iter_allowed_fields() -> Iterable[str]:
    """Exposed for tests that assert the allowlist is closed."""
    return iter(sorted(ALLOWED_LOG_FIELDS))
