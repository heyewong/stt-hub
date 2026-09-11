"""Observability kernel: metric registry, Prometheus text renderer, the
structured logging helper and the log scrubber (PRD section 8, A14/A15).

The file was created in WP2 with the minimum the HTTP layer needed, deliberately
shaped so WP7 could *extend* it rather than rewrite ``server/app.py``. WP7 adds
the rest of what PRD section 8 asks for:

* :class:`Metrics` is a process-local registry. M1 runs one process (PRD
  section 1.1), so no multiprocess mode, no client library and no new runtime
  dependency is introduced.
* Label names are constants and every label value is supplied by the caller
  from a fixed set (route templates, facade states, method names, status
  classes, fixed decision tokens). Job ids, URLs, tokens and filenames are never
  metric labels - the cardinality argument and the secrecy argument agree here
  (PRD section 8).
* :func:`render_prometheus` renders ``text/plain; version=0.0.4`` and is
  deterministic: series are sorted so a diff between two scrapes is meaningful.
* :func:`log_event` is the only logging entry point used by the facade. It takes
  an explicit field allowlist, so a caller cannot accidentally pass a whole
  request body, an ``Authorization`` header or a filesystem path.
* :func:`scrub_fields` is that allowlist as a *function*: it accepts an
  arbitrary payload - a dict built by a caller that has not read this module, a
  raw request body parsed from JSON, a header mapping - and returns only the
  keys on the allowlist, with restricted keys collapsed to a short hash and
  free-text values dropped. ``log_event`` is implemented in terms of it, so
  there is exactly one scrubber and no second, weaker path into the log.
* :func:`idempotency_fingerprint` and :func:`secret_fingerprint` are the two
  hashing rules the PRD names: an ``Idempotency-Key`` is recorded only as a
  short hash (never the key), and any other secret can be identified by a short
  fingerprint without being revealed.
"""

from __future__ import annotations

import hashlib
import logging
import math
import re
import threading
from dataclasses import dataclass, field
from typing import Any, ClassVar, Iterable, Mapping, Sequence

__all__ = [
    "CONTENT_TYPE",
    "DURATION_BUCKETS",
    "ALLOWED_LOG_FIELDS",
    "SCRUB_HASH_CHARS",
    "SCRUBBED_FIELDS",
    "Metrics",
    "idempotency_fingerprint",
    "log_event",
    "render_prometheus",
    "route_label",
    "scrub_fields",
    "secret_fingerprint",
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
#:
#: The router template is carried under ``route`` (not the raw path); ``route``
#: values always come from :func:`route_label`, which returns a Starlette path
#: template or the constant ``unmatched``.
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
        "outcome",
        "attempts",
        "correlation_id",
    }
)

#: Field *names* that are scrubbed rather than dropped when they appear in an
#: arbitrary payload: the value is replaced by a short, salted-free sha256
#: prefix. PRD section 8: "Idempotency-Key 只记短 hash". A fingerprint answers
#: "was this the same key as the other line" without recording the key, which is
#: a client-chosen credential for a create request.
SCRUBBED_FIELDS: frozenset[str] = frozenset(
    {
        "idempotency_key",
        "idempotency-key",
        "x-idempotency-key",
        "authorization",
        "proxy-authorization",
        "token",
        "access_token",
        "nyralei_token",
        "client_token",
        "secret",
        "secret_key",
        "access_key",
        "session_token",
        "password",
        "cookie",
        "set-cookie",
        "api_key",
        "x-api-key",
    }
)

#: Hex characters kept when a restricted field is hashed. Twelve hex characters
#: are enough to correlate two log lines and far too few to invert a key.
SCRUB_HASH_CHARS = 12

#: Field *names* whose value is free text and therefore never safe: a body, a
#: transcript, a URL, a filesystem path. Dropped outright, whatever their type.
_TEXT_FIELDS: frozenset[str] = frozenset(
    {
        "body",
        "text",
        "document",
        "transcript",
        "content",
        "payload",
        "url",
        "uri",
        "path",
        "file",
        "filename",
        "audio_url",
        "status_url",
        "result_url",
        "query",
    }
)

#: Values that look like a secret or a locator even when the *key* is innocuous:
#: an absolute POSIX path, a URL with a query string (a presigned URL carries its
#: signature there), a scheme-qualified URL, a bearer credential. Applied to
#: allowlisted string values as well, because a caller that puts a path into
#: ``detail`` has still leaked a path.
_FORBIDDEN_VALUE_RE = re.compile(
    r"(?:^|[\s\"'(=])"
    r"(?:"
    r"[A-Za-z][A-Za-z0-9+.\-]*://"          # any scheme URL
    r"|/(?:Users|home|var|tmp|etc|opt|srv|root|mnt|private)/"  # absolute path
    r"|Bearer\s"
    r"|X-Amz-(?:Signature|Credential|Security-Token)"
    r")"
)

#: Placeholder substituted for a value that is dropped for looking like a
#: secret. A constant rather than an omission, so a log line still shows that a
#: field was present.
REDACTED = "[redacted]"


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


def _short_hash(value: Any) -> str:
    """Short sha256 prefix of ``value``'s text form (never the value itself)."""
    text = value if isinstance(value, str) else repr(value)
    return hashlib.sha256(text.encode("utf-8", "replace")).hexdigest()[:SCRUB_HASH_CHARS]


def idempotency_fingerprint(value: Any) -> str:
    """Short hash for an ``Idempotency-Key`` (PRD section 8).

    The key is a client-chosen credential: the same key must be
    distinguishable from a different one in a log line, and neither the key nor
    anything invertible to it may be recorded. A truncated sha256 satisfies
    both, and the prefix keeps it recognisable as a fingerprint rather than a
    key.
    """
    return "idem_" + _short_hash(value)


def secret_fingerprint(value: Any) -> str:
    """Short fingerprint for any other restricted value (token, credential)."""
    return "sha256_" + _short_hash(value)


def _is_allowed_value(value: Any) -> bool:
    """Whether a value may be serialized verbatim into a log line.

    Only scalars, and only when the string form carries no URL, no absolute
    path and no bearer credential. Everything else - including a scalar that
    looks like a path - is refused here rather than being trusted because its
    *key* was on the allowlist.
    """
    if isinstance(value, bool):
        return True
    if isinstance(value, (int, float)):
        try:
            return math.isfinite(float(value))
        except (TypeError, ValueError):  # pragma: no cover - defensive
            return False
    if not isinstance(value, str):
        return False
    if len(value) > 256:
        return False
    return _FORBIDDEN_VALUE_RE.search(value) is None


def scrub_fields(payload: Mapping[str, Any]) -> tuple[dict[str, Any], int]:
    """Reduce an arbitrary mapping to what may be logged: ``(safe, dropped)``.

    The single scrubber in this package, and the one ``log_event`` uses. Rules,
    in order:

    1. a key in :data:`SCRUBBED_FIELDS` (``Idempotency-Key``, ``Authorization``,
       ``token``, credentials) is replaced by a short hash - present, useless to
       an attacker, still correlatable;
    2. a key in :data:`_TEXT_FIELDS` (body, transcript, URL, path, filename) is
       dropped outright, whatever its type;
    3. any key not in :data:`ALLOWED_LOG_FIELDS` is dropped;
    4. an allowed key whose value is not a plain scalar, or whose string form
       looks like a URL, an absolute path or a bearer credential, is dropped.

    ``dropped`` counts everything removed by rules 2-4 so a caller **and a test**
    can tell "nothing to log" from "something was refused". The function never
    raises: it is called from logging paths and from error handlers, where an
    exception would replace a diagnosable failure with an unexplainable one.
    """
    safe: dict[str, Any] = {}
    dropped = 0
    if not isinstance(payload, Mapping):
        return safe, 1
    for raw_name, value in payload.items():
        name = raw_name if isinstance(raw_name, str) else repr(raw_name)
        lowered = name.lower()
        if lowered in SCRUBBED_FIELDS:
            safe[name] = secret_fingerprint(value)
            continue
        if lowered in _TEXT_FIELDS or name not in ALLOWED_LOG_FIELDS:
            dropped += 1
            continue
        if value is None:
            continue
        if _is_allowed_value(value):
            safe[name] = value
        else:
            dropped += 1
    return safe, dropped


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
    #: Gauge name -> last value (``GAUGES``). Empty until something measures;
    #: an absent series is honest, a fabricated zero is not.
    gauges: dict[str, float] = field(default_factory=dict, repr=False)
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
    #: Cancel decisions and cleanup results (WP7). Same rule as above: these
    #: count *decisions*, never job identities.
    cancel_queued: int = 0
    cancel_submitting: int = 0
    cancel_processing_local: int = 0
    cancel_upstream_attempted: int = 0
    cancel_upstream_unsupported: int = 0
    cancel_upstream_failed: int = 0
    cancel_idempotent: int = 0
    cancel_rejected_terminal: int = 0
    cancel_late_result_discarded: int = 0
    cleanup_runs: int = 0
    cleanup_failures: int = 0
    cleanup_inputs_deleted: int = 0
    cleanup_results_deleted: int = 0
    cleanup_artifacts_deleted: int = 0
    cleanup_jobs_skipped_active: int = 0
    cleanup_jobs_skipped_fresh: int = 0
    cleanup_jobs_reclaimed: int = 0
    cleanup_bytes_reclaimed: int = 0
    storage_high_water_rejections: int = 0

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
        "cancel_queued",
        "cancel_submitting",
        "cancel_processing_local",
        "cancel_upstream_attempted",
        "cancel_upstream_unsupported",
        "cancel_upstream_failed",
        "cancel_idempotent",
        "cancel_rejected_terminal",
        "cancel_late_result_discarded",
        "cleanup_runs",
        "cleanup_failures",
        "cleanup_inputs_deleted",
        "cleanup_results_deleted",
        "cleanup_artifacts_deleted",
        "cleanup_jobs_skipped_active",
        "cleanup_jobs_skipped_fresh",
        "cleanup_jobs_reclaimed",
        "cleanup_bytes_reclaimed",
        "storage_high_water_rejections",
    )

    #: Gauges a caller may set, in render order. Kept as a closed set for the
    #: same reason as the counters: an unlisted name is a no-op, never a new
    #: series whose cardinality is decided by traffic.
    GAUGES: ClassVar[tuple[str, ...]] = (
        "storage_bytes",
        "storage_high_water_bytes",
        "cleanup_last_run_epoch",
        "cleanup_last_success_epoch",
        "cleanup_last_duration_seconds",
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
        """Copy of the dispatcher/outbox/reconcile/cancel/cleanup counters."""
        with self._lock:
            return {name: int(getattr(self, name)) for name in self.DISPATCH_COUNTERS}

    # -- process gauges ----------------------------------------------------- #

    def set_gauge(self, name: str, value: Any) -> None:
        """Record one process-local gauge (WP7).

        Gauges are *measurements*, not decisions: the cleanup task's last-run
        timestamp, its storage measurement and the high-water threshold. They
        exist so an operator can see why cleanup did or did not delete anything,
        and so a crashed cleanup thread is visible as a stale age rather than as
        silence. A closed set of names, exactly like :meth:`bump`.
        """
        if name not in self.GAUGES:
            return
        try:
            number = float(value)
        except (TypeError, ValueError):  # pragma: no cover - defensive
            return
        if not math.isfinite(number):
            return
        with self._lock:
            self.gauges[name] = number

    def gauge_snapshot(self) -> dict[str, float]:
        """Copy of the gauges (only the ones actually set at least once)."""
        with self._lock:
            return dict(self.gauges)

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

    # WP7 gauges: the high-water threshold and the cleanup task's own liveness.
    # Rendered generically from ``Metrics.GAUGES`` so adding a gauge does not
    # require touching this renderer, and so the series that exist are exactly
    # the series that were set.
    gauges = metrics.gauge_snapshot()
    lines.append(
        "# HELP stt_hub_storage_high_water_bytes Configured storage high-water "
        "threshold; 0 means unlimited."
    )
    lines.append("# TYPE stt_hub_storage_high_water_bytes gauge")
    if "storage_high_water_bytes" in gauges:
        lines.append(
            f"stt_hub_storage_high_water_bytes "
            f"{_format_number(gauges['storage_high_water_bytes'])}"
        )

    lines.append(
        "# HELP stt_hub_cleanup_last_run_epoch Unix epoch of the last cleanup "
        "scan that finished (successfully or not)."
    )
    lines.append("# TYPE stt_hub_cleanup_last_run_epoch gauge")
    if "cleanup_last_run_epoch" in gauges:
        lines.append(
            f"stt_hub_cleanup_last_run_epoch "
            f"{_format_number(gauges['cleanup_last_run_epoch'])}"
        )

    lines.append(
        "# HELP stt_hub_cleanup_last_success_epoch Unix epoch of the last "
        "cleanup scan that completed without error."
    )
    lines.append("# TYPE stt_hub_cleanup_last_success_epoch gauge")
    if "cleanup_last_success_epoch" in gauges:
        lines.append(
            f"stt_hub_cleanup_last_success_epoch "
            f"{_format_number(gauges['cleanup_last_success_epoch'])}"
        )

    lines.append(
        "# HELP stt_hub_cleanup_last_duration_seconds Wall-clock duration of "
        "the last completed cleanup scan."
    )
    lines.append("# TYPE stt_hub_cleanup_last_duration_seconds gauge")
    if "cleanup_last_duration_seconds" in gauges:
        lines.append(
            f"stt_hub_cleanup_last_duration_seconds "
            f"{_format_number(gauges['cleanup_last_duration_seconds'])}"
        )

    return "\n".join(lines) + "\n"


def log_event(event: str, level: int = logging.INFO, **fields: Any) -> None:
    """Emit one structured log line with a fixed, safe field allowlist.

    Unsupported field names and non-scalar values are dropped (and counted in
    the line) instead of being serialized: a scrubber that silently stringifies
    an object is how bodies and paths end up in logs. The reduction itself is
    :func:`scrub_fields`, so a caller that passes an ``Idempotency-Key`` or an
    ``Authorization`` value gets a short hash rather than the value, and a
    caller that passes a URL or a path gets nothing at all.
    """
    safe, rejected = scrub_fields(fields)

    parts = [f"event={event}"]
    parts.extend(f"{name}={safe[name]!r}" for name in sorted(safe))
    if rejected:
        parts.append(f"dropped_fields={rejected}")
    logger.log(level, " ".join(parts))


def iter_allowed_fields() -> Iterable[str]:
    """Exposed for tests that assert the allowlist is closed."""
    return iter(sorted(ALLOWED_LOG_FIELDS))
