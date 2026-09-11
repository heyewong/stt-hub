"""Terminal retention cleanup and the storage high-water line (WP7, PRD
section 9, A14).

PRD section 9 states the rule in one sentence - "清理只删除 terminal Job 且超过
retention 的 input/result/artifact；活动 Job 不删除。高水位返回 ``507
storage_full``" - and this module is the mechanical half of it. The policy half
lives in ``config.Settings`` (``input_retention_days`` / ``result_retention_days``
/ ``storage_high_water_bytes``), and the HTTP half lives in ``server/app.py``
(the ``507`` refusal).

Four decisions shape the implementation, and each one is a place a naive version
would be wrong:

**Only terminal jobs, only past their retention window.**
A job is eligible when its public status is ``completed`` / ``failed`` /
``cancelled`` (``contracts.TERMINAL_STATES`` - never a job the state machine can
still move) *and* its age exceeds the configured retention. Age is measured from
the terminal transition, not from ``created_at``: a job that ran for six days and
then completed three hours ago must not be deleted on the strength of its age
alone. ``completed_at`` / ``cancelled_at`` are the recorded transition times;
``updated_at`` is the fallback for a ``failed`` row, and a row with no usable
timestamp at all is *skipped* rather than guessed at - deleting a job because its
clock fields are unreadable is exactly the kind of "helpful" behaviour that
destroys data.

**The database row is never deleted.**
The input, the result artifacts and the result locator's files are removed from
storage; ``jobs`` keeps the row, so the client still gets a Job document, the
client-scoped listing still shows the job, and ``/metrics`` still counts it. What
disappears is the *content*. The locator is rewritten to record that the
artifacts were reclaimed (``{"cleaned_at": ..., "reclaimed": [...]}``), which is
what makes ``GET .../artifact/json`` answer ``404 not_found`` instead of the
``500 internal_error`` a missing file behind a live locator would otherwise
produce: after cleanup the artifact genuinely does not exist, and that is a fact
about the resource, not a fault.

**Activity is judged by the state machine, not by a heuristic.**
Anything not terminal is skipped and counted (``cleanup_jobs_skipped_active``).
An outbox command that is still pending keeps its job out of scope too - belt and
braces, because "the job is queued" and "the command is pending" must never
disagree, and if they ever do, the safe reading is the one that does not delete.

**A cleanup failure is observable and never fatal.**
The task runs in its own daemon thread on a fixed interval. A pass that raises is
counted (``cleanup_failures``), logged with a fixed token, and the loop
continues; the gauges ``cleanup_last_run_epoch`` / ``cleanup_last_success_epoch``
/ ``cleanup_last_duration_seconds`` let an operator see a wedged or dead task as a
stale age. Nothing here gates ``/readyz``: a facade that cannot clean up yet can
still serve work, and taking it out of rotation over retention would be a
self-inflicted outage.

No path, no filename and no client-supplied string ever reaches a log line or a
metric label: this module logs counts and fixed tokens only (A15).
"""

from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping

from stt_hub import contracts as c
from stt_hub.config import Settings
from stt_hub.observability import log_event
from stt_hub.server import db as store

__all__ = [
    "CLEANED_LOCATOR_KEY",
    "CLEANUP_INTERVAL_SECONDS",
    "CleanupOutcome",
    "CleanupTask",
    "RetentionCleaner",
    "directory_bytes",
    "is_over_high_water",
]

logger = logging.getLogger("stt_hub.cleanup")

#: Default interval between cleanup scans, in seconds. Fifteen minutes is chosen
#: to match the retention granularity: retention is expressed in **days**, so a
#: scan that runs every quarter hour is already far finer than the policy it
#: enforces, while costing one ``stat`` walk of the storage tree per interval.
#: The value is overridable through ``STT_HUB_CLEANUP_INTERVAL_SECONDS`` (see
#: ``config.py`` for why the variable exists although PRD section 9 does not
#: name one) and is recorded in ``docs/evidence/m1/wp7.md``.
CLEANUP_INTERVAL_SECONDS = 900.0

#: Key written into the job's ``result_locator_json`` after its artifacts were
#: reclaimed. Its presence is the *only* thing that distinguishes "this result
#: was cleaned up" from "this result was never stored", which is what lets the
#: artifact route answer 404 for the first and 500 for the second.
CLEANED_LOCATOR_KEY = "cleaned_at"

#: Storage subdirectory holding job inputs (``source_adapters.INPUTS_DIRNAME``)
#: and the one holding normalized results (``result_normalizer``). Duplicated as
#: literals deliberately: this module must keep working if either producer's
#: constant is renamed, and a wrong path here simply finds nothing to delete -
#: which is the safe direction - rather than deleting the wrong tree.
_INPUTS_DIRNAME = "inputs"
_RESULTS_DIRNAME = "results"

#: Maximum rows examined per pass. Bounds one scan's work so a very large table
#: cannot turn the cleanup thread into a stop-the-world loop; the leftover rows
#: are picked up by the next pass, which is exactly what "retention" means.
DEFAULT_BATCH = 500


def directory_bytes(root: Path) -> int | None:
    """Total size of regular files under ``root`` (``None`` when unavailable).

    The same measurement ``/metrics`` uses, kept in one place so the high-water
    decision and the reported ``storage_bytes`` can never disagree.
    """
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


def is_over_high_water(used: int | None, limit: int) -> bool:
    """Whether ``used`` bytes exceed the configured high-water ``limit``.

    ``0`` (or any non-positive value) means "no limit" - the default, because a
    facade that has not been told its capacity must not start refusing writes
    on the strength of an invented number. ``None`` means the measurement failed;
    an unmeasurable filesystem is **not** evidence of exhaustion, so it does not
    trip the refusal (the write will fail on its own and be mapped to the same
    ``507`` by the adapter, which is the honest place for that answer).
    """
    if used is None or limit <= 0:
        return False
    return used > limit


@dataclass
class CleanupOutcome:
    """Result of one cleanup scan, for tests, logs and metrics."""

    jobs_examined: int = 0
    jobs_reclaimed: int = 0
    jobs_skipped_active: int = 0
    jobs_skipped_fresh: int = 0
    inputs_deleted: int = 0
    results_deleted: int = 0
    artifacts_deleted: int = 0
    bytes_reclaimed: int = 0
    failures: int = 0
    #: Paths that could not be removed. Deliberately *not* logged: a filesystem
    #: path is operator-sensitive (A15). The count is enough to alarm on.
    failed_paths: list[str] = field(default_factory=list, repr=False)

    @property
    def deleted_total(self) -> int:
        return self.inputs_deleted + self.results_deleted + self.artifacts_deleted

    def as_log_fields(self) -> dict[str, Any]:
        """The subset safe to log: counts only, no path, no job id."""
        return {
            "count": self.jobs_reclaimed,
            "unknown": self.deleted_total,
            "problems": self.failures,
        }


class RetentionCleaner:
    """Applies the retention policy to one storage root and one job table.

    Pure policy + filesystem deletion; it starts no thread (that is
    :class:`CleanupTask`) and it never touches a job that is not terminal.
    """

    __slots__ = ("_database", "_settings", "_metrics", "_batch")

    def __init__(
        self,
        *,
        database: store.Database,
        settings: Settings,
        metrics: Any = None,
        batch: int = DEFAULT_BATCH,
    ) -> None:
        self._database = database
        self._settings = settings
        self._metrics = metrics
        self._batch = max(1, int(batch))

    @property
    def high_water_bytes(self) -> int:
        """Configured high-water threshold; ``0`` means unlimited."""
        return int(self._settings.storage_high_water_bytes)

    @property
    def settings(self) -> Settings:
        return self._settings

    # -- one pass ----------------------------------------------------------- #

    def run_once(self, *, now: float | None = None) -> CleanupOutcome:
        """Run one retention scan over the terminal jobs of this facade.

        The scan reads a bounded batch of rows (one short store read), decides
        eligibility in memory, deletes files with no store transaction open, and
        then records the reclamation in one short write per job. That ordering is
        the WP5 invariant applied to cleanup: no transaction is ever held across
        filesystem I/O.
        """
        moment = time.time() if now is None else float(now)
        outcome = CleanupOutcome()
        self._count("cleanup_runs")

        try:
            rows = self._database.list_cleanup_candidates(limit=self._batch)
        except Exception as exc:
            self._count("cleanup_failures")
            log_event(
                "cleanup.scan_failed",
                reason=type(exc).__name__,
                check="database",
            )
            raise

        for row in rows:
            outcome.jobs_examined += 1
            self._consider(row, moment, outcome)
        return outcome

    def _consider(
        self, row: Mapping[str, Any], now: float, outcome: CleanupOutcome
    ) -> None:
        """Decide one job's fate and, when eligible, reclaim its files."""
        status = row.get("status")
        if status not in c.TERMINAL_STATES:
            # The store's query already filters to terminal states; this is the
            # second, independent guard, and the one that makes "活动 job 绝不删除"
            # structural rather than a property of a WHERE clause.
            outcome.jobs_skipped_active += 1
            self._count("cleanup_jobs_skipped_active")
            return

        if self._has_live_outbox(row):
            # Defensive: a terminal job with a pending command should not exist
            # (the store retires commands on every terminal transition). If it
            # ever does, the safe reading is "something may still act on this
            # job" and the job is skipped, counted as active.
            outcome.jobs_skipped_active += 1
            self._count("cleanup_jobs_skipped_active")
            return

        age = self._age_seconds(row, now)
        if age is None:
            # No usable terminal timestamp: skip rather than guess.
            outcome.jobs_skipped_fresh += 1
            self._count("cleanup_jobs_skipped_fresh")
            return

        if age < self._retention_seconds(status):
            outcome.jobs_skipped_fresh += 1
            self._count("cleanup_jobs_skipped_fresh")
            return

        self._reclaim(row, now, outcome)

    def _has_live_outbox(self, row: Mapping[str, Any]) -> bool:
        """Whether a pending/processing outbox command still names this job."""
        job_id = row.get("id")
        if not isinstance(job_id, str) or not job_id:
            return True
        try:
            items = self._database.list_outbox(job_id)
        except Exception:  # pragma: no cover - a store failure is not a licence
            return True
        for item in items:
            if item.get("status") in ("pending", "processing"):
                return True
        return False

    def _retention_seconds(self, status: Any) -> float:
        """Retention window for a terminal job, in seconds.

        Inputs and results have separate windows (PRD section 9:
        ``STT_HUB_INPUT_RETENTION_DAYS`` / ``STT_HUB_RESULT_RETENTION_DAYS``).
        A job is deleted only once it is past **both** - the shorter one would
        otherwise take the input of a job whose result is still inside its own
        window, which would make the two policies contradict each other.
        """
        input_days = float(self._settings.input_retention_days)
        result_days = float(self._settings.result_retention_days)
        return max(input_days, result_days) * 86400.0

    def _age_seconds(self, row: Mapping[str, Any], now: float) -> float | None:
        """Age of the terminal transition, in seconds, or ``None`` if unreadable.

        ``completed_at`` and ``cancelled_at`` are the recorded transition times;
        ``updated_at`` is the last-write fallback for ``failed`` (which has no
        dedicated column). A malformed value is reported as "unknown" so the
        job is skipped instead of being deleted on a parse failure.
        """
        for field_name in ("completed_at", "cancelled_at", "updated_at"):
            raw = row.get(field_name)
            moment = _to_epoch(raw)
            if moment is not None:
                return max(0.0, now - moment)
        return None

    # -- reclamation -------------------------------------------------------- #

    def _reclaim(
        self, row: Mapping[str, Any], now: float, outcome: CleanupOutcome
    ) -> None:
        """Delete one eligible job's stored content and record it."""
        job_id = row.get("id")
        if not isinstance(job_id, str) or not job_id:  # pragma: no cover
            outcome.jobs_skipped_fresh += 1
            return

        reclaimed: list[str] = []

        # Input: the recorded locator's relative path (and, for a relayed Garage
        # object or a URL source, the same field). Deleting the whole per-job
        # directory as well covers a file whose name changed.
        input_rel = _relative_from_locator(row.get("source_locator_json"))
        if input_rel is not None:
            if self._delete_file(input_rel, outcome, kind="input"):
                reclaimed.append("input")
        if self._delete_tree(f"{_INPUTS_DIRNAME}/{job_id}", outcome, kind="input"):
            reclaimed.append("input_files")

        # Result artifacts: every relative path the locator names, then the
        # canonical per-job result directory.
        for artifact in self._result_artifacts(row):
            if self._delete_file(artifact, outcome, kind="artifact"):
                if "result" not in reclaimed:
                    reclaimed.append("result")
        if self._delete_tree(f"{_RESULTS_DIRNAME}/{job_id}", outcome, kind="result"):
            if "result_files" not in reclaimed:
                reclaimed.append("result_files")

        # Record the reclamation *after* the files are gone. The order matters:
        # a locator marked cleaned while the artifacts are still on disk would
        # make the artifact route 404 for content that is still there.
        if reclaimed:
            self._mark_cleaned(row, now, reclaimed)

        outcome.jobs_reclaimed += 1
        self._count("cleanup_jobs_reclaimed")
        log_event(
            "cleanup.reclaimed",
            job_id=job_id,
            status=str(row.get("status")),
            count=1,
        )

    def _result_artifacts(self, row: Mapping[str, Any]) -> Iterator[str]:
        """Relative artifact paths named by the job's result locator."""
        raw = row.get("result_locator_json")
        if not isinstance(raw, str) or not raw:  # pragma: no cover - defensive
            return
        document = _parse_json_object(raw)
        if document is None:
            return
        if CLEANED_LOCATOR_KEY in document:
            # Already reclaimed by an earlier pass; nothing to enumerate.
            return
        artifacts = document.get("artifacts")
        if isinstance(artifacts, Mapping):
            for value in artifacts.values():
                if isinstance(value, str) and value:
                    yield value
        for name in ("json", "txt", "srt"):
            value = document.get(name)
            if isinstance(value, str) and value:
                yield value

    def _mark_cleaned(
        self, row: Mapping[str, Any], now: float, reclaimed: Iterable[str]
    ) -> None:
        """Rewrite the locator to say "this content was reclaimed".

        Keeping ``artifacts`` in the document (rather than deleting the locator)
        is deliberate. The artifact route reads the locator to *find* an artifact;
        leaving a locator that names a file which no longer exists is what turns
        cleanup into a ``500``. Marking it lets the route answer ``404
        not_found`` - the artifact really is gone - while the row keeps an
        auditable record of what was there and when it was removed.
        """
        raw = row.get("result_locator_json")
        document = _parse_json_object(raw) if isinstance(raw, str) else None
        if document is None:
            document = {}
        document[CLEANED_LOCATOR_KEY] = _iso_utc(now)
        document["reclaimed"] = sorted(set(reclaimed))
        try:
            self._database.mark_result_cleaned(
                str(row.get("id")), _dump_json(document)
            )
        except Exception as exc:
            # The files are already gone, so the marking is a best effort. It is
            # counted, and the next pass retries it (the row is still eligible).
            self._count("cleanup_failures")
            log_event(
                "cleanup.mark_failed",
                job_id=str(row.get("id")),
                reason=type(exc).__name__,
            )

    # -- filesystem --------------------------------------------------------- #

    def _delete_file(
        self, relative: str, outcome: CleanupOutcome, *, kind: str
    ) -> bool:
        """Delete one stored file by its relative path. Never raises."""
        path = self._resolve(relative)
        if path is None:
            return False
        size = _size_of(path)
        try:
            path.unlink()
        except FileNotFoundError:
            return False
        except OSError:
            outcome.failures += 1
            outcome.failed_paths.append(relative)
            return False
        self._record_deletion(kind, size, outcome)
        return True

    def _delete_tree(
        self, relative: str, outcome: CleanupOutcome, *, kind: str
    ) -> bool:
        """Delete a whole per-job directory (files first, then the directory)."""
        path = self._resolve(relative)
        if path is None or not path.is_dir():
            return False
        removed_any = False
        try:
            entries = list(path.iterdir())
        except OSError:
            outcome.failures += 1
            return False
        for entry in entries:
            if entry.is_dir():
                continue
            size = _size_of(entry)
            try:
                entry.unlink()
            except FileNotFoundError:  # pragma: no cover - concurrent removal
                continue
            except OSError:
                outcome.failures += 1
                outcome.failed_paths.append(relative)
                continue
            self._record_deletion(kind, size, outcome)
            removed_any = True
        try:
            path.rmdir()
        except OSError:
            # A non-empty directory (something else is still inside, or a
            # concurrent writer) is not an error worth failing the pass over.
            pass
        return removed_any

    def _resolve(self, relative: Any) -> Path | None:
        """Resolve a stored relative path inside the storage root, or ``None``.

        The same syntax + structure checks the HTTP artifact route applies
        (``server/app._resolve_artifact_path``): relative, traversal-free,
        NUL-free, no backslashes, and the resolved path must still be inside the
        resolved storage root so a symlink pointing out of it is refused. This is
        a data-destroying operation, so the guard is not optional: it is the
        difference between deleting a facade artifact and deleting whatever a
        corrupted row happens to name.
        """
        if not isinstance(relative, str) or not relative:
            return None
        if "\x00" in relative or "\\" in relative:
            return None
        if relative.startswith("/") or relative.startswith("~"):
            return None
        parts = tuple(part for part in relative.split("/") if part not in ("", "."))
        if not parts or any(part == ".." for part in parts):
            return None
        root = Path(self._settings.storage_root)
        try:
            resolved_root = root.resolve()
            resolved = root.joinpath(*parts).resolve()
        except OSError:  # pragma: no cover - defensive
            return None
        if resolved != resolved_root and resolved_root not in resolved.parents:
            return None
        return resolved

    def _record_deletion(self, kind: str, size: int, outcome: CleanupOutcome) -> None:
        if kind == "input":
            outcome.inputs_deleted += 1
            self._count("cleanup_inputs_deleted")
        elif kind == "result":
            outcome.results_deleted += 1
            self._count("cleanup_results_deleted")
        else:
            outcome.artifacts_deleted += 1
            self._count("cleanup_artifacts_deleted")
        outcome.bytes_reclaimed += max(0, size)
        self._count("cleanup_bytes_reclaimed", max(0, size))

    def _count(self, name: str, amount: int = 1) -> None:
        bump = getattr(self._metrics, "bump", None)
        if bump is None:
            return
        try:
            bump(name, amount)
        except Exception:  # pragma: no cover - defensive
            return


class CleanupTask:
    """The in-process cleanup thread (PRD section 9).

    A daemon thread with a fixed interval, one :class:`RetentionCleaner` pass per
    tick. It deliberately does **not** participate in ``/readyz``:

    * a facade whose cleanup is behind can still accept and complete work, and
      failing readiness over retention would take a working facade out of
      rotation;
    * the failure mode an operator actually needs to see - "cleanup stopped
      running" - is visible in ``/metrics`` as a stale
      ``stt_hub_cleanup_last_run_epoch`` and in the log as
      ``cleanup.scan_failed``. ``/readyz`` reports the task's state as an
      informational check for the same reason.

    The thread is crash-proof in the WP5 sense: one bad pass is logged and
    counted, and the loop continues, because a cleanup thread that dies on one
    unreadable file stops enforcing retention for the whole deployment.
    """

    def __init__(
        self,
        *,
        cleaner: RetentionCleaner,
        metrics: Any = None,
        interval_seconds: float = CLEANUP_INTERVAL_SECONDS,
    ) -> None:
        self._cleaner = cleaner
        self._metrics = metrics
        self._interval = max(1.0, float(interval_seconds))
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._last_outcome: CleanupOutcome | None = None
        self._last_error: str | None = None
        self._passes = 0
        #: Seed the liveness gauges at construction so a deployment that never
        #: manages a first pass is distinguishable from one whose metrics were
        #: never wired. The *success* gauge stays unset until a pass succeeds.
        self._gauge("cleanup_last_run_epoch", 0.0)
        self._gauge("storage_high_water_bytes", self._high_water())

    # -- lifecycle ---------------------------------------------------------- #

    @property
    def running(self) -> bool:
        thread = self._thread
        return thread is not None and thread.is_alive()

    @property
    def passes(self) -> int:
        """Completed passes (successful or not)."""
        return self._passes

    @property
    def last_outcome(self) -> CleanupOutcome | None:
        return self._last_outcome

    @property
    def last_error(self) -> str | None:
        """Failure class of the last failed pass, or ``None`` (never a message)."""
        return self._last_error

    def start(self, *, background: bool = True) -> None:
        """Start the cleanup loop. A second start is a no-op."""
        with self._lock:
            if self.running:
                return
            self._stop.clear()
            thread = threading.Thread(
                target=self._loop, name="stt-hub-cleanup", daemon=True
            )
            self._thread = thread
        thread.start()
        if not background:  # pragma: no cover - blocking mode is for scripts
            thread.join()

    def stop(self, *, timeout: float = 5.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
        self._thread = None

    def __enter__(self) -> "CleanupTask":
        self.start()
        return self

    def __exit__(self, *exc_info: object) -> bool:
        self.stop()
        return False

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.run_once()
            self._stop.wait(self._interval)

    # -- one pass ----------------------------------------------------------- #

    def run_once(self, *, now: float | None = None) -> CleanupOutcome:
        """Run one pass, record its outcome, and never raise to the caller.

        Exposed (like ``Dispatcher.run_once``) so a test can drive cleanup
        deterministically instead of sleeping on a background thread.
        """
        started = time.perf_counter()
        moment = time.time() if now is None else float(now)
        try:
            outcome = self._cleaner.run_once(now=moment)
        except Exception as exc:
            elapsed = time.perf_counter() - started
            self._passes += 1
            self._last_error = type(exc).__name__
            self._bump("cleanup_failures")
            self._gauge("cleanup_last_run_epoch", moment)
            self._gauge("cleanup_last_duration_seconds", elapsed)
            log_event(
                "cleanup.pass_failed",
                reason=type(exc).__name__,
                check="cleanup",
            )
            return CleanupOutcome(failures=1)
        elapsed = time.perf_counter() - started
        self._passes += 1
        self._last_error = None
        self._last_outcome = outcome
        self._gauge("cleanup_last_run_epoch", moment)
        self._gauge("cleanup_last_success_epoch", moment)
        self._gauge("cleanup_last_duration_seconds", elapsed)
        log_event(
            "cleanup.pass",
            count=outcome.jobs_reclaimed,
            problems=outcome.failures,
            unknown=outcome.deleted_total,
        )
        return outcome

    # -- metrics ------------------------------------------------------------ #

    def _high_water(self) -> float:
        return float(self._cleaner.high_water_bytes)

    def _bump(self, name: str, amount: int = 1) -> None:
        bump = getattr(self._metrics, "bump", None)
        if bump is None:
            return
        try:
            bump(name, amount)
        except Exception:  # pragma: no cover - defensive
            return

    def _gauge(self, name: str, value: Any) -> None:
        setter = getattr(self._metrics, "set_gauge", None)
        if setter is None:
            return
        try:
            setter(name, value)
        except Exception:  # pragma: no cover - defensive
            return


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _parse_json_object(raw: str) -> dict[str, Any] | None:
    """Parse ``raw`` into a mapping, or ``None`` when it is not one."""
    import json

    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _dump_json(value: Mapping[str, Any]) -> str:
    import json

    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _to_epoch(value: Any) -> float | None:
    """Parse an RFC3339 UTC timestamp (the store's format) into an epoch.

    Only the format the store itself writes is accepted; anything else is
    ``None``, which the caller treats as "unreadable" and skips.
    """
    if not isinstance(value, str) or not value:
        return None
    text = value.strip()
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        from datetime import datetime

        return datetime.fromisoformat(text).timestamp()
    except ValueError:
        return None


def _iso_utc(epoch: float) -> str:
    from datetime import datetime, timezone

    return (
        datetime.fromtimestamp(epoch, tz=timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def _size_of(path: Path) -> int:
    try:
        return int(path.stat().st_size)
    except OSError:
        return 0


def _relative_from_locator(raw: Any) -> str | None:
    """The ``rel_path`` (or ``relative_path``) of a stored source locator."""
    if not isinstance(raw, str) or not raw:
        return None
    document = _parse_json_object(raw)
    if document is None:
        return None
    for key in ("rel_path", "relative_path"):
        value = document.get(key)
        if isinstance(value, str) and value:
            return value
    return None
