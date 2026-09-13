"""Reconciliation for in-flight upstream requests (WP5, PRD sections 3 and 7).

The reconciler answers exactly one question, repeatedly: *given that this facade
may already have sent an HTTP request for this job, what is the most honest
thing I can say about it now?* The order in which it asks is frozen by the PRD:

    result -> status -> submit

and the third step is reachable **only** when non-transmission is provable. The
facade never, on any path, re-sends a submit because the upstream looks silent:
"result and status both 404" is exactly what a *delivered* request looks like
when the pinned upstream's in-memory request table has been restarted, and PRD
section 3 is explicit that this is "未知，不是确认不存在".

Design decisions, each with its reason:

* **The class holds the store, the client and a metrics sink, and nothing
  else.** Every public method performs short store transactions and network
  calls in strict alternation; no store lock is ever held across a network call,
  and no network call happens inside a store transaction. The rule is easier to
  keep than to review because the two never appear in the same statement.
* **Result before status, always.** A ``completed`` status with a readable result
  is the good path; a ``completed`` status whose result still 404s is *not* a
  failure (PRD section 7), it is a reason to keep asking - the upstream may
  simply not have published the document yet.
* **Structure is not proof of delivery.** A 404 on result and status changes
  nothing about *whether* the request was sent; only the recorded evidence on the
  job row does. ``submit_started_at`` non-empty means "the facade began sending",
  and from then on the job can only ever be failed (retryable), never
  re-submitted.
* **TTL is measured from ``submit_started_at``**, not from process start: the
  uncertainty window belongs to the HTTP attempt, so a facade restart in the
  middle of the window does not extend or reset it.
* **No result normalization here.** The raw upstream document is handed to an
  injected *result recorder*; turning it into the canonical schema, writing the
  artifact and recording the locator/hash is WP6's job. This module only decides
  *when* a result exists and that the recorder succeeded.

No worker protocol is involved anywhere: the reconciler talks to the Nyralei API
only, never to Kafka, a lease, a claim or a Worker (AGENTS.md).
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Mapping, Protocol

from stt_hub import contracts as c
from stt_hub.config import Settings
from stt_hub.nyralei_client import (
    NyraleiUnavailableError,
    NyraleiUncertainError,
)
from stt_hub.nyralei_models import StatusObservation, UpstreamPhase
from stt_hub.observability import log_event
from stt_hub.server import db as store

__all__ = [
    "Reconciler",
    "ReconcileAction",
    "ReconcileOutcome",
    "ResultRecorder",
    "RECONCILE_PHASE",
]

#: Internal phase recorded while a job's upstream state is unknown. Not a public
#: facade status: PRD section 3 keeps the public set at six values and this is
#: explicitly listed as an internal field.
RECONCILE_PHASE = "reconciling"

#: Actions a reconcile decision can produce. Fixed tokens, used as metric labels
#: and log values, and deliberately not job ids or upstream strings.
ACTION_NONE = "none"
ACTION_UNCHANGED = "unchanged"
ACTION_PROCESSING = "processing"
ACTION_COMPLETED = "completed"
ACTION_FAILED = "failed"
ACTION_PENDING = "pending"

#: Reasons attached to outcomes. Fixed vocabulary (A15: never a URL, a body or a
#: path).
REASON_RESULT_READY = "result_ready"
REASON_RESULT_ERROR = "result_store_failed"
REASON_RESULT_INVALID = "result_invalid"
REASON_RESULT_NOT_FOUND = "result_not_found"
REASON_STATUS_NOT_FOUND = "status_not_found"
REASON_STATUS_ERROR = "status_error"
REASON_AWAITING_RESULT = "awaiting_result"
REASON_UPSTREAM_RUNNING = "upstream_running"
REASON_UPSTREAM_FAILED = "upstream_failed"
REASON_UPSTREAM_UNKNOWN = "upstream_unknown"
REASON_UNSENT = "provably_unsent"
REASON_UNCERTAIN = "uncertain_ttl_expired"
REASON_TERMINAL = "job_terminal"
REASON_CLIENT_LOST = "job_missing"
REASON_NO_CORRELATION = "no_upstream_correlation"

#: Error payloads written for terminal reconciliation outcomes. Both are
#: ``upstream_failed`` (PRD section 8 vocabulary); ``retryable`` is what tells an
#: operator - and a client deciding whether to create a new job - whether the
#: uncertainty window simply expired (a second inference may have run) or whether
#: the upstream made a durable negative decision.
_ERROR_UPSTREAM_FAILED = {"code": "upstream_failed", "message": "upstream reported a failure", "retryable": False}
_ERROR_UNCERTAIN = {
    "code": "upstream_failed",
    "message": "upstream outcome could not be determined",
    "retryable": True,
}

logger = logging.getLogger("stt_hub.dispatcher")


class ResultRecorder(Protocol):
    """The result seam (WP6).

    ``record(job_id, document) -> bool`` must durably persist the canonical
    result and return whether it succeeded. Returning ``False`` (or raising) means
    the job is **not** completed: a job that says ``completed`` with no readable
    artifact is worse than a job that keeps reconciling, so the reconciler
    treats a failed store as "try again later".
    """

    def __call__(self, job_id: str, document: Mapping[str, Any]) -> bool: ...


def _no_recorder(job_id: str, document: Mapping[str, Any]) -> bool:
    """Default recorder: refuses, honestly.

    WP5 ships before WP6, so the default must not silently mark jobs completed
    with a result nobody stored. It is a legitimate deployment state for a
    *test* of the dispatcher's status paths, and it is exactly why the seam
    exists rather than the reconciler writing artifacts itself.
    """
    return False


@dataclass(frozen=True)
class ReconcileOutcome:
    """What one reconcile pass decided. Immutable, and cheap to assert on."""

    action: str
    reason: str
    job_id: str | None = None
    next_reconcile_at: float | None = None
    status: str | None = None


class Reconciler:
    """Drive ``submitting``/``processing`` jobs toward a terminal state.

    Constructed once per dispatch loop with the process's settings, the shared
    store, the shared Nyralei client and the result recorder. It is stateless
    across calls: everything it needs to decide is in the job row, which is what
    makes "restart the facade and continue" work without any in-memory handover.
    """

    def __init__(
        self,
        *,
        database: store.Database,
        client: Any,
        settings: Settings,
        result_recorder: Callable[[str, Mapping[str, Any]], bool] | None = None,
        metrics: Any = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._database = database
        self._client = client
        self._settings = settings
        self._record_result = result_recorder or _no_recorder
        self._metrics = metrics
        self._clock = clock

    # -- time --------------------------------------------------------------- #

    def _now(self) -> float:
        if self._clock is not None:
            return float(self._clock())
        return time.time()

    # -- candidate selection ------------------------------------------------ #

    def due_jobs(self, *, now: float, limit: int = 20) -> list[dict[str, Any]]:
        """Jobs whose ``reconcile_after`` deadline has passed.

        In-flight jobs (``submitting``/``processing``) are read through the
        public store API, then filtered in Python: M1 has one dispatcher and a
        handful of in-flight jobs, and keeping the selection out of SQL means the
        *rules* live in one place (this module) instead of being split between a
        query and a loop.
        """
        rows = self._database.list_dispatchable_jobs(("submitting", "processing"))
        due: list[dict[str, Any]] = []
        for row in rows:
            deadline = row.get("reconcile_after")
            if deadline is None:
                continue
            try:
                moment = float(deadline)
            except (TypeError, ValueError):  # pragma: no cover - store keeps this numeric
                continue
            if moment <= now:
                due.append(row)
            if len(due) >= limit:
                break
        return due

    # -- the pass ----------------------------------------------------------- #

    def reconcile_job(self, job_id: str, *, now: float | None = None) -> ReconcileOutcome:
        """Run one full ``result -> status -> submit`` pass for ``job_id``.

        Reads the job first (short transaction), then does all I/O outside the
        store, then writes the outcome (short transactions). The job may have
        changed while the network calls were in flight - a concurrent cancel is
        the normal case - so every write below is guarded by the state it saw and
        a lost race is reported rather than forced.
        """
        moment = self._now() if now is None else float(now)
        job = self._database.get_job(job_id)
        if job is None:
            return ReconcileOutcome(ACTION_NONE, REASON_CLIENT_LOST, job_id)

        status = job.get("status")
        if status == "cancelled":
            # WP7's late-result rule, enforced at the *entry* to the pass rather
            # than only at the write. A cancelled job is terminal: the client's
            # decision is final, so there is nothing to observe and nothing that
            # may be recorded. Returning here (instead of letting the pass run and
            # fail later at ``set_status``) is what guarantees the recorder is
            # **never called** for a cancelled job - no artifact is written, no
            # locator is produced, no canonical hash is computed - and it also
            # means the facade stops polling the upstream for a job whose result
            # it has decided to discard.
            #
            # This matters most for the race PRD section 3 names: a cancel that
            # lands while a result fetch is already in flight. ``_store_result``
            # also refuses in that case (its status writes are guarded by the row
            # it read), so the rule holds on both paths - this entry guard and the
            # write guard - and neither depends on the other being reached.
            self._count("cancel_late_result_discarded")
            return ReconcileOutcome(
                ACTION_NONE, REASON_TERMINAL, job_id, status=status
            )

        if status not in ("submitting", "processing"):
            # Terminal (or queued) jobs are not reconcilable. `completed` is
            # included here on purpose: a job whose result is already stored must
            # never be re-queried or re-completed.
            return ReconcileOutcome(ACTION_NONE, REASON_TERMINAL, job_id, status=status)

        request_id = job.get("upstream_request_id")
        submit_started = job.get("submit_started_at")

        if not isinstance(request_id, str) or not request_id:
            # No accepted request id was ever recorded. Two very different cases
            # hide behind the same empty column, and they are told apart by the
            # only durable evidence there is - whether an HTTP request was ever
            # begun:
            #
            # * `submit_started_at` empty -> nothing was sent, so this job may
            #   safely return to the dispatch path (PRD section 7's one licence
            #   to re-submit);
            # * `submit_started_at` set -> the facade began sending and never
            #   learned the outcome. There is no id to poll, so no observation is
            #   possible at all: the job waits out the uncertainty TTL and then
            #   fails `retryable`. It must **not** be failed on the first pass,
            #   and it must never be re-submitted.
            if not submit_started:
                return self._requeue_for_submit(job, moment)
            return self._reconcile_unknown(job, moment, reason=REASON_NO_CORRELATION)

        # 1. result --------------------------------------------------------- #
        outcome = self._reconcile_result(job, request_id, moment)
        if outcome is not None:
            return outcome

        # 2. status --------------------------------------------------------- #
        return self._reconcile_status(job, request_id, moment)

    # -- step 1: result ----------------------------------------------------- #

    def _reconcile_result(
        self, job: Mapping[str, Any], request_id: str, now: float
    ) -> ReconcileOutcome | None:
        """Try the result route. Returns an outcome when a decision was reached.

        ``None`` means "no result available - go on to status", which is the only
        thing a 404 means here. A *transport* failure is not a decision either:
        the upstream may be briefly unavailable and the correct response is to
        keep the job in flight.
        """
        try:
            document = self._client.get_result(request_id)
        except NyraleiUncertainError:
            # Includes NyraleiProtocolError - a result document that violates the
            # pinned shape. It is *not* evidence the work failed, and it must not
            # be stored: recording a structurally invalid result as `completed`
            # would publish an empty or wrong transcript (A11/A12).
            self._count("reconcile_result_error")
            return self._schedule(job, now, reason=REASON_RESULT_INVALID)
        except NyraleiUnavailableError:
            self._count("reconcile_result_unavailable")
            return self._schedule(job, now, reason=REASON_STATUS_ERROR)
        except Exception:  # pragma: no cover - client contract forbids this
            self._count("reconcile_result_error")
            return self._schedule(job, now, reason=REASON_RESULT_ERROR)

        if document is None:
            self._count("reconcile_result_missing")
            return None

        return self._store_result(job, document, now)

    def _store_result(
        self, job: Mapping[str, Any], document: Mapping[str, Any], now: float
    ) -> ReconcileOutcome:
        """Hand a valid document to the recorder and complete the job if it stuck.

        All I/O (the recorder writes artifacts) happens with no store transaction
        open; only its boolean verdict is then applied to the store.
        """
        job_id = str(job.get("id"))

        # WP7 race guard: the document was fetched while a cancel could have
        # landed, so the row is re-read *before* the recorder is invoked. This is
        # the "cancel during the result fetch" case exactly - the pass started
        # with the job ``processing``, the client cancelled while the upstream
        # call was in flight, and by the time a valid document is in hand the job
        # is terminal. The result must be discarded silently and completely: no
        # recorder call, therefore no artifact on disk, no canonical hash and no
        # locator.
        #
        # ``record_result`` refuses a terminal non-completed row as well, so this
        # is the second of two independent defences rather than the only one. It
        # is the *cheaper* one - a store read instead of a full normalization and
        # artifact write - and it is the one that keeps the discard from leaving
        # orphaned files behind.
        try:
            current_row = self._database.get_job(job_id)
        except Exception:  # pragma: no cover - a store failure is not a verdict
            current_row = None
        if current_row is not None and current_row.get("status") == "cancelled":
            self._count("cancel_late_result_discarded")
            return ReconcileOutcome(
                ACTION_UNCHANGED, REASON_TERMINAL, job_id, status="cancelled"
            )

        try:
            stored = bool(self._record_result(job_id, document))
        except Exception as exc:  # pragma: no cover - recorder contract
            log_event(
                "reconcile.result_failed",
                job_id=job_id,
                reason=type(exc).__name__,
            )
            self._count("reconcile_result_error")
            return self._schedule(job, now, reason=REASON_RESULT_ERROR)

        if not stored:
            # WP6 is not wired (or the write failed): keep the job where it is.
            self._count("reconcile_result_not_stored")
            return self._schedule(job, now, reason=REASON_RESULT_ERROR)

        # The result is durable. If the job is still `submitting` it must pass
        # through `processing` first: the contract's legal transitions are
        # `submitting -> processing -> completed`, with no direct edge from
        # `submitting` to `completed`, and a restart can easily leave a job in
        # `submitting` while its upstream result is already available. Skipping
        # the intermediate state would be rejected by the store's guard and the
        # job would never complete.
        current = job.get("status")
        if current == "submitting":
            try:
                self._database.set_status(
                    job_id, "processing", expected_status="submitting"
                )
            except store.InvalidTransitionError:
                # A cancel (or a completing peer) moved the job while the result
                # was being stored. The client's decision wins.
                self._count("reconcile_completed_late")
                return ReconcileOutcome(ACTION_UNCHANGED, REASON_TERMINAL, job_id)

        # The recorder has durably written the result; the job now claims
        # `completed`. `set_status` refuses the transition if the row moved (a
        # cancel during the write), and a client's cancel always wins: a late
        # result must never overwrite `cancelled` (PRD section 3, WP7).
        try:
            updated = self._database.set_status(job_id, "completed")
        except store.InvalidTransitionError:
            self._count("reconcile_completed_late")
            return ReconcileOutcome(ACTION_UNCHANGED, REASON_TERMINAL, job_id)
        # NOTE (J2-R2-O1): the generic completed write also refuses a Job that has
        # an `execution_commands` row but no committed artifact, raising
        # `CompletedWithoutArtifactError` - a `store.StoreError`, deliberately
        # *not* an `InvalidTransitionError`, so it is not caught above and would
        # propagate as a store failure (503) instead of being misread as "the row
        # moved". That guard must not be weakened.
        #
        # It is unreachable from here without a J5-style wiring, and J4 does not
        # provide one: this method is only reached with a non-empty
        # `upstream_request_id`, and a new-plane Job never has one (schema-design
        # section 6 - the legacy correlation column stays NULL), so a Job with an
        # execution command never reaches the result route in the first place.
        # `test_a_new_plane_job_can_never_reach_the_legacy_completion_path` pins
        # both halves: the selection/correlation path and the guard itself. If a
        # future package ever lets a new-plane Job into this method, the right
        # change is an explicit handler here, not a weaker guard in the store.
        self._count("reconcile_completed")
        return ReconcileOutcome(
            ACTION_COMPLETED, REASON_RESULT_READY, job_id, status=updated.get("status")
        )

    # -- step 2: status ----------------------------------------------------- #

    def _reconcile_status(
        self, job: Mapping[str, Any], request_id: str, now: float
    ) -> ReconcileOutcome:
        """The fallback observation: what does the upstream say about the request?

        Every branch keeps the two failure classes distinct, which is the whole
        point of A09:

        * a *transport* or *availability* failure is "no information", so the job
          stays in flight and is retried - never failed, never re-submitted;
        * an explicit terminal upstream answer is the only thing that fails a
          job, and even then the retryability flag reflects the real uncertainty.
        """
        try:
            observation = self._client.get_status(request_id)
        except NyraleiUncertainError:
            self._count("reconcile_status_error")
            return self._schedule(job, now, reason=REASON_STATUS_ERROR)
        except NyraleiUnavailableError:
            self._count("reconcile_status_error")
            return self._schedule(job, now, reason=REASON_STATUS_ERROR)
        except Exception:  # pragma: no cover - client contract forbids this
            self._count("reconcile_status_error")
            return self._schedule(job, now, reason=REASON_STATUS_ERROR)

        if observation is None:
            # 2a/3. Both routes are silent. This is *not* proof of non-existence
            # (PRD section 3): if an HTTP request may have gone out, the only
            # honest answer is "unknown" until the uncertainty TTL expires, and
            # under no circumstance a second submit.
            self._count("reconcile_both_missing")
            if not job.get("submit_started_at"):
                # No request was ever begun, so this job can safely go back to
                # the submit path.
                return self._requeue_for_submit(job, now)
            return self._reconcile_unknown(job, now, reason=REASON_STATUS_NOT_FOUND)

        phase = getattr(observation, "phase", None)
        if phase is UpstreamPhase.COMPLETED:
            # The upstream says it finished, but its result route has nothing
            # (step 1 already returned None). Keep asking: the document may be
            # published a moment later - PRD section 7 lists this case
            # explicitly, and it must not fail the job. Only the uncertainty TTL
            # ends this.
            self._count("reconcile_result_pending")
            return self._reconcile_unknown(job, now, reason=REASON_AWAITING_RESULT)

        if phase is UpstreamPhase.FAILED:
            # An explicit, durable upstream decision. Nothing more will arrive.
            self._count("reconcile_upstream_failed")
            return self._fail(job, _ERROR_UPSTREAM_FAILED, reason=REASON_UPSTREAM_FAILED)

        if phase is UpstreamPhase.PROCESSING:
            # Still running (pinned `queued` and `in_progress` both land here).
            return self._move_to_processing(job, observation, now)

        # UNKNOWN: an upstream state word this pin does not define. Keep
        # reconciling - guessing `failed` here would discard a job that is very
        # possibly still running.
        self._count("reconcile_upstream_unknown")
        return self._reconcile_unknown(job, now, reason=REASON_UPSTREAM_UNKNOWN)

    def _move_to_processing(
        self, job: Mapping[str, Any], observation: StatusObservation, now: float
    ) -> ReconcileOutcome:
        """Keep/move the job to ``processing`` and schedule the next look.

        ``submitting -> processing`` and ``processing -> processing`` are both
        legal (PRD section 3). The progress value is whatever the upstream
        reported; a missing progress stays missing rather than being rendered as
        a fabricated ``0.0``.
        """
        job_id = str(job.get("id"))
        progress = getattr(observation, "progress", None)
        try:
            updated = self._database.set_status(
                job_id, "processing", progress=progress
            )
        except store.InvalidTransitionError:
            # A cancel (or anything else) moved the job while the poll was in
            # flight. The client's decision wins.
            self._count("reconcile_late")
            return ReconcileOutcome(ACTION_UNCHANGED, REASON_TERMINAL, job_id)
        except store.JobNotFoundError:  # pragma: no cover - row cannot vanish in M1
            return ReconcileOutcome(ACTION_NONE, REASON_CLIENT_LOST, job_id)

        self._database.touch_last_observed(job_id, now)
        self._clear_phase(job_id)
        deadline = self._next_deadline(now)
        self._database.set_reconcile_after(job_id, deadline)
        self._count("reconcile_processing")
        return ReconcileOutcome(
            ACTION_PROCESSING, REASON_UPSTREAM_RUNNING, job_id, deadline, "processing"
        )

    # -- the uncertainty window --------------------------------------------- #

    def _reconcile_unknown(
        self, job: Mapping[str, Any], now: float, *, reason: str
    ) -> ReconcileOutcome:
        """The job's upstream state is unknown: wait, then fail retryable.

        While the uncertainty TTL has not elapsed, the job stays exactly where it
        is (``submitting``, or ``processing`` if a status poll once showed it
        running) with the internal ``reconciling`` phase and a fresh
        ``reconcile_after``. The TTL is measured from ``submit_started_at``, so it
        describes the HTTP attempt rather than the process lifetime.
        """
        job_id = str(job.get("id"))
        started = _to_epoch(job.get("submit_started_at"))
        ttl = float(self._settings.uncertainty_ttl_seconds)
        if started is not None and (now - started) >= ttl:
            self._count("reconcile_ttl_expired")
            return self._fail_uncertain(job, now, reason=REASON_UNCERTAIN)

        self._database.set_upstream_phase(job_id, RECONCILE_PHASE)
        deadline = self._next_deadline(now)
        self._database.set_reconcile_after(job_id, deadline)
        self._database.touch_last_observed(job_id, now)
        self._count("reconcile_unextinguished")
        log_event(
            "reconcile.unknown",
            job_id=job_id,
            status=job.get("status"),
            reason=reason,
            dispatch_attempts=job.get("dispatch_attempts"),
        )
        return ReconcileOutcome(
            ACTION_UNCHANGED, reason, job_id, deadline, job.get("status")
        )

    def _fail_uncertain(
        self, job: Mapping[str, Any], now: float, *, reason: str
    ) -> ReconcileOutcome:
        """Terminal ``failed`` with ``retryable=true`` for an unresolved submit."""
        self._count("reconcile_uncertain_failed")
        outcome = self._fail(job, _ERROR_UNCERTAIN, reason=reason)
        log_event(
            "reconcile.uncertain_failed",
            job_id=outcome.job_id,
            reason=reason,
            dispatch_attempts=job.get("dispatch_attempts"),
        )
        return outcome

    # -- submit-path re-entry ------------------------------------------------ #

    def _requeue_for_submit(
        self, job: Mapping[str, Any], now: float
    ) -> ReconcileOutcome:
        """Return a job with *no* submit evidence to the dispatch path.

        Reachable only when ``submit_started_at`` is empty, i.e. when the facade
        can prove no HTTP request was ever begun for this job. That is the same
        condition PRD section 7 attaches to ``NyraleiNotSentError``, and it is
        the only route back to ``submit`` anywhere in this package.
        """
        job_id = str(job.get("id"))
        status = job.get("status")
        if status == "submitting":
            try:
                self._database.set_status(
                    job_id, "queued", expected_status="submitting"
                )
            except store.InvalidTransitionError:
                return ReconcileOutcome(ACTION_UNCHANGED, REASON_TERMINAL, job_id)
        self._clear_phase(job_id)
        self._database.set_reconcile_after(job_id, None)
        self._reschedule_outbox(job_id)
        self._count("reconcile_requeued")
        return ReconcileOutcome(ACTION_PENDING, REASON_UNSENT, job_id, None, "queued")

    def _reschedule_outbox(self, job_id: str) -> None:
        """Make the job's existing outbox command claimable again.

        A job that reached this method had its item retired (that is why the
        dispatcher is only reconciling it), so without this the job would sit
        ``queued`` forever with no command. The item is *reused*, not recreated:
        the outbox is not a second source of truth for "what should be
        submitted", and the command payload already describes this job.
        """
        for row in self._database.list_outbox(job_id):
            if row.get("status") == store.OUTBOX_DONE:
                self._database.fail_outbox(str(row.get("id")), "requeued", self._now())
                return

    # -- terminal helpers ---------------------------------------------------- #

    def _fail(
        self, job: Mapping[str, Any], error: Mapping[str, Any], *, reason: str
    ) -> ReconcileOutcome:
        """Move a job to terminal ``failed`` with a fixed, safe error payload."""
        job_id = str(job.get("id"))
        try:
            updated = self._database.set_status(
                job_id, "failed", error_json=_canonical_json(dict(error))
            )
        except store.InvalidTransitionError:
            self._count("reconcile_late")
            return ReconcileOutcome(ACTION_UNCHANGED, REASON_TERMINAL, job_id)
        return ReconcileOutcome(
            ACTION_FAILED, reason, job_id, status=updated.get("status")
        )

    def _schedule(
        self, job: Mapping[str, Any], now: float, *, reason: str
    ) -> ReconcileOutcome:
        """Keep a non-terminal job in flight and set the next deadline."""
        job_id = str(job.get("id"))
        deadline = self._next_deadline(now)
        self._database.set_reconcile_after(job_id, deadline)
        self._database.touch_last_observed(job_id, now)
        self._count("reconcile_rescheduled")
        return ReconcileOutcome(
            ACTION_UNCHANGED, reason, job_id, deadline, job.get("status")
        )

    def _clear_phase(self, job_id: str) -> None:
        """Drop the internal ``reconciling`` phase once a real observation lands."""
        self._database.set_upstream_phase(job_id, None)

    def _next_deadline(self, now: float) -> float:
        """Next ``reconcile_after`` value: one polling interval from ``now``.

        The interval is fixed rather than exponentially growing, and that is a
        deliberate WP5 decision: the uncertainty TTL is the bound that matters
        (PRD section 3), the pinned upstream has no rate limit the facade has
        observed, and a *decreasing* schedule would make the TTL scene harder to
        reason about. A future package can make this a function without changing
        any of the decisions above.
        """
        return now + float(self._settings.reconcile_interval_seconds)

    def _count(self, name: str) -> None:
        """Best-effort metric bump. Never lets a metrics fault stop reconcile."""
        bump = getattr(self._metrics, "bump", None)
        if bump is None:
            return
        try:
            bump(name)
        except Exception:  # pragma: no cover - defensive
            return


def _to_epoch(value: Any) -> float | None:
    """Parse a stored RFC3339 UTC timestamp into epoch seconds.

    Returns ``None`` for a missing or unparseable value; the store writes only
    well-formed timestamps, so a ``None`` here means "no attempt recorded".
    """
    if not isinstance(value, str) or not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text).timestamp()
    except ValueError:  # pragma: no cover - store keeps this well-formed
        return None


def _canonical_json(value: Mapping[str, Any]) -> str:
    """Deterministic JSON for the ``error_json`` column (keys sorted, compact)."""
    import json

    return json.dumps(dict(value), sort_keys=True, separators=(",", ":"))
