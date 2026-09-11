"""Outbox consumption wrapper for the single facade dispatcher (WP5).

Scope (``docs/m1/prd.md`` sections 3, 6 and 7; ``docs/m1/execution-plan.md``
WP5). This module is a **thin, deliberate wrapper** over the WP1 store. It adds
no table, no column, no migration and no second queue: every statement it issues
is one of the ``Database`` methods frozen by WP1
(``claim_due_outbox``/``complete_outbox``/``fail_outbox``/
``recover_processing_outbox``/``get_outbox``/``get_job``/
``set_status``/``record_submit_started``/...) - see
``docs/evidence/m1/wp1.md`` for that API list.

Why a wrapper exists at all, given the store already has the methods:

* **One place that decides what a claimed item means.** A claimed item whose job
  is missing, cancelled, already acknowledged upstream or already terminal must
  be *retired* (marked done) rather than retried. That decision is a rule about
  the facade state machine, not a SQL detail, and it must be identical in the
  fresh-dispatch path and in the restart-recovery path. It lives here once.
* **The lock-held-I/O rule is expressed in the types.** Every method below
  either performs one short store transaction and returns, or performs one short
  store transaction and then explicitly says "now you may do I/O". Nothing in
  this module reads a file, opens a socket, hashes bytes or sleeps. The
  dispatcher calls the network only *between* two calls of this class. That is
  the WP5 invariant "no network or file I/O while holding the store lock or
  inside an open transaction", and keeping the wrapper I/O-free is how it is
  kept true by construction rather than by review.

Terminal semantics (PRD sections 3 and 6): ``done`` means "this command must not
be delivered again"; ``failed`` means "delivery is abandoned". Neither ever
touches ``jobs`` - the job's own state machine is written separately, so an
outbox row can never silently resurrect or terminate a job.

at-least-once (PRD section 7, and explicitly *not* exactly-once): an item is
claimed, the HTTP request is sent, and the process dies before the item is
marked done - the recovered item is delivered a second time. For a job whose
submit was already acknowledged the second delivery is a no-op (see
:meth:`read_retry_plan`), so the duplicate is absorbed. For a job whose submit
was accepted but not acknowledged, the duplicate is *refused* by
:meth:`begin_submit` and routed to reconciliation instead. The remaining window
in which a second GPU inference can start is therefore the one PRD section 3
names: the upstream accepted a request whose acknowledgement never reached the
facade. That window is at-least-once by design and is never closed by
re-submitting, only by reconciling.
"""

from __future__ import annotations

import json
from typing import Any

from stt_hub.server import db as store

__all__ = [
    "OutboxConsumer",
    "OutboxItem",
    "ClaimOutcome",
    "DONE",
    "RETRY",
    "ABANDON",
    "SUBMIT_KIND",
    "RECONCILING",
]

#: The one command kind WP5 consumes. A future kind is *not* guessed at: an
#: unknown kind is retired, because a dispatcher that cannot interpret a command
#: must not retry it forever.
SUBMIT_KIND = "submit"

#: What the caller should do with a claimed item it cannot use as-is.
DONE = "done"  # mark the item done; the job itself is handled separately
RETRY = "retry"  # leave the item for a later attempt
ABANDON = "abandon"  # mark the item terminally failed


class OutboxItem:
    """A claimed outbox row plus the job row it points at.

    A plain object rather than a tuple so a caller cannot silently confuse "the
    item" with "the job": both are needed on every path, and both carry an ``id``
    that means something different.
    """

    __slots__ = ("row", "job", "payload", "payload_ok")

    def __init__(self, row: dict[str, Any], job: dict[str, Any] | None) -> None:
        self.row = row
        self.job = job
        self.payload, self.payload_ok = _parse_payload(row.get("payload_json"))

    @property
    def id(self) -> str:
        return str(self.row.get("id"))

    @property
    def job_id(self) -> str:
        return str(self.row.get("job_id"))

    @property
    def kind(self) -> str:
        return str(self.row.get("kind"))

    @property
    def job_status(self) -> str | None:
        if self.job is None:
            return None
        value = self.job.get("status")
        return value if isinstance(value, str) else None

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return (
            f"OutboxItem(id={self.id!r}, job_id={self.job_id!r}, "
            f"kind={self.kind!r}, job_status={self.job_status!r})"
        )


class ClaimOutcome:
    """The verdict for one claimed item: what to do and why.

    ``action`` is one of :data:`DONE`/:data:`RETRY`/:data:`ABANDON`.
    ``reason`` is a fixed token safe for a log line or a metric label - it never
    contains a job id, a path or an upstream value.
    """

    __slots__ = ("action", "reason")

    def __init__(self, action: str, reason: str) -> None:
        self.action = action
        self.reason = reason

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, ClaimOutcome)
            and other.action == self.action
            and other.reason == self.reason
        )

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return f"ClaimOutcome({self.action!r}, {self.reason!r})"


def _parse_payload(raw: Any) -> tuple[dict[str, Any], bool]:
    """Decode an outbox command. ``(payload, ok)`` - never raises.

    A malformed payload is reported rather than repaired: the command is
    disposable (the job row remains the source of truth for status), and
    guessing at a half-written command is how a facade submits the wrong audio.
    """
    if not isinstance(raw, str) or not raw.strip():
        return {}, False
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return {}, False
    if not isinstance(value, dict):
        return {}, False
    return value, True


class OutboxConsumer:
    """Consume-side facade over the WP1 outbox store.

    Every method is a thin translation of store calls. The class holds no state
    of its own beyond the store reference, so it can be rebuilt freely (which is
    what the restart tests do) without carrying a stale claim set.
    """

    def __init__(self, database: store.Database) -> None:
        self._database = database

    @property
    def database(self) -> store.Database:
        return self._database

    # -- claiming ----------------------------------------------------------- #

    def claim(self, *, now: float, limit: int = 10) -> list[OutboxItem]:
        """Atomically claim up to ``limit`` due pending items.

        One short store write. The claimed rows are immediately ``processing``,
        so nothing else in this process can pick them up - and because M1 is one
        process with one dispatcher (PRD section 1.1), that is the whole
        concurrency story; no lease and no owner is recorded (AGENTS.md
        architecture boundary).
        """
        rows = self._database.claim_due_outbox(now=now, limit=limit)
        items: list[OutboxItem] = []
        for row in rows:
            job_id = row.get("job_id")
            job = self._database.get_job(job_id) if isinstance(job_id, str) else None
            items.append(OutboxItem(row, job))
        return items

    # -- retiring ----------------------------------------------------------- #

    def complete(self, item: OutboxItem) -> dict[str, Any]:
        """Mark the item done: it will not be delivered again."""
        return self._database.complete_outbox(item.id)

    def fail(
        self,
        item: OutboxItem,
        reason: str,
        *,
        retry_at: float | None = None,
    ) -> dict[str, Any]:
        """Record a failed delivery attempt.

        ``retry_at`` keeps the item retryable (``pending`` at that epoch time);
        ``None`` fails it terminally. ``reason`` must be a fixed token from this
        package's vocabulary - the store persists it as ``last_error``, which is
        a column an operator reads, so no upstream message, path or URL may be
        passed here.
        """
        return self._database.fail_outbox(item.id, reason, retry_at)

    # -- recovery ----------------------------------------------------------- #

    def recover_at_startup(self, *, now: float, stale_after: float) -> list[dict[str, Any]]:
        """Re-queue ``processing`` items abandoned by a dead process.

        PRD section 6 requires start-up recovery of stale ``processing`` items
        and requires the submit-uncertainty fields to survive it. Both hold: the
        store's recovery rewrites only the two scheduling columns, so
        ``submit_started_at``, ``upstream_request_id``, ``upstream_phase``,
        ``reconcile_after`` and ``dispatch_attempts`` are preserved verbatim and
        the re-queued item is re-delivered *through the same rules* as any other
        item - which is what makes "recover" and "retry" the same decision.

        This is recovery of an in-process claim, not a worker lease: nothing is
        fenced and nothing is deleted (WP1).
        """
        threshold = float(now) - float(stale_after)
        return self._database.recover_processing_outbox(threshold, now=now)

    # -- decision helpers (pure; no store access) --------------------------- #

    @staticmethod
    def read_retry_plan(item: OutboxItem) -> ClaimOutcome:
        """Decide what a freshly claimed item may do.

        The rules, in order - each one is a case in which delivering the command
        again would be wrong or useless:

        1. the job row is gone -> nothing to submit: retire the command;
        2. the command kind is not :data:`SUBMIT_KIND` -> this dispatcher cannot
           interpret it: retire it rather than retry it forever;
        3. the payload is not a usable JSON object -> the command is unusable:
           retire it (the job keeps its own state and can still be reconciled);
        4. the job is terminal (``completed``/``failed``/``cancelled``) -> PRD
           section 3 makes terminal states irreversible, and a late command must
           not resurrect one;
        5. the job is ``processing`` **and** an upstream request id is recorded
           -> the submit was acknowledged at some point, so re-submitting would
           be a second GPU job: observe only;
        6. the job is ``submitting`` -> a previous attempt may already have
           reached the upstream, so this item is *not* a fresh submit: reconcile;
        7. otherwise (``queued``) -> a fresh submit is allowed.
        """
        if item.job is None:
            return ClaimOutcome(DONE, "job_missing")
        if item.kind != SUBMIT_KIND:
            return ClaimOutcome(DONE, "unsupported_kind")
        if not item.payload_ok:
            return ClaimOutcome(DONE, "unusable_command")
        status = item.job_status
        if status in store.TERMINAL_STATES:
            return ClaimOutcome(DONE, "job_terminal")
        if status == "processing" and item.job.get("upstream_request_id"):
            return ClaimOutcome(DONE, "already_acknowledged")
        if status == "submitting":
            # Never a re-submit: the one signal that licenses a re-submit is
            # `NyraleiNotSentError`, and that decision needs the attempt's own
            # exception - a re-claimed item has none. Route to reconcile.
            return ClaimOutcome(DONE, "uncertain_reconcile")
        if status == "queued":
            return ClaimOutcome(RETRY, "queued")
        # An unknown status value cannot be dispatched and must not be guessed
        # at: the store keeps the domain closed, so this is defensive only.
        return ClaimOutcome(DONE, "unknown_status")  # pragma: no cover

    # -- the one state-changing step before a submit ------------------------- #

    def begin_submit(self, item: OutboxItem, *, now: float) -> dict[str, Any] | None:
        """``queued -> submitting`` in one short transaction, then return the job.

        This is the *only* status write the dispatcher performs before touching
        the network, and it insists on the expected status so a race cannot turn
        a concurrent cancel into a submit:

        * the transition is guarded by ``expected_status="queued"``: if another
          writer moved the job (a cancel, or a second dispatcher - which the
          single-active-dispatcher lock makes impossible), the call raises
          :class:`store.InvalidTransitionError` and the caller does nothing;
        * ``record_submit_started`` pins ``submit_started_at`` (first write wins)
          and increments ``dispatch_attempts`` in the same transaction, so the
          durable record "this facade began sending an HTTP request for this job"
          exists *before* a byte leaves the process.

        ``None`` means "do not submit": either the job moved on, or the row
        vanished. Neither is an error worth failing the item over.
        """
        try:
            self._database.set_status(item.job_id, "submitting", expected_status="queued")
        except (store.InvalidTransitionError, store.JobNotFoundError):
            return None
        except store.StoreError:  # pragma: no cover - defensive
            return None
        return self._database.record_submit_started(item.job_id)

    def mark_reconciling(self, item: OutboxItem, *, reconcile_after: float) -> dict[str, Any]:
        """Persist the internal ``reconciling`` phase and its deadline.

        Two short transactions, deliberately separate calls: ``upstream_phase``
        is internal bookkeeping (never a public state, PRD section 3) and
        ``reconcile_after`` is the deadline the reconciler polls against.
        """
        self._database.set_upstream_phase(item.job_id, RECONCILING)
        return self._database.set_reconcile_after(item.job_id, reconcile_after)

    def acknowledge(self, item: OutboxItem, accepted: Any) -> dict[str, Any]:
        """Pin the upstream request id and record the acknowledgement.

        Called only after a *successful* submit response. The upstream request
        id is immutable once written (``record_submit_ack`` refuses a different
        value and refuses reusing an id across jobs), which is what makes the
        "pin the correlation, never regenerate the job" rule of PRD section 3
        structural rather than advisory.
        """
        request_id = getattr(accepted, "request_id", None)
        if not isinstance(request_id, str) or not request_id:
            raise store.StoreError("upstream acceptance carried no request id")
        return self._database.record_submit_ack(item.job_id, request_id)

    def record_upstream_paths(self, accepted: Any, *, job_id: str) -> None:
        """No-op hook kept explicit so no caller assumes paths are persisted.

        The upstream's ``status_url``/``result_url`` are used in-process by the
        client (``NyraleiClient.record_path``) and are deliberately *not* stored:
        the pinned facade contract keeps only the request id (PRD section 4.1:
        "不暴露 Nyralei URL"), and the client rebuilds the path from the pinned
        template after a restart. Exists as a named seam so the decision is
        visible at the call site instead of being an unexplained absence.
        """
        return None


#: Internal reconciliation phase value. Never a public facade status (PRD
#: section 3 keeps the public set at
#: ``queued/submitting/processing/completed/failed/cancelled``).
RECONCILING = "reconciling"
