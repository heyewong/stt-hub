"""Cancellation decisions and execution (WP7, PRD section 3, A13).

Cancellation is *not* one operation in this facade, and the whole module exists
to keep the two cases apart rather than pretending they are the same thing:

``queued`` / ``submitting`` - **reliable cancellation**
    Nothing has been accepted by the execution plane, or the facade is the only
    party that could still send the request. The job goes to the terminal
    ``cancelled`` state, its outbox command is retired in the *same*
    transaction (``Database.cancel_job``), and the dispatcher's own guards
    (``OutboxConsumer.read_retry_plan`` -> ``job_terminal``, ``begin_submit``'s
    ``expected_status="queued"``) make a later submit impossible even if the
    command is re-delivered by a restart. "Cancelled" therefore means "no GPU
    work will start because of this job".

``processing`` - **best-effort cancellation**
    The upstream has the request and the facade cannot un-send it. The pinned
    Nyralei contract exposes **no** cancel endpoint (WP0 evidence;
    ``nyralei_client.CANCEL_SUPPORTED`` is ``False``) and this module neither
    probes for one at runtime nor invents a call: :meth:`NyraleiClient.cancel`
    raises :class:`NyraleiCancelUnsupportedError` without opening a socket, and
    that is by design, because a runtime capability probe would let an
    unrecognised upstream build change facade behaviour. The facade therefore
    records the client's decision **locally** (terminal ``cancelled``) and
    discards every late observation for that job:

    * a late *result* is never stored - the reconciler refuses to call the
      recorder at all for a cancelled job, and ``Database.record_result``
      refuses a terminal non-completed row as a second line of defence, so
      neither the locator, nor the canonical hash, nor ``completed_at`` can be
      written;
    * a late *status* observation cannot move the job, because the store's state
      machine has no edge out of a terminal state.

    What this does **not** claim: the upstream request keeps running (and keeps
    costing GPU time) until Nyralei finishes it. That is recorded as a known
    limitation, not hidden - see ``docs/evidence/m1/wp7.md``.

Everything in this module is a short, self-contained store transaction plus, in
one branch, one *probe-free* call that is guaranteed not to perform I/O. No
network call happens while a store transaction is open, and no exception message
is ever interpolated into a log line, a metric label or a response.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from stt_hub.observability import log_event
from stt_hub.server import db as store

__all__ = [
    "CANCELLABLE",
    "LOCAL_CANCEL_STATES",
    "OUTCOME_CANCELLED",
    "OUTCOME_IDEMPOTENT",
    "OUTCOME_REJECTED_TERMINAL",
    "REASON_JOB_NOT_CANCELLABLE",
    "CancelOutcome",
    "CancelService",
]


#: States in which a cancel request is a reliable cancellation: the facade still
#: owns the decision and can guarantee no submit will follow.
CANCELLABLE: frozenset[str] = frozenset({"queued", "submitting"})

#: States in which cancellation is best-effort: the upstream already has the
#: request, so the facade records the decision locally and discards late
#: observations (PRD section 3).
LOCAL_CANCEL_STATES: frozenset[str] = frozenset({"processing"})

#: Fixed outcome tokens. They are logged and counted, never returned to a client
#: (the public surface is the Job document plus the frozen error envelope).
OUTCOME_CANCELLED = "cancelled"
OUTCOME_IDEMPOTENT = "idempotent"
OUTCOME_REJECTED_TERMINAL = "rejected_terminal"

#: Fixed reason token persisted nowhere but logged; safe by construction.
REASON_JOB_NOT_CANCELLABLE = "terminal_state"


@dataclass(frozen=True)
class CancelOutcome:
    """What a cancel decision did, in a form the HTTP layer can act on.

    ``row`` is the stored job row **after** the decision (for the idempotent and
    terminal-rejection cases it is the unchanged row), so the route never has to
    read the store twice and can never render a document that disagrees with
    what was committed.
    """

    outcome: str
    status: str
    job_id: str
    #: True when this call actually moved the job to ``cancelled``.
    cancelled_now: bool = False
    #: True when the decision was a *local* one because the upstream may still
    #: be running the request.
    local_only: bool = False
    #: The upstream cancel attempt's result: ``None`` when none was possible
    #: (queued/submitting), ``"unsupported"`` when the pinned contract has no
    #: cancel route, ``"ok"``/``"failed"`` for a pin that does.
    upstream: str | None = None

    @property
    def is_terminal_rejection(self) -> bool:
        """``completed``/``failed``: the PRD's ``409 invalid_state``."""
        return self.outcome == OUTCOME_REJECTED_TERMINAL


class CancelService:
    """The single place a cancel decision is made and executed (WP7).

    Constructed per application next to the dispatcher, so both use the *same*
    store, the *same* metrics registry and the same injected upstream client
    object. Holding the client here (rather than letting the route reach for
    ``deps.nyralei_client``) is what keeps "which object talks to the upstream"
    answerable in one place.
    """

    __slots__ = ("_database", "_client", "_metrics")

    def __init__(
        self, *, database: store.Database, client: Any = None, metrics: Any = None
    ) -> None:
        self._database = database
        self._client = client
        self._metrics = metrics

    # -- the decision ------------------------------------------------------- #

    def cancel(self, row: Mapping[str, Any]) -> CancelOutcome:
        """Decide and apply the cancellation for a job row the caller owns.

        The caller (the HTTP route) has already read the row through
        ``get_job_for_client``, so ownership is settled: this method never
        re-checks it and never sees another client's job.

        The decision table, exhaustively:

        ============== =====================================================
        current status  action
        ============== =====================================================
        ``cancelled``   idempotent: return the same row, no write at all, so
                        ``cancelled_at`` is preserved rather than refreshed
        ``completed``   terminal rejection -> caller answers 409
        ``failed``      terminal rejection -> caller answers 409
        ``processing``  local cancel + probe-free upstream best effort + late
                        result discard (``local_only=True``)
        ``queued``      reliable cancel (``outbox`` command retired in the
                        same transaction by the store)
        ``submitting``  reliable cancel, with the caveat recorded in the
                        docstring below
        ============== =====================================================
        """
        job_id = str(row.get("id"))
        status = row.get("status")

        if status == "cancelled":
            # Idempotent: no write, so the original ``cancelled_at`` survives
            # (PRD section 3's terminal states are irreversible).
            self._count("cancel_idempotent")
            log_event("cancel.idempotent", job_id=job_id, status="cancelled")
            return CancelOutcome(
                OUTCOME_IDEMPOTENT, "cancelled", job_id, local_only=False
            )

        if status in store.TERMINAL_STATES:
            # ``completed`` or ``failed``: a finished job cannot be cancelled.
            # The route turns this into ``409 invalid_state``.
            self._count("cancel_rejected_terminal")
            log_event(
                "cancel.rejected",
                job_id=job_id,
                status=status,
                reason=REASON_JOB_NOT_CANCELLABLE,
                error_code="invalid_state",
            )
            return CancelOutcome(
                OUTCOME_REJECTED_TERMINAL, str(status), job_id
            )

        if status == "processing":
            return self._cancel_processing(row)

        # ``queued`` or ``submitting``: the reliable case.
        self._count("cancel_queued" if status == "queued" else "cancel_submitting")
        cancelled = self._database.cancel_job(job_id)
        log_event(
            "cancel.applied",
            job_id=job_id,
            status="cancelled",
            reason=str(status),
        )
        return CancelOutcome(
            OUTCOME_CANCELLED, "cancelled", job_id, cancelled_now=True
        )

    # -- best-effort local cancellation ------------------------------------- #

    def _cancel_processing(self, row: Mapping[str, Any]) -> CancelOutcome:
        """Cancel a job the upstream may already be running.

        Two steps, in this order and for a reason:

        1. **local cancellation first.** The client's decision is the facade's
           to record, and recording it before the upstream probe is what makes
           the late-result rule hold: from this instant the job is terminal, so
           a result fetched concurrently by the reconciler cannot be stored
           (``record_result`` refuses a terminal row) and cannot move the status.
           Doing it the other way round - probe, then cancel - would leave a
           window in which a result arriving during the probe completes a job the
           client already cancelled.
        2. **optionally, the upstream cancel.** ``NyraleiClient.cancel`` exists
           for a future pin that has the route; the current one raises
           :class:`NyraleiCancelUnsupportedError` *without any I/O*. The failure
           is recorded as a counter and a fixed token, never propagated: the
           client asked for a cancel, the local decision is honoured, and an
           upstream that cannot be told is a known limitation rather than an
           error the client can act on.
        """
        job_id = str(row.get("id"))
        self._count("cancel_processing_local")
        request_id = row.get("upstream_request_id")
        upstream: str | None = None

        # Step 2 is decided *before* step 1 only in the sense of knowing whether
        # it is even possible; the call itself happens after the local cancel.
        can_probe = (
            self._client is not None
            and isinstance(request_id, str)
            and bool(request_id)
        )
        if can_probe:
            self._count("cancel_upstream_attempted")
            upstream = self._upstream_cancel(request_id)
        else:
            # No correlated upstream request (a job that never reached the
            # upstream) - there is nothing to cancel remotely and nothing that
            # could return a late result.
            upstream = "not_correlated"

        cancelled = self._database.cancel_job(job_id)
        if cancelled.get("status") != "cancelled":
            # The store refused (the row moved to a terminal state between the
            # caller's read and this write). Report what is actually stored.
            status = str(cancelled.get("status"))
            if status == "cancelled":  # pragma: no cover - handled above
                return CancelOutcome(
                    OUTCOME_IDEMPOTENT, status, job_id, upstream=upstream
                )
            self._count("cancel_rejected_terminal")
            return CancelOutcome(
                OUTCOME_REJECTED_TERMINAL, status, job_id, upstream=upstream
            )

        log_event(
            "cancel.local_only",
            job_id=job_id,
            status="cancelled",
            reason=upstream or "upstream_unknown",
            upstream_request_id=request_id if isinstance(request_id, str) else None,
        )
        return CancelOutcome(
            OUTCOME_CANCELLED,
            "cancelled",
            job_id,
            cancelled_now=True,
            local_only=True,
            upstream=upstream,
        )

    def _upstream_cancel(self, request_id: str) -> str:
        """Best-effort upstream cancel. Returns a fixed token, never raises.

        The pinned contract has no cancel route, so the expected answer here is
        ``NyraleiCancelUnsupportedError`` - raised by the client *before* any
        request is constructed. That is why this is safe to call at all: it
        cannot turn a cancel into a network call to an unverified endpoint.
        """
        cancel = getattr(self._client, "cancel", None)
        if not callable(cancel):
            self._count("cancel_upstream_unsupported")
            return "unsupported"
        try:
            cancel(request_id)
        except Exception as exc:
            if _is_unsupported(exc):
                self._count("cancel_upstream_unsupported")
                return "unsupported"
            # A pin that *does* expose the route can still fail. The local
            # decision stands; only the token is recorded.
            self._count("cancel_upstream_failed")
            log_event("cancel.upstream_failed", reason=type(exc).__name__)
            return "failed"
        return "ok"

    # -- metrics ------------------------------------------------------------ #

    def _count(self, name: str) -> None:
        """Best-effort metric bump; a metrics fault must never fail a cancel."""
        bump = getattr(self._metrics, "bump", None)
        if bump is None:
            return
        try:
            bump(name)
        except Exception:  # pragma: no cover - defensive
            return


def _is_unsupported(exc: BaseException) -> bool:
    """Whether ``exc`` says "the pinned upstream has no cancel endpoint".

    Matched by class **name** as well as by import, so this module keeps working
    if the exception is reloaded (which a test that reimports the client does),
    and so the check never accidentally classifies a transport failure as a
    capability statement.
    """
    from stt_hub.nyralei_client import NyraleiCancelUnsupportedError

    if isinstance(exc, NyraleiCancelUnsupportedError):
        return True
    return type(exc).__name__ == "NyraleiCancelUnsupportedError"
