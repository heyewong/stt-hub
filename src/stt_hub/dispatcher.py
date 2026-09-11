"""Single active dispatcher (WP5, PRD sections 3, 7 and 8).

One thread, one loop, one job at a time. The loop does exactly two things per
pass: deliver due outbox commands to Nyralei, and reconcile jobs whose upstream
outcome is not yet known. It never models a Worker, never registers, claims,
leases, heartbeats or fences: Nyralei + Kafka owns all of that (AGENTS.md
architecture boundary).

Invariants this module is responsible for, and how each one is held:

**Single active dispatcher.** :meth:`Dispatcher.start` takes a *non-blocking*
``threading.Lock``. A second :class:`Dispatcher` in the same process therefore
fails immediately instead of running a competing loop that could submit the same
job twice. Cross-process safety is not claimed and not needed: M1 is one process
with one dispatcher (PRD section 1.1) and ``Settings`` refuses multiple uvicorn
workers or replicas at start-up, so the process boundary is already policed a
level up.

**No I/O under the store lock.** Every store interaction goes through
``OutboxConsumer``/``Database`` (short transactions) and every network call goes
through the Nyralei client *between* those calls. No statement in this file holds
a lock, a transaction or a store reference across a socket. The blocking-call
proof in the test suite fixes this property rather than merely describing it.

**Never re-submit without proof.** The classification of a failed submit is the
single most consequential decision in the facade, so it is written once, in
:meth:`Dispatcher._classify_submit_failure`, as an exhaustive match on the
client's exception classes. ``NyraleiNotSentError`` is the **only** branch that
returns the job to the ``queued`` submit path; every other branch either fails
the job or parks it in the ``reconciling`` phase for the reconciler. This mirrors
WP4's adjudicated classification exactly (``docs/evidence/m1/wp4.md``).

**State discipline.** The loop writes only ``queued``/``submitting``/
``processing``/``completed``/``failed``/``cancelled`` to ``jobs.status``;
``upstream_phase`` is used purely as internal bookkeeping (``reconciling``) and is
never a public status.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable, Mapping

from stt_hub import contracts as c
from stt_hub.config import Settings
from stt_hub.nyralei_client import (
    NyraleiNotSentError,
    NyraleiProtocolError,
    NyraleiRejectedError,
    NyraleiUnavailableError,
    NyraleiUncertainError,
)
from stt_hub.observability import log_event
from stt_hub.reconciler import RECONCILE_PHASE, Reconciler
from stt_hub.server import db as store
from stt_hub.server.outbox import (
    DONE,
    RETRY,
    OutboxConsumer,
    OutboxItem,
)

__all__ = ["Dispatcher", "DispatchOutcome", "AlreadyRunningError"]

logger = logging.getLogger("stt_hub.dispatcher")

#: Fixed, safe reasons for a failed delivery attempt. They are persisted in
#: ``outbox.last_error`` and are therefore part of what an operator reads: no
#: upstream message, path, URL or body may ever be interpolated into one (A15).
REASON_NOT_SENT = "upstream_not_sent"
REASON_UNCERTAIN = "upstream_uncertain"
REASON_REJECTED = "upstream_rejected"
REASON_UNAVAILABLE = "upstream_unavailable"
REASON_ATTEMPTS_EXHAUSTED = "dispatch_attempts_exhausted"
REASON_SOURCE_UNREADABLE = "source_unreadable"
REASON_UNUSABLE_COMMAND = "unusable_command"

#: Error payloads written to ``jobs.error_json`` on terminal failures. Both codes
#: are from the frozen PRD section 8 vocabulary; ``retryable`` is the field that
#: distinguishes "the upstream said no" from "we never found out".
_ERROR_UPSTREAM_FAILED = {
    "code": "upstream_failed",
    "message": "upstream rejected the request",
    "retryable": False,
}
_ERROR_UPSTREAM_UNAVAILABLE = {
    "code": "upstream_unavailable",
    "message": "upstream could not be reached",
    "retryable": True,
}


class AlreadyRunningError(RuntimeError):
    """A second dispatcher tried to start in this process.

    PRD section 1.1 allows exactly one active dispatcher; two loops sharing one
    store would both claim from the same outbox and both submit, which is the
    duplicate-GPU-inference window the whole recovery design exists to avoid. It
    is raised rather than logged because a second dispatcher is a programming or
    deployment error, not a transient condition.
    """


#: The single-active-dispatcher guard, held for the lifetime of a running loop.
#:
#: A **module-level** lock, not an instance attribute, and that distinction is
#: the entire point: the constraint is "one active dispatcher per process", so
#: the mutex has to be shared by every :class:`Dispatcher` instance in the
#: process. A per-instance lock would let two objects - built by two
#: ``create_app`` calls, or by a test - both believe they are the only one, which
#: is exactly the duplicate-submit scenario the rule exists to prevent.
_ACTIVE_DISPATCHER_LOCK = threading.Lock()


class DispatchOutcome:
    """Result of one dispatch pass, for tests and log lines."""

    __slots__ = ("submitted", "reconciled", "retired", "retried", "failed")

    def __init__(self) -> None:
        self.submitted = 0
        self.reconciled = 0
        self.retired = 0
        self.retried = 0
        self.failed = 0

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return (
            f"DispatchOutcome(submitted={self.submitted}, "
            f"reconciled={self.reconciled}, retired={self.retired}, "
            f"retried={self.retried}, failed={self.failed})"
        )


class Dispatcher:
    """The facade's single outbox consumer and reconciliation driver.

    Blocking by design. :meth:`run` is meant to be called from one dedicated
    thread (or one asyncio thread-pool task) while the HTTP layer keeps serving;
    :meth:`run_once` is the same logic for one bounded pass, which is what the
    tests drive so no test has to sleep on a background thread.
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
        sleeper: Callable[[float], None] | None = None,
        garage_presigner: Callable[..., str] | None = None,
        loop_thread_setup: Callable[[], None] | None = None,
    ) -> None:
        self._database = database
        self._client = client
        self._settings = settings
        self._metrics = metrics
        self._clock = clock or time.time
        self._sleep = sleeper or time.sleep
        self._garage_presigner = garage_presigner
        #: Called once at the top of the background loop thread, before the first
        #: pass. It exists because some permissions are **thread-local** by
        #: design - the test suite's ``loopback`` egress hatch is the motivating
        #: case - and a bare thread does not inherit them. Production passes
        #: ``None``; nothing in this module depends on it being set.
        self._loop_thread_setup = loop_thread_setup
        self._outbox = OutboxConsumer(database)
        self._reconciler = Reconciler(
            database=database,
            client=client,
            settings=settings,
            result_recorder=result_recorder,
            metrics=metrics,
            clock=self._clock,
        )
        #: Non-blocking guard: see :data:`_ACTIVE_DISPATCHER_LOCK`. It is
        #: process-wide and deliberately **not** re-entrant - "the same thread
        #: may run two loops" is one of the bugs it exists to prevent.
        self._active = _ACTIVE_DISPATCHER_LOCK
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._started = False

    # -- introspection ------------------------------------------------------ #

    @property
    def running(self) -> bool:
        """Whether this dispatcher holds the single-active-dispatcher lock."""
        return self._started

    @property
    def stopped(self) -> bool:
        """Whether a stop has been requested."""
        return self._stop.is_set()

    @property
    def reconciler(self) -> Reconciler:
        return self._reconciler

    @property
    def outbox(self) -> OutboxConsumer:
        return self._outbox

    # -- lifecycle ---------------------------------------------------------- #

    def start(self, *, background: bool = True) -> None:
        """Acquire the single-dispatcher lock, run start-up recovery, then loop.

        The lock is taken with ``blocking=False``: a second dispatcher in the
        same process fails immediately with :class:`AlreadyRunningError` rather
        than waiting for the first one to stop. That is the difference between "a
        guard" and "a queue of guards".

        Start-up order matters and is fixed by PRD section 6: **recover the
        outbox first, then loop**. Recovering first means an item abandoned by a
        previous process is claimable by the very first pass; recovering late
        would leave it stuck until the next process restart.
        """
        if not self._active.acquire(blocking=False):
            raise AlreadyRunningError(
                "a dispatcher is already active in this process; M1 allows "
                "exactly one active dispatcher"
            )
        self._started = True
        try:
            self.recover()
            if background:
                self._thread = threading.Thread(
                    target=self._loop, name="stt-hub-dispatcher", daemon=True
                )
                self._thread.start()
        except BaseException:
            self._started = False
            self._active.release()
            raise

    def stop(self, *, timeout: float = 5.0) -> None:
        """Signal the loop to finish and release the dispatcher lock.

        Idempotent, and safe to call on a dispatcher that was never started. The
        current pass is allowed to finish: interrupting mid-submit would abandon
        an HTTP request whose outcome is unknown, which is precisely the state the
        recovery logic then has to clean up.
        """
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        if self._started:
            self._started = False
            try:
                self._active.release()
            except RuntimeError:  # pragma: no cover - defensive
                pass

    def __enter__(self) -> "Dispatcher":
        self.start(background=False)
        return self

    def __exit__(self, *exc_info: object) -> bool:
        self.stop()
        return False

    # -- start-up recovery -------------------------------------------------- #

    def recover(self) -> list[dict[str, Any]]:
        """Re-queue ``processing`` outbox items abandoned by a previous process.

        PRD section 6 requires this at process start, and requires the recovery
        to keep the submit-uncertainty fields intact. Both hold: the WP1 store
        recovery rewrites only ``status``/``next_attempt_at``, so
        ``submit_started_at``, ``upstream_request_id``, ``upstream_phase``,
        ``reconcile_after`` and ``dispatch_attempts`` survive verbatim.

        The re-queued item is then handled by exactly the same rules as any other
        item - including the rule that a job with a recorded ``submit_started_at``
        or an acknowledged upstream request id is never submitted again. Recovery
        therefore restores *delivery*, not blind retry.
        """
        now = float(self._clock())
        stale_after = float(self._settings.outbox_processing_stale_seconds)
        recovered = self._outbox.recover_at_startup(now=now, stale_after=stale_after)
        self._count("dispatcher_recovered", len(recovered))
        if recovered:
            log_event("dispatcher.recovered", count=len(recovered))
        return recovered

    # -- the loop ----------------------------------------------------------- #

    def _loop(self) -> None:
        """Sleep-and-pass loop. Exits on :meth:`stop`."""
        if self._loop_thread_setup is not None:
            self._loop_thread_setup()
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception as exc:  # pragma: no cover - loop must not die
                # A dispatcher that dies on one bad row stops dispatching every
                # other job, so the loop is deliberately crash-proof: the failure
                # is logged (class name only) and the next pass continues.
                log_event("dispatcher.pass_failed", reason=type(exc).__name__)
            self._stop.wait(float(self._settings.dispatch_interval_seconds))

    def run_once(self, *, now: float | None = None) -> DispatchOutcome:
        """One bounded pass: reconcile due jobs, then deliver due commands.

        Reconciliation runs **first** on purpose. A job in the ``reconciling``
        phase is in a strictly more dangerous state than a fresh ``queued`` job -
        its submit outcome is unknown - so resolving it before starting new work
        keeps the number of unresolved submits as small as the traffic allows.
        """
        moment = float(self._clock()) if now is None else float(now)
        outcome = DispatchOutcome()

        for job in self._reconciler.due_jobs(now=moment):
            result = self._reconciler.reconcile_job(str(job.get("id")), now=moment)
            if result.action != "none":
                outcome.reconciled += 1

        for item in self._outbox.claim(now=moment):
            self._dispatch_claimed(item, outcome, now=float(self._clock()))
        return outcome

    # -- one claimed command ------------------------------------------------ #

    def _dispatch_claimed(
        self, item: OutboxItem, outcome: DispatchOutcome, *, now: float
    ) -> None:
        """Handle one claimed outbox item.

        The store calls in this method are all short transactions; the network
        calls (:meth:`_submit`) happen outside every one of them.
        """
        plan = self._outbox.read_retry_plan(item)
        if plan.action == DONE:
            # Already acknowledged, already terminal, or unusable: retire the
            # command. This is the idempotency guarantee for duplicate
            # consumption - a second delivery of the same item does nothing.
            self._outbox.complete(item)
            outcome.retired += 1
            self._count("outbox_retired")
            return

        if plan.action == RETRY and plan.reason == "queued":
            self._submit(item, outcome, now=now)
            return

        # Defensive: a plan this method does not understand must not fall
        # through into a submit.
        self._outbox.complete(item)  # pragma: no cover - plan is exhaustive
        outcome.retired += 1  # pragma: no cover

    # -- submit ------------------------------------------------------------- #

    def _submit(self, item: OutboxItem, outcome: DispatchOutcome, *, now: float) -> None:
        """Submit one ``queued`` job to Nyralei and record the outcome.

        Sequence, fixed by PRD sections 3 and 7:

        1. ``queued -> submitting`` + ``submit_started_at`` + ``dispatch_attempts
           + 1`` in one short transaction (``begin_submit``). After this commit
           the facade has a durable record that it *began* sending, which is what
           makes a later restarted process refuse to re-submit.
        2. resolve the source reference to a local path or a presigned URL - file
           I/O and signing, both outside any transaction;
        3. ``client.submit`` - the only network call;
        4. pin the returned upstream request id (short transaction) and observe
           the job as ``processing``.
        """
        job = self._outbox.begin_submit(item, now=now)
        if job is None:
            # The job moved on (a cancel won the race) or vanished. Nothing was
            # sent, so nothing may be recorded: retire the command.
            self._outbox.complete(item)
            outcome.retired += 1
            self._count("outbox_raced")
            return

        job_id = item.job_id
        attempts = int(job.get("dispatch_attempts") or 0)
        started = time.perf_counter()

        source = self._resolve_source(item)
        if source is None:
            self._fail_dispatch(item, outcome, _ERROR_UPSTREAM_FAILED,
                                reason=REASON_SOURCE_UNREADABLE, retry=False)
            return
        audio_path, audio_url = source

        try:
            accepted = self._client.submit(
                audio_path=audio_path,
                audio_url=audio_url,
                model=item.payload.get("model") or job.get("model"),
                language=item.payload.get("language") or job.get("language"),
                diarize=bool(item.payload.get("diarize")),
                min_speakers=item.payload.get("min_speakers"),
                max_speakers=item.payload.get("max_speakers"),
                correlation_id=job_id,
            )
        except Exception as exc:
            self._handle_submit_failure(item, outcome, exc, now=float(self._clock()))
            return

        elapsed = time.perf_counter() - started
        self._record_success(item, accepted, elapsed=elapsed, outcome=outcome)

    def _record_success(
        self, item: OutboxItem, accepted: Any, *, elapsed: float, outcome: DispatchOutcome
    ) -> None:
        """Persist the upstream correlation and observe ``processing``.

        Both steps are short transactions. The upstream request id is written
        once and never changed (``record_submit_ack`` refuses a different value),
        and **no second submit is ever sent for this job**: the command is marked
        done here, so the acknowledgement is the end of the submit path for this
        job's lifetime.
        """
        job_id = item.job_id
        try:
            self._outbox.acknowledge(item, accepted)
        except store.UpstreamRequestIdConflictError:
            # The upstream returned an id already pinned to another job. That is
            # a correlation violation, not a transient failure: failing the job
            # is the only honest response, and retrying would be worse.
            self._fail_dispatch(
                item, outcome, _ERROR_UPSTREAM_FAILED,
                reason=REASON_REJECTED, retry=False,
            )
            return

        # Use the upstream's own relative paths for later polls when it supplied
        # them. In-process only (never persisted): see
        # ``OutboxConsumer.record_upstream_paths``.
        self._remember_upstream_paths(accepted)

        self._outbox.complete(item)
        outcome.submitted += 1
        self._count("dispatcher_submitted")

        try:
            observation = getattr(accepted, "status_observation", None)
            progress = None
            if callable(observation):
                progress = getattr(observation(), "progress", None)
            self._database.set_status(
                job_id, "processing", progress=progress, expected_status="submitting"
            )
        except store.InvalidTransitionError:
            # A cancel landed between the ack and this write. The client's
            # decision is final; the correlation stays recorded but the job does
            # not move.
            self._count("dispatcher_ack_late")
        else:
            # Schedule the first reconciliation. A submitted job is *not* done:
            # the result still has to be fetched, and until it is the facade only
            # knows that the upstream accepted the request. Setting the deadline
            # here (rather than waiting for a status poll to fail) is what makes
            # "accepted but never completed" recoverable after a restart.
            self._database.set_reconcile_after(
                job_id,
                float(self._clock()) + float(self._settings.reconcile_interval_seconds),
            )
        log_event(
            "dispatcher.submitted",
            job_id=job_id,
            upstream_request_id=getattr(accepted, "request_id", None),
            duration_ms=round(elapsed * 1000.0, 3),
            dispatch_attempts=(self._database.get_job(job_id) or {}).get("dispatch_attempts"),
        )

    def _remember_upstream_paths(self, accepted: Any) -> None:
        """Hand the upstream's relative status/result paths to the client.

        Best effort and in-process only. The paths are used to poll later in this
        process; after a restart the client rebuilds them from the pinned
        template (the facade persists the request id, never an upstream URL - PRD
        section 4.1). A protocol violation here is not worth failing a submitted
        job over.
        """
        request_id = getattr(accepted, "request_id", None)
        record = getattr(self._client, "record_path", None)
        if not isinstance(request_id, str) or not request_id or not callable(record):
            return
        for value in (getattr(accepted, "status_url", None), getattr(accepted, "result_url", None)):
            if isinstance(value, str) and value:
                try:
                    record(request_id, value)
                except Exception:  # pragma: no cover - client always validates
                    continue

    # -- failure classification (the A09 core) ------------------------------- #

    def _handle_submit_failure(
        self,
        item: OutboxItem,
        outcome: DispatchOutcome,
        exc: BaseException,
        *,
        now: float,
    ) -> None:
        """Route a failed submit to exactly one recovery action.

        Exhaustive by construction; see :meth:`_classify_submit_failure` for the
        table and its reasoning. Every branch is *recorded*, because the
        difference between "we never sent it" and "we may have sent it" is the
        difference between a safe retry and a duplicate GPU job.
        """
        action, error, retry = self._classify_submit_failure(exc)

        if action == "retry":
            self._retry_submit(item, outcome, exc, error, retry, now=now)
            return
        if action == "reconcile":
            self._park_uncertain(item, outcome, exc, now=now)
            return
        self._fail_dispatch(item, outcome, error, reason=retry, retry=False)

    @staticmethod
    def _classify_submit_failure(
        exc: BaseException,
    ) -> tuple[str, dict[str, Any], str]:
        """Map one submit exception to ``(action, error_payload, reason)``.

        The table (WP4 adjudication, ``docs/evidence/m1/wp4.md``):

        ===================================== =========== =======================
        exception                             action      why
        ===================================== =========== =======================
        ``NyraleiNotSentError``               retry       proven unsent; the only
                                                          class that may retry
        ``NyraleiProtocolError``              reconcile   the upstream answered
        ``NyraleiUncertainError``             reconcile   may have been delivered
        ``NyraleiUnavailableError``           reconcile   429/5xx: an answer
                                                          arrived, so *not* unsent
        ``NyraleiRejectedError``              fail        explicit 4xx refusal
        anything else                         reconcile   unknown -> conservative
        ===================================== =========== =======================

        Two orderings matter and are load-bearing:

        * ``NyraleiProtocolError`` is checked **before** ``NyraleiUncertainError``
          even though it is a subclass - not for correctness (both reconcile) but
          so the recorded reason names the real cause. The classification of the
          *action* is identical, which is why the ordering can never route a
          protocol error into a retry.
        * the bare ``except`` fallback is ``reconcile``, never ``retry``. An
          exception this module has never seen must not become a second GPU job;
          the conservative direction is always "do not send it again".
        """
        if isinstance(exc, NyraleiNotSentError):
            return "retry", _ERROR_UPSTREAM_UNAVAILABLE, REASON_NOT_SENT
        if isinstance(exc, NyraleiProtocolError):
            return "reconcile", _ERROR_UPSTREAM_FAILED, REASON_UNCERTAIN
        if isinstance(exc, NyraleiUncertainError):
            return "reconcile", _ERROR_UPSTREAM_FAILED, REASON_UNCERTAIN
        if isinstance(exc, NyraleiUnavailableError):
            # 429/5xx: a response was received, so the request definitely reached
            # the upstream. It may also have been accepted before the failure.
            return "reconcile", _ERROR_UPSTREAM_FAILED, REASON_UNAVAILABLE
        if isinstance(exc, NyraleiRejectedError):
            return "fail", _ERROR_UPSTREAM_FAILED, REASON_REJECTED
        return "reconcile", _ERROR_UPSTREAM_FAILED, REASON_UNCERTAIN

    def _retry_submit(
        self,
        item: OutboxItem,
        outcome: DispatchOutcome,
        exc: BaseException,
        error: Mapping[str, Any],
        reason: str,
        *,
        now: float,
    ) -> None:
        """Return a provably-unsent job to ``queued`` and schedule a retry.

        This is the only path in the facade that re-submits, and it is reachable
        only from ``NyraleiNotSentError``. Two writes, both short: the job goes
        back to ``queued`` (legal: ``submitting -> queued``), and the outbox item
        is rescheduled. Note that ``submit_started_at`` deliberately **stays**:
        the facade did begin an attempt, and keeping the timestamp is what makes
        ``dispatch_attempts`` and the uncertainty window auditable across retries.
        """
        job_id = item.job_id
        job = self._database.get_job(job_id)
        attempts = int((job or {}).get("dispatch_attempts") or 0)
        max_attempts = int(self._settings.dispatch_max_attempts)

        if attempts >= max_attempts:
            # The attempts bound is exhausted. PRD section 3: the job fails
            # **retryable**, because the work itself never ran - the facade could
            # not reach the upstream. The client may create a new job with a new
            # Idempotency-Key; this job is finished and its correlation stays as
            # it was.
            self._count("dispatcher_attempts_exhausted")
            exhausted = dict(error)
            exhausted["retryable"] = True
            exhausted["code"] = "upstream_unavailable"
            self._fail_dispatch(
                item,
                outcome,
                exhausted,
                reason=REASON_ATTEMPTS_EXHAUSTED,
                retry=True,
            )
            return

        try:
            self._database.set_status(job_id, "queued", expected_status="submitting")
        except store.InvalidTransitionError:
            # A cancel won the race: the job is terminal, so the command is
            # retired instead of retried.
            self._outbox.complete(item)
            outcome.retired += 1
            return

        backoff = self._retry_delay(attempts)
        self._outbox.fail(item, REASON_NOT_SENT, retry_at=now + backoff)
        outcome.retried += 1
        self._count("dispatcher_retried")
        log_event(
            "dispatcher.retry",
            job_id=job_id,
            status="queued",
            reason=reason,
            dispatch_attempts=attempts,
        )

    def _retry_delay(self, attempts: int) -> float:
        """Bounded linear backoff between provably-unsent attempts.

        Linear rather than exponential, and capped by the uncertainty TTL: the
        failures in this class (refused connection, DNS failure) are usually
        either instantly fixed or permanently broken, and a long schedule would
        only delay an inevitable ``failed``. The cap keeps the total retry window
        inside the TTL the PRD already treats as the outer bound.
        """
        base = float(self._settings.reconcile_interval_seconds)
        return min(base * max(1, attempts), float(self._settings.uncertainty_ttl_seconds))

    def _park_uncertain(
        self,
        item: OutboxItem,
        outcome: DispatchOutcome,
        exc: BaseException,
        *,
        now: float,
    ) -> None:
        """Park a possibly-delivered submit in the ``reconciling`` phase.

        The job stays in ``submitting`` - it is **not** returned to ``queued`` and
        the command is **not** retried. The internal phase is set to
        ``reconciling`` and ``reconcile_after`` to now + the configured reconcile
        interval, after which the reconciler runs the frozen
        ``result -> status -> submit`` order. The submit path is not re-entered
        until the uncertainty TTL expires and the job is failed ``retryable``.

        The outbox item is marked **done**, which is what makes the "never
        re-submit" rule survive a crash: a re-delivered item is refused by
        ``read_retry_plan`` (the job is ``submitting``), not by this method having
        run.
        """
        deadline = now + float(self._settings.reconcile_interval_seconds)
        self._database.set_upstream_phase(item.job_id, RECONCILE_PHASE)
        self._database.set_reconcile_after(item.job_id, deadline)
        self._outbox.complete(item)

        outcome.retried += 0
        self._count("dispatcher_uncertain")
        log_event(
            "dispatcher.uncertain",
            job_id=item.job_id,
            status="submitting",
            reason=getattr(exc, "reason", "uncertain"),
        )

    # -- terminal failure --------------------------------------------------- #

    def _fail_dispatch(
        self,
        item: OutboxItem,
        outcome: DispatchOutcome,
        error: Mapping[str, Any],
        *,
        reason: str,
        retry: bool,
    ) -> None:
        """Fail the job and abandon the command.

        ``retry`` here means "the *client* may retry with a new Idempotency-Key",
        which is exactly what the ``retryable`` field of the error payload
        reports; it never means the facade will send this request again. M1 has no
        in-place retry endpoint (PRD section 4.2), and re-running a failed job is
        always a new job with a new key, so the second inference stays visible.
        """
        payload = dict(error)
        payload["retryable"] = bool(retry)
        try:
            self._database.set_status(
                item.job_id, "failed", error_json=_dump(payload)
            )
        except store.InvalidTransitionError:
            # Already terminal (cancelled, or completed by a concurrent
            # reconcile): the terminal state wins and the command is retired.
            self._outbox.complete(item)
            outcome.retired += 1
            return
        self._outbox.fail(item, reason, retry_at=None)
        outcome.failed += 1
        self._count("dispatcher_failed")
        log_event(
            "dispatcher.failed",
            job_id=item.job_id,
            status="failed",
            reason=reason,
            error_code=payload.get("code"),
        )

    # -- source resolution -------------------------------------------------- #

    def _resolve_source(self, item: OutboxItem) -> tuple[str | None, str | None] | None:
        """Turn the command's source reference into what the client needs.

        The command carries a *reference*, never a path or a URL (see
        ``server/intake.py::_dispatch_payload``):

        * ``rel_path`` present -> the facade holds the bytes; the relative path is
          resolved inside the storage root and must stay inside it. This is file
          I/O and happens outside every store transaction.
        * no ``rel_path`` (a Garage object in ``passthrough`` mode) -> the facade
          presigns a short-lived URL at submit time. The URL is a secret and is
          never logged, never stored and never put in a job document.

        ``None`` means "this command cannot be turned into a source", which fails
        the job rather than retrying a command that will never become valid.
        """
        source = item.payload.get("source")
        if not isinstance(source, Mapping):
            return None
        rel_path = source.get("rel_path")
        if isinstance(rel_path, str) and rel_path:
            resolved = self._resolve_input_path(rel_path)
            if resolved is None:
                return None
            return str(resolved), None
        if source.get("type") == "garage":
            url = self._presign_garage(item)
            if url is None:
                return None
            return None, url
        return None

    def _resolve_input_path(self, rel_path: str) -> Path | None:
        """Resolve a stored relative input path inside the storage root.

        Mirrors the artifact locator rules the HTTP layer uses: the path must be
        relative, traversal-free and must still resolve inside the storage root
        (which also catches a symlink pointing out of it). This is a security
        boundary, not a convenience: the path came from a database row that a
        future bug could populate with something else.
        """
        root = Path(self._settings.storage_root).resolve()
        if rel_path.startswith("/") or "\\" in rel_path or "\x00" in rel_path:
            return None
        parts = tuple(part for part in rel_path.split("/") if part not in ("", "."))
        if not parts or any(part == ".." for part in parts):
            return None
        candidate = root.joinpath(*parts)
        try:
            resolved = candidate.resolve()
        except OSError:  # pragma: no cover - defensive
            return None
        if resolved != root and root not in resolved.parents:
            return None
        if not resolved.is_file():
            return None
        return resolved

    def _presign_garage(self, item: OutboxItem) -> str | None:
        """Presign a Garage object for passthrough submission (WP3 channel).

        Deliberately narrow, and deliberately the *same* implementation the HTTP
        layer uses (``source_adapters.make_presigner``): a second signing path
        would be a second place for credential handling to go wrong. An injected
        ``garage_presigner`` wins, which is the seam that lets the dispatcher's
        Garage path be tested with no credential and no signing implementation -
        exactly like ``server/intake.py`` does.

        Any failure is reported as "no source" (the job then fails with
        ``upstream_failed``). Nothing about the URL or the credential reaches a
        log line, an exception message or the database.
        """
        source = item.payload.get("source")
        if not isinstance(source, Mapping):  # pragma: no cover - checked by caller
            return None
        bucket = source.get("bucket")
        key = source.get("key")
        if not isinstance(bucket, str) or not isinstance(key, str) or not bucket or not key:
            return None

        presigner = self._garage_presigner
        if presigner is None:
            settings = self._settings
            if not settings.garage_configured:
                return None
            from stt_hub import source_adapters

            try:
                presigner = source_adapters.make_presigner(
                    endpoint=settings.garage_endpoint or "",
                    region=settings.garage_region,
                    access_key=settings.garage_access_key or "",
                    secret_key=settings.garage_secret_key or "",
                    session_token=settings.garage_session_token,
                    path_style=settings.garage_path_style,
                )
            except Exception:  # pragma: no cover - misconfigured credential
                return None

        try:
            return presigner(
                bucket,
                key,
                int(self._settings.garage_presign_ttl_seconds),
                source.get("version_id"),
            )
        except Exception:
            return None

    # -- metrics ------------------------------------------------------------ #

    def _count(self, name: str, amount: int = 1) -> None:
        """Best-effort counter bump; a metrics fault must never stop dispatch."""
        bump = getattr(self._metrics, "bump", None)
        if bump is None:
            return
        try:
            bump(name, amount)
        except Exception:  # pragma: no cover - defensive
            return


def _dump(payload: Mapping[str, Any]) -> str:
    """Deterministic JSON for the ``error_json`` column."""
    return json.dumps(dict(payload), sort_keys=True, separators=(",", ":"))
