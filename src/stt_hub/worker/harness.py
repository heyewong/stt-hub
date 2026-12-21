"""The single-Worker execution loop (J4 / protocol-v1 sections 4-12).

One delivery at a time (``prefetch=1``, execution concurrency 1), and one rule
above every other: **the Worker never declares a Job done**. It asks for
authorization, executes, submits the result and only ACKs after the Server has
durably accepted it. Everything else follows from that:

* ``begin`` first, always - a ``skip`` answer (terminal Job/command) is ACKed
  without downloading or executing anything;
* a short-lived source authorization is fetched when the backend needs it and
  **refreshed** when it has expired (section 7);
* progress, the Worker status heartbeat and the broker ``in-progress`` renewal
  are three independent clocks (sections 3.1/10/12): renewing the broker window
  never hides a hung pipeline, and a stall budget - measured from the last real
  activity - terminates the local pipeline best-effort and reports
  ``pipeline_stalled``;
* the broker action is never invented here: :func:`stt_hub.server.jetstream.
  broker_action_for` is protocol-v1 section 6's action table, including
  terminal-priority and the stale-ACK rule (a stale attempt must not ACK the
  delivery the current attempt still needs);
* a failure is reported with its class (section 9): the Server decides whether it
  is durable canonical state (permanent) or a retry (transient), and the Worker
  obeys the answer - ACK for accepted, NAK+delay for retry, HOLD for stale.

Recovery is a consequence of the same rules, not a separate mechanism: after a
crash (or a lost ACK) the command is redelivered, ``begin`` answers ``skip`` or
``already_accepted``-class facts, and the backend is **not called again**
(protocol-v1 section 8). An old incarnation can never resume an old attempt: its
``incarnation`` is a new value, so begin supersedes (section 4).
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

from stt_hub import contracts as c
from stt_hub.server import jetstream as js
from stt_hub.worker.backends import (
    Backend,
    BackendCancelled,
    BackendError,
    BackendRequest,
)
from stt_hub.worker.client import InternalClient, InternalResponse, InternalTransportError
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.lifecycle import WorkerLifecycle

__all__ = [
    "ACKED",
    "NAKED",
    "HELD",
    "STOPPED",
    "NOOP",
    "PERMANENT_ERROR_CLASSES",
    "TRANSIENT_ERROR_CLASSES",
    "WORKER_PHASES",
    "classify_failure",
    "WorkerOutcome",
    "WorkerHarness",
]

logger = logging.getLogger("stt_hub.worker.harness")

#: What one ``run_once`` did with its delivery.
ACKED = "acked"
NAKED = "naked"
HELD = "held"
STOPPED = "stopped"
NOOP = "none"

#: Local failure classification (protocol-v1 sections 9/10/11). A **permanent**
#: class means "this Job cannot succeed by retrying it on this Worker": the
#: Server durably fails the Job and the Worker ACKs. Everything else is
#: **transient** - the Worker NAKs with a delay and the broker's ``MaxDeliver``
#: bounds the retries. An unknown class is treated as transient on purpose: a
#: guess must never turn a recoverable pipeline into a durable failure.
PERMANENT_ERROR_CLASSES = frozenset(
    {
        "unsupported_option",
        "capability_unsupported",
        "invalid_input",
        "source_unavailable",
        "model_load_failed",
    }
)
TRANSIENT_ERROR_CLASSES = frozenset(
    {
        "pipeline_stalled",
        "broker_pressure",
        "upstream_timeout",
        "upstream_unavailable",
        "internal_error",
        "pipeline_error",
        # J6 WhisperX backend classes. ``gpu_oom`` is transient on purpose: a
        # retry after another process releases VRAM (or the operator lowers the
        # batch size) can succeed, and the broker's MaxDeliver bounds the
        # attempts; ``inference_error`` is the explicit bucket for every other
        # failure raised inside the pipeline, so an unrecognised failure never
        # becomes durable canonical state by accident.
        "gpu_oom",
        "inference_error",
    }
)

#: Worker phase vocabulary (protocol-v1 section 3.1, 004 CHECK domain).
WORKER_PHASES = frozenset({"loading", "idle", "working", "error"})

#: ``stt.command`` v1 shape, re-checked here so a foreign or truncated message is
#: refused before any HTTP call (the Server would answer ``invalid_payload``
#: anyway; this keeps the wire quiet).
_COMMAND_SCHEMA = "stt.command"
_PROTOCOL_VERSION = "1"
_COMMAND_ID_RE = re.compile(r"^cmd_[0-9a-f]{32}$")
_JOB_ID_RE = re.compile(r"^tr_[0-9a-f]{32}$")

#: Mirrors the frozen inline-result budget of protocol-v1 section 3. It is a
#: *local* hint only - the Server is the gate. If the estimate is wrong the
#: harness is supposed to fall back to the artifact path on the Server's 413.
#: 2026-12-21: the Rust Server's complete handler rejects any body over its
#: hard-coded INTERNAL_JSON_MAX_BYTES (65_536) with **400 invalid_payload**
#: (before the 413 inline_result_max_bytes gate), so the old 1 MiB hint sent
#: 80 KB canonical results inline and the Worker permanently failed the job.
#: Keep this below the 65_536 body cap; the upload stays within 8 MiB.
_INLINE_RESULT_MAX_BYTES = 32768
_MAX_QUIET_POLL_SLEEP_SECONDS = 0.25

#: Internal refusal code -> the local ``error_class`` the Server's ``fail`` route
#: durably settles (J4-R1-L2). Only codes the protocol maps to a *permanent*
#: report are listed; everything else is handled elsewhere in the action table.
_FAIL_CLASS_FOR_REFUSAL = {
    "invalid_payload": "invalid_input",
    "capability_unsupported": "capability_unsupported",
}

#: How many times a source authorization is re-requested before the Worker
#: concludes the source is permanently unavailable (protocol-v1 section 7).
_SOURCE_REFRESH_ATTEMPTS = 3

#: Grace period after a stall during which a cancelled pipeline may still unwind
#: before the Worker reports the failure. Best effort by design: Python cannot
#: hard-kill a thread and the protocol does not promise CUDA interruption.
_STALL_GRACE_SECONDS = 1.0


def classify_failure(error_class: str) -> str:
    """``"permanent"`` or ``"transient"`` for one reported error class."""
    return "permanent" if str(error_class) in PERMANENT_ERROR_CLASSES else "transient"


@dataclass(frozen=True)
class WorkerOutcome:
    """What happened to one delivery. Ids and fixed tokens only."""

    action: str
    command_id: str | None = None
    detail: str | None = None

    @property
    def acked(self) -> bool:
        return self.action == ACKED


def _new_start_request_id() -> str:
    """A fresh begin idempotency key (protocol-v1 section 4)."""
    return "sr_" + uuid.uuid4().hex


def _optional_request_bound(value: Any) -> int | None:
    """A begin-response speaker bound, or ``None`` when it is absent/not usable.

    The field is Server-authored, so a malformed value means an old or broken
    peer - not attacker input. It is still never guessed at: only a genuine
    positive integer (never a bool, never a float, never a string) becomes a
    bound, and anything else degrades to the backend's configured fallback
    instead of a fabricated number.
    """
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        return None
    return int(value)


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when it is awaitable, otherwise return it unchanged.

    The source fetcher seam is used both by production code (an async
    ``fetch_source`` coroutine) and by tests that pass a plain callable; the
    harness should not force one shape on either.
    """
    if hasattr(value, "__await__"):
        return await value
    return value


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


class WorkerHarness:
    """Execute one delivery at a time, exactly as protocol-v1 v1 requires.

    ``consumer`` is J3's :class:`~stt_hub.server.jetstream.TaskConsumer` (or the
    same object shape over a fake transport in unit tests); ``internal`` is the
    internal HTTP client; ``backend`` is the provider-neutral execution seam. All
    three are injected, so the harness itself has no network, database or broker
    knowledge - only the protocol.
    """

    def __init__(
        self,
        *,
        config: WorkerConfig,
        consumer: Any,
        internal: InternalClient,
        backend: Backend,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Any] = asyncio.sleep,
        max_deliver: int | None = None,
        source_fetcher: Callable[[str, Mapping[str, Any]], Any] | None = None,
        lifecycle: WorkerLifecycle | None = None,
    ) -> None:
        self._config = config
        self._consumer = consumer
        self._internal = internal
        self._backend = backend
        #: How this Worker turns a source authorization into media bytes (J5).
        #: ``None`` (the default) means "no media fetch is routed here": a
        #: backend that does not need the source (the synthetic one) is unaffected,
        #: and one that does must be given a fetcher explicitly.
        self._source_fetcher = source_fetcher
        self._lifecycle = lifecycle or WorkerLifecycle()
        self._current_command_id: str | None = None
        self._clock = clock
        self._sleep = sleep
        #: Idle-exit bookkeeping. The clock starts at construction so a Worker
        #: that never receives a delivery can still retire after the threshold.
        self._last_activity_at = self._clock()
        #: The consumer's declared MaxDeliver, when the caller knows it. Reaching
        #: it is what turns the next delivery into an exhaustion report
        #: (protocol-v1 section 9) instead of another execution attempt.
        self._max_deliver = max_deliver if max_deliver is not None else config.max_deliver
        self._started = False
        #: The last wire-visible phase and its semantic fields. Idle heartbeats
        #: must not erase a durable ``error`` observation merely because the
        #: broker is quiet; repeating the last reported phase keeps liveness
        #: separate from the execution/result state (protocol-v1 section 3.1).
        self._reported_phase: str | None = None
        self._reported_status_fields: dict[str, Any] = {}
        self._last_status_at: float | None = None

        # -- observation counters (asserted by tests; safe to log) ---------- #
        self.backend_calls = 0
        self.source_grants = 0
        self.source_refreshes = 0
        self.local_permanent_failures: dict[str, int] = {}
        self.stale_refusals = 0
        #: The backend's own coarse stage, when it reports one (J6). This is a
        #: **local** observation: protocol-v1 section 3.1's status body has no
        #: ``stage`` field and its phase vocabulary is the frozen
        #: ``loading``/``idle``/``working``/``error`` set, so the wire-visible
        #: stage stays ``phase`` and this finer value is only logged/asserted.
        self.backend_stage: str | None = None

    # -- lifecycle ---------------------------------------------------------- #

    @property
    def config(self) -> WorkerConfig:
        return self._config

    @property
    def lifecycle(self) -> WorkerLifecycle:
        return self._lifecycle

    @property
    def accepting_load(self) -> bool:
        return self._lifecycle.accepting_load

    @property
    def current_command_id(self) -> str | None:
        return self._current_command_id

    def lifecycle_snapshot(self) -> Any:
        """Return a safe local lifecycle snapshot for the Agent/Tray surface."""
        phase = self._reported_phase or ("working" if self._current_command_id else "idle")
        return self._lifecycle.snapshot(
            phase=phase,
            current_command_id=self._current_command_id,
        )

    def control(self, action: str) -> Any:
        """Apply a local pause/resume/stop request without touching the broker."""
        return self._lifecycle.control(action)

    async def start(self) -> None:
        """Connect the consumer, load the backend, report ``idle``.

        A backend that exposes a ``load`` hook (the J6 WhisperX adapter) has its
        resident model set loaded here, inside the reported ``loading`` phase, so
        the first delivery never pays the load cost while holding the broker
        window. A load failure is reported as the ``error`` phase with its
        classified ``error_class`` and then raised: the Worker stops rather than
        spinning on a broken GPU deployment (the same choice ``run_forever``
        makes for a bad credential). Backends without a hook - the synthetic one
        - are unaffected.
        """
        await self._consumer.start()
        self._started = True
        await self._report_status("loading")
        await self._load_backend()
        await self._report_status("idle")
        self._last_activity_at = self._clock()

    async def _load_backend(self) -> None:
        loader = getattr(self._backend, "load", None)
        if not callable(loader):
            return
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(None, loader)
        except BackendError as exc:
            await self._report_status("error", error_class=exc.error_class)
            raise
        except Exception as exc:  # pragma: no cover - defensive
            classified = BackendError(
                "model_load_failed", "the backend failed to load", retryable=False
            )
            await self._report_status("error", error_class=classified.error_class)
            raise classified from exc

    async def stop(self) -> None:
        """Stop the consumer; leave the last reported observation as it is.

        No "offline" is written: that state is *derived* from ``last_seen_at``
        staleness at read time (protocol-v1 section 3.1), and overwriting the
        last real phase with a friendly ``idle`` would erase the error class a
        panel still needs to see.
        """
        self._started = False
        await self._consumer.stop()
        aclose = getattr(self._internal, "aclose", None)
        if aclose is not None:
            await aclose()

    async def run_forever(self, *, stop_event: asyncio.Event, fetch_timeout: float = 5.0) -> None:
        """Loop ``run_once`` until ``stop_event`` is set.

        A pull fetch must not be allowed to hide the Worker's liveness report:
        when the queue is quiet, cap the fetch wait at the next status cadence
        and repeat the last reported phase. In particular, an idle Worker sends
        periodic ``idle`` observations instead of becoming falsely
        ``offline/stale``; an ``error`` phase remains an error observation until
        a subsequent lifecycle transition changes it.
        """
        while True:
            if stop_event.is_set() and not self._lifecycle.stop_requested:
                self._lifecycle.request_stop()
            await self._maybe_report_status_heartbeat()
            if self._lifecycle.should_exit():
                return
            if self._maybe_idle_exit():
                return
            if not self._lifecycle.can_fetch():
                await self._sleep(self._quiet_poll_sleep())
                continue
            poll_timeout = self._fetch_timeout_until_heartbeat(fetch_timeout)
            if poll_timeout == 0.0:
                # The heartbeat deadline was consumed by the preceding
                # await, so there is no positive fetch window left. Do not
                # pass timeout=0 to nats-py; yield and let the next iteration
                # either report the heartbeat or obtain a fresh window.
                await self._sleep(0.0)
                continue
            outcome = await self.run_once(fetch_timeout=poll_timeout)
            if outcome.action == STOPPED:
                # A configuration error (bad credential / unsupported version):
                # spinning would only repeat it. Stop and let the operator fix it.
                logger.error(
                    "worker.stopped",
                    extra={"worker_id": self._config.worker_id, "detail": outcome.detail},
                )
                return
            if self._lifecycle.should_exit():
                return
            if outcome.action == NOOP:
                await self._sleep(self._quiet_poll_sleep())

    def _maybe_idle_exit(self) -> bool:
        """Retire an idle process after the configured quiet period.

        The threshold is opt-in (``0`` disables it).  A paused Worker never
        exits: pause is the operator's way to keep a controllable process on
        the host.  An active delivery also resets the clock, so a long backend
        call can never be interrupted by this path.
        """
        threshold = float(self._config.idle_exit_seconds)
        if threshold <= 0.0:
            return False
        now = self._clock()
        if (
            self._lifecycle.active
            or self._lifecycle.stop_requested
            or not self._lifecycle.accepting_load
        ):
            self._last_activity_at = now
            return False
        if now - self._last_activity_at < threshold:
            return False
        logger.info(
            "worker.idle_exit",
            extra={
                "worker_id": self._config.worker_id,
                "idle_seconds": round(now - self._last_activity_at, 3),
            },
        )
        return True

    def _fetch_timeout_until_heartbeat(self, fetch_timeout: float | None) -> float | None:
        """Bound a quiet pull so the next status heartbeat cannot be starved."""
        requested = None if fetch_timeout is None else float(fetch_timeout)
        # ``0.0`` is an internal sentinel meaning "skip fetch". It is never
        # passed to the broker, whose nats-py contract requires a positive
        # timeout. A caller-supplied non-positive timeout is treated the same
        # way rather than being forwarded.
        if requested is not None and requested <= 0.0:
            return 0.0
        if not self._started or self._last_status_at is None:
            return requested
        remaining = (
            float(self._config.status_interval_seconds)
            - (self._clock() - self._last_status_at)
        )
        # A status report itself can take the cadence interval (or the clock
        # can advance between the report and this calculation). There is then
        # no positive fetch window; skip the fetch and yield to the next loop.
        if remaining <= 0.0:
            return 0.0
        if fetch_timeout is None:
            return remaining
        return min(requested, remaining)

    def _quiet_poll_sleep(self) -> float:
        """Yield until the next heartbeat without exceeding its cadence."""
        if not self._started or self._last_status_at is None:
            return _MAX_QUIET_POLL_SLEEP_SECONDS
        remaining = (
            float(self._config.status_interval_seconds)
            - (self._clock() - self._last_status_at)
        )
        if remaining <= 0.0:
            return 0.0
        return min(
            _MAX_QUIET_POLL_SLEEP_SECONDS,
            remaining,
        )

    async def _maybe_report_status_heartbeat(self) -> None:
        """Repeat the last phase when the observation cadence has elapsed."""
        if not self._started or self._last_status_at is None:
            return
        if self._clock() - self._last_status_at < float(self._config.status_interval_seconds):
            return
        phase = self._reported_phase or "idle"
        await self._report_status(phase, **self._reported_status_fields)

    # -- one delivery ------------------------------------------------------- #

    async def run_once(self, *, fetch_timeout: float | None = None) -> WorkerOutcome:
        """Fetch at most one delivery and drive it to an ACK/NAK decision.

        "Nothing was delivered" is an ordinary outcome, not an error: a pull
        ``fetch`` that times out (``nats.errors.TimeoutError``, a subclass of the
        builtin) means the queue is empty right now, so the loop yields instead of
        failing.
        """
        if not self._lifecycle.can_fetch():
            return WorkerOutcome(NOOP, detail="worker is not accepting new jobs")
        try:
            deliveries = await self._consumer.fetch(batch=1, timeout=fetch_timeout)
        except (TimeoutError, asyncio.TimeoutError):
            return WorkerOutcome(NOOP)
        if not deliveries:
            return WorkerOutcome(NOOP)
        delivery = deliveries[0]
        if not self._lifecycle.try_begin_delivery():
            # Pause/stop may have arrived while the broker fetch was waiting.
            # Return the delivery to JetStream without beginning an attempt;
            # an active delivery that was claimed before the control request is
            # still allowed to drain normally.
            await self._consumer.nak(delivery)
            return WorkerOutcome(NAKED, getattr(delivery, "command_id", None), "lifecycle_paused")
        try:
            return await self._handle(delivery)
        except InternalTransportError as exc:
            # The Server is unreachable. Never ACK: the delivery must come back.
            await self._consumer.nak(delivery)
            logger.warning(
                "worker.server_unreachable",
                extra={"reason": exc.reason, "command_id": delivery.command_id or None},
            )
            return WorkerOutcome(NAKED, getattr(delivery, "command_id", None), "server_unreachable")
        finally:
            self._current_command_id = None
            self._lifecycle.mark_idle()
            self._last_activity_at = self._clock()

    async def _handle(self, delivery: Any) -> WorkerOutcome:
        payload = self._parse_payload(delivery)
        if payload is None:
            # Not a command this Worker understands. NAK (bounded by MaxDeliver):
            # never ACK a message whose command cannot even be identified.
            await self._consumer.nak(delivery)
            return WorkerOutcome(NAKED, None, "invalid_payload")
        command_id = str(payload["command_id"])
        job_id = str(payload["job_id"])
        self._current_command_id = command_id

        response = await self._internal.begin(
            command_id=command_id,
            job_id=job_id,
            incarnation=self._config.incarnation,
            start_request_id=_new_start_request_id(),
            capabilities=self._backend.capabilities.as_mapping(),
            broker=delivery.facts(),
        )
        if not response.ok:
            return await self._handle_refusal(delivery, command_id, response)

        action = response.action
        if action == "skip":
            await self._consumer.ack(delivery)
            return WorkerOutcome(ACKED, command_id, "skip")
        if action == "reject":
            # A non-terminal reject from begin: nothing to execute, but the
            # command is not confirmed satisfied either, so do not ACK blindly.
            return await self._handle_refusal(
                delivery, command_id, InternalResponse(status=409, body={"error": {"code": "internal_error"}})
            )
        if action != "execute":
            return await self._handle_refusal(
                delivery, command_id, InternalResponse(status=500, body={"error": {"code": "internal_error"}})
            )

        attempt_id = response.body.get("attempt_id")
        if not isinstance(attempt_id, str) or not attempt_id:
            return await self._handle_refusal(
                delivery, command_id, InternalResponse(status=500, body={"error": {"code": "internal_error"}})
            )

        if self._max_deliver is not None and int(delivery.delivery_count) >= int(self._max_deliver):
            return await self._report_exhaustion(delivery, attempt_id, command_id)

        source, refused = await self._ensure_source(
            delivery, attempt_id, command_id, response.body.get("source"), payload
        )
        if refused is not None:
            return refused
        return await self._execute(
            delivery, attempt_id, command_id, payload, source, response.body.get("options")
        )

    # -- execution ---------------------------------------------------------- #

    async def _execute(
        self,
        delivery: Any,
        attempt_id: str,
        command_id: str,
        payload: Mapping[str, Any],
        source: Mapping[str, Any] | None,
        options: Mapping[str, Any] | None = None,
    ) -> WorkerOutcome:
        # Make the execution phase visible immediately.  The status heartbeat
        # is cadence-bound, but a short command must still not look idle for
        # its entire lifetime in the Agent or NAS observation window.
        await self._report_status("working", current_command_id=command_id)
        media: bytes | None = None
        if source is not None and self._source_fetcher is not None:
            media = await self._fetch_media(attempt_id, source)
        required = tuple(
            item for item in (payload.get("required_capabilities") or []) if isinstance(item, str)
        )
        # B10-R1-01: the Job's own options travel on the begin response (an
        # additive v1 field), not on the command message - the broker payload
        # stays routing metadata only (protocol-v1 section 2). An old Server
        # omits ``options`` entirely, which is exactly "no per-request bounds":
        # the backend then falls back to its configured default. A malformed
        # value is treated as absent rather than guessed at.
        job_options = options if isinstance(options, Mapping) else {}
        # The command message is the primary source (protocol-v1 section 2); the
        # begin response's Job-derived options fill in only what it does not
        # carry, so the canonical Job row and the routing metadata cannot
        # disagree in a way that changes the request.
        model = payload.get("model")
        if not isinstance(model, str) or not model:
            option_model = job_options.get("model")
            model = option_model if isinstance(option_model, str) and option_model else None
        if not isinstance(model, str) or not model:
            model = (self._config.models or (self._backend.capabilities.models or ("unknown",)))[0]
        language = payload.get("language")
        if not isinstance(language, str):
            option_language = job_options.get("language")
            language = option_language if isinstance(option_language, str) else None
        request = BackendRequest(
            job_id=str(payload["job_id"]),
            command_id=command_id,
            attempt_id=attempt_id,
            model=model,
            language=language if isinstance(language, str) else None,
            source=source,
            media=media,
            required_capabilities=required,
            diarize="diarization" in required or job_options.get("diarize") is True,
            word_timestamps="word_timestamps" in required,
            min_speakers=_optional_request_bound(job_options.get("min_speakers")),
            max_speakers=_optional_request_bound(job_options.get("max_speakers")),
        )

        cancel_event = threading.Event()
        progress_lock = threading.Lock()
        progress_queue: deque[float] = deque(maxlen=64)
        activity = {"at": self._clock()}

        def cancel() -> bool:
            return cancel_event.is_set()

        def report(value: float) -> None:
            with progress_lock:
                progress_queue.append(float(value))
            activity["at"] = self._clock()

        self.backend_calls += 1
        loop = asyncio.get_running_loop()
        pipeline = loop.run_in_executor(None, self._call_backend, request, cancel, report)
        verdict = await self._pump(
            pipeline,
            delivery=delivery,
            attempt_id=attempt_id,
            command_id=command_id,
            activity=activity,
            cancel_event=cancel_event,
            progress_queue=progress_queue,
            progress_lock=progress_lock,
        )
        if verdict == "stalled":
            cancel_event.set()
            self._terminate_backend()
            await self._settle_pipeline(pipeline)
            logger.warning(
                "worker.pipeline_stalled",
                extra={
                    "attempt_id": attempt_id,
                    "command_id": command_id,
                    "stall_timeout_seconds": self._config.stall_timeout_seconds,
                },
            )
            return await self._report_failure(
                delivery, attempt_id, command_id, "pipeline_stalled", "stall budget exceeded"
            )
        try:
            canonical = pipeline.result()
        except BackendCancelled:
            return await self._report_failure(
                delivery, attempt_id, command_id, "pipeline_stalled", "pipeline cancelled"
            )
        except BackendError as exc:
            return await self._report_failure(
                delivery, attempt_id, command_id, exc.error_class, exc.error_class
            )
        except Exception as exc:  # pragma: no cover - defensive
            logger.error(
                "worker.pipeline_error",
                extra={"attempt_id": attempt_id, "error_type": type(exc).__name__},
            )
            return await self._report_failure(
                delivery, attempt_id, command_id, "pipeline_error", "unexpected backend failure"
            )

        return await self._submit_result(delivery, attempt_id, command_id, canonical)

    def _call_backend(
        self,
        request: BackendRequest,
        cancel: Callable[[], bool],
        report: Callable[[float], None],
    ) -> str:
        """Run the backend in a worker thread and validate what it returned."""
        document = self._backend.transcribe(request, cancel=cancel, progress=report)
        if not isinstance(document, Mapping):
            raise BackendError("invalid_input", "backend did not return a canonical document")
        try:
            normalized = c.validate_canonical_result(dict(document))
        except ValueError as exc:
            raise BackendError("invalid_input", "backend returned a non-canonical document") from exc
        return c.canonical_json(normalized)

    async def _pump(
        self,
        pipeline: Any,
        *,
        delivery: Any,
        attempt_id: str,
        command_id: str,
        activity: dict[str, float],
        cancel_event: threading.Event,
        progress_queue: "deque[float]",
        progress_lock: threading.Lock,
    ) -> str:
        """Hold the execution heartbeat while the pipeline runs.

        Returns ``"done"`` or ``"stalled"``. The three clocks are independent:
        progress observations (execution health), the status heartbeat
        (process liveness) and the broker renewal (ACK window). A stall is
        decided from the last *activity* only.
        """
        stall_timeout = float(self._config.stall_timeout_seconds)
        status_interval = float(self._config.status_interval_seconds)
        # Keep the execution observation loop responsive to the configured
        # status cadence. The stall and renewal clocks remain independent; a
        # small cadence must not be rounded up to a fixed 10ms tick.
        tick = min(0.1, stall_timeout / 20.0, status_interval)
        now = self._clock()
        next_status = now + status_interval
        next_renew = now + max(1.0, float(self._config.ack_wait_seconds) / 2.0)
        while not pipeline.done():
            now = self._clock()
            if now - activity["at"] > stall_timeout:
                return "stalled"
            with progress_lock:
                values = list(progress_queue)
                progress_queue.clear()
            for value in values:
                await self._report_progress(attempt_id, value)
            if now >= next_status:
                await self._report_status("working", current_command_id=command_id)
                next_status = now + status_interval
            if now >= next_renew:
                await self._renew(delivery)
                next_renew = now + max(1.0, float(self._config.ack_wait_seconds) / 2.0)
            await self._sleep(tick)
        return "done"

    def _terminate_backend(self) -> None:
        """Best-effort local termination. No claim about CUDA interruption."""
        terminate = getattr(self._backend, "terminate", None)
        if terminate is None:
            return
        try:
            terminate()
        except Exception as exc:  # pragma: no cover - best effort by contract
            logger.warning("worker.terminate_failed", extra={"error_type": type(exc).__name__})

    async def _settle_pipeline(self, pipeline: Any) -> None:
        """Give a cancelled pipeline a bounded grace period to unwind.

        The pipeline's own exception is *retrieved* afterwards even though the
        stall is already reported: the outcome is deliberately not used (a
        ``BackendError`` from a cancelled thread carries no new information), and
        leaving it unretrieved would surface as "exception was never retrieved"
        noise at loop close.
        """
        try:
            await asyncio.wait({pipeline}, timeout=_STALL_GRACE_SECONDS)
        except Exception:  # pragma: no cover - defensive
            pass
        finally:
            if pipeline.done() and not pipeline.cancelled():
                pipeline.exception()

    # -- result submission -------------------------------------------------- #

    async def _submit_result(
        self, delivery: Any, attempt_id: str, command_id: str, canonical: str
    ) -> WorkerOutcome:
        encoded = canonical.encode("utf-8")
        document = json.loads(canonical)
        if len(encoded) <= _INLINE_RESULT_MAX_BYTES:
            response = await self._internal.complete(attempt_id, result=document)
            if response.status == 413:
                # The Server's configured inline budget is smaller than the local
                # hint: take the artifact path instead of failing the Job.
                return await self._complete_by_artifact(delivery, attempt_id, command_id, encoded)
        else:
            return await self._complete_by_artifact(delivery, attempt_id, command_id, encoded)
        return await self._finish_submission(
            delivery, command_id, response, attempt_id=attempt_id
        )

    async def _complete_by_artifact(
        self, delivery: Any, attempt_id: str, command_id: str, encoded: bytes
    ) -> WorkerOutcome:
        upload = await self._internal.upload_result(attempt_id, encoded)
        if not upload.ok:
            return await self._handle_refusal(
                delivery, command_id, upload, attempt_id=attempt_id
            )
        artifact = {
            "artifact_id": upload.body.get("artifact_id"),
            "sha256": upload.body.get("sha256"),
            "size_bytes": upload.body.get("size_bytes"),
        }
        response = await self._internal.complete(attempt_id, artifact=artifact)
        return await self._finish_submission(
            delivery, command_id, response, attempt_id=attempt_id
        )

    async def _finish_submission(
        self,
        delivery: Any,
        command_id: str,
        response: InternalResponse,
        *,
        attempt_id: str | None = None,
    ) -> WorkerOutcome:
        """The one place a successful result becomes an ACK (section 8)."""
        if response.ok:
            action = response.action
            if action in {"accepted", "already_accepted"}:
                await self._consumer.ack(delivery)
                await self._report_status("idle")
                return WorkerOutcome(ACKED, command_id, action)
        return await self._handle_refusal(
            delivery, command_id, response, attempt_id=attempt_id
        )

    # -- failure reporting -------------------------------------------------- #

    async def _report_failure(
        self, delivery: Any, attempt_id: str, command_id: str, error_class: str, message: str
    ) -> WorkerOutcome:
        """Report a pipeline failure and obey the Server's answer.

        The Server decides whether the class is durable (permanent) or a retry:
        ``action="accepted"`` -> ACK, ``action="retry"`` -> NAK+delay. The Worker
        never invents that decision, and a transient failure never becomes
        canonical state on its own.
        """
        await self._report_status("error", current_command_id=command_id, error_class=error_class)
        response = await self._internal.fail(attempt_id, error_class=error_class, message=message)
        if response.ok:
            action = response.action
            if action == "retry":
                await self._consumer.nak(delivery)
                # Leave the reported phase at `error`/`error_class`: the last
                # thing this Worker did was fail transiently, and the panel must
                # see that until the next delivery actually starts working
                # (protocol-v1 section 3.1 - the phase is a reported fact).
                return WorkerOutcome(NAKED, command_id, error_class)
            if action in {"accepted", "skip"}:
                await self._consumer.ack(delivery)
                await self._report_status("idle")
                self._record_local_failure(error_class)
                return WorkerOutcome(ACKED, command_id, error_class)
        return await self._handle_refusal(delivery, command_id, response, attempt_id=attempt_id)

    async def _report_exhaustion(
        self, delivery: Any, attempt_id: str, command_id: str
    ) -> WorkerOutcome:
        """Delivery count reached ``MaxDeliver``: settle, then ACK (§9)."""
        response = await self._internal.fail(
            attempt_id, error_class="delivery_exhausted", message="delivery attempts exhausted"
        )
        if response.ok:
            await self._consumer.ack(delivery)
            return WorkerOutcome(ACKED, command_id, "delivery_exhausted")
        return await self._handle_refusal(delivery, command_id, response, attempt_id=attempt_id)

    def _record_local_failure(self, error_class: str) -> None:
        self.local_permanent_failures[error_class] = (
            self.local_permanent_failures.get(error_class, 0) + 1
        )

    # -- refusal handling: the protocol-v1 section 6 action table ----------- #

    async def _handle_refusal(
        self,
        delivery: Any,
        command_id: str,
        response: InternalResponse,
        *,
        attempt_id: str | None = None,
    ) -> WorkerOutcome:
        # A refusal normally carries one of the frozen internal codes. A 5xx
        # *without* a parseable envelope is an intermediary/transport-level
        # failure (protocol-v1 section 6's "other transient error"), not an
        # internal protocol error, so it is named as such - the action is the
        # same NAK+delay either way, and neither is ever an ACK.
        code = response.code or ("server_error" if response.status >= 500 else "internal_error")
        if code == "stale_attempt":
            self.stale_refusals += 1
        if code == "conflict_result":
            # protocol-v1 section 6: a conflicting result means the command is
            # already satisfied. Terminal priority makes the action ACK, so the
            # local permanent-failure note is recorded here rather than in the
            # ACK_PERMANENT_FAIL branch (which a terminal Job never reaches).
            self._record_local_failure(code)
        try:
            action = js.broker_action_for(
                code,
                job_terminal=response.job_terminal,
                command_terminal=response.command_terminal,
            )
        except js.TransportError:
            action = js.NAK_DELAY

        logger.warning(
            "worker.refused code=%s http_status=%s broker_action=%s command_id=%s",
            code,
            int(response.status),
            action,
            command_id,
        )
        if action == js.ACK:
            await self._consumer.ack(delivery)
            return WorkerOutcome(ACKED, command_id, code)
        if action == js.ACK_PERMANENT_FAIL:
            # The command is satisfied (or the conflict is unrecoverable): ACK,
            # and record the local permanent failure so the attempt is not
            # resubmitted (protocol-v1 section 6).
            await self._consumer.ack(delivery)
            self._record_local_failure(code)
            return WorkerOutcome(ACKED, command_id, code)
        if action == js.HOLD:
            # Stale ACK rule: the in-flight delivery is the one the CURRENT
            # attempt still needs, so neither ACK nor NAK it.
            await self._consumer.hold(delivery, reason="stale_attempt")
            return WorkerOutcome(HELD, command_id, code)
        if action in {js.NAK_DELAY, js.RETRY_SUBMIT_NO_ACK}:
            await self._consumer.nak(delivery)
            return WorkerOutcome(NAKED, command_id, code)
        if action in {js.STOP_NO_ACK, js.PERMANENT_FAIL_NO_ACK}:
            # A deployment/credential problem, or a payload this Worker cannot
            # make valid: do not ACK, do not spin, and do not leave the Job in a
            # non-terminal limbo either.
            #
            # J4-R1-L2 convergence: protocol-v1 section 6 maps ``invalid_payload``
            # to "不 ACK；按 permanent fail 上报（error_class=invalid_input）", and
            # section 9 makes a **permanent** class durable canonical state. So
            # the report is sent through the authenticated ``fail`` route, which
            # writes Job/command/attempt ``failed`` in one transaction (a later
            # redelivery then answers ``skip``). A Server that refuses the report
            # (already terminal, stale attempt) is left alone: the delivery simply
            # stops here with no ACK, exactly as the table says.
            if action == js.PERMANENT_FAIL_NO_ACK and attempt_id is not None:
                # The report goes through the authenticated ``fail`` route, which
                # writes Job/command/attempt ``failed`` in one transaction. The
                # Server's answer decides the broker action (accepted -> ACK,
                # retry -> NAK, anything else -> the action table).
                reported = await self._report_failure(
                    delivery,
                    attempt_id,
                    command_id,
                    _FAIL_CLASS_FOR_REFUSAL.get(code, "invalid_input"),
                    "internal request was refused as invalid",
                )
                if reported.action in {ACKED, NAKED}:
                    return reported
                if reported.action == HELD:
                    return reported
            self._record_local_failure(code)
            return WorkerOutcome(STOPPED, command_id, code)
        if action == js.SOURCE_REFRESH:
            if attempt_id is not None:
                refreshed = await self._refresh_source(attempt_id)
                if refreshed is not None:
                    return WorkerOutcome(NAKED, command_id, "source_refresh")
            await self._consumer.nak(delivery)
            return WorkerOutcome(NAKED, command_id, "source_unavailable")
        if action == js.SETTLE_EXHAUSTED:
            if attempt_id is not None:
                return await self._report_exhaustion(delivery, attempt_id, command_id)
            await self._consumer.nak(delivery)
            return WorkerOutcome(NAKED, command_id, "delivery_exhausted")
        # EXECUTE is not a broker action.
        await self._consumer.nak(delivery)
        return WorkerOutcome(NAKED, command_id, code)

    # -- source authorization (section 7) ----------------------------------- #

    def _source_expired(self, source: Mapping[str, Any]) -> bool:
        expires = _parse_iso(source.get("expires_at"))
        if expires is None:
            return True
        now = datetime.now(timezone.utc)
        margin = float(getattr(self._config, "source_refresh_margin_seconds", 0.0) or 0.0)
        return (expires - now).total_seconds() <= margin

    async def _ensure_source(
        self,
        delivery: Any,
        attempt_id: str,
        command_id: str,
        begin_source: Any,
        payload: Mapping[str, Any],
    ) -> tuple[Mapping[str, Any] | None, WorkerOutcome | None]:
        """Obtain a usable, unexpired source authorization for this attempt."""
        if not self._backend.requires_source:
            return None, None
        source = begin_source if isinstance(begin_source, Mapping) else None
        if source is not None:
            self.source_grants += 1
        if source is None or self._source_expired(source):
            refreshed = await self._refresh_source(attempt_id)
            if refreshed is None:
                # The source is durably unavailable: permanent, not another
                # blind retry (protocol-v1 section 6).
                outcome = await self._report_failure(
                    delivery, attempt_id, command_id, "source_unavailable", "source is unavailable"
                )
                return None, outcome
            return refreshed, None
        return source, None

    async def _fetch_media(self, attempt_id: str, source: Mapping[str, Any]) -> bytes | None:
        """Fetch the authorized source bytes, or ``None`` when unusable.

        A failed fetch is deliberately *not* a Job failure here: the caller's
        existing source path already distinguishes "the grant expired, refresh
        it" from "the source is durably unavailable", and collapsing a transport
        blip into a permanent ``source_unavailable`` would fail Jobs that a retry
        would have completed. ``None`` simply reaches the backend as "no media".
        """
        try:
            fetched = await _maybe_await(self._source_fetcher(attempt_id, source))
        except InternalTransportError:
            return None
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(
                "worker.source_fetch_failed",
                extra={"attempt_id": attempt_id, "error_type": type(exc).__name__},
            )
            return None
        if isinstance(fetched, (bytes, bytearray)):
            return bytes(fetched)
        return None

    async def _refresh_source(self, attempt_id: str) -> Mapping[str, Any] | None:
        """Ask for a fresh short-lived authorization (bounded attempts)."""
        for index in range(_SOURCE_REFRESH_ATTEMPTS):
            try:
                response = await self._internal.source(attempt_id)
            except InternalTransportError:
                return None
            if response.ok:
                source = response.body.get("source")
                if isinstance(source, Mapping):
                    self.source_refreshes += 1
                    self.source_grants += 1
                    return source
                return None
            if response.code in {"stale_attempt", "terminal_job"}:
                return None
            if index + 1 < _SOURCE_REFRESH_ATTEMPTS:
                await self._sleep(0.05)
        return None

    # -- observation -------------------------------------------------------- #

    async def _report_status(self, phase: str, **extra: Any) -> None:
        """Worker heartbeat. Observation only - never an authorization lever.

        When the backend exposes an ``observation`` hook (the J6 WhisperX
        adapter), its GPU facts are merged into the body under the frozen
        protocol-v1 section 3.1 ``gpu`` shape and its finer stage is recorded
        locally. Unknown stays unknown: a probe that cannot read VRAM reports
        ``None``, and the harness never substitutes ``0``.
        """
        if phase not in WORKER_PHASES:  # pragma: no cover - internal callers only
            phase = "error"
        # Preserve only semantic status fields here. GPU facts are sampled by
        # each report, so an idle heartbeat must not replay an old VRAM reading.
        self._reported_phase = phase
        self._reported_status_fields = dict(extra)
        observation = self._backend_observation()
        if observation is not None:
            stage = observation.get("stage")
            if isinstance(stage, str) and stage:
                self.backend_stage = stage
            gpu = observation.get("gpu")
            if isinstance(gpu, Mapping) and "gpu" not in extra:
                extra["gpu"] = dict(gpu)
        extra.setdefault("accepting_load", self._lifecycle.accepting_load)
        try:
            await self._internal.status(
                phase=phase,
                incarnation=self._config.incarnation,
                capabilities=self._backend.capabilities.as_mapping(),
                **extra,
            )
        except InternalTransportError:
            # A status heartbeat that cannot be delivered is not a Job failure.
            logger.warning("worker.status_unreachable", extra={"phase": phase})
        finally:
            # This is the local cadence clock, not an authorization or broker
            # lease. A failed report still gets retried at the next interval,
            # rather than being retried in a tight loop while the Server is down.
            self._last_status_at = self._clock()

    def _backend_observation(self) -> Mapping[str, Any] | None:
        """The backend's observation mapping, or ``None`` when it has none.

        A broken probe must not break the heartbeat: it is observation, and the
        protocol says a status report never decides a Job's fate.
        """
        hook = getattr(self._backend, "observation", None)
        if not callable(hook):
            return None
        try:
            value = hook()
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(
                "worker.backend_observation_failed", extra={"error_type": type(exc).__name__}
            )
            return None
        return value if isinstance(value, Mapping) else None

    async def _report_progress(self, attempt_id: str, value: float) -> None:
        try:
            response = await self._internal.progress(attempt_id, value)
        except InternalTransportError:
            return
        if not response.ok and response.code == "stale_attempt":
            self.stale_refusals += 1

    async def _renew(self, delivery: Any) -> None:
        try:
            await self._consumer.renew(delivery)
        except Exception as exc:  # pragma: no cover - broker hiccup
            logger.warning("worker.renew_failed", extra={"error_type": type(exc).__name__})

    # -- recovery query ----------------------------------------------------- #

    async def recover(self, command_id: str) -> InternalResponse:
        """Crash-recovery query: the durable facts for one command (section 3)."""
        return await self._internal.command(command_id)

    # -- payload parsing ---------------------------------------------------- #

    @staticmethod
    def _parse_payload(delivery: Any) -> dict[str, Any] | None:
        try:
            body = json.loads(bytes(delivery.payload).decode("utf-8"))
        except (UnicodeDecodeError, ValueError, TypeError):
            return None
        if not isinstance(body, Mapping):
            return None
        if body.get("schema") != _COMMAND_SCHEMA or body.get("protocol_version") != _PROTOCOL_VERSION:
            return None
        command_id = body.get("command_id")
        job_id = body.get("job_id")
        if not isinstance(command_id, str) or not _COMMAND_ID_RE.match(command_id):
            return None
        if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
            return None
        # The broker delivery's own command id must agree with the body: the
        # delivery fact is what begin reports, so a mismatch is a corrupt message.
        delivered = getattr(delivery, "command_id", None)
        if isinstance(delivered, str) and delivered and delivered != command_id:
            return None
        return dict(body)
