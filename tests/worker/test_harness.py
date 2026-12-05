"""J4 unit layer: the Worker harness (fake transport + fake backend).

Every test here drives the real :class:`~stt_hub.worker.harness.WorkerHarness`
with a scripted :class:`~tests.worker.fakes.FakeInternal` and a
:class:`~tests.worker.fakes.FakeConsumer`, so the *protocol* decisions are what
is asserted - begin/skip, source refresh, the section 6 ACK/NAK action table,
the section 9 failure classification, the section 10 stall budget and the
section 8 "durably committed, redelivered, do not call the backend again".

No broker, no socket, no GPU. The real-broker + real-Server slice lives in
``tests/integration/``.
"""

from __future__ import annotations

import asyncio
import json
import threading
import uuid
from collections import deque
from typing import Any

import pytest

from stt_hub import contracts as c
from stt_hub.worker.backends import (
    BackendCapabilities,
    BackendError,
    BackendRequest,
    SyntheticBackend,
)
from stt_hub.worker.client import InternalResponse
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import (
    ACKED,
    HELD,
    NAKED,
    NOOP,
    PERMANENT_ERROR_CLASSES,
    STOPPED,
    TRANSIENT_ERROR_CLASSES,
    WorkerHarness,
    classify_failure,
)

from .fakes import (
    FakeConsumer,
    FakeDelivery,
    FakeInternal,
    RecordingBackend,
    expired_grant,
    future_grant,
)

COMMAND_ID = "cmd_" + "a" * 32
JOB_ID = "tr_" + "b" * 32
INCARNATION = "inc_" + "c" * 32


class StrictTimeoutConsumer(FakeConsumer):
    """A broker fake that enforces nats-py's positive timeout contract."""

    def __init__(self, deliveries: list[FakeDelivery] | None = None) -> None:
        super().__init__(deliveries)
        self.fetch_timeouts: list[float | None] = []

    async def fetch(self, *, batch: int = 1, timeout: float | None = None) -> list[FakeDelivery]:
        self.fetch_timeouts.append(timeout)
        if timeout is not None:
            assert timeout > 0.0
        return await super().fetch(batch=batch, timeout=timeout)


class ObservationBackend:
    """Minimal backend seam for asserting per-heartbeat GPU observations."""

    name = "observation-test"
    capabilities = BackendCapabilities(False, False, ())

    def __init__(self, gpu_observations: list[dict[str, int | None]]) -> None:
        self._gpu_observations = list(gpu_observations)
        self._last_gpu = self._gpu_observations[-1]

    def observation(self) -> dict[str, object]:
        if self._gpu_observations:
            self._last_gpu = self._gpu_observations.pop(0)
        return {"stage": "idle", "gpu": dict(self._last_gpu)}


def command_payload(command_id: str = COMMAND_ID, job_id: str = JOB_ID, **extra: Any) -> bytes:
    body = {
        "schema": "stt.command",
        "protocol_version": "1",
        "command_id": command_id,
        "job_id": job_id,
        "source_type": "upload",
        "required_capabilities": [],
    }
    body.update(extra)
    return json.dumps(body).encode("utf-8")


def config(**overrides: Any) -> WorkerConfig:
    values: dict[str, Any] = {
        "worker_id": "w1",
        "worker_token": "placeholder-worker-token",
        "server_url": "http://127.0.0.1:1",
        "nats_url": "nats://127.0.0.1:2",
        "incarnation": INCARNATION,
        "stall_timeout_seconds": 0.3,
        "status_interval_seconds": 30.0,
        "ack_wait_seconds": 60.0,
    }
    values.update(overrides)
    return WorkerConfig(**values)


def build(
    *,
    internal: FakeInternal | None = None,
    backend: Any = None,
    deliveries: list[FakeDelivery] | None = None,
    **config_overrides: Any,
) -> tuple[WorkerHarness, FakeConsumer, FakeInternal, Any]:
    consumer = FakeConsumer(deliveries)
    internal = internal or FakeInternal()
    backend = backend if backend is not None else RecordingBackend()
    harness = WorkerHarness(
        config=config(**config_overrides),
        consumer=consumer,
        internal=internal,
        backend=backend,
    )
    return harness, consumer, internal, backend


def run(coro: Any) -> Any:
    return asyncio.run(coro)


# --------------------------------------------------------------------------- #
# 1. begin decisions and the skip path
# --------------------------------------------------------------------------- #


def test_skip_is_acked_without_fetching_a_source_or_calling_the_backend() -> None:
    internal = FakeInternal(begin_action="skip", begin_source=None)
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert delivery.acks == 1 and delivery.naks == []
    assert backend.calls == 0
    assert internal.methods() == ["begin"]


def test_execute_fetches_source_and_commits_the_result_before_acking() -> None:
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, internal, backend = build(deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert outcome.detail == "accepted"
    assert delivery.acks == 1
    assert backend.calls == 1
    assert internal.methods() == ["begin", "status", "progress", "progress", "complete", "status"]
    completed = internal.call_bodies("complete")[0]
    assert completed["inline"] is True


def test_the_begin_body_carries_the_broker_delivery_facts() -> None:
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload(), delivery_count=3, redelivered=True)
    harness, _, internal, _ = build(deliveries=[delivery])

    run(harness.run_once())

    begin = internal.call_bodies("begin")[0]
    assert begin["broker"] == {
        "stream": "STT_TASKS",
        "consumer": "stt-worker",
        "delivery_count": 3,
        "redelivered": True,
    }
    assert begin["incarnation"] == INCARNATION
    assert begin["start_request_id"].startswith("sr_")


def test_a_foreign_or_truncated_command_is_naked_and_never_acked() -> None:
    delivery = FakeDelivery(command_id="cmd_" + "0" * 32, payload=b"not-a-command")
    harness, _, internal, backend = build(deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == NAKED
    assert delivery.naks and delivery.acks == 0
    assert internal.methods() == []
    assert backend.calls == 0


def test_a_command_whose_id_disagrees_with_the_delivery_is_refused() -> None:
    delivery = FakeDelivery(command_id="cmd_" + "9" * 32, payload=command_payload())
    harness, _, internal, _ = build(deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == NAKED
    assert internal.methods() == []


def test_no_delivery_is_a_noop() -> None:
    harness, _, internal, backend = build(deliveries=[])
    outcome = run(harness.run_once())
    assert outcome.action == NOOP
    assert internal.methods() == [] and backend.calls == 0


# --------------------------------------------------------------------------- #
# 2. the section 6 ACK/NAK action table
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "code,body,expected",
    [
        ("terminal_job", {"job_state": "cancelled"}, ACKED),
        ("stale_attempt", {"job_state": "processing"}, HELD),
        ("broker_pressure", {}, NAKED),
        ("internal_error", {}, NAKED),
        ("invalid_payload", {}, STOPPED),
        ("unauthorized", {}, STOPPED),
        ("version_unsupported", {}, STOPPED),
        (
            "capability_unsupported",
            {"job_state": "failed", "command_state": "failed"},
            ACKED,
        ),
        ("conflict_result", {"job_state": "completed"}, ACKED),
        ("source_unavailable", {}, NAKED),
    ],
)
def test_begin_refusals_follow_the_frozen_action_table(
    code: str, body: dict[str, Any], expected: str
) -> None:
    internal = FakeInternal()
    internal.program("begin", InternalResponse(409 if expected == HELD else 400, {"error": {"code": code}, **body}))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == expected, (code, outcome)
    assert backend.calls == 0
    if expected == ACKED:
        assert delivery.acks == 1 and delivery.naks == []
    elif expected == HELD:
        assert delivery.acks == 0 and delivery.naks == [] and consumer.holds == ["stale_attempt"]
    elif expected == NAKED:
        assert delivery.naks and delivery.acks == 0
    else:
        assert delivery.acks == 0 and delivery.naks == []


def test_an_invalid_payload_refusal_is_reported_durably_and_not_acked() -> None:
    """J4-R1-L2: ``invalid_payload`` -> durable ``invalid_input`` report.

    protocol-v1 section 6 maps ``invalid_payload`` to "不 ACK；按 permanent fail
    上报（error_class=invalid_input）", and section 9 makes a permanent class
    durable canonical state. This is the case where the refusal *does* carry an
    attempt (a ``complete`` the Server refused as invalid): the Worker sends one
    ``fail`` report and obeys the Server's answer.

    The default fake Server records the failure durably and answers
    ``accepted``; the acknowledged terminal outcome is then correct (the Job is
    ``failed`` and a redelivery would answer ``skip``), and the local
    permanent-failure note is kept so the pipeline is not re-run.

    (A ``begin`` refusal is the one shape that cannot report: there is no
    authorized attempt to attach it to, so the Worker stops without ACK and the
    broker's ``MaxDeliver`` bounds the retries - see the action-table test.)
    """
    internal = FakeInternal()
    internal.program(
        "complete",
        InternalResponse(400, {"error": {"code": "invalid_payload"}}),
    )
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert backend.calls == 1
    failures = [call for call in internal.calls if call[0] == "fail"]
    assert len(failures) == 1, internal.calls
    assert failures[0][1]["error_class"] == "invalid_input"
    assert harness.local_permanent_failures.get("invalid_input") == 1
    # The Server confirmed a durable failure, so the delivery is ACKed (the table's
    # "不 ACK" applies to the refusal itself, not to a confirmed durable settle).
    assert outcome.action == ACKED, outcome
    assert delivery.acks == 1 and delivery.naks == []


def test_a_report_the_server_cannot_settle_is_never_acked() -> None:
    """If the failure report itself fails transiently, the Worker NAKs, never ACKs.

    The Worker must not turn "I could not tell the Server" into "the Job is
    settled": the delivery comes back (bounded by ``MaxDeliver``) and is retried
    through the same rules.
    """
    internal = FakeInternal()
    internal.program(
        "complete",
        InternalResponse(400, {"error": {"code": "invalid_payload"}}),
    )
    internal.program("fail", InternalResponse(500, {"error": {"code": "internal_error"}}))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert delivery.acks == 0
    assert delivery.naks, "a transient report failure must return the delivery"
    assert [call for call in internal.calls if call[0] == "fail"]
    assert outcome.action in {NAKED, STOPPED}, outcome


def test_stale_attempt_after_a_commit_holds_the_delivery_and_never_acks() -> None:
    internal = FakeInternal()
    internal.program(
        "complete",
        InternalResponse(409, {"error": {"code": "stale_attempt"}, "job_state": "processing"}),
    )
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == HELD
    assert backend.calls == 1  # it really executed; only the write was refused
    assert delivery.acks == 0 and delivery.naks == []
    assert harness.stale_refusals >= 1


def test_a_result_that_could_not_be_accepted_is_never_acked() -> None:
    internal = FakeInternal()
    internal.program("complete", InternalResponse(500, {"error": {"code": "internal_error"}}))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == NAKED
    assert delivery.acks == 0 and delivery.naks


def test_server_unreachable_on_begin_is_a_nak_not_an_ack() -> None:
    internal = FakeInternal()
    internal.fail_transport("begin")
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == NAKED
    assert outcome.detail == "server_unreachable"
    assert delivery.naks and delivery.acks == 0
    assert backend.calls == 0


# --------------------------------------------------------------------------- #
# 3. already-committed redelivery must not run the backend again (section 8)
# --------------------------------------------------------------------------- #


def test_a_redelivered_command_stops_at_begin_and_never_calls_the_backend() -> None:
    # First delivery: execute and commit.
    first = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, internal, backend = build(deliveries=[first])
    assert run(harness.run_once()).action == ACKED
    assert backend.calls == 1

    # The same command is redelivered (the ACK was lost, or the Worker crashed
    # after the commit): the Server's begin answers skip, so the backend is not
    # called a second time.
    redelivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload(), delivery_count=2, redelivered=True)
    consumer.push(redelivery)
    internal.begin_action = "skip"
    internal.begin_source = None

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert outcome.detail == "skip"
    assert backend.calls == 1
    assert redelivery.acks == 1


def test_an_already_accepted_complete_is_acked_without_re_executing() -> None:
    internal = FakeInternal()
    internal.program(
        "complete",
        InternalResponse(200, {"action": "already_accepted", "job_state": "completed", "command_state": "satisfied"}),
    )
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert outcome.detail == "already_accepted"
    assert backend.calls == 1
    assert delivery.acks == 1


def test_conflict_result_is_acked_and_recorded_as_a_local_permanent_failure() -> None:
    internal = FakeInternal()
    internal.program(
        "complete",
        InternalResponse(409, {"error": {"code": "conflict_result"}, "job_state": "completed"}),
    )
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert harness.local_permanent_failures.get("conflict_result") == 1


# --------------------------------------------------------------------------- #
# 4. failure classification and stall budget (sections 9/10)
# --------------------------------------------------------------------------- #


def test_classify_failure_splits_permanent_from_transient() -> None:
    for error_class in PERMANENT_ERROR_CLASSES:
        assert classify_failure(error_class) == "permanent", error_class
    for error_class in TRANSIENT_ERROR_CLASSES:
        assert classify_failure(error_class) == "transient", error_class
    # An unknown class is never silently permanent.
    assert classify_failure("something_new") == "transient"


def test_a_transient_backend_failure_is_reported_then_naked() -> None:
    internal = FakeInternal()
    internal.program(
        "fail",
        InternalResponse(200, {"action": "retry", "retryable": True, "job_state": None, "command_state": None}),
    )
    backend = RecordingBackend(error=BackendError("upstream_timeout", "upstream blip", retryable=True))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == NAKED
    assert outcome.detail == "upstream_timeout"
    assert delivery.naks and delivery.acks == 0
    assert internal.call_bodies("fail")[0]["error_class"] == "upstream_timeout"
    # The Worker reported the failure but did not invent a durable one.
    assert [entry["phase"] for entry in internal.statuses][-1] in {"idle", "error"}


def test_a_permanent_backend_failure_is_acked_after_the_server_settles_it() -> None:
    internal = FakeInternal()  # default fail -> accepted (durable)
    backend = RecordingBackend(error=BackendError("invalid_input", "unusable input"))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert outcome.detail == "invalid_input"
    assert delivery.acks == 1
    assert internal.call_bodies("fail")[0]["error_class"] == "invalid_input"
    assert harness.local_permanent_failures.get("invalid_input") == 1


def test_a_stalled_pipeline_is_terminated_best_effort_and_reported_transient() -> None:
    internal = FakeInternal()
    internal.program(
        "fail",
        InternalResponse(200, {"action": "retry", "retryable": True}),
    )
    backend = RecordingBackend(block_forever=True)
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(
        internal=internal,
        backend=backend,
        deliveries=[delivery],
        stall_timeout_seconds=0.15,
    )

    outcome = run(harness.run_once())

    assert outcome.action == NAKED
    assert outcome.detail == "pipeline_stalled"
    assert backend.cancelled is True
    assert backend.terminated == 1
    assert internal.call_bodies("fail")[0]["error_class"] == "pipeline_stalled"
    assert delivery.naks and delivery.acks == 0
    assert any(entry.get("error_class") == "pipeline_stalled" for entry in internal.statuses)


def test_a_stall_that_the_server_settles_permanently_is_acked() -> None:
    internal = FakeInternal()
    internal.program("fail", InternalResponse(200, {"action": "accepted", "job_state": "failed"}))
    backend = RecordingBackend(block_forever=True)
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery], stall_timeout_seconds=0.15)

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert delivery.acks == 1 and delivery.naks == []


# --------------------------------------------------------------------------- #
# 5. delivery exhaustion (section 9)
# --------------------------------------------------------------------------- #


def test_reaching_max_deliver_reports_exhaustion_and_acks_without_executing() -> None:
    internal = FakeInternal()
    internal.program("fail", InternalResponse(200, {"action": "accepted", "command_state": "exhausted"}))
    delivery = FakeDelivery(
        command_id=COMMAND_ID, payload=command_payload(), delivery_count=5, redelivered=True
    )
    harness, _, _, backend = build(internal=internal, deliveries=[delivery], max_deliver=5)

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert outcome.detail == "delivery_exhausted"
    assert backend.calls == 0
    assert internal.call_bodies("fail")[0]["error_class"] == "delivery_exhausted"
    assert delivery.acks == 1


def test_below_max_deliver_the_command_still_executes() -> None:
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload(), delivery_count=4, redelivered=True)
    harness, _, _, backend = build(deliveries=[delivery], max_deliver=5)
    assert run(harness.run_once()).action == ACKED
    assert backend.calls == 1


# --------------------------------------------------------------------------- #
# 6. source authorization refresh (section 7)
# --------------------------------------------------------------------------- #


def test_an_expired_grant_is_refreshed_before_execution() -> None:
    internal = FakeInternal(begin_source=expired_grant(), source_grant=future_grant(token="fresh"))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert internal.methods().count("source") == 1
    assert harness.source_refreshes == 1
    assert backend.calls == 1


def test_a_valid_grant_is_used_without_a_refresh() -> None:
    internal = FakeInternal(begin_source=future_grant())
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, deliveries=[delivery])

    run(harness.run_once())

    assert "source" not in internal.methods()
    assert harness.source_refreshes == 0


def test_a_missing_grant_is_fetched_from_the_source_route() -> None:
    internal = FakeInternal(begin_source=None, source_grant=future_grant(token="fetched"))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, deliveries=[delivery])

    assert run(harness.run_once()).action == ACKED
    assert internal.methods().count("source") == 1


def test_an_unrecoverable_source_becomes_a_permanent_failure() -> None:
    internal = FakeInternal(begin_source=None)
    for _ in range(3):
        internal.program("source", InternalResponse(409, {"error": {"code": "source_unavailable"}}))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert internal.call_bodies("fail")[0]["error_class"] == "source_unavailable"
    assert backend.calls == 0


def test_a_stale_attempt_during_source_refresh_holds_the_delivery() -> None:
    internal = FakeInternal(begin_source=None)
    for _ in range(3):
        internal.program("source", InternalResponse(409, {"error": {"code": "stale_attempt"}, "job_state": "processing"}))
    internal.program(
        "fail",
        InternalResponse(409, {"error": {"code": "stale_attempt"}, "job_state": "processing"}),
    )
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, backend = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == HELD
    assert delivery.acks == 0 and delivery.naks == []
    assert consumer.holds == ["stale_attempt"]
    assert backend.calls == 0


# --------------------------------------------------------------------------- #
# 7. progress observation, status heartbeat and lifecycle
# --------------------------------------------------------------------------- #


def test_backend_progress_is_forwarded_and_never_invented() -> None:
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, internal, _ = build(deliveries=[delivery])

    run(harness.run_once())

    values = [body["progress"] for body in internal.call_bodies("progress")]
    # The synthetic backend reports exactly its own segment boundaries; the
    # harness adds nothing and invents no percentage.
    assert values == [0.5, 1.0]


def test_start_reports_loading_then_idle_and_stop_closes_the_consumer() -> None:
    harness, consumer, internal, _ = build(deliveries=[])

    run(harness.start())
    assert consumer.started is True
    assert [entry["phase"] for entry in internal.statuses] == ["loading", "idle"]

    run(harness.stop())
    assert consumer.stopped is True


def test_run_forever_repeats_the_last_phase_as_an_idle_heartbeat() -> None:
    """A quiet Worker must remain live instead of becoming stale/offline."""
    harness, consumer, internal, _ = build(
        deliveries=[],
        status_interval_seconds=1.0,
    )
    moment = [0.0]
    stop = asyncio.Event()

    def clock() -> float:
        return moment[0]

    async def sleep(seconds: float) -> None:
        moment[0] += seconds
        if moment[0] >= 1.25:
            stop.set()

    harness._clock = clock
    harness._sleep = sleep

    async def drive() -> None:
        await harness.start()
        await harness.run_forever(stop_event=stop, fetch_timeout=5.0)
        await harness.stop()

    run(drive())

    assert consumer.started is True and consumer.stopped is True
    assert [entry["phase"] for entry in internal.statuses] == ["loading", "idle", "idle"]


def test_idle_exit_retires_the_process_after_the_threshold() -> None:
    harness, consumer, _, _ = build(
        deliveries=[],
        idle_exit_seconds=10.0,
        status_interval_seconds=5.0,
    )
    moment = [0.0]
    stop = asyncio.Event()

    harness._clock = lambda: moment[0]

    async def sleep(seconds: float) -> None:
        moment[0] += seconds

    harness._sleep = sleep

    async def drive() -> None:
        await harness.start()
        await harness.run_forever(stop_event=stop, fetch_timeout=1.0)

    run(drive())

    assert moment[0] >= 10.0
    assert consumer.started is True


def test_idle_exit_never_fires_while_active_or_paused() -> None:
    harness, _, _, _ = build(deliveries=[], idle_exit_seconds=1.0)
    harness._clock = lambda: 100.0
    harness._last_activity_at = 0.0

    harness.lifecycle.mark_active()
    assert harness._maybe_idle_exit() is False
    harness.lifecycle.mark_idle()

    harness._last_activity_at = 0.0
    harness.lifecycle.request_pause()
    assert harness._maybe_idle_exit() is False

    harness.lifecycle.request_resume()
    harness._last_activity_at = 0.0
    assert harness._maybe_idle_exit() is True


def test_idle_exit_is_disabled_by_default() -> None:
    harness, _, _, _ = build(deliveries=[])
    harness._clock = lambda: 10_000.0
    harness._last_activity_at = 0.0

    assert harness._maybe_idle_exit() is False


def test_run_forever_passes_only_positive_timeouts_to_the_consumer() -> None:
    consumer = StrictTimeoutConsumer()
    internal = FakeInternal()
    harness = WorkerHarness(
        config=config(status_interval_seconds=1.0),
        consumer=consumer,
        internal=internal,
        backend=RecordingBackend(),
    )
    moment = [0.0]
    stop = asyncio.Event()

    def clock() -> float:
        return moment[0]

    async def sleep(seconds: float) -> None:
        moment[0] += seconds
        if moment[0] >= 1.25:
            stop.set()

    harness._clock = clock
    harness._sleep = sleep

    async def drive() -> None:
        await harness.start()
        await harness.run_forever(stop_event=stop, fetch_timeout=5.0)

    run(drive())

    assert consumer.fetch_timeouts
    assert all(timeout is not None and timeout > 0.0 for timeout in consumer.fetch_timeouts)


def test_an_expired_fetch_window_uses_a_skip_sentinel_instead_of_zero_timeout() -> None:
    harness, _, _, _ = build(deliveries=[], status_interval_seconds=0.5)
    harness._started = True
    harness._last_status_at = 10.0
    harness._clock = lambda: 11.0

    assert harness._fetch_timeout_until_heartbeat(5.0) == 0.0
    assert harness._fetch_timeout_until_heartbeat(0.0) == 0.0


def test_quiet_poll_sleep_does_not_exceed_a_short_configured_cadence() -> None:
    interval = 0.0005
    harness, consumer, internal, _ = build(
        deliveries=[],
        status_interval_seconds=interval,
    )
    moment = [0.0]
    sleeps: list[float] = []
    stop = asyncio.Event()

    def clock() -> float:
        return moment[0]

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        moment[0] += seconds
        if moment[0] >= 0.0025:
            stop.set()

    harness._clock = clock
    harness._sleep = sleep

    async def drive() -> None:
        await harness.start()
        await harness.run_forever(stop_event=stop, fetch_timeout=5.0)

    run(drive())

    assert sleeps
    assert max(sleeps) <= interval
    assert len(internal.statuses) >= 4


def test_execution_heartbeat_does_not_use_a_tick_larger_than_status_cadence() -> None:
    interval = 0.0005
    harness, _, internal, _ = build(
        deliveries=[],
        status_interval_seconds=interval,
        stall_timeout_seconds=0.3,
    )
    moment = [0.0]
    status_times: list[tuple[str, float]] = []

    class ControlledPipeline:
        def __init__(self) -> None:
            self.ticks = 0

        def done(self) -> bool:
            return self.ticks >= 3

    pipeline = ControlledPipeline()

    def clock() -> float:
        return moment[0]

    async def sleep(seconds: float) -> None:
        moment[0] += seconds
        pipeline.ticks += 1

    original_status = internal.status

    async def timed_status(**kwargs: Any) -> InternalResponse:
        status_times.append((str(kwargs["phase"]), moment[0]))
        return await original_status(**kwargs)

    internal.status = timed_status  # type: ignore[method-assign]
    harness._clock = clock
    harness._sleep = sleep

    async def drive() -> None:
        await harness._pump(
            pipeline,
            delivery=FakeDelivery(command_id=COMMAND_ID, payload=command_payload()),
            attempt_id="att_" + "1" * 32,
            command_id=COMMAND_ID,
            activity={"at": 0.0},
            cancel_event=threading.Event(),
            progress_queue=deque(),
            progress_lock=threading.Lock(),
        )

    run(drive())

    working_times = [at for phase, at in status_times if phase == "working"]
    assert working_times
    assert working_times[0] <= interval


def test_status_heartbeat_preserves_an_error_observation_until_transition() -> None:
    harness, _, internal, _ = build(deliveries=[], status_interval_seconds=1.0)
    moment = [0.0]
    stop = asyncio.Event()

    def clock() -> float:
        return moment[0]

    async def sleep(seconds: float) -> None:
        moment[0] += seconds
        if moment[0] >= 1.25:
            stop.set()

    harness._clock = clock
    harness._sleep = sleep

    async def drive() -> None:
        await harness.start()
        await harness._report_status("error", error_class="pipeline_stalled")
        await harness.run_forever(stop_event=stop, fetch_timeout=5.0)

    run(drive())

    assert internal.statuses[-1]["phase"] == "error"
    assert internal.statuses[-1]["error_class"] == "pipeline_stalled"


def test_status_heartbeat_stops_repeating_error_after_a_lifecycle_transition() -> None:
    harness, _, internal, _ = build(deliveries=[], status_interval_seconds=1.0)
    moment = [0.0]

    def clock() -> float:
        return moment[0]

    harness._clock = clock

    async def drive() -> None:
        await harness.start()
        await harness._report_status("error", error_class="pipeline_stalled")
        moment[0] = 1.0
        await harness._maybe_report_status_heartbeat()
        await harness._report_status("working", current_command_id=COMMAND_ID)
        moment[0] = 2.0
        await harness._maybe_report_status_heartbeat()

    run(drive())

    assert [entry["phase"] for entry in internal.statuses] == [
        "loading",
        "idle",
        "error",
        "error",
        "working",
        "working",
    ]
    assert "error_class" not in internal.statuses[-1]


def test_status_heartbeat_refreshes_gpu_observations() -> None:
    backend = ObservationBackend(
        [
            {"vram_free_bytes": 100, "vram_total_bytes": 1000},
            {"vram_free_bytes": 90, "vram_total_bytes": 1000},
            {"vram_free_bytes": 80, "vram_total_bytes": 1000},
        ]
    )
    harness, _, internal, _ = build(
        backend=backend,
        deliveries=[],
        status_interval_seconds=1.0,
    )
    moment = [0.0]

    def clock() -> float:
        return moment[0]

    harness._clock = clock

    async def drive() -> None:
        await harness.start()
        moment[0] = 1.0
        await harness._maybe_report_status_heartbeat()

    run(drive())

    assert internal.statuses[-2]["gpu"] == {
        "vram_free_bytes": 90,
        "vram_total_bytes": 1000,
    }
    assert internal.statuses[-1]["gpu"] == {
        "vram_free_bytes": 80,
        "vram_total_bytes": 1000,
    }


def test_run_forever_stops_on_a_configuration_refusal() -> None:
    internal = FakeInternal()
    internal.program("begin", InternalResponse(401, {"error": {"code": "unauthorized"}}))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, consumer, _, _ = build(internal=internal, deliveries=[delivery, delivery])

    async def drive() -> None:
        stop = asyncio.Event()
        await harness.run_forever(stop_event=stop, fetch_timeout=0.01)

    run(drive())
    # It stopped after the first refusal instead of spinning on the second.
    assert len([name for name in internal.methods() if name == "begin"]) == 1


def test_recover_queries_the_durable_command_state() -> None:
    internal = FakeInternal()
    internal.program("command", InternalResponse(200, {"command_id": COMMAND_ID, "action": "skip"}))
    harness, _, _, _ = build(internal=internal, deliveries=[])

    response = run(harness.recover(COMMAND_ID))

    assert response.body["action"] == "skip"


# --------------------------------------------------------------------------- #
# 8. the synthetic backend through the harness
# --------------------------------------------------------------------------- #


def test_begin_options_reach_the_backend_request_intact() -> None:
    """B10-R1-01: the Job's own speaker bounds survive begin -> BackendRequest.

    The public API always accepted ``min_speakers``/``max_speakers``; before this
    fix the numbers never reached the backend, so the client was silently
    ignored. The bounds now travel on the begin response's additive ``options``
    object (the broker command body stays routing metadata only) and the backend
    request carries exactly the numbers the Job named.
    """
    recorded: list[BackendRequest] = []
    backend = RecordingBackend(SyntheticBackend(diarization=True), on_call=recorded.append)
    internal = FakeInternal(
        begin_options={
            "diarize": True,
            "min_speakers": 3,
            "max_speakers": 3,
            "model": "synthetic-v1",
            "language": "zh",
        }
    )
    delivery = FakeDelivery(
        command_id=COMMAND_ID,
        payload=command_payload(required_capabilities=["diarization"]),
    )
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    assert run(harness.run_once()).action == ACKED
    assert len(recorded) == 1
    assert recorded[0].min_speakers == 3
    assert recorded[0].max_speakers == 3
    assert recorded[0].diarize is True


def test_a_begin_response_without_options_keeps_the_pre_fix_behaviour() -> None:
    """An old Server omits ``options``; the Worker must behave exactly as before.

    This is the backward-compatibility half of the additive field: no bounds, and
    diarization still derived from the command's capability requirement.
    """
    recorded: list[BackendRequest] = []
    backend = RecordingBackend(SyntheticBackend(diarization=True), on_call=recorded.append)
    internal = FakeInternal()  # no options: an old Server
    delivery = FakeDelivery(
        command_id=COMMAND_ID,
        payload=command_payload(required_capabilities=["diarization"]),
    )
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    assert run(harness.run_once()).action == ACKED
    assert recorded[0].min_speakers is None
    assert recorded[0].max_speakers is None
    assert recorded[0].diarize is True


def test_a_job_that_asked_for_no_diarization_carries_no_speaker_bounds() -> None:
    """``diarize=false`` with no bounds: no capability, no numbers, no speakers."""
    recorded: list[BackendRequest] = []
    backend = RecordingBackend(SyntheticBackend(diarization=True), on_call=recorded.append)
    internal = FakeInternal(
        begin_options={"diarize": False, "min_speakers": None, "max_speakers": None}
    )
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    assert run(harness.run_once()).action == ACKED
    assert recorded[0].diarize is False
    assert recorded[0].min_speakers is None
    assert recorded[0].max_speakers is None


def test_malformed_begin_options_degrade_to_the_worker_fallback() -> None:
    """A non-integer bound is treated as absent, never coerced or invented."""
    recorded: list[BackendRequest] = []
    backend = RecordingBackend(SyntheticBackend(diarization=True), on_call=recorded.append)
    internal = FakeInternal(
        begin_options={"diarize": True, "min_speakers": "3", "max_speakers": True}
    )
    delivery = FakeDelivery(
        command_id=COMMAND_ID,
        payload=command_payload(required_capabilities=["diarization"]),
    )
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    assert run(harness.run_once()).action == ACKED
    assert recorded[0].min_speakers is None
    assert recorded[0].max_speakers is None


def test_the_committed_document_is_the_canonical_shape_with_no_fabricated_timing() -> None:
    recorded: list[BackendRequest] = []
    backend = RecordingBackend(SyntheticBackend(diarization=True), on_call=recorded.append)
    internal = FakeInternal()
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload(required_capabilities=["diarization"]))
    harness, _, _, _ = build(internal=internal, backend=backend, deliveries=[delivery])

    assert run(harness.run_once()).action == ACKED

    completed = [body for name, body in internal.calls if name == "complete"]
    assert completed[0]["inline"] is True
    # Re-run the backend here to inspect the document it produced (the fake
    # client keeps only the decision, not the payload).
    document = SyntheticBackend(diarization=True).transcribe(
        recorded[0], cancel=lambda: False, progress=lambda value: None
    )
    normalized = c.validate_canonical_result(document)
    assert normalized["backend"] == "synthetic"
    assert normalized["alignment_precision"] == "none"
    assert all(segment.get("start") is None and segment.get("end") is None for segment in normalized["segments"])
    assert normalized["segments"][0]["speaker"] == "SYNTHETIC_SPEAKER_00"


def test_a_result_larger_than_the_inline_budget_takes_the_artifact_path() -> None:
    internal = FakeInternal()
    internal.program("complete", InternalResponse(413, {"error": {"code": "invalid_payload"}}))
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, _, _ = build(internal=internal, deliveries=[delivery])

    outcome = run(harness.run_once())

    assert outcome.action == ACKED
    assert internal.methods().count("upload_result") == 1
    assert [body["inline"] for body in internal.call_bodies("complete")] == [True, False]
