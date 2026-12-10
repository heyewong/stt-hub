"""J4 integration slice: real isolated broker + real Server process + synthetic backend.

This is the gate the execution plan asks for: *"真实隔离broker + synthetic backend +
Server进程"* (J4). Nothing is faked except the model itself - the Worker harness
talks to a real ``nats-server`` (pinned image, per-test volume, dynamic loopback
port) through the real J3 ``TaskConsumer``, and to a real ``uvicorn`` Server
subprocess through the real ``HttpInternalClient``. The backend is the
deterministic synthetic one (no GPU, no model quality claim).

Every scenario runs inside **one** event loop (one ``asyncio.run`` per test):
the broker client and the HTTP client are bound to the loop they were created
on, exactly as a real Worker process would be.

Covered slices (execution-plan J4 / acceptance B05/B07/B08):

* execute -> complete -> ACK, with the durable result on disk;
* the Worker status heartbeat landing in ``worker_observations``;
* source-authorization expiry and refresh;
* Worker crash takeover (a new incarnation supersedes the old attempt);
* Server outage: NAK while unreachable, recovery and ACK after restart;
* a command whose result is already committed being redelivered: ``begin`` skips
  and the **backend is not called again** (asserted with a call counter);
* a late result after a cancel cannot overwrite the terminal state;
* a stale (superseded) attempt cannot overwrite an accepted result;
* the broker ACK-wait renewal keeps a slow pipeline alive (no redelivery);
* a stalled pipeline is reported transiently and the delivery is redelivered.

Docker or the pinned image being unavailable makes these tests **skip** (never
fail), exactly like the J3 broker gate. Nothing here reaches a remote host, uses
a real credential or prints a payload, URL or transcript body.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path
from typing import Any

import pytest

from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server import jetstream as js
from stt_hub.server.db import Database
from stt_hub.worker.backends import BackendError, SyntheticBackend
from stt_hub.worker.client import HttpInternalClient
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import ACKED, NAKED, NOOP, WorkerHarness

from nats_broker import NatsBroker  # noqa: E402 - tests/ is on sys.path
from server_process import (  # noqa: E402 - tests/ is on sys.path
    CLIENT_ID,
    WORKER_ID,
    WORKER_TOKEN,
    ServerProcess,
)
from worker.fakes import RecordingBackend  # noqa: E402 - tests/ is on sys.path

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"
INCARNATION_A = "inc_" + "a" * 32
INCARNATION_B = "inc_" + "b" * 32

pytestmark = pytest.mark.loopback


def stream_config(broker: NatsBroker, **overrides: Any) -> js.JetStreamConfig:
    values: dict[str, Any] = {
        "url": broker.url,
        "stream": "STT_TASKS",
        "consumer": "stt-worker",
        "subject": "stt.tasks.command",
        "max_bytes": 8_388_608,
        "max_msgs": 1000,
        "max_age_seconds": 3600.0,
        "duplicate_window_seconds": 0.5,
        "max_deliver": 5,
        "ack_wait_seconds": 5.0,
        "nak_delay_seconds": 0.1,
        "publish_timeout_seconds": 5.0,
        "connect_timeout_seconds": 10.0,
    }
    values.update(overrides)
    return js.JetStreamConfig(**values)


@pytest.fixture()
def local_db(tmp_path: Path):
    """A test-side connection to the same SQLite file the Server uses.

    Opened (and migrated) before the Server subprocess starts, so provisioning a
    command is a single-writer operation and the Server only ever reads what is
    already durable. Reads during the test are WAL reads of committed state.
    """
    database = Database(tmp_path / "server.sqlite3", migrations_dir=MIGRATIONS_DIR)
    database.ensure_client(CLIENT_ID, "0" * 64)
    try:
        yield database
    finally:
        database.close()


def provision(
    database: Database,
    *,
    required_capabilities: list[str] | None = None,
    source_locator: str = '{"kind": "file", "key": "inputs/placeholder.bin"}',
    diarize: bool = False,
    min_speakers: int | None = None,
    max_speakers: int | None = None,
    language: str | None = None,
) -> tuple[str, str, bytes]:
    """Create a command, move the Job to ``submitting`` and return its payload.

    ``submitting`` is the state the publisher's claim+puback produces; the publish
    itself is done directly through the transport (no second Server writer), and
    ``begin`` performs the documented ``pending`` -> ``sent`` backfill when it
    observes the real delivery.
    """
    command_id = es.new_command_id()
    job_id = "tr_" + uuid.uuid4().hex
    payload = es.command_payload_json(
        command_id=command_id,
        job_id=job_id,
        source_type="upload",
        required_capabilities=required_capabilities or [],
        model="synthetic-v1",
    )
    es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=source_locator,
        model="synthetic-v1",
        outbox_payload_json=payload,
        required_capabilities=required_capabilities or [],
        job_id=job_id,
        command_id=command_id,
        size_bytes=2048,
        diarize=diarize,
        min_speakers=min_speakers,
        max_speakers=max_speakers,
        language=language,
    )
    database.set_status(job_id, "submitting")
    return command_id, job_id, payload.encode("utf-8")


async def publish(config: js.JetStreamConfig, command_id: str, payload: bytes) -> None:
    transport = js.NatsTaskTransport(config)
    try:
        await transport.connect()
        await transport.ensure_stream()
        await transport.ensure_consumer()
        outcome = await transport.publish_command(command_id=command_id, payload=payload)
        assert outcome.status == js.PUBLISHED, outcome
    finally:
        await transport.close()


async def consumer_state(config: js.JetStreamConfig) -> dict[str, Any]:
    transport = js.NatsTaskTransport(config)
    try:
        await transport.connect()
        return await transport.consumer_state()
    finally:
        await transport.close()


def worker_config(
    server: ServerProcess,
    broker: NatsBroker,
    *,
    incarnation: str = INCARNATION_A,
    stall_timeout_seconds: float = 30.0,
    ack_wait_seconds: float = 5.0,
    max_deliver: int = 5,
    source_refresh_margin_seconds: float = 0.0,
) -> WorkerConfig:
    return WorkerConfig(
        worker_id=WORKER_ID,
        worker_token=WORKER_TOKEN,
        server_url=server.base_url,
        nats_url=broker.url,
        incarnation=incarnation,
        stall_timeout_seconds=stall_timeout_seconds,
        status_interval_seconds=1.0,
        ack_wait_seconds=ack_wait_seconds,
        max_deliver=max_deliver,
        source_refresh_margin_seconds=source_refresh_margin_seconds,
    )


class WorkerSession:
    """A Worker built from the real transport/client/backend, inside one loop."""

    def __init__(
        self,
        *,
        config: WorkerConfig,
        stream: js.JetStreamConfig,
        backend: Any,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.config = config
        self.stream = stream
        self.transport = js.NatsTaskTransport(stream)
        self.consumer = js.TaskConsumer(self.transport, stream)
        self.internal = HttpInternalClient(
            base_url=config.server_url,
            worker_id=config.worker_id,
            worker_token=config.worker_token,
            timeout_seconds=timeout_seconds,
        )
        self.backend = backend
        self.harness = WorkerHarness(
            config=config,
            consumer=self.consumer,
            internal=self.internal,
            backend=backend,
            max_deliver=stream.max_deliver,
        )

    async def start(self) -> "WorkerSession":
        await self.harness.start()
        return self

    async def stop(self) -> None:
        await self.harness.stop()

    async def __aenter__(self) -> "WorkerSession":
        return await self.start()

    async def __aexit__(self, *exc_info: object) -> None:
        await self.stop()

    async def handle(self, *, attempts: int = 20, timeout: float = 1.0) -> Any:
        """Poll like a real Worker until one delivery has been handled."""
        outcome = None
        for _ in range(attempts):
            outcome = await self.harness.run_once(fetch_timeout=timeout)
            if outcome.action != NOOP:
                return outcome
        return outcome

    async def fetch_quietly(self, *, timeout: float = 0.4) -> Any:
        return await self.harness.run_once(fetch_timeout=timeout)


def internal_client(server: ServerProcess) -> HttpInternalClient:
    return HttpInternalClient(
        base_url=server.base_url,
        worker_id=WORKER_ID,
        worker_token=WORKER_TOKEN,
        timeout_seconds=10.0,
    )


async def begin_directly(
    server: ServerProcess,
    config: js.JetStreamConfig,
    *,
    command_id: str,
    job_id: str,
    incarnation: str,
    delivery_count: int = 1,
) -> str:
    client = internal_client(server)
    try:
        response = await client.begin(
            command_id=command_id,
            job_id=job_id,
            incarnation=incarnation,
            start_request_id="sr_" + uuid.uuid4().hex,
            capabilities={"word_timestamps": False, "diarization": True, "models": ["synthetic-v1"]},
            broker={
                "stream": config.stream,
                "consumer": config.consumer,
                "delivery_count": delivery_count,
                "redelivered": delivery_count > 1,
            },
        )
        assert response.ok, response.safe_summary()
        return response.body["attempt_id"]
    finally:
        await client.aclose()


async def complete_directly(server: ServerProcess, attempt_id: str, text: str) -> Any:
    client = internal_client(server)
    try:
        return await client.complete(
            attempt_id,
            result={
                "text": text,
                "language": "und",
                "segments": [{"text": text, "start": None, "end": None, "speaker": None}],
                "alignment_precision": "none",
                "backend": "synthetic",
                "model": "synthetic-v1",
                "schema_version": "1",
            },
        )
    finally:
        await client.aclose()


# --------------------------------------------------------------------------- #
# 1. end-to-end execution
# --------------------------------------------------------------------------- #


def test_a_published_command_is_executed_and_completed_end_to_end(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> Any:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker),
            stream=config,
            backend=RecordingBackend(SyntheticBackend()),
        ) as session:
            return await session.handle()

    outcome = asyncio.run(scenario())

    assert outcome.action == ACKED, outcome
    assert outcome.detail == "accepted"
    job = local_db.get_job(job_id)
    assert job["status"] == "completed"
    assert job["result_sha256"]
    assert es.read_command(local_db, command_id)["state"] == "satisfied"
    artifacts = [
        row for row in es.list_artifacts(local_db.connection, job_id) if row["state"] == "committed"
    ]
    assert len(artifacts) == 1
    file_store = es.ResultFileStore(server.storage_root)
    assert file_store.exists(artifacts[0]["storage_locator_json"], expected_sha256=job["result_sha256"])
    document = json.loads(
        file_store.read(artifacts[0]["storage_locator_json"], expected_sha256=job["result_sha256"])
    )
    assert document["backend"] == "synthetic"
    assert document["alignment_precision"] == "none"
    # The canonical validator keeps unknown timing *missing* (never 0), so the
    # stored document has no fabricated offset at all.
    assert all(segment.get("start") is None for segment in document["segments"])
    assert asyncio.run(consumer_state(config)).get("num_pending") == 0


def test_the_jobs_speaker_bounds_reach_the_backend_end_to_end(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    """B10-R1-01 across the real HTTP + broker boundary.

    A Job that asked for exactly three speakers is published on the real broker;
    the real Worker harness authenticates against the real Server, gets the
    numeric bounds on the begin response's additive ``options`` object, and hands
    them to the backend. Before the fix the numbers stopped at the Server and the
    backend saw only the command's ``required_capabilities``.
    """
    command_id, job_id, payload = provision(
        local_db,
        required_capabilities=["diarization"],
        diarize=True,
        min_speakers=3,
        max_speakers=3,
        language="zh",
    )
    config = stream_config(nats_broker)
    server = start_server()
    recorded: list[Any] = []

    async def scenario() -> Any:
        await publish(config, command_id, payload)
        backend = RecordingBackend(SyntheticBackend(diarization=True), on_call=recorded.append)
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            return await session.handle()

    outcome = asyncio.run(scenario())

    assert outcome.action == ACKED, outcome
    assert len(recorded) == 1
    assert recorded[0].min_speakers == 3
    assert recorded[0].max_speakers == 3
    assert recorded[0].diarize is True
    assert recorded[0].language == "zh"
    assert local_db.get_job(job_id)["status"] == "completed"


def test_the_worker_status_heartbeat_lands_in_worker_observations(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> Any:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=RecordingBackend()
        ) as session:
            return await session.handle()

    assert asyncio.run(scenario()).action == ACKED

    observation = es.get_worker_observation(local_db.connection, WORKER_ID)
    assert observation is not None
    assert observation["incarnation"] == INCARNATION_A
    assert observation["last_seen_at"]
    assert observation["phase"] in {"loading", "idle", "working"}
    # Status is observation only: the Job reached `completed` through the result
    # commit, not through a heartbeat.
    assert local_db.get_job(job_id)["status"] == "completed"


# --------------------------------------------------------------------------- #
# 2. source authorization expiry and refresh
# --------------------------------------------------------------------------- #


def test_an_expired_source_grant_is_refreshed_against_the_real_server(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    # A one-second grant plus a Worker that refreshes anything with less than
    # five seconds left: the first grant is always "about to expire", so the
    # refresh path is what executes.
    server = start_server(source_grant_ttl_seconds=1)

    async def scenario() -> tuple[Any, int]:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker, source_refresh_margin_seconds=5.0),
            stream=config,
            backend=RecordingBackend(),
        ) as session:
            outcome = await session.handle()
            return outcome, session.harness.source_refreshes

    outcome, refreshes = asyncio.run(scenario())
    assert outcome.action == ACKED
    assert refreshes >= 1
    assert local_db.get_job(job_id)["status"] == "completed"


# --------------------------------------------------------------------------- #
# 3. crash takeover: a new incarnation supersedes
# --------------------------------------------------------------------------- #


def test_a_new_incarnation_supersedes_a_crashed_worker_and_completes(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> tuple[Any, Any]:
        await publish(config, command_id, payload)
        # The first Worker begins and "crashes": its backend fails transiently,
        # so the delivery is NAKed and its attempt stays active.
        async with WorkerSession(
            config=worker_config(server, nats_broker, incarnation=INCARNATION_A),
            stream=config,
            backend=RecordingBackend(
                error=BackendError("upstream_timeout", "blip", retryable=True)
            ),
        ) as crashed:
            first = await crashed.handle()
        # The restarted Worker has a NEW incarnation, so begin must supersede.
        async with WorkerSession(
            config=worker_config(server, nats_broker, incarnation=INCARNATION_B),
            stream=config,
            backend=RecordingBackend(),
        ) as restarted:
            second = await restarted.handle()
        return first, second

    first, second = asyncio.run(scenario())
    assert first.action == NAKED
    assert second.action == ACKED

    history = es.read_attempt_history(local_db, command_id)
    assert len(history) == 2
    by_state = {row["state"]: row for row in history}
    assert set(by_state) == {"superseded", "done"}
    assert by_state["superseded"]["incarnation"] == INCARNATION_A
    assert by_state["done"]["incarnation"] == INCARNATION_B
    assert local_db.get_job(job_id)["status"] == "completed"


def test_a_nak_after_a_successful_begin_redelivers_under_the_same_incarnation(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    """The 2026-12-10 incident shape: begin 200, then NAK, then redelivery.

    The Worker generates a fresh ``start_request_id`` for every begin, so the
    redelivery must not be rejected as ``start_request_id_reused_for_other_command``.
    The active attempt from the first delivery is superseded by rule 4.
    """
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> tuple[Any, Any]:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker, incarnation=INCARNATION_A),
            stream=config,
            backend=RecordingBackend(
                error=BackendError("upstream_timeout", "blip", retryable=True)
            ),
        ) as first_session:
            first = await first_session.handle()
        # Same incarnation: this is a redelivery, not a restart.
        async with WorkerSession(
            config=worker_config(server, nats_broker, incarnation=INCARNATION_A),
            stream=config,
            backend=RecordingBackend(),
        ) as second_session:
            second = await second_session.handle()
        return first, second

    first, second = asyncio.run(scenario())
    assert first.action == NAKED
    assert second.action == ACKED

    history = es.read_attempt_history(local_db, command_id)
    assert len(history) == 2, history
    assert {row["state"] for row in history} == {"superseded", "done"}
    assert {row["incarnation"] for row in history} == {INCARNATION_A}
    assert local_db.get_job(job_id)["status"] == "completed"


# --------------------------------------------------------------------------- #
# 4. Server outage: NAK, then recovery
# --------------------------------------------------------------------------- #


def test_server_outage_naks_the_delivery_and_recovery_acks_it(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()
    backend = RecordingBackend()

    async def scenario() -> tuple[Any, Any]:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            server.stop()
            down = await session.handle()
            server.start()
            recovered = await session.handle()
            return down, recovered

    down, recovered = asyncio.run(scenario())
    assert down.action == NAKED
    # A refused connection is `server_unreachable`; an intermediary that answers
    # for the dead origin (some loopback sandboxes do) is `server_error`. Both
    # map to the same protocol action - NAK+delay, never ACK - which is the
    # property under test.
    assert down.detail in {"server_unreachable", "server_error"}, down
    assert recovered.action == ACKED
    assert backend.calls == 1
    assert local_db.get_job(job_id)["status"] == "completed"


# --------------------------------------------------------------------------- #
# 5. committed-but-redelivered must not call the backend again (section 8)
# --------------------------------------------------------------------------- #


def test_a_redelivered_command_with_a_committed_result_skips_the_backend(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    # A short dedup window so the second publish is genuinely a new broker
    # message (the "outside the window" duplicate case), not a dedup drop.
    config = stream_config(nats_broker, duplicate_window_seconds=0.2)
    server = start_server()
    backend = RecordingBackend()

    async def scenario() -> tuple[Any, Any]:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            first = await session.handle()
            await asyncio.sleep(0.35)
            await publish(config, command_id, payload)
            second = await session.handle()
            return first, second

    first, second = asyncio.run(scenario())
    assert first.action == ACKED
    assert second.action == ACKED
    assert second.detail == "skip"
    assert backend.calls == 1, "the backend must not run again for a committed command"
    assert local_db.get_job(job_id)["status"] == "completed"


def test_an_explicit_duplicate_complete_is_already_accepted(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> Any:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=RecordingBackend()
        ) as session:
            assert (await session.handle()).action == ACKED
        client = internal_client(server)
        try:
            begin = await client.begin(
                command_id=command_id,
                job_id=job_id,
                incarnation=INCARNATION_A,
                start_request_id="sr_" + uuid.uuid4().hex,
                capabilities={"word_timestamps": False, "diarization": True, "models": ["synthetic-v1"]},
                broker={
                    "stream": config.stream,
                    "consumer": config.consumer,
                    "delivery_count": 2,
                    "redelivered": True,
                },
            )
            assert begin.body["action"] == "skip"
            return await client.command(command_id)
        finally:
            await client.aclose()

    recovery = asyncio.run(scenario())
    assert recovery.body["action"] == "skip"
    assert recovery.body["accepted_result"]["sha256"] == local_db.get_job(job_id)["result_sha256"]


# --------------------------------------------------------------------------- #
# 6. cancellation and stale attempts
# --------------------------------------------------------------------------- #


def test_a_late_result_after_a_cancel_does_not_overwrite_the_terminal_state(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> Any:
        await publish(config, command_id, payload)
        attempt_id = await begin_directly(
            server, config, command_id=command_id, job_id=job_id, incarnation=INCARNATION_A
        )
        local_db.cancel_job(job_id)
        return await complete_directly(server, attempt_id, "late placeholder body")

    response = asyncio.run(scenario())
    assert response.status == 409
    assert response.code in {"terminal_job", "conflict_result"}
    assert local_db.get_job(job_id)["status"] == "cancelled"
    assert local_db.get_job(job_id)["result_sha256"] is None
    assert es.list_artifacts(local_db.connection, job_id) == []


def test_a_queued_cancel_prevents_begin_and_the_delivery_is_acked(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    local_db.cancel_job(job_id)
    config = stream_config(nats_broker)
    server = start_server()
    backend = RecordingBackend()

    async def scenario() -> Any:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            return await session.handle()

    outcome = asyncio.run(scenario())
    assert outcome.action == ACKED
    assert outcome.detail == "skip"
    assert backend.calls == 0
    assert es.read_attempt_history(local_db, command_id) == []
    assert local_db.get_job(job_id)["status"] == "cancelled"


def test_a_stale_attempt_cannot_overwrite_an_accepted_result(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()

    async def scenario() -> tuple[str, str, Any, Any]:
        await publish(config, command_id, payload)
        old_attempt = await begin_directly(
            server, config, command_id=command_id, job_id=job_id, incarnation=INCARNATION_A
        )
        new_attempt = await begin_directly(
            server, config, command_id=command_id, job_id=job_id, incarnation=INCARNATION_B
        )
        accepted = await complete_directly(server, new_attempt, "accepted placeholder body")
        late = await complete_directly(server, old_attempt, "stale placeholder body")
        return old_attempt, new_attempt, accepted, late

    old_attempt, new_attempt, accepted, late = asyncio.run(scenario())
    assert old_attempt != new_attempt
    assert accepted.status == 200
    digest = local_db.get_job(job_id)["result_sha256"]
    assert digest
    assert late.status == 409
    assert late.code in {"stale_attempt", "conflict_result", "terminal_job"}
    assert local_db.get_job(job_id)["result_sha256"] == digest


# --------------------------------------------------------------------------- #
# 7. ACK-wait renewal and the bounded stall
# --------------------------------------------------------------------------- #


def test_ack_wait_renewal_keeps_a_slow_pipeline_alive(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    # The pipeline takes longer than the broker's ACK-wait window; the Worker's
    # in-progress renewal is the only reason the message is not redelivered.
    config = stream_config(nats_broker, ack_wait_seconds=2.0)
    server = start_server()
    backend = RecordingBackend(SyntheticBackend(step_delay_seconds=1.3))

    async def scenario() -> tuple[Any, Any, int]:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker, ack_wait_seconds=2.0),
            stream=config,
            backend=backend,
        ) as session:
            outcome = await session.handle()
            renewals = session.consumer.metrics.renewed
            # Nothing was redelivered while the pipeline ran: a further fetch is
            # empty, so the ACK removed the only delivery.
            quiet = await session.fetch_quietly(timeout=0.4)
            return outcome, quiet, renewals

    outcome, quiet, renewals = asyncio.run(scenario())
    assert outcome.action == ACKED
    assert renewals >= 1
    assert quiet.action == NOOP
    assert local_db.get_job(job_id)["status"] == "completed"


def test_a_stalled_pipeline_is_reported_transiently_and_the_delivery_returns(
    nats_broker: NatsBroker, start_server: Any, local_db: Database
) -> None:
    command_id, job_id, payload = provision(local_db)
    config = stream_config(nats_broker)
    server = start_server()
    backend = RecordingBackend(block_forever=True)

    async def scenario() -> tuple[Any, Any]:
        await publish(config, command_id, payload)
        async with WorkerSession(
            config=worker_config(server, nats_broker, stall_timeout_seconds=0.4),
            stream=config,
            backend=backend,
        ) as session:
            first = await session.handle()
            # The NAK returned the delivery: the next fetch gets it again, and
            # the Worker stalls a second time (bounded by MaxDeliver).
            second = await session.handle()
            return first, second

    first, second = asyncio.run(scenario())

    # Transient: nothing durable changed.
    assert first.action == NAKED
    assert first.detail == "pipeline_stalled"
    assert backend.cancelled is True
    assert local_db.get_job(job_id)["status"] == "processing"
    assert es.read_command(local_db, command_id)["state"] == "sent"
    # Select by state, not by position: attempt timestamps have second
    # resolution, so two attempts created inside the same second are not ordered
    # chronologically by ``created_at`` alone (a J7 ordering consideration).
    active = [row for row in es.read_attempt_history(local_db, command_id) if row["state"] == "active"]
    assert len(active) == 1
    observation = es.get_worker_observation(local_db.connection, WORKER_ID)
    assert observation["phase"] == "error"
    assert observation["error_class"] == "pipeline_stalled"

    assert second.action == NAKED
    assert backend.calls == 2
