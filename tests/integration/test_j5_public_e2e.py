"""J5 end-to-end: public create -> real publisher -> real broker -> Worker -> public result.

This is the gate the J5 brief asks for: **from public create all the way to public
result**, with nothing faked except the model itself.

* the Server is a real ``uvicorn`` subprocess running the real application, with
  ``STT_HUB_JS_PUBLISHER_ENABLED=true`` and a real broker URL - so the *production*
  outbox consumer is what publishes;
* the broker is a real isolated ``nats-server`` (pinned image, per-test volume,
  dynamic loopback port);
* the Worker is the real J4 harness over the real J3 transport and the real
  internal HTTP client, with a deterministic backend that really consumes the
  authorized source bytes;
* results are read back through the **public** ``/result`` and ``/artifact/*``
  routes, with the recorded hash checked.

The legacy Nyralei dispatcher is never started (the entrypoint does not start it)
and never appears in these tests: the new chain is proven on its own.

A separate slice asserts the cutover facts themselves: only ``kind='command'`` is
written, a residual ``submit`` row is never published or consumed, and the
dual-consumer combination is refused.

Docker or the pinned image being unavailable makes these tests **skip** (never
fail), exactly like the J3/J4 broker gates. Nothing reaches a remote host, uses a
real credential, or prints a payload, URL or transcript body.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server import jetstream as js
from stt_hub.server.db import Database
from stt_hub.worker.backends import (
    BackendCapabilities,
    BackendRequest,
    SyntheticBackend,
)
from stt_hub.worker.client import HttpInternalClient
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import ACKED, NOOP, WorkerHarness

from nats_broker import NatsBroker  # noqa: E402 - tests/ is on sys.path
from server_process import (  # noqa: E402 - tests/ is on sys.path
    CLIENT_ID,
    CLIENT_TOKEN,
    ServerProcess,
)

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"
INCARNATION = "inc_" + "5" * 32
AUDIO = b"RIFF" + bytes(range(64)) * 8
pytestmark = pytest.mark.loopback


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #


def server_settings(tmp_path: Path, broker: NatsBroker) -> Any:
    """The Server settings the subprocess will use, built from the *same* env.

    The deployment declares the stream/consumer contract once
    (``Settings.jetstream_config``); the test side must speak the identical
    contract or the Server's stream declaration is rejected by the client. Reading
    the settings from ``server_env`` is how the two sides are kept in lock-step
    instead of duplicating constants here.
    """
    from stt_hub.config import Settings

    from server_process import server_env  # noqa: E402 - tests/ is on sys.path

    return Settings.from_env(
        server_env(
            db_path=tmp_path / "server.sqlite3",
            storage_root=tmp_path / "storage",
            port=1,
            nats_url=broker.url,
            publish_interval_seconds=0.2,
        )
    )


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


def worker_config(server: ServerProcess, broker: NatsBroker) -> WorkerConfig:
    return WorkerConfig(
        worker_id="w1",
        worker_token="placeholder-worker-token",
        server_url=server.base_url,
        nats_url=broker.url,
        incarnation=INCARNATION,
        stall_timeout_seconds=30.0,
        status_interval_seconds=1.0,
        ack_wait_seconds=5.0,
        max_deliver=5,
    )


class SourceReadingBackend:
    """A source-requiring backend that records the bytes the Worker fetched.

    It is honest about its capabilities (it is the synthetic backend underneath)
    and it is the *only* thing in this slice that is not a production component:
    a real GPU backend (J6) is the same interface. It fetches the media through
    the real ``source`` grant the Server issued, which is what this slice proves.
    """

    def __init__(self) -> None:
        self.inner = SyntheticBackend()
        self.fetches: list[bytes | None] = []
        self.requests: list[BackendRequest] = []

    @property
    def requires_source(self) -> bool:
        return True

    @property
    def capabilities(self) -> BackendCapabilities:
        return self.inner.capabilities

    def transcribe(self, request: BackendRequest, **kwargs: Any) -> dict[str, Any]:
        self.requests.append(request)
        self.fetches.append(request.media)
        return self.inner.transcribe(request, **kwargs)


class WorkerSession:
    """The real Worker stack inside one event loop, with a source fetcher."""

    def __init__(
        self,
        *,
        config: WorkerConfig,
        stream: js.JetStreamConfig,
        backend: Any,
        fetch_source: bool = True,
    ) -> None:
        self.config = config
        self.stream = stream
        self.transport = js.NatsTaskTransport(stream)
        self.consumer = js.TaskConsumer(self.transport, stream)
        self.internal = HttpInternalClient(
            base_url=config.server_url,
            worker_id=config.worker_id,
            worker_token=config.worker_token,
            timeout_seconds=10.0,
        )
        self.backend = backend
        self.harness = WorkerHarness(
            config=config,
            consumer=self.consumer,
            internal=self.internal,
            backend=backend,
            max_deliver=stream.max_deliver,
            source_fetcher=self.internal.fetch_source if fetch_source else None,
        )

    async def __aenter__(self) -> "WorkerSession":
        await self.harness.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.harness.stop()

    async def handle(self, *, attempts: int = 40, timeout: float = 1.0) -> Any:
        outcome = None
        for _ in range(attempts):
            outcome = await self.harness.run_once(fetch_timeout=timeout)
            if outcome.action != NOOP:
                return outcome
        return outcome

    async def quiet(self, *, timeout: float = 0.4) -> Any:
        return await self.harness.run_once(fetch_timeout=timeout)


def auth() -> dict[str, str]:
    return {"Authorization": f"Bearer {CLIENT_TOKEN}"}


def create_upload(
    server: ServerProcess,
    *,
    key: str | None = None,
    data: dict[str, str] | None = None,
    payload: bytes = AUDIO,
    filename: str = "sample.wav",
) -> httpx.Response:
    headers = dict(auth())
    if key is not None:
        headers["Idempotency-Key"] = key
    return httpx.post(
        f"{server.base_url}/v1/transcriptions",
        headers=headers,
        files={"file": (filename, payload, "audio/wav")},
        data=data or {},
        timeout=30.0,
        trust_env=False,
    )


def create_speech_upload(
    server: ServerProcess,
    *,
    key: str | None = None,
    data: dict[str, str] | None = None,
    payload: bytes = AUDIO,
    filename: str = "sample.wav",
) -> httpx.Response:
    """J10 sync profile request, kept beside the canonical upload helper."""
    headers = dict(auth())
    if key is not None:
        headers["Idempotency-Key"] = key
    return httpx.post(
        f"{server.base_url}/v1/speech_to_text",
        headers=headers,
        files={"file": (filename, payload, "audio/wav")},
        data={"model": "synthetic-v1", **(data or {})},
        timeout=30.0,
        trust_env=False,
    )


async def create_speech_upload_async(
    server: ServerProcess,
    *,
    key: str | None = None,
    data: dict[str, str] | None = None,
    payload: bytes = AUDIO,
    filename: str = "sample.wav",
) -> httpx.Response:
    """Async variant so the loopback hatch remains on the test thread."""
    headers = dict(auth())
    if key is not None:
        headers["Idempotency-Key"] = key
    async with httpx.AsyncClient(timeout=30.0, trust_env=False) as client:
        return await client.post(
            f"{server.base_url}/v1/speech_to_text",
            headers=headers,
            files={"file": (filename, payload, "audio/wav")},
            data={"model": "synthetic-v1", **(data or {})},
        )


def get_job(server: ServerProcess, job_id: str) -> httpx.Response:
    return httpx.get(
        f"{server.base_url}/v1/transcriptions/{job_id}",
        headers=auth(),
        timeout=15.0,
        trust_env=False,
    )


def get_result(server: ServerProcess, job_id: str) -> httpx.Response:
    return httpx.get(
        f"{server.base_url}/v1/transcriptions/{job_id}/result",
        headers=auth(),
        timeout=15.0,
        trust_env=False,
    )


def get_artifact(server: ServerProcess, job_id: str, name: str) -> httpx.Response:
    return httpx.get(
        f"{server.base_url}/v1/transcriptions/{job_id}/artifact/{name}",
        headers=auth(),
        timeout=15.0,
        trust_env=False,
    )


def wait_for_status(server: ServerProcess, job_id: str, status: str, *, timeout: float = 20.0) -> dict:
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        response = get_job(server, job_id)
        last = response.json()
        if last.get("status") == status:
            return last
        time.sleep(0.2)
    raise AssertionError(f"job never reached {status!r}: {last.get('status')!r}")


@pytest.fixture()
def local_db(tmp_path: Path):
    """A reader over the same SQLite file the Server subprocess uses.

    Opened (and migrated) *before* the Server starts, so the Server finds an
    already-migrated database; every later statement here is a read of committed
    WAL state while the Server owns the writer role.
    """
    database = Database(tmp_path / "server.sqlite3", migrations_dir=MIGRATIONS_DIR)
    database.ensure_client(CLIENT_ID, "0" * 64)
    try:
        yield database
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# the mainline: public create -> command -> broker -> Worker -> public result
# --------------------------------------------------------------------------- #


def test_public_create_reaches_public_result_through_the_new_plane(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)

    response = create_upload(server, key="j5-mainline", data={"model": "synthetic-v1"})
    assert response.status_code == 202, response.text
    created = response.json()
    job_id = created["id"]

    # The create response is the canonical Job with the J5 column semantics: no
    # attempt has reported yet (progress null, never 0.0), no upstream
    # correlation, and the legacy dispatch counter untouched.
    assert created["status"] == "queued"
    assert created["progress"] is None
    assert created["upstream"] == {"provider": None, "request_id": None}
    assert created["dispatch_attempts"] == 0

    # A real Worker over a real broker consumes what the *production publisher*
    # published, fetching the media through the short-lived source grant.
    backend = SourceReadingBackend()

    async def scenario() -> Any:
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            return await session.handle(attempts=80, timeout=0.5)

    outcome = asyncio.run(scenario())
    assert outcome.action == ACKED, outcome

    # Public result: completed, artifact readable, hash consistent end to end.
    final = wait_for_status(server, job_id, "completed")
    # The synthetic backend reports progress as it walks its segments, so the
    # value is a real observation; what matters is that it is not fabricated
    # before one exists (the create assertion above) and never leaks into the
    # legacy dispatch counter.
    assert final["progress"] == 1.0
    assert final["dispatch_attempts"] == 0
    assert final["upstream"] == {"provider": None, "request_id": None}
    assert final["result"]["json"] is not None

    result = get_result(server, job_id)
    assert result.status_code == 200, result.text
    document = result.json()
    assert document["backend"] == "synthetic"
    assert document["schema_version"] == "2"
    assert document["model"] == "synthetic-v1"

    row = local_db.get_job(job_id)
    assert row["status"] == "completed"
    assert hashlib.sha256(result.content).hexdigest() == row["result_sha256"]
    # The public artifact bytes are the same canonical bytes the /result route served.
    assert get_artifact(server, job_id, "json").content == result.content
    assert get_artifact(server, job_id, "txt").status_code == 200
    # The synthetic backend invents no timing, so no SRT exists (404, not a fault).
    assert get_artifact(server, job_id, "srt").status_code == 404

    # The backend really received the authorized source bytes: the fetch went
    # through /internal/v1 source -> grant -> source-content, not a local path.
    assert backend.fetches == [AUDIO]

    # The one publish intent is a command, satisfied, and the legacy submit kind
    # never appears anywhere in this Job's outbox history.
    outbox = local_db.list_outbox(job_id)
    assert [row["kind"] for row in outbox] == ["command"]
    assert outbox[0]["status"] == dbmod.OUTBOX_DONE
    command = es.read_command_for_job(local_db, job_id)
    assert command is not None and command["state"] == "satisfied"
    attempts = es.read_attempt_history(local_db, command["id"])
    assert len(attempts) == 1 and attempts[0]["state"] == "done"

    # Restart the Server against the same durable state: result and artifact
    # locator/hash survive and stay readable.
    server.restart()
    after = get_result(server, job_id)
    assert after.status_code == 200
    assert after.content == result.content
    assert get_artifact(server, job_id, "json").content == result.content


def test_j10_sync_profile_reaches_minimax_response_through_real_worker(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """The J10 response is produced by the same real JetStream/Worker chain."""
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(
        nats_url=nats_broker.url,
        publish_interval_seconds=0.1,
        speech_sync_wait_seconds=8.0,
    )
    key = "j10-real-sync"
    backend = SourceReadingBackend()

    async def scenario() -> tuple[httpx.Response, Any]:
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            request_task = asyncio.create_task(
                create_speech_upload_async(server, key=key)
            )
            outcome = await session.handle(attempts=80, timeout=0.5)
            response = await request_task
            return response, outcome

    response, outcome = asyncio.run(scenario())
    assert outcome.action == ACKED, outcome
    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"text", "language", "duration", "segments", "n_speakers"}
    assert body["language"] == "und"
    assert body["duration"] is None
    assert body["n_speakers"] == 2
    assert len(body["segments"]) == 2
    assert all(
        segment["start"] is None and segment["end"] is None for segment in body["segments"]
    )
    assert body["segments"][0]["speaker"] == "SYNTHETIC_SPEAKER_00"
    assert body["segments"][1]["speaker"] == "SYNTHETIC_SPEAKER_01"
    assert backend.fetches == [AUDIO]

    row = local_db.find_job_by_idempotency_key(CLIENT_ID, key)
    assert row is not None and row["status"] == "completed"
    canonical = get_result(server, row["id"])
    assert canonical.status_code == 200
    assert canonical.json()["backend"] == "synthetic"
    outbox = local_db.list_outbox(row["id"])
    assert [item["kind"] for item in outbox] == ["command"]
    assert len(local_db.list_jobs(CLIENT_ID)[0]) == 1


def test_j10_timeout_does_not_cancel_real_canonical_job(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """A bounded synchronous timeout leaves the queued/submitting Job durable."""
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(
        nats_url=nats_broker.url,
        publish_interval_seconds=0.1,
        speech_sync_wait_seconds=0.25,
    )

    async def scenario() -> httpx.Response:
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=SyntheticBackend()
        ):
            return await create_speech_upload_async(server, key="j10-real-timeout")

    response = asyncio.run(scenario())
    assert response.status_code == 504, response.text
    assert response.json()["error"]["code"] == "upstream_timeout"
    job_id = response.headers["X-STT-Job-ID"]
    row = local_db.get_job(job_id)
    assert row is not None
    assert row["status"] in {"queued", "submitting"}
    assert row["status"] != "cancelled"


def test_cutover_writes_one_kind_command_and_never_publishes_legacy_submit(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """The cutover facts: command-only create, and a residual submit row is inert.

    A ``kind='submit'`` row is written directly (a *historical* row, exactly what
    the pre-cutover deployment left behind). It must never be published to
    JetStream and never consumed by the new publisher, while the command created
    by the public API is. The check is on the broker's own message store, not on a
    log line.
    """
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)

    # A residual historical submit row: same Job table, old kind, no command_id.
    legacy_job = "tr_" + uuid.uuid4().hex
    now = dbmod.utc_now_iso()
    local_db._write(
        lambda connection: connection.execute(
            "INSERT INTO jobs (id, client_id, idempotency_key, request_fingerprint,"
            " source_type, source_locator_json, model, metadata_json, status, progress,"
            " created_at, updated_at) VALUES (?,?,NULL,NULL,'upload','{}','synthetic-v1',"
            "'{}','queued',0,?,?)",
            (legacy_job, CLIENT_ID, now, now),
        )
    )
    local_db._write(
        lambda connection: connection.execute(
            "INSERT INTO outbox (id, job_id, kind, payload_json, attempts, next_attempt_at,"
            " status, created_at) VALUES (?,?,'submit','{}',0,0.0,?,?)",
            ("ob_" + legacy_job[3:], legacy_job, dbmod.OUTBOX_PENDING, now),
        )
    )

    response = create_upload(server, key="j5-cutover", data={"model": "synthetic-v1"})
    assert response.status_code == 202, response.text
    job_id = response.json()["id"]

    # Only the command row is claimed and published; the submit row stays pending.
    deadline = time.monotonic() + 20.0
    published: list[str] = []
    while time.monotonic() < deadline:
        async def read_subjects() -> list[str]:
            transport = js.NatsTaskTransport(config)
            try:
                await transport.connect()
                await transport.ensure_stream()
                state = await transport.stream_state()
                return [str(state.get("messages", 0))]
            finally:
                await transport.close()

        counts = asyncio.run(read_subjects())
        published = counts
        if counts and int(counts[0]) >= 1:
            break
        time.sleep(0.2)
    assert published and int(published[0]) == 1, (
        "exactly one message (the command) must reach the stream; the legacy "
        f"submit row must never be published (stream messages={published})"
    )

    legacy_outbox = local_db.get_outbox("ob_" + legacy_job[3:])
    assert legacy_outbox is not None
    assert legacy_outbox["kind"] == "submit"
    assert legacy_outbox["status"] == dbmod.OUTBOX_PENDING, (
        "the new publisher must not consume a residual kind='submit' row"
    )
    # The public create wrote exactly one command intent, not a submit intent.
    outbox = local_db.list_outbox(job_id)
    assert [row["kind"] for row in outbox] == ["command"]
    assert outbox[0]["command_id"] is not None


def test_the_dual_consumer_combination_is_refused_and_the_legacy_one_is_not_started(
    nats_broker: NatsBroker, start_server: Any
) -> None:
    """H1 fail-closed, asserted against the real objects.

    * ``create_app`` refuses to build an application that would run both outbox
      consumers (the combination cannot even be constructed);
    * the Server process the J5 entrypoint starts runs the publisher and **not**
      the legacy dispatcher, which ``/readyz`` reports as informational;
    * the single-active-consumer helper names exactly one consumer.
    """
    from stt_hub.config import Settings
    from stt_hub.server.app import create_app
    from stt_hub.server.jetstream import (
        JETSTREAM_OUTBOX_CONSUMER,
        LEGACY_OUTBOX_CONSUMER,
        PublisherConflictError,
        assert_single_active_consumer,
    )

    with pytest.raises(PublisherConflictError):
        assert_single_active_consumer(
            jetstream_publisher_enabled=True, legacy_dispatcher_active=True
        )
    assert (
        assert_single_active_consumer(
            jetstream_publisher_enabled=True, legacy_dispatcher_active=False
        )
        == JETSTREAM_OUTBOX_CONSUMER
    )
    assert (
        assert_single_active_consumer(
            jetstream_publisher_enabled=False, legacy_dispatcher_active=True
        )
        == LEGACY_OUTBOX_CONSUMER
    )

    # The application factory refuses the dual-consumer shape before it builds
    # anything - not merely at readiness.
    settings = Settings(
        client_token=CLIENT_TOKEN,
        client_id=CLIENT_ID,
        db_path=str(Path("/tmp") / "j5-refused.sqlite3"),
        storage_root=str(Path("/tmp") / "j5-refused-storage"),
        nyralei_base_url="http://nyralei.invalid",
    )
    with pytest.raises(PublisherConflictError):
        create_app(settings, run_dispatcher=True, run_publisher=True)

    # The entrypoint's Server: publisher on, legacy dispatcher off. The publisher
    # connects on its event loop shortly after startup, so poll readiness rather
    # than racing the first connection.
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)
    deadline = time.monotonic() + 20.0
    checks: dict[str, Any] = {}
    while time.monotonic() < deadline:
        body = httpx.get(f"{server.base_url}/readyz", timeout=15.0, trust_env=False).json()
        checks = {check["check"]: check for check in body["checks"]}
        if checks["publisher"]["ok"] is True:
            break
        time.sleep(0.2)
    assert checks["publisher"]["ok"] is True, checks["publisher"]
    assert checks["publisher"].get("informational") is not True
    assert checks["dispatcher"].get("informational") is True


def test_a_broker_that_starts_after_the_server_is_picked_up_automatically(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """P2: "broker down at start-up" is degraded, not terminal.

    The Server is started against a broker URL whose port has **no listener yet**
    (the container is started afterwards). The entrypoint must still boot, keep
    accepting work (the command is buffered in its outbox), report ready-but-
    degraded, and then publish and complete the Job as soon as the broker
    appears - with no restart of either side.
    """
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    # Reserve the port the broker will use, then stop it: the URL is real and the
    # data volume survives, so the same broker comes back on the same address.
    nats_broker.stop()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)
    try:
        created = create_upload(server, key="j5-late-broker", data={"model": "synthetic-v1"})
        assert created.status_code == 202, created.text
        job_id = created.json()["id"]

        # Degraded but ready: no broker, under the outbox bound -> bounded intake.
        # (The ``nyralei`` check in this fixture is an unreachable placeholder and
        # is not part of the J5 contract under test, so the assertions are on the
        # publisher check and on intake continuing.)
        body = httpx.get(f"{server.base_url}/readyz", timeout=15.0, trust_env=False).json()
        checks = {check["check"]: check for check in body["checks"]}
        assert checks["publisher"]["ok"] is True, checks["publisher"]
        assert checks["publisher"].get("degraded") is True
        assert checks["publisher"]["detail"] == "broker unreachable / outbox buffering"
        # The command really is buffered, unclaimed by anyone.
        assert [row["kind"] for row in local_db.list_outbox(job_id)] == ["command"]
        assert local_db.get_job(job_id)["status"] == "queued"

        # The broker arrives. The publisher's retry loop must connect and drain.
        nats_broker.start()
        outcome: dict[str, Any] = {}

        async def scenario() -> Any:
            async with WorkerSession(
                config=worker_config(server, nats_broker),
                stream=config,
                backend=SourceReadingBackend(),
            ) as session:
                return await session.handle(attempts=120, timeout=0.5)

        outcome = asyncio.run(scenario())
        assert outcome.action == ACKED, outcome
        final = wait_for_status(server, job_id, "completed")
        assert final["status"] == "completed"
        assert get_result(server, job_id).status_code == 200

        # And readiness is fully healthy again (no degraded flag), and the whole
        # document is ready: the J5 topology does not gate on the legacy Nyralei
        # channel, which is deliberately unreachable in this fixture (J5-R1-05).
        deadline = time.monotonic() + 20.0
        body = {}
        checks: dict[str, Any] = {}
        while time.monotonic() < deadline:
            body = httpx.get(
                f"{server.base_url}/readyz", timeout=15.0, trust_env=False
            ).json()
            checks = {check["check"]: check for check in body["checks"]}
            if checks["publisher"].get("degraded") is not True:
                break
            time.sleep(0.2)
        assert checks["publisher"]["ok"] is True
        assert checks["publisher"].get("degraded") is not True
        assert checks["nyralei"]["informational"] is True
        assert body["ready"] is True, checks
    finally:
        if nats_broker.port:
            nats_broker.start()


def test_a_broker_interruption_does_not_stop_intake_and_recovers(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """P2: an outage mid-flight degrades intake and heals without a restart.

    One Job completes while the broker is up; the broker is then stopped, a
    second Job is accepted (buffered), an interruption is observed as degraded
    readiness, and after the broker comes back the **same** Server process
    publishes and completes the buffered Job.
    """
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)

    first = create_upload(server, key="j5-outage-1", data={"model": "synthetic-v1"})
    assert first.status_code == 202
    first_id = first.json()["id"]

    async def run_worker() -> Any:
        async with WorkerSession(
            config=worker_config(server, nats_broker),
            stream=config,
            backend=SourceReadingBackend(),
        ) as session:
            return await session.handle(attempts=120, timeout=0.5)

    assert asyncio.run(run_worker()).action == ACKED
    wait_for_status(server, first_id, "completed")

    # The broker goes away.
    nats_broker.stop()
    second = create_upload(server, key="j5-outage-2", data={"model": "synthetic-v1"})
    assert second.status_code == 202, second.text
    second_id = second.json()["id"]

    deadline = time.monotonic() + 20.0
    checks: dict[str, Any] = {}
    while time.monotonic() < deadline:
        checks = {
            check["check"]: check
            for check in httpx.get(
                f"{server.base_url}/readyz", timeout=15.0, trust_env=False
            ).json()["checks"]
        }
        if checks["publisher"].get("degraded") is True:
            break
        time.sleep(0.2)
    assert checks["publisher"]["ok"] is True, checks["publisher"]
    assert checks["publisher"].get("degraded") is True
    # Accepted and buffered: ``queued`` if the publisher has not claimed it yet,
    # ``submitting`` once it has (the claim is the bounded-buffer bookkeeping).
    assert local_db.get_job(second_id)["status"] in {"queued", "submitting"}
    assert [row["kind"] for row in local_db.list_outbox(second_id)] == ["command"]

    # The broker comes back: the same process resumes publishing.
    nats_broker.start()
    assert asyncio.run(run_worker()).action == ACKED
    assert wait_for_status(server, second_id, "completed")["status"] == "completed"
    assert get_result(server, second_id).status_code == 200


def test_public_idempotency_survives_the_cutover_and_a_completion(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """``jobs_idem`` fidelity after the cutover: same key+same bytes -> same Job.

    Checked before the command is executed, while it is live, and again after the
    Job is ``completed`` - which is the case a "re-create on replay" shortcut
    would break.
    """
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)

    first = create_upload(server, key="j5-idem", data={"model": "synthetic-v1"})
    assert first.status_code == 202, first.text
    job_id = first.json()["id"]

    replay = create_upload(server, key="j5-idem", data={"model": "synthetic-v1"})
    assert replay.status_code == 202
    assert replay.json()["id"] == job_id
    assert len(local_db.list_jobs(CLIENT_ID)[0]) == 1

    async def scenario() -> Any:
        async with WorkerSession(
            config=worker_config(server, nats_broker),
            stream=config,
            backend=SourceReadingBackend(),
        ) as session:
            return await session.handle(attempts=80, timeout=0.5)

    assert asyncio.run(scenario()).action == ACKED
    wait_for_status(server, job_id, "completed")

    after = create_upload(server, key="j5-idem", data={"model": "synthetic-v1"})
    assert after.status_code == 202
    assert after.json()["id"] == job_id
    assert after.json()["status"] == "completed"
    assert len(local_db.list_jobs(CLIENT_ID)[0]) == 1

    conflict = create_upload(server, key="j5-idem", data={"model": "other-model"})
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"


def test_a_queued_cancel_prevents_execution_and_the_command_is_settled(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """Reliable cancel on the new plane: terminal in one transaction, no result.

    The Job is cancelled immediately after create, before any Worker runs. The
    public status is terminal ``cancelled``, the command is settled in the same
    transaction, and a Worker that later receives the delivery answers ``skip``
    and ACKs without executing.
    """
    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)

    created = create_upload(server, key="j5-cancel", data={"model": "synthetic-v1"})
    assert created.status_code == 202
    job_id = created.json()["id"]

    cancelled = httpx.post(
        f"{server.base_url}/v1/transcriptions/{job_id}/cancel",
        headers=auth(),
        timeout=15.0,
        trust_env=False,
    )
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "cancelled"
    cancelled_at = cancelled.json()["cancelled_at"]
    assert cancelled_at is not None

    # Idempotent repeat returns the original timestamp.
    again = httpx.post(
        f"{server.base_url}/v1/transcriptions/{job_id}/cancel",
        headers=auth(),
        timeout=15.0,
        trust_env=False,
    )
    assert again.status_code == 200
    assert again.json()["cancelled_at"] == cancelled_at

    command = es.read_command_for_job(local_db, job_id)
    assert command is not None and command["state"] == "cancelled"

    backend = SourceReadingBackend()

    async def scenario() -> Any:
        async with WorkerSession(
            config=worker_config(server, nats_broker), stream=config, backend=backend
        ) as session:
            return await session.handle(attempts=80, timeout=0.5)

    outcome = asyncio.run(scenario())
    # Either there was no delivery to take (the publisher had not published it) or
    # the delivery was skipped and ACKed. In both cases nothing executed.
    assert outcome.action in {ACKED, NOOP}, outcome
    assert backend.requests == []
    assert local_db.get_job(job_id)["status"] == "cancelled"
    assert local_db.get_job(job_id)["result_sha256"] is None


def test_the_real_progress_and_columns_come_from_the_attempt_plane(
    nats_broker: NatsBroker, start_server: Any, local_db: Database, tmp_path: Path
) -> None:
    """A real 0.0 and a real 0.5 are both visible; unknown stays ``null``.

    This is the "unknown != 0.0" contract on the live path: the same Job reports
    ``null`` before any observation, then the exact value the attempt reported,
    and the legacy dispatch counter never moves. The command is handled through
    the Worker's **own** consumer (one durable consumer, one puller - a second
    competing puller is exactly what the single-Worker design forbids).
    """
    from stt_hub.worker.backends import BackendRequest  # noqa: F401 - clarity

    config = server_settings(tmp_path, nats_broker).jetstream_config()
    server = start_server(nats_url=nats_broker.url, publish_interval_seconds=0.2)

    created = create_upload(server, key="j5-progress", data={"model": "synthetic-v1"})
    assert created.status_code == 202
    job_id = created.json()["id"]
    assert created.json()["progress"] is None

    class ProgressReportingBackend(SourceReadingBackend):
        """Reports exactly one configured progress value, then a canonical result.

        The deterministic synthetic backend reports progress as it walks its
        segments (ending at 1.0), so it cannot express "the attempt reported
        exactly 0.0". This backend reports the one value under test and nothing
        else; the result document is still the real synthetic one.
        """

        def __init__(self, value: float) -> None:
            super().__init__()
            self.value = value

        def transcribe(self, request: Any, **kwargs: Any) -> dict[str, Any]:
            progress = kwargs.get("progress")
            if callable(progress):
                progress(self.value)
            passthrough = {k: v for k, v in kwargs.items() if k != "progress"}
            if callable(progress):
                # Report the configured value once, then let the real backend run
                # without emitting further progress observations.
                passthrough["progress"] = lambda _value: None
            return self.inner.transcribe(request, **passthrough)

    async def scenario(value: float) -> Any:
        async with WorkerSession(
            config=worker_config(server, nats_broker),
            stream=config,
            backend=ProgressReportingBackend(value),
        ) as session:
            return await session.handle(attempts=80, timeout=0.5)

    # First delivery: the attempt reports exactly 0.0, then completes.
    assert asyncio.run(scenario(0.0)).action == ACKED
    body = wait_for_status(server, job_id, "completed")
    assert body["progress"] == 0.0, "a real 0.0 must stay 0.0, not null"
    assert body["dispatch_attempts"] == 0
    assert body["upstream"] == {"provider": None, "request_id": None}
    # The legacy projection column is untouched: the public value came from the
    # attempt, not from ``jobs.progress``.
    assert local_db.get_job(job_id)["progress"] == 0
    assert local_db.get_job(job_id)["dispatch_attempts"] == 0

    # A second Job whose attempt reports 0.5 shows that value - the two cases are
    # distinguishable on the public surface.
    second = create_upload(server, key="j5-progress-2", data={"model": "synthetic-v1"})
    assert second.status_code == 202
    second_id = second.json()["id"]
    assert asyncio.run(scenario(0.5)).action == ACKED
    second_body = wait_for_status(server, second_id, "completed")
    assert second_body["progress"] == 0.5
    assert second_body["dispatch_attempts"] == 0
