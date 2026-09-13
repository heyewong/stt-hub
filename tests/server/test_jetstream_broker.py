"""J3/B06 real-broker gate: the JetStream transport against a real ``nats-server``.

Every test here runs against a **real, isolated** NATS server started from the
pinned image

    nats:2.10-alpine
    sha256:b83efabe3e7def1e0a4a31ec6e078999bb17c80363f881df35edc70fcb6bb927

by ``docker run -d --rm --name <unique> -p 127.0.0.1:<free port>:4222
-v <per-test tmpdir>:/data nats:2.10-alpine -js -sd /data``. Each test gets its
own temporary volume, its own dynamically chosen loopback port and its own
container, and both are destroyed on teardown - so nothing is shared and nothing
survives.

What is asserted here is only what a real broker can prove (execution-plan J3):

* publish/accounting order, and republish with the *same* ``command_id`` after a
  lost puback, including the broker's ``Nats-Msg-Id`` dedup window;
* a duplicate outside the window still resolves to one Job/command/attempt;
* broker restart durability, including an un-ACKed message;
* Worker-offline retention (publish with no consumer, recover later);
* ACK-wait expiry redelivery and ``in-progress`` renewal;
* real capacity refusal (``MaxMsgs``) that keeps the older pending command;
* ``MaxDeliver`` exhaustion through the real advisory, with the durable terminal
  settlement and no downgrade of an already-``completed`` Job;
* the stale-ACK race: an old attempt's ACK decision must not remove the delivery
  the current attempt still needs.

When docker (or the pinned image) is unavailable the tests **skip** with the
reason - they never fail, and they are never replaced by the fake transport.

Nothing here reaches a remote broker, uses a real credential, or prints a
payload/URL: the broker listens on ``127.0.0.1`` only, the suite's egress guard
allows exactly that, and the assertion messages carry ids and counts only.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import subprocess
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import pytest

from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server import jetstream as js
from stt_hub.server.db import Database

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"

NATS_IMAGE = "nats:2.10-alpine"
#: The immutable digest this gate was written against. A local image with a
#: different digest is not silently used: the test skips and says so.
NATS_IMAGE_DIGEST = "sha256:b83efabe3e7def1e0a4a31ec6e078999bb17c80363f881df35edc70fcb6bb927"
DOCKER_CANDIDATES = (
    "/usr/local/bin/docker",
    "/opt/homebrew/bin/docker",
    "/usr/bin/docker",
)

CLIENT_ID = "client-alpha"
CLIENT_TOKEN_HASH = "0" * 64
WORKER_ID = "w1"


# --------------------------------------------------------------------------- #
# docker plumbing
# --------------------------------------------------------------------------- #


def _find_docker() -> str | None:
    found = shutil.which("docker")
    if found:
        return found
    for candidate in DOCKER_CANDIDATES:
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def _docker(*args: str, timeout: float = 60.0) -> subprocess.CompletedProcess[bytes]:
    docker = _find_docker()
    assert docker is not None
    return subprocess.run(
        [docker, *args],
        capture_output=True,
        timeout=timeout,
        check=False,
    )


def _free_loopback_port() -> int:
    """A currently free port on 127.0.0.1 (the broker is published there only)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _wait_for_port(port: int, *, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


@dataclass
class NatsBroker:
    """A running, isolated ``nats-server`` container."""

    docker: str
    name: str
    port: int
    data_dir: Path

    @property
    def url(self) -> str:
        return f"nats://127.0.0.1:{self.port}"

    def restart(self) -> None:
        proc = _docker("restart", self.name)
        assert proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[-400:]
        assert _wait_for_port(self.port), "broker did not come back after restart"

    def stop(self) -> None:
        _docker("stop", self.name)

    def start(self) -> None:
        _docker("start", self.name)
        assert _wait_for_port(self.port)

    def destroy(self) -> None:
        _docker("rm", "-f", self.name)


@pytest.fixture()
def nats_broker(tmp_path: Path, loopback: None) -> Any:
    """Start one isolated real broker, or skip when docker is unavailable.

    The ``loopback`` fixture is a *dependency* (not a convenience): the guard in
    ``tests/conftest.py`` refuses every connection unless the test holds the
    hatch, and the readiness probe plus the client both connect to 127.0.0.1.
    A skip - never a failure - is the outcome on a machine without docker, and
    the reason names exactly what was missing.
    """
    docker = _find_docker()
    if docker is None:
        pytest.skip(
            "docker is unavailable (no 'docker' on PATH and none of the known "
            "absolute paths exist), so the real-broker gate cannot run"
        )
    version = _docker("version", "--format", "{{.Server.Version}}")
    if version.returncode != 0:
        pytest.skip(
            "the docker CLI is present but no daemon answered 'docker version', "
            "so the real-broker gate cannot run"
        )
    inspect = _docker("image", "inspect", NATS_IMAGE, "--format", "{{index .RepoDigests 0}}")
    if inspect.returncode != 0:
        pytest.skip(
            f"the pinned image {NATS_IMAGE} is not present locally and this gate "
            "does not pull images from the network"
        )
    if NATS_IMAGE_DIGEST not in inspect.stdout.decode("utf-8", "replace"):
        pytest.skip(
            f"the local {NATS_IMAGE} image is not the pinned digest "
            f"{NATS_IMAGE_DIGEST}; refusing to treat another build as the gate"
        )

    name = f"stt-hub-j3-{uuid.uuid4().hex[:12]}"
    data_dir = tmp_path / "nats-data"
    data_dir.mkdir()
    port = _free_loopback_port()
    # No `--rm`: the outage and restart tests stop a container and start it
    # again, and `--rm` removes a container the moment it exits (verified: after
    # `docker stop` the container is gone and `docker start` answers "No such
    # container"). Isolation is unchanged - the teardown always destroys the
    # container and its temporary volume, including after a failed test.
    run = _docker(
        "run",
        "-d",
        "--name",
        name,
        "-p",
        f"127.0.0.1:{port}:4222",
        "-v",
        f"{data_dir}:/data",
        NATS_IMAGE,
        "-js",
        "-sd",
        "/data",
    )
    if run.returncode != 0:
        pytest.skip(
            "could not start the isolated nats-server container: "
            + run.stderr.decode("utf-8", "replace")[-200:]
        )
    broker = NatsBroker(docker=docker, name=name, port=port, data_dir=data_dir)
    try:
        if not _wait_for_port(port):
            pytest.skip("the isolated nats-server did not accept a loopback connection")
        yield broker
    finally:
        broker.destroy()


# --------------------------------------------------------------------------- #
# store / config helpers (same shapes as the unit layer)
# --------------------------------------------------------------------------- #


def open_db(tmp_path: Path) -> Database:
    database = Database(tmp_path / "jetstream-broker.sqlite3", migrations_dir=MIGRATIONS_DIR)
    database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
    return database


def config_for(broker: NatsBroker, **overrides: Any) -> js.JetStreamConfig:
    base: dict[str, Any] = {
        "url": broker.url,
        "stream": "STT_TASKS",
        "consumer": "stt-worker",
        "subject": "stt.tasks.command",
        "max_bytes": 8_388_608,
        "max_msgs": 1000,
        "max_age_seconds": 3600.0,
        "duplicate_window_seconds": 120.0,
        "max_deliver": 5,
        "ack_wait_seconds": 30.0,
        "nak_delay_seconds": 0.1,
        "publish_timeout_seconds": 5.0,
        "connect_timeout_seconds": 10.0,
    }
    base.update(overrides)
    return js.JetStreamConfig(**base)


def accept_command(database: Database, *, key: str | None = None):
    command = es.new_command_id()
    job = "tr_" + uuid.uuid4().hex
    payload = es.command_payload_json(
        command_id=command,
        job_id=job,
        source_type="upload",
        required_capabilities=["word_timestamps"],
    )
    accepted = es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json='{"path":"inputs/placeholder-1"}',
        model="whisperx-large-v3",
        outbox_payload_json=payload,
        command_id=command,
        job_id=job,
        idempotency_key=key,
        metadata_json='{"source":"tests"}',
        filename="placeholder-source-1",
        size_bytes=1234,
        input_sha256="a" * 64,
        language="zh",
    )
    return accepted, payload


def outbox_row(database: Database, job_id: str) -> dict[str, Any]:
    rows = database.list_outbox(job_id)
    assert len(rows) == 1, f"expected one publish intent for {job_id}, got {len(rows)}"
    return rows[0]


def begin(
    database: Database,
    accepted: dict[str, Any],
    *,
    incarnation: str,
    start_request_id: str,
    delivery_count: int,
    redelivered: bool,
):
    return es.begin_attempt(
        database,
        command_id=accepted["command_id"],
        job_id=accepted["job"]["id"],
        worker_id=WORKER_ID,
        incarnation=incarnation,
        start_request_id=start_request_id,
        delivery_count=delivery_count,
        redelivered=redelivered,
        broker_stream="STT_TASKS",
        broker_consumer="stt-worker",
    )


async def wait_for_ack_pending(
    transport: js.NatsTaskTransport, expected: int, *, timeout: float = 10.0
) -> dict[str, Any]:
    """Wait until the broker reports ``expected`` un-ACKed deliveries.

    ``Msg.ack()`` writes the ACK to the client buffer and returns; the broker
    state it produces is eventually consistent, so every post-ACK assertion waits
    instead of racing the flush.
    """

    async def probe() -> dict[str, Any] | None:
        state = await transport.consumer_state()
        return state if state["num_ack_pending"] == expected else None

    return await wait_until(probe, timeout=timeout)


async def _offer_counts(consumer: js.TaskConsumer, *, timeout: float) -> list[int]:
    """Delivery counts offered within ``timeout`` (empty when none arrive).

    A pull ``fetch`` that finds nothing raises ``nats.errors.TimeoutError``
    (a subclass of the builtin, which is what is caught here): "nothing was
    offered" is the observation, not an error.
    """
    try:
        return [d.delivery_count for d in await consumer.fetch(batch=1, timeout=timeout)]
    except TimeoutError:
        return []


async def wait_until(predicate: Callable[[], Any], *, timeout: float = 10.0, interval: float = 0.05):
    """Poll an async predicate; raise with context instead of hanging."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = await predicate()
        if value:
            return value
        await asyncio.sleep(interval)
    raise AssertionError("condition was not reached before the timeout")


# --------------------------------------------------------------------------- #
# 1. Publish accounting
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_publish_is_recorded_sent_only_after_a_real_puback(tmp_path: Path, nats_broker: NatsBroker):
    database = open_db(tmp_path)
    config = config_for(nats_broker)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, payload = accept_command(database)

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        records = await publisher.publish_due(now=time.time())
        state = await transport.stream_state()
        consumer = await transport.consumer_state()
        await publisher.aclose()
        return {"records": records, "stream": state, "consumer": consumer}

    result = asyncio.run(scenario())
    assert [record.status for record in result["records"]] == [js.PUBLISHED]
    assert result["stream"]["messages"] == 1
    assert result["consumer"]["consumer"] == "stt-worker"
    row = outbox_row(database, accepted["job"]["id"])
    assert row["status"] == dbmod.OUTBOX_DONE
    command = es.get_command(database.connection, accepted["command_id"])
    assert command["state"] == "sent"
    assert command["sent_at"] is not None
    # The published body is the immutable stt.command document.
    assert json.loads(payload)["command_id"] == accepted["command_id"]


# --------------------------------------------------------------------------- #
# 2. Disconnect before publish, and publish-before-puback-accounting
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_disconnect_before_publish_keeps_the_command_pending_then_recovers(
    tmp_path: Path, nats_broker: NatsBroker
):
    """A broker outage must never retire or lose a queued command."""
    database = open_db(tmp_path)
    config = config_for(nats_broker)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, _payload = accept_command(database)

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        nats_broker.stop()
        # The client notices the loss and the publish cannot be confirmed.
        down = await publisher.publish_due(now=time.time())
        # Snapshot the durable state *while the broker is still down*.
        down_row = outbox_row(database, accepted["job"]["id"])
        down_command = es.get_command(database.connection, accepted["command_id"])
        down_job = database.get_job(accepted["job"]["id"])
        nats_broker.start()
        await wait_until(lambda: _reconnected(transport), timeout=30.0)
        up = await publisher.publish_due(now=time.time() + 60.0)
        state = await transport.stream_state()
        await publisher.aclose()
        return {
            "down": down,
            "down_row": down_row,
            "down_command": down_command,
            "down_job": down_job,
            "up": up,
            "stream": state,
        }

    result = asyncio.run(scenario())
    assert [record.status for record in result["down"]] == [js.RETRY]
    assert result["down"][0].error_class in {
        "connection_lost",
        "broker_unavailable",
        "no_responders",
        "stream_unavailable",
        "puback_timeout",
    }
    # While the broker was down nothing was retired and nothing was lost.
    assert result["down_row"]["status"] == dbmod.OUTBOX_PENDING
    assert result["down_row"]["attempts"] == 1
    assert result["down_command"]["state"] == "pending"
    assert result["down_job"]["status"] == "submitting"

    # The same command is published after recovery - once, with the same id.
    assert [record.status for record in result["up"]] == [js.PUBLISHED]
    assert result["up"][0].command_id == accepted["command_id"]
    assert result["stream"]["messages"] == 1
    row = outbox_row(database, accepted["job"]["id"])
    assert row["status"] == dbmod.OUTBOX_DONE
    assert es.get_command(database.connection, accepted["command_id"])["state"] == "sent"


async def _reconnected(transport: js.NatsTaskTransport) -> bool:
    """True once the transport can serve a stream-info call again.

    ``connect()`` is idempotent while the client is live and rebuilds it once it
    has closed - the same on-demand reconnect ``CommandPublisher`` performs, so
    the recovery the test observes is the recovery production gets.
    """
    try:
        await transport.connect()
        await transport.stream_state()
    except Exception:
        return False
    return True


@pytest.mark.loopback
def test_republish_after_a_lost_puback_uses_the_same_id_and_the_broker_dedupes(
    tmp_path: Path, nats_broker: NatsBroker
):
    """C02: puback uncertainty republishes the same ``command_id``.

    Phase 1 publishes for real (the broker stores the message). Phase 2 models
    the crash window the publisher must survive - the message is stored but the
    puback accounting never happened, so the row is retryable - and republishes
    inside the dedup window. The broker recognises ``Nats-Msg-Id`` and stores
    **one** message; the database still holds one Job, one command and one
    publish intent.
    """
    database = open_db(tmp_path)
    config = config_for(nats_broker)
    metrics = js.TransportMetrics()
    transport = js.NatsTaskTransport(config, metrics=metrics)
    publisher = js.CommandPublisher(database, transport, config, metrics=metrics)
    accepted, _payload = accept_command(database)
    command_id = accepted["command_id"]

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        first = await publisher.publish_due(now=time.time())
        # The crash window: the publish landed, the accounting did not.
        row = outbox_row(database, accepted["job"]["id"])
        database.fail_outbox(row["id"], "puback_timeout", time.time() - 1.0)
        second = await publisher.publish_due(now=time.time())
        state = await transport.stream_state()
        await publisher.aclose()
        return {"first": first, "second": second, "stream": state}

    result = asyncio.run(scenario())
    assert [record.status for record in result["first"]] == [js.PUBLISHED]
    assert [record.status for record in result["second"]] == [js.DUPLICATE]
    assert result["stream"]["messages"] == 1, "the dedup window must absorb the retry"
    assert metrics.duplicates == 1
    row = outbox_row(database, accepted["job"]["id"])
    assert row["status"] == dbmod.OUTBOX_DONE
    assert database.count_outbox(kind="command") == 1
    assert es.get_command(database.connection, command_id)["state"] == "sent"


@pytest.mark.loopback
def test_a_duplicate_outside_the_dedup_window_is_still_one_command(
    tmp_path: Path, nats_broker: NatsBroker
):
    """The window is finite; the durable rules are what keep it one command."""
    database = open_db(tmp_path)
    config = config_for(nats_broker, duplicate_window_seconds=2.0)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, _payload = accept_command(database)
    command_id = accepted["command_id"]

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        await publisher.publish_due(now=time.time())
        row = outbox_row(database, accepted["job"]["id"])
        database.fail_outbox(row["id"], "puback_timeout", time.time() - 1.0)
        await asyncio.sleep(2.5)  # outside the declared duplicate window
        await publisher.publish_due(now=time.time())
        state = await transport.stream_state()
        await publisher.aclose()
        return state

    state = asyncio.run(scenario())
    # The broker stored the body twice (the window is an optimisation), and both
    # copies carry the same command id, so the durable plane is unchanged.
    assert state["messages"] == 2
    assert database.count_outbox(kind="command") == 1
    assert len(es.list_attempts(database.connection, command_id)) == 0

    first = begin(
        database,
        accepted,
        incarnation="inc_" + "1" * 32,
        start_request_id="sr_one",
        delivery_count=1,
        redelivered=False,
    )
    replay = begin(
        database,
        accepted,
        incarnation="inc_" + "1" * 32,
        start_request_id="sr_two",
        delivery_count=1,
        redelivered=False,
    )
    assert first.attempt_id == replay.attempt_id
    assert len(es.list_attempts(database.connection, command_id)) == 1


# --------------------------------------------------------------------------- #
# 3. Restart durability and Worker-offline retention
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_broker_restart_keeps_the_stream_and_the_unacked_message(
    tmp_path: Path, nats_broker: NatsBroker
):
    database = open_db(tmp_path)
    config = config_for(nats_broker, ack_wait_seconds=60.0)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, _payload = accept_command(database)

    async def publish_only() -> None:
        await publisher.start()
        await publisher.publish_due(now=time.time())
        await publisher.aclose()

    asyncio.run(publish_only())
    nats_broker.restart()

    async def inspect_after_restart() -> dict[str, Any]:
        fresh = js.NatsTaskTransport(config)
        consumer = js.TaskConsumer(fresh, config)
        await consumer.start()
        deliveries = await consumer.fetch(batch=1, timeout=5.0)
        state = await fresh.stream_state()
        cstate = await fresh.consumer_state()
        await consumer.stop()
        await fresh.close()
        return {
            "deliveries": [(d.command_id, d.delivery_count) for d in deliveries],
            "stream": state,
            "consumer": cstate,
        }

    result = asyncio.run(inspect_after_restart())
    assert result["stream"]["messages"] == 1
    assert result["deliveries"] == [(accepted["command_id"], 1)], (
        "the un-ACKed message must still be deliverable after the restart"
    )
    assert result["consumer"]["num_ack_pending"] == 1


@pytest.mark.loopback
def test_a_command_published_while_the_worker_is_offline_is_retained(
    tmp_path: Path, nats_broker: NatsBroker
):
    """No consumer at all: the message waits, and is delivered when one appears."""
    database = open_db(tmp_path)
    config = config_for(nats_broker)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, _payload = accept_command(database)

    async def scenario() -> dict[str, Any]:
        # Declare the contract, publish, and never bind a pull subscription.
        await publisher.start()
        await publisher.publish_due(now=time.time())
        behind = await transport.consumer_state()
        await publisher.aclose()

        consumer_transport = js.NatsTaskTransport(config)
        consumer = js.TaskConsumer(consumer_transport, config)
        await consumer.start()
        deliveries = await consumer.fetch(batch=1, timeout=5.0)
        for delivery in deliveries:
            await consumer.ack(delivery)
        after = await wait_for_ack_pending(consumer_transport, 0)
        await consumer.stop()
        await consumer_transport.close()
        return {"behind": behind, "deliveries": deliveries, "after": after}

    result = asyncio.run(scenario())
    assert result["behind"]["num_pending"] == 1
    assert [d.command_id for d in result["deliveries"]] == [accepted["command_id"]]
    assert result["after"]["num_ack_pending"] == 0
    assert result["after"]["num_pending"] == 0


# --------------------------------------------------------------------------- #
# 4. ACK wait, in-progress renewal and redelivery
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_ack_wait_expiry_redelivers_and_in_progress_renewal_defers_it(
    tmp_path: Path, nats_broker: NatsBroker
):
    database = open_db(tmp_path)
    config = config_for(nats_broker, ack_wait_seconds=1.0, max_deliver=5)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, _payload = accept_command(database)

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        await publisher.publish_due(now=time.time())
        await publisher.aclose()

        consumer_transport = js.NatsTaskTransport(config)
        consumer = js.TaskConsumer(consumer_transport, config)
        await consumer.start()

        first = await consumer.fetch(batch=1, timeout=5.0)
        assert len(first) == 1

        # Renew twice, each time shortly before the 1.0s window would lapse, and
        # confirm the broker still holds exactly one un-ACKed delivery and does
        # not offer it again.
        renewed_offers: list[int] = []
        for _ in range(2):
            await asyncio.sleep(0.6)
            await consumer.renew(first[0])
            renewed_offers.extend(await _offer_counts(consumer, timeout=0.15))
        during = await consumer_transport.consumer_state()
        assert renewed_offers == []

        # Stop renewing: the ACK-wait window now expires for real.
        await asyncio.sleep(1.5)
        second = await consumer.fetch(batch=1, timeout=5.0)
        assert len(second) == 1
        count_before_ack = second[0].delivery_count
        await consumer.ack(second[0])
        after = await wait_for_ack_pending(consumer_transport, 0)
        await consumer.stop()
        await consumer_transport.close()
        return {
            "first_count": first[0].delivery_count,
            "during": during,
            "renewed_offers": renewed_offers,
            "second": second[0],
            "count_before_ack": count_before_ack,
            "after": after,
        }

    result = asyncio.run(scenario())
    assert result["first_count"] == 1
    assert result["renewed_offers"] == [], (
        "an in-progress renewal must hold the ACK-wait window open"
    )
    assert result["during"]["num_ack_pending"] == 1
    assert result["second"].command_id == accepted["command_id"]
    assert result["second"].redelivered is True
    assert result["count_before_ack"] == 2
    assert result["after"]["num_ack_pending"] == 0


# --------------------------------------------------------------------------- #
# 5. Capacity refusal
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_capacity_refusal_is_observable_and_never_drops_the_older_command(
    tmp_path: Path, nats_broker: NatsBroker
):
    """PRD section 8: capacity is a refusal, not silent loss of queued work.

    Two observable refusal paths are exercised on the real broker:

    * a **broker refusal** for a row that was already claimed in the same pass
      (the limit was reached between the probe and the publish) - the row stays
      retryable with a safe reason and the older command stays in the stream;
    * a **probe pause** once the stream is at ``MaxMsgs`` - nothing is claimed
      and nothing is retired.

    The stream is declared ``discard=NEW`` precisely so that neither path can
    discard the oldest pending task.
    """
    database = open_db(tmp_path)
    config = config_for(nats_broker, max_msgs=1)
    metrics = js.TransportMetrics()
    transport = js.NatsTaskTransport(config, metrics=metrics)
    publisher = js.CommandPublisher(database, transport, config, metrics=metrics)
    first, first_payload = accept_command(database, key="first")
    second, second_payload = accept_command(database, key="second")

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        records = await publisher.publish_due(now=time.time())
        state = await transport.stream_state()
        await publisher.aclose()
        return {"records": records, "stream": state}

    result = asyncio.run(scenario())
    records = result["records"]
    assert sorted(record.status for record in records) == [js.CAPACITY, js.PUBLISHED]
    published = next(record for record in records if record.status == js.PUBLISHED)
    refused = next(record for record in records if record.status == js.CAPACITY)
    assert refused.error_class in {"capacity_rejected", "broker_pressure"}

    # The refusal is observable and the refused command is still retryable...
    refused_row = outbox_row(database, refused.job_id)
    assert refused_row["status"] == dbmod.OUTBOX_PENDING
    assert refused_row["last_error"] == refused.error_class
    assert es.get_command(database.connection, refused.command_id)["state"] == "pending"
    # ...while the accepted one is durably recorded as sent.
    assert outbox_row(database, published.job_id)["status"] == dbmod.OUTBOX_DONE
    # The older (already stored) command was not discarded to make room.
    assert result["stream"]["messages"] == 1

    # The second observable path: with the stream already at MaxMsgs the
    # publisher pauses before claiming anything.
    third, _third_payload = accept_command(database, key="third")
    paused = run_publish(publisher)
    assert paused == []
    assert metrics.paused >= 1
    assert outbox_row(database, third["job"]["id"])["status"] == dbmod.OUTBOX_PENDING
    assert database.get_job(third["job"]["id"])["status"] == "queued"
    assert json.loads(first_payload)["command_id"] == first["command_id"]
    assert json.loads(second_payload)["command_id"] == second["command_id"]


def run_publish(publisher: js.CommandPublisher, **kwargs: Any) -> list[js.PublishRecord]:
    """One publish pass on a fresh event loop (each phase owns its clients)."""

    async def scenario() -> list[js.PublishRecord]:
        await publisher.start()
        try:
            return await publisher.publish_due(now=time.time(), **kwargs)
        finally:
            await publisher.aclose()

    return asyncio.run(scenario())


@pytest.mark.loopback
def test_the_declared_stream_contract_is_idempotent_and_drift_is_refused(
    tmp_path: Path, nats_broker: NatsBroker
):
    database = open_db(tmp_path)
    config = config_for(nats_broker, max_msgs=17)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)

    async def scenario() -> None:
        await publisher.start()
        # Re-declaring the same contract is a no-op, not an error.
        assert (await transport.ensure_stream())["messages"] == 0
        assert (await transport.ensure_consumer())["consumer"] == "stt-worker"
        await publisher.aclose()
        # A second connection that would silently change the retention contract
        # is refused rather than accepted.
        drifted = js.NatsTaskTransport(config_for(nats_broker, max_msgs=999))
        await drifted.connect()
        try:
            with pytest.raises(js.TransportConfigError):
                await drifted.ensure_stream()
        finally:
            await drifted.close()

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# 6. MaxDeliver exhaustion through the real advisory
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_max_deliver_exhaustion_settles_terminally_and_keeps_a_completed_job(
    tmp_path: Path, nats_broker: NatsBroker
):
    """protocol-v1 section 9 on a real broker, including its precondition.

    A Job is completed for real and its delivery ACKed **before** the second
    command exists, so the two are never in flight together and the assertions
    do not depend on claim order. The second command is then driven to
    ``MaxDeliver`` while nobody holds it (the "Worker offline" shape), the
    broker's own ``MAX_DELIVERIES`` advisory is observed, and the terminal
    settlement is applied. The already-``completed`` Job must be untouched - by
    the monitor *and* by a direct ``settle_exhausted`` call.
    """
    database = open_db(tmp_path)
    config = config_for(nats_broker, max_deliver=2, ack_wait_seconds=1.0, nak_delay_seconds=0.1)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    monitor = js.ExhaustionMonitor(database, transport, config)

    done, done_payload = accept_command(database, key="done")

    # 1. Publish, authorize an attempt, and commit the canonical result.
    first_pass = run_publish(publisher)
    assert [record.status for record in first_pass] == [js.PUBLISHED]
    begin_result = begin(
        database,
        done,
        incarnation="inc_" + "a" * 32,
        start_request_id="sr_done",
        delivery_count=1,
        redelivered=False,
    )
    files = es.ResultFileStore(tmp_path / "results")
    submitted = es.submit_result(
        database,
        attempt_id=begin_result.attempt_id,
        file_store=files,
        inline_result_json='{"schema":"stt.result","text":"placeholder"}',
    )
    assert submitted.accepted
    assert database.get_job(done["job"]["id"])["status"] == "completed"
    assert es.get_command(database.connection, done["command_id"])["state"] == "satisfied"

    doomed, doomed_payload = accept_command(database, key="doomed")

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        advisory_sub = await transport.subscribe_max_deliver_advisories()
        consumer = js.TaskConsumer(transport, config)
        await consumer.start()

        # 2. Drain and ACK the completed Job's delivery before the second
        #    command is published at all.
        finished = (await consumer.fetch(batch=1, timeout=5.0))[0]
        assert finished.command_id == done["command_id"]
        await consumer.ack(finished)
        await wait_for_ack_pending(transport, 0)

        # 3. Publish the second command, then exhaust its deliveries.
        second_pass = await publisher.publish_due(now=time.time())
        assert [record.status for record in second_pass] == [js.PUBLISHED]

        # NAK every delivery, including the last one: the broker gives up when
        # the count reaches MaxDeliver and publishes MAX_DELIVERIES at that
        # moment (verified against nats 2.10: the advisory carries
        # `deliveries == max_deliver` and the message leaves the consumer's
        # pending set, which is exactly why the Server owes a terminal write).
        counts: list[int] = []
        for _ in range(20):
            delivery = (await consumer.fetch(batch=1, timeout=5.0))[0]
            assert delivery.command_id == doomed["command_id"]
            assert delivery.delivery_count <= config.max_deliver
            counts.append(delivery.delivery_count)
            await consumer.nak(delivery, delay=0.1)
            if delivery.delivery_count >= config.max_deliver:
                break
        assert counts[-1] == config.max_deliver

        # 4. The broker evaluates "exhausted" while a pull request is
        #    outstanding, so keep asking the way a live Worker does until the
        #    MAX_DELIVERIES advisory arrives. (Measured on the pinned image: an
        #    idle consumer whose last delivery merely lapses produces no
        #    advisory - nothing is exhausted until somebody asks again, and the
        #    message is still bounded by the stream's MaxAge.)
        advisory = None
        for _ in range(20):
            try:
                extra = await consumer.fetch(batch=1, timeout=0.5)
            except TimeoutError:
                extra = []
            if extra:
                await consumer.nak(extra[0], delay=0.1)
            try:
                advisory = await advisory_sub.next_msg(timeout=0.5)
                break
            except TimeoutError:
                continue
        assert advisory is not None, "the broker never published MAX_DELIVERIES"
        accepted_advisory = monitor.offer(advisory.data)
        settled = await monitor.drain()
        state_after = await transport.stream_state()
        cstate = await transport.consumer_state()
        await advisory_sub.unsubscribe()
        await consumer.stop()
        await publisher.aclose()
        return {
            "accepted_advisory": accepted_advisory,
            "settled": settled,
            "stream": state_after,
            "consumer": cstate,
        }

    result = asyncio.run(scenario())
    assert result["accepted_advisory"] is True
    assert result["settled"] == [doomed["command_id"]]

    assert es.get_command(database.connection, doomed["command_id"])["state"] == "exhausted"
    doomed_job = database.get_job(doomed["job"]["id"])
    assert doomed_job["status"] == "failed"
    envelope = json.loads(doomed_job["error_json"])
    assert envelope["code"] == "upstream_failed"
    assert envelope["retryable"] is False
    assert len(es.list_attempts(database.connection, doomed["command_id"])) == 0, (
        "the exhaustion path is terminal-only: it must not create an attempt"
    )
    assert outbox_row(database, doomed["job"]["id"])["status"] == dbmod.OUTBOX_DONE
    # The broker has given the message up (it is out of the consumer's pending
    # set, though still retained in the stream): without the durable terminal
    # write the command would be stranded in `sent` forever. That is exactly the
    # gap protocol-v1 section 9 closes.
    assert result["consumer"]["num_ack_pending"] == 0
    assert result["stream"]["messages"] >= 1

    # The completed Job is untouched, and a direct settlement cannot downgrade it.
    assert database.get_job(done["job"]["id"])["status"] == "completed"
    assert es.get_command(database.connection, done["command_id"])["state"] == "satisfied"
    re_settle = es.settle_exhausted(database, command_id=done["command_id"])
    assert re_settle.kind == "already_terminal"
    assert database.get_job(done["job"]["id"])["status"] == "completed"
    assert es.get_command(database.connection, done["command_id"])["state"] == "satisfied"
    assert json.loads(done_payload)["command_id"] == done["command_id"]
    assert json.loads(doomed_payload)["command_id"] == doomed["command_id"]


# --------------------------------------------------------------------------- #
# 7. Stale ACK race
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_a_stale_attempts_ack_decision_does_not_remove_the_current_delivery(
    tmp_path: Path, nats_broker: NatsBroker
):
    """C03 on a real broker, not only a 409 assertion.

    Attempt A is created for delivery 1. Its ACK-wait window expires, the broker
    redelivers (delivery 2), and the Worker's ``begin`` supersedes A and creates
    B. A is now stale and, per protocol-v1 section 6, must **not** ACK: the
    HOLD action is applied and the message must still be there for B. B then
    completes and ACKs, and only that ACK clears the delivery.
    """
    database = open_db(tmp_path)
    config = config_for(nats_broker, ack_wait_seconds=1.0, max_deliver=5)
    transport = js.NatsTaskTransport(config)
    publisher = js.CommandPublisher(database, transport, config)
    accepted, _payload = accept_command(database)

    async def scenario() -> dict[str, Any]:
        await publisher.start()
        await publisher.publish_due(now=time.time())
        await publisher.aclose()

        consumer_transport = js.NatsTaskTransport(config)
        consumer = js.TaskConsumer(consumer_transport, config)
        await consumer.start()

        first = (await consumer.fetch(batch=1, timeout=5.0))[0]
        attempt_a = begin(
            database,
            accepted,
            incarnation="inc_" + "a" * 32,
            start_request_id="sr_a",
            delivery_count=first.delivery_count,
            redelivered=first.redelivered,
        )
        assert attempt_a.action == "execute" and attempt_a.created is True

        # Let the ACK-wait window lapse without any ACK: the broker redelivers.
        await asyncio.sleep(1.4)
        second = (await consumer.fetch(batch=1, timeout=5.0))[0]
        attempt_b = begin(
            database,
            accepted,
            incarnation="inc_" + "b" * 32,
            start_request_id="sr_b",
            delivery_count=second.delivery_count,
            redelivered=second.redelivered,
        )
        assert attempt_b.created is True
        assert attempt_b.attempt_id != attempt_a.attempt_id
        assert es.get_attempt(database.connection, attempt_a.attempt_id)["state"] == "superseded"

        # A is stale. The action table must say HOLD, and applying it must not
        # touch the broker delivery.
        stale_action = js.broker_action_for("stale_attempt")
        assert stale_action == js.HOLD
        await consumer.perform(stale_action, second)
        held = await consumer_transport.consumer_state()
        still_there = await consumer.fetch(batch=1, timeout=3.0)
        assert [d.command_id for d in still_there] == [accepted["command_id"]], (
            "the stale attempt's decision removed the delivery the current "
            "attempt still needs"
        )
        # The current attempt now finishes and ACKs.
        await consumer.ack(still_there[0])
        after = await wait_for_ack_pending(consumer_transport, 0)
        await consumer.stop()
        await consumer_transport.close()
        return {
            "stale_action": stale_action,
            "held": held,
            "third_delivery_count": still_there[0].delivery_count,
            "after": after,
        }

    result = asyncio.run(scenario())
    assert result["held"]["num_ack_pending"] == 1
    assert result["third_delivery_count"] >= 3
    assert result["after"]["num_ack_pending"] == 0
    assert result["after"]["num_pending"] == 0
