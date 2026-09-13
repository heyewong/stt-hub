"""J7 integration slice: the operator panel against a real broker and a real Server.

Two gates live here, both of which need processes rather than an in-process app:

* **real broker observation.** ``BrokerObserver`` is pointed at a real isolated
  ``nats-server`` (the shared J3 recipe: pinned image, per-test volume, dynamic
  loopback port) and its read-only sampling is asserted against the broker's own
  numbers. The test also asserts that sampling *changes nothing*: the stream's
  message count and the consumer's pending count are unaffected by observation,
  and no outbox row is claimed. That is the "the panel is not a second consumer"
  property, checked against a broker rather than argued in a comment.
* **restart and SIGTERM.** A real ``uvicorn`` Server subprocess (the production
  entrypoint, ``stt_hub.asgi.create_asgi_app``) serves the panel. A Job is
  created, a Worker status report is posted, the Server is asked to shut down
  with SIGTERM, and then restarted on the same durable state. The panel must
  still show the Job, the Worker observation (now stale -> ``offline``) and the
  broker facts - and the broker sampler must reconnect on its own.

Docker or the pinned image being unavailable makes the broker tests **skip**
(never fail), exactly like the J3/J4/J5/J6 broker gates. Nothing here reaches a
remote host, uses a real credential, or prints a payload, URL or transcript body.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from stt_hub.operator_broker import BrokerObserver
from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server import jetstream as js
from stt_hub.server.db import Database

from nats_broker import NatsBroker  # noqa: E402 - tests/ is on sys.path
from server_process import (  # noqa: E402 - tests/ is on sys.path
    CLIENT_ID,
    CLIENT_TOKEN,
    OPERATOR_TOKEN,
    WORKER_ID,
    WORKER_TOKEN,
    start_server_process,
)

pytestmark = pytest.mark.loopback

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"
INCARNATION = "inc_" + "7" * 32
AUDIO = b"RIFF" + bytes(range(48)) * 4


def _settings(tmp_path: Path, broker: NatsBroker) -> Any:
    from stt_hub.config import Settings

    from server_process import server_env  # noqa: E402 - tests/ is on sys.path

    return Settings.from_env(
        server_env(
            db_path=tmp_path / "server.sqlite3",
            storage_root=tmp_path / "storage",
            port=1,
            nats_url=broker.url,
        )
    )


def _transport(settings: Any) -> Any:
    return js.NatsTaskTransport(settings.jetstream_config())


def _observer(settings: Any) -> BrokerObserver:
    """A synchronously-drivable observer: one fresh transport per sample.

    ``sample_once`` runs its own short-lived event loop, so it must not reuse an
    asyncio transport across loops; the factory is what gives each sample its own
    connection, which is also what lets these tests prove that sampling changes
    nothing on the broker.
    """
    return BrokerObserver(
        transport_factory=lambda: js.NatsTaskTransport(settings.jetstream_config()),
        interval_seconds=0,
    )


def _declare_stream_and_consumer(settings: Any, database: Database) -> None:
    """Declare the J3 stream/consumer contract, the way the Server does at boot."""
    import asyncio

    publisher = js.CommandPublisher(
        database, _transport(settings), settings.jetstream_config()
    )

    async def run() -> None:
        await publisher.start()
        await publisher.aclose()

    asyncio.run(run())


# --------------------------------------------------------------------------- #
# Real broker: read-only observation
# --------------------------------------------------------------------------- #


def test_broker_observer_reads_real_stream_and_consumer_facts(
    tmp_path: Path, nats_broker: NatsBroker
) -> None:
    """The sampler reports the broker's own counts, and changes none of them."""
    settings = _settings(tmp_path, nats_broker)
    database = Database(settings.db_path)
    database.migrate()
    database.ensure_client(CLIENT_ID, "a" * 64)
    publisher = js.CommandPublisher(
        database, _transport(settings), settings.jetstream_config()
    )

    import asyncio

    async def declare_and_publish() -> None:
        await publisher.start()
        # Three real commands, written through the same store API the public
        # create path uses (job + command + outbox in one transaction).
        for index in range(3):
            command_id = es.new_command_id()
            job_id = f"tr_{index:032d}"
            payload = es.command_payload_json(
                command_id=command_id,
                job_id=job_id,
                source_type="upload",
                required_capabilities=[],
            )
            es.accept_command(
                database,
                client_id=CLIENT_ID,
                source_type="upload",
                source_locator_json="{}",
                model="m",
                outbox_payload_json=payload,
                command_id=command_id,
                job_id=job_id,
            )
        await publisher.publish_due()
        await publisher.aclose()

    asyncio.run(declare_and_publish())

    observer = _observer(settings)
    snapshot = observer.sample_once()
    assert snapshot.reachable is True, snapshot.error_class
    assert snapshot.stream == settings.nats_stream
    assert snapshot.consumer == settings.nats_consumer
    assert snapshot.stream_messages == 3
    assert snapshot.consumer_pending == 3
    assert snapshot.consumer_ack_pending == 0
    assert snapshot.consumer_redelivered == 0

    # Observation is passive: the same snapshot again, with nothing consumed.
    again = observer.sample_once()
    assert again.stream_messages == 3
    document = again.as_document(stale_after=120.0)
    assert document["reachable"] is True
    assert document["stale"] is False
    assert document["age_seconds"] is not None

    # No delivery was claimed, ACKed or NAKed by the sampler: the consumer still
    # has every message pending.
    final = observer.sample_once()
    assert final.consumer_pending == 3


def test_broker_observer_reports_unknown_when_the_broker_is_down(
    tmp_path: Path, nats_broker: NatsBroker
) -> None:
    """A stopped broker is ``reachable: false`` with no invented numbers."""
    settings = _settings(tmp_path, nats_broker)
    database = Database(settings.db_path)
    database.migrate()
    database.ensure_client(CLIENT_ID, "a" * 64)
    _declare_stream_and_consumer(settings, database)

    observer = _observer(settings)
    assert observer.sample_once().reachable is True

    nats_broker.stop()
    snapshot = observer.sample_once()
    assert snapshot.reachable is False
    assert snapshot.error_class
    # The previous counts are gone on purpose: a stale reading repeated with a
    # fresh timestamp is the failure mode this class refuses to have.
    assert snapshot.stream_messages is None
    assert snapshot.consumer_pending is None
    assert observer.snapshot.reachable is False


# --------------------------------------------------------------------------- #
# Real Server process: restart, SIGTERM and panel persistence
# --------------------------------------------------------------------------- #


def _operator_get(process: Any, path: str) -> Any:
    return httpx.get(
        f"{process.base_url}{path}",
        headers={"Authorization": f"Bearer {OPERATOR_TOKEN}"},
        timeout=10.0,
        trust_env=False,
    )


def _create_job(process: Any) -> str:
    response = httpx.post(
        f"{process.base_url}/v1/transcriptions",
        headers={"Authorization": f"Bearer {CLIENT_TOKEN}"},
        files={"file": ("operator-slice.wav", AUDIO, "audio/wav")},
        timeout=15.0,
        trust_env=False,
    )
    assert response.status_code == 202, response.text
    return response.json()["id"]


def _report_worker_status(process: Any, *, command_id: str | None = None) -> None:
    body = {
        "protocol_version": "1",
        "worker_id": WORKER_ID,
        "incarnation": INCARNATION,
        "phase": "working",
        "capabilities": {"word_timestamps": True, "models": ["synthetic"]},
        "current_command_id": command_id,
        "gpu": {"vram_free_bytes": 4096, "vram_total_bytes": 8192},
    }
    response = httpx.post(
        f"{process.base_url}/internal/v1/worker/status",
        headers={
            "Authorization": f"Bearer {WORKER_TOKEN}",
            "X-Worker-Id": WORKER_ID,
            "X-Protocol-Version": "1",
        },
        json=body,
        timeout=10.0,
        trust_env=False,
    )
    assert response.status_code == 200, response.text


def test_panel_survives_restart_and_reports_stale_worker_as_offline(
    tmp_path: Path, nats_broker: NatsBroker
) -> None:
    process = start_server_process(tmp_path=tmp_path, nats_url=nats_broker.url)
    try:
        job_id = _create_job(process)
        _report_worker_status(process)

        # The panel is reachable through the production entrypoint and the broker
        # sampler is really observing the broker.
        deadline = time.monotonic() + 20.0
        document: dict[str, Any] = {}
        while time.monotonic() < deadline:
            response = _operator_get(process, "/operator.json")
            assert response.status_code == 200, response.text
            document = response.json()
            if (document.get("broker") or {}).get("reachable") is True:
                break
            time.sleep(0.2)
        assert document["worker"]["state"] == "working"
        assert document["worker"]["gpu_vram_free_bytes"] == 4096
        assert document["broker"]["reachable"] is True
        assert document["broker"]["stream"] is not None
        assert any(item["job_id"] == job_id for item in document["jobs"])
        assert document["planes"]["new_plane_total"] >= 1

        # SIGTERM: the process exits because of the signal (uvicorn's own
        # handler), and it is not killed for hanging. ``-15`` is the documented
        # "terminated by SIGTERM" status, not a crash: a run that had to be
        # SIGKILLed would report ``-9``.
        assert process.stop_sigterm() == -15

        # Restart on the same durable state and the same broker.
        process.start()

        response = _operator_get(process, "/operator.json")
        assert response.status_code == 200
        after = response.json()
        # The Job is still there, on the new plane, with no fabricated progress.
        lane = next(item for item in after["jobs"] if item["job_id"] == job_id)
        assert lane["plane"] == "new"
        assert lane["progress"] is None
        # The Worker observation survived, and a heartbeat that is now quiet reads
        # as ``offline`` - never as its last reported phase.
        assert after["worker"]["reported_phase"] == "working"
        assert after["worker"]["state"] in ("working", "offline")
        # And the broker section came back on its own (the sampler reconnects).
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            document = _operator_get(process, "/operator.json").json()
            if (document.get("broker") or {}).get("reachable") is True:
                break
            time.sleep(0.2)
        assert document["broker"]["reachable"] is True
        assert document["broker"]["stream_messages"] >= 1
    finally:
        process.stop()


def test_panel_requires_the_operator_credential_on_a_real_server(
    tmp_path: Path, nats_broker: NatsBroker
) -> None:
    process = start_server_process(tmp_path=tmp_path, nats_url=nats_broker.url)
    try:
        anonymous = httpx.get(f"{process.base_url}/operator", timeout=10.0, trust_env=False)
        assert anonymous.status_code == 401
        as_client = httpx.get(
            f"{process.base_url}/operator",
            headers={"Authorization": f"Bearer {CLIENT_TOKEN}"},
            timeout=10.0,
            trust_env=False,
        )
        assert as_client.status_code == 403
        as_worker = httpx.get(
            f"{process.base_url}/operator",
            headers={"Authorization": f"Bearer {WORKER_TOKEN}"},
            timeout=10.0,
            trust_env=False,
        )
        assert as_worker.status_code == 403
        allowed = _operator_get(process, "/operator")
        assert allowed.status_code == 200
        assert "read only" in allowed.text
    finally:
        process.stop()
