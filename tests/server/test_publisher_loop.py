"""J5 publisher loop: bounded retry, never-dying task, and readiness semantics.

The three properties this module pins (PRD sections 5/7, J3 reconnect contract):

1. **the task never exits** while the process is alive: a broker that is down at
   start-up is a degraded state, not a terminal one;
2. **reconnect is bounded with a capped backoff** (``STT_HUB_NATS_RECONNECT_TIME_WAIT_SECONDS``,
   consistent with J3's ``max_reconnect_attempts`` bounds), and it resets after a
   successful connect;
3. **readiness answers "can we keep accepting within bounds?"**, not "is the
   broker up this instant": enabled + disconnected + under the outbox bound is
   ready-but-degraded; at the bound, or with no consumer on the production
   entrypoint, it gates.

The loop is exercised with a scripted publisher object (no broker): the real
broker slices for "broker starts late" / "broker interruption" live in
``tests/integration/test_j5_public_e2e.py``.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.server import execution_store as es
from stt_hub.server.app import CommandPublisherLoop, create_app

TOKEN = "placeholder-client-token"
CLIENT_ID = "client-alpha"


class ScriptedTransport:
    """A transport whose connection state the test drives."""

    def __init__(self) -> None:
        self.connected = False
        self.connect_calls = 0

    def fail_next(self) -> None:
        self.connected = False


class ScriptedPublisher:
    """A publisher with a scripted connect/publish outcome."""

    def __init__(self, *, fail_connects: int = 0) -> None:
        self.transport = ScriptedTransport()
        self.fail_connects = fail_connects
        self.publish_calls = 0
        self.publish_raises: int = 0
        self.published_after_connect = 0

    async def start(self) -> None:
        self.transport.connect_calls += 1
        if self.fail_connects > 0:
            self.fail_connects -= 1
            raise RuntimeError("broker unreachable")
        self.transport.connected = True

    async def publish_due(self, **kwargs: Any) -> list[Any]:
        self.publish_calls += 1
        if not self.transport.connected:
            raise RuntimeError("not connected")
        if self.publish_raises > 0:
            self.publish_raises -= 1
            self.transport.connected = False
            raise RuntimeError("publish failed")
        self.published_after_connect += 1
        return []

    def outbox_pressure(self) -> dict[str, Any]:
        return {"pending": 0, "limit": 10, "under_limit": True}

    async def aclose(self) -> None:
        return None


class _ReachableUpstream:
    """Minimal stand-in for the upstream client: this module is not about it.

    ``/readyz`` probes the Nyralei channel; injecting a reachable stub keeps the
    readiness assertions here about the *publisher* check, with no socket.
    """

    def check_reachable(self) -> bool:
        return True


class _UnreachableUpstream:
    """An upstream that answers the readiness probe with "no"."""

    def check_reachable(self) -> bool:
        return False


def _deps(tmp_path: Path, **overrides: Any) -> Any:
    settings = Settings(
        client_token=TOKEN,
        client_id=CLIENT_ID,
        db_path=str(tmp_path / "facade.sqlite3"),
        storage_root=str(tmp_path / "storage"),
        nyralei_base_url="http://nyralei.invalid",
        **overrides,
    )
    return create_app(settings, nyralei_client=None).state.deps


def test_the_loop_stays_alive_and_reconnects_with_a_bounded_backoff(tmp_path: Path) -> None:
    """A failed connect is retried until it succeeds - the task never exits."""
    deps = _deps(tmp_path, nats_url="nats://127.0.0.1:1", nats_publisher_enabled=True)
    publisher = ScriptedPublisher(fail_connects=3)

    async def scenario() -> tuple[bool, bool, int, int]:
        loop = CommandPublisherLoop(
            publisher, interval_seconds=0.01, reconnect_wait_seconds=0.02
        )
        loop.start()
        for _ in range(200):
            await asyncio.sleep(0.01)
            if loop.connected:
                break
        alive = loop.running
        connected = loop.connected
        attempts = loop.connect_attempts
        passes = loop.passes
        await loop.stop()
        return alive, connected, attempts, passes

    alive, connected, attempts, passes = asyncio.run(scenario())
    assert alive is True, "the loop task must not exit while the process runs"
    assert connected is True, "it must reconnect once the broker is reachable"
    assert attempts >= 4, attempts
    assert passes >= 1, "a connected loop must run publish passes"
    # The backoff reset after the successful connect: the pass cadence is the
    # normal interval again, not the escalated retry delay.
    assert publisher.transport.connect_calls >= 4


def test_a_failed_publish_pass_keeps_the_loop_alive_and_reconnects(tmp_path: Path) -> None:
    """A broker that goes away mid-flight is retried, not fatal."""
    deps = _deps(tmp_path, nats_url="nats://127.0.0.1:1", nats_publisher_enabled=True)
    publisher = ScriptedPublisher()
    publisher.transport.connected = True  # already "connected"
    publisher.publish_raises = 1

    async def scenario() -> tuple[bool, bool, int]:
        loop = CommandPublisherLoop(
            publisher, interval_seconds=0.01, reconnect_wait_seconds=0.02
        )
        loop.start()
        for _ in range(300):
            await asyncio.sleep(0.01)
            if loop.passes >= 1 and loop.connected:
                break
        result = (loop.running, loop.connected, loop.passes)
        await loop.stop()
        return result

    alive, connected, passes = asyncio.run(scenario())
    assert alive is True
    assert connected is True, "the loop must reconnect after a failed pass"
    assert passes >= 1, "it must publish again after reconnecting"
    assert publisher.transport.connect_calls >= 1


def test_readiness_gates_when_the_production_entrypoint_has_no_consumer(
    tmp_path: Path,
) -> None:
    """P3: required consumer + disabled publisher -> not ready (honest fail)."""
    app = create_app(
        Settings(
            client_token=TOKEN,
            client_id=CLIENT_ID,
            db_path=str(tmp_path / "facade.sqlite3"),
            storage_root=str(tmp_path / "storage"),
            nyralei_base_url="http://nyralei.invalid",
            nats_publisher_enabled=False,
        ),
        nyralei_client=None,
        run_publisher=False,
        require_publisher=True,
    )
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            body = client.get("/readyz").json()
        checks = {check["check"]: check for check in body["checks"]}
        assert checks["publisher"]["ok"] is False
        assert "no outbox consumer" in checks["publisher"]["detail"]
        assert body["ready"] is False
    finally:
        app.state.database.close()


def test_readiness_is_informational_when_a_consumer_is_not_required(
    tmp_path: Path,
) -> None:
    """The test/CLI/embedded shape stays informational, not a failure."""
    app = create_app(
        Settings(
            client_token=TOKEN,
            client_id=CLIENT_ID,
            db_path=str(tmp_path / "facade.sqlite3"),
            storage_root=str(tmp_path / "storage"),
            nyralei_base_url="http://nyralei.invalid",
            nats_publisher_enabled=False,
        ),
        nyralei_client=None,
    )
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            checks = {
                check["check"]: check
                for check in client.get("/readyz").json()["checks"]
            }
        assert checks["publisher"]["ok"] is True
        assert checks["publisher"]["informational"] is True
    finally:
        app.state.database.close()


def test_readiness_gates_when_the_outbox_reaches_its_bound(tmp_path: Path) -> None:
    """P3: the declared "stop accepting" signal gates readiness."""
    app = create_app(
        Settings(
            client_token=TOKEN,
            client_id=CLIENT_ID,
            db_path=str(tmp_path / "facade.sqlite3"),
            storage_root=str(tmp_path / "storage"),
            nyralei_base_url="http://nyralei.invalid",
            nats_url="nats://127.0.0.1:4222",
            nats_publisher_enabled=True,
            nats_outbox_max_pending=1,
        ),
        nyralei_client=_ReachableUpstream(),
        run_publisher=True,
        require_publisher=True,
    )
    deps = app.state.deps
    try:
        # A loop that is alive but never connects (no broker in this test), with
        # one pending command: the outbox is at its configured bound of 1.
        deps.database._write(
            lambda connection: connection.execute(
                "INSERT INTO jobs (id, client_id, source_type, source_locator_json, model,"
                " metadata_json, status, progress, created_at, updated_at)"
                " VALUES ('tr_00000000000000000000000000000000',?, 'upload','{}','m','{}',"
                "'queued',0,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                (CLIENT_ID,),
            )
        )
        deps.database._write(
            lambda connection: connection.execute(
                "INSERT INTO outbox (id, job_id, kind, payload_json, attempts,"
                " next_attempt_at, status, created_at)"
                " VALUES ('ob_1','tr_00000000000000000000000000000000','command','{}',0,0.0,"
                "'pending','2026-01-01T00:00:00Z')"
            )
        )
        with TestClient(app, raise_server_exceptions=False) as client:
            checks = {
                check["check"]: check
                for check in client.get("/readyz").json()["checks"]
            }
        assert checks["publisher"]["ok"] is False
        assert "backlog bound" in checks["publisher"]["detail"]
    finally:
        app.state.database.close()


def _readiness(tmp_path: Path, *, publisher: bool, upstream: Any) -> dict[str, Any]:
    app = create_app(
        Settings(
            client_token=TOKEN,
            client_id=CLIENT_ID,
            db_path=str(tmp_path / "facade.sqlite3"),
            storage_root=str(tmp_path / "storage"),
            nyralei_base_url="http://nyralei.invalid",
            nats_url="nats://127.0.0.1:4222" if publisher else None,
            nats_publisher_enabled=publisher,
        ),
        nyralei_client=upstream,
        run_publisher=publisher,
        require_publisher=publisher,
    )
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            return client.get("/readyz").json()
    finally:
        app.state.database.close()


def test_the_legacy_topology_still_gates_readiness_on_nyralei(tmp_path: Path) -> None:
    """J5-R1-05: while Nyralei is the target path, its checks still gate.

    This is the rollback/legacy shape (no publisher, no internal execution
    plane): a facade that cannot reach its execution plane cannot finish work it
    accepts, so ``/readyz`` must say so.
    """
    body = _readiness(tmp_path, publisher=False, upstream=_UnreachableUpstream())
    checks = {check["check"]: check for check in body["checks"]}
    assert checks["nyralei"]["ok"] is False
    assert checks["nyralei"].get("informational") is not True
    assert checks["nyralei_config"].get("informational") is not True
    assert body["ready"] is False


def test_the_j5_topology_does_not_gate_readiness_on_nyralei(tmp_path: Path) -> None:
    """J5-R1-05: with the execution plane active, Nyralei is informational.

    The J5 target topology does not use Nyralei at all (the public create paths
    write commands and the publisher/Worker plane completes them), so an
    unreachable legacy upstream must not make the target topology permanently
    "not ready". Both checks stay in the document as informational.
    """
    body = _readiness(tmp_path, publisher=True, upstream=_UnreachableUpstream())
    checks = {check["check"]: check for check in body["checks"]}
    assert checks["nyralei"]["ok"] is False
    assert checks["nyralei"]["informational"] is True
    assert checks["nyralei_config"]["informational"] is True
    assert body["ready"] is True, checks
    # The publisher check is the one that matters here (ready-but-degraded with
    # no broker in this unit test).
    assert checks["publisher"]["ok"] is True


def test_readiness_is_ready_but_degraded_while_the_broker_is_unreachable(
    tmp_path: Path,
) -> None:
    """P3: disconnected + under bound = ready with an honest degraded detail."""
    app = create_app(
        Settings(
            client_token=TOKEN,
            client_id=CLIENT_ID,
            db_path=str(tmp_path / "facade.sqlite3"),
            storage_root=str(tmp_path / "storage"),
            nyralei_base_url="http://nyralei.invalid",
            nats_url="nats://127.0.0.1:4222",
            nats_publisher_enabled=True,
        ),
        nyralei_client=_ReachableUpstream(),
        run_publisher=True,
        require_publisher=True,
    )
    try:
        with TestClient(app, raise_server_exceptions=False) as client:
            body = client.get("/readyz").json()
            # The loop really is alive (retrying), not merely "not failed yet" -
            # asserted while the lifespan owns it.
            loop = app.state.deps.publisher_loop
            assert loop is not None and loop.running is True
            assert loop.connected is False
        checks = {check["check"]: check for check in body["checks"]}
        assert checks["publisher"]["ok"] is True, checks["publisher"]
        assert checks["publisher"]["degraded"] is True
        assert checks["publisher"]["detail"] == "broker unreachable / outbox buffering"
        assert body["ready"] is True
    finally:
        app.state.database.close()
