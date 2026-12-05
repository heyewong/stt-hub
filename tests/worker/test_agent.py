from __future__ import annotations

import asyncio
import json
import os
import stat
from pathlib import Path

from stt_hub.worker.agent import WorkerAgent
from stt_hub.worker.harness import NAKED, WorkerHarness

from .fakes import FakeConsumer, FakeDelivery, FakeInternal
from .test_harness import command_payload, config
from .fakes import RecordingBackend


class BlockedFetchConsumer(FakeConsumer):
    def __init__(self, delivery: FakeDelivery) -> None:
        super().__init__([delivery])
        self.fetch_started = asyncio.Event()
        self.release_fetch = asyncio.Event()

    async def fetch(self, *, batch: int = 1, timeout: float | None = None):
        self.fetch_started.set()
        await self.release_fetch.wait()
        return await super().fetch(batch=batch, timeout=timeout)


def test_control_during_fetch_does_not_start_a_new_delivery() -> None:
    async def scenario() -> None:
        delivery = FakeDelivery(command_id="cmd_" + "a" * 32, payload=command_payload())
        consumer = BlockedFetchConsumer(delivery)
        backend = RecordingBackend()
        harness = WorkerHarness(
            config=config(), consumer=consumer, internal=FakeInternal(), backend=backend
        )
        task = asyncio.create_task(harness.run_once())
        await consumer.fetch_started.wait()
        harness.control("pause")
        consumer.release_fetch.set()
        outcome = await task
        assert outcome.action == NAKED
        assert outcome.detail == "lifecycle_paused"
        assert backend.calls == 0
        assert delivery.acks == 0
        assert delivery.naks == [None]

    asyncio.run(scenario())


def test_agent_local_socket_controls_worker_without_exposing_credentials(tmp_path: Path) -> None:
    async def scenario() -> None:
        consumer = FakeConsumer()
        internal = FakeInternal()
        harness = WorkerHarness(
            config=config(status_interval_seconds=0.01),
            consumer=consumer,
            internal=internal,
            backend=RecordingBackend(),
        )
        agent = WorkerAgent(harness=harness, state_dir=tmp_path, start_ipc=False)
        await agent.start()
        try:
            assert agent.endpoint.kind == "unix"
            state_mode = stat.S_IMODE(agent.state_path.stat().st_mode)
            assert state_mode == 0o600
            state = json.loads(agent.state_path.read_text(encoding="utf-8"))
            encoded = json.dumps(state)
            assert "placeholder-worker-token" not in encoded
            assert "nats://" not in encoded

            status = await agent._handle_request({"action": "status"})
            assert status["ok"] is True
            assert status["status"]["accepting_load"] is True

            paused = await agent._handle_request({"action": "pause"})
            assert paused["lifecycle"]["state"] == "paused"
            assert paused["status"]["accepting_load"] is False
            before = len(internal.statuses)
            assert (await harness.run_once()).action == "none"
            assert len(consumer.actions) == 0
            assert len(internal.statuses) == before

            resumed = await agent._handle_request({"action": "resume"})
            assert resumed["lifecycle"]["state"] == "idle"
            agent.control("stop")
            rejected = await agent._handle_request({"action": "resume"})
            assert rejected["ok"] is False
        finally:
            await agent.close()
        assert not agent.state_path.exists()
        assert not Path(agent.endpoint.address).exists()

    asyncio.run(scenario())


def test_agent_stop_drains_loop_and_removes_discovery(tmp_path: Path) -> None:
    async def scenario() -> None:
        harness = WorkerHarness(
            config=config(status_interval_seconds=0.01),
            consumer=FakeConsumer(),
            internal=FakeInternal(),
            backend=RecordingBackend(),
        )
        agent = WorkerAgent(harness=harness, state_dir=tmp_path, start_ipc=False)
        task = asyncio.create_task(agent.run_forever())
        while not agent.started:
            await asyncio.sleep(0)
        response = await agent._handle_request({"action": "stop"})
        assert response["lifecycle"]["stop_requested"] is True
        await asyncio.wait_for(task, timeout=1.0)
        assert not agent.started
        assert not agent.state_path.exists()

    asyncio.run(scenario())


def test_agent_state_write_without_fchmod(tmp_path: Path, monkeypatch) -> None:
    """Windows has no ``os.fchmod``; writing the discovery file must still work."""
    monkeypatch.delattr(os, "fchmod", raising=False)
    harness = WorkerHarness(
        config=config(),
        consumer=FakeConsumer(),
        internal=FakeInternal(),
        backend=RecordingBackend(),
    )
    agent = WorkerAgent(harness=harness, state_dir=tmp_path, start_ipc=False)

    agent._write_state()

    state = json.loads(agent.state_path.read_text(encoding="utf-8"))
    assert state["worker_id"] == "w1"
    assert list(tmp_path.glob(".agent-*")) == []
