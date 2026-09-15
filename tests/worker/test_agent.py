from __future__ import annotations

import asyncio
import json
import stat
from pathlib import Path

from stt_hub.worker.agent import WorkerAgent
from stt_hub.worker.harness import WorkerHarness

from .fakes import FakeConsumer, FakeInternal
from .test_harness import config
from .fakes import RecordingBackend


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
