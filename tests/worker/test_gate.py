"""The wake gate is a tiny broker poller, not a second scheduler."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import pytest

from stt_hub.worker.gate import GateConfig, WakeGate
from stt_hub.worker.single_instance import SingleInstanceLock


class _FakeTransport:
    def __init__(self, pending: int) -> None:
        self.pending = pending
        self.closed = False

    async def connect(self) -> None:
        return None

    async def consumer_state(self) -> dict[str, int]:
        return {"num_pending": self.pending}

    async def close(self) -> None:
        self.closed = True


def _config(tmp_path: Path, **overrides: object) -> GateConfig:
    values: dict[str, object] = {
        "state_path": tmp_path / "w1.json",
        "nats_url": "nats://127.0.0.1:4222",
        "stream": "STT_TASKS",
        "consumer": "stt-worker",
        "subject": "stt.tasks.command",
        "launcher": str(tmp_path / "run-worker.cmd"),
        "wake_command": None,
        "interval_seconds": 5.0,
        "cooldown_seconds": 60.0,
    }
    values.update(overrides)
    return GateConfig(**values)  # type: ignore[arg-type]


def test_gate_reads_only_the_non_secret_wake_inputs(tmp_path: Path) -> None:
    env_file = tmp_path / "worker.env"
    env_file.write_text(
        "STT_HUB_WORKER_ID=w1\n"
        "STT_HUB_NATS_URL=nats://127.0.0.1:4222\n"
        "STT_HUB_NATS_STREAM=STT_TASKS\n"
        "STT_HUB_NATS_CONSUMER=stt-worker\n"
        f"STT_HUB_WORKER_LAUNCHER={tmp_path / 'run-worker.cmd'}\n"
        "STT_HUB_WORKER_GATE_INTERVAL_SECONDS=7\n",
        encoding="utf-8",
    )

    config = GateConfig.from_env({}, env_file=env_file, state_path=tmp_path / "w1.json")

    assert config.stream == "STT_TASKS"
    assert config.consumer == "stt-worker"
    assert config.interval_seconds == 7.0
    assert config.launcher == str(tmp_path / "run-worker.cmd")
    assert config.paused_marker.name == "w1.paused"
    assert config.asleep_marker.name == "w1.asleep"


def test_the_gate_sees_a_worker_that_holds_the_lock(tmp_path: Path) -> None:
    config = _config(tmp_path)
    gate = WakeGate(config)
    lock = SingleInstanceLock(config.lock_path)
    assert lock.acquire() is True
    try:
        assert gate._worker_alive() is True
    finally:
        lock.release()
    assert gate._worker_alive() is False


def test_the_gate_launches_once_when_work_is_pending(tmp_path: Path) -> None:
    gate = WakeGate(_config(tmp_path))
    gate._transport = _FakeTransport(3)  # type: ignore[assignment]
    launched: list[bool] = []
    gate._launch = lambda: launched.append(True)  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]

    async def drive() -> None:
        await gate.run(asyncio.Event())

    asyncio.run(drive())

    assert launched == [True]
    assert gate._config.gate_state_path.exists()
    assert '"state": "waking"' in gate._config.gate_state_path.read_text(encoding="utf-8")


def test_the_gate_does_not_wake_a_paused_worker(tmp_path: Path) -> None:
    config = _config(tmp_path)
    config.paused_marker.touch()
    gate = WakeGate(config)
    gate._transport = _FakeTransport(3)  # type: ignore[assignment]
    launched: list[bool] = []
    gate._launch = lambda: launched.append(True)  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]

    async def drive() -> None:
        await gate.run(asyncio.Event())

    asyncio.run(drive())

    assert launched == []
    assert '"state": "paused"' in config.gate_state_path.read_text(encoding="utf-8")


def test_a_failing_tick_does_not_end_the_gate(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The 10h soak lost the gate to one silent exception; keep looping instead."""
    config = _config(tmp_path)
    gate = WakeGate(config)
    gate._transport = _FakeTransport(0)  # type: ignore[assignment]
    probes = {"count": 0}

    def flaky_worker_alive() -> bool:
        probes["count"] += 1
        if probes["count"] == 1:
            raise RuntimeError("state directory hiccup")
        return False

    gate._worker_alive = flaky_worker_alive  # type: ignore[method-assign]

    async def stop_after_second_tick(_seconds: float, stop: asyncio.Event) -> None:
        if probes["count"] >= 2:
            stop.set()

    gate._sleep = stop_after_second_tick  # type: ignore[method-assign]

    with caplog.at_level(logging.INFO, logger="stt_hub.worker.gate"):
        asyncio.run(gate.run(asyncio.Event()))

    assert probes["count"] >= 2
    assert "gate.loop_failed" in caplog.text
    assert "gate.stopped" in caplog.text


def test_the_gate_has_its_own_single_instance_lock(tmp_path: Path) -> None:
    config = _config(tmp_path)
    assert config.gate_lock_path != config.lock_path

    first = SingleInstanceLock(config.gate_lock_path)
    second = SingleInstanceLock(config.gate_lock_path)
    assert first.acquire() is True
    try:
        assert second.acquire() is False
    finally:
        first.release()
