"""The wake gate is a tiny broker poller, not a second scheduler."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import time
from pathlib import Path

import pytest

from stt_hub.worker import gate as gate_module
from stt_hub.worker.gate import GateConfig, WakeGate
from stt_hub.worker.heartbeat import write_once
from stt_hub.worker.single_instance import SingleInstanceLock, lock_is_held


class _FakeTransport:
    def __init__(self, pending: int, ack_pending: int = 0) -> None:
        self.pending = pending
        self.ack_pending = ack_pending
        self.closed = False

    async def connect(self) -> None:
        return None

    async def consumer_state(self) -> dict[str, int]:
        return {
            "num_pending": self.pending,
            "num_ack_pending": self.ack_pending,
        }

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
        "heartbeat_path": None,
        "startup_timeout_seconds": 180.0,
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
        f"STT_HUB_WORKER_HEARTBEAT={tmp_path / 'worker-heartbeat.json'}\n"
        "STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS=90\n"
        "STT_HUB_WORKER_GATE_INTERVAL_SECONDS=7\n",
        encoding="utf-8",
    )

    config = GateConfig.from_env({}, env_file=env_file, state_path=tmp_path / "w1.json")

    assert config.stream == "STT_TASKS"
    assert config.consumer == "stt-worker"
    assert config.interval_seconds == 7.0
    assert config.launcher == str(tmp_path / "run-worker.cmd")
    assert config.heartbeat_path == str(tmp_path / "worker-heartbeat.json")
    assert config.startup_timeout_seconds == 90.0
    assert config.paused_marker.name == "w1.paused"
    assert config.asleep_marker.name == "w1.asleep"


def test_windows_console_children_get_create_no_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gate_module.os, "name", "nt")

    flags = gate_module._windows_creationflags(new_process_group=True)

    assert flags is not None
    assert flags & gate_module._WIN32_CREATE_NO_WINDOW
    assert flags & gate_module._WIN32_CREATE_NEW_PROCESS_GROUP


def test_windows_launcher_does_not_open_a_console_window(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _config(tmp_path)
    gate = WakeGate(config)
    calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    class _LauncherPath:
        def __init__(self, value: object) -> None:
            self.value = str(value)
            self.parent = "/tmp"

        def __str__(self) -> str:
            return self.value

    monkeypatch.setattr(gate_module, "Path", _LauncherPath)
    monkeypatch.setattr(gate_module.os, "name", "nt")
    monkeypatch.setattr(
        gate_module.subprocess,
        "Popen",
        lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    gate._launch()

    assert len(calls) == 1
    args, kwargs = calls[0]
    assert args[0][0].lower().endswith("cmd.exe")
    assert kwargs["creationflags"] == (
        gate_module._WIN32_CREATE_NO_WINDOW
        | gate_module._WIN32_CREATE_NEW_PROCESS_GROUP
    )
    assert kwargs["stdout"] is subprocess.DEVNULL
    assert kwargs["stderr"] is subprocess.DEVNULL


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


def test_the_gate_wakes_when_only_an_unacked_delivery_remains(tmp_path: Path) -> None:
    """A dead Worker leaves ack_pending=1/num_pending=0; wake instead of waiting."""
    gate = WakeGate(_config(tmp_path))
    gate._transport = _FakeTransport(0, ack_pending=1)  # type: ignore[assignment]
    launched: list[bool] = []
    gate._launch = lambda: launched.append(True)  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]

    async def drive() -> None:
        await gate.run(asyncio.Event())

    asyncio.run(drive())

    assert launched == [True]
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


def test_the_liveness_probe_does_not_rewrite_the_worker_lock(tmp_path: Path) -> None:
    """A probe that writes its own PID destroys the watchdog's only evidence."""
    lock_path = tmp_path / "w1.lock"
    lock_path.write_text("4242", encoding="ascii")
    old = time.time() - 3600
    os.utime(lock_path, (old, old))
    before = lock_path.read_bytes()

    assert lock_is_held(lock_path) is False
    assert lock_path.read_bytes() == before
    assert lock_path.stat().st_mtime == pytest.approx(old, abs=1)


def test_the_lock_is_byte_zero_and_the_pid_lives_in_the_sidecar(tmp_path: Path) -> None:
    """Windows locks at the OS file pointer; append mode used to lock EOF."""
    lock_path = tmp_path / "w1.lock"
    pid_path = tmp_path / "w1.lock.pid"
    lock = SingleInstanceLock(lock_path, pid_path=pid_path)

    assert lock.acquire() is True
    try:
        assert lock_path.read_bytes() == b"0"
        assert pid_path.read_text(encoding="ascii") == str(os.getpid())
        assert lock_is_held(lock_path) is True
    finally:
        lock.release()


def test_an_existing_pid_lock_file_is_not_truncated(tmp_path: Path) -> None:
    """Upgrade path: an old 4/5-byte PID file must keep working in place."""
    lock_path = tmp_path / "w1.lock"
    lock_path.write_text("4242", encoding="ascii")
    lock = SingleInstanceLock(lock_path, pid_path=tmp_path / "w1.lock.pid")

    assert lock.acquire() is True
    try:
        assert lock_path.read_bytes() == b"4242"
    finally:
        lock.release()


def test_gate_state_records_the_worker_phase(tmp_path: Path) -> None:
    config = _config(tmp_path, heartbeat_path=str(tmp_path / "hb.json"))
    gate = WakeGate(config)
    lock = SingleInstanceLock(
        config.lock_path,
        pid_path=config.lock_path.with_name(config.lock_path.name + ".pid"),
    )
    assert lock.acquire() is True
    write_once(Path(config.heartbeat_path), pid=os.getpid(), seq=1, phase="loading")

    async def one_tick() -> None:
        stop = asyncio.Event()

        async def stop_after_tick(_seconds: float, event: asyncio.Event) -> None:
            event.set()

        gate._sleep = stop_after_tick  # type: ignore[method-assign]
        await gate._tick(stop)

    try:
        asyncio.run(one_tick())
    finally:
        lock.release()

    document = json.loads(config.gate_state_path.read_text(encoding="utf-8"))
    assert document["state"] == "running"
    assert document["worker_pid"] == os.getpid()
    assert document["worker_phase"] == "loading"
    assert "state_since" in document


def test_state_since_only_moves_when_the_state_changes(tmp_path: Path) -> None:
    gate = WakeGate(_config(tmp_path))
    gate._write_state("running", None)
    first = json.loads(gate._config.gate_state_path.read_text(encoding="utf-8"))
    time.sleep(0.01)
    gate._write_state("running", None)
    second = json.loads(gate._config.gate_state_path.read_text(encoding="utf-8"))

    assert second["state_since"] == first["state_since"]
    assert second["updated_at"] >= first["updated_at"]

    gate._write_state("waking", 1)
    third = json.loads(gate._config.gate_state_path.read_text(encoding="utf-8"))
    assert third["state_since"] > second["state_since"]


def _hold_stale_lock(config: GateConfig) -> SingleInstanceLock:
    lock = SingleInstanceLock(
        config.lock_path,
        pid_path=config.lock_path.with_name(config.lock_path.name + ".pid"),
    )
    assert lock.acquire() is True
    old = time.time() - 3600
    os.utime(config.lock_path, (old, old))
    return lock


def test_the_gate_reads_the_unlocked_pid_sidecar(tmp_path: Path) -> None:
    """Windows hides the locked bytes of ``w1.lock`` from other processes."""
    config = _config(tmp_path)
    lock = _hold_stale_lock(config)
    try:
        assert WakeGate(config)._lock_pid() == os.getpid()
    finally:
        lock.release()


def test_the_gate_kills_a_worker_stuck_before_its_first_heartbeat(tmp_path: Path) -> None:
    config = _config(tmp_path, heartbeat_path=str(tmp_path / "hb.json"))
    lock = _hold_stale_lock(config)
    gate = WakeGate(config)
    gate._transport = _FakeTransport(1)  # type: ignore[assignment]
    killed: list[int] = []
    gate._terminate_worker = lambda pid: killed.append(pid) or True  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]
    try:
        asyncio.run(gate.run(asyncio.Event()))
    finally:
        lock.release()

    assert killed == [os.getpid()]
    state = json.loads(config.gate_state_path.read_text(encoding="utf-8"))
    assert state["state"] == "watchdog_killed"
    assert state["watchdog_kills"] == 1


def test_a_fresh_loading_heartbeat_is_not_killed(tmp_path: Path) -> None:
    heartbeat_path = tmp_path / "hb.json"
    config = _config(tmp_path, heartbeat_path=str(heartbeat_path))
    lock = _hold_stale_lock(config)
    write_once(heartbeat_path, pid=os.getpid(), seq=1, phase="loading")
    gate = WakeGate(config)
    gate._transport = _FakeTransport(1)  # type: ignore[assignment]
    killed: list[int] = []
    gate._terminate_worker = lambda pid: killed.append(pid) or True  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]
    try:
        asyncio.run(gate.run(asyncio.Event()))
    finally:
        lock.release()

    assert killed == []
    assert '"state": "running"' in config.gate_state_path.read_text(encoding="utf-8")


def test_a_stale_but_started_worker_is_never_killed_by_the_startup_watchdog(
    tmp_path: Path,
) -> None:
    """A long synchronous inference may freeze the heartbeat; that is not startup."""
    heartbeat_path = tmp_path / "hb.json"
    config = _config(tmp_path, heartbeat_path=str(heartbeat_path))
    lock = _hold_stale_lock(config)
    write_once(
        heartbeat_path,
        pid=os.getpid(),
        at=time.time() - 3600,
        seq=100,
        phase="working",
    )
    gate = WakeGate(config)
    gate._transport = _FakeTransport(1)  # type: ignore[assignment]
    killed: list[int] = []
    gate._terminate_worker = lambda pid: killed.append(pid) or True  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]
    try:
        asyncio.run(gate.run(asyncio.Event()))
    finally:
        lock.release()

    assert killed == []


def test_the_gate_does_not_watchdog_without_a_heartbeat_path(tmp_path: Path) -> None:
    config = _config(tmp_path)
    lock = _hold_stale_lock(config)
    gate = WakeGate(config)
    gate._transport = _FakeTransport(1)  # type: ignore[assignment]
    killed: list[int] = []
    gate._terminate_worker = lambda pid: killed.append(pid) or True  # type: ignore[method-assign]

    async def stop_after_one_sleep(_seconds: float, stop: asyncio.Event) -> None:
        stop.set()

    gate._sleep = stop_after_one_sleep  # type: ignore[method-assign]
    try:
        asyncio.run(gate.run(asyncio.Event()))
    finally:
        lock.release()

    assert killed == []


def test_the_gate_does_not_retry_taskkill_on_the_same_pid(tmp_path: Path) -> None:
    config = _config(tmp_path, heartbeat_path=str(tmp_path / "hb.json"))
    lock = _hold_stale_lock(config)
    gate = WakeGate(config)
    gate._transport = _FakeTransport(1)  # type: ignore[assignment]
    killed: list[int] = []
    gate._terminate_worker = lambda pid: killed.append(pid) or True  # type: ignore[method-assign]
    sleeps = {"count": 0}

    async def stop_after_two_sleeps(_seconds: float, stop: asyncio.Event) -> None:
        sleeps["count"] += 1
        if sleeps["count"] >= 2:
            stop.set()

    gate._sleep = stop_after_two_sleeps  # type: ignore[method-assign]
    try:
        asyncio.run(gate.run(asyncio.Event()))
    finally:
        lock.release()

    assert killed == [os.getpid()]
    assert sleeps["count"] >= 2
