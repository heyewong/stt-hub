"""Worker heartbeat: the observation channel the host agent judges liveness by."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

from stt_hub.worker import heartbeat as hb
from stt_hub.worker.config import (
    ENV_HEARTBEAT_INTERVAL_SECONDS,
    ENV_HEARTBEAT_PATH,
    WorkerConfig,
    WorkerConfigError,
)


def test_payload_shape_is_the_agent_contract() -> None:
    body = hb.payload(at=1_700_000_000, pid=4242, unit="stt-hub-worker.service", seq=7)
    # The Windows agent parses exactly these keys; a rename silently turns every
    # heartbeat into `malformed`, which looks like a dead Worker.
    assert body == {
        "at": 1_700_000_000,
        "pid": 4242,
        "unit": "stt-hub-worker.service",
        "seq": 7,
        "phase": "idle",
    }
    assert set(body) == {"at", "pid", "unit", "seq", "phase"}


def test_write_once_is_atomic_and_leaves_no_tmp(tmp_path: Path) -> None:
    target = tmp_path / "nested" / "worker-heartbeat.json"
    written = hb.write_once(target, at=1_700_000_000, seq=3)

    assert json.loads(target.read_text(encoding="utf-8")) == written
    # A leftover .tmp would mean a reader can see half a document after a crash.
    assert list((tmp_path / "nested").iterdir()) == [target]


def test_write_once_replaces_previous_document(tmp_path: Path) -> None:
    target = tmp_path / "worker-heartbeat.json"
    hb.write_once(target, at=1_700_000_000, seq=1)
    hb.write_once(target, at=1_700_000_010, seq=2)
    body = json.loads(target.read_text(encoding="utf-8"))
    assert body["seq"] == 2
    assert body["at"] == 1_700_000_010


def test_seq_increases_monotonically_across_ticks(tmp_path: Path) -> None:
    writer = hb.HeartbeatWriter(tmp_path / "hb.json", interval=1.0)
    seqs = [writer.tick()["seq"] for _ in range(3)]
    assert seqs == [1, 2, 3]


def test_writer_carries_the_startup_phase(tmp_path: Path) -> None:
    writer = hb.HeartbeatWriter(tmp_path / "hb.json", interval=1.0)
    assert writer.tick()["phase"] == "idle"
    writer.set_phase("loading")
    assert writer.tick()["phase"] == "loading"
    writer.set_phase("idle")
    assert writer.tick()["phase"] == "idle"


def test_at_reflects_the_moment_of_the_write(tmp_path: Path) -> None:
    before = int(time.time())
    body = hb.write_once(tmp_path / "hb.json")
    after = int(time.time())
    # The agent compares `at` against its own clock, so this must be wall time.
    assert before <= body["at"] <= after


# ``asyncio.run`` needs a running event loop, and on Windows the default
# Proactor loop opens a loopback socketpair for its self-pipe. The suite's egress
# guard refuses any socket connect without the ``loopback`` hatch, so these two
# tests carry the marker *and* request the fixture (conftest enforces that the
# pair is used together). On Linux the loop uses a pipe and the hatch is a no-op.
@pytest.mark.loopback
def test_run_writes_immediately_then_stops_on_event(tmp_path: Path, loopback: None) -> None:
    import asyncio

    async def scenario() -> int:
        writer = hb.HeartbeatWriter(tmp_path / "hb.json", interval=0.01)
        stop = asyncio.Event()
        task = asyncio.create_task(writer.run(stop))
        await asyncio.sleep(0.05)
        stop.set()
        await task
        return json.loads((tmp_path / "hb.json").read_text(encoding="utf-8"))["seq"]

    # Immediate first write matters: a Worker that starts and is killed within the
    # first interval must still have left a heartbeat behind.
    assert asyncio.run(scenario()) >= 1


@pytest.mark.loopback
def test_writer_survives_an_unwritable_path(tmp_path: Path, loopback: None) -> None:
    import asyncio

    async def scenario() -> bool:
        # A directory where the file should be: every write fails with OSError.
        blocked = tmp_path / "hb.json"
        blocked.mkdir()
        writer = hb.HeartbeatWriter(blocked, interval=0.01)
        stop = asyncio.Event()
        task = asyncio.create_task(writer.run(stop))
        await asyncio.sleep(0.05)
        stop.set()
        await task
        return task.cancelled()

    # Swallowed on purpose: a full disk must not take the transcription process
    # down, and "heartbeat stopped moving" is itself the signal the agent watches.
    assert asyncio.run(scenario()) is False


def test_interval_must_be_positive(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        hb.HeartbeatWriter(tmp_path / "hb.json", interval=0)


def test_config_defaults_to_disabled() -> None:
    config = WorkerConfig(
        worker_id="w1", worker_token="t", server_url="http://x:1", nats_url="nats://x:4222"
    )
    # Empty means "no heartbeat", which the agent reports as `missing` - the
    # honest answer - rather than fabricating an alive Worker.
    assert config.heartbeat_path == ""
    assert config.heartbeat_interval_seconds == hb.DEFAULT_INTERVAL_SECONDS


def test_config_reads_heartbeat_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = str(tmp_path / "hb.json")
    # The Worker refuses to start without its identity, so these are part of the
    # fixture too; only the heartbeat variables are under test here.
    monkeypatch.setenv("STT_HUB_WORKER_ID", "w1")
    monkeypatch.setenv("STT_HUB_WORKER_TOKEN", "t")
    monkeypatch.setenv("STT_HUB_SERVER_URL", "http://127.0.0.1:8188")
    monkeypatch.setenv("STT_HUB_NATS_URL", "nats://127.0.0.1:4222")
    monkeypatch.setenv(ENV_HEARTBEAT_PATH, path)
    monkeypatch.setenv(ENV_HEARTBEAT_INTERVAL_SECONDS, "5")
    config = WorkerConfig.from_env()
    assert config.heartbeat_path == path
    assert config.heartbeat_interval_seconds == 5.0
    # The redaction contract says "no path", and the heartbeat path is a path.
    assert "heartbeat_enabled" in config.redacted()
    assert path not in json.dumps(config.redacted())


def test_heartbeat_keys_are_valid_in_a_worker_env_file(tmp_path: Path) -> None:
    """The Windows installer writes heartbeat settings into ``worker.env``.

    That file is parsed by the strict env-file grammar, so a key that
    ``WorkerConfig`` reads from ``os.environ`` is not enough: it must also be
    accepted from the file the installed launcher actually uses.
    """
    from stt_hub import secrets

    path = tmp_path / "worker.env"
    path.write_text(
        "STT_HUB_WORKER_HEARTBEAT=C:\\Users\\me\\AppData\\Local\\stt-hub\\worker-heartbeat.json\n"
        "STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS=5\n",
        encoding="utf-8",
    )

    assert secrets.read_env_file(path) == {
        "STT_HUB_WORKER_HEARTBEAT": r"C:\Users\me\AppData\Local\stt-hub\worker-heartbeat.json",
        "STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS": "5",
    }


def test_boot_and_startup_keys_are_valid_in_a_worker_env_file(tmp_path: Path) -> None:
    from stt_hub import secrets

    path = tmp_path / "worker.env"
    path.write_text(
        "STT_HUB_WORKER_LOG=C:\\Users\\me\\stt-hub\\logs\\worker.log\n"
        "STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS=180\n",
        encoding="utf-8",
    )

    assert secrets.read_env_file(path) == {
        "STT_HUB_WORKER_LOG": r"C:\Users\me\stt-hub\logs\worker.log",
        "STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS": "180",
    }


def test_config_refuses_a_non_positive_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STT_HUB_WORKER_ID", "w1")
    monkeypatch.setenv("STT_HUB_WORKER_TOKEN", "t")
    monkeypatch.setenv("STT_HUB_SERVER_URL", "http://127.0.0.1:8188")
    monkeypatch.setenv("STT_HUB_NATS_URL", "nats://127.0.0.1:4222")
    monkeypatch.setenv(ENV_HEARTBEAT_INTERVAL_SECONDS, "0")
    with pytest.raises(WorkerConfigError):
        WorkerConfig.from_env()


def test_config_error_never_echoes_the_value(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STT_HUB_WORKER_ID", "w1")
    monkeypatch.setenv("STT_HUB_WORKER_TOKEN", "t")
    monkeypatch.setenv("STT_HUB_SERVER_URL", "http://127.0.0.1:8188")
    monkeypatch.setenv("STT_HUB_NATS_URL", "nats://127.0.0.1:4222")
    monkeypatch.setenv(ENV_HEARTBEAT_INTERVAL_SECONDS, "not-a-number")
    with pytest.raises(WorkerConfigError) as excinfo:
        WorkerConfig.from_env()
    assert "not-a-number" not in str(excinfo.value)


@pytest.mark.loopback
def test_cli_writes_a_file(tmp_path: Path, loopback: None) -> None:
    target = tmp_path / "hb.json"
    assert hb.main(["--path", str(target), "--interval", "0.01", "--seconds", "0.05"]) == 0
    assert json.loads(target.read_text(encoding="utf-8"))["unit"] == "stt-hub-worker.service"


@pytest.mark.loopback
def test_run_starts_the_heartbeat_and_stops_it_before_the_harness(
    tmp_path: Path, loopback: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The process wiring: heartbeat written while the harness runs, then stops.

    Shutdown ordering matters. If the writer outlived the harness, the agent would
    keep seeing a fresh heartbeat from a Worker that is already gone - the exact
    false "alive" the file exists to prevent.
    """
    import asyncio

    from stt_hub.worker.config import WorkerConfig
    from stt_hub.worker.run import run as run_worker

    heartbeat_path = tmp_path / "hb.json"
    config = WorkerConfig(
        worker_id="w1",
        worker_token="t",
        server_url="http://127.0.0.1:8188",
        nats_url="nats://127.0.0.1:4222",
        heartbeat_path=str(heartbeat_path),
        heartbeat_interval_seconds=0.01,
    )

    seen: dict[str, object] = {}

    class FakeHarness:
        async def start(self) -> None:
            seen["started"] = True

        async def run_forever(self, *, stop_event) -> None:
            # Give the heartbeat task a chance to write at least once.
            await asyncio.sleep(0.05)
            seen["beats_during_run"] = (
                json.loads(heartbeat_path.read_text(encoding="utf-8"))["seq"]
                if heartbeat_path.exists()
                else 0
            )
            stop_event.set()

        async def stop(self) -> None:
            seen["stopped_at"] = (
                json.loads(heartbeat_path.read_text(encoding="utf-8"))["seq"]
                if heartbeat_path.exists()
                else 0
            )

    asyncio.run(run_worker(config, harness=FakeHarness()))

    assert seen["started"] is True
    assert seen["beats_during_run"] >= 1
    # No further writes after the harness stopped: the file is frozen at the
    # sequence the harness saw at shutdown.
    frozen = seen["stopped_at"]
    time.sleep(0.05)
    assert json.loads(heartbeat_path.read_text(encoding="utf-8"))["seq"] == frozen


@pytest.mark.loopback
def test_the_heartbeat_starts_in_loading_before_the_harness_is_ready(
    tmp_path: Path, loopback: None
) -> None:
    """A model load must be observable while it happens, not only after it ends."""
    import asyncio

    from stt_hub.worker.run import _start_heartbeat

    path = tmp_path / "hb.json"
    writer = hb.HeartbeatWriter(path, interval=0.01)

    async def scenario() -> tuple[str, str]:
        stop = asyncio.Event()
        task = _start_heartbeat(writer, stop)
        loading = json.loads(path.read_text(encoding="utf-8"))["phase"]
        writer.set_phase("idle")
        writer.tick()
        started = json.loads(path.read_text(encoding="utf-8"))["phase"]
        stop.set()
        if task is not None:
            await task
        return loading, started

    assert asyncio.run(scenario()) == ("loading", "idle")
