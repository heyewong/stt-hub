"""The soak must measure wake latency separately from model-load latency."""

from __future__ import annotations

import importlib.util
import json
import time
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[2]


def _load_soak() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "soak_worker_idle_exit", ROOT / "scripts" / "soak_worker_idle_exit.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_heartbeat_snapshot_keeps_phase_and_age(tmp_path: Path) -> None:
    soak = _load_soak()
    path = tmp_path / "worker-heartbeat.json"
    path.write_text(
        json.dumps({"at": int(time.time()) - 7, "pid": 4242, "phase": "loading"}),
        encoding="utf-8",
    )

    document = soak._heartbeat_snapshot(path)

    assert document is not None
    assert document["pid"] == 4242
    assert document["phase"] == "loading"
    assert document["age_s"] == 7


def _record(*, wake_s: float | None, load_s: float | None, elapsed_s: float) -> dict:
    return {
        "run_id": "run",
        "elapsed_s": elapsed_s,
        "terminal_state": "completed",
        "wake_s": wake_s,
        "load_s": load_s,
        "pre": {
            "worker_state": False,
            "asleep_marker": True,
            "worker_processes": 0,
            "gpu_used_mib": 3504,
        },
        "post": {
            "worker_state": False,
            "asleep_marker": True,
            "worker_processes": 0,
            "gpu_used_mib": 3504,
        },
    }


def test_summary_separates_a_slow_load_from_a_missed_wake() -> None:
    soak = _load_soak()
    records = [
        _record(wake_s=5.0, load_s=4.0, elapsed_s=10.0),
        # A 20-minute load is slow, but the gate woke the Worker in 6 seconds.
        _record(wake_s=6.0, load_s=1170.0, elapsed_s=1180.0),
    ]

    summary = soak._summarize(records, time.time())

    assert summary["wake_failures"] == 0
    assert summary["slow_cycles"] == 1
    assert summary["wake_s_max"] == 6.0
    assert summary["load_s_max"] == 1170.0


def test_summary_counts_a_missing_wake_as_failure() -> None:
    soak = _load_soak()
    summary = soak._summarize(
        [_record(wake_s=None, load_s=None, elapsed_s=900.0)], time.time()
    )

    assert summary["wake_failures"] == 1
    assert summary["wake_s_max"] is None


def test_worker_process_count_deduplicates_the_venv_trampoline(monkeypatch) -> None:
    soak = _load_soak()
    # Launcher 100 (parent = gate 50) spawned base interpreter 200.
    monkeypatch.setattr(
        soak.subprocess, "check_output", lambda *args, **kwargs: "100 50\n200 100\n"
    )

    assert soak._worker_process_count() == 1


def test_worker_process_count_detects_two_independent_workers(monkeypatch) -> None:
    soak = _load_soak()
    monkeypatch.setattr(
        soak.subprocess,
        "check_output",
        lambda *args, **kwargs: "100 50\n300 50\n",
    )

    assert soak._worker_process_count() == 2
