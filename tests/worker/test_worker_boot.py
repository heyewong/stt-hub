"""The earliest Worker entrypoint leaves evidence before heavy imports."""

from __future__ import annotations

import json
import logging
from pathlib import Path

from stt_hub.worker import boot
from stt_hub.worker import heartbeat as hb


def test_boot_logging_reaches_the_configured_file(tmp_path: Path) -> None:
    path = tmp_path / "logs" / "worker.log"
    root = logging.getLogger()
    try:
        assert boot.configure_logging({boot.ENV_LOG: str(path)}) == path
        logging.getLogger("stt_hub.worker.boot_test").info("boot marker")
        for handler in root.handlers:
            handler.flush()
        assert "boot marker" in path.read_text(encoding="utf-8")
    finally:
        for handler in list(root.handlers):
            if isinstance(handler, logging.FileHandler) and Path(handler.baseFilename) == path:
                root.removeHandler(handler)
                handler.close()


def test_boot_heartbeat_is_written_before_the_worker_runs(
    tmp_path: Path, monkeypatch
) -> None:
    path = tmp_path / "hb.json"
    monkeypatch.setattr(boot, "_boot_heartbeat_written", False)

    assert boot.write_boot_heartbeat({boot.ENV_HEARTBEAT: str(path)}) == path
    body = json.loads(path.read_text(encoding="utf-8"))
    assert body["phase"] == "booting"
    assert body["seq"] == 0


def test_boot_does_not_overwrite_another_live_workers_heartbeat(
    tmp_path: Path, monkeypatch
) -> None:
    path = tmp_path / "hb.json"
    hb.write_once(path, pid=4242, seq=9, phase="idle")
    monkeypatch.setattr(boot, "_boot_heartbeat_written", False)

    assert boot.write_boot_heartbeat({boot.ENV_HEARTBEAT: str(path)}) is None
    body = json.loads(path.read_text(encoding="utf-8"))
    assert body["pid"] == 4242
    assert body["phase"] == "idle"
