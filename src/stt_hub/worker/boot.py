"""Earliest Worker entrypoint: establish logging and a startup heartbeat first.

``python -m stt_hub.worker.boot`` is deliberately a standard-library-only
module. It runs before the heavy Worker imports (NATS, WhisperX, torch) so that
a process which hangs during those imports has already left two pieces of
evidence on disk:

* ``worker.log`` (when ``STT_HUB_WORKER_LOG`` is configured), and
* a ``phase="booting"`` heartbeat (when ``STT_HUB_WORKER_HEARTBEAT`` is set).

The wake gate treats a booting/loading heartbeat that stops moving as a stuck
startup and restarts the process tree. A Worker that never reaches this module
still leaves the gate's lock timestamp as its only clue; that case is covered by
the gate's lock-age timeout.
"""

from __future__ import annotations

import json
import logging
import logging.handlers
import os
import time
from pathlib import Path
from typing import Mapping

__all__ = ["ENV_LOG", "configure_logging", "main", "write_boot_heartbeat"]

ENV_LOG = "STT_HUB_WORKER_LOG"
ENV_HEARTBEAT = "STT_HUB_WORKER_HEARTBEAT"

_LOG_MAX_BYTES = 10 * 1024 * 1024
_LOG_BACKUPS = 2
_boot_heartbeat_written = False


def _env(environ: Mapping[str, str] | None, name: str) -> str:
    source = os.environ if environ is None else environ
    return str(source.get(name) or "").strip()


def configure_logging(
    environ: Mapping[str, str] | None = None,
) -> Path | None:
    """Attach a rotating file handler to the root logger.

    Returns the configured path, or ``None`` when ``STT_HUB_WORKER_LOG`` is not
    set. Logging failures are swallowed: the Worker must still be able to start
    on a read-only or full state directory, where the launcher/service log is
    the fallback observation channel.
    """
    raw = _env(environ, ENV_LOG)
    if not raw:
        return None
    path = Path(raw)
    root = logging.getLogger()
    for handler in root.handlers:
        if isinstance(handler, logging.FileHandler) and Path(handler.baseFilename) == path:
            return path
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.handlers.RotatingFileHandler(
            path,
            maxBytes=_LOG_MAX_BYTES,
            backupCount=_LOG_BACKUPS,
            encoding="utf-8",
        )
    except OSError:
        return None
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
    )
    root.addHandler(handler)
    if not any(
        isinstance(item, logging.StreamHandler)
        and not isinstance(item, logging.FileHandler)
        for item in root.handlers
    ):
        root.addHandler(logging.StreamHandler())
    if root.level > logging.INFO or root.level == logging.NOTSET:
        root.setLevel(logging.INFO)
    return path


def write_boot_heartbeat(
    environ: Mapping[str, str] | None = None,
) -> Path | None:
    """Write ``phase="booting"`` before importing the heavy Worker stack.

    A fresh heartbeat owned by a *different* live PID is left untouched. That is
    what a manually started second Worker sees; overwriting it would make the
    gate briefly believe the running Worker had vanished.
    """
    global _boot_heartbeat_written
    if _boot_heartbeat_written:
        return None
    raw = _env(environ, ENV_HEARTBEAT)
    if not raw:
        return None
    path = Path(raw)
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
        existing_pid = int(existing.get("pid") or 0)
        existing_at = float(existing.get("at") or 0)
        if existing_pid != os.getpid() and time.time() - existing_at < 60:
            return None
    except (OSError, ValueError, TypeError):
        pass
    try:
        from stt_hub.worker.heartbeat import write_once

        write_once(
            path,
            unit=_env(environ, "STT_HUB_WORKER_ID") or "worker",
            seq=0,
            phase="booting",
        )
    except OSError:
        return None
    _boot_heartbeat_written = True
    return path


def main(environ: Mapping[str, str] | None = None) -> int:
    configure_logging(environ)
    write_boot_heartbeat(environ)
    from stt_hub.worker.run import main as run_main

    return run_main(environ)


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
