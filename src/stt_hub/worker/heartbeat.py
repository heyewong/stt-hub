"""Worker-side heartbeat: the file the Windows host agent judges liveness by.

Why this exists at all
----------------------
The host agent used to answer "is the Worker alive?" by running
``wsl.exe -e systemctl is-active ...``. That probe *has side effects*: WSL boots
the distribution to run the command, so asking the question resurrects the very
process being asked about. Monitoring then never observes a dead Worker, and
every check pays a cold-start.

The fix splits observation from intervention:

* observation = read a small JSON file (this module writes it; the agent reads it);
* intervention = ``systemctl start`` / keepalive, executed only *after* the file
  says the Worker is stale.

Contract (kept deliberately tiny so any language can produce it)::

    {"at": <epoch seconds>, "pid": 4242, "unit": "stt-hub-worker.service",
     "seq": 128, "phase": "idle"}

``at`` is the only field the judge uses. It is written by the Worker itself, so
it survives the mtime lossiness of copies, backups and clock-timezone round
trips. ``seq`` is monotonic per process and lets a reader tell "the file is being
refreshed" from "a stale copy was dropped in place".

``phase`` is the Worker's startup/lifecycle phase. The wake gate uses it to
distinguish a Worker that is still booting or loading (heartbeat must keep
moving) from one that has already reached ``idle``/``working``/``error`` and
must never be killed by the startup watchdog. Readers that only know the older
four fields simply ignore it.

Atomicity: write to a sibling ``.tmp`` and ``os.replace`` it. A reader must never
observe half a JSON document, and on Windows ``os.replace`` is the one rename
that overwrites an existing file.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any, Mapping

__all__ = ["HeartbeatWriter", "DEFAULT_INTERVAL_SECONDS", "payload", "write_once"]

logger = logging.getLogger("stt_hub.worker.heartbeat")

#: Well under the agent's default ``fresh`` window (30 s), so one missed tick is
#: not enough to make a healthy Worker look stale.
DEFAULT_INTERVAL_SECONDS = 10.0

ENV_HEARTBEAT_PATH = "STT_HUB_WORKER_HEARTBEAT"
ENV_HEARTBEAT_INTERVAL_SECONDS = "STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS"


def payload(*, at: float | None = None, pid: int | None = None,
            unit: str = "stt-hub-worker.service", seq: int = 0,
            phase: str = "idle") -> dict[str, Any]:
    """The exact document the agent parses. Unit tests pin this shape."""
    return {
        "at": int(time.time() if at is None else at),
        "pid": os.getpid() if pid is None else pid,
        "unit": unit,
        "seq": seq,
        "phase": phase,
    }


def write_once(path: str | os.PathLike[str], *, at: float | None = None,
               unit: str = "stt-hub-worker.service", seq: int = 0,
               phase: str = "idle", pid: int | None = None) -> dict[str, Any]:
    """Write one heartbeat atomically and return the payload that was written."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    body = payload(at=at, pid=pid, unit=unit, seq=seq, phase=phase)
    tmp = target.with_name(target.name + ".tmp")
    # Leading newline is harmless; encoding is explicit so a Windows console
    # codepage can never corrupt the bytes the agent parses.
    tmp.write_text(json.dumps(body), encoding="utf-8")
    os.replace(tmp, target)
    return body


class HeartbeatWriter:
    """Writes the heartbeat file every ``interval`` seconds until stopped.

    A failure to write is logged and swallowed: the Worker's real job is
    transcribing, and a full disk or a rotated path must not take the compute
    process down. The consequence of a silent writer is exactly what the agent is
    designed to detect - a heartbeat that stops moving.
    """

    def __init__(self, path: str | os.PathLike[str], *, interval: float = DEFAULT_INTERVAL_SECONDS,
                 unit: str = "stt-hub-worker.service", phase: str = "idle") -> None:
        if interval <= 0:
            raise ValueError("interval must be positive")
        self.path = Path(path)
        self.interval = float(interval)
        self.unit = unit
        self.phase = phase
        self._seq = 0

    def set_phase(self, phase: str) -> None:
        """Change the phase carried by the next heartbeat.

        This is intentionally synchronous and does not write by itself: callers
        that need the transition visible immediately call :meth:`tick`.
        """
        self.phase = phase

    def tick(self) -> dict[str, Any]:
        self._seq += 1
        return write_once(self.path, unit=self.unit, seq=self._seq, phase=self.phase)

    async def run(self, stop_event: asyncio.Event) -> None:
        """Write immediately, then every interval until ``stop_event`` is set."""
        while True:
            try:
                self.tick()
            except OSError as exc:
                logger.warning("worker.heartbeat.write_failed", extra={"error": str(exc)})
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.interval)
            except asyncio.TimeoutError:
                continue
            return


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m stt_hub.worker.heartbeat",
        description="Write Worker heartbeats (normally run inside the Worker process).",
    )
    parser.add_argument("--path", required=True, help="heartbeat file path")
    parser.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_SECONDS)
    parser.add_argument("--unit", default="stt-hub-worker.service")
    parser.add_argument(
        "--seconds",
        type=float,
        default=None,
        help="stop after N seconds (default: run until SIGINT/SIGTERM)",
    )
    return parser.parse_args(argv)


async def _main_async(args: argparse.Namespace) -> int:
    writer = HeartbeatWriter(args.path, interval=args.interval, unit=args.unit)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in ("SIGINT", "SIGTERM"):
        number = getattr(sys.modules.get("signal"), name, None)
        if number is None:
            continue
        try:
            loop.add_signal_handler(number, stop.set)
        except (NotImplementedError, RuntimeError):  # pragma: no cover - Windows
            pass
    task = asyncio.create_task(writer.run(stop))
    if args.seconds is not None:
        await asyncio.sleep(args.seconds)
        stop.set()
    await task
    return 0


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO)
    args = _parse_args(argv)
    if args.seconds is None:  # keep the documented CLI honest about its default
        logger.info("worker.heartbeat.start", extra={"path": str(args.path)})
    return asyncio.run(_main_async(args))


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
