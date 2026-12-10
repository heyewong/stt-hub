"""Wake gate for an idle-exited Worker (ADR-0006 / WI-015).

The gate is deliberately tiny: it never imports torch, never loads a model and
never holds a Worker token.  It reads the same ``worker.env`` as the Worker
(for the broker URL and stream/consumer names), asks JetStream for queued plus
unacked deliveries, and launches the configured Worker launcher only when work
is outstanding and no Worker process holds the single-instance lock.

Desktop mode runs this from a Startup shortcut next to the Tray.  Service mode
can pass ``--wake-command "sc.exe start stt-hub-worker"``; the installer does
not wire that shape in this release.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import logging.handlers
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from stt_hub import secrets as secrets_module
from stt_hub.server.jetstream import JetStreamConfig, NatsTaskTransport
from stt_hub.worker.agent import default_state_dir
from stt_hub.worker.single_instance import SingleInstanceLock, lock_is_held

__all__ = ["GateConfig", "WakeGate", "main"]

logger = logging.getLogger("stt_hub.worker.gate")

_WIN32_CREATE_NO_WINDOW = 0x08000000
_WIN32_CREATE_NEW_PROCESS_GROUP = 0x00000200


def _windows_creationflags(*, new_process_group: bool = False) -> int | None:
    """Keep console children invisible while preserving redirected logs.

    ``DETACHED_PROCESS`` prevents console inheritance but does not stop
    ``cmd.exe`` from allocating a visible console for the Worker launcher.
    ``CREATE_NO_WINDOW`` gives the child a console without a window, so
    ``python.exe`` can still write its redirected launcher log.
    """
    if os.name != "nt":
        return None
    flags = _WIN32_CREATE_NO_WINDOW
    if new_process_group:
        flags |= _WIN32_CREATE_NEW_PROCESS_GROUP
    return flags


ENV_INTERVAL = "STT_HUB_WORKER_GATE_INTERVAL_SECONDS"
ENV_COOLDOWN = "STT_HUB_WORKER_GATE_LAUNCH_COOLDOWN_SECONDS"
ENV_LAUNCHER = "STT_HUB_WORKER_LAUNCHER"
ENV_WAKE_COMMAND = "STT_HUB_WORKER_WAKE_COMMAND"
ENV_HEARTBEAT = "STT_HUB_WORKER_HEARTBEAT"
ENV_STARTUP_TIMEOUT = "STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS"

DEFAULT_INTERVAL_SECONDS = 5.0
DEFAULT_COOLDOWN_SECONDS = 60.0
DEFAULT_STARTUP_TIMEOUT_SECONDS = 180.0
#: Upper bound for the loop-error backoff; a dead broker or a locked state file
#: must not turn the gate into a five-second spin.
MAX_RETRY_SECONDS = 60.0

#: The Worker writes these phases before it is ready to take work. A heartbeat
#: that stops moving in either phase means startup is stuck, not "busy working".
STARTUP_PHASES = frozenset({"booting", "loading"})

#: Do not repeatedly taskkill the same PID while Windows tears it down.
WATCHDOG_RETRY_SECONDS = 30.0
#: A failed kill is usually an access/stale-PID problem, not a transient blip.
#: Retrying it every 30 seconds only floods the log; give the OS time to settle.
WATCHDOG_FAILED_RETRY_SECONDS = 300.0


def _text(env: Mapping[str, str], name: str, default: str | None = None) -> str | None:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    return str(raw).strip()


def _positive_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = _text(env, name)
    if raw is None:
        return default
    value = float(raw)
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


@dataclass(frozen=True)
class GateConfig:
    state_path: Path
    nats_url: str
    stream: str
    consumer: str
    subject: str
    launcher: str | None
    wake_command: str | None
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS
    heartbeat_path: str | None = None
    startup_timeout_seconds: float = DEFAULT_STARTUP_TIMEOUT_SECONDS

    @classmethod
    def from_env(
        cls,
        environ: Mapping[str, str] | None = None,
        *,
        state_path: str | os.PathLike[str] | None = None,
        env_file: str | os.PathLike[str] | None = None,
        launcher: str | None = None,
        wake_command: str | None = None,
        interval_seconds: float | None = None,
    ) -> "GateConfig":
        source = dict(os.environ if environ is None else environ)
        if env_file is not None:
            source[secrets_module.ENV_FILE_VAR] = str(env_file)
        merged = secrets_module.load_environ(source)
        worker_id = _text(merged, "STT_HUB_WORKER_ID")
        if not worker_id:
            raise ValueError("STT_HUB_WORKER_ID must be set for the wake gate")
        path = Path(state_path) if state_path is not None else default_state_dir() / f"{worker_id}.json"
        nats_url = _text(merged, "STT_HUB_NATS_URL")
        if not nats_url:
            raise ValueError("STT_HUB_NATS_URL must be set for the wake gate")
        return cls(
            state_path=path,
            nats_url=nats_url,
            stream=_text(merged, "STT_HUB_NATS_STREAM", "STT_TASKS") or "STT_TASKS",
            consumer=_text(merged, "STT_HUB_NATS_CONSUMER", "stt-worker") or "stt-worker",
            subject=_text(merged, "STT_HUB_NATS_SUBJECT", "stt.tasks.command") or "stt.tasks.command",
            launcher=launcher or _text(merged, ENV_LAUNCHER),
            wake_command=wake_command or _text(merged, ENV_WAKE_COMMAND),
            interval_seconds=(
                interval_seconds
                if interval_seconds is not None
                else _positive_float(merged, ENV_INTERVAL, DEFAULT_INTERVAL_SECONDS)
            ),
            cooldown_seconds=_positive_float(merged, ENV_COOLDOWN, DEFAULT_COOLDOWN_SECONDS),
            heartbeat_path=_text(merged, ENV_HEARTBEAT),
            startup_timeout_seconds=_positive_float(
                merged, ENV_STARTUP_TIMEOUT, DEFAULT_STARTUP_TIMEOUT_SECONDS
            ),
        )

    @property
    def paused_marker(self) -> Path:
        return self.state_path.with_name(self.state_path.stem + ".paused")

    @property
    def asleep_marker(self) -> Path:
        return self.state_path.with_name(self.state_path.stem + ".asleep")

    @property
    def gate_state_path(self) -> Path:
        return self.state_path.with_name(self.state_path.stem + ".gate.json")

    @property
    def lock_path(self) -> Path:
        return self.state_path.with_name(self.state_path.stem + ".lock")

    @property
    def gate_lock_path(self) -> Path:
        """The gate's own lock, distinct from the Worker's ``*.lock``."""
        return self.state_path.with_name(self.state_path.stem + ".gate.lock")


class WakeGate:
    def __init__(self, config: GateConfig) -> None:
        self._config = config
        self._broker_down = False
        self._watchdog_attempt_pid: int | None = None
        self._watchdog_last_attempt_at = 0.0
        self._watchdog_kill_count = 0
        self._watchdog_failed_pid: int | None = None
        self._watchdog_retry_seconds = WATCHDOG_RETRY_SECONDS
        self._state_since: float | None = None
        self._last_state: str | None = None
        self._transport = NatsTaskTransport(
            JetStreamConfig(
                url=config.nats_url,
                stream=config.stream,
                consumer=config.consumer,
                subject=config.subject,
            )
        )

    async def close(self) -> None:
        await self._transport.close()

    def _write_state(self, state: str, pending: int | None, **extra: Any) -> None:
        now = time.time()
        if state != self._last_state or self._state_since is None:
            self._state_since = now
            self._last_state = state
        document = {
            "state": state,
            "pending": pending,
            "updated_at": round(now, 3),
            # `since` lets the Tray and soak distinguish "running for 2s" from
            # "stuck in running for 20 minutes" without keeping a history.
            "state_since": round(self._state_since, 3),
            "gate_pid": os.getpid(),
            "watchdog_kills": self._watchdog_kill_count,
        }
        document.update(extra)
        path = self._config.gate_state_path
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        temporary.write_text(json.dumps(document, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(temporary, path)

    def _write_state_safe(self, state: str, pending: int | None, **extra: Any) -> None:
        """State is diagnostic; a locked or full state directory must not stop the gate."""
        try:
            self._write_state(state, pending, **extra)
        except OSError as exc:
            logger.warning("gate.state_write_failed", extra={"error_class": type(exc).__name__})

    def _worker_alive(self) -> bool:
        held = lock_is_held(self._config.lock_path)
        if held is None:
            # An unreadable lock file must never become "no Worker is running":
            # waking a second Worker would break the single-Worker invariant.
            logger.warning("gate.lock_probe_failed", extra={"error_class": "OSError"})
            return True
        return held

    async def _pending(self) -> int | None:
        """Outstanding deliveries: queued plus in-flight-but-unacked.

        ``num_pending`` alone misses the case this gate exists for: a Worker
        can die after fetching a delivery, leaving ``num_ack_pending=1`` and
        ``num_pending=0`` until ``ack_wait`` expires.  Nothing is queued, so a
        pending-only gate would stay asleep and the redelivery would wait for
        the timeout instead of being picked up immediately.
        """
        try:
            await self._transport.connect()
            state = await self._transport.consumer_state()
        except Exception as exc:  # noqa: BLE001 - broker errors are operational
            if not self._broker_down:
                logger.warning(
                    "gate.broker_unavailable", extra={"error_class": type(exc).__name__}
                )
            self._broker_down = True
            try:
                await self._transport.close()
            except Exception as close_exc:  # noqa: BLE001 - close is best effort
                logger.warning(
                    "gate.transport_close_failed",
                    extra={"error_class": type(close_exc).__name__},
                )
            return None
        if self._broker_down:
            logger.info("gate.broker_recovered")
        self._broker_down = False
        pending = int(state.get("num_pending", 0) or 0)
        ack_pending = int(state.get("num_ack_pending", 0) or 0)
        return pending + ack_pending

    def _lock_pid(self) -> int | None:
        """The PID the Worker wrote into its lock file, if it is readable."""
        sidecar = self._config.lock_path.with_name(self._config.lock_path.name + ".pid")
        for candidate in (sidecar, self._config.lock_path):
            try:
                raw = candidate.read_text(encoding="ascii").strip()
            except (OSError, UnicodeDecodeError):
                # On Windows the locked bytes of the lock file itself are not
                # readable; the sidecar is why this can still succeed.
                continue
            try:
                pid = int(raw)
            except ValueError:
                continue
            if pid > 0:
                return pid
        return None

    def _read_heartbeat(self) -> dict[str, Any] | None:
        raw_path = self._config.heartbeat_path
        if not raw_path:
            return None
        try:
            document = json.loads(Path(raw_path).read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return document if isinstance(document, dict) else None

    def _startup_watchdog_reason(self, *, now: float | None = None) -> str | None:
        """Return why startup is stuck, or ``None`` while it is healthy.

        ``phase`` is what keeps the watchdog off a Worker that already reached
        ``idle``/``working``/``error``: a long synchronous inference may block
        the heartbeat for minutes, and that is not a startup hang. Heartbeats
        written by older Workers without ``phase`` are treated as already
        started for the same backward-compatibility reason.
        """
        if not self._config.heartbeat_path:
            return None
        pid = self._lock_pid()
        if pid is None:
            return None
        current = time.time() if now is None else now
        heartbeat = self._read_heartbeat()
        if heartbeat is not None:
            try:
                heartbeat_pid = int(heartbeat.get("pid") or 0)
                heartbeat_at = float(heartbeat.get("at") or 0)
            except (TypeError, ValueError):
                heartbeat_pid = 0
                heartbeat_at = 0.0
            phase = str(heartbeat.get("phase") or "")
            age = current - heartbeat_at
            if heartbeat_pid == pid and phase not in STARTUP_PHASES:
                return None
            if heartbeat_pid != pid and age <= self._config.startup_timeout_seconds:
                # A second Worker (or a just-started one) wrote the file. Do not
                # attribute its progress to the PID that owns the lock.
                return None
            if age > self._config.startup_timeout_seconds:
                return "heartbeat_stale"
            return None
        try:
            lock_age = current - self._config.lock_path.stat().st_mtime
        except OSError:
            return None
        if lock_age > self._config.startup_timeout_seconds:
            return "lock_stale"
        return None

    def _terminate_worker(self, pid: int) -> bool:
        """Kill the startup-stuck Worker tree.

        The lock's PID is the Python Worker, not the ``cmd.exe`` launcher (or
        WinSW wrapper). ``/T`` also terminates its decoder children so a hung
        process cannot keep the lock while the gate waits forever.
        """
        if os.name == "nt":
            try:
                completed = subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(pid)],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    creationflags=_windows_creationflags() or 0,
                    timeout=15,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired):
                return False
            # 128 is taskkill's "process not found": it is already gone.
            return completed.returncode in (0, 128)
        try:
            os.kill(pid, signal.SIGKILL)
            return True
        except ProcessLookupError:
            return True
        except OSError:
            return False

    def _launch(self) -> None:
        command = self._config.wake_command
        if command:
            kwargs: dict[str, Any] = {
                "shell": True,
                "cwd": str(Path.home()),
                "stdin": subprocess.DEVNULL,
                "stdout": subprocess.DEVNULL,
                "stderr": subprocess.DEVNULL,
            }
            flags = _windows_creationflags()
            if flags is not None:
                kwargs["creationflags"] = flags
            subprocess.Popen(
                command,
                **kwargs,
            )
            return
        launcher = self._config.launcher
        if not launcher:
            raise RuntimeError("the wake gate has neither a launcher nor a wake command")
        launcher_path = Path(launcher)
        if os.name == "nt":
            subprocess.Popen(
                [os.environ.get("COMSPEC", "cmd.exe"), "/c", str(launcher_path)],
                cwd=str(launcher_path.parent),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=_windows_creationflags(new_process_group=True) or 0,
            )
            return
        subprocess.Popen(
            [str(launcher_path)],
            cwd=str(launcher_path.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        stop = stop_event or asyncio.Event()
        logger.info(
            "gate.started",
            extra={"stream": self._config.stream, "consumer": self._config.consumer},
        )
        failures = 0
        try:
            while not stop.is_set():
                try:
                    await self._tick(stop)
                    failures = 0
                except Exception as exc:  # noqa: BLE001 - one bad tick must not end the gate
                    failures += 1
                    logger.error(
                        "gate.loop_failed",
                        extra={
                            "error_class": type(exc).__name__,
                            "consecutive_failures": failures,
                        },
                    )
                    self._write_state_safe("degraded", None)
                    await self._sleep(self._retry_delay(failures), stop)
        finally:
            # A traceback-less exit from pythonw is what made the 10h soak
            # unreadable: the process vanished after ``transport_closed`` and
            # nothing recorded that the gate itself had stopped.
            logger.info("gate.stopped", extra={"reason": "stopped"})

    async def _tick(self, stop: asyncio.Event) -> None:
        if self._config.paused_marker.exists():
            self._unlink_safe(self._config.asleep_marker)
            self._write_state_safe("paused", None)
            await self._sleep(self._config.interval_seconds, stop)
            return
        if self._worker_alive():
            self._unlink_safe(self._config.asleep_marker)
            pid = self._lock_pid()
            heartbeat = self._read_heartbeat()
            phase: str | None = None
            heartbeat_age: int | None = None
            if heartbeat is not None:
                try:
                    heartbeat_pid = int(heartbeat.get("pid") or 0)
                    heartbeat_at = float(heartbeat.get("at") or 0)
                except (TypeError, ValueError):
                    heartbeat_pid = 0
                    heartbeat_at = 0.0
                if pid is None or heartbeat_pid == pid:
                    phase = str(heartbeat.get("phase") or "") or None
                if heartbeat_at > 0:
                    heartbeat_age = max(0, int(time.time() - heartbeat_at))
            reason = self._startup_watchdog_reason()
            if reason is not None and pid is not None:
                monotonic_now = time.monotonic()
                same_attempt = (
                    pid == self._watchdog_attempt_pid
                    and monotonic_now - self._watchdog_last_attempt_at
                    < self._watchdog_retry_seconds
                )
                if same_attempt:
                    state = (
                        "watchdog_failed"
                        if self._watchdog_failed_pid == pid
                        else "stopping"
                    )
                    self._write_state_safe(state, None, worker_pid=pid, watchdog=reason)
                    await self._sleep(self._config.interval_seconds, stop)
                    return
                self._watchdog_attempt_pid = pid
                self._watchdog_last_attempt_at = monotonic_now
                if self._terminate_worker(pid):
                    self._watchdog_kill_count += 1
                    self._watchdog_failed_pid = None
                    self._watchdog_retry_seconds = WATCHDOG_RETRY_SECONDS
                    logger.warning(
                        "gate.watchdog_killed",
                        extra={
                            "pid": pid,
                            "reason": reason,
                            "startup_timeout_seconds": self._config.startup_timeout_seconds,
                        },
                    )
                    self._write_state_safe(
                        "watchdog_killed", None, worker_pid=pid, watchdog=reason
                    )
                else:
                    # Log the first failure for this PID only; repeating it every
                    # 30s hides the surrounding lifecycle events.
                    if pid != self._watchdog_failed_pid:
                        logger.error("gate.watchdog_kill_failed", extra={"pid": pid})
                        self._watchdog_failed_pid = pid
                    self._watchdog_retry_seconds = WATCHDOG_FAILED_RETRY_SECONDS
                    self._write_state_safe(
                        "watchdog_failed", None, worker_pid=pid, watchdog=reason
                    )
                await self._sleep(2.0, stop)
                return
            else:
                self._watchdog_attempt_pid = None
                self._watchdog_failed_pid = None
                self._watchdog_retry_seconds = WATCHDOG_RETRY_SECONDS
            self._write_state_safe(
                "running",
                None,
                worker_pid=pid,
                worker_phase=phase,
                heartbeat_age_s=heartbeat_age,
            )
            await self._sleep(self._config.interval_seconds, stop)
            return
        self._watchdog_attempt_pid = None
        self._watchdog_failed_pid = None
        self._watchdog_retry_seconds = WATCHDOG_RETRY_SECONDS
        pending = await self._pending()
        if pending is None:
            self._write_state_safe("broker_unavailable", None)
            await self._sleep(self._config.interval_seconds, stop)
            return
        if pending <= 0:
            self._mark_asleep()
            self._write_state_safe("waiting", pending)
            await self._sleep(self._config.interval_seconds, stop)
            return
        self._unlink_safe(self._config.asleep_marker)
        self._write_state_safe("waking", pending)
        try:
            self._launch()
            logger.info("gate.launched", extra={"pending": pending})
        except Exception as exc:  # noqa: BLE001 - keep the gate alive
            logger.error("gate.launch_failed", extra={"error_class": type(exc).__name__})
            self._write_state_safe("launch_failed", pending)
        await self._sleep(self._config.cooldown_seconds, stop)

    def _retry_delay(self, failures: int) -> float:
        exponent = min(max(failures - 1, 0), 4)
        return min(self._config.interval_seconds * (2**exponent), MAX_RETRY_SECONDS)

    def _mark_asleep(self) -> None:
        try:
            self._config.asleep_marker.touch()
        except OSError as exc:
            logger.warning("gate.marker_write_failed", extra={"error_class": type(exc).__name__})

    @staticmethod
    def _unlink_safe(path: Path) -> None:
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            logger.warning("gate.marker_remove_failed", extra={"error_class": type(exc).__name__})

    @staticmethod
    async def _sleep(seconds: float, stop: asyncio.Event) -> None:
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass


async def _run(config: GateConfig, stop: asyncio.Event) -> None:
    gate = WakeGate(config)
    try:
        await gate.run(stop)
    finally:
        await gate.close()


def _crash_fields(exc: BaseException) -> dict[str, Any]:
    """Describe where a crash happened without logging messages that may carry secrets.

    A NATS connect error embeds the server URL, so only the exception class and
    the last frame names are recorded.
    """
    frames: list[str] = []
    tb = exc.__traceback__
    while tb is not None:
        frames.append(f"{Path(tb.tb_frame.f_code.co_filename).name}:{tb.tb_lineno}")
        tb = tb.tb_next
    return {"error_class": type(exc).__name__, "frames": frames[-8:]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="stt-hub Worker wake gate")
    parser.add_argument("state_file", nargs="?", help="Agent state JSON path")
    parser.add_argument("--env-file", help="worker.env to read")
    parser.add_argument("--launcher", help="Worker launcher to start")
    parser.add_argument("--wake-command", help="command that starts the Worker (Service mode)")
    parser.add_argument("--interval", type=float, default=None)
    parser.add_argument("--log-file", help="append operational logs to this file")
    parser.add_argument("--once", action="store_true", help="print pending and exit")
    args = parser.parse_args(argv)
    handlers: list[logging.Handler] = []
    if args.log_file:
        Path(args.log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers.append(
            logging.handlers.RotatingFileHandler(
                args.log_file, maxBytes=1_048_576, backupCount=2, encoding="utf-8"
            )
        )
    else:
        handlers.append(logging.StreamHandler())
    logging.basicConfig(
        level=logging.INFO,
        handlers=handlers,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    config = GateConfig.from_env(
        state_path=args.state_file,
        env_file=args.env_file,
        launcher=args.launcher,
        wake_command=args.wake_command,
        interval_seconds=args.interval,
    )
    if args.once:
        gate = WakeGate(config)

        async def once() -> int:
            try:
                pending = await gate._pending()
                print(json.dumps({"pending": pending, "worker_alive": gate._worker_alive()}, sort_keys=True))
                return 0 if pending is not None else 1
            finally:
                await gate.close()

        return asyncio.run(once())

    lock = SingleInstanceLock(config.gate_lock_path)
    if not lock.acquire():
        logger.info("gate.already_running")
        return 0
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    for signal_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        number = getattr(signal, signal_name, None)
        if number is None:
            continue
        try:
            loop.add_signal_handler(number, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    try:
        loop.run_until_complete(_run(config, stop))
    except Exception as exc:  # noqa: BLE001 - pythonw hides tracebacks; log the shape
        logger.error("gate.crashed", extra=_crash_fields(exc))
        return 1
    finally:
        lock.release()
        loop.close()
    return 0


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
