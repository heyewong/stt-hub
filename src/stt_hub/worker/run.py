"""Runnable single-Worker entrypoint (``python -m stt_hub.worker.run``).

Wiring only: read the configuration, build the J3 transport/consumer, the
internal HTTP client and the configured backend, then run the harness until
SIGINT/SIGTERM. Every canonical decision lives in
:class:`stt_hub.worker.harness.WorkerHarness`; this module exists so the 4070 has
one command to run and so the real-broker integration test can exercise the same
construction the deployment uses.

Not activated by anything in the Server: the Worker is a separate process
(ADR-0002) and nothing here is imported by ``stt_hub.asgi``.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from pathlib import Path
from typing import Any

from stt_hub.server.jetstream import JetStreamConfig, NatsTaskTransport, TaskConsumer
from stt_hub.worker.backends import SyntheticBackend
from stt_hub.worker.boot import configure_logging, write_boot_heartbeat
from stt_hub.worker.client import HttpInternalClient
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import WorkerHarness
from stt_hub.worker.agent import WorkerAgent, default_state_dir
from stt_hub.worker.heartbeat import HeartbeatWriter
from stt_hub.worker.single_instance import SingleInstanceLock

__all__ = ["build_backend", "build_harness", "build_agent", "main", "run"]

logger = logging.getLogger("stt_hub.worker.run")


def build_backend(config: WorkerConfig) -> Any:
    """The configured backend: the no-GPU synthetic one or the J6 WhisperX one.

    ``whisperx`` constructs the real adapter from its own environment variables
    (``STT_HUB_WHISPERX_*``); the model is *not* loaded here - the harness does
    that inside its reported ``loading`` phase so a bad GPU deployment fails
    visibly instead of on the first delivery. A name that matches neither
    backend is refused, which is what keeps a typo from silently running the
    wrong execution path.
    """
    if config.backend == "synthetic":
        model = config.models[0] if config.models else "stt-hub-synthetic-v1"
        return SyntheticBackend(diarization=True, model=model)
    if config.backend == "whisperx":
        # Imported lazily: the adapter module is import-safe without WhisperX
        # installed (only ``load`` touches the pinned stack).
        from stt_hub.worker.whisperx_backend import WhisperXBackend, WhisperXConfig

        whisperx_config = WhisperXConfig.from_env()
        _check_worker_models_agree(config, whisperx_config)
        return WhisperXBackend(whisperx_config)
    raise ValueError(f"unsupported worker backend: {config.backend!r}")


def _check_worker_models_agree(config: WorkerConfig, whisperx_config: Any) -> None:
    """Fail closed when the Worker's model list names something unsupported.

    ``STT_HUB_WORKER_MODELS`` is what the harness falls back to when a command
    carries no model, so a value the WhisperX adapter does not serve would make
    every such Job a permanent ``unsupported_option``. Refusing at start-up is
    the same fail-closed choice the deployment makes for a missing broker URL.
    """
    served = set(whisperx_config.advertised_models)
    unsupported = sorted(name for name in config.models if name not in served)
    if unsupported:
        raise ValueError(
            "STT_HUB_WORKER_MODELS names models the whisperx backend does not serve"
        )


def build_harness(config: WorkerConfig, *, transport: Any = None) -> WorkerHarness:
    """Build the transport/consumer/client/backend bundle for one Worker."""
    stream_config = JetStreamConfig(
        url=config.nats_url,
        stream=config.stream,
        consumer=config.consumer,
        subject=config.subject,
        max_deliver=config.max_deliver,
        ack_wait_seconds=config.ack_wait_seconds,
    )
    transport = transport if transport is not None else NatsTaskTransport(stream_config)
    consumer = TaskConsumer(transport, stream_config)
    internal = HttpInternalClient(
        base_url=config.server_url,
        worker_id=config.worker_id,
        worker_token=config.worker_token,
        timeout_seconds=config.http_timeout_seconds,
    )
    # The production Worker must be able to turn the short-lived source
    # authorization into real media bytes: the J6 WhisperX backend needs the
    # audio, and without this seam every attempt would reach the backend with
    # ``media=None`` and fail transiently forever. The synthetic backend simply
    # does not read the bytes it now receives.
    return WorkerHarness(
        config=config,
        consumer=consumer,
        internal=internal,
        backend=build_backend(config),
        source_fetcher=internal.fetch_source,
    )


def build_agent(config: WorkerConfig, *, transport: Any = None, state_dir: str | os.PathLike[str] | None = None) -> WorkerAgent:
    """Build the per-user Agent that owns this Worker harness."""
    if state_dir is None:
        state_dir = default_state_dir()
    return WorkerAgent(harness=build_harness(config, transport=transport), state_dir=state_dir)


def worker_lock_path(config: WorkerConfig, state_dir: str | os.PathLike[str] | None = None) -> Path:
    """The lock the gate probes before launching a second Worker."""
    root = Path(state_dir) if state_dir is not None else default_state_dir()
    safe = "".join(ch if ch.isalnum() or ch in "_.-" else "-" for ch in config.worker_id)
    return root / f"{safe.strip('-')[:48] or 'worker'}.lock"


def worker_pid_path(config: WorkerConfig, state_dir: str | os.PathLike[str] | None = None) -> Path:
    """A readable sibling of the lock; Windows locks hide the lock's own bytes."""
    lock = worker_lock_path(config, state_dir)
    return lock.with_name(lock.name + ".pid")


def _heartbeat(config: WorkerConfig) -> HeartbeatWriter | None:
    # The heartbeat is the *observation* channel: the host agent reads this file
    # instead of probing WSL, because a `wsl.exe` probe boots the distribution and
    # would resurrect the Worker it is supposed to be observing.
    if not config.heartbeat_path:
        return None
    return HeartbeatWriter(
        config.heartbeat_path,
        interval=config.heartbeat_interval_seconds,
        unit=config.worker_id,
    )


def _stop_event() -> asyncio.Event:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in ("SIGINT", "SIGTERM"):
        signal_number = getattr(signal, signal_name, None)
        if signal_number is None:  # pragma: no cover - platform dependent
            continue
        try:
            loop.add_signal_handler(signal_number, stop_event.set)
        except (NotImplementedError, RuntimeError):  # pragma: no cover - Windows
            pass
    return stop_event


async def _stop_heartbeat(
    stop_event: asyncio.Event, heartbeat_task: asyncio.Task[Any] | None
) -> None:
    # Stop the writer *before* the harness so a clean shutdown is visible as a
    # heartbeat that stops moving, instead of one that keeps claiming health.
    stop_event.set()
    if heartbeat_task is None:
        return
    heartbeat_task.cancel()
    try:
        await heartbeat_task
    except asyncio.CancelledError:
        pass
    except Exception as exc:  # pragma: no cover - shutdown path
        logger.warning("worker.heartbeat.stop_failed", extra={"error_class": type(exc).__name__})


def _start_heartbeat(
    heartbeat: HeartbeatWriter | None, stop_event: asyncio.Event
) -> asyncio.Task[Any] | None:
    """Start heartbeat before the backend loads.

    Model loading happens in an executor, so the event loop is free to keep the
    file moving. The gate can therefore distinguish "still loading" from "the
    process stopped making progress" instead of waiting forever on the lock.
    """
    if heartbeat is None:
        return None
    heartbeat.set_phase("loading")
    try:
        heartbeat.tick()
    except OSError as exc:
        logger.warning("worker.heartbeat.write_failed", extra={"error_class": type(exc).__name__})
    return asyncio.create_task(heartbeat.run(stop_event))


def _mark_started(heartbeat: HeartbeatWriter | None) -> None:
    if heartbeat is None:
        return
    heartbeat.set_phase("idle")
    try:
        heartbeat.tick()
    except OSError as exc:
        logger.warning("worker.heartbeat.write_failed", extra={"error_class": type(exc).__name__})


async def _run_injected(config: WorkerConfig, harness: Any) -> int:
    """Run an injected harness with the same signal/heartbeat wiring as production."""
    heartbeat = _heartbeat(config)
    stop_event = _stop_event()
    heartbeat_task = _start_heartbeat(heartbeat, stop_event)
    try:
        await harness.start()
    except BaseException:
        await _stop_heartbeat(stop_event, heartbeat_task)
        await harness.stop()
        raise
    _mark_started(heartbeat)
    logger.info("worker.started", extra={"worker_id": config.worker_id})
    if heartbeat is not None:
        logger.info("worker.heartbeat.enabled", extra={"interval": heartbeat.interval})
    try:
        await harness.run_forever(stop_event=stop_event)
    finally:
        await _stop_heartbeat(stop_event, heartbeat_task)
        await harness.stop()
        logger.info("worker.stopped", extra={"worker_id": config.worker_id})
    return 0


async def run(
    config: WorkerConfig,
    *,
    harness: Any = None,
    state_dir: str | os.PathLike[str] | None = None,
) -> int:
    """Run the Worker until a termination signal or an idle-exit threshold.

    ``harness`` is injectable so a test can exercise the process wiring without a
    broker or a model. Production always passes ``None`` and takes the Agent +
    single-instance path below.
    """
    if harness is not None:
        return await _run_injected(config, harness)
    lock = SingleInstanceLock(
        worker_lock_path(config, state_dir),
        pid_path=worker_pid_path(config, state_dir),
    )
    if not lock.acquire():
        logger.error("worker.already_running", extra={"worker_id": config.worker_id})
        return 3
    try:
        return await _run_locked(config, state_dir=state_dir)
    finally:
        lock.release()


async def _run_locked(
    config: WorkerConfig, *, state_dir: str | os.PathLike[str] | None = None
) -> int:
    agent = build_agent(config, state_dir=state_dir)
    heartbeat = _heartbeat(config)
    stop_event = _stop_event()
    heartbeat_task = _start_heartbeat(heartbeat, stop_event)
    try:
        await agent.start()
    except BaseException:
        # A load failure (bad pin, missing weights, out of memory) has already
        # been reported as the ``error`` phase; release the consumer before the
        # exception leaves the process rather than holding the broker window.
        await _stop_heartbeat(stop_event, heartbeat_task)
        await agent.close()
        raise
    _mark_started(heartbeat)
    logger.info("worker.started", extra={"worker_id": config.worker_id})
    if heartbeat is not None:
        logger.info("worker.heartbeat.enabled", extra={"interval": heartbeat.interval})
    try:
        await agent.harness.run_forever(stop_event=stop_event)
    finally:
        await _stop_heartbeat(stop_event, heartbeat_task)
        if agent.started:
            await agent.close()
        logger.info("worker.stopped", extra={"worker_id": config.worker_id})
    return 0


def main(environ: Any = None) -> int:
    configure_logging(environ)
    write_boot_heartbeat(environ)
    logging.basicConfig(level=logging.INFO)
    config = WorkerConfig.from_env(environ)
    return asyncio.run(run(config))


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
