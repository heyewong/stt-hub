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
from stt_hub.worker.client import HttpInternalClient
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import WorkerHarness
from stt_hub.worker.agent import WorkerAgent, default_state_dir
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


async def run(config: WorkerConfig) -> int:
    """Run the Worker until a termination signal or an idle-exit threshold."""
    lock = SingleInstanceLock(worker_lock_path(config))
    if not lock.acquire():
        logger.error("worker.already_running", extra={"worker_id": config.worker_id})
        return 3
    try:
        return await _run_locked(config)
    finally:
        lock.release()


async def _run_locked(config: WorkerConfig) -> int:
    agent = build_agent(config)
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
    try:
        await agent.start()
    except BaseException:
        # A load failure (bad pin, missing weights, out of memory) has already
        # been reported as the ``error`` phase; release the consumer before the
        # exception leaves the process rather than holding the broker window.
        await agent.close()
        raise
    logger.info("worker.started", extra={"worker_id": config.worker_id})
    try:
        await agent.run_forever(stop_event=stop_event)
    finally:
        if agent.started:
            await agent.close()
        logger.info("worker.stopped", extra={"worker_id": config.worker_id})
    return 0


def main(environ: Any = None) -> int:
    logging.basicConfig(level=logging.INFO)
    config = WorkerConfig.from_env(environ)
    return asyncio.run(run(config))


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
