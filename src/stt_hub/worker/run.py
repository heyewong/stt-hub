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
import signal
from typing import Any

from stt_hub.server.jetstream import JetStreamConfig, NatsTaskTransport, TaskConsumer
from stt_hub.worker.backends import SyntheticBackend
from stt_hub.worker.client import HttpInternalClient
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import WorkerHarness

__all__ = ["build_backend", "build_harness", "main", "run"]

logger = logging.getLogger("stt_hub.worker.run")


def build_backend(config: WorkerConfig) -> Any:
    """The configured backend. Only ``synthetic`` exists in this package.

    A real backend (WhisperX/pyannote) is J6's package; refusing an unknown name
    here is what keeps a typo from silently running the wrong execution path.
    """
    if config.backend != "synthetic":
        raise ValueError(f"unsupported worker backend: {config.backend!r}")
    model = config.models[0] if config.models else "stt-hub-synthetic-v1"
    return SyntheticBackend(diarization=True, model=model)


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
    return WorkerHarness(
        config=config,
        consumer=consumer,
        internal=internal,
        backend=build_backend(config),
    )


async def run(config: WorkerConfig) -> None:
    """Run the Worker until a termination signal arrives."""
    harness = build_harness(config)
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
    await harness.start()
    logger.info("worker.started", extra={"worker_id": config.worker_id})
    try:
        await harness.run_forever(stop_event=stop_event)
    finally:
        await harness.stop()
        logger.info("worker.stopped", extra={"worker_id": config.worker_id})


def main(environ: Any = None) -> int:
    logging.basicConfig(level=logging.INFO)
    config = WorkerConfig.from_env(environ)
    asyncio.run(run(config))
    return 0


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
