#!/usr/bin/env python3
"""B10 evidence driver: the shipped Worker harness, instrumented for measurement.

This is **not** a production entrypoint (that is ``python -m stt_hub.worker.run``).
It exists because two B10 claims need a counter that the frozen internal protocol
deliberately does not carry:

* **backend call counting** - "a delivery whose Job is already durably complete
  must not reach the backend again". The wire has no counter, so an
  instrumented *wrapper around the real backend* is the honest instrument: it
  delegates every call unchanged and only increments an integer.
* **duplicate delivery** - the Server publishes each command once with
  ``Nats-Msg-Id = command_id``, so re-publishing the same id inside the dedup
  window is (correctly) dropped by the broker. ``republish`` therefore takes the
  *bytes the Worker actually received* and publishes them again under a fresh
  message id, which is exactly the redelivery the durable command rules - not the
  dedup window - have to survive.
* **phase tracing** - the probe records fixed stage names and durations around
  delivery, execution, the backend and result submission, so a stalled real
  host run can be localized without reading a free-form log.

Nothing here fabricates a result, a timing or a capability, and nothing here
prints transcript text: the evidence file holds ids, counters, durations and
error classes only. Credentials are read through the same secret contract as the
Worker (``STT_HUB_WORKER_TOKEN_FILE``) and are never printed.

    python b10_probe.py run       --record-dir DIR --evidence PATH
    python b10_probe.py republish --payload PATH [--count N]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Mapping

from stt_hub.server.jetstream import JetStreamConfig, NatsTaskTransport, TaskConsumer
from stt_hub.worker.backends import BackendCapabilities
from stt_hub.worker.client import HttpInternalClient
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import WorkerHarness

__all__ = ["CountingBackend", "RecordingHarness", "main"]


class CountingBackend:
    """The real backend behind a pass-through counter (no behaviour change).

    ``fault_class``/``fault_count`` add a **controlled fault** for the B10
    failure-classification evidence: the first ``fault_count`` transcribe calls
    raise the requested ``BackendError`` instead of running the pipeline. It is
    recorded as an injection in the evidence file, never presented as a real
    hardware failure, and it does not touch the adapter's classification code -
    the point is to observe how the Worker and the Server settle the class.
    """

    def __init__(
        self,
        inner: Any,
        *,
        fault_class: str | None = None,
        fault_count: int = 0,
    ) -> None:
        self._inner = inner
        self.transcribe_calls = 0
        self.load_calls = 0
        self.fault_class = fault_class
        self.fault_count = int(fault_count)
        self.faults_injected = 0

    # -- Backend protocol --------------------------------------------------- #

    @property
    def name(self) -> str:
        return getattr(self._inner, "name", "unknown")

    @property
    def capabilities(self) -> BackendCapabilities:
        return self._inner.capabilities

    @property
    def requires_source(self) -> bool:
        return self._inner.requires_source

    def load(self) -> None:
        self.load_calls += 1
        self._inner.load()

    def transcribe(
        self,
        request: Any,
        *,
        cancel: Callable[[], bool],
        progress: Callable[[float], None],
    ) -> Mapping[str, Any]:
        self.transcribe_calls += 1
        if self.fault_class and self.faults_injected < self.fault_count:
            from stt_hub.worker.backends import BackendError
            from stt_hub.worker.whisperx_backend import FAILURE_CLASS_TABLE

            self.faults_injected += 1
            raise BackendError(
                self.fault_class,
                f"injected {self.fault_class} for B10 failure-classification evidence",
                retryable=FAILURE_CLASS_TABLE.get(self.fault_class) == "transient",
            )
        return self._inner.transcribe(request, cancel=cancel, progress=progress)

    def terminate(self) -> None:
        hook = getattr(self._inner, "terminate", None)
        if callable(hook):
            hook()


class RecordingHarness(WorkerHarness):
    """The shipped harness plus safe measurements the protocol omits."""

    def __init__(self, *args: Any, record_dir: Path, evidence: Path, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._record_dir = record_dir
        self._evidence = evidence
        self._evidence_lock = threading.Lock()
        self.deliveries_seen = 0
        self.seen_commands: set[str] = set()

    async def _handle(self, delivery: Any) -> Any:
        self.deliveries_seen += 1
        payload = self._parse_payload(delivery)
        if payload is not None:
            command_id = str(payload.get("command_id"))
            self._append(
                {
                    "event": "delivery_received",
                    "command_id": command_id,
                    "delivery_count": int(getattr(delivery, "delivery_count", 1) or 1),
                }
            )
            # Record the *raw* payload so `republish` sends the exact bytes the
            # Worker received. It carries the seven protocol fields only.
            target = self._record_dir / f"{command_id}.json"
            if not target.exists():
                target.write_text(
                    json.dumps(payload, ensure_ascii=False, sort_keys=True), encoding="utf-8"
                )
            if command_id not in self.seen_commands:
                self.seen_commands.add(command_id)
                self._append(
                    {
                        "event": "first_delivery",
                        "command_id": command_id,
                        "delivery_count": int(getattr(delivery, "delivery_count", 1) or 1),
                    }
                )
        outcome = await super()._handle(delivery)
        backend = getattr(self._backend, "transcribe_calls", None)
        self._append(
            {
                "event": "outcome",
                "action": getattr(outcome, "action", None),
                "command_id": getattr(outcome, "command_id", None),
                "detail": getattr(outcome, "detail", None),
                "deliveries_seen": self.deliveries_seen,
                "backend_transcribe_calls": backend,
                "backend_load_calls": getattr(self._backend, "load_calls", None),
            }
        )
        return outcome

    async def _execute(
        self,
        delivery: Any,
        attempt_id: str,
        command_id: str,
        payload: Mapping[str, Any],
        source: Mapping[str, Any] | None,
        options: Mapping[str, Any] | None = None,
    ) -> Any:
        self._append(
            {
                "event": "execute_started",
                "attempt_id": attempt_id,
                "command_id": command_id,
                "source_present": source is not None,
            }
        )
        return await super()._execute(
            delivery,
            attempt_id,
            command_id,
            payload,
            source,
            options,
        )

    def _call_backend(
        self,
        request: Any,
        cancel: Callable[[], bool],
        report: Callable[[float], None],
    ) -> str:
        started = time.monotonic()
        self._append(
            {
                "event": "backend_started",
                "attempt_id": request.attempt_id,
                "command_id": request.command_id,
            }
        )
        try:
            result = super()._call_backend(request, cancel, report)
        except Exception as exc:
            self._append(
                {
                    "event": "backend_finished",
                    "attempt_id": request.attempt_id,
                    "command_id": request.command_id,
                    "ok": False,
                    "error_class": getattr(exc, "error_class", type(exc).__name__),
                    "elapsed_seconds": round(time.monotonic() - started, 3),
                }
            )
            raise
        self._append(
            {
                "event": "backend_finished",
                "attempt_id": request.attempt_id,
                "command_id": request.command_id,
                "ok": True,
                "elapsed_seconds": round(time.monotonic() - started, 3),
            }
        )
        return result

    async def _submit_result(
        self,
        delivery: Any,
        attempt_id: str,
        command_id: str,
        canonical: str,
    ) -> Any:
        self._append(
            {
                "event": "result_submit_started",
                "attempt_id": attempt_id,
                "command_id": command_id,
            }
        )
        outcome = await super()._submit_result(delivery, attempt_id, command_id, canonical)
        self._append(
            {
                "event": "result_submit_finished",
                "attempt_id": attempt_id,
                "command_id": command_id,
                "action": getattr(outcome, "action", None),
                "detail": getattr(outcome, "detail", None),
            }
        )
        return outcome

    def _append(self, record: dict[str, Any]) -> None:
        record["ts"] = round(time.time(), 3)
        record["worker_id"] = self._config.worker_id
        with self._evidence_lock:
            with self._evidence.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, sort_keys=True) + "\n")


def build_instrumented(
    config: WorkerConfig,
    record_dir: Path,
    evidence: Path,
    *,
    fault_class: str | None = None,
    fault_count: int = 0,
) -> RecordingHarness:
    """The same wiring as ``stt_hub.worker.run.build_harness``, with counters."""
    from stt_hub.worker.run import build_backend

    stream_config = JetStreamConfig(
        url=config.nats_url,
        stream=config.stream,
        consumer=config.consumer,
        subject=config.subject,
        max_deliver=config.max_deliver,
        ack_wait_seconds=config.ack_wait_seconds,
    )
    transport = NatsTaskTransport(stream_config)
    consumer = TaskConsumer(transport, stream_config)
    internal = HttpInternalClient(
        base_url=config.server_url,
        worker_id=config.worker_id,
        worker_token=config.worker_token,
        timeout_seconds=config.http_timeout_seconds,
    )
    backend = CountingBackend(
        build_backend(config), fault_class=fault_class, fault_count=fault_count
    )
    return RecordingHarness(
        config=config,
        consumer=consumer,
        internal=internal,
        backend=backend,
        source_fetcher=internal.fetch_source,
        record_dir=record_dir,
        evidence=evidence,
    )


async def _run(args: argparse.Namespace) -> int:
    config = WorkerConfig.from_env()
    record_dir = Path(args.record_dir)
    record_dir.mkdir(parents=True, exist_ok=True)
    evidence = Path(args.evidence)
    harness = build_instrumented(
        config,
        record_dir,
        evidence,
        fault_class=args.fault,
        fault_count=args.fault_count,
    )
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in ("SIGINT", "SIGTERM"):
        number = getattr(signal, name, None)
        if number is None:
            continue
        try:
            loop.add_signal_handler(number, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    if args.seconds:
        loop.call_later(float(args.seconds), stop.set)
    await harness.start()
    print(json.dumps({"event": "started", "capabilities": harness._backend.capabilities.as_mapping()}))
    try:
        await harness.run_forever(stop_event=stop)
    finally:
        await harness.stop()
        print(
            json.dumps(
                {
                    "event": "stopped",
                    "deliveries_seen": harness.deliveries_seen,
                    "backend_transcribe_calls": harness._backend.transcribe_calls,
                    "backend_load_calls": harness._backend.load_calls,
                    "faults_injected": harness._backend.faults_injected,
                }
            )
        )
    return 0


async def _republish(args: argparse.Namespace) -> int:
    import nats
    from nats.js import api as js_api

    config = WorkerConfig.from_env()
    payload = Path(args.payload).read_bytes()
    client = await nats.connect(config.nats_url, connect_timeout=10)
    try:
        js = client.jetstream()
        for _ in range(int(args.count)):
            # A fresh message id on purpose: the broker's dedup window is not the
            # durability mechanism under test.
            headers = {js_api.Header.MSG_ID.value: f"b10-dup-{uuid.uuid4().hex}"}
            ack = await js.publish(config.subject, payload, stream=config.stream, headers=headers)
            print(
                json.dumps(
                    {
                        "event": "republished",
                        "sequence": getattr(ack, "seq", None),
                        "duplicate": bool(getattr(ack, "duplicate", False)),
                        "bytes": len(payload),
                    }
                )
            )
    finally:
        await client.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    run_parser = sub.add_parser("run", help="instrumented Worker harness")
    run_parser.add_argument("--record-dir", required=True)
    run_parser.add_argument("--evidence", required=True)
    run_parser.add_argument("--seconds", type=float, default=0.0, help="stop after N seconds")
    run_parser.add_argument(
        "--fault",
        default=None,
        help="inject this BackendError class on the first --fault-count transcribe calls",
    )
    run_parser.add_argument("--fault-count", type=int, default=1)

    republish_parser = sub.add_parser("republish", help="deliver a recorded payload again")
    republish_parser.add_argument("--payload", required=True)
    republish_parser.add_argument("--count", type=int, default=1)

    args = parser.parse_args(argv)
    if args.command == "run":
        return asyncio.run(_run(args))
    return asyncio.run(_republish(args))


if __name__ == "__main__":  # pragma: no cover - operator entrypoint
    sys.exit(main())
