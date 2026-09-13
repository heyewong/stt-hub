"""Fakes for the J4 Worker unit layer: fake transport face + fake backend.

The unit layer replaces exactly two things and nothing else:

* the **broker** - :class:`FakeConsumer` has the object shape the harness uses
  (``fetch``/``ack``/``nak``/``renew``/``hold``), so a delivery's ACK/NAK
  decision is observable without a broker. The real ``TaskConsumer`` over a real
  ``nats-server`` is the integration slice's job, never this one's.
* the **internal HTTP surface** - :class:`FakeInternal` answers with programmed
  :class:`~stt_hub.worker.client.InternalResponse` objects and records every
  call, including the body facts a test wants to assert on (progress values,
  the error class of a ``fail``).

The **backend** is usually the real :class:`SyntheticBackend` wrapped by
:class:`RecordingBackend`, which is what makes "the same input really does
produce the same result" testable rather than assumed.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping

from stt_hub.worker.backends import Backend, BackendCapabilities, BackendError, BackendRequest, SyntheticBackend
from stt_hub.worker.client import InternalResponse, InternalTransportError

#: Sentinel: "the caller did not configure this", which is different from an
#: explicit ``None`` ("begin carries no source; use the source route").
_UNSET: object = object()

__all__ = [
    "FakeDelivery",
    "FakeConsumer",
    "FakeInternal",
    "RecordingBackend",
    "future_grant",
    "expired_grant",
]


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def future_grant(*, token: str = "grant-token-placeholder", seconds: float = 300.0) -> dict[str, Any]:
    expires = _iso(datetime.now(timezone.utc) + timedelta(seconds=seconds))
    return {
        "source_type": "upload",
        "expires_at": expires,
        "identity": {"sha256": "0" * 64, "size_bytes": 1024},
        "authorization": {"scheme": "internal-worker", "token": token, "expires_at": expires},
    }


def expired_grant(*, token: str = "expired-grant-placeholder") -> dict[str, Any]:
    return future_grant(token=token, seconds=-60.0)


@dataclass
class FakeDelivery:
    """One broker delivery, with the ACK/NAK decisions recorded."""

    command_id: str
    payload: bytes
    delivery_count: int = 1
    redelivered: bool = False
    stream: str = "STT_TASKS"
    consumer: str = "stt-worker"
    acks: int = 0
    naks: list[float | None] = field(default_factory=list)
    renewals: int = 0

    def facts(self) -> dict[str, Any]:
        return {
            "stream": self.stream,
            "consumer": self.consumer,
            "delivery_count": self.delivery_count,
            "redelivered": self.redelivered,
        }

    async def ack(self) -> None:
        self.acks += 1

    async def nak(self, delay: float | None = None) -> None:
        self.naks.append(delay)

    async def renew(self) -> None:
        self.renewals += 1


class FakeConsumer:
    """The broker-facing object shape, without a broker."""

    def __init__(self, deliveries: list[FakeDelivery] | None = None) -> None:
        self.queue: list[FakeDelivery] = list(deliveries or [])
        self.actions: list[tuple[str, str]] = []
        self.started = False
        self.stopped = False
        self.renewals = 0
        self.holds: list[str] = []

    @property
    def delivered(self) -> list[FakeDelivery]:
        return list(self.queue)

    def push(self, delivery: FakeDelivery) -> None:
        self.queue.append(delivery)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def fetch(self, *, batch: int = 1, timeout: float | None = None) -> list[FakeDelivery]:
        taken = self.queue[:batch]
        del self.queue[: len(taken)]
        if not taken:
            await asyncio.sleep(0)
        return taken

    async def ack(self, delivery: FakeDelivery) -> None:
        await delivery.ack()
        self.actions.append(("ack", delivery.command_id))

    async def nak(self, delivery: FakeDelivery, *, delay: float | None = None) -> None:
        await delivery.nak(delay)
        self.actions.append(("nak", delivery.command_id))

    async def renew(self, delivery: FakeDelivery) -> None:
        await delivery.renew()
        self.renewals += 1

    async def hold(self, delivery: FakeDelivery, *, reason: str = "stale_attempt") -> None:
        self.holds.append(reason)
        self.actions.append(("hold", delivery.command_id))


class FakeInternal:
    """A scripted internal client.

    Default answers describe a healthy Server (execute + source + accepted);
    a test overrides one method's answers by appending to ``responses`` or makes
    it fail at the transport level through ``transport_errors``.
    """

    def __init__(
        self,
        *,
        attempt_id: str = "att_" + "1" * 32,
        begin_action: str = "execute",
        begin_source: Any = _UNSET,
        source_grant: Mapping[str, Any] | None = None,
        begin_options: Any = _UNSET,
    ) -> None:
        self.attempt_id = attempt_id
        self.begin_action = begin_action
        self.begin_source: Mapping[str, Any] | None = (
            future_grant() if begin_source is _UNSET else begin_source
        )
        #: Sentinel by default: an **old** Server's begin body carries no
        #: ``options`` at all, which is exactly the compatibility case the
        #: B10-R1-01 regression has to keep passing.
        self.begin_options = begin_options
        self.source_grant: Mapping[str, Any] = source_grant or future_grant(token="refreshed-grant")
        self.responses: dict[str, list[InternalResponse]] = {}
        self.transport_errors: dict[str, int] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.statuses: list[dict[str, Any]] = []

    # -- helpers ------------------------------------------------------------ #

    def program(self, method: str, *responses: InternalResponse) -> None:
        self.responses.setdefault(method, []).extend(responses)

    def fail_transport(self, method: str, times: int = 1) -> None:
        self.transport_errors[method] = times

    def _next(self, method: str) -> InternalResponse | None:
        pending = self.responses.get(method)
        if pending:
            return pending.pop(0)
        if self.transport_errors.get(method, 0) > 0:
            self.transport_errors[method] -= 1
            raise InternalTransportError("scripted")
        return None

    # -- the surface -------------------------------------------------------- #

    async def begin(self, **kwargs: Any) -> InternalResponse:
        self.calls.append(("begin", dict(kwargs)))
        scripted = self._next("begin")
        if scripted is not None:
            return scripted
        body: dict[str, Any] = {
            "action": self.begin_action,
            "attempt_id": self.attempt_id if self.begin_action == "execute" else None,
            "job_state": "queued",
            "command_state": "sent",
            "source": self.begin_source,
        }
        if self.begin_options is not _UNSET:
            body["options"] = self.begin_options
        return InternalResponse(200, body)

    async def source(self, attempt_id: str) -> InternalResponse:
        self.calls.append(("source", {"attempt_id": attempt_id}))
        scripted = self._next("source")
        if scripted is not None:
            return scripted
        return InternalResponse(200, {"attempt_id": attempt_id, "source": self.source_grant})

    async def progress(self, attempt_id: str, progress: float) -> InternalResponse:
        self.calls.append(("progress", {"attempt_id": attempt_id, "progress": progress}))
        scripted = self._next("progress")
        if scripted is not None:
            return scripted
        return InternalResponse(200, {"attempt_id": attempt_id, "progress": progress})

    async def upload_result(self, attempt_id: str, payload: bytes) -> InternalResponse:
        self.calls.append(("upload_result", {"attempt_id": attempt_id, "size": len(payload)}))
        scripted = self._next("upload_result")
        if scripted is not None:
            return scripted
        return InternalResponse(
            200,
            {
                "attempt_id": attempt_id,
                "artifact_id": "art_" + "2" * 32,
                "sha256": hashlib.sha256(payload).hexdigest(),
                "size_bytes": len(payload),
            },
        )

    async def complete(
        self,
        attempt_id: str,
        *,
        result: Mapping[str, Any] | None = None,
        artifact: Mapping[str, Any] | None = None,
    ) -> InternalResponse:
        self.calls.append(
            ("complete", {"attempt_id": attempt_id, "inline": result is not None, "artifact": artifact})
        )
        scripted = self._next("complete")
        if scripted is not None:
            return scripted
        return InternalResponse(
            200,
            {
                "action": "accepted",
                "attempt_id": attempt_id,
                "job_state": "completed",
                "command_state": "satisfied",
                "sha256": "f" * 64,
            },
        )

    async def fail(self, attempt_id: str, *, error_class: str, message: str = "") -> InternalResponse:
        self.calls.append(("fail", {"attempt_id": attempt_id, "error_class": error_class}))
        scripted = self._next("fail")
        if scripted is not None:
            return scripted
        return InternalResponse(
            200,
            {"action": "accepted", "attempt_id": attempt_id, "job_state": "failed", "command_state": "failed"},
        )

    async def status(self, *, phase: str, incarnation: str, capabilities: Mapping[str, Any], **extra: Any) -> InternalResponse:
        entry = {"phase": phase, "incarnation": incarnation, **extra}
        self.statuses.append(entry)
        self.calls.append(("status", entry))
        scripted = self._next("status")
        if scripted is not None:
            return scripted
        return InternalResponse(200, {"worker_id": "w1", "incarnation": incarnation, "phase": phase})

    async def command(self, command_id: str) -> InternalResponse:
        self.calls.append(("command", {"command_id": command_id}))
        scripted = self._next("command")
        if scripted is not None:
            return scripted
        return InternalResponse(200, {"command_id": command_id, "action": "skip"})

    async def aclose(self) -> None:
        return None

    # -- assertions helpers ------------------------------------------------- #

    def methods(self) -> list[str]:
        return [name for name, _ in self.calls]

    def call_bodies(self, method: str) -> list[dict[str, Any]]:
        return [body for name, body in self.calls if name == method]


class RecordingBackend:
    """A backend that counts calls and can be scripted to fail or to hang."""

    def __init__(
        self,
        inner: Backend | None = None,
        *,
        error: BackendError | None = None,
        block_forever: bool = False,
        on_call: Callable[[BackendRequest], None] | None = None,
    ) -> None:
        self._inner = inner or SyntheticBackend()
        self._error = error
        self._block_forever = block_forever
        self._on_call = on_call
        self.calls = 0
        self.cancelled = False
        self.terminated = 0

    @property
    def name(self) -> str:
        return getattr(self._inner, "name", "recording")

    @property
    def capabilities(self) -> BackendCapabilities:
        return self._inner.capabilities

    @property
    def requires_source(self) -> bool:
        return self._inner.requires_source

    def terminate(self) -> None:
        self.terminated += 1

    def transcribe(self, request: BackendRequest, *, cancel: Callable[[], bool], progress: Callable[[float], None]) -> Mapping[str, Any]:
        self.calls += 1
        if self._on_call is not None:
            self._on_call(request)
        if self._block_forever:
            # A pipeline that never finishes on its own: it reports one activity
            # tick and then hangs, so the *stall budget* (not the progress
            # stream) is what ends it. It honours the cancel flag so the harness
            # never has to wait on the thread.
            progress(0.1)
            for _ in range(400):
                if cancel():
                    self.cancelled = True
                    raise BackendError("pipeline_stalled", "cancelled", retryable=True)
                time.sleep(0.02)
            raise BackendError("pipeline_stalled", "still running", retryable=True)
        if self._error is not None:
            raise self._error
        return self._inner.transcribe(request, cancel=cancel, progress=progress)
