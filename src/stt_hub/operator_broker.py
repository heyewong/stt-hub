"""Read-only broker observation for the operator panel (J7, PRD section 7).

The panel must show broker backlog/redelivery, and the hard constraint is that
it must do so **without becoming a second consumer** and without letting a
browser touch the broker. This module is the read half of that constraint:

* one background sampler thread owns one client connection and calls only the
  read-only JetStream management paths (``stream_info``/``consumer_info`` -
  ``TaskTransport.stream_state``/``consumer_state``). It never publishes, never
  claims, never ACKs/NAKs, never declares a stream or consumer, and never writes
  a database row;
* the HTTP layer never talks to the broker at all: it reads
  :attr:`BrokerObserver.snapshot`, an immutable value with a sample timestamp.

Three honesty rules, each one asserted by a test:

* **A missing observation is ``unknown``, never ``0``.** The initial snapshot has
  ``reachable=None`` (unknown) and no counts; only a successful sample fills
  them in. ``stream_messages=0`` therefore means "the broker said the stream is
  empty", which is a different statement from "nobody asked".
* **A failed sample clears the counts rather than repeating the last ones.**
  ``reachable=False`` and ``error_class=<category>`` name the failure; the
  numbers go back to ``None``. Repeating a stale reading as if it were current
  would be exactly the "missing metric shown as a healthy number" failure the
  acceptance criteria forbid.
* **A stale sample is visible.** ``sampled_at`` lets the panel mark its broker
  section as stale after the sampler stops, rather than presenting the last
  successful reading as live.

Nothing here is a new broker consumer, a second queue, a lease or a scheduler:
it holds one connection and calls two read-only management endpoints on a timer.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from dataclasses import dataclass
from typing import Any

from stt_hub.observability import log_event

__all__ = [
    "BrokerObserver",
    "BrokerSnapshot",
]

logger = logging.getLogger("stt_hub.operator.broker")


@dataclass(frozen=True)
class BrokerSnapshot:
    """One read-only observation of the task stream and its consumer.

    ``reachable is None`` means "never observed" (unknown); ``False`` means the
    last attempt failed and every count below is ``None`` on purpose.
    """

    reachable: bool | None = None
    error_class: str | None = None
    sampled_at: float | None = None
    stream: str | None = None
    consumer: str | None = None
    stream_messages: int | None = None
    stream_bytes: int | None = None
    stream_consumer_count: int | None = None
    consumer_pending: int | None = None
    consumer_ack_pending: int | None = None
    consumer_redelivered: int | None = None
    consumer_waiting: int | None = None

    def as_document(self, *, now: float | None = None, stale_after: float | None = None) -> dict[str, Any]:
        """JSON-safe rendering with its own staleness statement."""
        moment = time.time() if now is None else float(now)
        age = None if self.sampled_at is None else max(0.0, moment - self.sampled_at)
        stale: bool | None
        if age is None:
            stale = None
        elif stale_after is None:
            stale = None
        else:
            stale = age > float(stale_after)
        return {
            "reachable": self.reachable,
            "error_class": self.error_class,
            "sampled_at": self.sampled_at,
            "age_seconds": None if age is None else round(age, 3),
            "stale": stale,
            "stream": self.stream,
            "consumer": self.consumer,
            "stream_messages": self.stream_messages,
            "stream_bytes": self.stream_bytes,
            "stream_consumer_count": self.stream_consumer_count,
            "consumer_pending": self.consumer_pending,
            "consumer_ack_pending": self.consumer_ack_pending,
            "consumer_redelivered": self.consumer_redelivered,
            "consumer_waiting": self.consumer_waiting,
        }


class BrokerObserver:
    """Hold the latest read-only broker snapshot, and (optionally) sample it.

    ``transport`` is a :class:`stt_hub.server.jetstream.TaskTransport`; the
    observer uses exactly two of its methods. ``sample_once`` is exposed so a
    test can drive one sample deterministically, without a timer and without
    sleeping, and so the panel's numbers can be asserted against a real isolated
    broker.
    """

    __slots__ = (
        "_transport",
        "_factory",
        "_lock",
        "_snapshot",
        "_interval",
        "_thread",
        "_stop",
        "error_class",
    )

    def __init__(
        self,
        transport: Any = None,
        *,
        transport_factory: Any = None,
        interval_seconds: float = 30.0,
        initial: BrokerSnapshot | None = None,
    ) -> None:
        """``transport`` and ``transport_factory`` are alternatives, not a pair.

        ``transport`` (the production shape) is one connection the sampler thread
        keeps for its whole life, inside one event loop. ``transport_factory`` is
        for a caller that samples **synchronously** - ``sample_once`` runs its own
        short-lived event loop, and an asyncio transport is bound to the loop it
        connected on, so reusing one instance across loops is exactly the kind of
        coupling this class must not have. Giving the observer a factory makes
        each synchronous sample independent instead.
        """
        self._transport = transport
        self._factory = transport_factory
        self._lock = threading.Lock()
        self._snapshot = initial or BrokerSnapshot()
        self._interval = max(0.0, float(interval_seconds))
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        #: The last sampling failure class, or ``None``. A fixed token, never an
        #: exception message.
        self.error_class: str | None = None

    # -- reading ------------------------------------------------------------ #

    @property
    def snapshot(self) -> BrokerSnapshot:
        """The latest snapshot. Never touches the broker, never blocks on I/O."""
        with self._lock:
            return self._snapshot

    def _publish(self, snapshot: BrokerSnapshot) -> None:
        with self._lock:
            self._snapshot = snapshot

    # -- sampling ----------------------------------------------------------- #

    def sample_once(self) -> BrokerSnapshot:
        """One synchronous read-only sample; never raises.

        Runs the transport's two read-only management calls in a private event
        loop (``asyncio.run``). That is deliberate: the sampler thread is not the
        application's event loop, and borrowing the app loop from a thread would
        couple the panel to the server's scheduler for no benefit.
        """
        if self._transport is None and self._factory is None:
            return self._record_failure("NoTransportConfigured")
        try:
            if self._factory is not None:
                stream, consumer = asyncio.run(self._sample_with_factory())
            else:
                stream, consumer = asyncio.run(self._sample_async())
        except Exception as exc:
            return self._record_failure(type(exc).__name__)
        snapshot = BrokerSnapshot(
            reachable=True,
            error_class=None,
            sampled_at=time.time(),
            stream=_opt_str(stream.get("stream")),
            consumer=_opt_str(consumer.get("consumer")),
            stream_messages=_opt_int(stream.get("messages")),
            stream_bytes=_opt_int(stream.get("bytes")),
            stream_consumer_count=_opt_int(stream.get("consumer_count")),
            consumer_pending=_opt_int(consumer.get("num_pending")),
            consumer_ack_pending=_opt_int(consumer.get("num_ack_pending")),
            consumer_redelivered=_opt_int(consumer.get("num_redelivered")),
            consumer_waiting=_opt_int(consumer.get("num_waiting")),
        )
        self.error_class = None
        self._publish(snapshot)
        return snapshot

    async def _sample_async(self) -> tuple[dict[str, Any], dict[str, Any]]:
        await self._transport.connect()
        stream = await self._transport.stream_state()
        consumer = await self._transport.consumer_state()
        return stream, consumer

    async def _sample_with_factory(self) -> tuple[dict[str, Any], dict[str, Any]]:
        """One sample on a fresh transport, closed before the loop ends.

        Closing inside the same loop matters: a transport abandoned when
        ``asyncio.run`` tears the loop down leaves a socket and a set of pending
        tasks behind, which is how "just one more sample" turns into a leak.
        """
        transport = self._factory()
        try:
            await transport.connect()
            stream = await transport.stream_state()
            consumer = await transport.consumer_state()
            return stream, consumer
        finally:
            await _close_transport(transport)

    def _record_failure(self, error_class: str) -> BrokerSnapshot:
        """Record a failed sample: reachable ``False``, counts back to unknown.

        The previous counts are **dropped**, not carried forward. A stale reading
        presented with a fresh timestamp is the failure mode this class exists to
        avoid; the panel needs to see "we could not ask" as its own state.
        """
        self.error_class = error_class
        snapshot = BrokerSnapshot(
            reachable=False,
            error_class=error_class,
            sampled_at=time.time(),
        )
        self._publish(snapshot)
        return snapshot

    # -- the sampler thread ------------------------------------------------- #

    def start(self) -> "BrokerObserver":
        """Start the sampler thread. Idempotent; a zero interval does nothing."""
        if self._interval <= 0 or self._transport is None:
            return self
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="stt-hub-operator-broker", daemon=True
        )
        self._thread.start()
        return self

    def stop(self, *, timeout: float = 5.0) -> None:
        """Signal the sampler to stop and join it (best effort, bounded)."""
        self._stop.set()
        thread = self._thread
        self._thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    @property
    def running(self) -> bool:
        thread = self._thread
        return bool(thread is not None and thread.is_alive())

    def _run(self) -> None:
        asyncio.run(self._loop())

    async def _loop(self) -> None:
        """Connect once, then observe on the interval until asked to stop.

        Every failure is contained: a broker that is down (or never there) makes
        the panel say ``unknown``/``unreachable`` and does **not** kill the
        sampler, exactly like the publisher loop. The wait is interruptible so a
        shutdown does not have to wait out a 30 second sleep.
        """
        while not self._stop.is_set():
            try:
                stream, consumer = await self._sample_async()
            except Exception as exc:
                self._record_failure(type(exc).__name__)
                log_event(
                    "operator.broker_sample_failed",
                    error_class=type(exc).__name__,
                )
            else:
                self.error_class = None
                self._publish(
                    BrokerSnapshot(
                        reachable=True,
                        sampled_at=time.time(),
                        stream=_opt_str(stream.get("stream")),
                        consumer=_opt_str(consumer.get("consumer")),
                        stream_messages=_opt_int(stream.get("messages")),
                        stream_bytes=_opt_int(stream.get("bytes")),
                        stream_consumer_count=_opt_int(stream.get("consumer_count")),
                        consumer_pending=_opt_int(consumer.get("num_pending")),
                        consumer_ack_pending=_opt_int(consumer.get("num_ack_pending")),
                        consumer_redelivered=_opt_int(consumer.get("num_redelivered")),
                        consumer_waiting=_opt_int(consumer.get("num_waiting")),
                    )
                )
            if await self._wait(self._interval):
                return
        await self._close()

    async def _wait(self, seconds: float) -> bool:
        """Interruptible sleep; returns ``True`` when a stop was requested."""
        deadline = time.monotonic() + max(0.0, seconds)
        while not self._stop.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(0.1, remaining))
        return True

    async def _close(self) -> None:
        await _close_transport(self._transport)


async def _close_transport(transport: Any) -> None:
    """Close a transport, best effort, under either spelling it may use."""
    if transport is None:
        return
    closer = getattr(transport, "close", None) or getattr(transport, "aclose", None)
    if closer is None:
        return
    try:
        await closer()
    except Exception:  # pragma: no cover - best effort during shutdown
        pass


def _opt_int(value: Any) -> int | None:
    """An integer count, or ``None`` when the broker did not report one.

    ``None`` (unknown) and ``0`` (a real zero) must stay distinguishable all the
    way to the panel; a missing field therefore becomes ``None``, never ``0``.
    """
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _opt_str(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None
