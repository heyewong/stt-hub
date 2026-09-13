"""Real JetStream task transport and outbox command publisher (J3 / B04 / B06).

Scope: ``docs/program/execution-plan.md`` J3, ``docs/program/contracts.md`` C02/C05,
``docs/program/protocol-v1.md`` sections 2/6/9, ``docs/program/schema-design.md``
sections 3.3/5.3, ``docs/program/prd.md`` sections 5/8.

What this module is
-------------------

* **One task stream, one durable pull consumer** (C02). :meth:`NatsTaskTransport.ensure_stream`
  declares the stream contract (subjects, storage, retention, ``MaxMsgs``/
  ``MaxBytes``/``MaxAge``, dedup window) and :meth:`NatsTaskTransport.ensure_consumer`
  declares the single durable pull consumer (explicit ACK, ``MaxDeliver``,
  ``AckWait``, ``MaxAckPending=1``). Both are *declarations*: if the broker
  already holds a stream/consumer whose governed settings differ, the call
  fails closed instead of silently keeping a contract nobody declared.
* **A publisher that retries with the same ``command_id``.** :class:`CommandPublisher`
  claims only ``kind='command'`` outbox rows (the store's ``kind`` filter is what
  keeps the legacy ``kind='submit'`` rows out of its hands), publishes with
  ``Nats-Msg-Id = command_id``, and records ``sent`` **only after a puback**. An
  uncertain puback (timeout, dropped connection) leaves the row retryable, and
  the retry republishes the *same* ``command_id`` - never a new one (C02).
* **Bounded backlog, observable refusal.** The stream is declared with
  ``discard=NEW``: when ``MaxMsgs``/``MaxBytes`` is reached the broker *refuses*
  the new message rather than silently discarding the oldest pending task. A
  refusal is classified (:func:`classify_publish_error`), counted and written to
  the outbox row as a safe reason token; the row stays retryable. A
  ``kind='command'`` backlog bound is exposed by :meth:`CommandPublisher.outbox_pressure`
  for the J5 create path - the publisher itself never stops draining because the
  backlog is large (that would be a deadlock, not backpressure).
* **The ACK/in-progress/NAK/MaxDeliver surface J4 builds on.**
  :class:`TaskConsumer` gives J4 ``fetch``/``ack``/``nak(delay)``/``renew`` plus
  the delivery facts ``begin`` must report (``delivery_count``/``redelivered``),
  and :func:`broker_action_for` is protocol-v1 section 6's action table as a pure
  function - including the terminal-priority rule and the stale-ACK rule
  ("a stale attempt must not ACK a delivery the current attempt still needs").
* **Bounded exhaustion settlement.** :class:`ExhaustionMonitor` turns a consumer
  ``MAX_DELIVERIES`` advisory into the J1 section 9 durable terminal write by
  calling the J2 store's ``settle_exhausted``. It writes *terminal state only*:
  it creates no attempt and never redelivers, so it is not a retry/lease
  scheduler.

What this module deliberately is not
------------------------------------

* **The production outbox consumer since J5.** The public create paths write
  ``kind='command'`` intents in the same transaction as the Job, the entrypoint
  runs this publisher (default on) and no longer starts the legacy dispatcher,
  and :func:`assert_single_active_consumer` refuses the combination where both
  would run (H1, J1 section 2). Residual ``kind='submit'`` rows are historical
  only: never translated, never published, never consumed by this consumer.
* No second task stream, no DLQ consumer/table, no retry queue, no scheduler, no
  lease and no clock-driven takeover. ``MaxAge`` and the ``outbox`` bound are
  retention/capacity limits; nothing in this module creates work on a timer.

Safety: every log line and metric goes through :func:`redact_fields`, which only
emits an allowlisted set of safe names (ids, states, counts, hashes, durations,
error categories). Connection URLs, tokens, payload bodies and private paths are
dropped by construction, never by convention.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Protocol, Sequence, runtime_checkable

import nats
from nats.aio.msg import Msg
from nats.errors import (
    ConnectionClosedError,
    ConnectionDrainingError,
    ConnectionReconnectingError,
    NoRespondersError,
    NoServersError,
)
from nats.js import api as js_api
from nats.js.errors import (
    APIError,
    BadRequestError,
    NoStreamResponseError,
    NotFoundError,
    ServiceUnavailableError,
)

from stt_hub.contracts import SOURCE_TYPES
from stt_hub.server import db as store
from stt_hub.server import execution_store as exec_store

__all__ = [
    # configuration
    "JetStreamConfig",
    "DEFAULT_STREAM_NAME",
    "DEFAULT_CONSUMER_NAME",
    "DEFAULT_SUBJECT",
    "DEFAULT_COMMAND_MAX_BYTES",
    # errors
    "TransportError",
    "TransportNotReadyError",
    "TransportConfigError",
    "PublisherConflictError",
    "CommandPayloadError",
    # classification
    "PUBLISHED",
    "DUPLICATE",
    "RETRY",
    "CAPACITY",
    "SKIPPED",
    "INVALID",
    "PUBLISH_STATUSES",
    "PublishOutcome",
    "classify_publish_error",
    # logging / metrics
    "SAFE_LOG_FIELDS",
    "redact_fields",
    "SafeLogger",
    "TransportMetrics",
    # transport
    "Delivery",
    "DeliveryHandle",
    "TaskTransport",
    "NatsTaskTransport",
    # publisher / consumer
    "PublishRecord",
    "CommandPublisher",
    "TaskConsumer",
    "delivery_facts",
    # ack policy
    "ACK",
    "EXECUTE",
    "ACK_PERMANENT_FAIL",
    "HOLD",
    "NAK_DELAY",
    "STOP_NO_ACK",
    "PERMANENT_FAIL_NO_ACK",
    "SOURCE_REFRESH",
    "RETRY_SUBMIT_NO_ACK",
    "SETTLE_EXHAUSTED",
    "BROKER_ACTIONS",
    "broker_action_for",
    # exhaustion
    "ExhaustionMonitor",
    "parse_max_deliver_advisory",
    "MAX_DELIVER_ADVISORY_SUBJECT",
    # H1 guard
    "assert_single_active_consumer",
    "active_outbox_consumer",
]

logger = logging.getLogger("stt_hub.jetstream")

# --------------------------------------------------------------------------- #
# Stream / consumer contract defaults (declared, not negotiated)
# --------------------------------------------------------------------------- #

DEFAULT_STREAM_NAME = "STT_TASKS"
DEFAULT_CONSUMER_NAME = "stt-worker"
DEFAULT_SUBJECT = "stt.tasks.command"

#: ``STT_HUB_COMMAND_MAX_BYTES`` (protocol-v1 section 2).
DEFAULT_COMMAND_MAX_BYTES = 4096

#: Backoff applied to a publish attempt whose puback was not confirmed. The
#: delay grows with ``outbox.attempts`` and is capped, so a broker outage
#: produces a bounded retry cadence instead of a hot loop. It is a *publisher*
#: cadence, not a delivery schedule: the broker still owns redelivery.
DEFAULT_RETRY_BACKOFF_SECONDS = 5.0
MAX_RETRY_BACKOFF_SECONDS = 60.0

#: Client-level reconnect bounds (J3 "max_reconnect" declaration; J5 records the
#: values the transport shipped with as declared defaults instead of literals).
DEFAULT_MAX_RECONNECT_ATTEMPTS = 5
DEFAULT_RECONNECT_TIME_WAIT_SECONDS = 0.5


@dataclass(frozen=True)
class JetStreamConfig:
    """The declared stream/consumer contract plus publisher bounds.

    Every field has a conservative default so a test (or a deployment that has
    not tuned anything) still gets a *bounded* contract. ``from_settings`` is
    the only production constructor: this module never reads the environment and
    never invents a URL.

    ``redacted()`` omits ``url`` entirely. A NATS URL may embed ``user:password``
    credentials, so it is reported as presence-only, exactly like a secret.
    """

    url: str = field(default="", repr=False)
    stream: str = DEFAULT_STREAM_NAME
    consumer: str = DEFAULT_CONSUMER_NAME
    subject: str = DEFAULT_SUBJECT
    #: Stream capacity limits (PRD section 8). Reaching them produces an
    #: observable *refusal* because the stream is declared ``discard=NEW``.
    max_bytes: int = 268_435_456
    max_msgs: int = 100_000
    max_age_seconds: float = 604_800.0
    #: JetStream's ``Nats-Msg-Id`` dedup window. A *finite window optimisation*
    #: only: correctness for a duplicate outside it comes from the durable
    #: command/attempt rules (C02), never from this number.
    duplicate_window_seconds: float = 120.0
    #: Consumer delivery contract.
    max_deliver: int = 5
    ack_wait_seconds: float = 60.0
    nak_delay_seconds: float = 5.0
    max_ack_pending: int = 1
    #: Publisher bounds.
    publish_timeout_seconds: float = 5.0
    connect_timeout_seconds: float = 5.0
    #: Client-level reconnect bounds (J3 "max_reconnect" declaration): the client
    #: must not spin forever on a dead broker (start-up has to be able to fail),
    #: and must not permanently give up either (a sibling container restarting
    #: must heal). ``CommandPublisher._probe_pressure`` reconnects on demand as a
    #: second layer, so these bound the client, not the whole recovery story.
    max_reconnect_attempts: int = DEFAULT_MAX_RECONNECT_ATTEMPTS
    reconnect_time_wait_seconds: float = DEFAULT_RECONNECT_TIME_WAIT_SECONDS
    command_max_bytes: int = DEFAULT_COMMAND_MAX_BYTES
    outbox_max_pending: int = 10_000
    retry_backoff_seconds: float = DEFAULT_RETRY_BACKOFF_SECONDS
    retry_backoff_max_seconds: float = MAX_RETRY_BACKOFF_SECONDS
    #: Claim size per publish pass.
    publish_batch: int = 10
    #: Mirrors the deployment switch (J5 default: on). The transport itself
    #: starts nothing; ``create_app`` is what runs a publisher, and the entrypoint
    #: requires one.
    enabled: bool = False

    def __post_init__(self) -> None:
        for name in ("stream", "consumer", "subject"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise TransportConfigError(f"{name} must be a non-empty string")
        for name in (
            "max_bytes",
            "max_msgs",
            "max_deliver",
            "max_ack_pending",
            "command_max_bytes",
            "outbox_max_pending",
            "publish_batch",
            "max_reconnect_attempts",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise TransportConfigError(f"{name} must be a positive integer")
        for name in (
            "max_age_seconds",
            "duplicate_window_seconds",
            "ack_wait_seconds",
            "nak_delay_seconds",
            "publish_timeout_seconds",
            "connect_timeout_seconds",
            "retry_backoff_seconds",
            "retry_backoff_max_seconds",
            "reconnect_time_wait_seconds",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not value > 0:
                raise TransportConfigError(f"{name} must be a positive number")

    @classmethod
    def from_settings(cls, settings: Any) -> "JetStreamConfig":
        """Build the transport contract from :class:`stt_hub.config.Settings`.

        The URL is required: an unset ``STT_HUB_NATS_URL`` is a configuration
        error, not a reason to fall back to ``nats://localhost`` (which would
        turn a silent deployment mistake into traffic aimed at an unintended
        broker).
        """
        url = getattr(settings, "nats_url", None)
        if not isinstance(url, str) or not url.strip():
            raise TransportConfigError(
                "STT_HUB_NATS_URL is required for the JetStream transport"
            )
        return cls(
            url=url.strip(),
            stream=settings.nats_stream,
            consumer=settings.nats_consumer,
            subject=settings.nats_subject,
            max_bytes=settings.nats_max_bytes,
            max_msgs=settings.nats_max_msgs,
            max_age_seconds=settings.nats_max_age_seconds,
            duplicate_window_seconds=settings.nats_duplicate_window_seconds,
            max_deliver=settings.nats_max_deliver,
            ack_wait_seconds=settings.nats_ack_wait_seconds,
            nak_delay_seconds=settings.nats_nak_delay_seconds,
            publish_timeout_seconds=settings.nats_publish_timeout_seconds,
            connect_timeout_seconds=settings.nats_connect_timeout_seconds,
            max_reconnect_attempts=settings.nats_max_reconnect_attempts,
            reconnect_time_wait_seconds=settings.nats_reconnect_time_wait_seconds,
            command_max_bytes=settings.nats_command_max_bytes,
            outbox_max_pending=settings.nats_outbox_max_pending,
            enabled=bool(settings.nats_publisher_enabled),
        )

    def redacted(self) -> dict[str, Any]:
        """Configuration summary safe for a log line, ``/metrics`` or evidence."""
        summary = {
            "stream": self.stream,
            "consumer": self.consumer,
            "subject": self.subject,
            "max_bytes": self.max_bytes,
            "max_msgs": self.max_msgs,
            "max_age_seconds": self.max_age_seconds,
            "duplicate_window_seconds": self.duplicate_window_seconds,
            "max_deliver": self.max_deliver,
            "ack_wait_seconds": self.ack_wait_seconds,
            "nak_delay_seconds": self.nak_delay_seconds,
            "max_ack_pending": self.max_ack_pending,
            "publish_timeout_seconds": self.publish_timeout_seconds,
            "command_max_bytes": self.command_max_bytes,
            "outbox_max_pending": self.outbox_max_pending,
            "enabled": self.enabled,
        }
        # Presence only: a URL can carry credentials and is never echoed, not
        # even its host, so no evidence artifact can leak an internal address.
        summary["url"] = "configured" if self.url else None
        return summary

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        return f"JetStreamConfig({self.redacted()!r})"


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #


class TransportError(RuntimeError):
    """Base class for transport failures with a safe, category-level message."""


class TransportNotReadyError(TransportError):
    """A transport operation was attempted before :meth:`connect`."""


class TransportConfigError(TransportError):
    """The broker's declared stream/consumer contract differs from ours.

    Fail closed: keeping a stream whose ``MaxMsgs``/``MaxAge``/``MaxDeliver``
    differ from the configured contract would silently change retention and
    redelivery semantics.
    """


class PublisherConflictError(TransportError):
    """Two outbox consumers would be active in one process (H1).

    Raised by :func:`assert_single_active_consumer`, which readiness consults:
    the legacy facade dispatcher and the JetStream command publisher must never
    be active together (protocol-v1 section 2, schema-design section 5.3).
    """


class CommandPayloadError(TransportError):
    """A claimed publish intent cannot become a valid ``stt.command`` message."""


# --------------------------------------------------------------------------- #
# Publish outcome classification
# --------------------------------------------------------------------------- #

#: A puback confirmed this publish. The outbox row is retired and the command
#: becomes ``sent``.
PUBLISHED = "published"
#: The broker recognised ``Nats-Msg-Id`` and refused to store a second copy -
#: the normal outcome of a retry whose first attempt actually landed.
DUPLICATE = "duplicate"
#: The puback is unknown (timeout, dropped connection, no responders). The
#: command **must** be republished with the same ``command_id``.
RETRY = "retry"
#: The broker refused the message because a stream limit was reached
#: (``discard=NEW``). Observable backpressure; nothing is dropped.
CAPACITY = "capacity"
#: No Job to publish for, or the Job moved on - the intent is retired without
#: publishing.
SKIPPED = "skipped"
#: The publish intent is not a usable ``stt.command``; retired with a safe
#: reason. Defensive: ``accept_command`` builds this payload from a fixed
#: schema, so reaching it means a caller wrote the outbox row by hand.
INVALID = "invalid"

PUBLISH_STATUSES = frozenset({PUBLISHED, DUPLICATE, RETRY, CAPACITY, SKIPPED, INVALID})

#: JetStream error codes that mean "capacity/resource limit reached". 10077 is
#: ``JSInsufficientResourcesErr``; the text fallbacks cover a server that
#: reports a limit refusal under a different code.
_CAPACITY_ERR_CODES = frozenset({10077})
_CAPACITY_TOKENS = (
    "insufficient storage",
    "insufficient resources",
    "maximum messages",
    "maximum bytes",
    "maximum message size",
    "resource limits",
    "storage limit",
    "message size exceeds",
)


def _error_text(exc: BaseException) -> str:
    """Lower-cased, length-bounded error text used only for classification.

    The result is never logged: classification reasons are chosen from fixed
    tokens, so a broker message can never smuggle a path or URL into a log line.
    """
    try:
        return str(exc).lower()[:200]
    except Exception:  # pragma: no cover - defensive
        return ""


@dataclass(frozen=True)
class PublishOutcome:
    """What one publish attempt means for the outbox row."""

    status: str
    error_class: str | None = None
    retryable: bool = False

    def __post_init__(self) -> None:
        if self.status not in PUBLISH_STATUSES:
            raise ValueError(f"unknown publish status: {self.status!r}")


def classify_publish_error(exc: BaseException) -> PublishOutcome:
    """Map a broker/client failure onto an observable publish outcome.

    The mapping is deliberately conservative: anything not positively
    identified as a capacity refusal becomes :data:`RETRY`, so an unrecognised
    failure keeps the command retryable rather than terminally retiring it.
    "Never silently drop a pending task" is a property of this default.

    ``error_class`` values are a closed vocabulary safe to log and to store in
    ``outbox.last_error``: no exception text, no URL, no payload.
    """
    if isinstance(exc, CommandPayloadError):
        return PublishOutcome(INVALID, "command_payload_invalid", retryable=False)
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return PublishOutcome(RETRY, "puback_timeout", retryable=True)
    if isinstance(exc, NoRespondersError):
        return PublishOutcome(RETRY, "no_responders", retryable=True)
    if isinstance(exc, NoServersError):
        return PublishOutcome(RETRY, "broker_unavailable", retryable=True)
    if isinstance(exc, (ConnectionClosedError, ConnectionDrainingError, ConnectionReconnectingError)):
        return PublishOutcome(RETRY, "connection_lost", retryable=True)
    if isinstance(exc, TransportNotReadyError):
        return PublishOutcome(RETRY, "broker_unavailable", retryable=True)
    if isinstance(exc, NoStreamResponseError):
        return PublishOutcome(RETRY, "stream_unavailable", retryable=True)
    if isinstance(exc, NotFoundError):
        return PublishOutcome(RETRY, "stream_missing", retryable=True)
    if isinstance(exc, ServiceUnavailableError):
        return PublishOutcome(CAPACITY, "broker_pressure", retryable=True)
    if isinstance(exc, APIError):
        code = getattr(exc, "err_code", None) or getattr(exc, "code", None)
        text = _error_text(exc)
        if code in _CAPACITY_ERR_CODES or any(token in text for token in _CAPACITY_TOKENS):
            return PublishOutcome(CAPACITY, "capacity_rejected", retryable=True)
        if isinstance(exc, BadRequestError):
            # A malformed request is a caller defect, but the payload was
            # already validated locally; treat it as retryable-unknown so the
            # command is never dropped on an unmodelled broker error.
            return PublishOutcome(RETRY, "broker_rejected", retryable=True)
        return PublishOutcome(RETRY, "broker_error", retryable=True)
    return PublishOutcome(RETRY, "unexpected_error", retryable=True)


# --------------------------------------------------------------------------- #
# Safe logging and metrics
# --------------------------------------------------------------------------- #

#: The complete set of field names a JetStream log line may carry. Everything
#: else is dropped by :func:`redact_fields`; the list contains identifiers,
#: states, counts, hashes, durations and error categories only - never a URL, a
#: token, a payload body or a private path.
SAFE_LOG_FIELDS = frozenset(
    {
        "event",
        "stream",
        "consumer",
        "subject",
        "command_id",
        "job_id",
        "outbox_id",
        "attempt_id",
        "status",
        "state",
        "reason",
        "error_class",
        "kind",
        "count",
        "delivery_count",
        "max_deliver",
        "attempts",
        "bytes",
        "hash",
        "elapsed_ms",
        "retry_in_seconds",
        "sequence",
    }
)

#: Values longer than this are replaced by a hash: a safe-name field must never
#: become a smuggling route for a body or a URL.
_MAX_SAFE_VALUE_CHARS = 64

_URL_MARKERS = ("://", "@", "nats://", "tls://")


def redact_fields(fields: Mapping[str, Any]) -> dict[str, Any]:
    """Filter a field mapping down to the safe, loggable subset.

    Rules, in order:

    1. a name outside :data:`SAFE_LOG_FIELDS` is dropped;
    2. a ``str`` that looks like a URL / credential-bearing value is replaced by
       ``"<redacted:url>"``;
    3. a ``str`` longer than :data:`_MAX_SAFE_VALUE_CHARS` is replaced by
       ``"<redacted:long>"``;
    4. ``bytes`` become ``"sha256:<12 hex>"``, never the bytes themselves;
    5. any other non-scalar becomes its type name.

    The function is total: it never raises, so logging can never fail a publish.
    """
    safe: dict[str, Any] = {}
    for name, value in fields.items():
        if name not in SAFE_LOG_FIELDS:
            continue
        if isinstance(value, str):
            lowered = value.lower()
            if any(marker in lowered for marker in _URL_MARKERS):
                safe[name] = "<redacted:url>"
            elif len(value) > _MAX_SAFE_VALUE_CHARS:
                safe[name] = "<redacted:long>"
            else:
                safe[name] = value
        elif isinstance(value, (bytes, bytearray)):
            safe[name] = "sha256:" + hashlib.sha256(bytes(value)).hexdigest()[:12]
        elif value is None or isinstance(value, (int, float, bool)):
            safe[name] = value
        else:
            safe[name] = f"<{type(value).__name__}>"
    return safe


class SafeLogger:
    """Logger wrapper that can only emit :func:`redact_fields`-approved data."""

    __slots__ = ("_logger",)

    def __init__(self, target: logging.Logger | None = None) -> None:
        self._logger = target if target is not None else logger

    def _emit(self, level: int, event: str, fields: Mapping[str, Any]) -> None:
        payload = redact_fields({**fields, "event": event})
        rendered = " ".join(f"{name}={value}" for name, value in payload.items())
        self._logger.log(level, "%s", rendered)

    def debug(self, event: str, **fields: Any) -> None:
        self._emit(logging.DEBUG, event, fields)

    def info(self, event: str, **fields: Any) -> None:
        self._emit(logging.INFO, event, fields)

    def warning(self, event: str, **fields: Any) -> None:
        self._emit(logging.WARNING, event, fields)

    def error(self, event: str, **fields: Any) -> None:
        self._emit(logging.ERROR, event, fields)


@dataclass
class TransportMetrics:
    """Counters only - no ids, no labels derived from data.

    Every counter is a plain integer so a metrics scrape cannot leak a command
    id, a payload or a URL through a label.
    """

    published: int = 0
    duplicates: int = 0
    retried: int = 0
    capacity_rejected: int = 0
    invalid: int = 0
    skipped: int = 0
    paused: int = 0
    exhausted_settled: int = 0
    exhaustion_ignored: int = 0
    acked: int = 0
    naked: int = 0
    renewed: int = 0
    held: int = 0
    fetched: int = 0

    def snapshot(self) -> dict[str, int]:
        return {
            "published": self.published,
            "duplicates": self.duplicates,
            "retried": self.retried,
            "capacity_rejected": self.capacity_rejected,
            "invalid": self.invalid,
            "skipped": self.skipped,
            "paused": self.paused,
            "exhausted_settled": self.exhausted_settled,
            "exhaustion_ignored": self.exhaustion_ignored,
            "acked": self.acked,
            "naked": self.naked,
            "renewed": self.renewed,
            "held": self.held,
            "fetched": self.fetched,
        }


# --------------------------------------------------------------------------- #
# Delivery wrapper: the J4-facing shape of one broker delivery
# --------------------------------------------------------------------------- #


@runtime_checkable
class DeliveryHandle(Protocol):
    """The broker operations a delivery supports.

    Separated from :class:`Delivery` so a fake transport can hand J4 (and the
    unit tests here) the same object shape without a broker, while the real
    implementation forwards to the ``nats-py`` message.
    """

    async def ack(self) -> None: ...

    async def nak(self, delay: float | None = None) -> None: ...

    async def in_progress(self) -> None: ...


@dataclass(frozen=True)
class Delivery:
    """One delivered ``stt.command`` plus the broker facts ``begin`` requires.

    ``delivery_count`` and ``redelivered`` are **required** begin inputs
    (protocol-v1 section 4); they come from the broker, not from the payload,
    so a command body can never assert its own delivery facts.
    """

    command_id: str
    payload: bytes
    stream: str
    consumer: str
    delivery_count: int
    redelivered: bool
    handle: DeliveryHandle = field(repr=False, default=None)  # type: ignore[assignment]

    @property
    def payload_bytes(self) -> int:
        return len(self.payload)

    @property
    def payload_hash(self) -> str:
        return hashlib.sha256(self.payload).hexdigest()

    def facts(self) -> dict[str, Any]:
        """The ``broker`` object of a ``begin`` request (protocol-v1 section 4)."""
        return {
            "stream": self.stream,
            "consumer": self.consumer,
            "delivery_count": self.delivery_count,
            "redelivered": self.redelivered,
        }

    async def ack(self) -> None:
        if self.handle is not None:
            await self.handle.ack()

    async def nak(self, delay: float | None = None) -> None:
        if self.handle is not None:
            await self.handle.nak(delay)

    async def renew(self) -> None:
        """Extend the broker ACK-wait window for this delivery (in-progress)."""
        if self.handle is not None:
            await self.handle.in_progress()


def delivery_facts(message: Msg) -> tuple[int, bool]:
    """``(delivery_count, redelivered)`` from a JetStream message's metadata.

    ``redelivered`` is ``delivery_count > 1``: JetStream's own definition of a
    redelivery, and the value protocol-v1 section 4 requires at ``begin``.
    """
    meta = message.metadata
    count = int(getattr(meta, "num_delivered", 1) or 1)
    return count, count > 1


class _NatsDeliveryHandle:
    """``DeliveryHandle`` over a ``nats-py`` message."""

    __slots__ = ("_message",)

    def __init__(self, message: Msg) -> None:
        self._message = message

    async def ack(self) -> None:
        await self._message.ack()

    async def nak(self, delay: float | None = None) -> None:
        await self._message.nak(delay=delay)

    async def in_progress(self) -> None:
        await self._message.in_progress()


# --------------------------------------------------------------------------- #
# Transport seam
# --------------------------------------------------------------------------- #


@runtime_checkable
class TaskTransport(Protocol):
    """The broker operations the publisher, consumer and monitor depend on.

    A Protocol - not an abstraction layer for its own sake: it is the seam the
    unit tests replace with an in-memory fake, while the real-broker gate always
    exercises :class:`NatsTaskTransport`. The exhaustive broker behaviours
    (dedup window, restart durability, ack-wait redelivery, capacity refusal)
    are only ever claimed for the real implementation.
    """

    async def connect(self) -> None: ...

    async def close(self) -> None: ...

    async def ensure_stream(self) -> dict[str, Any]: ...

    async def ensure_consumer(self) -> dict[str, Any]: ...

    async def stream_state(self) -> dict[str, Any]: ...

    async def publish_command(
        self, *, command_id: str, payload: bytes
    ) -> PublishOutcome: ...

    async def get_message(self, sequence: int) -> bytes | None: ...


class NatsTaskTransport:
    """``nats-py`` 2.15 implementation of the task transport.

    Connection handling: one client, explicit connect timeout, bounded
    reconnect attempts and callback-based reconnect observation. The callbacks
    log a category only - a NATS connect error can contain the server URL, so
    the exception object is never formatted.
    """

    def __init__(
        self,
        config: JetStreamConfig,
        *,
        safe_logger: SafeLogger | None = None,
        metrics: TransportMetrics | None = None,
    ) -> None:
        self._config = config
        self._log = safe_logger or SafeLogger()
        self.metrics = metrics if metrics is not None else TransportMetrics()
        self._client: Any = None
        self._jsm: Any = None
        self._js: Any = None

    @property
    def config(self) -> JetStreamConfig:
        return self._config

    @property
    def connected(self) -> bool:
        return bool(self._client is not None and not self._client.is_closed)

    # -- lifecycle ---------------------------------------------------------- #

    async def connect(self) -> None:
        """Open the connection with reconnect enabled and bounded retries."""
        if self.connected:
            return
        cfg = self._config
        started = time.monotonic()
        try:
            self._client = await nats.connect(
                servers=[cfg.url],
                name="stt-hub-server",
                connect_timeout=cfg.connect_timeout_seconds,
                allow_reconnect=True,
                # A bounded reconnect window inside the client, plus an
                # on-demand reconnect in `CommandPublisher._probe_pressure`:
                # the client must not spin forever on a dead broker (start-up
                # has to be able to fail), and it must not permanently give up
                # either (a sibling container restarting must heal).
                max_reconnect_attempts=int(cfg.max_reconnect_attempts),
                reconnect_time_wait=float(cfg.reconnect_time_wait_seconds),
                error_cb=self._on_error,
                disconnected_cb=self._on_disconnected,
                reconnected_cb=self._on_reconnected,
                closed_cb=self._on_closed,
            )
        except Exception as exc:
            self._log.warning(
                "transport_connect_failed",
                error_class=type(exc).__name__,
                elapsed_ms=int((time.monotonic() - started) * 1000),
            )
            raise
        self._jsm = self._client.jetstream()
        self._js = self._jsm
        self._log.info(
            "transport_connected",
            stream=cfg.stream,
            consumer=cfg.consumer,
            elapsed_ms=int((time.monotonic() - started) * 1000),
        )

    async def close(self) -> None:
        client, self._client = self._client, None
        self._jsm = None
        self._js = None
        if client is None:
            return
        try:
            await client.close()
        except Exception as exc:  # pragma: no cover - defensive
            self._log.warning("transport_close_failed", error_class=type(exc).__name__)

    # -- callbacks ---------------------------------------------------------- #

    async def _on_error(self, exc: BaseException) -> None:
        # nats-py 2.15 requires every connection callback to be a coroutine
        # function, so this is `async` even though it never awaits.
        self._log.warning("transport_error", error_class=type(exc).__name__)

    async def _on_disconnected(self) -> None:
        self._log.warning("transport_disconnected", status="disconnected")

    async def _on_reconnected(self) -> None:
        self._log.info("transport_reconnected", status="connected")

    async def _on_closed(self) -> None:
        self._log.info("transport_closed", status="closed")

    # -- contract ----------------------------------------------------------- #

    def _require_manager(self) -> Any:
        if self._jsm is None:
            raise TransportNotReadyError("transport is not connected")
        return self._jsm

    def _stream_config(self) -> Any:
        cfg = self._config
        return js_api.StreamConfig(
            name=cfg.stream,
            subjects=[cfg.subject],
            storage=js_api.StorageType.FILE,
            retention=js_api.RetentionPolicy.LIMITS,
            # Refuse the *new* message at the limit instead of discarding the
            # oldest pending task (PRD section 8): capacity pressure is
            # observable backpressure, never silent loss of queued work.
            discard=js_api.DiscardPolicy.NEW,
            max_msgs=cfg.max_msgs,
            max_bytes=cfg.max_bytes,
            max_age=cfg.max_age_seconds,
            duplicate_window=cfg.duplicate_window_seconds,
            num_replicas=1,
        )

    def _consumer_config(self) -> Any:
        cfg = self._config
        return js_api.ConsumerConfig(
            durable_name=cfg.consumer,
            name=cfg.consumer,
            deliver_policy=js_api.DeliverPolicy.ALL,
            ack_policy=js_api.AckPolicy.EXPLICIT,
            ack_wait=cfg.ack_wait_seconds,
            max_deliver=cfg.max_deliver,
            max_ack_pending=cfg.max_ack_pending,
            filter_subject=cfg.subject,
            # No backoff list: NAK delay is chosen per delivery by the Worker
            # (protocol-v1 section 6), which is what makes "transient -> NAK +
            # delay" and "stale -> do not ACK" different actions.
            replay_policy=js_api.ReplayPolicy.INSTANT,
        )

    async def ensure_stream(self) -> dict[str, Any]:
        """Declare the task stream; fail closed on a mismatched existing one."""
        jsm = self._require_manager()
        cfg = self._config
        try:
            info = await jsm.stream_info(cfg.stream)
        except NotFoundError:
            await jsm.add_stream(config=self._stream_config())
            info = await jsm.stream_info(cfg.stream)
            self._log.info("stream_created", stream=cfg.stream, status="created")
        else:
            self._verify_stream(info)
        return _stream_summary(info)

    def _verify_stream(self, info: Any) -> None:
        """Compare the broker's declaration against ours, field by field.

        A mismatch is a refusal, not a warning: ``MaxMsgs``/``MaxBytes`` govern
        whether capacity is an observable refusal or silent loss, ``MaxAge``
        governs the offline-recovery window PRD section 8 requires, and
        ``discard`` decides which of the two it is.
        """
        cfg = self._config
        actual = info.config

        def normalized(value: Any) -> Any:
            return getattr(value, "value", value)

        expected = {
            "max_msgs": cfg.max_msgs,
            "max_bytes": cfg.max_bytes,
            "max_age": cfg.max_age_seconds,
            "discard": js_api.DiscardPolicy.NEW.value,
        }
        for name, want in expected.items():
            got = normalized(getattr(actual, name, None))
            if name == "max_age":
                # The server reports seconds as a float; compare numerically.
                if got is None or abs(float(got) - float(want)) > 1e-6:
                    raise TransportConfigError(
                        f"stream {cfg.stream!r} declares max_age={got!r}s but this"
                        f" deployment configures {want!r}s"
                    )
                continue
            if got != want:
                raise TransportConfigError(
                    f"stream {cfg.stream!r} declares {name}={got!r} but this"
                    f" deployment configures {want!r}"
                )
        subjects = tuple(getattr(actual, "subjects", ()) or ())
        if subjects and cfg.subject not in subjects:
            raise TransportConfigError(
                f"stream {cfg.stream!r} does not serve subject {cfg.subject!r}"
            )

    async def ensure_consumer(self) -> dict[str, Any]:
        """Declare the single durable pull consumer; fail closed on mismatch."""
        jsm = self._require_manager()
        cfg = self._config
        try:
            info = await jsm.consumer_info(cfg.stream, cfg.consumer)
        except NotFoundError:
            await jsm.add_consumer(cfg.stream, config=self._consumer_config())
            info = await jsm.consumer_info(cfg.stream, cfg.consumer)
            self._log.info(
                "consumer_created",
                stream=cfg.stream,
                consumer=cfg.consumer,
                status="created",
            )
        else:
            self._verify_consumer(info)
        return _consumer_summary(info)

    def _verify_consumer(self, info: Any) -> None:
        cfg = self._config
        actual = info.config
        expected = {
            "max_deliver": cfg.max_deliver,
            "max_ack_pending": cfg.max_ack_pending,
        }
        for name, want in expected.items():
            got = getattr(actual, name, None)
            if got != want:
                raise TransportConfigError(
                    f"consumer {cfg.consumer!r} declares {name}={got!r} but this"
                    f" deployment configures {want!r}"
                )
        ack_wait = getattr(actual, "ack_wait", None)
        if ack_wait is not None and float(ack_wait) != float(cfg.ack_wait_seconds):
            raise TransportConfigError(
                f"consumer {cfg.consumer!r} declares ack_wait={ack_wait!r}s but this"
                f" deployment configures {cfg.ack_wait_seconds!r}s"
            )
        filter_subject = getattr(actual, "filter_subject", None)
        if filter_subject and filter_subject != cfg.subject:
            raise TransportConfigError(
                f"consumer {cfg.consumer!r} filters {filter_subject!r}, not"
                f" {cfg.subject!r}"
            )

    async def stream_state(self) -> dict[str, Any]:
        jsm = self._require_manager()
        info = await jsm.stream_info(self._config.stream)
        return _stream_summary(info)

    async def consumer_state(self) -> dict[str, Any]:
        jsm = self._require_manager()
        info = await jsm.consumer_info(self._config.stream, self._config.consumer)
        return _consumer_summary(info)

    # -- publish ------------------------------------------------------------ #

    async def publish_command(
        self, *, command_id: str, payload: bytes
    ) -> PublishOutcome:
        """Publish one command and report whether its puback is confirmed.

        The message id is the stable ``command_id`` (C02). Nothing here decides
        whether to retry: the caller keeps the outbox row retryable on
        :data:`RETRY`/:data:`CAPACITY` and republishes the same id.
        """
        if self._js is None:
            raise TransportNotReadyError("transport is not connected")
        cfg = self._config
        headers = {js_api.Header.MSG_ID.value: command_id}
        started = time.monotonic()
        try:
            ack = await self._js.publish(
                cfg.subject,
                payload,
                timeout=cfg.publish_timeout_seconds,
                stream=cfg.stream,
                headers=headers,
            )
        except Exception as exc:
            outcome = classify_publish_error(exc)
            self._log.warning(
                "publish_failed",
                command_id=command_id,
                status=outcome.status,
                error_class=outcome.error_class,
                bytes=len(payload),
                elapsed_ms=int((time.monotonic() - started) * 1000),
            )
            return outcome
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if getattr(ack, "duplicate", False):
            self._log.info(
                "publish_deduped",
                command_id=command_id,
                status=DUPLICATE,
                sequence=getattr(ack, "seq", None),
                elapsed_ms=elapsed_ms,
            )
            return PublishOutcome(DUPLICATE, "broker_dedup_window")
        self._log.info(
            "publish_ok",
            command_id=command_id,
            status=PUBLISHED,
            sequence=getattr(ack, "seq", None),
            elapsed_ms=elapsed_ms,
        )
        return PublishOutcome(PUBLISHED)

    # -- recovery ----------------------------------------------------------- #

    async def get_message(self, sequence: int) -> bytes | None:
        """Fetch a stored message body by stream sequence (bounded, one read).

        Used only by the exhaustion monitor to read back the ``command_id`` of
        the sequence an advisory names. It returns bytes and never returns the
        broker's headers, so no header value can reach a caller that logs.
        """
        if self._jsm is None:
            raise TransportNotReadyError("transport is not connected")
        try:
            message = await self._jsm.get_msg(self._config.stream, sequence)
        except NotFoundError:
            return None
        except APIError:
            return None
        return bytes(message.data)

    async def get_message_command_id(self, sequence: int) -> str | None:
        """Read the ``command_id`` of a stored message (header first, body second)."""
        if self._jsm is None:
            raise TransportNotReadyError("transport is not connected")
        try:
            message = await self._jsm.get_msg(self._config.stream, sequence)
        except (NotFoundError, APIError):
            return None
        header = getattr(message, "header", None)
        if header is not None:
            msg_id = header.get(js_api.Header.MSG_ID.value)
            if isinstance(msg_id, str) and msg_id:
                return msg_id
        return _command_id_from_payload(bytes(message.data))

    # -- consumer ----------------------------------------------------------- #

    async def pull_subscription(self) -> Any:
        """Bind a pull subscription to the already-declared durable consumer.

        ``pull_subscribe`` with an existing ``durable`` binds rather than
        creates; ``ensure_consumer`` is what declares the contract, so the two
        cannot disagree about consumer settings.
        """
        if self._js is None:
            raise TransportNotReadyError("transport is not connected")
        cfg = self._config
        return await self._js.pull_subscribe(
            cfg.subject, durable=cfg.consumer, stream=cfg.stream
        )

    async def subscribe_max_deliver_advisories(self) -> Any:
        """Subscribe to this consumer's ``MAX_DELIVERIES`` advisory.

        A plain core-NATS subscription on the broker's advisory subject - not a
        second stream, not a DLQ and not a queue: nothing is published to it by
        this Server, and the only thing a subscriber may do with an advisory is
        hand it to :class:`ExhaustionMonitor`, whose sole write is the durable
        terminal settlement.
        """
        if self._client is None:
            raise TransportNotReadyError("transport is not connected")
        cfg = self._config
        subject = f"{MAX_DELIVER_ADVISORY_SUBJECT}.{cfg.stream}.{cfg.consumer}"
        return await self._client.subscribe(subject)


def _stream_summary(info: Any) -> dict[str, Any]:
    state = getattr(info, "state", None)
    return {
        "stream": getattr(info, "config", None) and info.config.name,
        "messages": int(getattr(state, "messages", 0) or 0),
        "bytes": int(getattr(state, "bytes", 0) or 0),
        "consumer_count": int(getattr(state, "consumer_count", 0) or 0),
        "first_seq": int(getattr(state, "first_seq", 0) or 0),
        "last_seq": int(getattr(state, "last_seq", 0) or 0),
    }


def _consumer_summary(info: Any) -> dict[str, Any]:
    return {
        "stream": getattr(info, "stream_name", None),
        "consumer": getattr(info, "name", None),
        "num_pending": int(getattr(info, "num_pending", 0) or 0),
        "num_ack_pending": int(getattr(info, "num_ack_pending", 0) or 0),
        "num_redelivered": int(getattr(info, "num_redelivered", 0) or 0),
        "num_waiting": int(getattr(info, "num_waiting", 0) or 0),
    }


def _command_id_from_payload(payload: bytes) -> str | None:
    try:
        body = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(body, dict):
        return None
    value = body.get("command_id")
    return value if isinstance(value, str) and value else None


# --------------------------------------------------------------------------- #
# Publisher
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class PublishRecord:
    """The outcome of one claimed publish intent (safe to log verbatim)."""

    outbox_id: str
    command_id: str
    job_id: str
    status: str
    error_class: str | None = None


class CommandPublisher:
    """Publish due ``kind='command'`` outbox rows to the task stream (C02/B04).

    The publisher is the *only* new consumer of the outbox and, since the J5
    cutover, it is the one the production entrypoint runs. Every method is a
    short store transaction around one broker operation, so no store lock is
    ever held across the network.
    """

    def __init__(
        self,
        database: store.Database,
        transport: TaskTransport,
        config: JetStreamConfig,
        *,
        safe_logger: SafeLogger | None = None,
        metrics: TransportMetrics | None = None,
    ) -> None:
        self._database = database
        self._transport = transport
        self._config = config
        self._log = safe_logger or SafeLogger()
        self.metrics = metrics if metrics is not None else TransportMetrics()

    @property
    def config(self) -> JetStreamConfig:
        return self._config

    async def start(self) -> dict[str, Any]:
        """Connect and declare the stream/consumer contract."""
        await self._transport.connect()
        stream = await self._transport.ensure_stream()
        consumer = await self._transport.ensure_consumer()
        return {"stream": stream, "consumer": consumer}

    async def aclose(self) -> None:
        await self._transport.close()

    # -- observations (no writes) ------------------------------------------- #

    def outbox_pressure(self) -> dict[str, Any]:
        """Bounded-backlog observation for readiness and the J5 create path.

        The publisher itself never *stops* draining because the backlog is
        large - that would deadlock. This is the number a create path consults
        to refuse new work (``under_limit=False``) while the publisher keeps
        retiring what is already queued.
        """
        pending = self._database.count_outbox(status=store.OUTBOX_PENDING, kind="command")
        return {
            "pending": pending,
            "limit": self._config.outbox_max_pending,
            "under_limit": pending < self._config.outbox_max_pending,
        }

    async def stream_pressure(self) -> dict[str, Any]:
        """Whether the broker stream is at a declared limit (a refusal, not a loss)."""
        state = await self._transport.stream_state()
        at_capacity = (
            state.get("messages", 0) >= self._config.max_msgs
            or state.get("bytes", 0) >= self._config.max_bytes
        )
        return {"at_capacity": at_capacity, **state}

    # -- the publish pass --------------------------------------------------- #

    async def publish_due(
        self, *, now: float | None = None, limit: int | None = None
    ) -> list[PublishRecord]:
        """One publish pass: claim, publish, account.

        Publish **before** puback accounting, always. A crash between the
        broker's puback and :meth:`record_publish_ack` leaves the row
        retryable, and the retry republishes the same ``command_id`` - which is
        exactly the C02 "same ID on retry" behaviour, with broker dedup as an
        optimisation rather than a correctness argument.
        """
        moment = time.time() if now is None else float(now)
        batch = self._config.publish_batch if limit is None else int(limit)
        pressure = await self._probe_pressure()
        if pressure is not None and pressure["at_capacity"]:
            # Observable backpressure: claim nothing, retire nothing. The old
            # pending commands stay exactly where they are.
            self.metrics.paused += 1
            self._log.warning(
                "publish_paused",
                status="capacity_pressure",
                count=pressure.get("messages", 0),
                bytes=pressure.get("bytes", 0),
            )
            return []

        rows = self._database.claim_due_outbox(now=moment, limit=batch, kind="command")
        records: list[PublishRecord] = []
        for row in rows:
            records.append(await self._publish_one(row, moment=moment))
        return records

    async def _probe_pressure(self) -> dict[str, Any] | None:
        """(Re)connect and read the stream's capacity, or ``None`` if unknown.

        An unreachable broker is **not** a reason to stop claiming: the claims
        are what carry the per-command retry bookkeeping (`outbox.attempts`,
        `last_error`, the bounded backoff), and a probe that returned "paused"
        would leave every pending command with no evidence that the publisher
        tried. So a failed probe logs a category and returns ``None``, and the
        per-row publish then fails into :data:`RETRY` - which is exactly the
        "bounded buffer while the broker is unreachable" behaviour of C02.
        """
        try:
            # Idempotent when already connected; this is also the reconnect path
            # for a client that gave up during a long broker outage.
            await self._transport.connect()
            return await self.stream_pressure()
        except Exception as exc:
            outcome = classify_publish_error(exc)
            self._log.warning(
                "publish_probe_failed",
                status="degraded",
                error_class=outcome.error_class,
            )
            return None

    async def _publish_one(self, row: Mapping[str, Any], *, moment: float) -> PublishRecord:
        outbox_id = str(row.get("id"))
        job_id = str(row.get("job_id"))
        command_id = str(row.get("command_id") or "")
        attempts = int(row.get("attempts") or 0)

        try:
            payload = self._validate_intent(row)
        except CommandPayloadError as exc:
            # Never publishable: retire the *publish intent* with a safe reason.
            # No canonical write happens here - "the broker refused this
            # command" is not a Job outcome, so inventing one would be a new
            # semantics decision that belongs to the internal fail route (J4).
            self._database.fail_outbox(outbox_id, "command_payload_invalid", None)
            self.metrics.invalid += 1
            self._log.error(
                "publish_intent_invalid",
                outbox_id=outbox_id,
                command_id=command_id or None,
                job_id=job_id,
                status=INVALID,
                error_class=str(exc) or "command_payload_invalid",
            )
            return PublishRecord(outbox_id, command_id, job_id, INVALID, "command_payload_invalid")

        if not self._mark_submitting(job_id):
            # The Job moved on (cancelled, already terminal, or moved by another
            # writer). Retire the intent when the command is already settled;
            # otherwise leave it retryable instead of stranding it in
            # `processing`. Never publish, and never resurrect the Job.
            error_class = self._retire_unpublishable(outbox_id, command_id, moment)
            self.metrics.skipped += 1
            self._log.info(
                "publish_skipped",
                outbox_id=outbox_id,
                command_id=command_id,
                job_id=job_id,
                status=SKIPPED,
                reason=error_class,
            )
            return PublishRecord(outbox_id, command_id, job_id, SKIPPED, error_class)

        outcome = await self._transport.publish_command(
            command_id=command_id, payload=payload
        )
        if outcome.status in (PUBLISHED, DUPLICATE):
            ack = exec_store.record_publish_ack(
                self._database, command_id=command_id, outbox_id=outbox_id
            )
            if outcome.status == PUBLISHED:
                self.metrics.published += 1
            else:
                self.metrics.duplicates += 1
            self._log.info(
                "publish_accounted",
                outbox_id=outbox_id,
                command_id=command_id,
                job_id=job_id,
                status=outcome.status,
                state=ack.command_state,
                attempts=attempts + 1,
            )
            return PublishRecord(outbox_id, command_id, job_id, outcome.status, outcome.error_class)

        retry_at = moment + self._backoff(attempts)
        self._database.fail_outbox(
            outbox_id,
            outcome.error_class or "publish_uncertain",
            retry_at,
        )
        if outcome.status == CAPACITY:
            self.metrics.capacity_rejected += 1
        else:
            self.metrics.retried += 1
        self._log.warning(
            "publish_deferred",
            outbox_id=outbox_id,
            command_id=command_id,
            job_id=job_id,
            status=outcome.status,
            error_class=outcome.error_class,
            attempts=attempts + 1,
            retry_in_seconds=round(retry_at - moment, 3),
            bytes=len(payload),
        )
        return PublishRecord(outbox_id, command_id, job_id, outcome.status, outcome.error_class)

    def _backoff(self, attempts: int) -> float:
        delay = self._config.retry_backoff_seconds * (2 ** max(0, min(attempts, 16)))
        return min(delay, self._config.retry_backoff_max_seconds)

    def _retire_unpublishable(
        self, outbox_id: str, command_id: str, moment: float
    ) -> str:
        """Resolve a claimed row whose Job cannot be published for.

        The command's own state decides: already terminal -> the publish intent
        is retired (``done``), because there is nothing left to deliver;
        otherwise the row goes back to ``pending`` with a bounded backoff, so a
        claimed intent is never silently stranded in ``processing``. Returns the
        safe reason token.
        """
        command = self._database._read(
            lambda connection: exec_store.get_command(connection, command_id)
        )
        if command is not None and str(command["state"]) in exec_store.COMMAND_TERMINAL_STATES:
            self._database.complete_outbox(outbox_id)
            return "command_terminal"
        self._database.fail_outbox(
            outbox_id, "job_not_publishable", moment + self._config.retry_backoff_max_seconds
        )
        return "job_not_publishable"

    def _mark_submitting(self, job_id: str) -> bool:
        """``queued -> submitting`` before publishing (schema-design 4.3).

        Guarded by ``expected_status``: a cancelled or otherwise moved Job is
        never dragged back into publication. A Job that is **already**
        ``submitting`` is publishable, because that is exactly the state a
        previous publish attempt left behind - without this, an uncertain puback
        could never be retried, which would break C02's "republish the same
        command_id" rule. ``False`` means "do not publish", never "the Job is
        broken".

        The legacy ``record_submit_started`` is deliberately not called: the new
        plane never writes ``jobs.dispatch_attempts`` (schema-design section 6).
        """
        job = self._database.get_job(job_id)
        if job is None:
            return False
        status = job["status"]
        if status == "submitting":
            return True
        if status != "queued":
            return False
        try:
            self._database.set_status(
                job_id, "submitting", expected_status="queued", retire_outbox=False
            )
        except store.InvalidTransitionError:
            # Lost the race to a cancel/terminal write: do not publish.
            return False
        except store.JobNotFoundError:
            return False
        return True

    def _validate_intent(self, row: Mapping[str, Any]) -> bytes:
        """Turn a claimed outbox row into the exact bytes to publish.

        The row's ``payload_json`` is the immutable ``stt.command`` body
        (schema-design section 3.3); this validates it against the frozen wire
        shape and the message budget before a byte reaches the broker. The
        message never contains audio, transcript text, a private path, a
        presigned URL or a token (protocol-v1 section 2).
        """
        command_id = row.get("command_id")
        if not isinstance(command_id, str) or not command_id:
            raise CommandPayloadError("command_id_missing")
        raw = row.get("payload_json")
        if not isinstance(raw, str) or not raw:
            raise CommandPayloadError("payload_missing")
        encoded = raw.encode("utf-8")
        if len(encoded) > self._config.command_max_bytes:
            raise CommandPayloadError("command_payload_oversize")
        try:
            body = json.loads(raw)
        except (TypeError, ValueError):
            raise CommandPayloadError("command_payload_unparsable") from None
        if not isinstance(body, dict):
            raise CommandPayloadError("command_payload_unparsable")
        if body.get("schema") != exec_store.COMMAND_SCHEMA:
            raise CommandPayloadError("command_schema_mismatch")
        if body.get("protocol_version") != exec_store.PROTOCOL_VERSION:
            raise CommandPayloadError("protocol_version_mismatch")
        if body.get("command_id") != command_id:
            raise CommandPayloadError("command_id_mismatch")
        if body.get("job_id") != row.get("job_id"):
            raise CommandPayloadError("command_job_mismatch")
        if body.get("source_type") not in SOURCE_TYPES:
            raise CommandPayloadError("source_type_unknown")
        return encoded


# --------------------------------------------------------------------------- #
# Consumer primitives (J4) and the protocol-v1 section 6 action table
# --------------------------------------------------------------------------- #

#: Broker actions a Worker may take after an internal response. The names are
#: the vocabulary of protocol-v1 section 6; J4 maps them onto
#: :class:`TaskConsumer`.
ACK = "ack"
EXECUTE = "execute"
ACK_PERMANENT_FAIL = "ack_permanent_fail"
HOLD = "hold"
NAK_DELAY = "nak_delay"
STOP_NO_ACK = "stop_no_ack"
PERMANENT_FAIL_NO_ACK = "permanent_fail_no_ack"
SOURCE_REFRESH = "source_refresh"
RETRY_SUBMIT_NO_ACK = "retry_submit_no_ack"
SETTLE_EXHAUSTED = "settle_exhausted"

BROKER_ACTIONS = frozenset(
    {
        ACK,
        EXECUTE,
        ACK_PERMANENT_FAIL,
        HOLD,
        NAK_DELAY,
        STOP_NO_ACK,
        PERMANENT_FAIL_NO_ACK,
        SOURCE_REFRESH,
        RETRY_SUBMIT_NO_ACK,
        SETTLE_EXHAUSTED,
    }
)

#: internal response / error code -> broker action (protocol-v1 section 6).
_ACTION_TABLE = {
    "skip": ACK,
    "execute": EXECUTE,
    "accepted": ACK,
    "already_accepted": ACK,
    "conflict_result": ACK_PERMANENT_FAIL,
    "stale_attempt": HOLD,
    "terminal_job": ACK,
    "unauthorized": STOP_NO_ACK,
    "invalid_payload": PERMANENT_FAIL_NO_ACK,
    "version_unsupported": STOP_NO_ACK,
    "capability_unsupported": PERMANENT_FAIL_NO_ACK,
    "source_unavailable": SOURCE_REFRESH,
    "broker_pressure": NAK_DELAY,
    "internal_error": NAK_DELAY,
    "server_error": NAK_DELAY,
    "result_not_durable": RETRY_SUBMIT_NO_ACK,
    "delivery_exhausted": SETTLE_EXHAUSTED,
}


def broker_action_for(
    response: str,
    *,
    job_terminal: bool = False,
    command_terminal: bool = False,
) -> str:
    """protocol-v1 section 6's ACK/NAK table, including both priority rules.

    Two rules are evaluated before the table (they are the whole reason this is
    a function and not a dict lookup):

    * **terminal priority** - if the Job is terminal or the command is in the
      terminal set, the Worker ACKs, full stop. A ``conflict_result``/exhaustion
      branch can then never be read as "write it again and see";
    * **stale-ACK rule** - ``stale_attempt`` returns :data:`HOLD`: the stale
      attempt **must not ACK** the delivery, because the in-flight delivery is
      the one the *current* attempt still needs. ``HOLD`` is deliberately not
      ``NAK``: the current attempt may be mid-execution on that same delivery,
      and an explicit NAK would push a redelivery it does not want.

    Unknown response names raise, so a new internal code cannot silently get the
    "do nothing" action.
    """
    if job_terminal or command_terminal:
        return ACK
    try:
        return _ACTION_TABLE[response]
    except KeyError:
        raise TransportError(f"unknown internal response: {response!r}") from None


class TaskConsumer:
    """Pull/ACK/NAK/in-progress primitives over the one durable consumer.

    J3 provides the surface and the action mapping; J4 owns the Worker loop
    (when to fetch, what to execute, when to stop). Nothing here creates an
    attempt, decides a Job state or schedules work.
    """

    def __init__(
        self,
        transport: NatsTaskTransport,
        config: JetStreamConfig,
        *,
        safe_logger: SafeLogger | None = None,
        metrics: TransportMetrics | None = None,
    ) -> None:
        self._transport = transport
        self._config = config
        self._log = safe_logger or SafeLogger()
        self.metrics = metrics if metrics is not None else TransportMetrics()
        self._subscription: Any = None

    @property
    def config(self) -> JetStreamConfig:
        return self._config

    async def start(self) -> None:
        await self._transport.connect()
        await self._transport.ensure_stream()
        await self._transport.ensure_consumer()
        self._subscription = await self._transport.pull_subscription()

    async def stop(self) -> None:
        subscription, self._subscription = self._subscription, None
        if subscription is not None:
            try:
                await subscription.unsubscribe()
            except Exception as exc:  # pragma: no cover - defensive
                self._log.warning("consumer_unsubscribe_failed", error_class=type(exc).__name__)

    async def fetch(self, *, batch: int = 1, timeout: float | None = None) -> list[Delivery]:
        """Fetch up to ``batch`` deliveries (Worker keeps ``batch=1``, C02)."""
        if self._subscription is None:
            raise TransportNotReadyError("consumer is not started")
        messages = await self._subscription.fetch(batch=batch, timeout=timeout)
        deliveries: list[Delivery] = []
        for message in messages:
            count, redelivered = delivery_facts(message)
            command_id = _command_id_from_payload(bytes(message.data)) or ""
            self.metrics.fetched += 1
            self._log.info(
                "delivery_fetched",
                command_id=command_id or None,
                stream=self._config.stream,
                consumer=self._config.consumer,
                delivery_count=count,
                status="redelivered" if redelivered else "first_delivery",
                bytes=len(message.data),
            )
            deliveries.append(
                Delivery(
                    command_id=command_id,
                    payload=bytes(message.data),
                    stream=self._config.stream,
                    consumer=self._config.consumer,
                    delivery_count=count,
                    redelivered=redelivered,
                    handle=_NatsDeliveryHandle(message),
                )
            )
        return deliveries

    async def ack(self, delivery: Delivery) -> None:
        await delivery.ack()
        self.metrics.acked += 1
        self._log.info(
            "delivery_acked",
            command_id=delivery.command_id or None,
            delivery_count=delivery.delivery_count,
            status="acked",
        )

    async def nak(self, delivery: Delivery, *, delay: float | None = None) -> None:
        await delivery.nak(self._config.nak_delay_seconds if delay is None else delay)
        self.metrics.naked += 1
        self._log.info(
            "delivery_naked",
            command_id=delivery.command_id or None,
            delivery_count=delivery.delivery_count,
            retry_in_seconds=self._config.nak_delay_seconds if delay is None else delay,
            status="nak_delay",
        )

    async def renew(self, delivery: Delivery) -> None:
        """Extend the ACK-wait window (``in-progress``) for a long execution.

        protocol-v1 section 10: this is the Worker's own responsibility and is
        independent of the execution heartbeat - a renewal never proves the
        pipeline is healthy, and the Server never renews on the Worker's behalf.
        """
        await delivery.renew()
        self.metrics.renewed += 1
        self._log.info(
            "delivery_renewed",
            command_id=delivery.command_id or None,
            delivery_count=delivery.delivery_count,
            status="in_progress",
        )

    async def hold(self, delivery: Delivery, *, reason: str = "stale_attempt") -> None:
        """Do **not** ACK/NAK: leave the delivery for the current attempt.

        The stale-ACK rule of protocol-v1 section 6/C03 in executable form.
        """
        self.metrics.held += 1
        self._log.warning(
            "delivery_held",
            command_id=delivery.command_id or None,
            delivery_count=delivery.delivery_count,
            reason=reason,
            status=HOLD,
        )

    async def perform(self, action: str, delivery: Delivery) -> str:
        """Apply a :func:`broker_action_for` action to one delivery.

        Returns the action actually taken so a caller can record the local
        permanent-failure bookkeeping that goes with it. ``EXECUTE`` and
        ``SETTLE_EXHAUSTED`` are *not* broker actions: they return unchanged and
        the caller runs the pipeline / the durable settlement first.
        """
        if action not in BROKER_ACTIONS:
            raise TransportError(f"unknown broker action: {action!r}")
        if action == ACK:
            await self.ack(delivery)
        elif action == ACK_PERMANENT_FAIL:
            await self.ack(delivery)
        elif action == NAK_DELAY:
            await self.nak(delivery)
        elif action == HOLD:
            await self.hold(delivery)
        return action


# --------------------------------------------------------------------------- #
# Delivery-exhaustion settlement (protocol-v1 section 9)
# --------------------------------------------------------------------------- #

#: The consumer advisory a bounded exhaustion check listens to.
MAX_DELIVER_ADVISORY_SUBJECT = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES"


def parse_max_deliver_advisory(
    payload: bytes | str | Mapping[str, Any],
    *,
    stream: str,
    consumer: str,
    max_deliver: int,
) -> tuple[int, int] | None:
    """``(stream_sequence, deliveries)`` from a ``MAX_DELIVERIES`` advisory.

    Returns ``None`` for anything that is not a matching, exhausted advisory -
    a different stream/consumer, a truncated body, a delivery count below
    ``max_deliver``. Returning ``None`` (rather than raising) is deliberate: an
    advisory is an *observation*, and an unparsable one must never fail a
    Worker loop or provoke a canonical write.
    """
    if isinstance(payload, (bytes, bytearray)):
        try:
            payload = bytes(payload).decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(payload, str):
        try:
            body = json.loads(payload)
        except ValueError:
            return None
    else:
        body = payload
    if not isinstance(body, Mapping):
        return None
    if body.get("stream") != stream or body.get("consumer") != consumer:
        return None
    seq = body.get("stream_seq")
    deliveries = body.get("deliveries")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
        return None
    if isinstance(deliveries, bool) or not isinstance(deliveries, int):
        return None
    if deliveries < max_deliver:
        return None
    return seq, deliveries


class ExhaustionMonitor:
    """Bounded "delivery exhausted" confirmation -> durable terminal write.

    protocol-v1 section 9 requires a Server-side path for the case where the
    Worker is offline and the broker exhausts the deliveries with nobody to
    report it. The path is deliberately tiny and *bounded*:

    * advisories are deduplicated into a bounded candidate set (a fixed-size
      ring, newest wins) - a broker that repeats an advisory cannot grow memory;
    * each candidate is confirmed with **one** read of the stored message;
    * the only write is ``settle_exhausted``, which itself refuses to touch an
      already-terminal Job - so ``completed`` can never be downgraded to
      ``failed``, and no attempt is ever created and nothing is redelivered.

    Because the settle is terminal-only and advisory-driven, this is not a
    retry queue, not a lease scanner and not a second scheduler.

    **Measured broker behaviour (nats:2.10-alpine, pinned digest)**: JetStream
    publishes ``MAX_DELIVERIES`` when it *processes a delivery attempt* for a
    message whose count has reached ``MaxDeliver``, which requires an
    outstanding pull request. A consumer that simply goes silent after its last
    delivery produces no advisory: nothing is "exhausted" until somebody asks
    again, and the message stays bounded by the stream's ``MaxAge``. That is why
    the monitor is advisory-driven rather than timer-driven - with no Worker
    asking there is no exhaustion to settle, and with a Worker asking the
    advisory arrives immediately. Once it arrives the broker removes the message
    from the consumer's pending set, so the durable terminal write here is the
    only thing that keeps the command from being stranded in ``sent``.
    """

    def __init__(
        self,
        database: store.Database,
        transport: Any,
        config: JetStreamConfig,
        *,
        safe_logger: SafeLogger | None = None,
        metrics: TransportMetrics | None = None,
        max_candidates: int = 256,
    ) -> None:
        self._database = database
        self._transport = transport
        self._config = config
        self._log = safe_logger or SafeLogger()
        self.metrics = metrics if metrics is not None else TransportMetrics()
        self._candidates: dict[int, int] = {}
        self._order: list[int] = []
        self._max_candidates = int(max_candidates)

    @property
    def pending(self) -> int:
        return len(self._order)

    def offer(self, payload: bytes | str | Mapping[str, Any]) -> bool:
        """Enqueue one advisory for confirmation. ``True`` if it was accepted."""
        parsed = parse_max_deliver_advisory(
            payload,
            stream=self._config.stream,
            consumer=self._config.consumer,
            max_deliver=self._config.max_deliver,
        )
        if parsed is None:
            self.metrics.exhaustion_ignored += 1
            return False
        sequence, deliveries = parsed
        if sequence not in self._candidates:
            if len(self._order) >= self._max_candidates:
                dropped = self._order.pop(0)
                self._candidates.pop(dropped, None)
            self._order.append(sequence)
        self._candidates[sequence] = deliveries
        return True

    async def drain(self) -> list[str]:
        """Confirm every queued candidate and settle the exhausted commands.

        Returns the ``command_id``s settled in this pass. The confirmation is
        one bounded read per candidate, and the settle call is the J2 store's
        terminal write.
        """
        settled: list[str] = []
        while self._order:
            sequence = self._order.pop(0)
            deliveries = self._candidates.pop(sequence, 0)
            if deliveries < self._config.max_deliver:
                continue
            command_id = await self._resolve_command_id(sequence)
            if command_id is None:
                self.metrics.exhaustion_ignored += 1
                self._log.warning(
                    "exhaustion_unresolved",
                    sequence=sequence,
                    delivery_count=deliveries,
                    status="ignored",
                    reason="command_id_unresolved",
                )
                continue
            outcome = exec_store.settle_exhausted(self._database, command_id=command_id)
            if outcome.kind == "already_terminal":
                self.metrics.exhaustion_ignored += 1
            else:
                self.metrics.exhausted_settled += 1
                settled.append(command_id)
            self._log.warning(
                "exhaustion_settled",
                command_id=command_id,
                job_id=outcome.job_id,
                delivery_count=deliveries,
                sequence=sequence,
                status=outcome.kind,
                max_deliver=self._config.max_deliver,
            )
        return settled

    async def _resolve_command_id(self, sequence: int) -> str | None:
        resolver = getattr(self._transport, "get_message_command_id", None)
        if resolver is not None:
            return await resolver(sequence)
        payload = await self._transport.get_message(sequence)
        if payload is None:
            return None
        return _command_id_from_payload(payload)


# --------------------------------------------------------------------------- #
# H1: exactly one active outbox consumer
# --------------------------------------------------------------------------- #

#: The two mutually exclusive outbox consumers (protocol-v1 section 2).
LEGACY_OUTBOX_CONSUMER = "legacy_dispatcher"
JETSTREAM_OUTBOX_CONSUMER = "jetstream_publisher"


def assert_single_active_consumer(
    *,
    jetstream_publisher_enabled: bool,
    legacy_dispatcher_active: bool,
) -> str:
    """Fail closed when both outbox consumers would be active (H1).

    Returns the name of the single active consumer, or ``"none"``. Raises
    :class:`PublisherConflictError` for the illegal combination. This is the
    readiness check J5 wires in; J3 already provides it (and tests it) so the
    cutover cannot be done by "start the new one and remove the old later" -
    that would leave two consumers on one table, and the legacy consumer retires
    every ``kind`` it does not recognise.
    """
    if jetstream_publisher_enabled and legacy_dispatcher_active:
        raise PublisherConflictError(
            "refusing to run two outbox consumers in one process: the legacy "
            "dispatcher and the JetStream command publisher are mutually "
            "exclusive (J5 is the atomic cutover)"
        )
    if jetstream_publisher_enabled:
        return JETSTREAM_OUTBOX_CONSUMER
    if legacy_dispatcher_active:
        return LEGACY_OUTBOX_CONSUMER
    return "none"


def active_outbox_consumer(settings: Any, *, legacy_dispatcher_active: bool) -> str:
    """:func:`assert_single_active_consumer` with the setting read from config.

    The J5 default (``STT_HUB_JS_PUBLISHER_ENABLED`` unset, i.e. **on**) answers
    ``"jetstream_publisher"``; an explicit ``false`` deployment with the legacy
    dispatcher active answers ``"legacy_dispatcher"`` (the read-only/rollback
    shape), and an unset switch with neither consumer answers ``"none"``.
    """
    return assert_single_active_consumer(
        jetstream_publisher_enabled=bool(
            getattr(settings, "nats_publisher_enabled", False)
        ),
        legacy_dispatcher_active=legacy_dispatcher_active,
    )
