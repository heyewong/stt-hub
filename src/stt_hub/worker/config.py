"""Worker configuration, identity and incarnation (J4 / C03 / ADR-0002).

The Worker is configured, not registered: its identity string and secret come
from the environment (``STT_HUB_WORKER_ID`` / ``STT_HUB_WORKER_TOKEN``, or the
``_FILE``/``$CREDENTIALS_DIRECTORY`` indirection through
:func:`stt_hub.secrets.load_environ`), and each process start gets a fresh
``incarnation``. Nothing is written to a database (schema-design O5), the secret
is ``repr=False`` and never appears in a log line, an error message or
:meth:`WorkerConfig.redacted`.

The variables here are the **Worker's** view. The Server has its own, smaller
set (``stt_hub.config``): it needs the identity/secret it compares and the
payload/observation bounds, and none of the broker URL, backend or stall budget.
"""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass, field
from typing import Any, Mapping
from urllib.parse import urlsplit

from stt_hub import secrets as secrets_module

__all__ = [
    "ENV_WORKER_ID",
    "ENV_WORKER_TOKEN",
    "ENV_SERVER_URL",
    "ENV_NATS_URL",
    "ENV_NATS_STREAM",
    "ENV_NATS_CONSUMER",
    "ENV_NATS_SUBJECT",
    "ENV_INCARNATION",
    "ENV_STALL_TIMEOUT_SECONDS",
    "ENV_STATUS_INTERVAL_SECONDS",
    "ENV_ACK_WAIT_SECONDS",
    "ENV_HTTP_TIMEOUT_SECONDS",
    "ENV_IDLE_EXIT_SECONDS",
    "ENV_BACKEND",
    "ENV_MODELS",
    "ENV_MAX_DELIVER",
    "ENV_HEARTBEAT_PATH",
    "ENV_HEARTBEAT_INTERVAL_SECONDS",
    "DEFAULT_HEARTBEAT_INTERVAL_SECONDS",
    "DEFAULT_STALL_TIMEOUT_SECONDS",
    "DEFAULT_STATUS_INTERVAL_SECONDS",
    "DEFAULT_ACK_WAIT_SECONDS",
    "DEFAULT_HTTP_TIMEOUT_SECONDS",
    "WorkerConfigError",
    "WorkerConfig",
    "new_incarnation",
]

ENV_WORKER_ID = "STT_HUB_WORKER_ID"
ENV_WORKER_TOKEN = "STT_HUB_WORKER_TOKEN"
ENV_SERVER_URL = "STT_HUB_SERVER_URL"
ENV_NATS_URL = "STT_HUB_NATS_URL"
ENV_NATS_STREAM = "STT_HUB_NATS_STREAM"
ENV_NATS_CONSUMER = "STT_HUB_NATS_CONSUMER"
ENV_NATS_SUBJECT = "STT_HUB_NATS_SUBJECT"
ENV_INCARNATION = "STT_HUB_WORKER_INCARNATION"
ENV_STALL_TIMEOUT_SECONDS = "STT_HUB_STALL_TIMEOUT_SECONDS"
ENV_STATUS_INTERVAL_SECONDS = "STT_HUB_WORKER_STATUS_INTERVAL_SECONDS"
ENV_ACK_WAIT_SECONDS = "STT_HUB_WORKER_ACK_WAIT_SECONDS"
ENV_HTTP_TIMEOUT_SECONDS = "STT_HUB_WORKER_HTTP_TIMEOUT_SECONDS"
ENV_IDLE_EXIT_SECONDS = "STT_HUB_WORKER_IDLE_EXIT_SECONDS"
ENV_BACKEND = "STT_HUB_WORKER_BACKEND"
ENV_MODELS = "STT_HUB_WORKER_MODELS"
ENV_MAX_DELIVER = "STT_HUB_WORKER_MAX_DELIVER"
#: Where the Worker writes its liveness heartbeat. The Windows host agent reads
#: this file instead of probing WSL (a `wsl.exe` probe boots the distribution and
#: resurrects a dead Worker). Empty means "no heartbeat": the agent then reports
#: `missing`, which is the honest answer for a deployment that does not emit one.
ENV_HEARTBEAT_PATH = "STT_HUB_WORKER_HEARTBEAT"
ENV_HEARTBEAT_INTERVAL_SECONDS = "STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS"

#: Default stall budget, 30 minutes (protocol-v1 section 10). It is measured from
#: the last observed execution activity and is independent of the broker's
#: ACK-wait window: renewing in-progress must never be able to hide a hang.
DEFAULT_STALL_TIMEOUT_SECONDS = 1800.0

#: Status-heartbeat cadence, 20 seconds. Observation only - it neither grants
#: authorization nor renews the broker delivery (protocol-v1 sections 3.1/12).
DEFAULT_STATUS_INTERVAL_SECONDS = 20.0

#: The Worker's local assumption of the broker ACK-wait window, used to schedule
#: its own ``in-progress`` renewals. It must match the Server's declared
#: consumer contract; the Worker renews at half this value.
DEFAULT_ACK_WAIT_SECONDS = 60.0

#: Internal HTTP timeout, 10 seconds. A hung internal call is a transient
#: failure: the Worker NAKs with a delay rather than ACKing.
DEFAULT_HTTP_TIMEOUT_SECONDS = 10.0

#: Heartbeat cadence, 10 seconds. Must stay well under the host agent's default
#: fresh window (30 s) so a single missed tick never looks stale.
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 10.0


class WorkerConfigError(ValueError):
    """The Worker environment is incomplete or malformed.

    The message names the variable and the rule and never the value, so a start-up
    traceback cannot leak the Worker secret.
    """


def new_incarnation() -> str:
    """A fresh ``inc_`` + 32 lowercase hex incarnation for one process start."""
    return "inc_" + uuid.uuid4().hex


def _text(env: Mapping[str, str], name: str, *, required: bool = False) -> str | None:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        if required:
            raise WorkerConfigError(f"{name} must be set and non-empty")
        return None
    return str(raw).strip()


def _positive_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = _text(env, name)
    if raw is None:
        return default
    try:
        value = int(raw, 10)
    except ValueError as exc:
        raise WorkerConfigError(f"{name} must be an integer") from exc
    if value < 1:
        raise WorkerConfigError(f"{name} must be >= 1")
    return value


def _positive_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = _text(env, name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise WorkerConfigError(f"{name} must be a number") from exc
    if value <= 0:
        raise WorkerConfigError(f"{name} must be positive")
    return value


def _non_negative_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = _text(env, name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise WorkerConfigError(f"{name} must be a number") from exc
    if value < 0:
        raise WorkerConfigError(f"{name} must be zero or positive")
    return value


def _validate_http_url(name: str, value: str) -> str:
    parsed = urlsplit(value)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise WorkerConfigError(f"{name} must be an absolute http(s) URL")
    if parsed.username or parsed.password:
        raise WorkerConfigError(f"{name} must not embed credentials")
    return value.rstrip("/")


@dataclass(frozen=True)
class WorkerConfig:
    """Everything one Worker process needs, and nothing else.

    ``incarnation`` is generated per process start unless a deployment pins one
    (a pinned incarnation is a test/forensics aid; production leaves it empty).
    It is the authorization boundary of protocol-v1 section 4: a begin from a
    different incarnation never reuses an older attempt.
    """

    worker_id: str
    worker_token: str = field(repr=False)
    server_url: str
    nats_url: str
    stream: str = "STT_TASKS"
    consumer: str = "stt-worker"
    subject: str = "stt.tasks.command"
    incarnation: str = ""
    stall_timeout_seconds: float = DEFAULT_STALL_TIMEOUT_SECONDS
    status_interval_seconds: float = DEFAULT_STATUS_INTERVAL_SECONDS
    ack_wait_seconds: float = DEFAULT_ACK_WAIT_SECONDS
    http_timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS
    #: Exit the process after this many seconds with no active attempt and no
    #: pause/stop request. ``0`` disables the behaviour (the default): a Worker
    #: that never exits is still the safest deployment for a single GPU host.
    idle_exit_seconds: float = 0.0
    backend: str = "synthetic"
    models: tuple[str, ...] = ()
    #: The consumer's declared ``MaxDeliver``. Reaching it makes the next
    #: delivery an exhaustion report (protocol-v1 section 9) instead of another
    #: execution attempt; it must match the Server's consumer contract.
    max_deliver: int = 5
    #: Refresh a source authorization when it has less than this left. Zero means
    #: "only refresh once it has actually expired"; a deployment with a slow
    #: first-byte time can raise it so the grant never lapses mid-fetch.
    source_refresh_margin_seconds: float = 0.0
    #: Liveness heartbeat file. Empty disables it (the agent then honestly reports
    #: `missing` rather than being fed a fake "alive").
    heartbeat_path: str = ""
    heartbeat_interval_seconds: float = DEFAULT_HEARTBEAT_INTERVAL_SECONDS

    def __post_init__(self) -> None:
        if not isinstance(self.worker_id, str) or not self.worker_id:
            raise WorkerConfigError(f"{ENV_WORKER_ID} must be set and non-empty")
        if not isinstance(self.worker_token, str) or not self.worker_token:
            raise WorkerConfigError(f"{ENV_WORKER_TOKEN} must be set and non-empty")
        if not self.incarnation:
            object.__setattr__(self, "incarnation", new_incarnation())

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "WorkerConfig":
        """Build the configuration from the ranked secret contract.

        ``environ`` defaults to the process environment, and the mapping is run
        through :func:`stt_hub.secrets.load_environ` so ``STT_HUB_ENV_FILE`` and
        the ``_FILE``/``$CREDENTIALS_DIRECTORY`` indirections work exactly as
        they do for the Server. Raises :class:`WorkerConfigError` (never echoing
        a value) for anything missing or malformed.
        """
        merged = secrets_module.load_environ(os.environ if environ is None else environ)
        worker_id = _text(merged, ENV_WORKER_ID, required=True)
        # Resolved through the ranked secret contract, not read directly: the
        # class docstring - and the deployment runbook - promise the
        # `STT_HUB_WORKER_TOKEN_FILE` / `$CREDENTIALS_DIRECTORY` indirection, and
        # a direct `_text` lookup silently ignored it (found on the real 4070
        # host in B10, where the token is a file). A blank explicit value is
        # still refused by `load_secret`, so this does not downgrade the check.
        worker_token = secrets_module.load_secret(ENV_WORKER_TOKEN, merged, required=True)
        if worker_token is None or not str(worker_token).strip():
            # `load_secret` reports "absent" as None (its `required` flag governs
            # multi-key documents). Turn that into the same refusal the direct
            # lookup produced - and never `str(None)` it into the literal "None".
            raise WorkerConfigError(f"{ENV_WORKER_TOKEN} must be set and non-empty")
        worker_token = str(worker_token)
        server_url = _validate_http_url(ENV_SERVER_URL, _text(merged, ENV_SERVER_URL, required=True))
        nats_url = _text(merged, ENV_NATS_URL, required=True)
        models_raw = _text(merged, ENV_MODELS)
        models = tuple(item.strip() for item in (models_raw or "").split(",") if item.strip())
        config = cls(
            worker_id=str(worker_id),
            worker_token=str(worker_token),
            server_url=server_url,
            nats_url=str(nats_url),
            stream=_text(merged, ENV_NATS_STREAM) or "STT_TASKS",
            consumer=_text(merged, ENV_NATS_CONSUMER) or "stt-worker",
            subject=_text(merged, ENV_NATS_SUBJECT) or "stt.tasks.command",
            incarnation=_text(merged, ENV_INCARNATION) or "",
            stall_timeout_seconds=_positive_float(
                merged, ENV_STALL_TIMEOUT_SECONDS, DEFAULT_STALL_TIMEOUT_SECONDS
            ),
            status_interval_seconds=_positive_float(
                merged, ENV_STATUS_INTERVAL_SECONDS, DEFAULT_STATUS_INTERVAL_SECONDS
            ),
            ack_wait_seconds=_positive_float(
                merged, ENV_ACK_WAIT_SECONDS, DEFAULT_ACK_WAIT_SECONDS
            ),
            http_timeout_seconds=_positive_float(
                merged, ENV_HTTP_TIMEOUT_SECONDS, DEFAULT_HTTP_TIMEOUT_SECONDS
            ),
            idle_exit_seconds=_non_negative_float(merged, ENV_IDLE_EXIT_SECONDS, 0.0),
            backend=_text(merged, ENV_BACKEND) or "synthetic",
            models=models,
            max_deliver=_positive_int(merged, ENV_MAX_DELIVER, 5),
            heartbeat_path=_text(merged, ENV_HEARTBEAT_PATH) or "",
            heartbeat_interval_seconds=_positive_float(
                merged, ENV_HEARTBEAT_INTERVAL_SECONDS, DEFAULT_HEARTBEAT_INTERVAL_SECONDS
            ),
        )
        return config

    def redacted(self) -> dict[str, Any]:
        """A log/evidence-safe summary: no token, no URL, no path."""
        return {
            "worker_id": self.worker_id,
            "incarnation": self.incarnation,
            "server_url": "configured",
            "nats_url": "configured",
            "stream": self.stream,
            "consumer": self.consumer,
            "subject": self.subject,
            "backend": self.backend,
            "models": list(self.models),
            "stall_timeout_seconds": self.stall_timeout_seconds,
            "status_interval_seconds": self.status_interval_seconds,
            "ack_wait_seconds": self.ack_wait_seconds,
            "http_timeout_seconds": self.http_timeout_seconds,
            "idle_exit_seconds": self.idle_exit_seconds,
            "max_deliver": self.max_deliver,
            # A local path is not a secret, but `redacted()` promises "no path",
            # so only the boolean and the cadence leak into logs.
            "heartbeat_enabled": bool(self.heartbeat_path),
            "heartbeat_interval_seconds": self.heartbeat_interval_seconds,
        }

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        # The dataclass default would print every field, including the broker URL
        # (which may carry credentials). Render the redacted summary instead.
        return f"WorkerConfig({self.redacted()!r})"
