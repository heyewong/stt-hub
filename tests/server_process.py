"""A real Server subprocess for the J4 integration slice.

The Server is a **real process running the real application** (the same
``create_app`` the deployment uses), started without the dispatcher/cleanup loops
- the slice exercises the internal Worker surface, not the Nyralei dispatcher -
and reachable only on ``127.0.0.1``. Nothing here touches a deployed service, a
GPU or a NAS. It lives in the top of the ``tests`` tree (like
``tests/nats_broker.py``) so both the ``tests/integration`` fixtures and the test
module can import it without turning the suite into packages.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from nats_broker import free_loopback_port

REPO_ROOT = Path(__file__).resolve().parents[2]

CLIENT_TOKEN = "placeholder-client-token"
CLIENT_ID = "client-alpha"
WORKER_ID = "w1"
WORKER_TOKEN = "placeholder-worker-token"
#: J5: the source-grant signing secret. Test material only - it never leaves this
#: isolated localhost Server.
SOURCE_GRANT_SECRET = "placeholder-source-grant-secret"
#: J7: the operator credential of the read-only panel. Test material only.
OPERATOR_TOKEN = "placeholder-operator-token"

#: Started as ``python -c`` in the child: the **real J5 deployment entrypoint**
#: (``stt_hub.asgi.create_asgi_app``), bound to loopback. Using the entrypoint - not
#: a hand-built ``create_app`` - is what makes the integration slice exercise the
#: production topology: with ``STT_HUB_JS_PUBLISHER_ENABLED=true`` the child runs
#: the JetStream command publisher as its one outbox consumer and never starts the
#: legacy dispatcher.
_SERVER_CODE = (
    "import os, uvicorn\n"
    "from stt_hub.asgi import create_asgi_app\n"
    "app = create_asgi_app(os.environ)\n"
    "uvicorn.run(app, host='127.0.0.1', port=int(os.environ['STT_HUB_TEST_PORT']),"
    " log_level='warning', access_log=False)\n"
)


@dataclass
class ServerProcess:
    """A running Server subprocess plus the facts a test needs to reach it."""

    process: subprocess.Popen[bytes]
    port: int
    db_path: Path
    storage_root: Path
    env: dict[str, str]

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:  # pragma: no cover - defensive
                self.process.kill()
                self.process.wait(timeout=15)

    def stop_sigterm(self, *, timeout: float = 20.0) -> int:
        """Send SIGTERM and return the real exit code (the J7 recovery slice).

        ``stop()`` is the teardown path and does not care *how* the child died;
        the shutdown-recovery test does, because "the Server shuts down cleanly on
        SIGTERM" is a property being asserted rather than a cleanup detail. A
        child that had to be killed is therefore reported as non-zero instead of
        being silently accepted.
        """
        if self.process.poll() is None:
            self.process.terminate()
        try:
            return int(self.process.wait(timeout=timeout))
        except subprocess.TimeoutExpired:  # pragma: no cover - defensive
            self.process.kill()
            self.process.wait(timeout=timeout)
            return -9

    def start(self) -> "ServerProcess":
        self.process = _spawn(self.env)
        _wait_for_http(self.port)
        return self

    def restart(self) -> "ServerProcess":
        """Restart on the same port against the same durable state."""
        self.stop()
        return self.start()

    def __enter__(self) -> "ServerProcess":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.stop()


def _spawn(env: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, "-c", _SERVER_CODE],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


def _wait_for_http(port: int, *, timeout: float = 25.0) -> None:
    """Wait until ``/healthz`` answers, or fail with the child's own output."""
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                pass
        except OSError as exc:
            last = exc
            time.sleep(0.1)
            continue
        try:
            response = httpx.get(
                f"http://127.0.0.1:{port}/healthz", timeout=2.0, trust_env=False
            )
            if response.status_code == 200:
                return
        except httpx.HTTPError as exc:  # pragma: no cover - retried
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"the Server subprocess did not become ready ({last!r})")


def server_env(
    *,
    db_path: Path,
    storage_root: Path,
    port: int,
    source_grant_ttl_seconds: float | None = None,
    nats_url: str | None = None,
    publish_interval_seconds: float | None = None,
    speech_sync_wait_seconds: float | None = None,
) -> dict[str, str]:
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(REPO_ROOT / "src"),
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": CLIENT_TOKEN,
        "STT_HUB_CLIENT_ID": CLIENT_ID,
        "STT_HUB_DB": str(db_path),
        "STT_HUB_STORAGE": str(storage_root),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
        "STT_HUB_WORKER_ID": WORKER_ID,
        "STT_HUB_WORKER_TOKEN": WORKER_TOKEN,
        "STT_HUB_SOURCE_GRANT_SECRET": SOURCE_GRANT_SECRET,
        # J7: the read-only operator panel. The panel and its broker sampler are
        # part of the production entrypoint, so the integration slice exercises
        # them through the same process it already starts.
        "STT_HUB_OPERATOR_TOKEN": OPERATOR_TOKEN,
        "STT_HUB_OPERATOR_BROKER_SAMPLE_SECONDS": "1",
        "STT_HUB_TEST_PORT": str(port),
    }
    if source_grant_ttl_seconds is not None:
        env["STT_HUB_SOURCE_GRANT_TTL_SECONDS"] = str(source_grant_ttl_seconds)
    if nats_url is not None:
        # J5 target startup path: the JetStream command publisher is the one
        # production outbox consumer (and the entrypoint's default). The legacy
        # dispatcher stays off (the entrypoint never enables it), so no two
        # consumers can run together.
        env["STT_HUB_NATS_URL"] = nats_url
        env["STT_HUB_JS_PUBLISHER_ENABLED"] = "true"
    else:
        # No broker for this slice: the explicit read-only posture. Without it the
        # J5 default (publisher on) plus no broker URL is refused at start-up,
        # which is exactly the fail-closed behaviour the entrypoint is supposed
        # to have - so a broker-less slice must say "read-only" out loud.
        env["STT_HUB_JS_PUBLISHER_ENABLED"] = "false"
    if publish_interval_seconds is not None:
        env["STT_HUB_PUBLISH_INTERVAL_SECONDS"] = str(publish_interval_seconds)
    if speech_sync_wait_seconds is not None:
        env["STT_HUB_SPEECH_SYNC_WAIT_SECONDS"] = str(speech_sync_wait_seconds)
    return env


def start_server_process(
    *,
    tmp_path: Path,
    db_path: Path | None = None,
    storage_root: Path | None = None,
    source_grant_ttl_seconds: float | None = None,
    nats_url: str | None = None,
    publish_interval_seconds: float | None = None,
    speech_sync_wait_seconds: float | None = None,
) -> ServerProcess:
    """Start one Server subprocess; the caller owns its lifetime."""
    resolved_db = db_path or (tmp_path / "server.sqlite3")
    resolved_storage = storage_root or (tmp_path / "storage")
    resolved_storage.mkdir(parents=True, exist_ok=True)
    port = free_loopback_port()
    env = server_env(
        db_path=resolved_db,
        storage_root=resolved_storage,
        port=port,
        source_grant_ttl_seconds=source_grant_ttl_seconds,
        nats_url=nats_url,
        publish_interval_seconds=publish_interval_seconds,
        speech_sync_wait_seconds=speech_sync_wait_seconds,
    )
    process = ServerProcess(
        process=_spawn(env),
        port=port,
        db_path=resolved_db,
        storage_root=resolved_storage,
        env=env,
    )
    _wait_for_http(port)
    return process


__all__ = [
    "CLIENT_ID",
    "CLIENT_TOKEN",
    "OPERATOR_TOKEN",
    "SOURCE_GRANT_SECRET",
    "WORKER_ID",
    "WORKER_TOKEN",
    "ServerProcess",
    "server_env",
    "start_server_process",
]
