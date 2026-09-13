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

#: Started as ``python -c`` in the child: the real application factory, bound to
#: loopback, with no background loop (no dispatcher, no cleanup).
_SERVER_CODE = (
    "import os, uvicorn\n"
    "from stt_hub.asgi import build_settings\n"
    "from stt_hub.server.app import create_app\n"
    "app = create_app(build_settings(os.environ))\n"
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
        "STT_HUB_TEST_PORT": str(port),
    }
    if source_grant_ttl_seconds is not None:
        env["STT_HUB_SOURCE_GRANT_TTL_SECONDS"] = str(source_grant_ttl_seconds)
    return env


def start_server_process(
    *,
    tmp_path: Path,
    db_path: Path | None = None,
    storage_root: Path | None = None,
    source_grant_ttl_seconds: float | None = None,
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
    "WORKER_ID",
    "WORKER_TOKEN",
    "ServerProcess",
    "server_env",
    "start_server_process",
]
