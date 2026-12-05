"""The per-user Worker Agent and its local-only control protocol (J11).

The Agent owns the harness.  A Tray or CLI is only a client of this process:
it never receives the Worker token, NATS URL, source locator or result bytes.
POSIX uses a 0600 Unix socket; Windows uses a per-user named pipe through
``multiprocessing.connection``.  The protocol is newline-delimited JSON on
Unix and one dictionary per request on the named pipe.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import hashlib
import json
import os
import re
import stat
import tempfile
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from stt_hub.worker.harness import WorkerHarness

__all__ = [
    "AgentEndpoint",
    "LocalControlClient",
    "WorkerAgent",
    "default_state_dir",
    "main",
]

_MAX_REQUEST_BYTES = 4096
_SAFE_NAME = re.compile(r"[^A-Za-z0-9_.-]+")


@dataclass(frozen=True)
class AgentEndpoint:
    """A discoverable local endpoint, never containing a credential."""

    kind: str
    address: str

    def as_mapping(self) -> dict[str, str]:
        return {"kind": self.kind, "address": self.address}


def _safe_name(value: str) -> str:
    return _SAFE_NAME.sub("-", value).strip("-")[:48] or "worker"


def default_state_dir() -> Path:
    """The per-user directory shared by the Agent, Tray, gate and lock."""
    if os.name == "nt":
        root = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(root) / "stt-hub"
    return Path.home() / ".local" / "state" / "stt-hub"


class WorkerAgent:
    """Own one harness and expose status plus pause/resume/stop locally."""

    def __init__(
        self,
        *,
        harness: WorkerHarness,
        state_dir: str | os.PathLike[str],
        start_ipc: bool = True,
    ) -> None:
        self.harness = harness
        self.state_dir = Path(state_dir)
        self.state_path = self.state_dir / f"{_safe_name(harness.config.worker_id)}.json"
        if os.name == "nt":
            # The discovery file is 0600 and contains this per-process nonce;
            # including the current username prevents a stable, guessable pipe
            # name. The OS named-pipe ACL remains the platform gate to verify on
            # Windows; no broker/Worker credential is used as an IPC secret.
            user = _safe_name(getpass.getuser())
            nonce = uuid.uuid4().hex[:16]
            self.endpoint = AgentEndpoint(
                "named_pipe", rf"\\.\pipe\stt-hub-{user}-{nonce}"
            )
        else:
            candidate = self.state_dir / f"{_safe_name(harness.config.worker_id)}.sock"
            # AF_UNIX paths are capped at roughly 104 bytes on macOS. Pytest,
            # containers and long per-user state roots can exceed that cap, so
            # keep the discovery file in the requested directory but place the
            # socket in the system temp directory using a deterministic digest.
            if len(str(candidate)) >= 100:
                digest = hashlib.sha256(str(candidate).encode("utf-8")).hexdigest()[:20]
                temp_root = Path("/private/tmp") if Path("/private/tmp").is_dir() else Path(tempfile.gettempdir())
                candidate = temp_root / f"stt-hub-{digest}.sock"
            self.endpoint = AgentEndpoint(
                "unix", str(candidate)
            )
        self._server: asyncio.AbstractServer | None = None
        self._started = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pipe_listener: Any = None
        self._pipe_thread: threading.Thread | None = None
        self._pipe_stop = threading.Event()
        self._start_ipc = bool(start_ipc)

    @property
    def started(self) -> bool:
        return self._started

    def status(self) -> dict[str, Any]:
        snapshot = self.harness.lifecycle_snapshot()
        return {
            "worker_id": self.harness.config.worker_id,
            "incarnation": self.harness.config.incarnation,
            "phase": getattr(self.harness, "_reported_phase", None) or "idle",
            "current_command_id": self.harness.current_command_id,
            "accepting_load": snapshot.accepting_load,
            "lifecycle_state": snapshot.state,
            "stop_requested": snapshot.stop_requested,
            "active": snapshot.active,
            "pid": os.getpid(),
            "endpoint": self.endpoint.as_mapping(),
        }

    async def start(self) -> None:
        if self._started:
            return
        self.state_dir.mkdir(parents=True, exist_ok=True)
        await self.harness.start()
        self._loop = asyncio.get_running_loop()
        if self._start_ipc and self.endpoint.kind == "unix":
            path = Path(self.endpoint.address)
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            self._server = await asyncio.start_unix_server(self._handle_stream, path=str(path))
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        elif self._start_ipc:  # pragma: no cover - exercised on Windows CI/host
            self._start_named_pipe()
        self._started = True
        self._write_state()

    async def run_forever(self, *, stop_event: asyncio.Event | None = None) -> None:
        """Run the harness; the Agent remains the owning process after Tray exit."""
        if not self._started:
            await self.start()
        local_stop = stop_event or asyncio.Event()
        try:
            await self.harness.run_forever(stop_event=local_stop)
        finally:
            await self.close()

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        self._pipe_stop.set()
        listener = self._pipe_listener
        self._pipe_listener = None
        if listener is not None:
            try:
                listener.close()
            except Exception:
                pass
        if self._pipe_thread is not None:
            self._pipe_thread.join(timeout=1.0)
            self._pipe_thread = None
        await self.harness.stop()
        try:
            Path(self.endpoint.address).unlink()
        except (FileNotFoundError, OSError):
            pass
        try:
            self.state_path.unlink()
        except FileNotFoundError:
            pass
        self._started = False

    def control(self, action: str) -> dict[str, Any]:
        result = self.harness.control(action)
        self._write_state()
        response = result.as_mapping()
        response["status"] = self.status()
        return response

    async def _handle_request(self, request: Mapping[str, Any]) -> dict[str, Any]:
        action = request.get("action")
        if action == "status":
            return {"ok": True, "status": self.status()}
        if not isinstance(action, str):
            return {"ok": False, "error": "invalid_request", "status": self.status()}
        result = self.control(action)
        return {"ok": bool(result.get("accepted")), **result}

    async def _handle_stream(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw = await reader.readline()
            if len(raw) > _MAX_REQUEST_BYTES:
                response = {"ok": False, "error": "request_too_large"}
            else:
                try:
                    request = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    request = None
                if not isinstance(request, Mapping):
                    response = {"ok": False, "error": "invalid_request", "status": self.status()}
                else:
                    response = await self._handle_request(request)
            writer.write((json.dumps(response, sort_keys=True) + "\n").encode("utf-8"))
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    def _write_state(self) -> None:
        """Write a 0600 discovery file atomically, with no secret fields."""
        self.state_dir.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.status(), sort_keys=True).encode("utf-8") + b"\n"
        fd, temp_name = tempfile.mkstemp(prefix=".agent-", dir=str(self.state_dir))
        try:
            # ``os.fchmod`` is POSIX-only. Windows relies on the per-user
            # ``%LOCALAPPDATA%\\stt-hub`` directory ACL instead.
            if hasattr(os, "fchmod"):
                os.fchmod(fd, stat.S_IRUSR | stat.S_IWUSR)
            handle = os.fdopen(fd, "wb")
            fd = -1
            with handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, self.state_path)
        finally:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass

    def _start_named_pipe(self) -> None:  # pragma: no cover - Windows only
        from multiprocessing.connection import Listener

        self._pipe_stop.clear()
        self._pipe_listener = Listener(self.endpoint.address, family="AF_PIPE", authkey=None)

        def serve() -> None:
            while not self._pipe_stop.is_set():
                try:
                    connection = self._pipe_listener.accept()
                except (OSError, EOFError):
                    break
                try:
                    raw = connection.recv_bytes(maxlength=_MAX_REQUEST_BYTES)
                    request = json.loads(raw.decode("utf-8"))
                    future = asyncio.run_coroutine_threadsafe(self._handle_request(request), self._loop)
                    connection.send_bytes(json.dumps(future.result(timeout=10), sort_keys=True).encode("utf-8"))
                except Exception:
                    try:
                        connection.send_bytes(b'{"ok":false,"error":"agent_unavailable"}')
                    except Exception:
                        pass
                finally:
                    connection.close()

        self._pipe_thread = threading.Thread(target=serve, name="stt-hub-agent-pipe", daemon=True)
        self._pipe_thread.start()


class LocalControlClient:
    """Small dependency-free client used by the Tray and CLI."""

    @staticmethod
    def load_endpoint(path: str | os.PathLike[str]) -> AgentEndpoint:
        raw = Path(path).read_text(encoding="utf-8")
        document = json.loads(raw)
        endpoint = document.get("endpoint") if isinstance(document, Mapping) else None
        if not isinstance(endpoint, Mapping) or not isinstance(endpoint.get("kind"), str):
            raise ValueError("invalid Agent state file")
        address = endpoint.get("address")
        if not isinstance(address, str) or not address:
            raise ValueError("invalid Agent endpoint")
        return AgentEndpoint(endpoint["kind"], address)

    @staticmethod
    async def request(endpoint: AgentEndpoint | Mapping[str, Any], action: str) -> dict[str, Any]:
        if isinstance(endpoint, Mapping):
            endpoint = AgentEndpoint(str(endpoint["kind"]), str(endpoint["address"]))
        if endpoint.kind == "unix":
            reader, writer = await asyncio.open_unix_connection(endpoint.address)
            writer.write((json.dumps({"action": action}) + "\n").encode("utf-8"))
            await writer.drain()
            raw = await reader.readline()
            writer.close()
            await writer.wait_closed()
            return json.loads(raw.decode("utf-8"))
        if endpoint.kind == "named_pipe":  # pragma: no cover - Windows only
            from multiprocessing.connection import Client

            def call() -> dict[str, Any]:
                connection = Client(endpoint.address, family="AF_PIPE", authkey=None)
                try:
                    connection.send_bytes(json.dumps({"action": action}).encode("utf-8"))
                    return json.loads(connection.recv_bytes(maxlength=_MAX_REQUEST_BYTES).decode("utf-8"))
                finally:
                    connection.close()

            return await asyncio.to_thread(call)
        raise ValueError("unsupported Agent endpoint")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="stt-hub Worker Agent control client")
    parser.add_argument("endpoint", help="Agent state JSON path")
    parser.add_argument("action", choices=("status", "pause", "resume", "stop"))
    args = parser.parse_args(argv)
    endpoint = LocalControlClient.load_endpoint(args.endpoint)
    response = asyncio.run(LocalControlClient.request(endpoint, args.action))
    print(json.dumps(response, sort_keys=True))
    return 0 if response.get("ok") else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
