"""Single-job worker runtime for the lease-based long-poll protocol."""

from __future__ import annotations

import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from stt_hub.backends.protocol import BackendError, TranscriptionBackend

from .client import WorkerAPIError, WorkerHttpClient
from .models import JobLease, WorkerSettings


class WorkerRuntime:
    """Register, claim, execute and report one Job at a time.

    ``run_once`` is intentionally public so a supervisor, CLI, or test can own
    the outer loop. ``run_forever`` provides the default Windows worker process.
    """

    def __init__(
        self,
        client: WorkerHttpClient,
        backend: TranscriptionBackend,
        *,
        settings: WorkerSettings | None = None,
        input_directory: str | Path | None = None,
        download: Callable[[str, Path, float, bool], None] | None = None,
    ) -> None:
        self.client = client
        self.backend = backend
        self.settings = settings
        self.input_directory = Path(input_directory) if input_directory else None
        self._download = download or download_source
        self._stop = threading.Event()
        self._registered = False

    @classmethod
    def from_settings(cls, settings: WorkerSettings, backend: TranscriptionBackend, **kwargs: Any) -> "WorkerRuntime":
        client = WorkerHttpClient(
            settings.control_plane_url,
            settings.worker_id,
            settings.worker_token,
            timeout=settings.request_timeout_seconds,
        )
        return cls(client, backend, settings=settings, **kwargs)

    def register(self) -> Mapping[str, Any]:
        settings = self._require_settings()
        response = self.client.register(
            self.backend.capabilities.to_dict(),
            worker_name=settings.worker_name,
            protocol_version=settings.protocol_version,
        )
        self._registered = True
        return response

    def stop(self) -> None:
        self._stop.set()

    def run_once(self, *, wait_seconds: int | None = None) -> bool:
        if not self._registered:
            self.register()
        settings = self._require_settings()
        lease = self.client.claim(wait_seconds=settings.claim_wait_seconds if wait_seconds is None else wait_seconds)
        if lease is None:
            return False
        self.process_lease(lease)
        return True

    def run_forever(self) -> None:
        if not self._registered:
            self.register()
        settings = self._require_settings()
        while not self._stop.is_set():
            try:
                self.run_once(wait_seconds=settings.claim_wait_seconds)
            except (WorkerAPIError, OSError) as exc:
                # A temporary Control Plane outage should not kill a desktop
                # worker.  The next iteration re-registers after a short pause.
                self._registered = False
                if self._stop.wait(2.0):
                    break
            except Exception:
                # Backend failures are reported by process_lease.  An
                # unexpected process-level exception should still permit a
                # supervisor to keep the worker alive.
                if self._stop.wait(1.0):
                    break

    def process_lease(self, lease: JobLease) -> None:
        job = lease.job
        heartbeat = _HeartbeatLoop(self, lease)
        temporary_path: Path | None = None
        try:
            self.client.start(job.id, lease.lease_token)
            heartbeat.start()
            temporary_path = self._materialize_input(lease)

            def report(value: float, stage: str | None = None) -> None:
                try:
                    self.client.progress(job.id, lease.lease_token, value, stage=stage)
                except WorkerAPIError:
                    # The next heartbeat or final report provides the normal
                    # recovery path; inference should not be interrupted just
                    # because a progress update was lost.
                    pass

            result = self.backend.transcribe(str(temporary_path), job.options, report)
            self.client.complete(job.id, lease.lease_token, result)
        except BackendError as exc:
            self._report_failure(job.id, lease.lease_token, exc.code, str(exc), exc.retryable)
        except (WorkerAPIError, OSError, ValueError) as exc:
            self._report_failure(job.id, lease.lease_token, "worker_error", str(exc), True)
        except Exception as exc:
            self._report_failure(job.id, lease.lease_token, "backend_error", str(exc), False)
        finally:
            heartbeat.stop()
            if temporary_path is not None:
                try:
                    temporary_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _materialize_input(self, lease: JobLease) -> Path:
        source = dict(lease.job.source)
        source_type = str(source.get("type", "upload"))
        target_dir = self.input_directory
        if target_dir:
            target_dir.mkdir(parents=True, exist_ok=True)
        else:
            target_dir = Path(tempfile.mkdtemp(prefix="stt-hub-worker-"))
        suffix = str(source.get("filename", source.get("name", ".media")))
        if not suffix.startswith("."):
            suffix = ".media"
        target = target_dir / f"{lease.job.id}{suffix}"
        if source_type == "url":
            url = str(source.get("url", source.get("source_url", "")))
            self._download(url, target, self._require_settings().input_timeout_seconds, self._require_settings().allow_http_sources)
        elif source_type == "upload":
            target.write_bytes(self.client.input_bytes(lease.job.id, lease.lease_token))
        else:
            raise BackendError(f"unsupported source type: {source_type}", code="unsupported_source", retryable=False)
        return target

    def _report_failure(self, job_id: str, lease_token: str, code: str, message: str, retryable: bool) -> None:
        try:
            self.client.fail(job_id, lease_token, code=code, message=message, retryable=retryable)
        except WorkerAPIError:
            # There is no alternate owner for the lease. The Control Plane's
            # expiry/requeue logic remains the final recovery mechanism.
            pass

    def _require_settings(self) -> WorkerSettings:
        if self.settings is None:
            raise ValueError("WorkerRuntime requires WorkerSettings")
        return self.settings


class _HeartbeatLoop:
    def __init__(self, runtime: WorkerRuntime, lease: JobLease) -> None:
        self.runtime = runtime
        self.lease = lease
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="stt-hub-heartbeat", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)

    def _run(self) -> None:
        settings = self.runtime._require_settings()
        while not self._stop.wait(max(0.5, settings.heartbeat_interval_seconds)):
            try:
                self.runtime.client.heartbeat(
                    capabilities=self.runtime.backend.capabilities.to_dict(),
                    status="working",
                    job_id=self.lease.job.id,
                    lease_token=self.lease.lease_token,
                )
            except (WorkerAPIError, OSError):
                # The lease expiry on the server is authoritative. Keep trying
                # until the job finishes so transient LAN failures recover.
                continue


def download_source(url: str, target: Path, timeout: float, allow_http: bool = False) -> None:
    """Stream a Worker source URL to disk with an explicit HTTPS boundary."""
    if not url:
        raise BackendError("source URL is missing", code="invalid_source", retryable=False)
    if not allow_http and not url.lower().startswith("https://"):
        raise BackendError("worker source URLs must use HTTPS", code="insecure_source", retryable=False)
    request = urllib.request.Request(url, headers={"Accept": "audio/*,video/*,application/octet-stream"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - operator supplied URL
            with target.open("wb") as output:
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    output.write(chunk)
    except urllib.error.URLError as exc:
        raise BackendError("unable to download transcription source", code="source_download_failed", retryable=True) from exc
