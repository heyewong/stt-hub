"""Small dependency-free HTTP client for the internal Worker API."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from collections.abc import Mapping
from typing import Any, Callable
from urllib.parse import urlencode

from stt_hub.backends.protocol import TranscriptionResult

from .models import JobLease, WorkerJob, worker_path, job_path


class WorkerAPIError(RuntimeError):
    def __init__(self, status: int, message: str, *, code: str | None = None, retryable: bool | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.retryable = retryable


Transport = Callable[[str, str, Mapping[str, str], bytes | None, float], tuple[int, Mapping[str, str], bytes]]


class WorkerHttpClient:
    """Authenticated client matching ``docs/api.md``'s worker endpoints."""

    def __init__(
        self,
        base_url: str,
        worker_id: str,
        worker_token: str,
        *,
        timeout: float = 60.0,
        transport: Transport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.worker_id = worker_id
        self.worker_token = worker_token
        self.timeout = timeout
        self._transport = transport or _urlopen_transport

    def register(self, capabilities: Mapping[str, Any], *, worker_name: str | None = None, protocol_version: str = "1") -> Mapping[str, Any]:
        payload: dict[str, Any] = {
            "worker_id": self.worker_id,
            "protocol_version": protocol_version,
            "capabilities": dict(capabilities),
        }
        if worker_name:
            payload["worker_name"] = worker_name
        return self._json("POST", f"/internal/v1/workers/register", payload)

    def heartbeat(
        self,
        *,
        capabilities: Mapping[str, Any] | None = None,
        status: str = "idle",
        job_id: str | None = None,
        lease_token: str | None = None,
        progress: float | None = None,
    ) -> Mapping[str, Any]:
        payload: dict[str, Any] = {"worker_id": self.worker_id, "status": status}
        if capabilities is not None:
            payload["capabilities"] = dict(capabilities)
        if job_id:
            payload["job_id"] = job_id
        if progress is not None:
            payload["progress"] = max(0.0, min(1.0, float(progress)))
        return self._json(
            "POST",
            f"/internal/v1/workers/{worker_path(self.worker_id)}/heartbeat",
            payload,
            lease_token=lease_token,
        )

    def claim(self, *, wait_seconds: int = 30) -> JobLease | None:
        path = f"/internal/v1/workers/{worker_path(self.worker_id)}/jobs/claim"
        status, _, body = self._request("POST", path, {"wait_seconds": int(wait_seconds)})
        if status == 204 or not body:
            return None
        value = _decode_json(body)
        if not isinstance(value, Mapping):
            raise WorkerAPIError(status, "invalid claim response")
        return JobLease.from_mapping(value)

    def input_bytes(self, job_id: str, lease_token: str) -> bytes:
        _, _, body = self._request("GET", self._worker_query(f"/internal/v1/jobs/{job_path(job_id)}/input"), lease_token=lease_token)
        return body

    def start(self, job_id: str, lease_token: str) -> Mapping[str, Any]:
        return self._json("POST", self._worker_query(f"/internal/v1/jobs/{job_path(job_id)}/start"), {}, lease_token=lease_token)

    def progress(self, job_id: str, lease_token: str, value: float, *, stage: str | None = None) -> Mapping[str, Any]:
        payload: dict[str, Any] = {"progress": max(0.0, min(1.0, float(value)))}
        if stage:
            payload["stage"] = stage
        return self._json("POST", self._worker_query(f"/internal/v1/jobs/{job_path(job_id)}/progress"), payload, lease_token=lease_token)

    def complete(self, job_id: str, lease_token: str, result: TranscriptionResult | Mapping[str, Any]) -> Mapping[str, Any]:
        payload = result.to_dict() if isinstance(result, TranscriptionResult) else dict(result)
        return self._json("POST", self._worker_query(f"/internal/v1/jobs/{job_path(job_id)}/complete"), {"result": payload}, lease_token=lease_token)

    def fail(self, job_id: str, lease_token: str, *, code: str, message: str, retryable: bool = False) -> Mapping[str, Any]:
        payload = {"code": code, "message": message, "retryable": bool(retryable)}
        return self._json("POST", self._worker_query(f"/internal/v1/jobs/{job_path(job_id)}/fail"), payload, lease_token=lease_token)

    def _worker_query(self, path: str) -> str:
        separator = "&" if "?" in path else "?"
        return f"{path}{separator}{urlencode({'worker_id': self.worker_id})}"

    def _json(self, method: str, path: str, payload: Mapping[str, Any], *, lease_token: str | None = None) -> Mapping[str, Any]:
        _, _, body = self._request(method, path, json.dumps(payload).encode("utf-8"), lease_token=lease_token, json_body=True)
        if not body:
            return {}
        value = _decode_json(body)
        return value if isinstance(value, Mapping) else {}

    def _request(
        self,
        method: str,
        path: str,
        payload: Mapping[str, Any] | bytes | None = None,
        *,
        lease_token: str | None = None,
        json_body: bool = False,
    ) -> tuple[int, Mapping[str, str], bytes]:
        if isinstance(payload, Mapping):
            payload_bytes = json.dumps(payload).encode("utf-8")
            json_body = True
        else:
            payload_bytes = payload
        headers = {
            "Authorization": f"Bearer {self.worker_token}",
            "Accept": "application/json",
            # The query parameter remains for compatibility with the current
            # Control Plane; the header is the preferred non-leaking identity
            # mechanism for new server implementations.
            "X-Worker-ID": self.worker_id,
        }
        if json_body:
            headers["Content-Type"] = "application/json"
        if lease_token:
            headers["X-Lease-Token"] = lease_token
        status, response_headers, body = self._transport(
            f"{self.base_url}{path}", method, headers, payload_bytes, self.timeout
        )
        if status < 200 or status >= 300:
            detail = _decode_json(body)
            if isinstance(detail, Mapping):
                error = detail.get("error") if isinstance(detail.get("error"), Mapping) else detail
                message = str(error.get("message", "worker API request failed")) if isinstance(error, Mapping) else "worker API request failed"
                raise WorkerAPIError(status, message, code=(str(error.get("code")) if isinstance(error, Mapping) and error.get("code") else None), retryable=(bool(error.get("retryable")) if isinstance(error, Mapping) and "retryable" in error else None))
            raise WorkerAPIError(status, "worker API request failed")
        return status, response_headers, body


def _decode_json(body: bytes) -> Any:
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def _urlopen_transport(url: str, method: str, headers: Mapping[str, str], body: bytes | None, timeout: float) -> tuple[int, Mapping[str, str], bytes]:
    request = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - URL is configured by the operator
            return int(response.status), dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as exc:
        return int(exc.code), dict(exc.headers.items()), exc.read()
