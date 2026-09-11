"""Wire models for the internal Worker API."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Mapping
from urllib.parse import quote

from stt_hub.backends.protocol import BackendCapabilities, TranscriptionOptions


@dataclass(frozen=True)
class WorkerJob:
    id: str
    options: TranscriptionOptions = field(default_factory=TranscriptionOptions)
    source: Mapping[str, Any] = field(default_factory=dict)
    metadata: Mapping[str, Any] = field(default_factory=dict)
    status: str = "assigned"
    attempt: int = 0
    max_attempts: int = 3

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "WorkerJob":
        options_value = value.get("options")
        if not isinstance(options_value, Mapping):
            options_value = value
        source_value = value.get("source")
        if not isinstance(source_value, Mapping):
            source_value = {}
            if value.get("source_url"):
                source_value = {"type": "url", "url": value["source_url"]}
        return cls(
            id=str(value.get("id", value.get("job_id", ""))),
            options=TranscriptionOptions.from_mapping(options_value),
            source=dict(source_value),
            metadata=dict(value.get("metadata") or {}),
            status=str(value.get("status", "assigned")),
            attempt=int(value.get("attempt", 0)),
            max_attempts=int(value.get("max_attempts", 3)),
        )


@dataclass(frozen=True)
class JobLease:
    job: WorkerJob
    lease_token: str
    lease_expires_at: str | None = None

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "JobLease":
        job_value = value.get("job")
        if not isinstance(job_value, Mapping):
            job_value = value
        token = value.get("lease_token", value.get("leaseToken"))
        if not token:
            raise ValueError("claim response did not include lease_token")
        return cls(
            job=WorkerJob.from_mapping(job_value),
            lease_token=str(token),
            lease_expires_at=(None if value.get("lease_expires_at") is None else str(value["lease_expires_at"])),
        )


@dataclass(frozen=True)
class WorkerSettings:
    control_plane_url: str
    worker_id: str
    worker_token: str
    worker_name: str | None = None
    claim_wait_seconds: int = 30
    heartbeat_interval_seconds: float = 15.0
    request_timeout_seconds: float = 60.0
    input_timeout_seconds: float = 600.0
    allow_http_sources: bool = False
    protocol_version: str = "1"

    @classmethod
    def from_env(cls) -> "WorkerSettings":
        control_plane_url = os.getenv("STT_HUB_CONTROL_PLANE_URL", "").strip()
        worker_id = os.getenv("STT_HUB_WORKER_ID", "").strip()
        worker_token = os.getenv("STT_HUB_WORKER_TOKEN", "").strip()
        if not control_plane_url or not worker_id or not worker_token:
            raise ValueError(
                "STT_HUB_CONTROL_PLANE_URL, STT_HUB_WORKER_ID, and STT_HUB_WORKER_TOKEN are required"
            )
        return cls(
            control_plane_url=control_plane_url.rstrip("/"),
            worker_id=worker_id,
            worker_token=worker_token,
            worker_name=os.getenv("STT_HUB_WORKER_NAME") or None,
            claim_wait_seconds=int(os.getenv("STT_HUB_CLAIM_WAIT_SECONDS", "30")),
            heartbeat_interval_seconds=float(os.getenv("STT_HUB_HEARTBEAT_INTERVAL_SECONDS", "15")),
            request_timeout_seconds=float(os.getenv("STT_HUB_REQUEST_TIMEOUT_SECONDS", "60")),
            input_timeout_seconds=float(os.getenv("STT_HUB_INPUT_TIMEOUT_SECONDS", "600")),
            allow_http_sources=os.getenv("STT_HUB_ALLOW_HTTP_SOURCES", "false").lower() in {"1", "true", "yes"},
            protocol_version=os.getenv("STT_HUB_PROTOCOL_VERSION", "1"),
        )


def worker_path(worker_id: str) -> str:
    return quote(worker_id, safe="")


def job_path(job_id: str) -> str:
    return quote(job_id, safe="")
