"""M1 contract smoke tests for the SQLite/FastAPI control plane.

These tests deliberately drive the public and worker HTTP contracts instead of
calling Store methods.  They use a deterministic fake worker payload and never
need CUDA, WhisperX, or a real audio decoder.
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

import pytest

fastapi = pytest.importorskip("fastapi")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient

from stt_hub.server.app import create_app


CLIENT_TOKEN = "client-test-token"
WORKER_TOKEN = "worker-test-token"


@pytest.fixture()
def control_plane(tmp_path: Path):
    return create_app(
        db_path=tmp_path / "stt-hub.sqlite3",
        storage_dir=tmp_path / "storage",
        client_token=CLIENT_TOKEN,
        worker_token=WORKER_TOKEN,
        lease_seconds=1,
        max_upload_bytes=1024 * 1024,
    )


@pytest.fixture()
def client(control_plane):
    with TestClient(control_plane) as test_client:
        yield test_client


def _client_headers(**extra: str) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {CLIENT_TOKEN}"}
    headers.update(extra)
    return headers


def _worker_headers(lease: str | None = None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {WORKER_TOKEN}"}
    if lease:
        headers["X-Lease-Token"] = lease
    return headers


def _submit(client: TestClient, *, key: str, content: bytes = b"fixture-a") -> dict[str, Any]:
    response = client.post(
        "/v1/transcriptions",
        headers=_client_headers(**{"Idempotency-Key": key}),
        files={"file": ("fixture.wav", content, "audio/wav")},
        data={"model": "fake", "language": "zh", "metadata": '{"source":"e2e"}'},
    )
    assert response.status_code == 202, response.text
    return response.json()


def _register(client: TestClient, worker_id: str) -> None:
    response = client.post(
        "/internal/v1/workers/register",
        headers=_worker_headers(),
        json={
            "worker_id": worker_id,
            "protocol_version": "1",
            "capabilities": {"backend": "fake", "models": ["fake"], "features": []},
        },
    )
    assert response.status_code == 200, response.text


def _claim(client: TestClient, worker_id: str) -> tuple[dict[str, Any], str]:
    response = client.post(
        f"/internal/v1/workers/{worker_id}/jobs/claim",
        headers=_worker_headers(),
        json={"wait_seconds": 0},
    )
    assert response.status_code == 200, response.text
    payload = response.json()
    return payload, payload["lease_token"]


def _mutate(
    client: TestClient,
    operation: str,
    job_id: str,
    worker_id: str,
    lease: str,
    payload: dict[str, Any] | None = None,
):
    return client.post(
        f"/internal/v1/jobs/{job_id}/{operation}?worker_id={worker_id}",
        headers=_worker_headers(lease),
        json=payload or {},
    )


def test_upload_idempotency_auth_and_contract_envelope(client: TestClient):
    first = _submit(client, key="e2e:idempotency:1")
    replay = _submit(client, key="e2e:idempotency:1")
    assert replay["id"] == first["id"]
    assert replay["status"] == "queued"

    # A stable key must not silently accept a different request body.
    conflict = client.post(
        "/v1/transcriptions",
        headers=_client_headers(**{"Idempotency-Key": "e2e:idempotency:1"}),
        files={"file": ("other.wav", b"different", "audio/wav")},
        data={"model": "fake", "language": "zh"},
    )
    assert conflict.status_code == 409, conflict.text
    assert "error" in conflict.json()

    unauthorized = client.get("/v1/transcriptions/does-not-exist")
    assert unauthorized.status_code == 401
    assert "error" in unauthorized.json()


def test_fake_worker_claim_start_complete_result_artifacts_and_lease(client: TestClient):
    job = _submit(client, key="e2e:complete:1")
    _register(client, "worker-a")
    claimed, lease = _claim(client, "worker-a")
    assert claimed["id"] == job["id"]
    assert claimed["status"] == "assigned"
    assert claimed["attempt"] == 1

    input_response = client.get(
        f"/internal/v1/jobs/{job['id']}/input?worker_id=worker-a",
        headers=_worker_headers(lease),
    )
    assert input_response.status_code == 200
    assert input_response.content == b"fixture-a"

    assert _mutate(client, "start", job["id"], "worker-a", lease).status_code == 200
    assert _mutate(
        client, "progress", job["id"], "worker-a", lease, {"progress": 0.5}
    ).status_code == 200
    result = {
        "text": "hello world",
        "language": "zh",
        "segments": [{"start": 0.0, "end": 1.0, "text": "hello world"}],
        "alignment_precision": "segment",
        "backend": "fake",
        "model": "fake",
    }
    completed = _mutate(
        client, "complete", job["id"], "worker-a", lease, {"result": result}
    )
    assert completed.status_code == 200, completed.text
    assert completed.json()["status"] == "completed"

    replay = _mutate(client, "complete", job["id"], "worker-a", lease, {"result": result})
    assert replay.status_code == 200
    assert replay.json()["status"] == "completed"

    read = client.get(f"/v1/transcriptions/{job['id']}", headers=_client_headers())
    assert read.status_code == 200
    assert read.json()["status"] == "completed"
    stored_result = client.get(f"/v1/transcriptions/{job['id']}/result", headers=_client_headers()).json()
    assert stored_result == result | {"alignment_precision": "segment"}
    for artifact in ("json", "txt", "srt"):
        artifact_response = client.get(
            f"/v1/transcriptions/{job['id']}/artifact/{artifact}", headers=_client_headers()
        )
        assert artifact_response.status_code == 200, artifact_response.text

    wrong_lease = _mutate(client, "progress", job["id"], "worker-a", "invalid", {"progress": 1})
    assert wrong_lease.status_code == 403


def test_lease_expiry_requeues_and_rejects_stale_worker(client: TestClient):
    job = _submit(client, key="e2e:lease:1")
    _register(client, "worker-a")
    _register(client, "worker-b")
    first, old_lease = _claim(client, "worker-a")
    assert first["id"] == job["id"]
    time.sleep(1.1)

    second, new_lease = _claim(client, "worker-b")
    assert second["id"] == job["id"]
    assert second["attempt"] == 2
    assert new_lease != old_lease
    stale = _mutate(client, "start", job["id"], "worker-a", old_lease)
    assert stale.status_code == 403


def test_restart_preserves_job_input_and_result(tmp_path: Path):
    db_path = tmp_path / "restart.sqlite3"
    storage = tmp_path / "restart-storage"
    app_one = create_app(db_path=db_path, storage_dir=storage, client_token=CLIENT_TOKEN, worker_token=WORKER_TOKEN)
    with TestClient(app_one) as first_client:
        job = _submit(first_client, key="e2e:restart:1")
        _register(first_client, "worker-a")
        _, lease = _claim(first_client, "worker-a")
        assert _mutate(first_client, "start", job["id"], "worker-a", lease).status_code == 200
        result = {"text": "persisted", "segments": []}
        assert _mutate(first_client, "complete", job["id"], "worker-a", lease, {"result": result}).status_code == 200

    app_two = create_app(db_path=db_path, storage_dir=storage, client_token=CLIENT_TOKEN, worker_token=WORKER_TOKEN)
    with TestClient(app_two) as second_client:
        replay = _submit(second_client, key="e2e:restart:1")
        assert replay["id"] == job["id"]
        assert replay["status"] == "completed"
        assert second_client.get(f"/v1/transcriptions/{job['id']}/result", headers=_client_headers()).json() == result | {"alignment_precision": "none"}


def test_two_workers_cannot_claim_one_job(client: TestClient):
    _submit(client, key="e2e:claim-race:1")
    _register(client, "worker-a")
    _register(client, "worker-b")
    outcomes: list[tuple[int, str]] = []
    lock = threading.Lock()

    def claim(worker_id: str) -> None:
        response = client.post(
            f"/internal/v1/workers/{worker_id}/jobs/claim",
            headers=_worker_headers(),
            json={"wait_seconds": 0},
        )
        with lock:
            outcomes.append((response.status_code, response.json().get("id", "") if response.content else ""))

    threads = [threading.Thread(target=claim, args=(worker,)) for worker in ("worker-a", "worker-b")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sum(status == 200 for status, _ in outcomes) == 1, outcomes
