"""J10 HTTP contract tests over the real ASGI intake and result projection."""

from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace

import httpx
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.server import execution_store as es
from stt_hub.server.app import create_app


TOKEN = "placeholder-j10-token"
CLIENT_ID = "client-j10"


def _settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "client_token": TOKEN,
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "jobs.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "nats_publisher_enabled": False,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def _headers(key: str | None = None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {TOKEN}"}
    if key is not None:
        headers["Idempotency-Key"] = key
    return headers


def _post(client: TestClient, *, key: str | None = None, data: dict[str, str] | None = None):
    return client.post(
        "/v1/speech_to_text",
        headers=_headers(key),
        files={"file": ("synthetic.wav", b"RIFF" + b"j10", "audio/wav")},
        data={"model": "synthetic-v1", **(data or {})},
    )


def test_profile_refusals_happen_before_a_job_is_accepted(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        for data, code in (
            ({"stream": "true"}, "unsupported_option"),
            ({"timestamp_level": "word"}, "unsupported_option"),
            ({"response_format": "json"}, "unsupported_option"),
            ({"word_timestamps": "true"}, "invalid_request"),
        ):
            response = _post(client, data=data)
            assert response.status_code == 400
            assert response.json()["error"]["code"] == code
        assert sum(app.state.database.count_jobs_by_status().values()) == 0
    finally:
        app.state.database.close()


def test_unavailable_execution_returns_retryable_error_with_durable_job_id(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="j10-unavailable")
        assert response.status_code == 502
        assert response.json()["error"]["code"] == "upstream_unavailable"
        job_id = response.headers["X-STT-Job-ID"]
        row = app.state.database.get_job(job_id)
        assert row is not None and row["status"] == "queued"
    finally:
        app.state.database.close()


def test_upload_size_limit_is_shared_with_canonical_intake(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path, max_upload_bytes=4))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client)
        assert response.status_code == 413
        assert response.json()["error"]["code"] == "payload_too_large"
        assert sum(app.state.database.count_jobs_by_status().values()) == 0
    finally:
        app.state.database.close()


def test_storage_high_water_is_checked_before_j10_spooling(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path, storage_high_water_bytes=1))
    (app.state.settings.storage_dir / "existing.bin").write_bytes(b"xx")
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client)
        assert response.status_code == 507
        assert response.json()["error"]["code"] == "storage_full"
        assert sum(app.state.database.count_jobs_by_status().values()) == 0
    finally:
        app.state.database.close()


def test_completed_idempotent_replay_returns_minimax_shape(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        first = _post(client, key="j10-replay", data={"language": "en"})
        assert first.status_code == 502
        job_id = first.headers["X-STT-Job-ID"]
        row = app.state.database.get_job(job_id)
        assert row is not None
        document = {
            "text": "hello from J10",
            "language": "en",
            "alignment_precision": "segment",
            "backend": "synthetic",
            "model": "synthetic-v1",
            "schema_version": "2",
            "segments": [
                {"text": "hello", "start": 0.0, "end": 1.2, "speaker": "S1"},
                {"text": "from J10", "start": 1.2, "end": 2.7, "speaker": "S2"},
            ],
        }
        payload = json.dumps(document, separators=(",", ":")).encode()
        command = es.read_command_for_job(app.state.database, job_id)
        assert command is not None
        attempt = es.begin_attempt(
            app.state.database,
            command_id=command["id"],
            job_id=job_id,
            worker_id="worker-j10",
            incarnation="inc_" + "2" * 32,
            start_request_id="start-j10-replay",
            delivery_count=1,
            redelivered=False,
        )
        assert attempt.action == "execute"
        outcome = es.submit_result(
            app.state.database,
            attempt_id=attempt.attempt_id,
            file_store=es.ResultFileStore(app.state.settings.storage_dir),
            inline_result_json=payload,
        )
        assert outcome.kind == "accepted"

        replay = _post(client, key="j10-replay", data={"language": "en"})
        assert replay.status_code == 200
        assert replay.json() == {
            "text": "hello from J10",
            "language": "en",
            "duration": 2.7,
            "segments": [
                {"id": 0, "text": "hello", "start": 0.0, "end": 1.2, "speaker": "S1"},
                {"id": 1, "text": "from J10", "start": 1.2, "end": 2.7, "speaker": "S2"},
            ],
            "n_speakers": 2,
        }
        counts = app.state.database.count_jobs_by_status()
        assert counts.get("completed") == 1
        assert sum(counts.values()) == 1
    finally:
        app.state.database.close()


def test_idempotency_conflict_and_no_key_consequence_use_shared_intake(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        first = _post(client, key="j10-conflict", data={"language": "en"})
        assert first.status_code == 502
        conflict = _post(client, key="j10-conflict", data={"language": "fr"})
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "idempotency_conflict"

        one = _post(client)
        two = _post(client)
        assert one.status_code == two.status_code == 502
        counts = app.state.database.count_jobs_by_status()
        assert sum(counts.values()) == 3
    finally:
        app.state.database.close()


def test_failed_and_cancelled_terminal_states_are_not_mapped_as_success(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        failed = _post(client, key="j10-failed")
        failed_id = failed.headers["X-STT-Job-ID"]
        app.state.database.set_status(failed_id, "submitting")
        app.state.database.set_status(failed_id, "failed")
        replay_failed = _post(client, key="j10-failed")
        assert replay_failed.status_code == 502
        assert replay_failed.json()["error"]["code"] == "upstream_failed"

        cancelled = _post(client, key="j10-cancelled")
        cancelled_id = cancelled.headers["X-STT-Job-ID"]
        assert app.state.database.cancel_job(cancelled_id)["status"] == "cancelled"
        replay_cancelled = _post(client, key="j10-cancelled")
        assert replay_cancelled.status_code == 409
        assert replay_cancelled.json()["error"]["code"] == "invalid_state"
    finally:
        app.state.database.close()


def test_timeout_keeps_accepted_job_queued_and_returns_job_id(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path, speech_sync_wait_seconds=0.02))
    deps = app.state.deps
    deps.publisher_enabled = True
    deps.publisher_error = None
    deps.publisher_loop = SimpleNamespace(running=True, connected=True)
    es.record_worker_observation(
        deps.database,
        worker_id="worker-j10",
        incarnation="inc_" + "1" * 32,
        phase="idle",
    )
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="j10-timeout")
        assert response.status_code == 504
        assert response.json()["error"]["code"] == "upstream_timeout"
        job_id = response.headers["X-STT-Job-ID"]
        row = deps.database.get_job_for_client(job_id, CLIENT_ID)
        assert row is not None and row["status"] == "queued"
    finally:
        app.state.database.close()


def test_enabled_but_disconnected_broker_is_retryable_and_keeps_job_queued(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    deps = app.state.deps
    deps.publisher_enabled = True
    deps.publisher_error = None
    deps.publisher_loop = SimpleNamespace(running=True, connected=False)
    es.record_worker_observation(
        deps.database,
        worker_id="worker-j10",
        incarnation="inc_" + "3" * 32,
        phase="idle",
    )
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="j10-broker-disconnected")
        assert response.status_code == 502
        assert response.json()["error"]["code"] == "upstream_unavailable"
        job_id = response.headers["X-STT-Job-ID"]
        row = deps.database.get_job_for_client(job_id, CLIENT_ID)
        assert row is not None and row["status"] == "queued"
    finally:
        app.state.database.close()


def test_client_disconnect_does_not_cancel_accepted_job(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path, speech_sync_wait_seconds=0.15))
    deps = app.state.deps
    deps.publisher_enabled = True
    deps.publisher_error = None
    deps.publisher_loop = SimpleNamespace(running=True, connected=True)
    es.record_worker_observation(
        deps.database,
        worker_id="worker-j10",
        incarnation="inc_" + "4" * 32,
        phase="idle",
    )

    async def disconnect() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://j10.test") as client:
            task = asyncio.create_task(
                client.post(
                    "/v1/speech_to_text",
                    headers=_headers("j10-disconnect"),
                    files={"file": ("synthetic.wav", b"RIFFj10", "audio/wav")},
                    data={"model": "synthetic-v1"},
                )
            )
            row = None
            for _ in range(100):
                row = deps.database.find_job_by_idempotency_key(CLIENT_ID, "j10-disconnect")
                if row is not None:
                    break
                await asyncio.sleep(0.005)
            assert row is not None
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            # Let the detached sync handler finish its bounded wait before the
            # test closes the database; the route never writes cancellation.
            await asyncio.sleep(0.2)

    try:
        asyncio.run(disconnect())
        row = deps.database.find_job_by_idempotency_key(CLIENT_ID, "j10-disconnect")
        assert row is not None
        assert row["status"] in {"queued", "submitting"}
        assert row["status"] not in {"cancelled", "failed"}
    finally:
        app.state.database.close()


def test_bearer_authentication_still_applies(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = client.post(
            "/v1/speech_to_text",
            files={"file": ("synthetic.wav", b"RIFF", "audio/wav")},
            data={"model": "synthetic-v1"},
        )
        assert response.status_code == 401
        assert response.json()["error"]["code"] == "unauthorized"
    finally:
        app.state.database.close()
