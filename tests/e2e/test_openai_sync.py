"""OpenAI synchronous profile: opt-in, bounded wait, honest rendering.

The frozen Alpha behaviour is preserved: without an explicit
``STT_OPENAI_SYNC_MODE=sync`` the entry point still answers ``202``.  When the
mode is enabled the route waits for the already-accepted canonical Job and
renders its persisted result; a timeout leaves that Job queued.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient

from stt_hub.config import ConfigError, Settings
from stt_hub.server import execution_store as es
from stt_hub.server.app import create_app


TOKEN = "placeholder-openai-sync-token"
CLIENT_ID = "client-openai-sync"
PATH = "/v1/audio/transcriptions"

DOCUMENT = {
    "text": "hello from sync",
    "language": "en",
    "alignment_precision": "segment",
    "backend": "synthetic",
    "model": "synthetic-v1",
    "schema_version": "2",
    "segments": [
        {"text": "hello", "start": 0.0, "end": 1.2, "speaker": "S1"},
        {"text": "from sync", "start": 1.2, "end": 2.7, "speaker": "S2"},
    ],
}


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


def _headers(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}", "Idempotency-Key": key}


def _post(client: TestClient, *, key: str, data: dict[str, str] | None = None):
    return client.post(
        PATH,
        headers=_headers(key),
        files={"file": ("synthetic.wav", b"RIFF" + b"sync", "audio/wav")},
        data={"model": "synthetic-v1", **(data or {})},
    )


def _make_execution_available(app) -> None:
    deps = app.state.deps
    deps.publisher_enabled = True
    deps.publisher_error = None
    deps.publisher_loop = SimpleNamespace(running=True, connected=True)
    es.record_worker_observation(
        deps.database,
        worker_id="worker-sync",
        incarnation="inc_" + "3" * 32,
        phase="idle",
    )


def _complete_job(app, job_id: str) -> None:
    payload = json.dumps(DOCUMENT, separators=(",", ":")).encode()
    command = es.read_command_for_job(app.state.database, job_id)
    assert command is not None
    attempt = es.begin_attempt(
        app.state.database,
        command_id=command["id"],
        job_id=job_id,
        worker_id="worker-sync",
        incarnation="inc_" + "3" * 32,
        start_request_id="start-openai-sync",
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


def _completed_replay(
    tmp_path: Path,
    *,
    key: str,
    data: dict[str, str] | None = None,
    settings_overrides: dict[str, object] | None = None,
):
    overrides: dict[str, object] = {
        "openai_sync_mode": "sync",
        "openai_sync_wait_seconds": 0.02,
    }
    overrides.update(settings_overrides or {})
    app = create_app(_settings(tmp_path, **overrides))
    _make_execution_available(app)
    client = TestClient(app, raise_server_exceptions=False)
    try:
        first = _post(client, key=key, data=data)
        assert first.status_code == 504
        job_id = first.headers["X-STT-Job-ID"]
        _complete_job(app, job_id)
        return app, client, _post(client, key=key, data=data)
    finally:
        client.close()


def test_default_mode_remains_a_202_job(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="sync-default")
        assert response.status_code == 202
        assert response.json()["object"] == "transcription"
        assert "segments" not in response.json()
    finally:
        client.close()
        app.state.database.close()


def test_json_mode_returns_text_from_persisted_result(tmp_path: Path) -> None:
    app, client, response = _completed_replay(tmp_path, key="sync-json")
    try:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("application/json")
        assert response.json() == {"text": "hello from sync"}
    finally:
        client.close()
        app.state.database.close()


def test_text_mode_returns_plain_text(tmp_path: Path) -> None:
    app, client, response = _completed_replay(
        tmp_path, key="sync-text", data={"response_format": "text"}
    )
    try:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")
        assert response.text == "hello from sync"
    finally:
        client.close()
        app.state.database.close()


def test_srt_mode_renders_persisted_segments(tmp_path: Path) -> None:
    app, client, response = _completed_replay(
        tmp_path, key="sync-srt", data={"response_format": "srt"}
    )
    try:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("application/x-subrip")
        assert response.text == (
            "1\n00:00:00,000 --> 00:00:01,200\nhello\n\n"
            "2\n00:00:01,200 --> 00:00:02,700\nfrom sync\n"
        )
    finally:
        client.close()
        app.state.database.close()


def test_verbose_json_keeps_only_honest_fields(tmp_path: Path) -> None:
    app, client, response = _completed_replay(
        tmp_path, key="sync-verbose", data={"response_format": "verbose_json"}
    )
    try:
        assert response.status_code == 200
        assert response.json() == {
            "task": "transcribe",
            "language": "en",
            "duration": 2.7,
            "text": "hello from sync",
            "segments": [
                {"id": 0, "start": 0.0, "end": 1.2, "text": "hello", "speaker": "S1"},
                {
                    "id": 1,
                    "start": 1.2,
                    "end": 2.7,
                    "text": "from sync",
                    "speaker": "S2",
                },
            ],
        }
        assert "tokens" not in response.json()["segments"][0]
    finally:
        client.close()
        app.state.database.close()


def test_timeout_leaves_the_job_queued(tmp_path: Path) -> None:
    app = create_app(
        _settings(
            tmp_path,
            openai_sync_mode="sync",
            openai_sync_wait_seconds=0.02,
        )
    )
    _make_execution_available(app)
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="sync-timeout")
        assert response.status_code == 504
        assert response.json()["error"]["code"] == "upstream_timeout"
        job_id = response.headers["X-STT-Job-ID"]
        assert app.state.database.get_job(job_id)["status"] == "queued"
    finally:
        client.close()
        app.state.database.close()


def test_sync_mode_takes_precedence_over_the_legacy_refusal(tmp_path: Path) -> None:
    app = create_app(
        _settings(
            tmp_path,
            openai_sync_enabled=True,
            openai_sync_mode="sync",
            openai_sync_wait_seconds=0.02,
        )
    )
    _make_execution_available(app)
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="sync-precedence")
        assert response.status_code == 504
        assert response.json()["error"]["code"] == "upstream_timeout"
    finally:
        client.close()
        app.state.database.close()


def test_refuse_mode_is_explicit_and_accepts_no_job(tmp_path: Path) -> None:
    app = create_app(_settings(tmp_path, openai_sync_mode="refuse"))
    client = TestClient(app, raise_server_exceptions=False)
    try:
        response = _post(client, key="sync-refuse")
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "unsupported_option"
        assert sum(app.state.database.count_jobs_by_status().values()) == 0
    finally:
        client.close()
        app.state.database.close()


def test_config_reads_and_validates_the_mode(tmp_path: Path) -> None:
    environ = {
        "STT_HUB_CLIENT_TOKEN": TOKEN,
        "STT_HUB_DB": str(tmp_path / "facade.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
        "STT_HUB_SINGLE_PROCESS": "true",
    }
    assert Settings.from_env(environ).openai_sync_mode == "async"
    assert (
        Settings.from_env({**environ, "STT_OPENAI_SYNC_MODE": "sync"}).openai_sync_mode
        == "sync"
    )
    assert (
        Settings.from_env(
            {**environ, "STT_OPENAI_SYNC_TIMEOUT_SECONDS": "12"}
        ).openai_sync_wait_seconds
        == 12.0
    )
    with pytest.raises(ConfigError):
        Settings.from_env({**environ, "STT_OPENAI_SYNC_MODE": "sometimes"})


def test_srt_refuses_instead_of_inventing_missing_timing() -> None:
    from stt_hub import openai_sync

    document = {
        "text": "no timing",
        "language": "en",
        "segments": [{"text": "no timing", "start": None, "end": None}],
    }
    with pytest.raises(ValueError):
        openai_sync.render_srt(document)


def test_verbose_json_preserves_null_timing_without_guessing() -> None:
    from stt_hub import openai_sync

    document = {
        "text": "no timing",
        "language": "en",
        "segments": [{"text": "no timing", "start": None, "end": None}],
    }
    media_type, body = openai_sync.render_response(document, "verbose_json")
    assert media_type == "application/json"
    assert body["duration"] is None
    assert body["segments"] == [
        {"id": 0, "start": None, "end": None, "text": "no timing"}
    ]
