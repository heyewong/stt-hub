"""J4 unit layer: the internal Worker HTTP v1 surface (protocol-v1 sections 3-12).

Everything here runs against the real application object (``create_app``) over a
temporary SQLite file and a temporary storage root, through Starlette's
``TestClient`` (in-process ASGI, no socket, no broker, no GPU). The assertions
are the protocol's own: authentication/scope separation, version negotiation,
payload limits, begin/attempt decisions, source authorization and refresh,
progress as observation, worker status as observation, the result commit
(idempotent/repeat/conflict/stale/terminal), failure classification, exhaustion
settlement, the ACK action table, and H1 (the internal surface is mounted and
nothing else changed).

Every literal is a synthetic placeholder. No token, locator, path or transcript
text is printed by an assertion.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from stt_hub import contracts as c
from stt_hub.config import Settings
from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server import internal_api as ia
from stt_hub.server import jetstream as js
from stt_hub.source_grants import SourceGrantIssuer
from stt_hub.server.app import create_app

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"

CLIENT_TOKEN = "placeholder-client-token"
CLIENT_ID = "client-alpha"
WORKER_ID = "w1"
WORKER_TOKEN = "placeholder-worker-token"
INCARNATION = "inc_" + "a" * 32

BASE = ia.INTERNAL_BASE


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


def make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "client_token": CLIENT_TOKEN,
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "worker_id": WORKER_ID,
        "worker_token": WORKER_TOKEN,
        # J5 default is "publisher on"; this suite tests the mounted internal
        # surface, so its apps pin the explicit read-only posture.
        "nats_publisher_enabled": False,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@pytest.fixture()
def app(tmp_path: Path) -> Any:
    return create_app(make_settings(tmp_path))


@pytest.fixture()
def client(app: Any) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


def worker_headers(**overrides: str) -> dict[str, str]:
    headers = {
        ia.WORKER_ID_HEADER: WORKER_ID,
        "Authorization": f"Bearer {WORKER_TOKEN}",
        ia.PROTOCOL_VERSION_HEADER: ia.PROTOCOL_VERSION,
    }
    headers.update(overrides)
    return headers


def client_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {CLIENT_TOKEN}"}


def accept_command(
    app: Any,
    *,
    required_capabilities: list[str] | None = None,
    source_locator_json: str | None = None,
    status: str | None = None,
    source_type: str = "upload",
    diarize: bool = False,
    min_speakers: int | None = None,
    max_speakers: int | None = None,
    language: str | None = None,
) -> tuple[str, str]:
    """Create one canonical command + Job through the J2 store."""
    command_id = es.new_command_id()
    job_id = "tr_" + uuid.uuid4().hex
    payload = es.command_payload_json(
        command_id=command_id,
        job_id=job_id,
        source_type=source_type,
        required_capabilities=required_capabilities or [],
        model="synthetic-v1",
    )
    es.accept_command(
        app.state.database,
        client_id=CLIENT_ID,
        source_type=source_type,
        source_locator_json=source_locator_json
        or json.dumps({"kind": "file", "key": "inputs/placeholder.bin"}),
        model="synthetic-v1",
        outbox_payload_json=payload,
        required_capabilities=required_capabilities or [],
        job_id=job_id,
        command_id=command_id,
        size_bytes=1024,
        diarize=diarize,
        min_speakers=min_speakers,
        max_speakers=max_speakers,
        language=language,
    )
    if status is not None:
        app.state.database.set_status(job_id, status)
    return command_id, job_id


def begin_body(command_id: str, job_id: str, **overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "protocol_version": ia.PROTOCOL_VERSION,
        "command_id": command_id,
        "job_id": job_id,
        "worker_id": WORKER_ID,
        "incarnation": INCARNATION,
        "start_request_id": "sr_" + uuid.uuid4().hex,
        "capabilities": {
            "word_timestamps": False,
            "diarization": True,
            "models": ["synthetic-v1"],
        },
        "broker": {
            "stream": "STT_TASKS",
            "consumer": "stt-worker",
            "delivery_count": 1,
            "redelivered": False,
        },
    }
    body.update(overrides)
    return body


RESULT = {
    "text": "placeholder transcript body",
    "language": "zh",
    "segments": [
        {"text": "placeholder segment one", "start": None, "end": None, "speaker": "SYNTHETIC_SPEAKER_00"}
    ],
    "alignment_precision": "none",
    "backend": "synthetic",
    "model": "synthetic-v1",
    "schema_version": "1",
}


def do_begin(client: TestClient, body: dict[str, Any]) -> Any:
    return client.post(f"{BASE}/attempts/begin", json=body, headers=worker_headers())


def attempt_for(client: TestClient, app: Any, **kwargs: Any) -> tuple[str, str, str]:
    command_id, job_id = accept_command(app, **kwargs)
    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 200, response.text
    return command_id, job_id, response.json()["attempt_id"]


# --------------------------------------------------------------------------- #
# 1. Authentication, scope separation and version negotiation
# --------------------------------------------------------------------------- #


def test_internal_surface_is_mounted_and_not_advertised(client: TestClient, app: Any) -> None:
    assert ia.INTERNAL_BASE == "/internal/v1"
    registered = {getattr(route, "path", "") for route in app.router.routes}
    assert {
        f"{BASE}/attempts/begin",
        f"{BASE}/attempts/{{attempt_id}}/source",
        f"{BASE}/attempts/{{attempt_id}}/progress",
        f"{BASE}/attempts/{{attempt_id}}/result-artifact",
        f"{BASE}/attempts/{{attempt_id}}/complete",
        f"{BASE}/attempts/{{attempt_id}}/fail",
        f"{BASE}/worker/status",
        f"{BASE}/commands/{{command_id}}",
    } <= registered
    # Protocol-v1 section 3: not part of public v1. The public OpenAPI document
    # must not mention it at all.
    assert "/internal/" not in json.dumps(app.openapi())


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {ia.WORKER_ID_HEADER: WORKER_ID},
        {"Authorization": f"Bearer {WORKER_TOKEN}"},
        {ia.WORKER_ID_HEADER: "someone-else", "Authorization": f"Bearer {WORKER_TOKEN}",
         ia.PROTOCOL_VERSION_HEADER: "1"},
        {ia.WORKER_ID_HEADER: WORKER_ID, "Authorization": "Bearer not-the-worker-token",
         ia.PROTOCOL_VERSION_HEADER: "1"},
        {ia.WORKER_ID_HEADER: WORKER_ID, "Authorization": f"Bearer {CLIENT_TOKEN}",
         ia.PROTOCOL_VERSION_HEADER: "1"},
    ],
)
def test_internal_requires_the_worker_credential(client: TestClient, headers: dict[str, str]) -> None:
    response = client.post(f"{BASE}/attempts/begin", json={}, headers=headers)
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


def test_unconfigured_worker_secret_refuses_every_internal_call(tmp_path: Path) -> None:
    app = create_app(make_settings(tmp_path, worker_token=None))
    client = TestClient(app, raise_server_exceptions=False)
    response = client.post(f"{BASE}/attempts/begin", json={}, headers=worker_headers())
    assert response.status_code == 401


def test_client_credential_cannot_reach_internal_and_worker_credential_cannot_write_jobs(
    client: TestClient,
) -> None:
    assert client.get(f"{BASE}/commands/cmd_{'0' * 32}", headers=client_headers()).status_code == 401
    # The Worker credential is not a client credential: the public write path
    # must refuse it (scope separation, protocol-v1 section 3).
    public = client.post(
        "/v1/transcriptions/from-url",
        json={"url": "https://example.invalid/a.wav"},
        headers={"Authorization": f"Bearer {WORKER_TOKEN}"},
    )
    assert public.status_code == 401


def test_protocol_version_header_and_body_are_both_required(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    # Missing header.
    response = client.post(
        f"{BASE}/attempts/begin",
        json=begin_body(command_id, job_id),
        headers={ia.WORKER_ID_HEADER: WORKER_ID, "Authorization": f"Bearer {WORKER_TOKEN}"},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "version_unsupported"
    # Header present, body version different.
    response = client.post(
        f"{BASE}/attempts/begin",
        json=begin_body(command_id, job_id, protocol_version="2"),
        headers=worker_headers(),
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "version_unsupported"


def test_internal_error_envelope_is_the_internal_vocabulary_and_leaks_nothing(
    client: TestClient, app: Any
) -> None:
    command_id, job_id = accept_command(app)
    response = client.post(
        f"{BASE}/attempts/begin",
        json=begin_body(command_id, job_id, incarnation="not-an-incarnation"),
        headers=worker_headers(),
    )
    assert response.status_code == 400
    body = response.json()
    assert body["error"]["code"] in ia.INTERNAL_ERROR_CODES
    assert set(body["error"]) == {"code", "message", "retryable", "request_id"}
    assert response.headers["X-Internal-Error"] == body["error"]["code"]
    text = response.text
    for secret in (WORKER_TOKEN, INCARNATION, "inputs/placeholder.bin"):
        assert secret not in text


# --------------------------------------------------------------------------- #
# 2. Payload limits
# --------------------------------------------------------------------------- #


def test_oversized_generic_body_is_refused_by_the_byte_ceiling(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    body = begin_body(command_id, job_id)
    body["padding"] = "x" * 70_000
    response = client.post(f"{BASE}/attempts/begin", json=body, headers=worker_headers())
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "invalid_payload"


def test_small_observation_bodies_have_their_own_ceiling(client: TestClient, app: Any) -> None:
    _, _, attempt_id = attempt_for(client, app)
    response = client.post(
        f"{BASE}/attempts/{attempt_id}/progress",
        json={"protocol_version": "1", "progress": 0.5, "padding": "x" * 9000},
        headers=worker_headers(),
    )
    assert response.status_code == 413


def test_malformed_json_is_invalid_payload(client: TestClient) -> None:
    response = client.post(
        f"{BASE}/attempts/begin",
        content=b"{not json",
        headers={**worker_headers(), "Content-Type": "application/json"},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_payload"


# --------------------------------------------------------------------------- #
# 3. begin and attempt lifecycle (protocol-v1 section 4)
# --------------------------------------------------------------------------- #


def test_begin_execute_authorizes_exactly_one_attempt(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 200
    body = response.json()
    assert body["action"] == "execute"
    assert body["command_id"] == command_id
    assert body["job_id"] == job_id
    assert body["command_state"] == "sent"
    assert body["source"]["source_type"] == "upload"
    assert body["source"]["authorization"]["token"]
    attempts = es.read_attempt_history(app.state.database, command_id)
    assert len(attempts) == 1
    assert attempts[0]["state"] == "active"
    assert attempts[0]["broker_delivery_count"] == 1


def test_begin_options_carry_the_public_speaker_bounds_to_the_worker(
    client: TestClient, app: Any
) -> None:
    """B10-R1-01: a public request's numbers survive to the begin response.

    The end-to-end shape of the defect: the public API accepted
    ``min_speakers``/``max_speakers`` (and required the diarization capability),
    but nothing carried the numbers past the Server, so the Worker ran with its
    own 1/10 and the client saw no signal. This test drives the **public** create
    and then the internal begin, so the values asserted here are the ones the
    Worker would forward into ``BackendRequest``.
    """
    created = client.post(
        "/v1/transcriptions",
        files={"file": ("placeholder.wav", b"RIFFplaceholder", "audio/wav")},
        data={"diarize": "true", "min_speakers": "3", "max_speakers": "3", "language": "zh"},
        headers=client_headers(),
    )
    assert created.status_code == 202, created.text
    job_id = created.json()["id"]
    assert created.json()["min_speakers"] == 3
    assert created.json()["max_speakers"] == 3
    command_id = app.state.database.connection.execute(
        "SELECT id FROM execution_commands WHERE job_id=?", (job_id,)
    ).fetchone()["id"]

    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 200
    body = response.json()
    assert body["action"] == "execute"
    assert set(body["options"]) == {
        "diarize",
        "min_speakers",
        "max_speakers",
        "model",
        "language",
    }
    assert body["options"]["diarize"] is True
    assert body["options"]["min_speakers"] == 3
    assert body["options"]["max_speakers"] == 3
    assert body["options"]["language"] == "zh"
    assert body["options"]["model"]
    # The command body itself stays minimal (protocol-v1 section 2): no numbers
    # were smuggled into the broker message.
    payload = json.loads(
        app.state.database.connection.execute(
            "SELECT payload_json FROM outbox WHERE job_id=?", (job_id,)
        ).fetchone()["payload_json"]
    )
    assert "min_speakers" not in payload and "max_speakers" not in payload
    assert payload["protocol_version"] == ia.PROTOCOL_VERSION == "1"


def test_begin_options_are_null_when_the_job_named_no_bounds(
    client: TestClient, app: Any
) -> None:
    """The field is always present on ``execute``, with an honest ``null``.

    A missing bound is a fact ("the Job named none"), not an error, and it is the
    Worker - not the Server - that resolves it against its own fallback.
    """
    command_id, job_id = accept_command(app)
    body = do_begin(client, begin_body(command_id, job_id)).json()
    assert body["options"]["diarize"] is False
    assert body["options"]["min_speakers"] is None
    assert body["options"]["max_speakers"] is None


def test_begin_options_do_not_bump_the_protocol_version(client: TestClient, app: Any) -> None:
    """The additive field is v1: an unsupported version is still refused.

    The fix must not become "protocol v2 by accident". The version negotiation is
    exactly what it was, and the option object only ever appears on a v1 begin.
    """
    command_id, job_id = accept_command(app, required_capabilities=["diarization"], diarize=True)
    refused = client.post(
        f"{BASE}/attempts/begin",
        json=begin_body(command_id, job_id, protocol_version="2"),
        headers=worker_headers(**{ia.PROTOCOL_VERSION_HEADER: "2"}),
    )
    assert refused.status_code == 400
    assert refused.json()["error"]["code"] == "version_unsupported"
    assert "options" not in refused.json()
    accepted = do_begin(client, begin_body(command_id, job_id))
    assert accepted.status_code == 200
    assert accepted.json()["options"]["diarize"] is True


def test_begin_replay_with_the_same_start_request_id_returns_the_same_attempt(
    client: TestClient, app: Any
) -> None:
    command_id, job_id = accept_command(app)
    body = begin_body(command_id, job_id)
    first = do_begin(client, body)
    second = do_begin(client, body)
    assert first.json()["attempt_id"] == second.json()["attempt_id"]
    assert second.json()["reason"] == "replay"
    assert len(es.read_attempt_history(app.state.database, command_id)) == 1


def test_begin_replay_for_another_command_is_refused(client: TestClient, app: Any) -> None:
    first_command, first_job = accept_command(app)
    second_command, second_job = accept_command(app)
    body = begin_body(first_command, first_job, start_request_id="sr_fixed")
    assert do_begin(client, body).status_code == 200
    reused = do_begin(client, begin_body(second_command, second_job, start_request_id="sr_fixed"))
    assert reused.status_code == 400
    assert reused.json()["error"]["code"] == "invalid_payload"
    assert reused.json()["reason"] == "start_request_id_reused_for_other_command"


def test_a_new_incarnation_supersedes_and_never_reuses_the_old_attempt(
    client: TestClient, app: Any
) -> None:
    command_id, job_id = accept_command(app)
    first = do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "a" * 32))
    second = do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "b" * 32))
    assert first.json()["attempt_id"] != second.json()["attempt_id"]
    history = es.read_attempt_history(app.state.database, command_id)
    states = sorted(row["state"] for row in history)
    assert states == ["active", "superseded"]
    active = next(row for row in history if row["state"] == "active")
    assert active["id"] == second.json()["attempt_id"]


def test_missing_or_wrong_delivery_facts_are_refused(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    body = begin_body(command_id, job_id)
    body["broker"].pop("delivery_count")
    assert do_begin(client, body).status_code == 400
    body = begin_body(command_id, job_id, broker={"delivery_count": 1})
    assert do_begin(client, body).status_code == 400
    body = begin_body(command_id, job_id, broker={"delivery_count": 0, "redelivered": False})
    assert do_begin(client, body).status_code == 400


def test_begin_skips_a_terminal_job_and_a_satisfied_command(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    app.state.database.set_status(job_id, "cancelled")
    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 200
    assert response.json()["action"] == "skip"
    assert es.read_attempt_history(app.state.database, command_id) == []


def test_begin_reports_a_missing_capability_and_settles_the_job_permanently(
    client: TestClient, app: Any
) -> None:
    command_id, job_id = accept_command(app, required_capabilities=["word_timestamps"])
    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 400
    body = response.json()
    assert body["error"]["code"] == "capability_unsupported"
    assert body["action"] == "reject"
    assert body["unsupported_capabilities"] == ["word_timestamps"]
    assert app.state.database.get_job(job_id)["status"] == "failed"
    assert es.read_command(app.state.database, command_id)["state"] == "failed"
    # The refusal is terminal: the redelivery is a skip, never a retry loop.
    assert do_begin(client, begin_body(command_id, job_id)).json()["action"] == "skip"


# --------------------------------------------------------------------------- #
# 4. Source authorization (protocol-v1 section 7)
# --------------------------------------------------------------------------- #


def test_source_returns_a_short_lived_grant_for_the_current_attempt(
    client: TestClient, app: Any
) -> None:
    _, _, attempt_id = attempt_for(client, app)
    response = client.post(
        f"{BASE}/attempts/{attempt_id}/source",
        json={"protocol_version": "1", "attempt_id": attempt_id},
        headers=worker_headers(),
    )
    assert response.status_code == 200
    source = response.json()["source"]
    assert source["expires_at"].endswith("Z") and len(source["expires_at"]) == 20
    assert source["authorization"]["expires_at"] == source["expires_at"]
    # J5: the grant is a signed, attempt-bound token (not a 32-hex nonce), and an
    # upload source is served through the same-origin content route.
    assert source["authorization"]["scheme"] == "source-grant"
    token = source["authorization"]["token"]
    assert token.startswith("sg1.")
    grant = SourceGrantIssuer.from_settings(app.state.settings).verify(
        token, attempt_id=attempt_id
    )
    assert grant.attempt_id == attempt_id
    assert source["content_url"].endswith(f"/attempts/{attempt_id}/source-content")
    assert "presigned_url" not in source
    assert len(source["identity"]["sha256"]) == 64
    # No locator, path or URL is ever returned.
    assert "placeholder.bin" not in response.text
    assert "inputs/" not in response.text


def test_a_garage_source_is_answered_with_a_short_lived_presigned_url(
    tmp_path: Path
) -> None:
    """C04/protocol-v1 section 7: the Server signs; the Worker holds no credential.

    A ``garage`` Job has no durable local bytes, so the source route answers a
    presigned URL signed with the **Server's** credential plus an expiry. The
    bucket/key never appear in a public document, and the signature is not
    persisted anywhere.
    """
    app = create_app(
        make_settings(
            tmp_path,
            garage_endpoint="https://objects.invalid",
            garage_bucket="stt-audio",
            garage_access_key="<garage-fixture-key-b>",
            garage_secret_key="placeholder-secret",
        )
    )
    client = TestClient(app, raise_server_exceptions=False)
    identity = {"bucket": "stt-audio", "key": "clips/a.wav", "version_id": "v-7"}
    calls: list[tuple] = []

    def presigner(bucket: str, key: str, expires_in: int, version_id: str | None = None) -> str:
        calls.append((bucket, key, expires_in, version_id))
        return "https://objects.invalid/stt-audio/clips/a.wav?X-Amz-Signature=PLACEHOLDER"

    app.state.deps.garage_presigner = presigner

    command_id, job_id = accept_command(
        app,
        source_type="garage",
        source_locator_json=json.dumps(identity),
    )
    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 200, response.text
    attempt_id = response.json()["attempt_id"]

    source = client.post(
        f"{BASE}/attempts/{attempt_id}/source",
        json={"protocol_version": "1"},
        headers=worker_headers(),
    )
    assert source.status_code == 200, source.text
    document = source.json()["source"]
    assert document["source_type"] == "garage"
    assert document["presigned_url"].startswith("https://objects.invalid/")
    assert document["presigned_expires_at"] == document["expires_at"]
    assert "content_url" not in document
    assert calls and calls[0][0] == "stt-audio" and calls[0][1] == "clips/a.wav"
    assert calls[0][3] == "v-7"
    # The signature is not persisted on the Job row (it is per-fetch material).
    row = app.state.database.get_job(job_id)
    assert "Signature" not in (row.get("source_locator_json") or "")
    assert "X-Amz" not in (row.get("source_locator_json") or "")
    app.state.database.close()


def test_source_refresh_is_a_new_grant_each_time(client: TestClient, app: Any) -> None:
    _, _, attempt_id = attempt_for(client, app)
    first = client.post(
        f"{BASE}/attempts/{attempt_id}/source", json={"protocol_version": "1"}, headers=worker_headers()
    ).json()["source"]
    second = client.post(
        f"{BASE}/attempts/{attempt_id}/source", json={"protocol_version": "1"}, headers=worker_headers()
    ).json()["source"]
    assert first["authorization"]["token"] != second["authorization"]["token"]


def test_source_is_refused_for_a_superseded_attempt_and_for_a_terminal_job(
    client: TestClient, app: Any
) -> None:
    command_id, job_id = accept_command(app)
    first = do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "a" * 32))
    old_attempt = first.json()["attempt_id"]
    do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "b" * 32))
    stale = client.post(
        f"{BASE}/attempts/{old_attempt}/source", json={"protocol_version": "1"}, headers=worker_headers()
    )
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "stale_attempt"

    app.state.database.cancel_job(job_id)
    terminal = client.post(
        f"{BASE}/attempts/{old_attempt}/source", json={"protocol_version": "1"}, headers=worker_headers()
    )
    assert terminal.status_code == 409
    assert terminal.json()["error"]["code"] == "terminal_job"


def test_source_without_a_durable_identity_is_source_unavailable(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    # Blank the durable source identity: the honest answer is "unavailable",
    # never a made-up locator.
    app.state.database._write(
        lambda connection: connection.execute(
            "UPDATE jobs SET source_locator_json='' WHERE id=?", (job_id,)
        )
    )
    response = do_begin(client, begin_body(command_id, job_id))
    assert response.status_code == 200
    assert "source" not in response.json()
    attempt_id = response.json()["attempt_id"]
    unavailable = client.post(
        f"{BASE}/attempts/{attempt_id}/source", json={"protocol_version": "1"}, headers=worker_headers()
    )
    assert unavailable.status_code == 409
    assert unavailable.json()["error"]["code"] == "source_unavailable"


# --------------------------------------------------------------------------- #
# 5. progress and worker status are observation only
# --------------------------------------------------------------------------- #


def test_progress_is_recorded_for_the_current_attempt_only(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    attempt_id = do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "a" * 32)).json()[
        "attempt_id"
    ]
    ok = client.post(
        f"{BASE}/attempts/{attempt_id}/progress",
        json={"protocol_version": "1", "progress": 0.5},
        headers=worker_headers(),
    )
    assert ok.status_code == 200
    row = es.read_attempt(app.state.database, attempt_id)
    assert row["reported_progress"] == 0.5
    assert row["last_activity_at"] is not None

    do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "b" * 32))
    stale = client.post(
        f"{BASE}/attempts/{attempt_id}/progress",
        json={"protocol_version": "1", "progress": 0.9},
        headers=worker_headers(),
    )
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "stale_attempt"


def test_progress_rejects_out_of_range_values(client: TestClient, app: Any) -> None:
    _, _, attempt_id = attempt_for(client, app)
    for value in (-0.1, 1.5, True, "half"):
        response = client.post(
            f"{BASE}/attempts/{attempt_id}/progress",
            json={"protocol_version": "1", "progress": value},
            headers=worker_headers(),
        )
        assert response.status_code == 400, value


def test_worker_status_writes_worker_observations_and_nothing_else(
    client: TestClient, app: Any
) -> None:
    command_id, job_id, attempt_id = attempt_for(client, app)
    before = es.read_attempt(app.state.database, attempt_id)
    response = client.post(
        f"{BASE}/worker/status",
        json={
            "protocol_version": "1",
            "worker_id": WORKER_ID,
            "incarnation": INCARNATION,
            "phase": "working",
            "capabilities": {"word_timestamps": False, "diarization": True, "models": ["synthetic-v1"]},
            "current_command_id": command_id,
            "reported_progress": 0.25,
            "gpu": {"vram_free_bytes": 0, "vram_total_bytes": 0},
        },
        headers=worker_headers(),
    )
    assert response.status_code == 200
    assert response.json()["last_seen_at"]
    observation = es.get_worker_observation(app.state.database.connection, WORKER_ID)
    assert observation["phase"] == "working"
    assert observation["incarnation"] == INCARNATION
    assert observation["last_seen_at"]
    assert observation["gpu_vram_free_bytes"] == 0
    assert observation["last_attempt_id"] == attempt_id
    assert json.loads(observation["capabilities_json"])["models"] == ["synthetic-v1"]
    # Observation only (protocol-v1 sections 3.1/12): no canonical state moved,
    # and the status body's reported_progress did NOT touch the attempt.
    after = es.read_attempt(app.state.database, attempt_id)
    assert after["reported_progress"] == before["reported_progress"]
    assert after["state"] == "active"
    assert app.state.database.get_job(job_id)["status"] != "completed"


def test_worker_status_keeps_unknown_gpu_null_not_zero(client: TestClient, app: Any) -> None:
    response = client.post(
        f"{BASE}/worker/status",
        json={
            "protocol_version": "1",
            "worker_id": WORKER_ID,
            "incarnation": INCARNATION,
            "phase": "idle",
            "capabilities": {},
            "gpu": None,
        },
        headers=worker_headers(),
    )
    assert response.status_code == 200
    observation = es.get_worker_observation(app.state.database.connection, WORKER_ID)
    assert observation["gpu_vram_free_bytes"] is None
    assert observation["gpu_vram_total_bytes"] is None


def test_worker_status_records_accepting_load_false(client: TestClient, app: Any) -> None:
    response = client.post(
        f"{BASE}/worker/status",
        json={
            "protocol_version": "1",
            "worker_id": WORKER_ID,
            "incarnation": INCARNATION,
            "phase": "idle",
            "accepting_load": False,
            "capabilities": {},
        },
        headers=worker_headers(),
    )
    assert response.status_code == 200
    assert response.json()["accepting_load"] is False
    observation = es.get_worker_observation(app.state.database.connection, WORKER_ID)
    assert observation["accepting_load"] == 0


def test_worker_status_rejects_non_boolean_accepting_load(client: TestClient) -> None:
    response = client.post(
        f"{BASE}/worker/status",
        json={
            "protocol_version": "1",
            "worker_id": WORKER_ID,
            "incarnation": INCARNATION,
            "phase": "idle",
            "accepting_load": 0,
            "capabilities": {},
        },
        headers=worker_headers(),
    )
    assert response.status_code == 400


def test_worker_status_validates_phase_and_error_class(client: TestClient) -> None:
    base = {
        "protocol_version": "1",
        "worker_id": WORKER_ID,
        "incarnation": INCARNATION,
        "capabilities": {},
    }
    bad_phase = client.post(
        f"{BASE}/worker/status", json={**base, "phase": "running"}, headers=worker_headers()
    )
    assert bad_phase.status_code == 400
    missing_class = client.post(
        f"{BASE}/worker/status", json={**base, "phase": "error"}, headers=worker_headers()
    )
    assert missing_class.status_code == 400
    ok = client.post(
        f"{BASE}/worker/status",
        json={**base, "phase": "error", "error_class": "pipeline_stalled"},
        headers=worker_headers(),
    )
    assert ok.status_code == 200


def test_worker_status_rejects_an_unknown_capability(client: TestClient) -> None:
    response = client.post(
        f"{BASE}/worker/status",
        json={
            "protocol_version": "1",
            "worker_id": WORKER_ID,
            "incarnation": INCARNATION,
            "phase": "idle",
            "capabilities": {"telepathy": True},
        },
        headers=worker_headers(),
    )
    assert response.status_code == 400


# --------------------------------------------------------------------------- #
# 6. complete: the result commit (protocol-v1 section 8)
# --------------------------------------------------------------------------- #


def _complete(client: TestClient, attempt_id: str, result: dict[str, Any]) -> Any:
    return client.post(
        f"{BASE}/attempts/{attempt_id}/complete",
        json={"protocol_version": "1", "result": result},
        headers=worker_headers(),
    )


def test_inline_complete_is_accepted_once_and_is_idempotent(client: TestClient, app: Any) -> None:
    command_id, job_id, attempt_id = attempt_for(client, app)
    first = _complete(client, attempt_id, RESULT)
    assert first.status_code == 200
    body = first.json()
    assert body["action"] == "accepted"
    assert body["job_state"] == "completed"
    assert body["command_state"] == "satisfied"
    assert len(body["sha256"]) == 64

    job = app.state.database.get_job(job_id)
    assert job["status"] == "completed"
    assert job["result_sha256"] == body["sha256"]
    assert es.read_command(app.state.database, command_id)["state"] == "satisfied"
    assert es.read_attempt(app.state.database, attempt_id)["state"] == "done"

    repeat = _complete(client, attempt_id, RESULT)
    assert repeat.status_code == 200
    assert repeat.json()["action"] == "already_accepted"
    assert repeat.json()["sha256"] == body["sha256"]


def test_complete_after_the_job_is_terminal_is_a_terminal_refusal(client: TestClient, app: Any) -> None:
    _, job_id, attempt_id = attempt_for(client, app)
    accepted = _complete(client, attempt_id, RESULT)
    assert accepted.status_code == 200
    body_digest = accepted.json()["sha256"]
    different = dict(RESULT, text="a different placeholder body")
    late = _complete(client, attempt_id, different)
    assert late.status_code == 409
    # The attempt already owns a committed artifact, so the classification is
    # `conflict_result` (J2-R1-L4 orders "already accepted / conflict" before the
    # generic terminal answer). Both are 409 and the Worker ACKs either way;
    # what matters is that the Job is reported terminal and unchanged.
    assert late.json()["error"]["code"] == "conflict_result"
    assert late.json()["job_state"] == "completed"
    assert app.state.database.get_job(job_id)["result_sha256"] == body_digest


def test_complete_from_a_superseded_attempt_changes_nothing(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    old = do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "a" * 32)).json()[
        "attempt_id"
    ]
    do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "b" * 32))
    job_before = app.state.database.get_job(job_id)
    response = _complete(client, old, RESULT)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "stale_attempt"
    job_after = app.state.database.get_job(job_id)
    assert job_after["status"] == job_before["status"] != "completed"
    assert job_after["result_sha256"] is None
    assert es.list_artifacts(app.state.database.connection, job_id) == []


@pytest.mark.parametrize(
    "mutate",
    [
        lambda document: {k: v for k, v in document.items() if k != "language"},
        lambda document: dict(document, extra="not-in-the-frozen-schema"),
        lambda document: dict(document, alignment_precision="char"),
        lambda document: dict(
            document,
            segments=[{"text": "x", "speaker": None, "unknown_key": 1}],
        ),
        lambda document: dict(document, segments=[{"speaker": None}]),
        lambda document: dict(document, schema_version="2"),
    ],
)
def test_complete_rejects_a_non_canonical_result(
    client: TestClient, app: Any, mutate: Any
) -> None:
    _, _, attempt_id = attempt_for(client, app)
    response = _complete(client, attempt_id, mutate(dict(RESULT)))
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_payload"


def test_artifact_upload_then_complete_commits_the_same_way(client: TestClient, app: Any) -> None:
    _, job_id, attempt_id = attempt_for(client, app)
    payload = json.dumps(RESULT).encode("utf-8")
    upload = client.post(
        f"{BASE}/attempts/{attempt_id}/result-artifact",
        content=payload,
        headers={**worker_headers(), "Content-Type": "application/json"},
    )
    assert upload.status_code == 200
    artifact = upload.json()
    assert artifact["size_bytes"] == len(payload)
    complete = client.post(
        f"{BASE}/attempts/{attempt_id}/complete",
        json={"protocol_version": "1", "artifact": artifact},
        headers=worker_headers(),
    )
    assert complete.status_code == 200
    assert complete.json()["action"] == "accepted"
    artifacts = es.list_artifacts(app.state.database.connection, job_id)
    committed = [row for row in artifacts if row["state"] == "committed"]
    assert len(committed) == 1
    assert committed[0]["sha256"] == artifact["sha256"]
    file_store = app.state.internal_file_store
    assert file_store.exists(committed[0]["storage_locator_json"], expected_sha256=artifact["sha256"])


def test_complete_referencing_an_unknown_artifact_is_refused(client: TestClient, app: Any) -> None:
    _, _, attempt_id = attempt_for(client, app)
    response = client.post(
        f"{BASE}/attempts/{attempt_id}/complete",
        json={
            "protocol_version": "1",
            "artifact": {"artifact_id": "art_" + "0" * 32, "sha256": "a" * 64, "size_bytes": 10},
        },
        headers=worker_headers(),
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_payload"


def test_complete_requires_exactly_one_payload_shape(client: TestClient, app: Any) -> None:
    _, _, attempt_id = attempt_for(client, app)
    both = client.post(
        f"{BASE}/attempts/{attempt_id}/complete",
        json={
            "protocol_version": "1",
            "result": RESULT,
            "artifact": {"artifact_id": "art_" + "0" * 32, "sha256": "a" * 64, "size_bytes": 1},
        },
        headers=worker_headers(),
    )
    assert both.status_code == 400
    neither = client.post(
        f"{BASE}/attempts/{attempt_id}/complete",
        json={"protocol_version": "1"},
        headers=worker_headers(),
    )
    assert neither.status_code == 400


# --------------------------------------------------------------------------- #
# 7. fail: classification, exhaustion and terminal priority (section 9)
# --------------------------------------------------------------------------- #


def _fail(client: TestClient, attempt_id: str, error_class: str) -> Any:
    return client.post(
        f"{BASE}/attempts/{attempt_id}/fail",
        json={"protocol_version": "1", "error_class": error_class, "message": "placeholder"},
        headers=worker_headers(),
    )


def test_permanent_failure_is_durable_then_ackable(client: TestClient, app: Any) -> None:
    command_id, job_id, attempt_id = attempt_for(client, app)
    response = _fail(client, attempt_id, "invalid_input")
    assert response.status_code == 200
    assert response.json()["action"] == "accepted"
    assert app.state.database.get_job(job_id)["status"] == "failed"
    assert es.read_command(app.state.database, command_id)["state"] == "failed"
    assert es.read_attempt(app.state.database, attempt_id)["state"] == "failed"
    # The terminal Job makes every later begin a skip.
    assert do_begin(client, begin_body(command_id, job_id)).json()["action"] == "skip"


def test_transient_failure_writes_no_canonical_state(client: TestClient, app: Any) -> None:
    command_id, job_id, attempt_id = attempt_for(client, app)
    response = _fail(client, attempt_id, "pipeline_stalled")
    assert response.status_code == 200
    assert response.json() == {
        "action": "retry",
        "retryable": True,
        "attempt_id": attempt_id,
        "job_state": None,
        "command_state": None,
    }
    assert app.state.database.get_job(job_id)["status"] == "queued"
    assert es.read_command(app.state.database, command_id)["state"] == "sent"
    assert es.read_attempt(app.state.database, attempt_id)["state"] == "active"


def test_exhaustion_settles_the_command_and_never_downgrades_completed(
    client: TestClient, app: Any
) -> None:
    command_id, job_id, attempt_id = attempt_for(client, app)
    response = _fail(client, attempt_id, "delivery_exhausted")
    assert response.status_code == 200
    assert response.json()["command_state"] == "exhausted"
    job = app.state.database.get_job(job_id)
    assert job["status"] == "failed"
    assert json.loads(job["error_json"])["code"] == "upstream_failed"

    # A completed Job must never be downgraded by a late exhaustion report.
    other_command, other_job, other_attempt = attempt_for(client, app)
    assert _complete(client, other_attempt, RESULT).status_code == 200
    late = _fail(client, other_attempt, "delivery_exhausted")
    assert late.status_code == 200
    assert late.json()["action"] == "skip"
    assert app.state.database.get_job(other_job)["status"] == "completed"


def test_the_fail_body_ceiling_matches_protocol_section_three(
    client: TestClient, app: Any
) -> None:
    """J4-R1-L3: ``fail`` is ordinary internal JSON (64 KiB), not an 8 KiB observation.

    protocol-v1 section 3 caps ``progress``/``worker/status`` at 8 KiB and every
    other internal JSON body at ``STT_HUB_INTERNAL_JSON_MAX_BYTES`` (64 KiB). A
    ``message`` just under the ordinary ceiling must be accepted; one just over it
    is a 413 with the same internal code.
    """
    command_id, job_id, attempt_id = attempt_for(client, app)
    accepted = client.post(
        f"{BASE}/attempts/{attempt_id}/fail",
        json={
            "protocol_version": "1",
            "error_class": "invalid_input",
            "message": "x" * 12_000,
        },
        headers=worker_headers(),
    )
    assert accepted.status_code == 200, accepted.text

    # A second attempt for the over-budget case (the first Job is now failed).
    command_id, job_id, attempt_id = attempt_for(client, app)
    oversized = client.post(
        f"{BASE}/attempts/{attempt_id}/fail",
        content=json.dumps(
            {
                "protocol_version": "1",
                "error_class": "invalid_input",
                "message": "x" * 70_000,
            }
        ).encode("utf-8"),
        headers={**worker_headers(), "Content-Type": "application/json"},
    )
    assert oversized.status_code == 413, oversized.text
    assert oversized.json()["error"]["code"] == "invalid_payload"


def test_fail_from_a_stale_attempt_is_refused(client: TestClient, app: Any) -> None:
    command_id, job_id = accept_command(app)
    old = do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "a" * 32)).json()[
        "attempt_id"
    ]
    do_begin(client, begin_body(command_id, job_id, incarnation="inc_" + "b" * 32))
    response = _fail(client, old, "invalid_input")
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "stale_attempt"
    assert app.state.database.get_job(job_id)["status"] == "queued"


# --------------------------------------------------------------------------- #
# 8. crash-recovery query (protocol-v1 section 3)
# --------------------------------------------------------------------------- #


def test_command_recovery_reports_terminality_and_an_accepted_result(
    client: TestClient, app: Any
) -> None:
    command_id, job_id, attempt_id = attempt_for(client, app)
    before = client.get(f"{BASE}/commands/{command_id}", headers=worker_headers())
    assert before.status_code == 200
    assert before.json()["action"] == "execute"
    assert before.json()["current_attempt_id"] == attempt_id

    assert _complete(client, attempt_id, RESULT).status_code == 200
    after = client.get(f"{BASE}/commands/{command_id}", headers=worker_headers())
    body = after.json()
    assert body["action"] == "skip"
    assert body["command_state"] == "satisfied"
    assert body["job_state"] == "completed"
    assert body["accepted_result"]["sha256"] == app.state.database.get_job(job_id)["result_sha256"]
    assert body["current_attempt_id"] is None
    assert body["attempts"][0]["state"] == "done"


def test_command_recovery_refuses_an_unknown_id(client: TestClient) -> None:
    response = client.get(f"{BASE}/commands/cmd_{'0' * 32}", headers=worker_headers())
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_payload"


# --------------------------------------------------------------------------- #
# 9. H1: mounting the internal surface changed nothing else
# --------------------------------------------------------------------------- #


def test_public_create_writes_exactly_one_command_in_the_job_transaction(
    client: TestClient, app: Any
) -> None:
    """J5 cutover: a public create writes ONE ``kind='command'`` publish intent.

    The internal surface being mounted is irrelevant here - this is the public
    create path, and after the atomic cutover it must produce exactly one
    command row and exactly one command publish intent, with the legacy submit
    kind nowhere in sight. This application is the explicit read-only shape -
    ``STT_HUB_JS_PUBLISHER_ENABLED`` is set to false, so there is no outbox
    consumer and nothing may silently retire or translate the command. (The
    producer and the consumer are independent concerns: the *shape* of what a
    create writes is asserted here; that a production entrypoint must have a
    consumer is asserted in ``tests/deploy/test_entrypoint.py``.)
    """
    settings = app.state.settings
    assert settings.nats_publisher_enabled is False
    assert app.state.deps.publisher_enabled is False
    assert js.active_outbox_consumer(
        settings, legacy_dispatcher_active=True
    ) == "legacy_dispatcher"

    created = client.post(
        "/v1/transcriptions",
        files={"file": ("placeholder.wav", b"RIFFplaceholder", "audio/wav")},
        headers=client_headers(),
    )
    assert created.status_code == 202, created.text
    job_id = created.json()["id"]
    rows = [
        dict(row)
        for row in app.state.database.connection.execute(
            "SELECT kind, command_id, status FROM outbox WHERE job_id=?", (job_id,)
        ).fetchall()
    ]
    assert len(rows) == 1, rows
    assert rows[0]["kind"] == "command"
    assert rows[0]["command_id"] is not None
    assert rows[0]["status"] == "pending"
    commands = app.state.database.connection.execute(
        "SELECT id, state FROM execution_commands WHERE job_id=?", (job_id,)
    ).fetchall()
    assert len(commands) == 1
    assert commands[0]["state"] == "pending"
    assert commands[0]["id"] == rows[0]["command_id"]
    # J5 columns: a new-plane Job answers progress: null (no observation yet) and
    # never carries an upstream correlation.
    body = created.json()
    assert body["progress"] is None
    assert body["upstream"] == {"provider": None, "request_id": None}
    assert body["dispatch_attempts"] == 0


def test_public_readiness_and_routes_are_unchanged_by_the_internal_surface(
    client: TestClient,
) -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").status_code in {200, 503}
    assert c.FACADE_STATES  # contracts untouched


# --------------------------------------------------------------------------- #
# J4-R1-01: the artifact route shares the inline route's canonical gate
# --------------------------------------------------------------------------- #

#: The same six shapes the inline ``complete`` already refused. J4-R1-01 was that
#: the ``result-artifact`` route accepted all of them - non-JSON bytes included -
#: because the canonical check lived in this HTTP layer instead of the shared
#: store gate. Each case is now refused at upload time.
_NON_CANONICAL_UPLOADS = (
    ("not-json", b"this is not json at all"),
    ("json-but-not-object", b'["text"]'),
    ("wrong-schema-version", b'{"text":"t","language":"zh","segments":[],"alignment_precision":"none","backend":"b","model":"m","schema_version":"2"}'),
    ("unknown-top-level-key", b'{"text":"t","language":"zh","segments":[],"alignment_precision":"none","backend":"b","model":"m","schema_version":"1","surprise":1}'),
    ("missing-language", b'{"text":"t","segments":[],"alignment_precision":"none","backend":"b","model":"m","schema_version":"1"}'),
    ("segments-not-a-list", b'{"text":"t","language":"zh","segments":{},"alignment_precision":"none","backend":"b","model":"m","schema_version":"1"}'),
)


@pytest.mark.parametrize(
    "name,payload", _NON_CANONICAL_UPLOADS, ids=[n for n, _ in _NON_CANONICAL_UPLOADS]
)
def test_artifact_upload_refuses_a_non_canonical_result(
    client: TestClient, app: Any, name: str, payload: bytes
) -> None:
    """J4-R1-01 regression: the artifact route is no longer a weaker gate."""
    _, job_id, attempt_id = attempt_for(client, app)
    upload = client.post(
        f"{BASE}/attempts/{attempt_id}/result-artifact",
        content=payload,
        headers={**worker_headers(), "Content-Type": "application/json"},
    )
    assert upload.status_code == 400, upload.text
    assert upload.json()["error"]["code"] == "invalid_payload"
    # No canonical state, and not even a staged artifact row.
    assert es.list_artifacts(app.state.database.connection, job_id) == []
    assert app.state.database.get_job(job_id)["status"] != "completed"


def test_artifact_upload_size_is_checked_against_the_stored_bytes(
    client: TestClient, app: Any
) -> None:
    """J4-R1-01: a declared size that does not match the bytes is refused."""
    _, job_id, attempt_id = attempt_for(client, app)
    payload = json.dumps(RESULT).encode("utf-8")
    upload = client.post(
        f"{BASE}/attempts/{attempt_id}/result-artifact",
        content=payload,
        headers={**worker_headers(), "Content-Type": "application/json"},
    )
    assert upload.status_code == 200
    artifact = upload.json()
    complete = client.post(
        f"{BASE}/attempts/{attempt_id}/complete",
        json={"protocol_version": "1", "artifact": dict(artifact, size_bytes=artifact["size_bytes"] + 1)},
        headers=worker_headers(),
    )
    assert complete.status_code == 400
    assert complete.json()["error"]["code"] == "invalid_payload"
    committed = [
        row
        for row in es.list_artifacts(app.state.database.connection, job_id)
        if row["state"] == "committed"
    ]
    assert committed == []
    assert app.state.database.get_job(job_id)["status"] != "completed"
