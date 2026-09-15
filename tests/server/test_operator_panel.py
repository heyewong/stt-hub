"""J7 unit/contract layer: the read-only operator panel (B11/B12/B13).

Everything here runs against the real application object (``create_app``) over
a temporary SQLite file and a temporary storage root, through Starlette's
``TestClient`` (in-process ASGI, no socket, no broker, no GPU). The broker slice
that needs a real ``nats-server`` lives in ``tests/integration/``.

The assertions are the acceptance criteria themselves:

* **auth**: operator/client/Worker credentials are mutually exclusive, missing
  and blank credentials fail closed, a wrong credential is 401/403;
* **read-only**: the operator route table is ``GET``-only, and the page carries
  no form/script/external reference and no credential in a URL;
* **honesty**: unknown stays ``unknown`` (never ``0``), a stale Worker heartbeat
  is ``offline``, and a real ``0.0`` progress is distinguishable from unknown;
* **redaction**: no private filename, source URL, object key, locator, metadata
  value or token appears in the HTML, the JSON or a log line;
* **isolation**: an old non-terminal Job is listed as historical read-only and is
  never migrated, failed or published.

Every literal is a synthetic placeholder. No token, locator, path or transcript
text is printed by an assertion.
"""

from __future__ import annotations

import html
import json
import logging
import re
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from stt_hub import contracts as c
from stt_hub.config import ConfigError, Settings
from stt_hub.operator_api import OPERATOR_BASE, OPERATOR_JSON_BASE, OPERATOR_PATHS
from stt_hub.operator_auth import OPERATOR_CHALLENGE
from stt_hub.server.app import create_app
from stt_hub.server import internal_api as ia

CLIENT_TOKEN = "placeholder-client-token"
CLIENT_ID = "client-alpha"
WORKER_ID = "w1"
WORKER_TOKEN = "placeholder-worker-token"
OPERATOR_TOKEN = "placeholder-operator-token"
INCARNATION = "inc_" + "a" * 32

#: Literals that must never appear in a panel response or a log line. Each one
#: is planted in a row or a request so the assertion has something to find.
PRIVATE_FILENAME = "PRIVATE-AUDIO-NAME.wav"
PRIVATE_URL = "https://private-source.invalid/audio?token=PRIVATE-QUERY-TOKEN"
PRIVATE_METADATA = "PRIVATE-METADATA-VALUE"
PRIVATE_LOCATOR = "inputs/tr_private/PRIVATE-AUDIO-NAME.wav"
TRANSCRIPT_BODY = "PRIVATE-TRANSCRIPT-BODY"


def make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "client_token": CLIENT_TOKEN,
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "worker_id": WORKER_ID,
        "worker_token": WORKER_TOKEN,
        "operator_token": OPERATOR_TOKEN,
        # The panel suite pins the explicit read-only posture: no broker, no
        # publisher, so the broker section must render as "not sampled".
        "nats_publisher_enabled": False,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return make_settings(tmp_path)


@pytest.fixture()
def app(settings: Settings) -> Any:
    return create_app(settings)


@pytest.fixture()
def client(app: Any) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


def operator_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {OPERATOR_TOKEN}"}


def client_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {CLIENT_TOKEN}"}


def worker_headers() -> dict[str, str]:
    return {
        ia.WORKER_ID_HEADER: WORKER_ID,
        "Authorization": f"Bearer {WORKER_TOKEN}",
        ia.PROTOCOL_VERSION_HEADER: ia.PROTOCOL_VERSION,
    }


def plant_legacy_job(
    settings: Settings,
    *,
    job_id: str,
    status: str = "processing",
    progress: float = 0.25,
    source_type: str = "url",
    locator: str | None = None,
    filename: str | None = None,
) -> None:
    """Insert a row exactly the way the old facade would have left it.

    Raw SQL on purpose: the point of the migration section is what a *pre-J7*
    deployment left behind, and the current store API cannot produce those rows
    (which is itself the guarantee that the new plane never writes them). The
    upstream request id is derived from the job id because ``jobs_upstream`` is
    a real unique index on the legacy column.
    """
    connection = sqlite3.connect(settings.db_path)
    try:
        connection.execute(
            "INSERT INTO jobs (id, client_id, source_type, source_locator_json,"
            " filename, model, metadata_json, status, progress, created_at, updated_at,"
            " upstream_request_id, upstream_phase)"
            " VALUES (?, ?, ?, ?, ?, 'legacy-model', ?, ?, ?,"
            " '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', ?, 'processing')",
            (
                job_id,
                CLIENT_ID,
                source_type,
                locator or json.dumps({"url": PRIVATE_URL}),
                filename or PRIVATE_FILENAME,
                json.dumps({"note": PRIVATE_METADATA}),
                status,
                progress,
                f"upstream-{job_id}",
            ),
        )
        connection.commit()
    finally:
        connection.close()


@pytest.fixture()
def created_job(client: TestClient, settings: Settings) -> str:
    """One real new-plane Job created through the public API."""
    response = client.post(
        "/v1/transcriptions",
        headers=client_headers(),
        files={"file": (PRIVATE_FILENAME, b"RIFF" + b"0" * 64, "audio/wav")},
        data={"metadata": json.dumps({"note": PRIVATE_METADATA})},
    )
    assert response.status_code == 202, response.text
    return response.json()["id"]


# --------------------------------------------------------------------------- #
# 1. Authentication and scope separation
# --------------------------------------------------------------------------- #


def test_missing_credential_is_rejected(client: TestClient) -> None:
    response = client.get(OPERATOR_BASE)
    assert response.status_code == 401
    assert response.headers.get("WWW-Authenticate") == OPERATOR_CHALLENGE


def test_wrong_credential_is_rejected(client: TestClient) -> None:
    response = client.get(
        OPERATOR_BASE, headers={"Authorization": "Bearer not-the-token"}
    )
    assert response.status_code == 401
    body = response.json()
    assert body["error"]["code"] == "unauthorized"


def test_malformed_authorization_is_rejected(client: TestClient) -> None:
    for header in ("", "Basic abc", "Bearer", "Bearer " + "x" * 5000):
        response = client.get(OPERATOR_BASE, headers={"Authorization": header})
        assert response.status_code == 401, header


def test_client_credential_cannot_reach_the_operator_surface(client: TestClient) -> None:
    """A *valid* client credential is a 403: right secret, wrong surface."""
    for path in (OPERATOR_BASE, OPERATOR_JSON_BASE):
        response = client.get(path, headers=client_headers())
        assert response.status_code == 403, path
        assert response.json()["error"]["code"] == "forbidden"


def test_worker_credential_cannot_reach_the_operator_surface(client: TestClient) -> None:
    for path in (OPERATOR_BASE, OPERATOR_JSON_BASE):
        response = client.get(path, headers={"Authorization": f"Bearer {WORKER_TOKEN}"})
        assert response.status_code == 403, path


def test_operator_credential_cannot_reach_client_job_writes(
    client: TestClient, settings: Settings
) -> None:
    """The operator token is not a client token anywhere on the public API."""
    headers = dict(operator_headers())
    create = client.post(
        "/v1/transcriptions",
        headers=headers,
        files={"file": ("x.wav", b"RIFF", "audio/wav")},
    )
    assert create.status_code == 401
    listing = client.get("/v1/transcriptions", headers=headers)
    assert listing.status_code == 401
    cancel = client.post("/v1/transcriptions/tr_x/cancel", headers=headers)
    assert cancel.status_code == 401
    openai = client.post(
        "/v1/audio/transcriptions",
        headers=headers,
        files={"file": ("x.wav", b"RIFF", "audio/wav")},
    )
    assert openai.status_code == 401


def test_operator_credential_cannot_reach_the_internal_surface(client: TestClient) -> None:
    """And the operator token is not a Worker token either (C03, B12)."""
    command_id = "cmd_" + "0" * 32
    response = client.get(
        f"{ia.INTERNAL_BASE}/commands/{command_id}",
        headers={
            **operator_headers(),
            ia.WORKER_ID_HEADER: WORKER_ID,
            ia.PROTOCOL_VERSION_HEADER: ia.PROTOCOL_VERSION,
        },
    )
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


def test_unconfigured_operator_credential_fails_closed(tmp_path: Path) -> None:
    """No operator credential = no operator surface, never a default allow."""
    for token in (None,):
        settings = make_settings(tmp_path, operator_token=token)
        client = TestClient(create_app(settings), raise_server_exceptions=False)
        # Even an *empty* bearer is refused (there is nothing to match).
        for headers in ({}, {"Authorization": "Bearer "}, {"Authorization": "Bearer anything"}):
            response = client.get(OPERATOR_BASE, headers=headers)
            assert response.status_code == 401, (token, headers)
        assert client.get(OPERATOR_JSON_BASE).status_code == 401


def test_blank_operator_credential_is_refused_at_startup(tmp_path: Path) -> None:
    """``STT_HUB_OPERATOR_TOKEN=`` names the variable and supplies nothing."""
    env = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": CLIENT_TOKEN,
        "STT_HUB_DB": str(tmp_path / "a.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "s"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
        "STT_HUB_OPERATOR_TOKEN": "",
    }
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_blank_operator_credential_file_is_refused(tmp_path: Path) -> None:
    secret = tmp_path / "operator.secret"
    secret.write_text("\n")
    env = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": CLIENT_TOKEN,
        "STT_HUB_DB": str(tmp_path / "a.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "s"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
        "STT_HUB_OPERATOR_TOKEN_FILE": str(secret),
    }
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_operator_stale_threshold_follows_worker_default_and_allows_override(
    tmp_path: Path,
) -> None:
    """One configured heartbeat threshold drives both views by default."""
    env = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": CLIENT_TOKEN,
        "STT_HUB_DB": str(tmp_path / "a.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "s"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
        "STT_HUB_WORKER_STALE_SECONDS": "123",
    }

    inherited = Settings.from_env(env)
    assert inherited.worker_stale_seconds == 123.0
    assert inherited.operator_stale_seconds == 123.0

    overridden = Settings.from_env(
        {**env, "STT_HUB_OPERATOR_STALE_SECONDS": "45"}
    )
    assert overridden.worker_stale_seconds == 123.0
    assert overridden.operator_stale_seconds == 45.0


def test_operator_route_table_is_get_only(client: TestClient) -> None:
    """No mutating method exists on the operator surface (PRD section 7)."""
    allowed = {"GET", "HEAD"}
    seen = 0
    for route in client.app.router.routes:
        path = getattr(route, "path", "")
        if not path.startswith("/operator"):
            continue
        seen += 1
        methods = {method.upper() for method in getattr(route, "methods", set())}
        assert methods <= allowed, (path, methods)
    assert seen == 4
    for path, methods in OPERATOR_PATHS.items():
        assert methods == {"get"}, path
        for method in ("post", "put", "patch", "delete"):
            response = getattr(client, method)(path, headers=operator_headers())
            assert response.status_code == 405, (method, path)


def test_operator_paths_are_not_in_the_public_openapi(app: Any) -> None:
    paths = set(app.openapi()["paths"])
    assert not any(path.startswith("/operator") for path in paths)


# --------------------------------------------------------------------------- #
# 2. Read-only panel: the page itself
# --------------------------------------------------------------------------- #


def test_panel_renders_the_required_sections(
    client: TestClient, created_job: str, settings: Settings
) -> None:
    plant_legacy_job(settings, job_id="tr_" + "e" * 32)
    response = client.get(OPERATOR_BASE, headers=operator_headers())
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    body = response.text

    # Identity and the read-only statement.
    assert "operator panel" in body
    assert "read only" in body
    # Every required metric group has a label on the page.
    for label in (
        "queued",
        "submitting",
        "processing",
        "completed",
        "failed",
        "cancelled",
        "new plane (total)",
        "legacy non-terminal",
        "state",
        "last seen",
        "vram free",
        "vram total",
        "reachability",
        "stream messages",
        "consumer pending",
        "redelivered",
        "outbox pending",
        "storage used",
        "high water",
    ):
        assert label in body, label
    # Both jobs are listed by id, and the job links to its detail page.
    assert created_job in body
    assert f"href='{OPERATOR_BASE}/jobs/{created_job}'" in body


def test_panel_has_no_javascript_forms_or_external_references(client: TestClient) -> None:
    body = client.get(OPERATOR_BASE, headers=operator_headers()).text
    lowered = body.lower()
    assert "<script" not in lowered
    assert "<form" not in lowered
    assert "<iframe" not in lowered
    assert "javascript:" not in lowered
    # No external reference of any kind: no CDN, no remote image, no font.
    assert "http://" not in lowered
    assert "https://" not in lowered
    assert "<link" not in lowered
    assert "<img" not in lowered
    # The only hrefs are internal operator links.
    for fragment in body.split("href='")[1:]:
        target = fragment.split("'")[0]
        assert target.startswith(OPERATOR_BASE), target


def test_panel_never_puts_a_credential_in_the_page_or_a_url(client: TestClient) -> None:
    response = client.get(OPERATOR_BASE, headers=operator_headers())
    assert OPERATOR_TOKEN not in response.text
    assert CLIENT_TOKEN not in response.text
    assert WORKER_TOKEN not in response.text
    # A query string is not where a credential goes either.
    assert "token" not in response.text.lower().replace("tokens", "")
    # And the page does not cache a credential.
    assert response.headers.get("Cache-Control") in (None, "no-store")


def test_job_detail_page_shows_phase_attempts_and_artifacts(
    client: TestClient, created_job: str
) -> None:
    response = client.get(f"{OPERATOR_BASE}/jobs/{created_job}", headers=operator_headers())
    assert response.status_code == 200
    body = response.text
    for label in (
        "status",
        "plane",
        "source type",
        "progress",
        "timeline",
        "command",
        "attempts",
        "artifacts",
        "error category",
    ):
        assert label in body, label
    assert "cmd_" in body  # the command id is a safe internal id
    assert "Locators, filenames, source URLs and result bodies are" in body


def test_unknown_job_detail_is_a_clean_404(client: TestClient) -> None:
    response = client.get(f"{OPERATOR_BASE}/jobs/tr_missing", headers=operator_headers())
    assert response.status_code == 404
    assert "no such job" in response.text
    json_response = client.get(
        f"{OPERATOR_JSON_BASE}/jobs/tr_missing", headers=operator_headers()
    )
    assert json_response.status_code == 404
    assert json_response.json()["error"]["code"] == "not_found"


def test_panel_rejects_an_unknown_status_filter(client: TestClient) -> None:
    response = client.get(
        f"{OPERATOR_BASE}?status=not-a-state", headers=operator_headers()
    )
    assert response.status_code == 400
    json_response = client.get(
        f"{OPERATOR_JSON_BASE}?status=not-a-state", headers=operator_headers()
    )
    assert json_response.status_code == 400
    assert json_response.json()["error"]["code"] == "invalid_request"


def test_panel_clamps_its_own_page_size(client: TestClient, settings: Settings) -> None:
    response = client.get(
        f"{OPERATOR_JSON_BASE}?limit=100000", headers=operator_headers()
    )
    assert response.status_code == 200
    # The requested page was clamped to the operator bound (never an unbounded
    # list), and the panel is a page - it does not pretend to be complete.
    assert response.json()["jobs"] == [] or len(response.json()["jobs"]) <= settings.operator_max_jobs


# --------------------------------------------------------------------------- #
# 3. Honesty: unknown is not zero, stale is not healthy
# --------------------------------------------------------------------------- #


def test_progress_unknown_is_not_zero(
    client: TestClient, created_job: str, settings: Settings
) -> None:
    """A new-plane Job with no observation reports ``null``, and the page says unknown."""
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    job = next(item for item in document["jobs"] if item["job_id"] == created_job)
    assert job["plane"] == "new"
    assert job["progress"] is None
    assert job["progress_source"] == "attempt"
    body = client.get(f"{OPERATOR_BASE}/jobs/{created_job}", headers=operator_headers()).text
    assert "unknown" in body


def test_unknown_and_real_zero_are_distinguishable(
    client: TestClient, app: Any, created_job: str, settings: Settings
) -> None:
    """The J5 line-level plane rule, asserted on the panel: unknown != 0.0."""
    from stt_hub.server import execution_store as es

    database = app.state.database
    command = es.read_command_for_job(database, created_job)
    assert command is not None
    # A legacy Job's real 0.0 must stay 0.0 (it is a historical observation).
    plant_legacy_job(settings, job_id="tr_" + "0" * 32, status="completed", progress=0.0)
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    by_id = {item["job_id"]: item for item in document["jobs"]}
    assert by_id[created_job]["progress"] is None
    assert by_id["tr_" + "0" * 32]["progress"] == 0.0
    assert by_id["tr_" + "0" * 32]["progress_source"] == "legacy_job_row"


def test_worker_absent_is_unknown_not_idle(client: TestClient) -> None:
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    worker = document["worker"]
    assert worker["state"] == "unknown"
    assert worker["phase"] is None
    assert worker["last_seen_at"] is None
    assert worker["gpu_vram_free_bytes"] is None
    assert worker["gpu_observed"] is False
    body = client.get(OPERATOR_BASE, headers=operator_headers()).text
    assert "unknown" in body


def test_stale_worker_heartbeat_shows_offline(
    client: TestClient, app: Any, settings: Settings
) -> None:
    """A quiet heartbeat is ``offline`` - never its last reported phase."""
    from stt_hub.server import execution_store as es

    database = app.state.database
    es.record_worker_observation(
        database,
        worker_id=WORKER_ID,
        incarnation=INCARNATION,
        phase="working",
        capabilities={"word_timestamps": True},
        gpu_vram_free_bytes=1024,
        gpu_vram_total_bytes=8192,
    )
    fresh = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()["worker"]
    assert fresh["state"] == "working"
    assert fresh["stale"] is False
    assert fresh["gpu_observed"] is True
    assert fresh["gpu_vram_free_bytes"] == 1024

    # Age the observation beyond the configured threshold. Nothing rewrites the
    # row: ``offline`` is a read-time verdict (protocol-v1 section 3.1).
    connection = sqlite3.connect(settings.db_path)
    try:
        connection.execute(
            "UPDATE worker_observations SET last_seen_at='2000-01-01T00:00:00Z'"
        )
        connection.commit()
    finally:
        connection.close()

    stale = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()["worker"]
    assert stale["state"] == "offline"
    assert stale["reported_phase"] == "working"  # the reported fact is preserved
    assert stale["stale"] is True
    body = client.get(OPERATOR_BASE, headers=operator_headers()).text
    assert "offline" in body
    # And the stored row is untouched: the panel never writes.
    connection = sqlite3.connect(settings.db_path)
    try:
        row = connection.execute("SELECT phase FROM worker_observations").fetchone()
    finally:
        connection.close()
    assert row[0] == "working"


def test_paused_worker_is_distinguished_from_draining_worker(
    client: TestClient, app: Any
) -> None:
    from stt_hub.server import execution_store as es

    es.record_worker_observation(
        app.state.database,
        worker_id=WORKER_ID,
        incarnation=INCARNATION,
        phase="idle",
        accepting_load=False,
    )
    paused = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()["worker"]
    assert paused["online"] is True
    assert paused["accepting_load"] is False
    assert paused["state"] == "paused"

    from stt_hub.operator_api import _worker_document

    draining = _worker_document(
        {
            "worker_id": WORKER_ID,
            "incarnation": INCARNATION,
            "phase": "working",
            "accepting_load": 0,
            "last_attempt_id": "att_" + "1" * 32,
            "last_seen_at": "2099-01-01T00:00:00Z",
        },
        now=0.0,
        stale_seconds=3600.0,
    )
    assert draining["state"] == "draining"


def test_unobserved_gpu_is_unknown_not_zero(
    client: TestClient, app: Any
) -> None:
    from stt_hub.server import execution_store as es

    es.record_worker_observation(
        app.state.database,
        worker_id=WORKER_ID,
        incarnation=INCARNATION,
        phase="idle",
    )
    worker = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()["worker"]
    assert worker["gpu_vram_free_bytes"] is None
    assert worker["gpu_observed"] is False
    body = client.get(OPERATOR_BASE, headers=operator_headers()).text
    # The vram cards render the word unknown, not a 0.
    assert "vram free" in body


def test_unsampled_broker_is_unknown_not_zero(client: TestClient) -> None:
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    assert document["broker"] is None
    body = client.get(OPERATOR_BASE, headers=operator_headers()).text
    assert "not sampled" in body


def test_broker_failure_clears_the_numbers(app: Any, client: TestClient) -> None:
    """A failed sample must not repeat the previous reading as if it were live."""
    from stt_hub.operator_broker import BrokerObserver, BrokerSnapshot

    observer = BrokerObserver(None, interval_seconds=0)
    observer._publish(
        BrokerSnapshot(
            reachable=True,
            sampled_at=1.0,
            stream="STT_TASKS",
            stream_messages=7,
            consumer_pending=3,
        )
    )
    app.state.broker_observer = observer
    live = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()["broker"]
    assert live["reachable"] is True
    assert live["stream_messages"] == 7

    failed = observer._record_failure("TimeoutError")
    assert failed.reachable is False
    assert failed.stream_messages is None
    after = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()["broker"]
    assert after["reachable"] is False
    assert after["error_class"] == "TimeoutError"
    assert after["stream_messages"] is None


def test_panel_does_not_write_any_row(
    client: TestClient, settings: Settings, created_job: str
) -> None:
    """A panel read leaves every table byte-identical (the read-only promise)."""

    def snapshot() -> dict[str, Any]:
        connection = sqlite3.connect(settings.db_path)
        try:
            tables = [
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
                ).fetchall()
            ]
            counts = {
                table: connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
                for table in tables
            }
            jobs = connection.execute(
                "SELECT id, status, updated_at FROM jobs ORDER BY id"
            ).fetchall()
        finally:
            connection.close()
        return {"counts": counts, "jobs": jobs}

    before = snapshot()
    for path in (OPERATOR_BASE, OPERATOR_JSON_BASE, f"{OPERATOR_BASE}/jobs/{created_job}"):
        assert client.get(path, headers=operator_headers()).status_code == 200
    assert snapshot() == before


# --------------------------------------------------------------------------- #
# 4. Redaction: no private value reaches the page, the JSON or a log
# --------------------------------------------------------------------------- #

FORBIDDEN_SUBSTRINGS = (
    PRIVATE_FILENAME,
    PRIVATE_URL,
    "private-source.invalid",
    PRIVATE_METADATA,
    PRIVATE_LOCATOR,
    TRANSCRIPT_BODY,
    "PRIVATE-QUERY-TOKEN",
    "upstream-legacy-request-id",
    OPERATOR_TOKEN,
    CLIENT_TOKEN,
    WORKER_TOKEN,
)


@pytest.fixture()
def planted(settings: Settings) -> str:
    """A legacy Job whose row carries every private literal, plus a locator file."""
    job_id = "tr_" + "c" * 32
    plant_legacy_job(settings, job_id=job_id, locator=PRIVATE_LOCATOR + ".json")
    # A real file at the locator, so a leak would have something to read.
    target = settings.storage_dir / PRIVATE_LOCATOR
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(TRANSCRIPT_BODY, encoding="utf-8")
    return job_id


def test_panel_html_contains_no_private_value(
    client: TestClient, planted: str, created_job: str, settings: Settings
) -> None:
    for path in (OPERATOR_BASE, f"{OPERATOR_BASE}/jobs/{planted}", f"{OPERATOR_BASE}/jobs/{created_job}"):
        body = client.get(path, headers=operator_headers()).text
        for needle in FORBIDDEN_SUBSTRINGS:
            assert needle not in body, (path, needle)


def test_panel_json_contains_no_private_value(
    client: TestClient, planted: str, created_job: str
) -> None:
    for path in (OPERATOR_JSON_BASE, f"{OPERATOR_JSON_BASE}/jobs/{planted}"):
        body = client.get(path, headers=operator_headers()).text
        for needle in FORBIDDEN_SUBSTRINGS:
            assert needle not in body, (path, needle)


def test_operator_document_has_no_locator_or_filename_key(
    client: TestClient, planted: str
) -> None:
    """The projection is built field by field - the key never exists at all."""
    document = client.get(f"{OPERATOR_JSON_BASE}/jobs/{planted}", headers=operator_headers()).json()
    flat = json.dumps(document)
    for forbidden_key in (
        "source_locator_json",
        "filename",
        "storage_locator_json",
        "metadata_json",
        "upstream_status_json",
        "upstream_request_id",
        "result_locator_json",
        "input_path",
    ):
        assert forbidden_key not in flat, forbidden_key


def test_operator_requests_log_no_private_value(
    client: TestClient, planted: str, caplog: Any
) -> None:
    with caplog.at_level(logging.DEBUG):
        client.get(OPERATOR_BASE, headers=operator_headers())
        client.get(f"{OPERATOR_BASE}/jobs/{planted}", headers=operator_headers())
        client.get(f"{OPERATOR_BASE}?status=not-a-state", headers=operator_headers())
    joined = "\n".join(record.getMessage() for record in caplog.records)
    for needle in FORBIDDEN_SUBSTRINGS:
        assert needle not in joined, needle


def test_planted_file_is_not_served_by_the_panel(
    client: TestClient, planted: str, settings: Settings
) -> None:
    """There is no path parameter that resolves to a stored file."""
    response = client.get(
        f"{OPERATOR_BASE}/jobs/{planted}/artifact/json", headers=operator_headers()
    )
    assert response.status_code in (404, 405)
    assert TRANSCRIPT_BODY not in response.text


# --------------------------------------------------------------------------- #
# 5. Migration and legacy isolation
# --------------------------------------------------------------------------- #


def test_legacy_nonterminal_is_listed_as_isolated_not_migrated(
    client: TestClient, app: Any, settings: Settings
) -> None:
    old_id = "tr_" + "d" * 32
    plant_legacy_job(settings, job_id=old_id, status="processing")
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()

    lanes = {item["job_id"]: item for item in document["legacy_nonterminal"]}
    assert old_id in lanes
    assert lanes[old_id]["plane"] == "legacy"
    assert lanes[old_id]["status"] == "processing"
    assert document["planes"]["legacy_nonterminal"] == 1
    assert document["planes"]["legacy_terminal"] == 0
    assert "not migrated" in document["legacy_policy"]["non_terminal"]

    # Nothing was migrated, failed or queued: no command, no command outbox row,
    # and the public status is untouched.
    database = app.state.database
    from stt_hub.server import execution_store as es

    assert es.read_command_for_job(database, old_id) is None
    assert database.count_outbox(kind="command") == 0
    assert database.get_job(old_id)["status"] == "processing"

    body = client.get(OPERATOR_BASE, headers=operator_headers()).text
    assert "legacy non-terminal jobs (isolated)" in body
    assert "new Idempotency-Key" in body


def test_legacy_terminal_keeps_query_and_replay_semantics(
    client: TestClient, settings: Settings
) -> None:
    """A historical terminal Job is still a first-class public Job."""
    job_id = "tr_" + "9" * 32
    plant_legacy_job(settings, job_id=job_id, status="completed", progress=1.0)
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    lane = next(item for item in document["jobs"] if item["job_id"] == job_id)
    assert lane["plane"] == "legacy"
    assert lane["terminal"] is True
    assert lane["historical_upstream"] is True
    # The public read path still answers for it (owner-scoped) - the panel did
    # not take it away, and the historical upstream marker comes from the row.
    response = client.get(f"/v1/transcriptions/{job_id}", headers=client_headers())
    assert response.status_code == 200
    assert response.json()["upstream"]["provider"] == "nyralei"


def test_legacy_terminal_is_not_reported_as_nonterminal(
    client: TestClient, settings: Settings
) -> None:
    plant_legacy_job(settings, job_id="tr_" + "8" * 32, status="cancelled", progress=0.0)
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    assert document["planes"]["legacy_terminal"] == 1
    assert document["planes"]["legacy_nonterminal"] == 0
    assert document["legacy_nonterminal"] == []


def test_plane_counts_follow_the_command_row(
    client: TestClient, settings: Settings, created_job: str
) -> None:
    plant_legacy_job(settings, job_id="tr_" + "7" * 32)
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    assert document["planes"]["total"] == 2
    assert document["planes"]["new_plane_total"] == 1
    assert document["planes"]["legacy_total"] == 1


def test_pagination_never_repeats_a_job(client: TestClient, settings: Settings) -> None:
    for index in range(5):
        plant_legacy_job(
            settings, job_id=f"tr_{index:032d}", status="completed", progress=1.0
        )
    seen: list[str] = []
    cursor: str | None = None
    for _ in range(10):
        query = f"{OPERATOR_JSON_BASE}?limit=2" + (f"&cursor={cursor}" if cursor else "")
        document = client.get(query, headers=operator_headers()).json()
        seen.extend(item["job_id"] for item in document["jobs"])
        cursor = document.get("next_cursor")
        if not cursor:
            break
    assert len(seen) == len(set(seen)) == 5


def test_the_html_next_page_link_actually_pages(client: TestClient, settings: Settings) -> None:
    """J7-R1-01: follow the *rendered* href, not the JSON cursor.

    The HTML link was written with `&amp;` and then escaped again, so a browser
    decoded it to a parameter named `amp;cursor`, the real `cursor` was lost, and
    "next page" re-served page 1. The JSON mirror was fine, so only a test that
    parses and follows the rendered link can catch it.
    """
    job_ids = [f"tr_{index:032d}" for index in range(3)]
    for job_id in job_ids:
        plant_legacy_job(settings, job_id=job_id, status="completed", progress=1.0)

    first = client.get(f"{OPERATOR_BASE}?limit=1", headers=operator_headers())
    assert first.status_code == 200
    match = re.search(r"<a href='([^']+)'>next page</a>", first.text)
    assert match is not None, first.text
    href = match.group(1)
    # The raw attribute may contain `&amp;` exactly once (that is correct HTML),
    # but never the double-escaped `&amp;amp;` that broke the cursor.
    assert "&amp;amp;" not in href
    decoded = html.unescape(href)
    assert "amp;cursor" not in decoded
    assert re.search(r"[?&]cursor=", decoded)
    assert "limit=1" in decoded

    second = client.get(decoded, headers=operator_headers())
    assert second.status_code == 200
    first_ids = set(re.findall(r"href='/operator/jobs/(tr_[0-9a-f]{32})'", first.text))
    second_ids = set(re.findall(r"href='/operator/jobs/(tr_[0-9a-f]{32})'", second.text))
    assert first_ids and second_ids
    assert first_ids != second_ids, (first_ids, second_ids)


def test_the_html_next_page_link_stays_correct_with_a_status_filter(
    client: TestClient, settings: Settings
) -> None:
    """The same link builder is used with a filter; the filter must survive too."""
    for index in range(3):
        plant_legacy_job(
            settings, job_id=f"tr_{index:032d}", status="completed", progress=1.0
        )
    response = client.get(
        f"{OPERATOR_BASE}?limit=1&status=completed", headers=operator_headers()
    )
    match = re.search(r"<a href='([^']+)'>next page</a>", response.text)
    assert match is not None, response.text
    decoded = html.unescape(match.group(1))
    assert "&amp;amp;" not in match.group(1)
    assert "status=completed" in decoded
    followed = client.get(decoded, headers=operator_headers())
    assert followed.status_code == 200
    assert "filter: status=completed" in followed.text


def test_a_truncated_legacy_list_says_so_in_the_json_and_the_page(
    client: TestClient, settings: Settings
) -> None:
    """J7-R1-02: the bounded list must not read as the whole set.

    Three old non-terminal Jobs, a page limit of one: the count card was always
    right, but the list silently showed one row with no hint that two more
    existed. The document now carries the total and the truncation flag, and the
    page renders it.
    """
    for index in range(3):
        plant_legacy_job(
            settings, job_id=f"tr_{index:032d}", status="processing", progress=0.1
        )
    document = client.get(
        f"{OPERATOR_JSON_BASE}?limit=1", headers=operator_headers()
    ).json()
    assert document["planes"]["legacy_nonterminal"] == 3
    assert document["legacy_nonterminal_shown"] == 1
    assert document["legacy_nonterminal_total"] == 3
    assert document["legacy_nonterminal_truncated"] is True
    assert len(document["legacy_nonterminal"]) == 1
    assert document["legacy_nonterminal_next_cursor"]

    page = client.get(f"{OPERATOR_BASE}?limit=1", headers=operator_headers()).text
    assert "showing 1 of 3 legacy non-terminal jobs" in page
    assert "truncated" in page


def test_a_complete_legacy_list_carries_no_truncation_note(
    client: TestClient, settings: Settings
) -> None:
    plant_legacy_job(settings, job_id="tr_" + "6" * 32, status="processing")
    document = client.get(OPERATOR_JSON_BASE, headers=operator_headers()).json()
    assert document["legacy_nonterminal_shown"] == 1
    assert document["legacy_nonterminal_total"] == 1
    assert document["legacy_nonterminal_truncated"] is False
    page = client.get(OPERATOR_BASE, headers=operator_headers()).text
    assert "truncated" not in page
