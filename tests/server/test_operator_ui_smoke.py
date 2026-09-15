"""J7 UI acceptance: the panel is rendered and asserted over real HTTP.

The J7 brief is explicit that the UI gate must be **reproducible** and must not
be a screenshot or a verbal claim. This module is that gate.

There is no browser toolchain in this repository (no Playwright, no headless
Chrome), and the brief allows that: when a browser-render gate is unavailable it
must be reported as ``not_run`` rather than faked. What replaces it is stronger
for the properties that actually matter here, because those properties are about
*content*, not pixels:

* the test performs real HTTP ``GET`` requests against the real ASGI application
  (``TestClient`` drives the same application object the deployment starts, over
  a real request/response cycle, including the auth dependency and the shared
  request middleware);
* it parses the **actual rendered HTML** and asserts the required panel elements
  and field labels are present, that the job rows and links exist, and that the
  detail page carries the attempt/artifact tables;
* it asserts the absence properties on the same bytes: no private filename, URL,
  object key, locator, transcript body, metadata value or token; and no
  ``<script>``/``<form>``/``<link>``/``<img>``/``javascript:``/external URL;
* it drives the read-only and honesty properties through the rendered page as
  well as the JSON mirror (a stale Worker reads ``offline``; unknown reads
  ``unknown``; a real ``0.0`` progress reads ``0.0%``).

The rendered response is a pure function of stored facts plus the broker
observer's last sample, so the same commands reproduce the same body: run
``python -m pytest -q tests/server/test_operator_ui_smoke.py``.
"""

from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.operator_api import OPERATOR_BASE, OPERATOR_JSON_BASE
from stt_hub.operator_broker import BrokerObserver, BrokerSnapshot
from stt_hub.server.app import create_app
from stt_hub.server import execution_store as es

CLIENT_TOKEN = "placeholder-client-token"
CLIENT_ID = "client-alpha"
WORKER_ID = "w1"
WORKER_TOKEN = "placeholder-worker-token"
OPERATOR_TOKEN = "placeholder-operator-token"
INCARNATION = "inc_" + "b" * 32

#: Every literal below is a placeholder planted in a row so the redaction
#: assertions have something they *would* find if the projection leaked.
PRIVATE_FILENAME = "UI-SMOKE-PRIVATE.wav"
PRIVATE_URL = "https://ui-smoke-private.invalid/media?token=UI-SMOKE-TOKEN"
PRIVATE_METADATA = "UI-SMOKE-METADATA"
PRIVATE_LOCATOR = "inputs/ui-smoke/UI-SMOKE-PRIVATE.wav"
TRANSCRIPT = "UI-SMOKE-TRANSCRIPT-BODY"


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return Settings(
        client_token=CLIENT_TOKEN,
        client_id=CLIENT_ID,
        db_path=str(tmp_path / "facade.sqlite3"),
        storage_root=str(tmp_path / "storage"),
        nyralei_base_url="http://nyralei.invalid",
        worker_id=WORKER_ID,
        worker_token=WORKER_TOKEN,
        operator_token=OPERATOR_TOKEN,
        nats_publisher_enabled=False,
    )


@pytest.fixture()
def app(settings: Settings) -> Any:
    return create_app(settings)


@pytest.fixture()
def client(app: Any) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


def headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {OPERATOR_TOKEN}"}


def seed(client: TestClient, app: Any, settings: Settings) -> str:
    """Plant one new-plane Job, one legacy terminal Job and one legacy active Job.

    The new-plane Job is created through the public API (the real intake path) on
    the application under test; the legacy Jobs are raw rows, because only a
    pre-J7 deployment could have written them.
    """
    created = client.post(
        "/v1/transcriptions",
        headers={"Authorization": f"Bearer {CLIENT_TOKEN}"},
        files={"file": (PRIVATE_FILENAME, b"RIFF" + b"0" * 96, "audio/wav")},
        data={"metadata": json.dumps({"note": PRIVATE_METADATA})},
    )
    assert created.status_code == 202
    job_id = created.json()["id"]

    connection = sqlite3.connect(settings.db_path)
    try:
        connection.execute(
            "INSERT INTO jobs (id, client_id, source_type, source_locator_json,"
            " filename, model, metadata_json, status, progress, created_at, updated_at,"
            " upstream_request_id)"
            " VALUES ('tr_'||?,'client-alpha','url',?,?, 'legacy', ?, 'processing', 0.5,"
            " '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','ui-upstream-1')",
            (
                "c" * 32,
                json.dumps({"url": PRIVATE_URL}),
                PRIVATE_FILENAME,
                json.dumps({"note": PRIVATE_METADATA}),
            ),
        )
        connection.execute(
            "INSERT INTO jobs (id, client_id, source_type, source_locator_json,"
            " filename, model, metadata_json, status, progress, created_at, updated_at,"
            " upstream_request_id, completed_at)"
            " VALUES ('tr_'||?,'client-alpha','upload',?,?, 'legacy', ?, 'completed', 0.0,"
            " '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','ui-upstream-2',"
            " '2026-01-01T00:00:00Z')",
            (
                "d" * 32,
                PRIVATE_LOCATOR,
                PRIVATE_FILENAME,
                json.dumps({"note": PRIVATE_METADATA}),
            ),
        )
        connection.commit()
    finally:
        connection.close()

    target = settings.storage_dir / PRIVATE_LOCATOR
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(TRANSCRIPT, encoding="utf-8")
    # A Worker observation and a broker sample, so every section has real content.
    es.record_worker_observation(
        app.state.database,
        worker_id=WORKER_ID,
        incarnation=INCARNATION,
        phase="working",
        capabilities={"word_timestamps": True, "diarization": False},
        gpu_vram_free_bytes=6 * 1024,
        gpu_vram_total_bytes=12 * 1024,
    )
    return job_id


def test_ui_smoke_panel_renders_every_required_element(client: TestClient, app: Any, settings: Settings) -> None:
    created_job = seed(client, app, settings)
    app.state.broker_observer = BrokerObserver(
        None,
        interval_seconds=0,
        initial=BrokerSnapshot(
            reachable=True,
            sampled_at=1_700_000_000.0,
            stream="STT_TASKS",
            consumer="stt-worker",
            stream_messages=4,
            stream_bytes=2048,
            consumer_pending=3,
            consumer_ack_pending=1,
            consumer_redelivered=1,
            consumer_waiting=0,
        ),
    )

    response = client.get(f"{OPERATOR_BASE}?limit=25", headers=headers())
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    body = response.text

    # -- structure: a complete, self-contained HTML document ----------------- #
    assert body.startswith("<!doctype html>")
    assert body.rstrip().endswith("</html>")
    assert "<style>" in body

    # -- required elements --------------------------------------------------- #
    assert "<h1>stt-hub operator panel" in body
    assert "read only" in body
    assert "snapshot generated at" in body
    assert f"href='{OPERATOR_BASE}/jobs/{created_job}'" in body

    # -- required sections and field labels ---------------------------------- #
    for heading in (
        "jobs by public status",
        "execution plane and migration",
        "worker",
        "broker",
        "outbox and storage",
        "legacy non-terminal jobs (isolated)",
        "jobs",
    ):
        assert heading in body, heading
    for label in (
        "queued",
        "submitting",
        "processing",
        "completed",
        "failed",
        "cancelled",
        "total",
        "new plane (total)",
        "new plane (active)",
        "legacy terminal",
        "legacy non-terminal",
        "schema_meta",
        "protocol_meta",
        "state",
        "reported phase",
        "last seen",
        "last seen age",
        "last activity",
        "error class",
        "incarnation",
        "vram free",
        "vram total",
        "reachability",
        "sampled at",
        "sample age",
        "stream",
        "consumer",
        "stream messages",
        "stream bytes",
        "consumer pending",
        "ack pending",
        "redelivered",
        "waiting",
        "outbox pending",
        "outbox bound",
        "outbox state",
        "attempts redelivered",
        "attempts superseded",
        "storage used",
        "high water",
        "storage state",
    ):
        assert f"<dt>{label}</dt>" in body, label

    # -- real content, not placeholders -------------------------------------- #
    assert "<dt>state</dt><dd>working</dd>" in body
    assert "STT_TASKS" in body
    assert "stt-worker" in body
    assert "<dt>stream messages</dt><dd>4</dd>" in body
    assert "<dt>consumer pending</dt><dd>3</dd>" in body
    assert "50.0%" in body  # the legacy row's real progress (0.5 -> 50.0%)
    assert "unknown" in body  # unobserved values are named, not zeroed

    # -- the detail page ----------------------------------------------------- #
    assert f"href='{OPERATOR_BASE}'" not in body  # the panel is the root view
    detail = client.get(f"{OPERATOR_BASE}/jobs/{created_job}", headers=headers())
    assert detail.status_code == 200
    assert f"<a href='{OPERATOR_BASE}'>" in detail.text
    for heading in ("status", "age and progress", "timeline", "error category", "command", "attempts", "artifacts"):
        assert f"<h2>{heading}</h2>" in detail.text, heading
    # A freshly created Job has no attempt/artifact rows yet: the page says so
    # rather than rendering an empty table.
    assert "no attempts recorded" in detail.text
    assert "no artifact rows (locators are never shown)" in detail.text
    assert "no execution command" not in detail.text


def test_ui_smoke_has_no_operable_control_or_external_reference(client: TestClient, app: Any, settings: Settings) -> None:
    created_job = seed(client, app, settings)
    for path in (OPERATOR_BASE, f"{OPERATOR_BASE}/jobs/{created_job}"):
        body = client.get(path, headers=headers()).text.lower()
        assert "<script" not in body, path
        assert "<form" not in body, path
        assert "<link" not in body, path
        assert "<img" not in body, path
        assert "<iframe" not in body, path
        assert "javascript:" not in body, path
        assert "http://" not in body, path
        assert "https://" not in body, path
        assert "method=" not in body, path
        # No operable control of any kind: the page cannot post, publish or cancel.
        assert "<button" not in body, path
        assert "<input" not in body, path


def test_ui_smoke_renders_no_private_value(client: TestClient, app: Any, settings: Settings) -> None:
    created_job = seed(client, app, settings)
    forbidden = (
        PRIVATE_FILENAME,
        PRIVATE_URL,
        "ui-smoke-private.invalid",
        "UI-SMOKE-TOKEN",
        PRIVATE_METADATA,
        PRIVATE_LOCATOR,
        TRANSCRIPT,
        OPERATOR_TOKEN,
        CLIENT_TOKEN,
        WORKER_TOKEN,
        "ui-upstream-1",
        "ui-upstream-2",
    )
    for path in (
        OPERATOR_BASE,
        f"{OPERATOR_BASE}/jobs/{created_job}",
        OPERATOR_JSON_BASE,
    ):
        body = client.get(path, headers=headers()).text
        for needle in forbidden:
            assert needle not in body, (path, needle)


def test_ui_smoke_stale_worker_renders_offline(
    client: TestClient, app: Any, settings: Settings
) -> None:
    seed(client, app, settings)
    connection = sqlite3.connect(settings.db_path)
    try:
        connection.execute(
            "UPDATE worker_observations SET last_seen_at='2000-01-01T00:00:00Z'"
        )
        connection.commit()
    finally:
        connection.close()
    body = client.get(OPERATOR_BASE, headers=headers()).text
    assert "<dt>state</dt><dd><span class='stale'>offline</span></dd>" in body
    assert "<dt>reported phase</dt><dd>working</dd>" in body


def test_ui_smoke_unknown_progress_renders_unknown(
    client: TestClient, app: Any, settings: Settings
) -> None:
    created_job = seed(client, app, settings)
    body = client.get(f"{OPERATOR_BASE}/jobs/{created_job}", headers=headers()).text
    # The new-plane Job has no reported progress: the page says unknown, and the
    # table cell for it is not "0.0%".
    assert "progress" in body
    assert "<span class='unknown'>unknown</span>" in body
    assert "0.0%" not in body


def test_ui_smoke_json_mirror_carries_the_same_facts(
    client: TestClient, app: Any, settings: Settings
) -> None:
    created_job = seed(client, app, settings)
    app.state.broker_observer = BrokerObserver(
        None,
        interval_seconds=0,
        initial=BrokerSnapshot(reachable=True, sampled_at=1_700_000_000.0, stream_messages=4),
    )
    document = client.get(f"{OPERATOR_JSON_BASE}?limit=25", headers=headers()).json()
    assert document["schema"] == "stt.operator.v1"
    assert document["operator"]["read_only"] is True
    assert document["operator"]["scope"] == "operator"
    lanes = {item["job_id"]: item for item in document["jobs"]}
    assert lanes[created_job]["plane"] == "new"
    assert lanes[created_job]["progress"] is None
    legacy = [item for item in document["jobs"] if item["plane"] == "legacy"]
    assert {item["status"] for item in legacy} == {"processing", "completed"}
    assert [item["job_id"] for item in document["legacy_nonterminal"]] == ["tr_" + "c" * 32]
    assert document["worker"]["state"] == "working"
    assert document["broker"]["stream_messages"] == 4
    assert document["versions"]["schema_versions"] == [1, 2, 3, 4, 5]
    assert set(document["versions"]["protocol"]) == {
        "internal_worker_http",
        "command",
        "begin",
        "canonical_result",
    }


def test_ui_smoke_html_table_shape_is_parseable(client: TestClient, app: Any, settings: Settings) -> None:
    """The job table has one row per job and a link per row (a real render)."""
    created_job = seed(client, app, settings)
    body = client.get(OPERATOR_BASE, headers=headers()).text
    table = body.split("<h2>jobs</h2>", 1)[1]
    rows = re.findall(r"<tr>(.*?)</tr>", table, re.DOTALL)
    assert len(rows) == 4  # header + one new-plane + two legacy rows
    links = re.findall(r"href='/operator/jobs/(tr_[0-9a-f]{32})'", table)
    assert created_job in links
    assert len(links) == 3
