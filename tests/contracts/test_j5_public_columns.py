"""J5 compatibility-column contract tests (public-compat-table sections 6.1/6.2/6.3).

These are the falsifiable assertions the J5 brief names for the public surface:

1. **progress honesty** - a new-plane Job that has never reported answers ``null``
   and *not* ``0.0``; a Job whose attempt really reported ``0.0`` answers ``0.0``;
   the two are distinguishable, and neither comes from the legacy
   ``jobs.progress`` projection for a new Job.
2. **upstream truthfulness** - the provider is rendered from the **row**
   (CB-OPEN-03): a historical facade Job keeps its recorded history, a new-plane
   Job answers ``null``, and the hardcoded ``"nyralei"`` constant is gone.
3. **dispatch counter isolation** - ``dispatch_attempts`` is ``0`` for a new Job
   and never grows, no matter how many broker deliveries or attempts happen; the
   broker's ``delivery_count`` and the attempt count are separate facts.

The tests drive the store directly (these are read-path assertions, not transport
tests) and render through the real ``_job_view``.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from stt_hub import contracts as c
from stt_hub.config import Settings
from stt_hub.server import db as store
from stt_hub.server import execution_store as es
from stt_hub.server.app import _annotate_progress, _job_view, create_app

TOKEN = "placeholder-client-token"
CLIENT_ID = "client-alpha"
MIGRATIONS_DIR = Path(store.__file__).resolve().parent / "migrations"


def make_app(tmp_path: Path) -> Any:
    settings = Settings(
        client_token=TOKEN,
        client_id=CLIENT_ID,
        db_path=str(tmp_path / "facade.sqlite3"),
        storage_root=str(tmp_path / "storage"),
        nyralei_base_url="http://nyralei.invalid",
    )
    return create_app(settings, nyralei_client=None)


def make_request(app: Any) -> Any:
    """A real ``Request`` bound to the app, for ``_job_view``."""
    from starlette.requests import Request

    scope = {
        "type": "http",
        "method": "GET",
        "path": "/v1/transcriptions",
        "headers": [(b"host", b"testserver")],
        "app": app,
        "scheme": "http",
        "server": ("testserver", 80),
        "query_string": b"",
    }
    return Request(scope)


def render(app: Any, job_id: str) -> dict[str, Any]:
    """Render one Job through the real read path (annotate + ``_job_view``).

    ``_annotate_progress`` is where the row-level plane decision is resolved for
    every public read; calling ``_job_view`` directly would bypass it, so this
    helper mirrors the routes exactly.
    """
    row = app.state.database.get_job(job_id)
    assert row is not None
    annotated = _annotate_progress(app.state.deps, [row])[0]
    return _job_view(annotated, make_request(app))


def accept(app: Any, *, command_id: str | None = None, job_id: str | None = None) -> dict:
    command_id = command_id or es.new_command_id()
    job_id = job_id or ("tr_" + uuid.uuid4().hex)
    database = app.state.database
    accepted = es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": f"inputs/{job_id}/source.wav"}),
        model="whisperx-large-v3",
        outbox_payload_json=es.command_payload_json(
            command_id=command_id,
            job_id=job_id,
            source_type="upload",
            required_capabilities=[],
            model="whisperx-large-v3",
        ),
        command_id=command_id,
        job_id=job_id,
        request_fingerprint="fingerprint-" + job_id,
    )
    return accepted


def begin(app: Any, accepted: dict, *, incarnation: str = "inc_" + "a" * 32) -> str:
    result = es.begin_attempt(
        app.state.database,
        command_id=accepted["command_id"],
        job_id=accepted["job"]["id"],
        worker_id="w1",
        incarnation=incarnation,
        start_request_id="sr_" + uuid.uuid4().hex[:16],
        delivery_count=1,
        redelivered=False,
        capabilities=["word_timestamps", "diarization"],
    )
    assert result.action == "execute", result
    return str(result.attempt_id)


def legacy_job(app: Any, *, upstream_request_id: str | None = "req-legacy-1", progress: float = 0.25) -> str:
    """A historical facade Job: no ``execution_commands`` row, old columns set."""
    job_id = "tr_" + uuid.uuid4().hex
    database = app.state.database

    def work(connection: Any) -> None:
        now = store.utc_now_iso()
        connection.execute(
            "INSERT INTO jobs (id, client_id, source_type, source_locator_json, filename,"
            " size_bytes, input_sha256, model, metadata_json, status, progress,"
            " upstream_request_id, created_at, updated_at)"
            " VALUES (?,?,'upload',?,'legacy.wav',16,?,'whisperx-large-v3','{}','processing',?,?,?,?)",
            (
                job_id,
                CLIENT_ID,
                json.dumps({"rel_path": f"inputs/{job_id}/source.wav"}),
                "0" * 64,
                progress,
                upstream_request_id,
                now,
                now,
            ),
        )

    database._write(work)
    return job_id


# --------------------------------------------------------------------------- #
# 1. progress
# --------------------------------------------------------------------------- #


def test_a_new_plane_job_reports_unknown_progress_as_null(tmp_path: Path) -> None:
    """No observation -> ``null``; never the legacy column's default ``0``."""
    app = make_app(tmp_path)
    try:
        accepted = accept(app)
        row = app.state.database.get_job(accepted["job"]["id"])
        # The legacy projection column really is 0 (NOT NULL DEFAULT 0) - which is
        # exactly why it cannot be the read source for a new-plane Job.
        assert row["progress"] == 0
        view = render(app, accepted["job"]["id"])
        assert view["progress"] is None
        assert view["progress"] != 0.0
    finally:
        app.state.database.close()


def test_a_real_zero_and_a_real_half_are_both_visible(tmp_path: Path) -> None:
    """A reported ``0.0`` stays ``0.0`` and a reported ``0.5`` stays ``0.5``."""
    app = make_app(tmp_path)
    try:
        accepted = accept(app)
        attempt_id = begin(app, accepted)
        assert es.report_progress(app.state.database, attempt_id=attempt_id, progress=0.0).kind == "accepted"
        view = render(app, accepted["job"]["id"])
        assert view["progress"] == 0.0
        assert view["progress"] is not None

        assert es.report_progress(app.state.database, attempt_id=attempt_id, progress=0.5).kind == "accepted"
        view = render(app, accepted["job"]["id"])
        assert view["progress"] == 0.5
    finally:
        app.state.database.close()


def test_a_historical_job_keeps_reading_the_legacy_column(tmp_path: Path) -> None:
    """The other plane: a Job with no command row reads ``jobs.progress``."""
    app = make_app(tmp_path)
    try:
        job_id = legacy_job(app, progress=0.25)
        assert render(app, job_id)["progress"] == 0.25
    finally:
        app.state.database.close()


def test_the_progress_read_path_never_falls_back_for_a_new_plane_job(tmp_path: Path) -> None:
    """Even with a non-zero legacy column, a new-plane Job reports the attempt.

    A "read the attempt, else fall back to ``jobs.progress``" implementation
    would answer ``0.9`` here. The row-level plane decision must not fall back.
    """
    app = make_app(tmp_path)
    try:
        accepted = accept(app)
        job_id = accepted["job"]["id"]
        app.state.database._write(
            lambda connection: connection.execute(
                "UPDATE jobs SET progress=0.9 WHERE id=?", (job_id,)
            )
        )
        assert render(app, job_id)["progress"] is None
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# 2. upstream
# --------------------------------------------------------------------------- #


def test_upstream_is_rendered_from_the_row_not_a_constant(tmp_path: Path) -> None:
    app = make_app(tmp_path)
    try:
        accepted = accept(app)
        assert render(app, accepted["job"]["id"])["upstream"] == {
            "provider": None,
            "request_id": None,
        }

        historical = legacy_job(app, upstream_request_id="req-legacy-9")
        assert render(app, historical)["upstream"] == {
            "provider": "nyralei",
            "request_id": "req-legacy-9",
        }

        # A historical Job with no recorded request id is also ``null``: the
        # provider is derived from that row's own history, not from "it is old".
        no_id = legacy_job(app, upstream_request_id=None)
        assert render(app, no_id)["upstream"] == {"provider": None, "request_id": None}
    finally:
        app.state.database.close()


def test_no_module_hardcodes_a_provider_constant() -> None:
    """The literal may exist once, as a *historical* marker - nowhere else."""
    import stt_hub.server.app as app_module

    source = Path(app_module.__file__).read_text(encoding="utf-8")
    assert 'HISTORICAL_UPSTREAM_PROVIDER = "nyralei"' in source
    # The literal may only appear as the **value of a check name** (readiness) or
    # as the historical marker's definition - never as a value written into a Job
    # document. Rendering ``"provider": "nyralei"`` for every Job is exactly the
    # defect J5 removed.
    assert '"provider": "nyralei"' not in source
    assert "'provider': 'nyralei'" not in source
    # And the rendering itself is row-driven.
    assert "HISTORICAL_UPSTREAM_PROVIDER if" in source or "HISTORICAL_UPSTREAM_PROVIDER\n" in source


# --------------------------------------------------------------------------- #
# 3. dispatch_attempts
# --------------------------------------------------------------------------- #


def test_dispatch_attempts_stays_zero_across_deliveries_and_attempts(tmp_path: Path) -> None:
    """The legacy counter never absorbs broker/attempt facts (C02 section 6.3)."""
    app = make_app(tmp_path)
    try:
        accepted = accept(app)
        job_id = accepted["job"]["id"]

        # Three deliveries -> an attempt, a supersede and a second attempt.
        begin(app, accepted, incarnation="inc_" + "a" * 32)
        begin(app, accepted, incarnation="inc_" + "b" * 32)
        begin(app, accepted, incarnation="inc_" + "c" * 32)

        database = app.state.database
        attempts = es.list_attempts(database.connection, accepted["command_id"])
        assert len(attempts) == 3
        assert max(int(a["broker_delivery_count"]) for a in attempts) >= 1
        view = render(app, job_id)
        assert view["dispatch_attempts"] == 0
        # And the legacy column itself was never written by any of this.
        assert database.get_job(job_id)["dispatch_attempts"] == 0
    finally:
        app.state.database.close()


def test_the_public_contract_vocabulary_is_unchanged() -> None:
    """Guard rail for the tests above: the frozen public surface is untouched."""
    assert c.FACADE_STATES == {
        "queued",
        "submitting",
        "processing",
        "completed",
        "failed",
        "cancelled",
    }
    assert set(c.ERROR_CODES)  # 14 codes, unchanged
    assert len(c.ERROR_CODES) == 14
