"""WP5 application wiring: dispatcher lifespan, ``/readyz`` and ``/metrics``.

The dispatcher's *logic* is tested in ``tests/server/test_dispatcher.py`` and
``tests/server/test_reconcile.py``. What is tested here is the **wiring** the
task book asks ``server/app.py`` to provide:

* ``create_app`` can start the single dispatcher on lifespan startup and stop it
  on shutdown, and does **not** start one unless asked (so building an app in a
  test or a CLI spawns nothing);
* a second dispatcher in one process is refused rather than silently competing,
  and the refusal is visible through ``/readyz`` instead of killing the HTTP
  layer;
* ``/readyz`` distinguishes "this application does not dispatch" (informational)
  from "this application was supposed to dispatch and is not" (a failure);
* ``/metrics`` publishes the dispatcher/outbox/reconcile counters, with no job
  id, upstream id, URL or path in any label.

Everything runs against the fake upstream in ``tests/fakes/fake_nyralei.py`` or an
injected transport. No test dials a real upstream (A15).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fakes.fake_nyralei import FakeNyralei, phase  # noqa: E402

from stt_hub.config import Settings  # noqa: E402
from stt_hub.dispatcher import Dispatcher  # noqa: E402
from stt_hub.nyralei_client import NyraleiClient  # noqa: E402
from stt_hub.server.app import create_app  # noqa: E402

TOKEN = "placeholder-client-token"
CLIENT_ID = "placeholder-client"
MODEL = "whisperx-large-v3"
AUDIO_BYTES = b"\x00\x00\x00\x00"


def _settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "client_token": TOKEN,
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def _transport_health_ok() -> httpx.MockTransport:
    """A transport that answers the readiness probe and nothing else."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="ok")

    return httpx.MockTransport(handler)


def _client(settings: Settings, transport: httpx.MockTransport) -> NyraleiClient:
    return NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=transport,
    )


# --------------------------------------------------------------------------- #
# Lifespan
# --------------------------------------------------------------------------- #


def test_building_an_app_does_not_start_a_dispatcher(tmp_path: Path) -> None:
    """Constructing an application must spawn no thread.

    This is what keeps every other test module (and a CLI invocation) free of a
    background loop they never asked for. The dispatcher object still exists, so
    a test can drive ``run_once`` explicitly - it is simply not running.
    """
    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _transport_health_ok()))
    try:
        dispatcher = app.state.deps.dispatcher
        assert isinstance(dispatcher, Dispatcher)
        assert dispatcher.running is False
        assert app.state.deps.dispatcher_enabled is False
    finally:
        app.state.database.close()


def test_the_lifespan_starts_and_stops_the_dispatcher(tmp_path: Path) -> None:
    """With ``run_dispatcher=True`` the loop runs for the app's lifetime.

    Driven through ``TestClient`` as a context manager, which is what actually
    runs the startup and shutdown hooks. Afterwards the single-active-dispatcher
    lock is free again, so a replacement over the same database can take it -
    which is exactly what a process restart has to do.
    """
    from starlette.testclient import TestClient

    from stt_hub.server import db as store

    settings = _settings(tmp_path)
    app = create_app(
        settings,
        nyralei_client=_client(settings, _transport_health_ok()),
        run_dispatcher=True,
    )
    with TestClient(app):
        dispatcher = app.state.deps.dispatcher
        assert dispatcher is not None
        assert dispatcher.running is True
        assert app.state.deps.dispatcher_error is None

    # The lifespan closed the store, so a replacement opens its own - the same
    # thing a restarted process does.
    reopened = store.Database(settings.db_path)
    try:
        replacement = Dispatcher(
            database=reopened,
            client=_client(settings, _transport_health_ok()),
            settings=settings,
        )
        try:
            replacement.start(background=False)
            assert replacement.running is True
        finally:
            replacement.stop()
    finally:
        reopened.close()


def test_a_dispatcher_start_failure_is_reported_not_fatal(tmp_path: Path) -> None:
    """A second dispatcher in one process is refused, and the facade still serves.

    Killing the HTTP layer over a duplicate dispatcher would take a facade that
    can still answer reads and accept jobs out of service. Reporting it through
    ``/readyz`` is the operationally useful response: the instance stays up and
    loudly says that dispatching is off.
    """
    from starlette.testclient import TestClient

    settings = _settings(tmp_path)
    # This application is configured to dispatch, so a failure to start really is
    # a readiness problem rather than an informational "not enabled".
    app = create_app(
        settings,
        nyralei_client=_client(settings, _transport_health_ok()),
        run_dispatcher=True,
    )
    squatter = Dispatcher(
        database=app.state.database,
        client=app.state.deps.nyralei_client,
        settings=settings,
    )
    squatter.start(background=False)
    try:
        with TestClient(app) as client:
            response = client.get("/readyz")
            assert response.status_code == 503
            body = response.json()

        assert app.state.deps.dispatcher_error == "AlreadyRunningError"
        dispatcher_check = next(
            check for check in body["checks"] if check["check"] == "dispatcher"
        )
        assert dispatcher_check["ok"] is False
        assert "AlreadyRunningError" in dispatcher_check["detail"]
    finally:
        squatter.stop()
        app.state.database.close()


def test_readyz_reports_an_enabled_running_dispatcher(tmp_path: Path) -> None:
    from starlette.testclient import TestClient

    settings = _settings(tmp_path)
    app = create_app(
        settings,
        nyralei_client=_client(settings, _transport_health_ok()),
        run_dispatcher=True,
    )
    with TestClient(app) as client:
        response = client.get("/readyz")
    assert response.status_code == 200
    check = next(
        c for c in response.json()["checks"] if c["check"] == "dispatcher"
    )
    assert check["ok"] is True
    assert check.get("informational") is not True
    app.state.database.close()


def test_readyz_marks_a_disabled_dispatcher_as_informational(tmp_path: Path) -> None:
    """An app that never dispatches stays ready, and the check says why."""
    from starlette.testclient import TestClient

    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _transport_health_ok()))
    with TestClient(app) as client:
        response = client.get("/readyz")
    assert response.status_code == 200
    check = next(
        c for c in response.json()["checks"] if c["check"] == "dispatcher"
    )
    assert check["ok"] is True
    assert check["informational"] is True
    assert "not enabled" in check["detail"]
    app.state.database.close()


def test_the_dispatcher_check_never_leaks_a_path_or_a_job_id(tmp_path: Path) -> None:
    """A readiness document is public: fixed vocabulary only."""
    from starlette.testclient import TestClient

    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _transport_health_ok()))
    with TestClient(app) as client:
        body = client.get("/readyz").text
    assert str(tmp_path) not in body
    assert settings.storage_root not in body
    assert settings.db_path not in body
    assert TOKEN not in body
    app.state.database.close()


# --------------------------------------------------------------------------- #
# Metrics
# --------------------------------------------------------------------------- #


def test_metrics_publishes_the_dispatch_counters(tmp_path: Path) -> None:
    from starlette.testclient import TestClient

    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _transport_health_ok()))
    try:
        app.state.deps.metrics.bump("dispatcher_submitted", 3)
        app.state.deps.metrics.bump("reconcile_unextinguished", 2)
        with TestClient(app) as client:
            body = client.get("/metrics").text
    finally:
        app.state.database.close()

    assert 'stt_hub_dispatcher_events_total{event="dispatcher_submitted"} 3' in body
    assert 'stt_hub_dispatcher_events_total{event="reconcile_unextinguished"} 2' in body
    assert "TYPE stt_hub_dispatcher_events_total counter" in body


def test_metrics_carry_no_identity_labels(tmp_path: Path) -> None:
    """A15: no job id, upstream id, URL or path may be a metric label.

    Asserted against a scrape taken *after* a real dispatch, so the counters
    under test were actually exercised rather than merely declared. The upstream
    is an injected transport, not a socket, so this module stays free of network
    egress entirely.
    """
    from starlette.testclient import TestClient

    settings = _settings(tmp_path)
    upstream_ids: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/audio/transcriptions":
            request_id = "req-placeholder-metric-1"
            upstream_ids.append(request_id)
            return httpx.Response(
                202,
                json={
                    "request_id": request_id,
                    "status": "accepted",
                    "status_url": f"/v1/audio/transcriptions/{request_id}/status",
                    "result_url": f"/v1/audio/transcriptions/{request_id}/result",
                },
            )
        return httpx.Response(200, text="ok")

    app = create_app(
        settings,
        nyralei_client=NyraleiClient(
            "http://nyralei.invalid",
            "placeholder-upstream-token",
            transport=httpx.MockTransport(handler),
        ),
    )
    try:
        job = _create_dispatchable_job(app, settings)
        # Drive one pass synchronously rather than waiting on a loop: the app was
        # built without ``run_dispatcher``, so this is the only dispatcher
        # running and the test stays deterministic.
        app.state.deps.dispatcher.run_once()
        assert upstream_ids, "the pass must have submitted"

        with TestClient(app) as client:
            body = client.get("/metrics").text
            ready = client.get("/readyz").text
    finally:
        app.state.database.close()

    assert job["id"] not in body
    assert str(tmp_path) not in body
    assert TOKEN not in body
    for request_id in upstream_ids:
        assert request_id not in body
        assert request_id not in ready
    assert job["id"] not in ready
    assert TOKEN not in ready


def _client_with_fake(settings: Settings, fake: FakeNyralei) -> NyraleiClient:
    return NyraleiClient(
        fake.base_url, "placeholder-upstream-token", "placeholder-pin",
        connect_timeout=2.0, read_timeout=2.0,
    )


def _create_dispatchable_job(app, settings: Settings) -> dict:
    """A queued job with a real (placeholder) input file behind its command."""
    database = app.state.database
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "inputs/placeholder/source.bin"}),
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json="{}",
    )
    relative = f"inputs/{job['id']}/source.bin"
    target = settings.storage_dir / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(AUDIO_BYTES)
    with database._lock:  # noqa: SLF001 - deliberate test seam
        connection = database._connection  # noqa: SLF001
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute(
                "UPDATE outbox SET payload_json=? WHERE job_id=?",
                (
                    json.dumps(
                        {
                            "job_id": job["id"],
                            "kind": "submit",
                            "source": {"type": "upload", "rel_path": relative},
                            "model": MODEL,
                        },
                        sort_keys=True,
                    ),
                    job["id"],
                ),
            )
        except BaseException:
            connection.execute("ROLLBACK")
            raise
        connection.execute("COMMIT")
    return job


def test_every_declared_counter_is_rendered(tmp_path: Path) -> None:
    """No counter can be declared and then silently missing from ``/metrics``."""
    from starlette.testclient import TestClient

    from stt_hub.observability import Metrics

    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _transport_health_ok()))
    try:
        with TestClient(app) as client:
            body = client.get("/metrics").text
    finally:
        app.state.database.close()

    for name in Metrics.DISPATCH_COUNTERS:
        assert f'{{event="{name}"}}' in body, name


@pytest.mark.parametrize(
    "forbidden",
    ["Authorization", "Bearer ", "X-Amz-Signature", "api_key", "secret"],
)
def test_the_metrics_body_carries_no_credential_material(
    tmp_path: Path, forbidden: str
) -> None:
    from starlette.testclient import TestClient

    settings = _settings(tmp_path, nyralei_token="placeholder-upstream-token")
    app = create_app(settings, nyralei_client=_client(settings, _transport_health_ok()))
    try:
        with TestClient(app) as client:
            body = client.get("/metrics").text
    finally:
        app.state.database.close()
    assert forbidden not in body
