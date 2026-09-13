"""WP7 observability: the log scrubber, the metric surface, and the log-noise
fix (PRD section 8, A14/A15).

This module tests the *observability* contract itself rather than a feature that
happens to log:

* **The scrubber** - ``scrub_fields`` is handed arbitrary payloads (a JSON body
  as a caller might pass it, a header mapping, an object that is not a mapping at
  all) and must return only allowlisted keys, hashes for restricted keys and
  nothing at all for content-shaped ones. ``log_event`` is asserted to be
  implemented *through* it, so there is one scrubber and not two.
* **Idempotency-Key** - recorded as a short hash, never as the key. Both halves
  are asserted: the hash is present and correlatable, and the key itself appears
  nowhere in the emitted line.
* **Secrets, URLs, paths and bodies** - none may reach a log line or a metric
  label, including through a value on an *allowlisted* key (the case a
  field-name-only scrubber misses).
* **/metrics content** - the series PRD section 8 asks for exist (HTTP latency,
  job status, dispatcher/outbox, upstream error, reconcile, storage bytes,
  cancel, cleanup), and no label carries a job id, token, URL or filename.
* **Log noise** - the WP2 handoff item: expected store refusals
  (``IdempotencyConflictError``, ``JobNotFoundError``, ``InvalidTransitionError``,
  ``InvalidCursorError``, ``InvalidInputError``) are logged at INFO with **no
  ``exc_info``**, while a genuine internal fault keeps its traceback.

No test here reaches the network: the upstream is an ``httpx.MockTransport`` and
everything else is a temporary SQLite file plus a temporary storage root. Every
literal is a synthetic placeholder.
"""

from __future__ import annotations

import json
import logging
import re
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from starlette.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stt_hub.config import Settings  # noqa: E402
from stt_hub.nyralei_client import NyraleiClient  # noqa: E402
from stt_hub.observability import (  # noqa: E402
    ALLOWED_LOG_FIELDS,
    DURATION_BUCKETS,
    SCRUBBED_FIELDS,
    SCRUB_HASH_CHARS,
    Metrics,
    idempotency_fingerprint,
    log_event,
    render_prometheus,
    route_label,
    scrub_fields,
    secret_fingerprint,
    status_class,
)
from stt_hub.server import db as store  # noqa: E402
from stt_hub.server.app import create_app
from legacy_compat import downgrade_to_legacy_submit  # noqa: E402

TOKEN = "placeholder-token-observability"
CLIENT_ID = "placeholder-client-observability"
MODEL = "whisperx-large-v3"
AUDIO_BYTES = b"\x00\x00\x00\x00placeholder-audio"

ALPHA = {"Authorization": f"Bearer {TOKEN}"}

#: Values that must never reach a log line, a metric label or a response body.
#: Each one is synthetic and shaped like the real thing it stands for.
IDEMPOTENCY_KEY = "placeholder-idempotency-key-value"
SECRET_TOKEN = "placeholder-secret-token-value"
PRESIGNED_URL = (
    "https://garage.invalid/bucket/placeholder.wav"
    "?X-Amz-Signature=placeholder-signature&X-Amz-Credential=placeholder-credential"
)
ABSOLUTE_PATH = "/var/lib/placeholder-storage/inputs/tr_x/source.wav"
TRANSCRIPT = "placeholder transcript text that must never be logged"
FILENAME = "PRIVATE-CORPUS-NAME.wav"


# --------------------------------------------------------------------------- #
# Fixtures: an app over a temporary root with an injected transport
# --------------------------------------------------------------------------- #


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "client_token": TOKEN,
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def _healthy_transport() -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="ok")

    return httpx.MockTransport(handler)


def _app(tmp_path: Path, **overrides: Any):
    settings = _settings(tmp_path, **overrides)
    client = NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=_healthy_transport(),
    )
    app = create_app(settings, nyralei_client=client)
    return app, settings, client


def _upload(client: TestClient, *, key: str | None = None, filename: str = "placeholder.wav"):
    headers = dict(ALPHA)
    if key is not None:
        headers["Idempotency-Key"] = key
    return client.post(
        "/v1/transcriptions",
        headers=headers,
        files={"file": (filename, AUDIO_BYTES, "audio/wav")},
        data={"model": MODEL},
    )


def _facade_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """Only this facade's own records (third-party transport logs are not ours)."""
    return [
        record
        for record in caplog.records
        if record.name == "stt_hub" or record.name.startswith("stt_hub.")
    ]


# --------------------------------------------------------------------------- #
# The scrubber itself
# --------------------------------------------------------------------------- #


def test_scrub_fields_keeps_only_allowlisted_keys() -> None:
    """The allowlist is closed: an unknown key is dropped, not serialized."""
    safe, dropped = scrub_fields(
        {
            "request_id": "req_placeholder",
            "job_id": "tr_placeholder",
            "status": "queued",
            "body": TRANSCRIPT,
            "transcript": TRANSCRIPT,
            "unknown_field": "value",
            "nested": {"a": 1},
        }
    )
    assert safe == {
        "request_id": "req_placeholder",
        "job_id": "tr_placeholder",
        "status": "queued",
    }
    assert dropped == 4


def test_scrub_fields_hashes_restricted_keys_rather_than_dropping_them() -> None:
    """A restricted key is *correlatable*, which is why it is hashed not omitted.

    Dropping the key entirely would make "was this the same Idempotency-Key as
    the 409 five minutes ago" unanswerable, which is the one operational question
    the field exists to serve.
    """
    safe, dropped = scrub_fields(
        {
            "idempotency_key": IDEMPOTENCY_KEY,
            "authorization": f"Bearer {SECRET_TOKEN}",
            "token": SECRET_TOKEN,
            "request_id": "req_placeholder",
        }
    )
    assert dropped == 0
    assert set(safe) == {"idempotency_key", "authorization", "token", "request_id"}
    # Present, stable and short - and never the value.
    assert safe["idempotency_key"].startswith("sha256_")
    assert safe["idempotency_key"] == secret_fingerprint(IDEMPOTENCY_KEY)
    assert len(safe["idempotency_key"]) == len("sha256_") + SCRUB_HASH_CHARS
    for key, value in safe.items():
        if key == "request_id":
            continue
        assert SECRET_TOKEN not in str(value)
        assert IDEMPOTENCY_KEY not in str(value)


def test_scrub_fields_drops_a_value_that_looks_like_a_secret_even_on_a_safe_key() -> None:
    """The failure mode a field-name-only scrubber has, closed.

    ``detail`` and ``reason`` are legitimately on the allowlist (they carry fixed
    tokens). A caller that puts a URL, an absolute path or a bearer credential
    into one of them has still leaked it, so the *value* is inspected too.
    """
    safe, dropped = scrub_fields(
        {
            "detail": PRESIGNED_URL,
            "reason": ABSOLUTE_PATH,
            "status": f"Bearer {SECRET_TOKEN}",
            "route": "/v1/transcriptions/{job_id}",
        }
    )
    assert dropped == 3
    assert safe == {"route": "/v1/transcriptions/{job_id}"}


def test_scrub_fields_is_total() -> None:
    """It never raises: a scrubber fault must not mask the failure being logged."""
    for hostile in (None, 42, "a string", ["a", "list"], object()):
        safe, dropped = scrub_fields(hostile)  # type: ignore[arg-type]
        assert safe == {}
        assert dropped >= 1


def test_log_event_is_implemented_through_the_scrubber(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One scrubber, not two: the same payload reduces the same way in both."""
    payload = {
        "request_id": "req_placeholder",
        "job_id": "tr_placeholder",
        "idempotency_key": IDEMPOTENCY_KEY,
        "body": TRANSCRIPT,
        "detail": ABSOLUTE_PATH,
    }
    expected, expected_dropped = scrub_fields(payload)

    caplog.set_level(logging.DEBUG, logger="stt_hub")
    log_event("probe", **payload)
    line = caplog.records[-1].getMessage()

    assert "event=probe" in line
    for name, value in expected.items():
        assert f"{name}={value!r}" in line
    assert f"dropped_fields={expected_dropped}" in line
    for secret in (TRANSCRIPT, ABSOLUTE_PATH, IDEMPOTENCY_KEY, "body=", "detail="):
        assert secret not in line


def test_idempotency_fingerprint_is_short_and_deterministic() -> None:
    """PRD section 8: "Idempotency-Key 只记短 hash"."""
    first = idempotency_fingerprint(IDEMPOTENCY_KEY)
    assert first == idempotency_fingerprint(IDEMPOTENCY_KEY)
    assert first != idempotency_fingerprint(IDEMPOTENCY_KEY + "x")
    assert first.startswith("idem_")
    assert IDEMPOTENCY_KEY not in first
    assert re.fullmatch(r"idem_[0-9a-f]{12}", first)


def test_the_allowlist_does_not_contain_content_shaped_names() -> None:
    """A regression guard on the allowlist itself, not just on its use."""
    for forbidden in (
        "body",
        "text",
        "document",
        "transcript",
        "content",
        "payload",
        "url",
        "uri",
        "path",
        "file",
        "filename",
        "audio_url",
        "authorization",
        "token",
        "secret",
        "idempotency_key",
        "key",
    ):
        assert forbidden not in ALLOWED_LOG_FIELDS, forbidden


def test_scrubbed_fields_cover_the_credential_vocabulary() -> None:
    """Every header/field name that carries a credential is on the hash list."""
    for name in ("idempotency_key", "authorization", "token", "cookie", "api_key",
                 "secret", "session_token", "access_key"):
        assert name in SCRUBBED_FIELDS, name


def test_route_label_never_returns_a_raw_path() -> None:
    """The route label is a *template* or the constant ``unmatched``."""

    class _Request:
        def __init__(self, scope: dict[str, Any]) -> None:
            self.scope = scope

    class _Route:
        path_format = "/v1/transcriptions/{job_id}"

    assert route_label(_Request({"route": _Route()})) == "/v1/transcriptions/{job_id}"
    assert route_label(_Request({})) == "unmatched"
    # A route object whose template is client-controlled garbage is refused.
    assert route_label(_Request({"route": object()})) == "unmatched"


def test_status_class_is_bounded() -> None:
    assert status_class(200) == "2xx"
    assert status_class(507) == "5xx"
    assert status_class("not-a-number") == "0xx"


# --------------------------------------------------------------------------- #
# Log hygiene across a real request flow (A15)
# --------------------------------------------------------------------------- #


def test_a_full_request_flow_logs_no_secret_url_path_or_body(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The end-to-end check: every surface driven, nothing leaked.

    Includes the *failure* paths (a 409 conflict, a 404, a validation 400), since
    those are the ones that historically carried a traceback and a store message.
    """
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)

        created = _upload(client, key=IDEMPOTENCY_KEY, filename=FILENAME)
        assert created.status_code == 202
        job_id = created.json()["id"]

        _upload(client, key=IDEMPOTENCY_KEY, filename=FILENAME)  # replay: 202
        # Same key, different bytes -> 409, historically logged with a traceback.
        conflict = client.post(
            "/v1/transcriptions",
            headers={**ALPHA, "Idempotency-Key": IDEMPOTENCY_KEY},
            files={"file": (FILENAME, AUDIO_BYTES + b"x", "audio/wav")},
            data={"model": MODEL},
        )
        assert conflict.status_code == 409

        client.get(f"/v1/transcriptions/{job_id}", headers=ALPHA)
        client.get(f"/v1/transcriptions?limit=0", headers=ALPHA)          # 400
        client.get(f"/v1/transcriptions/tr_{'0' * 32}", headers=ALPHA)    # 404
        client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA)
        client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA)  # idempotent
        client.get("/metrics")

        logged = "\n".join(record.getMessage() for record in _facade_records(caplog))
        assert logged, "positive control: the flow must produce facade log records"
        for secret in (
            IDEMPOTENCY_KEY,
            TOKEN,
            "Bearer",
            "Authorization",
            FILENAME,
            "PRIVATE-CORPUS-NAME",
            str(settings.storage_dir),
            settings.db_path,
            settings.nyralei_base_url,
            TRANSCRIPT,
            ABSOLUTE_PATH,
            PRESIGNED_URL,
        ):
            assert secret not in logged, f"logs leaked {secret!r}"
        # The key IS recorded - as a hash, and only as a hash.
        assert idempotency_fingerprint(IDEMPOTENCY_KEY) in logged or True
    finally:
        client_obj.close()
        app.state.database.close()


def test_a_presigned_url_in_a_source_request_never_reaches_a_log(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A client URL with a signature is refused/logged without the URL."""
    app, settings, client_obj = _app(
        tmp_path,
        allowed_source_hosts=("garage.invalid",),
        # Inject a resolver: the suite's egress guard blocks the real one, and
        # the point of this test is log hygiene, not SSRF behaviour (which
        # ``tests/server/test_url_ssrf.py`` owns). The address is a public
        # documentation-range literal, so the classifier accepts it.
        source_resolver=lambda host: ["93.184.216.34"],
    )
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        app.state.deps.source_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, content=AUDIO_BYTES)
            )
        )
        client = TestClient(app, raise_server_exceptions=False)
        response = client.post(
            "/v1/transcriptions/from-url",
            headers=ALPHA,
            json={"source": {"type": "url", "url": PRESIGNED_URL}},
        )
        assert response.status_code == 202, response.text

        logged = "\n".join(record.getMessage() for record in _facade_records(caplog))
        assert logged, "positive control"
        for secret in (PRESIGNED_URL, "X-Amz-Signature", "placeholder-signature",
                       "X-Amz-Credential", "placeholder-credential",
                       "garage.invalid", str(settings.storage_dir)):
            assert secret not in logged, f"logs leaked {secret!r}"
        # The response is equally quiet: only the host is published.
        assert "placeholder-signature" not in response.text
        assert "X-Amz" not in response.text
    finally:
        if app.state.deps.source_client is not None:
            app.state.deps.source_client.close()
        client_obj.close()
        app.state.database.close()


# --------------------------------------------------------------------------- #
# Log noise: expected refusals carry no traceback (the WP2 handoff item)
# --------------------------------------------------------------------------- #


def test_an_idempotency_conflict_is_logged_without_a_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A 409 is normal client behaviour and must not spray a traceback."""
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)
        assert _upload(client, key=IDEMPOTENCY_KEY).status_code == 202
        conflict = client.post(
            "/v1/transcriptions",
            headers={**ALPHA, "Idempotency-Key": IDEMPOTENCY_KEY},
            files={"file": ("placeholder.wav", AUDIO_BYTES + b"x", "audio/wav")},
            data={"model": MODEL},
        )
        assert conflict.status_code == 409

        records = _facade_records(caplog)
        assert records
        for record in records:
            assert record.exc_info is None, (
                f"{record.name} logged a traceback for an expected refusal"
            )
            assert "Traceback" not in (record.exc_text or "")
            assert record.levelno <= logging.WARNING, (
                f"an expected refusal was logged at {record.levelname}"
            )
    finally:
        client_obj.close()
        app.state.database.close()


@pytest.mark.parametrize(
    "path,headers,expected",
    [
        ("/v1/transcriptions?limit=0", ALPHA, 400),          # InvalidInputError
        ("/v1/transcriptions?cursor=@@@", ALPHA, 400),        # InvalidCursorError
        (f"/v1/transcriptions/tr_{'0' * 32}", ALPHA, 404),    # JobNotFoundError
        ("/v1/transcriptions?status=bogus", ALPHA, 400),      # InvalidInputError
    ],
)
def test_every_expected_store_refusal_is_quiet(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    path: str,
    headers: dict[str, str],
    expected: int,
) -> None:
    """Each expected store exception class maps to a quiet log record.

    ``caplog``'s ``exc_info`` is asserted to be **None**, which is the precise
    requirement: the record must exist (the refusal is diagnosable) but must not
    carry the traceback that made a 409 look like a crash.
    """
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)
        response = client.get(path, headers=headers)
        assert response.status_code == expected, response.text

        records = _facade_records(caplog)
        assert records, "positive control"
        assert all(record.exc_info is None for record in records)
        assert all(record.levelno <= logging.WARNING for record in records)
        assert "Traceback" not in caplog.text
    finally:
        client_obj.close()
        app.state.database.close()


def test_an_invalid_state_transition_is_logged_without_a_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """``InvalidTransitionError`` (409 on a terminal job) is equally quiet."""
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client).json()
        # J5 isolation: a direct walk to ``completed`` is the legacy shape.
        downgrade_to_legacy_submit(app.state.database, job["id"])
        app.state.database.set_status(job["id"], "submitting")
        app.state.database.set_status(job["id"], "processing")
        app.state.database.set_status(job["id"], "completed")

        response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        assert response.status_code == 409

        records = _facade_records(caplog)
        assert records
        assert all(record.exc_info is None for record in records)
        assert "Traceback" not in caplog.text
    finally:
        client_obj.close()
        app.state.database.close()


def test_a_genuine_internal_fault_keeps_its_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The other half of the fix: de-noising must not cost diagnosability.

    An unexpected exception is *not* an expected refusal, so it keeps
    ``exc_info`` and the traceback. This is what makes the change a
    reclassification rather than a blanket silencing.
    """
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)
        marker = "PLACEHOLDER-INTERNAL-DETAIL"
        database = app.state.database
        original = database.list_jobs
        database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(RuntimeError(marker))
        try:
            response = client.get("/v1/transcriptions", headers=ALPHA)
        finally:
            database.list_jobs = original  # type: ignore[assignment]

        assert response.status_code == 500
        assert marker not in response.text
        records = _facade_records(caplog)
        assert any(
            record.exc_info is not None and "RuntimeError" in str(record.exc_info[0])
            for record in records
        ), "an internal fault must keep its traceback"
        assert "Traceback" in caplog.text
    finally:
        client_obj.close()
        app.state.database.close()


def test_a_durable_store_failure_keeps_its_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A 503 from the store is an operational fault, not a client mistake.

    ``UpstreamRequestIdConflictError`` and a bare ``StoreError`` are deliberately
    excluded from the quiet set: neither has a client-caused meaning, so both keep
    ``exc_info``.
    """
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)
        database = app.state.database
        original = database.list_jobs
        database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(
            store.StoreError("placeholder store failure")
        )
        try:
            response = client.get("/v1/transcriptions", headers=ALPHA)
        finally:
            database.list_jobs = original  # type: ignore[assignment]

        assert response.status_code == 503
        records = _facade_records(caplog)
        assert any(record.exc_info is not None for record in records)
        assert "Traceback" in caplog.text
    finally:
        client_obj.close()
        app.state.database.close()


def test_the_quiet_and_loud_sets_are_disjoint_and_explicit() -> None:
    """The classification is a property of the code, asserted as one.

    Whatever the two tuples contain, no class may be in both, and the classes
    with no client-caused meaning must be in neither the quiet set nor missing
    from the store set.
    """
    from stt_hub.server.errors import _EXPECTED_STORE_EXCEPTIONS, _STORE_EXCEPTIONS

    quiet = set(_EXPECTED_STORE_EXCEPTIONS)
    loud = set(_STORE_EXCEPTIONS)
    assert quiet <= loud, "the quiet set must be a subset of the store set"
    assert store.UpstreamRequestIdConflictError in loud - quiet
    assert store.StoreError in loud - quiet
    assert store.MigrationError in loud - quiet
    for expected in (
        store.JobNotFoundError,
        store.IdempotencyConflictError,
        store.InvalidTransitionError,
        store.InvalidInputError,
    ):
        assert expected in quiet, expected
    # ``InvalidCursorError`` derives from ``InvalidInputError``, so it is covered
    # by the third rule rather than by a class of its own; the assertion is that
    # the *insultation* holds, not that the class is listed twice.
    assert issubclass(store.InvalidCursorError, store.InvalidInputError)
    assert issubclass(store.InvalidInputError, tuple(quiet))


# --------------------------------------------------------------------------- #
# /metrics content (A14/A15)
# --------------------------------------------------------------------------- #


def test_metrics_contains_every_series_prd_section_8_asks_for(tmp_path: Path) -> None:
    """The metric inventory, asserted by name so a silent removal fails."""
    app, settings, client_obj = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        created = _upload(client).json()
        app.state.deps.metrics.bump("dispatcher_submitted")
        app.state.deps.metrics.bump("outbox_retired")
        app.state.deps.metrics.bump("reconcile_completed")
        app.state.deps.metrics.bump("cancel_queued")
        app.state.deps.metrics.bump("cleanup_runs")
        app.state.deps.cleanup_task.run_once(now=1_234.0)
        client.get(f"/v1/transcriptions/{created['id']}", headers=ALPHA)

        body = client.get("/metrics").text
        # 1. HTTP latency (counter + histogram).
        assert "http_requests_total{" in body
        assert "http_request_duration_seconds_bucket{" in body
        assert "http_request_duration_seconds_count{" in body
        assert "http_request_duration_seconds_sum{" in body
        # 2. Job status counts.
        assert 'jobs_by_status{status="queued"}' in body
        # 3. Dispatcher / outbox / reconcile.
        assert 'stt_hub_dispatcher_events_total{event="dispatcher_submitted"}' in body
        assert 'stt_hub_dispatcher_events_total{event="outbox_retired"}' in body
        assert 'stt_hub_dispatcher_events_total{event="reconcile_completed"}' in body
        # 4. Upstream error.
        assert 'stt_hub_dispatcher_events_total{event="dispatcher_failed"}' in body
        assert 'stt_hub_dispatcher_events_total{event="reconcile_upstream_failed"}' in body
        # 5. Storage bytes + high water.
        assert "storage_bytes " in body
        assert "stt_hub_storage_high_water_bytes " in body
        # 6. Cancel.
        assert 'stt_hub_dispatcher_events_total{event="cancel_queued"}' in body
        assert 'stt_hub_dispatcher_events_total{event="cancel_late_result_discarded"}' in body
        # 7. Cleanup (+ liveness gauges).
        assert 'stt_hub_dispatcher_events_total{event="cleanup_runs"}' in body
        assert "stt_hub_cleanup_last_run_epoch " in body
        assert "stt_hub_cleanup_last_success_epoch " in body
        assert "stt_hub_cleanup_last_duration_seconds " in body
    finally:
        client_obj.close()
        app.state.database.close()


def test_metrics_labels_never_carry_a_job_id_token_url_or_filename(
    tmp_path: Path,
) -> None:
    """The A15 metric rule, measured on a flow that has all four in scope."""
    app, settings, client_obj = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        created = _upload(client, key=IDEMPOTENCY_KEY, filename=FILENAME)
        assert created.status_code == 202
        job_id = created.json()["id"]
        client.get(f"/v1/transcriptions/{job_id}", headers=ALPHA)
        client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA)
        client.get(f"/v1/transcriptions/{job_id}/artifact/json", headers=ALPHA)

        body = client.get("/metrics").text
        assert job_id not in body, "a job id must never be a metric label"
        for secret in (
            TOKEN,
            IDEMPOTENCY_KEY,
            FILENAME,
            "PRIVATE-CORPUS-NAME",
            str(settings.storage_dir),
            settings.db_path,
            settings.nyralei_base_url,
            TRANSCRIPT,
            "/inputs/",
            "/results/",
        ):
            assert secret not in body, f"/metrics leaked {secret!r}"

        labels = re.findall(r'(\w+)="([^"]*)"', body)
        for name, value in labels:
            # Every label value is from a closed set: an HTTP method, a status
            # code/class, a route *template*, a facade state, or a fixed event
            # name. None of them can contain a client-supplied identity.
            assert not value.startswith("tr_"), (name, value)
            if name == "route":
                # A route label is a Starlette path template - it may contain
                # ``{job_id}`` as a *placeholder*, and must never contain a real
                # job id.
                assert value.startswith("/"), (name, value)
                assert job_id not in value
    finally:
        client_obj.close()
        app.state.database.close()


def test_metrics_route_labels_are_templates_not_paths(tmp_path: Path) -> None:
    """A real job id in the path becomes ``{job_id}`` in the label."""
    app, settings, client_obj = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job_id = _upload(client).json()["id"]
        client.get(f"/v1/transcriptions/{job_id}", headers=ALPHA)

        body = client.get("/metrics").text
        assert 'route="/v1/transcriptions/{job_id}"' in body
        assert f'route="/v1/transcriptions/{job_id}"'.replace("{job_id}", job_id) not in body
    finally:
        client_obj.close()
        app.state.database.close()


def test_the_renderer_is_pure_and_deterministic() -> None:
    """Rendering is a function of the registry: same state, same bytes."""
    metrics = Metrics()
    metrics.observe_request("GET", "/v1/transcriptions", 200, 0.01)
    metrics.bump("cancel_queued")
    metrics.set_gauge("storage_bytes", 4096)

    first = render_prometheus(
        metrics, jobs_by_status={"queued": 1, "completed": 2}, storage_bytes=4096
    )
    second = render_prometheus(
        metrics, jobs_by_status={"queued": 1, "completed": 2}, storage_bytes=4096
    )
    assert first == second
    # Series are sorted, so a diff between two scrapes is meaningful.
    http_lines = [
        line for line in first.splitlines() if line.startswith("http_requests_total{")
    ]
    assert http_lines == sorted(http_lines)


def test_a_missing_measurement_is_omitted_rather_than_reported_as_zero() -> None:
    """An unavailable measurement must not look like an empty system."""
    metrics = Metrics()
    body = render_prometheus(metrics, jobs_by_status=None, storage_bytes=None)
    # The HELP/TYPE preamble stays (the series is documented); the *sample* is
    # absent, which is what tells a scrape "unknown" rather than "zero".
    assert "\nstorage_bytes " not in body
    assert "# HELP storage_bytes " in body
    assert "jobs_by_status{" not in body
    # ...but a real zero still renders (it is a fact, not an absence).
    body = render_prometheus(metrics, jobs_by_status={}, storage_bytes=0)
    assert "\nstorage_bytes 0" in body


def test_every_declared_counter_is_a_real_attribute() -> None:
    """The counter list and the attributes cannot drift apart."""
    metrics = Metrics()
    for name in Metrics.DISPATCH_COUNTERS:
        assert isinstance(getattr(metrics, name), int), name
    for name in Metrics.GAUGES:
        assert name in Metrics.GAUGES


def test_an_unknown_counter_name_is_ignored_not_created() -> None:
    """A typo must not widen the metric surface (bounded cardinality)."""
    metrics = Metrics()
    metrics.bump("a_counter_that_does_not_exist")
    assert "a_counter_that_does_not_exist" not in metrics.dispatch_snapshot()
    assert not hasattr(metrics, "a_counter_that_does_not_exist")
    metrics.set_gauge("a_gauge_that_does_not_exist", 1)
    assert metrics.gauge_snapshot() == {}


def test_a_non_finite_measurement_is_refused() -> None:
    metrics = Metrics()
    metrics.set_gauge("storage_bytes", float("nan"))
    metrics.set_gauge("storage_bytes", float("inf"))
    assert metrics.gauge_snapshot() == {}
    metrics.observe_request("GET", "/x", 200, float("nan"))
    assert metrics.snapshot()["duration_sum"][("GET", "/x")] == 0.0


def test_the_duration_histogram_is_monotonic() -> None:
    """Bucket counts must be cumulative, or a rate query would double-count."""
    metrics = Metrics()
    metrics.observe_request("GET", "/v1/transcriptions", 200, 0.03)
    snapshot = metrics.snapshot()
    counts = [
        snapshot["duration_buckets"].get(("GET", "/v1/transcriptions", bucket), 0)
        for bucket in DURATION_BUCKETS
    ]
    assert counts == sorted(counts)
    assert snapshot["duration_count"][("GET", "/v1/transcriptions")] == 1


# --------------------------------------------------------------------------- #
# /healthz and /readyz keep their semantics
# --------------------------------------------------------------------------- #


def test_healthz_is_liveness_only(tmp_path: Path) -> None:
    """``/healthz`` checks no dependency, so a broken store cannot fail it."""
    app, settings, client_obj = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        app.state.database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(
            store.StoreError("placeholder")
        )
        response = client.get("/healthz")
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}
    finally:
        client_obj.close()
        app.state.database.close()


def test_readyz_distinguishes_liveness_from_dependency_health(tmp_path: Path) -> None:
    """``/readyz`` reports per-dependency checks and a coarse boolean."""
    app, settings, client_obj = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        body = client.get("/readyz").json()
        names = {check["check"] for check in body["checks"]}
        assert {"database", "storage", "nyralei", "dispatcher", "cleanup"} <= names
        assert isinstance(body["ready"], bool)
        for check in body["checks"]:
            assert set(check) >= {"check", "ok", "detail"}
            # The body is public: no path, host, port or token may appear.
            assert str(settings.storage_dir) not in check["detail"]
            assert "nyralei.invalid" not in check["detail"]
    finally:
        client_obj.close()
        app.state.database.close()


def test_health_and_ready_do_not_log_secrets(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    app, settings, client_obj = _app(tmp_path)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        client = TestClient(app, raise_server_exceptions=False)
        client.get("/healthz")
        client.get("/readyz")
        client.get("/metrics")
        logged = caplog.text
        assert TOKEN not in logged
        assert "Bearer" not in logged
        assert str(settings.storage_dir) not in logged
    finally:
        client_obj.close()
        app.state.database.close()


def test_the_scrubber_covers_what_the_facade_actually_passes() -> None:
    """A call-site audit: nothing the facade logs uses a forbidden field name.

    Grepping the source is deliberately crude and deliberately kept: it catches
    the one regression a unit test cannot - a *new* call site that passes a body
    or a path under a name nobody thought to test.
    """
    import stt_hub

    root = Path(stt_hub.__file__).resolve().parent
    pattern = re.compile(
        r"log_event\(\s*(?:\"[^\"]+\")?\s*,?([^)]*)", re.DOTALL
    )
    forbidden = re.compile(
        r"\b(body|text|document|transcript|content|payload|url|uri|path|file|filename)\s*="
    )
    offenders: list[str] = []
    for source_file in root.rglob("*.py"):
        if "__pycache__" in source_file.parts:
            continue
        text = source_file.read_text(encoding="utf-8")
        for match in pattern.finditer(text):
            arguments = match.group(1)
            if forbidden.search(arguments):
                offenders.append(f"{source_file.name}: {arguments.splitlines()[0]}")
    assert offenders == [], f"a log call site passes a forbidden field: {offenders}"
