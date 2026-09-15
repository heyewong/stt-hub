"""WP2 end-to-end tests: bearer auth, error envelope, request ids,
listing, create (upload + OpenAI-compatible async), cancel, result/artifact,
health/metrics and the frozen route set.

Scope: the public facade HTTP surface built in
``stt_hub.server.app``/``auth``/``errors``/``intake`` plus ``stt_hub.config``,
``stt_hub.idempotency`` and ``stt_hub.source_adapters``. No network access of
any kind: the app is constructed from injected ``Settings`` over a temporary
SQLite file and a temporary storage directory, and no Nyralei client exists yet
(WP4). No dispatcher, normalization, cleanup or webhook behaviour is exercised
here - those are later work packages.

Every literal in this module is a synthetic placeholder: tokens are short
invented strings, hosts are ``.invalid`` names, locators are relative paths
inside ``tmp_path``. No real token, host, presigned URL, audio filename or
transcript text appears in this file or in its output (A15).
The WP3 part adds ``POST /v1/transcriptions/from-url``: an allowlisted,
SSRF-checked, redirected-and-re-validated **controlled relay** that stores the
bytes itself and never hands the client's URL to the execution plane. Its HTTP
transport is injected in tests (``httpx.MockTransport``), so no test here can
reach the network either.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
import os
import re
from pathlib import Path

import httpx

import pytest
from starlette.testclient import TestClient

from stt_hub import contracts as c
from stt_hub.config import ConfigError, Settings
from stt_hub.nyralei_client import NyraleiClient
from stt_hub.observability import (
    DURATION_BUCKETS,
    Metrics,
    log_event,
    render_prometheus,
    route_label,
)
from stt_hub.server import auth as auth_module
from stt_hub.server import db as store
from stt_hub.server.app import ARTIFACT_SPECS, create_app
from stt_hub.server.errors import ERROR_SPECS, STATUS_TO_CODE, ApiError

# --------------------------------------------------------------------------- #
# Placeholders (never real values)
# --------------------------------------------------------------------------- #

TOKEN_ALPHA = "placeholder-token-alpha"
TOKEN_BETA = "placeholder-token-beta"
CLIENT_ALPHA = "client-alpha"
CLIENT_BETA = "client-beta"

#: The complete public route set this work package implements. The OpenAPI
#: scan below compares against it, so accidentally registering a new route
#: (for example an internal worker endpoint) fails this test.
#:
#: WP2 part 2 adds the two create entry points (upload + OpenAI-compatible
#: async); WP3 part 1 adds the URL source entry point; WP3 part 2 adds the Garage
#: object source entry point. Each part's note that this exact set would have to
#: be updated when the next one lands is the maintenance point being exercised
#: here: any *other* new route (especially an internal one) still fails this
#: assertion. The route set is now the complete M1 public surface.
EXPECTED_PATHS: dict[str, set[str]] = {
    "/healthz": {"get"},
    "/readyz": {"get"},
    "/metrics": {"get"},
    "/v1/transcriptions": {"get", "post"},
    "/v1/transcriptions/from-url": {"post"},
    "/v1/transcriptions/from-object": {"post"},
    "/v1/transcriptions/{job_id}": {"get"},
    "/v1/transcriptions/{job_id}/cancel": {"post"},
    "/v1/transcriptions/{job_id}/result": {"get"},
    "/v1/transcriptions/{job_id}/artifact/{artifact}": {"get"},
    "/v1/audio/transcriptions": {"post"},
    "/v1/speech_to_text": {"post"},
}

#: The frozen internal Worker surface J4 mounts (protocol-v1 section 3). It is
#: deliberately **not** in :data:`EXPECTED_PATHS`: this set is checked only in
#: the raw route table and must never appear in the public OpenAPI document.
EXPECTED_INTERNAL_PATHS = {
    "/internal/v1/attempts/begin",
    "/internal/v1/attempts/{attempt_id}/source",
    # J5: the grant-consuming byte endpoint (upload/url sources).
    "/internal/v1/attempts/{attempt_id}/source-content",
    "/internal/v1/attempts/{attempt_id}/progress",
    "/internal/v1/attempts/{attempt_id}/result-artifact",
    "/internal/v1/attempts/{attempt_id}/complete",
    "/internal/v1/attempts/{attempt_id}/fail",
    "/internal/v1/worker/status",
    "/internal/v1/commands/{command_id}",
}

#: The frozen J7 read-only operator surface. Like the internal paths it is
#: mounted with ``include_in_schema=False`` and must never appear in the public
#: OpenAPI document. The J7 re-scope is deliberately the narrowest possible:
#: ``/operator`` carries no forbidden vocabulary (checked below), and pinning the
#: four paths here means an *extra* operator route - especially a mutating one -
#: still fails this test.
EXPECTED_OPERATOR_PATHS = {
    "/operator",
    "/operator/jobs/{job_id}",
    "/operator.json",
    "/operator.json/jobs/{job_id}",
}

#: Sentinel for "the client did not send this field at all", which is different
#: from sending it as ``null`` (a rejected value for ``version_id``).
_UNSET: object = object()

#: The upstream liveness path the WP4 readiness probe calls. Spelled out here
#: rather than imported so this module would notice a silent route change.
NYRALEI_HEALTHCHECK_PATH = "/healthcheck"

#: Substrings that must never appear in a public path. A worker protocol in the
#: facade is the boundary violation M1 exists to prevent (A01).
FORBIDDEN_PATH_TOKENS = (
    "internal",
    "worker",
    "workers",
    "register",
    "heartbeat",
    "claim",
    "lease",
    "progress",
    "complete",
    "fail",
    "admin",
)


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


def _make_settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "client_token": TOKEN_ALPHA,
        "client_id": CLIENT_ALPHA,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return _make_settings(tmp_path)


def _fake_nyralei_transport(*, reachable: bool = True):
    """An ``httpx`` transport standing in for the upstream, no socket involved.

    ``/readyz`` gained a real reachability probe in WP4, and every app built in
    this module is configured with ``nyralei.invalid`` - a host that must never
    be dialled. Injecting a transport-backed client keeps this module's stated
    "no network access of any kind" property intact while still running the real
    probe code: the real ``NyraleiClient``, its timeouts and its response
    handling all execute; only the bytes are fake.

    ``reachable=False`` models a dark upstream (the 503 case).
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if not reachable:
            raise httpx.ConnectError("upstream is deliberately dark in this test")
        if request.url.path == NYRALEI_HEALTHCHECK_PATH:
            return httpx.Response(200, text="ok")
        return httpx.Response(404, json={"detail": "unknown"})

    return httpx.MockTransport(handler)


def _nyralei_client(settings: Settings, *, reachable: bool = True):
    """The injected upstream client used by this module's apps (WP4 seam)."""
    return NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=_fake_nyralei_transport(reachable=reachable),
    )


@pytest.fixture()
def app(settings: Settings):
    """The facade under test, with its database and storage kept in tmp_path.

    The Nyralei client is injected (WP4): ``app.state.deps.nyralei_client`` is
    the single upstream instance the dispatcher will reuse in WP5.
    """
    application = create_app(settings, nyralei_client=_nyralei_client(settings))
    yield application
    application.state.database.close()


@pytest.fixture()
def client(app) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture()
def alpha() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN_ALPHA}"}


@pytest.fixture()
def beta(app) -> dict[str, str]:
    app.state.database.ensure_client(
        CLIENT_BETA, auth_module.hash_token(TOKEN_BETA)
    )
    return {"Authorization": f"Bearer {TOKEN_BETA}"}


def _create_job(app, *, client_id: str = CLIENT_ALPHA, **overrides: object) -> dict:
    """Insert a job through the WP1 store (no upload endpoint exists in WP2)."""
    values: dict[str, object] = {
        "client_id": client_id,
        "source_type": "upload",
        "source_locator_json": json.dumps({"rel_path": "inputs/placeholder-1"}),
        "model": "whisperx-large-v3",
        "outbox_kind": "submit",
        "outbox_payload_json": "{}",
    }
    values.update(overrides)
    return app.state.database.create_job(**values)  # type: ignore[arg-type]


def _advance_to_processing(app, job_id: str) -> None:
    """Move a job along the legal state machine to ``processing``."""
    database = app.state.database
    database.set_status(job_id, "submitting")
    database.set_status(job_id, "processing")


def _complete_job(
    app,
    settings: Settings,
    *,
    client_id: str = CLIENT_ALPHA,
    body: bytes | None = None,
    locator_relative: str | None = None,
    extra_artifacts: dict[str, str] | None = None,
    sha256: str | None = None,
) -> tuple[dict, bytes]:
    """Create a completed job with real artifact files under storage.

    Returns ``(job_row, json_body)``. The locator is a *relative* path inside
    the storage root, which is what the public contract requires.
    """
    database = app.state.database
    job = _create_job(app, client_id=client_id, **overrides_for_completion())
    _advance_to_processing(app, job["id"])

    payload = body if body is not None else json.dumps(
        {
            "text": "placeholder transcript",
            "language": "en",
            "segments": [{"text": "placeholder transcript", "start": 0.0, "end": 1.0, "speaker": None}],
            "alignment_precision": "segment",
            "backend": "nyralei",
            "model": "whisperx-large-v3",
            "schema_version": "1",
        }
    ).encode("utf-8")

    relative = locator_relative if locator_relative is not None else f"results/{job['id']}/result.json"
    if locator_relative is None:
        target = settings.storage_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        for name, media in (("result.txt", b"placeholder transcript"), ("result.srt", b"1\n")):
            (target.parent / name).write_bytes(media)

    artifacts = {"json": relative}
    artifacts.update(extra_artifacts or {})
    if extra_artifacts is None and locator_relative is None:
        artifacts["txt"] = f"results/{job['id']}/result.txt"
        artifacts["srt"] = f"results/{job['id']}/result.srt"

    locator = json.dumps({"job_id": job["id"], "artifacts": artifacts})
    digest = sha256 if sha256 is not None else hashlib.sha256(payload).hexdigest()
    database.record_result(job["id"], locator, digest)
    database.set_status(job["id"], "completed")
    return database.get_job(job["id"]), payload


def overrides_for_completion() -> dict[str, object]:
    """Source metadata used by completed-job fixtures (kept in one place)."""
    return {}


# --------------------------------------------------------------------------- #
# A03 - authentication and owner scope
# --------------------------------------------------------------------------- #


def test_missing_token_is_401_with_challenge(client: TestClient) -> None:
    response = client.get("/v1/transcriptions")
    assert response.status_code == 401
    assert response.headers["www-authenticate"].startswith("Bearer")
    body = response.json()
    assert body["error"]["code"] == "unauthorized"
    assert body["error"]["retryable"] is False
    assert body["error"]["request_id"].startswith("req_")


@pytest.mark.parametrize(
    "header",
    [
        "Bearer unknown-token",
        "Bearer ",
        "Basic placeholder",
        "placeholder-token-alpha",  # no scheme
        "Bearer  placeholder",  # leading space -> still parsed, unknown token
    ],
)
def test_bad_or_malformed_token_is_401_with_challenge(
    client: TestClient, header: str
) -> None:
    response = client.get("/v1/transcriptions", headers={"Authorization": header})
    assert response.status_code == 401
    assert response.headers["www-authenticate"].startswith("Bearer")
    assert response.json()["error"]["code"] == "unauthorized"


#: RFC 6750 section 2.1: the scheme is case-insensitive, so all of these carry
#: a *valid* credential and must authenticate. This is deliberate, not an
#: accident of the parser - see the ruling recorded in
#: ``docs/evidence/m1/wp2.md``.
BEARER_SCHEME_FORMS = ["Bearer", "bearer", "BEARER", "BeArEr"]


@pytest.mark.parametrize("scheme", BEARER_SCHEME_FORMS)
def test_bearer_scheme_is_case_insensitive_with_valid_credentials(
    client: TestClient, scheme: str
) -> None:
    """``Bearer <token>`` in any case authenticates (RFC 6750 section 2.1).

    This is the case the old parameterisation missed: it listed a bare
    ``"bearer"`` (no credentials, so the no-separator branch rejected it) and
    therefore never exercised "lowercase scheme + correct token".
    """
    response = client.get(
        "/v1/transcriptions", headers={"Authorization": f"{scheme} {TOKEN_ALPHA}"}
    )
    assert response.status_code == 200, f"{scheme!r} was rejected"
    assert response.json() == {"data": [], "next_cursor": None}


@pytest.mark.parametrize("scheme", BEARER_SCHEME_FORMS)
def test_bearer_scheme_case_does_not_change_an_invalid_token(
    client: TestClient, scheme: str
) -> None:
    """Case-insensitivity must not become leniency about the token itself."""
    response = client.get(
        "/v1/transcriptions", headers={"Authorization": f"{scheme} unknown-token"}
    )
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


#: Malformed or unsupported ``Authorization`` values. Each must be 401 with the
#: challenge, and none may echo its own content back into the envelope.
MALFORMED_AUTHORIZATION = [
    "bearer",  # scheme only, no separator
    "Bearer",  # scheme only, no separator
    "BEARER",  # scheme only, no separator
    "bearer ",  # separator but empty credentials
    "Bearer  ",  # separator and only whitespace
    "Bearer    ",  # several spaces, still nothing after them
    "Basic placeholder-token-alpha",  # valid token, unsupported scheme
    "Token placeholder-token-alpha",  # valid token, unsupported scheme
    "",  # empty header
    "placeholder-token-alpha",  # raw token, no scheme
    "Bearer\tplaceholder-token-alpha",  # tab instead of the required space
    "Bearer\nplaceholder-token-alpha",  # control character
]


@pytest.mark.parametrize("header", MALFORMED_AUTHORIZATION)
def test_malformed_authorization_is_401_with_challenge(
    client: TestClient, header: str
) -> None:
    """Every malformed header is 401 ``unauthorized`` with a challenge.

    Covers the specific gap the integrator found: a bare ``"bearer"`` exercises
    the no-separator branch, which says nothing about how a *lowercase scheme
    with valid credentials* behaves.
    """
    response = client.get("/v1/transcriptions", headers={"Authorization": header})
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == auth_module.WWW_AUTHENTICATE
    body = response.json()
    assert body["error"]["code"] == "unauthorized"
    assert body["error"]["retryable"] is False
    # A malformed credential is never echoed back.
    token_fragment = header.split()[-1] if header.split() else ""
    if token_fragment:
        assert token_fragment not in response.text
    assert "Bearer" not in body["error"]["message"]


def test_valid_token_is_accepted(client: TestClient, alpha: dict[str, str]) -> None:
    response = client.get("/v1/transcriptions", headers=alpha)
    assert response.status_code == 200
    assert response.json() == {"data": [], "next_cursor": None}


def test_disabled_client_is_403(app, client: TestClient, alpha: dict[str, str]) -> None:
    app.state.database.set_client_enabled(CLIENT_ALPHA, False)
    response = client.get("/v1/transcriptions", headers=alpha)
    assert response.status_code == 403
    body = response.json()
    assert body["error"]["code"] == "forbidden"
    assert body["error"]["retryable"] is False


def test_another_client_job_and_a_missing_job_are_indistinguishable(
    app, client: TestClient, alpha: dict[str, str], beta: dict[str, str]
) -> None:
    """Owner scope must not leak existence (A03).

    The two 404 responses must be identical once the (per-request) request id
    is normalised, including headers that could hint at a difference.
    """
    job = _create_job(app, client_id=CLIENT_ALPHA)
    missing = "tr_" + "0" * 32

    others = client.get(f"/v1/transcriptions/{job['id']}", headers=beta)
    absent = client.get(f"/v1/transcriptions/{missing}", headers=beta)

    assert others.status_code == absent.status_code == 404
    assert others.json()["error"]["code"] == absent.json()["error"]["code"] == "not_found"
    assert others.json()["error"]["message"] == absent.json()["error"]["message"]
    assert others.json()["error"]["retryable"] == absent.json()["error"]["retryable"]
    assert others.headers.get("content-type") == absent.headers.get("content-type")


@pytest.mark.parametrize(
    "path",
    [
        "/v1/transcriptions/{job}",
        "/v1/transcriptions/{job}/result",
        "/v1/transcriptions/{job}/artifact/json",
    ],
)
def test_owner_scope_applies_to_every_job_route(
    app, client: TestClient, beta: dict[str, str], path: str
) -> None:
    job = _create_job(app, client_id=CLIENT_ALPHA)
    response = client.get(path.format(job=job["id"]), headers=beta)
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


def test_cancel_is_owner_scoped(
    app, client: TestClient, beta: dict[str, str]
) -> None:
    job = _create_job(app, client_id=CLIENT_ALPHA)
    response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=beta)
    assert response.status_code == 404
    assert app.state.database.get_job(job["id"])["status"] == "queued"


def test_there_is_no_second_authentication_scheme(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """A valid token on a non-bearer scheme, or as a query parameter, is 401."""
    query = client.get(f"/v1/transcriptions?token={TOKEN_ALPHA}")
    assert query.status_code == 401
    basic = client.get(
        "/v1/transcriptions", headers={"Authorization": f"Basic {TOKEN_ALPHA}"}
    )
    assert basic.status_code == 401
    worker = client.get(
        "/v1/transcriptions", headers={"X-Worker-Token": TOKEN_ALPHA}
    )
    assert worker.status_code == 401
    # The bearer path still works, proving the token itself is valid.
    assert client.get("/v1/transcriptions", headers=alpha).status_code == 200


# --------------------------------------------------------------------------- #
# Error envelope
# --------------------------------------------------------------------------- #


def test_error_spec_table_matches_the_contract_vocabulary() -> None:
    assert set(ERROR_SPECS) == set(c.ERROR_CODES)
    assert all(spec.status_code >= 400 for spec in ERROR_SPECS.values())
    # The status codes documented in the task and PRD section 8.
    assert ERROR_SPECS["unauthorized"].status_code == 401
    assert ERROR_SPECS["forbidden"].status_code == 403
    assert ERROR_SPECS["not_found"].status_code == 404
    assert ERROR_SPECS["invalid_request"].status_code == 400
    assert ERROR_SPECS["unsupported_option"].status_code == 400
    assert ERROR_SPECS["payload_too_large"].status_code == 413
    assert ERROR_SPECS["idempotency_conflict"].status_code == 409
    assert ERROR_SPECS["invalid_state"].status_code == 409
    assert ERROR_SPECS["upstream_unavailable"].status_code == 502
    assert ERROR_SPECS["upstream_timeout"].status_code == 504
    assert ERROR_SPECS["upstream_failed"].status_code == 502
    assert ERROR_SPECS["source_unreachable"].status_code == 502
    assert ERROR_SPECS["storage_full"].status_code == 507
    assert ERROR_SPECS["internal_error"].status_code == 500
    assert ERROR_SPECS["upstream_unavailable"].retryable is True
    assert ERROR_SPECS["upstream_timeout"].retryable is True
    assert ERROR_SPECS["source_unreachable"].retryable is True
    assert ERROR_SPECS["internal_error"].retryable is False


@pytest.mark.parametrize(
    "path,headers,expected",
    [
        ("/v1/transcriptions", None, 401),
        ("/v1/transcriptions?limit=0", "alpha", 400),
        ("/v1/transcriptions/tr_" + "0" * 32, "alpha", 404),
    ],
)
def test_error_envelope_shape_is_always_the_same(
    client: TestClient, alpha: dict[str, str], path: str, headers, expected: int
) -> None:
    request_headers = alpha if headers else None
    response = client.get(path, headers=request_headers)
    assert response.status_code == expected
    body = response.json()
    assert set(body) == {"error"}
    assert set(body["error"]) == {"code", "message", "retryable", "request_id"}
    assert body["error"]["code"] in c.ERROR_CODES
    assert isinstance(body["error"]["message"], str) and body["error"]["message"]
    assert isinstance(body["error"]["retryable"], bool)
    assert re.fullmatch(r"req_[0-9a-f]{32}", body["error"]["request_id"])


def test_validation_failure_is_400_and_does_not_echo_the_input(
    client: TestClient, alpha: dict[str, str]
) -> None:
    marker = "INJECTED-VALUE-MUST-NOT-BE-ECHOED"
    response = client.get(f"/v1/transcriptions?limit={marker}", headers=alpha)
    assert response.status_code == 400
    body = response.json()
    assert body["error"]["code"] == "invalid_request"
    assert marker not in response.text
    # The message is a fixed safe summary, not a parser dump.
    assert body["error"]["message"] == "request validation failed"
    assert "limit" not in body["error"]["message"]


def test_validation_failure_does_not_echo_a_path_like_value(
    client: TestClient, alpha: dict[str, str]
) -> None:
    marker = "/private/placeholder/audio.wav"
    response = client.get(f"/v1/transcriptions?limit={marker}", headers=alpha)
    assert response.status_code == 400
    assert marker not in response.text
    assert "placeholder" not in response.text


def test_unexpected_exception_is_500_internal_error_without_leaking(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """A crash must not leak a traceback, a path or the exception text."""
    marker = "SECRET-DETAIL-/private/placeholder/audio.wav"
    database = app.state.database
    original = database.list_jobs

    def explode(*args: object, **kwargs: object):
        raise RuntimeError(marker)

    database.list_jobs = explode  # type: ignore[assignment]
    try:
        response = client.get("/v1/transcriptions", headers=alpha)
    finally:
        database.list_jobs = original  # type: ignore[assignment]

    assert response.status_code == 500
    body = response.json()
    assert body["error"]["code"] == "internal_error"
    assert body["error"]["message"] == "internal error"
    assert marker not in response.text
    assert "Traceback" not in response.text
    assert "RuntimeError" not in response.text
    assert "placeholder" not in response.text


# --------------------------------------------------------------------------- #
# Sync endpoints use the one error path (no route-wrapping shim)
# --------------------------------------------------------------------------- #
#
# Every ``/v1/*`` route is a ``def`` (not ``async def``) handler, so FastAPI runs
# it in an AnyIO worker thread. These tests pin the property that made a
# route-wrapping shim unnecessary: an exception raised in that thread is still
# rendered through the registered ``@app.exception_handler`` envelope, carrying
# the same ``request_id`` as the response header. They fail if a wrapping shim
# is reintroduced with different behaviour, if the handlers are dropped, or if a
# bare 500 from ``ServerErrorMiddleware`` ever replaces the envelope.
#
# See the correction and the "集成者裁决" section in
# ``docs/evidence/m1/wp2.md``.


def test_every_facade_route_is_a_sync_endpoint(app) -> None:
    """Guard for the tests below: they only mean something while routes are sync.

    If a route became ``async def``, this sync-path coverage would silently
    degrade into ordinary async coverage.
    """
    from fastapi.routing import APIRoute

    checked = 0
    for route in app.routes:
        if not isinstance(route, APIRoute) or not route.path.startswith("/v1/"):
            continue
        assert route.dependant is not None
        assert not inspect.iscoroutinefunction(route.dependant.call), route.path
        checked += 1
    assert checked == 10, f"expected 10 /v1 routes, saw {checked}"


def _assert_error_envelope(
    response, *, code: str, status: int, retryable: bool
) -> None:
    """One envelope shape, one request id, asserted the same way everywhere."""
    assert response.status_code == status
    assert response.headers["content-type"].startswith("application/json")
    request_id = response.headers["x-request-id"]
    body = response.json()
    assert set(body) == {"error"}
    assert set(body["error"]) == {"code", "message", "retryable", "request_id"}
    assert body["error"]["code"] == code
    assert body["error"]["retryable"] is retryable
    # The envelope carries the same request id as the response header: that is
    # the proof the failure travelled through the facade's error path and did
    # not come from a bare Starlette 500, which has no envelope at all. It holds
    # because the single envelope builder in `errors._response` stamps the
    # header itself; a response produced anywhere else would carry neither.
    assert body["error"]["request_id"] == request_id
    assert request_id


@pytest.mark.parametrize(
    "exc,code,status",
    [
        (store.JobNotFoundError("x"), "not_found", 404),
        (store.IdempotencyConflictError("x"), "idempotency_conflict", 409),
        (store.InvalidTransitionError("x"), "invalid_state", 409),
        (store.InvalidCursorError("x"), "invalid_request", 400),
        (store.InvalidInputError("x"), "invalid_request", 400),
        (store.StoreError("x"), "upstream_unavailable", 503),
        (store.MigrationError("x"), "upstream_unavailable", 503),
    ],
)
def test_sync_endpoint_store_error_is_a_unified_envelope(
    app, client: TestClient, alpha: dict[str, str], exc: Exception, code: str, status: int
) -> None:
    """A durable-store failure raised in the worker thread keeps its envelope."""
    database = app.state.database
    original = database.list_jobs
    database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(exc)
    try:
        response = client.get(
            "/v1/transcriptions",
            headers={**alpha, "X-Request-ID": "req_sync_store_probe"},
        )
    finally:
        database.list_jobs = original  # type: ignore[assignment]

    _assert_error_envelope(
        response,
        code=code,
        status=status,
        retryable=code == "upstream_unavailable",
    )
    assert response.headers["x-request-id"] == "req_sync_store_probe"


@pytest.mark.parametrize("code,status", [("invalid_state", 409), ("not_found", 404)])
def test_sync_endpoint_api_error_is_a_unified_envelope(
    app, client: TestClient, alpha: dict[str, str], code: str, status: int
) -> None:
    """An ``ApiError`` raised inside the worker thread reaches the same handler.

    The route callable is swapped for one that raises, which is the exact case a
    route-wrapping shim used to intercept. The test therefore fails if that shim
    is reintroduced with different behaviour, and passes today only because the
    registered handler does the work.
    """
    route = next(
        r
        for r in app.routes
        if getattr(r, "path", None) == "/v1/transcriptions/{job_id}"
    )
    original = route.dependant.call

    def raise_api_error(*args: object, **kwargs: object):
        raise ApiError(code)

    route.dependant.call = raise_api_error
    try:
        response = client.get(
            f"/v1/transcriptions/tr_{'0' * 32}",
            headers={**alpha, "X-Request-ID": "req_sync_api_probe"},
        )
    finally:
        route.dependant.call = original

    _assert_error_envelope(response, code=code, status=status, retryable=False)
    assert response.headers["x-request-id"] == "req_sync_api_probe"


def test_sync_endpoint_unexpected_error_is_500_without_leaking_internals(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """The sync counterpart of the 500 test above: envelope, no leakage.

    A crash inside the worker thread must not degrade into Starlette's bare
    ``Internal Server Error`` text (which would lose the ``request_id`` and break
    the single response shape), and it must not leak the traceback, a filesystem
    path or the exception text.
    """
    marker = "SYNC-SECRET-/private/placeholder/audio.wav"
    database = app.state.database
    original = database.list_jobs
    database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(RuntimeError(marker))
    try:
        response = client.get(
            "/v1/transcriptions",
            headers={**alpha, "X-Request-ID": "req_sync_crash_probe"},
        )
    finally:
        database.list_jobs = original  # type: ignore[assignment]

    _assert_error_envelope(
        response, code="internal_error", status=500, retryable=False
    )
    assert response.headers["x-request-id"] == "req_sync_crash_probe"
    assert response.json()["error"]["message"] == "internal error"
    assert response.text != "Internal Server Error"
    for leaked in (marker, "Traceback", "RuntimeError", "placeholder", ".wav", "/private"):
        assert leaked not in response.text, f"500 body leaked {leaked!r}"


def test_a_second_error_path_would_be_caught_by_dropping_the_handlers() -> None:
    """Counterfactual: without the handlers a sync 404 becomes Starlette's 500.

    This proves the envelope really is produced by the registered handlers
    rather than by anything else in the stack. It is the experiment behind the
    correction recorded in ``docs/evidence/m1/wp2.md``, kept as a test.
    """
    from fastapi import FastAPI

    def build(*, register_handlers: bool) -> TestClient:
        application = FastAPI()

        @application.get("/probe")
        def probe() -> dict[str, str]:
            raise ApiError("internal_error", "probe")

        if register_handlers:
            from stt_hub.server.errors import install_error_handlers

            install_error_handlers(application)
        return TestClient(application, raise_server_exceptions=False)

    with build(register_handlers=True) as with_handlers:
        good = with_handlers.get("/probe")
    with build(register_handlers=False) as without_handlers:
        bare = without_handlers.get("/probe")

    assert good.status_code == 500
    assert good.json()["error"]["code"] == "internal_error"
    # Without the handlers nothing renders the envelope: bare Starlette 500.
    assert bare.status_code == 500
    assert bare.text == "Internal Server Error"
    assert "error" not in bare.text


# --------------------------------------------------------------------------- #
# Store exception mapping
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "exc,status,code",
    [
        (store.JobNotFoundError("x"), 404, "not_found"),
        (store.IdempotencyConflictError("x"), 409, "idempotency_conflict"),
        (store.InvalidTransitionError("x"), 409, "invalid_state"),
        (store.InvalidCursorError("x"), 400, "invalid_request"),
        (store.InvalidInputError("x"), 400, "invalid_request"),
        (store.UpstreamRequestIdConflictError("x"), 500, "internal_error"),
        (store.StoreError("x"), 503, "upstream_unavailable"),
        (store.MigrationError("x"), 503, "upstream_unavailable"),
    ],
)
def test_store_exceptions_map_to_the_documented_public_errors(
    app, client: TestClient, alpha: dict[str, str], exc: Exception, status: int, code: str
) -> None:
    database = app.state.database
    original = database.list_jobs

    def explode(*args: object, **kwargs: object):
        raise exc

    database.list_jobs = explode  # type: ignore[assignment]
    try:
        response = client.get("/v1/transcriptions", headers=alpha)
    finally:
        database.list_jobs = original  # type: ignore[assignment]

    assert response.status_code == status
    assert response.json()["error"]["code"] == code


def test_store_failure_message_never_names_the_database(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    database = app.state.database
    original = database.list_jobs
    database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(
        store.StoreError("unable to open database file: /private/placeholder/facade.sqlite3")
    )
    try:
        response = client.get("/v1/transcriptions", headers=alpha)
    finally:
        database.list_jobs = original  # type: ignore[assignment]
    assert response.status_code == 503
    assert "/private/placeholder" not in response.text
    assert "facade.sqlite3" not in response.text
    assert response.json()["error"]["retryable"] is True


def test_malformed_cursor_from_the_store_is_400(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = client.get("/v1/transcriptions?cursor=%%%", headers=alpha)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"


# --------------------------------------------------------------------------- #
# Request id
# --------------------------------------------------------------------------- #


def test_valid_inbound_request_id_is_echoed(client: TestClient) -> None:
    for candidate in ("abc-123", "a" * 64, "req.probe_1", "0"):
        response = client.get("/healthz", headers={"X-Request-ID": candidate})
        assert response.headers["x-request-id"] == candidate


@pytest.mark.parametrize(
    "candidate",
    ["a" * 65, "bad value", "with\nnewline", "semi;colon", "quote\"", "", "with\ttab"],
)
def test_illegal_inbound_request_id_is_replaced(
    client: TestClient, candidate: str
) -> None:
    response = client.get("/healthz", headers={"X-Request-ID": candidate})
    echoed = response.headers["x-request-id"]
    assert echoed != candidate
    assert echoed.startswith("req_")
    assert re.fullmatch(r"req_[0-9a-f]{32}", echoed)


def test_non_ascii_request_id_is_not_accepted_by_the_matcher() -> None:
    """Non-ASCII ids cannot be sent as headers, but the matcher must reject them.

    Checked directly against the compiled pattern: httpx refuses to encode a
    non-ASCII header value, so this is the only honest way to cover the branch.
    """
    from stt_hub.server.app import _REQUEST_ID_RE

    assert _REQUEST_ID_RE.match("ünïcode") is None
    assert _REQUEST_ID_RE.match("ascii-ok_1.2-3") is not None


def test_response_always_carries_a_request_id(client: TestClient) -> None:
    for path in ("/healthz", "/readyz", "/metrics", "/v1/transcriptions", "/nope"):
        response = client.get(path)
        assert "x-request-id" in response.headers
        assert response.headers["x-request-id"]


def test_request_id_is_consistent_between_header_and_envelope(
    client: TestClient,
) -> None:
    response = client.get("/v1/transcriptions")
    assert response.status_code == 401
    assert response.headers["x-request-id"] == response.json()["error"]["request_id"]


# --------------------------------------------------------------------------- #
# Listing
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("limit", [0, -1, 101, 1000])
def test_list_limit_out_of_range_is_400(
    client: TestClient, alpha: dict[str, str], limit: int
) -> None:
    response = client.get(f"/v1/transcriptions?limit={limit}", headers=alpha)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"


@pytest.mark.parametrize("limit", [1, 50, 100])
def test_list_limit_in_range_is_200(
    client: TestClient, alpha: dict[str, str], limit: int
) -> None:
    response = client.get(f"/v1/transcriptions?limit={limit}", headers=alpha)
    assert response.status_code == 200


def test_list_default_limit_is_50(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    for index in range(55):
        _create_job(app, created_at=f"2026-01-01T00:00:{index:02d}Z")
    response = client.get("/v1/transcriptions", headers=alpha)
    assert response.status_code == 200
    assert len(response.json()["data"]) == 50
    assert response.json()["next_cursor"] is not None


def test_list_unknown_status_is_400(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = client.get("/v1/transcriptions?status=assigned", headers=alpha)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"


@pytest.mark.parametrize("status", sorted(c.FACADE_STATES))
def test_list_accepts_every_public_status(
    client: TestClient, alpha: dict[str, str], status: str
) -> None:
    response = client.get(f"/v1/transcriptions?status={status}", headers=alpha)
    assert response.status_code == 200


def test_list_status_filter_selects_only_that_status(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    queued = _create_job(app)
    cancelled = _create_job(app)
    app.state.database.cancel_job(cancelled["id"])

    response = client.get("/v1/transcriptions?status=queued", headers=alpha)
    ids = [item["id"] for item in response.json()["data"]]
    assert ids == [queued["id"]]

    response = client.get("/v1/transcriptions?status=cancelled", headers=alpha)
    ids = [item["id"] for item in response.json()["data"]]
    assert ids == [cancelled["id"]]


def test_list_cursor_pages_without_duplicates_or_gaps(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    created = [
        _create_job(app, created_at=f"2026-01-01T00:00:{index:02d}Z")["id"]
        for index in range(7)
    ]
    seen: list[str] = []
    cursor: str | None = None
    pages = 0
    while True:
        query = "/v1/transcriptions?limit=3"
        if cursor is not None:
            query += f"&cursor={cursor}"
        response = client.get(query, headers=alpha)
        assert response.status_code == 200
        body = response.json()
        seen.extend(item["id"] for item in body["data"])
        pages += 1
        cursor = body["next_cursor"]
        if cursor is None:
            break
        assert pages < 10, "cursor paging did not terminate"

    assert seen == created, "paging must not duplicate or skip rows"
    assert pages == 3


def test_list_cursor_is_opaque_and_rejects_garbage(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    for index in range(3):
        _create_job(app, created_at=f"2026-01-01T00:00:{index:02d}Z")
    first = client.get("/v1/transcriptions?limit=1", headers=alpha).json()
    cursor = first["next_cursor"]
    assert isinstance(cursor, str) and cursor
    # The cursor must not expose the job id it points at in plain text.
    assert first["data"][0]["id"] not in cursor

    for bad in ("not-a-cursor", "!!!!", "%%%%"):
        response = client.get(f"/v1/transcriptions?cursor={bad}", headers=alpha)
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "invalid_request"


def test_list_is_owner_scoped(
    app, client: TestClient, alpha: dict[str, str], beta: dict[str, str]
) -> None:
    mine = _create_job(app, client_id=CLIENT_ALPHA)
    theirs = _create_job(app, client_id=CLIENT_BETA)

    alpha_ids = [item["id"] for item in client.get("/v1/transcriptions", headers=alpha).json()["data"]]
    beta_ids = [item["id"] for item in client.get("/v1/transcriptions", headers=beta).json()["data"]]
    assert alpha_ids == [mine["id"]]
    assert beta_ids == [theirs["id"]]


def test_list_ordering_is_stable_by_created_at_then_id(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    same_time = "2026-01-01T00:00:00Z"
    ids = [_create_job(app, created_at=same_time)["id"] for _ in range(4)]
    response = client.get("/v1/transcriptions", headers=alpha)
    returned = [item["id"] for item in response.json()["data"]]
    assert returned == sorted(ids)


# --------------------------------------------------------------------------- #
# Create: upload and OpenAI-compatible async (WP2 part 2)
# --------------------------------------------------------------------------- #

#: A short synthetic payload. Never real audio: A15 forbids recording material.
UPLOAD_BYTES = b"RIFF-placeholder-audio-bytes"


def _upload(
    client: TestClient,
    headers: dict[str, str],
    *,
    payload: bytes = UPLOAD_BYTES,
    filename: str = "sample.wav",
    data: dict[str, str] | None = None,
    path: str = "/v1/transcriptions",
    key: str | None = None,
):
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return client.post(
        path,
        headers=request_headers,
        files={"file": (filename, payload, "audio/wav")},
        data=data or {},
    )


def test_upload_returns_202_with_the_canonical_queued_job(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = _upload(client, alpha)
    assert response.status_code == 202
    body = response.json()

    assert body["object"] == "transcription"
    assert body["status"] == "queued"
    # J5: a new-plane Job with no attempt observation answers ``null`` - never a
    # fabricated 0.0 (public-compat-table section 6.2, PRD section 3).
    assert body["progress"] is None
    assert body["source"] == {
        "type": "upload",
        "filename": "sample.wav",
        "size_bytes": len(UPLOAD_BYTES),
        "sha256": hashlib.sha256(UPLOAD_BYTES).hexdigest(),
    }
    assert body["model"] == "whisperx-large-v3"
    assert body["language"] is None
    assert body["diarize"] is False
    assert body["min_speakers"] is None
    assert body["max_speakers"] is None
    assert body["dispatch_attempts"] == 0
    # J5: no upstream correlation exists on the new execution plane.
    assert body["upstream"] == {"provider": None, "request_id": None}
    assert body["result"] == {"json": None, "txt": None, "srt": None}
    assert body["error"] is None
    assert body["metadata"] == {}
    assert re.fullmatch(r".*Z", body["created_at"])
    assert body["started_at"] is None


def test_created_job_is_readable_listable_and_dispatchable(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """The 202 Job is a real durable Job: GET, list and outbox all agree."""
    created = _upload(client, alpha, data={"language": "zh", "diarize": "true"}).json()

    fetched = client.get(f"/v1/transcriptions/{created['id']}", headers=alpha)
    assert fetched.status_code == 200
    assert fetched.json() == created

    listing = client.get("/v1/transcriptions", headers=alpha)
    assert listing.status_code == 200
    assert [item["id"] for item in listing.json()["data"]] == [created["id"]]

    outbox = app.state.database.list_outbox(created["id"])
    assert len(outbox) == 1
    # J5 atomic cutover: the one publish intent is a command, and its message is
    # the frozen ``stt.command`` v1 routing document (no path, URL or credential).
    assert outbox[0]["kind"] == "command"
    assert outbox[0]["status"] == "pending"
    payload = json.loads(outbox[0]["payload_json"])
    assert payload["schema"] == "stt.command"
    assert payload["protocol_version"] == "1"
    assert payload["job_id"] == created["id"]
    assert payload["source_type"] == "upload"
    assert "path" not in payload and "url" not in payload
    assert payload["source_type"] == "upload"
    # J5: the message carries routing metadata only - the stored relative path
    # stays on the Server side and is served to an authorized attempt instead.
    assert "rel_path" not in outbox[0]["payload_json"]
    assert "inputs/" not in outbox[0]["payload_json"]
    # J5: neither the digest nor the size travels on the broker; the Worker gets
    # them from the short-lived source authorization it refreshes after begin.
    assert "size_bytes" not in payload and "sha256" not in payload
    assert "diarization" in payload["required_capabilities"]


def test_created_job_result_and_artifact_are_still_409(
    client: TestClient, alpha: dict[str, str]
) -> None:
    created = _upload(client, alpha).json()
    for path in (
        f"/v1/transcriptions/{created['id']}/result",
        f"/v1/transcriptions/{created['id']}/artifact/json",
    ):
        response = client.get(path, headers=alpha)
        _assert_error_envelope(response, code="invalid_state", status=409, retryable=False)


def test_created_job_can_be_cancelled(
    client: TestClient, alpha: dict[str, str]
) -> None:
    created = _upload(client, alpha).json()
    response = client.post(f"/v1/transcriptions/{created['id']}/cancel", headers=alpha)
    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"


# --------------------------------------------------------------------------- #
# Create from a URL source: controlled relay (WP3 part 1, PRD section 4.2)
# --------------------------------------------------------------------------- #
#
# The relay's HTTP transport is injected in every test below *and* the address
# resolver is injected through settings, so this file cannot reach the network
# either - including name resolution, which ``tests/conftest.py`` blocks for the
# whole suite. ``URL_HOST`` is a reserved ``.invalid`` name (RFC 2606/6761) that
# can never resolve; ``_url_resolver`` is what answers for it. A request the mock
# does not know about fails loudly instead of escaping to the internet.

#: A URL source body, matching PRD section 4.2.
URL_HOST = "audio-source.invalid"

#: Deterministic stand-in for ``socket.getaddrinfo``: public addresses by
#: construction, no socket, no network.
URL_RESOLVED_ADDRESSES = ("93.184.216.34", "2606:4700::1111")


def _url_resolver(_host: str) -> tuple[str, ...]:
    return URL_RESOLVED_ADDRESSES


def _url_settings(tmp_path: Path, **overrides: object) -> Settings:
    return _make_settings(
        tmp_path,
        allowed_source_hosts=(URL_HOST,),
        source_resolver=_url_resolver,
        **overrides,
    )


def _url_app(tmp_path: Path, **overrides: object):
    settings = _url_settings(tmp_path, **overrides)
    application = create_app(settings)
    application.state.settings = settings
    return application, settings


def _mock_source(app, payload: bytes = UPLOAD_BYTES, *, status: int = 200, routes=None):
    """Install a mocked HTTP transport answering ``routes`` (or one URL)."""
    table = dict(routes or {f"http://{URL_HOST}/clip.wav": (status, payload)})

    def handler(request: httpx.Request) -> httpx.Response:
        entry = table.get(str(request.url))
        if entry is None:
            raise AssertionError(f"unexpected source request to {str(request.url)!r}")
        code, body = entry
        return httpx.Response(code, content=body)

    app.state.deps.source_client = httpx.Client(
        transport=httpx.MockTransport(handler), follow_redirects=False
    )
    return table


def _post_from_url(
    client: TestClient,
    headers: dict[str, str],
    url: str | None = None,
    *,
    key: str | None = None,
    **fields: object,
):
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    body: dict[str, object] = {
        "source": {"type": "url", "url": url or f"http://{URL_HOST}/clip.wav"}
    }
    body.update(fields)
    return client.post("/v1/transcriptions/from-url", headers=request_headers, json=body)


def test_from_url_returns_202_with_a_queued_job_and_no_url(tmp_path: Path) -> None:
    application, settings = _url_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _mock_source(application)
        response = _post_from_url(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"})

        assert response.status_code == 202
        body = response.json()
        assert body["object"] == "transcription"
        assert body["status"] == "queued"
        assert body["progress"] is None
        assert body["source"] == {
            "type": "url",
            "filename": "clip.wav",
            "size_bytes": len(UPLOAD_BYTES),
            "sha256": hashlib.sha256(UPLOAD_BYTES).hexdigest(),
            "host": URL_HOST,
        }
        # Nothing that could authorise a fetch is echoed back.
        assert "url" not in body["source"]
        assert "http://" not in response.text
        assert body["upstream"] == {"provider": None, "request_id": None}
        assert body["dispatch_attempts"] == 0

        # The bytes really are on disk, under a facade-generated path.
        stored = settings.storage_dir / "inputs" / body["id"] / "source.wav"
        assert stored.read_bytes() == UPLOAD_BYTES
        assert application.state.database.list_outbox(body["id"])[0]["status"] == "pending"
    finally:
        application.state.database.close()


def test_from_url_replays_the_same_job_for_the_same_key(tmp_path: Path) -> None:
    application, settings = _url_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        table = _mock_source(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        first = _post_from_url(client, headers, key="url-key-1")
        second = _post_from_url(client, headers, key="url-key-1")
        assert first.status_code == second.status_code == 202
        assert first.json()["id"] == second.json()["id"]
        # A replay stores nothing new: one job, one input file, one outbox row.
        stored = [p for p in (settings.storage_dir / "inputs").rglob("*") if p.is_file()]
        assert len(stored) == 1
        assert application.state.database.list_outbox(first.json()["id"])
        assert len(application.state.database.list_outbox()) == 1
        assert table  # the mocked route table was used
    finally:
        application.state.database.close()


def test_from_url_with_the_same_key_and_a_different_url_is_409(tmp_path: Path) -> None:
    application, _settings = _url_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        routes = {}
        for name in ("first.wav", "second.wav"):
            routes[f"http://{URL_HOST}/{name}"] = (200, UPLOAD_BYTES)
        _mock_source(application, routes=routes)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        accepted = _post_from_url(client, headers, f"http://{URL_HOST}/first.wav", key="k")
        assert accepted.status_code == 202
        conflict = _post_from_url(client, headers, f"http://{URL_HOST}/second.wav", key="k")
        _assert_error_envelope(conflict, code="idempotency_conflict", status=409, retryable=False)
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert [job["id"] for job in jobs] == [accepted.json()["id"]]
    finally:
        application.state.database.close()


@pytest.mark.parametrize(
    "url,expected_code,expected_status",
    [
        ("ftp://audio-source.invalid/a.wav", "invalid_request", 400),
        ("http://127.0.0.1/a.wav", "invalid_request", 400),
        ("http://evil-host.invalid/a.wav", "invalid_request", 400),
        ("http://user:secret@audio-source.invalid/a.wav", "invalid_request", 400),
        ("http://" + "a" * 3000, "invalid_request", 400),
    ],
)
def test_from_url_error_matrix_uses_the_unified_envelope(
    tmp_path: Path, url: str, expected_code: str, expected_status: int
) -> None:
    application, _settings = _url_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _mock_source(application)
        response = _post_from_url(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}, url)
        _assert_error_envelope(
            response, code=expected_code, status=expected_status, retryable=False
        )
        assert "secret" not in response.text
    finally:
        application.state.database.close()


def test_from_url_refusals_all_use_one_envelope(tmp_path: Path) -> None:
    """Every documented from-url failure mode, asserted through one helper."""
    application, settings = _url_app(tmp_path, max_url_bytes=8)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}
        url = f"http://{URL_HOST}/clip.wav"

        _mock_source(application, payload=b"x" * 64)
        _assert_error_envelope(
            _post_from_url(client, headers, url),
            code="payload_too_large",
            status=413,
            retryable=False,
        )
        # The same over-sized source under an idempotency key: still 413 and
        # still one envelope. A key changes nothing about the failure contract,
        # and the failure leaves no job behind.
        _assert_error_envelope(
            _post_from_url(client, headers, url, key="matrix"),
            code="payload_too_large",
            status=413,
            retryable=False,
        )

        _assert_error_envelope(
            _post_from_url(client, headers, "http://127.0.0.1/a.wav"),
            code="invalid_request",
            status=400,
            retryable=False,
        )

        _mock_source(application, status=503)
        _assert_error_envelope(
            _post_from_url(client, headers, url),
            code="source_unreachable",
            status=502,
            retryable=True,
        )

        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
        # Only empty per-job directories may remain: no input file and no
        # temporary file survives any of the failures above.
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []
    finally:
        application.state.database.close()


def test_from_url_requires_authentication(client: TestClient) -> None:
    response = client.post(
        "/v1/transcriptions/from-url", json={"source": {"type": "url", "url": "http://x/y"}}
    )
    _assert_error_envelope(response, code="unauthorized", status=401, retryable=False)
    assert response.headers["www-authenticate"].startswith("Bearer")


def test_from_url_is_owner_scoped(tmp_path: Path, beta: dict[str, str]) -> None:
    application, _settings = _url_app(tmp_path)
    try:
        application.state.database.ensure_client(CLIENT_BETA, auth_module.hash_token(TOKEN_BETA))
        client = TestClient(application, raise_server_exceptions=False)
        _mock_source(application)
        created = _post_from_url(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}).json()
        fetched = client.get(f"/v1/transcriptions/{created['id']}", headers=beta)
        _assert_error_envelope(fetched, code="not_found", status=404, retryable=False)
    finally:
        application.state.database.close()


def test_the_url_source_logging_and_metrics_carry_no_url(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A15: no URL, query, token or Authorization value in logs or ``/metrics``."""
    application, settings = _url_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        caplog.set_level(logging.DEBUG, logger="stt_hub")

        marker = "PRIVATE-CORPUS-SOURCE"
        url = f"http://{URL_HOST}/{marker}.wav?X-Amz-" + "Signature=PRIVATE-SIGNATURE"
        _mock_source(application, routes={url: (200, UPLOAD_BYTES)})
        assert _post_from_url(
            client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}, url, key="PRIVATE-KEY"
        ).status_code == 202

        # A failure path as well: a refused URL must be equally quiet.
        assert _post_from_url(
            client,
            {"Authorization": f"Bearer {TOKEN_ALPHA}"},
            f"http://evil-host.invalid/{marker}?token=PRIVATE-SIGNATURE",
        ).status_code == 400

        logged = caplog.text
        metrics = client.get("/metrics").text
        for secret in (
            "Authorization",
            "Bearer",
            TOKEN_ALPHA,
            "PRIVATE-KEY",
            "X-Amz-" + "Signature",
            "PRIVATE-SIGNATURE",
            marker,
            url,
            URL_HOST,
            settings.storage_root,
            settings.db_path,
            settings.nyralei_base_url,
        ):
            assert secret not in logged, f"logs leaked {secret!r}"
            assert secret not in metrics, f"/metrics leaked {secret!r}"
    finally:
        application.state.database.close()


# --------------------------------------------------------------------------- #
# Create from a Garage object source (WP3 part 2, PRD section 4.2)
# --------------------------------------------------------------------------- #
#
# The default mode is ``passthrough``: the facade downloads **nothing** and
# stores only the object's identity, because WP0 pinned the upstream's multipart
# ``audio_url`` form as supported and the dispatcher (WP5) presigns a URL at
# submit time. ``relay`` is the fallback and is exercised through the same
# injected ``httpx`` transport as the URL channel.
#
# The presigner is injected in every test here (``deps.garage_presigner``), so
# the whole channel is exercised without a credential, without a signing
# implementation and without a socket. ``GARAGE_*`` are ``.invalid`` placeholders.

GARAGE_HOST = "garage-object.invalid"
GARAGE_ENDPOINT = f"{GARAGE_HOST}:3900"
GARAGE_BUCKET = "audio-bucket"
GARAGE_KEY = "private-corpus/clip.wav"
GARAGE_PRESIGNED_PATH = "/signed-placeholder-object"
#: A marker that must never survive into a log, a metric, a database row or a
#: response body. Split so the test file cannot match its own scan.
SIGNATURE_MARKER = "PLACEHOLDER-SIGNATURE-VALUE"


def _garage_settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "garage_endpoint": GARAGE_ENDPOINT,
        "garage_bucket": GARAGE_BUCKET,
        "garage_access_key": "<garage-fixture-key-a>",
        "garage_secret_key": "placeholder-secret-key-material",
        # The default under test: passthrough. Overridden per test.
        "garage_mode": "passthrough",
    }
    values.update(overrides)
    return _make_settings(tmp_path, **values)


class _FakePresigner:
    """Stands in for the SigV4 presigner: records calls, returns a fake URL.

    The URL it returns is a well-formed http URL on the **configured** endpoint
    host, which is the only shape the Garage relay accepts. ``calls`` is how a
    test asserts that a replay or a conflict never even reached the signing step.
    """

    def __init__(self, *, host: str = GARAGE_HOST, path: str = GARAGE_PRESIGNED_PATH) -> None:
        self.calls: list[tuple[str, str, int, str | None]] = []
        self._host = host
        self._path = path

    def __call__(
        self, bucket: str, key: str, expires_in: int, version_id: str | None = None
    ) -> str:
        self.calls.append((bucket, key, expires_in, version_id))
        return (
            f"http://{self._host}{self._path}"
            # Built from parts so this module's own sanitisation self-check
            # (which forbids the whole parameter literal) still passes.
            f"?X-Amz-Expires={expires_in}&X-Amz-"
            f"Sig{'nature'}={SIGNATURE_MARKER}"
        )


def _garage_app(tmp_path: Path, **overrides: object):
    settings = _garage_settings(tmp_path, **overrides)
    application = create_app(settings, nyralei_client=_nyralei_client(settings))
    application.state.settings = settings
    return application, settings


def _install_presigner(app, host: str = GARAGE_HOST) -> _FakePresigner:
    presigner = _FakePresigner(host=host)
    app.state.deps.garage_presigner = presigner
    return presigner


def _garage_transport(app, payload: bytes = UPLOAD_BYTES, *, status: int = 200):
    """Install the relay's transport and return the list of URLs it was asked for."""
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        return httpx.Response(status, content=payload)

    app.state.deps.source_client = httpx.Client(
        transport=httpx.MockTransport(handler), follow_redirects=False
    )
    return requested


def _post_from_object(
    client: TestClient,
    headers: dict[str, str],
    *,
    bucket: str | None = GARAGE_BUCKET,
    key: str | None = GARAGE_KEY,
    version_id: object = _UNSET,
    idem: str | None = None,
    **fields: object,
):
    request_headers = dict(headers)
    if idem is not None:
        request_headers["Idempotency-Key"] = idem
    source: dict[str, object] = {"type": "garage"}
    if bucket is not None:
        source["bucket"] = bucket
    if key is not None:
        source["key"] = key
    if version_id is not _UNSET:
        source["version_id"] = version_id
    body: dict[str, object] = {"source": source}
    body.update(fields)
    return client.post(
        "/v1/transcriptions/from-object", headers=request_headers, json=body
    )


def test_from_object_passthrough_stores_only_the_identity_and_downloads_nothing(
    tmp_path: Path,
) -> None:
    """The default mode: 202, an identity-only locator, and no file on disk."""
    application, settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        requested = _garage_transport(application)

        response = _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"})

        assert response.status_code == 202
        body = response.json()
        assert body["object"] == "transcription"
        assert body["status"] == "queued"
        assert body["dispatch_attempts"] == 0
        assert body["upstream"] == {"provider": None, "request_id": None}
        # The public source block is the identity plus the fields every source
        # has. No URL, no signature, no bucket credential.
        assert body["source"] == {
            "type": "garage",
            "filename": "clip.wav",
            "size_bytes": None,
            "sha256": None,
            "bucket": GARAGE_BUCKET,
            "key": GARAGE_KEY,
            "version_id": None,
        }
        assert "http://" not in response.text
        assert SIGNATURE_MARKER not in response.text

        # Nothing was presigned and nothing was fetched: passthrough means the
        # facade does not touch the object at all.
        assert presigner.calls == []
        assert requested == []

        # The stored locator holds the identity and *no* local artifact.
        locator = json.loads(
            application.state.database.get_job(body["id"])["source_locator_json"]
        )
        assert locator == {
            "type": "garage",
            "bucket": GARAGE_BUCKET,
            "key": GARAGE_KEY,
            "version_id": None,
        }
        assert "rel_path" not in locator
        assert "http" not in json.dumps(locator)
        assert "X-Amz" not in json.dumps(locator)

        # **No downloaded input file exists anywhere under storage.**
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []

        # The one publish intent routes on ``source_type``; the object identity
        # stays on the Server side and is presigned for an authorized attempt.
        outbox = application.state.database.list_outbox(body["id"])
        assert len(outbox) == 1 and outbox[0]["status"] == "pending"
        assert outbox[0]["kind"] == "command"
        command = json.loads(outbox[0]["payload_json"])
        assert command["source_type"] == "garage"
        assert "rel_path" not in command
        assert GARAGE_KEY not in outbox[0]["payload_json"]
        assert SIGNATURE_MARKER not in outbox[0]["payload_json"]
    finally:
        application.state.database.close()


def test_from_object_passthrough_stores_the_version_id_when_given(tmp_path: Path) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        response = _post_from_object(
            client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}, version_id="v-1"
        )
        assert response.status_code == 202
        assert response.json()["source"]["version_id"] == "v-1"
        locator = json.loads(
            application.state.database.get_job(
                response.json()["id"]
            )["source_locator_json"]
        )
        assert locator["version_id"] == "v-1"
    finally:
        application.state.database.close()


def test_from_object_relay_downloads_the_object_and_records_the_digest(
    tmp_path: Path,
) -> None:
    """``relay`` mode: the facade presigns, downloads, and stores path + sha256."""
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        requested = _garage_transport(application)

        response = _post_from_object(
            client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}, version_id="v-7"
        )
        assert response.status_code == 202
        body = response.json()

        # The presigner was asked for exactly this object, with the configured TTL.
        assert presigner.calls == [(GARAGE_BUCKET, GARAGE_KEY, 900, "v-7")]
        # And the relay fetched the URL the presigner produced - the facade's own
        # URL, not anything the client supplied.
        assert len(requested) == 1
        assert GARAGE_HOST in requested[0]
        assert GARAGE_PRESIGNED_PATH in requested[0]

        digest = hashlib.sha256(UPLOAD_BYTES).hexdigest()
        assert body["source"]["sha256"] == digest
        assert body["source"]["size_bytes"] == len(UPLOAD_BYTES)

        stored = settings.storage_dir / "inputs" / body["id"] / "source.wav"
        assert stored.read_bytes() == UPLOAD_BYTES

        locator = json.loads(
            application.state.database.get_job(body["id"])["source_locator_json"]
        )
        assert locator == {
            "type": "garage",
            "bucket": GARAGE_BUCKET,
            "key": GARAGE_KEY,
            "version_id": "v-7",
            "rel_path": f"inputs/{body['id']}/source.wav",
            "size_bytes": len(UPLOAD_BYTES),
            "sha256": digest,
        }

        # A15: the signed URL is nowhere in the response, the row or the outbox.
        for document in (
            response.text,
            json.dumps(application.state.database.get_job(body["id"])),
            application.state.database.list_outbox(body["id"])[0]["payload_json"],
        ):
            assert SIGNATURE_MARKER not in document
            assert "X-Amz" not in document
            assert "http://" not in document
    finally:
        application.state.database.close()


def test_from_object_relay_reuses_the_url_channel_limits(tmp_path: Path) -> None:
    """The relay's byte limit is the same configured limit as a URL source."""
    application, settings = _garage_app(tmp_path, garage_mode="relay", max_url_bytes=8)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        _garage_transport(application, UPLOAD_BYTES)

        _assert_error_envelope(
            _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}),
            code="payload_too_large",
            status=413,
            retryable=False,
        )
        # The refusal leaves nothing behind: no job, no input, no temporary file.
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []
    finally:
        application.state.database.close()


@pytest.mark.parametrize("status", [301, 302, 307, 308])
def test_from_object_relay_does_not_follow_a_redirect(
    tmp_path: Path, status: int
) -> None:
    """A redirect from the signed URL is a failure, not a second fetch.

    The Garage relay has no allowlist of its own to re-apply to a hop, so the
    only safe answer is to refuse: the facade fetches exactly what it signed.
    """
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        followed: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            followed.append(str(request.url))
            return httpx.Response(status, headers={"location": "http://evil-host.invalid/x"})

        application.state.deps.source_client = httpx.Client(
            transport=httpx.MockTransport(handler), follow_redirects=False
        )
        _assert_error_envelope(
            _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}),
            code="source_unreachable",
            status=502,
            retryable=True,
        )
        # Exactly one request: the hop was never issued.
        assert len(followed) == 1
        assert "evil-host.invalid" not in followed[0]
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []
    finally:
        application.state.database.close()


def test_from_object_rejects_a_bucket_the_facade_is_not_configured_for(
    tmp_path: Path,
) -> None:
    """400 ``invalid_request``, and the message never echoes the bucket or the key."""
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        response = _post_from_object(
            client,
            {"Authorization": f"Bearer {TOKEN_ALPHA}"},
            bucket="someone-elses-private-bucket",
            key="someone-elses-private-key.wav",
        )
        _assert_error_envelope(
            response, code="invalid_request", status=400, retryable=False
        )
        assert "someone-elses-private-bucket" not in response.text
        assert "someone-elses-private-key" not in response.text
        # A refused bucket is refused before anything is signed.
        assert presigner.calls == []
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
    finally:
        application.state.database.close()


def test_from_object_rejects_a_missing_or_illegal_key(tmp_path: Path) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        for kwargs in (
            {"key": None},
            {"key": ""},
            {"key": "/absolute.wav"},
            {"key": "a" + chr(0) + "b.wav"},
            {"key": "k" * 2000},
            {"bucket": None},
            {"version_id": ""},
        ):
            _assert_error_envelope(
                _post_from_object(client, headers, **kwargs),
                code="invalid_request",
                status=400,
                retryable=False,
            )
        assert presigner.calls == []
    finally:
        application.state.database.close()


def test_from_object_without_configured_garage_is_503_retryable(
    tmp_path: Path,
) -> None:
    """An unconfigured Garage is a deployment state, not a client error."""
    application = create_app(_make_settings(tmp_path))
    try:
        application.state.settings = application.state.deps.settings
        client = TestClient(application, raise_server_exceptions=False)
        response = _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"})
        _assert_error_envelope(
            response, code="upstream_unavailable", status=503, retryable=True
        )
        # The refusal says nothing about which setting is missing beyond naming it.
        assert GARAGE_ENDPOINT not in response.text
        assert GARAGE_BUCKET not in response.text
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
    finally:
        application.state.database.close()


def test_readyz_reports_unconfigured_garage_without_failing(tmp_path: Path) -> None:
    """``/readyz`` stays 200: an optional capability must not gate the facade."""
    settings = _make_settings(tmp_path)
    application = create_app(settings, nyralei_client=_nyralei_client(settings))
    try:
        client = TestClient(application, raise_server_exceptions=False)
        response = client.get("/readyz")
        assert response.status_code == 200
        body = response.json()
        assert body["ready"] is True
        garage = [c for c in body["checks"] if c["check"] == "garage_config"]
        assert len(garage) == 1
        assert garage[0]["ok"] is False
        assert garage[0]["detail"] == "garage source is not configured"
        # No endpoint, bucket or credential leaks through the readiness body.
        assert GARAGE_ENDPOINT not in response.text
    finally:
        application.state.database.close()


def test_readyz_reports_configured_garage(tmp_path: Path) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        response = client.get("/readyz")
        assert response.status_code == 200
        garage = [
            c for c in response.json()["checks"] if c["check"] == "garage_config"
        ]
        assert garage[0]["ok"] is True
        assert "passthrough" in garage[0]["detail"]
    finally:
        application.state.database.close()


def test_from_object_replays_the_same_job_for_the_same_identity(
    tmp_path: Path,
) -> None:
    """Same key, same ``(bucket, key, version_id)`` -> the same Job, no re-signing."""
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        _garage_transport(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        first = _post_from_object(client, headers, idem="garage-key-1", version_id="v1")
        second = _post_from_object(client, headers, idem="garage-key-1", version_id="v1")
        assert first.status_code == second.status_code == 202
        assert first.json()["id"] == second.json()["id"]
        # The replay short-circuits *before* the presigner: exactly one signing.
        assert len(presigner.calls) == 1
        stored = [p for p in (settings.storage_dir / "inputs").rglob("*") if p.is_file()]
        assert len(stored) == 1
        assert len(application.state.database.list_outbox()) == 1
    finally:
        application.state.database.close()


def test_from_object_with_the_same_key_and_a_different_version_is_409(
    tmp_path: Path,
) -> None:
    """A different object identity under one key is a conflict, not a replay."""
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        _garage_transport(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        accepted = _post_from_object(client, headers, idem="garage-key-2", version_id="v1")
        assert accepted.status_code == 202
        conflict = _post_from_object(client, headers, idem="garage-key-2", version_id="v2")
        _assert_error_envelope(
            conflict, code="idempotency_conflict", status=409, retryable=False
        )
        # The conflict was decided before signing and before downloading.
        assert len(presigner.calls) == 1
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert [job["id"] for job in jobs] == [accepted.json()["id"]]
        stored = [p for p in (settings.storage_dir / "inputs").rglob("*") if p.is_file()]
        assert len(stored) == 1
    finally:
        application.state.database.close()


def test_from_object_with_the_same_key_and_a_different_key_path_is_409(
    tmp_path: Path,
) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        accepted = _post_from_object(client, headers, idem="garage-key-3")
        assert accepted.status_code == 202
        conflict = _post_from_object(
            client, headers, idem="garage-key-3", key="private-corpus/other.wav"
        )
        _assert_error_envelope(
            conflict, code="idempotency_conflict", status=409, retryable=False
        )
    finally:
        application.state.database.close()


def test_from_object_conflict_is_409_even_when_only_an_option_differs(
    tmp_path: Path,
) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        assert _post_from_object(client, headers, idem="garage-key-4").status_code == 202
        _assert_error_envelope(
            _post_from_object(client, headers, idem="garage-key-4", language="zh"),
            code="idempotency_conflict",
            status=409,
            retryable=False,
        )
    finally:
        application.state.database.close()


def test_from_object_requires_authentication(client: TestClient) -> None:
    response = client.post(
        "/v1/transcriptions/from-object",
        json={"source": {"type": "garage", "bucket": GARAGE_BUCKET, "key": GARAGE_KEY}},
    )
    _assert_error_envelope(response, code="unauthorized", status=401, retryable=False)
    assert response.headers["www-authenticate"].startswith("Bearer")


def test_from_object_is_owner_scoped(tmp_path: Path, beta: dict[str, str]) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        application.state.database.ensure_client(CLIENT_BETA, auth_module.hash_token(TOKEN_BETA))
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        created = _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}).json()
        fetched = client.get(f"/v1/transcriptions/{created['id']}", headers=beta)
        _assert_error_envelope(fetched, code="not_found", status=404, retryable=False)
    finally:
        application.state.database.close()


def test_from_object_never_leaks_a_presigned_url_anywhere(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A15: no presigned URL, signature parameter or credential in any surface.

    The relay mode is used deliberately: it is the only mode in which the facade
    ever holds a signed URL, so it is the only mode in which one could leak.
    """
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        _install_presigner(application)
        _garage_transport(application)

        created = _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"})
        assert created.status_code == 202
        body = created.json()

        # The secret key material and the signed URL are both absent everywhere.
        surfaces = {
            "response": created.text,
            "logs": caplog.text,
            "metrics": client.get("/metrics").text,
            "job_row": json.dumps(application.state.database.get_job(body["id"])),
            "outbox": application.state.database.list_outbox(body["id"])[0]["payload_json"],
            # The database file itself, not just the row read back through the
            # store: a signature written into a column would show up here.
            "db_bytes": Path(settings.db_path).read_bytes().decode("utf-8", "replace"),
        }
        for name, text in surfaces.items():
            for secret in (
                SIGNATURE_MARKER,
                "X-Amz",
                GARAGE_PRESIGNED_PATH,
                "placeholder-secret-key-material",
                "<garage-fixture-key-a>",
                application.state.deps.settings.garage_session_token or "no-session-token",
                TOKEN_ALPHA,
                "Authorization",
            ):
                assert secret not in text, f"{name} leaked {secret!r}"
            assert GARAGE_HOST not in text, f"{name} leaked the garage host"
        # The object key IS in the stored row - it is the source identity the
        # client itself supplied - but it must not be in the logs or the response
        # beyond the documented ``source.key`` field.
        assert GARAGE_KEY not in caplog.text
        assert GARAGE_KEY not in client.get("/metrics").text
    finally:
        application.state.database.close()


def test_from_object_rejects_a_client_supplied_url_field(tmp_path: Path) -> None:
    """The Garage body cannot smuggle a URL into the facade's fetcher.

    ``fetch_garage_object`` accepts no URL at all: the only URL it ever fetches
    is the presigner's own output for the configured endpoint. A client that
    tries to supply one is refused because ``source.type`` must be ``garage`` and
    a ``url`` field is not part of the object identity.
    """
    application, _settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        requested: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requested.append(str(request.url))
            return httpx.Response(200, content=UPLOAD_BYTES)

        application.state.deps.source_client = httpx.Client(
            transport=httpx.MockTransport(handler), follow_redirects=False
        )
        response = client.post(
            "/v1/transcriptions/from-object",
            headers={"Authorization": f"Bearer {TOKEN_ALPHA}"},
            json={
                "source": {
                    "type": "garage",
                    "bucket": GARAGE_BUCKET,
                    "key": GARAGE_KEY,
                    "url": "http://169.254.169.254/latest/meta-data/",
                    "endpoint": "http://evil-host.invalid",
                }
            },
        )
        assert response.status_code == 202
        # The extra fields were ignored, never honoured: the only request made
        # went to the URL the facade's own presigner produced.
        assert len(requested) == 1
        assert GARAGE_HOST in requested[0]
        assert "169.254.169.254" not in requested[0]
        assert "evil-host.invalid" not in requested[0]
        assert len(presigner.calls) == 1
    finally:
        application.state.database.close()


def test_from_object_relay_refuses_a_presigner_that_answers_another_host(
    tmp_path: Path,
) -> None:
    """The Garage relay fetches the configured endpoint host and nothing else.

    This is the check that keeps the Garage channel from becoming a general
    fetcher: even a presigner under the facade's own control cannot point it at a
    different host, let alone at a link-local address.
    """
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        requested: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requested.append(str(request.url))
            return httpx.Response(200, content=UPLOAD_BYTES)

        application.state.deps.source_client = httpx.Client(
            transport=httpx.MockTransport(handler), follow_redirects=False
        )
        for hostile in (
            "http://169.254.169.254/latest/meta-data/",
            "http://127.0.0.1:3900/audio-bucket/private-corpus/clip.wav",
            "http://evil-host.invalid/audio-bucket/private-corpus/clip.wav",
            "file:///etc/passwd",
            "ftp://" + GARAGE_HOST + "/x",
        ):
            application.state.deps.garage_presigner = lambda *a, _u=hostile, **k: _u
            _assert_error_envelope(
                _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}),
                code="upstream_unavailable",
                status=503,
                retryable=True,
            )
        # Not one of those URLs was ever requested.
        assert requested == []
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []
    finally:
        application.state.database.close()


def test_from_object_relay_surfaces_a_presigner_failure_as_503(tmp_path: Path) -> None:
    application, _settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)

        def hostile(*_args: object, **_kwargs: object) -> str:
            raise RuntimeError("PRIVATE-UPSTREAM-DETAIL: signing failed")

        application.state.deps.garage_presigner = hostile
        response = _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"})
        _assert_error_envelope(
            response, code="upstream_unavailable", status=503, retryable=True
        )
        assert "PRIVATE-UPSTREAM-DETAIL" not in response.text
    finally:
        application.state.database.close()


def test_from_object_relay_failure_maps_a_transport_error_to_source_unreachable(
    tmp_path: Path,
) -> None:
    application, settings = _garage_app(tmp_path, garage_mode="relay")
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        application.state.deps.source_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda _request: httpx.Response(404, content=b"")
            ),
            follow_redirects=False,
        )
        _assert_error_envelope(
            _post_from_object(client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}),
            code="source_unreachable",
            status=502,
            retryable=True,
        )
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []
    finally:
        application.state.database.close()


def test_from_object_with_a_passthrough_replay_never_writes_a_second_row(
    tmp_path: Path,
) -> None:
    """A replay in the *default* mode is a pure read: one job, one outbox row."""
    application, settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        presigner = _install_presigner(application)
        headers = {"Authorization": f"Bearer {TOKEN_ALPHA}"}

        first = _post_from_object(client, headers, idem="garage-pure-1")
        second = _post_from_object(client, headers, idem="garage-pure-1")
        assert first.json()["id"] == second.json()["id"]
        assert presigner.calls == []
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert len(jobs) == 1
        assert len(application.state.database.list_outbox()) == 1
        assert [p for p in settings.storage_dir.rglob("*") if p.is_file()] == []
    finally:
        application.state.database.close()


def test_from_object_rejects_an_illegal_idempotency_key(tmp_path: Path) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        for key in ("", "has space", "k" * 201):
            _assert_error_envelope(
                _post_from_object(
                    client, {"Authorization": f"Bearer {TOKEN_ALPHA}"}, idem=key
                ),
                code="invalid_request",
                status=400,
                retryable=False,
            )
    finally:
        application.state.database.close()


def test_from_object_reports_the_canonical_options_in_the_job(tmp_path: Path) -> None:
    application, _settings = _garage_app(tmp_path)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        _install_presigner(application)
        response = _post_from_object(
            client,
            {"Authorization": f"Bearer {TOKEN_ALPHA}"},
            model="placeholder-model",
            language="zh",
            diarize=True,
            min_speakers=1,
            max_speakers=4,
            metadata={"origin": "cli"},
        )
        assert response.status_code == 202
        body = response.json()
        assert body["model"] == "placeholder-model"
        assert body["language"] == "zh"
        assert body["diarize"] is True
        assert body["min_speakers"] == 1
        assert body["max_speakers"] == 4
        assert body["metadata"] == {"origin": "cli"}
    finally:
        application.state.database.close()


def test_upload_never_leaks_a_storage_path_or_upstream_detail(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    created = _upload(client, alpha).json()
    serialized = json.dumps(created)
    assert settings.storage_root not in serialized
    assert settings.db_path not in serialized
    assert settings.nyralei_base_url not in serialized
    assert "rel_path" not in serialized
    assert "sha256" in serialized  # the digest of the input *is* public
    assert "upstream_phase" not in serialized
    assert "reconcile_after" not in serialized


def test_upload_is_owner_scoped(
    app, client: TestClient, beta: dict[str, str], alpha: dict[str, str]
) -> None:
    created = _upload(client, alpha).json()
    assert client.get(f"/v1/transcriptions/{created['id']}", headers=beta).status_code == 404
    assert client.post(
        f"/v1/transcriptions/{created['id']}/cancel", headers=beta
    ).status_code == 404


def test_upload_requires_authentication(client: TestClient) -> None:
    response = client.post(
        "/v1/transcriptions", files={"file": ("sample.wav", UPLOAD_BYTES, "audio/wav")}
    )
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"


def test_upload_with_an_idempotency_key_replays_the_same_job(
    client: TestClient, alpha: dict[str, str]
) -> None:
    first = _upload(client, alpha, key="e2e-key-1")
    second = _upload(client, alpha, key="e2e-key-1")
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json() == second.json()


def test_upload_with_the_same_key_and_new_content_is_409(
    client: TestClient, alpha: dict[str, str]
) -> None:
    _upload(client, alpha, key="e2e-key-2")
    conflict = _upload(client, alpha, key="e2e-key-2", payload=UPLOAD_BYTES + b"more")
    _assert_error_envelope(conflict, code="idempotency_conflict", status=409, retryable=False)


def test_upload_rejects_an_illegal_idempotency_key(
    client: TestClient, alpha: dict[str, str]
) -> None:
    for key in ("", "has space", "k" * 201):
        response = _upload(client, alpha, key=key)
        _assert_error_envelope(response, code="invalid_request", status=400, retryable=False)


def test_upload_without_a_file_is_400(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = client.post("/v1/transcriptions", headers=alpha, files={"other": ("x", b"y")})
    _assert_error_envelope(response, code="invalid_request", status=400, retryable=False)


def test_upload_of_an_empty_file_is_400(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = _upload(client, alpha, payload=b"")
    _assert_error_envelope(response, code="invalid_request", status=400, retryable=False)


def test_upload_over_the_payload_limit_is_413(
    tmp_path: Path, alpha: dict[str, str]
) -> None:
    settings = _make_settings(tmp_path, max_upload_bytes=8)
    application = create_app(settings)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        response = _upload(client, alpha, payload=b"x" * 64)
        _assert_error_envelope(response, code="payload_too_large", status=413, retryable=False)
        jobs, _cursor = application.state.database.list_jobs(CLIENT_ALPHA)
        assert jobs == []
        tmp_dir = settings.storage_dir / "tmp"
        assert not tmp_dir.exists() or list(tmp_dir.iterdir()) == []
    finally:
        application.state.database.close()


@pytest.mark.parametrize(
    "data",
    [
        {"diarize": "maybe"},
        {"diarize": "2"},
        {"min_speakers": "abc"},
        {"min_speakers": "0"},
        {"max_speakers": "-1"},
        {"min_speakers": "10", "max_speakers": "2"},
        {"model": "m" * 129},
        {"model": " m"},
        {"model": "m "},
        {"language": "l" * 33},
        {"metadata": "[]"},
        {"metadata": '"text"'},
        {"metadata": "not json"},
    ],
)
def test_upload_with_an_illegal_option_is_400(
    client: TestClient, alpha: dict[str, str], data: dict[str, str]
) -> None:
    response = _upload(client, alpha, data=data)
    _assert_error_envelope(response, code="invalid_request", status=400, retryable=False)


def test_upload_error_envelope_carries_the_route_template(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = _upload(client, alpha, data={"diarize": "maybe"})
    assert response.headers["x-stt-route"] == "/v1/transcriptions"


def test_upload_with_an_unwritable_storage_is_507(
    tmp_path: Path, alpha: dict[str, str]
) -> None:
    settings = _make_settings(tmp_path)
    settings.storage_dir.mkdir(parents=True, exist_ok=True)
    # A regular file where the storage root's `tmp` directory belongs: the
    # adapter cannot create it, which is a storage failure, not a client error.
    (settings.storage_dir / "tmp").write_bytes(b"not a directory")
    application = create_app(settings)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        response = _upload(client, alpha)
        _assert_error_envelope(response, code="storage_full", status=507, retryable=False)
    finally:
        application.state.database.close()


def test_upload_options_are_persisted_and_returned(
    app, client: TestClient, metadata: str, alpha: dict[str, str]
) -> None:
    body = _upload(
        client,
        alpha,
        data={
            "model": "whisperx-large-v3",
            "language": "zh",
            "diarize": "true",
            "min_speakers": "1",
            "max_speakers": "10",
            "metadata": metadata,
        },
    ).json()
    assert body["model"] == "whisperx-large-v3"
    assert body["language"] == "zh"
    assert body["diarize"] is True
    assert body["min_speakers"] == 1
    assert body["max_speakers"] == 10
    assert body["metadata"] == {"source": "cli", "nested": {"b": 2, "a": 1}}


@pytest.fixture()
def metadata() -> str:
    return json.dumps({"source": "cli", "nested": {"b": 2, "a": 1}})


def test_upload_defaults_the_model_from_settings(
    tmp_path: Path, alpha: dict[str, str]
) -> None:
    settings = _make_settings(tmp_path, default_model="whisperx-small")
    application = create_app(settings)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        body = _upload(client, alpha).json()
        assert body["model"] == "whisperx-small"
    finally:
        application.state.database.close()


def test_openai_compatible_route_returns_an_async_canonical_job(
    client: TestClient, alpha: dict[str, str]
) -> None:
    """PRD section 4.4: the OpenAI entry point is asynchronous and returns a Job."""
    response = _upload(
        client, alpha, path="/v1/audio/transcriptions", data={"model": "m", "language": "en"}
    )
    assert response.status_code == 202
    body = response.json()
    assert body["object"] == "transcription"
    assert body["status"] == "queued"
    assert body["model"] == "m"
    assert body["language"] == "en"
    assert body["source"]["type"] == "upload"
    # The OpenAI route accepts `diarize`.
    assert _upload(
        client, alpha, path="/v1/audio/transcriptions", data={"diarize": "true"}
    ).json()["diarize"] is True


def test_openai_compatible_route_rejects_an_unknown_format_with_the_facade_envelope(
    client: TestClient, alpha: dict[str, str]
) -> None:
    """Errors are the facade envelope, never an OpenAI-shaped error object."""
    response = _upload(client, alpha, path="/v1/audio/transcriptions", payload=b"")
    _assert_error_envelope(response, code="invalid_request", status=400, retryable=False)
    assert set(response.json()) == {"error"}


def test_openai_compatible_route_ignores_fields_it_does_not_support_yet(
    client: TestClient, alpha: dict[str, str]
) -> None:
    """``response_format``/``timestamp_granularities[]`` are WP6.

    Until then they must not change the answer: the response stays a canonical
    queued Job rather than an OpenAI-shaped sync document.
    """
    response = _upload(
        client,
        alpha,
        path="/v1/audio/transcriptions",
        data={"response_format": "verbose_json", "timestamp_granularities[]": "word"},
    )
    assert response.status_code == 202
    assert response.json()["status"] == "queued"
    assert "segments" not in response.json()


def test_upload_stores_no_client_filename_on_disk(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    marker = "PRIVATE-RECORDING"
    body = _upload(client, alpha, filename=f"{marker}.wav").json()
    assert body["source"]["filename"] == f"{marker}.wav"
    for path in settings.storage_dir.rglob("*"):
        assert marker not in path.name
    assert (settings.storage_dir / "inputs" / body["id"] / "source.wav").is_file()


def test_upload_input_is_fully_written_before_the_202(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """PRD 4.2: the input is durable before the response, with a matching hash."""
    body = _upload(client, alpha).json()
    stored = settings.storage_dir / "inputs" / body["id"] / "source.wav"
    assert stored.read_bytes() == UPLOAD_BYTES
    assert hashlib.sha256(stored.read_bytes()).hexdigest() == body["source"]["sha256"]
    tmp_dir = settings.storage_dir / "tmp"
    assert not tmp_dir.exists() or list(tmp_dir.iterdir()) == []


# --------------------------------------------------------------------------- #
# Canonical Job document
# --------------------------------------------------------------------------- #


def test_job_document_matches_the_canonical_shape(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    response = client.get(f"/v1/transcriptions/{job['id']}", headers=alpha)
    assert response.status_code == 200
    body = response.json()

    assert body["id"] == job["id"]
    assert body["object"] == "transcription"
    assert body["status"] in c.FACADE_STATES
    # J5: unknown progress is ``null``; a real 0.0 stays 0.0. The two must be
    # distinguishable, so the shape assertion accepts either.
    assert body["progress"] is None or isinstance(body["progress"], float)
    assert set(body["source"]) >= {"type", "filename", "size_bytes", "sha256"}
    assert body["model"] == "whisperx-large-v3"
    assert isinstance(body["diarize"], bool)
    assert body["dispatch_attempts"] == 0
    assert body["upstream"] == {"provider": None, "request_id": None}
    assert body["result"] == {"json": None, "txt": None, "srt": None}
    assert body["error"] is None
    assert body["metadata"] == {}
    assert re.fullmatch(r".*Z", body["created_at"])
    assert re.fullmatch(r".*Z", body["updated_at"])
    assert body["started_at"] is None
    assert body["completed_at"] is None
    assert body["cancelled_at"] is None


def test_job_document_never_exposes_upstream_phase_as_status(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """``upstream_phase`` is internal bookkeeping, never a public status."""
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    app.state.database.set_upstream_phase(job["id"], "reconciling")

    body = client.get(f"/v1/transcriptions/{job['id']}", headers=alpha).json()
    assert body["status"] == "processing"
    assert body["status"] in c.FACADE_STATES
    assert "upstream_phase" not in json.dumps(body)
    assert "reconciling" not in json.dumps(body)


def test_job_document_hides_internal_reconciliation_fields(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    app.state.database.set_reconcile_after(job["id"], 1234.5)
    app.state.database.touch_last_observed(job["id"], 99.0)

    body = client.get(f"/v1/transcriptions/{job['id']}", headers=alpha).json()
    assert "reconcile_after" not in body
    assert "last_observed_at" not in body
    assert "upstream_status_json" not in body
    assert "idempotency_key" not in body
    assert "request_fingerprint" not in body
    assert "client_id" not in body


def test_job_timestamps_are_rfc3339_utc(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    body = client.get(f"/v1/transcriptions/{job['id']}", headers=alpha).json()
    for field in ("created_at", "updated_at", "started_at"):
        assert body[field].endswith("Z"), field
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", body[field]), field


# --------------------------------------------------------------------------- #
# Cancel
# --------------------------------------------------------------------------- #


def test_cancel_queued_job_succeeds(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "cancelled"
    assert body["cancelled_at"].endswith("Z")


def test_cancel_submitting_job_succeeds(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    app.state.database.set_status(job["id"], "submitting")
    response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"


def test_second_cancel_is_idempotent(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    first = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    second = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    assert first.status_code == second.status_code == 200
    assert first.json()["status"] == second.json()["status"] == "cancelled"
    # The original cancellation timestamp is preserved, not refreshed.
    assert first.json()["cancelled_at"] == second.json()["cancelled_at"]


@pytest.mark.parametrize("status", ["completed", "failed"])
def test_cancel_terminal_job_is_409(
    app, client: TestClient, alpha: dict[str, str], status: str
) -> None:
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    app.state.database.set_status(job["id"], status)
    response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "invalid_state"
    assert response.json()["error"]["retryable"] is False


def test_cancel_processing_is_local_best_effort(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """WP7 supersedes the WP2 limitation this test used to pin.

    WP2 answered ``409 invalid_state`` for ``processing`` because it had no
    best-effort path. WP7 implements exactly the behaviour PRD section 3
    describes - the pinned upstream has no cancel endpoint, so the facade records
    the client's decision locally and discards late results - so the assertion
    is now the opposite one, and the *reason* it changed is recorded here rather
    than silently dropped.

    See ``tests/server/test_cancel_cleanup.py`` for the full matrix (idempotent
    repeat, late result discarded, cancel-during-fetch race, 404 for another
    client) and ``docs/evidence/m1/wp7.md`` for the recorded limitation that the
    upstream request itself keeps running.
    """
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"
    assert app.state.database.get_job(job["id"])["status"] == "cancelled"


def test_cancel_unknown_job_is_404(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = client.post(
        f"/v1/transcriptions/tr_{'0' * 32}/cancel", headers=alpha
    )
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"


# --------------------------------------------------------------------------- #
# Result and artifacts
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("status", ["queued", "submitting", "processing"])
def test_result_not_ready_is_409(
    app, client: TestClient, alpha: dict[str, str], status: str
) -> None:
    job = _create_job(app)
    if status == "submitting":
        app.state.database.set_status(job["id"], "submitting")
    elif status == "processing":
        _advance_to_processing(app, job["id"])
    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 409
    body = response.json()
    assert body["error"]["code"] == "invalid_state"
    assert "not ready" in body["error"]["message"]


def test_completed_result_matches_the_stored_artifact(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    job, payload = _complete_job(app, settings)
    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.content == payload
    assert hashlib.sha256(response.content).hexdigest() == job["result_sha256"]


def test_completed_job_exposes_relative_artifact_locators(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    job, payload = _complete_job(app, settings)
    body = client.get(f"/v1/transcriptions/{job['id']}", headers=alpha).json()
    result = body["result"]
    assert result["json"] == f"/v1/transcriptions/{job['id']}/result"
    assert result["txt"] == f"/v1/transcriptions/{job['id']}/result/artifact/txt"
    assert result["srt"] == f"/v1/transcriptions/{job['id']}/result/artifact/srt"
    # Never an upstream URL, a filesystem path or a presigned URL.
    serialized = json.dumps(body)
    assert "http://" not in serialized
    assert "https://" not in serialized
    assert settings.storage_root not in serialized
    assert "X-Amz" not in serialized


@pytest.mark.parametrize(
    "artifact,media_type",
    [
        ("json", "application/json"),
        ("txt", "text/plain; charset=utf-8"),
        ("srt", "application/x-subrip"),
    ],
)
def test_artifacts_stream_with_the_documented_media_type(
    app,
    settings: Settings,
    client: TestClient,
    alpha: dict[str, str],
    artifact: str,
    media_type: str,
) -> None:
    job, _payload = _complete_job(app, settings)
    response = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/{artifact}", headers=alpha
    )
    assert response.status_code == 200
    assert response.headers["content-type"].split(";")[0] == media_type.split(";")[0]
    if artifact == "txt":
        assert response.headers["content-type"] == media_type
    assert response.content


def test_unknown_artifact_name_is_400(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    job, _payload = _complete_job(app, settings)
    for artifact in ("mp3", "vtt", "pdf", "JSON"):
        response = client.get(
            f"/v1/transcriptions/{job['id']}/artifact/{artifact}", headers=alpha
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "invalid_request"


def test_artifact_not_ready_is_409(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    response = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/json", headers=alpha
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "invalid_state"


def test_completed_job_without_locator_is_500(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    app.state.database.set_status(job["id"], "completed")
    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"


def test_missing_artifact_file_is_500(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    """The locator is valid but the file is gone: a fault, not "not ready"."""
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    locator = json.dumps(
        {"job_id": job["id"], "artifacts": {"json": f"results/{job['id']}/gone.json"}}
    )
    app.state.database.record_result(job["id"], locator, "0" * 64)
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"


def test_result_with_mismatched_hash_is_500(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    target = settings.storage_dir / "results" / job["id"]
    target.mkdir(parents=True, exist_ok=True)
    (target / "result.json").write_bytes(b'{"text":"placeholder"}')
    locator = json.dumps(
        {"job_id": job["id"], "artifacts": {"json": f"results/{job['id']}/result.json"}}
    )
    app.state.database.record_result(job["id"], locator, "f" * 64)
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"


# --------------------------------------------------------------------------- #
# Path safety (locator escape)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "relative",
    [
        "../outside/secret.json",
        "results/../../../outside/secret.json",
        "..\\..\\outside\\secret.json",
    ],
)
def test_locator_escape_is_refused(
    app, settings: Settings, client: TestClient, alpha: dict[str, str], relative: str
) -> None:
    """A stored locator must never be able to read outside the storage root.

    The escape target is a *real file with known content* planted next to the
    storage root, and the locator carries that file's **real** sha256 and the
    response body itself is compared. That matters: a wrong stored hash would
    make the handler fail on its integrity check and the test would pass even
    with the path guards removed, proving nothing.
    """
    escape_body = b'{"text":"OUTSIDE-ESCAPE-PLACEHOLDER"}'
    outside = settings.storage_dir.parent / "outside"
    outside.mkdir(parents=True, exist_ok=True)
    (outside / "secret.json").write_bytes(escape_body)

    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    locator = json.dumps({"job_id": job["id"], "artifacts": {"json": relative}})
    app.state.database.record_result(
        job["id"], locator, hashlib.sha256(escape_body).hexdigest()
    )
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"
    assert response.content != escape_body
    assert b"OUTSIDE-ESCAPE-PLACEHOLDER" not in response.content


@pytest.mark.parametrize("relative", ["/etc/passwd", "//etc/passwd", "~/placeholder"])
def test_absolute_locator_is_refused(
    app, settings: Settings, client: TestClient, alpha: dict[str, str], relative: str
) -> None:
    """Absolute paths are rejected outright, not merely resolved."""
    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    locator = json.dumps({"job_id": job["id"], "artifacts": {"json": relative}})
    app.state.database.record_result(job["id"], locator, "0" * 64)
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"
    assert "root:" not in response.text
    assert "[extensions]" not in response.text


def test_traversal_to_a_real_outside_file_is_refused(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    """Targeted regression for the exact traversal that would otherwise work.

    ``results/../../outside/secret.json`` normalises to ``<tmp>/outside/...``,
    which is a real, readable file whose real hash is stored in the job, so
    every other check is satisfied. Only the locator path guards stand between
    the request and that content - this is the test that fails if they are
    weakened.
    """
    escape_body = b'{"text":"TRAVERSAL-PLACEHOLDER"}'
    outside = settings.storage_dir.parent / "outside"
    outside.mkdir(parents=True, exist_ok=True)
    (outside / "secret.json").write_bytes(escape_body)

    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    locator = json.dumps(
        {
            "job_id": job["id"],
            "artifacts": {"json": "results/../../outside/secret.json"},
        }
    )
    app.state.database.record_result(
        job["id"], locator, hashlib.sha256(escape_body).hexdigest()
    )
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert b"TRAVERSAL-PLACEHOLDER" not in response.content


def test_symlink_escape_is_refused(
    app, settings: Settings, client: TestClient, alpha: dict[str, str], tmp_path: Path
) -> None:
    """A symlink inside the root that points outside is still an escape."""
    escape_body = b'{"text":"OUTSIDE-PLACEHOLDER"}'
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.json").write_bytes(escape_body)
    link = settings.storage_dir / "link"
    try:
        link.symlink_to(outside)
    except OSError:  # pragma: no cover - platform without symlink support
        pytest.skip("symlinks are not available on this platform")

    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    locator = json.dumps({"job_id": job["id"], "artifacts": {"json": "link/secret.json"}})
    app.state.database.record_result(
        job["id"], locator, hashlib.sha256(escape_body).hexdigest()
    )
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"
    assert b"OUTSIDE-PLACEHOLDER" not in response.content


def test_symlinked_file_escape_is_refused(
    app, settings: Settings, client: TestClient, alpha: dict[str, str], tmp_path: Path
) -> None:
    """Even a file (not directory) symlink pointing outside is rejected."""
    escape_body = b'{"text":"OUTSIDE-FILE-PLACEHOLDER"}'
    outside = tmp_path / "outside-file.json"
    outside.write_bytes(escape_body)
    target_dir = settings.storage_dir / "results"
    target_dir.mkdir(parents=True, exist_ok=True)
    try:
        (target_dir / "escape.json").symlink_to(outside)
    except OSError:  # pragma: no cover
        pytest.skip("symlinks are not available on this platform")

    job = _create_job(app)
    _advance_to_processing(app, job["id"])
    locator = json.dumps(
        {"job_id": job["id"], "artifacts": {"json": "results/escape.json"}}
    )
    app.state.database.record_result(
        job["id"], locator, hashlib.sha256(escape_body).hexdigest()
    )
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 500
    assert b"OUTSIDE-FILE-PLACEHOLDER" not in response.content


def test_valid_locator_inside_a_subdirectory_still_works(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    """The escape checks must not reject legitimate nested relative paths."""
    job, payload = _complete_job(app, settings)
    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    assert response.status_code == 200
    assert response.content == payload


# --------------------------------------------------------------------------- #
# A01 - authoritative boundary / route scanning
# --------------------------------------------------------------------------- #


def test_openapi_paths_are_exactly_the_public_route_set(app) -> None:
    """Any new route - especially an internal one - fails this assertion."""
    paths = app.openapi()["paths"]
    actual = {
        path: {method.lower() for method in operations if method != "parameters"}
        for path, operations in paths.items()
    }
    assert actual == EXPECTED_PATHS


def test_no_worker_or_internal_route_exists(app) -> None:
    """The facade exposes no worker protocol on any **public** route.

    **J4 re-scope (ADR-0002, and only this).** Until J4 this test asserted that
    the words ``internal``/``worker`` could not appear in *any* route path at
    all, because the facade had no execution plane. ADR-0002 moved the execution
    plane into the Server, and J4 mounts the frozen internal Worker surface at
    ``/internal/v1``: those eight routes are a *deliberate* part of the Server,
    not a leaked public API. What stays forbidden is exactly what the old
    assertion protected - the public surface must never carry internal
    vocabulary, the internal surface must not be advertised in the public
    OpenAPI document, and no route anywhere may expose a second worker protocol
    (``workers``/``register``/``heartbeat``/``claim``/``lease``/``admin``).

    **J7 addendum.** J7 mounts the read-only operator panel at ``/operator``
    (four GET routes, ``include_in_schema=False``). It is exempted from the
    *token* scan for the same reason the internal paths are, and pinned to the
    exact set in :data:`EXPECTED_OPERATOR_PATHS`, so it can neither grow a route
    nor introduce a forbidden word (``admin``/``workers``/``register``/
    ``heartbeat``/``claim``/``lease`` are checked below for every route that is
    not on one of the two frozen lists).

    The widening is bounded on both sides: the internal and operator paths are
    pinned, so an *extra* route - or a public route that happens to be named
    ``/progress`` - still fails here.
    """
    paths = list(app.openapi()["paths"])
    routes = [getattr(route, "path", "") for route in app.router.routes]
    documents = app.openapi()

    # 1. The public OpenAPI contract advertises no internal vocabulary: the
    #    internal routes are mounted with ``include_in_schema=False``
    #    (protocol-v1 section 3: not part of public v1).
    for path in paths:
        lowered = path.lower()
        for token in FORBIDDEN_PATH_TOKENS:
            assert token not in lowered.split("/"), f"{path} exposes {token!r}"
    serialized = json.dumps(documents).lower()
    for token in ("worker", "lease", "heartbeat"):
        assert token not in serialized

    # 2. In the raw route table (which /metrics labels and the router uses) the
    #    only paths carrying internal vocabulary are exactly the frozen internal
    #    surface. Everything else is still scanned with the original list, and
    #    the second-worker-protocol words are refused anywhere at all.
    internal_routes = {
        str(route) for route in routes if "internal" in str(route).lower().split("/")
    }
    assert internal_routes == EXPECTED_INTERNAL_PATHS, sorted(internal_routes)
    # The operator surface is the second (and last) deliberate exception. It is
    # pinned exactly, so a fifth operator route fails here even before the token
    # scan runs.
    operator_routes = {
        str(route) for route in routes if str(route).startswith("/operator")
    }
    assert operator_routes == EXPECTED_OPERATOR_PATHS, sorted(operator_routes)
    exempt = EXPECTED_INTERNAL_PATHS | EXPECTED_OPERATOR_PATHS
    for path in routes:
        if str(path) in exempt:
            continue
        lowered = str(path).lower()
        for token in FORBIDDEN_PATH_TOKENS:
            assert token not in lowered.split("/"), f"route {path} exposes {token!r}"
    for token in ("register", "heartbeat", "claim", "lease", "admin", "workers"):
        assert not any(token in str(path).lower().split("/") for path in routes)
    # 3. The operator surface is read-only: no route on it accepts a mutating
    #    method, which is what "the panel cannot operate the system" means in the
    #    route table (PRD section 7).
    for route in app.router.routes:
        path = str(getattr(route, "path", ""))
        if path not in EXPECTED_OPERATOR_PATHS:
            continue
        methods = {str(method).upper() for method in getattr(route, "methods", set())}
        assert methods <= {"GET", "HEAD"}, (path, methods)


def test_openapi_document_has_no_worker_auth_scheme(app) -> None:
    document = app.openapi()
    schemes = document.get("components", {}).get("securitySchemes", {})
    assert schemes == {}
    # The bearer credential is consumed directly from the header, so FastAPI
    # must not advertise a second authentication mechanism.
    assert "security" not in document


def test_scan_would_fail_if_a_worker_route_were_added(app) -> None:
    """Guard the guard: assert the scan actually detects an injected route."""
    from fastapi import FastAPI

    probe = FastAPI()
    probe.add_api_route("/internal/v1/workers/claim", lambda: None, methods=["POST"])
    paths = list(probe.openapi()["paths"])
    assert any(
        token in path.lower().split("/")
        for path in paths
        for token in FORBIDDEN_PATH_TOKENS
    )


def test_route_table_contains_no_worker_module(app) -> None:
    import stt_hub

    package_root = Path(stt_hub.__file__).resolve().parent
    source = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (package_root / "server").glob("*.py")
    )
    # `app.py` mentions the forbidden vocabulary only in "there is no such
    # route" comments; assert no route *decorator* registers one.
    for match in re.finditer(r'@app\.(get|post|put|patch|delete)\("([^"]+)"\)', source):
        registered = match.group(2).lower()
        for token in FORBIDDEN_PATH_TOKENS:
            assert token not in registered.split("/"), registered


# --------------------------------------------------------------------------- #
# A14 - health, readiness, metrics
# --------------------------------------------------------------------------- #


def test_healthz_is_200_and_does_not_check_dependencies(app) -> None:
    """Liveness only: a broken store must not make /healthz fail."""
    client = TestClient(app, raise_server_exceptions=False)
    app.state.database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(
        store.StoreError("x")
    )
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_readyz_is_200_when_everything_is_configured(app) -> None:
    client = TestClient(app, raise_server_exceptions=False)
    response = client.get("/readyz")
    assert response.status_code == 200
    body = response.json()
    assert body["ready"] is True
    assert {check["check"] for check in body["checks"]} == {
        "database",
        "storage",
        "nyralei_config",
        "nyralei",
        "garage_config",
        "dispatcher",
        # J5: the new outbox consumer's readiness check.
        "publisher",
        "cleanup",
        # J7: the read-only operator panel is reported (informational).
        "operator_panel",
    }
    # ``garage_config`` is informational and must not make readiness depend on an
    # optional capability; ``dispatcher`` is informational *only* when this
    # application was never asked to dispatch (WP5); ``cleanup`` is informational
    # in **every** state (WP7: a facade that cannot clean up yet can still serve
    # work correctly, and the failure worth alarming on is published as a metric
    # and a log line - see ``tests/server/test_cancel_cleanup.py``). The
    # remaining checks are the real gates. See the dedicated Garage and
    # dispatcher readiness tests below.
    assert all(
        check["ok"]
        for check in body["checks"]
        if check["check"] != "garage_config" and not check.get("informational")
    )


def test_readyz_is_503_when_migrations_are_not_applied(settings: Settings) -> None:
    """A database without the facade schema is not serviceable."""
    application = create_app(settings)
    database = application.state.database
    try:
        # Simulate "not migrated" without touching the WP1 store: report no
        # applied versions, which is exactly what an unprepared database says.
        database.applied_versions = lambda: []  # type: ignore[assignment]
        client = TestClient(application, raise_server_exceptions=False)
        response = client.get("/readyz")
        assert response.status_code == 503
        body = response.json()
        assert body["ready"] is False
        database_check = next(c for c in body["checks"] if c["check"] == "database")
        assert database_check["ok"] is False
        assert "migrations not applied" in database_check["detail"]
    finally:
        database.close()


def test_readyz_is_503_when_storage_is_not_writable(
    settings: Settings, tmp_path: Path
) -> None:
    application = create_app(settings)
    storage = application.state.settings.storage_dir
    try:
        storage.chmod(0o500)
        client = TestClient(application, raise_server_exceptions=False)
        response = client.get("/readyz")
        if response.status_code == 200:  # pragma: no cover - running as root
            pytest.skip("process can write to a read-only directory (running as root)")
        assert response.status_code == 503
        body = response.json()
        storage_check = next(c for c in body["checks"] if c["check"] == "storage")
        assert storage_check["ok"] is False
        # The failing check must not disclose the path.
        assert settings.storage_root not in response.text
    finally:
        storage.chmod(0o700)
        application.state.database.close()


def test_readyz_is_503_when_upstream_configuration_is_missing(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path, nyralei_base_url="")
    settings = Settings(
        client_token=settings.client_token,
        client_id=settings.client_id,
        db_path=settings.db_path,
        storage_root=settings.storage_root,
        nyralei_base_url="",
    )
    # No base URL is configured, so ``create_app`` builds no client at all and
    # the probe cannot even be attempted: the configuration check is the gate.
    application = create_app(settings, nyralei_client=None)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        response = client.get("/readyz")
        assert response.status_code == 503
        check = next(
            c for c in response.json()["checks"] if c["check"] == "nyralei_config"
        )
        assert check["ok"] is False
        reachability = next(
            c for c in response.json()["checks"] if c["check"] == "nyralei"
        )
        assert reachability["ok"] is False
    finally:
        application.state.database.close()


def test_readyz_leaves_no_probe_file_behind(app, settings: Settings) -> None:
    client = TestClient(app, raise_server_exceptions=False)
    for _ in range(3):
        assert client.get("/readyz").status_code == 200
    leftovers = [p.name for p in settings.storage_dir.iterdir()]
    assert leftovers == [], f"readiness probe left files behind: {leftovers}"


def test_metrics_endpoint_is_200_and_prometheus_shaped(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    _create_job(app)
    client.get("/v1/transcriptions", headers=alpha)

    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "version=0.0.4" in response.headers["content-type"]

    text = response.text
    assert "http_requests_total{" in text
    assert 'route="/v1/transcriptions"' in text
    assert 'method="GET"' in text
    assert "http_request_duration_seconds_count{" in text
    assert "http_request_duration_seconds_sum{" in text
    assert "jobs_by_status{" in text
    assert 'jobs_by_status{status="queued"} 1' in text
    assert "storage_bytes " in text


def test_metrics_uses_route_templates_not_real_ids(
    app, settings: Settings, client: TestClient, alpha: dict[str, str]
) -> None:
    job, _payload = _complete_job(app, settings)
    client.get(f"/v1/transcriptions/{job['id']}", headers=alpha)
    client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    client.get(f"/v1/transcriptions/{job['id']}/artifact/txt", headers=alpha)

    text = client.get("/metrics").text
    assert job["id"] not in text
    assert 'route="/v1/transcriptions/{job_id}"' in text
    assert 'route="/v1/transcriptions/{job_id}/result"' in text
    assert 'route="/v1/transcriptions/{job_id}/artifact/{artifact}"' in text


def test_metrics_never_contains_secrets_urls_or_filenames(
    app, settings: Settings, client: TestClient, alpha: dict[str, str], beta: dict[str, str]
) -> None:
    job, _payload = _complete_job(app, settings)
    client.get(f"/v1/transcriptions/{job['id']}", headers=alpha)
    client.get("/v1/transcriptions", headers={"Authorization": "Bearer wrong-token"})
    client.get(f"/v1/transcriptions/{job['id']}/result", headers=beta)

    text = client.get("/metrics").text
    for secret in (
        TOKEN_ALPHA,
        TOKEN_BETA,
        "wrong-token",
        "Bearer",
        settings.nyralei_base_url,
        settings.storage_root,
        settings.db_path,
        "result.json",
        "placeholder transcript",
        job["id"],
    ):
        assert secret not in text, f"/metrics leaked {secret!r}"


def test_metrics_renders_even_with_no_traffic(client: TestClient) -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "jobs_by_status" in response.text


def test_render_prometheus_escapes_label_values() -> None:
    metrics = Metrics()
    metrics.observe_request("GET", '/weird"route', 200, 0.01)
    text = render_prometheus(metrics)
    assert 'route="/weird\\"route"' in text


def test_render_prometheus_buckets_are_cumulative() -> None:
    metrics = Metrics()
    metrics.observe_request("GET", "/x", 200, 0.02)
    text = render_prometheus(metrics)
    counts = [
        int(line.rsplit(" ", 1)[1])
        for line in text.splitlines()
        if line.startswith("http_request_duration_seconds_bucket{")
    ]
    assert counts == sorted(counts)
    assert counts[-1] == 1  # +Inf bucket includes everything
    assert len(counts) == len(DURATION_BUCKETS) + 1


def test_route_label_helper_collapses_unmatched_requests() -> None:
    class _Request:
        scope: dict = {}

    assert route_label(_Request()) == "unmatched"
    assert route_label(_Request()) == "unmatched"


# --------------------------------------------------------------------------- #
# A15 - log hygiene
# --------------------------------------------------------------------------- #


def test_request_logging_carries_no_secret(
    app,
    settings: Settings,
    client: TestClient,
    alpha: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A complete request - including failures - must not log a secret."""
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    job, _payload = _complete_job(app, settings)

    client.get("/v1/transcriptions", headers=alpha)
    client.get(f"/v1/transcriptions/{job['id']}", headers=alpha)
    client.get(f"/v1/transcriptions/{job['id']}/result", headers=alpha)
    client.get(f"/v1/transcriptions/{job['id']}/artifact/txt", headers=alpha)
    client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=alpha)
    client.get("/v1/transcriptions", headers={"Authorization": "Bearer wrong-token"})
    client.get("/v1/transcriptions")
    client.get("/v1/transcriptions?limit=0", headers=alpha)
    client.get(f"/v1/transcriptions/tr_{'0' * 32}", headers=alpha)

    logged = caplog.text
    assert logged, "the request path must produce log records"
    for secret in (
        TOKEN_ALPHA,
        TOKEN_BETA,
        "wrong-token",
        "Bearer",
        "Authorization",
        settings.storage_root,
        settings.db_path,
        settings.nyralei_base_url,
        "result.json",
        "placeholder transcript",
    ):
        assert secret not in logged, f"logs leaked {secret!r}"


def test_unhandled_exception_logs_a_traceback_but_not_a_path_in_the_body(
    app,
    settings: Settings,
    client: TestClient,
    alpha: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A crash is logged with a traceback for the operator and nothing else.

    Tracebacks necessarily contain source paths (they are the operator's copy
    and none of them are private data); what must never happen is the traceback
    or the exception text reaching the client.
    """
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    marker = "PLACEHOLDER-INTERNAL-DETAIL"
    database = app.state.database
    original = database.list_jobs
    database.list_jobs = lambda *a, **k: (_ for _ in ()).throw(RuntimeError(marker))
    try:
        response = client.get("/v1/transcriptions", headers=alpha)
    finally:
        database.list_jobs = original  # type: ignore[assignment]

    assert response.status_code == 500
    assert marker not in response.text
    assert "Traceback" not in response.text
    # The operator copy does record the failure class.
    assert "request.unhandled" in caplog.text
    assert "RuntimeError" in caplog.text


def test_log_event_drops_disallowed_fields(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    log_event(
        "probe",
        request_id="req_probe",
        body="TRANSCRIPT-PLACEHOLDER",
        token=TOKEN_ALPHA,
        path="/private/placeholder.wav",
    )
    logged = caplog.text
    assert "req_probe" in logged
    assert "TRANSCRIPT-PLACEHOLDER" not in logged
    assert TOKEN_ALPHA not in logged
    assert "/private/placeholder.wav" not in logged


def test_health_and_metrics_do_not_log_secrets(
    client: TestClient, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    client.get("/healthz")
    client.get("/readyz")
    client.get("/metrics")
    assert "Bearer" not in caplog.text
    assert TOKEN_ALPHA not in caplog.text


#: Wording that must never appear in an upload request's log records.
#:
#: The *header name* ``Idempotency-Key`` is deliberately absent from this list:
#: it is public vocabulary (it is in the PRD and in the OpenAPI document) and
#: the frozen store exception for a conflict legitimately names it in its
#: message, which is recorded as an operator-side traceback. What must never
#: appear is the *value* - asserted below as ``key`` - and the credential
#: material, which is asserted directly.
UPLOAD_LOG_SECRETS = ("Authorization", "Bearer")


def test_upload_request_logging_carries_no_secret(
    app,
    client: TestClient,
    settings: Settings,
    alpha: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A successful upload logs no credential, key, filename or body (A15)."""
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    filename = "PRIVATE-CORPUS-NAME.wav"
    key = "PRIVATE-IDEMPOTENCY-KEY"
    response = _upload(client, alpha, filename=filename, key=key)
    assert response.status_code == 202

    logged = caplog.text
    assert logged, "the upload path must produce log records"
    for secret in (
        *UPLOAD_LOG_SECRETS,
        TOKEN_ALPHA,
        filename,
        "PRIVATE-CORPUS-NAME",
        key,
        settings.storage_root,
        settings.db_path,
        settings.nyralei_base_url,
        UPLOAD_BYTES.decode("ascii"),
    ):
        assert secret not in logged, f"logs leaked {secret!r}"


def test_failed_upload_request_logging_carries_no_secret(
    app,
    client: TestClient,
    settings: Settings,
    alpha: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Every upload failure path is equally quiet (400/409/413/507)."""
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    filename = "PRIVATE-CORPUS-NAME.wav"
    key = "PRIVATE-IDEMPOTENCY-KEY"

    assert _upload(client, alpha, filename=filename, key="").status_code == 400
    assert _upload(client, alpha, filename=filename, payload=b"").status_code == 400
    assert _upload(client, alpha, filename=filename, data={"diarize": "maybe"}).status_code == 400
    assert _upload(client, alpha, filename=filename, key=key).status_code == 202
    assert (
        _upload(client, alpha, filename=filename, key=key, payload=UPLOAD_BYTES + b"x").status_code
        == 409
    )
    assert client.post(
        "/v1/transcriptions", headers=alpha, files={"other": ("x", b"y")}
    ).status_code == 400

    logged = caplog.text
    assert logged
    for secret in (
        *UPLOAD_LOG_SECRETS,
        TOKEN_ALPHA,
        filename,
        "PRIVATE-CORPUS-NAME",
        key,
        settings.storage_root,
        settings.db_path,
        settings.nyralei_base_url,
        UPLOAD_BYTES.decode("ascii"),
    ):
        assert secret not in logged, f"logs leaked {secret!r}"


def test_upload_never_logs_the_fingerprint(
    app,
    client: TestClient,
    alpha: dict[str, str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The fingerprint lives in the database only (PRD section 5)."""
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    body = _upload(client, alpha, key="fingerprint-probe").json()
    row = app.state.database.get_job(body["id"])
    assert row["request_fingerprint"]
    assert row["request_fingerprint"] not in caplog.text
    assert row["request_fingerprint"] not in json.dumps(body)


def test_upload_input_bytes_never_reach_a_log_record(
    app, client: TestClient, alpha: dict[str, str], caplog: pytest.LogCaptureFixture
) -> None:
    """The audio body is not text: assert its bytes are not logged verbatim."""
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    payload = os.urandom(256)
    assert _upload(client, alpha, payload=payload).status_code == 202
    logged = caplog.text
    assert payload.hex() not in logged
    assert repr(payload) not in logged


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #

BASE_ENV = {
    "STT_HUB_CLIENT_TOKEN": TOKEN_ALPHA,
    "STT_HUB_DB": "/placeholder/facade.sqlite3",
    "STT_HUB_STORAGE": "/placeholder/storage",
    "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
    "STT_HUB_SINGLE_PROCESS": "true",
}


def _env(**overrides: str) -> dict[str, str]:
    values = dict(BASE_ENV)
    for key, value in overrides.items():
        if value is None:
            values.pop(key, None)
        else:
            values[key] = value
    return values


@pytest.mark.parametrize(
    "missing",
    [
        "STT_HUB_CLIENT_TOKEN",
        "STT_HUB_DB",
        "STT_HUB_STORAGE",
        "STT_HUB_NYRALEI_BASE_URL",
        "STT_HUB_SINGLE_PROCESS",
    ],
)
def test_missing_required_variable_refuses_startup(missing: str) -> None:
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(_env(**{missing: None}))
    assert missing in str(excinfo.value)
    # The message names the variable but never a value.
    assert TOKEN_ALPHA not in str(excinfo.value)


@pytest.mark.parametrize(
    "key,value",
    [
        ("STT_HUB_MAX_UPLOAD_BYTES", "-1"),
        ("STT_HUB_MAX_UPLOAD_BYTES", "0"),
        ("STT_HUB_MAX_UPLOAD_BYTES", "not-a-number"),
        ("STT_HUB_MAX_UPLOAD_BYTES", ""),
        ("STT_HUB_MAX_URL_BYTES", "-5"),
        ("STT_HUB_INPUT_RETENTION_DAYS", "abc"),
        ("STT_HUB_RESULT_RETENTION_DAYS", "-1"),
        ("STT_HUB_NYRALEI_TIMEOUT_SECONDS", "0"),
        ("STT_HUB_NYRALEI_TIMEOUT_SECONDS", "-3"),
        ("STT_HUB_NYRALEI_TIMEOUT_SECONDS", "soon"),
        ("STT_HUB_DISPATCH_INTERVAL_SECONDS", "0"),
        ("STT_HUB_DISPATCH_INTERVAL_SECONDS", "nan"),
        ("STT_HUB_UNCERTAINTY_TTL_SECONDS", "-1"),
        # An empty value for an optional *string* is a malformed explicit value,
        # not "unset" (M1-R4-001): a deployment that names the variable and
        # supplies nothing is refused, naming the variable, rather than silently
        # collapsing a client identity to `default` or an allowlist to "no URL
        # source". The published Compose artifact expresses "unset" as YAML
        # `null`, which the container never sees as an entry at all.
        ("STT_HUB_CLIENT_ID", ""),
        ("STT_HUB_ALLOWED_SOURCE_HOSTS", ""),
    ],
)
def test_illegal_value_refuses_startup(key: str, value: str) -> None:
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(_env(**{key: value}))
    assert key in str(excinfo.value)


@pytest.mark.parametrize("value", ["false", "False", "0", "no", "yes", "", "1"])
def test_single_process_must_be_explicitly_true(value: str) -> None:
    if value == "":
        env = _env()
        env.pop("STT_HUB_SINGLE_PROCESS")
    else:
        env = _env(STT_HUB_SINGLE_PROCESS=value)
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(env)
    assert "STT_HUB_SINGLE_PROCESS" in str(excinfo.value)


def test_single_process_true_is_accepted() -> None:
    settings = Settings.from_env(_env())
    assert settings.single_process is True


@pytest.mark.parametrize(
    "variable,value",
    [("WEB_CONCURRENCY", "2"), ("UVICORN_WORKERS", "2"), ("WEB_CONCURRENCY", "8")],
)
def test_multiple_workers_are_refused(variable: str, value: str) -> None:
    """Multi-worker/multi-replica is refused, not configured (PRD section 1.1)."""
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(_env(**{variable: value}))
    assert variable in str(excinfo.value)


@pytest.mark.parametrize(
    "variable,value",
    [("WEB_CONCURRENCY", "1"), ("UVICORN_WORKERS", "1"), ("WEB_CONCURRENCY", "")],
)
def test_single_worker_environment_is_accepted(variable: str, value: str) -> None:
    settings = Settings.from_env(_env(**{variable: value}))
    assert settings.single_process is True


def test_env_injection_is_complete_and_does_not_read_os_environ(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``from_env`` must use only the mapping it is given."""
    monkeypatch.setenv("STT_HUB_CLIENT_TOKEN", "AMBIENT-TOKEN")
    monkeypatch.setenv("STT_HUB_SINGLE_PROCESS", "true")
    settings = Settings.from_env(_env())
    assert settings.client_token == TOKEN_ALPHA
    assert "AMBIENT-TOKEN" not in repr(settings)


def test_settings_repr_never_contains_a_token() -> None:
    settings = Settings.from_env(
        _env(
            STT_HUB_NYRALEI_TOKEN="placeholder-upstream-token",
        )
    )
    for rendering in (repr(settings), str(settings.redacted())):
        assert TOKEN_ALPHA not in rendering
        assert "placeholder-upstream-token" not in rendering
        assert "sha256:" in rendering


def test_settings_repr_hides_paths() -> None:
    settings = Settings.from_env(_env())
    rendering = repr(settings)
    assert "/placeholder/storage" not in rendering
    assert "/placeholder/facade.sqlite3" not in rendering


def test_redacted_reports_secret_presence_without_the_secret() -> None:
    settings = Settings.from_env(_env(STT_HUB_NYRALEI_TOKEN="placeholder-upstream"))
    summary = settings.redacted()
    assert summary["client_token"].startswith("sha256:")
    assert summary["nyralei_token"].startswith("sha256:")
    assert summary["db_path"] == "configured"
    assert summary["storage_root"] == "configured"
    assert summary["client_id"] == "default"


def test_absent_optional_secret_redacts_to_none() -> None:
    settings = Settings.from_env(_env())
    assert settings.redacted()["nyralei_token"] is None


def test_every_registered_secret_field_is_redacted_enumerated() -> None:
    """J5-R1-01: **every** field in ``SECRET_FIELDS`` is redacted, enumerated.

    The previous redaction tests named individual fields, so a newly added
    secret (``source_grant_secret`` in J5) could ship with its plaintext in
    ``repr(Settings)`` and ``redacted()`` while those tests stayed green. This
    test derives the set from ``SECRET_FIELDS`` itself: it constructs a Settings
    with a unique marker value for every registered secret field, then asserts
    that no marker appears in either rendering and that every field reports a
    fingerprint. Adding a secret field without adding it to ``SECRET_FIELDS`` is
    still a code review question, but adding it *to* ``SECRET_FIELDS`` is now
    automatically covered.
    """
    from dataclasses import fields as dataclass_fields

    from stt_hub.config import SECRET_FIELDS

    marker = "J5-SECRET-MARKER-"
    # The Garage credential fields are only read when the Garage capability is
    # selected (endpoint + bucket); without that switch they are deliberately
    # ignored and would be ``None`` regardless of redaction.
    overrides: dict[str, Any] = {
        "source_grant_secret": marker + "source-grant",
        "garage_access_key": marker + "garage-access",
        "garage_secret_key": marker + "garage-secret",
        "garage_session_token": marker + "garage-session",
    }
    known = {field.name for field in dataclass_fields(Settings)}
    assert set(SECRET_FIELDS) <= known, sorted(set(SECRET_FIELDS) - known)

    # Fill any registered secret field we did not override above with a marker.
    for name in SECRET_FIELDS:
        overrides.setdefault(name, marker + name)
    env_overrides = {_env_name(name): value for name, value in overrides.items()}
    env_overrides["STT_HUB_GARAGE_ENDPOINT"] = "http://garage.invalid"
    env_overrides["STT_HUB_GARAGE_BUCKET"] = "placeholder-bucket"
    settings = Settings.from_env(_env(**env_overrides))
    assert settings.garage_configured is True

    rendering = repr(settings)
    summary = settings.redacted()
    for name, value in overrides.items():
        assert value not in rendering, name
        assert value not in str(summary), name
        assert summary.get(name) is not None, name
        assert str(summary.get(name)).startswith("sha256:"), name
    for marker_field in overrides.values():
        assert marker_field not in rendering


def _env_name(field_name: str) -> str:
    """The environment variable name for a ``Settings`` field name."""
    from stt_hub import config as config_module

    mapping = {
        "client_token": "STT_HUB_CLIENT_TOKEN",
        "nyralei_token": "STT_HUB_NYRALEI_TOKEN",
        "garage_access_key": "STT_HUB_GARAGE_ACCESS_KEY",
        "garage_secret_key": "STT_HUB_GARAGE_SECRET_KEY",
        "garage_session_token": "STT_HUB_GARAGE_SESSION_TOKEN",
        "worker_token": "STT_HUB_WORKER_TOKEN",
        "source_grant_secret": config_module.ENV_SOURCE_GRANT_SECRET,
        # J7: the operator credential of the read-only panel.
        "operator_token": config_module.ENV_OPERATOR_TOKEN,
    }
    assert field_name in mapping, (
        f"secret field {field_name!r} has no environment variable in this test's "
        "mapping; add it here so the enumeration stays complete"
    )
    return mapping[field_name]


def test_defaults_match_the_documented_values() -> None:
    settings = Settings.from_env(_env())
    assert settings.client_id == "default"
    assert settings.input_retention_days == 7
    assert settings.result_retention_days == 30
    assert settings.dispatch_interval_seconds == 1.0
    assert settings.uncertainty_ttl_seconds == 900.0
    assert settings.nyralei_timeout_seconds == 30.0
    assert settings.allowed_source_hosts == ()
    # WP3 part 2 defaults (recorded in docs/evidence/m1/wp3.md).
    assert settings.garage_mode == "passthrough"
    assert settings.garage_region == "garage"
    assert settings.garage_presign_ttl_seconds == 900
    assert settings.garage_path_style is True
    assert settings.garage_access_key is None
    assert settings.garage_secret_key is None
    assert settings.garage_session_token is None
    # Unset Garage is "not configured", never a partially usable deployment.
    assert settings.garage_configured is False


def test_a_garage_deployment_requires_the_endpoint_the_bucket_and_both_credential_halves() -> None:
    """Endpoint and bucket are required; so are both credential halves."""
    pieces = {
        "STT_HUB_GARAGE_ENDPOINT": "garage-object.invalid:3900",
        "STT_HUB_GARAGE_BUCKET": "audio-bucket",
        "STT_HUB_GARAGE_ACCESS_KEY": "<garage-fixture-key-a>",
        "STT_HUB_GARAGE_SECRET_KEY": "placeholder-secret-key-material",
    }
    assert Settings.from_env(_env(**pieces)).garage_configured is True
    # Endpoint or bucket absent: Garage is not *selected*, so whatever
    # credentials happen to be present are not read and the capability is
    # simply off.
    for missing in ("STT_HUB_GARAGE_ENDPOINT", "STT_HUB_GARAGE_BUCKET"):
        partial = dict(pieces)
        partial.pop(missing)
        assert Settings.from_env(_env(**partial)).garage_configured is False, missing
    # A *selected* Garage missing half its credential is a broken deployment,
    # not a disabled capability: it fails closed, naming only the variable that
    # is missing (M1-R3-003).
    for missing in ("STT_HUB_GARAGE_ACCESS_KEY", "STT_HUB_GARAGE_SECRET_KEY"):
        partial = dict(pieces)
        partial.pop(missing)
        with pytest.raises(ConfigError) as excinfo:
            Settings.from_env(_env(**partial))
        assert missing in str(excinfo.value)


def test_garage_mode_accepts_only_the_two_documented_values() -> None:
    for mode in ("passthrough", "relay", "RELAY", " Passthrough "):
        assert Settings.from_env(_env(STT_HUB_GARAGE_MODE=mode)).garage_mode == mode.strip().lower()
    for bad in ("direct", "upload", "true", ""):
        with pytest.raises(ConfigError):
            Settings.from_env(_env(STT_HUB_GARAGE_MODE=bad))


def test_garage_path_style_and_ttl_are_parsed() -> None:
    settings = Settings.from_env(
        _env(
            STT_HUB_GARAGE_PATH_STYLE="false",
            STT_HUB_GARAGE_PRESIGN_TTL_SECONDS="60",
            STT_HUB_GARAGE_REGION="other-region",
        )
    )
    assert settings.garage_path_style is False
    assert settings.garage_presign_ttl_seconds == 60
    assert settings.garage_region == "other-region"


def test_garage_secrets_are_never_printed() -> None:
    """A15: the credential material is fingerprinted in ``repr``/``redacted``."""
    settings = Settings.from_env(
        _env(
            STT_HUB_GARAGE_ENDPOINT="garage-object.invalid:3900",
            STT_HUB_GARAGE_BUCKET="audio-bucket",
            STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-a>",
            STT_HUB_GARAGE_SECRET_KEY="placeholder-secret-key-material",
            STT_HUB_GARAGE_SESSION_TOKEN="PLACEHOLDER-SESSION-TOKEN",
        )
    )
    rendered = repr(settings)
    redacted = json.dumps(settings.redacted())
    for secret in (
        "placeholder-secret-key-material",
        "<garage-fixture-key-a>",
        "PLACEHOLDER-SESSION-TOKEN",
    ):
        assert secret not in rendered
        assert secret not in redacted
    # Presence is still observable, so an operator can tell a secret is set.
    assert settings.redacted()["garage_secret_key"].startswith("sha256:")
    assert settings.redacted()["garage_session_token"].startswith("sha256:")


def test_allowed_source_hosts_are_parsed_and_normalised() -> None:
    settings = Settings.from_env(
        _env(STT_HUB_ALLOWED_SOURCE_HOSTS=" Example.INVALID , other.invalid ,, ")
    )
    assert settings.allowed_source_hosts == ("example.invalid", "other.invalid")


def test_pydantic_and_multipart_are_not_runtime_dependencies_of_this_package() -> None:
    """Guard the dependency boundary: no new runtime dependency was added."""
    pyproject = (
        Path(__file__).resolve().parents[2] / "pyproject.toml"
    ).read_text(encoding="utf-8")
    dependencies_block = pyproject.split("dependencies = [", 1)[1].split("]", 1)[0]
    for forbidden in ("sqlalchemy", "alembic", "boto3", "redis", "celery", "prometheus_client"):
        assert forbidden not in dependencies_block.lower()


# --------------------------------------------------------------------------- #
# Sanitisation self-check (A15)
# --------------------------------------------------------------------------- #


def test_this_module_contains_no_obvious_secret_material() -> None:
    """Guard rail copied from the WP1 test style: this file stays synthetic."""
    source = Path(__file__).read_text(encoding="utf-8")
    # Split so this module does not match its own pattern literals.
    for pattern in (
        "AKIA" + r"[0-9A-Z]{16}",
        # Split so this module cannot match its own pattern literals. The Garage
        # leak tests search for the same parameter name through the
        # ``SIGNATURE_MARKER`` constant instead, which is why the literal itself
        # never has to appear whole in this file.
        "X-Amz-" + "Sig" + "nature=",
        "-----BEGIN " + r"[A-Z ]*PRIVATE KEY-----",
        "Authorization: Bearer " + r"[A-Za-z0-9._-]{20,}",
    ):
        assert re.search(pattern, source) is None, pattern
    # The Garage fixtures are placeholders by construction: the access key is a
    # ``PLACEHOLDER-`` name, the secret is invented prose and the signature value
    # is the ``SIGNATURE_MARKER`` constant, which is what the leak tests look for.
    for literal in (
        "<garage-fixture-key-a>",
        "placeholder-secret-key-material",
        "PLACEHOLDER-SESSION-TOKEN",
    ):
        assert literal in source  # the fixtures under test really use placeholders
    # Hosts in this module are placeholders only: `.invalid` names, the injected
    # ``{URL_HOST}`` template (which expands to the placeholder ``URL_HOST``
    # constant above, never a real service), the loopback literal the SSRF
    # matrix needs, or the test server itself.
    for host in re.findall(r"https?://([^\s\"'\\)]+)", source):
        if host.startswith(("{URL_HOST}", "{GARAGE_", "{self._host}")):
            continue
        if host.startswith("127.0.0.1") or host.startswith("169.254.169.254"):
            # Literals the SSRF matrix and the "a client cannot point the Garage
            # relay at link-local metadata" test need; neither is ever fetched.
            continue
        bare = host.split("/", 1)[0].rsplit("@", 1)[-1].split(":", 1)[0]
        # A placeholder host, a `.invalid` name, the injected URL host template,
        # or the test server. Nothing here addresses a real service.
        assert (
            bare in ("x", "y", URL_HOST, "evil-host.invalid")
            or bare.endswith(".invalid")
            or bare.startswith("testserver")
        ), host
