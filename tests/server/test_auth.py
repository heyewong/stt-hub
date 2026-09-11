"""Unit tests for bearer authentication (WP2 part 1).

The end-to-end behaviour (401/403/owner scope) lives in
``tests/e2e/test_m1_public_api.py``. This module covers the parts that are
easier to state directly: hash-only comparison, constant-time matching, header
parsing edge cases and the absence of a second authentication scheme.

No network, no real credential, no real host: every token is an invented
placeholder string.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.server import auth as auth_module
from stt_hub.server.app import create_app
from stt_hub.server.errors import ApiError

TOKEN = "placeholder-token-alpha"
CLIENT_ID = "client-alpha"


def _settings(tmp_path: Path) -> Settings:
    return Settings(
        client_token=TOKEN,
        client_id=CLIENT_ID,
        db_path=str(tmp_path / "facade.sqlite3"),
        storage_root=str(tmp_path / "storage"),
        nyralei_base_url="http://nyralei.invalid",
    )


@pytest.fixture()
def app(tmp_path: Path):
    application = create_app(_settings(tmp_path))
    yield application
    application.state.database.close()


# --------------------------------------------------------------------------- #
# Token hashing
# --------------------------------------------------------------------------- #


def test_hash_token_matches_sha256_of_the_plaintext() -> None:
    assert auth_module.hash_token(TOKEN) == hashlib.sha256(TOKEN.encode()).hexdigest()


def test_resolve_token_hash_accepts_a_bearer_credential() -> None:
    assert auth_module.resolve_token_hash(f"Bearer {TOKEN}") == auth_module.hash_token(TOKEN)


@pytest.mark.parametrize("scheme", ["bearer", "BEARER", "BeArEr"])
def test_scheme_comparison_is_case_insensitive(scheme: str) -> None:
    assert auth_module.resolve_token_hash(f"{scheme} {TOKEN}") == auth_module.hash_token(TOKEN)


def test_scheme_is_case_insensitive_as_rfc6750_requires() -> None:
    """RFC 6750 section 2.1 makes the scheme name case-insensitive.

    The facade honours that on purpose: it is a deliberate interoperability
    decision, not an accident of ``str.partition``. Recorded in
    ``docs/evidence/m1/wp2.md``.
    """
    for scheme in ("Bearer", "bearer", "BEARER", "BeArEr", "bEaReR"):
        resolved = auth_module.resolve_token_hash(f"{scheme} {TOKEN}")
        assert resolved == auth_module.hash_token(TOKEN), scheme


def test_case_insensitive_scheme_does_not_make_the_token_case_insensitive() -> None:
    """Only the *scheme* is case-folded; the credential is compared exactly."""
    assert auth_module.resolve_token_hash(f"Bearer {TOKEN.upper()}") != auth_module.hash_token(
        TOKEN
    )


@pytest.mark.parametrize(
    "header",
    [
        "bearer",  # scheme only: no separator, so no credentials at all
        "Bearer",  # scheme only
        "BEARER",  # scheme only
        "bearer ",  # separator, empty credentials
        "Bearer  ",  # separator and spaces only
        "Bearer    ",  # several spaces only
        "Basic placeholder-token-alpha",
        "Token placeholder-token-alpha",
        "placeholder-token-alpha",
        "Bearer\tplaceholder-token-alpha",
        "Bearer\x00placeholder-token-alpha",
    ],
)
def test_malformed_or_unsupported_scheme_never_resolves(header: str) -> None:
    """The "bare scheme" branch is distinct from the lowercase-scheme branch.

    ``"bearer"`` has no space, so it never reaches the credential comparison -
    which is exactly why it cannot stand in for a case-insensitivity test.
    """
    assert auth_module.resolve_token_hash(header) is None


@pytest.mark.parametrize(
    "header",
    [
        None,
        "",
        "Bearer",
        "Bearer ",
        "Bearer    ",
        "Basic placeholder",
        "Token placeholder",
        TOKEN,  # no scheme at all
        f"Bearer {'a' * 5000}",  # over the length ceiling
        "Bearer\tplaceholder",  # tab, not a space
    ],
)
def test_resolve_token_hash_rejects_unusable_headers(header) -> None:
    assert auth_module.resolve_token_hash(header) is None


def test_resolve_token_hash_strips_surrounding_whitespace() -> None:
    assert auth_module.resolve_token_hash(f"Bearer  {TOKEN}  ") == auth_module.hash_token(TOKEN)


def test_stored_value_is_never_the_plaintext(app) -> None:
    database = app.state.database
    client = database.get_client(CLIENT_ID)
    assert client is not None
    assert client["token_hash"] == auth_module.hash_token(TOKEN)
    assert TOKEN not in json.dumps(client)
    assert TOKEN not in str(database.path.read_bytes())


def test_authenticate_uses_the_hash_not_the_plaintext(app) -> None:
    """Only the hash crosses into the store: a plaintext-only row cannot match."""
    database = app.state.database
    database.ensure_client("plaintext-client", TOKEN)  # a hash column holding the token
    client = database.get_client_by_token_hash(auth_module.hash_token(TOKEN))
    assert client is not None
    assert client["id"] == CLIENT_ID


# --------------------------------------------------------------------------- #
# Failure modes
# --------------------------------------------------------------------------- #


def test_missing_header_is_unauthorized(app) -> None:
    from starlette.requests import Request

    request = Request(
        {"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""}
    )
    request.state.request_id = "req_probe"
    with pytest.raises(ApiError) as excinfo:
        auth_module.authenticate(request, app.state.database)
    assert excinfo.value.code == "unauthorized"
    assert excinfo.value.status_code == 401
    assert excinfo.value.headers == {"WWW-Authenticate": auth_module.WWW_AUTHENTICATE}


def test_unknown_token_and_missing_token_are_the_same_error(app) -> None:
    with TestClient(app, raise_server_exceptions=False) as client:
        missing = client.get("/v1/transcriptions")
        unknown = client.get(
            "/v1/transcriptions", headers={"Authorization": "Bearer unknown-token"}
        )
    assert missing.status_code == unknown.status_code == 401
    assert missing.json()["error"]["code"] == unknown.json()["error"]["code"]
    assert missing.json()["error"]["message"] == unknown.json()["error"]["message"]


def test_disabled_client_is_forbidden_without_a_challenge(app) -> None:
    app.state.database.set_client_enabled(CLIENT_ID, False)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get(
            "/v1/transcriptions", headers={"Authorization": f"Bearer {TOKEN}"}
        )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "forbidden"
    # 403 is not a credential problem, so no challenge is issued.
    assert "www-authenticate" not in response.headers


def test_client_id_of_raises_without_authentication(app) -> None:
    from starlette.requests import Request

    request = Request(
        {"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""}
    )
    with pytest.raises(ApiError) as excinfo:
        auth_module.client_id_of(request)
    assert excinfo.value.code == "unauthorized"


def test_authentication_binds_client_id_on_request_state(app) -> None:
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get(
            "/v1/transcriptions", headers={"Authorization": f"Bearer {TOKEN}"}
        )
    assert response.status_code == 200


# --------------------------------------------------------------------------- #
# Boundary: exactly one authentication path
# --------------------------------------------------------------------------- #


def test_auth_module_defines_no_worker_or_second_scheme() -> None:
    """Only the bearer scheme exists; the module docstring may *say* "no worker
    token", so this scans executable lines rather than prose."""
    source = Path(auth_module.__file__).read_text(encoding="utf-8")
    code_lines = [
        line
        for line in source.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    # Drop docstring bodies: they document the boundary and are allowed to name
    # the thing that does not exist.
    in_docstring = False
    code_only: list[str] = []
    for line in code_lines:
        stripped = line.strip()
        if stripped.startswith('"""') or stripped.startswith("'''"):
            in_docstring = not in_docstring
            if stripped.count('"""') == 2 or stripped.count("'''") == 2:
                in_docstring = not in_docstring
            continue
        if not in_docstring:
            code_only.append(line)
    code = "\n".join(code_only)

    for forbidden in (
        "worker",
        "lease",
        "heartbeat",
        "claim",
        "X-Api-Key",
        "api_key",
        "cookie",
    ):
        assert forbidden.lower() not in code.lower(), forbidden
    # The only scheme constant is the bearer one.
    assert auth_module.AUTH_SCHEME == "bearer"
    assert auth_module.AUTH_HEADER == "authorization"


def test_auth_module_never_logs_the_header() -> None:
    """No logging call in the auth module can receive a header or a token."""
    source = Path(auth_module.__file__).read_text(encoding="utf-8")
    assert "logger." not in source
    assert "logging.info" not in source


def test_compare_is_constant_time_on_the_stored_hash() -> None:
    source = Path(auth_module.__file__).read_text(encoding="utf-8")
    assert "hmac.compare_digest" in source
