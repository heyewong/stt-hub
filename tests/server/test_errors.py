"""Unit tests for the public error contract (WP2 part 1).

The HTTP-level behaviour (status codes, no request-body echo, no traceback
leakage) lives in ``tests/e2e/test_m1_public_api.py``. This module pins the
parts that are pure data: the code -> status/retryable table, the envelope
constructor and the store-exception mapping.

No network, no database, no real credential.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from stt_hub import contracts as c
from stt_hub.server import db as store
from stt_hub.server import app as app_module
from stt_hub.server import errors as errors_module
from stt_hub.server.errors import (
    DEFAULT_MESSAGE,
    ERROR_SPECS,
    STATUS_TO_CODE,
    ApiError,
    client_error,
    map_store_error,
)

#: The mapping fixed by the task/PRD. Written out independently of the
#: implementation so a silent edit to ERROR_SPECS fails here.
EXPECTED_STATUS = {
    "unauthorized": 401,
    "forbidden": 403,
    "not_found": 404,
    "invalid_request": 400,
    "unsupported_option": 400,
    "payload_too_large": 413,
    "idempotency_conflict": 409,
    "invalid_state": 409,
    "upstream_unavailable": 502,
    "upstream_timeout": 504,
    "upstream_failed": 502,
    "source_unreachable": 502,
    "storage_full": 507,
    "internal_error": 500,
}

EXPECTED_RETRYABLE = {
    "upstream_unavailable": True,
    "upstream_timeout": True,
    "source_unreachable": True,
}


def test_every_contract_error_code_has_a_spec() -> None:
    assert set(ERROR_SPECS) == set(c.ERROR_CODES)
    assert set(DEFAULT_MESSAGE) == set(c.ERROR_CODES)


@pytest.mark.parametrize("code,status", sorted(EXPECTED_STATUS.items()))
def test_status_codes_match_the_frozen_mapping(code: str, status: int) -> None:
    assert ERROR_SPECS[code].status_code == status


@pytest.mark.parametrize("code", sorted(c.ERROR_CODES))
def test_retryable_flags_match_the_frozen_mapping(code: str) -> None:
    expected = EXPECTED_RETRYABLE.get(code, False)
    assert ERROR_SPECS[code].retryable is expected


@pytest.mark.parametrize("code", sorted(c.ERROR_CODES))
def test_default_message_is_a_short_safe_summary(code: str) -> None:
    message = ERROR_SPECS[code].message
    assert isinstance(message, str) and message
    assert len(message) < 120
    for forbidden in ("/", "http", "token", "Bearer", ".wav", "{"):
        assert forbidden not in message, f"{code} default message looks unsafe: {message!r}"


def test_status_to_code_covers_the_routing_statuses() -> None:
    assert STATUS_TO_CODE[404] == "not_found"
    assert STATUS_TO_CODE[401] == "unauthorized"
    assert STATUS_TO_CODE[403] == "forbidden"
    assert STATUS_TO_CODE[405] == "invalid_request"
    assert STATUS_TO_CODE[500] == "internal_error"
    for code in STATUS_TO_CODE.values():
        assert code in c.ERROR_CODES


# --------------------------------------------------------------------------- #
# ApiError
# --------------------------------------------------------------------------- #


def test_api_error_uses_the_table_defaults() -> None:
    error = ApiError("not_found")
    assert error.code == "not_found"
    assert error.status_code == 404
    assert error.retryable is False
    assert error.message == ERROR_SPECS["not_found"].message


def test_api_error_accepts_overrides() -> None:
    error = ApiError("upstream_unavailable", "durable store is unavailable", status_code=503)
    assert error.status_code == 503
    assert error.retryable is True


def test_api_error_rejects_an_unknown_code() -> None:
    with pytest.raises(ValueError):
        ApiError("definitely_not_a_code")


def test_api_error_carries_protocol_headers() -> None:
    error = ApiError("unauthorized", headers={"WWW-Authenticate": 'Bearer realm="stt-hub"'})
    assert error.headers == {"WWW-Authenticate": 'Bearer realm="stt-hub"'}


def test_client_error_helper_is_not_retryable() -> None:
    assert client_error("invalid_request").retryable is False


# --------------------------------------------------------------------------- #
# Store exception mapping
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "exc,code,status",
    [
        (store.JobNotFoundError("x"), "not_found", 404),
        (store.IdempotencyConflictError("x"), "idempotency_conflict", 409),
        (store.InvalidTransitionError("x"), "invalid_state", 409),
        (store.InvalidCursorError("x"), "invalid_request", 400),
        (store.InvalidInputError("x"), "invalid_request", 400),
        (store.UpstreamRequestIdConflictError("x"), "internal_error", 500),
        (store.StoreError("x"), "upstream_unavailable", 503),
        (store.MigrationError("x"), "upstream_unavailable", 503),
    ],
)
def test_map_store_error(exc: Exception, code: str, status: int) -> None:
    mapped = map_store_error(exc)
    assert mapped.code == code
    assert mapped.status_code == status


def test_specific_store_subclasses_win_over_the_base_class() -> None:
    """Ordering guard: every specific error derives from ``StoreError``."""
    for specific in (
        store.JobNotFoundError,
        store.IdempotencyConflictError,
        store.InvalidTransitionError,
        store.InvalidInputError,
    ):
        assert issubclass(specific, store.StoreError)
        assert map_store_error(specific("x")).code != "upstream_unavailable"


def test_store_mapping_never_leaks_the_exception_text() -> None:
    mapped = map_store_error(
        store.StoreError("unable to open /private/placeholder/facade.sqlite3")
    )
    assert "/private/placeholder" not in mapped.message
    assert "facade.sqlite3" not in mapped.message


def test_unknown_exception_maps_to_internal_error() -> None:
    assert map_store_error(RuntimeError("boom")).code == "internal_error"
    assert map_store_error(RuntimeError("boom")).message == "internal error"


def test_store_error_status_is_503_with_the_documented_rationale() -> None:
    """The 503 choice is deliberate and recorded in the module docstring."""
    source = Path(errors_module.__file__).read_text(encoding="utf-8")
    assert "503" in source
    assert "durable store" in source


# --------------------------------------------------------------------------- #
# Envelope
# --------------------------------------------------------------------------- #


def test_envelope_matches_the_contract_helper() -> None:
    """The API's envelope is exactly ``contracts.error_envelope``."""
    error = ApiError("invalid_state")
    envelope = c.error_envelope(
        error.code, error.message, "req_probe", error.retryable
    )
    assert json.loads(json.dumps(envelope)) == {
        "error": {
            "code": "invalid_state",
            "message": error.message,
            "retryable": False,
            "request_id": "req_probe",
        }
    }


def test_envelope_rejects_an_unknown_code() -> None:
    with pytest.raises(ValueError):
        c.error_envelope("nope", "x", "req_probe")


# --------------------------------------------------------------------------- #
# Boundary: no second error path
# --------------------------------------------------------------------------- #


def _executable_lines(module) -> str:
    """Source of ``module`` with comments and string literals removed.

    Docstrings are allowed to *name* the things that must not exist (they
    document the boundary), so only real code is inspected.
    """
    import ast

    source = Path(module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    # Drop every docstring node, then unparse: what is left is executable code.
    for node in ast.walk(tree):
        if isinstance(
            node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
        ):
            body = node.body
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                node.body = body[1:] or [ast.Pass()]
    return ast.unparse(tree)


def test_no_route_wrapping_shim_exists() -> None:
    """The single error path is the exception handlers - nothing else.

    A wrapper that intercepts route exceptions was removed after an experiment
    proved it was unnecessary (see ``docs/evidence/m1/wp2.md``). This test fails
    if such a shim is reintroduced, under any of the names it has had, or if the
    module reaches into FastAPI's private route internals to install one.
    """
    code = _executable_lines(errors_module)
    for forbidden in (
        "install_handler_wrapper",
        "_StoreFailure",
        "dependant",
        "__stt_hub_wrapped__",
        "exception_handlers[",
        "router.routes",
    ):
        assert forbidden not in code, f"a second error path reappeared: {forbidden}"


def test_no_middleware_stack_wrapping_exists() -> None:
    """Tracing headers must not be forced by wrapping Starlette's stack.

    An earlier revision assigned
    app.middleware_stack = _ErrorEnvelopeHeaderMiddleware(app.build_middleware_stack())
    to stamp X-Request-ID on sync-exception responses. The single envelope
    builder stamps the header itself, so that coupling to Starlette internals
    was removed (see docs/evidence/m1/wp2.md). This test fails if it returns.
    """
    code = _executable_lines(app_module)
    for forbidden in (
        "middleware_stack",
        "build_middleware_stack",
        "_ErrorEnvelopeHeaderMiddleware",
    ):
        assert forbidden not in code, f"middleware-stack wrapping reappeared: {forbidden}"


def test_error_module_exposes_exactly_one_installer() -> None:
    public = {name for name in errors_module.__all__ if name.startswith("install_")}
    assert public == {"install_error_handlers"}
