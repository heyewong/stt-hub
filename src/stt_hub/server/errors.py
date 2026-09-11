"""Public error contract and the single FastAPI error-handling path.

One envelope, one table. Every public failure - raised by a route, produced by
request validation, raised by the durable store, or unexpected - is rendered
through :func:`stt_hub.contracts.error_envelope` as::

    {"error": {"code", "message", "retryable", "request_id"}}

Rules enforced here (PRD section 4 and 8, A03/A15):

* The code -> status/retryable table below is the only authority; no route
  invents a status code.
* ``message`` is always a fixed safe summary. Client input, upstream URLs,
  tokens, filesystem paths, audio and transcript text are never echoed - not
  even for a validation failure, where the offending value would otherwise be
  the most "helpful" thing to return.
* An unexpected exception becomes ``500 internal_error``. The traceback is
  logged with the request id and never reaches the client.
* There is exactly **one** error path, and it is the registered exception
  handlers. Sync endpoints are covered just like async ones: Starlette's
  ``wrap_app_handling_exceptions`` looks the handler up by the exception's MRO
  and awaits it for every request, so a handler that raises in an AnyIO worker
  thread lands in the same envelope as one that raises on the event loop. No
  route-wrapping shim, and no reach into FastAPI internals such as
  ``route.endpoint``/``route.dependant.call``, is needed or wanted.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from stt_hub.contracts import error_envelope
from stt_hub.server import db as store

__all__ = [
    "ApiError",
    "ERROR_SPECS",
    "ErrorSpec",
    "STATUS_TO_CODE",
    "DEFAULT_MESSAGE",
    "MULTI_WORKER_ERROR_CODE",
    "install_error_handlers",
    "client_error",
    "map_store_error",
    "request_id_of",
]

logger = logging.getLogger("stt_hub.server.errors")


@dataclass(frozen=True)
class ErrorSpec:
    """HTTP status and default retryability for one public error code."""

    status_code: int
    retryable: bool
    message: str


#: The frozen mapping from PRD section 8. Keys must stay inside
#: ``contracts.ERROR_CODES``; a test asserts the two sets are identical.
ERROR_SPECS: dict[str, ErrorSpec] = {
    "unauthorized": ErrorSpec(401, False, "authentication required"),
    "forbidden": ErrorSpec(403, False, "client is disabled"),
    "not_found": ErrorSpec(404, False, "resource not found"),
    "invalid_request": ErrorSpec(400, False, "invalid request"),
    "unsupported_option": ErrorSpec(400, False, "unsupported option"),
    "payload_too_large": ErrorSpec(413, False, "payload too large"),
    "idempotency_conflict": ErrorSpec(
        409, False, "Idempotency-Key was reused with a different request"
    ),
    "invalid_state": ErrorSpec(409, False, "job is not in a state that allows this operation"),
    "upstream_unavailable": ErrorSpec(502, True, "upstream service is unavailable"),
    "upstream_timeout": ErrorSpec(504, True, "upstream service timed out"),
    "upstream_failed": ErrorSpec(502, False, "upstream service reported a failure"),
    "source_unreachable": ErrorSpec(502, True, "source could not be retrieved"),
    "storage_full": ErrorSpec(507, False, "storage capacity exhausted"),
    "internal_error": ErrorSpec(500, False, "internal error"),
}

#: Reverse lookup used for Starlette ``HTTPException`` (routing 404/405,
#: deprecation-era 400s, and the documented ``WWW-Authenticate`` 401).
STATUS_TO_CODE: dict[int, str] = {
    400: "invalid_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "invalid_request",
    409: "invalid_state",
    413: "payload_too_large",
    415: "invalid_request",
    422: "invalid_request",
    500: "internal_error",
    502: "upstream_unavailable",
    503: "upstream_unavailable",
    504: "upstream_timeout",
    507: "storage_full",
}

#: Default envelope message per code (never derived from client input).
DEFAULT_MESSAGE: dict[str, str] = {code: spec.message for code, spec in ERROR_SPECS.items()}

#: Code used when the single-process invariant is violated at start-up. The
#: refusal itself belongs to WP8's entrypoint; this constant is what that
#: entrypoint must raise, and it is deliberately not part of the public error
#: vocabulary.
MULTI_WORKER_ERROR_CODE = "invalid_request"


class ApiError(Exception):
    """A public API failure carrying its own code, status and retryability.

    ``message`` must already be a safe summary: this class never derives one
    from an exception string, a path or a request body.
    """

    def __init__(
        self,
        code: str,
        message: str | None = None,
        *,
        status_code: int | None = None,
        retryable: bool | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        spec = ERROR_SPECS.get(code)
        if spec is None:
            raise ValueError(f"unknown public error code: {code!r}")
        self.code = code
        self.message = message if message is not None else spec.message
        self.status_code = spec.status_code if status_code is None else int(status_code)
        self.retryable = spec.retryable if retryable is None else bool(retryable)
        self.headers = dict(headers) if headers else None
        super().__init__(f"{code}: {self.message}")


def client_error(code: str, message: str | None = None) -> ApiError:
    """Shorthand for a non-retryable client error."""
    return ApiError(code, message)


def request_id_of(request: Request) -> str:
    """Request id for the envelope, falling back to a placeholder.

    The middleware always sets it; the fallback keeps an error raised outside
    the middleware stack (for example during start-up) renderable.
    """
    value = getattr(request.state, "request_id", None)
    if isinstance(value, str) and value:
        return value
    return "req_unassigned"


#: Public response headers. Defined here, next to the single envelope builder
#: that stamps them, so an error response carries the same tracing headers as a
#: success response without wrapping Starlette's middleware stack.
REQUEST_ID_HEADER = "X-Request-ID"
ROUTE_HEADER = "X-STT-Route"
UNMATCHED_ROUTE = "unmatched"


def _response(request: Request, error: ApiError) -> JSONResponse:
    request_id = request_id_of(request)
    headers = dict(error.headers or {})
    headers.setdefault(REQUEST_ID_HEADER, request_id)
    route = getattr(request.state, "route_template", None)
    headers.setdefault(
        ROUTE_HEADER, route if isinstance(route, str) and route else UNMATCHED_ROUTE
    )
    return JSONResponse(
        status_code=error.status_code,
        content=error_envelope(error.code, error.message, request_id, error.retryable),
        headers=headers,
    )


#: Exceptions raised by the WP1 durable store. They are *expected* failures with
#: a documented public meaning (see :func:`map_store_error`), so the generic
#: handler routes them through that mapping instead of reporting a 500. Ordered
#: so the specific subclasses win; they all derive from ``StoreError``.
_STORE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    store.JobNotFoundError,
    store.IdempotencyConflictError,
    store.InvalidTransitionError,
    store.InvalidInputError,
    store.UpstreamRequestIdConflictError,
    store.StoreError,
    store.MigrationError,
)

#: Expected client-side outcomes that must never be logged as an error with a
#: traceback (WP7; recorded as a WP2 handoff item in
#: ``docs/evidence/m1/wp2.md``).
#:
#: ``IdempotencyConflictError`` (409), ``JobNotFoundError`` (404),
#: ``InvalidTransitionError`` (409) and ``InvalidCursorError`` /
#: ``InvalidInputError`` (400) are all *normal* results of a client sending
#: something the facade refuses. Logging each one with ``exc_info`` produced a
#: full traceback per 409, which buries the failures that actually need an
#: operator: a real internal fault becomes indistinguishable from routine
#: traffic. They are therefore logged at INFO with the public code, the route
#: template and the request id - enough to correlate a support ticket, and none
#: of it carries a key value, a request body or a filesystem path.
#:
#: ``UpstreamRequestIdConflictError`` is deliberately **not** in this set. It has
#: no client-caused meaning (``map_store_error`` renders it ``500
#: internal_error``): it says the facade's own correlation table is inconsistent,
#: which is exactly the kind of fault that must keep its traceback. The same
#: applies to a bare ``StoreError``/``MigrationError`` (503): "the durable store
#: is unavailable" is an operational failure, not a client mistake.
_EXPECTED_STORE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    store.JobNotFoundError,
    store.IdempotencyConflictError,
    store.InvalidTransitionError,
    store.InvalidInputError,
)


def _api_error_response(request: Request, exc: ApiError) -> JSONResponse:
    logger.info(
        "request.failed code=%s status=%s route=%s request_id=%s",
        exc.code,
        exc.status_code,
        getattr(request.state, "route_template", "unknown"),
        request_id_of(request),
    )
    return _response(request, exc)


def map_store_error(exc: BaseException) -> ApiError:
    """Translate a WP1 durable-store exception into a public :class:`ApiError`.

    Order matters: the specific subclasses come first, because most of them
    derive from :class:`stt_hub.server.db.StoreError`.

    ``StoreError``/``MigrationError`` map to **503** (``upstream_unavailable``)
    rather than 500. Rationale: the durable store is the facade's own critical
    dependency, and a store failure means the facade cannot serve *any*
    request correctly - the honest answer is "service unavailable, retry",
    which is also what a load balancer or the client should act on. A 500 would
    suggest a request-specific bug. ``upstream_unavailable`` is the only
    retryable service-level code in the frozen vocabulary; the envelope's
    ``message`` stays generic and never names the database or a path.
    """
    if isinstance(exc, store.JobNotFoundError):
        return ApiError("not_found")
    if isinstance(exc, store.IdempotencyConflictError):
        return ApiError("idempotency_conflict")
    if isinstance(exc, store.InvalidTransitionError):
        return ApiError("invalid_state")
    if isinstance(exc, store.InvalidInputError):
        return ApiError("invalid_request")
    if isinstance(exc, store.UpstreamRequestIdConflictError):
        return ApiError("internal_error")
    if isinstance(exc, (store.StoreError, store.MigrationError)):
        return ApiError(
            "upstream_unavailable",
            "durable store is unavailable",
            status_code=503,
            retryable=True,
        )
    return ApiError("internal_error")


def install_error_handlers(app: FastAPI) -> None:
    """Register the four documented handlers on ``app``.

    Exactly one path renders a public error, so a status code can never be
    produced by two different code paths with two different envelopes.
    """

    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
        return _api_error_response(request, exc)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        # The offending value is deliberately dropped: FastAPI's default body
        # would echo the submitted field (and, for a body/form error, parts of
        # the request itself). Only the number of problems is useful and safe.
        logger.info(
            "request.failed code=invalid_request problems=%d route=%s request_id=%s",
            len(exc.errors()),
            getattr(request.state, "route_template", "unknown"),
            request_id_of(request),
        )
        return _response(request, ApiError("invalid_request", "request validation failed"))

    @app.exception_handler(StarletteHTTPException)
    async def _http_exception(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        code = STATUS_TO_CODE.get(int(exc.status_code), "internal_error")
        error = ApiError(code, status_code=int(exc.status_code))
        # Preserve protocol headers (notably `WWW-Authenticate` and `Allow`)
        # but never `detail`, which could quote request content.
        error.headers = dict(exc.headers) if exc.headers else None
        logger.info(
            "request.failed code=%s status=%s route=%s request_id=%s",
            error.code,
            error.status_code,
            getattr(request.state, "route_template", "unknown"),
            request_id_of(request),
        )
        return _response(request, error)

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, exc: Exception) -> JSONResponse:
        # Every unhandled exception - including one raised by a *sync* endpoint
        # running in an AnyIO worker thread - reaches this handler. Starlette
        # wraps the router in `wrap_app_handling_exceptions`, which looks the
        # handler up by the exception's `__mro__` and awaits it for every
        # request, so the response is built here rather than by
        # `ServerErrorMiddleware`'s bare 500. The tests
        # `test_sync_endpoint_api_error_...`,
        # `test_sync_endpoint_store_error_...` and
        # `test_sync_endpoint_unexpected_error_...` in
        # `tests/e2e/test_m1_public_api.py` pin that behaviour.
        #
        # A durable-store failure is the one exception class that is *not*
        # reported as a 500: the store is the facade's own critical dependency,
        # so `map_store_error` turns it into 503 retryable (see that function).
        # Registering it here - instead of a per-route wrapper - is what keeps
        # `StoreError` honest for both sync and async endpoints.
        if isinstance(exc, _EXPECTED_STORE_EXCEPTIONS):
            # Expected client-caused refusal (409/404/400). INFO, no traceback:
            # WP7's log-noise fix. The public code is recorded so the line can be
            # matched to the envelope the client received, and the class name is
            # recorded so a *wrong* mapping is still diagnosable without a
            # traceback. Nothing else about the exception is logged - a store
            # message may quote the idempotency key.
            mapped = map_store_error(exc)
            logger.info(
                "request.refused code=%s status=%s route=%s request_id=%s error_type=%s",
                mapped.code,
                mapped.status_code,
                getattr(request.state, "route_template", "unknown"),
                request_id_of(request),
                type(exc).__name__,
            )
            return _api_error_response(request, mapped)

        if isinstance(exc, _STORE_EXCEPTIONS):
            mapped = map_store_error(exc)
            logger.error(
                "request.store_failure route=%s request_id=%s error_type=%s code=%s",
                getattr(request.state, "route_template", "unknown"),
                request_id_of(request),
                type(exc).__name__,
                mapped.code,
                exc_info=exc,
            )
            return _api_error_response(request, mapped)

        # Log the exception (with traceback) server-side; the client receives a
        # fixed message. `logger.exception` includes the traceback by design -
        # that is the operator's copy, and it never crosses the wire.
        logger.error(
            "request.unhandled route=%s request_id=%s error_type=%s",
            getattr(request.state, "route_template", "unknown"),
            request_id_of(request),
            type(exc).__name__,
            exc_info=exc,
        )
        return _response(request, ApiError("internal_error"))
