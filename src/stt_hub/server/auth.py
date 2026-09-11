"""Client bearer authentication and owner scope (PRD section 8, A03).

There is exactly **one** authentication path in the facade: an HTTP
``Authorization: Bearer <token>`` header resolved against ``clients.token_hash``.
No worker token, no second scheme, no API key header and no query parameter
credential exists - `pyproject.toml` and this module together are the whole
surface.

Properties that matter:

* The plaintext token is hashed (sha256) and only the hash is compared. The
  database stores hashes only (PRD section 5), so a database leak does not
  disclose a usable token, and this module never logs or returns one.
* Comparison is constant time via :func:`hmac.compare_digest` on the hashes.
* A missing, malformed or unknown token is always ``401 unauthorized`` with a
  ``WWW-Authenticate: Bearer`` challenge. A disabled client is ``403
  forbidden`` (the credential is valid, the principal is not allowed).
* Owner scope is enforced on *reads* by the store (``get_job_for_client``), so
  another client's job and a nonexistent job produce byte-identical 404s.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
from typing import Any

from fastapi import Request

from stt_hub.server.errors import ApiError

__all__ = [
    "AUTH_SCHEME",
    "AUTH_HEADER",
    "WWW_AUTHENTICATE",
    "hash_token",
    "resolve_token_hash",
    "authenticate",
    "require_client",
    "client_id_of",
    "request_id_of",
]

logger = logging.getLogger("stt_hub.server.auth")

AUTH_SCHEME = "bearer"
AUTH_HEADER = "authorization"

#: Challenge sent with every 401. The realm is a constant, not a hostname.
WWW_AUTHENTICATE = 'Bearer realm="stt-hub"'

#: Maximum accepted token length. A longer value is not a credential of this
#: service; rejecting it early keeps hash costs bounded.
MAX_TOKEN_CHARS = 4096


def hash_token(token: str) -> str:
    """Return the stored ``clients.token_hash`` for ``token``."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def resolve_token_hash(authorization: str | None) -> str | None:
    """Extract the token hash from a raw ``Authorization`` header value.

    Returns ``None`` when the header is absent or does not carry a syntactically
    usable bearer credential. The token value is hashed immediately and never
    stored in a local that could reach a log line.
    """
    if not authorization or not isinstance(authorization, str):
        return None
    scheme, separator, credentials = authorization.partition(" ")
    if not separator or scheme.lower() != AUTH_SCHEME:
        return None
    token = credentials.strip()
    if not token or len(token) > MAX_TOKEN_CHARS:
        return None
    return hash_token(token)


def authenticate(request: Request, database: Any = None) -> dict[str, object]:
    """Authenticate a request and bind its client to ``request.state``.

    Raises :class:`ApiError` (401/403) on failure. On success it sets
    ``request.state.client_id`` and ``request.state.request_id`` - the latter is
    the same value the middleware generated, so an error raised here still
    carries the correct request id.

    ``database`` is the application's :class:`stt_hub.server.db.Database`. It is
    passed explicitly (WP1's ``Database`` is an instance API, not a module-level
    singleton) and defaults to the one bound on ``app.state`` so the dependency
    cannot silently pick up a different deployment's store.

    The presented header is only ever used to compute a hash: no branch below
    logs, formats or returns any part of it, including in the failure messages.
    """
    if database is None:
        database = getattr(request.app.state, "database", None)
    if database is None:  # pragma: no cover - defensive
        raise ApiError("internal_error")

    authorization = request.headers.get(AUTH_HEADER)
    token_hash = resolve_token_hash(authorization)
    if token_hash is None:
        raise ApiError("unauthorized", headers={"WWW-Authenticate": WWW_AUTHENTICATE})

    client = database.get_client_by_token_hash(token_hash)
    if client is None:
        # A client lookup that failed *inside* the store is a StoreError and is
        # mapped to 503 by the generic handler; reaching here means "no such
        # token".
        raise ApiError("unauthorized", headers={"WWW-Authenticate": WWW_AUTHENTICATE})

    stored_hash = client.get("token_hash")
    if not isinstance(stored_hash, str) or not hmac.compare_digest(stored_hash, token_hash):
        # Defensive: the lookup is by hash, so a mismatch means the row changed
        # between the read and now (token rotation during the request).
        raise ApiError("unauthorized", headers={"WWW-Authenticate": WWW_AUTHENTICATE})

    if not client.get("enabled"):
        raise ApiError("forbidden")

    client_id = client.get("id")
    if not isinstance(client_id, str) or not client_id:
        raise ApiError("internal_error")

    request.state.client_id = client_id
    return client


def require_client(request: Request) -> dict[str, object]:
    """FastAPI dependency: authenticate ``request`` or raise 401/403.

    Used instead of per-route header parameters so that the authentication
    result (and its failure modes) cannot drift between endpoints.
    """
    return authenticate(request, getattr(request.app.state, "database", None))


def client_id_of(request: Request) -> str:
    """Owner scope for the current request.

    Raises ``401`` when authentication did not run, so a route can never
    accidentally execute unscoped.
    """
    client_id = getattr(request.state, "client_id", None)
    if not isinstance(client_id, str) or not client_id:
        raise ApiError("unauthorized", headers={"WWW-Authenticate": WWW_AUTHENTICATE})
    return client_id


def request_id_of(request: Request) -> str:
    """Request id bound by the middleware (auth never invents a second one)."""
    value = getattr(request.state, "request_id", None)
    return value if isinstance(value, str) and value else "req_unassigned"
