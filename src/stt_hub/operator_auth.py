"""Operator authentication and scope separation for the read-only panel (J7).

The panel is a **third principal**, and the whole point of this module is that
the three principals cannot be substituted for one another:

* a **client** token authenticates the public API and owns exactly its own Jobs
  (``server/auth.py`` resolves it against ``clients.token_hash``);
* a **Worker** token authenticates ``/internal/v1`` (``internal_api``, protocol
  v1 section 3);
* an **operator** token authenticates ``/operator`` - reads only.

Three refusal rules implement that separation, and each one is a test:

1. **Fail closed when nothing is configured.** ``Settings.operator_token`` is
   ``None`` by default, and ``None`` means "this deployment has no operator
   surface at all": every request answers ``401``. There is no "no credential
   configured, therefore allow" branch anywhere. A *blank* value never reaches
   this module - ``config._optional_secret`` refuses it at start-up, so "the
   deployment wrote ``STT_HUB_OPERATOR_TOKEN=``" is a configuration error rather
   than a silently disabled panel.
2. **A client credential is not an operator credential.** The presented hash is
   checked against the operator hash first, and only then against
   ``clients.token_hash``. A client token that is not *also* the configured
   operator token gets ``403 forbidden`` - the credential is valid, the
   principal is not allowed here. The order matters in the other direction too:
   the operator token is never looked up in ``clients``, so an operator bearer
   can never act as a client.
3. **The Worker credential is not an operator credential.** ``worker_token`` is
   compared and rejected explicitly, so the failure is a named, tested refusal
   rather than "some 401".

Two properties of the secrets themselves:

* the presented token is hashed **immediately** and only the digest is compared
  (``hmac.compare_digest``), exactly like the client path;
* the configured token is kept as a digest on the authenticator, never as
  plaintext, so a stray ``repr`` of this object cannot disclose it.

Nothing here writes: an operator request performs no store write, no broker
call and no Job state change.
"""

from __future__ import annotations

import hashlib
import hmac
from typing import Any

from fastapi import Request

from stt_hub.server.auth import MAX_TOKEN_CHARS, hash_token
from stt_hub.server.errors import ApiError

__all__ = [
    "OPERATOR_REALM",
    "OPERATOR_CHALLENGE",
    "OperatorAuthenticator",
    "authenticate_operator",
    "install_operator_authenticator",
    "operator_authenticator",
]

#: Realm string for the operator surface. Deliberately different from the client
#: realm (``stt-hub``) so a 401 from the panel never looks like a 401 from the
#: public API: the two credentials are not interchangeable and the challenge
#: says so.
OPERATOR_REALM = "stt-hub-operator"

OPERATOR_CHALLENGE = f'Bearer realm="{OPERATOR_REALM}"'

#: The single ``request.state`` attribute that records "this request was
#: authenticated as the operator". Read by nothing else; kept so a log line or a
#: test can distinguish the two principals without re-authenticating.
_OPERATOR_STATE_FLAG = "operator_authenticated"


class OperatorAuthenticator:
    """Resolve the operator bearer credential for one application.

    Built once per application (``create_app``) from :class:`Settings`, so two
    applications in one test process with different operator credentials cannot
    leak into each other. The token is stored as a **sha256 digest**; the
    plaintext is not retained.
    """

    __slots__ = ("_operator_hash", "_worker_hash")

    def __init__(self, operator_token: str | None, *, worker_token: str | None = None) -> None:
        # ``None``/blank = no operator surface. The hash stays ``None`` and every
        # request is refused; there is no default credential.
        self._operator_hash = (
            hash_token(operator_token)
            if isinstance(operator_token, str) and operator_token.strip()
            else None
        )
        self._worker_hash = (
            hash_token(worker_token)
            if isinstance(worker_token, str) and worker_token.strip()
            else None
        )

    @classmethod
    def from_settings(cls, settings: Any) -> "OperatorAuthenticator":
        return cls(
            getattr(settings, "operator_token", None),
            worker_token=getattr(settings, "worker_token", None),
        )

    @property
    def enabled(self) -> bool:
        """Whether an operator credential is configured at all."""
        return self._operator_hash is not None

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        # Never the token, not even a fingerprint: this object is built from the
        # plaintext and a repr must not become the second place it appears.
        return f"OperatorAuthenticator(enabled={self.enabled})"

    # -- the one decision --------------------------------------------------- #

    def authorize(self, authorization: str | None, database: Any = None) -> str:
        """Return the operator principal name, or raise :class:`ApiError`.

        ``"operator"`` on success. ``401`` when no credential was presented, the
        header is malformed, no operator credential is configured, or the hash
        does not match anything. ``403`` when the credential *is* a known client
        or the Worker - a valid principal reaching the wrong surface.
        """
        if self._operator_hash is None:
            # Fail closed. Also the reason the "missing credential" and
            # "unconfigured panel" cases produce the same answer: an
            # unconfigured panel is not a public one.
            raise ApiError("unauthorized", headers={"WWW-Authenticate": OPERATOR_CHALLENGE})

        presented = _hash_presented(authorization)
        if presented is None:
            raise ApiError("unauthorized", headers={"WWW-Authenticate": OPERATOR_CHALLENGE})

        if hmac.compare_digest(self._operator_hash, presented):
            return "operator"

        # The credential does not name the operator. Say *which* wrong surface it
        # belongs to (403, a valid principal that is not allowed here) instead of
        # collapsing everything into 401 - that distinction is what makes a
        # misconfigured probe diagnosable without ever echoing the value.
        if self._worker_hash is not None and hmac.compare_digest(self._worker_hash, presented):
            raise ApiError("forbidden")
        if database is not None:
            try:
                client = database.get_client_by_token_hash(presented)
            except Exception:  # pragma: no cover - store failure keeps the refusal
                client = None
            if client is not None:
                raise ApiError("forbidden")
        raise ApiError("unauthorized", headers={"WWW-Authenticate": OPERATOR_CHALLENGE})


def _hash_presented(authorization: Any) -> str | None:
    """Hash a presented ``Authorization`` header, or ``None`` when unusable.

    The token is hashed on the spot and never stored in a local that could reach
    a log line. Mirrors ``server/auth.resolve_token_hash``; kept here so the
    operator surface has exactly one credential parser of its own.
    """
    if not authorization or not isinstance(authorization, str):
        return None
    scheme, separator, credentials = authorization.partition(" ")
    if not separator or scheme.lower() != "bearer":
        return None
    token = credentials.strip()
    if not token or len(token) > MAX_TOKEN_CHARS:
        return None
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# Per-application binding
# --------------------------------------------------------------------------- #


def install_operator_authenticator(app: Any, authenticator: OperatorAuthenticator) -> None:
    """Bind one authenticator to one application object."""
    app.state.operator_authenticator = authenticator


def operator_authenticator(request: Request) -> OperatorAuthenticator:
    """The authenticator bound to ``request``'s application (fail closed)."""
    authenticator = getattr(request.app.state, "operator_authenticator", None)
    if not isinstance(authenticator, OperatorAuthenticator):
        # Defensive: a request that somehow reached an operator route without the
        # authenticator installed is refused, not served.
        raise ApiError("unauthorized", headers={"WWW-Authenticate": OPERATOR_CHALLENGE})
    return authenticator


def authenticate_operator(request: Request) -> dict[str, Any]:
    """FastAPI dependency: authenticate the request as the operator.

    Returns a small principal document (never a token). Records
    ``request.state.client_id = None`` so the shared request-logging middleware
    cannot attribute an operator request to a client, and sets
    ``request.state.operator = True`` for tests and log correlation.
    """
    authenticator = operator_authenticator(request)
    database = getattr(request.app.state, "database", None)
    principal = authenticator.authorize(request.headers.get("authorization"), database)
    request.state.client_id = None
    setattr(request.state, _OPERATOR_STATE_FLAG, True)
    return {"principal": principal}
