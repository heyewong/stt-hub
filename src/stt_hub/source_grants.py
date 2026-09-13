"""Short-lived, refreshable source authorizations (J5, protocol-v1 section 7 / C04).

The Server never puts a source locator, a presigned URL, a private path or a
credential into the broker message, a log line or the database. A Worker that
needs the media asks ``POST /internal/v1/attempts/{attempt_id}/source`` (with its
own Worker credential) and receives a **short-lived authorization document**:

* ``upload``/``url`` sources (bytes already durable in the Server's storage):
  an opaque ``source_content`` URL on this same Server plus a signed
  ``grant`` token bound to ``(job_id, attempt_id, source_type, expiry)``. The
  token is what the byte-serving route verifies - the Worker does not present
  its long-lived Worker bearer token for the media fetch, and the grant is valid
  only for the one attempt it was issued for.
* ``garage`` sources: a short-lived presigned object URL (``stt_hub.s3_presign``)
  that the Worker fetches with object-store-minimal permissions. The Server, not
  the Worker, holds the Garage credential.

Design rules that the tests assert:

* the grant is **signed, not stored**: nothing about it is written to SQLite, the
  outbox or a log; a Server restart simply invalidates outstanding grants and the
  Worker refreshes (that is the documented recovery path);
* the grant is **short-lived**: ``STT_HUB_SOURCE_GRANT_TTL_SECONDS`` bounds it, and
  the byte-serving route refuses an expired token with the internal
  ``source_unavailable``;
* the token is bound to the attempt, so a stale attempt's grant cannot be used to
  read another attempt's source;
* the signing key is derived from a configured secret; with no secret configured
  the Server issues no grant at all (fail closed), and the Worker reports a
  permanent ``source_unavailable`` instead of reading a source it was not
  authorized for.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

__all__ = [
    "SOURCE_CONTENT_PATH",
    "SourceGrantError",
    "SourceGrantIssuer",
    "SourceGrant",
]

#: Route (relative to the internal base path) that serves ``upload``/``url``
#: source bytes for one authorized attempt. Never part of public v1.
SOURCE_CONTENT_PATH = "/attempts/{attempt_id}/source-content"

#: Domain separation for the signing key, so the same configured secret can never
#: be reused for two different cryptographic purposes.
_KEY_DOMAIN = b"stt-hub/source-grant/v1"

#: Grant token version prefix. A future format change bumps this and old tokens
#: become invalid rather than ambiguously parsed.
_TOKEN_PREFIX = "sg1"


class SourceGrantError(Exception):
    """The source authorization is absent, malformed, expired or forged."""


@dataclass(frozen=True)
class SourceGrant:
    """The verified facts behind one source-content request."""

    job_id: str
    attempt_id: str
    source_type: str
    expires_at: datetime


def _b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64decode(value: str) -> bytes:
    padding = "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(value + padding)


class SourceGrantIssuer:
    """Issue and verify signed, short-lived source grants.

    The issuer holds one derived key and no state: the same object can serve
    requests for the whole process lifetime, and a restart with the same
    configured secret keeps verifying previously issued tokens until they expire
    (which is a property, not a requirement - the Worker refreshes on refusal).
    """

    def __init__(self, secret: str | bytes | None) -> None:
        if isinstance(secret, str):
            raw = secret.encode("utf-8")
        elif isinstance(secret, (bytes, bytearray)):
            raw = bytes(secret)
        else:
            raw = b""
        # A short/absent secret means "this deployment cannot authorize a source
        # fetch": the issuer still exists (so the route's shape does not depend
        # on configuration) but every ``issue`` returns ``None``.
        self._key = hashlib.sha256(_KEY_DOMAIN + raw).digest() if len(raw) >= 16 else b""
        self.configured = bool(self._key)

    @classmethod
    def from_settings(cls, settings: Any) -> "SourceGrantIssuer":
        """Build from the Server's configured source-grant secret.

        ``STT_HUB_SOURCE_GRANT_SECRET`` is the primary source. When it is unset
        the Worker token is used (it is already a Server-known secret that never
        leaves the Server/Worker pair); when neither is configured the issuer is
        unconfigured and issues nothing.
        """
        secret = getattr(settings, "source_grant_secret", None) or getattr(
            settings, "worker_token", None
        )
        return cls(secret)

    # -- issuing ------------------------------------------------------------ #

    def issue(
        self,
        *,
        job_id: str,
        attempt_id: str,
        source_type: str,
        ttl_seconds: float,
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        """A grant document, or ``None`` when no signing secret is configured."""
        if not self._key:
            return None
        moment = now or datetime.now(timezone.utc)
        expires = moment + timedelta(seconds=max(1.0, float(ttl_seconds)))
        payload = {
            "v": _TOKEN_PREFIX,
            "job": job_id,
            "att": attempt_id,
            "src": source_type,
            "exp": int(expires.timestamp()),
            "nonce": secrets.token_hex(8),
        }
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        signature = hmac.new(self._key, body, hashlib.sha256).digest()
        token = f"{_TOKEN_PREFIX}.{_b64encode(body)}.{_b64encode(signature)}"
        return {
            "token": token,
            "expires_at": expires.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

    # -- verifying ---------------------------------------------------------- #

    def verify(
        self,
        token: Any,
        *,
        attempt_id: str,
        now: datetime | None = None,
    ) -> SourceGrant:
        """Verify ``token`` for ``attempt_id``; raise on any problem.

        The comparison is constant-time and the token is not echoed in the
        error: a refusal names a fixed reason, never the presented value.
        """
        if not self._key:
            raise SourceGrantError("no signing secret is configured")
        if not isinstance(token, str) or token.count(".") != 2:
            raise SourceGrantError("malformed source grant")
        prefix, encoded_body, encoded_signature = token.split(".")
        if prefix != _TOKEN_PREFIX:
            raise SourceGrantError("unsupported source grant version")
        try:
            body = _b64decode(encoded_body)
            signature = _b64decode(encoded_signature)
        except (ValueError, TypeError) as exc:
            raise SourceGrantError("malformed source grant") from exc
        expected = hmac.new(self._key, body, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected):
            raise SourceGrantError("source grant signature does not verify")
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:  # pragma: no cover - signed
            raise SourceGrantError("malformed source grant") from exc
        if not isinstance(payload, dict):
            raise SourceGrantError("malformed source grant")
        if payload.get("att") != attempt_id:
            raise SourceGrantError("source grant is bound to another attempt")
        moment = now or datetime.now(timezone.utc)
        try:
            expires = datetime.fromtimestamp(int(payload.get("exp", 0)), tz=timezone.utc)
        except (TypeError, ValueError, OverflowError) as exc:
            raise SourceGrantError("malformed source grant") from exc
        if expires <= moment:
            raise SourceGrantError("source grant has expired")
        job_id = payload.get("job")
        source_type = payload.get("src")
        if not isinstance(job_id, str) or not isinstance(source_type, str):
            raise SourceGrantError("malformed source grant")
        return SourceGrant(
            job_id=job_id,
            attempt_id=attempt_id,
            source_type=source_type,
            expires_at=expires,
        )
