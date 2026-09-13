"""The Worker's client for the internal HTTP v1 surface (J4 / protocol-v1 §3).

Design rules that matter:

* **One place knows the wire.** Every request carries ``X-Worker-Id``,
  ``Authorization: Bearer <token>`` and ``X-Protocol-Version: 1``; the token is
  held in a ``repr=False`` field and is never logged, echoed in an error or
  written anywhere.
* **HTTP status is data, not an exception.** A 4xx/5xx answer is returned as an
  :class:`InternalResponse` carrying the internal error code, the Job/command
  state and the action hints the harness's ACK/NAK decision needs. Only a
  *transport* failure (connection refused, timeout, DNS) raises
  :class:`InternalTransportError`, because that has a different correct response:
  NAK with a delay, never ACK (protocol-v1 section 6).
* **No response body is ever logged.** A body may contain a result or a grant;
  the safe fields the harness logs are ids, states, counts and the error code.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Protocol

import httpx

from stt_hub.server.internal_api import (
    INTERNAL_BASE,
    PROTOCOL_VERSION,
    PROTOCOL_VERSION_HEADER,
    WORKER_ID_HEADER,
)

__all__ = [
    "InternalTransportError",
    "InternalResponse",
    "InternalClient",
    "HttpInternalClient",
]

#: Fields of an internal response body that are safe to keep and compare. The
#: client exposes them as attributes; anything else stays inside ``body`` for the
#: caller that knows what it asked for (a result, a source grant).
_SAFE_STATE_KEYS = ("job_state", "command_state", "action", "retryable", "status")


class InternalTransportError(RuntimeError):
    """The Server could not be reached, or answered past the timeout.

    Deliberately not an ``httpx`` exception: the harness must treat it as a
    transient condition (NAK + delay) and no handler above needs to know the
    transport library. The message carries the failure *class* only.
    """

    def __init__(self, reason: str) -> None:
        self.reason = str(reason)
        super().__init__(f"internal transport failure: {self.reason}")


@dataclass(frozen=True)
class InternalResponse:
    """One internal HTTP answer, success or refusal."""

    status: int
    body: Mapping[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return 200 <= int(self.status) < 300

    @property
    def error(self) -> Mapping[str, Any]:
        value = self.body.get("error")
        return value if isinstance(value, Mapping) else {}

    @property
    def code(self) -> str | None:
        """The internal error code, or ``None`` for a 2xx answer."""
        code = self.error.get("code")
        return str(code) if isinstance(code, str) else None

    @property
    def action(self) -> str | None:
        action = self.body.get("action")
        return str(action) if isinstance(action, str) else None

    @property
    def job_state(self) -> str | None:
        value = self.body.get("job_state")
        return str(value) if isinstance(value, str) else None

    @property
    def command_state(self) -> str | None:
        value = self.body.get("command_state")
        return str(value) if isinstance(value, str) else None

    @property
    def job_terminal(self) -> bool:
        return self.job_state in {"completed", "failed", "cancelled"}

    @property
    def command_terminal(self) -> bool:
        return self.command_state in {"satisfied", "failed", "cancelled", "exhausted"}

    @property
    def retryable(self) -> bool:
        value = self.body.get("retryable", self.error.get("retryable", False))
        return bool(value)

    def safe_summary(self) -> dict[str, Any]:
        """Only the fields a log line or a metric label may carry."""
        summary: dict[str, Any] = {"status": int(self.status)}
        if self.code is not None:
            summary["code"] = self.code
        for key in _SAFE_STATE_KEYS:
            value = self.body.get(key)
            if isinstance(value, (str, bool, int)):
                summary[key] = value
        return summary


class InternalClient(Protocol):
    """The internal surface as the harness uses it."""

    async def begin(
        self,
        *,
        command_id: str,
        job_id: str,
        incarnation: str,
        start_request_id: str,
        capabilities: Mapping[str, Any],
        broker: Mapping[str, Any],
    ) -> InternalResponse: ...

    async def source(self, attempt_id: str) -> InternalResponse: ...

    async def fetch_source(
        self, attempt_id: str, source: Mapping[str, Any]
    ) -> bytes | None: ...

    async def progress(self, attempt_id: str, progress: float) -> InternalResponse: ...

    async def upload_result(self, attempt_id: str, payload: bytes) -> InternalResponse: ...

    async def complete(
        self,
        attempt_id: str,
        *,
        result: Mapping[str, Any] | None = None,
        artifact: Mapping[str, Any] | None = None,
    ) -> InternalResponse: ...

    async def fail(self, attempt_id: str, *, error_class: str, message: str = "") -> InternalResponse: ...

    async def status(self, *, phase: str, incarnation: str, capabilities: Mapping[str, Any], **extra: Any) -> InternalResponse: ...

    async def command(self, command_id: str) -> InternalResponse: ...

    async def aclose(self) -> None: ...


class HttpInternalClient:
    """``httpx`` implementation of :class:`InternalClient`."""

    def __init__(
        self,
        *,
        base_url: str,
        worker_id: str,
        worker_token: str,
        timeout_seconds: float = 10.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = str(base_url).rstrip("/")
        self._worker_id = str(worker_id)
        self._worker_token = str(worker_token)
        self._timeout = float(timeout_seconds)
        self._client = client
        self._owned = client is None

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        # Never render the credential, and never render the base URL (a URL can
        # carry userinfo in a misconfigured deployment).
        return (
            f"HttpInternalClient(worker_id={self._worker_id!r}, "
            f"base_url={'configured' if self._base_url else None!r}, "
            f"token={'configured' if self._worker_token else None!r})"
        )

    # -- plumbing ----------------------------------------------------------- #

    def _headers(self, extra: Mapping[str, str] | None = None) -> dict[str, str]:
        headers = {
            WORKER_ID_HEADER: self._worker_id,
            "Authorization": f"Bearer {self._worker_token}",
            PROTOCOL_VERSION_HEADER: PROTOCOL_VERSION,
        }
        if extra:
            headers.update(extra)
        return headers

    def _client_for(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=self._timeout,
                # No redirects: an internal call that redirects is a
                # misconfiguration, and following it would move the Worker's
                # credential to another origin.
                follow_redirects=False,
                # Never honour ``HTTP_PROXY``/``ALL_PROXY`` for the internal
                # surface: the Server is a private/loopback address, and sending
                # a Worker request through an environment proxy would hand it the
                # Worker's bearer token. An operator who really needs a proxy
                # configures it explicitly.
                trust_env=False,
            )
        return self._client

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Mapping[str, Any] | None = None,
        content: bytes | None = None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> InternalResponse:
        client = self._client_for()
        try:
            response = await client.request(
                method,
                f"{INTERNAL_BASE}{path}",
                json=dict(json_body) if json_body is not None else None,
                content=content,
                headers=self._headers(extra_headers),
            )
        except httpx.HTTPError as exc:
            # Only the exception *class* travels: an httpx message can contain
            # the target URL.
            raise InternalTransportError(type(exc).__name__) from exc
        try:
            body = response.json()
        except ValueError:
            body = {}
        if not isinstance(body, Mapping):
            body = {}
        return InternalResponse(status=int(response.status_code), body=body)

    @staticmethod
    def _with_protocol(body: Mapping[str, Any]) -> dict[str, Any]:
        payload = {"protocol_version": PROTOCOL_VERSION}
        payload.update(body)
        return payload

    # -- the surface -------------------------------------------------------- #

    async def begin(
        self,
        *,
        command_id: str,
        job_id: str,
        incarnation: str,
        start_request_id: str,
        capabilities: Mapping[str, Any],
        broker: Mapping[str, Any],
    ) -> InternalResponse:
        return await self._request(
            "POST",
            "/attempts/begin",
            json_body=self._with_protocol(
                {
                    "command_id": command_id,
                    "job_id": job_id,
                    "worker_id": self._worker_id,
                    "incarnation": incarnation,
                    "start_request_id": start_request_id,
                    "capabilities": dict(capabilities),
                    "broker": dict(broker),
                }
            ),
        )

    async def source(self, attempt_id: str) -> InternalResponse:
        return await self._request(
            "POST",
            f"/attempts/{attempt_id}/source",
            json_body=self._with_protocol({"attempt_id": attempt_id}),
        )

    async def fetch_source(self, attempt_id: str, source: Mapping[str, Any]) -> bytes | None:
        """Fetch the media bytes a source authorization points at (J5).

        Two shapes, exactly the two the Server issues (protocol-v1 section 7):

        * ``content_url`` - a same-origin, short-lived grant: the Worker presents
          the grant token (``SourceGrant <token>``) and the Server streams the
          bytes. The Worker's long-lived Worker bearer token is **not** used for
          the media fetch.
        * ``presigned_url`` - a Garage object URL the Server signed; the Worker
          fetches it directly with object-store-minimal permissions.

        Returns ``None`` for anything unusable (no URL, a non-2xx answer, a
        transport error). The caller turns that into the documented source
        refresh / permanent ``source_unavailable`` path; no URL or grant value is
        ever logged, and a redirect is not followed (it would move the grant to
        another origin).
        """
        authorization = source.get("authorization")
        token = authorization.get("token") if isinstance(authorization, Mapping) else None
        headers: dict[str, str] = {}
        url: Any = None
        if isinstance(source.get("presigned_url"), str) and source["presigned_url"]:
            url = source["presigned_url"]
        elif isinstance(source.get("content_url"), str) and source["content_url"]:
            url = f"{self._base_url}{INTERNAL_BASE}{source['content_url']}"
            if not isinstance(token, str) or not token:
                return None
            headers["Authorization"] = f"SourceGrant {token}"
        if not url:
            return None
        client = self._client_for()
        try:
            response = await client.request("POST", url, headers=headers)
        except httpx.HTTPError as exc:
            raise InternalTransportError(type(exc).__name__) from exc
        if int(response.status_code) != 200:
            return None
        return bytes(response.content)

    async def progress(self, attempt_id: str, progress: float) -> InternalResponse:
        return await self._request(
            "POST",
            f"/attempts/{attempt_id}/progress",
            json_body=self._with_protocol({"progress": float(progress)}),
        )

    async def upload_result(self, attempt_id: str, payload: bytes) -> InternalResponse:
        return await self._request(
            "POST",
            f"/attempts/{attempt_id}/result-artifact",
            content=bytes(payload),
            extra_headers={"Content-Type": "application/json"},
        )

    async def complete(
        self,
        attempt_id: str,
        *,
        result: Mapping[str, Any] | None = None,
        artifact: Mapping[str, Any] | None = None,
    ) -> InternalResponse:
        if (result is None) == (artifact is None):
            raise ValueError("provide exactly one of result / artifact")
        body: dict[str, Any] = {}
        if result is not None:
            body["result"] = dict(result)
        if artifact is not None:
            body["artifact"] = dict(artifact)
        return await self._request(
            "POST",
            f"/attempts/{attempt_id}/complete",
            json_body=self._with_protocol(body),
        )

    async def fail(self, attempt_id: str, *, error_class: str, message: str = "") -> InternalResponse:
        return await self._request(
            "POST",
            f"/attempts/{attempt_id}/fail",
            json_body=self._with_protocol({"error_class": error_class, "message": message}),
        )

    async def status(
        self,
        *,
        phase: str,
        incarnation: str,
        capabilities: Mapping[str, Any],
        **extra: Any,
    ) -> InternalResponse:
        body: dict[str, Any] = {
            "worker_id": self._worker_id,
            "incarnation": incarnation,
            "phase": phase,
            "capabilities": dict(capabilities),
        }
        body.update(extra)
        return await self._request(
            "POST",
            "/worker/status",
            json_body=self._with_protocol(body),
        )

    async def command(self, command_id: str) -> InternalResponse:
        return await self._request("GET", f"/commands/{command_id}")

    async def aclose(self) -> None:
        if self._owned and self._client is not None:
            await self._client.aclose()
            self._client = None
