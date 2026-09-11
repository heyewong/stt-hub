"""Nyralei upstream HTTP client (WP4, PRD section 7).

This is the facade's **only** path to the execution plane. It speaks exactly
three operations - submit, status, result - plus an explicitly unsupported
``cancel``, and it never touches the store, the dispatcher or the public API.

The load-bearing responsibility of this module is **error classification**
(A09). The facade's recovery rules are asymmetric:

* a submit that provably never left this process may be retried automatically;
* a submit that may have been received must **never** be retried automatically,
  because the upstream gives no idempotency key and a retry can start a second
  GPU inference (PRD section 7: at-least-once, never "exactly once");
* an answer that arrived but says "not now" (5xx/429) is a scheduling problem,
  not a validation failure, and must not be mistaken for either of the above.

So the exception hierarchy is the contract, and it is deliberately *total*:
every failure of :meth:`NyraleiClient.submit` is one of exactly five classes,
each with a different safe action behind it:

===============================  ===============================================
exception                        meaning / safe action
===============================  ===============================================
``NyraleiNotSentError``          provably never transmitted (DNS failure,
                                 connect refused, connect timeout, or a local
                                 serialization/setup failure): a submit retry is
                                 safe
``NyraleiUncertainError``        possibly delivered, no usable response (read
                                 timeout, reset after send, protocol error,
                                 interrupted write): reconcile, never re-submit
``NyraleiRejectedError``         an explicit 4xx validation refusal: a bug or a
                                 permanently bad request, never retried
``NyraleiUnavailableError``      a response *was* received but the upstream
                                 cannot serve now (429/5xx): retry later, and
                                 never classify as "not sent"
``NyraleiProtocolError``         a 2xx whose body does not satisfy the pinned
                                 contract: the request may have been accepted,
                                 so this is uncertainty, not a client error
===============================  ===============================================

Two structural guarantees hold for every method here:

1. **No secret ever leaves through a message.** Exception messages are built
   from a fixed vocabulary plus, at most, an integer status code. The token, the
   base URL, the upstream host, response bodies, audio URLs and file paths are
   never interpolated - not even truncated. The same applies to logging: the
   client logs nothing at all, so there is no code path in this module that can
   put a header in a log line (A15).
2. **No redirect is ever followed.** ``follow_redirects=False`` is set both on
   the client and on every individual request, so an injected client cannot
   re-enable it and bounce an authenticated request to another host.

Timeouts are explicit (connect and read separately, from ``Settings``), and a
request built by this module always carries both credential headers. The pinned
upstream accepts ``Authorization: Bearer``/``X-API-Key``; sending both is the
PoC-verified form, and both are always sent so no code path can accidentally
omit one.

``correlation_id`` is passed upward as ``X-Correlation-ID`` purely so an
operator can join a facade log line to an upstream one. It is **not** an
idempotency key, it is not persisted upstream, and nothing in the facade may
treat a repeated value as deduplication: the upstream has no idempotency
mechanism at the pinned commit.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import quote, urlsplit

from stt_hub.nyralei_models import (
    ACCEPTED_STATUS,
    ASYNC_FORM_FIELD,
    AUDIO_URL_FORM_FIELD,
    FILE_FORM_FIELD,
    RESULT_PATH_TEMPLATE,
    RESULT_TOP_LEVEL_KEYS,
    STATUS_PATH_TEMPLATE,
    SUBMIT_PATH,
    VERBOSE_JSON,
    StatusObservation,
    SubmitAccepted,
)

__all__ = [
    "CANCEL_SUPPORTED",
    "CANCEL_UNSUPPORTED_REASON",
    "DEFAULT_CONNECT_TIMEOUT",
    "DEFAULT_READ_TIMEOUT",
    "REACHABILITY_TIMEOUT",
    "NyraleiError",
    "NyraleiNotSentError",
    "NyraleiUncertainError",
    "NyraleiRejectedError",
    "NyraleiUnavailableError",
    "NyraleiProtocolError",
    "NyraleiCancelUnsupportedError",
    "NyraleiClient",
]


# --------------------------------------------------------------------------- #
# Cancel capability (pinned, not probed)
# --------------------------------------------------------------------------- #

#: The pinned upstream exposes **no** cancel endpoint, so the facade must not
#: call one. Evidence: ``docs/evidence/m1/wp0.md``, capability table row
#: "cancel" - "pinned commit **没有** cancel endpoint（全部路由中无 cancel）",
#: corroborated by ``tests/contracts/fixtures/nyralei_status_lifecycle.json``
#: (``"cancel": {"supported": false, "routes": []}``) and asserted by
#: ``tests/contracts/test_nyralei_contract.py::test_pinned_upstream_has_no_cancel_endpoint``.
#:
#: This constant is the whole capability record. It is never recomputed, never
#: probed at runtime and never sent as a request: a capability change requires a
#: new pin with new dated evidence (WP0's rule), because a runtime probe would
#: mean an unknown-version upstream could change facade behaviour by accident.
CANCEL_SUPPORTED = False

#: Human-readable reason carried by :class:`NyraleiCancelUnsupportedError`.
#: Contains no host, path or credential - only the capability statement.
CANCEL_UNSUPPORTED_REASON = (
    "the pinned Nyralei commit exposes no cancel endpoint; "
    "processing cancellation is local best-effort in the facade"
)


# --------------------------------------------------------------------------- #
# Timeouts
# --------------------------------------------------------------------------- #

#: Default connect timeout in seconds. Small on purpose: a submit is an
#: interactive operation and a TCP/TLS handshake that cannot complete in five
#: seconds is a "not sent" answer the dispatcher can act on.
DEFAULT_CONNECT_TIMEOUT = 5.0

#: Default read timeout in seconds. Generous relative to connect, because the
#: upstream waits for its own worker; a read timeout is *uncertainty*, so it
#: should be reached only when something is genuinely wrong.
DEFAULT_READ_TIMEOUT = 30.0

#: Timeout used by :meth:`NyraleiClient.check_reachable`. Short by design: it
#: runs on ``/readyz``, which must answer quickly even when the upstream is dark.
REACHABILITY_TIMEOUT = 2.0

#: Credential headers. The header *names* are public and safe to name in code;
#: their values never leave the request.
AUTHORIZATION_HEADER = "Authorization"
API_KEY_HEADER = "X-API-Key"

#: Correlation header. Association only - never an idempotency promise.
CORRELATION_HEADER = "X-Correlation-ID"

#: Maximum accepted correlation id length. Bounded so a client cannot push an
#: unbounded header through the facade.
MAX_CORRELATION_ID_CHARS = 128

#: Response bodies are bounded. A status/result body is a small JSON document;
#: anything larger is a misbehaving upstream and must not be buffered.
MAX_RESPONSE_BYTES = 8 * 1024 * 1024

#: Characters allowed in a request id before it is used to build a URL path.
#: The upstream ids are opaque but path-safe; anything else is refused as a
#: protocol error rather than percent-encoded into a surprising URL.
_SAFE_REQUEST_ID = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._~-"
)
MAX_REQUEST_ID_CHARS = 200

#: Field name of the empty multipart part that selects multipart encoding for an
#: ``audio_url`` submission. It is not a source field, it carries no content, and
#: the upstream never reads it: its only job is to make httpx emit
#: ``multipart/form-data`` (see :meth:`NyraleiClient.submit`). The leading
#: underscore keeps it out of the real field namespace.
_MULTIPART_SELECTOR = "_multipart"


# --------------------------------------------------------------------------- #
# Exceptions
# --------------------------------------------------------------------------- #
#
# Every class below takes a pre-built safe message and never formats one from an
# upstream object. ``_reason`` is a fixed identifier from this module's
# vocabulary; callers may log it, and it cannot carry upstream text.


class NyraleiError(Exception):
    """Base class for every upstream failure the facade classifies.

    Carries only two machine-readable attributes: a fixed ``reason`` token and,
    when a response was actually received, its ``status_code``. Neither can
    contain a secret. The exception *message* is a safe summary.
    """

    #: Fixed token naming the failure mode (never derived from upstream text).
    reason: str = "upstream_error"

    def __init__(
        self, message: str, *, reason: str | None = None, status_code: int | None = None
    ) -> None:
        super().__init__(message)
        if reason is not None:
            self.reason = reason
        self.status_code = status_code

    @property
    def request_was_sent(self) -> bool:
        """Whether the HTTP request may have reached the upstream.

        The single question the recovery rules turn on. It is ``False`` only
        where non-transmission is *proven*; ``None`` means "unknown", which the
        subclasses resolve conservatively (``True``).
        """
        return True


class NyraleiNotSentError(NyraleiError):
    """The request provably never left this process.

    Only connection-establishment failures qualify: DNS resolution failure,
    connection refused, connect timeout, and local failures that happen before
    any byte can be written (building the multipart body, opening the file).

    This is the **only** upstream exception that permits an automatic re-submit
    (PRD section 7: "只有能证明 HTTP 请求尚未发送... 时才允许再次 submit"). It
    therefore has to be conservative: a failure mode this module cannot prove
    happened before transmission must be routed to
    :class:`NyraleiUncertainError` instead.
    """

    reason = "not_sent"

    @property
    def request_was_sent(self) -> bool:
        return False


class NyraleiUncertainError(NyraleiError):
    """The request may have been delivered, but no usable response was obtained.

    Read timeout, a connection reset/abort after the request was written, an
    incomplete response, a response body that could not be read, and any
    transport error this module cannot attribute to the connect phase.

    A submit in this class must never be retried automatically, and a
    ``status``/``result`` 404 after one of these is **not** evidence that the
    upstream never saw the request (PRD section 7, A09).
    """

    reason = "uncertain"

    @property
    def request_was_sent(self) -> bool:
        return True


class NyraleiRejectedError(NyraleiError):
    """The upstream answered an explicit 4xx validation refusal.

    A response was received, so uncertainty does not apply, and the request was
    refused rather than accepted, so there is nothing to reconcile. Retrying the
    identical request would be refused identically: this is a facade bug or a
    permanently invalid request, and it is never automatic.
    """

    reason = "rejected"

    @property
    def request_was_sent(self) -> bool:
        return True


class NyraleiUnavailableError(NyraleiError):
    """The upstream answered, but cannot serve the request now (429 or 5xx).

    A response was received, so this is explicitly **not** a "not sent"
    condition: the request may well have been accepted before the failure, and
    the caller must reconcile rather than blind-retry. ``status_code`` is the
    upstream's code, which is safe to record (it is a number, not a body).
    """

    reason = "unavailable"

    @property
    def request_was_sent(self) -> bool:
        return True


class NyraleiProtocolError(NyraleiUncertainError):
    """A 2xx response whose body does not satisfy the pinned contract.

    A subclass of :class:`NyraleiUncertainError` on purpose, and the most
    important inheritance decision in this module: a 202 that cannot be parsed
    may still describe a request the upstream accepted and is now running. If
    this were a client error, the facade would discard the job; if it were
    "not sent", the facade would submit a second GPU job. Uncertainty is the
    only honest classification.

    Raised for: a non-JSON body, a JSON body that is not an object, a missing or
    non-string ``request_id``, a ``status`` other than ``accepted``, a missing
    or non-string ``status_url``/``result_url``, a non-2xx-but-<300 status other
    than 200/202, and an unusable/unsafe URL path in an accepted body.
    """

    reason = "protocol"


class NyraleiCancelUnsupportedError(NyraleiError):
    """``cancel`` was requested, but the pinned upstream has no such endpoint.

    Raised without any HTTP request being made: see :data:`CANCEL_SUPPORTED`.
    Not a subclass of any of the five classification classes, because it is a
    capability statement about the facade, not an observation about a request -
    nothing was sent, so no recovery rule applies.
    """

    reason = "cancel_unsupported"

    @property
    def request_was_sent(self) -> bool:
        return False


# --------------------------------------------------------------------------- #
# Client
# --------------------------------------------------------------------------- #


class NyraleiClient:
    """Blocking HTTP client for one Nyralei deployment.

    Construction is inert: no socket, no DNS lookup, no configuration probing.
    The base URL and token are read from :class:`stt_hub.config.Settings` by the
    caller (``server/app.py``), and only :meth:`check_reachable` performs I/O
    eagerly.

    All methods are **blocking** and are called from the dispatcher's worker
    thread, never from the event loop. A client built without an injected
    ``transport`` owns one :class:`httpx.Client`, shared across calls so
    connections are pooled; :meth:`close` releases it and is idempotent.

    ``transport`` is the test seam (``httpx.MockTransport`` or a custom
    transport). It is applied to the owned client only; an injected ``client``
    is used exactly as given.
    """

    def __init__(
        self,
        base_url: str,
        token: str | None,
        version: str | None = None,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        transport: Any = None,
        *,
        client: Any = None,
    ) -> None:
        if not isinstance(base_url, str) or not base_url.strip():
            # The message names the field, never the value: a base URL can carry
            # a host, a port and (after a typo) credentials.
            raise ValueError("base_url must be a non-empty string")
        self._base_url = base_url.strip().rstrip("/")
        self._token = token if isinstance(token, str) and token else None
        self._version = version if isinstance(version, str) and version else None
        self._connect_timeout = _positive_float(connect_timeout, "connect_timeout")
        self._read_timeout = _positive_float(read_timeout, "read_timeout")
        self._transport = transport
        self._client = client
        self._owned_client: Any = None
        #: Upstream-supplied relative paths recorded for a request id, keyed by
        #: ``(request_id, "status"|"result")``. Empty until ``record_path`` is
        #: used; see :meth:`_resolve_path`.
        self._paths: dict[tuple[str, str], str] = {}

    # -- introspection (safe: no host, no token) ---------------------------- #

    @property
    def version(self) -> str | None:
        """Configured upstream version pin, if any (``STT_HUB_NYRALEI_VERSION``).

        Exposed because the dispatcher records it with a submitted job. It is a
        version string such as a commit sha or image tag, not a credential.
        """
        return self._version

    @property
    def has_token(self) -> bool:
        """Whether a token is configured. A boolean, never the value."""
        return self._token is not None

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        return (
            f"NyraleiClient(configured={bool(self._base_url)}, "
            f"token={'set' if self._token else 'unset'}, "
            f"version={'set' if self._version else 'unset'})"
        )

    # -- lifecycle ---------------------------------------------------------- #

    def close(self) -> None:
        """Close the owned client. Idempotent; an injected client is untouched."""
        owned, self._owned_client = self._owned_client, None
        if owned is not None:
            try:
                owned.close()
            except Exception:  # pragma: no cover - best effort
                pass

    def __enter__(self) -> "NyraleiClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False

    # -- submit ------------------------------------------------------------- #

    def submit(
        self,
        *,
        audio_path: str | Path | None = None,
        audio_url: str | None = None,
        model: str,
        language: str | None = None,
        diarize: bool = False,
        min_speakers: int | None = None,
        max_speakers: int | None = None,
        correlation_id: str | None = None,
    ) -> SubmitAccepted:
        """Submit one asynchronous transcription (multipart, ``async=true``).

        Exactly one of ``audio_path`` / ``audio_url`` must be supplied. This is
        not a convenience check: the pinned upstream refuses a request with both
        or neither (HTTP 422, WP0 evidence), and the facade's own contract is
        ``400 invalid_request`` (PRD section 4). The rule is therefore enforced
        **here**, in the client, so no caller can reach the upstream with an
        ambiguous source and no caller has to remember the rule.

        ``audio_url`` is sent verbatim as the multipart ``audio_url`` string
        field (the Garage presigned passthrough, PRD section 4.2). The client
        does not validate, fetch, sign or log it: the facade already checked the
        URL it generated, and the upstream applies its own fetch policy. The URL
        is never written to a log line or an exception by this module.

        ``diarize``/``min_speakers``/``max_speakers`` are sent **only when
        meaningful** (diarization on, and speaker bounds present), so a request
        that does not ask for diarization cannot change upstream behaviour by
        carrying a stray field.

        Returns :class:`SubmitAccepted` on a well-formed 202. Every other
        outcome raises one of the five classified errors - see the module
        docstring - and never a raw ``httpx`` exception.
        """
        if (audio_path is None) == (audio_url is None):
            # Both or neither: refuse before any I/O. The message names the
            # rule, not the values.
            raise ValueError(
                "submit requires exactly one of audio_path or audio_url"
            )
        if not isinstance(model, str) or not model.strip():
            raise ValueError("model must be a non-empty string")

        data: dict[str, str] = {
            ASYNC_FORM_FIELD: "true",
            "model": model,
        }
        if language:
            data["language"] = str(language)
        if diarize:
            data["diarize"] = "true"
        if min_speakers is not None:
            data["min_speakers"] = _int_form(min_speakers, "min_speakers")
        if max_speakers is not None:
            data["max_speakers"] = _int_form(max_speakers, "max_speakers")

        if audio_url is not None:
            if not isinstance(audio_url, str) or not audio_url.strip():
                raise ValueError("audio_url must be a non-empty string")
            data[AUDIO_URL_FORM_FIELD] = audio_url
            # The request must be ``multipart/form-data`` even when the only
            # "file" part is absent: the pinned upstream declares both
            # ``file: UploadFile`` and ``audio_url: Form(...)``, and a
            # ``Form``-declared scalar is read from multipart. Passing
            # ``files=None`` would make httpx encode the body as
            # ``application/x-www-form-urlencoded`` instead - a shape the
            # upstream does not accept - so one empty file part is added purely
            # to select the multipart encoder. It is not a source field.
            files = {_MULTIPART_SELECTOR: ("", b"", "text/plain")}
        else:
            path = Path(audio_path)  # type: ignore[arg-type]
            # A missing/unreadable local file is proven-not-sent: nothing has
            # been transmitted, so the dispatcher may retry once the input is
            # there again. It is still reported as a classified error rather
            # than a bare OSError so no caller has to catch two hierarchies.
            if not _is_readable_file(path):
                raise NyraleiNotSentError(
                    "audio source is not a readable file", reason="source_unavailable"
                )
            # The local filename is **not** sent as a form field. It appears once,
            # in the file part's ``Content-Disposition: filename=`` attribute - the
            # only place the pinned contract declares it. An earlier revision also
            # assigned ``data[FILE_FORM_FIELD] = path.name``, which produced *two*
            # parts named ``file`` (a string part and the real file part) and a
            # body that no longer matched "exactly one ``file`` UploadFile part"
            # (A08). The file part alone is what selects multipart encoding, so
            # removing the scalar cannot degrade the body to urlencoded.
            files = {
                FILE_FORM_FIELD: (
                    path.name,
                    _file_bytes(path, not_sent=True),
                    "application/octet-stream",
                )
            }

        headers = self._headers(correlation_id)
        httpx = _httpx()
        request = httpx.Request(
            "POST",
            self._base_url + SUBMIT_PATH,
            data=data,
            files=files,
            headers=headers,
        )

        response = self._send(request)
        if response is None:  # pragma: no cover - _send always returns or raises
            raise NyraleiUncertainError("upstream produced no response")

        try:
            # Classify the status *before* reading the body, and in this order on
            # purpose. An error response (especially a proxy's or a load
            # balancer's 502) frequently carries an HTML or empty body; parsing it
            # first would raise "not JSON" and report a protocol violation for
            # what is really an unavailable upstream - turning a retryable
            # condition into a confusing one, and masking the status code.
            if response.status_code != 202:
                _classify_http_status(int(response.status_code), context="submit")
            body = _read_json_body(response, context="submit")
        finally:
            _close(response)

        return _accepted_from_body(body)

    # -- status ------------------------------------------------------------- #

    def get_status(self, request_id: str) -> StatusObservation | None:
        """One status poll. ``None`` means "this pin does not know that id".

        A **404** maps to ``None`` and never to a failure. The pinned upstream
        keeps request state in process memory, so a live request answers 200
        while an unknown id, a TTL-expired entry and a restarted upstream all
        answer 404 - three situations that mean "no information", not "failed"
        and not "never submitted" (PRD section 7, A09). Collapsing any of them
        into ``FAILED`` or into "safe to re-submit" is the exact mistake this
        return type exists to prevent.
        """
        path = self._resolve_path(request_id, STATUS_PATH_TEMPLATE, suffix="status")
        headers = self._headers(None)
        httpx = _httpx()
        request = httpx.Request("GET", self._base_url + path, headers=headers)

        response = self._send(request)
        if response is None:  # pragma: no cover
            raise NyraleiUncertainError("upstream produced no response")
        try:
            status = int(response.status_code)
            # 404 is decided before any body parsing: an empty or non-JSON 404
            # body is the *expected* shape of "unknown request id", not a
            # protocol violation.
            if status == 404:
                return None
            if status != 200:
                _classify_http_status(status, context="status")
            body = _read_json_body(response, context="status")
        finally:
            _close(response)

        if not isinstance(body, Mapping):
            raise NyraleiProtocolError(
                "upstream status response is not a JSON object"
            )
        return StatusObservation.from_payload(body)

    # -- result ------------------------------------------------------------- #

    def get_result(
        self, request_id: str, response_format: str = VERBOSE_JSON
    ) -> dict[str, Any] | None:
        """Fetch the raw ``verbose_json`` result document, or ``None`` on 404.

        The return value is the upstream document **unmodified**: this client
        does not normalize it (WP6 owns normalization). It asserts only what the
        pinned contract promises, so a structural surprise is reported as
        :class:`NyraleiProtocolError` at the boundary instead of surfacing later
        as a confusing normalization failure.

        What is asserted (WP0 evidence, result row):

        * the body decodes to a JSON **object**;
        * ``language`` (string), ``text`` (string) and ``segments`` are present;
        * ``segments`` is a **mapping** containing ``segments`` and
          ``word_segments``, each a list.

        What is deliberately *not* asserted: segment fields, timing types,
        scores, or speaker values. Timing is WP6's concern and the WP0 evidence
        records that upstream timing can legitimately be missing or
        non-numeric - normalizing that is a WP6 job, not a reason for the
        client to refuse a document the upstream really produced.
        """
        if not isinstance(response_format, str) or not response_format.strip():
            raise ValueError("response_format must be a non-empty string")
        path = self._resolve_path(request_id, RESULT_PATH_TEMPLATE, suffix="result")
        headers = self._headers(None)
        httpx = _httpx()
        request = httpx.Request(
            "GET",
            self._base_url + path,
            params={"response_format": response_format},
            headers=headers,
        )

        response = self._send(request)
        if response is None:  # pragma: no cover
            raise NyraleiUncertainError("upstream produced no response")
        try:
            status = int(response.status_code)
            if status == 404:
                return None
            if status != 200:
                _classify_http_status(status, context="result")
            body = _read_json_body(response, context="result")
        finally:
            _close(response)

        return _validated_result_document(body)

    # -- cancel (unsupported by the pin) ------------------------------------ #

    def cancel(self, request_id: str) -> None:
        """Always raises :class:`NyraleiCancelUnsupportedError`. No I/O.

        The pinned commit has no cancel route (WP0 evidence; ``CANCEL_SUPPORTED``
        is ``False``), so this method exists to make the absence explicit and
        non-bypassable rather than to leave a caller guessing. It performs no
        request and probes nothing: a runtime probe would let an unrecognised
        upstream build change facade behaviour, which WP0 explicitly forbids.

        ``request_id`` is accepted for signature stability with a future pin and
        is not used, not validated and not echoed.
        """
        raise NyraleiCancelUnsupportedError(CANCEL_UNSUPPORTED_REASON)

    # -- readiness ---------------------------------------------------------- #

    def check_reachable(self) -> bool:
        """Cheap liveness probe for ``/readyz``. Never raises, short timeout.

        Hits the upstream's unauthenticated liveness route with
        :data:`REACHABILITY_TIMEOUT`. Any failure - refused connection, DNS,
        timeout, 5xx - returns ``False``; the caller decides what that means for
        readiness. Nothing about *why* is returned or logged: a readiness body
        is a public document and the reason would name a host.

        A 404 is treated as **reachable**: the route may simply be named
        differently by a given build, and "the process answered HTTP" is exactly
        what readiness wants to know.
        """
        httpx = _httpx()
        try:
            request = httpx.Request("GET", self._base_url + HEALTH_PATH)
            response = self._send(request, timeout=REACHABILITY_TIMEOUT)
        except NyraleiError:
            return False
        if response is None:  # pragma: no cover
            return False
        try:
            return int(response.status_code) < 500
        finally:
            _close(response)

    # -- internals ---------------------------------------------------------- #

    def _headers(self, correlation_id: str | None) -> dict[str, str]:
        """Credential and correlation headers for one request.

        Both credential headers are always sent together; ``None`` here would
        mean a code path that silently drops authentication, which is the kind
        of asymmetry that only shows up in production. The values are never
        logged, never returned and never put into an exception.
        """
        headers: dict[str, str] = {
            "Accept": "application/json",
            AUTHORIZATION_HEADER: f"Bearer {self._token}" if self._token else "",
            API_KEY_HEADER: self._token or "",
        }
        if correlation_id:
            text = str(correlation_id)[:MAX_CORRELATION_ID_CHARS]
            headers[CORRELATION_HEADER] = text
        return headers

    def _resolve_path(self, request_id: str, template: str, *, suffix: str) -> str:
        """Build an upstream path from a request id.

        The stored ``status_url``/``result_url`` are used when they were
        recorded (they are relative paths from the pinned contract), otherwise
        the pinned template is used. Either way the result must be a **relative**
        path: an absolute URL would mean following an upstream-supplied host,
        and this client has exactly one destination.

        The path is built by percent-encoding the request id rather than
        pasting it: an id containing ``/`` or ``..`` must not be able to redirect
        an authenticated request to another path on the upstream. An id with
        characters outside the safe set is refused as a protocol error instead
        of being encoded, because no pinned id needs them and a surprising id is
        a signal worth surfacing.
        """
        if not isinstance(request_id, str) or not request_id:
            raise NyraleiProtocolError(
                f"upstream request id is required to fetch the {suffix}"
            )
        if len(request_id) > MAX_REQUEST_ID_CHARS:
            raise NyraleiProtocolError(
                f"upstream request id is too long for the {suffix} path"
            )
        if not set(request_id) <= _SAFE_REQUEST_ID:
            raise NyraleiProtocolError(
                "upstream request id contains characters that are not path safe"
            )
        override = self._recorded_path(request_id, suffix)
        if override is not None:
            return override
        return template.format(request_id=quote(request_id, safe=""))

    def _recorded_path(self, request_id: str, suffix: str):  # noqa: ANN202 - Any
        """The path recorded for this id, when the client was given one.

        ``submit`` returns the upstream's own relative ``status_url``/
        ``result_url`` and the facade persists them. When a caller passes one
        back through :meth:`record_path`, later polls use the upstream's path
        instead of the pinned template - which is what keeps the client correct
        if the upstream ever moves the route *without* changing the capability.
        Anything absolute, protocol-relative or off-origin is refused here: this
        is the one place an upstream-supplied string could redirect an
        authenticated request.
        """
        path = self._paths.get((request_id, suffix))
        return path

    def record_path(self, request_id: str, url: str) -> None:
        """Remember an upstream-supplied relative URL for later polls.

        Accepts only a path on this client's own base origin: it must start with
        ``/`` and must not begin with ``//`` (protocol-relative) or contain a
        scheme. An unusable value is refused with :class:`NyraleiProtocolError`
        and nothing is recorded.
        """
        if not isinstance(request_id, str) or not request_id:
            raise NyraleiProtocolError("upstream request id is required")
        if not isinstance(url, str) or not url.startswith("/") or url.startswith("//"):
            raise NyraleiProtocolError(
                "upstream supplied a URL that is not a relative path"
            )
        parts = urlsplit(url)
        if parts.scheme or parts.netloc:
            raise NyraleiProtocolError(
                "upstream supplied a URL that is not a relative path"
            )
        suffix = "status" if url.endswith("/status") else "result"
        self._paths[(request_id, suffix)] = url

    def _send(self, request: Any, *, timeout: float | None = None) -> Any:
        """Perform one request and translate transport failures.

        This method is where the not-sent/uncertain split is decided, and it is
        the only place in the facade that is allowed to make that decision.

        ``follow_redirects=False`` is passed per call as well as on the owned
        client, so an injected client cannot re-enable redirect following and
        send an authenticated request to a host this facade never chose.

        ``timeout`` (used by :meth:`check_reachable`) is applied through the
        request's ``timeout`` extension rather than a ``send`` keyword, because
        ``httpx.Client.send`` accepts no timeout argument: the extension is the
        documented per-request override, is honoured by both the real client and
        ``MockTransport``, and cannot mutate the shared client. A per-call client
        would be the alternative and is worse - it would break connection reuse
        on every readiness probe.
        """
        httpx = _httpx()
        client = self._http_client()
        if timeout is not None:
            request.extensions = {
                **request.extensions,
                "timeout": _timeout_for(timeout).as_dict(),
            }
        try:
            return client.send(request, follow_redirects=False)
        except httpx.ConnectTimeout as exc:
            # ``ConnectTimeout`` is a subclass of ``TimeoutException``; it must
            # be caught *before* the generic timeout branch, because it is the
            # one timeout that proves the request was not sent.
            raise NyraleiNotSentError(
                "upstream connection timed out", reason="connect_timeout"
            ) from None
        except (httpx.ConnectError, httpx.ProxyError) as exc:
            # A failed connect (refused, DNS failure, TLS handshake failure, no
            # route) happens before any request byte is written.
            raise NyraleiNotSentError(
                "upstream connection could not be established",
                reason="connect_failed",
            ) from None
        except httpx.ReadTimeout:
            raise NyraleiUncertainError(
                "upstream did not answer within the read timeout",
                reason="read_timeout",
            ) from None
        except httpx.WriteTimeout:
            # The request was partially written; the upstream may or may not
            # have seen a complete request. Uncertain, never "not sent".
            raise NyraleiUncertainError(
                "upstream did not accept the request body within the write timeout",
                reason="write_timeout",
            ) from None
        except httpx.RemoteProtocolError:
            raise NyraleiUncertainError(
                "upstream closed the connection before a usable response",
                reason="protocol_error",
            ) from None
        except httpx.WriteError:
            # An interrupted body write: our side failed, but bytes were already
            # on the wire. It is *not* provable that nothing arrived, so this is
            # uncertainty rather than a not-sent error - the conservative choice,
            # because the opposite classification can start a duplicate GPU job.
            raise NyraleiUncertainError(
                "request body could not be fully sent",
                reason="write_failed",
            ) from None
        except httpx.TimeoutException:
            raise NyraleiUncertainError(
                "upstream did not answer within the timeout", reason="timeout"
            ) from None
        except httpx.HTTPError:
            raise NyraleiUncertainError(
                "upstream request failed", reason="transport_error"
            ) from None
        except OSError:
            # A raw socket/file error escaping the transport. Attribution is
            # impossible, so it is uncertainty: never a licence to re-submit.
            raise NyraleiUncertainError(
                "upstream request failed", reason="transport_error"
            ) from None

    def _http_client(self) -> Any:
        """The httpx client in use, built lazily and owned by this instance.

        ``trust_env=False`` is load-bearing, not hygiene. With the default
        (``True``), httpx reads ambient proxy configuration - ``HTTP_PROXY``/
        ``HTTPS_PROXY``/``ALL_PROXY``/``NO_PROXY`` and, on macOS, the system
        proxy settings - and routes the request through it. For this client that
        is wrong in two independent ways:

        * **correctness:** the upstream lives on a private network (a Tailscale/
          CGNAT address in the M1 topology). An ambient proxy turns a direct
          connection into a proxied one, so a "connection refused" - the one
          provable *not sent* signal the dispatcher's retry rule depends on -
          is replaced by whatever the proxy answers. That silently reclassifies
          a retryable failure as uncertainty (or worse, as a rejection);
        * **security:** the submit body and both credential headers would be
          handed to a proxy process the deployment never chose, and a proxy that
          answers a synthetic 5xx would make the facade believe an untouched
          upstream is merely unavailable.

        This facade has exactly one destination, configured by an operator; it
        must not be redirected by an environment variable. Tests rely on the same
        property: the fake upstream binds loopback, and a developer machine with
        a system proxy would otherwise route the fake's traffic through it.
        """
        if self._client is not None:
            return self._client
        if self._owned_client is None:
            httpx = _httpx()
            kwargs: dict[str, Any] = {
                "timeout": httpx.Timeout(
                    self._read_timeout, connect=self._connect_timeout
                ),
                "follow_redirects": False,
                "trust_env": False,
            }
            if self._transport is not None:
                kwargs["transport"] = self._transport
            self._owned_client = httpx.Client(**kwargs)
        return self._owned_client


#: Upstream liveness path used by :meth:`NyraleiClient.check_reachable`.
#: The pinned upstream answers ``200`` here without authentication; a build that
#: does not is still "reachable" as long as it answers with a non-5xx HTTP reply
#: (see the method).
HEALTH_PATH = "/healthcheck"


# --------------------------------------------------------------------------- #
# Module-level helpers
# --------------------------------------------------------------------------- #


def _httpx() -> Any:
    """Import ``httpx`` lazily so importing this module stays cheap and inert."""
    import httpx

    return httpx


def _positive_float(value: Any, field: str) -> float:
    """Validate a timeout: a real number greater than zero."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a positive number")
    number = float(value)
    if not number > 0 or number != number:
        raise ValueError(f"{field} must be a positive number")
    return number


def _timeout_for(seconds: float) -> Any:
    """An ``httpx.Timeout`` with both phases bounded by ``seconds``."""
    httpx = _httpx()
    return httpx.Timeout(seconds, connect=seconds)


def _int_form(value: Any, field: str) -> str:
    """Render an integer form field, refusing bools and non-integers."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an integer")
    if value < 1:
        raise ValueError(f"{field} must be a positive integer")
    return str(value)


def _is_readable_file(path: Path) -> bool:
    """Whether ``path`` is a regular file this process can open for reading."""
    try:
        return path.is_file()
    except OSError:  # pragma: no cover - defensive
        return False


def _file_bytes(path: Path, *, not_sent: bool) -> bytes:
    """Read an audio input for multipart submission.

    The facade's own inputs are small enough to be read in one go *for the
    request body* only; the streaming copy into storage already happened in
    WP3, so this is a second read of a file this process owns, not a client
    upload path. A failure here happens before any byte is transmitted, which is
    why it maps to :class:`NyraleiNotSentError`.
    """
    try:
        return path.read_bytes()
    except OSError:
        if not_sent:
            raise NyraleiNotSentError(
                "audio source could not be read", reason="source_unavailable"
            ) from None
        raise  # pragma: no cover - defensive


def _close(response: Any) -> None:
    """Close a response we are done with (best effort)."""
    close = getattr(response, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # pragma: no cover - best effort
            pass


def _read_json_body(response: Any, *, context: str) -> Any:
    """Decode a bounded JSON body, or raise a classified error.

    Size is bounded **before** decoding: a status/result document is small, and
    a misbehaving upstream must not be able to make the facade buffer an
    arbitrary amount of memory. A truncated read (the body failed mid-stream) is
    uncertainty - the upstream answered, but this process did not get the whole
    answer.
    """
    httpx = _httpx()
    try:
        raw = response.content
    except httpx.HTTPError:
        raise NyraleiUncertainError(
            "upstream response body could not be read", reason="read_failed"
        ) from None
    except OSError:
        raise NyraleiUncertainError(
            "upstream response body could not be read", reason="read_failed"
        ) from None
    if len(raw) > MAX_RESPONSE_BYTES:
        raise NyraleiProtocolError(
            f"upstream {context} response is larger than the accepted limit"
        )
    if not raw:
        raise NyraleiProtocolError(f"upstream {context} response is empty")
    try:
        return json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise NyraleiProtocolError(
            f"upstream {context} response is not JSON"
        ) from None


def _classify_http_status(status: int, *, context: str) -> None:
    """Translate a received-but-unusable status into a classified error.

    * 429 and 5xx -> :class:`NyraleiUnavailableError`: an answer arrived, so
      this is emphatically *not* a "not sent" condition; the caller retries later
      after reconciling.
    * every other 4xx -> :class:`NyraleiRejectedError`: the upstream made a
      decision, and repeating the identical request changes nothing. 401/403 are
      in this class on purpose - from the dispatcher's point of view a
      misconfigured credential is a permanent, non-retryable condition that a
      human must fix, and treating it as "unavailable" would produce an infinite
      retry loop against an upstream that refuses every request.
    * anything else (1xx/3xx) -> :class:`NyraleiProtocolError`: the pinned
      contract promises 200/202/404, and a redirect was not followed, so the
      body cannot be trusted.
    """
    if status == 429 or 500 <= status <= 599:
        raise NyraleiUnavailableError(
            f"upstream {context} is unavailable (HTTP {status})",
            reason="unavailable",
            status_code=status,
        )
    if 400 <= status <= 499:
        raise NyraleiRejectedError(
            f"upstream rejected the {context} (HTTP {status})",
            reason="rejected",
            status_code=status,
        )
    raise NyraleiProtocolError(
        f"upstream {context} returned an unexpected status (HTTP {status})"
    )


def _accepted_from_body(body: Any) -> SubmitAccepted:
    """Validate a 202 body against the pinned four-field contract.

    Every failure is a :class:`NyraleiProtocolError`, i.e. uncertainty: the
    upstream answered 202, so it may well have accepted and started a request
    for a body this facade could not read. Discarding the job or re-submitting
    would both be wrong.

    ``status`` must be exactly ``accepted``. Any other 202 body is not the
    contract this pin verified, and guessing that e.g. ``"queued"`` means the
    same thing is precisely the kind of runtime capability discovery WP0
    forbids.
    """
    if not isinstance(body, Mapping):
        raise NyraleiProtocolError("upstream submit response is not a JSON object")

    request_id = body.get("request_id")
    if not isinstance(request_id, str) or not request_id:
        raise NyraleiProtocolError("upstream submit response has no usable request id")

    status = body.get("status")
    if not isinstance(status, str) or status.strip() != ACCEPTED_STATUS:
        raise NyraleiProtocolError(
            "upstream submit response does not report the pinned accepted status"
        )

    status_url = body.get("status_url")
    result_url = body.get("result_url")
    for label, value in (("status_url", status_url), ("result_url", result_url)):
        if not isinstance(value, str) or not value.strip():
            raise NyraleiProtocolError(
                f"upstream submit response has no usable {label}"
            )
        if not value.startswith("/") or value.startswith("//"):
            # An absolute or protocol-relative URL here would point the facade's
            # later polls at a host the upstream chose. The pinned contract
            # returns relative paths; anything else is a protocol surprise.
            raise NyraleiProtocolError(
                f"upstream submit response {label} is not a relative path"
            )

    return SubmitAccepted(
        request_id=request_id,
        status=ACCEPTED_STATUS,
        status_url=status_url.strip(),
        result_url=result_url.strip(),
        raw_status=status.strip(),
    )


def _validated_result_document(body: Any) -> dict[str, Any]:
    """Assert the pinned ``verbose_json`` shape; return the document unchanged."""
    if not isinstance(body, Mapping):
        raise NyraleiProtocolError("upstream result response is not a JSON object")

    for key in RESULT_TOP_LEVEL_KEYS:
        if key not in body:
            raise NyraleiProtocolError(
                f"upstream result response is missing the {key} field"
            )
    if not isinstance(body.get("language"), str):
        raise NyraleiProtocolError("upstream result language is not a string")
    if not isinstance(body.get("text"), str):
        raise NyraleiProtocolError("upstream result text is not a string")

    segments = body.get("segments")
    if not isinstance(segments, Mapping):
        # The pinned upstream nests the arrays under a ``segments`` *object*;
        # an array here means the upstream changed shape, and silently reading
        # zero segments from it would produce an empty transcript.
        raise NyraleiProtocolError(
            "upstream result segments is not the pinned nested object"
        )
    for key in ("segments", "word_segments"):
        if not isinstance(segments.get(key), list):
            raise NyraleiProtocolError(
                f"upstream result segments has no {key} array"
            )
    return dict(body)
