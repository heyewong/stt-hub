"""In-process fake Nyralei upstream for contract and dispatcher tests (WP4).

This is a **fake upstream HTTP server**, not a fake Worker. The distinction is
the whole point of the M1 test strategy (``AGENTS.md``: "Test the facade against
a fake Nyralei HTTP server. A fake stt-hub Worker is not an acceptable M1
integration test."). Nothing here models a GPU, a Kafka consumer, a lease, a
claim or a worker protocol: it answers the three routes the pinned upstream
documents and, on request, misbehaves in the exact ways the facade must survive.

What it faithfully reproduces from the pinned contract
(``docs/evidence/m1/wp0.md``):

* ``POST /v1/audio/transcriptions`` - multipart, ``file`` **xor** ``audio_url``
  (both or neither is refused with the upstream's own 422, never a 400: the
  facade maps that internally, so the fake must reproduce the upstream's real
  answer rather than the facade's public contract);
* ``async=true`` -> ``202`` with exactly
  ``{"request_id","status":"accepted","status_url","result_url"}`` and
  **relative** URLs;
* ``GET /v1/audio/transcriptions/{id}/status`` - ``200`` while tracked in
  process memory, ``404`` for an unknown or expired id (the fake can expire an
  id on demand, which is what "TTL passed" and "upstream restarted" look like
  from outside);
* ``GET /v1/audio/transcriptions/{id}/result?response_format=verbose_json`` -
  ``language``/``text``/``segments``, where ``segments`` is an **object**
  holding the ``segments`` and ``word_segments`` arrays;
* **no cancel route**: the pinned commit has none, so a cancel attempt gets the
  ordinary 404/405 a real deployment would give. That is what proves the facade
  does not depend on one.

Fault injection covers everything the facade must classify or reconcile against:
a scripted phase walk (``accepted -> processing -> completed`` with a configurable
number of steps and per-step delay), a ``failed`` terminal phase, a structurally
invalid result, 5xx, 429, a delay longer than the client's timeout, an unknown
request id, and a **disconnect after receiving the POST** in two flavours -
``disconnect_after_register`` (the request was registered, so a later status
poll can still find it: the "maybe it was accepted" case) and
``disconnect_before_register`` (nothing was registered: the "we cannot tell"
case that must still not be treated as a safe re-submit by the facade).

Everything the server observes about a request is recorded as *metadata*: the
method, the path, which form field names were present, the byte count of the
file part, and whether the two credential headers were present as booleans. The
audio bytes are counted and discarded - never stored, never echoed, never
available to a test. That is deliberate: a fake that keeps the body would tempt
a test into asserting on audio content, and this repository does not put audio,
tokens or transcript text in test output (A15).

Usage::

    with FakeNyralei(script=[phase("processing"), phase("completed")]) as fake:
        client = NyraleiClient(fake.base_url, "token", transport=None, ...)
        accepted = client.submit(audio_url="https://source.invalid/a", model="m")

The server binds ``127.0.0.1`` on an ephemeral port with a per-instance
``ThreadingHTTPServer``. It is never reachable from outside the test process, it
makes no outbound request of its own, and it is independent of the
``tests/conftest.py`` egress guard: that guard blocks *this* process's
``connect``/``getaddrinfo``, while ``create_server`` and ``accept`` are
untouched - which is exactly what lets the real ``httpx`` stack undergo a real
TCP round trip here instead of a mocked one.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Iterable, Mapping, Sequence
from urllib.parse import parse_qs, urlsplit

__all__ = [
    "SUBMIT_PATH",
    "STATUS_PATH_TEMPLATE",
    "RESULT_PATH_TEMPLATE",
    "ACCEPTED_BODY_KEYS",
    "Phase",
    "phase",
    "RequestRecord",
    "FakeNyralei",
    "valid_result_document",
    "invalid_result_document",
]


#: Pinned upstream routes, transcribed from the WP0 evidence. Duplicated here
#: deliberately rather than imported from the client: the fake stands in for an
#: external service, and a fake that imports the code under test cannot catch a
#: wrong path - it would agree with the bug.
SUBMIT_PATH = "/v1/audio/transcriptions"
STATUS_PATH_TEMPLATE = "/v1/audio/transcriptions/{request_id}/status"
RESULT_PATH_TEMPLATE = "/v1/audio/transcriptions/{request_id}/result"

#: The exact key set of the async 202 body.
ACCEPTED_BODY_KEYS = frozenset({"request_id", "status", "status_url", "result_url"})

#: Prefix of every generated request id. Placeholder-shaped on purpose.
REQUEST_ID_PREFIX = "reqfake_"

#: Upstream status tokens (the pinned vocabulary; anything else would be a
#: phase this fake has no business inventing).
STATUS_PROCESSING = "in_progress"
STATUS_QUEUED = "queued"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"


@dataclass(frozen=True)
class Phase:
    """One scripted status answer.

    ``status`` is the upstream token and ``delay`` is how long the request
    handler sleeps before answering. A delay longer than the client's read
    timeout is how the "read timeout" case is produced: the fake really does
    hold the connection, so the client's timeout is exercised for real rather
    than simulated.
    """

    status: str
    delay: float = 0.0
    progress: float | None = None


def phase(
    status: str, *, delay: float = 0.0, progress: float | None = None
) -> Phase:
    """Build a :class:`Phase` (keyword-only at the call site for readability)."""
    return Phase(status=status, delay=delay, progress=progress)


@dataclass
class RequestRecord:
    """Metadata about one received request. Never any request content.

    ``file_bytes`` is a **count**, not data: the fake reads the uploaded part to
    know how large it was and keeps nothing. ``form_fields`` holds field *names*
    only - the values of ``audio_url``, ``model`` and friends are deliberately
    dropped, because an ``audio_url`` can be a presigned URL and a model string
    adds nothing a name check cannot prove.
    """

    method: str
    path: str
    query: dict[str, list[str]] = field(default_factory=dict)
    form_fields: tuple[str, ...] = ()
    file_bytes: int = 0
    has_authorization: bool = False
    has_api_key: bool = False
    content_type: str = ""
    status_code: int = 0

    @property
    def has_file(self) -> bool:
        return "file" in self.form_fields

    @property
    def has_audio_url(self) -> bool:
        return "audio_url" in self.form_fields

    @property
    def has_async(self) -> bool:
        return "async" in self.form_fields


def valid_result_document(
    *, text: str = "text-1 text-2", language: str = "zh"
) -> dict[str, Any]:
    """A structurally valid pinned ``verbose_json`` document.

    Shape taken from ``tests/contracts/fixtures/nyralei_result_verbose_json.json``
    (nested ``segments`` object with ``segments`` + ``word_segments`` arrays).
    All values are placeholders; no transcript text from any real corpus.
    """
    return {
        "language": language,
        "text": text,
        "segments": {
            "segments": [
                {
                    "id": 0,
                    "seek": 0,
                    "start": 0.0,
                    "end": 1.0,
                    "text": "text-1",
                    "speaker": None,
                    "words": [{"word": "text-1", "start": 0.0, "end": 0.5, "score": 0.5}],
                },
                {
                    "id": 1,
                    "seek": 0,
                    "start": 1.0,
                    "end": 2.0,
                    "text": "text-2",
                    "speaker": "SPEAKER_00",
                    "words": [],
                },
            ],
            "word_segments": [
                {"word": "text-1", "start": 0.0, "end": 0.5, "score": 0.5, "speaker": None}
            ],
        },
    }


def invalid_result_document() -> dict[str, Any]:
    """A 200 result whose structure violates the pinned contract.

    ``segments`` is an **array** (the OpenAI shape) instead of the pinned nested
    object, and ``text`` is missing. The facade must report this as a protocol
    error rather than read zero segments and publish an empty transcript.
    """
    return {
        "language": "zh",
        "segments": [{"start": 0.0, "end": 1.0, "text": "text-1"}],
    }


class _Handler(BaseHTTPRequestHandler):
    """One request handler. All behaviour is delegated to the owning server."""

    protocol_version = "HTTP/1.1"
    server_version = "FakeNyralei/1"
    sys_version = ""

    # -- plumbing ----------------------------------------------------------- #

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        """Silence the default stderr logging (nothing here needs to be logged)."""

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        self._dispatch("POST")

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        self._dispatch("GET")

    def do_DELETE(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        self._dispatch("DELETE")

    def do_PUT(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        self._dispatch("PUT")

    def _dispatch(self, method: str) -> None:
        fake: FakeNyralei = self.server.fake  # type: ignore[attr-defined]
        try:
            fake.handle(self, method)
        except BrokenPipeError:  # pragma: no cover - client went away first
            pass
        except ConnectionResetError:  # pragma: no cover - client went away first
            pass

    # -- helpers used by ``handle`` ----------------------------------------- #

    def read_body(self, *, limit: int) -> bytes:
        """Read exactly ``Content-Length`` bytes (bounded)."""
        raw = self.headers.get("content-length")
        try:
            length = int(str(raw).strip(), 10)
        except (TypeError, ValueError):
            return b""
        if length <= 0:
            return b""
        return self.rfile.read(min(length, limit))

    def send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_text(self, status: int, text: str) -> None:
        body = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_empty(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()


class FakeNyralei:
    """A scriptable, in-process stand-in for the pinned Nyralei API.

    Parameters
    ----------
    script:
        The status walk applied to each accepted request. The first phase is
        answered by the first status poll, the second by the second, and the last
        phase repeats forever after the script is exhausted. Defaults to a single
        ``completed`` phase, so the simplest fake is "submitted and done".
    result:
        The body returned by the result route. Defaults to
        :func:`valid_result_document`; pass :func:`invalid_result_document` for
        the structural-failure case.
    result_status / submit_status / status_status:
        Whole-route status overrides, for 5xx / 429 / any other injected answer.
        ``submit_status`` also suppresses the 202 body (an error body is
        returned instead), which is what a real failing upstream does.
    result_delay / submit_delay:
        Per-route sleeps, for timeout injection.
    disconnect_on_submit:
        ``None`` (never), ``"after_register"`` or ``"before_register"``. On a
        submit the fake reads the whole request, then closes the socket without
        answering. ``"after_register"`` records the request first (so a later
        status poll can find it - the "maybe accepted" case);
        ``"before_register"`` registers nothing (the "no idea" case).
    expire_request_ids / forget_after:
        Simulate the pinned upstream's in-memory, TTL-bounded status store: an
        expired id answers 404 exactly like an unknown one.
    """

    #: Bound on the request body the fake will read. Finite so a runaway client
    #: cannot make the fake allocate without limit.
    MAX_REQUEST_BYTES = 32 * 1024 * 1024

    def __init__(
        self,
        *,
        script: Sequence[Phase] | None = None,
        result: Mapping[str, Any] | None = None,
        result_status: int | None = None,
        submit_status: int | None = None,
        status_status: int | None = None,
        result_delay: float = 0.0,
        submit_delay: float = 0.0,
        disconnect_on_submit: str | None = None,
        expire_request_ids: Iterable[str] | None = None,
        forget_after: float | None = None,
        host: str = "127.0.0.1",
        header_echo: Mapping[str, str] | None = None,
    ) -> None:
        if disconnect_on_submit not in (None, "after_register", "before_register"):
            raise ValueError(
                "disconnect_on_submit must be None, 'after_register' or "
                "'before_register'"
            )
        phases = list(script) if script is not None else [Phase(STATUS_COMPLETED)]
        if not phases:
            raise ValueError("script must contain at least one phase")
        self.script = phases
        self.result = dict(result) if result is not None else valid_result_document()
        self.result_status = result_status
        self.submit_status = submit_status
        self.status_status = status_status
        self.result_delay = float(result_delay)
        self.submit_delay = float(submit_delay)
        self.disconnect_on_submit = disconnect_on_submit
        self.forget_after = forget_after
        self.header_echo = dict(header_echo or {})

        self._lock = threading.Lock()
        self._requests: list[RequestRecord] = []
        self._status_counts: dict[str, int] = {}
        self._registered: dict[str, float] = {}
        self._expired: set[str] = set(expire_request_ids or ())
        self._sequence = 0
        self._cancel_attempts = 0

        self._server = ThreadingHTTPServer((host, 0), _Handler, bind_and_activate=True)
        self._server.daemon_threads = True
        self._server.fake = self  # type: ignore[attr-defined]
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="fake-nyralei",
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    # -- lifecycle ---------------------------------------------------------- #

    @property
    def base_url(self) -> str:
        """``http://127.0.0.1:<port>`` - loopback only, never routable."""
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def close(self) -> None:
        """Stop serving and release the port. Idempotent."""
        try:
            self._server.shutdown()
        except Exception:  # pragma: no cover - already stopped
            pass
        try:
            self._server.server_close()
        except Exception:  # pragma: no cover - already closed
            pass
        self._thread.join(timeout=5.0)

    def __enter__(self) -> "FakeNyralei":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False

    # -- observation -------------------------------------------------------- #

    @property
    def requests(self) -> tuple[RequestRecord, ...]:
        """Every request received so far, in arrival order."""
        with self._lock:
            return tuple(self._requests)

    def requests_for(self, path: str, *, method: str | None = None) -> list[RequestRecord]:
        """Requests matching one path (and optionally one method)."""
        return [
            record
            for record in self.requests
            if record.path == path and (method is None or record.method == method)
        ]

    @property
    def submit_requests(self) -> list[RequestRecord]:
        return self.requests_for(SUBMIT_PATH, method="POST")

    @property
    def cancel_attempts(self) -> int:
        """How many requests hit any path containing ``cancel``.

        Always expected to be ``0``: the facade must never call a cancel route,
        and this counter is how a test proves it rather than asserting it in a
        comment.
        """
        return self._cancel_attempts

    @property
    def registered_request_ids(self) -> tuple[str, ...]:
        """Ids the fake currently knows about (a live upstream's memory)."""
        with self._lock:
            return tuple(
                sorted(rid for rid in self._registered if rid not in self._expired)
            )

    def expire(self, request_id: str) -> None:
        """Forget one request id: subsequent polls answer 404."""
        with self._lock:
            self._expired.add(request_id)

    def register(self, request_id: str) -> None:
        """Register an id without a submit (for reconciliation scenarios)."""
        with self._lock:
            self._registered.setdefault(request_id, time.monotonic())

    # -- request handling --------------------------------------------------- #

    def handle(self, handler: _Handler, method: str) -> None:
        """Route one request. Called by the handler in the server's thread."""
        parts = urlsplit(handler.path)
        path = parts.path
        query = parse_qs(parts.query)

        if "cancel" in path:
            with self._lock:
                self._cancel_attempts += 1

        if path == SUBMIT_PATH and method == "POST":
            self._handle_submit(handler, path, query)
            return
        if method == "GET" and path.endswith("/status"):
            self._handle_status(handler, path, query)
            return
        if method == "GET" and path.endswith("/result"):
            self._handle_result(handler, path, query)
            return

        # Everything else - including any cancel route - is the ordinary 404 the
        # pinned upstream would give, except that the method is not allowed on a
        # known path, where a real server answers 405.
        self._record(
            RequestRecord(method=method, path=path, query=query, status_code=404)
        )
        handler.send_json(404, {"detail": "not found"})

    # -- route: submit ------------------------------------------------------ #

    def _handle_submit(
        self, handler: _Handler, path: str, query: dict[str, list[str]]
    ) -> None:
        body = handler.read_body(limit=self.MAX_REQUEST_BYTES)
        if self.submit_delay:
            time.sleep(self.submit_delay)

        parsed = _parse_multipart(body, handler.headers.get("content-type", ""))
        record = RequestRecord(
            method="POST",
            path=path,
            query=query,
            form_fields=parsed.field_names,
            file_bytes=parsed.file_bytes,
            has_authorization=handler.headers.get("authorization") is not None,
            has_api_key=handler.headers.get("x-api-key") is not None,
            content_type=handler.headers.get("content-type", ""),
        )

        # Source mutual exclusion, exactly as the pinned upstream enforces it:
        # both or neither is 422, not 400 (WP0 evidence).
        has_file = parsed.has_file
        has_url = "audio_url" in parsed.fields
        if has_file == has_url:
            record.status_code = 422
            self._record(record)
            handler.send_json(
                422, {"detail": "exactly one of file or audio_url is required"}
            )
            return

        if self.submit_status is not None:
            record.status_code = self.submit_status
            self._record(record)
            if self.submit_status >= 400:
                handler.send_json(
                    self.submit_status, {"detail": "injected submit failure"}
                )
            else:  # pragma: no cover - only error statuses are injected
                handler.send_json(self.submit_status, {})
            return

        request_id = self._next_request_id()

        if self.disconnect_on_submit is not None:
            record.status_code = 0
            self._record(record)
            if self.disconnect_on_submit == "after_register":
                with self._lock:
                    self._registered[request_id] = time.monotonic()
            # Close without answering. The client sees a connection close (or a
            # reset) rather than a response - the "possibly delivered" case.
            self._abort(handler)
            return

        with self._lock:
            self._registered[request_id] = time.monotonic()
            self._status_counts[request_id] = 0
        record.status_code = 202
        self._record(record)
        handler.send_json(202, self._accepted_body(request_id))

    def _accepted_body(self, request_id: str) -> dict[str, Any]:
        """The pinned 202 body: exactly four keys, relative URLs."""
        return {
            "request_id": request_id,
            "status": "accepted",
            "status_url": STATUS_PATH_TEMPLATE.format(request_id=request_id),
            "result_url": RESULT_PATH_TEMPLATE.format(request_id=request_id),
        }

    def _next_request_id(self) -> str:
        with self._lock:
            self._sequence += 1
            return f"{REQUEST_ID_PREFIX}{self._sequence:04d}"

    # -- route: status ------------------------------------------------------ #

    def _handle_status(
        self, handler: _Handler, path: str, query: dict[str, list[str]]
    ) -> None:
        request_id = _request_id_from(path, "/status")
        record = RequestRecord(
            method="GET",
            path=path,
            query=query,
            has_authorization=handler.headers.get("authorization") is not None,
            has_api_key=handler.headers.get("x-api-key") is not None,
        )

        if not self._is_live(request_id):
            record.status_code = 404
            self._record(record)
            handler.send_json(404, {"detail": "unknown request id"})
            return

        if self.status_status is not None:
            record.status_code = self.status_status
            self._record(record)
            if self.status_status >= 400:
                handler.send_json(
                    self.status_status, {"detail": "injected status failure"}
                )
            else:  # pragma: no cover - 2xx overrides are answered as an object
                handler.send_json(self.status_status, {})
            return

        current = self._current_phase(request_id)
        if current.delay:
            time.sleep(current.delay)
        record.status_code = 200
        self._record(record)

        payload: dict[str, Any] = {
            "request_id": request_id,
            "status": current.status,
            "stages": [],
        }
        if current.progress is not None:
            payload["progress"] = current.progress
        handler.send_json(200, payload)

    def _current_phase(self, request_id: str) -> Phase:
        """The phase this poll should see, advancing the script once per poll."""
        with self._lock:
            index = self._status_counts.get(request_id, 0)
            self._status_counts[request_id] = index + 1
        return self.script[min(index, len(self.script) - 1)]

    # -- route: result ------------------------------------------------------ #

    def _handle_result(
        self, handler: _Handler, path: str, query: dict[str, list[str]]
    ) -> None:
        request_id = _request_id_from(path, "/result")
        record = RequestRecord(
            method="GET",
            path=path,
            query=query,
            has_authorization=handler.headers.get("authorization") is not None,
            has_api_key=handler.headers.get("x-api-key") is not None,
        )

        if not self._is_live(request_id):
            record.status_code = 404
            self._record(record)
            handler.send_json(404, {"detail": "unknown request id"})
            return

        if self.result_delay:
            time.sleep(self.result_delay)

        if self.result_status is not None:
            record.status_code = self.result_status
            self._record(record)
            if self.result_status >= 400:
                handler.send_json(
                    self.result_status, {"detail": "injected result failure"}
                )
            else:  # pragma: no cover - 2xx overrides are answered as an object
                handler.send_json(self.result_status, {})
            return

        record.status_code = 200
        self._record(record)
        payload = dict(self.result)
        payload.update(self.header_echo)
        handler.send_json(200, payload)

    # -- internals ---------------------------------------------------------- #

    def _is_live(self, request_id: str) -> bool:
        """Whether the fake should still answer for ``request_id``.

        An unknown id, an explicitly expired id, and an id that has outlived
        ``forget_after`` are all "not live" and therefore all 404 - exactly the
        three situations the pinned upstream collapses into one answer.
        """
        with self._lock:
            if request_id in self._expired or request_id not in self._registered:
                return False
            registered_at = self._registered[request_id]
        if self.forget_after is not None and (
            time.monotonic() - registered_at > self.forget_after
        ):
            return False
        return True

    def _record(self, record: RequestRecord) -> None:
        with self._lock:
            self._requests.append(record)

    def _abort(self, handler: _Handler) -> None:
        """Drop the connection without sending a response.

        ``SO_LINGER`` with a zero timeout makes ``close`` emit a TCP RST rather
        than a FIN, which is the harsher half of "the upstream went away
        mid-request". Either way the client must classify the outcome as
        *uncertain*, which is the property under test.
        """
        try:
            import socket as _socket

            handler.connection.setsockopt(
                _socket.SOL_SOCKET, _socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00"
            )
        except Exception:  # pragma: no cover - platform dependent
            pass
        try:
            handler.close_connection = True
            handler.connection.close()
        except Exception:  # pragma: no cover - already closed
            pass


# --------------------------------------------------------------------------- #
# Multipart parsing (stdlib-only; python-multipart is a runtime dependency but
# the fake deliberately depends on nothing from the facade's own stack)
# --------------------------------------------------------------------------- #


@dataclass
class _ParsedForm:
    """Field *names* and the byte count of the file part - never field values."""

    fields: dict[str, int] = field(default_factory=dict)
    field_names: tuple[str, ...] = ()
    file_bytes: int = 0

    @property
    def has_file(self) -> bool:
        return any(name for name in self.field_names if name == "file")


def _parse_multipart(body: bytes, content_type: str) -> _ParsedForm:
    """Extract field names and the file part's size from a multipart body.

    A deliberately small parser: it needs the boundary and the part headers, and
    it must *not* keep the part bodies. Anything it cannot parse yields an empty
    result, which the submit handler then treats as "neither field" - a refusal,
    never a silent acceptance.
    """
    parsed = _ParsedForm()
    marker = "boundary="
    if marker not in content_type and "boundary=" not in content_type:
        return parsed
    raw_boundary = content_type.split(marker, 1)[1] if marker in content_type else ""
    boundary = raw_boundary.strip().strip('"')
    if not boundary:
        return parsed

    delimiter = b"--" + boundary.encode("ascii", "ignore")
    names: list[str] = []
    for chunk in body.split(delimiter):
        if not chunk or chunk in (b"--", b"--\r\n"):
            continue
        head, separator, payload = chunk.partition(b"\r\n\r\n")
        if not separator:
            continue
        disposition = ""
        for line in head.split(b"\r\n"):
            if line.lower().startswith(b"content-disposition:"):
                disposition = line.decode("latin-1", "replace")
                break
        name = _field_name(disposition)
        if not name:
            continue
        names.append(name)
        size = len(payload)
        if size >= 2:  # strip the trailing CRLF that precedes the next boundary
            size -= 2
        parsed.fields[name] = max(size, 0)
        if "filename=" in disposition:
            parsed.file_bytes = max(size, 0)

    parsed.field_names = tuple(names)
    return parsed


def _field_name(disposition: str) -> str:
    """``name="..."`` from a ``Content-Disposition`` header."""
    marker = 'name="'
    start = disposition.find(marker)
    if start < 0:
        return ""
    start += len(marker)
    end = disposition.find('"', start)
    if end < 0:
        return ""
    return disposition[start:end]


def _request_id_from(path: str, suffix: str) -> str:
    """``/v1/audio/transcriptions/<id>/status`` -> ``<id>``."""
    trimmed = path[: -len(suffix)] if path.endswith(suffix) else path
    return trimmed.rsplit("/", 1)[-1]
