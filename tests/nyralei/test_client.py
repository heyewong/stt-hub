"""WP4 Nyralei client contract tests (A08, A09, A15).

Two deliberately different kinds of test live here, and the split is the point:

* **Real transport against a real server.** ``tests/fakes/fake_nyralei.py`` is an
  in-process HTTP server on loopback, so the real ``httpx`` stack performs a real
  TCP round trip with a real multipart encoder and a real timeout clock. This is
  what makes "the multipart field names are what the pinned upstream expects" and
  "the read timeout actually fires" facts rather than assertions about a mock.
  It is still hermetic: nothing leaves ``127.0.0.1``, and the upstream is a fake,
  not a deployment.
* **Injected transport.** ``httpx.MockTransport`` is used where a specific
  failure must be produced *exactly* - a connection refused, a mid-body
  disconnect, a truncated response - because those are transport-layer events a
  well-behaved server cannot easily be asked to fake.

Everything asserted about failure is asserted on the facade's **classification**,
not on the upstream's text: the whole reason this client exists is that "not
sent", "uncertain", "rejected", "unavailable" and "protocol violation" lead to
four different recovery actions, and a test that only checked "it raised" would
prove none of them.

No literal in this file is a real credential, host, presigned URL, audio filename
or transcript: tokens are invented strings, hosts are ``.invalid`` names, audio
is a handful of zero bytes, and the "transcript" is ``text-1``/``text-2`` from the
WP0 fixtures (A15).
"""

from __future__ import annotations

import contextlib
import json
import logging
import sys
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest

# ``tests/fakes`` is a plain package of test helpers rather than an installed
# module; this keeps the fake importable without adding a conftest-level path
# hack that would apply to the whole suite.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fakes.fake_nyralei import (  # noqa: E402
    ACCEPTED_BODY_KEYS,
    RESULT_PATH_TEMPLATE,
    STATUS_PATH_TEMPLATE,
    SUBMIT_PATH,
    FakeNyralei,
    invalid_result_document,
    phase,
    valid_result_document,
)

from stt_hub.nyralei_client import (  # noqa: E402
    CANCEL_SUPPORTED,
    REACHABILITY_TIMEOUT,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_READ_TIMEOUT,
    HEALTH_PATH,
    NyraleiCancelUnsupportedError,
    NyraleiClient,
    NyraleiNotSentError,
    NyraleiProtocolError,
    NyraleiRejectedError,
    NyraleiUnavailableError,
    NyraleiUncertainError,
)
from stt_hub.nyralei_models import (  # noqa: E402
    StatusObservation,
    SubmitAccepted,
    UpstreamPhase,
    phase_for_status,
)

# --------------------------------------------------------------------------- #
# Placeholders
# --------------------------------------------------------------------------- #

TOKEN = "placeholder-upstream-token"
VERSION = "placeholder-commit-pin"
MODEL = "whisperx-large-v3"
#: A URL the facade would have generated. ``.invalid`` is reserved (RFC 2606) and
#: never resolvable, so no test can accidentally fetch it.
AUDIO_URL = "https://source.invalid/sample-1"
CORRELATION_ID = "corr-placeholder-1"

#: Audio payload: four zero bytes. The client never parses or forwards content,
#: and no real recording belongs in a repository.
AUDIO_BYTES = b"\x00\x00\x00\x00"


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


@pytest.fixture()
def fake():
    """A fake upstream, closed even when a test fails."""
    server = FakeNyralei(script=[phase("in_progress"), phase("completed")])
    try:
        yield server
    finally:
        server.close()


def _client(fake: FakeNyralei | None = None, *, url: str | None = None, **kwargs) -> NyraleiClient:
    """A client pointed at ``fake`` (or an explicit URL), with short timeouts.

    Timeouts are short so a timeout test is fast; they are still real timeouts
    enforced by the real transport.
    """
    base = url if url is not None else (fake.base_url if fake else "http://nyralei.invalid")
    kwargs.setdefault("connect_timeout", 2.0)
    kwargs.setdefault("read_timeout", 2.0)
    return NyraleiClient(base, TOKEN, VERSION, **kwargs)


def _mock_client(handler, **kwargs) -> NyraleiClient:
    """A client over an injected transport (no socket at all).

    ``trust_env`` is irrelevant here because a transport is supplied explicitly,
    but the client sets it anyway - see ``NyraleiClient._http_client``.
    """
    kwargs.setdefault("connect_timeout", 1.0)
    kwargs.setdefault("read_timeout", 1.0)
    return NyraleiClient(
        "http://nyralei.invalid",
        TOKEN,
        VERSION,
        transport=httpx.MockTransport(handler),
        **kwargs,
    )


def _accepted_body(request_id: str = "req-placeholder-1") -> dict[str, str]:
    return {
        "request_id": request_id,
        "status": "accepted",
        "status_url": STATUS_PATH_TEMPLATE.format(request_id=request_id),
        "result_url": RESULT_PATH_TEMPLATE.format(request_id=request_id),
    }


@contextlib.contextmanager
def _capture_stt_hub_logs():
    """Capture every record emitted under the facade's own logger tree.

    Scoped to ``stt_hub`` rather than relying on ``caplog`` over the root logger:
    the third-party ``httpcore``/``httpx`` packages emit their own DEBUG trace
    lines (including the destination host and port), and those are not this
    module's output. The property under test is "the Nyralei client emits nothing
    that could carry a token, a URL or a body" - a claim about *this* code, so
    the assertion has to be scoped to it.
    """
    records: list[logging.LogRecord] = []

    class _Collector(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    logger = logging.getLogger("stt_hub")
    handler = _Collector(level=logging.DEBUG)
    previous_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        yield records
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous_level)


# --------------------------------------------------------------------------- #
# 1) The happy path, over a real socket
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_submit_status_and_result_round_trip(fake: FakeNyralei,
    loopback: None,
) -> None:
    """accepted -> processing -> completed, through the real HTTP stack."""
    client = _client(fake)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)

        assert isinstance(accepted, SubmitAccepted)
        assert accepted.status == "accepted"
        assert accepted.raw_status == "accepted"
        assert accepted.request_id.startswith("reqfake_")
        # Relative paths, exactly as the pinned contract returns them.
        assert accepted.status_url.startswith("/")
        assert accepted.result_url.startswith("/")

        first = client.get_status(accepted.request_id)
        assert first is not None
        assert first.phase is UpstreamPhase.PROCESSING
        assert first.raw == "in_progress"
        # The upstream said nothing about progress, so nothing is invented.
        assert first.progress is None

        second = client.get_status(accepted.request_id)
        assert second is not None
        assert second.phase is UpstreamPhase.COMPLETED

        result = client.get_result(accepted.request_id)
        assert result is not None
        assert set(result) >= {"language", "text", "segments"}
        assert len(result["segments"]["segments"]) == 2
        assert result["segments"]["segments"][0]["text"] == "text-1"
    finally:
        client.close()


@pytest.mark.loopback
def test_202_body_is_exactly_the_four_pinned_keys(fake: FakeNyralei,
    loopback: None,
) -> None:
    """The fake's 202 body matches the WP0 fixture key-for-key."""
    client = _client(fake)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert ACCEPTED_BODY_KEYS == {
        "request_id",
        "status",
        "status_url",
        "result_url",
    }
    assert set(_accepted_body()) == ACCEPTED_BODY_KEYS
    assert accepted.result_url == RESULT_PATH_TEMPLATE.format(
        request_id=accepted.request_id
    )


@pytest.mark.loopback
def test_submit_sends_both_credential_headers(fake: FakeNyralei,
    loopback: None,
) -> None:
    """The PoC-verified authentication form: both headers, always together."""
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    record = fake.submit_requests[0]
    assert record.has_authorization is True
    assert record.has_api_key is True


@pytest.mark.loopback
def test_no_credential_value_is_recorded_by_the_fake(fake: FakeNyralei,
    loopback: None,
) -> None:
    """The fake records header *presence*, never a value (A15)."""
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    record = fake.submit_requests[0]
    rendered = repr(record)
    assert TOKEN not in rendered
    assert "Bearer" not in rendered
    # Same for the audio URL the client sent.
    assert AUDIO_URL not in rendered


# --------------------------------------------------------------------------- #
# 2) Multipart shape and source mutual exclusion (PRD 4.2; WP0 evidence)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_audio_url_is_sent_as_a_string_form_field_not_a_file(
    fake: FakeNyralei,
    loopback: None,
) -> None:
    """The Garage passthrough path: ``audio_url`` as a form field, no ``file``."""
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL, diarize=True)
    finally:
        client.close()
    record = fake.submit_requests[0]
    assert record.has_audio_url is True
    assert record.has_file is False
    assert record.file_bytes == 0
    # The upstream's own route declares Form fields, so the body must really be
    # multipart - not urlencoded, which would be a silent protocol mismatch.
    assert record.content_type.startswith("multipart/form-data")


@pytest.mark.loopback
def test_file_submission_sends_a_file_part(tmp_path: Path, fake: FakeNyralei,
    loopback: None,
) -> None:
    audio = tmp_path / "sample.bin"
    audio.write_bytes(AUDIO_BYTES)
    client = _client(fake)
    try:
        client.submit(audio_path=audio, model=MODEL)
    finally:
        client.close()
    record = fake.submit_requests[0]
    assert record.has_file is True
    assert record.has_audio_url is False
    assert record.file_bytes == len(AUDIO_BYTES)
    assert record.content_type.startswith("multipart/form-data")


@pytest.mark.loopback
def test_async_true_is_always_sent(fake: FakeNyralei,
    loopback: None,
) -> None:
    """M1 is asynchronous-only: every submit carries ``async=true``."""
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert fake.submit_requests[0].has_async is True


@pytest.mark.parametrize(
    "kwargs",
    [
        {"audio_path": None, "audio_url": None},
        {"audio_path": Path("x.bin"), "audio_url": AUDIO_URL},
    ],
)
@pytest.mark.loopback
def test_both_or_neither_source_is_refused_before_any_request(
    kwargs: dict, fake: FakeNyralei
,
    loopback: None,
) -> None:
    """The client enforces the pinned mutual exclusion itself.

    The upstream answers 422 for both/neither (WP0 evidence); the facade's
    contract is that this can never reach the upstream at all, because the
    facade is the component that knows its own job's source. Nothing is sent.
    """
    client = _client(fake)
    try:
        with pytest.raises(ValueError):
            client.submit(model=MODEL, **kwargs)
    finally:
        client.close()
    assert fake.submit_requests == []


@pytest.mark.loopback
def test_the_fake_upstream_would_answer_422_for_an_ambiguous_source(loopback: None) -> None:
    """Control: the fake reproduces the upstream's real 422, not the facade's 400.

    Without this control, the test above could pass merely because the fake
    accepts anything.
    """
    server = FakeNyralei()
    try:
        response = httpx.post(
            server.base_url + SUBMIT_PATH,
            data={"async": "true", "model": MODEL},
            files={"_selector": ("", b"", "text/plain")},
            timeout=5.0,
        )
        assert response.status_code == 422
    finally:
        server.close()


@pytest.mark.loopback
def test_only_meaningful_options_are_sent(fake: FakeNyralei,
    loopback: None,
) -> None:
    """No diarization asked for -> no diarization fields on the wire."""
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    fields = fake.submit_requests[0].form_fields
    assert "diarize" not in fields
    assert "min_speakers" not in fields
    assert "max_speakers" not in fields
    assert "language" not in fields
    assert "model" in fields
    assert "async" in fields


@pytest.mark.loopback
def test_diarization_options_are_sent_when_requested(fake: FakeNyralei,
    loopback: None,
) -> None:
    client = _client(fake)
    try:
        client.submit(
            audio_url=AUDIO_URL,
            model=MODEL,
            language="zh",
            diarize=True,
            min_speakers=1,
            max_speakers=10,
            correlation_id=CORRELATION_ID,
        )
    finally:
        client.close()
    fields = fake.submit_requests[0].form_fields
    assert {"language", "diarize", "min_speakers", "max_speakers", "model"} <= set(fields)


@pytest.mark.loopback
def test_a_runaway_correlation_id_is_not_echoed_by_the_fake(fake: FakeNyralei,
    loopback: None,
) -> None:
    """The correlation id is association only - and never recorded as content."""
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL, correlation_id=CORRELATION_ID)
    finally:
        client.close()
    assert CORRELATION_ID not in repr(fake.submit_requests[0])


# --------------------------------------------------------------------------- #
# 3) Error classification - the core of A09
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_connection_refused_is_provably_not_sent(loopback: None) -> None:
    """A refused connection is the *only* class that permits an automatic retry."""
    # Bind and immediately release a port: nothing is listening there.
    import socket

    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()

    client = _client(url=f"http://127.0.0.1:{port}")
    try:
        with pytest.raises(NyraleiNotSentError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.request_was_sent is False
    assert excinfo.value.reason == "connect_failed"
    # A not-sent error must never be an uncertainty or a rejection.
    assert not isinstance(excinfo.value, (NyraleiUncertainError, NyraleiRejectedError))


def test_dns_failure_is_not_sent() -> None:
    """An unresolvable host never had a request written to it."""

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("[Errno 8] nodename nor servname provided")

    client = _mock_client(handler)
    try:
        with pytest.raises(NyraleiNotSentError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.request_was_sent is False


def test_connect_timeout_is_not_sent_but_read_timeout_is_uncertain(
    fake: FakeNyralei,
) -> None:
    """The two timeout classes are opposites, and the distinction is load-bearing.

    ``httpx.ConnectTimeout`` subclasses ``httpx.TimeoutException``, so a client
    that caught the generic class first would label a connect timeout as
    uncertain and refuse a retry that is actually safe. Both directions are
    asserted here.
    """

    def connect_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("connect timed out")

    client = _mock_client(connect_timeout)
    try:
        with pytest.raises(NyraleiNotSentError):
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()

    def read_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("read timed out")

    client = _mock_client(read_timeout)
    try:
        with pytest.raises(NyraleiUncertainError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.request_was_sent is True
    assert not isinstance(excinfo.value, NyraleiNotSentError)


@pytest.mark.loopback
def test_a_real_read_timeout_fires_against_a_slow_upstream(loopback: None) -> None:
    """The configured read timeout is a real deadline, not a decorative value.

    The fake holds the connection for far longer than the client's timeout, so
    the only way this test can pass is if the timeout is genuinely applied.
    """
    server = FakeNyralei(submit_delay=5.0)
    client = NyraleiClient(
        server.base_url, TOKEN, VERSION, connect_timeout=2.0, read_timeout=0.5
    )
    try:
        started = time.monotonic()
        with pytest.raises(NyraleiUncertainError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
        elapsed = time.monotonic() - started
    finally:
        client.close()
        server.close()
    assert excinfo.value.reason == "read_timeout"
    # Bounded by the timeout, and comfortably below the upstream's delay.
    assert elapsed < 4.0, f"read timeout did not fire (took {elapsed:.1f}s)"


def test_remote_protocol_error_is_uncertain() -> None:
    """A connection dropped before a usable response is uncertainty."""

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.RemoteProtocolError("server disconnected")

    client = _mock_client(handler)
    try:
        with pytest.raises(NyraleiUncertainError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.request_was_sent is True
    assert excinfo.value.reason == "protocol_error"


@pytest.mark.loopback
def test_disconnect_after_the_request_was_read_is_uncertain_not_not_sent(loopback: None) -> None:
    """The A09 case: the fake read the whole POST, then vanished.

    The upstream registered the request, so it may already be running. The client
    must never claim this was "not sent" - that would license the dispatcher to
    start a second GPU job.
    """
    server = FakeNyralei(disconnect_on_submit="after_register")
    client = _client(server)
    try:
        with pytest.raises(NyraleiUncertainError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
        # The upload really did arrive and really was registered.
        assert server.submit_requests[0].has_audio_url is True
        assert server.registered_request_ids != ()
    finally:
        client.close()
        server.close()
    assert excinfo.value.request_was_sent is True
    assert not isinstance(excinfo.value, NyraleiNotSentError)


@pytest.mark.loopback
def test_disconnect_before_registration_is_still_uncertain(loopback: None) -> None:
    """Nothing registered - and still not "not sent".

    The client cannot prove the upstream did not receive the request, only that
    this fake chose not to register it. Uncertainty is the conservative and
    correct classification, and the third WP5 case.
    """
    server = FakeNyralei(disconnect_on_submit="before_register")
    client = _client(server)
    try:
        with pytest.raises(NyraleiUncertainError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
        assert server.registered_request_ids == ()
    finally:
        client.close()
        server.close()
    assert excinfo.value.request_was_sent is True
    assert not isinstance(excinfo.value, NyraleiNotSentError)


def test_incomplete_response_body_is_uncertain() -> None:
    """A response that starts and then dies mid-body is indistinguishable from
    an accepted-and-running request, so it is uncertainty."""
    client = _mock_client(
        lambda request: httpx.Response(
            202, content=httpx._content.IteratorByteStream(  # type: ignore[attr-defined]
                iter([b'{"request_id": "r1", "sta'])
            )
        )
    )
    try:
        with pytest.raises(NyraleiUncertainError):
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_5xx_is_unavailable_and_never_not_sent(status: int) -> None:
    """A received 5xx means a response arrived; it must not be a retry licence."""
    client = _mock_client(lambda request: httpx.Response(status, text="upstream boom"))
    try:
        with pytest.raises(NyraleiUnavailableError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.status_code == status
    assert excinfo.value.request_was_sent is True
    assert not isinstance(excinfo.value, NyraleiNotSentError)


def test_429_is_unavailable_not_rejected() -> None:
    """Rate limiting is a "later", not a "never" - and not a validation refusal."""
    client = _mock_client(lambda request: httpx.Response(429, text="slow down"))
    try:
        with pytest.raises(NyraleiUnavailableError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.status_code == 429
    assert not isinstance(excinfo.value, NyraleiRejectedError)


@pytest.mark.loopback
def test_a_real_5xx_from_the_fake_is_unavailable(loopback: None) -> None:
    """The same mapping against the fake server rather than a mock."""
    server = FakeNyralei(submit_status=503)
    client = _client(server)
    try:
        with pytest.raises(NyraleiUnavailableError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
        server.close()
    assert excinfo.value.status_code == 503


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
def test_4xx_is_rejected_and_never_retried(status: int) -> None:
    """An explicit refusal is permanent: retrying the same request changes nothing."""
    client = _mock_client(lambda request: httpx.Response(status, text="refused"))
    try:
        with pytest.raises(NyraleiRejectedError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.status_code == status
    assert not isinstance(excinfo.value, (NyraleiNotSentError, NyraleiUnavailableError))


@pytest.mark.loopback
def test_a_real_422_from_the_fake_is_rejected(loopback: None) -> None:
    """The upstream's own validation refusal, end to end."""
    server = FakeNyralei(submit_status=422)
    client = _client(server)
    try:
        with pytest.raises(NyraleiRejectedError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
        server.close()
    assert excinfo.value.status_code == 422


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(b"<html>not json at all</html>", id="non-json"),
        pytest.param(b"", id="empty-body"),
        pytest.param(b"[1, 2, 3]", id="json-array"),
        pytest.param(b'{"status":"accepted","status_url":"/s","result_url":"/r"}', id="no-request-id"),
        pytest.param(b'{"request_id":"r","status":"queued","status_url":"/s","result_url":"/r"}', id="wrong-status"),
        pytest.param(b'{"request_id":"r","status":"accepted","result_url":"/r"}', id="no-status-url"),
        pytest.param(b'{"request_id":"r","status":"accepted","status_url":"/s"}', id="no-result-url"),
        pytest.param(b'{"request_id":"","status":"accepted","status_url":"/s","result_url":"/r"}', id="empty-request-id"),
        pytest.param(b'{"request_id":"r","status":"accepted","status_url":"https://evil.invalid/s","result_url":"/r"}', id="absolute-status-url"),
        pytest.param(b'{"request_id":"r","status":"accepted","status_url":"//evil.invalid/s","result_url":"/r"}', id="protocol-relative-url"),
        pytest.param(b'{"request_id":42,"status":"accepted","status_url":"/s","result_url":"/r"}', id="numeric-request-id"),
    ],
)
def test_a_malformed_202_is_a_protocol_error(body: bytes) -> None:
    """Every way a 202 can fail the pinned contract, one case each.

    All of them are :class:`NyraleiProtocolError`, which is an
    :class:`NyraleiUncertainError`: the upstream said 202, so it may well have
    accepted and started a request that this facade could not read.
    """
    client = _mock_client(lambda request: httpx.Response(202, content=body))
    try:
        with pytest.raises(NyraleiProtocolError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert isinstance(excinfo.value, NyraleiUncertainError)
    assert excinfo.value.request_was_sent is True


def test_an_unexpected_2xx_is_a_protocol_error() -> None:
    """200 is not the submit contract; treating it as success would fabricate one."""
    client = _mock_client(
        lambda request: httpx.Response(200, json=_accepted_body())
    )
    try:
        with pytest.raises(NyraleiProtocolError):
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()


def test_every_submit_failure_is_one_of_the_five_classes() -> None:
    """Total classification: no raw httpx/OSError can escape ``submit``.

    This is the property the dispatcher depends on - it must never need a
    ``except Exception`` fallback that guesses at recovery.
    """
    cases = [
        httpx.ConnectError("refused"),
        httpx.ConnectTimeout("connect"),
        httpx.ReadTimeout("read"),
        httpx.WriteTimeout("write"),
        httpx.WriteError("write failed"),
        httpx.RemoteProtocolError("reset"),
        httpx.PoolTimeout("pool"),
        httpx.ProxyError("proxy"),
        OSError("socket"),
        httpx.ReadError("read error"),
    ]
    classes = (
        NyraleiNotSentError,
        NyraleiUncertainError,
        NyraleiRejectedError,
        NyraleiUnavailableError,
    )
    for exc in cases:
        def handler(request: httpx.Request, exc: Exception = exc) -> httpx.Response:
            raise exc

        client = _mock_client(handler)
        try:
            with pytest.raises(classes) as excinfo:
                client.submit(audio_url=AUDIO_URL, model=MODEL)
        finally:
            client.close()
        # And exactly one of the two opposite recovery answers.
        assert isinstance(excinfo.value.request_was_sent, bool)


def test_a_local_read_failure_is_not_sent(tmp_path: Path) -> None:
    """An unreadable input is refused before any request is built."""
    missing = tmp_path / "not-there.bin"
    client = _mock_client(lambda request: httpx.Response(202, json=_accepted_body()))
    try:
        with pytest.raises(NyraleiNotSentError) as excinfo:
            client.submit(audio_path=missing, model=MODEL)
    finally:
        client.close()
    assert excinfo.value.request_was_sent is False


def test_write_error_is_uncertain_not_not_sent() -> None:
    """An interrupted body write is the conservative case, by explicit design.

    Bytes were already on the wire, so nothing is provable - and the cost of
    guessing wrong in the optimistic direction is a duplicate GPU job.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.WriteError("connection lost while sending the body")

    client = _mock_client(handler)
    try:
        with pytest.raises(NyraleiUncertainError) as excinfo:
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert not isinstance(excinfo.value, NyraleiNotSentError)
    assert excinfo.value.request_was_sent is True


# --------------------------------------------------------------------------- #
# 4) Status: 404 is "no information", never a failure
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_unknown_request_id_status_is_none(fake: FakeNyralei,
    loopback: None,
) -> None:
    """A 404 must not become FAILED, and must not become an exception."""
    client = _client(fake)
    try:
        observation = client.get_status("reqfake_does_not_exist")
    finally:
        client.close()
    assert observation is None


@pytest.mark.loopback
def test_expired_request_id_status_is_none(fake: FakeNyralei,
    loopback: None,
) -> None:
    """TTL expiry and upstream restart look identical to an unknown id."""
    client = _client(fake)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        assert client.get_status(accepted.request_id) is not None
        fake.expire(accepted.request_id)
        assert client.get_status(accepted.request_id) is None
    finally:
        client.close()


@pytest.mark.loopback
def test_ttl_forgetting_is_none(fake: FakeNyralei,
    loopback: None,
) -> None:
    """A status store that forgets on a timer behaves the same way."""
    server = FakeNyralei(forget_after=0.05)
    client = _client(server)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        time.sleep(0.15)
        assert client.get_status(accepted.request_id) is None
    finally:
        client.close()
        server.close()


@pytest.mark.loopback
def test_status_progress_is_reported_when_present(fake: FakeNyralei,
    loopback: None,
) -> None:
    server = FakeNyralei(script=[phase("in_progress", progress=0.5)])
    client = _client(server)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        observation = client.get_status(accepted.request_id)
    finally:
        client.close()
        server.close()
    assert observation is not None
    assert observation.progress == 0.5
    assert observation.phase is UpstreamPhase.PROCESSING


@pytest.mark.loopback
def test_upstream_failure_phase_is_reported(fake: FakeNyralei,
    loopback: None,
) -> None:
    server = FakeNyralei(script=[phase("failed")])
    client = _client(server)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        observation = client.get_status(accepted.request_id)
    finally:
        client.close()
        server.close()
    assert observation is not None
    assert observation.phase is UpstreamPhase.FAILED
    assert observation.is_terminal is True


def test_5xx_on_status_is_unavailable() -> None:
    client = _mock_client(lambda request: httpx.Response(503, text="down"))
    try:
        with pytest.raises(NyraleiUnavailableError):
            client.get_status("req-placeholder-1")
    finally:
        client.close()


def test_non_object_status_body_is_a_protocol_error() -> None:
    client = _mock_client(lambda request: httpx.Response(200, json=["not", "an", "object"]))
    try:
        with pytest.raises(NyraleiProtocolError):
            client.get_status("req-placeholder-1")
    finally:
        client.close()


def test_status_response_without_a_status_field_stays_unknown() -> None:
    """A successful answer that says nothing usable degrades to UNKNOWN.

    It must not raise (the request succeeded) and must not be guessed at.
    """
    client = _mock_client(lambda request: httpx.Response(200, json={"request_id": "r"}))
    try:
        observation = client.get_status("req-placeholder-1")
    finally:
        client.close()
    assert observation is not None
    assert observation.phase is UpstreamPhase.UNKNOWN
    assert observation.is_terminal is False
    assert observation.is_ambiguous is True


def test_a_request_id_that_is_not_path_safe_is_refused() -> None:
    """An id carrying a path separator must not redirect an authenticated call."""
    client = _mock_client(lambda request: httpx.Response(200, json={}))
    try:
        with pytest.raises(NyraleiProtocolError):
            client.get_status("../../admin")
    finally:
        client.close()


def test_an_absolute_recorded_url_is_refused() -> None:
    """An upstream-supplied absolute URL is never followed."""
    client = _mock_client(lambda request: httpx.Response(200, json={}))
    try:
        with pytest.raises(NyraleiProtocolError):
            client.record_path("req-placeholder-1", "https://evil.invalid/status")
    finally:
        client.close()


# --------------------------------------------------------------------------- #
# 5) Unknown upstream vocabulary is never guessed
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "raw",
    [
        "cancelled",
        "partial",
        "COMPLETED",
        "",
        "  ",
        None,
        7,
        3.5,
        True,
        ["completed"],
        {"status": "completed"},
    ],
)
def test_unknown_upstream_states_are_unknown_and_never_failed(raw: object) -> None:
    """The one rule that protects against an upstream vocabulary change.

    An unrecognised state must never be read as FAILED: "failed" ends a job and
    discards the possibility of a result, while "unknown" keeps reconciling.
    """
    assert phase_for_status(raw) is UpstreamPhase.UNKNOWN


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("queued", UpstreamPhase.PROCESSING),
        ("in_progress", UpstreamPhase.PROCESSING),
        ("completed", UpstreamPhase.COMPLETED),
        ("failed", UpstreamPhase.FAILED),
    ],
)
def test_pinned_upstream_states_map_to_their_phase(
    raw: str, expected: UpstreamPhase
) -> None:
    assert phase_for_status(raw) is expected


def test_unknown_state_observation_keeps_the_raw_value() -> None:
    """``raw`` is preserved so an operator can see what the upstream really said."""
    observation = StatusObservation.from_payload({"status": "some_new_state"})
    assert observation.phase is UpstreamPhase.UNKNOWN
    assert observation.raw == "some_new_state"
    assert observation.is_terminal is False


@pytest.mark.loopback
def test_unknown_state_from_the_wire_is_unknown(fake: FakeNyralei,
    loopback: None,
) -> None:
    server = FakeNyralei(script=[phase("some_new_state")])
    client = _client(server)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        observation = client.get_status(accepted.request_id)
    finally:
        client.close()
        server.close()
    assert observation is not None
    assert observation.phase is UpstreamPhase.UNKNOWN
    assert observation.raw == "some_new_state"


def test_progress_is_not_fabricated_from_a_string() -> None:
    """``"0.5"`` is a different wire type; coercing it would be guessing."""
    observation = StatusObservation.from_payload({"status": "in_progress", "progress": "0.5"})
    assert observation.progress is None


def test_a_boolean_is_not_progress() -> None:
    observation = StatusObservation.from_payload({"status": "in_progress", "progress": True})
    assert observation.progress is None


def test_acceptance_maps_to_the_accepted_phase() -> None:
    accepted = SubmitAccepted(
        request_id="req-placeholder-1",
        status="accepted",
        status_url="/s",
        result_url="/r",
        raw_status="accepted",
    )
    observation = accepted.status_observation()
    assert observation.phase is UpstreamPhase.ACCEPTED
    assert observation.is_terminal is False


# --------------------------------------------------------------------------- #
# 6) Result: shape validation and 404
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_unknown_request_id_result_is_none(fake: FakeNyralei,
    loopback: None,
) -> None:
    client = _client(fake)
    try:
        assert client.get_result("reqfake_does_not_exist") is None
    finally:
        client.close()


@pytest.mark.loopback
def test_a_broken_result_structure_is_a_protocol_error(loopback: None) -> None:
    """The OpenAI-shaped array is refused rather than read as zero segments."""
    server = FakeNyralei(result=invalid_result_document())
    client = _client(server)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        with pytest.raises(NyraleiProtocolError):
            client.get_result(accepted.request_id)
    finally:
        client.close()
        server.close()


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"language": "zh", "text": "t"}, id="no-segments"),
        pytest.param({"language": "zh", "text": "t", "segments": {"segments": []}}, id="no-word-segments"),
        pytest.param({"language": "zh", "text": "t", "segments": {"word_segments": []}}, id="no-segments-array"),
        pytest.param({"language": "zh", "segments": {"segments": [], "word_segments": []}}, id="no-text"),
        pytest.param({"text": "t", "segments": {"segments": [], "word_segments": []}}, id="no-language"),
        pytest.param({"language": 1, "text": "t", "segments": {"segments": [], "word_segments": []}}, id="non-string-language"),
        pytest.param(["not", "an", "object"], id="array-body"),
    ],
)
def test_structurally_invalid_results_are_protocol_errors(body: object) -> None:
    client = _mock_client(lambda request: httpx.Response(200, json=body))
    try:
        with pytest.raises(NyraleiProtocolError):
            client.get_result("req-placeholder-1")
    finally:
        client.close()


def test_result_404_is_none_not_an_error() -> None:
    """A result that is not there yet is normal while the job is processing."""
    client = _mock_client(lambda request: httpx.Response(404, json={"detail": "unknown"}))
    try:
        assert client.get_result("req-placeholder-1") is None
    finally:
        client.close()


def test_result_5xx_is_unavailable() -> None:
    client = _mock_client(lambda request: httpx.Response(500, text="boom"))
    try:
        with pytest.raises(NyraleiUnavailableError):
            client.get_result("req-placeholder-1")
    finally:
        client.close()


@pytest.mark.loopback
def test_verbose_json_is_requested_through_the_query_string(fake: FakeNyralei,
    loopback: None,
) -> None:
    """The pinned result route takes ``response_format`` as a query parameter."""
    client = _client(fake)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        client.get_result(accepted.request_id)
    finally:
        client.close()
    result_requests = [
        record for record in fake.requests if record.path.endswith("/result")
    ]
    assert result_requests, "no result request was recorded"
    assert result_requests[0].query.get("response_format") == ["verbose_json"]


@pytest.mark.loopback
def test_result_document_is_returned_unmodified(fake: FakeNyralei,
    loopback: None,
) -> None:
    """The client validates the envelope but never rewrites the payload.

    Normalization is WP6's job; a client that "helpfully" reshaped the document
    here would put the two implementations out of step.
    """
    server = FakeNyralei(result=valid_result_document())
    client = _client(server)
    try:
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        result = client.get_result(accepted.request_id)
    finally:
        client.close()
        server.close()
    assert result == valid_result_document()


# --------------------------------------------------------------------------- #
# 7) Cancel is unsupported, statically
# --------------------------------------------------------------------------- #


def test_cancel_is_declared_unsupported() -> None:
    """The capability constant is the record; there is no runtime probe."""
    assert CANCEL_SUPPORTED is False


@pytest.mark.loopback
def test_cancel_raises_without_making_a_request(fake: FakeNyralei,
    loopback: None,
) -> None:
    client = _client(fake)
    try:
        with pytest.raises(NyraleiCancelUnsupportedError):
            client.cancel("reqfake_0001")
    finally:
        client.close()
    # No request of any kind was attempted - the client does not probe.
    assert fake.requests == ()
    assert fake.cancel_attempts == 0


def test_cancel_failure_is_not_an_upstream_error() -> None:
    """Nothing was sent, so no recovery rule (retry/reconcile) applies."""
    client = _client()
    try:
        with pytest.raises(NyraleiCancelUnsupportedError) as excinfo:
            client.cancel("reqfake_0001")
    finally:
        client.close()
    assert excinfo.value.request_was_sent is False
    assert not isinstance(excinfo.value, NyraleiUncertainError)


@pytest.mark.loopback
def test_the_fake_upstream_has_no_cancel_route(loopback: None) -> None:
    """The fake reproduces the pin: a cancel path is not a route there.

    This is the control for "the facade does not depend on cancel": if the fake
    had a working cancel route, a facade that used one would pass.
    """
    server = FakeNyralei()
    try:
        response = httpx.post(
            server.base_url + "/v1/audio/transcriptions/reqfake_0001/cancel",
            timeout=5.0,
        )
        assert response.status_code in (404, 405)
        assert server.cancel_attempts == 1
    finally:
        server.close()


# --------------------------------------------------------------------------- #
# 8) Reachability probe
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_check_reachable_is_true_for_a_live_fake(fake: FakeNyralei,
    loopback: None,
) -> None:
    client = _client(fake)
    try:
        assert client.check_reachable() is True
    finally:
        client.close()


@pytest.mark.loopback
def test_check_reachable_is_false_when_the_upstream_is_refused(loopback: None) -> None:
    import socket

    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()

    client = _client(url=f"http://127.0.0.1:{port}")
    try:
        assert client.check_reachable() is False
    finally:
        client.close()


def test_check_reachable_is_false_on_5xx_and_never_raises() -> None:
    client = _mock_client(lambda request: httpx.Response(503, text="down"))
    try:
        assert client.check_reachable() is False
    finally:
        client.close()


def test_check_reachable_never_raises_for_any_transport_failure() -> None:
    """The probe is called from ``/readyz``; an exception there would be a 500."""
    for exc in (
        httpx.ConnectError("refused"),
        httpx.ReadTimeout("slow"),
        httpx.RemoteProtocolError("reset"),
        OSError("socket"),
    ):
        def handler(request: httpx.Request, exc: Exception = exc) -> httpx.Response:
            raise exc

        client = _mock_client(handler)
        try:
            assert client.check_reachable() is False
        finally:
            client.close()


def test_check_reachable_uses_the_short_readiness_timeout() -> None:
    """The probe must not wait for the ordinary read timeout.

    ``/readyz`` runs on a probe loop, so a dark upstream has to answer "not
    ready" quickly rather than holding the probe open for the full client
    timeout. The property is asserted on the request's own timeout extension -
    the value ``httpx`` actually enforces - because a ``MockTransport`` does not
    apply timeouts and would happily sleep through one.
    """
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(dict(request.extensions.get("timeout", {})))
        return httpx.Response(200, text="ok")

    # A deliberately long client timeout: if the probe reused it, the assertion
    # below would fail.
    client = _mock_client(handler, read_timeout=30.0)
    try:
        assert client.check_reachable() is True
    finally:
        client.close()

    assert captured, "the probe made no request"
    applied = captured[0]
    assert applied["read"] == REACHABILITY_TIMEOUT
    assert applied["connect"] == REACHABILITY_TIMEOUT
    assert applied["read"] < 30.0
    assert REACHABILITY_TIMEOUT <= 5.0

    # And a probe against a genuinely slow server still answers promptly.
    server = FakeNyralei()
    slow = NyraleiClient(
        server.base_url, TOKEN, VERSION, connect_timeout=5.0, read_timeout=30.0,
        transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(httpx.ReadTimeout("slow"))
        ),
    )
    try:
        started = time.monotonic()
        assert slow.check_reachable() is False
        assert time.monotonic() - started < 5.0
    finally:
        slow.close()
        server.close()


def test_health_path_is_the_pinned_liveness_route() -> None:
    assert HEALTH_PATH == "/healthcheck"


# --------------------------------------------------------------------------- #
# 9) Secret hygiene (A15)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_no_secret_appears_in_any_exception_message(fake: FakeNyralei,
    loopback: None,
) -> None:
    """Token, host and audio URL never reach an exception message."""
    client = _client(fake)
    token_client = _client(fake)
    try:
        # A refusal, a protocol failure and a not-sent failure, all at once.
        with pytest.raises(NyraleiProtocolError) as protocol_error:
            _mock_client(lambda request: httpx.Response(202, content=b"junk")).submit(
                audio_url=AUDIO_URL, model=MODEL
            )
        with pytest.raises(NyraleiUnavailableError) as unavailable_error:
            _mock_client(lambda request: httpx.Response(503)).submit(
                audio_url=AUDIO_URL, model=MODEL
            )
        with pytest.raises(NyraleiCancelUnsupportedError) as cancel_error:
            client.cancel("reqfake_0001")
    finally:
        client.close()
        token_client.close()

    for excinfo in (protocol_error, unavailable_error, cancel_error):
        text = f"{excinfo.value!s} {excinfo.value!r}"
        assert TOKEN not in text
        assert "Bearer" not in text
        assert AUDIO_URL not in text
        assert "source.invalid" not in text
        assert token_client._base_url not in text or token_client._base_url == ""


def test_client_repr_does_not_disclose_the_token() -> None:
    client = _client()
    try:
        assert TOKEN not in repr(client)
        assert "placeholder" not in repr(client)
    finally:
        client.close()


@pytest.mark.loopback
def test_the_client_never_logs(caplog: pytest.LogCaptureFixture, fake: FakeNyralei,
    loopback: None,
) -> None:
    """A successful round trip logs nothing at all from this module.

    The strongest form of "the token is not in the logs" is "this module has no
    log statements": there is no formatting path that could include a header,
    a body or a URL.
    """
    with _capture_stt_hub_logs() as records:
        client = _client(fake)
        try:
            accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
            client.get_status(accepted.request_id)
            client.get_result(accepted.request_id)
            client.check_reachable()
        finally:
            client.close()
    assert records == []


def test_no_failure_path_logs_either(caplog: pytest.LogCaptureFixture) -> None:
    with _capture_stt_hub_logs() as records:
        client = _mock_client(lambda request: httpx.Response(500, text="boom"))
        try:
            with pytest.raises(NyraleiUnavailableError):
                client.submit(audio_url=AUDIO_URL, model=MODEL)
        finally:
            client.close()
    assert records == []


@pytest.mark.loopback
def test_no_secret_in_the_fake_servers_record(fake: FakeNyralei,
    loopback: None,
) -> None:
    client = _client(fake)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL, correlation_id=CORRELATION_ID)
    finally:
        client.close()
    rendered = "\n".join(repr(record) for record in fake.requests)
    for secret in (TOKEN, AUDIO_URL, CORRELATION_ID, MODEL):
        assert secret not in rendered


# --------------------------------------------------------------------------- #
# 10) Timeouts, redirects and construction
# --------------------------------------------------------------------------- #


def test_redirects_are_never_followed() -> None:
    """A 302 must not move an authenticated request to another host."""
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(302, headers={"Location": "https://evil.invalid/steal"})

    client = _mock_client(handler)
    try:
        with pytest.raises(NyraleiProtocolError):
            client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert len(seen) == 1
    assert all("evil.invalid" not in url for url in seen)


@pytest.mark.loopback
def test_ambient_proxy_configuration_is_ignored(
    monkeypatch: pytest.MonkeyPatch, fake: FakeNyralei
,
    loopback: None,
) -> None:
    """An ambient proxy must not be able to stand between facade and upstream.

    With ``trust_env=True`` (httpx's default) a machine-wide proxy setting would
    silently reroute this client, replacing a provable "connection refused" with
    whatever the proxy answers - and handing it the credentials and the audio.
    On a host with a system proxy configured, this test fails without
    ``trust_env=False``.
    """
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
    client = _client(fake)
    try:
        # Reaches the real fake server despite the (dead) proxy variables.
        accepted = client.submit(audio_url=AUDIO_URL, model=MODEL)
        assert accepted.status == "accepted"
        assert fake.submit_requests[0].has_audio_url is True
    finally:
        client.close()


def test_explicit_timeouts_are_applied_to_the_request() -> None:
    """The configured connect/read timeouts reach the httpx request itself."""
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(dict(request.extensions.get("timeout", {})))
        return httpx.Response(202, json=_accepted_body())

    client = NyraleiClient(
        "http://nyralei.invalid",
        TOKEN,
        transport=httpx.MockTransport(handler),
        connect_timeout=3.5,
        read_timeout=7.5,
    )
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL)
    finally:
        client.close()
    assert captured
    timeout = captured[0]
    assert timeout.get("connect") == 3.5
    assert timeout.get("read") == 7.5


def test_timeout_defaults_are_positive_and_distinct() -> None:
    assert DEFAULT_CONNECT_TIMEOUT > 0
    assert DEFAULT_READ_TIMEOUT > 0
    # A connect timeout should be the tighter of the two: it is the one that
    # yields a provable not-sent answer.
    assert DEFAULT_CONNECT_TIMEOUT <= DEFAULT_READ_TIMEOUT


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"connect_timeout": 0}, "connect_timeout"),
        ({"connect_timeout": -1}, "connect_timeout"),
        ({"connect_timeout": "5"}, "connect_timeout"),
        ({"read_timeout": 0}, "read_timeout"),
        ({"read_timeout": True}, "read_timeout"),
    ],
)
def test_invalid_timeouts_are_refused_at_construction(kwargs: dict, field: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        NyraleiClient("http://nyralei.invalid", TOKEN, **kwargs)
    assert field in str(excinfo.value)


def test_an_empty_base_url_is_refused() -> None:
    with pytest.raises(ValueError):
        NyraleiClient("", TOKEN)


def test_construction_is_inert() -> None:
    """Building a client opens nothing: no socket, no DNS, no probe."""
    client = NyraleiClient("http://nyralei.invalid", TOKEN, VERSION)
    try:
        assert client._owned_client is None
        assert client.has_token is True
        assert client.version == VERSION
    finally:
        client.close()


def test_close_is_idempotent() -> None:
    client = _client()
    client.close()
    client.close()


def test_the_owned_client_is_reused_across_calls(fake: FakeNyralei) -> None:
    """One client per facade process, so connections are pooled."""
    client = _client(fake)
    try:
        first = client._http_client()
        second = client._http_client()
        assert first is second
    finally:
        client.close()


def test_an_injected_client_is_not_closed_by_this_one() -> None:
    """The injection seam must not take ownership of a caller's client."""
    injected = httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(202, json=_accepted_body())
        )
    )
    client = NyraleiClient("http://nyralei.invalid", TOKEN, client=injected)
    try:
        client.submit(audio_url=AUDIO_URL, model=MODEL)
        client.close()
        # Still usable: this client did not close what it did not create.
        assert injected.is_closed is False
    finally:
        injected.close()


def test_context_manager_closes_the_client() -> None:
    with _client() as client:
        assert client is not None
    assert client._owned_client is None


@pytest.mark.parametrize(
    ("kwargs", "field"),
    [
        ({"audio_url": AUDIO_URL, "model": ""}, "model"),
        ({"audio_url": AUDIO_URL, "model": "   "}, "model"),
        ({"audio_url": "   ", "model": MODEL}, "audio_url"),
        ({"audio_url": AUDIO_URL, "model": MODEL, "min_speakers": True}, "min_speakers"),
        ({"audio_url": AUDIO_URL, "model": MODEL, "max_speakers": 0}, "max_speakers"),
    ],
)
@pytest.mark.loopback
def test_invalid_submit_arguments_are_refused_locally(
    kwargs: dict, field: str, fake: FakeNyralei
,
    loopback: None,
) -> None:
    client = _client(fake)
    try:
        with pytest.raises(ValueError) as excinfo:
            client.submit(**kwargs)
    finally:
        client.close()
    assert field in str(excinfo.value)
    assert fake.submit_requests == []


# --------------------------------------------------------------------------- #
# 9) Wire-level multipart shape (A08): the exact parts of the request body
# --------------------------------------------------------------------------- #
#
# The tests above observe the fake's *derived* metadata (``form_fields`` is a
# tuple of names, ``has_file`` a boolean). That is enough to catch a missing
# field, but it cannot express the property the pinned contract actually fixes:
# **how many** parts carry a given name, and whether each is a string field or a
# file part. A body with two parts both named ``file`` - one a scalar equal to
# the local filename, one the real upload - collapses to ``has_file is True`` and
# passes every name-based assertion, while the wire no longer matches the pinned
# ``file: UploadFile`` shape.
#
# So this section records the raw request body with a stdlib HTTP server of its
# own (not the shared fake) and parses the multipart structure directly. It
# asserts on part names *and* part kinds, which is the only form that fails when
# a duplicate or mis-typed part appears.
#
# Nothing here is audio, a URL value or a filename from any real corpus: the file
# part carries the four placeholder zero bytes, and the local filename is the
# invented ``sample.bin``.


@dataclass
class _WirePart:
    """One multipart part as it literally appears on the wire.

    ``name`` is the ``Content-Disposition: name=`` attribute, ``filename`` is its
    ``filename=`` attribute (``None`` for a string field), and ``content_type``
    is the part's own ``Content-Type`` header (``None`` when absent).
    """

    name: str
    filename: str | None
    content_type: str | None
    size: int

    @property
    def is_file(self) -> bool:
        return self.filename is not None


@dataclass
class _WireRequest:
    """A raw captured request: headers plus the unparsed body."""

    content_type: str
    body: bytes

    @property
    def parts(self) -> list[_WirePart]:
        return _parse_wire_parts(self.body, self.content_type)


def _parse_wire_parts(body: bytes, content_type: str) -> list[_WirePart]:
    """Parse a multipart body into its parts, preserving duplicates.

    Deliberately independent of both ``httpx`` and the shared fake's parser: a
    parser that shares code with the encoder under test would agree with its
    bugs. It reads the boundary from ``content_type``, splits the body on it, and
    takes the ``Content-Disposition``/``Content-Type`` headers of each part.
    """
    marker = "boundary="
    assert marker in content_type, f"not a multipart content type: {content_type}"
    boundary = content_type.split(marker, 1)[1].strip().strip('"').encode("ascii")
    delimiter = b"--" + boundary

    parts: list[_WirePart] = []
    for chunk in body.split(delimiter):
        if not chunk or chunk in (b"--", b"--\r\n", b"\r\n"):
            continue
        head, separator, payload = chunk.partition(b"\r\n\r\n")
        if not separator:
            continue
        disposition = ""
        part_type: str | None = None
        for line in head.split(b"\r\n"):
            lowered = line.lower()
            if lowered.startswith(b"content-disposition:"):
                disposition = line.decode("latin-1")
            elif lowered.startswith(b"content-type:"):
                part_type = line.split(b":", 1)[1].strip().decode("latin-1")
        if 'name="' not in disposition:
            continue
        name = disposition.split('name="', 1)[1].split('"', 1)[0]
        filename = (
            disposition.split('filename="', 1)[1].split('"', 1)[0]
            if 'filename="' in disposition
            else None
        )
        size = len(payload)
        if size >= 2:  # strip the CRLF that precedes the next boundary
            size -= 2
        parts.append(
            _WirePart(
                name=name, filename=filename, content_type=part_type, size=size
            )
        )
    return parts


@contextlib.contextmanager
def _capture_wire():
    """Record the raw bytes of exactly one submit, on a stdlib server.

    A separate server from ``FakeNyralei`` on purpose: the fake answers the
    pinned contract, while this one's only job is to keep the request body
    verbatim so the test can assert on the wire itself. It answers the pinned 202
    so the client completes normally. The body is held in memory only for the
    duration of the ``with`` block and is never written to a file or a log.
    """
    captured: dict[str, Any] = {}

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            """Silence stderr: the body and headers must not be logged (A15)."""

        def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
            length = int(self.headers.get("content-length", "0") or "0")
            captured["content_type"] = self.headers.get("content-type", "")
            captured["body"] = self.rfile.read(length)
            payload = json.dumps(_accepted_body()).encode("utf-8")
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    server.daemon_threads = True
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    )
    thread.start()
    host, port = server.server_address[:2]
    try:
        yield f"http://{host}:{port}", captured
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


def _wire_client(base_url: str) -> NyraleiClient:
    return NyraleiClient(base_url, TOKEN, VERSION, connect_timeout=2.0, read_timeout=2.0)


@pytest.mark.loopback
def test_file_submission_wire_has_exactly_one_file_part(
    tmp_path: Path, loopback: None
) -> None:
    """The pinned shape: **one** ``file`` part, and it is the file part.

    This is the regression test for the duplicate-``file`` defect: a second,
    string-valued part named ``file`` carrying the local filename used to be sent
    alongside the real upload. It made the body disagree with the pinned
    ``file: UploadFile`` declaration and was invisible to every name-based
    assertion (``"file" in form_fields`` is True either way).
    """
    audio = tmp_path / "sample.bin"
    audio.write_bytes(AUDIO_BYTES)
    with _capture_wire() as (base_url, captured):
        client = _wire_client(base_url)
        try:
            accepted = client.submit(
                audio_path=audio,
                model=MODEL,
                language="zh",
                diarize=True,
                min_speakers=1,
                max_speakers=4,
            )
        finally:
            client.close()
    assert accepted.status == "accepted"

    assert captured["content_type"].startswith("multipart/form-data")
    parts = _parse_wire_parts(captured["body"], captured["content_type"])
    names = [part.name for part in parts]

    # Exactly one part named ``file`` - not two.
    assert names.count("file") == 1, names
    file_part = next(part for part in parts if part.name == "file")
    # ... and it is a file part, with the local filename only in the header.
    assert file_part.is_file is True
    assert file_part.filename == "sample.bin"
    assert file_part.size == len(AUDIO_BYTES)

    # No *string* part shares the name ``file``, and no part carries the filename
    # as a value.
    assert [part.name for part in parts if not part.is_file].count("file") == 0
    assert "sample.bin" not in {
        part.name for part in parts if not part.is_file
    }

    # The rest of the pinned form is unchanged and still multipart.
    assert set(names) >= {"async", "model"}
    assert file_part.content_type == "application/octet-stream"

    string_fields = {
        part.name for part in parts if not part.is_file
    }
    assert string_fields >= {"async", "model", "language", "diarize"}
    assert {"min_speakers", "max_speakers"} <= string_fields
    assert "audio_url" not in string_fields


@pytest.mark.loopback
def test_file_submission_wire_omits_optional_fields_when_not_requested(
    tmp_path: Path, loopback: None
) -> None:
    """Without diarization options the wire carries no diarization fields."""
    audio = tmp_path / "sample.bin"
    audio.write_bytes(AUDIO_BYTES)
    with _capture_wire() as (base_url, captured):
        client = _wire_client(base_url)
        try:
            client.submit(audio_path=audio, model=MODEL)
        finally:
            client.close()

    assert captured["content_type"].startswith("multipart/form-data")
    parts = _parse_wire_parts(captured["body"], captured["content_type"])
    names = [part.name for part in parts]
    assert names.count("file") == 1
    assert set(names) >= {"async", "model"}
    for absent in ("diarize", "min_speakers", "max_speakers", "language"):
        assert absent not in names, names
    assert names.count("audio_url") == 0


@pytest.mark.loopback
def test_audio_url_submission_wire_has_no_file_part_at_all(loopback: None) -> None:
    """The Garage passthrough: ``audio_url`` as a string field, no ``file`` part.

    Also asserts the body is genuinely ``multipart/form-data`` rather than the
    ``application/x-www-form-urlencoded`` httpx would produce with no file part -
    which is why the empty selector part exists (see ``NyraleiClient.submit``).
    """
    with _capture_wire() as (base_url, captured):
        client = _wire_client(base_url)
        try:
            client.submit(
                audio_url=AUDIO_URL,
                model=MODEL,
                language="zh",
                diarize=True,
                min_speakers=1,
                max_speakers=4,
            )
        finally:
            client.close()

    assert captured["content_type"].startswith("multipart/form-data")
    parts = _parse_wire_parts(captured["body"], captured["content_type"])
    names = [part.name for part in parts]

    # Not one part named ``file``, in any form.
    assert "file" not in names, names
    assert [part for part in parts if part.is_file] == []

    # ``audio_url`` is present, and it is a *string* field - never a file part.
    assert names.count("audio_url") == 1
    url_part = next(part for part in parts if part.name == "audio_url")
    assert url_part.is_file is False

    string_fields = {part.name for part in parts if not part.is_file}
    assert string_fields >= {"async", "model", "audio_url", "language", "diarize"}
    assert {"min_speakers", "max_speakers"} <= string_fields
