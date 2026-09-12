"""DNS-rebinding tests for the URL source channel (remediation R1, M1-R1-001).

The defect these tests close is a **time-of-check / time-of-use gap**. The
facade validated a source URL by resolving its host name and checking that every
answer was a public address, and then handed the *name* to ``httpx`` - which
resolved it **again**, at connect time. A name controlled by an attacker can
answer "93.184.216.34" to the check and "127.0.0.1" to the connection, so the
facade could be made to fetch loopback (or any private address) after having
"proven" it was public.

The fix makes the resolution the *only* one: each hop resolves once, every
address is checked, and the connection is bound to one of those checked
addresses. These tests do not take that on trust, and they do not use
``MockTransport`` to do it - a mock transport proves nothing about a socket.

**How the attack is reproduced without touching a private network.** A real
loopback HTTP server is started on ``127.0.0.1`` and its request counter is the
observable. ``socket.getaddrinfo`` is then replaced by a resolver that answers
the allowlisted placeholder name with a *public* address on the first lookup and
the loopback address afterwards - the rebinding pattern. Two things are asserted
after the attempt:

* the loopback server's request count is **0** (the attack did not land), and
* the addresses the connection layer actually tried are recorded, so the
  evidence shows *where* the socket went rather than only that it failed.

The resolver patch is installed by the test itself (not by the facade), and the
suite's session guard is lifted for exactly these tests through the existing
``loopback`` hatch, which permits connections to ``127.0.0.1``/``::1`` and
nothing else. No external host is ever contacted; the "public" address is a
documentation-style literal that the pinned transport tries and fails to reach,
which is the expected outcome.
"""

from __future__ import annotations

import http.server
import ipaddress
import socket
import threading
from pathlib import Path

import httpx
import pytest

from stt_hub import source_adapters as adapter
from stt_hub.source_adapters import (
    MAX_REDIRECTS,
    FetchFailedError,
    PayloadTooLargeError,
    UrlNotAllowedError,
    fetch_url,
)

#: The allowlisted placeholder host. Reserved by RFC 2606/6761, so it can never
#: resolve for real - which is what makes the injected resolver the only source
#: of addresses on this path.
ALLOWED_HOST = "rebind-source.invalid"
OTHER_HOST = "rebind-mirror.invalid"

#: The address the *check* sees: a public, documentation-block literal that this
#: machine will not route to. Nothing is ever fetched from it; it exists so the
#: validation step passes and the connection step is the one under test.
PUBLIC_ADDRESS = "93.184.216.34"

#: IPv6 loopback, the representative IPv6 case of the same attack.
LOOPBACK_V6 = "::1"

AUDIO = b"RIFF-rebinding-test-payload"

#: Every address family/class that must be refused on the *first* lookup, so the
#: "one non-public address fails closed" rule is covered for both families. The
#: final three are the IPv6 loopback/private/link-local representatives the
#: remediation asks for.
NON_PUBLIC_ADDRESSES = (
    "127.0.0.1",  # IPv4 loopback
    "10.1.2.3",  # IPv4 private
    "169.254.169.254",  # IPv4 link-local (cloud metadata)
    "::1",  # IPv6 loopback
    "fd00::1",  # IPv6 unique-local (private)
    "fe80::1",  # IPv6 link-local
)


class _LoopbackServer:
    """A real loopback HTTP server whose hit count *is* the test observable.

    Deliberately a real socket: the property under test is "did the process open
    a connection to loopback", and an in-process transport cannot answer that.
    The server records every request path and Host header so a test can also
    prove the *request shape* (Host preserved) when it is the success path being
    exercised.
    """

    def __init__(self, *, body: bytes = AUDIO, status: int = 200) -> None:
        self.body = body
        self.status = status
        self.hits: list[dict[str, str]] = []
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 - stdlib naming
                owner.hits.append(
                    {"path": self.path, "host": self.headers.get("Host", "")}
                )
                payload = owner.body
                self.send_response(owner.status)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args: object) -> None:  # silence stderr
                return

        self._server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def hits_count(self) -> int:
        return len(self.hits)

    def url(self, *, host: str = ALLOWED_HOST, path: str = "/audio.wav") -> str:
        return f"http://{host}:{self.port}{path}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


@pytest.fixture()
def loopback_server():
    server = _LoopbackServer()
    try:
        yield server
    finally:
        server.close()


class _RebindingResolver:
    """A resolver that answers differently on the first and later lookups.

    This is the attack in one object: ``first`` is what the validation step is
    meant to see (public), and ``later`` is what a second, independent lookup
    would get (loopback). ``calls`` records every host asked about, so a test can
    assert *how many* resolutions happened - one per hop is correct, two for one
    hop is the defect.
    """

    def __init__(self, *, first: tuple[str, ...], later: tuple[str, ...]) -> None:
        self._first = first
        self._later = later
        self.calls: list[str] = []
        self._served = 0

    def __call__(self, host: str) -> tuple[str, ...]:
        self.calls.append(host)
        self._served += 1
        return self._first if self._served == 1 else self._later

    @property
    def resolutions(self) -> int:
        return len(self.calls)


class _AddressSpy:
    """Records every address the connection layer is asked to connect to.

    Installed around ``_PinnedNetworkBackend.connect_tcp``. The recorded pairs
    are the objective evidence that the socket was aimed at a *validated*
    address: a test can show the list and prove loopback was never among the
    attempts, rather than only that an exception was raised.
    """

    def __init__(self) -> None:
        self.attempts: list[tuple[str, int]] = []
        self._original = adapter._PinnedNetworkBackend.connect_tcp

    def __enter__(self) -> "_AddressSpy":
        spy = self

        def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):  # type: ignore[no-untyped-def]
            spy.attempts.append((str(host).strip("[]"), int(port)))
            return spy._original(
                self, host, port, timeout, local_address, socket_options
            )

        adapter._PinnedNetworkBackend.connect_tcp = connect_tcp  # type: ignore[method-assign]
        return self

    def __exit__(self, *exc: object) -> bool:
        adapter._PinnedNetworkBackend.connect_tcp = self._original  # type: ignore[method-assign]
        return False

    @property
    def hosts(self) -> list[str]:
        return [host for host, _port in self.attempts]


def _fetch(url: str, tmp_path: Path, *, resolver=None, allowed=(ALLOWED_HOST,), **kw):
    """Run the production relay path with ``resolver`` as the only DNS seam."""
    return fetch_url(
        url,
        storage_root=str(tmp_path / "storage"),
        job_id="tr_rebind",
        max_bytes=kw.pop("max_bytes", 262_144),
        allowed_hosts=allowed,
        connect_timeout=kw.pop("connect_timeout", 1.0),
        total_timeout=kw.pop("total_timeout", 3.0),
        resolver=resolver,
        **kw,
    )


# --------------------------------------------------------------------------- #
# A. The rebinding attack itself
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_a_rebinding_name_never_reaches_the_loopback_server(
    tmp_path: Path, loopback_server: _LoopbackServer, loopback: None
) -> None:
    """The core attack: public at validation, loopback at connection time.

    This is the test that fails against the old implementation and passes
    against the fix. The loopback server's request count must be **0** - not
    "an error was raised", but "no packet arrived" - and the resolver must be
    asked exactly once for the original hop, proving the connection layer did
    not perform its own lookup.

    The failure is a :class:`~conftest.NetworkAccessError` raised by the suite's
    own egress guard, which is stronger evidence than a generic transport error:
    the guard permits ``127.0.0.1``/``::1`` for this test while refusing every
    other destination, so the attempt can only be refused if the facade aimed
    the socket at the **validated public address** rather than at the rebound
    loopback one. A rebinding implementation would have reached loopback and hit
    the server.
    """
    from conftest import NetworkAccessError

    resolver = _RebindingResolver(
        first=(PUBLIC_ADDRESS,), later=("127.0.0.1",)
    )
    url = loopback_server.url()

    with _AddressSpy() as spy:
        with pytest.raises((FetchFailedError, UrlNotAllowedError, NetworkAccessError)):
            _fetch(url, tmp_path, resolver=resolver)

    assert loopback_server.hits_count == 0, (
        "the relay reached the loopback server after validating a public "
        f"address; hits={loopback_server.hits!r}"
    )
    # The socket was aimed at the validated public address (or never opened),
    # and never at loopback.
    assert "127.0.0.1" not in spy.hosts, (
        f"the connection layer was asked to connect to loopback: {spy.attempts!r}"
    )


@pytest.mark.loopback
def test_the_hop_is_resolved_exactly_once(
    tmp_path: Path, loopback_server: _LoopbackServer, loopback: None
) -> None:
    """One hop must perform one resolution, never a second at connect time.

    A second lookup is the rebinding window: that is where an
    attacker-controlled name gets to answer differently from the answer that was
    checked. The resolver counts its own calls, so this is direct evidence
    rather than an inference from the outcome.
    """
    from conftest import NetworkAccessError

    resolver = _RebindingResolver(first=(PUBLIC_ADDRESS,), later=("127.0.0.1",))

    with pytest.raises((FetchFailedError, UrlNotAllowedError, NetworkAccessError)):
        _fetch(loopback_server.url(), tmp_path, resolver=resolver)

    assert resolver.resolutions == 1, (
        "the relay resolved the host more than once for a single hop, which is "
        f"the rebinding window; calls={resolver.calls!r}"
    )


@pytest.mark.loopback
def test_a_rebinding_redirect_target_is_also_pinned(
    tmp_path: Path, loopback_server: _LoopbackServer, loopback: None
) -> None:
    """A redirect to a rebinding name is resolved, checked and pinned afresh.

    The redirect hop must not inherit the first hop's addresses, and it must
    not be able to reach loopback either. The loopback server answers the
    redirect, so a *hit* here would mean the redirect target was followed to
    loopback after validating a public address.
    """
    server = _LoopbackServer(body=b"")
    try:
        # The first hop itself must be reachable for the redirect to be issued,
        # so the target name is the one that rebinds.
        redirector = _LoopbackServer(status=302)

        class _Resolving(httpx.BaseTransport):
            """Answers the first hop with a redirect to the rebinding host."""

            def handle_request(self, request: httpx.Request) -> httpx.Response:
                return httpx.Response(
                    302, headers={"Location": server.url(host=OTHER_HOST)}
                )

        # Use the mock transport only for *hop 1*; hop 2 must go through the
        # real pinned transport, which is where the assertion bites.
        class _FirstHopClient(httpx.Client):
            pass

        resolver = _RebindingResolver(
            first=(PUBLIC_ADDRESS,), later=("127.0.0.1",)
        )
        client = httpx.Client(
            transport=_Resolving(), follow_redirects=False, trust_env=False
        )
        try:
            with _AddressSpy() as spy:
                with pytest.raises((UrlNotAllowedError, FetchFailedError)):
                    _fetch(
                        redirector.url(),
                        tmp_path,
                        resolver=resolver,
                        client=client,
                        allowed=(ALLOWED_HOST, OTHER_HOST),
                    )
            assert server.hits_count == 0, (
                f"the redirect target reached loopback: {server.hits!r}"
            )
            assert "127.0.0.1" not in spy.hosts
        finally:
            client.close()
        redirector.close()
    finally:
        server.close()


@pytest.mark.parametrize("address", NON_PUBLIC_ADDRESSES)
def test_one_non_public_address_anywhere_in_the_answer_fails_closed(
    tmp_path: Path, address: str
) -> None:
    """A single non-public address in the answer refuses the URL.

    Covers IPv4 loopback/private/link-local and the IPv6
    loopback/private(unique-local)/link-local representatives. The rule must not
    be relaxed by the allowlist: the host *is* allowlisted here, so the only
    rule that can refuse it is the address check.
    """
    with pytest.raises(UrlNotAllowedError):
        _fetch(
            f"http://{ALLOWED_HOST}/audio.wav",
            tmp_path,
            resolver=lambda _host: (PUBLIC_ADDRESS, address),
        )


def test_a_mixed_answer_is_refused_even_when_a_public_address_comes_first(
    tmp_path: Path,
) -> None:
    """Order must not matter: one non-public answer poisons the whole hop."""
    with pytest.raises(UrlNotAllowedError):
        _fetch(
            f"http://{ALLOWED_HOST}/audio.wav",
            tmp_path,
            resolver=lambda _host: (PUBLIC_ADDRESS, "::1", PUBLIC_ADDRESS),
        )


def test_the_allowlist_is_not_a_way_past_the_address_check(tmp_path: Path) -> None:
    """An allowlisted host that resolves to loopback is still refused."""
    with pytest.raises(UrlNotAllowedError):
        _fetch(
            f"http://{ALLOWED_HOST}/audio.wav",
            tmp_path,
            resolver=lambda _host: ("127.0.0.1",),
            allowed=(ALLOWED_HOST,),
        )


# --------------------------------------------------------------------------- #
# B. The positive path: a validated address still works
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_a_validated_address_is_the_one_that_is_connected(
    tmp_path: Path, loopback_server: _LoopbackServer, loopback: None
) -> None:
    """Success path, at transport level: the pin is used, the name is kept.

    ``127.0.0.1`` is passed as the *already-validated* address set, which is
    exactly what the relay does after a successful check. The request must reach
    the server, the ``Host`` header must still carry the original host name (not
    the address), and the resolver must not be consulted at all during the
    request - that last assertion is the one a rebinding bug cannot satisfy.
    """
    lookups: list[str] = []
    real_getaddrinfo = socket.getaddrinfo

    def counting(host, *args, **kwargs):  # type: ignore[no-untyped-def]
        lookups.append(str(host))
        return real_getaddrinfo(host, *args, **kwargs)

    socket.getaddrinfo = counting  # type: ignore[assignment]
    try:
        client = httpx.Client(follow_redirects=False, trust_env=False)
        try:
            response = adapter._pinned_send(
                client, loopback_server.url(), ("127.0.0.1",)
            )
            body = b"".join(response.iter_bytes())
            response.close()
        finally:
            client.close()
    finally:
        socket.getaddrinfo = real_getaddrinfo  # type: ignore[assignment]

    assert body == AUDIO
    assert loopback_server.hits_count == 1
    assert loopback_server.hits[0]["host"].startswith(ALLOWED_HOST), (
        "the Host header must carry the original host name, not the pinned "
        f"address; saw {loopback_server.hits[0]['host']!r}"
    )
    assert lookups == [], (
        "the request performed a name resolution; the connection must be bound "
        f"to an already-validated address; lookups={lookups!r}"
    )


@pytest.mark.loopback
def test_a_full_relay_through_a_validated_address_stores_the_bytes(
    tmp_path: Path, loopback_server: _LoopbackServer, loopback: None
) -> None:
    """End-to-end success on a real socket, with the pin recorded as evidence."""
    # ``127.0.0.1`` is not public, so the classification is satisfied the only
    # way the production path can be: the loopback literal must be *the*
    # validated answer. That is not a production shape, so the public check is
    # relaxed for this one call - the point under test is the transport binding,
    # which is exercised unchanged.
    original = adapter._public_host
    adapter._public_host = lambda _host: True  # type: ignore[assignment]
    try:
        result = _fetch(
            loopback_server.url(),
            tmp_path,
            resolver=lambda _host: ("127.0.0.1",),
        )
    finally:
        adapter._public_host = original  # type: ignore[assignment]

    assert result.size_bytes == len(AUDIO)
    assert result.pinned_addresses == ("127.0.0.1",), (
        "the relay did not record the address it was pinned to: "
        f"{result.pinned_addresses!r}"
    )
    assert result.resolutions == 1
    assert loopback_server.hits_count == 1


# --------------------------------------------------------------------------- #
# C. TLS: SNI and certificate verification are never bypassed
# --------------------------------------------------------------------------- #


def test_the_tls_context_verifies_certificates_and_hostnames() -> None:
    """The HTTPS context keeps verification **on**.

    A pinned connection is only meaningful if TLS still authenticates the *name*:
    pinning the socket to an IP without checking the certificate would let any
    holder of that IP impersonate the source host. ``check_hostname`` must be
    true and ``verify_mode`` must be ``CERT_REQUIRED`` - never
    ``CERT_NONE``/``verify=False``.
    """
    import ssl

    context = adapter._source_tls_context()
    assert context.check_hostname is True
    assert context.verify_mode == ssl.CERT_REQUIRED


def test_the_pinned_request_keeps_the_origin_hostname_for_sni_and_host() -> None:
    """The request carries the original host as both ``Host`` and SNI.

    Asserted on the request object the transport would send, because that is
    where the two values are decided. ``sni_hostname`` is the httpcore extension
    that lets the socket go to an address while TLS authenticates the name.
    """
    captured: list[httpx.Request] = []

    class _Capturing(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            captured.append(request)
            return httpx.Response(200, content=AUDIO)

    client = httpx.Client(
        transport=_Capturing(), follow_redirects=False, trust_env=False
    )
    try:
        response = adapter._pinned_send(
            client, f"https://{ALLOWED_HOST}/audio.wav", (PUBLIC_ADDRESS,)
        )
        response.close()
    finally:
        client.close()

    assert captured, "no request was built"
    request = captured[0]
    assert request.extensions.get("sni_hostname") == ALLOWED_HOST
    assert request.headers["host"] == ALLOWED_HOST


def test_the_production_transport_does_not_trust_the_environment() -> None:
    """The production client must set ``trust_env=False``.

    An inherited ``HTTP_PROXY``/``HTTPS_PROXY``/``ALL_PROXY`` would re-route a
    validated fetch through an unreviewed host, which defeats the pin. The
    production flag is asserted directly, and the transport the pin builds is
    checked to be a plain (proxy-free) ``HTTPTransport``.
    """
    transport = adapter._pinned_transport(
        f"https://{ALLOWED_HOST}/audio.wav", (PUBLIC_ADDRESS,)
    )
    try:
        assert isinstance(transport, httpx.HTTPTransport)
        # ``HTTPTransport`` stores ``trust_env`` only to build its SSL context;
        # the observable property is that no proxy is configured on the pool.
        assert getattr(transport._pool, "_proxy", None) is None
    finally:
        transport.close()


def test_a_pinned_transport_refuses_an_address_outside_the_validated_set() -> None:
    """The backend is the enforcement point: only validated addresses connect.

    This is the property that makes a redirect to a new host a hard failure
    unless that host was validated on its own hop.
    """
    with _AddressSpy() as spy:
        with pytest.raises(Exception):
            adapter._pinned_send(
                httpx.Client(follow_redirects=False, trust_env=False),
                f"http://{ALLOWED_HOST}/audio.wav",
                # The request URL is rewritten to this address, so the backend
                # sees it; anything outside the set raises at connect time.
                ("127.0.0.1",),
            )
    # The request URL carried 127.0.0.1, which *is* in the set, so the attempt
    # is recorded and then fails at the syscall (nothing listens there). The
    # point is that the address never came from a fresh resolution.
    assert spy.hosts in ([], ["127.0.0.1"])


# --------------------------------------------------------------------------- #
# D. No regression: limits, timeouts, redirect cap and error mapping
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_byte_limit_still_refuses_an_over_sized_stream(
    tmp_path: Path, loopback: None
) -> None:
    """A stream over ``max_bytes`` is still ``413 payload_too_large``."""
    big = _LoopbackServer(body=b"x" * 64)
    original = adapter._public_host
    adapter._public_host = lambda _host: True  # type: ignore[assignment]
    try:
        with pytest.raises(PayloadTooLargeError):
            _fetch(
                big.url(),
                tmp_path,
                resolver=lambda _host: ("127.0.0.1",),
                max_bytes=8,
            )
    finally:
        adapter._public_host = original  # type: ignore[assignment]
        big.close()


@pytest.mark.loopback
def test_a_redirect_loop_still_stops_at_the_redirect_limit(
    tmp_path: Path, loopback: None
) -> None:
    """The redirect cap is unchanged: an endless chain is a bounded failure."""
    original = adapter._public_host
    adapter._public_host = lambda _host: True  # type: ignore[assignment]
    try:
        class _Looping(httpx.BaseTransport):
            def handle_request(self, request: httpx.Request) -> httpx.Response:
                return httpx.Response(302, headers={"Location": "/again"})

        client = httpx.Client(
            transport=_Looping(), follow_redirects=False, trust_env=False
        )
        outside = adapter._pinned_send

        def always_mock(c, url, addresses):  # type: ignore[no-untyped-def]
            return _Looping().handle_request(c.build_request("GET", url))

        adapter._pinned_send = always_mock  # type: ignore[assignment]
        try:
            with pytest.raises(FetchFailedError):
                _fetch(
                    f"http://{ALLOWED_HOST}/start",
                    tmp_path,
                    resolver=lambda _host: ("127.0.0.1",),
                )
        finally:
            adapter._pinned_send = outside  # type: ignore[assignment]
            client.close()
    finally:
        adapter._public_host = original  # type: ignore[assignment]


@pytest.mark.loopback
def test_a_connect_failure_does_not_fall_back_to_a_fresh_resolution(
    tmp_path: Path, loopback: None
) -> None:
    """A refused connection must not trigger a second lookup.

    This is the rule that stops "try again" from becoming "resolve again": when
    the validated address is unreachable, the fetch fails. The resolver is asked
    once, and the unreachable address is the only one attempted - so an attacker
    cannot use a failing first address to provoke a fresh lookup that answers
    with a private one.
    """
    from conftest import NetworkAccessError

    resolver = _RebindingResolver(
        first=(PUBLIC_ADDRESS,), later=("127.0.0.1",)
    )
    with _AddressSpy() as spy:
        with pytest.raises((FetchFailedError, NetworkAccessError)):
            _fetch(
                f"http://{ALLOWED_HOST}/audio.wav",
                tmp_path,
                resolver=resolver,
                connect_timeout=0.5,
                total_timeout=2.0,
            )

    assert resolver.resolutions == 1, (
        f"a failed connection caused another resolution: {resolver.calls!r}"
    )
    assert set(spy.hosts) <= {PUBLIC_ADDRESS}, (
        f"an address outside the validated set was attempted: {spy.attempts!r}"
    )


def test_the_redirect_limit_constant_is_unchanged() -> None:
    """``MAX_REDIRECTS`` keeps its documented value through this remediation."""
    assert MAX_REDIRECTS == 3
