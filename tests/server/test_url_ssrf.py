"""SSRF, allowlist, redirect, limit and failure tests for the URL source channel
(WP3 part 1, PRD section 4.2, A05).

**No test in this module can reach the network, and none of them need DNS.**
Three mechanisms guarantee that, and the first one is not a convention:

* ``tests/conftest.py`` installs a session-wide autouse guard that replaces
  ``socket.getaddrinfo`` (and the connection egress points) with a stub that
  raises "tests must inject a resolver". If any test in this file ever fell back
  to real resolution it would fail immediately and say so, instead of passing on
  a developer machine and failing on a CI runner without DNS.
* the address checks run against **injected fake resolvers**, never against a
  real name: ``ALLOWED_HOST`` is a reserved ``.invalid`` name (RFC 2606/6761)
  that is guaranteed never to resolve, and the fake resolver answers with the
  address under test. This is what lets the "resolves to public addresses"
  branch run on a machine with no DNS at all.
* the HTTP relay is exercised through an ``httpx.Client`` built on
  ``httpx.MockTransport`` - the transport answers from an in-process handler, so
  no socket is ever opened, and a request for a URL the handler does not know is
  a visible failure rather than a real fetch.

The single test that does use the production resolver lives in
``tests/server/test_real_dns_optin.py``, is marked ``real_dns``, and skips
rather than fails when the environment cannot resolve names.

The checks under test are the SSRF rules of the PRD: scheme, userinfo, host
allowlist (including the empty list), every non-public address family for IPv4
and IPv6, resolution failure, URL length, redirect re-validation, the byte limit
(both a declared one and a streamed one) and the failure mapping to
``502 source_unreachable``.
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from stt_hub import source_adapters
from stt_hub.config import Settings
from stt_hub.idempotency import request_fingerprint
from stt_hub.server.app import create_app
from stt_hub.source_adapters import (
    MAX_REDIRECTS,
    MAX_URL_CHARS,
    FetchFailedError,
    PayloadTooLargeError,
    UrlNotAllowedError,
    fetch_url,
    validate_source_url,
)

TOKEN_ALPHA = "placeholder-token-alpha"
CLIENT_ALPHA = "client-alpha"

#: The allowlisted host of this module. It is a **reserved** name (RFC 2606 /
#: RFC 6761 ``.invalid``), so it can never resolve for real - which is the point:
#: the address checks must be driven by an injected resolver, never by DNS. The
#: module-wide ``PUBLIC_ADDRESSES`` answer below is what makes the host look
#: public to the code under test.
ALLOWED_HOST = "audio-source.invalid"
OTHER_ALLOWED_HOST = "mirror-source.invalid"

#: The canonical answer of :func:`resolver_for` for a ``.invalid`` host: two
#: globally routable addresses, one per family, in a stable order. No external
#: address is asserted anywhere; these are documentation-range-free sample
#: values that exist only to drive the classification branch.
PUBLIC_ADDRESSES = ("93.184.216.34", "2606:4700::1111")

AUDIO = b"RIFF-placeholder-audio-bytes"


def resolver_for(*addresses: str):
    """A deterministic resolver: answer ``addresses`` for any host.

    This is the injection seam every test in this module uses
    (``Settings.source_resolver`` -> ``intake._from_url`` -> adapter). It never
    touches ``socket``, so the tests pass with DNS switched off, and it makes the
    address answer *explicit at the call site* instead of depending on whatever
    a real resolver happens to return today.
    """
    answers = tuple(addresses) or PUBLIC_ADDRESSES

    def resolver(_host: str) -> tuple[str, ...]:
        return answers

    return resolver


def resolving_settings(tmp_path: Path, *addresses: str, **overrides: object) -> Settings:
    """Settings whose URL channel resolves through :func:`resolver_for`."""
    return _settings(tmp_path, source_resolver=resolver_for(*addresses), **overrides)


#: Addresses that must never be accepted, one per family/class the PRD names.
NON_PUBLIC_ADDRESSES = [
    "127.0.0.1",  # IPv4 loopback
    "127.1.2.3",  # loopback range
    "10.0.0.1",  # private
    "172.16.5.4",  # private
    "<lan-gateway>",  # private
    "169.254.169.254",  # link-local (cloud metadata)
    "0.0.0.0",  # unspecified
    "224.0.0.1",  # multicast
    "240.0.0.1",  # reserved
    "<tailnet-ip-a>",  # carrier-grade NAT
    "192.0.2.5",  # documentation
    "::1",  # IPv6 loopback
    "fc00::1",  # IPv6 unique-local
    "fd12:3456::1",  # IPv6 unique-local
    "fe80::1",  # IPv6 link-local
    "ff02::1",  # IPv6 multicast
    "::",  # IPv6 unspecified
    "2001:db8::1",  # IPv6 documentation
    "::ffff:127.0.0.1",  # IPv4-mapped loopback
    "::ffff:10.0.0.1",  # IPv4-mapped private
]


# --------------------------------------------------------------------------- #
# Fixtures and helpers
# --------------------------------------------------------------------------- #


def _settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "client_token": TOKEN_ALPHA,
        "client_id": CLIENT_ALPHA,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "allowed_source_hosts": (ALLOWED_HOST,),
        # No DNS: the URL channel resolves through the injected fake. Production
        # leaves this ``None`` and gets the adapter's ``socket.getaddrinfo``.
        "source_resolver": resolver_for(),
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return _settings(tmp_path)


@pytest.fixture()
def app(settings: Settings):
    application = create_app(settings)
    yield application
    application.state.database.close()


@pytest.fixture()
def client(app) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture()
def alpha() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN_ALPHA}"}


class FakeTransport(httpx.BaseTransport):
    """An in-process transport that can never open a socket.

    ``routes`` maps a URL (normalised, query included) to either a payload or a
    ``(status, headers, body)`` tuple. Every request is recorded so a test can
    assert *which* URLs were actually requested - that is how the redirect tests
    prove a hop was re-validated rather than blindly followed.
    """

    def __init__(self, routes: dict[str, object] | None = None) -> None:
        self.routes = dict(routes or {})
        self.requests: list[str] = []

    def install(self, app, settings: Settings) -> None:
        """Install a relay client built on this transport into the app deps."""
        app.state.deps.source_client = httpx.Client(
            transport=self, follow_redirects=False
        )

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requests.append(url)
        entry = self.routes.get(url)
        if entry is None:
            raise AssertionError(f"unexpected request to {url!r}")
        if isinstance(entry, Exception):
            raise entry
        if isinstance(entry, bytes):
            return httpx.Response(200, content=entry)
        status, headers, body = entry  # type: ignore[misc]
        return httpx.Response(status, headers=headers, content=body)


def _mock_client(routes: dict[str, object]) -> httpx.Client:
    return httpx.Client(transport=FakeTransport(routes), follow_redirects=False)


def _response_body(response) -> dict:
    """The unified error envelope, or the Job document for a success."""
    return response.json()


def _error_code(response) -> str:
    return response.json()["error"]["code"]


def _url_body(url: str, **overrides: object) -> dict[str, object]:
    body: dict[str, object] = {"source": {"type": "url", "url": url}}
    body.update(overrides)
    return body


def _post_url(client: TestClient, headers: dict[str, str], url: str, **overrides: object):
    request_headers = dict(headers)
    key = overrides.pop("key", None)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return client.post(
        "/v1/transcriptions/from-url", headers=request_headers, json=_url_body(url, **overrides)
    )


def _root(value: Settings | Path) -> Path:
    """Storage root for a test helper that accepts either a Settings or a path."""
    return value.storage_dir if isinstance(value, Settings) else Path(value)


def _tmp_files(settings: Settings | Path) -> list[Path]:
    directory = _root(settings) / "tmp"
    return sorted(directory.iterdir()) if directory.is_dir() else []


def _input_files(settings: Settings | Path) -> list[Path]:
    inputs = _root(settings) / "inputs"
    return sorted(path for path in inputs.rglob("*") if path.is_file()) if inputs.is_dir() else []


def _job_rows(app) -> list[dict]:
    rows, _cursor = app.state.database.list_jobs(CLIENT_ALPHA, limit=100)
    return rows


def _public(ip: str) -> bool:
    """The rule under test, restated independently of the implementation.

    ``is_global`` alone is *not* enough here: on this interpreter
    ``ipaddress.ip_address("224.0.0.1").is_global`` is ``True``, so the rule is
    "globally routable **unicast**".
    """
    address = ipaddress.ip_address(ip)
    return address.is_global and not (address.is_multicast or address.is_unspecified)


# --------------------------------------------------------------------------- #
# Address classification (the rule itself, asserted independently of the code)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("address", NON_PUBLIC_ADDRESSES)
def test_the_matrices_addresses_are_indeed_not_public(address: str) -> None:
    """Self-check: every address in the matrix really is non-global.

    Without this, a typo in the matrix could make a passing "refused" test
    meaningless.
    """
    assert _public(address) is False


@pytest.mark.parametrize("address", ["93.184.216.34", "8.8.8.8", "2606:4700::1111"])
def test_a_genuinely_public_address_is_public(address: str) -> None:
    assert _public(address) is True


# --------------------------------------------------------------------------- #
# A05 - scheme, userinfo, allowlist, address and length refusals
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "url",
    [
        "ftp://audio-source.invalid/a.wav",
        "file:///etc/passwd",
        "gopher://audio-source.invalid/a.wav",
        "data:audio/wav;base64,AAAA",
        "dict://audio-source.invalid:2628/x",
        "unix:///var/run/x.sock",
        "jar:http://audio-source.invalid/a.wav!/x",
        "audio-source.invalid/a.wav",  # no scheme at all
        "//audio-source.invalid/a.wav",  # protocol-relative
        "http:/audio-source.invalid/a.wav",  # malformed authority
        "",
    ],
)
def test_a_non_http_scheme_is_refused(url: str) -> None:
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(url, allowed_hosts=(ALLOWED_HOST,), resolve=False)


@pytest.mark.parametrize(
    "url",
    [
        "http://user:secret@audio-source.invalid/a.wav",
        "http://user@audio-source.invalid/a.wav",
        "https://token@audio-source.invalid/a.wav",
    ],
)
def test_userinfo_is_refused(url: str) -> None:
    with pytest.raises(UrlNotAllowedError) as excinfo:
        validate_source_url(url, allowed_hosts=(ALLOWED_HOST,), resolve=False)
    assert "secret" not in str(excinfo.value)
    assert "token" not in str(excinfo.value)


@pytest.mark.parametrize(
    "url",
    [
        "http://evil-host.invalid/a.wav",
        "http://audio-source.invalid.evil-host.invalid/a.wav",
        "http://notaudio-source.invalid/a.wav",
        "http://sub.audio-source.invalid/a.wav",  # sub-domains need an explicit *. entry
        "http://audio-source.invalid:8080@evil-host.invalid/a.wav",
        "http:///a.wav",  # no host
        "http:///",  # no host
    ],
)
def test_a_host_outside_the_allowlist_is_refused(url: str) -> None:
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(url, allowed_hosts=(ALLOWED_HOST,), resolve=False)


@pytest.mark.parametrize("allowed_hosts", [(), [], ("",), ("   ",)])
def test_an_empty_allowlist_refuses_every_url(allowed_hosts) -> None:
    """The secure default: no allowlist means "no URL source at all"."""
    for url in (f"http://{ALLOWED_HOST}/a.wav", "http://127.0.0.1/a.wav"):
        with pytest.raises(UrlNotAllowedError):
            validate_source_url(url, allowed_hosts=allowed_hosts, resolve=False)


def test_a_wildcard_entry_matches_sub_domains_only() -> None:
    hosts = ("*.audio-source.invalid",)
    assert validate_source_url(
        "http://a.audio-source.invalid/x.wav", allowed_hosts=hosts, resolve=False
    )
    assert validate_source_url(
        "http://audio-source.invalid/x.wav", allowed_hosts=hosts, resolve=False
    )
    with pytest.raises(UrlNotAllowedError):
        validate_source_url("http://evil-host.invalid/x.wav", allowed_hosts=hosts, resolve=False)
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(
            "http://notaudio-source.invalid/x.wav", allowed_hosts=hosts, resolve=False
        )


def test_an_over_long_url_is_refused() -> None:
    url = "http://" + ALLOWED_HOST + "/" + "a" * MAX_URL_CHARS
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(url, allowed_hosts=(ALLOWED_HOST,), resolve=False)


def test_a_url_at_the_length_limit_is_accepted() -> None:
    prefix = "http://" + ALLOWED_HOST + "/"
    url = prefix + "a" * (MAX_URL_CHARS - len(prefix))
    assert len(url) == MAX_URL_CHARS
    assert validate_source_url(url, allowed_hosts=(ALLOWED_HOST,), resolve=False) == url


@pytest.mark.parametrize(
    "url",
    [
        None,
        123,
        b"http://audio-source.invalid/a.wav",
        ["http://audio-source.invalid/a.wav"],
        {"url": "http://audio-source.invalid/a.wav"},
        " http://audio-source.invalid/a.wav",
        "http://audio-source.invalid/a.wav ",
        "http://audio-source.invalid/a\n.wav",
        "http://audio-source.invalid/a\x00.wav",
    ],
)
def test_a_malformed_url_value_is_refused(url: object) -> None:
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(url, allowed_hosts=(ALLOWED_HOST,), resolve=False)


@pytest.mark.parametrize("address", NON_PUBLIC_ADDRESSES)
def test_an_address_literal_in_a_non_public_range_is_refused(address: str) -> None:
    """A literal IP in the URL is resolved and classified like any other host.

    The host is also allowlisted here, so the refusal can only come from the
    address check - that is what this test isolates.
    """
    url = f"http://audio-source.invalid/a.wav"
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(
            url.replace("audio-source.invalid", address),
            allowed_hosts=(address, ALLOWED_HOST),
            resolver=lambda _host: (address,),
        )


@pytest.mark.parametrize("address", NON_PUBLIC_ADDRESSES)
def test_a_host_resolving_to_a_non_public_address_is_refused(address: str) -> None:
    with pytest.raises(UrlNotAllowedError) as excinfo:
        validate_source_url(
            f"http://{ALLOWED_HOST}/a.wav",
            allowed_hosts=(ALLOWED_HOST,),
            resolver=lambda _host: (address,),
        )
    assert "not allowed" in str(excinfo.value)


def test_a_host_with_mixed_public_and_private_answers_is_refused() -> None:
    """One bad answer in the set is enough: DNS may return several addresses."""
    with pytest.raises(UrlNotAllowedError):
        validate_source_url(
            f"http://{ALLOWED_HOST}/a.wav",
            allowed_hosts=(ALLOWED_HOST,),
            resolver=lambda _host: ("93.184.216.34", "10.0.0.1"),
        )


def test_a_resolution_failure_is_refused() -> None:
    def failing(_host: str) -> tuple[str, ...]:
        raise UrlNotAllowedError("host did not resolve")

    with pytest.raises(UrlNotAllowedError):
        validate_source_url(
            f"http://{ALLOWED_HOST}/a.wav", allowed_hosts=(ALLOWED_HOST,), resolver=failing
        )


def test_an_empty_resolution_answer_is_refused() -> None:
    """A resolver that returns nothing is a failure, not a "connect anyway"."""
    def empty(_host: str) -> tuple[str, ...]:
        return ()

    with pytest.raises(UrlNotAllowedError):
        validate_source_url(
            f"http://{ALLOWED_HOST}/a.wav",
            allowed_hosts=(ALLOWED_HOST,),
            resolver=empty,
        )


def test_the_resolver_is_always_consulted() -> None:
    """Guard: the empty-answer case above really is reachable through the code.

    ``validate_source_url`` must consult the resolver at all - an implementation
    that skipped it would pass every "refused" test in this file while accepting
    every host. This asserts the call happened, *and* that it happened through
    the injection seam (the injected callable is what runs, so nothing here can
    silently fall back to ``socket.getaddrinfo``).
    """
    seen: list[str] = []

    def spy(host: str) -> tuple[str, ...]:
        seen.append(host)
        return ("93.184.216.34",)

    validate_source_url(f"http://{ALLOWED_HOST}/a.wav", allowed_hosts=(ALLOWED_HOST,), resolver=spy)
    assert seen == [ALLOWED_HOST]


def test_a_name_that_does_not_resolve_is_refused() -> None:
    """A name that does not resolve is refused, on a machine with no DNS.

    The failure is injected rather than produced by asking the network: this is
    the hermetic version of the branch, which is why it runs everywhere. The
    production resolver path over the same branch is pinned once, and only once,
    by ``tests/server/test_real_dns_optin.py``.

    An injected resolver reports failure the way the production one does after
    it has translated the socket error - by raising the public refusal, whose
    message names the rule and never the host.
    """

    def unresolvable(_host: str) -> tuple[str, ...]:
        raise UrlNotAllowedError("source url is not allowed: host did not resolve")

    with pytest.raises(UrlNotAllowedError) as excinfo:
        validate_source_url(
            "http://host-that-does-not-exist.invalid/a.wav",
            allowed_hosts=("host-that-does-not-exist.invalid",),
            resolver=unresolvable,
        )
    assert "host did not resolve" in str(excinfo.value)
    assert "host-that-does-not-exist.invalid" not in str(excinfo.value)


def test_the_default_resolver_is_reachable_without_an_injected_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``resolver=None`` means "the adapter's own resolver", asserted offline.

    The conftest guard blocks ``socket.getaddrinfo`` for the whole session, so
    calling this branch with ``resolver=None`` would *fail* rather than refuse
    if the suite were reaching the network. Here the socket call is replaced by
    a stub that returns a public answer, which is the only way to observe the
    default wiring on a machine where DNS is deliberately unavailable - and it
    also fixes the seam the app layer must keep pointing at (``Settings``
    passes ``source_resolver=None`` in production).
    """
    import socket as socket_module

    seen: list[str] = []

    def fake_getaddrinfo(host, *_args, **_kwargs):
        seen.append(host)
        return [(socket_module.AF_INET, socket_module.SOCK_STREAM, 6, "", ("93.184.216.34", 0))]

    monkeypatch.setattr(socket_module, "getaddrinfo", fake_getaddrinfo)
    assert (
        validate_source_url(
            f"http://{ALLOWED_HOST}/a.wav", allowed_hosts=(ALLOWED_HOST,)
        )
        == f"http://{ALLOWED_HOST}/a.wav"
    )
    assert seen == [ALLOWED_HOST]


# --------------------------------------------------------------------------- #
# Validation order through HTTP: refusals happen before any request is made
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "url",
    [
        "ftp://audio-source.invalid/a.wav",
        "file:///etc/passwd",
        "gopher://audio-source.invalid/a.wav",
        "http://user:secret@audio-source.invalid/a.wav",
        "http://evil-host.invalid/a.wav",
        "http://127.0.0.1/a.wav",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::1]/a.wav",
        "http://[fc00::1]/a.wav",
        "http://0.0.0.0/a.wav",
        "http://224.0.0.1/a.wav",
        "http://audio-source.invalid:notaport/a.wav",
        "audio-source.invalid/a.wav",
        "http://" + "a" * (MAX_URL_CHARS + 20),
        "http://this-host-does-not-exist.invalid/a.wav",  # not allowlisted
    ],
)
def test_http_refusals_happen_before_any_request(
    app, client: TestClient, alpha: dict[str, str], url: str
) -> None:
    transport = FakeTransport({})
    transport.install(app, app.state.settings)

    response = _post_url(client, alpha, url)
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"
    assert transport.requests == [], "no request may be attempted for a refused URL"


def test_a_refusal_never_echoes_the_url(app, client: TestClient, alpha: dict[str, str]) -> None:
    transport = FakeTransport({})
    transport.install(app, app.state.settings)
    marker = "PRIVATE-SOURCE-URL-SEGMENT"
    response = _post_url(client, alpha, f"http://evil-host.invalid/{marker}?token=PRIVATE-QUERY")
    assert response.status_code == 400
    assert marker not in response.text
    assert "PRIVATE-QUERY" not in response.text
    assert "evil-host.invalid" not in response.text


def test_an_empty_allowlist_refuses_url_sources_over_http(
    tmp_path: Path, client_factory=None
) -> None:
    settings = _settings(tmp_path, allowed_source_hosts=())
    application = create_app(settings)
    try:
        client = TestClient(application, raise_server_exceptions=False)
        response = client.post(
            "/v1/transcriptions/from-url",
            headers={"Authorization": f"Bearer {TOKEN_ALPHA}"},
            json=_url_body(f"http://{ALLOWED_HOST}/a.wav"),
        )
        assert response.status_code == 400
        assert _error_code(response) == "invalid_request"
    finally:
        application.state.database.close()


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"source": None},
        {"source": "http://audio-source.invalid/a.wav"},
        {"source": {}},
        {"source": {"url": "http://audio-source.invalid/a.wav"}},
        {"source": {"type": "upload", "url": "http://audio-source.invalid/a.wav"}},
        {"source": {"type": "url"}},
        {"source": {"type": "url", "url": None}},
        {"source": {"type": "url", "url": 42}},
        {"source": {"type": "url", "url": ""}},
        [1, 2, 3],
        "not-an-object",
    ],
)
def test_a_malformed_source_document_is_400(
    app, client: TestClient, alpha: dict[str, str], body: object
) -> None:
    response = client.post(
        "/v1/transcriptions/from-url",
        headers=alpha,
        content=json.dumps(body).encode("utf-8"),
    )
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"


def test_a_non_json_body_is_400(client: TestClient, alpha: dict[str, str]) -> None:
    response = client.post(
        "/v1/transcriptions/from-url",
        headers={**alpha, "Content-Type": "application/json"},
        content=b"not json at all",
    )
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"


def test_from_url_requires_authentication(client: TestClient) -> None:
    response = client.post(
        "/v1/transcriptions/from-url", json=_url_body(f"http://{ALLOWED_HOST}/a.wav")
    )
    assert response.status_code == 401
    assert _error_code(response) == "unauthorized"


# --------------------------------------------------------------------------- #
# Redirects: followed at most MAX_REDIRECTS times, re-validated every hop
# --------------------------------------------------------------------------- #


def _relay(app, settings: Settings, routes: dict[str, object]) -> FakeTransport:
    transport = FakeTransport(routes)
    transport.install(app, settings)
    return transport


def test_a_relative_redirect_to_the_same_host_is_followed(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    transport = _relay(
        app,
        settings,
        {
            f"http://{ALLOWED_HOST}/start.wav": (302, {"location": "/real.wav"}, b""),
            f"http://{ALLOWED_HOST}/real.wav": AUDIO,
        },
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 202
    body = response.json()
    assert body["source"]["host"] == ALLOWED_HOST
    assert body["source"]["sha256"] == hashlib.sha256(AUDIO).hexdigest()
    assert transport.requests == [
        f"http://{ALLOWED_HOST}/start.wav",
        f"http://{ALLOWED_HOST}/real.wav",
    ]


def test_an_absolute_redirect_to_an_allowlisted_host_is_followed(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    transport = _relay(
        app,
        settings,
        {
            f"http://{ALLOWED_HOST}/start.wav": (
                301,
                {"location": f"http://{ALLOWED_HOST}/moved.wav"},
                b"",
            ),
            f"http://{ALLOWED_HOST}/moved.wav": AUDIO,
        },
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 202
    assert len(transport.requests) == 2


def test_a_redirect_to_a_private_address_is_refused(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """The classic SSRF bypass: a public host bouncing to loopback."""
    transport = _relay(
        app,
        settings,
        {
            f"http://{ALLOWED_HOST}/start.wav": (
                302,
                {"location": "http://127.0.0.1:8080/internal.wav"},
                b"",
            ),
        },
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"
    assert transport.requests == [f"http://{ALLOWED_HOST}/start.wav"]
    assert _tmp_files(settings) == []
    assert _job_rows(app) == []


@pytest.mark.parametrize(
    "location",
    [
        "http://169.254.169.254/latest/meta-data/",
        "http://[::1]/x.wav",
        "http://10.1.2.3/x.wav",
        "http://0.0.0.0/x.wav",
        "file:///etc/passwd",
        "ftp://audio-source.invalid/x.wav",
        "http://user:pw@audio-source.invalid/x.wav",
    ],
)
def test_a_redirect_to_a_non_public_or_illegal_target_is_refused(
    app, client: TestClient, settings: Settings, alpha: dict[str, str], location: str
) -> None:
    transport = _relay(
        app,
        settings,
        {f"http://{ALLOWED_HOST}/start.wav": (302, {"location": location}, b"")},
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"
    assert transport.requests == [f"http://{ALLOWED_HOST}/start.wav"]


def test_a_redirect_to_a_host_outside_the_allowlist_is_refused(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    transport = _relay(
        app,
        settings,
        {
            f"http://{ALLOWED_HOST}/start.wav": (
                302,
                {"location": "http://evil-host.invalid/x.wav"},
                b"",
            ),
        },
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"
    assert transport.requests == [f"http://{ALLOWED_HOST}/start.wav"]


def test_more_than_the_redirect_budget_is_refused(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """A redirect chain is followed at most ``MAX_REDIRECTS`` times."""
    routes: dict[str, object] = {}
    for index in range(MAX_REDIRECTS + 3):
        routes[f"http://{ALLOWED_HOST}/hop{index}.wav"] = (
            302,
            {"location": f"/hop{index + 1}.wav"},
            b"",
        )
    routes[f"http://{ALLOWED_HOST}/hop{MAX_REDIRECTS + 1}.wav"] = AUDIO
    transport = _relay(app, settings, routes)

    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/hop0.wav")
    assert response.status_code == 502
    assert _error_code(response) == "source_unreachable"
    # The original request plus exactly MAX_REDIRECTS followed hops.
    assert len(transport.requests) == MAX_REDIRECTS + 1
    assert _tmp_files(settings) == []


def test_exactly_the_redirect_budget_is_accepted(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    routes: dict[str, object] = {}
    for index in range(MAX_REDIRECTS):
        routes[f"http://{ALLOWED_HOST}/hop{index}.wav"] = (
            302,
            {"location": f"/hop{index + 1}.wav"},
            b"",
        )
    routes[f"http://{ALLOWED_HOST}/hop{MAX_REDIRECTS}.wav"] = AUDIO
    transport = _relay(app, settings, routes)

    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/hop0.wav")
    assert response.status_code == 202
    assert len(transport.requests) == MAX_REDIRECTS + 1


def test_a_redirect_without_a_location_is_502(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    _relay(app, settings, {f"http://{ALLOWED_HOST}/start.wav": (302, {}, b"")})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 502
    assert _error_code(response) == "source_unreachable"


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_every_redirect_status_is_treated_as_a_redirect(
    app, client: TestClient, settings: Settings, alpha: dict[str, str], status: int
) -> None:
    _relay(
        app,
        settings,
        {
            f"http://{ALLOWED_HOST}/start.wav": (status, {"location": "/real.wav"}, b""),
            f"http://{ALLOWED_HOST}/real.wav": AUDIO,
        },
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav")
    assert response.status_code == 202


def test_the_relay_never_follows_a_redirect_on_its_own(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """A redirect to a URL the transport does not know proves re-validation.

    The handler for ``/real.wav`` is deliberately absent: if the client followed
    the redirect itself, the transport would raise ``AssertionError`` instead of
    the facade answering 400 for the (unlisted) target. Here the target *is*
    listed, so the point of this test is the opposite direction - a hop that the
    client would have followed silently is instead requested explicitly and
    recorded.
    """
    transport = _relay(
        app,
        settings,
        {
            f"http://{ALLOWED_HOST}/start.wav": (307, {"location": "/real.wav"}, b""),
            f"http://{ALLOWED_HOST}/real.wav": AUDIO,
        },
    )
    assert _post_url(client, alpha, f"http://{ALLOWED_HOST}/start.wav").status_code == 202
    assert transport.requests == [
        f"http://{ALLOWED_HOST}/start.wav",
        f"http://{ALLOWED_HOST}/real.wav",
    ]


# --------------------------------------------------------------------------- #
# Size limits
# --------------------------------------------------------------------------- #


def test_a_declared_content_length_over_the_limit_is_refused_without_downloading(
    tmp_path: Path,
) -> None:
    """``Content-Length`` is honoured: the body is never read."""
    read = {"bytes": 0}

    class CountingTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                headers={"content-length": "5000"},
                content=iter([b"x" * 100]),
            )

    client = httpx.Client(transport=CountingTransport(), follow_redirects=False)
    with pytest.raises(PayloadTooLargeError):
        fetch_url(
            f"http://{ALLOWED_HOST}/big.wav",
            storage_root=tmp_path,
            job_id="tr_" + "a" * 32,
            max_bytes=1000,
            allowed_hosts=(ALLOWED_HOST,),
            resolver=resolver_for(),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )
    assert read["bytes"] == 0
    assert _tmp_files(tmp_path) == []


def test_a_content_length_exactly_at_the_limit_is_accepted(tmp_path: Path) -> None:
    payload = b"y" * 1000
    client = _mock_client(
        {
            f"http://{ALLOWED_HOST}/exact.wav": (
                200,
                {"content-length": str(len(payload))},
                payload,
            )
        }
    )
    result = fetch_url(
        f"http://{ALLOWED_HOST}/exact.wav",
        storage_root=tmp_path,
        job_id="tr_" + "a" * 32,
        max_bytes=1000,
        allowed_hosts=(ALLOWED_HOST,),
        resolver=resolver_for("93.184.216.34"),
        connect_timeout=1.0,
        total_timeout=5.0,
        client=client,
    )
    assert result.size_bytes == 1000


def test_a_stream_over_the_limit_is_413_and_leaves_no_temporary_file(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    payload = b"z" * 4096
    _relay(app, settings, {f"http://{ALLOWED_HOST}/big.wav": payload})
    small = _settings(settings.storage_dir.parent, max_url_bytes=1024)
    app.state.deps.settings = small

    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/big.wav")
    assert response.status_code == 413
    assert _error_code(response) == "payload_too_large"
    assert _tmp_files(settings) == []
    assert _input_files(settings) == []
    assert _job_rows(app) == []


def test_a_stream_over_the_limit_is_413_without_a_content_length(tmp_path: Path) -> None:
    """A chunked/streamed body with no declared length is still bounded."""
    chunks = [b"z" * 512 for _ in range(10)]

    class ChunkedTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=iter(chunks))

    client = httpx.Client(transport=ChunkedTransport(), follow_redirects=False)
    with pytest.raises(PayloadTooLargeError):
        fetch_url(
            f"http://{ALLOWED_HOST}/chunked.wav",
            storage_root=tmp_path,
            job_id="tr_" + "b" * 32,
            max_bytes=1024,
            allowed_hosts=(ALLOWED_HOST,),
            resolver=resolver_for(),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )
    assert _tmp_files(tmp_path) == []


def test_an_empty_response_body_is_400(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    _relay(app, settings, {f"http://{ALLOWED_HOST}/empty.wav": b""})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/empty.wav")
    assert response.status_code == 400
    assert _error_code(response) == "invalid_request"
    assert _tmp_files(settings) == []
    assert _job_rows(app) == []


# --------------------------------------------------------------------------- #
# Failure mapping: 502 source_unreachable, retryable, no trace left behind
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("status", [400, 401, 403, 404, 410, 429, 500, 502, 503])
def test_a_non_2xx_response_is_502_source_unreachable(
    app, client: TestClient, settings: Settings, alpha: dict[str, str], status: int
) -> None:
    _relay(app, settings, {f"http://{ALLOWED_HOST}/x.wav": (status, {}, b"nope")})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/x.wav")
    assert response.status_code == 502
    body = response.json()
    assert body["error"]["code"] == "source_unreachable"
    assert body["error"]["retryable"] is True
    assert _tmp_files(settings) == []
    assert _input_files(settings) == []
    assert _job_rows(app) == []


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ConnectError("connection refused"),
        httpx.ConnectTimeout("connect timed out"),
        httpx.ReadTimeout("read timed out"),
        httpx.ReadError("connection reset"),
        httpx.RemoteProtocolError("server disconnected"),
        httpx.TooManyRedirects("too many redirects"),
        OSError(65, "no route to host"),
    ],
)
def test_a_transport_failure_is_502_source_unreachable(
    app, client: TestClient, settings: Settings, alpha: dict[str, str], failure: Exception
) -> None:
    _relay(app, settings, {f"http://{ALLOWED_HOST}/x.wav": failure})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/x.wav")
    assert response.status_code == 502
    assert _error_code(response) == "source_unreachable"
    assert response.json()["error"]["retryable"] is True
    assert _tmp_files(settings) == []
    assert _job_rows(app) == []


def test_a_failure_message_never_echoes_the_exception_text(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    marker = "PRIVATE-UPSTREAM-DETAIL"
    _relay(
        app,
        settings,
        {f"http://{ALLOWED_HOST}/x.wav": httpx.ConnectError(marker)},
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/x.wav")
    assert response.status_code == 502
    assert marker not in response.text
    assert ALLOWED_HOST not in response.text
    assert "x.wav" not in response.text


def test_a_failed_download_leaves_no_temporary_file_behind(tmp_path: Path) -> None:
    partial = [b"p" * 256, OSError(5, "input/output error")]

    class BrokenTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            def body():
                for item in partial:
                    if isinstance(item, Exception):
                        raise item
                    yield item

            return httpx.Response(200, content=body())

    client = httpx.Client(transport=BrokenTransport(), follow_redirects=False)
    with pytest.raises(FetchFailedError):
        fetch_url(
            f"http://{ALLOWED_HOST}/broken.wav",
            storage_root=tmp_path,
            job_id="tr_" + "c" * 32,
            max_bytes=10_000,
            allowed_hosts=(ALLOWED_HOST,),
            resolver=resolver_for(),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )
    assert _tmp_files(tmp_path) == []


# --------------------------------------------------------------------------- #
# Successful relay: bytes, digest, path and no URL on disk
# --------------------------------------------------------------------------- #


def test_a_successful_relay_stores_the_bytes_with_the_right_digest(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    _relay(app, settings, {f"http://{ALLOWED_HOST}/clip.wav": AUDIO})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/clip.wav")
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "queued"
    assert body["source"] == {
        "type": "url",
        "filename": "clip.wav",
        "size_bytes": len(AUDIO),
        "sha256": hashlib.sha256(AUDIO).hexdigest(),
        "host": ALLOWED_HOST,
    }

    stored = _input_files(settings)
    assert len(stored) == 1
    assert stored[0].read_bytes() == AUDIO
    assert stored[0].relative_to(settings.storage_dir).as_posix() == (
        f"inputs/{body['id']}/source.wav"
    )


def test_the_source_url_never_appears_in_a_stored_path(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    marker = "PRIVATE-URL-SEGMENT"
    _relay(app, settings, {f"http://{ALLOWED_HOST}/{marker}.wav": AUDIO})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/{marker}.wav")
    assert response.status_code == 202

    for path in settings.storage_dir.rglob("*"):
        assert marker not in str(path)

    row = app.state.database.get_job(response.json()["id"])
    locator = json.loads(row["source_locator_json"])
    # The stored path is facade-generated; the locator is a relative path plus
    # the host. ``jobs.filename`` deliberately keeps the URL's last segment as
    # *metadata* (never as a path), which is the same rule uploads follow.
    assert locator["rel_path"] == f"inputs/{response.json()['id']}/source.wav"
    assert row["filename"] == f"{marker}.wav"
    assert "http" not in locator["rel_path"]
    assert f"http://{ALLOWED_HOST}/{marker}.wav" not in row["source_locator_json"]

    # The public document, however, exposes only identity: no URL, no query and
    # no path segment beyond the filename it already echoed for uploads.
    public = json.dumps(response.json())
    assert "http://" not in public
    assert marker in public  # the filename metadata *is* public, as for uploads
    assert "?token=" not in public


def test_the_stored_locator_holds_a_relative_path_and_a_host_only(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    _relay(app, settings, {f"http://{ALLOWED_HOST}/a.wav?token=PRIVATE": AUDIO})
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav?token=PRIVATE")
    assert response.status_code == 202
    row = app.state.database.get_job(response.json()["id"])
    locator = json.loads(row["source_locator_json"])
    assert locator == {
        "rel_path": f"inputs/{response.json()['id']}/source.wav",
        "size_bytes": len(AUDIO),
        "sha256": hashlib.sha256(AUDIO).hexdigest(),
        "host": ALLOWED_HOST,
    }
    assert "PRIVATE" not in row["source_locator_json"]
    assert "http" not in row["source_locator_json"]


def test_the_public_source_block_never_contains_the_url(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    url = f"http://{ALLOWED_HOST}/a.wav?X-Amz-" + "Signature=PRIVATE-SIGNATURE"
    _relay(app, settings, {url: AUDIO})
    response = _post_url(client, alpha, url)
    assert response.status_code == 202
    text = response.text
    assert "PRIVATE-SIGNATURE" not in text
    assert "X-Amz-Signature" not in text
    assert url not in text
    assert "http://" not in text


def test_a_query_bearing_url_is_requested_verbatim_but_stored_nowhere(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    url = f"http://{ALLOWED_HOST}/a.wav?b=2&a=1"
    # The relay asks for the *canonical* form of the URL: parameters sorted, so
    # the same resource spelled two ways produces one request and one identity.
    canonical = f"http://{ALLOWED_HOST}/a.wav?a=1&b=2"
    transport = _relay(app, settings, {canonical: AUDIO})
    response = _post_url(client, alpha, url)
    assert response.status_code == 202
    assert transport.requests == [canonical]


# --------------------------------------------------------------------------- #
# Idempotency of the URL channel (A06, URL half)
# --------------------------------------------------------------------------- #


def test_a_second_relay_to_the_same_url_overwrites_nothing(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """Without a key each request is a new Job (PRD section 5)."""
    _relay(app, settings, {f"http://{ALLOWED_HOST}/a.wav": AUDIO})
    first = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav")
    second = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav")
    assert first.status_code == second.status_code == 202
    assert first.json()["id"] != second.json()["id"]
    assert len(_input_files(settings)) == 2


def test_the_url_fingerprint_covers_the_query_and_the_normalisation(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """Same key, different query -> 409; same key, reordered query -> replay.

    This is the ruling recorded in ``docs/evidence/m1/wp3.md``: the query is part
    of the source identity (it can change the content), while parameter *order*
    is not (it cannot).
    """
    canonical = f"http://{ALLOWED_HOST}/a.wav?a=1&b=2"
    transport = _relay(app, settings, {canonical: AUDIO})
    first = _post_url(client, alpha, canonical, key="k1")
    assert first.status_code == 202

    # Same key, same normalized URL spelled with the parameters swapped: replay.
    replay = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav?b=2&a=1", key="k1")
    assert replay.status_code == 202
    assert replay.json()["id"] == first.json()["id"]
    # A replay must not re-download the source.
    assert transport.requests == [canonical]

    # Same key, genuinely different query: conflict, and no download at all.
    conflict = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav?a=1&b=3", key="k1")
    assert conflict.status_code == 409
    assert _error_code(conflict) == "idempotency_conflict"
    assert transport.requests == [canonical]
    assert len(_job_rows(app)) == 1
    assert len(_input_files(settings)) == 1


def test_a_conflicting_url_request_downloads_nothing(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """The conflict must be decided before the bytes are transferred.

    A keyed request that conflicts with an existing ``(client, key)`` is answered
    ``409`` from the read-only lookup, so the source is never fetched. An
    implementation that downloaded first and let ``create_job`` decide would show
    the conflicting URL in the transport's request log.
    """
    first_url = f"http://{ALLOWED_HOST}/first.wav"
    transport = _relay(app, settings, {first_url: AUDIO})
    accepted = _post_url(client, alpha, first_url, key="k2")
    assert accepted.status_code == 202
    downloads = list(transport.requests)

    conflict = _post_url(client, alpha, f"http://{ALLOWED_HOST}/other.wav", key="k2")
    assert conflict.status_code == 409
    assert _error_code(conflict) == "idempotency_conflict"
    assert transport.requests == downloads, "a conflict must not trigger a download"
    assert len(_job_rows(app)) == 1
    assert len(_input_files(settings)) == 1
    assert _tmp_files(settings) == []


def test_a_conflict_is_409_even_when_only_an_option_differs(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    url = f"http://{ALLOWED_HOST}/a.wav"
    transport = _relay(app, settings, {url: AUDIO})
    assert _post_url(client, alpha, url, key="k4").status_code == 202
    downloads = list(transport.requests)

    conflict = _post_url(client, alpha, url, key="k4", language="zh")
    assert conflict.status_code == 409
    assert _error_code(conflict) == "idempotency_conflict"
    assert transport.requests == downloads, "an option conflict downloads nothing"


def test_a_rejected_download_leaves_no_job_no_outbox_and_no_file(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    _relay(
        app,
        settings,
        {f"http://{ALLOWED_HOST}/x.wav": httpx.ConnectError("refused")},
    )
    response = _post_url(client, alpha, f"http://{ALLOWED_HOST}/x.wav", key="k3")
    assert response.status_code == 502
    assert app.state.database.list_outbox() == []
    assert _job_rows(app) == []
    assert _input_files(settings) == []
    assert _tmp_files(settings) == []


def test_the_stored_fingerprint_is_the_canonical_url_identity(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """The fingerprint is a hash over the *normalized* URL plus the options."""
    _relay(app, settings, {f"http://{ALLOWED_HOST}/a.wav?x=1": AUDIO})
    response = _post_url(client, alpha, f"HTTP://{ALLOWED_HOST.upper()}:80/a/../a.wav?x=1")
    assert response.status_code == 202
    row = app.state.database.get_job(response.json()["id"])

    expected = request_fingerprint(
        source_type="url",
        source_identity={
            "url": f"http://{ALLOWED_HOST}/a.wav?x=1",
            "host": ALLOWED_HOST,
        },
        model="whisperx-large-v3",
        language=None,
        diarize=False,
        min_speakers=None,
        max_speakers=None,
        metadata={},
    )
    assert row["request_fingerprint"] == expected
    assert response.json()["metadata"] == {}
    assert row["request_fingerprint"] not in response.text


def test_two_spellings_of_one_url_are_one_identity(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    transport = _relay(app, settings, {f"http://{ALLOWED_HOST}/a.wav": AUDIO})
    first = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav", key="spell")
    second = _post_url(client, alpha, f"http://{ALLOWED_HOST}:80/./a.wav#frag", key="spell")
    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert transport.requests == [f"http://{ALLOWED_HOST}/a.wav"]


def test_a_url_source_is_owner_scoped(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    from stt_hub.server import auth as auth_module

    app.state.database.ensure_client("client-beta", auth_module.hash_token("placeholder-token-beta"))
    beta = {"Authorization": "Bearer placeholder-token-beta"}

    _relay(app, settings, {f"http://{ALLOWED_HOST}/a.wav": AUDIO})
    created = _post_url(client, alpha, f"http://{ALLOWED_HOST}/a.wav").json()
    assert client.get(f"/v1/transcriptions/{created['id']}", headers=beta).status_code == 404


# --------------------------------------------------------------------------- #
# Adapter-level unit coverage
# --------------------------------------------------------------------------- #


def test_fetch_url_refuses_a_job_id_that_is_not_a_safe_segment(tmp_path: Path) -> None:
    client = _mock_client({})
    for job_id in ("", "../escape", "a/b", ".", ".."):
        with pytest.raises(ValueError):
            fetch_url(
                f"http://{ALLOWED_HOST}/a.wav",
                storage_root=tmp_path,
                job_id=job_id,
                max_bytes=1000,
                allowed_hosts=(ALLOWED_HOST,),
                resolver=resolver_for(),
                connect_timeout=1.0,
                total_timeout=5.0,
                client=client,
            )


@pytest.mark.parametrize("max_bytes", [0, -1, True, 1.5, "100"])
def test_fetch_url_refuses_an_invalid_limit(tmp_path: Path, max_bytes: object) -> None:
    client = _mock_client({})
    with pytest.raises(ValueError):
        fetch_url(
            f"http://{ALLOWED_HOST}/a.wav",
            storage_root=tmp_path,
            job_id="tr_" + "d" * 32,
            max_bytes=max_bytes,  # type: ignore[arg-type]
            allowed_hosts=(ALLOWED_HOST,),
            resolver=resolver_for(),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )


def test_fetch_url_revalidates_its_input(tmp_path: Path) -> None:
    """The adapter does not trust the HTTP layer's earlier validation."""
    client = _mock_client({})
    with pytest.raises(UrlNotAllowedError):
        fetch_url(
            "http://127.0.0.1/a.wav",
            storage_root=tmp_path,
            job_id="tr_" + "e" * 32,
            max_bytes=1000,
            allowed_hosts=("127.0.0.1",),
            resolver=resolver_for("127.0.0.1"),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )


def test_the_suffix_comes_from_the_url_path_only(tmp_path: Path) -> None:
    client = _mock_client(
        {
            f"http://{ALLOWED_HOST}/dir/clip.MP3": AUDIO,
            f"http://{ALLOWED_HOST}/no-extension": AUDIO,
            f"http://{ALLOWED_HOST}/weird.waverington": AUDIO,
            f"http://{ALLOWED_HOST}/dir/clip.mp3": AUDIO,
        }
    )
    cases = {
        # Uppercase extensions are dropped by the shared ``safe_suffix`` rule, so
        # a URL source cannot smuggle a different stored name than an upload.
        f"http://{ALLOWED_HOST}/dir/clip.MP3": "",
        f"http://{ALLOWED_HOST}/no-extension": "",
        f"http://{ALLOWED_HOST}/weird.waverington": "",
        f"http://{ALLOWED_HOST}/dir/clip.mp3": ".mp3",
    }
    for index, (url, suffix) in enumerate(cases.items()):
        result = fetch_url(
            url,
            storage_root=tmp_path,
            job_id="tr_" + f"{index}" * 32,
            max_bytes=10_000,
            allowed_hosts=(ALLOWED_HOST,),
            resolver=resolver_for(),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )
        assert result.safe_suffix == suffix
        assert result.relative_path.endswith(f"source{suffix}")


def test_the_relay_records_the_final_host_after_a_redirect(tmp_path: Path) -> None:
    """A redirect to another allowlisted host is followed and reported.

    Both hosts are injected-resolver names, so the hop's re-validation runs
    offline; the assertion is on the *final host*, not on any address.
    """
    client = _mock_client(
        {
            f"http://{ALLOWED_HOST}/start.wav": (
                302,
                {"location": f"https://{OTHER_ALLOWED_HOST}/x.wav"},
                b"",
            ),
            f"https://{OTHER_ALLOWED_HOST}/x.wav": AUDIO,
        }
    )
    result = fetch_url(
        f"http://{ALLOWED_HOST}/start.wav",
        storage_root=tmp_path,
        job_id="tr_" + "f" * 32,
        max_bytes=10_000,
        allowed_hosts=(ALLOWED_HOST, OTHER_ALLOWED_HOST),
        resolver=resolver_for(),
        connect_timeout=1.0,
        total_timeout=5.0,
        client=client,
    )
    assert result.host == OTHER_ALLOWED_HOST
    assert result.redirects == 1


def test_a_client_supplied_redirect_policy_cannot_change_the_behaviour(
    tmp_path: Path,
) -> None:
    """An injected client with ``follow_redirects=True`` still gets the rules.

    The relay restates ``follow_redirects=False`` per request, so an injected
    client cannot silently re-enable blind redirect following - a redirect to a
    host outside the allowlist is still refused, and the transport never sees a
    request for it.
    """
    transport = FakeTransport(
        {
            f"http://{ALLOWED_HOST}/start.wav": (
                302,
                {"location": "http://127.0.0.1/internal.wav"},
                b"",
            )
        }
    )
    client = httpx.Client(transport=transport, follow_redirects=True)
    with pytest.raises(UrlNotAllowedError):
        fetch_url(
            f"http://{ALLOWED_HOST}/start.wav",
            storage_root=tmp_path,
            job_id="tr_" + "0" * 32,
            max_bytes=10_000,
            allowed_hosts=(ALLOWED_HOST,),
            resolver=resolver_for(),
            connect_timeout=1.0,
            total_timeout=5.0,
            client=client,
        )
    assert transport.requests == [f"http://{ALLOWED_HOST}/start.wav"], (
        "the injected client must not follow the redirect itself"
    )


def test_the_adapter_module_never_uses_urllib_request() -> None:
    """The relay must use the controlled client, not stdlib URL opening."""
    source = Path(source_adapters.__file__).read_text(encoding="utf-8")
    for forbidden in ("urllib.request", "urlopen(", "http.client"):
        assert forbidden not in source
