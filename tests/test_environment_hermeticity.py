"""Lock in the suite's environment hermeticity (2026-12-20 open item ⑦).

The proxy-environment fixture in ``tests/conftest.py`` strips host proxy
variables for the whole session, so a developer machine with a proxy
configured — including a ``NO_PROXY`` list with bracketed IPv6 entries such
as ``[::1]``, which made httpx's ``trust_env`` proxy parsing raise
``InvalidURL: Invalid port: ':1]'`` on valid loopback URLs — runs the suite
identically to a clean CI machine.

These tests assert that property in the running session. If the fixture is
ever removed or broken, this file goes red on exactly the machines that used
to break, and stays green (correctly) on clean ones.

Both tests are network-free by design: the original failure happened while
httpx *parsed* the environment proxy configuration — before a single byte
reached the network — so locking it in must not depend on sockets, resolvers,
or the loopback exit hatch (whose state one non-hermetic test in
``tests/server/test_real_dns_optin.py`` can perturb).
"""

from __future__ import annotations

import os

import httpx
import pytest

PROXY_ENV_VARS = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
)

#: A valid loopback URL — the exact shape the fake-upstream control tests
#: use. Parsing it must never depend on the host's proxy configuration.
LOOPBACK_URL = "http://127.0.0.1:61347/v1/audio/transcriptions/reqfix_0001/cancel"


def test_no_host_proxy_environment_reaches_tests() -> None:
    """The session fixture stripped every host proxy variable.

    On a proxy-configured host this failed before the fixture existed; on a
    clean machine it holds trivially. Either way, no test can observe the
    host's proxy setup, so results do not change with the machine or the
    tester.
    """
    leaked = [name for name in PROXY_ENV_VARS if name in os.environ]
    assert leaked == [], f"host proxy env leaked into the session: {leaked}"


def test_trust_env_parsing_cannot_break_on_host_proxy_config() -> None:
    """The original failure mode — client construction with ``trust_env`` —
    cannot raise on a valid URL in this session.

    With a host ``NO_PROXY`` entry like ``[::1]``, httpx's ``trust_env``
    proxy parsing raised ``InvalidURL: Invalid port: ':1]'`` while building
    the client and matching the request — before any connection. The session
    fixture removes the host's proxy variables, so construction and request
    building here cannot observe them, on any machine.
    """
    # Client() with the default trust_env is the exact operation that broke.
    client = httpx.Client()
    try:
        request = client.build_request("POST", LOOPBACK_URL)
        assert request.url.host == "127.0.0.1"
        assert request.url.port == 61347
    finally:
        client.close()
