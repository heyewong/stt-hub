"""The one non-hermetic test in this repository (WP3 part 1).

Every other test in the suite runs with ``socket.getaddrinfo`` replaced by a
guard that raises (see ``tests/conftest.py``): they all inject a deterministic
resolver (``*.invalid`` names plus an explicit address answer) and a fake HTTP
transport, so they pass on a machine with no DNS and no network.

This module is the deliberate exception. It is the **only** test in the suite
that performs a real name resolution, and it exists to answer the one question
an injected resolver cannot: does the *production* default - the adapter's own
``socket.getaddrinfo`` call, the one a deployment actually uses - really raise
the public refusal when a name does not resolve? A fake resolver can only prove
what the code does with a fake.

Because a real resolution cannot be guaranteed on every machine (CI containers,
sandboxes, offline hosts, hosts with a wildcard resolver), the test is marked
``real_dns`` and requests the ``real_dns`` fixture, which **skips** it with an
explicit "DNS is unavailable" reason instead of failing. It also asserts nothing
about particular addresses or networks: it uses a reserved ``.invalid`` name
that RFC 2606/6761 guarantees never resolves, so it does not depend on the
stability of any external IP or on this host being online for the *pair* of
outcomes it accepts.
"""

from __future__ import annotations

import pytest

from stt_hub.source_adapters import UrlNotAllowedError, validate_source_url

#: Reserved by RFC 2606 / RFC 6761: this name must never resolve. The allowlist
#: contains it, so the *only* rule that can refuse the URL is the address check -
#: which is exactly the branch under test.
UNRESOLVABLE_HOST = "host-that-does-not-exist.invalid"


@pytest.mark.real_dns
def test_the_production_resolver_refuses_a_name_that_does_not_resolve(
    real_dns: None,
) -> None:
    """The default resolver path maps "no such name" to the public refusal.

    Non-hermetic: the only such test in the suite. Skipped (never failed) with
    reason "DNS is unavailable..." when this environment cannot resolve names.

    No external IP is asserted, and no address literal is used: the assertion is
    only that the production resolver's answer for a guaranteed-nonexistent
    name is the same public ``UrlNotAllowedError`` ("host did not resolve") that
    the injected-resolver tests assert - the branch itself is covered
    hermetically in ``test_url_ssrf.py``; this test only pins that the default
    wiring reaches it.
    """
    with pytest.raises(UrlNotAllowedError) as excinfo:
        validate_source_url(
            f"http://{UNRESOLVABLE_HOST}/a.wav",
            allowed_hosts=(UNRESOLVABLE_HOST,),
        )
    assert "host did not resolve" in str(excinfo.value)
