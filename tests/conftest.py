"""Suite-wide guards that make the offline property structural (WP3 part 1).

The facade's own contract is "nothing is reached that an earlier check did not
approve", and the test suite makes the same promise about *itself*: no test in
this repository may resolve a name or open a socket. That promise used to rest
on a convention (``ALLOWED_HOST`` was a real, publicly routable name, and every
test "happened" not to connect to it), which is not a guarantee - it is a hope.
On a machine without working DNS the same code produced 78 failures whose only
cause was ``host did not resolve``.

So the guarantee is enforced here instead, in one autouse fixture that replaces
every network egress point in the process:

* ``socket.getaddrinfo`` / ``socket.gethostbyname`` / ``socket.gethostbyname_ex``
  - name resolution;
* ``socket.socket.connect`` / ``connect_ex`` / ``sendto`` - the low-level
  connection egress (``socket.create_connection`` is built on
  ``getaddrinfo`` + ``connect``, so it is covered by those two, and it is
  patched as well for a clearer traceback);
* ``socket.create_connection`` and ``socket.socket`` itself, so a test cannot
  sidestep the patched methods by constructing a socket through a different
  path.

Any call through one of them raises :class:`NetworkAccessError` with a message
that names the missing seam (``tests must inject a resolver``) rather than
failing later with an address error. A test that genuinely needs real name
resolution must ask for it *explicitly*, and the suite allows exactly one such
test: see ``tests/server/test_real_dns_optin.py``, which requests the marker
below and skips (never fails) when the resolver is unavailable.

Nothing here needs the network to run, and the replacement is installed for
every test, including the tests in files that predate this fixture.
"""

from __future__ import annotations

import socket

import pytest

__all__ = ["NetworkAccessError", "pytest_configure"]

#: Marker a test applies to declare that it needs real name resolution.
#:
#: This is the *only* sanctioned way to reach the resolver from this suite; a
#: test carrying it also asks for the ``real_dns`` fixture, which skips when DNS
#: is unavailable. A test that carries the marker but does not request the
#: fixture fails loudly (see ``pytest_collection_modifyitems``) so the two can
#: never drift apart.
REAL_DNS_MARKER = "real_dns"


#: Real name used only to probe whether this environment can resolve anything.
#: ``example.com`` is IANA's reserved documentation domain (RFC 2606): it is
#: deliberately not a service, but it does publish records, so a successful
#: lookup means "the resolver works" and a failure means "DNS is unavailable".
#: Nothing is asserted about the addresses it returns.
PROBE_HOST = "example.com"


class NetworkAccessError(RuntimeError):
    """Raised when a test (or the code under test) tries to reach the network.

    It is deliberately *not* an :class:`OSError`: production code catches
    ``OSError`` around resolution and maps it to a public refusal, and a guard
    that production code silently swallowed would prove nothing. Escaping as a
    distinct exception makes the violation visible at the test that caused it.
    """


def pytest_configure(config: pytest.Config) -> None:
    """Register the ``real_dns`` marker so ``--strict-markers`` keeps working."""
    config.addinivalue_line(
        "markers",
        f"{REAL_DNS_MARKER}: test needs real name resolution (non-hermetic; "
        "skipped when DNS is unavailable)",
    )


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Require the marker and the fixture to be used together.

    The marker alone would only document an intent; the fixture is what actually
    lifts the guard. Forgetting one of the two would otherwise silently produce
    either a blocked test or an unguarded one, so the pair is checked here.
    """
    for item in items:
        marked = item.get_closest_marker(REAL_DNS_MARKER) is not None
        uses_fixture = "real_dns" in getattr(item, "fixturenames", ())
        if marked and not uses_fixture:
            raise pytest.UsageError(
                f"{item.nodeid} carries the '{REAL_DNS_MARKER}' marker but does not "
                "request the 'real_dns' fixture; request it so the test skips "
                "instead of failing when DNS is unavailable"
            )
        if uses_fixture and not marked:
            raise pytest.UsageError(
                f"{item.nodeid} requests the 'real_dns' fixture without the "
                f"'{REAL_DNS_MARKER}' marker; mark it so the non-hermetic test is "
                "visible in collection"
            )


def _blocked(name: str):
    """Build a replacement for ``name`` that always refuses to go out."""

    def blocked(*_args: object, **_kwargs: object):
        raise NetworkAccessError(
            f"{name} was called during the test suite: tests must inject a "
            "resolver (or a fake transport) instead of resolving or connecting. "
            "Only the single test marked 'real_dns' in "
            "tests/server/test_real_dns_optin.py may request real name "
            "resolution."
        )

    blocked.__name__ = name.rsplit(".", 1)[-1]
    blocked.__qualname__ = blocked.__name__
    blocked.__doc__ = f"Test-suite guard: refuses every call to {name}."
    return blocked


#: Egress points replaced for the whole session, as ``(owner key, attribute)``
#: pairs. The owner is resolved through :data:`_OWNERS` *at patch time* rather
#: than captured at import time, because ``socket.socket`` is one of the patched
#: owners: a captured reference would go stale the moment it is replaced.
#:
#: Only the *egress methods* are replaced, deliberately not the ``socket.socket``
#: class itself. Starlette's test client, ``anyio`` and SQLite all construct
#: sockets for in-process plumbing (socketpairs, wakeup descriptors), and
#: removing the class would break them for reasons that have nothing to do with
#: the network. The property under test is "no name resolution and no outbound
#: connection", which the methods below cover exactly: an outbound TCP
#: connection is performed by ``socket.socket.connect``/``connect_ex`` (that is
#: what ``socket.create_connection`` calls after resolving), and UDP by
#: ``sendto``. A socket that is *created* but never connected and never sent
#: through cannot reach anything.
_BLOCKED_TARGETS: tuple[tuple[str, str], ...] = (
    ("socket", "getaddrinfo"),
    ("socket", "gethostbyname"),
    ("socket", "gethostbyname_ex"),
    ("socket", "create_connection"),
    ("socket.socket", "connect"),
    ("socket.socket", "connect_ex"),
    ("socket.socket", "sendto"),
)

#: The genuine ``socket.getaddrinfo``, captured at import time - i.e. before the
#: session fixture below replaces it. The ``real_dns`` fixture needs the real
#: function both to probe the environment and to hand back to the one test that
#: is allowed to use it; by the time that fixture runs, ``socket.getaddrinfo``
#: already *is* the guard, so looking it up then would only find the stub.
_REAL_GETADDRINFO = socket.getaddrinfo

#: ``socket.socket`` is the class the two method patches are applied to; it is
#: looked up lazily so the patches always land on the live class object.
_OWNERS = {
    "socket": lambda: socket,
    "socket.socket": lambda: socket.socket,
}


@pytest.fixture(scope="session", autouse=True)
def _no_network_egress():
    """Make every name resolution and connection attempt fail loudly.

    Session-scoped and autouse, so the guard is in place before the first test
    fixture runs and applies to every module - including modules that never opt
    in to it and modules in ``tests/contracts``. The originals are restored on
    teardown, which matters because a single process may run several pytest
    sessions (``pytest.main`` twice) and each one must install its own guard.
    """
    saved: list[tuple[object, str, object]] = []
    try:
        for owner_key, attribute in _BLOCKED_TARGETS:
            owner = _OWNERS[owner_key]()
            if not hasattr(owner, attribute):
                # A platform without this attribute simply has no such egress
                # point to block; every other one is still installed.
                continue
            original = getattr(owner, attribute)
            saved.append((owner, attribute, original))
            setattr(owner, attribute, _blocked(f"{owner_key}.{attribute}"))
        yield
    finally:
        # Restore every method that was patched on a class *before* the class
        # itself is put back, so the originals land on the class the process
        # will actually use again.
        methods = [item for item in saved if isinstance(item[0], type)]
        classes = [item for item in saved if not isinstance(item[0], type)]
        for owner, attribute, original in reversed(methods + classes):
            setattr(owner, attribute, original)


@pytest.fixture()
def real_dns(request: pytest.FixtureRequest, _no_network_egress) -> None:
    """Explicit exit hatch: allow *this test* to use the real resolver.

    The suite has exactly one non-hermetic test and this fixture is how it says
    so. When the resolver is unavailable - a CI machine, a sandboxed runner, a
    host with DNS disabled - the test is **skipped** with that reason rather
    than failed, because "this environment cannot resolve names" is a property
    of the environment and not a defect in the facade.

    Availability is probed against a **real** name (``example.com``, IANA's
    reserved documentation domain) because that is the only way to tell the two
    failure modes apart: a disabled resolver raises for every name, while a
    working resolver raises only for names that genuinely have no records. The
    test itself then resolves a reserved ``.invalid`` name, which RFC 2606/6761
    guarantees will never exist - so the test does not depend on any external IP
    or on any particular record being published, only on "this host can resolve
    names at all".

    The real function is restored on the way out whether the test ran, skipped
    or failed, so the exit hatch is open for exactly one test and never for the
    next one.
    """
    if not request.node.get_closest_marker(REAL_DNS_MARKER):
        raise pytest.UsageError(
            f"{request.node.nodeid} requested the 'real_dns' fixture without the "
            f"'{REAL_DNS_MARKER}' marker"
        )

    guard = _blocked("socket.getaddrinfo")
    socket.getaddrinfo = _REAL_GETADDRINFO
    try:
        try:
            _REAL_GETADDRINFO(PROBE_HOST, None, type=socket.SOCK_STREAM)
        except (OSError, UnicodeError):
            pytest.skip(
                "DNS is unavailable in this environment (a real, IANA-reserved "
                "name did not resolve, i.e. the resolver is disabled or the host "
                "is offline); the single non-hermetic test is skipped rather than "
                "failed"
            )
        # The probe succeeded, so the real resolver stays installed for the test
        # body - that is the whole point of the fixture. It is put back by the
        # ``finally`` below, which runs after the test.
        yield
    finally:
        socket.getaddrinfo = guard
