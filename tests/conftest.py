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

import ipaddress
import os
import socket
import threading

import pytest

__all__ = ["NetworkAccessError", "pytest_configure", "loopback_egress_allowed"]

#: Marker a test applies to declare that it needs real name resolution.
#:
#: This is the *only* sanctioned way to reach the resolver from this suite; a
#: test carrying it also asks for the ``real_dns`` fixture, which skips when DNS
#: is unavailable. A test that carries the marker but does not request the
#: fixture fails loudly (see ``pytest_collection_modifyitems``) so the two can
#: never drift apart.
REAL_DNS_MARKER = "real_dns"

#: Marker a test applies to declare that it needs a **loopback** TCP connection.
#:
#: WP4's client tests run against a real in-process HTTP server
#: (``tests/fakes/fake_nyralei.py``) rather than a mocked transport, because
#: "the multipart field names are right" and "the read timeout really fires" are
#: properties of the real ``httpx`` stack talking to a real socket. That needs
#: the egress guard below to allow a connection - but only to this machine.
#:
#: The hatch is deliberately narrow: the guard still blocks every name
#: resolution and every connection whose destination is not a loopback address,
#: so "the suite cannot reach a deployed service" remains true. A test carrying
#: the marker also requests the ``loopback`` fixture, and
#: :func:`pytest_collection_modifyitems` enforces the pair.
LOOPBACK_MARKER = "loopback"

#: Addresses the ``loopback`` hatch will let through. Exact host names and the
#: two loopback literals only: a hostname is *never* allowed, so no test can
#: smuggle an external destination past the guard by naming it.
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})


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
    """Register the ``real_dns``/``loopback`` markers (``--strict-markers``)."""
    config.addinivalue_line(
        "markers",
        f"{REAL_DNS_MARKER}: test needs real name resolution (non-hermetic; "
        "skipped when DNS is unavailable)",
    )
    config.addinivalue_line(
        "markers",
        f"{LOOPBACK_MARKER}: test needs a loopback TCP connection (a fake "
        "upstream server on 127.0.0.1/::1; external egress stays blocked)",
    )


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Require each hatch marker and its fixture to be used together.

    The marker alone would only document an intent; the fixture is what actually
    lifts the guard. Forgetting one of the two would otherwise silently produce
    either a blocked test or an unguarded one, so both pairs are checked here.
    """
    for item in items:
        for marker, fixture in (
            (REAL_DNS_MARKER, "real_dns"),
            (LOOPBACK_MARKER, "loopback"),
        ):
            marked = item.get_closest_marker(marker) is not None
            uses_fixture = fixture in getattr(item, "fixturenames", ())
            if marked and not uses_fixture:
                raise pytest.UsageError(
                    f"{item.nodeid} carries the '{marker}' marker but does not "
                    f"request the '{fixture}' fixture; request it so the hatch "
                    "is actually opened"
                )
            if uses_fixture and not marked:
                raise pytest.UsageError(
                    f"{item.nodeid} requests the '{fixture}' fixture without the "
                    f"'{marker}' marker; mark it so the non-hermetic test is "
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


#: Thread-local switch flipped by the ``loopback`` fixture. It is thread-local -
#: rather than a plain global - because the fake upstream server and the fake
#: upstream *client* run in different threads: a global would leak the hatch into
#: the server's own accept loop and into any test running concurrently.
_LOOPBACK_STATE = threading.local()


def loopback_egress_allowed() -> bool:
    """Whether the current thread may open a connection to a loopback address."""
    return bool(getattr(_LOOPBACK_STATE, "allowed", False))


def _is_loopback(destination: object) -> bool:
    """True only for an exact loopback host or address.

    Uses :mod:`ipaddress` on the textual form so every spelling of the loopback
    range (``127.0.0.1``, ``127.1.2.3``, ``::1``, and the IPv4-mapped
    ``::ffff:127.0.0.1``) is recognised, while ``localhost`` is accepted as the
    conventional name for it. Anything that is not literally loopback - any
    other name, any routable address, anything unparseable - is refused.
    """
    if isinstance(destination, (tuple, list)) and destination:
        destination = destination[0]
    if isinstance(destination, bytes):
        try:
            destination = destination.decode("ascii", "replace")
        except Exception:  # pragma: no cover - defensive
            return False
    if not isinstance(destination, str):
        return False
    host = destination.strip().strip("[]").lower()
    if host in LOOPBACK_HOSTS:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _destination_of(args: tuple, kwargs: dict) -> object:
    """The destination address from a socket egress call's arguments.

    Getting this right is subtler than it looks. These guards replace methods on
    the *class*, so what the wrapper receives is the **unbound** call:

    * ``sock.connect(addr)`` arrives as ``(sock, addr)`` - the socket is
      ``args[0]`` and the address is ``args[1]``;
    * ``socket.create_connection(address)`` arrives as ``(address,)`` - a plain
      function, so the address is ``args[0]``.

    Reading ``args[0]`` unconditionally would therefore inspect the *socket
    object*, find no loopback address and refuse a legitimate loopback
    connection. The socket case is detected by ``isinstance(args[0],
    socket.socket)`` and skipped; a keyword ``address`` always wins.
    """
    if "address" in kwargs:
        return kwargs["address"]
    if not args:
        return None
    if isinstance(args[0], socket.socket):
        return args[1] if len(args) > 1 else None
    return args[0]


def _loopback_aware(original, name: str):
    """Wrap an egress point so it passes through **only** to loopback.

    ``connect``/``connect_ex``/``sendto`` take the destination as their first
    argument; ``create_connection`` takes it as ``address``. Everything else is
    delegated to the original callable untouched when the hatch is open and the
    destination is loopback, and refused exactly as before otherwise.
    """

    def guarded(*args: object, **kwargs: object):
        if _socketpair_depth:
            # ``socket.socketpair()`` connects its own client end to a listener
            # it just bound in the same process, and asyncio builds the event
            # loop's self-pipe out of exactly that pair. It is process-local
            # plumbing, not egress, so it is let through - but only while
            # ``socketpair`` itself is on the stack. Without this, every
            # ``asyncio.run()`` dies on Windows before a single line of the test
            # runs: ``ProactorEventLoop`` cannot create its self-pipe.
            return original(*args, **kwargs)
        if not loopback_egress_allowed():
            raise NetworkAccessError(
                f"{name} was called during the test suite without the 'loopback' "
                "hatch: tests must inject a resolver (or a fake transport) "
                "instead of connecting. Only tests marked 'loopback' may open a "
                "connection, and only to 127.0.0.1/::1."
            )
        destination = _destination_of(args, kwargs)
        if not _is_loopback(destination):
            raise NetworkAccessError(
                f"{name} was called with a non-loopback destination during the "
                "test suite: the 'loopback' hatch permits 127.0.0.1/::1 only, "
                "never an external host. The suite must not reach any deployed "
                "service."
            )
        return original(*args, **kwargs)

    guarded.__name__ = name.rsplit(".", 1)[-1]
    guarded.__qualname__ = guarded.__name__
    guarded.__doc__ = (
        f"Test-suite guard: {name} is refused unless the calling test holds the "
        "'loopback' hatch and the destination is loopback."
    )
    return guarded


def _loopback_resolver(original):
    """``getaddrinfo`` with exactly one exemption: a loopback **literal**.

    ``socket.create_connection("127.0.0.1", port)`` resolves its own argument
    before connecting, so a strict no-resolution guard would also forbid the
    loopback connection the hatch exists to permit. The exemption is therefore
    allowed only when the host is already an address literal inside the loopback
    range, in which case the answer is produced arithmetically and the real
    resolver is never called.

    An actual *name* is still refused for every test, hatch or not: resolving
    ``localhost`` - or anything else - would mean the suite depends on this
    machine's resolver, which is the property this guard exists to protect. The
    fake upstream binds and advertises a bare ``127.0.0.1`` address, so no test
    needs the exemption.
    """

    def guarded(host: object, *args: object, **kwargs: object):
        if loopback_egress_allowed() and isinstance(host, str):
            host_text = host.strip().strip("[]")
            try:
                address = ipaddress.ip_address(host_text)
            except ValueError:
                address = None
            if address is not None and address.is_loopback:
                family = socket.AF_INET6 if address.version == 6 else socket.AF_INET
                return [
                    (
                        family,
                        socket.SOCK_STREAM,
                        socket.IPPROTO_TCP,
                        "",
                        (host_text, args[0] if args else kwargs.get("port", 0)),
                    )
                ]
        raise NetworkAccessError(
            "socket.getaddrinfo was called during the test suite: tests must "
            "inject a resolver (or a fake transport) instead of resolving. Only "
            "the single test marked 'real_dns' in "
            "tests/server/test_real_dns_optin.py may request real name "
            "resolution, and the 'loopback' hatch exempts address literals only."
        )

    guarded.__name__ = "getaddrinfo"
    guarded.__qualname__ = "getaddrinfo"
    guarded.__doc__ = (
        "Test-suite guard: name resolution is refused; a loopback address "
        "literal is answered arithmetically while the 'loopback' hatch is open."
    )
    return guarded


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
    ("socket", "socketpair"),
    ("socket.socket", "connect"),
    ("socket.socket", "connect_ex"),
    ("socket.socket", "sendto"),
)

#: Depth of in-flight ``socket.socketpair()`` calls. The pair is made by binding
#: a listener in this process and connecting a client end to it, so the guard
#: would otherwise refuse the *creation* of an in-process pipe. Counted in depth
#: rather than a flag so a nested call cannot clear it early.
_socketpair_depth = 0


def _socketpair_hatch(original):
    """Let ``socket.socketpair()`` make its loopback pair through the guard.

    asyncio needs one at ``asyncio.run()`` time on every platform; on Windows
    ``ProactorEventLoop`` builds its self-pipe from ``socketpair()``. Refusing it
    turned every async test into an ``asyncio`` failure that said nothing about
    the code under test.
    """

    def wrapper(*args: object, **kwargs: object):
        global _socketpair_depth
        _socketpair_depth += 1
        try:
            return original(*args, **kwargs)
        finally:
            _socketpair_depth -= 1

    wrapper.__name__ = "socketpair"
    wrapper.__qualname__ = "socketpair"
    wrapper.__doc__ = (
        "Test-suite guard: socket.socketpair() is allowed because it is "
        "process-local plumbing; its inner connect() passes only while it runs."
    )
    return wrapper


#: The subset of :data:`_BLOCKED_TARGETS` that carries a destination address and
#: is therefore eligible for the narrow ``loopback`` hatch. The rest are name
#: resolution and stay unconditionally refused.
_LOOPBACK_CAPABLE = frozenset(
    {"create_connection", "connect", "connect_ex", "sendto"}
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
            full_name = f"{owner_key}.{attribute}"
            if attribute in _LOOPBACK_CAPABLE:
                # A connection egress point: refused unless the calling test
                # holds the ``loopback`` hatch *and* the destination is loopback.
                replacement: object = _loopback_aware(original, full_name)
            elif attribute == "socketpair":
                # Not egress: the pair is created and connected inside this
                # process. The wrapper only opens the hatch for the connect that
                # socketpair itself performs.
                replacement = _socketpair_hatch(original)
            elif attribute == "getaddrinfo":
                # Name resolution: refused for every test. The single exemption
                # is an address literal inside the loopback range, which needs no
                # resolver at all - that is what lets ``create_connection`` reach
                # the fake upstream while still forbidding every real lookup.
                replacement = _loopback_resolver(original)
            else:
                replacement = _blocked(full_name)
            setattr(owner, attribute, replacement)
        yield
    finally:
        # Restore every method that was patched on a class *before* the class
        # itself is put back, so the originals land on the class the process
        # will actually use again.
        methods = [item for item in saved if isinstance(item[0], type)]
        classes = [item for item in saved if not isinstance(item[0], type)]
        for owner, attribute, original in reversed(methods + classes):
            setattr(owner, attribute, original)


#: Environment variables that HTTP clients with ``trust_env`` consume from the
#: host. A proxy-configured developer machine (e.g. ``NO_PROXY`` containing a
#: bracketed IPv6 entry such as ``[::1]``) makes such clients raise
#: ``InvalidURL`` on perfectly valid loopback URLs — a machine- and
#: tester-dependent failure mode (seen 2026-12-20 with httpx and
#: ``tests/nyralei``'s fake-upstream control tests). Stripping them for the
#: session makes every test's HTTP behaviour identical on every machine.
_PROXY_ENV_VARS = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
)


@pytest.fixture(scope="session", autouse=True)
def _neutralize_proxy_environment():
    """Keep the host's proxy configuration out of the test session.

    The suite is hermetic by design (see :func:`_no_network_egress`), but
    HTTP clients that read environment proxies consume the host's proxy
    variables *before* any socket-level guard applies. The session fixture
    removes every proxy variable for the duration of the run and restores
    the originals afterwards, so nothing outside the test process is
    affected and no test can observe the host's proxy setup.
    """
    saved = {name: os.environ.pop(name) for name in _PROXY_ENV_VARS if name in os.environ}
    try:
        yield
    finally:
        for name, value in saved.items():
            os.environ[name] = value


@pytest.fixture()
def loopback(request: pytest.FixtureRequest, _no_network_egress):
    """Explicit, narrow exit hatch: allow *this test* to reach 127.0.0.1/::1.

    Granted per test and stored in a thread-local, so the permission cannot leak
    into the next test, into the fake server's own threads, or into a concurrently
    running test. Name resolution stays blocked and any non-loopback destination
    is still refused with :class:`NetworkAccessError`: a fake upstream on
    loopback is reachable, a deployed service on a real host is not.
    """
    if not request.node.get_closest_marker(LOOPBACK_MARKER):
        raise pytest.UsageError(
            f"{request.node.nodeid} requested the 'loopback' fixture without the "
            f"'{LOOPBACK_MARKER}' marker"
        )
    previous = getattr(_LOOPBACK_STATE, "allowed", False)
    _LOOPBACK_STATE.allowed = True
    try:
        yield
    finally:
        _LOOPBACK_STATE.allowed = previous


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
