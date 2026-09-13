"""The production ASGI entrypoint (PRD sections 1.1 and 9, A14).

This module is the **one** thing a deployment starts:

.. code-block:: text

    uvicorn stt_hub.asgi:app --host 127.0.0.1 --port 8080 --workers 1

Before this module existed, ``deploy/systemd/stt-hub.service`` named
``stt_hub.asgi:app`` and no such module was in the source tree: the unit pointed
at a target that could not be imported, so the documented production entrypoint
did not exist. It exists now, and the deployment tests import *this* target
rather than searching for a string.

Two rules shape the module, and both are properties a test asserts:

**Importing it starts nothing.** Building the application object is pure
construction: the database is opened and migrated, the routes and metrics are
registered, and the dispatcher/cleanup objects are *built* - but neither loop is
started here. The background threads are started by the FastAPI **lifespan**,
which uvicorn runs after the server has bound its socket. That ordering matters
for two reasons: an import that spawned threads would make ``import
stt_hub.asgi`` (a linter, a test, a migration helper, a REPL) start a
dispatcher; and a worker that starts dispatching before it can answer HTTP has
no way to report a problem. Every failure here is therefore a *start-up*
failure: the exception propagates out of the import and the process exits
non-zero instead of running half-configured.

**Fail-closed, and quiet about secrets.** Configuration comes from exactly one
place - :func:`stt_hub.secrets.load_environ`, which parses ``STT_HUB_ENV_FILE``
strictly and lets an explicit environment variable win - and a missing or
invalid value raises :class:`~stt_hub.config.ConfigError` before anything is
served. The error text names variables and rules and never values, so a start-up
traceback in ``journalctl`` cannot leak a token; that is why the message is
constructed from the variable *name* and re-raised rather than formatted with
the mapping.

``STT_HUB_SINGLE_PROCESS=true`` is required by :meth:`Settings.from_env`, and
``run_dispatcher=True``/``run_cleanup=True`` are what make the single process
the *complete* M1 topology (HTTP + one active dispatcher + retention) rather
than a read-only replica: PRD section 1.1 has exactly one process performing all
three roles.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Mapping

from stt_hub.config import ConfigError, Settings
from stt_hub.secrets import load_environ, secret_sources
from stt_hub.server.app import create_app

__all__ = ["app", "build_settings", "create_asgi_app"]

logger = logging.getLogger("stt_hub.asgi")


def build_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Build :class:`Settings` from the single documented configuration source.

    Applies the ranked secret contract of :mod:`stt_hub.secrets`: the explicit
    process environment wins over ``STT_HUB_ENV_FILE``, which wins over the
    built-in defaults, and ``<VAR>_FILE``/``$CREDENTIALS_DIRECTORY`` resolve
    secret material without ever putting it into ``os.environ``.

    Raises :class:`~stt_hub.config.ConfigError` for anything wrong, including a
    missing ``STT_HUB_CLIENT_TOKEN``, an unreadable or malformed environment
    file, an empty secret file and a bad boolean. The message never contains a
    value.
    """
    merged = load_environ(environ)
    settings = Settings.from_env(merged)
    # A permissive secret file is a hygiene problem worth reporting, but not a
    # reason to refuse to start; the warning carries a file name and a mode and
    # never a value. Logged here (not in ``secrets``) so it lands in the
    # deployment's own journal with the rest of the start-up output.
    for warning in secret_sources(merged):
        logger.warning("%s", warning)
    return settings


def create_asgi_app(environ: Mapping[str, str] | None = None) -> Any:
    """Build the fully configured application object.

    The target startup path (J5) is: HTTP + retention cleanup + the **JetStream
    command publisher**, which is the one production outbox consumer. The legacy
    Nyralei facade dispatcher is *not* started here - it is kept only as an
    explicitly requested compatibility/rollback shape (`run_dispatcher=True`),
    and ``create_app`` refuses to run it together with the publisher (H1).

    ``STT_HUB_JS_PUBLISHER_ENABLED`` defaults to **true** (the J5 cutover): the
    public create paths write ``kind='command'``, so a production entrypoint with
    no publisher would have no outbox consumer at all - every Job would sit in
    ``queued`` forever. Two consequences are enforced here rather than left to an
    operator:

    * the switch **off** is the explicit read-only/rollback posture. It is
      accepted, but ``require_publisher=True`` makes ``/readyz`` fail (no outbox
      consumer), so such an instance is never taken for a healthy worker;
    * the switch **on** requires ``STT_HUB_NATS_URL``. A publisher with no broker
      address is a configuration error and the entrypoint refuses to start,
      instead of silently accepting work it can never drain.

    Nothing is started until uvicorn runs the lifespan.
    """
    settings = build_settings(environ)
    publisher = bool(settings.nats_publisher_enabled)
    if publisher and not (settings.nats_url or "").strip():
        raise ConfigError(
            "STT_HUB_NATS_URL is required when STT_HUB_JS_PUBLISHER_ENABLED is true; "
            "set it to the broker address, or set the publisher switch to false "
            "explicitly for a read-only instance"
        )
    return create_app(
        settings,
        run_dispatcher=False,
        run_cleanup=True,
        run_publisher=publisher,
        require_publisher=True,
    )


def __getattr__(name: str) -> Any:
    """Build ``app`` **lazily**, on first attribute access (PEP 562).

    ``uvicorn stt_hub.asgi:app`` resolves the target with ``getattr(module,
    "app")``, so this module attribute is all the deployment target needs - and
    building it here rather than at import time is what makes "importing this
    module starts nothing" true in the strongest sense.

    The difference matters. With an eager ``app = create_asgi_app()``, simply
    ``import stt_hub.asgi`` would read the operator's environment, open and
    migrate the SQLite database and build the real upstream client - which is
    unacceptable for a linter, a migration helper, a test, or any tool that
    happens to import the module tree. With the lazy form, the only code that
    triggers construction is code that actually asks for ``app``, which is
    exactly the server process.

    Configuration failures still fail closed: they are raised at the point
    ``app`` is read, which for a deployment is during uvicorn's startup, before
    the socket is bound. A missing or invalid setting therefore exits the
    process non-zero with a message naming the variable and never its value.
    """
    if name == "app":
        return create_asgi_app()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
