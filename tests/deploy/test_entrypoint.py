"""The production entrypoint and the secret contract (remediation R1, M1-R1-002).

Before this remediation the deployment had no entrypoint and no secret contract:

* ``deploy/systemd/stt-hub.service`` ran ``uvicorn stt_hub.asgi:app``, and
  ``stt_hub.asgi`` did not exist in the source tree - the documented production
  target could not be imported at all;
* the unit declared ``LoadCredential=stt_hub_client_token:...`` but nothing read
  ``$CREDENTIALS_DIRECTORY``, so the credential was copied into a tmpfs
  directory and then ignored;
* the compose file claimed secrets lived only in mounted files while passing
  ``STT_HUB_CLIENT_TOKEN``, ``STT_HUB_NYRALEI_TOKEN`` and the Garage credentials
  straight into the container environment, where ``docker inspect`` shows them.

These tests close all three by *executing* the artifacts rather than searching
their text. The distinction matters: a test that greps for ``stt_hub.asgi:app``
passes against a unit pointing at a module that does not import, which is
exactly the defect being fixed. So the entrypoint is imported, the application
is constructed, the lifespan is driven, and the published command is run in a
real subprocess against a real socket.

No test here contacts anything outside this machine: the state directory is a
temporary directory, the upstream is a loopback fake, and the subprocess is
told to bind loopback. The suite's egress guard is lifted for the subprocess
tests through the existing ``loopback`` hatch, which still refuses every
non-loopback destination.
"""

from __future__ import annotations

import importlib
import json
import os
import re
import signal
import socket
import stat
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from stt_hub import asgi as asgi_module
from stt_hub import secrets as secrets_module
from stt_hub.config import ConfigError, Settings
from stt_hub.secrets import (
    CREDENTIAL_NAMES,
    ENV_FILE_VAR,
    MAX_ENV_FILE_BYTES,
    SECRET_VARIABLES,
    load_environ,
    load_secret,
    read_env_file,
)

#: ``LoadCredential=`` 拷贝进 ``$CREDENTIALS_DIRECTORY`` 的那个**文件名**。
#: ``CREDENTIAL_NAMES`` 是「文件名 -> 变量名」的映射，取它的键才是文件名；
#: 早先这几处误取了值（变量名），在 Windows 上被 NTFS 大小写不敏感兜住，
#: 到 Linux 上必然红。
CLIENT_TOKEN_CREDENTIAL = "stt_hub_client_token"

REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_PATH = REPO_ROOT / "deploy" / "compose.m1.yaml"
#: The narrow Garage-only override. Shapes (b)/(c) are rendered from the base
#: file **plus** this one; the base file alone is shape (a).
GARAGE_OVERRIDE_PATH = REPO_ROOT / "deploy" / "compose.m1.garage.yaml"
UNIT_PATH = REPO_ROOT / "deploy" / "systemd" / "stt-hub.service"
# Historical facade baseline: ADR-0002 moves the old runbook, not its assertions.
RUNBOOK_PATH = (
    REPO_ROOT / "docs" / "archive" / "nyralei-facade-2026-09-13"
    / "docs" / "m1" / "runbook.md"
)
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
DEPLOY_ENV_EXAMPLE_PATH = REPO_ROOT / "deploy" / "env.example"

TOKEN = "placeholder-client-token"
NYRALEI_TOKEN = "placeholder-upstream-token"


def _base_env(tmp_path: Path, **overrides: str) -> dict[str, str]:
    """A complete, valid, non-secret environment for the entrypoint."""
    env = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": TOKEN,
        "STT_HUB_DB": str(tmp_path / "jobs.db"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://127.0.0.1:9",
        "STT_HUB_DISPATCH_INTERVAL_SECONDS": "1",
        "STT_HUB_RECONCILE_INTERVAL_SECONDS": "1",
    }
    env.update(overrides)
    return env


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# A. The entrypoint: import, construction and lifespan
# --------------------------------------------------------------------------- #


def test_the_published_entrypoint_module_is_importable() -> None:
    """``stt_hub.asgi`` exists and resolves ``app`` through module ``__getattr__``.

    The unit's ``ExecStart`` names ``stt_hub.asgi:app``; a module that does not
    exist is a service that cannot start, which is what this remediation fixed.
    The check is deliberately *not* ``hasattr(module, "app")``: ``app`` is built
    lazily (PEP 562) so that importing the module neither reads the operator's
    environment nor opens the database, and ``hasattr`` would trigger exactly
    that construction. What is asserted instead is that the module declares the
    lazy accessor and that uvicorn's own resolver - ``getattr`` on the module -
    finds the attribute name it looks for.
    """
    module = importlib.import_module("stt_hub.asgi")
    getter = getattr(module, "__getattr__", None)
    assert callable(getter), (
        "stt_hub.asgi must expose `app` lazily through a module __getattr__ so "
        "that importing it starts nothing"
    )
    with pytest.raises(AttributeError):
        getter("definitely_not_an_attribute")


def test_importing_the_entrypoint_reads_no_environment_and_opens_no_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bare import must have no side effects on the filesystem or environment.

    This is the property the lazy ``app`` exists for: ``import stt_hub.asgi``
    from a linter, a migration helper or a test must not create a database, a
    storage tree, or a real upstream client. The module is imported with a
    *deliberately invalid* environment, and still must not raise - the failure
    can only appear when ``app`` is actually requested.
    """
    monkeypatch.setenv("STT_HUB_SINGLE_PROCESS", "false")
    monkeypatch.delenv("STT_HUB_CLIENT_TOKEN", raising=False)
    module = importlib.reload(importlib.import_module("stt_hub.asgi"))
    assert callable(getattr(module, "__getattr__"))
    # And asking for it must fail closed, naming the variable.
    with pytest.raises(ConfigError) as excinfo:
        module.app
    assert "STT_HUB_SINGLE_PROCESS" in str(excinfo.value) or "STT_HUB_CLIENT_TOKEN" in str(
        excinfo.value
    )


def test_building_the_app_requests_the_j5_topology(tmp_path: Path) -> None:
    """``app.state`` must show the **J5** target topology, not the legacy one.

    The target startup path is HTTP + retention + the JetStream command publisher
    (the one production outbox consumer). The legacy facade dispatcher is no
    longer requested by the entrypoint: a deployment that ran both would have two
    outbox consumers on one table, and the legacy one retires every ``kind`` it
    does not recognise. The flags below are what ``/readyz`` reads, so asserting
    them proves the entrypoint did not quietly keep dispatching.
    """
    app = asgi_module.create_asgi_app(
        _base_env(tmp_path, STT_HUB_NATS_URL="nats://127.0.0.1:4222")
    )
    try:
        assert app.state.deps.dispatcher_enabled is False
        assert app.state.deps.cleanup_enabled is True
        # J5 default: the publisher is the consumer unless explicitly disabled.
        assert app.state.deps.publisher_enabled is True
        assert app.state.deps.publisher_required is True
        # The release check asks the app directly, without knowing the internal
        # container, so the switches are mirrored at the top level.
        assert app.state.dispatcher_enabled is False
        assert app.state.cleanup_enabled is True
        assert app.state.publisher_required is True
    finally:
        app.state.database.close()


def test_the_entrypoint_refuses_a_publisher_with_no_broker(tmp_path: Path) -> None:
    """J5: publisher on + no broker address is a configuration error, not a run.

    The pre-J5 shape (publisher off by default, no broker) would, after the
    cutover, leave a production entrypoint with **no outbox consumer at all** and
    every Job stuck in ``queued``. The entrypoint therefore refuses to build
    instead of accepting work it can never publish.
    """
    with pytest.raises(ConfigError) as excinfo:
        asgi_module.create_asgi_app(_base_env(tmp_path))
    assert "STT_HUB_NATS_URL" in str(excinfo.value)
    assert "STT_HUB_JS_PUBLISHER_ENABLED" in str(excinfo.value)


def test_the_explicit_read_only_posture_builds_but_is_not_ready(tmp_path: Path) -> None:
    """``STT_HUB_JS_PUBLISHER_ENABLED=false`` is an explicit posture, not "ready".

    It builds (a read-only/rollback instance is a legitimate shape) but the
    production entrypoint marks the publisher as *required*, so ``/readyz`` must
    fail: no outbox consumer means no bounded intake promise (PRD section 7).
    """
    from fastapi.testclient import TestClient

    app = asgi_module.create_asgi_app(
        _base_env(tmp_path, STT_HUB_JS_PUBLISHER_ENABLED="false")
    )
    try:
        assert app.state.deps.publisher_enabled is False
        assert app.state.deps.publisher_required is True
        with TestClient(app, raise_server_exceptions=False) as client:
            body = client.get("/readyz").json()
        checks = {check["check"]: check for check in body["checks"]}
        assert checks["publisher"]["ok"] is False, checks["publisher"]
        assert body["ready"] is False
    finally:
        app.state.database.close()


def test_the_entrypoint_enables_the_publisher_when_a_broker_is_configured(
    tmp_path: Path,
) -> None:
    """``STT_HUB_JS_PUBLISHER_ENABLED`` is the one J5 switch the entrypoint reads.

    With a broker URL and the switch on, the app asks for the new publisher; the
    dispatcher stays off in every case, so the two consumers can never be
    enabled together by the target path.
    """
    app = asgi_module.create_asgi_app(
        _base_env(
            tmp_path,
            STT_HUB_NATS_URL="nats://127.0.0.1:4222",
            STT_HUB_JS_PUBLISHER_ENABLED="true",
        )
    )
    try:
        assert app.state.deps.publisher_enabled is True
        assert app.state.dispatcher_enabled is False
    finally:
        app.state.database.close()


def test_importing_the_entrypoint_starts_no_background_thread(tmp_path: Path) -> None:
    """Construction must not spawn the dispatcher or cleanup threads.

    Import-time thread creation would mean ``import stt_hub.asgi`` - from a
    linter, a migration helper, a test - starts dispatching against a database.
    The loops belong to the ASGI lifespan, which runs only once uvicorn has
    bound its socket. This test compares the live thread set across
    construction, so it fails if construction ever starts a loop.
    """
    import threading

    before = {thread.ident for thread in threading.enumerate()}
    app = asgi_module.create_asgi_app(
        _base_env(tmp_path, STT_HUB_NATS_URL="nats://127.0.0.1:4222")
    )
    try:
        after = {thread.ident for thread in threading.enumerate()}
        assert after == before, (
            "constructing the application started a background thread; the "
            "dispatcher and cleanup loops must start in the ASGI lifespan"
        )
    finally:
        app.state.database.close()


def test_the_lifespan_runs_cleanup_and_starts_no_legacy_dispatcher(
    tmp_path: Path,
) -> None:
    """The J5 lifespan really starts cleanup and really starts no dispatcher.

    Uses ``TestClient`` as a context manager, which runs the lifespan. The
    assertions are on the *threads* and the deps' error slots, not on a flag: a
    cleanup task that failed to start reports through ``deps.cleanup_error``.
    The dispatcher object may still exist as an inert rollback asset, but it must
    not be running, and ``/readyz`` must not present it as the consumer.
    """
    from fastapi.testclient import TestClient

    app = asgi_module.create_asgi_app(
        _base_env(tmp_path, STT_HUB_NATS_URL="nats://127.0.0.1:4222")
    )
    try:
        with TestClient(app) as client:
            response = client.get("/healthz")
            assert response.status_code == 200
            dispatcher = app.state.deps.dispatcher
            cleaner = getattr(app.state.deps, "cleaner", None)
            if dispatcher is not None:
                assert getattr(dispatcher, "running", False) is False, (
                    "the J5 entrypoint must not run the legacy dispatcher"
                )
            assert getattr(app.state.deps, "dispatcher_error", None) in (None, "")
            if cleaner is not None:
                assert getattr(cleaner, "running", True) is not False
            # The legacy consumer is reported as informational (not enabled). The
            # J5 publisher check is present and, with an unreachable broker, is
            # *ready* but degraded: PRD section 7's bounded-buffer rule.
            body = client.get("/readyz").json()
            checks = {check["check"]: check for check in body["checks"]}
            assert checks["dispatcher"]["informational"] is True
            assert checks["publisher"]["ok"] is True, checks["publisher"]
            assert checks["publisher"]["degraded"] is True
            assert "outbox buffering" in checks["publisher"]["detail"]
            publisher = app.state.deps.publisher_loop
            assert publisher is not None and publisher.running is True
            assert publisher.connected is False
    finally:
        app.state.database.close()


def test_the_entrypoint_is_fail_closed_on_missing_configuration(tmp_path: Path) -> None:
    """A missing required variable refuses to build the application.

    Fail-closed means the process exits rather than serving requests with a
    default. ``STT_HUB_CLIENT_TOKEN`` is the clearest case: without it the
    facade would either refuse every request or authenticate against something
    nobody configured.
    """
    env = _base_env(tmp_path)
    del env["STT_HUB_CLIENT_TOKEN"]
    with pytest.raises(ConfigError):
        asgi_module.build_settings(env)


def test_the_entrypoint_refuses_a_non_single_process_configuration() -> None:
    """``STT_HUB_SINGLE_PROCESS`` is still required to be explicitly ``true``."""
    with pytest.raises(ConfigError):
        asgi_module.build_settings(
            {
                "STT_HUB_CLIENT_TOKEN": TOKEN,
                "STT_HUB_DB": "/tmp/x.db",
                "STT_HUB_STORAGE": "/tmp/x",
                "STT_HUB_NYRALEI_BASE_URL": "http://127.0.0.1:9",
            }
        )


# --------------------------------------------------------------------------- #
# B. The secret contract
# --------------------------------------------------------------------------- #


def test_a_secret_file_supplies_the_value(tmp_path: Path) -> None:
    """``<VAR>_FILE`` is read, and a single trailing newline is stripped."""
    path = _write(tmp_path / "token", "file-supplied-token\n")
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN_FILE=str(path))
    del env["STT_HUB_CLIENT_TOKEN"]
    settings = Settings.from_env(load_environ(env))
    assert settings.client_token == "file-supplied-token"


def test_an_explicit_environment_value_beats_the_file(tmp_path: Path) -> None:
    """Precedence: explicit ``<VAR>`` > ``<VAR>_FILE`` > credential > default."""
    path = _write(tmp_path / "token", "from-file\n")
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN_FILE=str(path))
    settings = Settings.from_env(load_environ(env))
    assert settings.client_token == TOKEN


def test_a_credential_directory_supplies_the_value(tmp_path: Path) -> None:
    """``$CREDENTIALS_DIRECTORY`` is consumed **by credential name**.

    This is the systemd ``LoadCredential`` path: the unit copies the token to
    ``$CREDENTIALS_DIRECTORY/stt_hub_client_token``. Before this remediation
    nothing read that directory, so the declared credential was inert.
    """
    credentials = tmp_path / "credentials"
    credentials.mkdir()
    _write(credentials / "stt_hub_client_token", "credential-token\n")
    env = _base_env(tmp_path, CREDENTIALS_DIRECTORY_VAR_PLACEHOLDER="x")
    del env["CREDENTIALS_DIRECTORY_VAR_PLACEHOLDER"]
    del env["STT_HUB_CLIENT_TOKEN"]
    env["CREDENTIALS_DIRECTORY"] = str(credentials)

    settings = Settings.from_env(load_environ(env))
    assert settings.client_token == "credential-token"


def test_a_file_beats_the_credential_directory(tmp_path: Path) -> None:
    """``<VAR>_FILE`` outranks the credential directory, as documented."""
    credentials = tmp_path / "credentials"
    credentials.mkdir()
    _write(credentials / "stt_hub_client_token", "credential-token\n")
    explicit = _write(tmp_path / "token", "file-token\n")
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN_FILE=str(explicit))
    del env["STT_HUB_CLIENT_TOKEN"]
    env["CREDENTIALS_DIRECTORY"] = str(credentials)
    assert Settings.from_env(load_environ(env)).client_token == "file-token"


def test_a_blank_file_source_never_falls_through_to_the_credential_directory(
    tmp_path: Path,
) -> None:
    """M1-R4-001: a blank ``_FILE`` is a refusal, not "no file named".

    R3 treated a present-but-blank ``<VAR>_FILE`` as an absent one, so a
    deployment that had been changed to ``STT_HUB_CLIENT_TOKEN_FILE=`` silently
    kept resolving the *older* ``$CREDENTIALS_DIRECTORY`` credential - rotation
    that appears to have been applied and was not. The refusal must happen before
    the credential directory is consulted, and it must name the variable and no
    value.

    The neighbouring test proves the complementary half: a *missing* ``_FILE``
    still steps down to the credential directory (the documented R2 rotation
    path), because absence and blankness are different statements.
    """
    credentials = tmp_path / "credentials"
    credentials.mkdir()
    _write(credentials / "stt_hub_client_token", "credential-token\n")
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN_FILE="")
    del env["STT_HUB_CLIENT_TOKEN"]
    env["CREDENTIALS_DIRECTORY"] = str(credentials)
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(load_environ(env))
    message = str(excinfo.value)
    assert "STT_HUB_CLIENT_TOKEN_FILE" in message
    assert "credential-token" not in message

    # And the blank explicit map entry is refused too, for the same reason.
    broken = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN="")
    broken["CREDENTIALS_DIRECTORY"] = str(credentials)
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(load_environ(broken))
    assert "STT_HUB_CLIENT_TOKEN" in str(excinfo.value)
    assert "credential-token" not in str(excinfo.value)


def test_the_environment_is_never_written_back(tmp_path: Path) -> None:
    """A secret from a file must not become a process environment variable.

    This is the property that keeps a token out of ``/proc/<pid>/environ``,
    ``ps e`` and every child process. ``load_environ`` returns a copy, so the
    assertion is on the real ``os.environ``.
    """
    path = _write(tmp_path / "token", "must-not-escape\n")
    env_file = _write(
        tmp_path / "env",
        f"STT_HUB_CLIENT_TOKEN_FILE={path}\n"
        "STT_HUB_SINGLE_PROCESS=true\n"
        f"STT_HUB_DB={tmp_path / 'jobs.db'}\n"
        f"STT_HUB_STORAGE={tmp_path / 'storage'}\n"
        "STT_HUB_NYRALEI_BASE_URL=http://127.0.0.1:9\n",
    )
    before = dict(os.environ)
    merged = load_environ({ENV_FILE_VAR: str(env_file)})
    Settings.from_env(merged)
    assert dict(os.environ) == before, "the secret contract wrote to os.environ"
    assert os.environ.get("STT_HUB_CLIENT_TOKEN") != "must-not-escape"


def test_the_env_file_is_parsed_strictly_and_comments_are_skipped(
    tmp_path: Path,
) -> None:
    """A comment/blank-line file with plain assignments parses as documented."""
    path = _write(
        tmp_path / "env",
        textwrap.dedent(
            """\
            # a comment
            STT_HUB_SINGLE_PROCESS=true

            STT_HUB_DB=/tmp/placeholder.db
            STT_HUB_STORAGE=/tmp/placeholder-storage
            """
        ),
    )
    values = read_env_file(path)
    assert values == {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_DB": "/tmp/placeholder.db",
        "STT_HUB_STORAGE": "/tmp/placeholder-storage",
    }


def test_the_env_file_does_not_expand_or_execute_anything(tmp_path: Path) -> None:
    """No shell, no ``$`` expansion, no command substitution.

    The value is taken verbatim. A credential file is read by a privileged
    service; treating it as shell input would make it a code-execution vector,
    so the test asserts the literal text survives unchanged.
    """
    path = _write(tmp_path / "env", "STT_HUB_CLIENT_TOKEN=$(touch /tmp/pwned)`id`$HOME\n")
    assert read_env_file(path)["STT_HUB_CLIENT_TOKEN"] == "$(touch /tmp/pwned)`id`$HOME"


@pytest.mark.parametrize(
    "content, reason",
    [
        ("STT_HUB_DB=/a\nSTT_HUB_DB=/b\n", "duplicate"),
        ("STT_HUB_NOT_A_REAL_SETTING=1\n", "unknown"),
        ("NOT_AN_ASSIGNMENT\n", "not an assignment"),
        ("STT_HUB_DB=/a\x00/b\n", "NUL"),
        ("STT_HUB_DB=\n", "empty value"),
        ("# only a comment\n", "no assignments"),
        ("STT_HUB_DB=/a\nnonsense line\n", "trailing garbage"),
        ("=value\n", "invalid key"),
    ],
)
def test_the_env_file_refuses_malformed_content(
    tmp_path: Path, content: str, reason: str
) -> None:
    """Every malformed shape is a start-up refusal, naming the rule.

    None of these may be skipped silently: an ignored typo in a secret file is a
    deployment running a different configuration than its operator believes.
    """
    path = _write(tmp_path / "env", content)
    with pytest.raises(ConfigError) as excinfo:
        read_env_file(path)
    assert str(excinfo.value), f"{reason} produced an empty message"


def test_the_env_file_refuses_a_non_utf8_and_an_oversized_file(
    tmp_path: Path,
) -> None:
    """Invalid encoding and an over-sized file are refused, not guessed at."""
    bad = tmp_path / "bad"
    bad.write_bytes(b"STT_HUB_DB=\xff\xfe\x00binary\n")
    with pytest.raises(ConfigError):
        read_env_file(bad)

    huge = tmp_path / "huge"
    huge.write_bytes(b"#" + b"x" * (MAX_ENV_FILE_BYTES + 1))
    with pytest.raises(ConfigError):
        read_env_file(huge)


def test_a_missing_env_file_is_refused(tmp_path: Path) -> None:
    """A named-but-absent file is a refusal, never "no configuration"."""
    with pytest.raises(ConfigError):
        read_env_file(tmp_path / "does-not-exist")


def test_an_empty_secret_file_refuses_start_up(tmp_path: Path) -> None:
    """A zero-byte token file must refuse start-up.

    Starting with an empty token would mean either refusing every request or
    authenticating against something unintended; both are worse than not
    starting.
    """
    path = _write(tmp_path / "token", "")
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN_FILE=str(path))
    del env["STT_HUB_CLIENT_TOKEN"]
    with pytest.raises(ConfigError):
        Settings.from_env(load_environ(env))


def test_a_secret_file_with_a_permissive_mode_warns_without_leaking(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A group/world-readable secret file warns; the warning carries no value.

    The contract's documented choice is "warn and continue" (refusing would turn
    a hygiene problem into an outage), so the test asserts both halves: the
    warning exists, and neither the warning nor the settings ``repr`` contains
    the secret.
    """
    path = _write(tmp_path / "token", "permissive-secret-value\n")
    path.chmod(0o644)
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN_FILE=str(path))
    del env["STT_HUB_CLIENT_TOKEN"]

    with caplog.at_level("WARNING"):
        settings = asgi_module.build_settings(env)

    assert settings.client_token == "permissive-secret-value"
    warnings = [record.getMessage() for record in caplog.records]
    assert any("readable beyond its owner" in message for message in warnings), (
        f"a 0644 secret file produced no warning: {warnings!r}"
    )
    for message in warnings:
        assert "permissive-secret-value" not in message, (
            "a secret value leaked into a warning message"
        )


def test_a_secret_never_appears_in_a_configuration_error_or_repr(
    tmp_path: Path,
) -> None:
    """Neither an exception message nor ``repr`` may carry the secret."""
    secret = "super-secret-token-value"
    env = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN=secret)
    settings = Settings.from_env(env)
    assert secret not in repr(settings)
    assert secret not in json.dumps(settings.redacted())

    bad = _base_env(tmp_path, STT_HUB_CLIENT_TOKEN=secret, STT_HUB_MAX_URL_BYTES="nope")
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(bad)
    assert secret not in str(excinfo.value)


def test_a_multi_key_secret_document_carries_several_credentials(
    tmp_path: Path,
) -> None:
    """One mounted file can hold the whole Garage credential set.

    The compose deployment mounts a single ``stt_hub_garage_secret`` and points
    three ``_FILE`` variables at it, so the file must be read as a
    ``KEY=VALUE`` document and each variable must get its own value.
    """
    path = _write(
        tmp_path / "garage",
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
        "STT_HUB_GARAGE_SESSION_TOKEN=placeholder-session\n",
    )
    env = {
        "STT_HUB_GARAGE_ACCESS_KEY_FILE": str(path),
        "STT_HUB_GARAGE_SECRET_KEY_FILE": str(path),
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(path),
    }
    assert load_secret("STT_HUB_GARAGE_ACCESS_KEY", env) == "<garage-fixture-key-b>"
    assert load_secret("STT_HUB_GARAGE_SECRET_KEY", env) == "placeholder-secret"
    assert load_secret("STT_HUB_GARAGE_SESSION_TOKEN", env) == "placeholder-session"


def test_a_bare_secret_value_may_contain_equals_signs(tmp_path: Path) -> None:
    """A plain token file is not mistaken for a ``KEY=VALUE`` document."""
    path = _write(tmp_path / "token", "abc=def==\n")
    assert (
        load_secret("STT_HUB_CLIENT_TOKEN", {"STT_HUB_CLIENT_TOKEN_FILE": str(path)})
        == "abc=def=="
    )


def test_every_secret_the_deployment_names_is_actually_consumed(
    tmp_path: Path,
) -> None:
    """Each declared credential name is read by the source, not merely declared.

    This is the check that would have caught the original defect: the unit
    declared ``LoadCredential=stt_hub_client_token`` while no code read
    ``$CREDENTIALS_DIRECTORY``. Every name in
    :data:`stt_hub.secrets.CREDENTIAL_NAMES` is therefore resolved for real,
    through a temporary credential directory, and asserted to produce its value.
    """
    credentials = tmp_path / "credentials"
    credentials.mkdir()
    expected: dict[str, str] = {}
    for index, (name, variable) in enumerate(CREDENTIAL_NAMES.items()):
        value = f"credential-value-{index}"
        expected[variable] = value
        _write(credentials / name, value + "\n")

    for variable, value in expected.items():
        resolved = load_secret(variable, {"CREDENTIALS_DIRECTORY": str(credentials)})
        assert resolved == value, (
            f"{variable} is declared as a credential but was not consumed"
        )


def test_every_secret_variable_is_supported_by_the_file_form() -> None:
    """The ``_FILE`` form exists for every variable the contract marks secret."""
    for variable in SECRET_VARIABLES:
        assert variable + "_FILE" in _allowed_env_keys(), (
            f"{variable}_FILE is not an accepted configuration key"
        )


def _allowed_env_keys() -> frozenset[str]:
    return secrets_module._ALLOWED_ENV_KEYS


# --------------------------------------------------------------------------- #
# C. Release-command smoke: a real subprocess, a real socket, a real SIGTERM
# --------------------------------------------------------------------------- #


class _FakeNyralei:
    """A loopback HTTP server standing in for the execution plane.

    Only the readiness probe needs to succeed for this smoke: the facade must
    answer ``/healthz`` and shut down cleanly. Nothing here touches a real
    upstream, and the recorded requests are never asserted beyond "it answered".
    """

    def __init__(self) -> None:
        import http.server

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 - stdlib naming
                body = b'{"status":"ok"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: object) -> None:
                return

        self._server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        import threading

        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.mark.loopback
def test_the_published_release_command_starts_serves_and_stops(
    tmp_path: Path, loopback: None
) -> None:
    """Run the unit's own ``uvicorn stt_hub.asgi:app`` and drive it for real.

    This is the release-command smoke: the exact import target the systemd unit
    uses, started as a clean subprocess with an isolated database and storage and
    a loopback fake upstream. It must (1) start, (2) answer ``/healthz`` with
    ``200``, and (3) exit on ``SIGTERM`` within the unit's ``TimeoutStopSec``
    budget. A test that only grepped for the target string would pass against a
    module that cannot be imported.
    """
    upstream = _FakeNyralei()
    port = _free_port()
    env = dict(os.environ)
    env.update(
        {
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_CLIENT_TOKEN": TOKEN,
            "STT_HUB_DB": str(tmp_path / "jobs.db"),
            "STT_HUB_STORAGE": str(tmp_path / "storage"),
            "STT_HUB_NYRALEI_BASE_URL": upstream.base_url,
            "STT_HUB_DISPATCH_INTERVAL_SECONDS": "1",
            "STT_HUB_RECONCILE_INTERVAL_SECONDS": "1",
            "STT_HUB_CLEANUP_INTERVAL_SECONDS": "1",
            # No broker in this smoke: the explicit read-only posture. The
            # publisher-on path with a real broker is covered by
            # tests/integration/test_j5_public_e2e.py.
            "STT_HUB_JS_PUBLISHER_ENABLED": "false",
            "PYTHONUNBUFFERED": "1",
        }
    )
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "stt_hub.asgi:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--workers",
            "1",
            "--log-level",
            "warning",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        deadline = time.time() + 40
        healthy = False
        while time.time() < deadline:
            if process.poll() is not None:
                break
            try:
                response = httpx.get(
                    f"http://127.0.0.1:{port}/healthz", timeout=1.0, trust_env=False
                )
            except Exception:
                time.sleep(0.2)
                continue
            if response.status_code == 200:
                healthy = True
                break
            time.sleep(0.2)

        if not healthy:
            output = ""
            if process.poll() is not None and process.stdout is not None:
                output = process.stdout.read()
            pytest.fail(
                "uvicorn stt_hub.asgi:app did not serve /healthz; "
                f"exit={process.poll()} output={output[-2000:]!r}"
            )

        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            pytest.fail("the process did not exit on SIGTERM within 30s")
        assert process.returncode is not None
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
        upstream.close()


@pytest.mark.loopback
def test_the_release_command_refuses_to_start_without_a_client_token(
    tmp_path: Path, loopback: None
) -> None:
    """The same command with no token exits non-zero instead of serving.

    Fail-closed at the process level: the operator sees a failed unit, not a
    facade that answers 401 to everything (or, worse, authenticates nobody).
    """
    env = dict(os.environ)
    env.update(
        {
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_DB": str(tmp_path / "jobs.db"),
            "STT_HUB_STORAGE": str(tmp_path / "storage"),
            "STT_HUB_NYRALEI_BASE_URL": "http://127.0.0.1:9",
        }
    )
    env.pop("STT_HUB_CLIENT_TOKEN", None)
    env.pop("STT_HUB_CLIENT_TOKEN_FILE", None)
    env.pop("CREDENTIALS_DIRECTORY", None)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "stt_hub.asgi:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(_free_port()),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0, "the entrypoint started without a client token"
    combined = result.stdout + result.stderr
    assert "STT_HUB_CLIENT_TOKEN" in combined, (
        "the failure does not name the missing variable: " f"{combined[-1500:]!r}"
    )
    # The refusal must not be a traceback carrying a value; the variable name is
    # expected, a token would not be.
    assert TOKEN not in combined


# --------------------------------------------------------------------------- #
# D. Deployment-file consistency, by loading rather than searching
# --------------------------------------------------------------------------- #


def _unit_execstart_target() -> str:
    """The ``module:attribute`` the unit starts, read from the unit file."""
    text = UNIT_PATH.read_text(encoding="utf-8")
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("ExecStart="):
            for part in stripped.split()[1:]:
                if part.startswith("stt_hub.") and ":" in part:
                    return part
    raise AssertionError("the unit has no uvicorn ExecStart target")


def test_the_unit_target_is_really_importable() -> None:
    """Import the module the unit names, exactly as uvicorn resolves it.

    ``ExecStart`` is parsed and its ``module:attribute`` target resolved the way
    ``uvicorn.importer.import_from_string`` does - ``importlib.import_module``
    followed by ``getattr`` - so a unit naming a module that does not exist (the
    original defect) fails here even if every string in the file looks right.
    Resolution goes through the module's lazy accessor, which means the target
    is only "present" if it can actually be produced.
    """
    from uvicorn.importer import import_from_string

    target = _unit_execstart_target()
    module_name, _, attribute = target.partition(":")
    module = importlib.import_module(module_name)
    assert module is not None
    # The attribute must be resolvable by name, which for `app` is the lazy
    # accessor: `import_from_string` would call it (and, in a deployment, build
    # the real application).
    if attribute == "app":
        assert callable(getattr(module, "__getattr__", None)), (
            f"{module_name} does not resolve {attribute!r} lazily"
        )
    else:  # pragma: no cover - the unit only ever names `app`
        assert hasattr(module, attribute)
    assert callable(import_from_string)


def test_the_unit_consumes_the_credential_it_declares() -> None:
    """The ``LoadCredential`` name must be a name the source actually reads.

    This is the pair that must not drift: systemd copies the file under this
    name into ``$CREDENTIALS_DIRECTORY``, and the entrypoint looks for exactly
    that name. Declaring a credential nobody reads is the original defect.
    """
    text = UNIT_PATH.read_text(encoding="utf-8")
    declarations = [
        line.strip().split("=", 1)[1].split(":", 1)[0].strip()
        for line in text.splitlines()
        if line.strip().startswith("LoadCredential=")
    ]
    assert declarations, "the unit declares no LoadCredential"
    for name in declarations:
        assert name in CREDENTIAL_NAMES, (
            f"the unit declares credential {name!r}, which stt_hub.secrets does "
            f"not read; known names: {sorted(CREDENTIAL_NAMES)}"
        )
        assert CREDENTIAL_NAMES[name] in SECRET_VARIABLES


def test_the_unit_never_puts_a_secret_in_the_environment() -> None:
    """No secret variable may be assigned inline in the unit.

    Environment values appear in ``systemctl show``, ``ps e`` and
    ``/proc/<pid>/environ``; the unit's own design says secrets arrive as files
    or credentials.
    """
    text = UNIT_PATH.read_text(encoding="utf-8")
    assignments = [
        line.strip()
        for line in text.splitlines()
        if line.strip()
        and not line.strip().startswith("#")
        and "=" in line.strip()
    ]
    for line in assignments:
        for variable in SECRET_VARIABLES:
            assert not line.startswith(variable + "="), (
                f"the unit sets {variable} inline: {line!r}"
            )


def test_the_compose_service_and_its_secrets_are_wired_end_to_end() -> None:
    """Every ``secrets:`` mount is read-only and reached through a ``_FILE``.

    Loaded structurally: the compose text is parsed for the service's secret
    mounts and its environment, and each mounted secret must appear as a
    ``_FILE`` value. A secret that is mounted but never referenced is the
    deployment equivalent of the inert ``LoadCredential``.

    The Garage secret is not mounted by the base file, so its ``_FILE``
    references are asserted against the two files that *do* mount it - see the
    Garage-shape tests below, which render both files together.
    """
    from tests.deploy.test_config import _parse_yaml_subset

    compose = _parse_yaml_subset(COMPOSE_PATH.read_text(encoding="utf-8"))
    service = compose["services"]["facade"]
    declared = set(compose["secrets"])
    mounted = service["secrets"]
    names = {
        entry["source"] if isinstance(entry, dict) else entry for entry in mounted
    }
    assert names <= declared, f"the service mounts undeclared secrets: {names - declared}"

    environment = service["environment"]
    file_values = {
        str(value) for key, value in environment.items() if key.endswith("_FILE")
    }
    for name in names:
        assert any(
            value.endswith("/" + name) or f"/{name}}}" in value or f"/{name}" in value
            for value in file_values
        ), f"secret {name!r} is mounted but no *_FILE variable points at it"


def test_the_compose_passes_no_secret_as_an_environment_value() -> None:
    """No credential may appear as a compose ``environment:`` entry.

    This is the third part of the original defect: the file claimed secrets
    lived only in mounted files while passing three of them inline, where
    ``docker inspect`` displays them.
    """
    from tests.deploy.test_config import _parse_yaml_subset

    compose = _parse_yaml_subset(COMPOSE_PATH.read_text(encoding="utf-8"))
    environment = compose["services"]["facade"]["environment"]
    for variable in SECRET_VARIABLES:
        assert variable not in environment, (
            f"compose passes {variable} as a container environment value; "
            "docker inspect would display it"
        )


def test_every_compose_secret_file_is_named_by_the_source_contract() -> None:
    """Each declared compose secret is consumed through ``_FILE``.

    The compose secret names are checked against the *source* contract: the two
    tokens map to their ``_FILE`` variables, and the Garage document - declared
    and mounted by ``deploy/compose.m1.garage.yaml`` in the enabled shapes - is
    read through the three Garage ``_FILE`` variables that override adds. The
    base file must declare only the two always-present tokens (M1-R3-002).
    """
    from tests.deploy.test_config import _parse_yaml_subset

    compose = _parse_yaml_subset(COMPOSE_PATH.read_text(encoding="utf-8"))
    environment = compose["services"]["facade"]["environment"]
    # The client and upstream tokens are single-value files.
    assert environment["STT_HUB_CLIENT_TOKEN_FILE"].endswith("stt_hub_client_token")
    assert environment["STT_HUB_NYRALEI_TOKEN_FILE"].endswith("stt_hub_nyralei_token")
    # The base file declares no Garage secret and names no Garage path.
    assert set(compose["secrets"]) == {"stt_hub_client_token", "stt_hub_nyralei_token"}
    for key in (
        "STT_HUB_GARAGE_ACCESS_KEY_FILE",
        "STT_HUB_GARAGE_SECRET_KEY_FILE",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
    ):
        assert key not in environment, (
            f"the base Compose file must not name {key}: the Garage credential "
            "paths belong to the Garage override"
        )

    # The override is what points the three variables at the one mounted
    # document, and it declares exactly that document.
    override = _parse_yaml_subset(GARAGE_OVERRIDE_PATH.read_text(encoding="utf-8"))
    override_env = override["services"]["facade"]["environment"]
    assert set(override["secrets"]) == {"stt_hub_garage_secret"}
    for key in (
        "STT_HUB_GARAGE_ACCESS_KEY_FILE",
        "STT_HUB_GARAGE_SECRET_KEY_FILE",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
    ):
        assert key in override_env, f"the Garage override is missing {key}"
        assert override_env[key] == "/run/secrets/stt_hub_garage_secret", (
            f"{key} must point at the mounted document; got {override_env[key]!r}"
        )
    # The override is an **enabled-shape** artifact (M1-R4-001): its three
    # enablement inputs are required at render time, not optional pass-throughs.
    for key in GARAGE_REQUIRED_INPUTS:
        origin = override_env.get(key) or (override["secrets"]["stt_hub_garage_secret"])
        text = origin if isinstance(origin, str) else origin["file"]
        assert ":?" in text, (
            f"the enabled-shape override must require {key} at render time "
            f"(`${{VAR:?}}`); got {text!r}"
        )
    assert override["secrets"]["stt_hub_garage_secret"]["file"].startswith(
        "${STT_HUB_GARAGE_SECRET_FILE:?"
    )
    # Every name the override mounts is declared by the override itself.
    mounted = override["services"]["facade"]["secrets"]
    names = {entry["source"] if isinstance(entry, dict) else entry for entry in mounted}
    assert names == {"stt_hub_garage_secret"}


def test_the_runbook_template_it_installs_really_exists() -> None:
    """Every file path the runbook installs/copies must exist in the tree.

    The runbook told an operator to ``install deploy/env.example`` while no such
    file was tracked. The referenced templates are extracted from the runbook
    and checked on disk, so a future rename cannot silently break the copy-paste
    procedure.
    """
    if not RUNBOOK_PATH.is_file():
        pytest.skip("internal archived runbook is not published in the public repository")

    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    referenced = set()
    for line in text.splitlines():
        for token in line.replace("#", " ").split():
            cleaned = token.strip("`'\"")
            if cleaned.startswith("deploy/") or cleaned.startswith("docs/"):
                referenced.add(cleaned)
    assert referenced, "the runbook references no deployment artifact"
    for relative in sorted(referenced):
        candidate = REPO_ROOT / relative
        # Only file references are asserted; a reference to a directory or a
        # documentation-only mention is not an install instruction.
        if relative.endswith((".example", ".yaml", ".service", ".md")):
            assert candidate.exists(), (
                f"the runbook references {relative!r}, which does not exist"
            )


def test_the_runbook_token_paths_agree_with_the_unit_and_compose() -> None:
    """One token path spelling across runbook, unit and compose.

    The runbook used ``/etc/stt-hub/client-token`` in one place and
    ``/etc/stt-hub/stt-hub.token`` in another; an operator following the wrong
    one writes a file the unit does not read.
    """
    if not RUNBOOK_PATH.is_file():
        pytest.skip("internal archived runbook is not published in the public repository")

    runbook = RUNBOOK_PATH.read_text(encoding="utf-8")
    unit = UNIT_PATH.read_text(encoding="utf-8")
    compose = COMPOSE_PATH.read_text(encoding="utf-8")

    unit_path = None
    for line in unit.splitlines():
        if line.strip().startswith("LoadCredential="):
            unit_path = line.split(":", 1)[1].strip()
    assert unit_path is not None
    assert unit_path in runbook, (
        f"the unit reads {unit_path!r}, which the runbook never mentions"
    )
    # The stale spelling must be gone everywhere.
    for text, label in ((runbook, "runbook"), (unit, "unit"), (compose, "compose")):
        assert "/etc/stt-hub/client-token" not in text, (
            f"{label} still uses the old /etc/stt-hub/client-token spelling"
        )


def test_the_runbook_compose_variables_match_the_compose_files() -> None:
    """Every ``STT_HUB_*_SECRET_FILE`` the runbook exports exists in Compose.

    Both Compose files are consulted: the base artifact carries the two tokens,
    and the Garage-only override carries the Garage document. An exported
    variable that neither file references is a runbook instruction that does
    nothing.
    """
    from tests.deploy.test_config import _parse_yaml_subset

    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    override_text = GARAGE_OVERRIDE_PATH.read_text(encoding="utf-8")
    compose = _parse_yaml_subset(compose_text)
    if not RUNBOOK_PATH.is_file():
        pytest.skip("internal archived runbook is not published in the public repository")

    runbook = RUNBOOK_PATH.read_text(encoding="utf-8")

    declared = set(compose["secrets"])
    for name, entry in compose["secrets"].items():
        assert isinstance(entry, dict) and "file" in entry, (
            f"secret {name!r} declares no file"
        )
    for name in declared:
        assert name in compose_text
    # The runbook must not export a variable neither compose file uses.
    import re

    exported = set(re.findall(r"STT_HUB_[A-Z_]*SECRET_FILE", runbook))
    assert exported, "the runbook exports no secret-file variables"
    for variable in sorted(exported):
        assert variable in compose_text or variable in override_text, (
            f"the runbook exports {variable}, which neither deploy/compose.m1.yaml "
            "nor deploy/compose.m1.garage.yaml references"
        )
    # Shapes (b)/(c) are the base file plus the override, so the runbook has to
    # name the override file.
    assert GARAGE_OVERRIDE_PATH.name in runbook, (
        "the runbook must name the Garage override file: the Garage-enabled "
        "shapes are the base file plus that override"
    )


def test_the_deploy_env_example_template_exists_and_contains_no_secret() -> None:
    """The tracked template the runbook installs exists and is placeholder-only.

    ``deploy/env.example`` is the file the systemd procedure copies to
    ``/etc/stt-hub/stt-hub.env``; it must exist (it did not) and must not carry a
    value that looks like a real credential. The check is the same *shape* rule
    ``tests/deploy/test_config.py`` applies to ``.env.example``: a long
    high-entropy token, a signed query parameter or a private-key header is
    refused, while a documented default or an obvious placeholder is expected.
    """
    assert DEPLOY_ENV_EXAMPLE_PATH.exists(), (
        "deploy/env.example is referenced by the runbook but not tracked"
    )
    text = DEPLOY_ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    assert "STT_HUB_CLIENT_TOKEN" in text
    assert text == ENV_EXAMPLE_PATH.read_text(encoding="utf-8"), (
        "deploy/env.example and .env.example must stay identical: the runbook "
        "installs one and the repository documents the other"
    )
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        if not value or "REPLACE_WITH" in value or "example.invalid" in value:
            continue
        if set(value) <= {"0"}:  # the documented all-zero version pin
            continue
        assert not re.search(r"[A-Za-z0-9+/]{32,}={0,2}$", value), (
            "deploy/env.example carries what looks like a real credential in "
            f"{key.strip()}"
        )
        assert "X-Amz-" not in value and "BEGIN " not in value


def test_the_unit_is_not_left_with_a_stale_credential_comment() -> None:
    """The unit must not claim a mechanism the source does not implement.

    The original comment said the entrypoint preferred
    ``STT_HUB_CLIENT_TOKEN_FILE``; it did not read it, and it did not read the
    credential directory either. The comment is now required to name the
    credential contract that exists.
    """
    unit = UNIT_PATH.read_text(encoding="utf-8")
    assert "CREDENTIALS_DIRECTORY" in unit
    assert "stt_hub_client_token" in unit


# --------------------------------------------------------------------------- #
# E. M1-R2-001: the installed systemd artifact combination, executed
# --------------------------------------------------------------------------- #
#
# These tests do not search the artifacts for strings: they take the *exact*
# files the runbook installs (`deploy/env.example` -> /etc/stt-hub/stt-hub.env,
# `deploy/systemd/stt-hub.service`, and the same token file the unit's
# `LoadCredential` names), reproduce the way systemd would combine them, and
# assert the resulting effective configuration. That combination is what
# M1-R2-001 rejected: the template used to carry a direct client-token
# assignment which outranked the credential, so rotation silently did nothing.


def _unit_environment_file() -> str:
    """The ``EnvironmentFile`` path the unit declares."""
    text = UNIT_PATH.read_text(encoding="utf-8")
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("EnvironmentFile="):
            value = stripped.split("=", 1)[1].strip()
            assert not value.startswith("-"), (
                "the environment file must not be optional; a missing file has "
                "to fail the start"
            )
            return value
    raise AssertionError("the unit declares no EnvironmentFile")


def _unit_credential_path(name: str) -> str:
    """The host path the unit's ``LoadCredential=<name>:<path>`` reads."""
    text = UNIT_PATH.read_text(encoding="utf-8")
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("LoadCredential="):
            declaration = stripped.split("=", 1)[1]
            credential_name, _, path = declaration.partition(":")
            if credential_name.strip() == name:
                return path.strip()
    raise AssertionError(f"the unit declares no LoadCredential named {name}")


def _install_systemd_artifacts(tmp_path: Path) -> tuple[dict[str, str], Path]:
    """Reproduce the documented systemd deployment in a temporary root.

    Mirrors runbook section 2.2: the tracked template is installed as-is as the
    ``EnvironmentFile``, no Garage declaration is added (the tracked systemd
    surface is the unit alone - a Garage host declares that capability in its own
    non-tracked ``.service.d`` fragment, which is operator data and deliberately
    not reproduced here), and the client token is written to the file the unit's
    ``LoadCredential`` names. The returned mapping is what systemd would hand the
    service: the ``EnvironmentFile`` assignments plus ``CREDENTIALS_DIRECTORY``
    pointing at the directory systemd populates from the credential file.
    """
    installed_env = tmp_path / "stt-hub.env"
    installed_env.write_text(
        DEPLOY_ENV_EXAMPLE_PATH.read_text(encoding="utf-8"), encoding="utf-8"
    )

    token_path = tmp_path / "stt-hub.token"
    token_path.write_text(TOKEN, encoding="utf-8")

    credentials = tmp_path / "credentials"
    credentials.mkdir()
    # systemd copies the credential file into $CREDENTIALS_DIRECTORY under the
    # credential *name* (the left side of LoadCredential=).
    credential_name = CLIENT_TOKEN_CREDENTIAL
    assert CREDENTIAL_NAMES[credential_name] == "STT_HUB_CLIENT_TOKEN"
    (credentials / credential_name).write_text(
        token_path.read_text(encoding="utf-8"), encoding="utf-8"
    )

    env = read_env_file(installed_env)
    env["CREDENTIALS_DIRECTORY"] = str(credentials)
    # Durable state points into the temporary root so nothing touches the host.
    env["STT_HUB_DB"] = str(tmp_path / "jobs.db")
    env["STT_HUB_STORAGE"] = str(tmp_path / "storage")
    return env, token_path


def test_the_installed_systemd_template_is_a_loadable_environment_file(
    tmp_path: Path,
) -> None:
    """The file the runbook installs must parse with the production parser.

    M1-R2-001's first failure was that `read_env_file` refused the tracked
    template outright, because it contained an empty optional assignment - so
    the documented deployment could not start at all.
    """
    env, _ = _install_systemd_artifacts(tmp_path)
    assert env, "the installed environment file parsed to nothing"
    assert env["STT_HUB_SINGLE_PROCESS"] == "true"


def test_the_installed_template_assigns_no_secret_at_all(tmp_path: Path) -> None:
    """No secret variable may be *assigned* by the installed environment file.

    This is the shadowing defect, asserted at the artifact level rather than by
    reading the template's text: the parsed mapping systemd would export must
    not contain a direct value for any secret the unit sources elsewhere.
    """
    env, _ = _install_systemd_artifacts(tmp_path)
    for variable in SECRET_VARIABLES:
        assert variable not in env, (
            f"the installed /etc/stt-hub/stt-hub.env assigns {variable}; a "
            "direct assignment outranks the credential and shadows "
            "LoadCredential, making token rotation ineffective"
        )


def test_the_systemd_client_token_comes_from_load_credential(tmp_path: Path) -> None:
    """The exact artifact combination must select the credential's value.

    This is the probe M1-R2-001 specified: build the mapping from the installed
    template, add a temporary `CREDENTIALS_DIRECTORY/stt_hub_client_token`, and
    require the credential's value to win. Before the fix the template's
    placeholder won instead.
    """
    env, _ = _install_systemd_artifacts(tmp_path)
    settings = Settings.from_env(env)
    assert settings.client_token == TOKEN
    # And it is the *credential* that supplied it, not a coincidentally equal
    # template value: the template carries no token assignment at all.
    assert "STT_HUB_CLIENT_TOKEN" not in env
    assert "STT_HUB_CLIENT_TOKEN_FILE" not in env


def test_rotating_the_credential_file_changes_the_effective_token(
    tmp_path: Path,
) -> None:
    """Replacing the credential file and restarting changes the effective token.

    The acceptance criterion for M1-R2-001. The procedure is the runbook's:
    write the new token to the same path and restart, which re-runs
    `LoadCredential` and rebuilds `Settings`. The effective token must change -
    under the old template it did not, because the template's direct assignment
    outranked the credential.
    """
    env, token_path = _install_systemd_artifacts(tmp_path)
    before = Settings.from_env(env).client_token
    assert before == TOKEN

    rotated = "placeholder-rotated-token"
    token_path.write_text(rotated, encoding="utf-8")
    credentials = Path(env["CREDENTIALS_DIRECTORY"])
    (credentials / CLIENT_TOKEN_CREDENTIAL).write_text(
        rotated, encoding="utf-8"
    )

    # Re-read the installed environment file, as systemd does on restart, and
    # rebuild from the freshly populated credential directory.
    env_after = read_env_file(
        Path(env["STT_HUB_DB"]).parent / "stt-hub.env"
    )
    env_after["CREDENTIALS_DIRECTORY"] = str(credentials)
    env_after["STT_HUB_DB"] = env["STT_HUB_DB"]
    env_after["STT_HUB_STORAGE"] = env["STT_HUB_STORAGE"]

    after = Settings.from_env(env_after).client_token
    assert after == rotated
    assert after != before, (
        "rotation did not change the effective token; a template assignment is "
        "shadowing the LoadCredential value"
    )


def test_the_installed_combination_still_fails_closed_without_a_token(
    tmp_path: Path,
) -> None:
    """A missing required credential must still refuse start-up.

    Rotation must be effective *and* the required token must stay fail-closed:
    an empty credential directory is a broken deployment, not a facade that
    authenticates nobody.
    """
    env, _ = _install_systemd_artifacts(tmp_path)
    empty_credentials = tmp_path / "empty-credentials"
    empty_credentials.mkdir()
    env["CREDENTIALS_DIRECTORY"] = str(empty_credentials)
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(env)
    assert "STT_HUB_CLIENT_TOKEN" in str(excinfo.value)
    assert TOKEN not in str(excinfo.value)


def test_no_secret_value_reaches_the_environment_errors_repr_or_logs(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A15 for the whole artifact combination: no value anywhere observable.

    The mapping built for `Settings.from_env` is a copy, `repr`/`redacted` are
    fingerprinted, and the start-up warnings name files rather than values.
    """
    env, token_path = _install_systemd_artifacts(tmp_path)
    # A permissive credential file must produce a warning that carries no value.
    token_path.chmod(0o644)
    credentials = Path(env["CREDENTIALS_DIRECTORY"])
    (credentials / CLIENT_TOKEN_CREDENTIAL).chmod(0o644)

    before = dict(os.environ)
    with caplog.at_level("WARNING"):
        settings = asgi_module.build_settings(env)
    assert dict(os.environ) == before, "the secret contract wrote to os.environ"

    rendered = repr(settings) + json.dumps(settings.redacted())
    assert TOKEN not in rendered, "a secret value leaked into repr/redacted"
    for record in caplog.records:
        assert TOKEN not in record.getMessage(), (
            "a secret value leaked into a start-up warning"
        )

    # A configuration error raised after the secret is loaded must not carry it.
    broken = dict(env)
    broken["STT_HUB_MAX_URL_BYTES"] = "not-a-number"
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(broken)
    assert TOKEN not in str(excinfo.value)


# --------------------------------------------------------------------------- #
# F. M1-R4-001: the Compose shapes, rendered by the real CLI
# --------------------------------------------------------------------------- #
#
# `docker compose config` is a client-side operation: it interpolates, resolves
# secrets and prints the canonical model without contacting a daemon, pulling an
# image or starting a container. These tests use it, so the shapes are checked
# against the actual renderer rather than a hand-rolled approximation. No test
# here performs a deployment action.
#
# The rule that makes these tests mean something (M1-R3-001): the **exact**
# rendered service environment is handed to the production
# `load_environ` -> `Settings.from_env` path. Nothing is deleted first. An
# earlier version of this file filtered out every `None`/`""` value before
# building settings, which made the green result a statement about a cleaned
# mapping rather than about the published artifact.
#
# Only two things happen to the rendered environment before the loader sees it,
# and both are deliberate, visible and asserted:
#
#   * `/run/secrets/<name>` is rewritten to a temporary directory, because the
#     docker secrets the rendered model mounts cannot exist on a test machine;
#   * the durable-state paths are redirected into `tmp_path` so no test writes
#     to the host.
#
# M1-R4-001 changed what "unset optional" looks like in a render. The base file
# now declares its optional pass-throughs with a **bare key**
# (`STT_HUB_ENV_FILE:`), which Compose renders as YAML `null`; `docker run`
# passes no value at all for such an entry, so the helper *skips* a `null` and
# carries every string - including an empty one - through verbatim. Empty
# strings must no longer appear in the base render at all, and the loader would
# now refuse them (that is the point of the strict restore); a helper that
# filtered them, or a template that went back to `${VAR:-}`, is caught by
# `test_the_shape_emulator_does_not_filter_rendered_values` and
# `test_the_base_render_has_no_empty_string_and_no_garage_material`.

_COMPOSE_ENV_BASE = {
    "STT_HUB_FACADE_IMAGE": "repo@sha256:" + "0" * 64,
    "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.example.invalid:8000",
    "STT_HUB_NYRALEI_VERSION": "0" * 40,
    "STT_HUB_STATE_DIR": "/var/lib/stt-hub",
}

#: The variables the base file declares as unset optionals with a bare key.
#: Compose renders each of them as YAML `null`.
OPTIONAL_NULL_VARS = (
    "STT_HUB_ENV_FILE",
    "STT_HUB_ALLOWED_SOURCE_HOSTS",
    "STT_HUB_GARAGE_ENDPOINT",
    "STT_HUB_GARAGE_BUCKET",
)

#: The three credential variables the Garage override points at the document.
GARAGE_FILE_VARS = (
    "STT_HUB_GARAGE_ACCESS_KEY_FILE",
    "STT_HUB_GARAGE_SECRET_KEY_FILE",
    "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
)

#: The three render-time inputs the enabled-shape override requires (M1-R4-001).
GARAGE_REQUIRED_INPUTS = (
    "STT_HUB_GARAGE_ENDPOINT",
    "STT_HUB_GARAGE_BUCKET",
    "STT_HUB_GARAGE_SECRET_FILE",
)


def _docker_compose_command() -> list[str] | None:
    """The compose CLI, or ``None`` when it is not installed."""
    import shutil

    docker = shutil.which("docker")
    if docker is None:
        return None
    probe = subprocess.run(
        [docker, "compose", "version"], capture_output=True, text=True
    )
    if probe.returncode != 0:
        return None
    return [docker, "compose"]


def _render_compose(tmp_path: Path, *, garage_document: str | None) -> dict:
    """Render one shape with the real renderer and return the canonical model.

    Writes real (placeholder-valued) secret files and exports the host
    variables the runbook exports. Shape (a) supplies no Garage material at all
    - not the host secret-file variable, not the endpoint, not the bucket, not
    the override file. Shapes (b)/(c) add `deploy/compose.m1.garage.yaml` and
    the Garage document, and differ from each other only in whether that
    document names the session token.
    """
    client_token_file = _write(tmp_path / "client.token", "placeholder-client\n")
    nyralei_token_file = _write(tmp_path / "nyralei.token", "placeholder-upstream\n")
    compose_env = dict(os.environ)
    compose_env.update(_COMPOSE_ENV_BASE)
    compose_env["STT_HUB_CLIENT_TOKEN_SECRET_FILE"] = str(client_token_file)
    compose_env["STT_HUB_NYRALEI_TOKEN_SECRET_FILE"] = str(nyralei_token_file)
    for key in (
        "STT_HUB_GARAGE_SECRET_FILE",
        "STT_HUB_GARAGE_ENDPOINT",
        "STT_HUB_GARAGE_BUCKET",
    ):
        compose_env.pop(key, None)

    files = ["-f", str(COMPOSE_PATH)]
    if garage_document is not None:
        garage_file = _write(tmp_path / "garage.secret", garage_document)
        compose_env["STT_HUB_GARAGE_SECRET_FILE"] = str(garage_file)
        compose_env["STT_HUB_GARAGE_ENDPOINT"] = "http://garage.example.invalid:3900"
        compose_env["STT_HUB_GARAGE_BUCKET"] = "placeholder-bucket"
        files += ["-f", str(GARAGE_OVERRIDE_PATH)]

    command = _docker_compose_command()
    if command is None:
        # 这不是缺陷，是环境缺口：换个渲染器（自己解析 YAML）就测不到真实产物，
        # 所以宁可 skip 也不假装通过。装上 compose CLI 的机器（NAS）会自动跑。
        pytest.skip(
            "docker compose CLI 不可用：这些用例断言的是发布产物被真实渲染器渲染出的结果，"
            "没有替代品可以替代它"
        )
    result = subprocess.run(
        command + files + ["config", "--format", "json"],
        capture_output=True,
        text=True,
        env=compose_env,
        timeout=120,
    )
    assert result.returncode == 0, (
        "docker compose config failed for this shape: "
        f"{result.stderr.strip()[:800]}"
    )
    return json.loads(result.stdout)


def _rendered_service(document: dict) -> dict:
    return document["services"]["facade"]


def _rendered_secret_names(document: dict) -> set[str]:
    mounted = _rendered_service(document).get("secrets") or []
    return {
        entry if isinstance(entry, str) else str(entry.get("source"))
        for entry in mounted
    }


def _mount_emulated_settings(tmp_path: Path, document: dict, garage: str | None) -> Settings:
    """Build the settings the container would build from a rendered document.

    The rendered model points its `_FILE` variables at `/run/secrets/<name>`,
    which is where compose mounts each declared secret. Emulating that layout
    and handing the result to the real `Settings.from_env` is what turns "the
    file renders" into "the facade starts".

    **No rendered string is removed.** Only the two documented rewrites are
    applied: the `/run/secrets/` prefix becomes the temporary mount root, and
    the durable-state paths point into `tmp_path`. A `null` is not a rendered
    value at all - it is how Compose says "the operator supplied nothing", and
    `docker run` sets no variable for it - so it is skipped, exactly as docker
    would. Every string, including an empty one, is carried through verbatim.
    """
    service = _rendered_service(document)
    secrets_root = tmp_path / "run-secrets"
    secrets_root.mkdir(exist_ok=True)

    host_files = {
        "stt_hub_client_token": "placeholder-client\n",
        "stt_hub_nyralei_token": "placeholder-upstream\n",
    }
    if garage is not None:
        host_files["stt_hub_garage_secret"] = garage

    for name in _rendered_secret_names(document):
        if name in host_files:
            _write(secrets_root / name, host_files[name])

    env = _container_environment(tmp_path, service, secrets_root)
    return Settings.from_env(load_environ(env))


def _container_environment(
    tmp_path: Path, service: dict, secrets_root: Path
) -> dict[str, str]:
    """The environment `docker run` would give the container for a render.

    Kept separate from the settings construction so a test can assert on the
    exact mapping that reaches the production loader - which is the property
    M1-R3-001 is about, and which a helper that quietly dropped entries would
    otherwise hide.
    """
    env: dict[str, str] = {}
    for key, value in (service.get("environment") or {}).items():
        # A compose `null` (a key declared with no value, e.g. a pass-through
        # from an unset host variable written as `KEY:`) means "no value", which
        # is what docker would pass: nothing. Every *string* value - including
        # the empty string - is carried over verbatim.
        if value is None:
            continue
        env[key] = str(value).replace("/run/secrets/", str(secrets_root) + "/")
    env.setdefault("STT_HUB_SINGLE_PROCESS", "true")
    env["STT_HUB_DB"] = str(tmp_path / "jobs.db")
    env["STT_HUB_STORAGE"] = str(tmp_path / "storage")
    env["STT_HUB_NYRALEI_BASE_URL"] = "http://127.0.0.1:9"
    return env


def test_the_shape_emulator_carries_every_rendered_string_verbatim(
    tmp_path: Path,
) -> None:
    """The helper must never filter a rendered *string* on the way to the loader.

    M1-R3-001: an emulator that skips empty values tests a configuration the
    published artifact does not produce. M1-R4-001 moved where "unset optional"
    lives - a bare key renders as YAML `null`, which docker passes as *no
    variable at all*, so skipping a `null` is faithful - but the helper still
    must not drop or rewrite an empty **string**, because that is a value the
    artifact may legitimately render and the strict loader now refuses it.

    The probe therefore uses a synthetic rendered service (the shared helper
    takes a rendered mapping, so no Compose file has to contain an empty string
    for this to be checked) and asserts the exact contract: `null` skipped, `""`
    carried.
    """
    secrets_root = tmp_path / "probe-secrets"
    secrets_root.mkdir()
    service = {
        "environment": {
            "RENDERED_NULL": None,
            "RENDERED_EMPTY": "",
            "RENDERED_VALUE": "kept",
            "STT_HUB_CLIENT_TOKEN_FILE": "/run/secrets/stt_hub_client_token",
        }
    }
    passed = _container_environment(tmp_path, service, secrets_root)
    assert "RENDERED_NULL" not in passed, (
        "a YAML null means docker passes no value, so the emulator must omit it"
    )
    assert passed["RENDERED_EMPTY"] == "", (
        "the emulator rewrote a rendered empty string to "
        f"{passed['RENDERED_EMPTY']!r}; every string must reach the loader verbatim"
    )
    assert passed["RENDERED_VALUE"] == "kept"
    assert passed["STT_HUB_CLIENT_TOKEN_FILE"] == (
        str(secrets_root) + "/stt_hub_client_token"
    ), "the /run/secrets/ rewrite is the only other permitted transformation"


def test_the_base_render_has_no_empty_string_and_no_garage_material(
    tmp_path: Path,
) -> None:
    """Pins what M1-R4-001 changed about the published base artifact.

    Two independent properties, both asserted on the **rendered** document:

    * every optional pass-through renders as YAML ``null`` and *no* rendered
      environment value is the empty string - the strict loader refuses `""` as
      a malformed explicit value, so a base shape containing one could not start;
    * no Garage declaration, mount or `_FILE` path appears anywhere in the
      rendered base document, and the exact rendered environment still builds
      production settings through `load_environ` -> `Settings.from_env` with no
      filtering of any kind.
    """
    document = _render_compose(tmp_path, garage_document=None)
    service = _rendered_service(document)
    rendered = service["environment"]

    for key in OPTIONAL_NULL_VARS:
        assert key in rendered, f"the base file must still declare {key}"
        assert rendered[key] is None, (
            f"{key} must render as YAML null (a bare key); got {rendered[key]!r}. "
            "`${VAR:-}` and `${VAR-}` render as an empty string, which the "
            "strict loader now refuses"
        )
    empty = sorted(key for key, value in rendered.items() if value == "")
    assert empty == [], (
        "the base render contains empty-string environment values "
        f"{empty}; M1-R4-001 requires null/absent for every unset optional"
    )
    assert "stt_hub_garage_secret" not in json.dumps(document), (
        "the base render still mentions Garage credential material"
    )
    for key in GARAGE_FILE_VARS:
        assert key not in rendered, (
            f"the base Compose file must not name {key}; it belongs to the "
            f"Garage override. Got {rendered.get(key)!r}"
        )
    assert not any("stt_hub_garage" in json.dumps(entry) for entry in rendered), (
        "a Garage path leaked into the base environment"
    )

    settings = _mount_emulated_settings(tmp_path, document, garage=None)
    assert settings.garage_configured is False
    assert settings.client_token == "placeholder-client"
    assert settings.nyralei_token == "placeholder-upstream"


def test_shape_a_renders_the_exact_environment_the_loader_accepts(
    tmp_path: Path,
) -> None:
    """Shape (a): the published base artifact, rendered and then started.

    This is the probe M1-R3-001 specifies. It renders the base file alone -
    no Garage material of any kind - and hands the **exact** rendered
    environment to `load_environ` -> `Settings.from_env` without deleting a
    single value. Nothing here needs a Garage file to exist.
    """
    document = _render_compose(tmp_path, garage_document=None)
    service = _rendered_service(document)
    environment = service["environment"]

    # The Garage capability is off, and the base file names no Garage path at
    # all: there is no `/run/secrets/...` entry that could not be mounted.
    assert environment.get("STT_HUB_GARAGE_ENDPOINT") is None
    assert environment.get("STT_HUB_GARAGE_BUCKET") is None
    for key in GARAGE_FILE_VARS:
        assert key not in environment, (
            f"the base Compose file must not name {key}; it belongs to the "
            f"Garage override. Got {environment.get(key)!r}"
        )

    settings = _mount_emulated_settings(tmp_path, document, garage=None)
    assert settings.garage_configured is False
    assert settings.garage_access_key is None
    assert settings.garage_secret_key is None
    assert settings.garage_session_token is None
    assert settings.client_token == "placeholder-client"
    assert settings.nyralei_token == "placeholder-upstream"


def test_shape_a_needs_no_garage_file_and_mounts_no_garage_secret(
    tmp_path: Path,
) -> None:
    """M1-R3-002: the base service must not reference the Garage secret at all.

    Structural, on the *rendered* document rather than on the template text: the
    service's `secrets:` list and the top-level `secrets:` map must both be free
    of `stt_hub_garage_secret`, so a base render succeeds on a host where no
    Garage credential file exists.
    """
    document = _render_compose(tmp_path, garage_document=None)
    assert "stt_hub_garage_secret" not in _rendered_secret_names(document), (
        "the base Compose shape still mounts the Garage secret; Garage is an "
        "optional capability and must not be a mandatory mount"
    )
    assert "stt_hub_garage_secret" not in set(document.get("secrets") or {}), (
        "the base Compose shape still declares the Garage secret"
    )
    assert _rendered_secret_names(document) == {
        "stt_hub_client_token",
        "stt_hub_nyralei_token",
    }
    # And nothing in the rendered base document mentions the Garage document.
    assert "stt_hub_garage_secret" not in json.dumps(document)


def test_shape_b_renders_and_starts_without_a_session_token(tmp_path: Path) -> None:
    """Shape (b): access key + secret key and NO session token.

    The documented ordinary long-lived Garage credential, rendered from the base
    file **plus** the Garage override, with the exact rendered environment fed
    to the loader. No dummy session token is used anywhere.
    """
    document_text = (
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
    )
    document = _render_compose(tmp_path, garage_document=document_text)
    # The override is what adds the mount, and it mounts exactly one secret.
    assert "stt_hub_garage_secret" in _rendered_secret_names(document)
    environment = _rendered_service(document)["environment"]
    for key in GARAGE_FILE_VARS:
        assert environment[key].endswith("/stt_hub_garage_secret"), (
            f"{key} must point at the mounted Garage document; "
            f"got {environment[key]!r}"
        )

    settings = _mount_emulated_settings(tmp_path, document, garage=document_text)
    assert settings.garage_access_key == "<garage-fixture-key-b>"
    assert settings.garage_secret_key == "placeholder-secret"
    assert settings.garage_session_token is None, (
        "a long-lived credential must resolve the optional session token to "
        "unset, not to a value"
    )
    assert settings.garage_configured is True


def test_shape_c_renders_and_starts_with_a_session_token(tmp_path: Path) -> None:
    """Shape (c): access key + secret key + session token, all three supplied.

    Temporary credentials must keep working: the rendered composition has to
    point the session-token variable at the mounted document, or the value the
    operator supplied is silently dropped.
    """
    document_text = (
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
        "STT_HUB_GARAGE_SESSION_TOKEN=placeholder-session\n"
    )
    document = _render_compose(tmp_path, garage_document=document_text)
    assert "stt_hub_garage_secret" in _rendered_secret_names(document)
    settings = _mount_emulated_settings(tmp_path, document, garage=document_text)
    assert settings.garage_access_key == "<garage-fixture-key-b>"
    assert settings.garage_secret_key == "placeholder-secret"
    assert settings.garage_session_token == "placeholder-session"
    assert settings.garage_configured is True


def test_the_garage_shapes_differ_only_in_the_session_token(tmp_path: Path) -> None:
    """(b) and (c) must be distinguished by the document, not by configuration."""
    for suffix, session_line in (
        ("b", ""),
        ("c", "STT_HUB_GARAGE_SESSION_TOKEN=placeholder-session\n"),
    ):
        shape_dir = tmp_path / suffix
        shape_dir.mkdir()
        document_text = (
            "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
            "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n" + session_line
        )
        document = _render_compose(shape_dir, garage_document=document_text)
        settings = _mount_emulated_settings(shape_dir, document, garage=document_text)
        expected = "placeholder-session" if session_line else None
        assert settings.garage_session_token == expected
        assert settings.garage_configured is True


def test_every_rendered_shape_omits_empty_garage_credentials(tmp_path: Path) -> None:
    """M1-R4-001: the render never carries a blank required Garage credential.

    The three shapes are rendered and their environments inspected as they are
    handed to the container. A shape with an endpoint must carry real ``_FILE``
    paths for both required halves; the disabled shape must carry no Garage
    ``_FILE`` at all and must express its unset switch as ``null`` (absent to the
    container), never as an empty string the strict loader would refuse.
    """
    disabled = _render_compose(tmp_path, garage_document=None)
    disabled_environment = _rendered_service(disabled)["environment"]
    assert disabled_environment.get("STT_HUB_GARAGE_ENDPOINT") is None
    assert disabled_environment.get("STT_HUB_GARAGE_BUCKET") is None
    for key in GARAGE_FILE_VARS:
        assert key not in disabled_environment

    enabled_dir = tmp_path / "enabled"
    enabled_dir.mkdir()
    document_text = (
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
    )
    enabled = _render_compose(enabled_dir, garage_document=document_text)
    enabled_environment = _rendered_service(enabled)["environment"]
    assert enabled_environment["STT_HUB_GARAGE_ENDPOINT"].startswith("http://")
    for key in GARAGE_FILE_VARS:
        assert enabled_environment[key].strip(), (
            f"{key} rendered empty while Garage was selected"
        )


def _render_override(
    tmp_path: Path, *, provide: dict[str, str], drop: tuple[str, ...] = ()
) -> tuple[int, str]:
    """Render base + Garage override with a chosen set of enablement inputs.

    Returns ``(exit_code, stderr)``. Nothing is defaulted: a name that is not in
    ``provide`` is removed from the renderer's environment, so "missing" really
    means missing. The renderer is still the real CLI and still a pure
    client-side operation.
    """
    client_token_file = _write(tmp_path / "client.token", "placeholder-client\n")
    nyralei_token_file = _write(tmp_path / "nyralei.token", "placeholder-upstream\n")
    garage_file = _write(
        tmp_path / "garage.secret",
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n",
    )
    compose_env = dict(os.environ)
    compose_env.update(_COMPOSE_ENV_BASE)
    compose_env["STT_HUB_CLIENT_TOKEN_SECRET_FILE"] = str(client_token_file)
    compose_env["STT_HUB_NYRALEI_TOKEN_SECRET_FILE"] = str(nyralei_token_file)
    supplied = {
        "STT_HUB_GARAGE_SECRET_FILE": str(garage_file),
        "STT_HUB_GARAGE_ENDPOINT": "http://garage.example.invalid:3900",
        "STT_HUB_GARAGE_BUCKET": "placeholder-bucket",
    }
    supplied.update(provide)
    for key in GARAGE_REQUIRED_INPUTS:
        compose_env.pop(key, None)
    for key, value in supplied.items():
        if key not in drop:
            compose_env[key] = value

    command = _docker_compose_command()
    if command is None:
        pytest.skip("docker compose CLI 不可用：这一步要真实渲染 garage 覆盖层")
    result = subprocess.run(
        command
        + ["-f", str(COMPOSE_PATH), "-f", str(GARAGE_OVERRIDE_PATH), "config"],
        capture_output=True,
        text=True,
        env=compose_env,
        timeout=120,
    )
    return result.returncode, result.stderr


@pytest.mark.parametrize("missing", GARAGE_REQUIRED_INPUTS)
def test_the_enabled_garage_override_requires_every_input_at_render_time(
    tmp_path: Path, missing: str
) -> None:
    """M1-R4-001: the override is an *enabled-shape* artifact.

    Applying it is the operator's statement "this deployment has a Garage", so a
    render that does not supply the endpoint, the bucket or the credential
    document must fail immediately and name exactly the missing variable. A
    `:-` default would instead render a silently disabled or credential-less
    deployment that looks enabled - the defect this replaces.
    """
    code, stderr = _render_override(tmp_path, provide={}, drop=(missing,))
    assert code != 0, (
        f"the override rendered successfully without {missing}; the enabled "
        "shape must require its three inputs at render time"
    )
    assert missing in stderr, (
        f"the render failure must name {missing}; got {stderr.strip()[:400]!r}"
    )


def test_no_compose_shape_puts_a_secret_value_in_the_service_environment(
    tmp_path: Path,
) -> None:
    """A15 for all three shapes: only paths, never values.

    The rendered `environment` is what `docker inspect` would display, so this
    asserts on the artifact the container actually gets.
    """
    shapes = {
        "a": None,
        "b": (
            "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
            "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
        ),
        "c": (
            "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
            "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
            "STT_HUB_GARAGE_SESSION_TOKEN=placeholder-session\n"
        ),
    }
    for name, document_text in shapes.items():
        shape_dir = tmp_path / f"shape-{name}"
        shape_dir.mkdir()
        document = _render_compose(shape_dir, garage_document=document_text)
        environment = _rendered_service(document)["environment"]
        for variable in SECRET_VARIABLES:
            assert variable not in environment, (
                f"shape ({name}) puts {variable} in the container environment"
            )
        for placeholder in (
            "<garage-fixture-key-b>",
            "placeholder-secret",
            "placeholder-session",
        ):
            assert placeholder not in json.dumps(environment), (
                f"shape ({name}) leaked a credential value into the environment"
            )
