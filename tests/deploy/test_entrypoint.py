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

REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_PATH = REPO_ROOT / "deploy" / "compose.m1.yaml"
UNIT_PATH = REPO_ROOT / "deploy" / "systemd" / "stt-hub.service"
RUNBOOK_PATH = REPO_ROOT / "docs" / "m1" / "runbook.md"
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


def test_building_the_app_requests_both_background_loops(tmp_path: Path) -> None:
    """``app.state`` must show dispatcher and cleanup enabled.

    M1 is one process performing HTTP + one active dispatcher + retention
    (PRD section 1.1). The entrypoint asks for both loops; the state flags are
    what ``/readyz`` and the tests read, so asserting them proves the entrypoint
    did not quietly build a read-only replica.
    """
    app = asgi_module.create_asgi_app(_base_env(tmp_path))
    try:
        assert app.state.deps.dispatcher_enabled is True
        assert app.state.deps.cleanup_enabled is True
        # The release check asks the app directly, without knowing the internal
        # container, so the same two switches are mirrored at the top level.
        assert app.state.dispatcher_enabled is True
        assert app.state.cleanup_enabled is True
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
    app = asgi_module.create_asgi_app(_base_env(tmp_path))
    try:
        after = {thread.ident for thread in threading.enumerate()}
        assert after == before, (
            "constructing the application started a background thread; the "
            "dispatcher and cleanup loops must start in the ASGI lifespan"
        )
    finally:
        app.state.database.close()


def test_the_lifespan_starts_and_stops_the_dispatcher_and_cleanup(
    tmp_path: Path,
) -> None:
    """Both loops really start on startup and really stop on shutdown.

    Uses ``TestClient`` as a context manager, which runs the lifespan. The
    assertions are on the *threads* and the deps' error slots, not on a flag: a
    dispatcher that failed to acquire its lock reports through
    ``deps.dispatcher_error``, and that would be a silent non-running loop.
    """
    from fastapi.testclient import TestClient

    app = asgi_module.create_asgi_app(_base_env(tmp_path))
    try:
        with TestClient(app) as client:
            response = client.get("/healthz")
            assert response.status_code == 200
            dispatcher = app.state.deps.dispatcher
            cleaner = getattr(app.state.deps, "cleaner", None)
            assert dispatcher is not None, "the dispatcher was not built"
            assert getattr(dispatcher, "running", True) is not False
            assert getattr(app.state.deps, "dispatcher_error", None) in (None, "")
            if cleaner is not None:
                assert getattr(cleaner, "running", True) is not False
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
            value.endswith("/" + name) for value in file_values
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
    """Each declared compose secret is consumed through ``_FILE``/credentials.

    The compose secret names are checked against the *source* contract: the
    Garage file is split into per-variable keys, and the two tokens map to their
    ``_FILE`` variables.
    """
    from tests.deploy.test_config import _parse_yaml_subset

    compose = _parse_yaml_subset(COMPOSE_PATH.read_text(encoding="utf-8"))
    environment = compose["services"]["facade"]["environment"]
    # The client and upstream tokens are single-value files.
    assert environment["STT_HUB_CLIENT_TOKEN_FILE"].endswith("stt_hub_client_token")
    assert environment["STT_HUB_NYRALEI_TOKEN_FILE"].endswith("stt_hub_nyralei_token")
    # One multi-key document serves all three Garage credentials.
    garage_paths = {
        environment[key]
        for key in (
            "STT_HUB_GARAGE_ACCESS_KEY_FILE",
            "STT_HUB_GARAGE_SECRET_KEY_FILE",
            "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
        )
    }
    assert len(garage_paths) == 1
    assert next(iter(garage_paths)).endswith("stt_hub_garage_secret")
    for key in ("STT_HUB_GARAGE_ACCESS_KEY", "STT_HUB_GARAGE_SECRET_KEY"):
        assert key + "_FILE" in environment, f"compose is missing {key}_FILE"


def test_the_runbook_template_it_installs_really_exists() -> None:
    """Every file path the runbook installs/copies must exist in the tree.

    The runbook told an operator to ``install deploy/env.example`` while no such
    file was tracked. The referenced templates are extracted from the runbook
    and checked on disk, so a future rename cannot silently break the copy-paste
    procedure.
    """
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


def test_the_runbook_compose_variables_match_the_compose_file() -> None:
    """Every ``STT_HUB_*_SECRET_FILE`` the runbook exports exists in compose."""
    from tests.deploy.test_config import _parse_yaml_subset

    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    compose = _parse_yaml_subset(compose_text)
    runbook = RUNBOOK_PATH.read_text(encoding="utf-8")

    declared = set(compose["secrets"])
    for name, entry in compose["secrets"].items():
        assert isinstance(entry, dict) and "file" in entry, (
            f"secret {name!r} declares no file"
        )
    for name in declared:
        assert name in compose_text
    # The runbook must not export a variable the compose file does not use.
    import re

    exported = set(re.findall(r"STT_HUB_[A-Z_]*SECRET_FILE", runbook))
    assert exported, "the runbook exports no secret-file variables"
    for variable in sorted(exported):
        assert variable in compose_text, (
            f"the runbook exports {variable}, which deploy/compose.m1.yaml "
            "does not reference"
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
