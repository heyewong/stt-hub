"""J4 unit layer: Worker configuration, identity and incarnation.

The Worker is configured, not registered (schema-design O5): these tests pin
that the identity/secret come from the environment, that the secret never
appears in a rendering, that a fresh ``inc``arnation is generated per process
start, and that a malformed configuration fails before any connection is made.
"""

from __future__ import annotations

import re

import pytest

from stt_hub.worker.config import (
    ENV_ACK_WAIT_SECONDS,
    ENV_BACKEND,
    ENV_INCARNATION,
    ENV_IDLE_EXIT_SECONDS,
    ENV_MAX_DELIVER,
    ENV_MODELS,
    ENV_NATS_URL,
    ENV_SERVER_URL,
    ENV_STALL_TIMEOUT_SECONDS,
    ENV_STATUS_INTERVAL_SECONDS,
    ENV_WORKER_ID,
    ENV_WORKER_TOKEN,
    WorkerConfig,
    WorkerConfigError,
    new_incarnation,
)

SECRET = "placeholder-worker-secret"


def base_env(**overrides: str) -> dict[str, str]:
    values = {
        ENV_WORKER_ID: "w1",
        ENV_WORKER_TOKEN: SECRET,
        ENV_SERVER_URL: "http://127.0.0.1:8080",
        ENV_NATS_URL: "nats://127.0.0.1:4222",
    }
    values.update(overrides)
    return values


def test_from_env_reads_the_worker_variables() -> None:
    config = WorkerConfig.from_env(
        base_env(
            **{
                ENV_STALL_TIMEOUT_SECONDS: "12.5",
                ENV_STATUS_INTERVAL_SECONDS: "3",
                ENV_ACK_WAIT_SECONDS: "7",
                ENV_BACKEND: "synthetic",
                ENV_MODELS: "a, b ,c",
                ENV_MAX_DELIVER: "4",
            }
        )
    )
    assert config.worker_id == "w1"
    assert config.worker_token == SECRET
    assert config.server_url == "http://127.0.0.1:8080"
    assert config.stall_timeout_seconds == 12.5
    assert config.status_interval_seconds == 3.0
    assert config.ack_wait_seconds == 7.0
    assert config.models == ("a", "b", "c")
    assert config.max_deliver == 4


@pytest.mark.parametrize("missing", [ENV_WORKER_ID, ENV_WORKER_TOKEN, ENV_SERVER_URL, ENV_NATS_URL])
def test_a_missing_required_variable_is_refused(missing: str) -> None:
    env = base_env()
    env.pop(missing)
    with pytest.raises(WorkerConfigError) as caught:
        WorkerConfig.from_env(env)
    # The refusal names the variable and never a value.
    assert missing in str(caught.value)
    assert SECRET not in str(caught.value)


def test_the_worker_token_can_come_from_the_documented_file_indirection(tmp_path) -> None:
    """B10: the class docstring promised `_FILE`/credential resolution, the code
    read only the direct variable. The real 4070 deployment presents the token as
    a file, so this is the path that has to work."""
    token_file = tmp_path / "worker_token"
    token_file.write_text(SECRET + "\n", encoding="utf-8")
    env = base_env()
    env.pop(ENV_WORKER_TOKEN)
    env[ENV_WORKER_TOKEN + "_FILE"] = str(token_file)
    config = WorkerConfig.from_env(env)
    assert config.worker_token == SECRET
    assert SECRET not in repr(config)


def test_a_blank_worker_token_file_selection_is_refused() -> None:
    env = base_env()
    env.pop(ENV_WORKER_TOKEN)
    env[ENV_WORKER_TOKEN + "_FILE"] = "   "
    with pytest.raises(Exception):
        WorkerConfig.from_env(env)


def test_a_server_url_with_embedded_credentials_is_refused() -> None:
    with pytest.raises(WorkerConfigError):
        WorkerConfig.from_env(base_env(**{ENV_SERVER_URL: "http://user:pass@127.0.0.1:8080"}))


def test_a_relative_server_url_is_refused() -> None:
    with pytest.raises(WorkerConfigError):
        WorkerConfig.from_env(base_env(**{ENV_SERVER_URL: "/internal"}))


def test_a_non_positive_bound_is_refused() -> None:
    with pytest.raises(WorkerConfigError):
        WorkerConfig.from_env(base_env(**{ENV_STALL_TIMEOUT_SECONDS: "0"}))


def test_idle_exit_defaults_to_off_and_accepts_zero() -> None:
    assert WorkerConfig.from_env(base_env()).idle_exit_seconds == 0.0
    assert (
        WorkerConfig.from_env(base_env(**{ENV_IDLE_EXIT_SECONDS: "120"})).idle_exit_seconds
        == 120.0
    )


def test_a_negative_idle_exit_threshold_is_refused() -> None:
    with pytest.raises(WorkerConfigError):
        WorkerConfig.from_env(base_env(**{ENV_IDLE_EXIT_SECONDS: "-1"}))


def test_the_secret_never_appears_in_a_rendering() -> None:
    config = WorkerConfig.from_env(base_env())
    for rendering in (repr(config), str(config.redacted())):
        assert SECRET not in rendering
        assert "127.0.0.1" not in rendering  # URLs are reported as "configured"
    assert config.redacted()["server_url"] == "configured"
    assert config.redacted()["worker_id"] == "w1"


def test_a_fresh_incarnation_is_generated_per_process_start() -> None:
    first = WorkerConfig.from_env(base_env())
    second = WorkerConfig.from_env(base_env())
    assert re.match(r"^inc_[0-9a-f]{32}$", first.incarnation)
    assert first.incarnation != second.incarnation
    assert re.match(r"^inc_[0-9a-f]{32}$", new_incarnation())


def test_a_pinned_incarnation_is_kept() -> None:
    pinned = "inc_" + "a" * 32
    config = WorkerConfig.from_env(base_env(**{ENV_INCARNATION: pinned}))
    assert config.incarnation == pinned


def test_constructing_the_dataclass_directly_also_generates_an_incarnation() -> None:
    config = WorkerConfig(
        worker_id="w1",
        worker_token=SECRET,
        server_url="http://127.0.0.1:8080",
        nats_url="nats://127.0.0.1:4222",
    )
    assert re.match(r"^inc_[0-9a-f]{32}$", config.incarnation)
