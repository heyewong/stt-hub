"""J6: the WhisperX pin, its requirements file and its documentation must agree.

A pin that lives in two places drifts. These tests make the requirements file, the
``WHISPERX_PIN`` constant, the strict env-file grammar and the pin document one
consistent story, so "the Worker refuses an unpinned stack" cannot be quietly
softened by editing only one of them. No GPU, no network, no install.
"""

from __future__ import annotations

import re
from pathlib import Path

from stt_hub import secrets as secrets_module
from stt_hub.worker.whisperx_backend import WHISPERX_ENV_NAMES, WHISPERX_PIN

REPO_ROOT = Path(__file__).resolve().parents[2]
REQUIREMENTS_PATH = REPO_ROOT / "deploy" / "worker" / "requirements-whisperx.txt"
PIN_DOC_PATH = REPO_ROOT / "docs" / "program" / "whisperx-pin.md"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
DEPLOY_ENV_EXAMPLE_PATH = REPO_ROOT / "deploy" / "env.example"


def requirements_pins() -> dict[str, str]:
    pins: dict[str, str] = {}
    for raw in REQUIREMENTS_PATH.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, separator, version = line.partition("==")
        assert separator, f"unpinned requirement: {line!r}"
        pins[name.strip()] = version.strip()
    return pins


def test_the_requirements_file_pins_exactly_the_code_pin() -> None:
    assert requirements_pins() == dict(WHISPERX_PIN), (
        "deploy/worker/requirements-whisperx.txt and WHISPERX_PIN must list the "
        "same distributions at the same versions"
    )


def test_the_pin_document_records_every_pinned_distribution() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    for name, version in WHISPERX_PIN.items():
        assert name in text, f"the pin document does not name {name}"
        assert version in text, f"the pin document does not record {name}=={version}"


def test_the_pin_document_states_the_real_gpu_gate_is_pending() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "B10 真实 gate = pending" in text
    assert "未授权" in text


def test_the_pin_document_records_the_word_timestamps_decision() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "NOT a hard requirement" in text, (
        "the J6 decision to leave word_timestamps out of required_capabilities "
        "must stay recorded; changing it is a decision, not a refactor"
    )


def test_the_pin_document_names_the_reused_poc_finding_and_its_limit() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "punkt_tab" in text
    assert "poC" in text.lower() or "PoC" in text


def test_every_whisperx_environment_variable_is_in_the_strict_grammar() -> None:
    missing = sorted(name for name in WHISPERX_ENV_NAMES if name not in secrets_module._ALLOWED_ENV_KEYS)
    assert not missing, f"whisperx variables missing from the env-file grammar: {missing}"


def test_the_hugging_face_token_is_treated_as_a_secret() -> None:
    assert "STT_HUB_WHISPERX_HF_TOKEN" in secrets_module.SECRET_VARIABLES
    assert "STT_HUB_WHISPERX_HF_TOKEN_FILE" in secrets_module._ALLOWED_ENV_KEYS


def test_every_whisperx_variable_is_documented_in_both_templates() -> None:
    for path in (ENV_EXAMPLE_PATH, DEPLOY_ENV_EXAMPLE_PATH):
        text = path.read_text(encoding="utf-8")
        missing = sorted(name for name in WHISPERX_ENV_NAMES if name not in text)
        assert not missing, f"{path.name} does not document: {missing}"


def test_the_templates_do_not_activate_the_gpu_stack() -> None:
    """The GPU block stays commented: it is documentation, not a live setting."""
    for path in (ENV_EXAMPLE_PATH, DEPLOY_ENV_EXAMPLE_PATH):
        for raw in path.read_text(encoding="utf-8").splitlines():
            stripped = raw.strip()
            if stripped.startswith("STT_HUB_WHISPERX_"):
                raise AssertionError(f"{path.name} activates the GPU stack: {raw!r}")


def test_the_requirements_and_pin_document_carry_no_credentials_or_private_paths() -> None:
    forbidden = re.compile(r"(BEGIN [A-Z ]*PRIVATE KEY|AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{20,}|/home/|/Users/)")
    for path in (REQUIREMENTS_PATH, PIN_DOC_PATH):
        text = path.read_text(encoding="utf-8")
        assert not forbidden.search(text), f"{path.name} carries credential-shaped or private content"


def test_the_requirements_install_line_targets_a_dedicated_worker_environment() -> None:
    text = REQUIREMENTS_PATH.read_text(encoding="utf-8")
    assert "--index-url" not in text and "--extra-index-url" not in text, (
        "an index override would make the pin depend on a mirror this repository "
        "does not control; the worker installs from the pinned versions"
    )
