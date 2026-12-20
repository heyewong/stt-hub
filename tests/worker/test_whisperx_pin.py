"""J6: the WhisperX pin, its requirements file and its documentation must agree.

A pin that lives in two places drifts. These tests make the requirements file, the
``WHISPERX_PIN`` constant, the strict env-file grammar and the pin document one
consistent story, so "the Worker refuses an unpinned stack" cannot be quietly
softened by editing only one of them. No GPU, no network, no install.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from stt_hub import secrets as secrets_module
from stt_hub.worker.backends import BackendError
from stt_hub.worker.whisperx_backend import (
    PIN_PROFILE_CUDA,
    PIN_PROFILE_CPU_DARWIN,
    WHISPERX_ENV_NAMES,
    WHISPERX_PIN,
    WHISPERX_PIN_CPU_DARWIN,
    pin_for_profile,
    pin_profile_for,
    verify_pinned_versions,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
REQUIREMENTS_PATH = REPO_ROOT / "deploy" / "worker" / "requirements-whisperx.txt"
MACOS_REQUIREMENTS_PATH = (
    REPO_ROOT / "deploy" / "worker" / "requirements-whisperx-macos-arm64.txt"
)
LOCK_PATH = REPO_ROOT / "deploy" / "worker" / "requirements-whisperx-lock.txt"
PIN_DOC_PATH = REPO_ROOT / "docs" / "program" / "whisperx-pin.md"
EVIDENCE_PATH = REPO_ROOT / "docs" / "evidence" / "program" / "b10-2026-09-14.md"
BACKEND_PATH = REPO_ROOT / "src" / "stt_hub" / "worker" / "whisperx_backend.py"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
DEPLOY_ENV_EXAMPLE_PATH = REPO_ROOT / "deploy" / "env.example"

#: B10-R1-04: the five tracked artifacts that carried a host user's absolute
#: path. The pattern covers POSIX homes **and** Windows drive-letter homes; the
#: old regex only knew `/home/` and `/Users/`, so `C:\Users\<user>\...` slipped
#: through in a docstring, a lock header and an evidence line.
FORBIDDEN_PATTERNS = re.compile(
    r"(BEGIN [A-Z ]*PRIVATE KEY"
    r"|AKIA[0-9A-Z]{16}"
    r"|ghp_[A-Za-z0-9]{20,}"
    r"|/home/"
    r"|/Users/"
    r"|[A-Za-z]:\\[Uu]sers\\)"
)


def requirements_pins(path: Path = REQUIREMENTS_PATH) -> dict[str, str]:
    pins: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith("-"):
            # A leading `-` is an install directive (`--extra-index-url`), not a
            # requirement; the index itself is checked by its own test below.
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


def test_the_macos_requirements_file_pins_exactly_the_macos_code_pin() -> None:
    assert requirements_pins(MACOS_REQUIREMENTS_PATH) == dict(WHISPERX_PIN_CPU_DARWIN), (
        "deploy/worker/requirements-whisperx-macos-arm64.txt and "
        "WHISPERX_PIN_CPU_DARWIN must list the same distributions at the same "
        "versions"
    )


def test_pin_profile_selection_is_explicit_and_fail_closed() -> None:
    assert (
        pin_profile_for("cpu", platform="darwin", machine="arm64")
        == PIN_PROFILE_CPU_DARWIN
    )
    assert pin_for_profile(PIN_PROFILE_CPU_DARWIN) is WHISPERX_PIN_CPU_DARWIN
    # Everything without a measured profile keeps the CUDA pin and therefore
    # fails closed instead of silently accepting an unpinned stack.
    assert pin_profile_for("cuda", platform="darwin", machine="arm64") == PIN_PROFILE_CUDA
    assert pin_profile_for("mps", platform="darwin", machine="arm64") == PIN_PROFILE_CUDA
    assert pin_profile_for("cpu", platform="win32", machine="AMD64") == PIN_PROFILE_CUDA
    assert pin_for_profile(PIN_PROFILE_CUDA) is WHISPERX_PIN


def test_the_macos_pin_is_accepted_only_when_that_profile_is_selected() -> None:
    installed = dict(WHISPERX_PIN_CPU_DARWIN)
    verify_pinned_versions(installed, pin=WHISPERX_PIN_CPU_DARWIN)
    with pytest.raises(BackendError) as caught:
        verify_pinned_versions(installed)
    assert caught.value.error_class == "model_load_failed"
    assert "torch" in str(caught.value)


def test_the_pin_document_records_every_pinned_distribution() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    for name, version in WHISPERX_PIN.items():
        assert name in text, f"the pin document does not name {name}"
        assert version in text, f"the pin document does not record {name}=={version}"


def test_the_pin_document_records_the_macos_cpu_profile() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "macOS arm64" in text
    assert "WHISPERX_PIN_CPU_DARWIN" in text
    for name, version in WHISPERX_PIN_CPU_DARWIN.items():
        assert name in text, f"the pin document does not name the macOS pin {name}"
        assert version in text, f"the pin document does not record {name}=={version}"
    assert "20261206-mac-worker-feasibility.md" in text


def test_the_pin_document_records_the_real_gpu_run() -> None:
    """B10 executed on the real 4070: the pin is measured, not declared.

    Before B10 this asserted the gate was `pending`/`未授权`. That is no longer
    the truth, so the assertion moves with the record instead of being dropped:
    the document must still name the real execution, its evidence file and the
    measured (not declared) provenance.
    """
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "B10" in text
    assert "b10-2026-09-14.md" in text
    assert "4070" in text
    assert "pip freeze" in text
    assert "B10 真实 gate = pending" not in text, (
        "the document must no longer claim the real-GPU gate is pending"
    )


def test_the_pin_document_records_the_v2_word_timestamps_decision() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "canonical result v2" in text
    assert "hard requirement" in text
    assert "word_timestamps" in text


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
    """No credential shape and no host user's absolute path, in any B10 artifact.

    B10-R1-04: the scan now covers all five artifacts that actually carried a
    `C:\\Users\\<user>\\...` path (requirements, lock, pin document, B10 evidence
    and the adapter docstring), and the pattern blocks Windows drive-letter home
    paths as well as POSIX ones. The files use `<worker-venv>` /
    `<worker-ship-dir>` placeholders instead.
    """
    for path in (
        REQUIREMENTS_PATH,
        LOCK_PATH,
        PIN_DOC_PATH,
        EVIDENCE_PATH,
        BACKEND_PATH,
    ):
        if not path.is_file():
            # Internal evidence docs are not published in the public repo;
            # the scan covers every artifact that is present.
            continue
        text = path.read_text(encoding="utf-8")
        match = FORBIDDEN_PATTERNS.search(text)
        assert match is None, (
            f"{path.name} carries credential-shaped or private content: {match.group(0)!r}"
        )


def test_the_windows_home_path_pattern_really_matches() -> None:
    """The added alternative is not a dead branch (B10-R1-04).

    A `[A-Za-z]:\\\\Users\\\\` path must be caught; without this assertion the
    extended regex could be silently mistyped and still pass every artifact.
    """
    assert FORBIDDEN_PATTERNS.search(r"C:\Users\someone\venv\python.exe")
    assert FORBIDDEN_PATTERNS.search(r"d:\users\someone\x")  # Windows paths are case-insensitive
    assert FORBIDDEN_PATTERNS.search("/Users/someone/venv")
    assert FORBIDDEN_PATTERNS.search("/home/someone/venv")
    assert FORBIDDEN_PATTERNS.search("<worker-venv>\\Scripts\\python.exe") is None


def test_the_requirements_install_line_targets_a_dedicated_worker_environment() -> None:
    """The only index the pin may name is PyTorch's own CUDA-12.4 channel.

    J6 asserted "no index URL at all", which held while the pin was a PyPI-only
    *declaration*. B10 measured the host: its torch/torchaudio/torchvision carry
    the `+cu124` local version, which only exists on PyTorch's official wheel
    index, so naming that index is what makes the pin installable and honest.
    The rule that still holds - and is what this test now enforces - is that the
    file may not depend on a third-party mirror, a credential or an arbitrary
    index: exactly the official HTTPS PyTorch channel, nothing else.
    """
    lines = [
        raw.strip()
        for raw in REQUIREMENTS_PATH.read_text(encoding="utf-8").splitlines()
        if raw.strip().startswith("-")
    ]
    allowed = "--extra-index-url https://download.pytorch.org/whl/cu124"
    assert lines == [allowed], (
        "the only install directive may be the official PyTorch CUDA-12.4 index; "
        f"found {lines!r}"
    )
