"""J1 public-compatibility table contract tests (docs-only package).

C01 requires every existing public field/behaviour to be explicitly mapped as
kept, semantically changed, deprecated-to-null, historical-read-only or
out-of-scope. These tests freeze that the mapping is *complete* over the
implemented public surface, so J5 cannot silently inherit an unmapped field.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from stt_hub import contracts as c


ROOT = Path(__file__).resolve().parents[2]
PROGRAM = ROOT / "docs/program"
COMPAT = PROGRAM / "public-compat-table.md"
SNAPSHOT = PROGRAM / "public-api-snapshot.md"

#: Names J0 identified as needing an explicit C01 disposition (baseline §9).
CRITICAL_NAMES = (
    "upstream.provider",
    "upstream.request_id",
    "progress",
    "dispatch_attempts",
    "submitting",
    "webhook",
    "char",
    "metadata",
    "Idempotency-Key",
)

#: Disposition vocabulary the table must define; at least one token from each
#: group must appear so the mapping is not merely prose.
KEEP_TOKENS = ("keep", "保留")
CHANGE_TOKENS = ("keep-semantics-change", "语义变更", "semantics-change")
DEPRECATE_TOKENS = ("deprecate", "弃用", "historical", "历史")
OUT_OF_SCOPE_TOKENS = ("out-of-scope", "范围外")


def _text() -> str:
    assert COMPAT.is_file(), "J1 must produce docs/program/public-compat-table.md"
    return COMPAT.read_text(encoding="utf-8")


def test_compat_table_covers_every_public_error_code():
    text = _text()
    for code in sorted(c.ERROR_CODES):
        assert code in text, code


def test_compat_table_covers_every_public_state():
    text = _text()
    for state in sorted(c.FACADE_STATES):
        assert state in text, state


def test_compat_table_covers_every_public_route():
    snapshot = SNAPSHOT.read_text(encoding="utf-8")
    routes = set(re.findall(r"`(/v1/[A-Za-z0-9_{}/.\-]+)`", snapshot))
    routes |= set(re.findall(r"`(/healthz|/readyz|/metrics)`", snapshot))
    assert routes, "snapshot must declare public routes"
    text = _text()
    for route in sorted(routes):
        assert route in text, route


def test_compat_table_covers_every_canonical_result_field():
    text = _text()
    for field in ("text", "language", "segments", "alignment_precision", "backend", "model", "schema_version"):
        assert field in text, field


def test_compat_table_explicitly_disposes_the_j0_flagged_names():
    text = _text()
    for name in CRITICAL_NAMES:
        assert name in text, name


def test_compat_table_declares_a_disposition_vocabulary():
    text = _text()
    for group in (KEEP_TOKENS, CHANGE_TOKENS, DEPRECATE_TOKENS, OUT_OF_SCOPE_TOKENS):
        assert any(token in text for token in group), group


def test_compat_table_keeps_char_unsupported():
    """C01: char stays 400 unsupported_option; the table may not re-open it."""
    text = _text()
    char_lines = [line for line in text.splitlines() if "char" in line]
    assert char_lines, "char must be mapped"
    assert any(
        ("unsupported_option" in line) or ("400" in line) for line in char_lines
    ), "char must remain a 400 unsupported_option"
