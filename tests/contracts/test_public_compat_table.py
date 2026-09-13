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


def test_progress_read_path_is_explicit():
    """J1-R1-01: unknown progress needs a defined, implementable source."""
    text = _text()
    assert "attempts.reported_progress" in text
    assert "读路径" in text
    # The new-plane source must be row-level determinable, not inferred from a constant.
    assert "行级 plane" in text or "行级" in text
    # jobs.progress must no longer be the new-plane read source.
    assert "不**读" in text or "不读" in text


def _assertion_list() -> list[str]:
    """The numbered items of section 11 (the J5 compatibility assertion list).

    A numbered item may span several indented lines; they are joined so an
    assertion never silently reads only the item's first line (J1-R3-L4).
    """
    section = _text().split("## 11.", 1)[1].split("\n## ", 1)[0]
    items: list[str] = []
    current: list[str] | None = None
    for line in section.splitlines():
        stripped = line.strip()
        if re.match(r"^\d+\.\s", stripped):
            if current is not None:
                items.append(" ".join(current))
            current = [stripped]
        elif current is not None and stripped:
            current.append(stripped)
        elif current is not None:
            items.append(" ".join(current))
            current = None
    if current is not None:
        items.append(" ".join(current))
    return items


def _plain(text: str) -> str:
    """Strip markdown emphasis/code markers so assertions read the actual words."""
    return text.replace("**", "").replace("`", "")


def test_old_submit_rows_are_historical_only():
    """J1-R1-04 / section 6.5: submit rows are never translated into commands."""
    text = _text()
    submit_lines = [line for line in text.splitlines() if "kind = 'submit'" in line or "kind='submit'" in line]
    assert submit_lines, "the legacy submit kind must be mapped"
    joined = "\n".join(submit_lines)
    assert "historical-readonly" in joined, "legacy submit rows are historical only"
    assert "不映射" in joined or "不被发布到 JetStream" in joined
    # No data-migration mapping may survive in the row itself.
    assert "映射后发布" not in joined


def test_assertion_14_locks_the_legacy_submit_disposition_on_its_own():
    """J1-R3-L4: section 11.14 is asserted separately from section 6.5.

    Locking both sections with one merged scan made a partial regression
    invisible: reverting only 11.14 left the 6.5 lines intact and the merged
    assertion green. This test reads the numbered item 14 alone, so a rollback of
    that item fails here even when section 6.5 is still correct.
    """
    items = _assertion_list()
    assert len(items) >= 14, f"section 11 must keep its numbered assertions, got {len(items)}"
    item_14 = _plain(items[13])
    assert "submit" in item_14, item_14
    assert "历史只读" in item_14, item_14
    assert "翻译" in item_14, item_14
    assert "JetStream" in item_14 and "不被新 publisher 消费" in item_14, item_14
    # The single-active-consumer constraint must be stated in the item itself.
    assert "同时 active" in item_14, item_14
    # And the message-safety rule stays attached to the same item.
    assert "command 消息" in item_14 and "token" in item_14, item_14


def test_assertion_list_still_covers_the_frozen_invariants():
    """Guard the split above: the numbered list keeps its other load-bearing items."""
    items = "\n".join(_assertion_list())
    for required in (
        "progress is None",
        "dispatch_attempts",
        "upstream.provider is None",
        "jobs_idem",
        "error envelope",
        "source 安全",
    ):
        assert required in items, required


def test_attempt_state_vocabulary_matches_the_schema_check():
    """J1-R1-07: exhausted is a command state, never an attempt state."""
    text = _text()
    attempt_lines = [line for line in text.splitlines() if "attempt_state" in line]
    assert attempt_lines, "attempt_state vocabulary must be declared"
    joined = "\n".join(attempt_lines)
    for state in ("active", "superseded", "done", "failed"):
        assert state in joined, state
    assert "exhausted" in joined and "command" in joined
    # dispatch_attempts is kept as an int 0, not deprecated to null.
    dispatch_lines = [line for line in text.splitlines() if "`dispatch_attempts`" in line]
    assert any("keep-semantics-change" in line for line in dispatch_lines)
