"""Documentation transition QA; not JS Alpha runtime acceptance."""

from pathlib import Path
import re


ROOT = Path(__file__).resolve().parents[2]
LIVE_DOCS = (
    "AGENTS.md", "README.md", "docs/architecture.md", "docs/api.md",
    "docs/operations.md", "docs/roadmap.md", "docs/legacy-prototype.md",
    "legacy/README.md", "docs/agents/README.md",
    "docs/agents/evidence-contract.md", "docs/agents/development-session-prompt.md",
    "docs/agents/independent-review-prompt.md",
    "docs/decisions/0002-nas-jetstream-server-worker.md",
    "docs/archive/nyralei-facade-2026-09-13/INDEX.md",
)


def test_current_local_markdown_links_resolve():
    paths = [ROOT / name for name in LIVE_DOCS]
    paths += sorted((ROOT / "docs/program").glob("*.md"))
    paths += sorted((ROOT / "docs/m1").glob("*.md"))
    missing = []
    for path in paths:
        text = path.read_text(encoding="utf-8")
        for target in re.findall(r"\[[^\]]+\]\(([^)]+)\)", text):
            if "://" in target or target.startswith("#"):
                continue
            relative = target.split("#", 1)[0]
            if not (path.parent / relative).exists():
                missing.append(f"{path.relative_to(ROOT)} -> {relative}")
    assert not missing, missing


def test_archive_and_compatibility_pointers_are_explicit():
    archive = ROOT / "docs/archive/nyralei-facade-2026-09-13"
    for pointer in (ROOT / "docs/m1").glob("*.md"):
        snapshot = archive / "docs/m1" / pointer.name
        assert snapshot.is_file(), pointer.name
        assert "存档" in pointer.read_text(encoding="utf-8")
    assert "Nyralei" in (archive / "AGENTS.md").read_text(encoding="utf-8")
    assert "ADR-0002" in (ROOT / "AGENTS.md").read_text(encoding="utf-8")


def test_execution_packages_and_initial_status_match():
    plan = (ROOT / "docs/program/execution-plan.md").read_text(encoding="utf-8")
    assert re.findall(r"^## (J\d+)：", plan, re.MULTILINE) == [
        f"J{i}" for i in range(10)
    ]
    state = (ROOT / "docs/program/status.md").read_text(encoding="utf-8")
    # The checked-in architecture handoff starts pending; later progress may
    # change states, but every numbered package must remain represented.
    assert re.findall(r"^\| (J\d+) \|", state, re.MULTILINE) == [
        f"J{i}" for i in range(10)
    ]
    assert "本地范围accepted" in state


def test_acceptance_ids_and_real_environment_gates_are_present():
    matrix = (ROOT / "docs/program/acceptance-matrix.md").read_text(encoding="utf-8")
    assert re.findall(r"^\| (B\d+) \|", matrix, re.MULTILINE) == [
        f"B{i:02}" for i in range(1, 16)
    ]
    assert "J8必须关闭" in matrix
    assert "真实NAS" in matrix and "真实broker" in matrix


def test_lead_and_review_protocol_cover_the_control_loop():
    lead = (ROOT / "docs/agents/README.md").read_text(encoding="utf-8")
    for requirement in (
        "唯一下一包", "动态", "隔离", "PASS", "REJECT", "集成SHA",
        "缺真机", "review_pending", "decision proposal",
    ):
        assert requirement in lead, requirement
    prompt = (ROOT / "docs/agents/development-session-prompt.md").read_text(encoding="utf-8")
    assert "不靠模型名称" in prompt
    assert "不承诺GPU exactly-once" in prompt
