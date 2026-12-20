"""J1 design-freeze contract tests: execution protocol v1 (docs-only package).

These tests do not exercise a runtime transport: J1 freezes the wire/state/data
design and J2-J4 implement it. What they *do* freeze is that the design is
concrete and internally consistent, and that the fixtures later packages must
produce are valid against the schemas J1 publishes.

They are pure standard library + pytest (the suite installs a network-egress
guard, and nothing here reaches out).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from stt_hub import contracts as c


ROOT = Path(__file__).resolve().parents[2]
PROGRAM = ROOT / "docs/program"
FIXTURES = Path(__file__).resolve().parent / "fixtures/program"


# --------------------------------------------------------------------------- #
# Minimal JSON Schema checker (stdlib only; no jsonschema dependency)
# --------------------------------------------------------------------------- #

_TYPE_MAP = {
    "object": dict,
    "array": list,
    "string": str,
    "number": (int, float),
    "integer": int,
    "boolean": bool,
    "null": type(None),
}


def _matches_type(value: object, declared: object) -> bool:
    names = declared if isinstance(declared, list) else [declared]
    for name in names:
        expected = _TYPE_MAP[name]
        if name == "number" and isinstance(value, bool):
            continue
        if name == "integer" and isinstance(value, bool):
            continue
        if isinstance(value, expected):
            return True
    return False


def _validate(instance: object, schema: dict, path: str = "$") -> list[str]:
    """Return a list of human-readable violations (empty means valid)."""
    errors: list[str] = []

    if "type" in schema and not _matches_type(instance, schema["type"]):
        return [f"{path}: expected type {schema['type']!r}, got {type(instance).__name__}"]

    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: expected const {schema['const']!r}, got {instance!r}")

    if "enum" in schema and instance not in schema["enum"]:
        errors.append(f"{path}: {instance!r} is not one of {schema['enum']!r}")

    if isinstance(instance, str):
        if "maxLength" in schema and len(instance) > schema["maxLength"]:
            errors.append(f"{path}: length {len(instance)} exceeds maxLength {schema['maxLength']}")
        if "pattern" in schema and not re.search(schema["pattern"], instance):
            errors.append(f"{path}: {instance!r} does not match {schema['pattern']!r}")

    if isinstance(instance, dict):
        properties = schema.get("properties", {})
        for name in schema.get("required", []):
            if name not in instance:
                errors.append(f"{path}: missing required property {name!r}")
        if schema.get("additionalProperties") is False:
            for name in instance:
                if name not in properties:
                    errors.append(f"{path}: unexpected property {name!r}")
        for name, subschema in properties.items():
            if name in instance and isinstance(subschema, dict):
                errors.extend(_validate(instance[name], subschema, f"{path}.{name}"))

    if isinstance(instance, list):
        if schema.get("uniqueItems"):
            seen = [json.dumps(item, sort_keys=True) for item in instance]
            if len(seen) != len(set(seen)):
                errors.append(f"{path}: items are not unique")
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for index, item in enumerate(instance):
                errors.extend(_validate(item, item_schema, f"{path}[{index}]"))

    return errors


def _load(path: Path) -> object:
    return json.loads(path.read_text(encoding="utf-8"))


def _program_doc(name: str) -> str:
    return (PROGRAM / name).read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# Command schema fixtures
# --------------------------------------------------------------------------- #


def test_command_schema_accepts_the_valid_fixture():
    schema = _load(FIXTURES / "command-v1.schema.json")
    assert _validate(_load(FIXTURES / "command-v1.valid.json"), schema) == []


def test_command_schema_rejects_the_forbidden_payload_fixture():
    """A command carrying audio/URL/path/transcript material must not validate."""
    schema = _load(FIXTURES / "command-v1.schema.json")
    violations = _validate(_load(FIXTURES / "command-v1.invalid-forbidden-payload.json"), schema)
    assert violations, "the forbidden-payload fixture must be rejected"
    for forbidden in ("audio_url", "source_path", "transcript_text"):
        assert any(forbidden in item for item in violations), forbidden


def test_command_schema_closes_the_property_set_and_bans_sensitive_names():
    schema = _load(FIXTURES / "command-v1.schema.json")
    assert schema["additionalProperties"] is False
    declared = set(schema["properties"])
    for banned in (
        "audio", "audio_url", "audio_bytes", "source_path", "path",
        "transcript", "transcript_text", "text", "url", "presigned_url", "token",
    ):
        assert banned not in declared, banned


def test_command_fixture_stays_within_the_declared_message_budget():
    raw = (FIXTURES / "command-v1.valid.json").read_bytes()
    assert len(raw) <= 4096, "command message budget is 4096 bytes (protocol-v1 §2)"


def test_command_schema_matches_the_protocol_document():
    schema = _load(FIXTURES / "command-v1.schema.json")
    assert schema["properties"]["schema"]["const"] == "stt.command"
    assert schema["properties"]["protocol_version"]["const"] == "1"
    assert set(schema["properties"]["source_type"]["enum"]) == set(c.SOURCE_TYPES)
    assert schema["properties"]["command_id"]["pattern"] == "^cmd_[0-9a-f]{32}$"
    assert schema["properties"]["job_id"]["pattern"] == "^tr_[0-9a-f]{32}$"


# --------------------------------------------------------------------------- #
# Result schema fixtures vs the frozen public canonical contract
# --------------------------------------------------------------------------- #


def test_result_schema_accepts_the_valid_fixture():
    schema = _load(FIXTURES / "result-v2.schema.json")
    assert _validate(_load(FIXTURES / "result-v2.valid.json"), schema) == []


def test_result_fixture_passes_the_frozen_canonical_validator():
    document = _load(FIXTURES / "result-v2.valid.json")
    normalized = c.validate_canonical_result(document)
    assert normalized["schema_version"] == c.SCHEMA_VERSION
    # Unknown timing stays unknown: the null-timing segment is not coerced to 0.
    assert normalized["segments"][1].get("start") is None
    assert "start" not in {k: v for k, v in normalized["segments"][1].items() if v is not None}


def test_result_schema_and_contracts_agree_on_alignment_precision():
    schema = _load(FIXTURES / "result-v2.schema.json")
    assert set(schema["properties"]["alignment_precision"]["enum"]) == set(
        c.ALIGNMENT_PRECISIONS
    )
    assert "char" not in schema["properties"]["alignment_precision"]["enum"]


# --------------------------------------------------------------------------- #
# protocol-v1.md internal consistency
# --------------------------------------------------------------------------- #

#: Internal error codes frozen by protocol-v1 §6. They are NOT public codes.
INTERNAL_ERROR_CODES = (
    "unauthorized",
    "version_unsupported",
    "capability_unsupported",
    "invalid_payload",
    "stale_attempt",
    "terminal_job",
    "already_accepted",
    "conflict_result",
    "source_unavailable",
    "broker_pressure",
    "internal_error",
)


def test_protocol_doc_freezes_every_internal_error_code():
    text = _program_doc("protocol-v1.md")
    for code in INTERNAL_ERROR_CODES:
        assert code in text, code


def test_internal_error_codes_are_separate_from_the_public_vocabulary():
    """The internal vocabulary must not leak into the public error envelope."""
    for code in INTERNAL_ERROR_CODES:
        if code in {"unauthorized", "internal_error"}:
            continue  # these two names legitimately exist in both vocabularies
        assert code not in c.ERROR_CODES, code


def test_protocol_doc_ack_table_covers_every_internal_error_code():
    text = _program_doc("protocol-v1.md")
    ack_section = text.split("Worker 收到响应后的 broker 动作", 1)[1]
    ack_section = ack_section.split("## 7.", 1)[0]
    for code in INTERNAL_ERROR_CODES:
        assert code in ack_section, f"ACK/NAK table does not cover {code}"


def test_protocol_doc_freezes_the_internal_routes():
    text = _program_doc("protocol-v1.md")
    for route in (
        "/internal/v1/attempts/begin",
        "/internal/v1/attempts/{attempt_id}/source",
        "/internal/v1/attempts/{attempt_id}/progress",
        "/internal/v1/attempts/{attempt_id}/result-artifact",
        "/internal/v1/attempts/{attempt_id}/complete",
        "/internal/v1/attempts/{attempt_id}/fail",
        "/internal/v1/worker/status",
        "/internal/v1/commands/{command_id}",
    ):
        assert route in text, route


def test_protocol_doc_defines_worker_status_reporting():
    """J1-R1-02: C03's internal status/heartbeat entry point must exist."""
    text = _program_doc("protocol-v1.md")
    for field in ("phase", "last_seen_at", "capabilities", "incarnation"):
        assert field in text, field
    assert "STT_HUB_WORKER_STALE_SECONDS" in text
    # Observational, never an authorization or ACK lever.
    assert "不授予/延续 attempt 授权" in text or "不授予" in text
    assert "不影响 broker" in text


def test_protocol_doc_begin_rule_three_requires_matching_incarnation():
    """J1-R1-03: a stale incarnation must never reuse another incarnation's attempt."""
    text = _program_doc("protocol-v1.md")
    assert "incarnation 是授权边界" in text
    assert "永不" in text and "supersede" in text
    # Missing delivery facts must not be treated as "same delivery".
    assert "必填" in text
    assert "同一次投递" in text


def test_protocol_doc_begin_rule_two_checks_command_identity():
    """J1-R1-06: an idempotency-key hit must not hand over another command's attempt."""
    text = _program_doc("protocol-v1.md")
    assert "start_request_id_reused_for_other_command" in text
    assert "必须新生成" in text


def test_protocol_doc_has_terminal_priority_for_ack():
    """J1-R1-05: terminal wins; never overwrite completed with failed."""
    text = _program_doc("protocol-v1.md")
    assert "终态优先" in text
    assert "绝不" in text and "覆盖" in text


def test_protocol_doc_defines_the_atomic_consumer_cutover():
    """J1-R1-04: no window where submit rows have no consumer."""
    text = _program_doc("protocol-v1.md")
    assert "原子切换" in text
    assert "不在生产启动路径激活" in text
    assert "两个 outbox 消费者同时 active" in text
    # Old submit rows are historical, never translated into commands.
    assert "不**翻译为 command" in text or "不翻译为 command" in text


def test_all_design_docs_agree_on_the_consumer_cutover():
    """J1-R2-01: the cutover is J5-atomic in every document, with no stale J3 text.

    J1-R3-L3: the old right-hand side of the last assertion (`or "J5" in schema`)
    was a tautology - `schema-design.md` always contains "J5" - so it could never
    fail. The assertion below is definite instead: the handoff requirement must
    name the J5 cutover evidence while J3's evidence stays scoped to isolation.
    """
    docs = {
        "protocol-v1": _program_doc("protocol-v1.md"),
        "public-compat-table": _program_doc("public-compat-table.md"),
        "schema-design": _program_doc("schema-design.md"),
    }
    for name, text in docs.items():
        assert "原子切换" in text, name
        assert "不在生产启动路径激活" in text, name
    schema = docs["schema-design"]
    # The superseded "J3 replaces the consumer" instruction must not survive.
    assert "J3 落实" not in schema
    assert "J3 用新 publisher 替换 outbox 消费者" not in schema
    assert "（J3 落实" not in schema
    # The handoff must split the responsibilities definitely: J3's evidence proves
    # isolation only, J5's evidence proves the cutover. (The previous
    # `or "J5" in schema` was a tautology - J1-R3-L3.)
    assert "J3 的证据需证明隔离测试" in schema
    assert "J5 的证据需证明切换后" in schema
    assert "只被唯一 publisher 消费" not in docs["public-compat-table"]


def test_evidence_records_the_j5_cutover_and_no_j3_consumer_swap():
    """J1-R3-L3: evidence section 5 is locked too, not only the three design docs.

    The reworked handoff has to be visible in the package evidence as well: the
    J5 atomic cutover is the recorded decision, and the superseded "J3 removes
    the legacy dispatcher" instruction must not reappear in the H1 row.

    The evidence document is internal material; the public repository does not
    publish it, so this check skips where it is absent.
    """
    evidence_path = PROGRAM / "../evidence/program/j1-2026-09-13.md"
    if not evidence_path.is_file():
        pytest.skip("internal program evidence is not published in the public repository")
    evidence = _program_doc("../evidence/program/j1-2026-09-13.md")
    handoff = evidence.split("## 5.", 1)[1].split("## 6.", 1)[0]
    h1 = next(line for line in handoff.splitlines() if line.strip().startswith("| H1 |"))
    assert "J5 原子切换" in h1, h1
    assert "不在生产启动路径激活" in h1, h1
    assert "J3 移除 legacy dispatcher" not in h1, h1
    assert "J3 removes" not in h1, h1


def test_schema_design_persists_the_worker_gpu_observation():
    """The status route reports GPU/VRAM; the schema must have somewhere to put it."""
    schema = _program_doc("schema-design.md")
    assert "gpu_vram_free_bytes" in schema
    assert "gpu_vram_total_bytes" in schema
    # Unknown must be NULL, not 0.
    assert "NULL = 未观测" in schema or "NULL = 未观测/unknown" in schema


def test_protocol_doc_declares_id_shapes_and_limits():
    text = _program_doc("protocol-v1.md")
    assert "^cmd_[0-9a-f]{32}$" in text or "`cmd_` + 32 位小写 hex" in text
    assert "`art_` + 32 位小写 hex" in text
    assert "STT_HUB_COMMAND_MAX_BYTES" in text
    assert "STT_HUB_STALL_TIMEOUT_SECONDS" in text
    assert "STT_HUB_MAX_INLINE_RESULT_BYTES" in text


def test_protocol_doc_freezes_the_command_state_set():
    """O3: the command terminal set must be explicit and separate from Job state."""
    text = _program_doc("protocol-v1.md")
    assert "command 状态集" in text
    for state in ("pending", "sent", "satisfied", "exhausted"):
        assert state in text, state
    assert "终结集合" in text
    assert "skip 谓词" in text


def test_protocol_doc_records_the_single_publisher_constraint():
    """H1: the legacy dispatcher must not retire new command rows silently."""
    text = _program_doc("protocol-v1.md")
    assert "单一 publisher" in text
    assert "unsupported_kind" in text
    assert "移除 legacy dispatcher" in text


def test_internal_routes_are_not_in_the_public_snapshot():
    snapshot = _program_doc("public-api-snapshot.md")
    assert "/internal/" not in snapshot


def test_protocol_doc_forbids_a_second_queue_and_lease_scanner():
    text = _program_doc("protocol-v1.md")
    for phrase in ("第二 queue", "lease", "不承诺", "exactly-once"):
        assert phrase in text, phrase


# --------------------------------------------------------------------------- #
# schema-design.md boundary invariants
# --------------------------------------------------------------------------- #


def _sql_blocks(markdown: str) -> str:
    return "\n".join(re.findall(r"```sql(.*?)```", markdown, re.DOTALL)).lower()


def test_schema_design_declares_the_required_tables():
    text = _program_doc("schema-design.md")
    lowered = text.lower()
    for table in ("execution_commands", "attempts"):
        assert table in lowered, table


def test_schema_design_introduces_no_lease_or_dlq_or_second_queue():
    text = _program_doc("schema-design.md")
    ddl = _sql_blocks(text)
    for banned in ("lease_token", "lease_expires_at", "dlq", "dead_letter", "retry_queue"):
        assert banned not in ddl, f"schema-design DDL must not declare {banned}"
    # It must state the prohibition explicitly, not merely omit it.
    lowered = text.lower()
    assert "lease" in lowered and ("禁止" in text or "不得" in text)
