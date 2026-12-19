"""WP0 contract tests for the M1 facade public contract (`stt_hub.contracts`).

These tests are pure standard library + pytest: no HTTP client, no server, no
upstream. They freeze the states, transitions, error envelope, canonical result
and identifier stability that every later work package must preserve.
"""

from __future__ import annotations

import re

import pytest

from stt_hub import contracts as c

# --------------------------------------------------------------------------- #
# States and transitions
# --------------------------------------------------------------------------- #


def test_facade_states_are_exactly_the_public_set():
    assert c.FACADE_STATES == {
        "queued",
        "submitting",
        "processing",
        "completed",
        "failed",
        "cancelled",
    }
    assert c.TERMINAL_STATES == {"completed", "failed", "cancelled"}
    assert c.TERMINAL_STATES <= c.FACADE_STATES


def test_legacy_worker_state_is_not_part_of_the_contract():
    # The prototype had an `assigned` state and worker/lease bookkeeping; M1
    # deliberately has none of it.
    assert "assigned" not in c.FACADE_STATES
    for banned in ("worker_id", "lease", "lease_token", "attempt", "max_attempts", "assigned"):
        assert banned not in c.LEGAL_TRANSITIONS
    assert set(c.LEGAL_TRANSITIONS) == set(c.FACADE_STATES)


def test_terminal_states_have_no_outgoing_transitions():
    for state in sorted(c.TERMINAL_STATES):
        assert c.LEGAL_TRANSITIONS[state] == frozenset()
        for target in sorted(c.FACADE_STATES):
            assert c.is_legal_transition(state, target) is False


ALL_LEGAL_TRANSITIONS = [
    ("queued", "submitting"),
    ("queued", "cancelled"),
    ("submitting", "queued"),
    ("submitting", "processing"),
    ("submitting", "failed"),
    ("submitting", "cancelled"),
    ("processing", "processing"),
    ("processing", "completed"),
    ("processing", "failed"),
    ("processing", "cancelled"),
]

# Every (src, dst) pair that must be rejected, including terminal irreversibility.
ALL_ILLEGAL_TRANSITIONS = [
    (src, dst)
    for src in sorted(c.FACADE_STATES)
    for dst in sorted(c.FACADE_STATES)
    if (src, dst) not in ALL_LEGAL_TRANSITIONS
]


@pytest.mark.parametrize(("src", "dst"), ALL_LEGAL_TRANSITIONS)
def test_legal_transitions_are_accepted(src, dst):
    assert c.is_legal_transition(src, dst) is True
    c.validate_transition(src, dst)  # must not raise


@pytest.mark.parametrize(("src", "dst"), ALL_ILLEGAL_TRANSITIONS)
def test_illegal_transitions_are_rejected(src, dst):
    assert c.is_legal_transition(src, dst) is False
    with pytest.raises(ValueError):
        c.validate_transition(src, dst)


@pytest.mark.parametrize(
    ("src", "dst"),
    [
        ("completed", "processing"),
        ("completed", "queued"),
        ("cancelled", "completed"),
        ("cancelled", "processing"),
        ("failed", "submitting"),
        ("failed", "processing"),
    ],
)
def test_terminal_states_are_irreversible(src, dst):
    assert c.is_legal_transition(src, dst) is False


@pytest.mark.parametrize(
    ("src", "dst"),
    [
        ("assigned", "processing"),  # legacy state, never public
        ("processing", "assigned"),
        ("queued", "completed"),  # no state skipping
        ("queued", "processing"),
        ("queued", "failed"),
        ("submitting", "completed"),
        ("processing", "submitting"),  # no backwards move into submitting
        ("processing", "queued"),
        ("unknown", "queued"),
        ("queued", "unknown"),
        ("", ""),
    ],
)
def test_illegal_and_unknown_states_are_rejected(src, dst):
    assert c.is_legal_transition(src, dst) is False
    with pytest.raises(ValueError):
        c.validate_transition(src, dst)


def test_processing_self_loop_is_the_only_self_loop():
    for state in sorted(c.FACADE_STATES):
        expected = state == "processing"
        assert c.is_legal_transition(state, state) is expected


# --------------------------------------------------------------------------- #
# Sources
# --------------------------------------------------------------------------- #


def test_source_types():
    assert c.SOURCE_TYPES == {"upload", "url", "garage"}


def test_error_codes_cover_the_prd_minimum_set():
    required = {
        "unauthorized",
        "forbidden",
        "not_found",
        "invalid_request",
        "unsupported_option",
        "payload_too_large",
        "idempotency_conflict",
        "invalid_state",
        "upstream_unavailable",
        "upstream_timeout",
        "upstream_failed",
        "source_unreachable",
        "storage_full",
        "internal_error",
    }
    assert required <= c.ERROR_CODES


# --------------------------------------------------------------------------- #
# Error envelope
# --------------------------------------------------------------------------- #


def test_error_envelope_shape_and_default_retryable():
    envelope = c.error_envelope("not_found", "job not found", "req_abc")
    assert envelope == {
        "error": {
            "code": "not_found",
            "message": "job not found",
            "retryable": False,
            "request_id": "req_abc",
        }
    }
    assert set(envelope) == {"error"}
    assert set(envelope["error"]) == {"code", "message", "retryable", "request_id"}


def test_error_envelope_retryable_flag():
    assert c.error_envelope("upstream_timeout", "timeout", "req_1", retryable=True)["error"]["retryable"] is True
    assert c.error_envelope("upstream_timeout", "timeout", "req_1")["error"]["retryable"] is False


@pytest.mark.parametrize(
    "code",
    ["", "unknown_code", "UNKNOWN", "Not_Found", "upstream_error", "worker_failed", "assigned"],
)
def test_error_envelope_rejects_unknown_codes(code):
    with pytest.raises(ValueError):
        c.error_envelope(code, "safe summary", "req_1")


@pytest.mark.parametrize("code", sorted(c.ERROR_CODES))
def test_every_declared_error_code_builds_an_envelope(code):
    envelope = c.error_envelope(code, "safe summary", "req_1")
    assert envelope["error"]["code"] == code


@pytest.mark.parametrize("request_id", ["", None, 7])
def test_error_envelope_requires_a_request_id(request_id):
    with pytest.raises(ValueError):
        c.error_envelope("internal_error", "safe summary", request_id)


# --------------------------------------------------------------------------- #
# Identifiers and canonical JSON
# --------------------------------------------------------------------------- #


def test_new_job_id_shape_and_uniqueness():
    ids = {c.new_job_id() for _ in range(200)}
    assert len(ids) == 200
    for job_id in ids:
        assert re.fullmatch(r"tr_[0-9a-f]{32}", job_id), job_id


def test_canonical_json_is_key_order_insensitive():
    assert c.canonical_json({"b": 1, "a": 2}) == c.canonical_json({"a": 2, "b": 1})
    assert c.canonical_json({"outer": {"y": 1, "x": 2}}) == c.canonical_json({"outer": {"x": 2, "y": 1}})


def test_canonical_json_is_value_sensitive():
    assert c.canonical_json({"a": 1}) != c.canonical_json({"a": 2})
    assert c.canonical_json({"a": 1}) != c.canonical_json({"a": "1"})
    assert c.canonical_json({"a": [1, 2]}) != c.canonical_json({"a": [2, 1]})
    assert c.canonical_json({"a": 1}) != c.canonical_json({"a": 1, "b": None})


def test_canonical_json_is_compact_and_keeps_unicode():
    assert c.canonical_json({"text": "你好", "n": 1}) == '{"n":1,"text":"你好"}'
    assert " " not in c.canonical_json({"a": 1, "b": 2})


def test_canonical_json_is_stable_across_repeated_calls():
    value = {"model": "whisperx-large-v3", "language": "zh", "diarize": True, "meta": {"source": "cli"}}
    assert len({c.canonical_json(value) for _ in range(10)}) == 1


# --------------------------------------------------------------------------- #
# Canonical result
# --------------------------------------------------------------------------- #

VALID_RESULT = {
    "text": "text-1",
    "language": "zh",
    "segments": [
        {"start": 0.0, "end": 1.0, "text": "text-1", "speaker": None},
        {"start": 1.0, "end": 2.0, "text": "text-2", "speaker": "SPEAKER_00"},
    ],
    "alignment_precision": "segment",
    "backend": "nyralei",
    "model": "whisperx-large-v3",
    "schema_version": "2",
}


def test_schema_version_constant():
    assert c.SCHEMA_VERSION == "2"
    assert c.ALIGNMENT_PRECISIONS == {"none", "segment", "word"}


def test_validate_canonical_result_accepts_a_valid_document():
    result = c.validate_canonical_result(VALID_RESULT)
    assert result["text"] == "text-1"
    assert result["schema_version"] == "2"
    assert result["alignment_precision"] == "segment"
    assert result["backend"] == "nyralei"
    assert result["model"] == "whisperx-large-v3"
    assert result["language"] == "zh"
    assert result["segments"] == VALID_RESULT["segments"]


def test_validate_canonical_result_does_not_mutate_input():
    source = {
        "text": "",
        "language": "en",
        "segments": [{"text": "text-1"}],
        "alignment_precision": "none",
        "backend": "nyralei",
        "model": "m",
        "schema_version": "2",
    }
    snapshot = {"text": "", "language": "en", "segments": [{"text": "text-1"}]}
    c.validate_canonical_result(source)
    assert source["text"] == snapshot["text"]
    assert source["segments"] == snapshot["segments"]


def test_empty_text_and_empty_segments_are_valid():
    result = c.validate_canonical_result(
        {
            "text": "",
            "language": "zh",
            "segments": [],
            "alignment_precision": "none",
            "backend": "nyralei",
            "model": "whisperx-large-v3",
            "schema_version": "2",
        }
    )
    assert result["text"] == ""
    assert result["segments"] == []


@pytest.mark.parametrize("precision", ["none", "segment"])
def test_all_alignment_precisions_are_accepted(precision):
    result = c.validate_canonical_result({**VALID_RESULT, "alignment_precision": precision})
    assert result["alignment_precision"] == precision


def test_word_precision_requires_at_least_one_timed_word():
    document = {
        **VALID_RESULT,
        "alignment_precision": "word",
        "segments": [
            {
                "text": "text-1",
                "speaker": None,
                "words": [
                    {"text": "text", "start": 0.0, "end": 0.5, "speaker": "SPEAKER_00"}
                ],
            }
        ],
    }
    result = c.validate_canonical_result(document)
    assert result["alignment_precision"] == "word"
    assert result["segments"][0]["words"] == [
        {"text": "text", "start": 0.0, "end": 0.5, "speaker": "SPEAKER_00"}
    ]


def test_word_precision_rejects_untimed_words():
    document = {
        **VALID_RESULT,
        "alignment_precision": "word",
        "segments": [
            {
                "text": "text-1",
                "speaker": None,
                "words": [{"text": "text", "start": 0.0}],
            }
        ],
    }
    with pytest.raises(ValueError):
        c.validate_canonical_result(document)


def test_timed_words_require_word_precision():
    document = {
        **VALID_RESULT,
        "alignment_precision": "segment",
        "segments": [
            {
                "text": "text-1",
                "speaker": None,
                "words": [{"text": "text", "start": 0.0, "end": 0.5}],
            }
        ],
    }
    with pytest.raises(ValueError):
        c.validate_canonical_result(document)


@pytest.mark.parametrize(
    "words",
    [
        {},
        "word",
        [{"start": 0.0, "end": 0.5}],
        [{"text": "text", "start": 0.0}],
        [1],
    ],
)
def test_word_shape_is_validated(words):
    document = {
        **VALID_RESULT,
        "alignment_precision": "segment",
        "segments": [{"text": "text-1", "speaker": None, "words": words}],
    }
    with pytest.raises(ValueError):
        c.validate_canonical_result(document)


@pytest.mark.parametrize("precision", ["char", "CHAR", "words", "", None, "segment "])
def test_alignment_precision_rejects_non_m1_values(precision):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "alignment_precision": precision})


def test_char_alignment_belongs_to_m2_not_m1():
    assert "char" not in c.ALIGNMENT_PRECISIONS
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "alignment_precision": "char"})


@pytest.mark.parametrize("schema_version", ["1", "3", "2.0", 2, "", None, "02"])
def test_schema_version_must_be_exactly_2(schema_version):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "schema_version": schema_version})


def test_missing_text_is_rejected():
    document = {k: v for k, v in VALID_RESULT.items() if k != "text"}
    with pytest.raises(ValueError):
        c.validate_canonical_result(document)


@pytest.mark.parametrize("text", [None, 1, 1.0, b"bytes", ["text-1"], {"t": "text-1"}])
def test_non_string_text_is_rejected(text):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "text": text})


@pytest.mark.parametrize("segments", [None, "segments", {"0": {}}, 3])
def test_segments_must_be_a_list(segments):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "segments": segments})


@pytest.mark.parametrize("segment", ["text-1", None, 1, ["text-1"]])
def test_segments_items_must_be_objects(segment):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "segments": [segment]})


def test_segment_missing_text_is_rejected():
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "segments": [{"start": 0.0, "end": 1.0}]})


@pytest.mark.parametrize("text", [None, 5, b"x"])
def test_segment_non_string_text_is_rejected(text):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "segments": [{"text": text}]})


@pytest.mark.parametrize("field", ["start", "end"])
@pytest.mark.parametrize("value", ["0.0", "1", "abc", [0.0], {"v": 1}, True, False, float("nan"), float("inf")])
def test_segment_timing_must_be_numeric_or_null(field, value):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "segments": [{"text": "text-1", field: value}]})


def test_segment_start_as_string_is_rejected():
    with pytest.raises(ValueError):
        c.validate_canonical_result(
            {**VALID_RESULT, "segments": [{"start": "0.0", "end": 1.0, "text": "text-1"}]}
        )


@pytest.mark.parametrize("field", ["start", "end"])
def test_missing_timing_is_not_fabricated_as_zero(field):
    segment = {"text": "text-1", "start": 0.5, "end": 1.5}
    del segment[field]
    result = c.validate_canonical_result({**VALID_RESULT, "segments": [segment]})
    normalized = result["segments"][0]
    # The absent key must stay absent: never filled with 0 or any placeholder.
    assert field not in normalized
    assert normalized["text"] == "text-1"
    assert set(normalized) == {"text", "speaker"} | ({"start", "end"} - {field})


@pytest.mark.parametrize("field", ["start", "end"])
def test_explicit_null_timing_stays_null_or_absent_but_never_zero(field):
    result = c.validate_canonical_result(
        {**VALID_RESULT, "segments": [{"text": "text-1", "start": 0.5, "end": 1.5, field: None}]}
    )
    normalized = result["segments"][0]
    assert normalized.get(field, None) is None
    assert normalized.get(field) != 0


def test_segment_without_any_timing_is_accepted_but_unfabricated():
    result = c.validate_canonical_result({**VALID_RESULT, "segments": [{"text": "text-1"}]})
    normalized = result["segments"][0]
    assert "start" not in normalized
    assert "end" not in normalized


def test_missing_timing_round_trips_without_zero():
    document = {
        "text": "text-1",
        "language": "zh",
        "segments": [{"text": "text-1"}, {"text": "text-2", "start": 2.0}],
        "alignment_precision": "none",
        "backend": "nyralei",
        "model": "whisperx-large-v3",
        "schema_version": "2",
    }
    result = c.validate_canonical_result(document)
    assert result["segments"][0] == {"text": "text-1", "speaker": None}
    assert result["segments"][1] == {"text": "text-2", "start": 2.0, "speaker": None}


def test_integer_timing_is_accepted():
    result = c.validate_canonical_result(
        {**VALID_RESULT, "segments": [{"text": "text-1", "start": 0, "end": 1}]}
    )
    assert result["segments"][0]["start"] == 0
    assert result["segments"][0]["end"] == 1


@pytest.mark.parametrize("speaker", [0, 1.5, ["SPEAKER_00"], {"s": "x"}, True])
def test_speaker_must_be_string_or_null(speaker):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, "segments": [{"text": "text-1", "speaker": speaker}]})


def test_speaker_defaults_to_none_when_absent():
    result = c.validate_canonical_result({**VALID_RESULT, "segments": [{"text": "text-1"}]})
    assert result["segments"][0]["speaker"] is None


@pytest.mark.parametrize(
    "missing",
    ["text", "segments", "language", "backend", "model", "alignment_precision", "schema_version"],
)
def test_every_required_result_field_is_enforced(missing):
    document = {k: v for k, v in VALID_RESULT.items() if k != missing}
    with pytest.raises(ValueError):
        c.validate_canonical_result(document)


@pytest.mark.parametrize("field", ["language", "backend", "model"])
@pytest.mark.parametrize("value", [None, 1, ["zh"], {"l": "zh"}])
def test_identity_fields_must_be_strings(field, value):
    with pytest.raises(ValueError):
        c.validate_canonical_result({**VALID_RESULT, field: value})


@pytest.mark.parametrize("value", [None, "text-1", [], 3, [("text-1",)]])
def test_non_object_documents_are_rejected(value):
    with pytest.raises(ValueError):
        c.validate_canonical_result(value)


def test_validated_result_is_deterministic_for_fingerprints():
    first = c.canonical_json(c.validate_canonical_result(VALID_RESULT))
    second = c.canonical_json(c.validate_canonical_result(dict(VALID_RESULT)))
    assert first == second
