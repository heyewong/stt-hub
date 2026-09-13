"""J6 contract pin: ``word_timestamps`` is a preference, not a hard requirement.

J5 evidence section 8 left one question open: should ``word_timestamps`` become a
capability a Job *requires* (so a Worker without word alignment fails the Job at
``begin``)? J6 answers **no** and this module freezes the answer, so a future
change has to be a deliberate decision rather than a refactor:

* canonical result v1 has no word array, so requiring word alignment would fail
  Jobs over a field the response never carries;
* segment timing is an honest optional observation, and ``alignment_precision``
  already says which alignment was really used;
* requiring it would permanently fail every Job on any Worker without an
  alignment model - including the only local backend, ``SyntheticBackend`` -
  which contradicts the pre-layered "R2 local scope may be accepted" gate.

The reasoning lives in ``docs/program/whisperx-pin.md`` section 7; the assertions
here are the machine-checkable half.
"""

from __future__ import annotations

import json
from pathlib import Path

from stt_hub.openai_compat import parse_openai_options
from stt_hub.server import intake
from stt_hub.server.internal_api import _CAPABILITY_KEYS
from stt_hub.worker.backends import SyntheticBackend

PIN_DOC_PATH = Path(__file__).resolve().parents[2] / "docs" / "program" / "whisperx-pin.md"


def options(**overrides) -> intake.Options:
    values: dict = {
        "model": "whisperx-large-v3",
        "language": "zh",
        "diarize": False,
        "min_speakers": None,
        "max_speakers": None,
        "metadata": {},
        "idempotency_key": None,
    }
    values.update(overrides)
    return intake.Options(**values)


def test_the_capability_derivation_never_requests_word_timestamps() -> None:
    cases = (
        options(),
        options(diarize=True),
        options(min_speakers=2),
        options(max_speakers=3),
        options(diarize=True, min_speakers=1, max_speakers=4),
    )
    for item in cases:
        capabilities = intake._command_capabilities(item)
        assert "word_timestamps" not in capabilities
        assert set(capabilities) <= {"diarization"}


def test_speaker_bounds_still_derive_a_real_diarization_requirement() -> None:
    # The capability mechanism itself is alive: diarization *is* required, so
    # "word_timestamps is absent" is a decision, not a broken derivation.
    assert intake._command_capabilities(options(diarize=True)) == ["diarization"]
    assert intake._command_capabilities(options(min_speakers=2)) == ["diarization"]


def test_the_canonical_options_have_no_word_granularity_field() -> None:
    fields = set(intake.Options.__dataclass_fields__)
    assert not any("word" in name or "granularity" in name for name in fields)


def test_the_openai_word_granularity_is_a_recorded_preference_not_a_capability() -> None:
    parsed = parse_openai_options({"timestamp_granularities[]": "word"}, sync_enabled=False)
    assert parsed.wants_word_timestamps is True
    assert "word" in parsed.preference()["timestamp_granularities"]
    # And it stays a *preference*: the canonical option set the command is built
    # from has no word dimension at all.
    canonical_fields = set(intake.Options.__dataclass_fields__)
    assert not any("word" in name or "granularity" in name for name in canonical_fields)


def test_a_word_granularity_command_payload_carries_no_word_capability() -> None:
    payload = json.loads(
        intake._command_payload_json(
            command_id="cmd_" + "a" * 32,
            job_id="tr_" + "b" * 32,
            options=options(diarize=True),
            source_type="upload",
        )
    )
    assert payload["required_capabilities"] == ["diarization"]
    assert "word_timestamps" not in payload["required_capabilities"]


def test_the_internal_capability_vocabulary_stays_closed() -> None:
    # Adding a capability name is a protocol change, not a local edit.
    assert _CAPABILITY_KEYS == ("word_timestamps", "diarization", "models")


def test_the_synthetic_backend_never_claims_word_timestamps() -> None:
    assert SyntheticBackend().capabilities.word_timestamps is False
    assert "word_timestamps" not in SyntheticBackend(diarization=True).capabilities.supported_names()


def test_the_decision_and_its_reason_stay_documented() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "NOT a hard requirement" in text
    assert "canonical result v1" in text
    assert "SyntheticBackend" in text
