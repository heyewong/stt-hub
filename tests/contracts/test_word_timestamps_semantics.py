"""Canonical v2 word timing is a real, capability-checked result.

The public OpenAI compatibility preference
``timestamp_granularities[]=word`` must become a required Worker capability:
a Worker that cannot produce word timing must fail the Job instead of silently
returning segment-only output. The canonical result v2 carries the words that
were really produced.
"""

from __future__ import annotations

import json
from pathlib import Path

from stt_hub import openai_sync, speech_compat
from stt_hub.openai_compat import job_metadata, parse_openai_options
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


def word_metadata() -> dict:
    parsed = parse_openai_options(
        {"timestamp_granularities[]": "word"}, sync_enabled=False
    )
    return job_metadata({}, parsed)


def test_a_word_request_becomes_a_required_capability() -> None:
    assert intake._command_capabilities(options(metadata=word_metadata())) == [
        "word_timestamps"
    ]


def test_word_and_diarization_requirements_coexist() -> None:
    assert intake._command_capabilities(
        options(diarize=True, metadata=word_metadata())
    ) == ["word_timestamps", "diarization"]


def test_segment_granularity_does_not_require_word_timing() -> None:
    parsed = parse_openai_options(
        {"timestamp_granularities[]": "segment"}, sync_enabled=False
    )
    metadata = job_metadata({}, parsed)
    assert intake._command_capabilities(options(metadata=metadata)) == []


def test_word_capability_is_written_into_the_command_payload() -> None:
    payload = json.loads(
        intake._command_payload_json(
            command_id="cmd_" + "a" * 32,
            job_id="tr_" + "b" * 32,
            options=options(diarize=True, metadata=word_metadata()),
            source_type="upload",
        )
    )
    assert payload["required_capabilities"] == ["word_timestamps", "diarization"]


def test_the_internal_capability_vocabulary_stays_closed() -> None:
    # Adding a capability name is a protocol change, not a local edit.
    assert _CAPABILITY_KEYS == ("word_timestamps", "diarization", "models")


def test_the_synthetic_backend_never_claims_word_timestamps() -> None:
    assert SyntheticBackend().capabilities.word_timestamps is False
    assert "word_timestamps" not in SyntheticBackend(diarization=True).capabilities.supported_names()


def test_the_v2_word_contract_is_documented() -> None:
    text = PIN_DOC_PATH.read_text(encoding="utf-8")
    assert "canonical result v2" in text
    assert "word_timestamps" in text
    assert "word" in text


def test_word_timing_is_rendered_in_compatibility_profiles() -> None:
    document = {
        "text": "hi",
        "language": "en",
        "alignment_precision": "word",
        "backend": "b",
        "model": "m",
        "schema_version": "2",
        "segments": [
            {
                "text": "hi",
                "start": 0.0,
                "end": 1.0,
                "speaker": "S1",
                "words": [
                    {"text": "hi", "start": 0.0, "end": 0.5, "speaker": "S1"}
                ],
            }
        ],
    }
    mapped = speech_compat.speech_response_from_canonical(document)
    assert mapped["segments"][0]["words"] == [
        {"text": "hi", "start": 0.0, "end": 0.5, "speaker": "S1"}
    ]
    _media_type, payload = openai_sync.render_response(document, "verbose_json")
    assert payload["segments"][0]["words"] == [
        {"text": "hi", "start": 0.0, "end": 0.5, "speaker": "S1"}
    ]
