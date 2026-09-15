"""J10 MiniMax-style compatibility contract tests.

These tests stay at the translation seam: no second execution path is allowed
to hide behind the public response mapper, and unknown timing must remain
unknown rather than being invented for a consumer convenience.
"""

from __future__ import annotations

import math

import pytest

from stt_hub.speech_compat import (
    SpeechCompatibilityError,
    normalise_speech_form,
    speech_response_from_canonical,
)


def test_defaults_are_explicit_and_plugscribe_compatible() -> None:
    form, options = normalise_speech_form({"file": object(), "model": "synthetic-v1"})
    assert options.response_format == "verbose_json"
    assert options.timestamp_level == "sentence"
    assert options.stream is False
    assert options.diarize is True
    assert form["stream"] == "false"
    assert form["diarize"] == "true"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("stream", "true"),
        ("response_format", "json"),
        ("timestamp_level", "word"),
        ("timestamp_level", "char"),
    ],
)
def test_unsupported_profile_options_are_refused(field: str, value: str) -> None:
    with pytest.raises(SpeechCompatibilityError) as raised:
        normalise_speech_form({"file": object(), "model": "synthetic-v1", field: value})
    assert raised.value.code == "unsupported_option"


def test_unknown_field_is_not_silently_ignored() -> None:
    with pytest.raises(SpeechCompatibilityError) as raised:
        normalise_speech_form(
            {"file": object(), "model": "synthetic-v1", "word_timestamps": "true"}
        )
    assert raised.value.code == "invalid_request"


def test_explicit_diarization_false_is_preserved() -> None:
    form, options = normalise_speech_form(
        {"file": object(), "model": "synthetic-v1", "diarize": "false"}
    )
    assert options.diarize is False
    assert form["diarize"] == "false"


def test_response_maps_canonical_segments_and_counts_speakers() -> None:
    response = speech_response_from_canonical(
        {
            "text": "hello world",
            "language": "en",
            "segments": [
                {"text": "hello", "start": 0.25, "end": 1.5, "speaker": "S1"},
                {"text": "world", "start": 1.5, "end": 3, "speaker": "S2"},
            ],
        }
    )
    assert response == {
        "text": "hello world",
        "language": "en",
        "duration": 3.0,
        "segments": [
            {"id": 0, "text": "hello", "start": 0.25, "end": 1.5, "speaker": "S1"},
            {"id": 1, "text": "world", "start": 1.5, "end": 3.0, "speaker": "S2"},
        ],
        "n_speakers": 2,
    }


def test_response_preserves_null_timing_and_null_speaker_count() -> None:
    response = speech_response_from_canonical(
        {
            "text": "unknown timing",
            "language": "und",
            "segments": [
                {"text": "unknown timing", "start": None, "end": None, "speaker": None},
                {"text": "also unknown", "start": math.nan, "end": math.inf, "speaker": 7},
                {"text": "empty label", "start": None, "end": None, "speaker": ""},
            ],
        }
    )
    assert response["duration"] is None
    assert response["n_speakers"] is None
    assert response["segments"][0]["start"] is None
    assert response["segments"][1]["start"] is None
    assert response["segments"][1]["end"] is None
    assert response["segments"][2]["speaker"] is None


def test_malformed_canonical_result_is_rejected() -> None:
    with pytest.raises(ValueError):
        speech_response_from_canonical({"text": "x", "language": "en", "segments": [{}]})
