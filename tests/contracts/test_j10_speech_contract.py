"""J10 fixture pin: request allowlist, response null rules and refusal codes."""

from __future__ import annotations

import json
from pathlib import Path

from stt_hub.speech_compat import SPEECH_ALLOWED_FIELDS, SPEECH_TO_TEXT_PATH


FIXTURE = Path(__file__).parent / "fixtures" / "program" / "j10-plugscribe-speech-to-text.json"


def _fixture() -> dict:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def test_j10_fixture_freezes_route_and_multipart_profile() -> None:
    fixture = _fixture()
    assert fixture["route"] == SPEECH_TO_TEXT_PATH
    assert fixture["method"] == "POST"
    request = fixture["request"]
    assert request["required"] == ["file", "model"]
    assert set(request["required"]) | set(request["optional"]) == set(SPEECH_ALLOWED_FIELDS)
    assert request["defaults"] == {
        "response_format": "verbose_json",
        "timestamp_level": "sentence",
        "stream": False,
        "diarize": True,
    }


def test_j10_fixture_freezes_response_and_honest_refusals() -> None:
    fixture = _fixture()
    assert fixture["response"] == {
        "status": 200,
        "required": ["text", "language", "duration", "segments", "n_speakers"],
        "segment_required": ["id", "text", "start", "end", "speaker"],
        "segment_id_rule": "zero-based sequential integers in response order",
        "speaker_label_rule": {
            "opaque": True,
            "empty_to_null": True,
            "n_speakers": "distinct non-null labels",
        },
        "unknown_timing": None,
        "unknown_speaker_count": None,
    }
    assert set(fixture["refusals"].values()) == {"unsupported_option", "invalid_request"}
    assert fixture["execution"] == {
        "job_plane": "canonical",
        "delivery": "jetstream-at-least-once",
        "timeout_cancels_job": False,
    }
