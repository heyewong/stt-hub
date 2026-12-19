"""WP0 pinned-Nyralei contract tests.

These tests freeze the upstream capability facts that the M1 facade is allowed to
rely on. They are offline by construction: every assertion reads a sanitized JSON
fixture, no HTTP client is constructed, no server is started, and no environment
variable is read.

Pinned upstream:

* repository: ``Nyralei/whisperx-api-server``
* commit: ``5336c217e96f290ef01cdc5cca2cdb6e6c4de640``

The fixture files are the contract, not the upstream code. If upstream behaviour
is re-verified at a new pin, update the fixtures and this file together; the
facade must never discover a capability change at runtime.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
PINNED_REPOSITORY = "Nyralei/whisperx-api-server"
PINNED_COMMIT = "5336c217e96f290ef01cdc5cca2cdb6e6c4de640"

SUBMIT_PATH = "/v1/audio/transcriptions"
STATUS_PATH = "/v1/audio/transcriptions/{request_id}/status"
RESULT_PATH = "/v1/audio/transcriptions/{request_id}/result"


def _fixture(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def accepted() -> dict:
    return _fixture("nyralei_async_accepted")


@pytest.fixture(scope="module")
def verbose_result() -> dict:
    return _fixture("nyralei_result_verbose_json")


@pytest.fixture(scope="module")
def invalid_timing() -> dict:
    return _fixture("nyralei_result_invalid_timing")


@pytest.fixture(scope="module")
def status_lifecycle() -> dict:
    return _fixture("nyralei_status_lifecycle")


@pytest.fixture(scope="module")
def source_rules() -> dict:
    return _fixture("nyralei_submit_source_rules")


# --------------------------------------------------------------------------- #
# Fixture hygiene: the "offline and sanitized" claim is itself tested.
# --------------------------------------------------------------------------- #

ALL_FIXTURES = sorted(path.name for path in FIXTURES.glob("*.json"))

SENSITIVE_PATTERNS = [
    (r"(?i)\bauthorization\b", "authorization header"),
    (r"(?i)\bbearer\b", "bearer token"),
    (r"(?i)\bapi[_-]?key\b", "api key"),
    (r"(?i)\bsecret\b", "secret"),
    (r"(?i)\btoken\b", "token"),
    (r"(?i)X-Amz-", "presigned URL signature"),
    (r"(?i)\bsig=", "presigned URL signature"),
    (r"(?i)\.(wav|mp3|m4a|flac|ogg)\b", "audio filename"),
]


def test_every_fixture_declares_the_same_pin():
    assert ALL_FIXTURES
    for name in ALL_FIXTURES:
        document = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
        assert document["sanitized"] is True, name
        assert document["pinned"]["repository"] == PINNED_REPOSITORY, name
        assert document["pinned"]["commit"] == PINNED_COMMIT, name


@pytest.mark.parametrize("name", ALL_FIXTURES)
def test_fixtures_are_sanitized(name):
    text = (FIXTURES / name).read_text(encoding="utf-8")
    for pattern, label in SENSITIVE_PATTERNS:
        assert not re.search(pattern, text), f"{name} contains a {label}"


@pytest.mark.parametrize("name", ALL_FIXTURES)
def test_fixtures_contain_no_real_hosts(name):
    text = (FIXTURES / name).read_text(encoding="utf-8")
    for url in re.findall(r"https?://[^\s\"']+", text):
        host = url.split("//", 1)[1].split("/", 1)[0]
        assert host.endswith(".invalid"), f"{name} references a non-placeholder host: {host}"


# --------------------------------------------------------------------------- #
# 1) submit is multipart with mutually exclusive `file` / `audio_url`
# --------------------------------------------------------------------------- #


def test_submit_capability_is_multipart_with_audio_url(verbose_result, source_rules):
    capability = source_rules["capability"]
    assert capability["multipart_file"] is True
    assert capability["multipart_audio_url_form_field"] is True
    assert capability["mutual_exclusion"] is True
    assert source_rules["multipart_audio_url"]["content_type"] == "multipart/form-data"
    assert source_rules["multipart_audio_url"]["field"] == "audio_url"
    # The garage source type depends on this: a URL string, not a file part.
    assert source_rules["multipart_audio_url"]["value_is_plain_string"] is True


def test_submit_rejects_missing_and_duplicate_source(source_rules):
    rules = {rule["rule"]: rule for rule in source_rules["source_selection_rules"]}
    assert rules["neither_file_nor_audio_url"]["expected_status"] != 200
    assert rules["both_file_and_audio_url"]["expected_status"] != 200
    assert rules["neither_file_nor_audio_url"]["facade_expectation"] == "invalid_request"
    assert rules["both_file_and_audio_url"]["facade_expectation"] == "invalid_request"


def test_audio_url_only_submission_is_supported(source_rules):
    rules = {rule["rule"]: rule for rule in source_rules["source_selection_rules"]}
    assert rules["audio_url_only"]["expected_status"] == 200
    assert rules["audio_url_only_with_async_true"]["expected_status"] == 202


def test_async_submission_uses_the_async_form_field(source_rules):
    assert source_rules["capability"]["async_form_field"] == "async"
    assert source_rules["capability"]["async_requires_async_mode"] is True


# --------------------------------------------------------------------------- #
# 2) async submission returns exactly the four documented fields
# --------------------------------------------------------------------------- #

ACCEPTED_KEYS = {"request_id", "status", "status_url", "result_url"}


def test_async_accepted_response_is_202_with_exact_body(accepted):
    assert accepted["response"]["status"] == 202
    assert set(accepted["response"]["body"]) == ACCEPTED_KEYS


def test_async_accepted_status_marker(accepted):
    assert accepted["response"]["body"]["status"] == "accepted"


def test_async_accepted_url_templates(accepted):
    body = accepted["response"]["body"]
    request_id = body["request_id"]
    assert body["status_url"] == STATUS_PATH.format(request_id=request_id)
    assert body["result_url"] == RESULT_PATH.format(request_id=request_id)
    # Relative paths: the facade resolves them against its configured base URL
    # and never echoes a host back to the client.
    for key in ("status_url", "result_url"):
        assert not body[key].startswith("http")


def test_async_submit_request_shape_is_multipart(accepted):
    request = accepted["request"]
    assert request["method"] == "POST"
    assert request["path"] == SUBMIT_PATH
    assert request["content_type"] == "multipart/form-data"
    assert request["form_fields"]["async"] == "true"


# --------------------------------------------------------------------------- #
# 3) status is in-memory: live 200, expired/restarted 404
# --------------------------------------------------------------------------- #


def test_status_endpoint_is_live_for_tracked_requests(status_lifecycle):
    live = status_lifecycle["status_endpoint"]["live"]
    assert status_lifecycle["status_endpoint"]["path"] == STATUS_PATH
    assert live["status"] == 200
    assert set(live["body_keys"]) == {"request_id", "status", "stages"}


def test_status_endpoint_404s_for_unknown_and_expired_requests(status_lifecycle):
    endpoint = status_lifecycle["status_endpoint"]
    assert endpoint["unknown_request_id"]["status"] == 404
    assert endpoint["expired_request_id"]["status"] == 404
    assert endpoint["after_upstream_restart"]["status"] == 404


def test_upstream_status_is_not_a_durability_source(source_rules, status_lifecycle):
    # The whole reason the facade owns a durable job store: upstream status is
    # process memory and disappears on TTL expiry or restart.
    assert source_rules["capability"]["status_is_persistent"] is False
    assert "memory" in status_lifecycle["status_endpoint"]["expired_request_id"]["why"]


def test_upstream_status_vocabulary_is_not_the_facade_vocabulary(status_lifecycle):
    upstream_states = set(status_lifecycle["status_endpoint"]["live"]["upstream_states"])
    # `in_progress` must be mapped, not leaked: M1 only exposes its own states.
    assert "in_progress" in upstream_states
    assert "in_progress" not in {"queued", "submitting", "processing", "completed", "failed", "cancelled"}


# --------------------------------------------------------------------------- #
# 4) verbose_json result nests segments/word_segments
# --------------------------------------------------------------------------- #


def test_verbose_json_top_level_keys(verbose_result):
    body = verbose_result["response"]["body"]
    assert verbose_result["response"]["status"] == 200
    assert {"language", "text", "segments"} <= set(body)
    assert verbose_result["request"]["query"]["response_format"] == "verbose_json"


def test_verbose_json_segments_is_an_object_of_two_arrays(verbose_result):
    segments = verbose_result["response"]["body"]["segments"]
    assert isinstance(segments, dict)
    assert set(segments) == {"segments", "word_segments"}
    assert isinstance(segments["segments"], list)
    assert isinstance(segments["word_segments"], list)


def test_verbose_json_fixture_is_trimmed_to_two_segments_and_one_word(verbose_result):
    segments = verbose_result["response"]["body"]["segments"]
    assert len(segments["segments"]) == 2
    assert len(segments["word_segments"]) == 1


def test_nested_segments_carry_text_and_optional_timing(verbose_result):
    segments = verbose_result["response"]["body"]["segments"]["segments"]
    for segment in segments:
        assert isinstance(segment["text"], str)
        assert isinstance(segment["start"], float)
        assert isinstance(segment["end"], float)
        assert segment["end"] >= segment["start"]
    # Speaker is optional upstream: one segment carries it, one does not.
    assert segments[0]["speaker"] is None
    assert isinstance(segments[1]["speaker"], str)


def test_word_segments_carry_word_level_timing(verbose_result):
    words = verbose_result["response"]["body"]["segments"]["word_segments"]
    for word in words:
        assert isinstance(word["word"], str)
        assert isinstance(word["start"], float)
        assert isinstance(word["end"], float)


def test_nested_result_can_be_adapted_without_fabricating_timing(verbose_result):
    """The shape WP6 consumes: nested arrays become facade segments."""
    nested = verbose_result["response"]["body"]["segments"]
    adapted = [
        {
            "text": segment["text"],
            "start": segment.get("start"),
            "end": segment.get("end"),
            "speaker": segment.get("speaker"),
        }
        for segment in nested["segments"]
    ]
    assert [segment["text"] for segment in adapted] == ["text-1", "text-2"]
    assert all(segment["start"] is not None for segment in adapted)
    # Word-level timing is available but must not be presented as segment timing.
    assert adapted[0]["end"] == 1.0
    assert nested["word_segments"][0]["end"] == 0.5


def test_invalid_timing_fixture_must_be_rejected_not_repaired(invalid_timing):
    """A non-numeric upstream timing must fail validation, not be repaired."""
    from stt_hub import contracts

    nested = invalid_timing["response"]["body"]["segments"]["segments"]
    assert "start" not in nested[0]  # missing timing
    assert isinstance(nested[1]["start"], str)  # non-numeric timing

    with pytest.raises(ValueError):
        contracts.validate_canonical_result(
            {
                "text": nested[1]["text"],
                "language": "zh",
                "segments": [{"text": nested[1]["text"], "start": nested[1]["start"], "end": nested[1]["end"]}],
                "alignment_precision": "none",
                "backend": "nyralei",
                "model": "whisperx-large-v3",
                "schema_version": "2",
            }
        )


def test_missing_upstream_timing_is_not_repaired_to_zero(invalid_timing):
    """Missing upstream timing normalizes to absent, never to 0.0."""
    from stt_hub import contracts

    nested = invalid_timing["response"]["body"]["segments"]["segments"]
    segment = {k: v for k, v in nested[0].items() if k not in ("start", "end")}
    result = contracts.validate_canonical_result(
        {
            "text": segment["text"],
            "language": "zh",
            "segments": [{"text": segment["text"]}],
            "alignment_precision": "none",
            "backend": "nyralei",
            "model": "whisperx-large-v3",
            "schema_version": "2",
        }
    )
    normalized = result["segments"][0]
    assert "start" not in normalized and "end" not in normalized
    assert normalized.get("start", None) is None
    assert normalized != {"text": segment["text"], "start": 0.0, "end": 0.0, "speaker": None}


# --------------------------------------------------------------------------- #
# 5) no upstream cancel endpoint
# --------------------------------------------------------------------------- #


def test_pinned_upstream_has_no_cancel_endpoint(status_lifecycle, source_rules):
    assert status_lifecycle["cancel"]["supported"] is False
    assert status_lifecycle["cancel"]["routes"] == []
    assert source_rules["capability"]["cancel_endpoint"] is False


def test_facade_must_not_assume_an_upstream_cancel (status_lifecycle):
    # Cancellation of a processing job is best-effort only: with no upstream
    # cancel route the facade marks the job cancelled locally and discards any
    # late result instead of waiting for upstream confirmation.
    notes = status_lifecycle["cancel"]["notes"].lower()
    assert "no cancel endpoint" in notes
    assert "disconnect" in notes


def test_no_fixture_declares_a_cancel_route():
    for name in ALL_FIXTURES:
        document = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
        raw = json.dumps(document)
        assert "/cancel" not in raw, name


# --------------------------------------------------------------------------- #
# 6) upstream audio_url fetch policy
# --------------------------------------------------------------------------- #

POLICY = {
    "schemes": {"http", "https"},
    "userinfo_forbidden": True,
    "reject_private_loopback_link_local": True,
    "allow_private_hosts_flag": "url_fetch_allow_private_hosts",
    "allow_private_hosts_default": False,
    "allowed_hosts_list": "url_fetch_allowed_hosts",
}


def test_url_policy_is_recorded(source_rules):
    policy = source_rules["url_validation_policy"]
    assert set(policy["schemes"]) == POLICY["schemes"]
    assert policy["userinfo_forbidden"] == POLICY["userinfo_forbidden"]
    assert policy["reject_private_loopback_link_local"] == POLICY["reject_private_loopback_link_local"]
    assert policy["allow_private_hosts_flag"] == POLICY["allow_private_hosts_flag"]
    assert policy["allow_private_hosts_default"] == POLICY["allow_private_hosts_default"]
    assert policy["allowed_hosts_list"] == POLICY["allowed_hosts_list"]


def test_url_policy_denies_private_targets_by_default(source_rules):
    policy = source_rules["url_validation_policy"]
    assert policy["reject_private_loopback_link_local"] is True
    assert policy["allow_private_hosts_default"] is False
    assert source_rules["capability"]["private_host_url_fetch_default"] == "denied"


def test_url_policy_has_two_documented_bypasses(source_rules):
    # The escape hatches are upstream deployment configuration, not facade
    # behaviour: the Garage host must be allowlisted at deploy time (WP8).
    policy = source_rules["url_validation_policy"]
    assert policy["allow_private_hosts_flag"] == "url_fetch_allow_private_hosts"
    assert policy["allowed_hosts_list"] == "url_fetch_allowed_hosts"
    assert policy["allowed_hosts_bypasses_resolution_check"] is True


def test_facade_ssrf_policy_is_not_weaker_than_upstream(source_rules):
    notes = source_rules["url_validation_policy"]["notes"]
    assert "defence in depth" in notes
    # Reminder for WP3: the facade must still run its own allowlist checks.
    assert "not a substitute" in notes
