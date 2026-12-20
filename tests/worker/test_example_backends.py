"""GPU-free acceptance tests for the contributor example (WI-20261219-006).

Mirrors the honesty tests of the synthetic backend: the ASR-only example and
the shared reference stages must pass the frozen canonical validator, never
fabricate timing or speakers, describe real capabilities, refuse unsupported
required capabilities loudly, honour cancellation, and run through the real
Worker harness seam — all without a GPU, a model download, or a broker.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from stt_hub import contracts as c
from stt_hub.worker.backends import Backend, BackendCancelled, BackendError, BackendRequest
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.example_backend import (
    AsrOnlyExampleBackend,
    EXAMPLE_BACKEND_NAME,
    new_example_backend,
)
from stt_hub.worker.harness import ACKED, WorkerHarness
from stt_hub.worker.reference_stages import (
    align_reference,
    diarize_reference,
    fuse_asr_only,
    optional_dependency,
)
from tests.worker.fakes import FakeConsumer, FakeDelivery, FakeInternal

COMMAND_ID = "cmd_" + "a" * 32
JOB_ID = "tr_" + "b" * 32
INCARNATION = "example-test-incarnation"


def _request(**overrides: Any) -> BackendRequest:
    values: dict[str, Any] = {
        "job_id": JOB_ID,
        "command_id": COMMAND_ID,
        "attempt_id": "att_" + "c" * 32,
        "model": "asr-only-example-v1",
        "language": "zh",
        "source": {"identity": "upload:example"},
        "required_capabilities": (),
    }
    values.update(overrides)
    return BackendRequest(**values)


def _config() -> WorkerConfig:
    return WorkerConfig(
        worker_id="w1",
        worker_token="placeholder-worker-token",
        server_url="http://127.0.0.1:1",
        nats_url="nats://127.0.0.1:2",
        incarnation=INCARNATION,
        stall_timeout_seconds=0.3,
    )


def _command_payload() -> bytes:
    body = {
        "schema": "stt.command",
        "protocol_version": "1",
        "command_id": COMMAND_ID,
        "job_id": JOB_ID,
        "source_type": "upload",
        "required_capabilities": [],
    }
    return json.dumps(body).encode("utf-8")


# --------------------------------------------------------------------------- #
# 1. the ASR-only example backend
# --------------------------------------------------------------------------- #


def test_the_example_satisfies_the_backend_protocol() -> None:
    assert isinstance(new_example_backend(), Backend)


def test_the_same_input_produces_the_same_document() -> None:
    backend = new_example_backend()
    first = backend.transcribe(_request(), cancel=lambda: False, progress=lambda _: None)
    second = backend.transcribe(_request(), cancel=lambda: False, progress=lambda _: None)
    assert c.canonical_json(first) == c.canonical_json(second)


def test_the_document_passes_the_frozen_canonical_validator() -> None:
    document = new_example_backend().transcribe(_request(), cancel=lambda: False, progress=lambda _: None)
    assert c.validate_canonical_result(document)["backend"] == EXAMPLE_BACKEND_NAME
    assert document["schema_version"] == "2"


def test_no_timing_or_speaker_is_ever_fabricated() -> None:
    document = new_example_backend().transcribe(_request(), cancel=lambda: False, progress=lambda _: None)
    assert document["alignment_precision"] == "none"
    for segment in document["segments"]:
        assert segment["start"] is None
        assert segment["end"] is None
        assert segment["speaker"] is None
        assert segment["words"] == []


def test_capabilities_describe_what_the_backend_actually_emits() -> None:
    capabilities = new_example_backend().capabilities
    assert capabilities.word_timestamps is False
    assert capabilities.diarization is False
    assert capabilities.supported_names() == ()


def test_a_required_capability_it_cannot_honor_is_refused_not_dropped() -> None:
    backend = new_example_backend()
    with pytest.raises(BackendError) as excinfo:
        backend.transcribe(
            _request(required_capabilities=("word_timestamps",)),
            cancel=lambda: False,
            progress=lambda _: None,
        )
    assert excinfo.value.error_class == "invalid_input"
    assert excinfo.value.retryable is False


def test_cancellation_is_cooperative_and_typed() -> None:
    backend = new_example_backend()
    with pytest.raises(BackendCancelled):
        backend.transcribe(_request(), cancel=lambda: True, progress=lambda _: None)


def test_an_unknown_language_stays_undetermined_rather_than_invented() -> None:
    document = new_example_backend().transcribe(
        _request(language=None), cancel=lambda: False, progress=lambda _: None
    )
    assert document["language"] == "und"


def test_progress_is_reported_per_completed_step() -> None:
    seen: list[float] = []
    new_example_backend().transcribe(_request(), cancel=lambda: False, progress=seen.append)
    assert seen == [0.5, 1.0]


def test_segment_count_must_be_positive() -> None:
    with pytest.raises(ValueError):
        AsrOnlyExampleBackend(segments=0)


# --------------------------------------------------------------------------- #
# 2. the optional shared reference stages
# --------------------------------------------------------------------------- #


def _asr_document() -> dict[str, Any]:
    return new_example_backend().transcribe(_request(), cancel=lambda: False, progress=lambda _: None)


def test_stage_seams_pass_through_without_a_callable() -> None:
    segments = _asr_document()["segments"]
    assert diarize_reference(segments) is segments
    assert align_reference(segments) is segments


def test_without_stages_the_fused_document_degrades_honestly() -> None:
    document = fuse_asr_only(_asr_document())
    assert document["alignment_precision"] == "none"
    for segment in document["segments"]:
        assert segment["speaker"] is None
        assert segment["words"] == []
    assert document["backend"] == EXAMPLE_BACKEND_NAME  # provenance preserved


def test_a_diarizer_seam_assigns_labels_only_when_it_can() -> None:
    def diarizer(segments: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{**segment, "speaker": f"SPEAKER_{index % 2:02d}"} for index, segment in enumerate(segments)]

    document = fuse_asr_only(_asr_document(), diarizer=diarizer)
    assert document["alignment_precision"] == "none"  # diarization is not timing
    assert [segment["speaker"] for segment in document["segments"]] == ["SPEAKER_00", "SPEAKER_01"]


def test_an_aligner_seam_upgrades_precision_only_with_real_timing() -> None:
    def aligner(segments: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for index, segment in enumerate(segments):
            words = [
                {"text": word, "start": float(index), "end": float(index) + 0.5}
                for word in segment["text"].split()
            ]
            out.append({**segment, "words": words})
        return out

    document = fuse_asr_only(_asr_document(), aligner=aligner)
    assert document["alignment_precision"] == "word"


def test_an_aligner_that_returns_no_timing_does_not_upgrade_precision() -> None:
    document = fuse_asr_only(_asr_document(), aligner=lambda segments: segments)
    assert document["alignment_precision"] == "none"


def test_malformed_stage_output_is_rejected_by_the_validator() -> None:
    def broken_diarizer(segments: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{**segment, "speaker": 42} for segment in segments]  # not a string

    with pytest.raises(ValueError):
        fuse_asr_only(_asr_document(), diarizer=broken_diarizer)


def test_optional_dependency_probe_reports_availability_without_importing() -> None:
    assert optional_dependency("definitely_not_a_module_xyz") is False
    assert optional_dependency("json") is True  # a stdlib module: found


# --------------------------------------------------------------------------- #
# 3. the example runs through the real Worker harness seam
# --------------------------------------------------------------------------- #


def test_the_example_backend_runs_through_the_worker_harness() -> None:
    class RecordingExample(AsrOnlyExampleBackend):
        """The example backend, recording what it actually returned."""

        def __init__(self) -> None:
            super().__init__()
            self.results: list[Any] = []

        def transcribe(self, request: BackendRequest, *, cancel: Any, progress: Any) -> Any:
            document = super().transcribe(request, cancel=cancel, progress=progress)
            self.results.append(document)
            return document

    delivery = FakeDelivery(command_id=COMMAND_ID, payload=_command_payload())
    internal = FakeInternal()
    backend = RecordingExample()
    harness = WorkerHarness(
        config=_config(),
        consumer=FakeConsumer([delivery]),
        internal=internal,
        backend=backend,
    )
    outcome = asyncio.run(harness.run_once())
    assert outcome.action == ACKED
    assert delivery.acks == 1
    assert internal.call_bodies("complete")[0]["inline"] is True
    # The document the harness committed is the example's own canonical v2
    # output — the same seam and shape the real WhisperX backend produces.
    assert len(backend.results) == 1
    result = backend.results[0]
    assert result["backend"] == EXAMPLE_BACKEND_NAME
    c.validate_canonical_result(result)
