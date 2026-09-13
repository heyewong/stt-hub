"""J4 unit layer: the provider-neutral backend interface and the synthetic backend.

The synthetic backend is the local, no-GPU execution path. These tests pin the
properties that make it usable as acceptance evidence: determinism (same request
-> byte-identical document), the canonical shape, **no fabricated timing**, no
model-quality claim, real capabilities, and cooperative cancellation.
"""

from __future__ import annotations

import pytest

from stt_hub import contracts as c
from stt_hub.worker.backends import (
    SYNTHETIC_BACKEND_NAME,
    SYNTHETIC_MODEL_NAME,
    BackendCancelled,
    BackendRequest,
    SyntheticBackend,
    new_synthetic_backend,
)


def request(**overrides: object) -> BackendRequest:
    values: dict[str, object] = {
        "job_id": "tr_" + "a" * 32,
        "command_id": "cmd_" + "b" * 32,
        "attempt_id": "att_" + "c" * 32,
        "model": SYNTHETIC_MODEL_NAME,
        "language": "zh",
        "source": {"identity": {"sha256": "d" * 64, "size_bytes": 1024}},
        "required_capabilities": ("diarization",),
        "diarize": True,
    }
    values.update(overrides)
    return BackendRequest(**values)  # type: ignore[arg-type]


def collect(backend: SyntheticBackend, req: BackendRequest) -> tuple[dict, list[float]]:
    progress: list[float] = []
    document = backend.transcribe(req, cancel=lambda: False, progress=progress.append)
    return dict(document), progress


def test_the_same_input_produces_the_same_document() -> None:
    backend = SyntheticBackend()
    first, _ = collect(backend, request())
    second, _ = collect(backend, request())
    assert c.canonical_json(first) == c.canonical_json(second)


def test_a_different_source_produces_a_different_document() -> None:
    backend = SyntheticBackend()
    first, _ = collect(backend, request())
    second, _ = collect(
        backend, request(source={"identity": {"sha256": "e" * 64, "size_bytes": 1024}})
    )
    assert first["text"] != second["text"]


def test_the_document_passes_the_frozen_canonical_validator() -> None:
    document, _ = collect(SyntheticBackend(), request())
    normalized = c.validate_canonical_result(document)
    assert normalized["backend"] == SYNTHETIC_BACKEND_NAME
    assert normalized["model"] == SYNTHETIC_MODEL_NAME
    assert normalized["schema_version"] == c.SCHEMA_VERSION
    assert normalized["language"] == "zh"


def test_no_timing_is_ever_fabricated() -> None:
    document, _ = collect(SyntheticBackend(), request())
    assert document["alignment_precision"] == "none"
    for segment in document["segments"]:
        assert segment["start"] is None
        assert segment["end"] is None


def test_capabilities_describe_what_the_backend_actually_emits() -> None:
    with_diarization, _ = collect(SyntheticBackend(diarization=True), request())
    without, _ = collect(SyntheticBackend(diarization=False), request())
    assert with_diarization["segments"][0]["speaker"] == "SYNTHETIC_SPEAKER_00"
    assert all(segment["speaker"] is None for segment in without["segments"])

    capable = SyntheticBackend(diarization=True).capabilities
    assert capable.as_mapping() == {
        "word_timestamps": False,
        "diarization": True,
        "models": [SYNTHETIC_MODEL_NAME],
    }
    # No timing is produced, so word alignment is never claimed.
    assert capable.word_timestamps is False
    assert capable.supported_names() == ("diarization",)
    assert SyntheticBackend(diarization=False).capabilities.supported_names() == ()


def test_an_unknown_language_stays_undetermined_rather_than_invented() -> None:
    document, _ = collect(SyntheticBackend(), request(language=None))
    assert document["language"] == "und"


def test_progress_is_reported_per_completed_step_and_never_invented() -> None:
    _, progress = collect(SyntheticBackend(segments=3), request())
    assert progress == [pytest.approx(1 / 3), pytest.approx(2 / 3), 1.0]


def test_cancellation_is_cooperative_and_raises_a_typed_error() -> None:
    backend = SyntheticBackend(segments=3)
    with pytest.raises(BackendCancelled):
        backend.transcribe(request(), cancel=lambda: True, progress=lambda value: None)


def test_the_default_constructor_helpers_agree() -> None:
    backend = new_synthetic_backend()
    assert isinstance(backend, SyntheticBackend)
    assert backend.requires_source is True
    assert backend.capabilities.diarization is True


def test_segment_count_must_be_positive() -> None:
    with pytest.raises(ValueError):
        SyntheticBackend(segments=0)
