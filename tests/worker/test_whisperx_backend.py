"""J6 unit layer: the WhisperX backend adapter (no GPU, no model weights).

The adapter is exercised through its two injection seams - ``loader`` (the model
set) and ``gpu_probe`` (the VRAM observation) - so every decision the local gate
claims to have proven is actually executed here: canonical mapping, capability
honesty, unsupported-option refusal, failure classification, observation fields,
and model reuse/reload semantics.

**No test in this module loads real WhisperX weights or touches a GPU.** A stub
pipeline stands in for whisper large-v3 / wav2vec2 / pyannote, so a PASS here is
a statement about the *adapter contract*, never about model quality, CER/DER or
a real 4070 run (that is B10, pending, J8).
"""

from __future__ import annotations

import importlib.util
import os

import pytest

from stt_hub import contracts as c
from stt_hub.worker import harness
from stt_hub.worker.backends import (
    BackendCancelled,
    BackendError,
    BackendRequest,
)
from stt_hub.worker.whisperx_backend import (
    DEFAULT_ASR_MODEL,
    DEFAULT_PUBLIC_MODEL_ALIAS,
    FAILURE_CLASS_TABLE,
    STAGE_ERROR,
    STAGE_READY,
    STAGE_TRANSCRIBING,
    STAGE_UNLOADED,
    WHISPERX_BACKEND_NAME,
    WHISPERX_PIN,
    PipelineOutput,
    WhisperXBackend,
    WhisperXConfig,
    WhisperXConfigError,
    classify_exception,
    installed_versions,
    resolve_speaker_bounds,
    verify_pinned_versions,
    _load_diarization_pipeline,
)


# --------------------------------------------------------------------------- #
# Stubs / helpers
# --------------------------------------------------------------------------- #


def segments(
    *, with_timing: bool = True, speaker: str | None = None, with_words: bool = False
) -> tuple[dict, ...]:
    entries = []
    for index in range(2):
        entry: dict = {"text": f"segment {index + 1}"}
        if with_timing:
            entry["start"] = float(index)
            entry["end"] = float(index) + 0.5
        else:
            entry["start"] = None
            entry["end"] = None
        if speaker is not None:
            entry["speaker"] = speaker
        if with_words and with_timing:
            word: dict = {
                "word": f"word {index + 1}",
                "start": entry["start"],
                "end": entry["end"],
            }
            if speaker is not None:
                word["speaker"] = speaker
            entry["words"] = [word]
        entries.append(entry)
    return tuple(entries)


class StubPipeline:
    """A pipeline shape the adapter cannot distinguish from the real one."""

    def __init__(
        self,
        *,
        word_alignment: bool = True,
        diarization: bool = True,
        output: PipelineOutput | None = None,
        error: BaseException | None = None,
        gpu: dict | None = None,
    ) -> None:
        self._word_alignment = word_alignment
        self._diarization = diarization
        self._output = output or PipelineOutput(
            text="hello world",
            language="zh",
            segments=segments(speaker="SPEAKER_00", with_words=True),
            alignment="word",
        )
        self._error = error
        self._gpu = gpu if gpu is not None else {"vram_free_bytes": 1024, "vram_total_bytes": 2048}
        self.runs: list[dict] = []
        self.closed = 0
        self.aborted = 0
        self.audio_paths: list[str] = []
        self.existed_during_run: list[bool] = []

    @property
    def word_alignment(self) -> bool:
        return self._word_alignment

    @property
    def diarization(self) -> bool:
        return self._diarization

    def run(
        self,
        audio_path,
        *,
        language,
        diarize,
        word_timestamps,
        on_stage,
        on_progress,
        cancel,
        min_speakers=None,
        max_speakers=None,
    ):
        self.audio_paths.append(audio_path)
        self.existed_during_run.append(os.path.exists(audio_path))
        self.runs.append(
            {
                "language": language,
                "diarize": diarize,
                "word_timestamps": word_timestamps,
                "min_speakers": min_speakers,
                "max_speakers": max_speakers,
            }
        )
        if cancel():
            raise BackendCancelled()
        on_stage(STAGE_TRANSCRIBING)
        if self._error is not None:
            raise self._error
        return self._output

    def gpu_observation(self) -> dict:
        return dict(self._gpu)

    def abort(self) -> None:
        self.aborted += 1

    def close(self) -> None:
        self.closed += 1


class StubLoader:
    """Counts loads and can be scripted to fail."""

    def __init__(self, pipeline: StubPipeline | None = None, *, error: BaseException | None = None):
        self.pipeline = pipeline or StubPipeline()
        self.error = error
        self.calls = 0

    def __call__(self, config):
        self.calls += 1
        if self.error is not None:
            raise self.error
        return self.pipeline


def config(**overrides) -> WhisperXConfig:
    values: dict = {"asr_model": DEFAULT_ASR_MODEL, "language": "zh"}
    values.update(overrides)
    return WhisperXConfig(**values)


def backend(
    *, pipeline: StubPipeline | None = None, loader: StubLoader | None = None, cfg=None, **kwargs
) -> tuple[WhisperXBackend, StubLoader]:
    loader = loader or StubLoader(pipeline)
    return (
        WhisperXBackend(
            cfg or config(),
            loader=loader,
            gpu_probe=kwargs.pop(
                "gpu_probe", lambda: {"vram_free_bytes": 10, "vram_total_bytes": 20}
            ),
            **kwargs,
        ),
        loader,
    )


def request(**overrides) -> BackendRequest:
    values: dict = {
        "job_id": "tr_" + "a" * 32,
        "command_id": "cmd_" + "b" * 32,
        "attempt_id": "att_" + "c" * 32,
        "model": DEFAULT_PUBLIC_MODEL_ALIAS,
        "language": "zh",
        "source": {"identity": {"sha256": "d" * 64, "size_bytes": 16}},
        "media": b"not-real-audio-bytes",
        "required_capabilities": ("diarization", "word_timestamps"),
        "diarize": True,
        "word_timestamps": True,
    }
    values.update(overrides)
    return BackendRequest(**values)  # type: ignore[arg-type]


def run(instance: WhisperXBackend, req: BackendRequest | None = None) -> tuple[dict, list[float]]:
    progress: list[float] = []
    document = instance.transcribe(req or request(), cancel=lambda: False, progress=progress.append)
    return dict(document), progress


# --------------------------------------------------------------------------- #
# 1. Capability honesty
# --------------------------------------------------------------------------- #


def test_capabilities_claim_nothing_before_the_model_set_is_loaded() -> None:
    instance, loader = backend()
    capabilities = instance.capabilities
    assert capabilities.word_timestamps is False
    assert capabilities.diarization is False
    assert loader.calls == 0
    # The model names it *intends* to serve are visible, but no capability is.
    assert capabilities.models == (DEFAULT_PUBLIC_MODEL_ALIAS, DEFAULT_ASR_MODEL)


def test_capabilities_after_load_are_exactly_what_the_pipeline_loaded() -> None:
    instance, _ = backend(pipeline=StubPipeline(word_alignment=True, diarization=True))
    instance.load()
    assert instance.capabilities.word_timestamps is True
    assert instance.capabilities.diarization is True
    assert instance.capabilities.supported_names() == ("word_timestamps", "diarization")


def test_a_pipeline_without_alignment_never_claims_word_timestamps() -> None:
    instance, _ = backend(pipeline=StubPipeline(word_alignment=False, diarization=True))
    instance.load()
    capabilities = instance.capabilities
    assert capabilities.word_timestamps is False
    assert capabilities.supported_names() == ("diarization",)


def test_the_capability_wire_shape_matches_the_internal_status_field() -> None:
    instance, _ = backend()
    instance.load()
    mapping = instance.capabilities.as_mapping()
    assert set(mapping) == {"word_timestamps", "diarization", "models"}
    assert all(isinstance(item, str) for item in mapping["models"])


def test_a_reported_capability_outside_the_vocabulary_is_refused() -> None:
    instance, _ = backend()
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance, request(required_capabilities=("char",)))
    assert caught.value.error_class == "capability_unsupported"
    assert caught.value.retryable is False
    # The pipeline is never entered for a request that cannot be honoured.
    assert instance._pipeline.runs == []  # type: ignore[union-attr]


# --------------------------------------------------------------------------- #
# 2. Unsupported options are refused, never silently degraded
# --------------------------------------------------------------------------- #


def test_word_timestamps_is_refused_when_alignment_is_not_loaded() -> None:
    instance, _ = backend(pipeline=StubPipeline(word_alignment=False))
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance, request(required_capabilities=("word_timestamps",), word_timestamps=True))
    assert caught.value.error_class == "capability_unsupported"
    assert caught.value.retryable is False


def test_diarization_is_refused_when_no_diarization_pipeline_is_loaded() -> None:
    instance, _ = backend(pipeline=StubPipeline(diarization=False))
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance, request(required_capabilities=("diarization",), diarize=True))
    assert caught.value.error_class == "capability_unsupported"
    assert caught.value.retryable is False


def test_an_unknown_model_is_a_permanent_unsupported_option() -> None:
    instance, _ = backend()
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance, request(model="some-other-model"))
    assert caught.value.error_class == "unsupported_option"
    assert caught.value.retryable is False


def test_the_facade_default_model_alias_is_served_not_refused() -> None:
    instance, _ = backend(cfg=config(served_models=(DEFAULT_PUBLIC_MODEL_ALIAS,)))
    instance.load()
    document, _ = run(instance, request(model=DEFAULT_PUBLIC_MODEL_ALIAS))
    # The canonical result carries the Job's model; the concrete WhisperX
    # checkpoint is pinned in configuration and recorded in the pin document.
    assert document["model"] == DEFAULT_PUBLIC_MODEL_ALIAS
    assert instance.resolved_model == DEFAULT_ASR_MODEL


def test_no_media_is_a_transient_source_failure() -> None:
    instance, _ = backend()
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance, request(media=None))
    assert caught.value.error_class == "upstream_unavailable"
    assert caught.value.retryable is True


# --------------------------------------------------------------------------- #
# 3. Canonical mapping and timing honesty
# --------------------------------------------------------------------------- #


def test_the_document_passes_the_frozen_canonical_validator() -> None:
    instance, _ = backend()
    instance.load()
    document, _ = run(instance)
    normalized = c.validate_canonical_result(document)
    assert normalized["backend"] == WHISPERX_BACKEND_NAME
    assert normalized["schema_version"] == c.SCHEMA_VERSION
    assert normalized["language"] == "zh"
    assert normalized["alignment_precision"] == "word"
    assert normalized["segments"][0]["text"] == "segment 1"
    assert normalized["segments"][0]["speaker"] == "SPEAKER_00"


def test_missing_timing_stays_unknown_and_is_never_coerced_to_zero() -> None:
    output = PipelineOutput(
        text="a", language="zh", segments=segments(with_timing=False), alignment="segment"
    )
    instance, _ = backend(pipeline=StubPipeline(output=output))
    instance.load()
    document, _ = run(
        instance,
        request(required_capabilities=(), word_timestamps=False),
    )
    assert document["alignment_precision"] == "none"
    for segment in document["segments"]:
        assert "start" not in segment and "end" not in segment


def test_word_precision_requires_real_word_timing() -> None:
    # The stub claims word alignment but produced only segment timing. A result
    # without timed words must not over-claim word precision.
    output = PipelineOutput(
        text="a", language="zh", segments=segments(with_timing=True), alignment="word"
    )
    instance, _ = backend(pipeline=StubPipeline(output=output))
    instance.load()
    document, _ = run(
        instance, request(required_capabilities=("diarization",), word_timestamps=False)
    )
    assert document["alignment_precision"] == "segment"


def test_a_requested_word_alignment_without_words_is_refused() -> None:
    output = PipelineOutput(
        text="a", language="zh", segments=segments(with_timing=False), alignment="word"
    )
    instance, _ = backend(pipeline=StubPipeline(output=output))
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance)
    assert caught.value.error_class == "invalid_input"
    assert caught.value.retryable is False


def test_a_non_numeric_timing_is_a_permanent_invalid_input() -> None:
    bad = ({"text": "a", "start": "0.0", "end": 1.0},)
    output = PipelineOutput(text="a", language="zh", segments=bad, alignment="segment")
    instance, _ = backend(pipeline=StubPipeline(output=output))
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance)
    assert caught.value.error_class == "invalid_input"
    assert caught.value.retryable is False


def test_speaker_is_dropped_when_diarization_was_not_requested() -> None:
    output = PipelineOutput(
        text="a", language="zh", segments=segments(speaker="SPEAKER_07"), alignment="segment"
    )
    instance, _ = backend(pipeline=StubPipeline(output=output))
    instance.load()
    document, _ = run(
        instance,
        request(required_capabilities=(), diarize=False, word_timestamps=False),
    )
    assert all(segment["speaker"] is None for segment in document["segments"])


# --------------------------------------------------------------------------- #
# B10-R1-01: the request's own speaker bounds reach the diarizer
# --------------------------------------------------------------------------- #


def test_the_requests_speaker_bounds_reach_the_diarizer_and_beat_the_environment() -> None:
    """A Job asking for exactly three speakers must run with 3/3.

    Before B10-R1-01 the numbers never left the Server, so this ran with the
    Worker's configured 1/10 and the client had no signal. The assertion is on
    what the *pipeline* was actually handed, not on what was reported.
    """
    pipeline = StubPipeline(diarization=True)
    instance, _ = backend(pipeline=pipeline, cfg=config(min_speakers=1, max_speakers=10))
    instance.load()
    run(
        instance,
        request(
            required_capabilities=("diarization",),
            diarize=True,
            min_speakers=3,
            max_speakers=3,
        ),
    )
    assert pipeline.runs[0]["diarize"] is True
    assert pipeline.runs[0]["min_speakers"] == 3
    assert pipeline.runs[0]["max_speakers"] == 3


def test_without_request_bounds_the_worker_configuration_is_the_fallback() -> None:
    """An old Server (no ``options``) must behave exactly as before: the env wins."""
    pipeline = StubPipeline(diarization=True)
    instance, _ = backend(pipeline=pipeline, cfg=config(min_speakers=2, max_speakers=9))
    instance.load()
    run(instance, request(required_capabilities=("diarization",), diarize=True))
    assert pipeline.runs[0]["min_speakers"] == 2
    assert pipeline.runs[0]["max_speakers"] == 9


def test_no_diarization_request_means_no_diarizer_call_and_no_bounds() -> None:
    """``diarize=false`` never runs the diarizer, whatever the environment says."""
    pipeline = StubPipeline(diarization=True)
    instance, _ = backend(pipeline=pipeline, cfg=config(min_speakers=1, max_speakers=10))
    instance.load()
    document, _ = run(
        instance,
        request(
            required_capabilities=(),
            diarize=False,
            word_timestamps=False,
            min_speakers=None,
            max_speakers=None,
        ),
    )
    assert pipeline.runs[0]["diarize"] is False
    assert all(segment["speaker"] is None for segment in document["segments"])


def test_a_request_bound_conflicting_with_the_worker_fallback_keeps_the_request() -> None:
    """The request wins even when one side comes from the Worker's config.

    ``min_speakers=5`` with a configured ``max_speakers=3`` cannot both hold; the
    request's bound must survive and the conflicting *fallback* is dropped rather
    than allowed to override it (or to raise).
    """
    assert resolve_speaker_bounds(
        request_min=5, request_max=None, fallback_min=1, fallback_max=3
    ) == (5, None)
    assert resolve_speaker_bounds(
        request_min=None, request_max=2, fallback_min=8, fallback_max=10
    ) == (None, 2)
    # Both sides from the request: the Server already refused min > max, so a
    # well-formed pair passes through untouched.
    assert resolve_speaker_bounds(
        request_min=4, request_max=4, fallback_min=8, fallback_max=10
    ) == (4, 4)


def test_progress_is_only_forwarded_when_the_pipeline_reports_it() -> None:
    instance, _ = backend()
    instance.load()
    _, progress = run(instance)
    # The adapter itself invents nothing; a pipeline that reports no fraction
    # yields no progress observation.
    assert progress == []


def test_cancellation_raises_the_typed_error_and_marks_the_error_stage() -> None:
    instance, _ = backend()
    instance.load()
    with pytest.raises(BackendCancelled):
        instance.transcribe(request(), cancel=lambda: True, progress=lambda value: None)
    assert instance.stage == STAGE_ERROR


# --------------------------------------------------------------------------- #
# 4. Failure classification
# --------------------------------------------------------------------------- #


def test_the_failure_class_table_matches_the_protocol_classification() -> None:
    for error_class, expected in FAILURE_CLASS_TABLE.items():
        assert harness.classify_failure(error_class) == expected, error_class


def test_every_permanent_class_is_settled_durably_by_the_server() -> None:
    """The adapter's table and the Server's settle set must agree.

    A class the adapter calls permanent but the Server treats as transient would
    be retried forever; one the Server calls permanent but the adapter reports as
    transient would never settle. This is the cross-module pin.
    """
    from stt_hub.server import internal_api as api

    for error_class, protocol_class in FAILURE_CLASS_TABLE.items():
        if protocol_class == "permanent":
            assert error_class in api._PERMANENT_FAILURE_CLASSES, error_class
            assert error_class in api._PUBLIC_CODE_FOR_FAILURE, error_class
        else:
            assert error_class not in api._PERMANENT_FAILURE_CLASSES, error_class


def test_a_capability_refusal_lands_on_the_public_unsupported_option_code() -> None:
    from stt_hub.server import internal_api as api

    assert api._PUBLIC_CODE_FOR_FAILURE["capability_unsupported"] == "unsupported_option"
    assert api._PUBLIC_CODE_FOR_FAILURE["unsupported_option"] == "unsupported_option"


@pytest.mark.parametrize(
    "exc,expected,retryable",
    [
        (RuntimeError("CUDA out of memory. Tried to allocate 2.00 GiB"), "gpu_oom", True),
        (MemoryError(), "gpu_oom", True),
        (ModuleNotFoundError("No module named 'whisperx'"), "model_load_failed", False),
        (FileNotFoundError("/models/large-v3/model.bin"), "model_load_failed", False),
        (RuntimeError("Could not decode audio; ffmpeg failed"), "invalid_input", False),
        (RuntimeError("CUDA error: device-side assert triggered"), "inference_error", True),
        (ValueError("something nobody predicted"), "inference_error", True),
    ],
)
def test_exception_classification_is_explicit_and_testable(exc, expected, retryable) -> None:
    classified = classify_exception(exc)
    assert classified.error_class == expected
    assert classified.retryable is retryable


def test_an_already_classified_error_passes_through_unchanged() -> None:
    original = BackendError("capability_unsupported", "nope", retryable=False)
    assert classify_exception(original) is original


def test_a_classified_backend_error_keeps_no_path_or_message_detail() -> None:
    classified = classify_exception(FileNotFoundError("/private/models/secret/model.bin"))
    assert "/private" not in str(classified)
    assert "model.bin" not in str(classified)


def test_an_out_of_memory_load_failure_is_transient_and_retryable() -> None:
    loader = StubLoader(error=RuntimeError("CUDA out of memory"))
    instance = WhisperXBackend(config(), loader=loader, gpu_probe=lambda: {})
    with pytest.raises(BackendError) as caught:
        instance.load()
    assert caught.value.error_class == "gpu_oom"
    assert caught.value.retryable is True
    assert instance.stage == STAGE_ERROR
    assert instance.loaded is False
    # A transient load failure is not cached as success: a retry really retries.
    with pytest.raises(BackendError):
        instance.load()
    assert loader.calls == 2


def test_a_missing_dependency_is_a_permanent_model_load_failure() -> None:
    loader = StubLoader(error=ModuleNotFoundError("No module named 'whisperx'"))
    instance = WhisperXBackend(config(), loader=loader, gpu_probe=lambda: {})
    with pytest.raises(BackendError) as caught:
        instance.load()
    assert caught.value.error_class == "model_load_failed"
    assert caught.value.retryable is False


# --------------------------------------------------------------------------- #
# 5. Pin enforcement
# --------------------------------------------------------------------------- #


def test_the_pinned_set_is_accepted() -> None:
    verify_pinned_versions(dict(WHISPERX_PIN))


def test_a_version_mismatch_refuses_to_load_without_echoing_values() -> None:
    installed = dict(WHISPERX_PIN)
    installed["whisperx"] = "0.0.0-unpinned"
    with pytest.raises(BackendError) as caught:
        verify_pinned_versions(installed)
    assert caught.value.error_class == "model_load_failed"
    assert caught.value.retryable is False
    assert "whisperx" in str(caught.value)


def test_a_missing_distribution_is_reported_as_missing() -> None:
    installed = dict(WHISPERX_PIN)
    installed["torch"] = None
    with pytest.raises(BackendError) as caught:
        verify_pinned_versions(installed)
    assert "torch=missing" in str(caught.value)


def test_installed_versions_reports_absence_instead_of_raising() -> None:
    found = installed_versions({"definitely-not-a-real-distribution-xyz": "1.0"})
    assert found == {"definitely-not-a-real-distribution-xyz": None}


def test_a_backend_with_a_version_probe_refuses_a_mismatched_stack() -> None:
    instance = WhisperXBackend(
        config(),
        loader=StubLoader(),
        gpu_probe=lambda: {},
        version_probe=lambda: {name: "mismatch" for name in WHISPERX_PIN},
    )
    with pytest.raises(BackendError) as caught:
        instance.load()
    assert caught.value.error_class == "model_load_failed"
    assert instance.loaded is False


def test_a_backend_with_a_matching_version_probe_loads() -> None:
    instance = WhisperXBackend(
        config(),
        loader=StubLoader(),
        gpu_probe=lambda: {},
        version_probe=lambda: dict(WHISPERX_PIN),
    )
    instance.load()
    assert instance.loaded is True


# --------------------------------------------------------------------------- #
# 6. Resident-model reuse and reload semantics
# --------------------------------------------------------------------------- #


def test_the_model_is_loaded_once_and_reused_across_jobs() -> None:
    instance, loader = backend()
    instance.load()
    instance.load()
    run(instance)
    run(instance)
    assert loader.calls == 1
    assert instance.transcribe_calls == 2
    assert instance.loaded is True


def test_transcribe_loads_lazily_when_start_did_not() -> None:
    instance, loader = backend()
    run(instance)
    assert loader.calls == 1


def test_a_restart_reloads_from_the_cache_with_a_fresh_instance() -> None:
    loader = StubLoader()
    first = WhisperXBackend(config(), loader=loader, gpu_probe=lambda: {})
    first.load()
    second = WhisperXBackend(config(), loader=loader, gpu_probe=lambda: {})
    second.load()
    assert loader.calls == 2
    assert first is not second


def test_close_releases_the_model_and_a_later_load_reloads_it() -> None:
    instance, loader = backend()
    instance.load()
    pipeline = instance._pipeline
    instance.close()
    assert instance.loaded is False
    assert instance.stage == STAGE_UNLOADED
    assert pipeline.closed == 1  # type: ignore[union-attr]
    instance.load()
    assert loader.calls == 2


def test_terminate_is_best_effort_and_keeps_the_resident_model() -> None:
    instance, loader = backend()
    instance.load()
    instance.terminate()
    # `abort` (not `close`) is the stall response: it must not drop the model,
    # because the redelivery has to find it still loaded.
    assert instance._pipeline.aborted == 1  # type: ignore[union-attr]
    assert instance._pipeline.closed == 0  # type: ignore[union-attr]
    assert instance.loaded is True
    run(instance)
    assert loader.calls == 1


# --------------------------------------------------------------------------- #
# 7. Stage / GPU observation
# --------------------------------------------------------------------------- #


def test_observation_reports_the_frozen_gpu_shape_and_a_local_stage() -> None:
    instance, _ = backend(gpu_probe=lambda: {"vram_free_bytes": 5, "vram_total_bytes": 9})
    observation = instance.observation()
    assert observation["gpu"] == {"vram_free_bytes": 5, "vram_total_bytes": 9}
    assert set(observation["gpu"]) == {"vram_free_bytes", "vram_total_bytes"}
    assert observation["stage"] == STAGE_UNLOADED
    assert observation["resolved_model"] == DEFAULT_ASR_MODEL


def test_an_unreadable_gpu_is_unknown_not_zero() -> None:
    instance, _ = backend(
        gpu_probe=lambda: {"vram_free_bytes": None, "vram_total_bytes": None}
    )
    assert instance.observation()["gpu"] == {
        "vram_free_bytes": None,
        "vram_total_bytes": None,
    }


def test_the_default_probe_never_invents_a_number() -> None:
    from stt_hub.worker.whisperx_backend import _gpu_observation_or_unknown

    observed = _gpu_observation_or_unknown()
    assert set(observed) == {"vram_free_bytes", "vram_total_bytes"}
    for value in observed.values():
        assert value is None or (isinstance(value, int) and value >= 0)
    if importlib.util.find_spec("torch") is None:
        assert observed == {"vram_free_bytes": None, "vram_total_bytes": None}


def test_the_stage_advances_to_ready_after_a_successful_run() -> None:
    instance, _ = backend()
    instance.load()
    assert instance.stage == STAGE_READY
    run(instance)
    assert instance.stage == STAGE_READY


# --------------------------------------------------------------------------- #
# 8. Media handling (isolated task cache, never a caller path)
# --------------------------------------------------------------------------- #


def test_media_is_written_to_an_isolated_file_and_removed_afterwards(tmp_path) -> None:
    instance, _ = backend(cfg=config(task_cache_dir=str(tmp_path)))
    instance.load()
    run(instance)
    pipeline = instance._pipeline
    assert len(pipeline.audio_paths) == 1  # type: ignore[union-attr]
    path = pipeline.audio_paths[0]  # type: ignore[union-attr]
    assert os.path.dirname(path) == str(tmp_path)
    assert pipeline.existed_during_run == [True]  # type: ignore[union-attr]
    assert not os.path.exists(path)


def test_a_scratch_write_failure_is_classified_not_raised_raw() -> None:
    def broken_writer(media, cfg):
        raise OSError("no space left on device")

    instance = WhisperXBackend(
        config(),
        loader=StubLoader(),
        gpu_probe=lambda: {},
        media_writer=broken_writer,
    )
    instance.load()
    with pytest.raises(BackendError) as caught:
        run(instance)
    assert caught.value.error_class == "inference_error"
    assert caught.value.retryable is True


# --------------------------------------------------------------------------- #
# 9. Configuration
# --------------------------------------------------------------------------- #


def test_configuration_defaults_are_the_pinned_models() -> None:
    cfg = WhisperXConfig()
    assert cfg.asr_model == DEFAULT_ASR_MODEL
    assert cfg.diarization_model.startswith("pyannote/")
    assert DEFAULT_PUBLIC_MODEL_ALIAS in cfg.advertised_models


def test_diarization_can_load_from_the_offline_cache_without_a_token(monkeypatch) -> None:
    """A cached pyannote snapshot must not be disabled by a missing token."""
    import sys
    import types

    calls: dict = {}

    class FakeDiarizationPipeline:
        def __init__(self, model_name=None, token=None, device="cpu", cache_dir=None) -> None:
            calls.update(
                {
                    "model_name": model_name,
                    "token": token,
                    "device": device,
                    "cache_dir": cache_dir,
                }
            )

    fake_module = types.ModuleType("whisperx.diarize")
    fake_module.DiarizationPipeline = FakeDiarizationPipeline
    fake_parent = types.ModuleType("whisperx")
    fake_parent.diarize = fake_module
    monkeypatch.setitem(sys.modules, "whisperx", fake_parent)
    monkeypatch.setitem(sys.modules, "whisperx.diarize", fake_module)

    cfg = config(hf_token=None, model_cache_dir="C:/hf-cache")
    pipeline = _load_diarization_pipeline(cfg)

    assert isinstance(pipeline, FakeDiarizationPipeline)
    assert calls["model_name"] == cfg.diarization_model
    assert calls["token"] is None
    assert calls["cache_dir"] == "C:/hf-cache"


@pytest.mark.parametrize(
    "overrides",
    [
        {"batch_size": 0},
        {"beam_size": 0},
        {"asr_model": "  "},
        {"device": ""},
        {"min_speakers": 0},
        {"max_speakers": 0},
    ],
)
def test_an_invalid_configuration_is_refused(overrides) -> None:
    with pytest.raises(WhisperXConfigError):
        WhisperXConfig(**overrides)


def test_configuration_from_env_reads_the_documented_variables(tmp_path) -> None:
    secret = tmp_path / "hf.secret"
    secret.write_text("hf-placeholder-token\n", encoding="utf-8")
    cfg = WhisperXConfig.from_env(
        {
            "STT_HUB_WHISPERX_ASR_MODEL": "large-v2",
            "STT_HUB_WHISPERX_SERVED_MODELS": "whisperx-large-v3,large-v2",
            "STT_HUB_WHISPERX_LANGUAGE": "zh",
            "STT_HUB_WHISPERX_BATCH_SIZE": "4",
            "STT_HUB_WHISPERX_ALIGNMENT_MODELS": '{"zh": "align-zh"}',
            "STT_HUB_WHISPERX_CACHE_DIR": str(tmp_path / "models"),
            "STT_HUB_WHISPERX_LOCAL_FILES_ONLY": "false",
            "STT_HUB_WHISPERX_HF_TOKEN_FILE": str(secret),
            "STT_HUB_WHISPERX_VAD_METHOD": "silero",
            "STT_HUB_WHISPERX_MIN_SPEAKERS": "2",
            "STT_HUB_WHISPERX_MAX_SPEAKERS": "6",
        }
    )
    assert cfg.asr_model == "large-v2"
    assert cfg.batch_size == 4
    assert cfg.alignment_model_for("zh") == "align-zh"
    assert cfg.preload_language() == "zh"
    assert cfg.local_files_only is False
    assert cfg.hf_token == "hf-placeholder-token"
    assert cfg.model_cache_dir == str(tmp_path / "models")
    # B10: the VAD method and the diarization bounds are Worker configuration and
    # must be readable from the strict grammar - they are applied to the real
    # loader/diarizer, not merely reported.
    assert cfg.vad_method == "silero"
    assert (cfg.min_speakers, cfg.max_speakers) == (2, 6)
    assert cfg.redacted()["min_speakers"] == 2
    assert cfg.redacted()["max_speakers"] == 6


def test_diarization_bounds_must_not_contradict_each_other() -> None:
    with pytest.raises(WhisperXConfigError):
        WhisperXConfig(min_speakers=5, max_speakers=2)


def test_configuration_from_env_accepts_lang_equals_model_pairs() -> None:
    cfg = WhisperXConfig.from_env({"STT_HUB_WHISPERX_ALIGNMENT_MODELS": "en=wav2vec-en,zh=align-zh"})
    assert cfg.alignment_model_for("zh") == "align-zh"
    assert cfg.alignment_model_for("en") == "wav2vec-en"


def test_a_malformed_alignment_map_is_refused() -> None:
    with pytest.raises(WhisperXConfigError):
        WhisperXConfig.from_env({"STT_HUB_WHISPERX_ALIGNMENT_MODELS": "zh"})
    with pytest.raises(WhisperXConfigError):
        WhisperXConfig.from_env({"STT_HUB_WHISPERX_ALIGNMENT_MODELS": "[1,2]"})
    with pytest.raises(WhisperXConfigError):
        WhisperXConfig.from_env({"STT_HUB_WHISPERX_LOCAL_FILES_ONLY": "maybe"})


def test_a_redacted_configuration_carries_no_token_and_no_path() -> None:
    cfg = WhisperXConfig(
        hf_token="hf-super-secret-value",
        model_cache_dir="/private/gpu/models",
        task_cache_dir="/private/gpu/tasks",
    )
    summary = cfg.redacted()
    assert summary["hf_token"] == "configured"
    assert summary["model_cache_dir"] == "configured"
    rendered = repr(cfg)
    assert "hf-super-secret-value" not in rendered
    assert "/private/gpu" not in rendered


def test_served_models_come_from_the_worker_model_list_when_not_set_directly() -> None:
    cfg = WhisperXConfig.from_env({"STT_HUB_WORKER_MODELS": "whisperx-large-v3"})
    assert cfg.served_models == ("whisperx-large-v3",)

# --- 真数据撞出来的两个缺陷（2026-11-04，4070 真跑） -------------------------

class _RecordingAsr:
    """Records the kwargs the adapter hands to WhisperX."""

    def __init__(self, result: dict) -> None:
        self.result = result
        self.calls: list[dict] = []

    def transcribe(self, audio, **kwargs):
        self.calls.append(kwargs)
        return dict(self.result)


class _FakeWhisperX:
    def __init__(self) -> None:
        self.aligned = 0
        self.label_calls = 0
        self.speaker_turns = None

    def load_audio(self, path):
        return "audio"

    def align(self, segments, model, metadata, audio, device, return_char_alignments=False):
        self.aligned += 1
        return {"segments": [dict(segment) for segment in segments]}

    def assign_word_speakers(self, turns, payload):
        self.label_calls += 1
        self.speaker_turns = turns
        return payload


def real_pipeline(*, asr, whisperx, diarize=None, cfg=None, align_language=None):
    from stt_hub.worker.whisperx_backend import _PinnedWhisperXPipeline

    return _PinnedWhisperXPipeline(
        cfg or config(),
        whisperx=whisperx,
        asr=asr,
        align=object(),
        align_metadata=object(),
        diarize=diarize,
        align_language=align_language,
    )


def test_the_configured_language_is_not_forced_onto_the_asr_call(tmp_path):
    """配置里的 language 只是选对齐模型的提示，不是"检测结果"。

    实测（2026-11-04）：STT_HUB_WHISPERX_LANGUAGE=zh 时，一段纯英文录音回来
    result.language = "zh"，而正文是英文——同一份文档的两个字段自相矛盾。
    """
    asr = _RecordingAsr({"language": "en", "segments": [{"text": "hello", "start": 0, "end": 1}]})
    pipe = real_pipeline(asr=asr, whisperx=_FakeWhisperX())
    out = pipe.run("/tmp/x.wav", language=None, diarize=False, word_timestamps=False,
                   on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert asr.calls[0]["language"] is None, "没指定语言时必须让模型自己判断"
    assert out.language == "en", "报告的必须是检测结果，不是配置值"


def test_a_missing_detection_is_unknown_not_the_configured_language(tmp_path):
    """模型没给语言就报 und——绝不拿配置冒充检测。"""
    asr = _RecordingAsr({"segments": [{"text": "hello", "start": 0, "end": 1}]})
    pipe = real_pipeline(asr=asr, whisperx=_FakeWhisperX())
    out = pipe.run("/tmp/x.wav", language=None, diarize=False, word_timestamps=False,
                   on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert out.language == "und"


def test_a_requested_language_wins_over_detection(tmp_path):
    asr = _RecordingAsr({"language": "en", "segments": [{"text": "你好", "start": 0, "end": 1}]})
    pipe = real_pipeline(asr=asr, whisperx=_FakeWhisperX())
    out = pipe.run("/tmp/x.wav", language="zh", diarize=False, word_timestamps=False,
                   on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert out.language == "zh"


def test_diarization_forces_the_alignment_pass(tmp_path):
    """没有词级时间戳，assign_word_speakers 只能整段给一个说话人。

    实测：两个不同声音、min=max=2，结果只有一段、一个 SPEAKER_01。
    """
    asr = _RecordingAsr({"language": "en", "segments": [{"text": "a b", "start": 0, "end": 2}]})
    wx = _FakeWhisperX()
    pipe = real_pipeline(asr=asr, whisperx=wx, diarize=lambda audio, **kw: [{"start": 0, "end": 2}])
    pipe.run("/tmp/x.wav", language=None, diarize=True, word_timestamps=False,
             on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert wx.aligned == 1, "要分说话人就必须先做词级对齐"


def test_speaker_split_creates_one_segment_per_voice():
    from stt_hub.worker.whisperx_backend import _split_segments_by_speaker

    words = [
        {"word": " Hello", "start": 0.0, "end": 0.4, "speaker": "SPEAKER_00"},
        {"word": " there", "start": 0.4, "end": 0.9, "speaker": "SPEAKER_00"},
        {"word": " And", "start": 1.2, "end": 1.5, "speaker": "SPEAKER_01"},
        {"word": " hello", "start": 1.5, "end": 2.0, "speaker": "SPEAKER_01"},
    ]
    segments = [{"text": "Hello there And hello", "start": 0.0, "end": 2.0, "words": words}]
    out = _split_segments_by_speaker(segments)
    assert [s["speaker"] for s in out] == ["SPEAKER_00", "SPEAKER_01"]
    assert out[0]["text"] == "Hello there"
    assert out[1]["text"] == "And hello"
    assert out[0]["start"] == 0.0 and out[1]["end"] == 2.0
    assert sum(len(s["text"]) for s in out) < len("Hello there And hello") + 2


def test_speaker_split_leaves_a_uniform_segment_alone():
    from stt_hub.worker.whisperx_backend import _split_segments_by_speaker

    segments = [{"text": "hello", "start": 0, "end": 1,
                 "words": [{"word": " hello", "start": 0, "end": 1, "speaker": "SPEAKER_00"}]}]
    assert _split_segments_by_speaker(segments) == segments


def test_speaker_split_does_not_invent_boundaries_without_words():
    from stt_hub.worker.whisperx_backend import _split_segments_by_speaker

    segments = [{"text": "hello", "start": 0, "end": 1}]
    assert _split_segments_by_speaker(segments) == segments

def test_speaker_split_keeps_word_spacing_when_words_carry_none():
    """对齐后的词条目不一定带前导空格，用 "".join 会把整句连成一串。

    实测（2026-11-04）：分段后第一段成了 "Hello,thisisthefirstspeaker..."。
    """
    from stt_hub.worker.whisperx_backend import _split_segments_by_speaker

    words = [
        {"word": "Hello,", "start": 0.0, "end": 0.3, "speaker": "SPEAKER_00"},
        {"word": "this", "start": 0.3, "end": 0.5, "speaker": "SPEAKER_00"},
        {"word": "is", "start": 0.5, "end": 0.6, "speaker": "SPEAKER_00"},
        {"word": "And", "start": 1.0, "end": 1.2, "speaker": "SPEAKER_01"},
        {"word": "then", "start": 1.2, "end": 1.4, "speaker": "SPEAKER_01"},
    ]
    out = _split_segments_by_speaker([{"text": "x", "start": 0.0, "end": 1.4, "words": words}])
    assert out[0]["text"] == "Hello, this is"
    assert out[1]["text"] == "And then"


def test_speaker_split_does_not_insert_spaces_inside_chinese():
    from stt_hub.worker.whisperx_backend import _split_segments_by_speaker

    words = [
        {"word": "今天", "start": 0.0, "end": 0.3, "speaker": "SPEAKER_00"},
        {"word": "下午", "start": 0.3, "end": 0.6, "speaker": "SPEAKER_00"},
        {"word": "好", "start": 1.0, "end": 1.1, "speaker": "SPEAKER_01"},
    ]
    out = _split_segments_by_speaker([{"text": "x", "start": 0.0, "end": 1.1, "words": words}])
    assert out[0]["text"] == "今天下午"
    assert out[1]["text"] == "好"


def test_a_punctuation_only_run_is_attached_to_the_previous_segment():
    """对齐会把一个孤立的句号判给别的说话人，它不该单独成段。"""
    from stt_hub.worker.whisperx_backend import _split_segments_by_speaker

    words = [
        {"word": "plan", "start": 0.0, "end": 0.5, "speaker": "SPEAKER_01"},
        {"word": ".", "start": 0.9, "end": 1.0, "speaker": "SPEAKER_00"},
        {"word": "And", "start": 1.1, "end": 1.3, "speaker": "SPEAKER_00"},
    ]
    out = _split_segments_by_speaker([{"text": "x", "start": 0.0, "end": 1.3, "words": words}])
    assert [s["text"] for s in out] == ["plan.", "And"]
    assert [s["speaker"] for s in out] == ["SPEAKER_01", "SPEAKER_00"]

def test_diarization_turns_reads_both_shapes():
    from stt_hub.worker.whisperx_backend import _diarization_turns

    assert _diarization_turns({(0.0, 1.0): "SPEAKER_00", (1.0, 2.0): "SPEAKER_01"}) == [
        (0.0, 1.0, "SPEAKER_00"),
        (1.0, 2.0, "SPEAKER_01"),
    ]
    assert _diarization_turns(None) == []
    assert _diarization_turns({"nonsense": 1}) == []


def test_a_segment_spanning_two_turns_is_split_by_time():
    """没有词级时间戳时，整段文本按 turn 时长比例切开。"""
    from stt_hub.worker.whisperx_backend import _split_segments_by_turns

    segments = [{"text": "Hello there and welcome back", "start": 0.0, "end": 4.0}]
    turns = [(0.0, 2.0, "SPEAKER_00"), (2.0, 4.0, "SPEAKER_01")]
    out = _split_segments_by_turns(segments, turns)
    assert [segment["speaker"] for segment in out] == ["SPEAKER_00", "SPEAKER_01"]
    assert " ".join(segment["text"] for segment in out) == "Hello there and welcome back"
    assert [segment["start"] for segment in out] == [0.0, 2.0]
    assert [segment["end"] for segment in out] == [2.0, 4.0]


def test_a_segment_inside_one_turn_is_not_split():
    from stt_hub.worker.whisperx_backend import _split_segments_by_turns

    segments = [{"text": "hello", "start": 0.0, "end": 1.0}]
    assert _split_segments_by_turns(segments, [(0.0, 3.0, "SPEAKER_00")]) == segments
    assert _split_segments_by_turns(segments, []) == segments


def test_no_alignment_model_for_the_detected_language_means_no_alignment():
    """英文音频配中文对齐模型会把每个字母当一个词（实测："H e l l o"）。

    所以只有配置里真有这个语言的模型时才为 diarize 做对齐。
    """
    asr = _RecordingAsr({"language": "en", "segments": [{"text": "hello", "start": 0, "end": 1}]})
    wx = _FakeWhisperX()
    cfg = config(alignment_models=(("zh", "chinese-model"),))
    pipe = real_pipeline(asr=asr, whisperx=wx, diarize=lambda audio, **kw: [], cfg=cfg)
    pipe._align = None  # 生产路径：模型在 run 里按语言现加载
    pipe._align_metadata = None
    pipe.run("/tmp/x.wav", language=None, diarize=True, word_timestamps=False,
             on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert wx.aligned == 0, "没有 en 的对齐模型就不要对齐"

def test_a_model_loaded_for_another_language_is_not_reused():
    """预加载的是 zh 模型，英文音频绝不能用它对齐（会切成一个个字母）。"""
    asr = _RecordingAsr({"language": "en", "segments": [{"text": "hello there", "start": 0, "end": 2}]})
    wx = _FakeWhisperX()
    turns = [(0.0, 1.0, "SPEAKER_00"), (1.0, 2.0, "SPEAKER_01")]
    pipe = real_pipeline(asr=asr, whisperx=wx, diarize=lambda audio, **kw: turns,
                         cfg=config(alignment_models=(("zh", "zh-model"),)), align_language="zh")
    out = pipe.run("/tmp/x.wav", language=None, diarize=True, word_timestamps=False,
                   on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert wx.aligned == 0, "语言不匹配时不许复用 zh 对齐模型"
    assert [segment["speaker"] for segment in out.segments] == ["SPEAKER_00", "SPEAKER_01"]


def test_a_model_loaded_for_the_same_language_is_reused():
    asr = _RecordingAsr({"language": "zh", "segments": [
        {"text": "今天 下午", "start": 0, "end": 2,
         "words": [{"word": "今天", "start": 0, "end": 1, "speaker": "SPEAKER_00"},
                   {"word": "下午", "start": 1, "end": 2, "speaker": "SPEAKER_01"}]}]})
    wx = _FakeWhisperX()
    pipe = real_pipeline(asr=asr, whisperx=wx, diarize=lambda audio, **kw: [], align_language="zh")
    out = pipe.run("/tmp/x.wav", language=None, diarize=True, word_timestamps=False,
                   on_stage=lambda *_: None, on_progress=lambda *_: None, cancel=lambda: False)
    assert wx.aligned == 1, "语言对得上就用缓存模型，省一次加载"
    assert [segment["speaker"] for segment in out.segments] == ["SPEAKER_00", "SPEAKER_01"]

class _FakeDiarizationFrame:
    """whisperx 3.x 的 DiarizationPipeline 返回 DataFrame，不是 Annotation。"""

    def __init__(self, rows):
        self._rows = rows

    def iterrows(self):
        for index, row in enumerate(self._rows):
            yield index, row


def test_diarization_turns_reads_the_dataframe_shape():
    from stt_hub.worker.whisperx_backend import _diarization_turns

    frame = _FakeDiarizationFrame([
        {"start": 0.0, "end": 1.0, "speaker": "SPEAKER_00"},
        {"start": 1.0, "end": 2.0, "speaker": "SPEAKER_01"},
    ])
    assert _diarization_turns(frame) == [(0.0, 1.0, "SPEAKER_00"), (1.0, 2.0, "SPEAKER_01")]
