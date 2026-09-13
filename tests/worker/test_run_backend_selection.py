"""J6: the Worker entrypoint selects the configured backend, fail-closed.

``build_backend`` is the one place a deployment's ``STT_HUB_WORKER_BACKEND``
becomes a concrete object. These tests pin that an unknown name is refused, that
the WhisperX branch constructs the adapter **without loading weights** (loading
belongs to the harness's ``loading`` phase), and that a Worker model list the
adapter cannot serve is refused at start-up rather than per Job.
"""

from __future__ import annotations

import pytest

from stt_hub.worker.backends import SyntheticBackend
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.run import build_backend


def config(**overrides) -> WorkerConfig:
    values: dict = {
        "worker_id": "w1",
        "worker_token": "placeholder-worker-token",
        "server_url": "http://127.0.0.1:1",
        "nats_url": "nats://127.0.0.1:2",
    }
    values.update(overrides)
    return WorkerConfig(**values)


def test_the_synthetic_backend_is_still_the_default_shape() -> None:
    backend = build_backend(config(backend="synthetic", models=("synthetic-v1",)))
    assert isinstance(backend, SyntheticBackend)
    assert backend.capabilities.models == ("synthetic-v1",)


def test_an_unknown_backend_name_is_refused() -> None:
    with pytest.raises(ValueError):
        build_backend(config(backend="whisperx-typo"))


def test_the_whisperx_branch_constructs_the_adapter_without_loading_it(monkeypatch) -> None:
    from stt_hub.worker.whisperx_backend import WhisperXBackend

    monkeypatch.setenv("STT_HUB_WHISPERX_ASR_MODEL", "large-v3")
    monkeypatch.delenv("STT_HUB_WORKER_MODELS", raising=False)
    backend = build_backend(config(backend="whisperx"))
    assert isinstance(backend, WhisperXBackend)
    # Construction is cheap and claim-free; the harness performs the load.
    assert backend.loaded is False
    assert backend.load_calls == 0
    assert backend.capabilities.word_timestamps is False


def test_a_worker_model_list_the_adapter_cannot_serve_is_refused_at_start(monkeypatch) -> None:
    monkeypatch.setenv("STT_HUB_WHISPERX_ASR_MODEL", "large-v3")
    with pytest.raises(ValueError):
        build_backend(config(backend="whisperx", models=("some-other-model",)))


def test_a_worker_model_list_naming_the_served_model_is_accepted(monkeypatch) -> None:
    monkeypatch.setenv("STT_HUB_WHISPERX_ASR_MODEL", "large-v3")
    backend = build_backend(config(backend="whisperx", models=("whisperx-large-v3",)))
    assert "whisperx-large-v3" in backend.capabilities.models


def test_the_production_harness_wires_the_source_fetcher() -> None:
    """Without this seam a real backend never receives media bytes.

    The harness only fetches when a ``source_fetcher`` is supplied, and the
    production builder used to omit it - invisible with the synthetic backend,
    fatal for WhisperX. Construction performs no I/O (no broker connection, no
    HTTP request); the fetcher is only used inside ``run_once``.
    """
    from stt_hub.worker.run import build_harness

    harness = build_harness(config(backend="synthetic"))
    assert harness._source_fetcher is not None
    assert harness._source_fetcher == harness._internal.fetch_source
