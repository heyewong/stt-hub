"""J6: the harness's backend lifecycle/observation hooks (no GPU, no broker).

The J4 harness treated the backend as a pure ``transcribe`` seam. J6 adds two
optional hooks the WhisperX adapter uses - ``load`` (the resident model set) and
``observation`` (stage + VRAM) - and the contract is that a backend *without*
them (the synthetic one) behaves exactly as before. These tests pin both halves.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, Callable, Mapping

import pytest

from stt_hub.worker.backends import (
    BackendCapabilities,
    BackendError,
    BackendRequest,
    SyntheticBackend,
)
from stt_hub.worker.config import WorkerConfig
from stt_hub.worker.harness import WorkerHarness

from .fakes import FakeConsumer, FakeDelivery, FakeInternal

COMMAND_ID = "cmd_" + "a" * 32
JOB_ID = "tr_" + "b" * 32
INCARNATION = "inc_" + "c" * 32

GPU = {"vram_free_bytes": 111, "vram_total_bytes": 222}


def command_payload(**extra: Any) -> bytes:
    body = {
        "schema": "stt.command",
        "protocol_version": "1",
        "command_id": COMMAND_ID,
        "job_id": JOB_ID,
        "source_type": "upload",
        "required_capabilities": [],
    }
    body.update(extra)
    return json.dumps(body).encode("utf-8")


def config(**overrides: Any) -> WorkerConfig:
    values: dict[str, Any] = {
        "worker_id": "w1",
        "worker_token": "placeholder-worker-token",
        "server_url": "http://127.0.0.1:1",
        "nats_url": "nats://127.0.0.1:2",
        "incarnation": INCARNATION,
        "stall_timeout_seconds": 5.0,
        "status_interval_seconds": 0.05,
        "ack_wait_seconds": 60.0,
    }
    values.update(overrides)
    return WorkerConfig(**values)


class HookBackend:
    """A backend with the optional J6 hooks, wrapping the real synthetic one."""

    name = "hook"

    def __init__(
        self,
        *,
        load_error: BackendError | None = None,
        stage: str = "transcribing",
        gpu: Mapping[str, int | None] | None = None,
        segments: int = 3,
        step_delay_seconds: float = 0.2,
    ) -> None:
        self._inner = SyntheticBackend(segments=segments, step_delay_seconds=step_delay_seconds)
        self._load_error = load_error
        self._stage = stage
        self._gpu = dict(gpu if gpu is not None else GPU)
        self.load_calls = 0
        self.observation_calls = 0

    @property
    def capabilities(self) -> BackendCapabilities:
        return self._inner.capabilities

    @property
    def requires_source(self) -> bool:
        return self._inner.requires_source

    def load(self) -> None:
        self.load_calls += 1
        if self._load_error is not None:
            raise self._load_error

    def observation(self) -> Mapping[str, Any]:
        self.observation_calls += 1
        return {"stage": self._stage, "gpu": dict(self._gpu)}

    def transcribe(
        self, request: BackendRequest, *, cancel: Callable[[], bool], progress: Callable[[float], None]
    ) -> Mapping[str, Any]:
        return self._inner.transcribe(request, cancel=cancel, progress=progress)


def build(*, internal=None, backend=None, deliveries=None, **overrides):
    consumer = FakeConsumer(deliveries)
    internal = internal or FakeInternal()
    backend = backend if backend is not None else HookBackend()
    harness = WorkerHarness(
        config=config(**overrides),
        consumer=consumer,
        internal=internal,
        backend=backend,
    )
    return harness, consumer, internal, backend


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def phases(internal: FakeInternal) -> list[str]:
    return [entry["phase"] for entry in internal.statuses]


def test_start_loads_the_backend_once_inside_the_loading_phase() -> None:
    harness, _, internal, backend = build()
    run(harness.start())
    assert phases(internal) == ["loading", "idle"]
    assert backend.load_calls == 1


def test_the_loading_and_idle_heartbeats_carry_the_gpu_observation() -> None:
    harness, _, internal, _ = build()
    run(harness.start())
    for entry in internal.statuses:
        assert entry["gpu"] == GPU


def test_an_unknown_gpu_observation_is_reported_as_unknown_not_zero() -> None:
    backend = HookBackend(gpu={"vram_free_bytes": None, "vram_total_bytes": None})
    harness, _, internal, _ = build(backend=backend)
    run(harness.start())
    assert internal.statuses[0]["gpu"] == {"vram_free_bytes": None, "vram_total_bytes": None}


def test_a_backend_without_the_optional_hooks_is_unchanged() -> None:
    harness, _, internal, _ = build(backend=SyntheticBackend())
    run(harness.start())
    assert phases(internal) == ["loading", "idle"]
    for entry in internal.statuses:
        assert "gpu" not in entry


def test_a_permanent_load_failure_reports_the_error_phase_and_raises() -> None:
    backend = HookBackend(
        load_error=BackendError("model_load_failed", "pinned stack missing", retryable=False)
    )
    harness, _, internal, _ = build(backend=backend)
    with pytest.raises(BackendError) as caught:
        run(harness.start())
    assert caught.value.error_class == "model_load_failed"
    assert phases(internal) == ["loading", "error"]
    assert internal.statuses[-1]["error_class"] == "model_load_failed"


def test_a_transient_load_failure_keeps_its_class_on_the_heartbeat() -> None:
    backend = HookBackend(load_error=BackendError("gpu_oom", "vram exhausted", retryable=True))
    harness, _, internal, _ = build(backend=backend)
    with pytest.raises(BackendError):
        run(harness.start())
    assert internal.statuses[-1]["phase"] == "error"
    assert internal.statuses[-1]["error_class"] == "gpu_oom"


def test_the_working_heartbeat_carries_gpu_and_the_local_backend_stage() -> None:
    delivery = FakeDelivery(command_id=COMMAND_ID, payload=command_payload())
    harness, _, internal, backend = build(deliveries=[delivery])
    run(harness.start())
    outcome = run(harness.run_once())
    assert outcome.acked is True
    working = [entry for entry in internal.statuses if entry["phase"] == "working"]
    assert working, "no working heartbeat was sent"
    assert all(entry["gpu"] == GPU for entry in working)
    assert harness.backend_stage == "transcribing"
    assert backend.observation_calls > 0


def test_a_broken_observation_hook_never_breaks_the_heartbeat() -> None:
    class BrokenObservation(HookBackend):
        def observation(self) -> Mapping[str, Any]:
            raise RuntimeError("probe exploded")

    harness, _, internal, _ = build(backend=BrokenObservation())
    run(harness.start())
    assert phases(internal) == ["loading", "idle"]
    assert all("gpu" not in entry for entry in internal.statuses)


def test_the_permanent_failure_sets_are_identical_across_modules():
    """J6-R1-02: the two permanent sets must not drift apart.

    J6 checked the adapter's table against each side separately, which would still
    pass if the harness and the Server disagreed with each other. This asserts the
    two sets are *the same object's contents*, so a change on one side fails here.
    """
    from stt_hub.server import internal_api
    from stt_hub.worker import harness as harness_module

    assert set(harness_module.PERMANENT_ERROR_CLASSES) == set(
        internal_api._PERMANENT_FAILURE_CLASSES
    )
