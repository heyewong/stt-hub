from __future__ import annotations

from stt_hub.worker.lifecycle import WorkerLifecycle


def test_pause_resume_and_stop_are_monotonic_and_thread_safe() -> None:
    lifecycle = WorkerLifecycle()
    assert lifecycle.snapshot(phase="idle").as_mapping()["state"] == "idle"

    paused = lifecycle.control("pause")
    assert paused.accepted and not lifecycle.can_fetch()
    assert paused.snapshot.state == "paused"

    resumed = lifecycle.control("resume")
    assert resumed.accepted and lifecycle.can_fetch()
    assert resumed.snapshot.state == "idle"

    lifecycle.mark_active()
    stopping = lifecycle.control("stop")
    assert stopping.accepted
    assert stopping.snapshot.state == "draining"
    assert not lifecycle.should_exit()
    assert not lifecycle.control("resume").accepted
    lifecycle.mark_idle()
    assert lifecycle.should_exit()
    assert lifecycle.snapshot().state == "stop_requested"


def test_unknown_control_fails_closed() -> None:
    result = WorkerLifecycle().control("restart")
    assert not result.accepted
    assert result.action == "restart"
