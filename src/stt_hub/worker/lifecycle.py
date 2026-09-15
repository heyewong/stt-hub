"""Local Worker lifecycle state, independent from Job/attempt state.

J11 deliberately keeps this state in the Worker process.  ``accepting_load``
controls whether the pull loop asks JetStream for another delivery; it is not a
lease, retry queue, scheduler or GPU fencing mechanism.  The Server receives it
as an observation through the existing status route.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Mapping

__all__ = ["LifecycleResult", "LifecycleSnapshot", "WorkerLifecycle"]


@dataclass(frozen=True)
class LifecycleSnapshot:
    """A safe local snapshot suitable for IPC or a status file."""

    accepting_load: bool
    stop_requested: bool
    active: bool
    state: str

    def as_mapping(self) -> dict[str, Any]:
        return {
            "accepting_load": self.accepting_load,
            "stop_requested": self.stop_requested,
            "active": self.active,
            "state": self.state,
        }


@dataclass(frozen=True)
class LifecycleResult:
    """The result of a local control request."""

    accepted: bool
    action: str
    message: str
    snapshot: LifecycleSnapshot

    def as_mapping(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "action": self.action,
            "message": self.message,
            "lifecycle": self.snapshot.as_mapping(),
        }


class WorkerLifecycle:
    """Thread-safe pause/resume/drain state for one Worker process.

    Control requests normally arrive on the Agent's asyncio loop, while the
    backend executes in a thread.  A small lock keeps the state transition
    atomic without adding an asyncio dependency to the execution path.
    """

    def __init__(self, *, accepting_load: bool = True) -> None:
        self._lock = threading.RLock()
        self._accepting_load = bool(accepting_load)
        self._stop_requested = False
        self._active = False

    @property
    def accepting_load(self) -> bool:
        with self._lock:
            return self._accepting_load and not self._stop_requested

    @property
    def stop_requested(self) -> bool:
        with self._lock:
            return self._stop_requested

    @property
    def active(self) -> bool:
        with self._lock:
            return self._active

    def can_fetch(self) -> bool:
        """Whether the harness may ask JetStream for a new delivery."""
        with self._lock:
            return self._accepting_load and not self._stop_requested

    def mark_active(self) -> None:
        with self._lock:
            self._active = True

    def try_begin_delivery(self) -> bool:
        """Atomically claim a fetched delivery if new work is still allowed."""
        with self._lock:
            if not self._accepting_load or self._stop_requested:
                return False
            self._active = True
            return True

    def mark_idle(self) -> None:
        with self._lock:
            self._active = False

    def should_exit(self) -> bool:
        """Stop once no current delivery remains; never interrupt a backend."""
        with self._lock:
            return self._stop_requested and not self._active

    def snapshot(self, *, phase: str = "idle", current_command_id: str | None = None) -> LifecycleSnapshot:
        with self._lock:
            active = self._active or bool(current_command_id)
            accepting = self._accepting_load and not self._stop_requested
            if self._stop_requested:
                state = "draining" if active else "stop_requested"
            elif not accepting:
                state = "draining" if active else "paused"
            else:
                state = str(phase or "unknown")
            return LifecycleSnapshot(
                accepting_load=accepting,
                stop_requested=self._stop_requested,
                active=active,
                state=state,
            )

    def request_pause(self) -> LifecycleResult:
        with self._lock:
            if self._stop_requested:
                return LifecycleResult(False, "pause", "worker is stopping", self.snapshot())
            self._accepting_load = False
            return LifecycleResult(True, "pause", "new jobs paused", self.snapshot())

    def request_resume(self) -> LifecycleResult:
        with self._lock:
            if self._stop_requested:
                return LifecycleResult(False, "resume", "worker is stopping", self.snapshot())
            self._accepting_load = True
            return LifecycleResult(True, "resume", "new jobs accepted", self.snapshot())

    def request_stop(self) -> LifecycleResult:
        with self._lock:
            self._accepting_load = False
            self._stop_requested = True
            message = "draining current job" if self._active else "worker will stop"
            return LifecycleResult(True, "stop", message, self.snapshot())

    def control(self, action: str) -> LifecycleResult:
        """Dispatch one safe local action; unknown actions fail closed."""
        actions = {
            "pause": self.request_pause,
            "resume": self.request_resume,
            "stop": self.request_stop,
        }
        handler = actions.get(str(action))
        if handler is None:
            return LifecycleResult(False, str(action), "unsupported control action", self.snapshot())
        return handler()
