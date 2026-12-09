"""The Tray is a thin UI client: its menu must send the action it says.

These tests replace ``pystray``/``PIL`` with small fakes so the menu wiring can
be checked on a headless runner.  They do not replace the real Windows desktop
gate: icon visibility, ACLs and actual click delivery still need a human
session.
"""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import ModuleType
from typing import Any, Callable

import pytest

from stt_hub.worker import tray
from stt_hub.worker.single_instance import SingleInstanceLock


class _FakeMenuItem:
    def __init__(self, text: Any, action: Callable[..., Any] | None, **kwargs: Any) -> None:
        self.text = text
        self.action = action
        self.enabled = kwargs.get("enabled", True)


class _FakeMenu:
    def __init__(self, *items: _FakeMenuItem) -> None:
        self.items = list(items)


class _FakeIcon:
    instances: list["_FakeIcon"] = []

    def __init__(self, name: str, image: Any, title: str, menu: _FakeMenu) -> None:
        self.name = name
        self.image = image
        self.title = title
        self.menu = menu
        self.ran = False
        self.stopped = False
        self.visible = False
        self.notifications: list[tuple[str, str]] = []
        #: pystray's Win32 backend builds the HMENU once and only rebuilds it
        #: from ``update_menu()``.  Snapshotting here reproduces that cache.
        self.update_menu_calls = 0
        self.rendered_menu_texts: list[Any] = []
        self.update_menu()
        _FakeIcon.instances.append(self)

    def run(self, setup: Callable[..., Any] | None = None) -> None:
        self.ran = True
        if setup is not None:
            setup(self)

    def stop(self) -> None:
        self.stopped = True

    def notify(self, message: str, title: str) -> None:
        self.notifications.append((message, title))

    def update_menu(self) -> None:
        self.update_menu_calls += 1
        self.rendered_menu_texts = [
            item.text(None) if callable(item.text) else item.text
            for item in self.menu.items
        ]


def _install_fakes(monkeypatch: pytest.MonkeyPatch) -> None:
    pystray = ModuleType("pystray")
    pystray.MenuItem = _FakeMenuItem  # type: ignore[attr-defined]
    pystray.Menu = _FakeMenu  # type: ignore[attr-defined]
    pystray.Icon = _FakeIcon  # type: ignore[attr-defined]

    pil = ModuleType("PIL")
    image_module = ModuleType("PIL.Image")

    class _Image:
        @staticmethod
        def new(*_args: Any, **_kwargs: Any) -> object:
            return object()

    class _Draw:
        def __init__(self, _image: Any) -> None:
            pass

        def ellipse(self, *_args: Any, **_kwargs: Any) -> None:
            pass

    draw_module = ModuleType("PIL.ImageDraw")
    image_module.Image = _Image  # type: ignore[attr-defined]
    draw_module.Draw = _Draw  # type: ignore[attr-defined]
    pil.Image = _Image  # type: ignore[attr-defined]
    pil.ImageDraw = draw_module  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "pystray", pystray)
    monkeypatch.setitem(sys.modules, "PIL", pil)
    monkeypatch.setitem(sys.modules, "PIL.Image", image_module)
    monkeypatch.setitem(sys.modules, "PIL.ImageDraw", draw_module)

    class _FakeThread:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.args = args
            self.kwargs = kwargs

        def start(self) -> None:
            pass

    monkeypatch.setattr(tray.threading, "Thread", _FakeThread)
    _FakeIcon.instances.clear()


def _run_gui(
    monkeypatch: pytest.MonkeyPatch,
    *,
    responses: dict[str, Any] | None = None,
) -> tuple[_FakeIcon, list[str]]:
    calls: list[str] = []
    table = responses or {}

    def fake_request(_state_file: str, action: str) -> dict[str, Any]:
        calls.append(action)
        value = table.get(action)
        if isinstance(value, BaseException):
            raise value
        return value if isinstance(value, dict) else {"ok": True}

    monkeypatch.setattr(tray, "_request", fake_request)
    _install_fakes(monkeypatch)
    state_file = str(Path(tempfile.mkdtemp()) / "state.json")
    assert tray.run_gui(state_file) == 0
    icon = _FakeIcon.instances[-1]
    assert icon.ran is True
    return icon, calls


def _item(icon: _FakeIcon, label: str) -> _FakeMenuItem:
    matches = [item for item in icon.menu.items if item.text == label]
    assert len(matches) == 1
    return matches[0]


def test_pause_resume_and_stop_send_their_own_action(monkeypatch: pytest.MonkeyPatch) -> None:
    icon, calls = _run_gui(monkeypatch)

    pause = _item(icon, "Pause new jobs")
    resume = _item(icon, "Resume new jobs")
    stop = _item(icon, "Stop Worker (drain)")

    assert resume.action is not pause.action
    assert resume.action is not stop.action

    pause.action(icon, pause)
    resume.action(icon, resume)
    stop.action(icon, stop)

    assert calls == ["status", "pause", "resume", "stop"]


def test_a_second_tray_exits_before_importing_the_ui(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Logon races and repeated shortcut clicks must not stack icons."""
    state_file = str(tmp_path / "state.json")
    first = SingleInstanceLock(tray.tray_lock_path(state_file))
    assert first.acquire() is True
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(tray, "_request", lambda *args: calls.append(args))
    try:
        assert tray.run_gui(state_file) == 0
    finally:
        first.release()
    assert calls == []
    assert tray.tray_show_request_path(state_file).exists()
    assert tray.consume_tray_show_request(state_file) is True
    assert tray.tray_show_request_path(state_file).exists() is False


def test_the_custom_setup_makes_the_icon_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A custom setup callback must show the icon itself.

    pystray only auto-shows when it installs its own setup; without this the
    process runs forever with no icon and every notify() is a silent no-op.
    """
    monkeypatch.setattr(
        tray,
        "_request",
        lambda *_args: {"ok": True, "status": {"lifecycle_state": "idle"}},
    )
    _install_fakes(monkeypatch)
    icon = _FakeIcon("stt-hub-worker", object(), "stt-hub Worker", _FakeMenu())

    tray._show_icon(icon, "state.json")

    assert icon.visible is True
    assert icon.title == "stt-hub Worker: idle"


def test_quit_ui_stops_the_icon_without_stopping_the_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    icon, calls = _run_gui(monkeypatch)

    _item(icon, "Quit UI").action(icon, None)

    assert icon.stopped is True
    assert calls == ["status"]


def test_status_text_reports_the_agent_lifecycle(monkeypatch: pytest.MonkeyPatch) -> None:
    icon, calls = _run_gui(
        monkeypatch,
        responses={"status": {"ok": True, "status": {"lifecycle_state": "paused"}}},
    )

    status_item = icon.menu.items[0]
    assert status_item.enabled is False
    assert callable(status_item.text)
    assert status_item.text(None) == "Worker: paused"
    assert calls == ["status"]


def test_status_text_fails_soft_when_the_agent_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    icon, _ = _run_gui(
        monkeypatch,
        responses={"status": OSError("agent is not running")},
    )

    assert icon.menu.items[0].text(None) == "Worker: unavailable"


def test_state_colors_distinguish_the_lifecycle() -> None:
    assert tray._state_color("idle") != tray._state_color("working")
    assert tray._state_color("paused") != tray._state_color("idle")
    assert tray._state_color("loading") != tray._state_color("idle")
    assert tray._state_color("running") != tray._state_color("idle")
    assert tray._state_color("nonsense") == tray._state_color("unknown")


def _write_gate(
    root: Path,
    state: str,
    pending: int | None,
    *,
    marker: bool = False,
    updated_at: float | None = None,
) -> str:
    state_file = root / "w1.json"
    state_file.write_text("{}", encoding="utf-8")
    (root / "w1.gate.json").write_text(
        json.dumps(
            {
                "state": state,
                "pending": pending,
                "updated_at": time.time() if updated_at is None else updated_at,
            }
        ),
        encoding="utf-8",
    )
    marker_path = root / "w1.asleep"
    if marker:
        marker_path.touch()
    else:
        marker_path.unlink(missing_ok=True)
    return str(state_file)


def test_gate_fallback_never_calls_waking_as_asleep(tmp_path: Path) -> None:
    state_file = _write_gate(tmp_path, "waking", 5)

    assert tray._sleeping_state(state_file) == "loading"


def test_gate_fallback_requires_an_empty_queue_and_the_asleep_marker(
    tmp_path: Path,
) -> None:
    assert (
        tray._sleeping_state(_write_gate(tmp_path, "waiting", 5, marker=True))
        == "loading"
    )
    assert tray._sleeping_state(_write_gate(tmp_path, "waiting", 0)) == "unavailable"
    assert (
        tray._sleeping_state(_write_gate(tmp_path, "waiting", 0, marker=True))
        == "asleep"
    )


def test_gate_fallback_reports_a_live_worker_as_running(tmp_path: Path) -> None:
    assert tray._sleeping_state(_write_gate(tmp_path, "running", None)) == "running"


def test_gate_fallback_ignores_a_stale_gate_document(tmp_path: Path) -> None:
    state_file = _write_gate(
        tmp_path,
        "running",
        None,
        updated_at=time.time() - tray._GATE_STALE_AFTER_SECONDS - 1,
    )

    assert tray._sleeping_state(state_file) == "unavailable"


def test_icon_and_menu_render_the_same_projector_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        tray,
        "_request",
        lambda *_args: {"ok": True, "status": {"lifecycle_state": "working"}},
    )
    _install_fakes(monkeypatch)

    class _Icon:
        icon: Any = None
        title = ""

    projector = tray._StatusProjector("state.json")
    icon = _Icon()
    assert tray._refresh_icon(icon, "state.json", "loading", projector) == "working"
    assert icon.title == "stt-hub Worker: working"
    assert f"Worker: {projector.read()}" == "Worker: working"


def test_opening_the_menu_does_not_query_or_repaint_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    icon, calls = _run_gui(
        monkeypatch,
        responses={"status": {"ok": True, "status": {"lifecycle_state": "working"}}},
    )

    assert icon.title == "stt-hub Worker: working"
    assert icon.menu.items[0].text(None) == "Worker: working"
    assert icon.title == "stt-hub Worker: working"
    assert calls == ["status"]


def test_the_cached_popup_menu_is_rebuilt_before_it_opens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A callable menu text is frozen when pystray builds the HMENU.

    The icon was created while the tray still assumed ``loading``; the first
    paint already moved the tooltip to ``working``.  Without an explicit
    rebuild the popup would keep saying ``Worker: loading`` forever.
    """
    icon, _ = _run_gui(
        monkeypatch,
        responses={"status": {"ok": True, "status": {"lifecycle_state": "working"}}},
    )

    assert icon.rendered_menu_texts[0] == "Worker: loading"

    tray._refresh_menu_before_open(icon)

    assert icon.rendered_menu_texts[0] == "Worker: working"
    assert icon.update_menu_calls == 2

    # An unchanged state must not rebuild the menu on every right-click.
    tray._refresh_menu_before_open(icon)
    assert icon.update_menu_calls == 2


def test_a_worker_that_starts_loading_still_has_a_state_in_the_tooltip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No repaint happens when the first observation equals ``loading``."""
    icon, _ = _run_gui(
        monkeypatch,
        responses={"status": {"ok": True, "status": {"lifecycle_state": "loading"}}},
    )

    assert icon.title == "stt-hub Worker: loading"
    tray._refresh_menu_before_open(icon)
    assert icon.rendered_menu_texts[0] == "Worker: loading"


def test_a_state_change_moves_tooltip_menu_and_marker_together(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    responses: list[Any] = [
        {"ok": True, "status": {"lifecycle_state": "paused"}},
    ]

    def fake_request(_state_file: str, _action: str) -> dict[str, Any]:
        return responses.pop(0)

    monkeypatch.setattr(tray, "_request", fake_request)
    _install_fakes(monkeypatch)

    last_state = ["working"]
    menu = _FakeMenu(
        _FakeMenuItem(lambda _item: f"Worker: {last_state[0]}", None, enabled=False)
    )
    icon = _FakeIcon("stt-hub-worker", object(), "stt-hub Worker", menu)
    projector = tray._StatusProjector("state.json")

    observed = tray._watch_once(
        icon, "state.json", last_state, threading.RLock(), projector
    )

    assert observed == "paused"
    assert last_state == ["paused"]
    assert icon.title == "stt-hub Worker: paused"
    assert getattr(icon, "_stt_hub_menu_dirty") is True

    tray._refresh_menu_before_open(icon)
    assert icon.rendered_menu_texts == ["Worker: paused"]


_TRAY_STATES = [
    "idle",
    "working",
    "running",
    "loading",
    "error",
    "paused",
    "draining",
    "stop_requested",
    "asleep",
    "unavailable",
    "unknown",
]


@pytest.mark.parametrize("state", _TRAY_STATES)
def test_every_state_paints_the_same_state_on_all_three_surfaces(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Colour, tooltip and popup text must be three views of one value."""
    colours: list[str] = []

    def fake_image(colour: str) -> object:
        colours.append(colour)
        return object()

    monkeypatch.setattr(tray, "_make_image", fake_image)
    monkeypatch.setattr(
        tray,
        "_request",
        lambda *_args: {"ok": True, "status": {"lifecycle_state": state}},
    )
    _install_fakes(monkeypatch)

    last_state = ["initial"]
    menu = _FakeMenu(
        _FakeMenuItem(lambda _item: f"Worker: {last_state[0]}", None, enabled=False)
    )
    icon = _FakeIcon("stt-hub-worker", object(), "stt-hub Worker", menu)

    tray._watch_once(
        icon,
        "state.json",
        last_state,
        threading.RLock(),
        tray._StatusProjector("state.json"),
    )

    assert last_state == [state]
    assert icon.title == f"stt-hub Worker: {state}"
    assert colours == [tray._state_color(state)]

    tray._refresh_menu_before_open(icon)
    assert icon.rendered_menu_texts == [f"Worker: {state}"]


def test_every_worker_phase_has_an_explicit_colour() -> None:
    from stt_hub.worker.harness import WORKER_PHASES

    covered = WORKER_PHASES | {
        "running",
        "paused",
        "draining",
        "stop_requested",
        "asleep",
        "unavailable",
    }
    missing = sorted(state for state in covered if state not in tray._STATE_COLORS)

    assert missing == []
    assert tray._state_color("error") != tray._state_color("unknown")


def test_a_full_transition_sequence_keeps_the_surfaces_in_sync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    states = ["idle", "working", "paused", "working", "draining", "stop_requested", "asleep"]
    responses: list[Any] = [
        {"ok": True, "status": {"lifecycle_state": state}} for state in states
    ]

    def fake_request(_state_file: str, _action: str) -> dict[str, Any]:
        return responses.pop(0)

    monkeypatch.setattr(tray, "_request", fake_request)
    _install_fakes(monkeypatch)

    last_state = ["loading"]
    menu = _FakeMenu(
        _FakeMenuItem(lambda _item: f"Worker: {last_state[0]}", None, enabled=False)
    )
    icon = _FakeIcon("stt-hub-worker", object(), "stt-hub Worker", menu)
    projector = tray._StatusProjector("state.json")

    for expected in states:
        tray._watch_once(
            icon, "state.json", last_state, threading.RLock(), projector
        )

        assert last_state == [expected]
        assert icon.title == f"stt-hub Worker: {expected}"
        tray._refresh_menu_before_open(icon)
        assert icon.rendered_menu_texts == [f"Worker: {expected}"]


def test_a_failed_repaint_does_not_publish_the_new_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        tray,
        "_request",
        lambda *_args: {"ok": True, "status": {"lifecycle_state": "working"}},
    )
    monkeypatch.setattr(
        tray,
        "_make_image",
        lambda _colour: (_ for _ in ()).throw(RuntimeError("no image")),
    )
    _install_fakes(monkeypatch)

    last_state = ["idle"]
    icon = _FakeIcon(
        "stt-hub-worker",
        object(),
        "stt-hub Worker: idle",
        _FakeMenu(_FakeMenuItem(lambda _item: f"Worker: {last_state[0]}", None)),
    )

    observed = tray._watch_once(
        icon,
        "state.json",
        last_state,
        threading.RLock(),
        tray._StatusProjector("state.json"),
    )

    assert observed == "idle"
    assert last_state == ["idle"]
    assert icon.title == "stt-hub Worker: idle"


def test_a_short_idle_gap_does_not_flash_green(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [0.0]
    responses: list[Any] = [
        {"ok": True, "status": {"lifecycle_state": "working"}},
        {"ok": True, "status": {"lifecycle_state": "idle"}},
        {"ok": True, "status": {"lifecycle_state": "idle"}},
        {"ok": True, "status": {"lifecycle_state": "idle"}},
        {"ok": True, "status": {"lifecycle_state": "working"}},
    ]

    def fake_request(_state_file: str, _action: str) -> dict[str, Any]:
        return responses.pop(0)

    monkeypatch.setattr(tray, "_request", fake_request)
    projector = tray._StatusProjector("state.json", clock=lambda: now[0])

    assert projector.read() == "working"
    now[0] = 1.0
    assert projector.read() == "working"
    now[0] = 3.0
    assert projector.read() == "working"
    now[0] = 4.1
    assert projector.read() == "idle"
    now[0] = 5.0
    assert projector.read() == "working"


def test_a_transient_status_failure_keeps_the_last_projection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_file = _write_gate(tmp_path, "waiting", 0, marker=True)
    responses: list[Any] = [
        {"ok": True, "status": {"lifecycle_state": "working"}},
        OSError("named pipe is busy"),
    ]

    def fake_request(_state_file: str, _action: str) -> dict[str, Any]:
        value = responses.pop(0)
        if isinstance(value, BaseException):
            raise value
        return value

    monkeypatch.setattr(tray, "_request", fake_request)
    projector = tray._StatusProjector(state_file)

    assert projector.read() == "working"
    assert projector.read() == "working"


def test_the_cached_projection_yields_to_idle_exit_after_its_grace(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_file = _write_gate(tmp_path, "waiting", 0, marker=True)
    now = [0.0]
    responses: list[Any] = [
        {"ok": True, "status": {"lifecycle_state": "working"}},
        OSError("agent is gone"),
        OSError("agent is gone"),
    ]

    def fake_request(_state_file: str, _action: str) -> dict[str, Any]:
        value = responses.pop(0)
        if isinstance(value, BaseException):
            raise value
        return value

    monkeypatch.setattr(tray, "_request", fake_request)
    projector = tray._StatusProjector(state_file, clock=lambda: now[0])

    assert projector.read() == "working"
    now[0] = tray._FALLBACK_GRACE_SECONDS
    assert projector.read() == "working"
    now[0] = tray._FALLBACK_GRACE_SECONDS + 0.1
    assert projector.read() == "asleep"


def test_an_explicit_pause_overrides_the_cached_projection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_file = _write_gate(tmp_path, "running", None)
    responses: list[Any] = [
        {"ok": True, "status": {"lifecycle_state": "working"}},
        OSError("agent is gone"),
    ]

    def fake_request(_state_file: str, _action: str) -> dict[str, Any]:
        value = responses.pop(0)
        if isinstance(value, BaseException):
            raise value
        return value

    monkeypatch.setattr(tray, "_request", fake_request)
    projector = tray._StatusProjector(state_file)
    assert projector.read() == "working"
    (tmp_path / "w1.paused").touch()

    assert projector.read() == "paused"


def test_refresh_icon_repaints_from_the_agent_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        tray,
        "_request",
        lambda *_args: {"ok": True, "status": {"lifecycle_state": "working"}},
    )
    _install_fakes(monkeypatch)

    class _Icon:
        icon: Any = None
        title = ""

    icon = _Icon()
    assert tray._refresh_icon(icon, "state.json") == "working"
    assert icon.icon is not None
    assert icon.title == "stt-hub Worker: working"


def test_a_control_error_does_not_escape_the_menu_callback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    icon, _ = _run_gui(
        monkeypatch,
        responses={"pause": OSError("agent is not running")},
    )

    _item(icon, "Pause new jobs").action(icon, None)


class _FakeFunction:
    def __init__(self, result: Any = True, error: BaseException | None = None) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[Any, ...]] = []

    def __call__(self, *args: Any) -> Any:
        self.calls.append(args)
        if self.error is not None:
            raise self.error
        return self.result


class _FakeWindll:
    def __init__(
        self,
        *,
        context: _FakeFunction | None = None,
        shcore: _FakeFunction | None = None,
        legacy: _FakeFunction | None = None,
    ) -> None:
        self.user32 = ModuleType("fake_user32")
        self.user32.SetProcessDpiAwarenessContext = context or _FakeFunction()  # type: ignore[attr-defined]
        self.user32.SetProcessDPIAware = legacy or _FakeFunction()  # type: ignore[attr-defined]
        self.shcore = ModuleType("fake_shcore")
        self.shcore.SetProcessDpiAwareness = shcore or _FakeFunction()  # type: ignore[attr-defined]


def _install_ctypes(monkeypatch: pytest.MonkeyPatch, windll: _FakeWindll) -> ModuleType:
    ctypes = ModuleType("ctypes")
    ctypes.windll = windll  # type: ignore[attr-defined]
    ctypes.c_void_p = lambda value: ("c_void_p", value)  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "ctypes", ctypes)
    return ctypes


def test_dpi_awareness_is_a_noop_away_from_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    windll = _FakeWindll()
    _install_ctypes(monkeypatch, windll)
    monkeypatch.setattr(tray.os, "name", "posix")

    tray._enable_windows_dpi_awareness()

    assert windll.user32.SetProcessDpiAwarenessContext.calls == []  # type: ignore[attr-defined]


def test_dpi_awareness_prefers_per_monitor_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    windll = _FakeWindll()
    _install_ctypes(monkeypatch, windll)
    monkeypatch.setattr(tray.os, "name", "nt")

    tray._enable_windows_dpi_awareness()

    assert windll.user32.SetProcessDpiAwarenessContext.calls == [(("c_void_p", -4),)]  # type: ignore[attr-defined]
    assert windll.shcore.SetProcessDpiAwareness.calls == []  # type: ignore[attr-defined]
    assert windll.user32.SetProcessDPIAware.calls == []  # type: ignore[attr-defined]


def test_dpi_awareness_falls_back_to_shcore(monkeypatch: pytest.MonkeyPatch) -> None:
    windll = _FakeWindll(context=_FakeFunction(result=False))
    _install_ctypes(monkeypatch, windll)
    monkeypatch.setattr(tray.os, "name", "nt")

    tray._enable_windows_dpi_awareness()

    assert windll.shcore.SetProcessDpiAwareness.calls == [(2,)]  # type: ignore[attr-defined]
    assert windll.user32.SetProcessDPIAware.calls == []  # type: ignore[attr-defined]


def test_dpi_awareness_uses_legacy_fallback_after_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    windll = _FakeWindll(
        context=_FakeFunction(error=AttributeError("missing")),
        shcore=_FakeFunction(error=OSError("unavailable")),
    )
    _install_ctypes(monkeypatch, windll)
    monkeypatch.setattr(tray.os, "name", "nt")

    tray._enable_windows_dpi_awareness()

    assert windll.user32.SetProcessDPIAware.calls == [()]  # type: ignore[attr-defined]


def test_dpi_awareness_never_raises_when_every_api_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    windll = _FakeWindll(
        context=_FakeFunction(error=AttributeError("missing")),
        shcore=_FakeFunction(error=AttributeError("missing")),
        legacy=_FakeFunction(error=AttributeError("missing")),
    )
    _install_ctypes(monkeypatch, windll)
    monkeypatch.setattr(tray.os, "name", "nt")

    tray._enable_windows_dpi_awareness()


def test_darwin_backend_is_detected_through_the_mro() -> None:
    """The Windows subclass lives here; only its AppKit base marks the platform."""

    class _DarwinIcon:
        pass

    _DarwinIcon.__module__ = "pystray._darwin"

    class _Logged(_DarwinIcon):
        pass

    class _Win32Icon:
        pass

    _Win32Icon.__module__ = "pystray._win32"

    assert tray._darwin_backend(_Logged())
    assert not tray._darwin_backend(_Win32Icon())


def test_the_darwin_menu_delegate_updates_the_status_row_in_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AppKit evaluates menu text once; the delegate must refresh row zero."""

    class _NSObject:
        @classmethod
        def alloc(cls) -> "_NSObject":
            return cls()

        def init(self) -> "_NSObject":
            return self

    foundation = ModuleType("Foundation")
    foundation.NSObject = _NSObject  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "Foundation", foundation)

    class _Item:
        def __init__(self) -> None:
            self.title: str | None = None

        def setTitle_(self, title: str) -> None:
            self.title = title

    class _Menu:
        def __init__(self) -> None:
            self.item = _Item()
            self.delegate: Any = None

        def itemAtIndex_(self, index: int) -> _Item | None:
            return self.item if index == 0 else None

        def setDelegate_(self, delegate: Any) -> None:
            self.delegate = delegate

    class _StatusItem:
        def __init__(self) -> None:
            self._menu = _Menu()

        def menu(self) -> _Menu:
            return self._menu

    class _Icon:
        def __init__(self) -> None:
            self._status_item = _StatusItem()

    icon = _Icon()
    last_state = ["loading"]
    lock = threading.RLock()
    assert tray._install_darwin_menu_refresh(icon, last_state, lock)

    last_state[0] = "working"
    icon._status_item._menu.delegate.menuNeedsUpdate_(icon._status_item._menu)
    assert icon._status_item._menu.item.title == "Worker: working"

    # Installing twice must not replace (or leak) the delegate.
    delegate = icon._status_item._menu.delegate
    assert tray._install_darwin_menu_refresh(icon, last_state, lock)
    assert icon._status_item._menu.delegate is delegate

    # pystray replaces the NSMenu after every menu action; the delegate must
    # follow it to the new menu instead of staying on the detached one.
    replacement = _Menu()
    icon._status_item._menu = replacement
    assert tray._install_darwin_menu_refresh(icon, last_state, lock)
    assert replacement.delegate is not None
    assert replacement.delegate is not delegate


def test_the_darwin_menu_delegate_fails_soft_without_pyobjc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "Foundation", None)
    assert not tray._install_darwin_menu_refresh(object(), ["idle"], threading.RLock())


def test_status_before_the_worker_publishes_state_is_a_json_error(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A fresh install must not answer `status` with a traceback."""
    code = tray.main([str(tmp_path / "mac-cpu.json"), "status"])
    payload = json.loads(capsys.readouterr().out)
    assert code == 1
    assert payload["ok"] is False
    assert payload["error"]["code"] == "FileNotFoundError"
