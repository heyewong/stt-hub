"""The Tray is a thin UI client: its menu must send the action it says.

These tests replace ``pystray``/``PIL`` with small fakes so the menu wiring can
be checked on a headless runner.  They do not replace the real Windows desktop
gate: icon visibility, ACLs and actual click delivery still need a human
session.
"""

from __future__ import annotations

import sys
import tempfile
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
        _FakeIcon.instances.append(self)

    def run(self, setup: Callable[..., Any] | None = None) -> None:
        self.ran = True

    def stop(self) -> None:
        self.stopped = True

    def notify(self, message: str, title: str) -> None:
        self.notifications.append((message, title))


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

    assert calls == ["pause", "resume", "stop"]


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
    assert calls == []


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
    assert tray._state_color("nonsense") == tray._state_color("unknown")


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
