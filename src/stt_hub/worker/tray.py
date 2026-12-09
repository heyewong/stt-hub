"""Optional Windows Tray/Menu Bar client for the Worker Agent (J11).

This module is deliberately a thin UI client.  The Agent remains the owner of
the Worker and its token; closing the Tray process only closes the UI.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any

from stt_hub.worker.agent import LocalControlClient
from stt_hub.worker.single_instance import SingleInstanceLock

__all__ = ["main"]

#: One colour per lifecycle state. The tray has no text, so the colour is the
#: only always-visible signal; the menu's first line still carries the exact
#: state name.
_STATE_COLORS = {
    "idle": "#16a34a",
    "working": "#2563eb",
    "running": "#2563eb",
    "loading": "#f59e0b",
    "error": "#dc2626",
    "paused": "#6b7280",
    "draining": "#f97316",
    "stop_requested": "#dc2626",
    "asleep": "#9ca3af",
    "unavailable": "#9ca3af",
    "unknown": "#9ca3af",
}

#: A transient local-control failure must not make the menu and the icon
#: disagree.  Keep the last successful observation for one poll interval, but
#: never let that cache outlive the gate's own five-second state cadence.
_FALLBACK_GRACE_SECONDS = 3.0
_GATE_STALE_AFTER_SECONDS = 30.0
_IDLE_SETTLE_SECONDS = 3.0
_ACTIVE_STATES = {"working", "loading", "running"}


def _state_color(state: str) -> str:
    return _STATE_COLORS.get(str(state or "unknown"), _STATE_COLORS["unknown"])


def _hex_handle(value: Any) -> str:
    """Format a Win32 handle without sign-extending it into 0xffffffff..."""
    try:
        return hex(int(value) & 0xFFFFFFFFFFFFFFFF)
    except (TypeError, ValueError):
        return "0x0"


def _make_image(color: str) -> Any:
    """A filled status dot; Pillow stays an optional desktop dependency."""
    from PIL import Image, ImageDraw

    image = Image.new("RGBA", (64, 64), (0, 0, 0, 0))
    draw = ImageDraw.Draw(image)
    draw.ellipse((4, 4, 60, 60), fill=color)
    draw.ellipse((24, 24, 40, 40), fill="#ffffff")
    return image


def _agent_state(state_file: str) -> str:
    response = _request(state_file, "status")
    status = response.get("status") or {}
    return str(status.get("lifecycle_state") or "unknown")


def _status_state(state_file: str) -> str:
    try:
        return _agent_state(state_file)
    except Exception:
        return _sleeping_state(state_file)


def _sleeping_state(state_file: str, *, now: float | None = None) -> str:
    """Distinguish a deliberately retired Worker from a broken one.

    The gate writes ``<worker>.gate.json`` and a ``<worker>.asleep`` marker.
    When the Agent is gone, those files are the only local evidence that the
    absence is expected (idle exit) rather than a crash.

    ``waiting`` alone is not proof of sleep: it can be written while pending
    work is already present, and ``waking`` means the opposite of asleep.  Only
    an empty queue plus the marker proves the deliberate idle exit.
    """
    path = Path(state_file)
    if path.with_name(path.stem + ".paused").exists():
        return "paused"
    gate_path = path.with_name(path.stem + ".gate.json")
    try:
        document = json.loads(gate_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "asleep" if path.with_name(path.stem + ".asleep").exists() else "unavailable"
    updated_at = document.get("updated_at")
    current = time.time() if now is None else now
    if (
        isinstance(updated_at, (int, float))
        and current - float(updated_at) > _GATE_STALE_AFTER_SECONDS
    ):
        return "unavailable"
    state = str(document.get("state") or "")
    if state == "paused":
        return "paused"
    if state == "running":
        return "running"
    if state == "waking":
        return "loading"
    if state == "waiting":
        pending = document.get("pending")
        marker = path.with_name(path.stem + ".asleep").exists()
        if marker and pending == 0:
            return "asleep"
        if pending is None or (isinstance(pending, (int, float)) and pending > 0):
            return "loading"
        return "unavailable"
    return "unavailable"


class _StatusProjector:
    """One fresh status projection shared by the icon, title and menu.

    The Windows named-pipe listener accepts one local client at a time.  A
    menu read and the two-second icon poll can therefore race, and the loser
    used to fall through to ``_sleeping_state`` and display ``asleep`` while
    the icon still showed ``working``.  A short, last-known-good grace keeps
    both surfaces on the same observation without hiding a real idle exit for
    longer than the gate's own update cadence.
    """

    def __init__(
        self,
        state_file: str,
        *,
        clock: Any = time.monotonic,
        grace_seconds: float = _FALLBACK_GRACE_SECONDS,
        idle_settle_seconds: float = _IDLE_SETTLE_SECONDS,
    ) -> None:
        self._state_file = state_file
        self._clock = clock
        self._grace_seconds = grace_seconds
        self._idle_settle_seconds = idle_settle_seconds
        self._lock = threading.Lock()
        self._last_state: str | None = None
        self._last_success_at: float | None = None
        self._idle_since: float | None = None

    def read(self) -> str:
        with self._lock:
            try:
                state = _agent_state(self._state_file)
            except Exception:
                fallback = _sleeping_state(self._state_file)
                # An explicit pause marker is operator intent and outranks any
                # cached process observation.
                if fallback == "paused":
                    return fallback
                if self._last_state is not None and self._last_success_at is not None:
                    if self._clock() - self._last_success_at <= self._grace_seconds:
                        return self._last_state
                return fallback
            now = self._clock()
            self._last_success_at = now
            if state == "idle" and self._last_state in _ACTIVE_STATES:
                # Back-to-back chunks leave a sub-second idle gap.  Repainting
                # green for that gap makes a busy Worker look intermittent.
                if self._idle_since is None:
                    self._idle_since = now
                if now - self._idle_since < self._idle_settle_seconds:
                    return self._last_state
            self._idle_since = None
            self._last_state = state
            return state


def _refresh_icon(
    icon: Any,
    state_file: str,
    last_state: str | None = None,
    projector: _StatusProjector | None = None,
) -> str:
    """Query the Agent once and repaint the icon; returns the observed state.

    Repainting only when the state changes keeps the shell from receiving a
    NIM_MODIFY every two seconds for hours.
    """
    state = projector.read() if projector is not None else _status_state(state_file)
    if state == last_state:
        return state
    if not _paint_icon(icon, state):
        # Never publish a state the shell did not receive: the menu would move
        # while the icon/tooltip stayed on the previous observation.
        return last_state if last_state is not None else state
    return state


def _paint_icon(icon: Any, state: str) -> bool:
    """Repaint one icon/tooltip pair; return whether both were applied."""
    try:
        image = _make_image(_state_color(state))
        icon.icon = image
        icon.title = f"stt-hub Worker: {state}"
    except Exception:
        return False
    return True


def _mark_menu_dirty(icon: Any) -> None:
    """Ask for a menu rebuild before the next right-click.

    The Windows backend builds the popup menu once and only rebuilds it on
    ``update_menu()``.  A callable item text is therefore frozen at build
    time: the icon/tooltip can say ``working`` while the cached menu still
    says whatever the state was when the icon was created.
    """
    try:
        icon._stt_hub_menu_dirty = True
    except Exception:
        pass


def _refresh_menu_before_open(icon: Any) -> None:
    """Rebuild the cached menu on the GUI thread, never while it is open.

    Rebuilding from the watch thread would ``DestroyMenu`` a handle that
    ``TrackPopupMenuEx`` may be displaying.  Doing it inside the notify
    handler, immediately before the popup is shown, keeps the text fresh and
    only touches an unused handle.
    """
    if not getattr(icon, "_stt_hub_menu_dirty", False):
        return
    icon._stt_hub_menu_dirty = False
    try:
        icon.update_menu()
    except Exception:
        icon._stt_hub_menu_dirty = True


def _watch_once(
    icon: Any,
    state_file: str,
    last_state: list[str],
    state_lock: Any,
    projector: "_StatusProjector",
    logger: logging.Logger | None = None,
) -> str:
    """Poll, paint and publish one observation as a single critical section.

    The popup menu reads ``last_state`` from the GUI thread.  Painting the
    icon outside the lock would let a right-click observe the previous state
    while the tooltip already shows the new one.
    """
    with state_lock:
        previous = last_state[0]
        observed = _refresh_icon(icon, state_file, previous, projector)
        if observed != previous:
            last_state[0] = observed
            _mark_menu_dirty(icon)
            if logger is not None:
                logger.info("tray state changed %s -> %s", previous, observed)
        return observed


def _show_icon(
    icon: Any,
    state_file: str,
    last_state: str | None = None,
    projector: _StatusProjector | None = None,
) -> str:
    """Paint the current state, then register the icon with the shell.

    pystray only auto-shows the icon when it installs its own default setup
    callback.  Supplying a custom one opts out of that, so the icon stays
    unregistered (and ``notify()`` silently does nothing) unless ``visible``
    is set explicitly.
    """
    state = _refresh_icon(icon, state_file, last_state, projector)
    icon.visible = True
    return state


def _enable_windows_dpi_awareness() -> None:
    """Make Win32 menus crisp on high-DPI Windows sessions.

    pystray draws the menu itself.  If the process is DPI-unaware, Windows
    bitmap-stretches the whole menu at 150%/200%, which is visibly blurry.
    This must run before pystray creates a window.  Failures are non-fatal:
    older Windows versions, or a process that already declared awareness,
    simply keep their current mode.
    """

    if os.name != "nt":
        return
    try:
        import ctypes
    except Exception:  # pragma: no cover - ctypes is part of CPython
        return

    windll = getattr(ctypes, "windll", None)
    if windll is None:  # pragma: no cover - non-Windows ctypes
        return

    # Windows 10 1703+: per-monitor v2. The handle value -4 is the documented
    # DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2 constant.
    try:
        if windll.user32.SetProcessDpiAwarenessContext(ctypes.c_void_p(-4)):
            return
    except Exception:
        pass

    # Windows 8.1+: per-monitor awareness without the v2 context.
    try:
        windll.shcore.SetProcessDpiAwareness(2)
        return
    except Exception:
        pass

    # Oldest fallback: system DPI awareness.
    try:
        windll.user32.SetProcessDPIAware()
    except Exception:  # pragma: no cover - best effort only
        return


def tray_lock_path(state_file: str) -> Path:
    """The Tray's own lock; never the Agent's ``<worker>.lock``."""
    path = Path(state_file)
    return path.with_name(path.stem + ".tray.lock")


def tray_show_request_path(state_file: str) -> Path:
    """A one-shot "show yourself" note from a second launch to the live Tray."""
    path = Path(state_file)
    return path.with_name(path.stem + ".tray.show")


def tray_log_path(state_file: str) -> Path:
    """Operational log next to the Agent state file.

    The Tray is started with ``pythonw`` and may run with no console at all.
    Without a file log, an exception before the icon is registered is
    completely invisible: the process keeps running, no icon appears, and a
    second launch has nothing to talk to.
    """
    path = Path(state_file)
    return path.with_name(path.stem + ".tray.log")


def _configure_logging(state_file: str) -> logging.Logger:
    logger = logging.getLogger("stt_hub.worker.tray")
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    try:
        path = tray_log_path(state_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and path.stat().st_size > 2 * 1024 * 1024:
            path.replace(path.with_name(path.name + ".1"))
        handler = logging.FileHandler(path, encoding="utf-8")
    except OSError:
        return logger
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(threadName)s %(message)s")
    )
    logger.addHandler(handler)
    logger.propagate = False
    return logger


def request_tray_show(state_file: str) -> None:
    try:
        tray_show_request_path(state_file).touch()
    except OSError:
        pass


def consume_tray_show_request(state_file: str) -> bool:
    try:
        tray_show_request_path(state_file).unlink()
        return True
    except OSError:
        return False


def _request(state_file: str, action: str) -> dict[str, Any]:
    endpoint = LocalControlClient.load_endpoint(state_file)
    return asyncio.run(LocalControlClient.request(endpoint, action))


def run_gui(state_file: str) -> int:
    """Run a small optional pystray menu; dependency is not required by Agent."""
    logger = _configure_logging(state_file)
    lock = SingleInstanceLock(tray_lock_path(state_file))
    if not lock.acquire():
        # Logon races and repeated shortcut clicks used to leave several icons
        # in the notification area, each polling the same Agent.  A double
        # click on the shortcut must still do something visible, so ask the
        # live Tray to announce itself instead of exiting silently.
        request_tray_show(state_file)
        logger.info("tray already running; asked the live instance to announce itself")
        return 0
    try:
        return _run_gui_locked(state_file, logger)
    except BaseException:
        logger.exception("tray exited with an unhandled error")
        raise
    finally:
        lock.release()
        logger.info("tray UI stopped; the Agent keeps running")


def _run_gui_locked(state_file: str, logger: logging.Logger) -> int:
    _enable_windows_dpi_awareness()
    try:
        import pystray
        from PIL import Image, ImageDraw
    except ImportError as exc:  # pragma: no cover - depends on optional desktop extra
        raise SystemExit("Tray UI requires the optional 'tray' dependencies (pystray, Pillow)") from exc

    class _LoggedIcon(pystray.Icon):  # type: ignore[misc, valid-type]
        """Surface shell refusals and keep a real icon ID.

        The stock backend does not return the result of ``Shell_NotifyIcon``,
        so a refusal is invisible.  It also passes the identifier as ``hID``
        while the structure field is named ``uID``; ctypes ignores unknown
        keywords, so every icon ends up with the same ID of zero.  That breaks
        rectangle lookups and any shell tooling that keys icons by ID.
        """

        def _on_notify(self, wparam: Any, lparam: Any) -> Any:
            try:
                from pystray._util import win32

                right_click = lparam == win32.WM_RBUTTONUP
            except Exception:  # pragma: no cover - non-Windows backend
                right_click = False
            if right_click:
                _refresh_menu_before_open(self)
            return super()._on_notify(wparam, lparam)

        def _message(self, code: Any, flags: Any, **kwargs: Any) -> Any:
            try:
                import ctypes

                from pystray._util import win32
            except Exception:  # pragma: no cover - non-Windows backend
                return super()._message(code, flags, **kwargs)
            data = win32.NOTIFYICONDATAW(
                cbSize=ctypes.sizeof(win32.NOTIFYICONDATAW),
                hWnd=self._hwnd,
                uID=id(self) & 0xFFFFFFFF,
                uFlags=flags,
                **kwargs,
            )
            result = win32.Shell_NotifyIcon(code, data)
            added = bool(getattr(self, "_stt_hub_added", False))
            if result:
                if code == win32.NIM_ADD:
                    self._stt_hub_added = True
                elif code == win32.NIM_DELETE:
                    self._stt_hub_added = False
            elif code == win32.NIM_MODIFY and not added:
                # pystray paints the icon before it registers it, so the first
                # modify is expected to fail.  Only a modify on a live icon is
                # worth a warning.
                pass
            else:
                try:
                    error = ctypes.windll.kernel32.GetLastError()
                except Exception:  # pragma: no cover - diagnostics only
                    error = 0
                logger.warning(
                    "shell refused Shell_NotifyIcon(code=%s, flags=0x%x, "
                    "hWnd=%s, hIcon=%s, last_error=%s)",
                    code,
                    int(flags),
                    _hex_handle(getattr(self, "_hwnd", 0)),
                    _hex_handle(getattr(self, "_icon_handle", 0)),
                    error,
                )
            return result

    image = _make_image(_STATE_COLORS["loading"])
    stop_watch = threading.Event()
    last_state = ["loading"]
    state_lock = threading.RLock()
    projector = _StatusProjector(state_file)

    def status_text(_item: Any) -> str:
        # The watch thread is the single poller and painter.  Querying again
        # while the shell menu is opening makes the menu outrun the icon, and
        # Windows may defer the icon repaint until the menu closes.  The lock
        # keeps the popup's snapshot atomic with the icon/tooltip pair.
        with state_lock:
            return f"Worker: {last_state[0]}"

    def action(name: str):
        def invoke(_icon: Any, _item: Any) -> None:
            try:
                _request(state_file, name)
            except Exception:
                # The Worker may have retired on its idle threshold.  Keep
                # pause/resume meaningful by recording the operator's intent
                # where the wake gate can see it.
                path = Path(state_file)
                marker = path.with_name(path.stem + ".paused")
                try:
                    if name == "pause":
                        marker.touch()
                    elif name == "resume":
                        marker.unlink(missing_ok=True)
                except OSError:
                    pass

        return invoke

    def quit_ui(_icon: Any, _item: Any) -> None:
        # UI quit is intentionally not Agent stop.
        stop_watch.set()
        icon.stop()

    def setup(icon_to_watch: Any) -> None:
        with state_lock:
            last_state[0] = _show_icon(
                icon_to_watch, state_file, last_state[0], projector
            )
            _mark_menu_dirty(icon_to_watch)
        logger.info(
            "tray icon registered with title %r (hIcon=%s, hWnd=%s)",
            getattr(icon_to_watch, "title", ""),
            _hex_handle(getattr(icon_to_watch, "_icon_handle", 0)),
            _hex_handle(getattr(icon_to_watch, "_hwnd", 0)),
        )

        def watch() -> None:
            while not stop_watch.is_set():
                if consume_tray_show_request(state_file):
                    logger.info("second launch asked to show; notifying")
                    try:
                        icon_to_watch.notify(
                            "stt-hub Worker is already running. Look in the notification area.",
                            "stt-hub",
                        )
                    except Exception:
                        logger.exception("tray notification failed")
                _watch_once(
                    icon_to_watch,
                    state_file,
                    last_state,
                    state_lock,
                    projector,
                    logger,
                )
                stop_watch.wait(1.0)

        threading.Thread(
            target=watch, name="stt-hub-tray-status", daemon=True
        ).start()

    menu = pystray.Menu(
        pystray.MenuItem(status_text, None, enabled=False),
        pystray.MenuItem("Pause new jobs", action("pause")),
        pystray.MenuItem("Resume new jobs", action("resume")),
        pystray.MenuItem("Stop Worker (drain)", action("stop")),
        pystray.MenuItem("Quit UI", quit_ui),
    )
    # The constructor title must already carry the assumed state: ``setup``
    # skips the first paint when the Agent really is ``loading``, and a
    # state-less tooltip would then disagree with the menu.
    icon = _LoggedIcon(
        "stt-hub-worker", image, f"stt-hub Worker: {last_state[0]}", menu
    )
    icon.run(setup=setup)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="stt-hub Worker Tray/Agent client")
    parser.add_argument("endpoint", help="Agent state JSON path")
    parser.add_argument("action", nargs="?", choices=("status", "pause", "resume", "stop"))
    parser.add_argument("--gui", action="store_true", help="run the optional menu-bar UI")
    args = parser.parse_args(argv)
    if args.gui:
        return run_gui(args.endpoint)
    if not args.action:
        parser.error("action is required unless --gui is supplied")
    response = _request(args.endpoint, args.action)
    print(json.dumps(response, sort_keys=True))
    return 0 if response.get("ok") else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
