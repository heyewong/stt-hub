"""Optional Windows Tray/Menu Bar client for the Worker Agent (J11).

This module is deliberately a thin UI client.  The Agent remains the owner of
the Worker and its token; closing the Tray process only closes the UI.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

from stt_hub.worker.agent import LocalControlClient

__all__ = ["main"]


def _request(state_file: str, action: str) -> dict[str, Any]:
    endpoint = LocalControlClient.load_endpoint(state_file)
    return asyncio.run(LocalControlClient.request(endpoint, action))


def run_gui(state_file: str) -> int:
    """Run a small optional pystray menu; dependency is not required by Agent."""
    try:
        import pystray
        from PIL import Image, ImageDraw
    except ImportError as exc:  # pragma: no cover - depends on optional desktop extra
        raise SystemExit("Tray UI requires the optional 'tray' dependencies (pystray, Pillow)") from exc

    image = Image.new("RGB", (64, 64), "#2563eb")
    ImageDraw.Draw(image).ellipse((14, 14, 50, 50), fill="#ffffff")

    def status_text(_item: Any) -> str:
        try:
            response = _request(state_file, "status")
            status = response.get("status") or {}
            return f"Worker: {status.get('lifecycle_state', 'unknown')}"
        except Exception:
            return "Worker: unavailable"

    def action(name: str):
        def invoke(_icon: Any, _item: Any) -> None:
            try:
                _request(state_file, name)
            except Exception:
                pass

        return invoke

    def quit_ui(_icon: Any, _item: Any) -> None:
        # UI quit is intentionally not Agent stop.
        icon.stop()

    menu = pystray.Menu(
        pystray.MenuItem(status_text, None, enabled=False),
        pystray.MenuItem("Pause new jobs", action("pause")),
        pystray.MenuItem("Resume new jobs", action("resume")),
        pystray.MenuItem("Stop Worker (drain)", action("stop")),
        pystray.MenuItem("Quit UI", quit_ui),
    )
    icon = pystray.Icon("stt-hub-worker", image, "stt-hub Worker", menu)
    icon.run()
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
