# Mac CPU Worker: LaunchAgents + menu bar

This directory turns the manually started `mac-cpu` Worker into a per-user
background service. It does not change the Worker, Server, NATS or lane
contract; it is the same Agent, Tray and state machine used on Windows.

## What gets installed

| Item | Path / label |
|---|---|
| Worker LaunchAgent | `com.stt-hub.worker.mac-cpu` |
| Tray LaunchAgent | `com.stt-hub.worker.tray.mac-cpu` |
| Menu-bar reopen app | `~/Applications/stt-hub Tray.app` |
| Config (mode 600) | `<install-dir>/worker.env` |
| Logs | `<install-dir>/logs/worker.out.log`, `worker.err.log` |
| State | `~/.local/state/stt-hub/mac-cpu.json` |

Default install directory: `~/stt-hub-mac-worker` (the existing venv and model
cache layout). Re-running `install.sh` is idempotent and restarts both agents.

## Install

```bash
cd /Users/<user>/code/stt-hub

STT_HUB_WORKER_TOKEN="<worker-token>" \
  ./deploy/macos/install.sh \
  --server-url http://<nas-tailnet-ip>:8188 \
  --nats-url nats://<nas-tailnet-ip>:4222
```

The token is written only to `worker.env` (mode 600). The plists reference the
file via `STT_HUB_ENV_FILE`; they never contain the token itself. Without
`--server-url`/`--nats-url`/token the script refuses the first install; an
existing `worker.env` is preserved.

`install.sh` reuses the existing venv when `stt_hub`, `whisperx`, `pystray` and
`Pillow` already import. Otherwise it creates the venv and installs
`deploy/worker/requirements-whisperx-macos-arm64.txt` plus the `tray` extra.
Model caches under `~/.cache/huggingface` are never downloaded or deleted by
the installer.

### Isolated lifecycle test

`--app-dir` keeps a test install from overwriting the production
`~/Applications/stt-hub Tray.app`. The Worker/Tray labels and state files are
already keyed by `--worker-id`, so a second id is fully isolated:

```bash
./deploy/macos/install.sh --install-dir /tmp/stt-mac-test \
  --app-dir /tmp/stt-mac-test/Applications --worker-id mac-test \
  --skip-runtime --server-url http://127.0.0.1:9 --nats-url nats://127.0.0.1:9 \
  --token test
./deploy/macos/uninstall.sh --install-dir /tmp/stt-mac-test \
  --app-dir /tmp/stt-mac-test/Applications --worker-id mac-test
```

## Run and control

Both agents start at login. The Worker also restarts after a crash
(`ThrottleInterval` 10 s) but not after an intentional stop.

```bash
PY=/Users/<user>/stt-hub-mac-worker/venv/bin/python
STATE=$HOME/.local/state/stt-hub/mac-cpu.json

$PY -m stt_hub.worker.tray "$STATE" status
$PY -m stt_hub.worker.tray "$STATE" pause
$PY -m stt_hub.worker.tray "$STATE" resume
$PY -m stt_hub.worker.tray "$STATE" stop
```

The menu bar shows the same five rows as Windows: the live state, Pause, Resume,
Stop Worker (drain), Quit UI. The icon colour follows the lifecycle:
green `idle`, blue `working/running`, amber `loading`, grey `paused/asleep`,
red `error`, orange `draining`.

* **Quit UI** closes only the menu; the Worker keeps running. Double-click
  `~/Applications/stt-hub Tray.app` to reopen it. A second launch while the
  Tray is alive posts a notification instead of creating a second icon.
* **Stop Worker (drain)** finishes the current attempt and exits. Because the
  Worker exits successfully, launchd does not restart it; `pause` is the
  reversible "don't take new work" switch.

macOS hides status items when the menu bar is full; the icon then lives behind
the `»` overflow control (or is simply not shown on a notched display). That is
system behaviour, not a failed registration. `status` over the CLI always
works.

### Why the menu updates on macOS

pystray evaluates menu callables once when it builds the AppKit `NSMenu` at
startup, and AppKit has no per-right-click hook like Win32's `WM_RBUTTONUP`.
`tray.py` installs an `NSMenu` delegate whose `menuNeedsUpdate:` rewrites the
status row in place immediately before the menu opens. It does not rebuild the
menu while AppKit is displaying it. Icon and tooltip changes are marshalled to
the main run loop with `PyObjCTools.AppHelper.callAfter`.

## Verify

```bash
launchctl print "gui/$(id -u)/com.stt-hub.worker.mac-cpu" | head -20
tail -20 ~/stt-hub-mac-worker/logs/worker.err.log
```

Submit one CPU-lane job (`lane=cpu`, `diarize=true`) and confirm `completed`,
`SPEAKER_00` labels and `delivery_count=1`. The 4070 GPU lane must stay on
`stt.tasks.command`; both can be online at the same time.

## Uninstall

```bash
./deploy/macos/uninstall.sh            # remove agents, app, token, state
./deploy/macos/uninstall.sh --purge    # also remove the install directory
```

The Hugging Face cache is always kept. Without `--purge`, the venv and logs stay
for inspection.
