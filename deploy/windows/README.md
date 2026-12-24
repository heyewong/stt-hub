# Windows Worker installer draft

Status: draft. The clean-machine gate is still pending.

## Why Desktop mode is the default

The Tray connects to the Worker Agent over a per-user Windows named pipe. The
existing production service runs as `LocalSystem`, so its pipe belongs to the
SYSTEM account and is not reachable from the interactive user's Tray. Desktop
mode runs the Agent as the logged-on user and starts it from the user's Startup
folder. That matches the Agent/Tray ownership in ADR-0004.

`Service` mode remains available for a headless Worker. It deliberately does
not create a Tray shortcut. A future service-plus-Tray shape needs either a
user-account service or an explicit pipe ACL contract; neither is assumed here.

## Install

Requirements:

- Windows 10/11 x64;
- NVIDIA driver with `nvidia-smi.exe`;
- Python 3.11 x64 (the runtime measured by the 2026-12-05 TTL run and the
  current production service);
- `ffmpeg.exe` on `PATH`, or `-FfmpegDir`;
- at least 20 GB free for the venv and model cache.

### From a bundle

Build the distribution bundle from a source checkout:

```powershell
python scripts\build_windows_bundle.py
```

If the build host cannot reach the package index, build or obtain the wheel
separately and pass `--wheel`:

```powershell
python scripts\build_windows_bundle.py --wheel C:\build\stt_hub-0.1.0a1-py3-none-any.whl
```

If setuptools and wheel are already installed locally, `--no-build-isolation`
lets the wheel build avoid downloading build dependencies.

The output is `dist\stt-hub-worker-<version>.zip`. It contains `install.ps1`,
`uninstall.ps1`, `lifecycle.ps1`, the WinSW template, the `stt-hub` wheel, the
pinned Worker requirements, the Python 3.11 full lock, `bundle.json`, `VERSION`,
`LICENSE`, `README.md` and `SHA256SUMS`. It does not contain a Python runtime,
model weights, credentials, databases or logs.

Extract the zip and run `.\install.ps1` from the extracted folder. The
installer automatically uses `payload\*.whl` and
`payload\requirements-whisperx.txt`, so a source checkout is not required.
The bundle install guide is `INSTALL-BUNDLE.md` in this directory.

### Local wheelhouse for torch/CUDA

The CUDA torch wheel is about 2.5 GB and is the most common download failure.
If a verified wheel is already available locally, pass its directory:

```powershell
.\install.ps1 -Wheelhouse D:\wheels `
  -WorkerId w1 -ServerUrl http://<nas-tailnet-ip>:8188 -NatsUrl nats://<nas-tailnet-ip>:4222
```

The installer preinstalls every `*.whl` in that directory with `--no-deps`,
then installs the remaining locked dependencies from the normal index. A
wheelhouse entry must match the Python 3.11 / Windows x64 / CUDA 12.4 lock;
the installer does not verify that compatibility for you.

### From a source checkout

Desktop mode, from a source checkout:

```powershell
.\deploy\windows\install.ps1 `
  -WorkerId w1 `
  -ServerUrl http://<nas-tailnet-ip>:8188 `
  -NatsUrl nats://<nas-tailnet-ip>:4222
```

The installer prompts for the Worker token. It creates:

- `%LOCALAPPDATA%\stt-hub\venv`;
- `%LOCALAPPDATA%\stt-hub\worker.env` with an ACL for the current user
  (`Service` mode also grants SYSTEM read-only);
- `%LOCALAPPDATA%\stt-hub\run-worker.cmd`;
- Startup shortcut `stt-hub Tray.lnk`;
- Startup `stt-hub Worker.lnk` when `-IdleExitSeconds = 0`, or the
  `stt-hub Gate` scheduled task when `-IdleExitSeconds > 0`;
- a desktop `stt-hub Tray.lnk`, so Quit UI can be undone by double-clicking
  instead of signing out. Pass `-NoDesktopShortcut` to skip it.

The Tray shortcut points at
`%LOCALAPPDATA%\stt-hub\<worker-id>.json`, which is where `WorkerAgent` writes
its discovery file regardless of the install directory.

### Model cache and offline behaviour

The default is offline model use: `LOCAL_FILES_ONLY=true`,
`HF_HUB_OFFLINE=1` and `TRANSFORMERS_OFFLINE=1`. The installer writes
`HF_HOME`, `HF_HUB_OFFLINE` and `TRANSFORMERS_OFFLINE` into both the Desktop
launcher and the Service `<env>` block, so the Worker resolves the same cache
under either mode. The cache defaults to `%LOCALAPPDATA%\stt-hub\models`; use
`-CacheDir` to point at an existing Hugging Face cache.

`-AllowModelDownload` flips those three settings to `0`/`false` and
`LOCAL_FILES_ONLY=false`. Use it only for a machine that is allowed to download
models. `ExtraEnv` rejects `HF_HOME`, `HF_HUB_OFFLINE`,
`TRANSFORMERS_OFFLINE` and `PATH`; set them with `-CacheDir`,
`-AllowModelDownload` or `-ServiceEnv` instead.

Desktop mode appends Worker output to `logs\worker.log` and rotates it to
`logs\worker.1.log` when it exceeds 10 MB. Service mode leaves stdout to WinSW's
own rolling log.

Sign out and back in, or start the Tray shortcut and the `stt-hub Gate`
scheduled task manually.

### Tray status colours

The icon is a filled dot whose colour follows the Agent's
`lifecycle_state`:

| State | Colour | Meaning |
| --- | --- | --- |
| `idle` | green | loaded, waiting for a Job |
| `working` | blue | executing a delivery |
| `loading` | orange | model load / startup |
| `paused` | grey | not accepting new Jobs |
| `asleep` | light grey | process exited after the idle threshold |
| `stop_requested` | red | draining and will exit |
| `unavailable` | light grey | no Agent and no gate evidence |

Right-click opens the status line plus Pause / Resume / Stop Worker (drain) /
Quit UI. Quit UI only closes the Tray; the Worker keeps running. Only one Tray
instance can run per Worker: a second launch exits immediately, so repeated
shortcut clicks do not stack icons.

### GPU idle exit (optional)

`-IdleExitSeconds N` makes the Worker exit after `N` seconds with no active
delivery and no pause/stop request. A separate gate process polls the JetStream
consumer and starts `run-worker.cmd` when `num_pending > 0` and no Worker holds
the single-instance lock. The default is `0` (disabled).

```powershell
.\install.ps1 -IdleExitSeconds 900 -GateIntervalSeconds 5 ...
```

When enabled, Desktop mode does not create a Startup `stt-hub Worker.lnk`: the
gate owns starting the Worker, so login does not eagerly load a 5 GiB model.
The gate runs as the `stt-hub Gate` scheduled task, not a Startup shortcut: it
starts at logon and the task repeats every five
minutes with `IgnoreNew`, so a gate that dies mid-session is back within five
minutes while a healthy one is left alone. The gate also holds its own
`<worker>.gate.lock`, which keeps duplicates out even if the task and a manual
start race.

The gate writes `logs\gate.log` and the state files `<worker>.gate.json`,
`<worker>.asleep`, `<worker>.gate.lock` and `<worker>.lock` under
`%LOCALAPPDATA%\stt-hub`. While the Worker is asleep, Tray Pause writes
`<worker>.paused`; the gate will not wake until Resume removes it.

The Worker now establishes its own `logs\worker.log` before importing the heavy
stack and carries `booting`/`loading` in its heartbeat. If that heartbeat stops
moving for `STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS` (default 180 s) while the
Worker has not reached `idle`/`working`, the gate logs `watchdog_killed`,
terminates the process tree and starts it again. `logs\worker-launcher.log`
captures interpreter-level output (DLL/import failures, stderr) that occurs
before Python logging exists.

Service mode with `-IdleExitSeconds > 0` is refused in this release: a clean
service stop has no process left to run the gate, and the separate gate service
is not wired yet.

Service mode (headless, requires an elevated shell and a pinned `WinSW.exe`):

```powershell
.\deploy\windows\install.ps1 -Mode Service -WinswPath C:\tools\WinSW.exe `
  -WorkerId w1 -ServerUrl http://<nas-tailnet-ip>:8188 -NatsUrl nats://<nas-tailnet-ip>:4222
```

Service mode launches the venv `python.exe` directly (`-m stt_hub.worker.boot`)
instead of going through `cmd.exe`/`run-worker.cmd`. The Agent variables are
written as WinSW `<env>` entries so `sc stop` terminates the Worker process
itself; a `cmd.exe` wrapper leaves a grandchild process that WinSW can wait on
forever. The generated `winsw\<service>.xml` therefore contains the Worker
token and gets the same private ACL as `worker.env` (current user modify,
SYSTEM read). `worker.env` and `run-worker.cmd` are still written for manual
diagnostics. The service `<env>` also carries `PATH` with the resolved ffmpeg
directory first, because WhisperX/torchcodec decode through the ffmpeg CLI and
the launcher's `set PATH=` no longer runs.

`worker.env` is parsed by the Agent, which rejects unknown keys. Runtime
variables that are not part of the Agent contract belong in the service
definition instead. `PATH` is derived from `-FfmpegDir`; other process-level
variables can use `-ServiceEnv`:

```powershell
.\deploy\windows\install.ps1 -Mode Service -WinswPath C:\tools\WinSW.exe `
  -WorkerId w1 -ServerUrl http://<nas-tailnet-ip>:8188 -NatsUrl nats://<nas-tailnet-ip>:4222 `
  -ServiceEnv @{ CUDA_VISIBLE_DEVICES = '0' }
```

`-ServiceEnv` adds `<env>` entries to the WinSW XML. It refuses names that look
like credentials (`TOKEN`, `SECRET`, `PASSWORD`, `*_KEY`); Worker secrets come
from `worker.env` and are added to the same XML by the installer.

Re-running the installer over an existing install requires `-ReuseRuntime` so
the installed venv is kept. `-Force` stops the old service first; if it does not
reach `Stopped` within 45 seconds the installer terminates the service process
tree and deletes the registration before installing the new one:

```powershell
.\deploy\windows\install.ps1 -Mode Service -WinswPath C:\tools\WinSW.exe `
  -InstallDir C:\Users\me\stt-hub -ReuseRuntime -Force `
  -WorkerId w1 -ServerUrl http://<nas-tailnet-ip>:8188 -NatsUrl nats://<nas-tailnet-ip>:4222
```

Desktop reinstall also requires `-Force` when a previous install exists. The
installer stops the old Gate, Tray and Worker processes, removes stale
shortcuts and the old gate scheduled task, and then writes the new shape.
`-ReuseRuntime` keeps the venv but force-reinstalls the bundle's `stt-hub`
wheel into it, so the code and the runtime stay in sync.

Switching between Desktop and Service is a supported lifecycle operation, not
a manual cleanup: pass `-Force` and the installer removes the old service or
the old Desktop shortcuts before registering the new shape. Desktop mode still
starts at user logon, not before login.

## Uninstall

```powershell
.\deploy\windows\uninstall.ps1
```

The default unregisters the `stt-hub Gate` scheduled task, stops the service
and any Desktop Gate/Tray/Worker processes, removes every stt-hub shortcut
(`stt-hub Worker.lnk`, `stt-hub Tray.lnk`, `stt-hub Gate.lnk` from older
installs and the desktop `stt-hub Tray.lnk`), and deletes `worker.env`, the
launcher, the venv and the WinSW directory. It also deletes the Worker
discovery/state files (`<worker>.json`, `.lock`, `.asleep`, `.gate.json`,
`.gate.lock`, `.paused`, `.tray.lock`, `worker-heartbeat.json` and the
Worker `.lock.pid` sidecar) so a later
install starts clean. The Worker ID is read from `worker.env` unless
`-WorkerId` is passed, so a non-default ID is cleaned correctly. It keeps
`data` and `logs`. `-Purge` removes the whole install directory. Model caches
outside the install directory are never deleted.
The default `-CacheDir` is `%LOCALAPPDATA%\stt-hub\models`, inside the default
install directory, so `-Purge` also removes that cache; default uninstall does
not.

`-DryRun` prints the steps without changing anything. `-NoStop` skips the
graceful Agent stop but still removes the service, processes, shortcuts and
files.

## Not yet covered

- clean-machine execution (the 2026-12-05 work is an isolated structural test);
- code signing and SmartScreen behavior;
- offline wheel bundle;
- a service-plus-Tray account/ACL contract;
- a Service-mode gate service (Desktop idle exit is implemented);
- automatic Python/ffmpeg installation.
