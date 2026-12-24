# STT-Hub Windows Worker bundle

Status: draft. The clean-machine gate is still pending.

This bundle contains the Windows installer, the `stt-hub` wheel, the pinned
Worker dependency list, the Python 3.11 full lock, the shared `lifecycle.ps1`
helpers and checksums. It does not contain a Python runtime, model weights,
credentials, databases or logs.

## Prerequisites

- Windows 10/11 x64;
- NVIDIA driver with `nvidia-smi.exe`;
- Python 3.11 x64;
- `ffmpeg.exe` on `PATH`, or `-FfmpegDir`;
- at least 20 GB free.

The first install downloads the Worker wheels (including torch/CUDA) from the
configured Python indexes. This bundle is not an offline wheelhouse.

If a verified torch wheel is already on disk, `-Wheelhouse <dir>` preinstalls
the `*.whl` files in that directory before the locked dependency install. This
avoids re-downloading torch while still using the index for the smaller
packages. The wheel must match Python 3.11, Windows x64 and the `+cu124` lock.

## Install

Extract the zip, open PowerShell in the extracted folder, and run:

```powershell
.\install.ps1 `
  -WorkerId w1 `
  -ServerUrl http://<nas-tailnet-ip>:8188 `
  -NatsUrl nats://<nas-tailnet-ip>:4222
```

The installer prompts for the Worker token. Desktop mode creates:

- `%LOCALAPPDATA%\stt-hub\venv`;
- `%LOCALAPPDATA%\stt-hub\worker.env` (ACL: current user only);
- `%LOCALAPPDATA%\stt-hub\run-worker.cmd`;
- Startup shortcut for the Tray and for the Worker (the Worker shortcut is
  omitted when `-IdleExitSeconds > 0`), plus a desktop Tray shortcut (Quit UI
  can be undone by double-clicking it). Pass `-NoDesktopShortcut` to skip the
  desktop one.
- With `-IdleExitSeconds > 0`, a `stt-hub Gate` scheduled task instead of a
  Startup shortcut: it starts at logon and repeats every five minutes with
  `IgnoreNew`, so a dead gate is restarted while a healthy one is left alone.

Desktop mode starts at user logon, not before login. The Tray connects to the
same user's Agent named pipe. A `LocalSystem` service cannot be paired with the
interactive Tray without an explicit pipe ACL contract.

The default is offline model use. The installer writes `HF_HOME`,
`HF_HUB_OFFLINE=1` and `TRANSFORMERS_OFFLINE=1` into the launcher (Desktop) and
the WinSW `<env>` block (Service). `-AllowModelDownload` switches them to
download mode; `-CacheDir` selects an existing cache.

The Tray icon is coloured by lifecycle state (idle green, working blue,
loading orange, paused grey, asleep light grey, stop requested red). Right-click
offers Pause / Resume / Stop Worker (drain) / Quit UI.

### Optional GPU idle exit

Pass `-IdleExitSeconds N` (default `0`, disabled) to let the Worker exit after
`N` idle seconds and let a lightweight gate start it when JetStream has
`num_pending > 0`. Desktop mode then registers the `stt-hub Gate` scheduled
task instead of a Startup `stt-hub Worker.lnk`; the gate log is `logs\gate.log`.
Service mode with idle exit is refused in this release because the separate
gate service is not wired yet.

## Service mode

Service mode is headless and requires an elevated shell plus a pinned WinSW.exe:

```powershell
.\install.ps1 -Mode Service -WinswPath C:\tools\WinSW.exe `
  -WorkerId w1 -ServerUrl http://<nas-tailnet-ip>:8188 -NatsUrl nats://<nas-tailnet-ip>:4222
```

It does not create a Tray shortcut.

## Uninstall

```powershell
.\uninstall.ps1
```

Default uninstall unregisters the `stt-hub Gate` scheduled task, stops the
service and any Desktop Gate/Tray/Worker processes, removes all shortcut names
(`stt-hub Worker.lnk`, `stt-hub Tray.lnk`, `stt-hub Gate.lnk` from older
installs, desktop `stt-hub Tray.lnk`), and deletes `worker.env`, the launcher,
the venv and `winsw`. It also deletes the Worker discovery/state files so a
later install starts clean. The Worker ID is read from `worker.env` unless
`-WorkerId` is passed. It keeps `data` and `logs`. `-Purge` removes the whole
install directory. Model caches outside the install directory are never
deleted. The default `-CacheDir` is
`%LOCALAPPDATA%\stt-hub\models`, inside the default install directory, so
`-Purge` also removes that cache; default uninstall does not.

Re-running the installer over an existing install requires `-Force`; the
installer stops the old processes and removes the old Desktop or Service
shape before writing the new one. `-ReuseRuntime` keeps the venv.

## Second machine checklist

1. Copy `stt-hub-worker-0.1.0a1.zip` to the new Windows machine and extract it.
2. Confirm Python 3.11 x64, the NVIDIA driver, `ffmpeg.exe`, and at least 20 GB
   free. The installer does not install Python, ffmpeg or the driver.
3. For a machine with no model cache, add `-AllowModelDownload` to the install
   command. Without it the Worker runs offline and will fail model load until
   `%LOCALAPPDATA%\stt-hub\models` is populated.
4. Run `.\install.ps1 -WorkerId <id> -ServerUrl <url> -NatsUrl <url>`.
5. Verify: the Tray icon appears at next logon, its colour follows the Worker
   state, and `w1.gate.json` shows `waiting` while the Worker is asleep (idle
   exit enabled) or the Worker loads when a Job is submitted.
6. To remove: `.\uninstall.ps1`. Add `-Purge` only when the install directory
   itself should be deleted.

## Not yet covered

- clean-machine execution;
- code signing and SmartScreen behavior;
- offline wheelhouse;
- service-plus-Tray account/pipe ACL contract;
- automatic Python/ffmpeg installation.
