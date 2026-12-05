# STT-Hub Windows Worker bundle

Status: draft. The clean-machine gate is still pending.

This bundle contains the Windows installer, the `stt-hub` wheel, the pinned
Worker dependency list, the Python 3.11 full lock and checksums. It does not
contain a Python runtime, model weights, credentials, databases or logs.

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
  -ServerUrl http://<tailnet-ip-b>:8188 `
  -NatsUrl nats://<tailnet-ip-b>:4222
```

The installer prompts for the Worker token. Desktop mode creates:

- `%LOCALAPPDATA%\stt-hub\venv`;
- `%LOCALAPPDATA%\stt-hub\worker.env` (ACL: current user only);
- `%LOCALAPPDATA%\stt-hub\run-worker.cmd`;
- Startup shortcuts for the Worker and Tray, plus a desktop Tray shortcut
  (Quit UI can be undone by double-clicking it).

Desktop mode starts at user logon, not before login. The Tray connects to the
same user's Agent named pipe. A `LocalSystem` service cannot be paired with the
interactive Tray without an explicit pipe ACL contract.

The Tray icon is coloured by lifecycle state (idle green, working blue,
loading orange, paused grey, asleep light grey, stop requested red). Right-click
offers Pause / Resume / Stop Worker (drain) / Quit UI.

### Optional GPU idle exit

Pass `-IdleExitSeconds N` (default `0`, disabled) to let the Worker exit after
`N` idle seconds and let a lightweight gate start it when JetStream has
`num_pending > 0`. Desktop mode then creates a Startup `stt-hub Gate.lnk`
instead of `stt-hub Worker.lnk`; the gate log is `logs\gate.log`. Service mode
with idle exit is refused in this release because the separate gate service is
not wired yet.

## Service mode

Service mode is headless and requires an elevated shell plus a pinned WinSW.exe:

```powershell
.\install.ps1 -Mode Service -WinswPath C:\tools\WinSW.exe `
  -WorkerId w1 -ServerUrl http://<tailnet-ip-b>:8188 -NatsUrl nats://<tailnet-ip-b>:4222
```

It does not create a Tray shortcut.

## Uninstall

```powershell
.\uninstall.ps1
```

Default uninstall removes the service or Startup shortcuts, `worker.env`, the
launcher and the venv. It keeps `data`, state and logs. `-Purge` removes the
whole install directory. Model caches outside the install directory are never
deleted.

## Not yet covered

- clean-machine execution;
- code signing and SmartScreen behavior;
- offline wheelhouse;
- service-plus-Tray account/pipe ACL contract;
- automatic Python/ffmpeg installation.
