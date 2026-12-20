# Support and compatibility

## What is supported

| Component | Supported configuration |
|---|---|
| Control plane | Linux NAS (Rust, SQLite WAL storage, NATS JetStream) |
| GPU worker | Windows with an NVIDIA GPU (WhisperX + pyannote); tray app with idle exit and on-demand wake-up |
| CPU worker | macOS Apple Silicon (WhisperX); menu-bar app with idle exit |
| Runtimes | Python 3.11+ (server and workers), Rust stable toolchain (control plane), NATS JetStream |
| API compatibility | Official `openai` Python SDK against the compatible endpoint (`json`, `text`, `verbose_json`, `srt` output formats) |

## What is not supported / not claimed

- **No hosted service, no SLA**: stt-hub is software you run yourself. Support
  is best-effort by a single maintainer.
- **Not real-time**: no streaming or low-latency dictation protocol.
- **Not multi-tenant**: trusted LAN, single control plane; no tenant isolation
  or billing.
- **Not a long-term archive**: see [data-privacy.md](data-privacy.md) for
  retention windows; persist results yourself before they expire.
- **No compliance certification**: no SOC 2 / HIPAA / GDPR certification is
  claimed or implied.
- **Long-audio segmentation is not an automatic server feature**: clients that
  need it (for example recording pipelines) slice audio before submission.

## Version status

Current status is **internal alpha**: the scheduler and workers run stably on
real hardware (NAS control plane, NVIDIA GPU on Windows, Apple Silicon on
macOS), but the public release process — first GitHub Release, prebuilt
installers, one-click Compose template — is still open. See the README
roadmap for the current list.
