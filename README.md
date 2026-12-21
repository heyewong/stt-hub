# stt-hub

> **Turn your existing NAS and computers into shared speech transcription infrastructure for your team.**
>
> *The control plane stays on the NAS (using almost no resources), while main machines and idle computers take jobs on demand; multiple tools, scripts, and team members share one stable transcription service with speaker identification.*

**English** | [简体中文](README.zh-CN.md)

![status](https://img.shields.io/badge/status-internal%20alpha-f59e0b)
![control plane](https://img.shields.io/badge/control%20plane-Rust-0f172a)
![workers](https://img.shields.io/badge/workers-Windows%20%7C%20macOS-2d3339)
![license](https://img.shields.io/badge/license-MIT-blue)

![stt-hub — lightweight, recoverable shared speech transcription infrastructure for teams](assets/readme/hero-en.svg)

> **Current status: Internal Alpha (early preview).** No one-click public installer has been released yet; the core scheduler and Workers on both platforms are running stably on a real NAS, an NVIDIA GPU (Windows), and Apple Silicon (macOS).

---

## Why stt-hub?

Running Whisper on a single computer is easy, but when a small team or studio wants to connect speech transcription to its daily workflows, these problems usually come up:

- **Compute machines are not dedicated servers**: A computer with a discrete GPU needs to edit video, retouch photos, do office work, or run other tasks during the day. A resident transcription service takes up VRAM and performance; when the machine sleeps or shuts down, the API returns errors.
- **Every tool builds its own stack**: Internal scripts, recording tools, and content pipelines call different APIs, and each reimplements upload, queuing, retry, and subtitle export.
- **Long audio and multi-person conversations are hard to handle**: After recording an interview, meeting, or two-person show, you not only need text, you also need to distinguish "who is speaking"; otherwise manual checking later is extremely time-consuming.
- **Data should not go to the cloud**: Internal meetings, unreleased material, and customer recordings should stay on the local LAN and not depend on a per-minute third-party cloud API.

**stt-hub's approach is simple**: Run an extremely lightweight Rust scheduling center on the NAS, and turn the team's existing Windows GPU machine or Mac into on-demand compute nodes (Workers). Every client application only needs to integrate with one standard HTTP API.

---

## Key highlights

- **Minimal control-plane overhead**: The scheduling service is written in Rust and does not bundle a large Python runtime; it uses only a few MB of memory while resident on the NAS. Audio and results are kept under independent retention windows (7 and 30 days by default) and then reclaimed, so the NAS neither slows down nor accumulates files without bound.
- **Does not interfere with normal computer use**: Windows (desktop tray) and macOS (menu-bar app) both support **idle exit + on-demand wake-up**. GPU nodes fully release VRAM when idle, without affecting daily office work, editing, or entertainment; they start automatically when a new job enters the queue.
- **Suited to small teams and multi-client sharing**: One unified interface serves multiple applications and automation workflows in the team; GPU and CPU nodes (such as an Apple Silicon Mac) take jobs by capability, making full use of existing devices.
- **Native speaker diarization**: Output segments automatically carry anonymous speaker labels (such as `SPEAKER_00` / `SPEAKER_01`), ready for meeting notes, interview organization, and multi-person conversations.
- **Word-level timestamps**: Canonical result v2 can carry `segments[].words[]` with per-word timing and speaker attribution. A word-timestamp request is capability-checked, so a Worker without alignment fails explicitly instead of returning a thinner segment-only result.
- **Durable jobs, no lost jobs after restart**: Before the audio upload returns `202`, it is already on disk; even if all compute nodes are offline, jobs wait safely in the queue and continue automatically when nodes recover. Idempotency keys (`Idempotency-Key`) mean client retries do not create duplicate jobs or duplicate results.
- **Compatible with mainstream ecosystem standards**: It provides both an asynchronous job-queue API and a sync/async endpoint compatible with the OpenAI `/v1/audio/transcriptions` shape, so existing toolchains can integrate with almost no code changes.

---

## Comparison

| Dimension | **stt-hub** | Single-machine local inference service | Commercial cloud transcription API |
| :--- | :--- | :--- | :--- |
| **Deployment** | Existing NAS + existing PC / Mac | Tied to one high-spec host | Vendor cloud service |
| **Daily impact on the host** | Very low (idle exit and VRAM release supported) | Keeps VRAM/memory occupied | None |
| **Offline resilience** | Jobs wait durably; processing resumes when a node comes online | Requests fail when the node sleeps or restarts | Depends on internet stability |
| **Multi-client / team sharing** | Unified queue, unified auth, multiple export formats | No queue management; concurrency can overwhelm it | You must build your own management layer |
| **Speaker distinction** | Native support, included directly in results | Depends on the project; configuration is cumbersome | Usually requires an add-on or higher price |
| **Data privacy** | 100% stays on the local network | Stays on one machine | Audio must be uploaded to a third party |

---

## Scope and design trade-offs

To keep the system simple and reliable, stt-hub deliberately focuses on **asynchronous/batch high-quality transcription** and does not aim to be an all-in-one heavy platform:

- **Who it is for**: **Small teams, content studios, independent developers, and Homelab users** who want to build a shared transcription service with zero additional hardware cost.
- **Who it is not for**:
  - If you only need **real-time dictation/interpretation** (low-latency streaming input), the current version does not support real-time streaming protocols.
  - If you only have **one machine for your own use**, and do not need queuing, offline recovery, or multi-client sharing, running a single-machine Whisper tool directly is simpler.
  - **Not a multi-tenant cloud cluster**: It is positioned as a single control plane plus multiple capability nodes (GPU / CPU split) on a trusted LAN; it does not include complex multi-tenant billing or cross-machine VRAM pool scheduling.
  - **Not a long-term archive**: Results remain readable for the configured retention window (30 days by default), then the content is reclaimed while the Job row stays queryable. If you need durable media/transcript assets, versioning, or backup, persist the result in your own asset library (for example media-archive or social-archive) before it expires.

---

## Quality and performance status (2026-12-21, small-sample baseline)

This is a dated small-sample baseline, **not a production-quality claim**. Three
Chinese two-speaker meeting samples (15.8, 31.8 and 40.1 min) were transcribed
through the canonical API on one Apple M1 Pro (16 GB) **CPU lane** with
`whisperx-large-v3`, Chinese alignment and pyannote diarization (`lane=cpu`,
`diarize=true`, `min_speakers=2`). The reference is the Feishu Minutes
(飞书妙记) SRT output — a machine transcript, not a human-gold reference.

| Sample | Audio | CER content-only | CER with punctuation | Speaker global consistency | RTF | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 15.8 min | 14.38% | 20.05% | 96.81% | 1.89 | 6.73 GB |
| B | 31.8 min | 14.70% | 19.45% | 98.06% | 1.74 | 6.36 GB |
| C | 40.1 min | 14.61% | 19.35% | 97.24% | 1.74 | 6.77 GB |
| Pooled | 87.7 min | **14.60%** | **19.52%** | **97.45%** | **1.77** | — |

Pooled CER is character-weighted; speaker consistency is overlap-weighted.
"Speaker global consistency" is a globally mapped overlap agreement, **not DER**
(DER was not measured). Peak RSS is the worker process tree sampled every 5 s
on the CPU lane, where no VRAM metric exists. These are one run on one build
with three samples; they do not establish production quality or generalization.
See [docs/benchmark.md](docs/benchmark.md) for definitions, caveats and
reproduction notes.

---

## System architecture

```mermaid
flowchart LR
  C["Team tools / CLI / automation workflows"] -->|"Bearer Token + Idempotency-Key"| S["stt-hub control plane (NAS)<br/>Rust · SQLite WAL"]
  S -->|"durable job queue"| J[("NATS JetStream")]
  J --> G["GPU compute node<br/>Windows / NVIDIA · WhisperX + pyannote"]
  J --> P["CPU compute node<br/>macOS Apple Silicon · WhisperX"]
  G -->|"submit results"| S
  P -->|"submit results"| S

```

* **Audio does not pass through the queue**: Audio files are streamed directly to control-plane storage; the message queue only carries lightweight job instructions, preserving LAN transfer efficiency and security.
* **Reliable delivery, stated honestly**: It uses "at-least-once" delivery semantics; the server manages job state, idempotency records, and final results (JSON / TXT / SRT) in one place. Worker nodes do not hold the only copy of job state; currently each of the GPU and CPU lanes has one Worker. Results are authoritative in the control plane during their retention window; callers should persist them before expiry if they need long-term storage.

---

## Example output

After a job completes, you can directly get structured JSON with timestamps and speaker labels, or download `.txt` / `.srt` subtitle files:

```json
{
  "id": "tr_01j...",
  "status": "completed",
  "result": {
    "text": "Complete transcript text...",
    "language": "zh",
    "segments": [
      { "start": 0.03, "end": 5.82, "speaker": "SPEAKER_00", "text": "Let's review this week's topic progress first." },
      { "start": 6.93, "end": 11.98, "speaker": "SPEAKER_01", "text": "Sure, the first draft is ready; I'll send it to the group this afternoon." }
    ]
  }
}

```

---

## API overview

| Endpoint path | Mode | Description |
| --- | --- | --- |
| `POST /v1/transcriptions` | Async | Upload a local audio file to create a job (supports `lane=gpu` or `lane=cpu`) |
| `POST /v1/transcriptions/from-url` | Async | Submit an audio URL; the server fetches it under control and enqueues it |
| `GET /v1/transcriptions/{id}` | Query | Get the current job's queue state, processing progress, or error state |
| `GET /v1/transcriptions/{id}/result` | Result | Get the complete JSON result with speaker segments |
| `GET /v1/transcriptions/{id}/artifact/{json,txt,srt}` | Export | Download the persisted text or subtitle file directly |
| `POST /v1/transcriptions/{id}/cancel` | Control | Cancel a queued or processing job |
| `POST /v1/audio/transcriptions` | Compatible endpoint | Compatible with the OpenAI ecosystem format (async by default, or sync return mode) |

---

## Real-world integrations

In the internal preview stage, stt-hub has been integrated as a unified speech foundation into multiple workflows:

* **Automatic recorder transcription workflow**: When a hardware voice recorder is connected to a computer, transcription is triggered automatically, quickly producing structured notes with segments.
* **Audio/video archiving and analysis pipeline**: Batch-processes two-person conversations and podcast material, automatically producing transcripts with `SPEAKER_00` / `SPEAKER_01` labels for later storyboarding and content breakdown.
* **Standard SDK and gateway compatibility**: Verified compatible with the official `openai` Python SDK (supporting `json`, `text`, `verbose_json`, and `srt` output formats) and passthrough through a local API aggregation gateway.

---

## Quick start (preview)

The project is currently in the public-repository preparation stage; the full deployment scripts are still being completed:

1. **Deploy the control plane (NAS)**: Start the `stt-hub` Server and NATS JetStream (see the [deployment playbook](docs/deploy-playbook.md)).
2. **Connect compute nodes (PC / Mac)**:
   - **Windows node**: See the [Windows Worker installation guide](deploy/windows/README.md) (supports pause/resume from the system tray and idle exit).
   - **macOS node**: See the [macOS Worker deployment guide](deploy/macos/README.md) (supports menu-bar controls).
3. **Submit your first transcription job with speaker diarization**:

```bash
curl -sS -X POST http://<nas-ip>:8188/v1/transcriptions \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Idempotency-Key: meeting-20261209-01' \
  -F 'file=@interview.wav' \
  -F 'model=whisperx-large-v3' \
  -F 'diarize=true'

```

*(Jobs are routed to the `gpu` node by default; to run on a CPU-only / Mac node, add `-F 'lane=cpu'`.)*

---

## Roadmap

* [x] Lightweight Rust control plane and SQLite WAL persistent storage
* [x] Concurrent GPU (Windows) and CPU (macOS) dual-lane job intake
* [x] Speaker diarization validated on real Chinese multi-person conversations
* [x] Worker process-level idle exit and on-demand automatic wake-up (fully releases VRAM)
* [x] OpenAI-compatible API and multi-format subtitle/text artifact export
* [ ] Long-duration stress testing for high concurrency and idle wake-up stability
* [ ] One-click Docker Compose control-plane deployment template
* [ ] First public GitHub Release and prebuilt installers for both platforms

---

## Community, security, and data boundaries

- **Contributing**: see [CONTRIBUTING.md](CONTRIBUTING.md) — MIT License with
  DCO 1.1 sign-off, no CLA. Bug and feature templates live in
  `.github/ISSUE_TEMPLATE/`.
- **Security**: report vulnerabilities privately via the
  [Security policy](SECURITY.md) — never in a public issue. Support is
  best-effort by a single maintainer; there is no SLA.
- **Code of conduct**: [Contributor Covenant 3.0](CODE_OF_CONDUCT.md).
- **Data and privacy**: what is stored, retention windows (7 days input /
  30 days results by default), what leaves your network, and why speaker
  labels are anonymous — see [docs/data-privacy.md](docs/data-privacy.md).
- **Supported configurations**: [docs/support.md](docs/support.md).

---

## License

This project is open source under the [MIT License](LICENSE). Contributions are accepted under the MIT License with Developer Certificate of Origin (DCO) sign-off, without a CLA; see [CONTRIBUTING.md](CONTRIBUTING.md). The underlying inference engines and model weights follow their own original licenses; see [licensing.md](docs/licensing.md) for details.
