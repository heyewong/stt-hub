# Contributing to stt-hub

Thanks for your interest in contributing. stt-hub is licensed under the MIT
License (see [`LICENSE`](LICENSE)). By submitting a contribution, you agree
that your contribution is licensed under the same MIT License.

## Developer Certificate of Origin (DCO)

We use the Developer Certificate of Origin (DCO 1.1), not a contributor
license agreement (CLA). Sign off every commit:

```bash
git commit -s
```

The sign-off must include your name and email address:

```text
Signed-off-by: Your Name <you@example.com>
```

By signing off, you certify the DCO 1.1 terms: you created the contribution,
or have the right to submit it under the project's license, and you understand
that the contribution may be redistributed under that license. The full text is
at <https://developercertificate.org/>.

If a commit lacks a sign-off, we may ask you to amend it before review.

## What stt-hub is (and what it is not)

stt-hub turns a NAS and existing computers into shared **asynchronous batch
speech-transcription infrastructure**: a lightweight Rust control plane on the
NAS, and on-demand Workers (Windows with an NVIDIA GPU, macOS on Apple
Silicon) that take jobs over NATS JetStream. Every client integrates with one
HTTP API.

It is deliberately **not** real-time streaming, **not** a multi-tenant cloud
service, and **not** a long-term archive — see the README's "Scope and design
trade-offs" section. Contributions that add streaming, tenant billing, or
cloud hosting are out of scope for the current design.

## Repository map

| Path | What lives there |
|---|---|
| `src/stt_hub/` | Python package: server, worker, contracts |
| `src/stt_hub/contracts.py` | The frozen canonical result contract (v2) + validator — the gate every backend must pass |
| `src/stt_hub/server/` | HTTP API, JetStream dispatcher, storage, retention cleanup |
| `src/stt_hub/worker/` | `Backend` Protocol, `WorkerHarness`, WhisperX backend, desktop agents |
| `src/stt_hub/worker/example_backend.py` | ASR-only adapter **template** for contributors (no GPU needed) |
| `src/stt_hub/worker/reference_stages.py` | Optional shared aligner/diarizer reference seams (Path A) |
| `rust-server/` | The Rust control plane (NAS deployment shape) |
| `tests/` | pytest suite — unit tests with fakes; integration needs real infra |
| `conformance/` | JSON schemas and conformance tooling |
| `deploy/` | Deployment templates (NAS, Windows, macOS, worker environments) |
| `docs/` | api, architecture, operations, licensing, program records |
| `.github/` | CI workflow, issue/PR templates |

## The two contribution paths

### Path A — ASR-only adapter (start here)

Implement only speech-to-text: read the request, emit text and segments. Word
alignment and speaker separation then become the job of the **optional shared
reference stages** (`src/stt_hub/worker/reference_stages.py`): pass a
diarizer/aligner callable if your Worker has the (optional) heavy
dependencies, and the stages degrade honestly — no invented timing, no
invented speakers — when it does not. The heavy dependencies (torch /
pyannote / wav2vec2) are never imported by the stages themselves; wire them
behind `optional_dependency()`.

The working template is
`src/stt_hub/worker/example_backend.py` (`AsrOnlyExampleBackend`):
deterministic, no GPU, passes the frozen validator. Its acceptance tests are
`tests/worker/test_example_backends.py` — run them to see the whole path
work, including a harness-level run.

### Path B — full-pipeline backend

Implement the `Backend` Protocol and return canonical results directly; no
shared stages required. The real example is `WhisperXBackend` in
`src/stt_hub/worker/whisperx_backend.py` (ASR + alignment + diarization in
one adapter).

Both paths, without exception:

- never bypass capability declaration — `BackendCapabilities` must be **true**;
  the Server refuses Jobs against it, so an inflated claim breaks real Jobs;
- never fabricate timing or speaker labels (unknown stays `None` /
  `alignment_precision: "none"`, never `0`);
- never silently drop a `required_capabilities` entry the Job asked for —
  fail with a typed `BackendError` instead.

### The `Backend` seam

```python
class Backend(Protocol):
    name: str
    capabilities: BackendCapabilities  # word_timestamps, diarization, models
    requires_source: bool              # True when media is fetched via the grant seam
    def transcribe(request, *, cancel, progress) -> Mapping[str, Any]
```

(`capabilities` and `requires_source` are read-only properties in the code;
the snippet shows them as attributes for brevity — attribute access is
identical.)

`BackendRequest` carries `job_id`, `command_id`, `attempt_id`, `model`,
`language`, `source` (the short-lived authorization document the Server
issued), `media` (bytes when the Worker fetched them; `None` means "no
media", never "empty file"), `required_capabilities`, `diarize`,
`word_timestamps`, and per-request `min_speakers`/`max_speakers` bounds.

### Canonical result v2

Every backend returns a document that
`stt_hub.contracts.validate_canonical_result` accepts (`schema_version`
`"2"`):

- required fields: `text`, `language`, `backend`, `model`, `segments`,
  `alignment_precision`, `schema_version`;
- `segments[]`: `text` required; `start`/`end` optional — missing stays
  missing (`None`, never `0`); `speaker` optional string or null; `words[]`
  optional, each word with required `text` + numeric `start`/`end`;
- `alignment_precision` must be `"none"`, `"segment"`, or `"word"` — and
  must be *true*: `"word"` requires at least one timed word, and anything
  else forbids timed words. The validator enforces both directions.

**v1 → v2 transition**: v1 has no `words` array; v2 adds word-level timing
with capability-checked requests. A backend that cannot align must declare
`word_timestamps: False` and refuse `word_timestamps` requests rather than
return thinner results silently. The authoritative shape is
`src/stt_hub/contracts.py`; protocol context is `docs/program/protocol-v1.md`.

## Running tests

GPU-free, no broker — the default CI path:

```bash
python -m pytest tests -q
python -m compileall -q conformance
git diff --check
```

`pyproject.toml` already sets `addopts = "-q"`; add `-o addopts=""` when you
want the full pass/fail summary line.

The unit suite replaces the broker and the internal HTTP surface with fakes
(`tests/worker/fakes.py`); WhisperX-dependent tests run against stub
pipelines when their heavy dependencies are absent (they do not skip), so a
plain `pip install -e '.[test]'` environment runs the full unit slice.

Needs real infrastructure (the integration slice — run only when you are
changing transport or storage behavior):

- a real `nats-server` (JetStream) — integration tests use `broker_or_skip`
  and skip without it;
- a Worker with WhisperX and model weights for end-to-end audio runs.

Rust changes (from `rust-server/`):

```bash
cargo fmt --check && cargo test
```

## Model weights and licenses

- Model weights are **never committed**. WhisperX downloads its models at
  runtime on the Worker; the repository ships no weights or caches.
- Inference engines and weights follow their own licenses — read
  [`docs/licensing.md`](docs/licensing.md) before bundling or referencing
  anything.
- Do not add a dependency that downloads weights at install time without
  documenting the source and license.

## Dependency isolation

- Runtime dependencies (`pyproject.toml`) cover the server's public API
  surface; Worker-side WhisperX/pyannote/ffmpeg are integration dependencies
  pinned by the deployment evidence in `deploy/worker/`.
- Install for development: `pip install -e '.[test]'` (pytest); the `tray`
  extra is optional desktop-app tooling.
- Keep new runtime dependencies small and justified; a backend dependency
  belongs in the Worker's pinned environment, not the server's.

## Hygiene (required for every PR)

- No credentials, tokens, private audio, transcripts, production data, model
  weights, caches, private IPs, host paths, or internal hostnames — see
  [`SECURITY.md`](SECURITY.md) and the PR template checklist.
- Keep changes focused; do not change unrelated behavior in the same PR.
- Do not add a new queue, scheduler, stage DAG, or Server-side capability
  routing — the architecture is deliberately one queue, one harness, and
  Server-agnostic internals (see `docs/decisions/0002-nas-jetstream-server-worker.md`).
- Long-audio segmentation is **not** an automatic server feature; clients
  that need it slice audio before submitting. Do not describe the framework
  as "auto-aligning" or "auto-diarizing" beyond what the code actually emits.
- Privilege boundary: the control plane runs as a single process on the NAS;
  Workers run with the user's own desktop permissions. Contributions must not
  introduce elevated access, daemon installation, or kernel-level hooks.

## Community files

- [`SECURITY.md`](SECURITY.md) — private vulnerability reporting and scope.
- [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md) — Contributor Covenant 3.0.
- `.github/ISSUE_TEMPLATE/` and `.github/PULL_REQUEST_TEMPLATE.md` — issue
  and PR forms.
- [`docs/data-privacy.md`](docs/data-privacy.md) and
  [`docs/support.md`](docs/support.md) — data boundaries and supported
  configurations.
