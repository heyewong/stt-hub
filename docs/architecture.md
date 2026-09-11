# Architecture

## Product boundary

`stt-hub` is the northbound facade. Nyralei API, Kafka, and the Windows RTX
4070 Worker are the execution plane. The facade owns the client-facing contract
and durable control-plane facts; it does not implement a second Worker protocol.

```text
PlugScribe ─┐
Barn bridge ├─ stable northbound API ─> stt-hub facade on Gen8 Linux
Other apps ─┘                             │
                                          │ Nyralei execution API
                                          v
                                   Nyralei API + Kafka
                                          │
                                          v
                                   RTX 4070 Worker
                                          │
                                          v
                                   WhisperX alignment/diarization
                                          │
                                          v
                                   NAS Garage object storage
```

The old `whisperx-server` repository and `src/stt_hub/worker`,
`src/stt_hub/backends/whisperx`, and their old scheduling logic are Gate A
pre-prototype material only. They are not the authoritative M1 implementation;
WP0 must isolate or replace them before product work relies on them. The small
WhisperX/NLTK compatibility fork recorded in `poc/patches/` is the exception:
it is an explicit, reversible execution-plane patch.

## Responsibilities

### stt-hub facade (Gen8 Linux)

- Authenticate northbound clients.
- Accept upload and URL/object-source requests.
- Persist durable job state, idempotency keys, result locators, and audit facts
  in SQLite (or the selected durable control-plane store).
- Translate the stable northbound contract to the Nyralei API and normalize its
  provider-shaped result envelope.
- Expose client-facing status, cancellation policy, health, and result/artifact
  retrieval without exposing Nyralei, Kafka, GPU, or filesystem details.

The facade does not import Torch, WhisperX, CUDA, or pyannote. It does not own
Worker registration, claim, heartbeat, lease, or result-mutation endpoints.

### Nyralei execution plane

- Nyralei API accepts asynchronous transcription requests.
- Kafka carries execution requests/replies and owns delivery/redelivery.
- The Nyralei Worker on the RTX 4070 executes WhisperX transcription, alignment,
  diarization, cleanup, and result publication.
- Nyralei owns execution-stage state, Worker lifecycle, retry, and delivery
  semantics. Garage remains the durable object store through the private path.

Gate A validated one Worker at concurrency 1. Garage conditional claim and
stale-ETag fencing are not yet safe for multiple Workers; do not scale the
execution plane horizontally until that is fixed.

### Clients

Clients depend only on the facade API. PlugScribe owns USB discovery, stable-file
checks, local UX, and export. Barn remains a passive asset/result store; an
external integration writes transcript and producer-run facts back to Barn.

## Facade job lifecycle

The facade's northbound state is deliberately provider-neutral:

```text
queued ──dispatcher──> submitting ──accepted──> processing ──result──> completed
   │                       │                │
   └────────cancel─────────┴────cancel──────┴───────────────> cancelled
                           └──terminal upstream/uncertainty──> failed
```

Nyralei's internal Kafka delivery and Worker execution states are not part of
the facade contract. A stable `(client identity, Idempotency-Key)` returns the
same facade job and result locator. The facade must not invent execution leases
or emulate Nyralei's internal claim protocol. An HTTP submit that may have been
received but was not acknowledged enters reconciliation; two 404 responses do
not prove it is safe to submit a duplicate.

## Source model

The facade supports:

- `upload`: durable facade intake, then a Nyralei submission or object reference.
- `url`/`object`: an HTTPS pre-signed Garage/S3 source passed to the execution
  plane without exposing internal filesystem paths.

Raw server, NAS, and Worker filesystem paths are forbidden in the northbound
contract.

## Canonical result

The facade normalizes provider results into a stable shape retaining:

- combined text and requested/detected language;
- time-aligned segments and word tokens when available;
- speaker labels when available;
- backend/model/version provenance;
- derived text and SRT artifacts.

The pinned Nyralei native `verbose_json` currently nests arrays under
`segments.segments` and `segments.word_segments`; normalization belongs in the
facade. Unavailable precision remains absent or is marked
`alignment_precision=none`; clients must not synthesize timestamps.

## Security boundary

- Northbound client credentials and the facade-to-Nyralei credential are
  separate and injected through a secret mechanism.
- No Worker token, Worker registration API, or internal lease token is exposed
  to facade clients.
- Credentials, request bodies, audio paths, and transcript text are never logged.
- URLs are HTTPS by default; private HTTP is limited to a trusted LAN/overlay.
- Upload size limits, object retention, and result retention are explicit
  operations settings.

## Versioning

- Northbound facade API: `/v1/...`.
- Nyralei execution API is an internal dependency and is pinned independently.
- Additive facade fields are allowed within V1; semantic changes require a new
  facade version or a compatibility migration.

## Deferred intentionally

Webhooks with HMAC/retry delivery, native object references, Windows tray/status
integration, multi-Worker routing, streaming/realtime STT, scheduler priority,
cloud fallback, and multi-tenant key management are post-alpha work. Character
alignment is not a public M1 granularity option: M1 returns `unsupported_option`
for char requests; M2 may expose/configure `return_char_alignments` in the small
Nyralei/WhisperX fork and must add separate contract and golden validation.
Webhooks may be added as an extended facade capability; they are not required to
redefine the execution plane.
