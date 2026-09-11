# Northbound API contract (V1)

This document describes the planned `stt-hub` facade contract. Nyralei's
execution API is an internal dependency, not the client-facing contract. The
generated OpenAPI document becomes authoritative once the facade is implemented.

## Authentication

Public facade endpoints use:

```http
Authorization: Bearer <client-key>
```

The facade-to-Nyralei credential is server-side only. Clients do not receive a
Worker token, Kafka credential, lease token, or Nyralei internal endpoint.

## Public API

### Create from upload

```http
POST /v1/transcriptions
Content-Type: multipart/form-data
Idempotency-Key: plugscribe:<stable-id>

file=@recording.m4a
model=whisperx-large-v3
language=zh
diarize=true
metadata={"source":"plugscribe"}
```

The response is `202 Accepted` with a facade job resource. Submission never
waits for GPU inference.

### Create from URL/object

```http
POST /v1/transcriptions/from-url
Content-Type: application/json
Idempotency-Key: barn:<asset-id>:<content-hash>

{
  "source_url": "https://object-store.example/presigned-url",
  "model": "whisperx-large-v3",
  "language": "zh",
  "diarize": true,
  "metadata": {"source": "barn", "item_id": "..."}
}
```

The facade validates and records the source reference, then submits it to
Nyralei without exposing internal filesystem paths.

### Read/list/cancel/result

```http
GET    /v1/transcriptions/{job_id}
GET    /v1/transcriptions?status=processing&limit=50&cursor=...
POST   /v1/transcriptions/{job_id}/cancel
GET    /v1/transcriptions/{job_id}/result
GET    /v1/transcriptions/{job_id}/artifact/{json|txt|srt}
```

The facade job resource includes at least:

```json
{
  "id": "tr_...",
  "status": "queued",
  "progress": 0.0,
  "model": "whisperx-large-v3",
  "language": "zh",
  "diarize": true,
  "created_at": "2026-09-11T00:00:00Z",
  "updated_at": "2026-09-11T00:00:00Z",
  "error": null,
  "metadata": {"source": "plugscribe"}
}
```

Facade status values are `queued`, `submitting`, `processing`, `completed`,
`failed`, and `cancelled`. Provider-specific stages may be exposed as optional
diagnostic metadata but never replace these stable states.

Errors use one facade envelope:

```json
{
  "error": {
    "code": "invalid_request",
    "message": "human-readable summary",
    "retryable": false,
    "request_id": "req_..."
  }
}
```

## Execution-plane boundary

Nyralei API + Kafka + the RTX 4070 Worker own execution stages, delivery,
retry, and model lifecycle. `stt-hub` does not expose or recreate Worker
register/heartbeat/claim/start/progress/complete/fail endpoints, leases, or a
Worker protocol. Those are Nyralei implementation details.

## Result normalization

The facade returns provider-neutral text, language, segments, words/speakers
when available, provenance, and artifacts. The pinned Nyralei native
`verbose_json` currently nests WhisperX arrays under `segments.segments` and
`segments.word_segments`; the facade must normalize that shape before returning
V1 results. M1 accepts only the public `segment` and `word` values for
`timestamp_granularities[]`; a char request returns `unsupported_option`.
Character alignment requires an M2 Nyralei/WhisperX small fork to expose or
configure `return_char_alignments`, followed by separate contract and golden
validation.

## Compatibility posture

The facade may borrow familiar multipart submission, word timing, speaker labels,
and retrieval concepts, but does not claim wire compatibility with ElevenLabs or
OpenAI. A thin adapter can evolve independently of the Nyralei execution API.
