# Data, retention, and privacy

What stt-hub stores, for how long, and what leaves your network. Every claim
below is checked against the current implementation — not against aspiration.

## Where data lives

| Data | Location | Default retention |
|---|---|---|
| Uploaded audio (input) | Server storage on the NAS (`STT_HUB_STORAGE`) | 7 days (`STT_HUB_INPUT_RETENTION_DAYS`) |
| Results and artifacts (JSON / TXT / SRT) | Server storage on the NAS | 30 days (`STT_HUB_RESULT_RETENTION_DAYS`) |
| Job state (status, idempotency records, errors) | SQLite database on the NAS (WAL) | Job rows stay queryable after content is reclaimed |
| Queue messages | NATS JetStream (local infrastructure you deploy) | Stream retention 7 days (`MaxAge`) |
| Logs | Local (server/worker output and files you configure) | Your responsibility |
| Model weights and caches | Worker-side, downloaded by you | Your responsibility; never shipped in the repository |

A retention cleanup scan runs every 15 minutes by default
(`STT_HUB_CLEANUP_INTERVAL_SECONDS=900`). The interval only controls how
quickly expired content disappears — it never changes what is kept.

## Your responsibility: take results before they expire

Results are authoritative in the control plane **during their retention
window**. If you need durable media/transcript assets, versioning, or backups,
persist the result in your own asset library before it expires. stt-hub is not
a long-term archive and will not keep copies for you.

## What leaves your network

By default, everything stays on your LAN. The only network egress points are
components **you** configure:

- **Upstream inference endpoint** — the ASR backend URL you configure for
  workers (OpenAI-compatible shape). Audio is sent there when you point
  workers at a remote endpoint; with a LAN endpoint, nothing leaves.
- **URL sources** — `POST /v1/transcriptions/from-url` makes the server fetch
  a URL you supply, under SSRF controls (timeouts, redirects not followed,
  private / link-local / loopback / metadata addresses refused).
- **Object stores** — garage / S3 sources you configure; the server talks to
  the endpoint you give it.
- **NATS JetStream** — local infrastructure you deploy.

There is **no telemetry, analytics, or crash reporting** in the server: the
observability layer emits local metrics only (Prometheus-style counters), and
no external service is contacted for observability purposes.

## Speaker labels are anonymous

Diarization produces anonymous labels (`SPEAKER_00`, `SPEAKER_01`, …). They
are clustering artifacts — **not** identities, voiceprints, or recognition of
real people. Do not treat them as identification of individuals.

## Trust boundary

stt-hub is a single control plane plus capability nodes on a **trusted LAN**.
It has no multi-tenant isolation, no per-tenant billing, and no encryption
guarantees beyond what your operating system and network provide. Do not
expose it to the internet without your own protection (reverse proxy,
firewall, VPN).
