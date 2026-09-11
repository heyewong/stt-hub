-- M1-001 facade core schema.
--
-- Verbatim implementation of the DDL frozen in docs/m1/prd.md section 6:
-- schema_meta, clients, jobs, outbox, webhook_deliveries plus the three
-- indexes jobs_idem / jobs_upstream / jobs_dispatch.
--
-- Scope rule (docs/m1/execution-plan.md WP1, AGENTS.md architecture boundary):
-- this schema stores the facade control plane only. There is deliberately no
-- workers table, no lease_token/lease_expires_at, no worker_id column, no
-- second queue and no DLQ: Nyralei API + Kafka owns the execution plane.
--
-- Applied inside a single explicit transaction by stt_hub.server.db; the file
-- must stay append-only once released (migrations are immutable).

CREATE TABLE schema_meta(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE clients(id TEXT PRIMARY KEY, token_hash TEXT UNIQUE NOT NULL, enabled INTEGER NOT NULL DEFAULT 1);
CREATE TABLE jobs(
 id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES clients(id), idempotency_key TEXT,
 request_fingerprint TEXT, source_type TEXT NOT NULL, source_locator_json TEXT NOT NULL,
 filename TEXT, size_bytes INTEGER, input_sha256 TEXT, model TEXT NOT NULL, language TEXT,
 diarize INTEGER NOT NULL DEFAULT 0, min_speakers INTEGER, max_speakers INTEGER,
 metadata_json TEXT NOT NULL, status TEXT NOT NULL, progress REAL NOT NULL DEFAULT 0,
 dispatch_attempts INTEGER NOT NULL DEFAULT 0,
 submit_started_at TEXT, submit_acknowledged_at TEXT, reconcile_after REAL,
 upstream_phase TEXT, last_observed_at REAL, upstream_request_id TEXT,
 upstream_status_json TEXT, error_json TEXT,
 result_locator_json TEXT, result_sha256 TEXT, schema_version TEXT NOT NULL DEFAULT '1',
 created_at TEXT NOT NULL, updated_at TEXT NOT NULL, started_at TEXT,
 completed_at TEXT, cancelled_at TEXT
);
CREATE UNIQUE INDEX jobs_idem ON jobs(client_id,idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX jobs_upstream ON jobs(upstream_request_id) WHERE upstream_request_id IS NOT NULL;
CREATE INDEX jobs_dispatch ON jobs(status,updated_at,id);
CREATE TABLE outbox(
 id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), kind TEXT NOT NULL,
 payload_json TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL,
 status TEXT NOT NULL, last_error TEXT, created_at TEXT NOT NULL, sent_at TEXT
);
CREATE TABLE webhook_deliveries(
 event_id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), event_type TEXT NOT NULL,
 payload_json TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at REAL,
 status TEXT NOT NULL, last_error TEXT, created_at TEXT NOT NULL, delivered_at TEXT
);
