-- M1-004 observation and artifacts (J2, per docs/program/schema-design.md
-- section 3).
--
-- What this migration adds, and nothing else:
--
--   (a) `worker_observations`: ONE row per Worker (the latest incarnation) for
--       the authenticated `POST /internal/v1/worker/status` report - phase,
--       capabilities, last_seen_at, last_activity_at, error class and the
--       nullable GPU/VRAM reading. It is an *observation* store: the single
--       writer is that authentication-guarded internal route, no scanner writes
--       it, and `offline`/`unknown` are derived at read time from
--       `last_seen_at`, never stored as a state and never a lease/renewal row.
--       A NULL GPU value means "not observed", never 0.
--   (b) `result_artifacts`: the locator/hash/schema_version landing row for a
--       canonical result. A `committed` row is the same-transaction mirror of
--       `jobs.result_locator_json`/`result_sha256`/`result_schema_version`, so
--       "a Job is `completed`" always corresponds to a committed artifact row
--       whose file exists (protocol-v1 section 8). `UNIQUE(attempt_id, sha256)`
--       makes a repeat upload of identical content idempotent and the partial
--       `UNIQUE(attempt_id) WHERE state='committed'` allows at most one
--       canonical result per attempt. `staged` rows are uploads that did not
--       become canonical; attempt settlement marks them `orphan` as retention
--       candidates. `storage_locator_json` is a Server-owned *relative*
--       locator: never a presigned URL, a private absolute path or a credential.
--
-- Deliberately NOT here (docs/program/schema-design.md section 1.2, ADR-0002):
-- no lease/expiry column, no second queue, no DLQ, no scheduler table, no
-- heartbeat time-series table (the per-start history already lives in
-- `attempts`) and no credential/token column - the Worker identity is injected
-- by configuration, not stored in the database.
--
-- Append-only and data-migration-free: DDL only, no INSERT/UPDATE/DELETE
-- against any existing row. 001/002/003 are untouched. The artifact directory
-- layout is managed by the later retention logic (J2/J7), not by a migration.

CREATE TABLE worker_observations(
  worker_id TEXT PRIMARY KEY,
  incarnation TEXT NOT NULL,
  phase TEXT NOT NULL,
  protocol_version TEXT NOT NULL DEFAULT '1',
  capabilities_json TEXT NOT NULL DEFAULT '{}',
  last_attempt_id TEXT REFERENCES attempts(id),
  last_seen_at TEXT,
  last_activity_at TEXT,
  error_class TEXT,
  error_at TEXT,
  gpu_vram_free_bytes INTEGER,
  gpu_vram_total_bytes INTEGER,
  updated_at TEXT NOT NULL,
  CHECK (phase IN ('loading','idle','working','error')),
  CHECK (json_valid(capabilities_json)),
  CHECK (gpu_vram_free_bytes IS NULL OR gpu_vram_free_bytes >= 0),
  CHECK (gpu_vram_total_bytes IS NULL OR gpu_vram_total_bytes >= 0)
);
CREATE INDEX worker_observations_seen ON worker_observations(last_seen_at, worker_id);
CREATE TABLE result_artifacts(
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id),
  attempt_id TEXT NOT NULL REFERENCES attempts(id),
  state TEXT NOT NULL,
  storage_locator_json TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  result_schema_version TEXT NOT NULL DEFAULT '1',
  created_at TEXT NOT NULL,
  committed_at TEXT,
  CHECK (state IN ('staged','committed','orphan')),
  CHECK (length(sha256) = 64),
  CHECK (size_bytes >= 0)
);
CREATE UNIQUE INDEX result_artifacts_attempt_hash ON result_artifacts(attempt_id, sha256);
CREATE UNIQUE INDEX result_artifacts_committed_attempt
  ON result_artifacts(attempt_id) WHERE state='committed';
CREATE INDEX result_artifacts_job ON result_artifacts(job_id, created_at, id);
CREATE INDEX result_artifacts_state ON result_artifacts(state, created_at, id);
