-- M1-003 execution-plane core (J2, per docs/program/schema-design.md section 3).
--
-- What this migration adds, and nothing else:
--
--   (a) `execution_commands`: the ONE canonical logical execution command of a
--       Job. `UNIQUE(job_id)` is the database-level form of C02 ("one logical
--       command per Job"): a publish retry, a process restart or a duplicate
--       delivery outside the dedupe window cannot create a second command.
--   (b) `attempts`: one authorized execution. `UNIQUE(worker_id, incarnation,
--       start_request_id)` makes `begin` replay idempotent (protocol-v1 section
--       4 rule 2) and the partial `UNIQUE(command_id) WHERE state='active'`
--       index makes "at most one active attempt per command" (rule 5) a schema
--       fact rather than application logic.
--   (c) `outbox.command_id`: the publish-intent link, so the existing outbox
--       keeps carrying "Job + outbox in one transaction" (B04/C02). The partial
--       unique index allows exactly one publish intent per command while the
--       legacy `kind='submit'` rows keep `command_id IS NULL` and stay as they
--       are.
--   (d) `protocol_meta`: the wire/protocol version record (internal_worker_http
--       / command / begin / canonical_result), separate from `schema_meta`,
--       which keeps meaning "applied migration version".
--
-- Deliberately NOT here (docs/program/schema-design.md section 1.2, AGENTS.md
-- architecture boundary, ADR-0002): no lease token, no expiry/deadline column,
-- no takeover state, no second task/retry/delay queue, no DLQ table, no
-- scheduler/time-wheel table, no multi-worker fencing table. The attempt checks
-- this schema supports gate *result write permission* only; they are not
-- another timeout-preemption or delivery scheduler. There is no clock input and
-- no `*_expires_at` column anywhere below.
--
-- Append-only and data-migration-free: this file contains DDL plus the four
-- `protocol_meta` version constants only. It does NOT insert/update/delete any
-- existing row of `jobs`/`clients`/`outbox`/`webhook_deliveries`, so a legacy
-- non-terminal Job is never silently migrated into the new execution queue (it
-- has no `execution_commands` row, and the new publisher only ever selects
-- `outbox.kind='command'`). 001/002 are untouched. Applied inside one explicit
-- transaction by stt_hub.server.db; the file is immutable once released.

CREATE TABLE execution_commands(
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id),
  protocol_version TEXT NOT NULL DEFAULT '1',
  required_capabilities_json TEXT NOT NULL DEFAULT '[]',
  state TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  sent_at TEXT,
  settled_at TEXT,
  settle_reason TEXT,
  CHECK (state IN ('pending','sent','satisfied','failed','cancelled','exhausted')),
  CHECK (json_valid(required_capabilities_json))
);
CREATE UNIQUE INDEX execution_commands_job ON execution_commands(job_id);
CREATE INDEX execution_commands_state ON execution_commands(state, updated_at, id);
CREATE TABLE attempts(
  id TEXT PRIMARY KEY,
  command_id TEXT NOT NULL REFERENCES execution_commands(id),
  job_id TEXT NOT NULL REFERENCES jobs(id),
  worker_id TEXT NOT NULL,
  incarnation TEXT NOT NULL,
  start_request_id TEXT NOT NULL,
  state TEXT NOT NULL,
  broker_stream TEXT,
  broker_consumer TEXT,
  broker_delivery_count INTEGER,
  broker_redelivered INTEGER NOT NULL DEFAULT 0,
  reported_progress REAL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  last_activity_at TEXT,
  settled_at TEXT,
  failure_class TEXT,
  CHECK (state IN ('active','superseded','done','failed')),
  CHECK (broker_redelivered IN (0,1)),
  CHECK (reported_progress IS NULL OR (reported_progress >= 0.0 AND reported_progress <= 1.0))
);
CREATE UNIQUE INDEX attempts_begin_idempotency
  ON attempts(worker_id, incarnation, start_request_id);
CREATE UNIQUE INDEX attempts_one_active_per_command
  ON attempts(command_id) WHERE state='active';
CREATE INDEX attempts_command ON attempts(command_id, created_at, id);
CREATE INDEX attempts_job ON attempts(job_id, created_at, id);
ALTER TABLE outbox ADD COLUMN command_id TEXT;
CREATE UNIQUE INDEX outbox_command ON outbox(command_id) WHERE command_id IS NOT NULL;
CREATE INDEX outbox_command_due ON outbox(kind, status, next_attempt_at);
CREATE TABLE protocol_meta(
  name TEXT PRIMARY KEY,
  version TEXT NOT NULL,
  recorded_at TEXT NOT NULL
);
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('internal_worker_http', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('command', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('begin', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
INSERT INTO protocol_meta(name, version, recorded_at)
  VALUES ('canonical_result', '1', strftime('%Y-%m-%dT%H:%M:%SZ','now'));
