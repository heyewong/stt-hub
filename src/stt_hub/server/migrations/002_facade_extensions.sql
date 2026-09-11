-- M1-002 facade extensions.
--
-- PRD section 6 allows M1-002 to add `result_schema_version`/source metadata
-- but forbids workers, lease_token, lease_expires_at and worker registration
-- tables. This migration is deliberately limited to two things:
--
--   (a) `jobs.result_schema_version`, so the artifact/canonical result schema
--       version is durable next to `result_locator_json` (the service writes
--       `contracts.SCHEMA_VERSION`).
--   (b) the three query indexes M1-001 does not declare:
--         * client-scoped job listing      -> (client_id, created_at, id)
--         * dispatcher outbox pickup       -> outbox(status, next_attempt_at)
--         * reconciler scan                -> jobs(upstream_phase, reconcile_after)
--
-- No new table, no worker/lease/queue column. Applied in one explicit
-- transaction by stt_hub.server.db.

ALTER TABLE jobs ADD COLUMN result_schema_version TEXT NOT NULL DEFAULT '1';
CREATE INDEX jobs_client_created ON jobs(client_id, created_at, id);
CREATE INDEX outbox_due ON outbox(status, next_attempt_at);
CREATE INDEX jobs_reconcile ON jobs(upstream_phase, reconcile_after);
