-- J11: durable observation of whether a Worker accepts new deliveries.
-- Existing rows default to accepting load for backwards-compatible Workers.
ALTER TABLE worker_observations
    ADD COLUMN accepting_load INTEGER NOT NULL DEFAULT 1
    CHECK (accepting_load IN (0, 1));
