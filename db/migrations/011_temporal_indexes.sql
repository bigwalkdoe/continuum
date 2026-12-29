-- 011: indexes for temporal queries (production readiness Phase 1.1)
--
-- The event ledger and structured memory carry several timestamps
-- (recorded_at, occurred_at, created_at, updated_at, valid_from, valid_until)
-- but only recorded_at (and project-scoped recorded_at) were indexed, so any
-- time-range scan on the other columns degraded to a full table scan.
-- Add covering indexes for the temporal access patterns the spec anticipates
-- (event sourcing by occurrence, memory lifecycle/validity windows, sync
-- outbox processing by creation time). All use IF NOT EXISTS so re-running
-- the migration is a no-op.

BEGIN;

-- memory_events: time-range scans by occurrence (in addition to recorded_at)
CREATE INDEX IF NOT EXISTS memory_events_workspace_occurred_idx
    ON memory_events(workspace_id, occurred_at DESC)
    WHERE occurred_at IS NOT NULL;

-- memories: temporal access for lifecycle/validity windows and audit
CREATE INDEX IF NOT EXISTS memories_workspace_created_idx
    ON memories(workspace_id, created_at DESC);

CREATE INDEX IF NOT EXISTS memories_workspace_updated_idx
    ON memories(workspace_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS memories_validity_window_idx
    ON memories(workspace_id, valid_from, valid_until);

-- Retention scan: expired memories ordered by expiration time (global + per-workspace).
CREATE INDEX IF NOT EXISTS memories_valid_until_idx
    ON memories(valid_until)
    WHERE valid_until IS NOT NULL;

-- sync_outbox: processing by creation / retry scheduling
CREATE INDEX IF NOT EXISTS sync_outbox_workspace_created_idx
    ON sync_outbox(workspace_id, created_at);

COMMIT;
