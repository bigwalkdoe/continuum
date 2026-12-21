-- 004_sync_layer.sql
-- Per-workspace event sequence numbers and a durable sync outbox.
--
-- The sync layer gives each workspace a monotonic event sequence and queues
-- every event for replication. Consumers ack up to a sequence per
-- (node, workspace) via sync_cursors.
--
-- Run as a superuser/owner role: the memory_events immutability trigger only
-- permits updates by a role literally named `admin`, so this one-time backfill
-- temporarily sets session_replication_role = replica inside the migration
-- transaction and restores it before committing.
--
-- IMPORTANT: the local producer node id used by the admin API is
--   00000000-0000-4000-8000-000000000001
-- and must match LOCAL_SYNC_NODE in crates/admin-api/src/postgres.rs.

BEGIN;

-- Make tenant-scoped tables visible to the migration's own UPDATEs even when
-- FORCE ROW LEVEL SECURITY applies to the migration role.
SELECT set_config('app.all_workspaces', 'true', true);
SELECT set_config('app.all_orgs', 'true', true);

-- 1) Backfill a monotonic per-workspace sequence for events that lack one.
--    Offset by any existing maximum so a partially applied migration cannot
--    collide with already-assigned sequences.
SET LOCAL session_replication_role = replica;
WITH bounds AS (
  SELECT workspace_id, COALESCE(MAX(sequence_number), 0) AS max_seq
  FROM memory_events
  WHERE sequence_number IS NOT NULL
  GROUP BY workspace_id
), ordered AS (
  SELECT e.id,
         COALESCE(b.max_seq, 0)
           + ROW_NUMBER() OVER (PARTITION BY e.workspace_id ORDER BY e.recorded_at, e.id) AS seq
  FROM memory_events e
  LEFT JOIN bounds b ON b.workspace_id = e.workspace_id
  WHERE e.sequence_number IS NULL
)
UPDATE memory_events m
SET sequence_number = ordered.seq
FROM ordered
WHERE m.id = ordered.id;
SET LOCAL session_replication_role = origin;

-- 2) Enforce one event per sequence per workspace and one outbox row per
--    event. Both indexes are safe to create on a deduplicated table.
CREATE UNIQUE INDEX IF NOT EXISTS memory_events_ws_seq_key
  ON memory_events (workspace_id, sequence_number);
CREATE UNIQUE INDEX IF NOT EXISTS sync_outbox_event_key
  ON sync_outbox (event_id);

-- 3) sync_outbox: add workspace_id and replace the old
--    (node_id, sequence_number) unique constraint with
--    (node_id, workspace_id, sequence_number) so a per-workspace sequence
--    cannot collide across workspaces on one node.
ALTER TABLE sync_outbox ADD COLUMN IF NOT EXISTS workspace_id UUID REFERENCES workspaces(id);
ALTER TABLE sync_outbox DROP CONSTRAINT IF EXISTS sync_outbox_node_id_sequence_number_key;
UPDATE sync_outbox so SET workspace_id = e.workspace_id
FROM memory_events e
WHERE e.id = so.event_id AND so.workspace_id IS NULL;
ALTER TABLE sync_outbox ALTER COLUMN workspace_id SET NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS sync_outbox_node_ws_seq_key
  ON sync_outbox (node_id, workspace_id, sequence_number);

-- 4) Enqueue existing events into the outbox so a consumer can replay them.
--    Idempotent via the NOT EXISTS guard.
INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts)
SELECT gen_random_uuid(), e.id, '00000000-0000-4000-8000-000000000001'::uuid, e.workspace_id, e.sequence_number, 'pending', 0
FROM memory_events e
WHERE e.sequence_number IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM sync_outbox so WHERE so.event_id = e.id);

COMMIT;
