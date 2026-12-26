-- 007_node_identity.sql
-- Persistent node identity for sync origin tracking and acknowledgement.
--
-- Each installation gets a unique node ID so independent deployments no
-- longer share the legacy fixed identity (00000000-0000-4000-8000-000000000001).
-- Existing sync_outbox and sync_cursors rows are re-pointed to the new
-- identity so pending events and cursors remain usable.

BEGIN;

SELECT set_config('app.all_workspaces', 'true', true);
SELECT set_config('app.all_orgs', 'true', true);

CREATE TABLE IF NOT EXISTS node_identity (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    node_id UUID NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Insert a unique node ID if none exists. Idempotent via UNIQUE constraint.
INSERT INTO node_identity (node_id)
SELECT gen_random_uuid()
WHERE NOT EXISTS (SELECT 1 FROM node_identity)
ON CONFLICT (node_id) DO NOTHING;

-- Re-point existing sync rows from the legacy shared node identity to the
-- new installation-specific identity.
WITH new_identity AS (
    SELECT node_id FROM node_identity LIMIT 1
)
UPDATE sync_outbox so
SET node_id = ni.node_id
FROM new_identity ni
WHERE so.node_id = '00000000-0000-4000-8000-000000000001'::uuid;

WITH new_identity AS (
    SELECT node_id FROM node_identity LIMIT 1
)
UPDATE sync_cursors sc
SET node_id = ni.node_id
FROM new_identity ni
WHERE sc.node_id = '00000000-0000-4000-8000-000000000001'::uuid;

COMMIT;
