-- 003: Data-integrity constraints
--
-- Purpose:
-- - prevent duplicate workspaces/memories
-- - preserve tenant isolation (RLS remains enabled/forced; no policy changes here)
--
-- IMPORTANT:
-- - This migration will FAIL if existing duplicates exist.
-- - Run db/audit/data_integrity_audit.sql and db/audit/data_integrity_dry_run.sql first.
-- - Take/verify backup before applying.
--
-- Status: Phase 1 (audit) and Phase 2 (dry-run cleanup) are complete; these
-- constraints are also part of db/schema.sql for fresh installs. This
-- migration remains the incremental path for existing volumes.

BEGIN;

-- Workspaces: prevent duplicate names within the same organization.
-- NULL organization_id is treated as a single "personal/no-org" bucket.
CREATE UNIQUE INDEX IF NOT EXISTS workspaces_org_name_scope_uidx
ON workspaces (
    COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
    name,
    scope
);

-- Memories: prevent exact duplicate candidate/content rows per workspace.
-- This is a conservative guard for accidental duplicate inserts.
-- If legitimate duplicates are required, replace with an idempotency key column.
CREATE UNIQUE INDEX IF NOT EXISTS memories_exact_dedupe_uidx
ON memories (workspace_id, memory_type, title, md5(content));

-- Memories: canonical semantic key when subject_key/predicate are present.
CREATE UNIQUE INDEX IF NOT EXISTS memories_subject_predicate_uidx
ON memories (workspace_id, subject_key, predicate)
WHERE subject_key IS NOT NULL AND predicate IS NOT NULL;

COMMIT;
