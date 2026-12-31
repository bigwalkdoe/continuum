-- 009_node_identity_rls.sql
--
-- Enable RLS on the node_identity singleton with a global policy.
--
-- node_identity holds the deployment's local sync-node identity (one row, no
-- tenant/workspace column). It is therefore not tenant-scoped data; a single
-- global policy governs it rather than a per-tenant policy. This keeps every
-- table RLS-managed (no table left with RLS disabled) without misrepresenting
-- a global config row as tenant data.
--
-- Idempotent: safe to re-run.

ALTER TABLE node_identity ENABLE ROW LEVEL SECURITY;
ALTER TABLE node_identity FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS node_identity_global ON node_identity;
CREATE POLICY node_identity_global ON node_identity
    FOR ALL USING (true) WITH CHECK (true);