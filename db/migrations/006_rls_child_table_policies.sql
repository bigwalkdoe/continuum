-- 006_rls_child_table_policies.sql
--
-- Child tables (memory_versions, verification_runs, checkpoints, context_items)
-- previously used EXISTS(parent) policies that did not consult the tenant GUCs.
-- That let a principal scoped to workspace A read/write a child row whose parent
-- memory/session/package lived in workspace B, as long as the parent existed.
--
-- Replace them with policies that scope through the parent's workspace_id.
-- memory_embeddings gets the same treatment when the table exists (pgvector).

BEGIN;

SELECT set_config('app.all_workspaces', 'true', true);
SELECT set_config('app.all_orgs', 'true', true);

DROP POLICY IF EXISTS tenant_isolation_memory_versions ON memory_versions;
CREATE POLICY tenant_isolation_memory_versions ON memory_versions
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_versions.memory_id AND m.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_versions.memory_id AND m.workspace_id = ANY(app_workspace_ids())));

DROP POLICY IF EXISTS tenant_isolation_verification_runs ON verification_runs;
CREATE POLICY tenant_isolation_verification_runs ON verification_runs
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = verification_runs.memory_id AND m.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = verification_runs.memory_id AND m.workspace_id = ANY(app_workspace_ids())));

DROP POLICY IF EXISTS tenant_isolation_checkpoints ON checkpoints;
CREATE POLICY tenant_isolation_checkpoints ON checkpoints
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM sessions s WHERE s.id = checkpoints.session_id AND s.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM sessions s WHERE s.id = checkpoints.session_id AND s.workspace_id = ANY(app_workspace_ids())));

DROP POLICY IF EXISTS tenant_isolation_context_items ON context_items;
CREATE POLICY tenant_isolation_context_items ON context_items
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM context_packages cp WHERE cp.id = context_items.context_id AND cp.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM context_packages cp WHERE cp.id = context_items.context_id AND cp.workspace_id = ANY(app_workspace_ids())));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name='memory_embeddings') THEN
        DROP POLICY IF EXISTS tenant_isolation_memory_embeddings ON memory_embeddings;
        EXECUTE $p$CREATE POLICY tenant_isolation_memory_embeddings ON memory_embeddings
            USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_embeddings.memory_id AND m.workspace_id = ANY(app_workspace_ids())))
            WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_embeddings.memory_id AND m.workspace_id = ANY(app_workspace_ids())))$p$;
    END IF;
END
$$;

COMMIT;