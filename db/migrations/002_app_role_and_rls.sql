-- 002: Phase 2 admin API auth + RLS
-- Idempotent migration for existing volumes. Creates a restricted application
-- role (continuum_app, NOBYPASSRLS) and replaces the over-broad RLS policies
-- with tenant-scoped policies driven by per-transaction GUCs:
--   app.org_ids        (uuid[])  - allowed organization ids
--   app.workspace_ids  (uuid[])  - allowed workspace ids
--   app.all_orgs       (boolean) - wildcard org access
--   app.all_workspaces (boolean) - wildcard workspace access
-- The API sets these via SET LOCAL inside each transaction; missing/empty
-- settings fail closed (no rows visible/writable).

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'continuum_app') THEN
        CREATE ROLE continuum_app LOGIN PASSWORD 'continuum_app' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
    END IF;
END
$$;

GRANT CONNECT ON DATABASE continuum TO continuum_app;
GRANT USAGE ON SCHEMA public TO continuum_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO continuum_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO continuum_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO continuum_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO continuum_app;

-- Helper functions (idempotent)
CREATE OR REPLACE FUNCTION app_all_orgs() RETURNS boolean
    LANGUAGE sql STABLE AS $$ SELECT current_setting('app.all_orgs', true) = 'true' $$;
CREATE OR REPLACE FUNCTION app_all_workspaces() RETURNS boolean
    LANGUAGE sql STABLE AS $$ SELECT current_setting('app.all_workspaces', true) = 'true' $$;
CREATE OR REPLACE FUNCTION app_org_ids() RETURNS uuid[]
    LANGUAGE sql STABLE AS $$
        SELECT COALESCE(NULLIF(current_setting('app.org_ids', true), '')::uuid[], '{}'::uuid[])
    $$;
CREATE OR REPLACE FUNCTION app_workspace_ids() RETURNS uuid[]
    LANGUAGE sql STABLE AS $$
        SELECT COALESCE(NULLIF(current_setting('app.workspace_ids', true), '')::uuid[], '{}'::uuid[])
    $$;

-- Drop old policies (names from original schema)
DROP POLICY IF EXISTS org_select ON organizations;
DROP POLICY IF EXISTS ws_select ON workspaces;
DROP POLICY IF EXISTS ws_mod ON workspaces;
DROP POLICY IF EXISTS proj_select ON projects;
DROP POLICY IF EXISTS proj_mod ON projects;
DROP POLICY IF EXISTS ag_select ON agents;
DROP POLICY IF EXISTS ag_mod ON agents;
DROP POLICY IF EXISTS me_select ON memory_events;
DROP POLICY IF EXISTS me_mod ON memory_events;
DROP POLICY IF EXISTS mem_select ON memories;
DROP POLICY IF EXISTS mem_mod ON memories;
DROP POLICY IF EXISTS mv_select ON memory_versions;
DROP POLICY IF EXISTS mv_mod ON memory_versions;
DROP POLICY IF EXISTS ev_select ON memory_evidence;
DROP POLICY IF EXISTS ev_mod ON memory_evidence;
DROP POLICY IF EXISTS vr_select ON verification_runs;
DROP POLICY IF EXISTS vr_mod ON verification_runs;
DROP POLICY IF EXISTS rel_select ON memory_relations;
DROP POLICY IF EXISTS rel_mod ON memory_relations;
DROP POLICY IF EXISTS mr_select ON memory_relations;
DROP POLICY IF EXISTS mr_mod ON memory_relations;
DROP POLICY IF EXISTS sess_select ON sessions;
DROP POLICY IF EXISTS sess_mod ON sessions;
DROP POLICY IF EXISTS ses_select ON sessions;
DROP POLICY IF EXISTS ses_mod ON sessions;
DROP POLICY IF EXISTS ck_select ON checkpoints;
DROP POLICY IF EXISTS ck_mod ON checkpoints;
DROP POLICY IF EXISTS cp_select ON checkpoints;
DROP POLICY IF EXISTS cp_mod ON checkpoints;
DROP POLICY IF EXISTS cp_select ON context_packages;
DROP POLICY IF EXISTS cp_mod ON context_packages;
DROP POLICY IF EXISTS ctp_select ON context_packages;
DROP POLICY IF EXISTS ctp_mod ON context_packages;
DROP POLICY IF EXISTS ci_select ON context_items;
DROP POLICY IF EXISTS ci_mod ON context_items;
DROP POLICY IF EXISTS cti_select ON context_items;
DROP POLICY IF EXISTS cti_mod ON context_items;
DROP POLICY IF EXISTS so_select ON sync_outbox;
DROP POLICY IF EXISTS so_mod ON sync_outbox;
DROP POLICY IF EXISTS sc_select ON sync_cursors;
DROP POLICY IF EXISTS sc_mod ON sync_cursors;
DROP POLICY IF EXISTS al_select ON audit_logs;
DROP POLICY IF EXISTS al_mod ON audit_logs;
DROP POLICY IF EXISTS emb_select ON memory_embeddings;
DROP POLICY IF EXISTS emb_mod ON memory_embeddings;
-- Also drop new-style names if re-run
DROP POLICY IF EXISTS tenant_isolation_organizations ON organizations;
DROP POLICY IF EXISTS tenant_isolation_workspaces ON workspaces;
DROP POLICY IF EXISTS tenant_isolation_projects ON projects;
DROP POLICY IF EXISTS tenant_isolation_agents ON agents;
DROP POLICY IF EXISTS tenant_isolation_memory_events ON memory_events;
DROP POLICY IF EXISTS tenant_isolation_memories ON memories;
DROP POLICY IF EXISTS tenant_isolation_memory_versions ON memory_versions;
DROP POLICY IF EXISTS tenant_isolation_memory_evidence ON memory_evidence;
DROP POLICY IF EXISTS tenant_isolation_verification_runs ON verification_runs;
DROP POLICY IF EXISTS tenant_isolation_memory_relations ON memory_relations;
DROP POLICY IF EXISTS tenant_isolation_sessions ON sessions;
DROP POLICY IF EXISTS tenant_isolation_checkpoints ON checkpoints;
DROP POLICY IF EXISTS tenant_isolation_context_packages ON context_packages;
DROP POLICY IF EXISTS tenant_isolation_context_items ON context_items;
DROP POLICY IF EXISTS tenant_isolation_sync_outbox ON sync_outbox;
DROP POLICY IF EXISTS tenant_isolation_sync_cursors ON sync_cursors;
DROP POLICY IF EXISTS tenant_isolation_audit_logs ON audit_logs;
DROP POLICY IF EXISTS tenant_isolation_memory_embeddings ON memory_embeddings;
DROP POLICY IF EXISTS tenant_isolation_devices ON devices;

-- Enable + force RLS
ALTER TABLE organizations ENABLE ROW LEVEL SECURITY;
ALTER TABLE organizations FORCE ROW LEVEL SECURITY;
ALTER TABLE workspaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspaces FORCE ROW LEVEL SECURITY;
ALTER TABLE projects ENABLE ROW LEVEL SECURITY;
ALTER TABLE projects FORCE ROW LEVEL SECURITY;
ALTER TABLE agents ENABLE ROW LEVEL SECURITY;
ALTER TABLE agents FORCE ROW LEVEL SECURITY;
ALTER TABLE devices ENABLE ROW LEVEL SECURITY;
ALTER TABLE devices FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_events FORCE ROW LEVEL SECURITY;
ALTER TABLE memories ENABLE ROW LEVEL SECURITY;
ALTER TABLE memories FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_versions FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_evidence ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_evidence FORCE ROW LEVEL SECURITY;
ALTER TABLE verification_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE verification_runs FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_relations ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_relations FORCE ROW LEVEL SECURITY;
ALTER TABLE sessions ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions FORCE ROW LEVEL SECURITY;
ALTER TABLE checkpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE checkpoints FORCE ROW LEVEL SECURITY;
ALTER TABLE context_packages ENABLE ROW LEVEL SECURITY;
ALTER TABLE context_packages FORCE ROW LEVEL SECURITY;
ALTER TABLE context_items ENABLE ROW LEVEL SECURITY;
ALTER TABLE context_items FORCE ROW LEVEL SECURITY;
ALTER TABLE sync_outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_outbox FORCE ROW LEVEL SECURITY;
ALTER TABLE sync_cursors ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_cursors FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_logs ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_logs FORCE ROW LEVEL SECURITY;

-- Organizations
CREATE POLICY tenant_isolation_organizations ON organizations
    USING (app_all_orgs() OR id = ANY(app_org_ids()))
    WITH CHECK (app_all_orgs() OR id = ANY(app_org_ids()));

-- Workspaces: visible by workspace id, or by org membership
CREATE POLICY tenant_isolation_workspaces ON workspaces
    USING (
        app_all_workspaces()
        OR id = ANY(app_workspace_ids())
        OR (organization_id IS NOT NULL AND (app_all_orgs() OR organization_id = ANY(app_org_ids())))
    )
    WITH CHECK (
        app_all_workspaces()
        OR id = ANY(app_workspace_ids())
        OR (organization_id IS NOT NULL AND (app_all_orgs() OR organization_id = ANY(app_org_ids())))
    );

-- Direct workspace_id tables
CREATE POLICY tenant_isolation_projects ON projects
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_agents ON agents
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memory_events ON memory_events
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memories ON memories
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memory_evidence ON memory_evidence
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memory_relations ON memory_relations
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_sessions ON sessions
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_context_packages ON context_packages
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_sync_outbox ON sync_outbox
    USING (EXISTS (SELECT 1 FROM memory_events e WHERE e.id = sync_outbox.event_id))
    WITH CHECK (EXISTS (SELECT 1 FROM memory_events e WHERE e.id = sync_outbox.event_id));
CREATE POLICY tenant_isolation_sync_cursors ON sync_cursors
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_audit_logs ON audit_logs
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()))
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));

-- Indirectly scoped tables (join through parent which is itself RLS-filtered)
CREATE POLICY tenant_isolation_memory_versions ON memory_versions
    USING (EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_versions.memory_id))
    WITH CHECK (EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_versions.memory_id));
CREATE POLICY tenant_isolation_verification_runs ON verification_runs
    USING (EXISTS (SELECT 1 FROM memories m WHERE m.id = verification_runs.memory_id))
    WITH CHECK (EXISTS (SELECT 1 FROM memories m WHERE m.id = verification_runs.memory_id));
CREATE POLICY tenant_isolation_checkpoints ON checkpoints
    USING (EXISTS (SELECT 1 FROM sessions s WHERE s.id = checkpoints.session_id))
    WITH CHECK (EXISTS (SELECT 1 FROM sessions s WHERE s.id = checkpoints.session_id));
CREATE POLICY tenant_isolation_context_items ON context_items
    USING (EXISTS (SELECT 1 FROM context_packages cp WHERE cp.id = context_items.context_id))
    WITH CHECK (EXISTS (SELECT 1 FROM context_packages cp WHERE cp.id = context_items.context_id));

-- devices: global registry; only wildcard tokens can see/write.
CREATE POLICY tenant_isolation_devices ON devices
    USING (app_all_workspaces() OR app_all_orgs())
    WITH CHECK (app_all_workspaces() OR app_all_orgs());

-- memory_embeddings is conditional on pgvector
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name='memory_embeddings') THEN
        EXECUTE 'ALTER TABLE memory_embeddings ENABLE ROW LEVEL SECURITY';
        EXECUTE 'ALTER TABLE memory_embeddings FORCE ROW LEVEL SECURITY';
        EXECUTE 'DROP POLICY IF EXISTS tenant_isolation_memory_embeddings ON memory_embeddings';
        EXECUTE $p$CREATE POLICY tenant_isolation_memory_embeddings ON memory_embeddings
            USING (EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_embeddings.memory_id))
            WITH CHECK (EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_embeddings.memory_id))$p$;
    END IF;
END
$$;
