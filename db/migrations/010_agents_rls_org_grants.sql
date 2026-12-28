-- 010: honor organization grants in RLS for `agents` and `agent_credentials`.
--
-- Addresses review findings on #42:
--   * the `agents` policy (from 002) allowed only all-workspaces or explicit
--     workspace IDs -- not organization grants -- so an org-scoped admin could
--     not see agents (and therefore could not issue credentials for them).
--   * the `agent_credentials` policy (from 009) lacked the all-organizations
--     wildcard, so an all_orgs principal could not list/revoke org-owned rows.
-- Both now mirror the organization-aware `workspaces` policy.

BEGIN;

DROP POLICY IF EXISTS tenant_isolation_agents ON agents;
CREATE POLICY tenant_isolation_agents ON agents
    USING (
        app_all_workspaces()
        OR workspace_id = ANY(app_workspace_ids())
        OR EXISTS (
            SELECT 1 FROM workspaces w
            WHERE w.id = agents.workspace_id
              AND w.organization_id IS NOT NULL
              AND (app_all_orgs() OR w.organization_id = ANY(app_org_ids()))
        )
    )
    WITH CHECK (
        app_all_workspaces()
        OR workspace_id = ANY(app_workspace_ids())
        OR EXISTS (
            SELECT 1 FROM workspaces w
            WHERE w.id = agents.workspace_id
              AND w.organization_id IS NOT NULL
              AND (app_all_orgs() OR w.organization_id = ANY(app_org_ids()))
        )
    );

DROP POLICY IF EXISTS tenant_isolation_agent_credentials ON agent_credentials;
CREATE POLICY tenant_isolation_agent_credentials ON agent_credentials
    USING (
        app_all_workspaces()
        OR app_all_orgs()
        OR workspace_id = ANY(app_workspace_ids())
        OR (organization_id IS NOT NULL AND organization_id = ANY(app_org_ids()))
    )
    WITH CHECK (
        app_all_workspaces()
        OR app_all_orgs()
        OR workspace_id = ANY(app_workspace_ids())
        OR (organization_id IS NOT NULL AND organization_id = ANY(app_org_ids()))
    );

COMMIT;