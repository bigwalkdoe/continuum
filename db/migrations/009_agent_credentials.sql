-- 009: revocable agent credentials (issue #41 / #26)
--
-- Agent/service credentials are first-class, revocable, rotatable secrets bound
-- to an agent + workspace + an explicit capability set. Only a SHA-256 hash of
-- the bearer token is stored; the plaintext is returned exactly once at issue/
-- rotate time. Revocation is enforced immediately by the auth path (no cache),
-- so a revoked credential fails its very next request.
--
-- RLS follows the same tenant-GUC pattern as 002/006. The one exception is the
-- startup lookup: the auth middleware resolves a presented credential by its
-- token hash before the tenant GUCs are known, so `validate_credential` runs a
-- short-lived read-only transaction with `app.all_workspaces`/`app.all_orgs`
-- enabled and filters on the high-entropy token hash (a single indexed row).

BEGIN;

CREATE TABLE IF NOT EXISTS agent_credentials (
    id UUID PRIMARY KEY,
    agent_id UUID NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    organization_id UUID REFERENCES organizations(id) ON DELETE CASCADE,
    -- SHA-256 hex of the bearer token; the plaintext is never stored.
    token_hash TEXT NOT NULL UNIQUE,
    capabilities TEXT[] NOT NULL,
    manage_orgs BOOLEAN NOT NULL DEFAULT false,
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'revoked')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    revoked_by TEXT,
    replaced_by UUID REFERENCES agent_credentials(id) ON DELETE SET NULL,
    note TEXT
);

CREATE INDEX IF NOT EXISTS agent_credentials_agent_idx ON agent_credentials(agent_id);
CREATE INDEX IF NOT EXISTS agent_credentials_workspace_idx ON agent_credentials(workspace_id);
CREATE INDEX IF NOT EXISTS agent_credentials_active_idx
    ON agent_credentials(workspace_id) WHERE status = 'active';

-- Tenant isolation, mirroring the other child tables. Writes are scoped to the
-- principal's organizations/workspaces; the auth lookup is the documented
-- all-workspaces exception above.
DROP POLICY IF EXISTS tenant_isolation_agent_credentials ON agent_credentials;
CREATE POLICY tenant_isolation_agent_credentials ON agent_credentials
    USING (
        app_all_workspaces()
        OR workspace_id = ANY(app_workspace_ids())
        OR (organization_id IS NOT NULL AND organization_id = ANY(app_org_ids()))
    )
    WITH CHECK (
        app_all_workspaces()
        OR workspace_id = ANY(app_workspace_ids())
        OR (organization_id IS NOT NULL AND organization_id = ANY(app_org_ids()))
    );

-- RLS must be ENABLED for the policies above to be enforced. The app role
-- (continuum_app) is NOBYPASSRLS; without this the tenant policies are inert.
ALTER TABLE agent_credentials ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_credentials FORCE ROW LEVEL SECURITY;

-- Ensure the restricted app role can reach the new table (002 sets default
-- privileges, but be explicit for idempotency/replay).
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_credentials TO continuum_app;

COMMIT;