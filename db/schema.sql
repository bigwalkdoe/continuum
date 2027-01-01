-- Continuum PostgreSQL schema
-- Starting migration specification for the Continuum architecture (Architecture proposal v1.0).
-- The complete production controls listed in the spec must also be implemented:
-- Tenant-aware foreign key constraints.
-- Row-level security.
-- Scoped query helpers.
-- Explicit transaction boundaries.
-- Outbox event publication.
-- Optimistic concurrency control.
-- Retention and erasure policies.
-- Backup and restore verification.
-- Indexes for temporal and relational queries.
-- Encryption of sensitive memory payloads.
-- Note: pgvector and the hnsw extension must be installed for the vector and hnsw index parts.
-- If the vector extension is not available, the memory_embeddings table and its index will be skipped.
-- The CREATE EXTENSION statement is omitted here because the extension must be pre-installed on the target system.

-- Identity and workspace tables
CREATE TABLE organizations (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE workspaces (
    id UUID PRIMARY KEY,
    organization_id UUID REFERENCES organizations(id),
    name TEXT NOT NULL,
    scope TEXT NOT NULL DEFAULT 'personal',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Data integrity: prevent duplicate workspaces. NULL organization_id is
-- treated as a single "personal/no-org" bucket via a sentinel UUID so the
-- same name+scope cannot be created twice without an organization.
CREATE UNIQUE INDEX workspaces_org_name_scope_uidx
ON workspaces (
    COALESCE(organization_id, '00000000-0000-0000-0000-000000000000'::uuid),
    name,
    scope
);

CREATE TABLE projects (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    name TEXT NOT NULL,
    external_ref TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Composite key lets memories reference (project_id, workspace_id) so a
    -- project can never belong to a different workspace than its memories.
    CONSTRAINT projects_id_workspace_uk UNIQUE (id, workspace_id)
);

CREATE TABLE agents (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    name TEXT NOT NULL,
    adapter TEXT NOT NULL,
    identity_ref TEXT,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Registered devices that may operate against this deployment
CREATE TABLE devices (
    id UUID PRIMARY KEY,
    node_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX devices_node_idx ON devices(node_id);

-- Immutable memory event ledger
CREATE TABLE memory_events (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    project_id UUID REFERENCES projects(id),
    agent_id UUID REFERENCES agents(id),

    event_type TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_ref TEXT,

    sequence_number BIGINT,
    payload JSONB NOT NULL,
    -- Encrypted envelope for payload (Phase 2). When populated, `payload`
    -- holds a placeholder and the real plaintext is recovered by decrypting
    -- payload_encrypted under payload_wrapped_key / payload_kek_version.
    payload_encrypted TEXT,
    payload_kek_version TEXT,
    payload_wrapped_key TEXT,
    payload_hash TEXT NOT NULL,

    occurred_at TIMESTAMPTZ,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    schema_version INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX memory_events_workspace_time_idx
ON memory_events(workspace_id, recorded_at DESC);

CREATE INDEX memory_events_project_idx
ON memory_events(project_id, recorded_at DESC);

CREATE INDEX memory_events_workspace_occurred_idx
ON memory_events(workspace_id, occurred_at DESC)
WHERE occurred_at IS NOT NULL;

-- One event per sequence per workspace (migration 004).
CREATE UNIQUE INDEX memory_events_ws_seq_key
    ON memory_events (workspace_id, sequence_number);

-- Application-level and database-level controls must prohibit UPDATE and DELETE on the authoritative event ledger for normal application roles.
-- Administrative erasure workflows need a separately controlled mechanism for legally required data removal.

-- Structured memory
CREATE TABLE memories (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    project_id UUID,

    memory_type TEXT NOT NULL,
    title TEXT NOT NULL,
    content TEXT NOT NULL,

    -- Encrypted envelope for content (Phase 2). When populated, `content`
    -- holds a placeholder and the real plaintext is recovered by decrypting
    -- content_encrypted under content_wrapped_key / content_kek_version.
    content_encrypted TEXT,
    content_kek_version TEXT,
    content_wrapped_key TEXT,

    subject_key TEXT,
    predicate TEXT,

    lifecycle_status TEXT NOT NULL DEFAULT 'active',
    verification_status TEXT NOT NULL DEFAULT 'unverified',

    authority TEXT NOT NULL DEFAULT 'agent_observed',
    confidence NUMERIC(5,4),

    valid_from TIMESTAMPTZ,
    valid_until TIMESTAMPTZ,

    source_event_id UUID REFERENCES memory_events(id),
    supersedes_id UUID REFERENCES memories(id),

    metadata JSONB NOT NULL DEFAULT '{}',

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE(id, workspace_id),
    CONSTRAINT memories_project_workspace_fkey
        FOREIGN KEY (project_id, workspace_id) REFERENCES projects (id, workspace_id)
);

CREATE INDEX memories_scope_idx
ON memories(workspace_id, project_id, memory_type);

CREATE INDEX memories_workspace_created_idx
ON memories(workspace_id, created_at DESC);

CREATE INDEX memories_workspace_updated_idx
ON memories(workspace_id, updated_at DESC);

CREATE INDEX memories_validity_window_idx
ON memories(workspace_id, valid_from, valid_until);

-- Retention scan: expired memories ordered by expiration time (global + per-workspace).
CREATE INDEX IF NOT EXISTS memories_valid_until_idx
ON memories(valid_until)
WHERE valid_until IS NOT NULL;
CREATE INDEX memories_status_idx
ON memories(workspace_id, lifecycle_status, verification_status);

-- Data integrity: prevent duplicate memories.
-- 1) Exact content dedupe: same workspace+type+title+content cannot be inserted
--    twice. Applies only to plaintext rows; encrypted content is opaque and
--    cannot be indexed/deduped without leaking or re-encrypting plaintext.
CREATE UNIQUE INDEX memories_exact_dedupe_uidx
ON memories (workspace_id, memory_type, title, md5(content))
WHERE content_encrypted IS NULL;

-- 2) Semantic key dedupe: when subject_key+predicate are present, they must be unique per workspace.
CREATE UNIQUE INDEX memories_subject_predicate_uidx
ON memories (workspace_id, subject_key, predicate)
WHERE subject_key IS NOT NULL AND predicate IS NOT NULL;

-- Memory versions
CREATE TABLE memory_versions (
    id UUID PRIMARY KEY,
    memory_id UUID NOT NULL REFERENCES memories(id),
    version INTEGER NOT NULL,
    content TEXT NOT NULL,

    -- Encrypted envelope for the version's content (Phase 2). When populated,
    -- `content` holds a placeholder and the plaintext is stored only as
    -- ciphertext here.
    content_encrypted TEXT,
    content_kek_version TEXT,
    content_wrapped_key TEXT,

    metadata JSONB NOT NULL DEFAULT '{}',
    changed_by TEXT NOT NULL,
    change_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(memory_id, version)
);

-- Semantic embeddings (requires pgvector extension)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector') THEN
        CREATE TABLE memory_embeddings (
            id UUID PRIMARY KEY,
            memory_id UUID NOT NULL REFERENCES memories(id),
            embedding_model TEXT NOT NULL,
            dimensions INTEGER NOT NULL,
            embedding vector(1536) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE INDEX memory_embeddings_hnsw_idx
        ON memory_embeddings
        USING hnsw (embedding vector_cosine_ops);
    END IF;
END
$$;

-- Evidence and verification
CREATE TABLE memory_evidence (
    id UUID PRIMARY KEY,
    memory_id UUID NOT NULL,
    workspace_id UUID NOT NULL,
    event_id UUID REFERENCES memory_events(id),

    evidence_type TEXT NOT NULL,
    evidence_ref TEXT,
    evidence_hash TEXT,

    relationship TEXT NOT NULL,
    observed_at TIMESTAMPTZ,
    metadata JSONB NOT NULL DEFAULT '{}',

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (memory_id, workspace_id) REFERENCES memories(id, workspace_id)
);

CREATE TABLE verification_runs (
    id UUID PRIMARY KEY,
    memory_id UUID NOT NULL REFERENCES memories(id),
    verifier_type TEXT NOT NULL,
    result TEXT NOT NULL,
    score NUMERIC(5,4),
    explanation TEXT,
    evidence_ids UUID[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Knowledge relationships
CREATE TABLE memory_relations (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),

    source_memory_id UUID NOT NULL,
    target_memory_id UUID NOT NULL,

    relation_type TEXT NOT NULL,
    confidence NUMERIC(5,4),

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    FOREIGN KEY (source_memory_id, workspace_id) REFERENCES memories(id, workspace_id),
    FOREIGN KEY (target_memory_id, workspace_id) REFERENCES memories(id, workspace_id),
    UNIQUE(source_memory_id, target_memory_id, relation_type)
);

-- Relation types: DEPENDS_ON, SUPERSEDES, CONTRADICTS, SUPPORTS, DERIVED_FROM, BELONGS_TO, IMPLEMENTED_BY, BLOCKED_BY, RELATED_TO

-- Sessions and checkpoints
CREATE TABLE sessions (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    project_id UUID REFERENCES projects(id),
    agent_id UUID REFERENCES agents(id),

    external_session_id TEXT,
    status TEXT NOT NULL DEFAULT 'active',

    objective TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at TIMESTAMPTZ
);

CREATE TABLE checkpoints (
    id UUID PRIMARY KEY,
    session_id UUID NOT NULL REFERENCES sessions(id),
    sequence_number BIGINT NOT NULL,

    project_state JSONB NOT NULL,
    task_state JSONB NOT NULL,
    summary TEXT,

    source_event_cursor BIGINT,
    checksum TEXT NOT NULL,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE(session_id, sequence_number)
);

-- A checkpoint is a recoverable snapshot, not an independent truth source. It must be reconcilable against newer events.

-- Context compilation
CREATE TABLE context_packages (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    session_id UUID REFERENCES sessions(id),

    task_description TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    model TEXT NOT NULL DEFAULT 'v1',
    compiler_version TEXT NOT NULL,

    token_budget INTEGER NOT NULL,
    token_count INTEGER NOT NULL,

    manifest_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE context_items (
    context_id UUID NOT NULL REFERENCES context_packages(id),
    memory_id UUID NOT NULL REFERENCES memories(id),

    rank INTEGER NOT NULL,
    relevance_score NUMERIC(7,6),
    inclusion_reason TEXT NOT NULL,

    PRIMARY KEY(context_id, memory_id)
);

-- Synchronization and audit
CREATE TABLE sync_outbox (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES memory_events(id),
    node_id UUID NOT NULL,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    sequence_number BIGINT NOT NULL,
    sync_status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Claim lock for crashed consumers (migration 005) and the event
    -- payload retained for shipping.
    locked_at TIMESTAMPTZ,
    payload JSONB
);

CREATE INDEX sync_outbox_workspace_created_idx
ON sync_outbox(workspace_id, created_at);

CREATE UNIQUE INDEX sync_outbox_node_ws_seq_key
    ON sync_outbox (node_id, workspace_id, sequence_number);
CREATE UNIQUE INDEX sync_outbox_event_key
    ON sync_outbox (event_id);

CREATE TABLE sync_cursors (
    node_id UUID NOT NULL,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    last_acknowledged_sequence BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(node_id, workspace_id)
);

-- Persistent node identity for this installation. Used to tag sync outbox
-- entries and track sync acknowledgements across restarts. Generated once on
-- first initialization and reused thereafter; independent installations
-- receive distinct IDs so origin attribution and dedup remain correct.
CREATE TABLE node_identity (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    node_id UUID NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE audit_logs (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    actor_type TEXT NOT NULL,
    actor_id TEXT,
    action TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id UUID,
    outcome TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Webhook subscriptions and their deliveries. Subscriptions are per workspace
-- and filter on event type; deliveries are created in the same transaction as
-- the memory event that triggered them (see migration 015), so a delivery can
-- never be lost when the event commits.
CREATE TABLE webhook_subscriptions (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    url TEXT NOT NULL,
    -- JSON array of event types to fan out to; empty means all events.
    event_types JSONB NOT NULL DEFAULT '[]',
    -- Secret used to HMAC-sign deliveries. Stored as text; production should
    -- encrypt this column with the KEK provider before deployment.
    secret TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX webhook_subscriptions_workspace_idx ON webhook_subscriptions(workspace_id);

CREATE TABLE webhook_deliveries (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    subscription_id UUID NOT NULL REFERENCES webhook_subscriptions(id),
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    -- pending | delivering | succeeded | failed | dead
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
);

CREATE INDEX webhook_deliveries_due_idx
    ON webhook_deliveries(next_attempt_at)
    WHERE status IN ('pending', 'failed');
CREATE INDEX webhook_deliveries_subscription_idx
    ON webhook_deliveries(subscription_id, created_at DESC);

-- RLS for webhook tables is applied after the helper functions are defined
-- (see the end of this file); the tables themselves live above.

-- Trigger to prohibit UPDATE and DELETE on memory_events for non-admin roles.
-- Superusers and the literal admin role are permitted: both are administrators
-- by definition and may maintain append-only audit rows. The unprivileged app
-- role (continuum_app, NOSUPERUSER) remains blocked. The check is privilege-based
-- (not just a role-name check) so CI/superuser connections named differently
-- from "admin" are not falsely rejected.
CREATE OR REPLACE FUNCTION memory_events_protect()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' OR TG_OP = 'DELETE' THEN
        IF current_user <> 'admin'
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_roles
                WHERE rolname = current_user AND rolsuper
            )
        THEN
            RAISE EXCEPTION 'memory_events is immutable for non-admin roles';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS memory_events_immutable ON memory_events;
CREATE TRIGGER memory_events_immutable
BEFORE UPDATE OR DELETE ON memory_events
FOR EACH ROW EXECUTE FUNCTION memory_events_protect();

-- Revocable agent/service credentials (migration 009 / issue #41, #26).
-- Only a SHA-256 hash of the bearer token is stored; the plaintext is
-- returned exactly once at issue/rotate time. Revocation is enforced
-- immediately by the auth path. The auth middleware resolves a credential by
-- token hash before tenant GUCs are known, so its startup lookup runs a
-- short-lived read-only transaction with all-workspaces/all-orgs enabled.
CREATE TABLE agent_credentials (
    id UUID PRIMARY KEY,
    agent_id UUID NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    workspace_id UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    organization_id UUID REFERENCES organizations(id) ON DELETE CASCADE,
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

CREATE INDEX agent_credentials_agent_idx ON agent_credentials(agent_id);
CREATE INDEX agent_credentials_workspace_idx ON agent_credentials(workspace_id);
CREATE INDEX agent_credentials_active_idx
    ON agent_credentials(workspace_id) WHERE status = 'active';

-- Application role (used by the admin API). NOBYPASSRLS ensures RLS applies.
-- The role is created without a password; the deployment operator must set
-- one (e.g. ALTER ROLE continuum_app WITH PASSWORD '<strong secret>') before
-- the API connects, so a clean deployment never starts with a repository-
-- default credential.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'continuum_app') THEN
        CREATE ROLE continuum_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
    END IF;
END
$$;
GRANT CONNECT ON DATABASE continuum TO continuum_app;
GRANT USAGE ON SCHEMA public TO continuum_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO continuum_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO continuum_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO continuum_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO continuum_app;

-- Tenant GUC helpers (transaction-local settings set by the API).
CREATE OR REPLACE FUNCTION app_all_orgs() RETURNS boolean
    LANGUAGE sql STABLE AS $$ SELECT current_setting('app.all_orgs', true) = 'true' $$;
CREATE OR REPLACE FUNCTION app_all_workspaces() RETURNS boolean
    LANGUAGE sql STABLE AS $$ SELECT current_setting('app.all_workspaces', true) = 'true' $$;
CREATE OR REPLACE FUNCTION app_org_ids() RETURNS uuid[]
    LANGUAGE sql STABLE AS $$ SELECT COALESCE(NULLIF(current_setting('app.org_ids', true), '')::uuid[], '{}'::uuid[]) $$;
CREATE OR REPLACE FUNCTION app_workspace_ids() RETURNS uuid[]
    LANGUAGE sql STABLE AS $$ SELECT COALESCE(NULLIF(current_setting('app.workspace_ids', true), '')::uuid[], '{}'::uuid[]) $$;

-- Row-level security: enable + force on all tables
ALTER TABLE organizations ENABLE ROW LEVEL SECURITY; ALTER TABLE organizations FORCE ROW LEVEL SECURITY;
ALTER TABLE workspaces ENABLE ROW LEVEL SECURITY; ALTER TABLE workspaces FORCE ROW LEVEL SECURITY;
ALTER TABLE projects ENABLE ROW LEVEL SECURITY; ALTER TABLE projects FORCE ROW LEVEL SECURITY;
ALTER TABLE agents ENABLE ROW LEVEL SECURITY; ALTER TABLE agents FORCE ROW LEVEL SECURITY;
ALTER TABLE devices ENABLE ROW LEVEL SECURITY; ALTER TABLE devices FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_events ENABLE ROW LEVEL SECURITY; ALTER TABLE memory_events FORCE ROW LEVEL SECURITY;
ALTER TABLE memories ENABLE ROW LEVEL SECURITY; ALTER TABLE memories FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_versions ENABLE ROW LEVEL SECURITY; ALTER TABLE memory_versions FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_evidence ENABLE ROW LEVEL SECURITY; ALTER TABLE memory_evidence FORCE ROW LEVEL SECURITY;
ALTER TABLE verification_runs ENABLE ROW LEVEL SECURITY; ALTER TABLE verification_runs FORCE ROW LEVEL SECURITY;
ALTER TABLE memory_relations ENABLE ROW LEVEL SECURITY; ALTER TABLE memory_relations FORCE ROW LEVEL SECURITY;
ALTER TABLE sessions ENABLE ROW LEVEL SECURITY; ALTER TABLE sessions FORCE ROW LEVEL SECURITY;
ALTER TABLE checkpoints ENABLE ROW LEVEL SECURITY; ALTER TABLE checkpoints FORCE ROW LEVEL SECURITY;
ALTER TABLE context_packages ENABLE ROW LEVEL SECURITY; ALTER TABLE context_packages FORCE ROW LEVEL SECURITY;
ALTER TABLE context_items ENABLE ROW LEVEL SECURITY; ALTER TABLE context_items FORCE ROW LEVEL SECURITY;
ALTER TABLE sync_outbox ENABLE ROW LEVEL SECURITY; ALTER TABLE sync_outbox FORCE ROW LEVEL SECURITY;
ALTER TABLE agent_credentials ENABLE ROW LEVEL SECURITY; ALTER TABLE agent_credentials FORCE ROW LEVEL SECURITY;
ALTER TABLE sync_cursors ENABLE ROW LEVEL SECURITY; ALTER TABLE sync_cursors FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_logs ENABLE ROW LEVEL SECURITY; ALTER TABLE audit_logs FORCE ROW LEVEL SECURITY;
-- node_identity is a deployment-global singleton (local sync-node identity, one row, no tenant/workspace column), so it gets a single global policy rather than a tenant policy.
ALTER TABLE node_identity ENABLE ROW LEVEL SECURITY; ALTER TABLE node_identity FORCE ROW LEVEL SECURITY;

-- Tenant-scoped policies (fail closed when GUCs are unset/empty).
CREATE POLICY tenant_isolation_organizations ON organizations
    USING (app_all_orgs() OR id = ANY(app_org_ids()))
    WITH CHECK (app_all_orgs() OR id = ANY(app_org_ids()));
CREATE POLICY tenant_isolation_workspaces ON workspaces
    USING (app_all_workspaces() OR id = ANY(app_workspace_ids()) OR (organization_id IS NOT NULL AND (app_all_orgs() OR organization_id = ANY(app_org_ids()))))
    WITH CHECK (app_all_workspaces() OR id = ANY(app_workspace_ids()) OR (organization_id IS NOT NULL AND (app_all_orgs() OR organization_id = ANY(app_org_ids()))));
CREATE POLICY tenant_isolation_projects ON projects
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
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
CREATE POLICY tenant_isolation_memory_events ON memory_events
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memories ON memories
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memory_evidence ON memory_evidence
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memory_relations ON memory_relations
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_sessions ON sessions
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_context_packages ON context_packages
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_sync_outbox ON sync_outbox
    USING (EXISTS (SELECT 1 FROM memory_events e WHERE e.id = sync_outbox.event_id))
    WITH CHECK (EXISTS (SELECT 1 FROM memory_events e WHERE e.id = sync_outbox.event_id));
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
CREATE POLICY tenant_isolation_sync_cursors ON sync_cursors
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_audit_logs ON audit_logs
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids())) WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()));
CREATE POLICY tenant_isolation_memory_versions ON memory_versions
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_versions.memory_id AND m.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_versions.memory_id AND m.workspace_id = ANY(app_workspace_ids())));
CREATE POLICY tenant_isolation_verification_runs ON verification_runs
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = verification_runs.memory_id AND m.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = verification_runs.memory_id AND m.workspace_id = ANY(app_workspace_ids())));
CREATE POLICY tenant_isolation_checkpoints ON checkpoints
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM sessions s WHERE s.id = checkpoints.session_id AND s.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM sessions s WHERE s.id = checkpoints.session_id AND s.workspace_id = ANY(app_workspace_ids())));
CREATE POLICY tenant_isolation_context_items ON context_items
    USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM context_packages cp WHERE cp.id = context_items.context_id AND cp.workspace_id = ANY(app_workspace_ids())))
    WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM context_packages cp WHERE cp.id = context_items.context_id AND cp.workspace_id = ANY(app_workspace_ids())));
CREATE POLICY tenant_isolation_devices ON devices
    USING (app_all_workspaces() OR app_all_orgs()) WITH CHECK (app_all_workspaces() OR app_all_orgs());
-- Global policy for the node_identity singleton (no tenant dimension; deployment-wide identity).
CREATE POLICY node_identity_global ON node_identity
    FOR ALL USING (true) WITH CHECK (true);
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='public' AND table_name='memory_embeddings') THEN
        EXECUTE 'ALTER TABLE memory_embeddings ENABLE ROW LEVEL SECURITY';
        EXECUTE 'ALTER TABLE memory_embeddings FORCE ROW LEVEL SECURITY';
        EXECUTE 'DROP POLICY IF EXISTS tenant_isolation_memory_embeddings ON memory_embeddings';
        EXECUTE $p$CREATE POLICY tenant_isolation_memory_embeddings ON memory_embeddings
            USING (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_embeddings.memory_id AND m.workspace_id = ANY(app_workspace_ids())))
            WITH CHECK (app_all_workspaces() OR EXISTS (SELECT 1 FROM memories m WHERE m.id = memory_embeddings.memory_id AND m.workspace_id = ANY(app_workspace_ids())))$p$;
    END IF;
END
$$;

-- Webhook RLS (applied after the helper functions above).
ALTER TABLE webhook_subscriptions ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_subscriptions FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_webhook_subscriptions ON webhook_subscriptions
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on')
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on');

ALTER TABLE webhook_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_deliveries FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_webhook_deliveries ON webhook_deliveries
    USING (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on')
    WITH CHECK (app_all_workspaces() OR workspace_id = ANY(app_workspace_ids()) OR current_setting('app.trusted_worker', true) = 'on');
