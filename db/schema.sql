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
    payload_hash TEXT NOT NULL,

    occurred_at TIMESTAMPTZ,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    schema_version INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX memory_events_workspace_time_idx
ON memory_events(workspace_id, recorded_at DESC);

CREATE INDEX memory_events_project_idx
ON memory_events(project_id, recorded_at DESC);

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

CREATE INDEX memories_status_idx
ON memories(workspace_id, lifecycle_status, verification_status);

-- Memory versions
CREATE TABLE memory_versions (
    id UUID PRIMARY KEY,
    memory_id UUID NOT NULL REFERENCES memories(id),
    version INTEGER NOT NULL,
    content TEXT NOT NULL,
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
    sequence_number BIGINT NOT NULL,
    sync_status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(node_id, sequence_number)
);

CREATE TABLE sync_cursors (
    node_id UUID NOT NULL,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    last_acknowledged_sequence BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(node_id, workspace_id)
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

-- Trigger to prohibit UPDATE and DELETE on memory_events for non-admin roles
CREATE OR REPLACE FUNCTION memory_events_protect()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' OR TG_OP = 'DELETE' THEN
        IF current_user <> 'admin' THEN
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

-- Row-level security: enable on all tables
ALTER TABLE organizations ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE projects ENABLE ROW LEVEL SECURITY;
ALTER TABLE agents ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE memories ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_versions ENABLE ROW LEVEL SECURITY;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector') THEN
        ALTER TABLE memory_embeddings ENABLE ROW LEVEL SECURITY;
    END IF;
END
$$;
ALTER TABLE memory_evidence ENABLE ROW LEVEL SECURITY;
ALTER TABLE verification_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_relations ENABLE ROW LEVEL SECURITY;
ALTER TABLE sessions ENABLE ROW LEVEL SECURITY;
ALTER TABLE checkpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE context_packages ENABLE ROW LEVEL SECURITY;
ALTER TABLE context_items ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_cursors ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_logs ENABLE ROW LEVEL SECURITY;

-- Simple policies restricting rows to the workspace given by the custom GUC app.workspace_id
-- This is a starting point; production will need a proper auth integration.
CREATE POLICY org_select ON organizations FOR SELECT USING (true);
CREATE POLICY ws_select ON workspaces FOR SELECT USING (id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ws_mod ON workspaces FOR ALL USING (id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY proj_select ON projects FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY proj_mod ON projects FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ag_select ON agents FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ag_mod ON agents FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY me_select ON memory_events FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY me_mod ON memory_events FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY mem_select ON memories FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY mem_mod ON memories FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY mv_select ON memory_versions FOR SELECT USING (memory_id IN (SELECT id FROM memories WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY mv_mod ON memory_versions FOR ALL USING (memory_id IN (SELECT id FROM memories WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector') THEN
        EXECUTE 'CREATE POLICY emb_select ON memory_embeddings FOR SELECT USING (memory_id IN (SELECT id FROM memories WHERE workspace_id = current_setting(''app.workspace_id'', true)::uuid))';
        EXECUTE 'CREATE POLICY emb_mod ON memory_embeddings FOR ALL USING (memory_id IN (SELECT id FROM memories WHERE workspace_id = current_setting(''app.workspace_id'', true)::uuid))';
    END IF;
END
$$;
CREATE POLICY ev_select ON memory_evidence FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ev_mod ON memory_evidence FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY vr_select ON verification_runs FOR SELECT USING (memory_id IN (SELECT id FROM memories WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY vr_mod ON verification_runs FOR ALL USING (memory_id IN (SELECT id FROM memories WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY mr_select ON memory_relations FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY mr_mod ON memory_relations FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ses_select ON sessions FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ses_mod ON sessions FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY cp_select ON checkpoints FOR SELECT USING (session_id IN (SELECT id FROM sessions WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY cp_mod ON checkpoints FOR ALL USING (session_id IN (SELECT id FROM sessions WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY ctp_select ON context_packages FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY ctp_mod ON context_packages FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY cti_select ON context_items FOR SELECT USING (context_id IN (SELECT id FROM context_packages WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY cti_mod ON context_items FOR ALL USING (context_id IN (SELECT id FROM context_packages WHERE workspace_id = current_setting('app.workspace_id', true)::uuid));
CREATE POLICY so_select ON sync_outbox FOR SELECT USING (true);
CREATE POLICY so_mod ON sync_outbox FOR ALL USING (true);
CREATE POLICY sc_select ON sync_cursors FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY sc_mod ON sync_cursors FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY al_select ON audit_logs FOR SELECT USING (workspace_id = current_setting('app.workspace_id', true)::uuid);
CREATE POLICY al_mod ON audit_logs FOR ALL USING (workspace_id = current_setting('app.workspace_id', true)::uuid);

-- Extra indexes for temporal and relational queries
CREATE INDEX memory_events_recorded_at_idx ON memory_events(recorded_at);
CREATE INDEX memories_lifecycle_status_idx ON memories(lifecycle_status);
CREATE INDEX verification_runs_memory_id_idx ON verification_runs(memory_id);
CREATE INDEX context_items_rank_idx ON context_items(rank);
CREATE INDEX sync_outbox_sync_status_idx ON sync_outbox(sync_status);
CREATE INDEX audit_logs_workspace_id_idx ON audit_logs(workspace_id);
