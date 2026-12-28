CONTINUUM - Technical Architecture & Product Specification

(Architecture proposal v1.0) (Universal agent support) (Hybrid deployment)

Product category: Agent Continuity Infrastructure (ACI)

Product objective: Build an independent infrastructure layer that gives AI agents durable memory, verifiable knowledge, persistent operational state and cross-session continuity, regardless of which model, agent framework or execution environment they use.

Architectural principle: The agent should never be the authoritative owner of its own memory. Continuum should own the memory, establish its validity, compile relevant context and reconcile changes made by agents.

1. Executive architecture decision

I recommend building Continuum as a Rust-based distributed system with a local-first execution architecture, PostgreSQL as the authoritative persistence layer and MCP as the first universal agent integration protocol.

The architecture should have three distinct planes:

(Plane 1)

Memory plane

Captures, stores, indexes, relates and maintains information.

Events · Facts · Episodes · Decisions · Procedures · Knowledge graph


---

(Plane 2)

Continuity plane

Reconstructs operational state and supplies the correct context to agents.

Context compilation · Session recovery · State reconciliation · Verification


---

(Plane 3)

Control plane

Controls access, policies, synchronization, governance and execution requirements.

Identity · Permissions · Policy enforcement · Audit · Cloud synchronization

These planes should be logically separated but initially deployed as a modular monolith with independently scalable workers.

This avoids premature microservice complexity while retaining clear extraction boundaries.

Non-negotiable engineering principles

1. PostgreSQL is the authoritative source of truth.
2. Original memory events are immutable.
3. Derived memories are versioned and traceable.
4. No memory is considered verified merely because an agent generated it.
5. Project, user, workspace and organisation scopes must never leak.
6. Agent integrations must be replaceable.
7. Local operation must not depend on cloud availability.
8. Context must be task-specific, not a dump of historical conversations.
9. Contradictions must be detected and resolved explicitly.
10. Memory operations must be observable and auditable.


---

2. Product differentiation

Continuum should not compete on the number of embeddings it can store.

It should compete on how reliably it reconstructs the state of an agent's world.

Proposed differentiating capabilities

Capability	Implementation	Value

Temporal memory	Versioned facts and validity intervals	Knows what was true when
Evidence-backed memory	Provenance and verification records	Reduces hallucinated memories
Continuity checkpoints	Recoverable session state	Resumes unfinished work
Context compilation	Task-aware context packages	Reduces irrelevant context
Contradiction resolution	Conflict detection and resolution workflows	Prevents stale instructions
Memory enforcement	Policy-aware context gates	Makes critical context difficult to bypass
Cross-agent continuity	Shared scoped memory	Agents inherit project knowledge
Hybrid continuity	Local-first storage and encrypted synchronization	Resilient across environments
Memory observability	Retrieval and quality metrics	Makes memory performance measurable


The key architectural innovation: Memory-to-Execution Traceability

Every important memory should be traceable through this chain:

Source event

User instruction, tool output, commit or observation

Memory assertion

Structured knowledge extracted from the source

Verification

Evidence, confidence, validity and authority

Context package

Knowledge selected for a particular task

Execution outcome

Agent action and observed result

This gives you a complete audit trail from an original instruction to an agent's eventual action.

A future product could answer:

- Why did the agent make this decision?
- Which instruction influenced it?
- Was that instruction still valid?
- What evidence supported the decision?
- Did the agent follow the compiled context?
- What changed after execution?

That is a much more defensible product than a conventional memory database.

3. Complete technical architecture

3.1 System topology

Continuum system topology

Agent ecosystem

OpenCode · Codex · Claude Code · IDE agents · Custom agents · Autonomous workflows

Integration gateway

MCP · REST API · SDKs · Agent hooks · Webhooks

Context compiler

Retrieval and ranking

Memory ingestion

Extraction and normalization

Verification engine

Evidence and conflicts

Continuity engine

Checkpoints and recovery

Memory persistence layer

PostgreSQL · pgvector · Immutable event ledger · Relational knowledge graph

Hybrid synchronization layer

Encrypted replication · Conflict resolution · Cloud backup · Device identity

Cloud control plane

Tenant management · Synchronization coordination · Policy distribution · Administration

The diagram represents logical components, not mandatory network hops. Local deployments can run the gateway, compiler and persistence layer on the same machine.

3.2 Deployment architecture

Hybrid deployment needs two independently useful environments.

image_group{"query":["minimal professional developer workstation local server terminal database infrastructure dark desk"],"aspect_ratio":"5:4","layout":"carousel","num_per_query":1}

Local Continuum Node

- Local PostgreSQL.
- Local memory engine.
- MCP endpoint.
- Context compilation.
- Local encryption keys.
- Offline operation.

image_group{"query":["enterprise cloud infrastructure server racks data center architecture"],"aspect_ratio":"5:4","layout":"carousel","num_per_query":1}

Continuum Cloud

- Account and device registry.
- Encrypted synchronization.
- Workspace coordination.
- Backup and recovery.
- Enterprise policy distribution.
- Multi-device continuity.

Local-first operation

The local node should continue functioning when:

- The internet connection disappears.
- The cloud service is unavailable.
- A remote model provider is unavailable.
- A different model is selected.
- An agent process restarts.
- A machine is temporarily disconnected.

Cloud synchronization should be asynchronous.

Never make a local memory write dependent on a successful cloud round trip.

Hybrid synchronization model

Use a local-first, event-based replication architecture.

Each node generates uniquely identified events:

{
  "event_id": "019b...",
  "node_id": "node_01",
  "sequence": 10542,
  "workspace_id": "ws_01",
  "event_type": "memory.created",
  "schema_version": 1,
  "created_at": "2026-12-18T09:00:00Z",
  "payload_hash": "sha256:...",
  "payload": {}
}

The cloud tracks acknowledged sequence numbers per node and workspace.

Important rules:

- Use UUIDv7 event identifiers.
- Enforce idempotency.
- Preserve event ordering within a node.
- Use explicit causality metadata for cross-node changes.
- Use tombstones for deletions.
- Never silently resolve conflicting authoritative decisions.
- Maintain a durable synchronization cursor.

For simultaneous edits, distinguish between two operations:

1. Concurrent updates to descriptive knowledge can use deterministic merge rules.
2. Conflicting instructions or architectural decisions require an explicit resolution record.

Do not use last-write-wins for important decisions.

Encryption design: Use TLS in transit and envelope encryption at rest. For cloud synchronization, encrypt sensitive payloads on the client before transmission. The cloud should ideally coordinate opaque encrypted event payloads, with tenant-scoped keys and versioned key rotation. Avoid pretending that a cloud service can perform full semantic retrieval over opaque ciphertext without an explicit trusted-compute or client-side indexing design.


---

3.3 Internal subsystem responsibilities

Subsystem	Responsibility	Initial implementation

Ingestion	Accept events and observations	Rust
Normalizer	Convert input to canonical event schema	Rust
Extractor	Produce memory candidates	LLM adapter
Memory core	Manage memory lifecycle	Rust
Retrieval	Search and rank memories	PostgreSQL + pgvector
Graph engine	Manage relationships	PostgreSQL
Context compiler	Construct task packages	Rust
Verification	Evaluate evidence and assertions	Rust
Continuity	Manage sessions and checkpoints	Rust
Governance	Apply memory and access policies	Rust
Sync	Replicate local events	Rust
MCP server	Expose agent capabilities	Rust
Admin API	Manage workspaces and devices	Axum


A critical design separation

The LLM should not directly own the memory database.

Use the LLM for:

- Candidate fact extraction.
- Semantic classification.
- Memory relevance assessment.
- Summarisation.
- Suggested conflict resolution.

Use deterministic application code for:

- Permission checks.
- Memory scope.
- Event persistence.
- Version management.
- Evidence linkage.
- Synchronization.
- Audit logging.
- Policy enforcement.

This separation limits the consequences of model errors.

3.4 Memory lifecycle state machine

Memory records should have explicit states.

Candidate

Extracted but not yet accepted

Accepted

Valid memory with provenance

Verified / Unverified

Evidence assessment is explicit

Active

Eligible for retrieval

Contested

Conflicting information

Superseded

Replaced by newer knowledge

Archived

Historical, not normally retrieved

A memory's verification status and lifecycle status should be separate fields. An unverified but user-confirmed preference, for example, should not be confused with a repository fact that requires technical verification.

Also distinguish memory deletion from memory supersession. Deletion is a data-governance operation; supersession preserves historical knowledge.


---

4. Memory data model

The database design is one of the most important decisions in this project.

I recommend PostgreSQL with these initial schemas:

identity
workspaces
memory
knowledge
continuity
verification
sync
audit

Use relational constraints for integrity and pgvector for semantic retrieval.

Do not make the knowledge graph a separate database in the first release.

4.1 Core entity relationships

erDiagram
    ORGANIZATIONS ||--o{ WORKSPACES : owns
    WORKSPACES ||--o{ PROJECTS : contains
    WORKSPACES ||--o{ AGENTS : registers
    WORKSPACES ||--o{ MEMORY_EVENTS : records
    MEMORY_EVENTS ||--o{ MEMORIES : produces
    MEMORIES ||--o{ MEMORY_EVIDENCE : supported_by
    MEMORIES ||--o{ MEMORY_RELATIONS : source
    MEMORIES ||--o{ MEMORY_RELATIONS : target
    MEMORIES ||--o{ MEMORY_VERSIONS : versions
    PROJECTS ||--o{ SESSIONS : contains
    SESSIONS ||--o{ CHECKPOINTS : snapshots
    CHECKPOINTS ||--o{ CONTEXT_PACKAGES : reconstructs
    CONTEXT_PACKAGES ||--o{ CONTEXT_ITEMS : contains
    AGENTS ||--o{ SESSIONS : operates
    MEMORY_EVENTS ||--o{ SYNC_OUTBOX : replicates
    MEMORIES ||--o{ VERIFICATION_RUNS : verified_by

4.2 Database schema

Below is the proposed logical schema. It is a starting migration specification, not a complete production migration: indexes, triggers, partitioning, retention and row-level security policies must also be implemented.

Identity and workspace tables

CREATE EXTENSION IF NOT EXISTS vector;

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
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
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

Immutable memory event ledger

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

Application-level and database-level controls must prohibit UPDATE and DELETE on the authoritative event ledger for normal application roles. Administrative erasure workflows need a separately controlled mechanism for legally required data removal.

Structured memory

CREATE TABLE memories (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    project_id UUID REFERENCES projects(id),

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
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX memories_scope_idx
ON memories(workspace_id, project_id, memory_type);

CREATE INDEX memories_status_idx
ON memories(workspace_id, lifecycle_status, verification_status);

Memory versions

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

Semantic embeddings

Use a separate embedding table so different embedding models and dimensions can coexist.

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

For production, the example uses a fixed 1536-dimensional embedding column. If supporting multiple dimensions, create separate tables or model-specific partitions. Do not silently mix incompatible embeddings.

Hybrid retrieval and ranking (issue #20)

The active retrieval engine combines several signals into one explainable
score rather than relying on lexical substring matching alone:

- **Lexical** overlap between the task and the memory text (token overlap).
- **Semantic** cosine similarity between the task and memory embeddings. When
  pgvector is available, similarities come from the `memory_embeddings`
  candidate path (`embedding <=> query`, filtered by workspace and lifecycle);
  otherwise they are computed in-process by the configured
  [`EmbeddingProvider`](crates/retrieval/src/lib.rs). The hash provider is a
  deterministic stand-in for tests/offline use; plug in a model-backed
  provider for real semantic coverage.
- **Recency**, **confidence**, **lifecycle** (Active/Verified eligible), and
  **provenance** (authority) signals.

`HybridRetrievalEngine` (crates/retrieval) blends these with configurable
weights (default lexical 0.30, semantic 0.35, recency 0.15, confidence 0.10,
lifecycle 0.10, authority 0.05) as a weighted mean over the components
present, renormalizing when a component is unavailable (for example when no
embedding provider is configured). Every result exposes its per-component
scores and total in `inclusion_reason` for explainability. Candidate
generation and all ranking are filtered to the caller's workspace before any
result is exposed, and PostgreSQL row-level security enforces tenant
isolation at the data layer.

Evidence and verification

CREATE TABLE memory_evidence (
    id UUID PRIMARY KEY,
    memory_id UUID NOT NULL REFERENCES memories(id),
    event_id UUID REFERENCES memory_events(id),

    evidence_type TEXT NOT NULL,
    evidence_ref TEXT,
    evidence_hash TEXT,

    relationship TEXT NOT NULL,
    observed_at TIMESTAMPTZ,
    metadata JSONB NOT NULL DEFAULT '{}',

    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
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

Evidence records should distinguish supporting, contradicting and contextual evidence. Verification runs should be append-only.

Knowledge relationships

CREATE TABLE memory_relations (
    id UUID PRIMARY KEY,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),

    source_memory_id UUID NOT NULL REFERENCES memories(id),
    target_memory_id UUID NOT NULL REFERENCES memories(id),

    relation_type TEXT NOT NULL,
    confidence NUMERIC(5,4),

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE(source_memory_id, target_memory_id, relation_type)
);

Examples of relationship types:

DEPENDS_ON
SUPERSEDES
CONTRADICTS
SUPPORTS
DERIVED_FROM
BELONGS_TO
IMPLEMENTED_BY
BLOCKED_BY
RELATED_TO

Sessions and checkpoints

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

A checkpoint is a recoverable snapshot, not an independent truth source. It must be reconcilable against newer events.

Context compilation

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

Synchronization and audit

CREATE TABLE sync_outbox (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES memory_events(id),
    node_id UUID NOT NULL,
    workspace_id UUID NOT NULL REFERENCES workspaces(id),
    sequence_number BIGINT NOT NULL,
    sync_status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX sync_outbox_node_ws_seq_key
    ON sync_outbox (node_id, workspace_id, sequence_number);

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

Additional production database requirements

The schema must be accompanied by:

- Tenant-aware foreign key constraints.
- Row-level security.
- Scoped query helpers.
- Explicit transaction boundaries.
- Outbox event publication.
- Optimistic concurrency control.
- Retention and erasure policies.
- Backup and restore verification.
- Indexes for temporal and relational queries.
- Encryption of sensitive memory payloads.

One particularly important rule: a foreign key to a memory ID does not prove that the memory belongs to the same workspace. Enforce same-workspace relationships with composite foreign keys or equivalent database constraints.


---

5. Context compiler specification

This subsystem constructs task-specific context packages from verified memories.

5.1 Purpose

Given a task description and policy version, the compiler selects the memories that are relevant to the task, resolves contradictions, enforces the token budget, and emits a versioned context package with ranked items.

5.2 Inputs

1. task_description TEXT NOT NULL
2. policy_version TEXT NOT NULL
3. compiler_version TEXT NOT NULL
4. token_budget INTEGER NOT NULL

5.3 Processing steps

1. Scope resolution. Determine the scope (workspace, project, session) from the task. Every selected memory must belong to the same workspace.
2. Candidate selection. Retrieve memories for the scope. Order by relevance score, recency and scope fit.
3. Contradiction resolution. Find contradicting relations among the selected memories. Conflicting memories may not appear in the same context package unless a resolution record exists.
4. Token budget. Compute the token count of the assembled items. If the total exceeds token_budget, drop the lowest-ranked items until the count fits.
5. Package assembly. Create the context package row with task_description, policy_version, compiler_version, token_budget, token_count and manifest_hash. Create one context item row per included memory with rank, relevance_score and inclusion_reason.

5.4 Versioning

The manifest_hash is computed from task_description, policy_version, compiler_version, the ordered list of included memory ids and the item ranks. The compiler version identifies the algorithm that produced the package.

5.5 Rules

1. Context must be task-specific, not a dump of historical conversations.
2. Only active or verified memories are eligible unless a resolution record allows otherwise.
3. A context item must not link to a memory from another workspace.

## Database upgrades

Fresh installations run `db/schema.sql` (the consolidated current schema).
Existing installations that are behind the current migration head apply the
chained scripts in `db/migrations/` in filename order (001 through 007); each
is idempotent or additive and expects the base tables from `schema.sql` to be
present. Supported starting points are any prior release whose schema is a
prefix of this chain; the migration chain has been verified to upgrade a
pre-007 schema to HEAD while preserving memories, evidence, relations,
sessions and sync state, and to backfill the `context_packages.model` column.

Migration-chain tests (`postgres_migration_chain_applies_cleanly_on_base` and
`postgres_migration_upgrade_preserves_data_and_backfills` in the admin-api
crate) build a scratch database, apply the base schema plus the full chain,
seed rows across the main domains, and assert that upgrading to HEAD preserves
the data and that re-applying 001-006 is a no-op. Additive migrations are
forward-only and are not re-runnable; a migration failure fails the test run
and therefore CI.
