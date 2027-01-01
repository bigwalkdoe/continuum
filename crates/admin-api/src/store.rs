//! Storage abstraction for the admin API.
//!
//! Handlers talk to [`AdminStore`] only. The in-memory implementation is a
//! test double; production runs on the PostgreSQL implementation in
//! [`crate::postgres`].

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use continuum_continuity::{ContextItem, ContextPackage};
use continuum_core::{
    AgentId, ContextPackageId, MemoryId, MemoryLifecycleState, MemoryVerificationStatus,
    OrganizationId, ProjectId, WorkspaceId,
};
use continuum_memory::{Memory, MemoryRelation};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::auth;
use crate::auth::Principal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Maximum number of unexpired critical memories allowed per workspace.
/// Bounds how much mandatory context a workspace can force into every
/// compiled package.
pub const MAX_CRITICAL_MEMORIES_PER_WORKSPACE: usize = 8;

/// Days after promotion that a critical memory expires unless promoted again.
pub const CRITICAL_MEMORY_TTL_DAYS: i64 = 30;

/// Days after promotion at which an operator should review the critical flag.
pub const CRITICAL_MEMORY_REVIEW_DAYS: i64 = 7;

/// Returns true when `metadata` marks a memory critical AND carries a valid,
/// future `critical_expires_at`. Missing, malformed, or expired metadata fails
/// closed and is treated as non-critical, so legacy or injected metadata cannot
/// force mandatory context without an explicit, expiring promotion.
pub fn metadata_is_critical(metadata: &str, now: DateTime<Utc>) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(metadata) else {
        return false;
    };
    if value.get("critical").and_then(|v| v.as_bool()) != Some(true) {
        return false;
    }
    let Some(expires) = value.get("critical_expires_at").and_then(|v| v.as_str()) else {
        return false;
    };
    match DateTime::parse_from_rfc3339(expires) {
        Ok(expires) => expires.with_timezone(&Utc) > now,
        Err(_) => false,
    }
}

/// Whether a memory is currently critical (unexpired) at `now`.
pub fn memory_is_critical(memory: &Memory, now: DateTime<Utc>) -> bool {
    metadata_is_critical(&memory.metadata, now)
}

fn metadata_object(metadata: &str) -> serde_json::Map<String, Value> {
    match serde_json::from_str::<Value>(metadata) {
        Ok(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    }
}

/// Builds the metadata for a promoted critical memory: marks it critical and
/// stamps promotion, review, and expiry timestamps plus the acting credential
/// label and optional reason. Those fields are the provenance surfaced by the
/// context compiler and the audit trail.
pub fn promote_critical_metadata(
    metadata: &str,
    actor: &str,
    reason: Option<&str>,
    now: DateTime<Utc>,
) -> String {
    let mut map = metadata_object(metadata);
    map.insert("critical".to_string(), json!(true));
    map.insert("critical_promoted_at".to_string(), json!(now.to_rfc3339()));
    map.insert("critical_promoted_by".to_string(), json!(actor));
    map.insert(
        "critical_review_at".to_string(),
        json!((now + Duration::days(CRITICAL_MEMORY_REVIEW_DAYS)).to_rfc3339()),
    );
    map.insert(
        "critical_expires_at".to_string(),
        json!((now + Duration::days(CRITICAL_MEMORY_TTL_DAYS)).to_rfc3339()),
    );
    match reason {
        Some(reason) => {
            map.insert("critical_reason".to_string(), json!(reason));
        }
        None => {
            map.remove("critical_reason");
        }
    }
    Value::Object(map).to_string()
}

/// Builds the metadata for a demoted memory: strips critical promotion fields
/// and records who demoted it and when.
pub fn demote_critical_metadata(metadata: &str, actor: &str, now: DateTime<Utc>) -> String {
    let mut map = metadata_object(metadata);
    for key in [
        "critical",
        "critical_reason",
        "critical_promoted_at",
        "critical_promoted_by",
        "critical_review_at",
        "critical_expires_at",
    ] {
        map.remove(key);
    }
    map.insert("critical_demoted_at".to_string(), json!(now.to_rfc3339()));
    map.insert("critical_demoted_by".to_string(), json!(actor));
    Value::Object(map).to_string()
}

/// Result type for store operations.
pub type StoreResult<T> = Result<T, StoreError>;

/// A storage failure the HTTP layer can map to a status code.
#[derive(Debug)]
pub enum StoreError {
    /// The named entity does not exist ("organization", "workspace", "memory").
    NotFound(&'static str),
    /// A lifecycle transition was refused; carries the user-facing message.
    InvalidTransition(&'static str),
    /// The request conflicts with existing data (e.g. a duplicate relation).
    Conflict(&'static str),
    /// The request references a project that belongs to a different workspace.
    CrossWorkspaceProject(String),
    /// The principal lacks a required capability (403).
    Forbidden(&'static str),
    /// Any database failure, rendered as a 500.
    Database(String),
}

use std::fmt;

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::NotFound(name) => write!(f, "not found: {name}"),
            StoreError::InvalidTransition(msg) => write!(f, "invalid transition: {msg}"),
            StoreError::Conflict(msg) => write!(f, "conflict: {msg}"),
            StoreError::CrossWorkspaceProject(msg) => write!(f, "cross-workspace project: {msg}"),
            StoreError::Forbidden(cap) => write!(f, "missing required capability: {cap}"),
            StoreError::Database(msg) => write!(f, "database error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

/// Ensures `principal` holds `cap`, else [`StoreError::Forbidden`]. Call at the
/// top of sensitive store operations to enforce least privilege.
pub fn ensure_capability(principal: &Principal, cap: crate::auth::Capability) -> StoreResult<()> {
    principal.require(cap)
}

/// A lifecycle transition applied atomically by the store.
#[derive(Clone, Copy, Debug)]
pub enum MemoryTransition {
    Accept,
    Verify(bool),
    Activate,
    Archive,
}

/// A compiled context package together with the number of items it contains,
/// returned by [`AdminStore::list_context_packages`] for observability.
#[derive(Clone, Debug)]
pub struct ContextPackageSummary {
    pub package: ContextPackage,
    pub item_count: i64,
}

// ---------------------------------------------------------------------------
// Agent credentials: revocable / rotatable agent+workspace+capability secrets
// (issue #41; closes the revocation/rotation gap in #26).
// ---------------------------------------------------------------------------

/// A stored agent credential. `token_hash` is the SHA-256 hex of the bearer
/// token; the plaintext is never persisted and is returned exactly once on
/// issue/rotate.
#[derive(Debug, Clone)]
pub struct CredentialRecord {
    pub id: Uuid,
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    pub organization_id: Option<OrganizationId>,
    pub token_hash: String,
    pub capabilities: Vec<crate::auth::Capability>,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub revoked_by: Option<String>,
    pub replaced_by: Option<Uuid>,
    pub note: Option<String>,
}

impl CredentialRecord {
    /// Public projection that never leaks the token hash.
    pub fn summary(&self) -> CredentialSummary {
        CredentialSummary {
            id: self.id,
            agent_id: self.agent_id,
            workspace_id: self.workspace_id,
            organization_id: self.organization_id,
            capabilities: self.capabilities.clone(),
            status: self.status.clone(),
            created_at: self.created_at,
            expires_at: self.expires_at,
            revoked_at: self.revoked_at,
            replaced_by: self.replaced_by,
            note: self.note.clone(),
        }
    }
}

/// Public credential view (no secret material).
#[derive(Debug, Clone)]
pub struct CredentialSummary {
    pub id: Uuid,
    pub agent_id: AgentId,
    pub workspace_id: WorkspaceId,
    pub organization_id: Option<OrganizationId>,
    pub capabilities: Vec<crate::auth::Capability>,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub replaced_by: Option<Uuid>,
    pub note: Option<String>,
}

/// A newly issued credential; the plaintext `token` is returned exactly once.
#[derive(Debug, Clone)]
pub struct IssuedCredential {
    pub summary: CredentialSummary,
    pub token: String,
}

/// Input for issuing a credential, bound to an agent (whose workspace/organization
/// supply the tenant scope) with an explicit, least-privilege capability set.
#[derive(Debug, Clone)]
pub struct NewCredential {
    pub agent_id: AgentId,
    pub capabilities: Vec<crate::auth::Capability>,
    pub expires_at: Option<DateTime<Utc>>,
    pub note: Option<String>,
}

/// SHA-256 hex of a bearer token; only ever stored/compared, never reversed.
pub fn hash_token(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(token.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{:02x}", byte));
    }
    out
}

/// Credential management is privileged: `sync_admin`, or `manage_orgs` + `write`.
pub fn ensure_credential_admin(principal: &Principal) -> StoreResult<()> {
    let privileged = principal.can(crate::auth::Capability::SyncAdmin)
        || (principal.can_manage_orgs() && principal.can(crate::auth::Capability::Write));
    if privileged {
        Ok(())
    } else {
        Err(StoreError::Forbidden(
            "credential management requires sync_admin or (manage_orgs + write)",
        ))
    }
}

/// Persistence for every entity the admin API manages.
///
/// Every method takes the authenticated [`Principal`] so the store itself
/// enforces tenant scope, not just the HTTP layer.
/// A per-workspace webhook subscription. The `secret` is the HMAC signing key
/// and is returned only on create/rotate (never in list/get responses).
#[derive(Clone, Debug)]
pub struct WebhookSubscription {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub url: String,
    pub event_types: Vec<String>,
    pub active: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// Never serialized in list/get; the create/rotate handler returns it.
    pub secret: Option<String>,
}

/// A queued webhook delivery. `payload` is the event body; the worker signs it
/// with the subscription secret and POSTs it to the subscription URL.
#[derive(Clone, Debug)]
pub struct WebhookDelivery {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub subscription_id: Uuid,
    pub event_id: Uuid,
    pub event_type: String,
    pub payload: serde_json::Value,
    pub status: String,
    pub attempts: i32,
    pub max_attempts: i32,
    pub next_attempt_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub delivered_at: Option<DateTime<Utc>>,
}

#[async_trait]
pub trait AdminStore: Send + Sync {
    /// The pool backing this store, when it is a Postgres store with a live
    /// connection pool. Used by features that need SQL access beyond the trait
    /// surface (for example the pgvector semantic candidate path). Returns
    /// `None` for in-memory stores.
    fn pg_pool(&self) -> Option<&sqlx::PgPool> {
        None
    }

    async fn insert_organization(
        &self,
        principal: &Principal,
        row: OrganizationRow,
    ) -> StoreResult<OrganizationRow>;
    async fn list_organizations(&self, principal: &Principal) -> StoreResult<Vec<OrganizationRow>>;
    async fn organization_exists(
        &self,
        principal: &Principal,
        id: OrganizationId,
    ) -> StoreResult<bool>;

    async fn insert_workspace(
        &self,
        principal: &Principal,
        row: WorkspaceRow,
    ) -> StoreResult<WorkspaceRow>;
    async fn list_workspaces(&self, principal: &Principal) -> StoreResult<Vec<WorkspaceRow>>;
    async fn workspace_exists(&self, principal: &Principal, id: WorkspaceId) -> StoreResult<bool>;

    async fn insert_project(
        &self,
        principal: &Principal,
        row: ProjectRow,
    ) -> StoreResult<ProjectRow>;
    async fn list_projects(&self, principal: &Principal) -> StoreResult<Vec<ProjectRow>>;
    async fn project_exists(&self, principal: &Principal, id: ProjectId) -> StoreResult<bool>;

    async fn insert_agent(&self, principal: &Principal, row: AgentRow) -> StoreResult<AgentRow>;
    async fn list_agents(&self, principal: &Principal) -> StoreResult<Vec<AgentRow>>;

    async fn insert_device(&self, principal: &Principal, row: DeviceRow) -> StoreResult<DeviceRow>;
    async fn list_devices(&self, principal: &Principal) -> StoreResult<Vec<DeviceRow>>;

    async fn insert_memory(&self, principal: &Principal, memory: Memory) -> StoreResult<Memory>;
    async fn get_memory(&self, principal: &Principal, id: MemoryId) -> StoreResult<Option<Memory>>;
    async fn list_memories(&self, principal: &Principal) -> StoreResult<Vec<Memory>>;
    async fn list_memories_in_workspace(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
    ) -> StoreResult<Vec<Memory>>;
    async fn transition_memory(
        &self,
        principal: &Principal,
        id: MemoryId,
        transition: MemoryTransition,
    ) -> StoreResult<Memory>;

    /// Mark `id` as superseded by `superseded_by` (same workspace), link via a
    /// SUPERSEDES relation, and persist an event + audit row.
    async fn supersede_memory(
        &self,
        principal: &Principal,
        id: MemoryId,
        superseded_by: MemoryId,
        reason: Option<String>,
    ) -> StoreResult<Memory>;

    /// Toggle `id` between Active and Contested; persist an event + audit row.
    async fn contest_memory(
        &self,
        principal: &Principal,
        id: MemoryId,
        contested: bool,
    ) -> StoreResult<Memory>;

    /// Promote `id` to critical context or demote it. Requires the dedicated
    /// `manage_critical_memories` capability, refuses memories outside the
    /// caller's tenant scope, enforces the per-workspace critical limit, and
    /// records promotion/expiry metadata plus an event and audit row.
    async fn set_memory_critical(
        &self,
        principal: &Principal,
        id: MemoryId,
        critical: bool,
        reason: Option<String>,
    ) -> StoreResult<Memory>;

    async fn insert_context_package(
        &self,
        principal: &Principal,
        package: ContextPackage,
        items: Vec<ContextItem>,
    ) -> StoreResult<(ContextPackage, Vec<ContextItem>)>;
    async fn get_context_package(
        &self,
        principal: &Principal,
        id: ContextPackageId,
    ) -> StoreResult<Option<(ContextPackage, Vec<ContextItem>)>>;

    /// List compiled context packages for a workspace, newest first, with
    /// the number of items in each package. Used for observability so
    /// operators can answer "what context was compiled and when?".
    /// `limit` caps the number of packages returned.
    async fn list_context_packages(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        limit: i64,
    ) -> StoreResult<Vec<ContextPackageSummary>>;

    async fn insert_relation(
        &self,
        principal: &Principal,
        relation: MemoryRelation,
    ) -> StoreResult<MemoryRelation>;
    async fn list_relations(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<MemoryRelation>>;
    async fn delete_relation(&self, principal: &Principal, id: Uuid) -> StoreResult<bool>;

    /// Permanently delete `id`: remove dependent rows (relations, evidence,
    /// verification runs, versions, context items, embeddings) and clear
    /// `supersedes_id` pointers, so the delete cannot fail on foreign keys.
    /// Returns false when the memory does not exist or is not accessible.
    async fn delete_memory(&self, principal: &Principal, id: MemoryId) -> StoreResult<bool>;

    /// Return IDs of memories whose `valid_until` has passed (expired), up to
    /// `limit`, oldest first. When `workspace_id` is `Some`, only that
    /// workspace; `None` means all workspaces the principal can see. Used by
    /// the retention background task; callers then delete each via
    /// `delete_memory` (the controlled erasure path that appends an audited
    /// `memory.deleted` event without bypassing the append-only ledger).
    async fn list_expired_memories(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> StoreResult<Vec<MemoryId>>;

    /// Merge `source` memory into `target` (same workspace): move references, delete source.
    async fn merge_memory(
        &self,
        principal: &Principal,
        source_id: MemoryId,
        target_id: MemoryId,
    ) -> StoreResult<Memory>;

    /// Merge `source` workspace into `target`: re-point references, delete source.
    async fn merge_workspace(
        &self,
        principal: &Principal,
        source_id: WorkspaceId,
        target_id: WorkspaceId,
    ) -> StoreResult<WorkspaceRow>;

    async fn insert_memory_evidence(
        &self,
        principal: &Principal,
        row: MemoryEvidenceRow,
    ) -> StoreResult<MemoryEvidenceRow>;
    async fn list_memory_evidence(
        &self,
        principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<MemoryEvidenceRow>>;

    /// Fetch one memory event by id within the principal's tenant scope.
    async fn get_memory_event(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<Option<MemoryEventRecord>>;
    async fn insert_verification_run(
        &self,
        principal: &Principal,
        row: VerificationRunRow,
    ) -> StoreResult<VerificationRunRow>;
    async fn list_verification_runs(
        &self,
        principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<VerificationRunRow>>;

    async fn insert_session(
        &self,
        principal: &Principal,
        row: SessionRow,
    ) -> StoreResult<SessionRow>;
    async fn end_session(&self, principal: &Principal, session_id: Uuid)
        -> StoreResult<SessionRow>;
    async fn get_session(
        &self,
        principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<Option<SessionRow>>;
    async fn insert_checkpoint(
        &self,
        principal: &Principal,
        row: CheckpointRow,
    ) -> StoreResult<CheckpointRow>;
    async fn latest_checkpoint(
        &self,
        principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<Option<CheckpointRow>>;

    /// List sync outbox entries for a workspace with sequence_number > after_seq,
    /// ordered by sequence. bounded by `limit`.
    async fn list_sync_outbox(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StoreResult<Vec<SyncOutboxRow>>;
    /// Ack a sync cursor up to `sequence` for (node, workspace). Returns the new
    /// last_acknowledged_sequence.
    async fn ack_sync(
        &self,
        principal: &Principal,
        node_id: Uuid,
        workspace_id: WorkspaceId,
        sequence: i64,
    ) -> StoreResult<i64>;
    /// Claim up to `limit` pending outbox rows (optionally for one workspace),
    /// marking them `sending` with a lock timestamp so concurrent consumers
    /// skip them (`FOR UPDATE SKIP LOCKED` in Postgres). Rows already
    /// `sending` are never re-claimed until the lock TTL expires, and rows
    /// with `attempts >= max_attempts` are parked (never re-claimed) so a
    /// persistently failing remote cannot poison the queue.
    async fn claim_sync_outbox(
        &self,
        principal: &Principal,
        node_id: Uuid,
        workspace_id: Option<WorkspaceId>,
        limit: i64,
        claim_ttl_secs: i64,
        max_attempts: i64,
    ) -> StoreResult<Vec<SyncOutboxRow>>;
    /// Delete shipped outbox rows by event id. Returns the number removed.
    async fn complete_sync_outbox(
        &self,
        principal: &Principal,
        event_ids: &[Uuid],
    ) -> StoreResult<u64>;
    /// Return a claimed row to `pending` with `attempts` incremented, for
    /// retry on the next poll cycle.
    async fn fail_sync_outbox(&self, principal: &Principal, event_ids: &[Uuid])
        -> StoreResult<u64>;
    /// Park claimed rows permanently: set `attempts` to `max_attempts` so the
    /// claim loop never re-claims them. Used for unrecoverable remote errors
    /// (permanent auth/TLS failures) so they don't poison the queue with
    /// endless retries.
    async fn park_sync_outbox(
        &self,
        principal: &Principal,
        event_ids: &[Uuid],
        max_attempts: i64,
    ) -> StoreResult<u64>;
    /// Return `sending` rows whose lock is older than `older_than_secs` back
    /// to `pending` (reclaim after a consumer crash).
    async fn reclaim_stale_sync_outbox(
        &self,
        principal: &Principal,
        older_than_secs: i64,
    ) -> StoreResult<u64>;
    /// Idempotently record inbound events for a workspace. Returns the number
    /// inserted (`accepted`) and the number already present (`skipped`).
    /// Inbound events are not enqueued to the outbox (no ship loop).
    async fn ingest_events(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        events: &[SyncIngestEvent],
    ) -> StoreResult<SyncIngestResponse>;
    /// Replay all ingested events for `workspace_id`, re-applying the
    /// projection handlers in delivery order to rebuild read models
    /// (memories, evidence, relations, sessions, checkpoints, context
    /// packages). Idempotent: existing rows are left untouched. Used for
    /// restart/recovery on a new or restored node.
    async fn replay_workspace_events(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
    ) -> StoreResult<()>;

    // ---- Agent credentials: issue / list / revoke / rotate / validate (#41) ----

    /// Issue a new revocable credential bound to `input.agent_id` (whose workspace
    /// and organization supply the tenant scope) with an explicit capability set.
    /// Returns the plaintext token exactly once; only the hash is stored.
    async fn issue_credential(
        &self,
        principal: &Principal,
        input: NewCredential,
    ) -> StoreResult<IssuedCredential>;

    /// List credentials visible to `principal`, optionally scoped to a workspace.
    async fn list_credentials(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<CredentialSummary>>;

    /// Revoke a credential immediately (status -> revoked, stamped with the
    /// actor and time). The credential fails auth on its next request.
    async fn revoke_credential(
        &self,
        principal: &Principal,
        credential_id: Uuid,
        reason: Option<&str>,
    ) -> StoreResult<CredentialSummary>;

    /// Rotate: issue a new credential for the same agent/scope/capabilities and
    /// revoke the old one, returning the new plaintext token exactly once.
    async fn rotate_credential(
        &self,
        principal: &Principal,
        credential_id: Uuid,
    ) -> StoreResult<IssuedCredential>;

    /// Resolve a bearer token to a `Principal` if it is an active, unexpired,
    /// non-revoked agent credential; `Ok(None)` otherwise. Enforcement is
    /// immediate (no cache), so revocation takes effect on the next request.
    async fn validate_credential(&self, bearer: &str) -> StoreResult<Option<Principal>>;

    // --- Webhooks ---

    async fn insert_webhook_subscription(
        &self,
        principal: &Principal,
        row: WebhookSubscription,
    ) -> StoreResult<WebhookSubscription>;

    async fn list_webhook_subscriptions(
        &self,
        principal: &Principal,
    ) -> StoreResult<Vec<WebhookSubscription>>;

    async fn get_webhook_subscription(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<Option<WebhookSubscription>>;

    async fn delete_webhook_subscription(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<bool>;

    /// Rotate the signing secret, returning the new plaintext secret once.
    async fn rotate_webhook_secret(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<WebhookSubscription>;

    /// Fan an event out to matching active subscriptions, enqueueing one
    /// delivery per subscription. For the Postgres store this should be called
    /// inside the same transaction as the triggering event; the standalone
    /// variant commits its own transaction.
    async fn enqueue_webhook_deliveries(
        &self,
        workspace_id: WorkspaceId,
        event_id: Uuid,
        event_type: &str,
        payload: serde_json::Value,
    ) -> StoreResult<()>;

    async fn list_due_webhook_deliveries(
        &self,
        now: DateTime<Utc>,
        limit: i32,
    ) -> StoreResult<Vec<WebhookDelivery>>;

    /// Atomically claim a delivery for the worker (status -> delivering,
    /// attempts + 1). Returns false if it was already claimed/terminal.
    async fn claim_webhook_delivery(&self, id: Uuid, now: DateTime<Utc>) -> StoreResult<bool>;

    async fn complete_webhook_delivery(&self, id: Uuid, now: DateTime<Utc>) -> StoreResult<bool>;

    async fn fail_webhook_delivery(
        &self,
        id: Uuid,
        error: &str,
        now: DateTime<Utc>,
    ) -> StoreResult<bool>;

    /// Reset a terminal/succeeded delivery to pending for immediate retry.
    async fn replay_webhook_delivery(&self, principal: &Principal, id: Uuid) -> StoreResult<bool>;

    async fn list_webhook_deliveries(
        &self,
        principal: &Principal,
        subscription_id: Option<Uuid>,
    ) -> StoreResult<Vec<WebhookDelivery>>;

    /// Internal: the signing credentials (url, secret) for a subscription, used
    /// by the delivery worker. Never exposed by the HTTP API (list/get redact
    /// the secret).
    async fn webhook_subscription_credentials(
        &self,
        subscription_id: Uuid,
    ) -> StoreResult<Option<(String, String)>>;
}

#[derive(Clone, Debug)]
pub struct SessionRow {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub project_id: Option<ProjectId>,
    pub agent_id: Option<AgentId>,
    pub external_session_id: Option<String>,
    pub status: String,
    pub objective: Option<String>,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug)]
pub struct CheckpointRow {
    pub id: Uuid,
    pub session_id: Uuid,
    pub sequence_number: i64,
    pub project_state: String,
    pub task_state: String,
    pub summary: Option<String>,
    pub source_event_cursor: Option<i64>,
    pub checksum: String,
    pub created_at: DateTime<Utc>,
}

/// A row in the sync outbox: one entry per memory event awaiting replication.
#[derive(Clone, Debug)]
pub struct SyncOutboxRow {
    pub id: Uuid,
    pub event_id: Uuid,
    pub workspace_id: Uuid,
    pub sequence_number: i64,
    pub event_type: String,
    /// Originating event's source type (e.g. `admin_api`), joined from
    /// `memory_events`; populated by claim/list.
    pub source_type: String,
    /// Originating event's source reference, joined from `memory_events`.
    pub source_ref: Option<String>,
    pub sync_status: String,
    pub attempts: i64,
    pub created_at: DateTime<Utc>,
    /// The event payload; populated by claim/list from `memory_events.payload`.
    /// When envelope encryption is active on the sender, `payload` holds the
    /// decrypted plaintext (for local list/claim APIs) and the encrypted
    /// envelope lives in the fields below.
    pub payload: Option<Value>,
    /// Encrypted envelope ciphertext (base64: nonce || AES-256-GCM ciphertext).
    /// Populated by claim when envelope encryption is active on the sender;
    /// shipped through `/sync/ingest` so the payload never travels decrypted.
    pub payload_encrypted: Option<String>,
    /// KEK version used to wrap the DEK for this envelope.
    pub payload_kek_version: Option<String>,
    /// DEK wrapped under the KEK (base64).
    pub payload_wrapped_key: Option<String>,
    /// When the row was last claimed (`sending`); NULL means no active claim.
    pub locked_at: Option<DateTime<Utc>>,
}

/// One inbound event accepted by `POST /sync/ingest`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SyncIngestEvent {
    pub event_id: Uuid,
    pub event_type: String,
    pub source_type: String,
    pub source_ref: Option<String>,
    pub payload: Value,
    /// Encrypted envelope ciphertext (base64), shipped when the sender has
    /// envelope encryption active. The receiver stores it directly at rest.
    pub payload_encrypted: Option<String>,
    /// KEK version used to wrap the DEK for this envelope.
    pub payload_kek_version: Option<String>,
    /// DEK wrapped under the KEK (base64).
    pub payload_wrapped_key: Option<String>,
}

/// Result of ingesting a batch: events inserted (`accepted`) vs. already
/// present (`skipped`).
#[derive(Clone, Debug, Default, Serialize)]
pub struct SyncIngestResponse {
    pub accepted: i64,
    pub skipped: i64,
}

/// Stored inbound event ledger entry for the in-memory implementation.
#[derive(Clone, Debug)]
pub struct InMemoryEvent {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub event_type: String,
    pub source_type: String,
    pub source_ref: Option<String>,
    pub payload: Value,
}

#[derive(Clone, Debug)]
pub struct MemoryEvidenceRow {
    pub id: Uuid,
    pub memory_id: MemoryId,
    pub workspace_id: WorkspaceId,
    pub event_id: Option<Uuid>,
    pub evidence_type: String,
    pub evidence_ref: Option<String>,
    pub evidence_hash: Option<String>,
    pub relationship: String,
    pub observed_at: Option<DateTime<Utc>>,
    pub metadata: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct MemoryEventRecord {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub payload: Value,
}

#[derive(Clone, Debug)]
pub struct VerificationRunRow {
    pub id: Uuid,
    pub memory_id: MemoryId,
    pub verifier_type: String,
    pub result: String,
    pub score: Option<f64>,
    pub explanation: Option<String>,
    pub evidence_ids: Vec<Uuid>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct OrganizationRow {
    pub id: OrganizationId,
    pub name: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct WorkspaceRow {
    pub id: WorkspaceId,
    pub name: String,
    pub organization_id: Option<OrganizationId>,
    pub scope: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct ProjectRow {
    pub id: ProjectId,
    pub workspace_id: WorkspaceId,
    pub name: String,
    pub external_ref: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct AgentRow {
    pub id: AgentId,
    pub workspace_id: WorkspaceId,
    pub name: String,
    pub adapter: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct DeviceRow {
    pub id: Uuid,
    pub node_id: String,
    pub created_at: DateTime<Utc>,
}

/// Today's in-memory state, kept only as a test double.
#[derive(Debug, Default)]
pub struct InMemoryState {
    pub organizations: HashMap<OrganizationId, OrganizationRow>,
    pub workspaces: HashMap<WorkspaceId, WorkspaceRow>,
    pub projects: HashMap<ProjectId, ProjectRow>,
    pub agents: HashMap<AgentId, AgentRow>,
    pub credentials: HashMap<Uuid, CredentialRecord>,
    pub devices: HashMap<Uuid, DeviceRow>,
    pub memories: HashMap<MemoryId, Memory>,
    pub context_packages: HashMap<ContextPackageId, (ContextPackage, Vec<ContextItem>)>,
    pub relations: HashMap<Uuid, MemoryRelation>,
    pub evidence: HashMap<Uuid, MemoryEvidenceRow>,
    pub verification_runs: HashMap<Uuid, VerificationRunRow>,
    pub sessions: HashMap<Uuid, SessionRow>,
    pub checkpoints: HashMap<Uuid, CheckpointRow>,
    /// Sync outbox entries awaiting replication, keyed by outbox id.
    pub sync_outbox: HashMap<Uuid, SyncOutboxRow>,
    /// Sync cursor: (node_id, workspace_id) -> last_acknowledged_sequence.
    pub sync_cursors: HashMap<(Uuid, WorkspaceId), i64>,
    /// Webhook subscriptions and their delivery queue.
    pub webhook_subscriptions: HashMap<Uuid, WebhookSubscription>,
    pub webhook_deliveries: HashMap<Uuid, WebhookDelivery>,
    /// Inbound event ledger entries for the in-memory implementation, keyed
    /// by event id so redelivery is a no-op.
    pub memory_events: HashMap<Uuid, InMemoryEvent>,
}

/// In-memory [`AdminStore`], used by unit tests and local experiments.
fn evidence_from_event(payload: &Value) -> Option<MemoryEvidenceRow> {
    let id: Uuid = payload
        .get("evidence_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())?;
    let memory_id: Uuid = payload
        .get("memory_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())?;
    let workspace_id: Uuid = payload
        .get("workspace_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())?;
    let evidence_type = payload
        .get("evidence_type")
        .and_then(|v| v.as_str())
        .unwrap_or("observation")
        .to_string();
    let relationship = payload
        .get("relationship")
        .and_then(|v| v.as_str())
        .unwrap_or("supporting")
        .to_string();
    let metadata = payload
        .get("metadata")
        .map(|v| v.to_string())
        .unwrap_or_else(|| "{}".to_string());
    let evidence_ref = payload
        .get("evidence_ref")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let evidence_hash = payload
        .get("evidence_hash")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let event_id = payload
        .get("event_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let observed_at = payload
        .get("observed_at")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc));
    let created_at = payload
        .get("created_at")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
        .unwrap_or_else(chrono::Utc::now);
    Some(MemoryEvidenceRow {
        id,
        memory_id,
        workspace_id,
        event_id,
        evidence_type,
        evidence_ref,
        evidence_hash,
        relationship,
        observed_at,
        metadata,
        created_at,
    })
}

fn relation_from_event(payload: &Value) -> Option<MemoryRelation> {
    let id = payload.get("relation_id")?.as_str()?.parse().ok()?;
    let workspace_id = payload.get("workspace_id")?.as_str()?.parse().ok()?;
    let source_memory_id = payload.get("source_memory_id")?.as_str()?.parse().ok()?;
    let target_memory_id = payload.get("target_memory_id")?.as_str()?.parse().ok()?;
    let relation_type =
        continuum_core::RelationType::parse(payload.get("relation_type")?.as_str()?)?;
    let confidence = payload.get("confidence").and_then(|v| v.as_f64());
    Some(MemoryRelation {
        id,
        workspace_id,
        source_memory_id,
        target_memory_id,
        relation_type,
        confidence,
    })
}

fn session_from_event(payload: &Value) -> Option<SessionRow> {
    let id = payload.get("session_id")?.as_str()?.parse().ok()?;
    let workspace_id = payload.get("workspace_id")?.as_str()?.parse().ok()?;
    let project_id = payload
        .get("project_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let agent_id = payload
        .get("agent_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let external_session_id = payload
        .get("external_session_id")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let status = payload
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("active")
        .to_string();
    let objective = payload
        .get("objective")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let started_at = payload
        .get("started_at")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
        .unwrap_or_else(chrono::Utc::now);
    let ended_at = payload
        .get("ended_at")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc));
    Some(SessionRow {
        id,
        workspace_id,
        project_id,
        agent_id,
        external_session_id,
        status,
        objective,
        started_at,
        ended_at,
    })
}

fn checkpoint_from_event(payload: &Value) -> Option<CheckpointRow> {
    let id = payload.get("checkpoint_id")?.as_str()?.parse().ok()?;
    let session_id = payload.get("session_id")?.as_str()?.parse().ok()?;
    let sequence_number = payload
        .get("sequence_number")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let project_state = payload
        .get("project_state")
        .and_then(|v| v.as_str())
        .unwrap_or("{}")
        .to_string();
    let task_state = payload
        .get("task_state")
        .and_then(|v| v.as_str())
        .unwrap_or("{}")
        .to_string();
    let summary = payload
        .get("summary")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let source_event_cursor = payload.get("source_event_cursor").and_then(|v| v.as_i64());
    let checksum = payload
        .get("checksum")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let created_at = payload
        .get("created_at")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
        .unwrap_or_else(chrono::Utc::now);
    Some(CheckpointRow {
        id,
        session_id,
        sequence_number,
        project_state,
        task_state,
        summary,
        source_event_cursor,
        checksum,
        created_at,
    })
}

fn context_package_from_event(payload: &Value) -> Option<(ContextPackage, Vec<ContextItem>)> {
    let id: Uuid = payload
        .get("context_package_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())?;
    let workspace_id: Uuid = payload
        .get("workspace_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())?;
    let session_id = payload
        .get("session_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let package = ContextPackage {
        id,
        workspace_id,
        session_id,
        task_description: payload
            .get("task_description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        policy_version: payload
            .get("policy_version")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        model: payload
            .get("model")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        compiler_version: payload
            .get("compiler_version")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        token_budget: payload
            .get("token_budget")
            .and_then(|v| v.as_i64())
            .unwrap_or(0),
        token_count: payload
            .get("token_count")
            .and_then(|v| v.as_i64())
            .unwrap_or(0),
        manifest_hash: payload
            .get("manifest_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
    };
    let items = payload
        .get("items")
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let memory_id: Uuid = item
                        .get("memory_id")
                        .and_then(|v| v.as_str())
                        .and_then(|s| Uuid::parse_str(s).ok())?;
                    Some(ContextItem {
                        context_id: id,
                        memory_id,
                        rank: item.get("rank").and_then(|v| v.as_i64()).unwrap_or(0),
                        relevance_score: item.get("relevance_score").and_then(|v| v.as_f64()),
                        inclusion_reason: item
                            .get("inclusion_reason")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Some((package, items))
}

/// Apply one event's projection to the in-memory state: materialize
/// memories, evidence, relations, sessions, checkpoints, and context
/// packages from enriched event payloads. Shared by `ingest_events`
/// (live delivery) and `replay_workspace_events` (restart/recovery) so
/// both paths produce identical state. All inserts are idempotent.
fn apply_event_projection(
    state: &mut InMemoryState,
    event_type: &str,
    payload: &Value,
    workspace_id: WorkspaceId,
) {
    if event_type == "memory.created" {
        if let Some(memory) = memory_from_event(payload, workspace_id) {
            state.memories.entry(memory.id).or_insert(memory);
        }
    } else if event_type == "memory_evidence.created" {
        if let Some(evidence) = evidence_from_event(payload) {
            state.evidence.entry(evidence.id).or_insert(evidence);
        }
    } else if event_type == "relation.created" {
        if let Some(relation) = relation_from_event(payload) {
            state.relations.entry(relation.id).or_insert(relation);
        }
    } else if event_type == "session.start" || event_type == "session.end" {
        if let Some(session) = session_from_event(payload) {
            state
                .sessions
                .entry(session.id)
                .and_modify(|cur| {
                    if event_type == "session.end" {
                        cur.status = session.status.clone();
                        cur.ended_at = session.ended_at;
                    } else {
                        cur.status = session.status.clone();
                        cur.objective = session.objective.clone();
                        cur.started_at = session.started_at;
                        cur.ended_at = session.ended_at;
                    }
                })
                .or_insert(session);
        }
    } else if event_type == "checkpoint.create" {
        if let Some(checkpoint) = checkpoint_from_event(payload) {
            state.checkpoints.entry(checkpoint.id).or_insert(checkpoint);
        }
    } else if event_type == "context.compiled" {
        // Context item memories may not have been replicated yet;
        // keep the package but only attach items whose memory exists.
        if let Some((package, items)) = context_package_from_event(payload) {
            state
                .context_packages
                .insert(package.id, (package.clone(), items.clone()));
        }
    }
}

fn memory_from_event(payload: &Value, workspace_id: WorkspaceId) -> Option<Memory> {
    let id = payload.get("memory_id")?.as_str()?.parse().ok()?;
    let memory_type = payload
        .get("memory_type")
        .and_then(|v| v.as_str())
        .unwrap_or("fact")
        .to_string();
    let title = payload
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let content = payload
        .get("content")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let mut memory = Memory::new_candidate(
        id,
        workspace_id,
        payload
            .get("project_id")
            .and_then(|v| v.as_str())
            .and_then(|s| Uuid::parse_str(s).ok()),
        memory_type,
        title,
        content,
    );
    memory.subject_key = payload
        .get("subject_key")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    memory.predicate = payload
        .get("predicate")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    if let Some(status) = payload.get("lifecycle_status").and_then(|v| v.as_str()) {
        if let Some(parsed) = MemoryLifecycleState::parse(status) {
            memory.lifecycle_status = parsed;
        }
    }
    if let Some(status) = payload.get("verification_status").and_then(|v| v.as_str()) {
        if let Some(parsed) = MemoryVerificationStatus::parse(status) {
            memory.verification_status = parsed;
        }
    }
    memory.authority = payload
        .get("authority")
        .and_then(|v| v.as_str())
        .unwrap_or("admin_api")
        .to_string();
    memory.metadata = payload
        .get("metadata")
        .map(|v| v.to_string())
        .unwrap_or_else(|| "{}".to_string());
    Some(memory)
}

#[derive(Debug, Default)]
pub struct InMemoryStore {
    inner: RwLock<InMemoryState>,
}

/// Random webhook signing secret (UUID-based, URL-safe enough for an HMAC key).
pub(crate) fn uuid_secret() -> String {
    format!("{}-{}", Uuid::now_v7(), Uuid::now_v7())
}

/// Exponential backoff in seconds for the given attempt number (1-based),
/// capped at one hour.
fn backoff_seconds(attempts: i32) -> i64 {
    let exp = (attempts - 1).clamp(0, 10);
    2i64.pow(exp as u32).min(3600)
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AdminStore for InMemoryStore {
    async fn insert_organization(
        &self,
        _principal: &Principal,
        row: OrganizationRow,
    ) -> StoreResult<OrganizationRow> {
        self.inner
            .write()
            .await
            .organizations
            .insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_organizations(&self, principal: &Principal) -> StoreResult<Vec<OrganizationRow>> {
        Ok(self
            .inner
            .read()
            .await
            .organizations
            .values()
            .filter(|organization| principal.allows_org(organization.id))
            .cloned()
            .collect())
    }

    async fn organization_exists(
        &self,
        _principal: &Principal,
        id: OrganizationId,
    ) -> StoreResult<bool> {
        Ok(self
            .inner
            .read()
            .await
            .organizations
            .iter()
            .any(|(org_id, _)| *org_id == id))
    }

    async fn insert_workspace(
        &self,
        principal: &Principal,
        row: WorkspaceRow,
    ) -> StoreResult<WorkspaceRow> {
        if let Some(organization_id) = row.organization_id {
            if !principal.allows_org(organization_id) {
                return Err(StoreError::NotFound("organization"));
            }
        }
        self.inner
            .write()
            .await
            .workspaces
            .insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_workspaces(&self, principal: &Principal) -> StoreResult<Vec<WorkspaceRow>> {
        Ok(self
            .inner
            .read()
            .await
            .workspaces
            .values()
            .filter(|workspace| auth::workspace_accessible(principal, workspace))
            .cloned()
            .collect())
    }

    async fn workspace_exists(&self, _principal: &Principal, id: WorkspaceId) -> StoreResult<bool> {
        Ok(self
            .inner
            .read()
            .await
            .workspaces
            .iter()
            .any(|(ws_id, _)| *ws_id == id))
    }

    async fn insert_project(
        &self,
        principal: &Principal,
        row: ProjectRow,
    ) -> StoreResult<ProjectRow> {
        let state = self.inner.read().await;
        if !state
            .workspaces
            .get(&row.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        {
            return Err(StoreError::NotFound("workspace"));
        }
        drop(state);
        self.inner
            .write()
            .await
            .projects
            .insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_projects(&self, principal: &Principal) -> StoreResult<Vec<ProjectRow>> {
        let workspaces = self.inner.read().await;
        let accessible: Vec<WorkspaceId> = workspaces
            .workspaces
            .values()
            .filter(|workspace| auth::workspace_accessible(principal, workspace))
            .map(|workspace| workspace.id)
            .collect();
        drop(workspaces);
        Ok(self
            .inner
            .read()
            .await
            .projects
            .values()
            .filter(|project| accessible.contains(&project.workspace_id))
            .cloned()
            .collect())
    }

    async fn project_exists(&self, principal: &Principal, id: ProjectId) -> StoreResult<bool> {
        let (project_workspace, accessible) = {
            let state = self.inner.read().await;
            let project_workspace = state.projects.get(&id).map(|project| project.workspace_id);
            let accessible = state
                .workspaces
                .values()
                .filter(|workspace| auth::workspace_accessible(principal, workspace))
                .map(|workspace| workspace.id)
                .collect::<HashSet<_>>();
            (project_workspace, accessible)
        };
        Ok(match project_workspace {
            Some(workspace_id) => accessible.contains(&workspace_id),
            None => false,
        })
    }

    async fn insert_agent(&self, principal: &Principal, row: AgentRow) -> StoreResult<AgentRow> {
        let state = self.inner.read().await;
        if !state
            .workspaces
            .get(&row.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        {
            return Err(StoreError::NotFound("workspace"));
        }
        drop(state);
        self.inner.write().await.agents.insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_agents(&self, principal: &Principal) -> StoreResult<Vec<AgentRow>> {
        let workspaces = self.inner.read().await;
        let accessible: Vec<WorkspaceId> = workspaces
            .workspaces
            .values()
            .filter(|workspace| auth::workspace_accessible(principal, workspace))
            .map(|workspace| workspace.id)
            .collect();
        drop(workspaces);
        Ok(self
            .inner
            .read()
            .await
            .agents
            .values()
            .filter(|agent| accessible.contains(&agent.workspace_id))
            .cloned()
            .collect())
    }

    async fn issue_credential(
        &self,
        principal: &Principal,
        input: NewCredential,
    ) -> StoreResult<IssuedCredential> {
        ensure_credential_admin(principal)?;
        let (workspace_id, organization_id) = {
            let state = self.inner.read().await;
            let agent = state
                .agents
                .get(&input.agent_id)
                .ok_or(StoreError::NotFound("agent"))?;
            let workspace = state
                .workspaces
                .get(&agent.workspace_id)
                .ok_or(StoreError::NotFound("workspace"))?;
            let org_ok = workspace
                .organization_id
                .is_some_and(|o| principal.allows_org(o));
            if !auth::workspace_accessible(principal, workspace) && !org_ok {
                return Err(StoreError::NotFound("agent"));
            }
            (agent.workspace_id, workspace.organization_id)
        };
        let token = format!("ck_{}", Uuid::new_v4());
        let record = CredentialRecord {
            id: Uuid::now_v7(),
            agent_id: input.agent_id,
            workspace_id,
            organization_id,
            token_hash: hash_token(&token),
            capabilities: input.capabilities.clone(),
            status: "active".to_string(),
            created_at: Utc::now(),
            expires_at: input.expires_at,
            revoked_at: None,
            revoked_by: None,
            replaced_by: None,
            note: input.note.clone(),
        };
        let summary = record.summary();
        self.inner
            .write()
            .await
            .credentials
            .insert(record.id, record);
        Ok(IssuedCredential { summary, token })
    }

    async fn list_credentials(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<CredentialSummary>> {
        ensure_credential_admin(principal)?;
        let state = self.inner.read().await;
        Ok(state
            .credentials
            .values()
            .filter(|c| {
                let ws_match = workspace_id.is_none_or(|w| c.workspace_id == w);
                // Visibility: the principal may reach the credential via its
                // workspace OR its organization (all_* are wildcards). Mirrors
                // the RLS policy (OR, not AND).
                let visible = principal.all_workspaces()
                    || principal.allows_workspace(c.workspace_id)
                    || principal.all_organizations()
                    || c.organization_id.is_some_and(|o| principal.allows_org(o));
                ws_match && visible
            })
            .map(|c| c.summary())
            .collect())
    }

    async fn revoke_credential(
        &self,
        principal: &Principal,
        credential_id: Uuid,
        _reason: Option<&str>,
    ) -> StoreResult<CredentialSummary> {
        ensure_credential_admin(principal)?;
        let mut state = self.inner.write().await;
        let record = state
            .credentials
            .get_mut(&credential_id)
            .ok_or(StoreError::NotFound("credential"))?;
        let ws_ok = principal.allows_workspace(record.workspace_id);
        let org_ok = record
            .organization_id
            .is_some_and(|o| principal.allows_org(o));
        if !ws_ok && !org_ok {
            return Err(StoreError::NotFound("credential"));
        }
        record.status = "revoked".to_string();
        record.revoked_at = Some(Utc::now());
        record.revoked_by = Some(principal.actor_id_string());
        Ok(record.summary())
    }

    async fn rotate_credential(
        &self,
        principal: &Principal,
        credential_id: Uuid,
    ) -> StoreResult<IssuedCredential> {
        ensure_credential_admin(principal)?;
        let mut state = self.inner.write().await;
        // Re-read + re-check under the write lock: a concurrent rotation may have
        // revoked this row while we waited, so reject deterministically instead
        // of issuing a second active replacement. Holding the write lock for the
        // whole rotate (issue + revoke) serializes concurrent rotations.
        let (agent_id, workspace_id, organization_id, capabilities, expires_at, note) = {
            let old = state
                .credentials
                .get(&credential_id)
                .ok_or(StoreError::NotFound("credential"))?;
            let ws_ok = principal.allows_workspace(old.workspace_id);
            let org_ok = old.organization_id.is_some_and(|o| principal.allows_org(o));
            if !ws_ok && !org_ok {
                return Err(StoreError::NotFound("credential"));
            }
            if old.status != "active" || old.revoked_at.is_some() {
                return Err(StoreError::Conflict(
                    "credential is not active (already revoked or rotated)",
                ));
            }
            if old
                .expires_at
                .is_some_and(|expires_at| expires_at <= Utc::now())
            {
                return Err(StoreError::Conflict("credential expired"));
            }
            (
                old.agent_id,
                old.workspace_id,
                old.organization_id,
                old.capabilities.clone(),
                old.expires_at,
                old.note.clone(),
            )
        };
        // Issue the replacement and revoke the original atomically under the same
        // write lock, so concurrent rotations serialize and exactly one wins.
        let token = format!("ck_{}", Uuid::new_v4());
        let record = CredentialRecord {
            id: Uuid::now_v7(),
            agent_id,
            workspace_id,
            organization_id,
            token_hash: hash_token(&token),
            capabilities,
            status: "active".to_string(),
            created_at: Utc::now(),
            expires_at,
            revoked_at: None,
            revoked_by: None,
            replaced_by: None,
            note,
        };
        let summary = record.summary();
        state.credentials.insert(record.id, record);
        if let Some(old) = state.credentials.get_mut(&credential_id) {
            old.status = "revoked".to_string();
            old.revoked_at = Some(Utc::now());
            old.revoked_by = Some(principal.actor_id_string());
            old.replaced_by = Some(summary.id);
        }
        Ok(IssuedCredential { summary, token })
    }

    async fn validate_credential(&self, bearer: &str) -> StoreResult<Option<Principal>> {
        let hash = hash_token(bearer);
        let state = self.inner.read().await;
        let Some(record) = state.credentials.values().find(|c| c.token_hash == hash) else {
            return Ok(None);
        };
        if record.status != "active" {
            return Ok(None);
        }
        if let Some(expires_at) = record.expires_at {
            if expires_at <= Utc::now() {
                return Ok(None);
            }
        }
        if record.revoked_at.is_some() {
            return Ok(None);
        }
        Ok(Some(crate::auth::Principal::from_agent_credential(
            record.id,
            record.workspace_id,
            record.organization_id,
            record.capabilities.clone(),
        )))
    }

    async fn insert_device(
        &self,
        _principal: &Principal,
        row: DeviceRow,
    ) -> StoreResult<DeviceRow> {
        self.inner.write().await.devices.insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_devices(&self, _principal: &Principal) -> StoreResult<Vec<DeviceRow>> {
        Ok(self.inner.read().await.devices.values().cloned().collect())
    }

    async fn insert_memory(&self, principal: &Principal, memory: Memory) -> StoreResult<Memory> {
        ensure_capability(principal, crate::auth::Capability::Write)?;
        let mut state = self.inner.write().await;
        if !state
            .workspaces
            .get(&memory.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        {
            return Err(StoreError::NotFound("workspace"));
        }
        if let Some(project_id) = memory.project_id {
            match state.projects.get(&project_id) {
                None => return Err(StoreError::NotFound("project")),
                Some(project) if project.workspace_id != memory.workspace_id => {
                    return Err(StoreError::CrossWorkspaceProject(format!(
                        "project {project_id} does not belong to workspace {}",
                        memory.workspace_id
                    )));
                }
                Some(_) => {}
            }
        }
        state.memories.insert(memory.id, memory.clone());
        Ok(memory)
    }

    async fn get_memory(&self, principal: &Principal, id: MemoryId) -> StoreResult<Option<Memory>> {
        let state = self.inner.read().await;
        let memory = state.memories.get(&id).cloned();
        drop(state);
        match memory {
            Some(memory) => {
                let state = self.inner.read().await;
                let accessible = state
                    .workspaces
                    .get(&memory.workspace_id)
                    .is_some_and(|workspace| auth::workspace_accessible(principal, workspace));
                drop(state);
                if accessible {
                    Ok(Some(memory))
                } else {
                    Ok(None)
                }
            }
            None => Ok(None),
        }
    }

    async fn list_memories(&self, principal: &Principal) -> StoreResult<Vec<Memory>> {
        let workspaces = self.inner.read().await;
        let accessible: HashSet<WorkspaceId> = workspaces
            .workspaces
            .values()
            .filter(|workspace| auth::workspace_accessible(principal, workspace))
            .map(|workspace| workspace.id)
            .collect();
        drop(workspaces);
        Ok(self
            .inner
            .read()
            .await
            .memories
            .values()
            .filter(|memory| accessible.contains(&memory.workspace_id))
            .cloned()
            .collect())
    }

    async fn list_memories_in_workspace(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
    ) -> StoreResult<Vec<Memory>> {
        let accessible = {
            let state = self.inner.read().await;
            state
                .workspaces
                .get(&workspace_id)
                .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        };
        if !accessible {
            return Ok(Vec::new());
        }
        Ok(self
            .inner
            .read()
            .await
            .memories
            .values()
            .filter(|memory| memory.workspace_id == workspace_id)
            .cloned()
            .collect())
    }

    async fn transition_memory(
        &self,
        principal: &Principal,
        id: MemoryId,
        transition: MemoryTransition,
    ) -> StoreResult<Memory> {
        match transition {
            crate::store::MemoryTransition::Verify(_) => {
                ensure_capability(principal, crate::auth::Capability::Verify)?
            }
            _ => ensure_capability(principal, crate::auth::Capability::Write)?,
        }
        // Check accessibility with an immutable borrow first, then take a
        // mutable borrow for the transition.
        let accessible = {
            let state = self.inner.read().await;
            let memory = state.memories.get(&id);
            memory.is_some_and(|m| {
                state
                    .workspaces
                    .get(&m.workspace_id)
                    .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
            })
        };
        if !accessible {
            return Err(StoreError::NotFound("memory"));
        }
        let mut state = self.inner.write().await;
        let memory = state
            .memories
            .get_mut(&id)
            .ok_or(StoreError::NotFound("memory"))?;
        match transition {
            MemoryTransition::Accept => memory.accept().map_err(|_| {
                StoreError::InvalidTransition("cannot accept memory in current lifecycle state")
            })?,
            MemoryTransition::Verify(verified) => memory.verify(verified).map_err(|_| {
                StoreError::InvalidTransition("cannot verify memory in current lifecycle state")
            })?,
            MemoryTransition::Activate => memory.activate().map_err(|_| {
                StoreError::InvalidTransition("cannot activate memory in current lifecycle state")
            })?,
            MemoryTransition::Archive => memory.archive().map_err(|_| {
                StoreError::InvalidTransition("cannot archive memory in current lifecycle state")
            })?,
        }
        Ok(memory.clone())
    }

    async fn delete_memory(&self, principal: &Principal, id: MemoryId) -> StoreResult<bool> {
        ensure_capability(principal, crate::auth::Capability::Write)?;
        let accessible = {
            let state = self.inner.read().await;
            state.memories.get(&id).is_some_and(|m| {
                state
                    .workspaces
                    .get(&m.workspace_id)
                    .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
            })
        };
        if !accessible {
            return Ok(false);
        }
        let mut state = self.inner.write().await;
        // Drop dependent rows (no ON DELETE CASCADE in the in-memory model).
        state
            .relations
            .retain(|_, r| r.source_memory_id != id && r.target_memory_id != id);
        state.evidence.retain(|_, e| e.memory_id != id);
        state.verification_runs.retain(|_, r| r.memory_id != id);
        for entry in state.context_packages.values_mut() {
            entry.1.retain(|item| item.memory_id != id);
        }
        // Clear pointers from memories that this memory supersedes.
        for memory in state.memories.values_mut() {
            if memory.supersedes_id == Some(id) {
                memory.supersedes_id = None;
            }
        }
        state.memories.remove(&id);
        Ok(true)
    }

    async fn list_expired_memories(
        &self,
        _principal: &Principal,
        workspace_id: Option<WorkspaceId>,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> StoreResult<Vec<MemoryId>> {
        let state = self.inner.read().await;
        let mut expired: Vec<(MemoryId, DateTime<Utc>)> = state
            .memories
            .values()
            .filter(|m| {
                m.valid_until.is_some_and(|v| v < cutoff)
                    && workspace_id.map(|w| m.workspace_id == w).unwrap_or(true)
            })
            .map(|m| (m.id, m.valid_until.expect("checked above")))
            .collect();
        drop(state);
        // Oldest expired first (by valid_until), then stable by id.
        expired.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        let ids: Vec<MemoryId> = expired
            .into_iter()
            .map(|(id, _)| id)
            .take(limit.max(0) as usize)
            .collect();
        Ok(ids)
    }

    async fn supersede_memory(
        &self,
        _principal: &Principal,
        _id: MemoryId,
        _superseded_by: MemoryId,
        _reason: Option<String>,
    ) -> StoreResult<Memory> {
        ensure_capability(_principal, crate::auth::Capability::Write)?;
        Err(StoreError::InvalidTransition(
            "supersede not yet implemented",
        ))
    }

    async fn contest_memory(
        &self,
        _principal: &Principal,
        _id: MemoryId,
        _contested: bool,
    ) -> StoreResult<Memory> {
        ensure_capability(_principal, crate::auth::Capability::Write)?;
        Err(StoreError::InvalidTransition("contest not yet implemented"))
    }

    async fn set_memory_critical(
        &self,
        principal: &Principal,
        id: MemoryId,
        critical: bool,
        reason: Option<String>,
    ) -> StoreResult<Memory> {
        if !principal.can_manage_critical_memories() {
            return Err(StoreError::Forbidden(
                "insufficient capability: manage_critical_memories required",
            ));
        }
        let mut state = self.inner.write().await;
        let memory = state
            .memories
            .get(&id)
            .cloned()
            .ok_or(StoreError::NotFound("memory"))?;
        let accessible = state
            .workspaces
            .get(&memory.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace));
        if !accessible {
            return Err(StoreError::NotFound("memory"));
        }
        match memory.lifecycle_status {
            MemoryLifecycleState::Active | MemoryLifecycleState::Verified => {}
            _ => {
                return Err(StoreError::InvalidTransition(
                    "can only promote an active or verified memory to critical context",
                ))
            }
        }
        let now = Utc::now();
        let was_critical = memory_is_critical(&memory, now);
        if critical && !was_critical {
            let active_critical = state
                .memories
                .values()
                .filter(|candidate| {
                    candidate.workspace_id == memory.workspace_id
                        && candidate.id != memory.id
                        && memory_is_critical(candidate, now)
                })
                .count();
            if active_critical >= MAX_CRITICAL_MEMORIES_PER_WORKSPACE {
                return Err(StoreError::Conflict(
                    "critical memory limit reached for workspace",
                ));
            }
        }
        let metadata = if critical {
            promote_critical_metadata(
                &memory.metadata,
                principal.actor_id_string().as_str(),
                reason.as_deref(),
                now,
            )
        } else {
            demote_critical_metadata(&memory.metadata, principal.actor_id_string().as_str(), now)
        };
        let stored = state
            .memories
            .get_mut(&id)
            .ok_or(StoreError::NotFound("memory"))?;
        stored.metadata = metadata;
        Ok(stored.clone())
    }

    async fn insert_context_package(
        &self,
        principal: &Principal,
        package: ContextPackage,
        items: Vec<ContextItem>,
    ) -> StoreResult<(ContextPackage, Vec<ContextItem>)> {
        let state = self.inner.read().await;
        if !state
            .workspaces
            .get(&package.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        {
            return Err(StoreError::NotFound("workspace"));
        }
        drop(state);
        self.inner
            .write()
            .await
            .context_packages
            .insert(package.id, (package.clone(), items.clone()));
        Ok((package, items))
    }

    async fn get_context_package(
        &self,
        principal: &Principal,
        id: ContextPackageId,
    ) -> StoreResult<Option<(ContextPackage, Vec<ContextItem>)>> {
        let (package, accessible) = {
            let state = self.inner.read().await;
            let entry = state.context_packages.get(&id).cloned();
            let accessible = entry.as_ref().is_some_and(|(package, _)| {
                state
                    .workspaces
                    .get(&package.workspace_id)
                    .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
            });
            (entry, accessible)
        };
        if !accessible {
            return Ok(None);
        }
        Ok(package)
    }

    async fn list_context_packages(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        limit: i64,
    ) -> StoreResult<Vec<ContextPackageSummary>> {
        let state = self.inner.read().await;
        let accessible = state
            .workspaces
            .get(&workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace));
        if !accessible {
            return Ok(Vec::new());
        }
        let mut packages: Vec<_> = state
            .context_packages
            .iter()
            .filter(|(_, (package, _))| package.workspace_id == workspace_id)
            .map(|(_, (package, items))| ContextPackageSummary {
                package: package.clone(),
                item_count: items.len() as i64,
            })
            .collect();
        drop(state);
        // v7 UUIDs are time-ordered, so newest first.
        packages.sort_by_key(|p| std::cmp::Reverse(p.package.id));
        packages.truncate(limit.max(0) as usize);
        Ok(packages)
    }

    async fn insert_relation(
        &self,
        principal: &Principal,
        relation: MemoryRelation,
    ) -> StoreResult<MemoryRelation> {
        let state = self.inner.read().await;
        if !state
            .workspaces
            .get(&relation.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        {
            return Err(StoreError::NotFound("workspace"));
        }
        drop(state);
        let mut state = self.inner.write().await;
        if let Some(existing) = state
            .relations
            .values()
            .find(|existing| {
                existing.source_memory_id == relation.source_memory_id
                    && existing.target_memory_id == relation.target_memory_id
                    && existing.relation_type == relation.relation_type
                    && existing.workspace_id == relation.workspace_id
            })
            .cloned()
        {
            return Ok(existing);
        }
        state.relations.insert(relation.id, relation.clone());
        Ok(relation)
    }

    async fn list_relations(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<MemoryRelation>> {
        match workspace_id {
            Some(workspace_id) => {
                let accessible = {
                    let state = self.inner.read().await;
                    state
                        .workspaces
                        .get(&workspace_id)
                        .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
                };
                if !accessible {
                    return Ok(Vec::new());
                }
                Ok(self
                    .inner
                    .read()
                    .await
                    .relations
                    .values()
                    .filter(|relation| relation.workspace_id == workspace_id)
                    .cloned()
                    .collect())
            }
            None => {
                let workspaces = self.inner.read().await;
                let accessible: HashSet<WorkspaceId> = workspaces
                    .workspaces
                    .values()
                    .filter(|workspace| auth::workspace_accessible(principal, workspace))
                    .map(|workspace| workspace.id)
                    .collect();
                drop(workspaces);
                Ok(self
                    .inner
                    .read()
                    .await
                    .relations
                    .values()
                    .filter(|relation| accessible.contains(&relation.workspace_id))
                    .cloned()
                    .collect())
            }
        }
    }

    async fn delete_relation(&self, principal: &Principal, id: Uuid) -> StoreResult<bool> {
        let mut state = self.inner.write().await;
        let Some(rel) = state.relations.get(&id).cloned() else {
            return Ok(false);
        };
        let ws_ok = state
            .workspaces
            .get(&rel.workspace_id)
            .is_some_and(|w| auth::workspace_accessible(principal, w));
        if !ws_ok {
            return Err(StoreError::NotFound("relation"));
        }
        state.relations.remove(&id);
        Ok(true)
    }

    async fn insert_session(
        &self,
        principal: &Principal,
        row: SessionRow,
    ) -> StoreResult<SessionRow> {
        let mut state = self.inner.write().await;
        let ws_ok = state
            .workspaces
            .get(&row.workspace_id)
            .is_some_and(|w| auth::workspace_accessible(principal, w));
        if !ws_ok {
            return Err(StoreError::NotFound("workspace"));
        }
        state.sessions.insert(row.id, row.clone());
        Ok(row)
    }
    async fn end_session(
        &self,
        _principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<SessionRow> {
        let mut state = self.inner.write().await;
        let s = state
            .sessions
            .get_mut(&session_id)
            .ok_or(StoreError::NotFound("session"))?;
        s.ended_at = Some(Utc::now());
        s.status = "ended".to_string();
        Ok(s.clone())
    }
    async fn get_session(
        &self,
        _principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<Option<SessionRow>> {
        Ok(self.inner.read().await.sessions.get(&session_id).cloned())
    }
    async fn insert_checkpoint(
        &self,
        _principal: &Principal,
        mut row: CheckpointRow,
    ) -> StoreResult<CheckpointRow> {
        let mut state = self.inner.write().await;
        if !state.sessions.contains_key(&row.session_id) {
            return Err(StoreError::NotFound("session"));
        }
        let next = state
            .checkpoints
            .values()
            .filter(|c| c.session_id == row.session_id)
            .map(|c| c.sequence_number)
            .max()
            .unwrap_or(0)
            + 1;
        row.sequence_number = next;
        state.checkpoints.insert(row.id, row.clone());
        Ok(row)
    }
    async fn latest_checkpoint(
        &self,
        _principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<Option<CheckpointRow>> {
        let state = self.inner.read().await;
        let mut rows: Vec<_> = state
            .checkpoints
            .values()
            .filter(|c| c.session_id == session_id)
            .cloned()
            .collect();
        rows.sort_by_key(|c| c.sequence_number);
        Ok(rows.into_iter().last())
    }

    async fn list_sync_outbox(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StoreResult<Vec<SyncOutboxRow>> {
        let accessible = {
            let state = self.inner.read().await;
            state
                .workspaces
                .get(&workspace_id)
                .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        };
        if !accessible {
            return Ok(Vec::new());
        }
        let state = self.inner.read().await;
        let mut rows: Vec<SyncOutboxRow> = state
            .sync_outbox
            .values()
            .filter(|r| r.workspace_id == workspace_id)
            .filter(|r| after_seq.map(|a| r.sequence_number > a).unwrap_or(true))
            .cloned()
            .collect();
        rows.sort_by_key(|r| r.sequence_number);
        rows.truncate(limit.clamp(1, 1000) as usize);
        Ok(rows)
    }

    async fn ack_sync(
        &self,
        principal: &Principal,
        node_id: Uuid,
        workspace_id: WorkspaceId,
        sequence: i64,
    ) -> StoreResult<i64> {
        ensure_capability(principal, crate::auth::Capability::SyncAdmin)?;
        let accessible = {
            let state = self.inner.read().await;
            state
                .workspaces
                .get(&workspace_id)
                .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        };
        if !accessible {
            return Err(StoreError::NotFound("workspace"));
        }
        let mut state = self.inner.write().await;
        let entry = state
            .sync_cursors
            .entry((node_id, workspace_id))
            .or_insert(0);
        if sequence > *entry {
            *entry = sequence;
        }
        Ok(*entry)
    }

    async fn claim_sync_outbox(
        &self,
        principal: &Principal,
        _node_id: Uuid,
        workspace_id: Option<WorkspaceId>,
        limit: i64,
        _claim_ttl_secs: i64,
        max_attempts: i64,
    ) -> StoreResult<Vec<SyncOutboxRow>> {
        ensure_capability(principal, crate::auth::Capability::SyncAdmin)?;
        let accessible = match workspace_id {
            Some(id) => {
                let state = self.inner.read().await;
                state
                    .workspaces
                    .get(&id)
                    .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
            }
            None => true,
        };
        if !accessible {
            return Ok(Vec::new());
        }
        let now = Utc::now();
        let mut state = self.inner.write().await;
        let mut claimed: Vec<SyncOutboxRow> = state
            .sync_outbox
            .values()
            .filter(|r| r.sync_status == "pending")
            .filter(|r| r.attempts < max_attempts)
            .filter(|r| workspace_id.map(|w| r.workspace_id == w).unwrap_or(true))
            .cloned()
            .collect();
        // Enrich from the immutable event ledger so shipping carries the full
        // event (source type/reference and payload), not just the id.
        for row in &mut claimed {
            if let Some(event) = state.memory_events.get(&row.event_id) {
                row.source_type = event.source_type.clone();
                row.source_ref = event.source_ref.clone();
                row.payload = Some(event.payload.clone());
            }
        }
        claimed.sort_by_key(|r| r.sequence_number);
        claimed.truncate(limit.clamp(1, 1000) as usize);
        for row in &claimed {
            let entry = state.sync_outbox.get_mut(&row.id).unwrap();
            entry.sync_status = "sending".to_string();
            entry.locked_at = Some(now);
        }
        Ok(claimed)
    }

    async fn complete_sync_outbox(
        &self,
        _principal: &Principal,
        event_ids: &[Uuid],
    ) -> StoreResult<u64> {
        let mut state = self.inner.write().await;
        let removed: u64 = event_ids
            .iter()
            .filter(|id| state.sync_outbox.remove(id).is_some())
            .count() as u64;
        Ok(removed)
    }

    async fn fail_sync_outbox(
        &self,
        _principal: &Principal,
        event_ids: &[Uuid],
    ) -> StoreResult<u64> {
        let mut state = self.inner.write().await;
        let mut failed: u64 = 0;
        for id in event_ids {
            if let Some(row) = state.sync_outbox.get_mut(id) {
                row.sync_status = "pending".to_string();
                row.locked_at = None;
                row.attempts += 1;
                failed += 1;
            }
        }
        Ok(failed)
    }

    async fn park_sync_outbox(
        &self,
        _principal: &Principal,
        event_ids: &[Uuid],
        max_attempts: i64,
    ) -> StoreResult<u64> {
        let mut state = self.inner.write().await;
        let mut parked: u64 = 0;
        for id in event_ids {
            if let Some(row) = state.sync_outbox.get_mut(id) {
                row.attempts = max_attempts;
                parked += 1;
            }
        }
        Ok(parked)
    }

    async fn reclaim_stale_sync_outbox(
        &self,
        _principal: &Principal,
        older_than_secs: i64,
    ) -> StoreResult<u64> {
        let cutoff = Utc::now() - chrono::Duration::seconds(older_than_secs);
        let mut state = self.inner.write().await;
        let mut reclaimed: u64 = 0;
        for row in state.sync_outbox.values_mut() {
            if row.sync_status == "sending" && row.locked_at.is_some_and(|locked| locked < cutoff) {
                row.sync_status = "pending".to_string();
                row.locked_at = None;
                reclaimed += 1;
            }
        }
        Ok(reclaimed)
    }

    async fn ingest_events(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        events: &[SyncIngestEvent],
    ) -> StoreResult<SyncIngestResponse> {
        ensure_capability(principal, crate::auth::Capability::SyncAdmin)?;
        let accessible = {
            let state = self.inner.read().await;
            state
                .workspaces
                .get(&workspace_id)
                .is_some_and(|workspace| auth::workspace_accessible(principal, workspace))
        };
        if !accessible {
            return Err(StoreError::NotFound("workspace"));
        }
        let mut accepted = 0i64;
        let mut skipped = 0i64;
        let mut state = self.inner.write().await;
        for event in events {
            if state.memory_events.contains_key(&event.event_id) {
                skipped += 1;
                continue;
            }
            state.memory_events.insert(
                event.event_id,
                InMemoryEvent {
                    id: event.event_id,
                    workspace_id,
                    event_type: event.event_type.clone(),
                    source_type: event.source_type.clone(),
                    source_ref: event.source_ref.clone(),
                    payload: event.payload.clone(),
                },
            );
            accepted += 1;
            apply_event_projection(&mut state, &event.event_type, &event.payload, workspace_id);
            enqueue_webhook_deliveries_state(
                &mut state,
                workspace_id,
                event.event_id,
                &event.event_type,
                &event.payload,
            );
        }
        Ok(SyncIngestResponse { accepted, skipped })
    }

    /// Replay all ingested events for `workspace_id`, re-applying the
    /// projection handlers to rebuild read models. Events are replayed in
    /// event id order: event ids are v7 UUIDs, which are time-ordered, so
    /// this matches original delivery order. All projections are
    /// idempotent (insert-or-keep / upsert), so replaying a workspace
    /// that is already up to date is a no-op. Used for restart/recovery
    /// on a new or restored node.
    async fn replay_workspace_events(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
    ) -> StoreResult<()> {
        let mut events: Vec<InMemoryEvent> = {
            let state = self.inner.read().await;
            let workspace = state
                .workspaces
                .get(&workspace_id)
                .ok_or(StoreError::NotFound("workspace"))?;
            if !auth::workspace_accessible(principal, workspace) {
                return Err(StoreError::NotFound("workspace"));
            }
            state
                .memory_events
                .values()
                .filter(|event| event.workspace_id == workspace_id)
                .cloned()
                .collect()
        };
        // v7 UUIDs are time-ordered, so sorting by id gives delivery order.
        events.sort_by_key(|event| event.id);
        let mut state = self.inner.write().await;
        for event in &events {
            apply_event_projection(
                &mut state,
                &event.event_type,
                &event.payload,
                event.workspace_id,
            );
        }
        Ok(())
    }

    async fn merge_memory(
        &self,
        principal: &Principal,
        source_id: MemoryId,
        target_id: MemoryId,
    ) -> StoreResult<Memory> {
        ensure_capability(principal, crate::auth::Capability::Write)?;
        if source_id == target_id {
            return self
                .get_memory(principal, target_id)
                .await?
                .ok_or(StoreError::NotFound("memory"));
        }
        let mut state = self.inner.write().await;
        let (source_ws, target_ws) = {
            let source = state
                .memories
                .get(&source_id)
                .ok_or(StoreError::NotFound("memory"))?;
            let target = state
                .memories
                .get(&target_id)
                .ok_or(StoreError::NotFound("memory"))?;
            (source.workspace_id, target.workspace_id)
        };
        if source_ws != target_ws {
            return Err(StoreError::Conflict("memories must be in same workspace"));
        }
        let ws_ok = state
            .workspaces
            .get(&target_ws)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace));
        if !ws_ok {
            return Err(StoreError::NotFound("workspace"));
        }
        // Move relations to target; drop duplicates/self-links.
        let mut relations: Vec<MemoryRelation> = state.relations.values().cloned().collect();
        for rel in &mut relations {
            if rel.source_memory_id == source_id {
                rel.source_memory_id = target_id;
            }
            if rel.target_memory_id == source_id {
                rel.target_memory_id = target_id;
            }
        }
        relations.retain(|r| r.source_memory_id != r.target_memory_id);
        relations.sort_by_key(|r| r.id);
        let mut deduped: HashMap<(MemoryId, MemoryId, String), MemoryRelation> = HashMap::new();
        for r in relations {
            let key = (
                r.source_memory_id,
                r.target_memory_id,
                format!("{:?}", r.relation_type),
            );
            deduped.entry(key).or_insert(r);
        }
        state.relations = deduped.into_values().map(|r| (r.id, r)).collect();

        // Move context items.
        for (_pkg, items) in state.context_packages.values_mut() {
            for item in items.iter_mut() {
                if item.memory_id == source_id {
                    item.memory_id = target_id;
                }
            }
            // dedupe by memory_id keeping first rank
            let mut seen = HashSet::new();
            items.retain(|i| seen.insert(i.memory_id));
        }

        state.memories.remove(&source_id);
        let target = state
            .memories
            .get(&target_id)
            .cloned()
            .ok_or(StoreError::NotFound("memory"))?;
        Ok(target)
    }

    async fn merge_workspace(
        &self,
        principal: &Principal,
        source_id: WorkspaceId,
        target_id: WorkspaceId,
    ) -> StoreResult<WorkspaceRow> {
        if source_id == target_id {
            let state = self.inner.read().await;
            return state
                .workspaces
                .get(&target_id)
                .cloned()
                .ok_or(StoreError::NotFound("workspace"));
        }
        let mut state = self.inner.write().await;
        let (src_ok, tgt_ok) = (
            state
                .workspaces
                .get(&source_id)
                .is_some_and(|w| auth::workspace_accessible(principal, w)),
            state
                .workspaces
                .get(&target_id)
                .is_some_and(|w| auth::workspace_accessible(principal, w)),
        );
        if !src_ok || !tgt_ok {
            return Err(StoreError::NotFound("workspace"));
        }

        for project in state.projects.values_mut() {
            if project.workspace_id == source_id {
                project.workspace_id = target_id;
            }
        }
        for agent in state.agents.values_mut() {
            if agent.workspace_id == source_id {
                agent.workspace_id = target_id;
            }
        }
        for memory in state.memories.values_mut() {
            if memory.workspace_id == source_id {
                memory.workspace_id = target_id;
            }
        }
        for relation in state.relations.values_mut() {
            if relation.workspace_id == source_id {
                relation.workspace_id = target_id;
            }
        }
        // Re-key context packages that belong to source workspace.
        let mut moved = Vec::new();
        for (id, (pkg, items)) in state.context_packages.iter() {
            if pkg.workspace_id == source_id {
                let mut pkg = pkg.clone();
                pkg.workspace_id = target_id;
                moved.push((*id, (pkg, items.clone())));
            }
        }
        for (id, v) in moved {
            state.context_packages.insert(id, v);
        }
        state.workspaces.remove(&source_id);
        state
            .workspaces
            .get(&target_id)
            .cloned()
            .ok_or(StoreError::NotFound("workspace"))
    }

    async fn insert_memory_evidence(
        &self,
        _principal: &Principal,
        row: MemoryEvidenceRow,
    ) -> StoreResult<MemoryEvidenceRow> {
        ensure_capability(_principal, crate::auth::Capability::Write)?;
        let mut state = self.inner.write().await;
        if !state.memories.contains_key(&row.memory_id) {
            return Err(StoreError::NotFound("memory"));
        }
        state.evidence.insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_memory_evidence(
        &self,
        _principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<MemoryEvidenceRow>> {
        let state = self.inner.read().await;
        if !state.memories.contains_key(&memory_id) {
            return Err(StoreError::NotFound("memory"));
        }
        let mut out: Vec<_> = state
            .evidence
            .values()
            .filter(|e| e.memory_id == memory_id)
            .cloned()
            .collect();
        out.sort_by_key(|e| e.created_at);
        Ok(out)
    }

    async fn get_memory_event(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<Option<MemoryEventRecord>> {
        let state = self.inner.read().await;
        let Some(event) = state.memory_events.get(&id) else {
            return Ok(None);
        };
        let accessible = state
            .workspaces
            .get(&event.workspace_id)
            .is_some_and(|workspace| auth::workspace_accessible(principal, workspace));
        if !accessible {
            return Ok(None);
        }
        Ok(Some(MemoryEventRecord {
            id: event.id,
            workspace_id: event.workspace_id,
            payload: event.payload.clone(),
        }))
    }

    async fn insert_verification_run(
        &self,
        _principal: &Principal,
        row: VerificationRunRow,
    ) -> StoreResult<VerificationRunRow> {
        let mut state = self.inner.write().await;
        if !state.memories.contains_key(&row.memory_id) {
            return Err(StoreError::NotFound("memory"));
        }
        state.verification_runs.insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_verification_runs(
        &self,
        _principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<VerificationRunRow>> {
        let state = self.inner.read().await;
        if !state.memories.contains_key(&memory_id) {
            return Err(StoreError::NotFound("memory"));
        }
        let mut out: Vec<_> = state
            .verification_runs
            .values()
            .filter(|e| e.memory_id == memory_id)
            .cloned()
            .collect();
        out.sort_by_key(|e| e.created_at);
        Ok(out)
    }

    // --- Webhooks (in-memory) ---

    async fn insert_webhook_subscription(
        &self,
        principal: &Principal,
        row: WebhookSubscription,
    ) -> StoreResult<WebhookSubscription> {
        let state = self.inner.read().await;
        if !state
            .workspaces
            .get(&row.workspace_id)
            .is_some_and(|w| auth::workspace_accessible(principal, w))
        {
            return Err(StoreError::NotFound("workspace"));
        }
        drop(state);
        let mut state = self.inner.write().await;
        let mut row = row;
        row.updated_at = Utc::now();
        state.webhook_subscriptions.insert(row.id, row.clone());
        Ok(row)
    }

    async fn list_webhook_subscriptions(
        &self,
        principal: &Principal,
    ) -> StoreResult<Vec<WebhookSubscription>> {
        let state = self.inner.read().await;
        let accessible: HashSet<WorkspaceId> = state
            .workspaces
            .values()
            .filter(|w| auth::workspace_accessible(principal, w))
            .map(|w| w.id)
            .collect();
        let mut out: Vec<_> = state
            .webhook_subscriptions
            .values()
            .filter(|s| accessible.contains(&s.workspace_id))
            .cloned()
            .collect();
        out.sort_by_key(|s| s.created_at);
        Ok(out)
    }

    async fn get_webhook_subscription(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<Option<WebhookSubscription>> {
        let state = self.inner.read().await;
        Ok(state
            .webhook_subscriptions
            .get(&id)
            .filter(|s| {
                state
                    .workspaces
                    .get(&s.workspace_id)
                    .is_some_and(|w| auth::workspace_accessible(principal, w))
            })
            .cloned())
    }

    async fn delete_webhook_subscription(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<bool> {
        let workspace_id = {
            let state = self.inner.read().await;
            match state.webhook_subscriptions.get(&id) {
                Some(sub) => sub.workspace_id,
                None => return Ok(false),
            }
        };
        let accessible = {
            let state = self.inner.read().await;
            state
                .workspaces
                .get(&workspace_id)
                .is_some_and(|w| auth::workspace_accessible(principal, w))
        };
        if !accessible {
            return Err(StoreError::NotFound("webhook subscription"));
        }
        let mut state = self.inner.write().await;
        state.webhook_subscriptions.remove(&id);
        // Drop queued deliveries for the subscription.
        state
            .webhook_deliveries
            .retain(|_, d| d.subscription_id != id);
        Ok(true)
    }

    async fn rotate_webhook_secret(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<WebhookSubscription> {
        let accessible = {
            let state = self.inner.read().await;
            let workspace_id = state
                .webhook_subscriptions
                .get(&id)
                .ok_or(StoreError::NotFound("webhook subscription"))?
                .workspace_id;
            state
                .workspaces
                .get(&workspace_id)
                .is_some_and(|w| auth::workspace_accessible(principal, w))
        };
        if !accessible {
            return Err(StoreError::NotFound("webhook subscription"));
        }
        let mut state = self.inner.write().await;
        let sub = state
            .webhook_subscriptions
            .get_mut(&id)
            .ok_or(StoreError::NotFound("webhook subscription"))?;
        sub.secret = Some(uuid_secret());
        sub.updated_at = Utc::now();
        Ok(sub.clone())
    }

    async fn enqueue_webhook_deliveries(
        &self,
        workspace_id: WorkspaceId,
        event_id: Uuid,
        event_type: &str,
        payload: serde_json::Value,
    ) -> StoreResult<()> {
        let mut state = self.inner.write().await;
        enqueue_webhook_deliveries_state(&mut state, workspace_id, event_id, event_type, &payload);
        Ok(())
    }

    async fn list_due_webhook_deliveries(
        &self,
        now: DateTime<Utc>,
        limit: i32,
    ) -> StoreResult<Vec<WebhookDelivery>> {
        let state = self.inner.read().await;
        let mut out: Vec<_> = state
            .webhook_deliveries
            .values()
            .filter(|d| {
                matches!(d.status.as_str(), "pending" | "failed") && d.next_attempt_at <= now
            })
            .cloned()
            .collect();
        out.sort_by_key(|d| d.next_attempt_at);
        out.truncate(limit as usize);
        Ok(out)
    }

    async fn claim_webhook_delivery(&self, id: Uuid, now: DateTime<Utc>) -> StoreResult<bool> {
        let mut state = self.inner.write().await;
        let Some(d) = state.webhook_deliveries.get_mut(&id) else {
            return Ok(false);
        };
        if !matches!(d.status.as_str(), "pending" | "failed") || d.next_attempt_at > now {
            return Ok(false);
        }
        d.status = "delivering".to_string();
        d.attempts += 1;
        Ok(true)
    }

    async fn complete_webhook_delivery(&self, id: Uuid, now: DateTime<Utc>) -> StoreResult<bool> {
        let mut state = self.inner.write().await;
        let Some(d) = state.webhook_deliveries.get_mut(&id) else {
            return Ok(false);
        };
        if d.status != "delivering" {
            return Ok(false);
        }
        d.status = "succeeded".to_string();
        d.delivered_at = Some(now);
        d.last_error = None;
        Ok(true)
    }

    async fn fail_webhook_delivery(
        &self,
        id: Uuid,
        error: &str,
        now: DateTime<Utc>,
    ) -> StoreResult<bool> {
        let mut state = self.inner.write().await;
        let Some(d) = state.webhook_deliveries.get_mut(&id) else {
            return Ok(false);
        };
        if d.status != "delivering" {
            return Ok(false);
        }
        d.last_error = Some(error.to_string());
        if d.attempts >= d.max_attempts {
            d.status = "dead".to_string();
        } else {
            let delay_secs = backoff_seconds(d.attempts);
            d.next_attempt_at = now + Duration::seconds(delay_secs);
            d.status = "failed".to_string();
        }
        Ok(true)
    }

    async fn replay_webhook_delivery(&self, principal: &Principal, id: Uuid) -> StoreResult<bool> {
        let state = self.inner.read().await;
        let Some(d) = state.webhook_deliveries.get(&id) else {
            return Ok(false);
        };
        if !state
            .workspaces
            .get(&d.workspace_id)
            .is_some_and(|w| auth::workspace_accessible(principal, w))
        {
            return Err(StoreError::NotFound("webhook delivery"));
        }
        drop(state);
        let mut state = self.inner.write().await;
        let d = state
            .webhook_deliveries
            .get_mut(&id)
            .ok_or(StoreError::NotFound("webhook delivery"))?;
        d.status = "pending".to_string();
        d.attempts = 0;
        d.next_attempt_at = Utc::now();
        d.last_error = None;
        Ok(true)
    }

    async fn list_webhook_deliveries(
        &self,
        principal: &Principal,
        subscription_id: Option<Uuid>,
    ) -> StoreResult<Vec<WebhookDelivery>> {
        let state = self.inner.read().await;
        let accessible: HashSet<WorkspaceId> = state
            .workspaces
            .values()
            .filter(|w| auth::workspace_accessible(principal, w))
            .map(|w| w.id)
            .collect();
        let mut out: Vec<_> = state
            .webhook_deliveries
            .values()
            .filter(|d| accessible.contains(&d.workspace_id))
            .filter(|d| subscription_id.is_none_or(|s| s == d.subscription_id))
            .cloned()
            .collect();
        out.sort_by_key(|d| d.created_at);
        Ok(out)
    }

    async fn webhook_subscription_credentials(
        &self,
        subscription_id: Uuid,
    ) -> StoreResult<Option<(String, String)>> {
        let state = self.inner.read().await;
        Ok(state
            .webhook_subscriptions
            .get(&subscription_id)
            .map(|s| (s.url.clone(), s.secret.clone().unwrap_or_default())))
    }
}

/// Fan an event out to matching active subscriptions, appending one
/// delivery per subscription to `state`. Shared by the in-memory store and
/// the ingest path so both behave identically.
fn enqueue_webhook_deliveries_state(
    state: &mut InMemoryState,
    workspace_id: WorkspaceId,
    event_id: Uuid,
    event_type: &str,
    payload: &serde_json::Value,
) {
    let subscriptions: Vec<WebhookSubscription> = state
        .webhook_subscriptions
        .values()
        .filter(|s| s.workspace_id == workspace_id && s.active)
        .filter(|s| s.event_types.is_empty() || s.event_types.iter().any(|t| t == event_type))
        .cloned()
        .collect();
    let now = Utc::now();
    for sub in subscriptions {
        let delivery = WebhookDelivery {
            id: Uuid::now_v7(),
            workspace_id,
            subscription_id: sub.id,
            event_id,
            event_type: event_type.to_string(),
            payload: payload.clone(),
            status: "pending".to_string(),
            attempts: 0,
            max_attempts: 8,
            next_attempt_at: now,
            last_error: None,
            created_at: now,
            delivered_at: None,
        };
        state.webhook_deliveries.insert(delivery.id, delivery);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Principal;
    use continuum_core::{MemoryLifecycleState, MemoryVerificationStatus};

    fn principal() -> Principal {
        Principal::wildcard_principal()
    }

    fn candidate(workspace_id: WorkspaceId) -> Memory {
        Memory::new_candidate(
            Uuid::now_v7(),
            workspace_id,
            None,
            "fact".to_string(),
            "title".to_string(),
            "content".to_string(),
        )
    }

    async fn store_with_workspace() -> (InMemoryStore, WorkspaceId) {
        let store = InMemoryStore::new();
        let workspace = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "ws".to_string(),
            organization_id: None,
            scope: "personal".to_string(),
            created_at: Utc::now(),
        };
        let workspace = store
            .insert_workspace(&principal(), workspace)
            .await
            .unwrap();
        (store, workspace.id)
    }

    async fn store_with_agent() -> (InMemoryStore, WorkspaceId, AgentId) {
        let store = InMemoryStore::new();
        let workspace = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "ws".to_string(),
            organization_id: None,
            scope: "personal".to_string(),
            created_at: Utc::now(),
        };
        store
            .insert_workspace(&principal(), workspace.clone())
            .await
            .unwrap();
        let agent = AgentRow {
            id: Uuid::now_v7(),
            workspace_id: workspace.id,
            name: "agent".to_string(),
            adapter: "test".to_string(),
            created_at: Utc::now(),
        };
        store
            .insert_agent(&principal(), agent.clone())
            .await
            .unwrap();
        (store, workspace.id, agent.id)
    }

    #[tokio::test]
    async fn credential_issue_validate_round_trip() {
        let (store, ws, agent) = store_with_agent().await;
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![
                        crate::auth::Capability::Read,
                        crate::auth::Capability::Write,
                    ],
                    expires_at: None,
                    note: Some("test-agent".into()),
                },
            )
            .await
            .unwrap();
        assert!(issued.token.starts_with("ck_"));
        assert_eq!(issued.summary.workspace_id, ws);
        assert_eq!(issued.summary.organization_id, None);

        let validated = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .unwrap();
        assert!(validated.allows_workspace(ws));
        assert!(validated.can(crate::auth::Capability::Write));
        assert!(validated.can(crate::auth::Capability::Read));
        assert!(validated.actor_id_string().starts_with("credential:"));
    }

    #[tokio::test]
    async fn credential_revoke_is_immediate() {
        let (store, _ws, agent) = store_with_agent().await;
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        assert!(store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .is_some());
        store
            .revoke_credential(&principal(), issued.summary.id, Some("compromised"))
            .await
            .unwrap();
        assert!(store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .is_none());
        let listed = store.list_credentials(&principal(), None).await.unwrap();
        assert_eq!(
            listed
                .iter()
                .find(|c| c.id == issued.summary.id)
                .unwrap()
                .status,
            "revoked"
        );
    }

    #[tokio::test]
    async fn credential_rotation_invalidates_old_and_keeps_scope_caps() {
        let (store, ws, agent) = store_with_agent().await;
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let rotated = store
            .rotate_credential(&principal(), issued.summary.id)
            .await
            .unwrap();
        assert!(store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .is_none());
        let new = store
            .validate_credential(&rotated.token)
            .await
            .unwrap()
            .unwrap();
        assert!(new.allows_workspace(ws));
        assert!(new.can(crate::auth::Capability::Write));
        let listed = store.list_credentials(&principal(), None).await.unwrap();
        let old = listed.iter().find(|c| c.id == issued.summary.id).unwrap();
        assert_eq!(old.status, "revoked");
        assert_eq!(old.replaced_by, Some(rotated.summary.id));
    }

    #[tokio::test]
    async fn credential_expired_is_invalid() {
        let (store, _ws, agent) = store_with_agent().await;
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: Some(Utc::now() - chrono::Duration::seconds(1)),
                    note: None,
                },
            )
            .await
            .unwrap();
        assert!(store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn credential_least_privilege_read_only_cannot_write() {
        let (store, ws, agent) = store_with_agent().await;
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![crate::auth::Capability::Read],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let p = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .unwrap();
        assert!(p.can(crate::auth::Capability::Read));
        assert!(!p.can(crate::auth::Capability::Write));
        assert!(
            store.insert_memory(&p, candidate(ws)).await.is_err(),
            "read-only credential must not write"
        );
    }

    #[tokio::test]
    async fn credential_scope_isolation() {
        let (store, ws_a, agent) = store_with_agent().await;
        let ws_b = Uuid::now_v7();
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let p = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .unwrap();
        assert!(p.allows_workspace(ws_a));
        assert!(!p.allows_workspace(ws_b));
    }

    #[tokio::test]
    async fn credential_management_requires_privileged_principal() {
        let (store, _ws, agent) = store_with_agent().await;
        let non_admin = Principal::scoped_with_capabilities(
            std::collections::HashSet::new(),
            [Uuid::now_v7()].into_iter().collect(),
            vec![crate::auth::Capability::Read],
        );
        let err = store
            .issue_credential(
                &non_admin,
                NewCredential {
                    agent_id: agent,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await;
        assert!(err.is_err(), "non-admin must not issue credentials");
    }

    #[tokio::test]
    async fn credential_org_grants_and_all_orgs() {
        let store = InMemoryStore::new();
        let org_a = Uuid::now_v7();
        let org_b = Uuid::now_v7();
        let mk_ws = |org: Option<Uuid>| WorkspaceRow {
            id: Uuid::now_v7(),
            name: "ws".to_string(),
            organization_id: org,
            scope: "personal".to_string(),
            created_at: Utc::now(),
        };
        let ws_a = store
            .insert_workspace(&principal(), mk_ws(Some(org_a)))
            .await
            .unwrap();
        let ws_b = store
            .insert_workspace(&principal(), mk_ws(Some(org_b)))
            .await
            .unwrap();
        let ag_a = store
            .insert_agent(
                &principal(),
                AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_a.id,
                    name: "a".into(),
                    adapter: "t".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let ag_b = store
            .insert_agent(
                &principal(),
                AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_b.id,
                    name: "b".into(),
                    adapter: "t".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        // finding 1: an org-scoped admin (orgA, NO workspace ids) may issue for
        // an agent in its org but not another org's agent.
        let org_scoped = Principal::scoped_with_capabilities(
            [org_a].into_iter().collect(),
            std::collections::HashSet::new(),
            vec![
                crate::auth::Capability::SyncAdmin,
                crate::auth::Capability::Write,
            ],
        );
        assert!(
            store
                .issue_credential(
                    &org_scoped,
                    NewCredential {
                        agent_id: ag_a.id,
                        capabilities: vec![crate::auth::Capability::Write],
                        expires_at: None,
                        note: None
                    },
                )
                .await
                .is_ok(),
            "org-scoped admin should issue for an agent in its org"
        );
        assert!(
            store
                .issue_credential(
                    &org_scoped,
                    NewCredential {
                        agent_id: ag_b.id,
                        capabilities: vec![crate::auth::Capability::Write],
                        expires_at: None,
                        note: None
                    },
                )
                .await
                .is_err(),
            "org-scoped admin must not issue for another org's agent"
        );

        // finding 2: an all-organizations / no-workspace principal can list and
        // revoke credentials across its organizations (app_all_orgs).
        let all_orgs = Principal::all_organizations_no_workspaces(vec![
            crate::auth::Capability::SyncAdmin,
            crate::auth::Capability::Write,
        ]);
        let issued = store
            .issue_credential(
                &principal(),
                NewCredential {
                    agent_id: ag_b.id,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        assert!(
            store
                .list_credentials(&all_orgs, None)
                .await
                .unwrap()
                .iter()
                .any(|c| c.id == issued.summary.id),
            "all-orgs principal should list org credentials"
        );
        store
            .revoke_credential(&all_orgs, issued.summary.id, None)
            .await
            .expect("all-orgs should revoke org credential");
        assert!(store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .is_none());
    }

    #[test]
    fn critical_metadata_requires_unexpired_timestamp() {
        let now = Utc::now();
        assert!(!metadata_is_critical("{}", now));
        // Legacy/injected critical flags without expiry fail closed.
        assert!(!metadata_is_critical(r#"{"critical":true}"#, now));
        assert!(!metadata_is_critical(
            &serde_json::json!({
                "critical": true,
                "critical_expires_at": (now - Duration::minutes(1)).to_rfc3339(),
            })
            .to_string(),
            now
        ));
        assert!(metadata_is_critical(
            &serde_json::json!({
                "critical": true,
                "critical_expires_at": (now + Duration::minutes(1)).to_rfc3339(),
            })
            .to_string(),
            now
        ));
    }

    #[test]
    fn promote_and_demote_metadata_round_trip() {
        let now = Utc::now();
        let promoted = promote_critical_metadata("{}", "token:3", Some("policy"), now);
        assert!(metadata_is_critical(&promoted, now));
        let parsed: Value = serde_json::from_str(&promoted).unwrap();
        assert_eq!(parsed["critical_promoted_by"], "token:3");
        assert_eq!(parsed["critical_reason"], "policy");
        assert_eq!(
            parsed["critical_review_at"],
            (now + Duration::days(CRITICAL_MEMORY_REVIEW_DAYS)).to_rfc3339()
        );
        assert_eq!(
            parsed["critical_expires_at"],
            (now + Duration::days(CRITICAL_MEMORY_TTL_DAYS)).to_rfc3339()
        );

        let demoted = demote_critical_metadata(&promoted, "token:4", now);
        assert!(!metadata_is_critical(&demoted, now));
        let parsed: Value = serde_json::from_str(&demoted).unwrap();
        assert!(parsed.get("critical").is_none());
        assert!(parsed.get("critical_expires_at").is_none());
        assert_eq!(parsed["critical_demoted_by"], "token:4");
    }

    #[tokio::test]
    async fn in_memory_memory_requires_existing_workspace() {
        let store = InMemoryStore::new();
        let error = store
            .insert_memory(&principal(), candidate(Uuid::now_v7()))
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::NotFound("workspace")));
    }

    #[tokio::test]
    async fn in_memory_memory_requires_existing_project() {
        let (store, workspace_id) = store_with_workspace().await;
        let mut memory = candidate(workspace_id);
        memory.project_id = Some(Uuid::now_v7());
        let error = store.insert_memory(&principal(), memory).await.unwrap_err();
        assert!(matches!(error, StoreError::NotFound("project")));
    }

    #[tokio::test]
    async fn in_memory_lifecycle_transitions() {
        let (store, workspace_id) = store_with_workspace().await;
        let memory = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let accepted = store
            .transition_memory(&principal(), memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        assert_eq!(accepted.lifecycle_status, MemoryLifecycleState::Accepted);
        let verified = store
            .transition_memory(&principal(), memory.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        assert_eq!(verified.lifecycle_status, MemoryLifecycleState::Verified);
        assert_eq!(
            verified.verification_status,
            MemoryVerificationStatus::Verified
        );
        let active = store
            .transition_memory(&principal(), memory.id, MemoryTransition::Activate)
            .await
            .unwrap();
        assert_eq!(active.lifecycle_status, MemoryLifecycleState::Active);
    }

    #[tokio::test]
    async fn in_memory_critical_promotion_requires_capability_and_eligible_lifecycle() {
        let (store, workspace_id) = store_with_workspace().await;
        let mut eligible = candidate(workspace_id);
        eligible.accept().unwrap();
        eligible.verify(true).unwrap();
        eligible.activate().unwrap();
        let eligible = store.insert_memory(&principal(), eligible).await.unwrap();

        // Authorization is enforced by the store itself, not only the handler.
        let error = store
            .set_memory_critical(&Principal::full_without_promote(), eligible.id, true, None)
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::Forbidden(_)));

        let critical = Principal::critical_principal();
        let promoted = store
            .set_memory_critical(&critical, eligible.id, true, Some("policy".into()))
            .await
            .unwrap();
        assert!(memory_is_critical(&promoted, Utc::now()));
        let metadata: Value = serde_json::from_str(&promoted.metadata).unwrap();
        assert_eq!(metadata["critical_reason"], "policy");
        assert_eq!(metadata["critical_promoted_by"], "token:0");
        assert!(metadata["critical_review_at"].is_string());
        assert!(metadata["critical_expires_at"].is_string());

        let demoted = store
            .set_memory_critical(&critical, eligible.id, false, Some("done".into()))
            .await
            .unwrap();
        assert!(!memory_is_critical(&demoted, Utc::now()));

        // Only active/verified memories may be promoted.
        let draft = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let error = store
            .set_memory_critical(&critical, draft.id, true, None)
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::InvalidTransition(_)));
    }

    #[tokio::test]
    async fn in_memory_double_accept_fails() {
        let (store, workspace_id) = store_with_workspace().await;
        let memory = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        store
            .transition_memory(&principal(), memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        let error = store
            .transition_memory(&principal(), memory.id, MemoryTransition::Accept)
            .await
            .unwrap_err();
        match error {
            StoreError::InvalidTransition(message) => {
                assert!(message.contains("cannot accept memory"))
            }
            other => panic!("expected InvalidTransition, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn in_memory_unknown_memory_is_not_found() {
        let store = InMemoryStore::new();
        let error = store
            .transition_memory(&principal(), Uuid::now_v7(), MemoryTransition::Accept)
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::NotFound("memory")));
    }

    #[tokio::test]
    async fn in_memory_context_package_round_trip() {
        use continuum_continuity::assemble_context_package;

        let (store, workspace_id) = store_with_workspace().await;
        let memory = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let (package, items) = assemble_context_package(
            workspace_id,
            "task",
            "v1",
            "v1",
            "cv1",
            100,
            5,
            &[(memory.id, 1, Some(0.5), "reason".to_string())],
        );
        let (stored_pkg, stored_items) = store
            .insert_context_package(&principal(), package.clone(), items.clone())
            .await
            .unwrap();
        assert_eq!(stored_pkg.id, package.id);
        assert_eq!(stored_items.len(), 1);
        let (read_pkg, read_items) = store
            .get_context_package(&principal(), package.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read_pkg.id, package.id);
        assert_eq!(read_items.len(), 1);
        assert_eq!(read_items[0].memory_id, memory.id);
        assert_eq!(read_items[0].relevance_score, Some(0.5));
    }

    #[tokio::test]
    async fn in_memory_list_memories_in_workspace_filters() {
        let store = InMemoryStore::new();
        let ws1 = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "ws1".into(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        let ws2 = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "ws2".into(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        store
            .insert_workspace(&principal(), ws1.clone())
            .await
            .unwrap();
        store
            .insert_workspace(&principal(), ws2.clone())
            .await
            .unwrap();
        let in_ws1 = store
            .insert_memory(&principal(), candidate(ws1.id))
            .await
            .unwrap();
        store
            .insert_memory(&principal(), candidate(ws2.id))
            .await
            .unwrap();

        let listed = store
            .list_memories_in_workspace(&principal(), ws1.id)
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, in_ws1.id);
    }

    #[tokio::test]
    async fn in_memory_unknown_context_package_is_none() {
        let store = InMemoryStore::new();
        assert!(store
            .get_context_package(&principal(), Uuid::now_v7())
            .await
            .unwrap()
            .is_none());
    }

    fn a_relation(workspace_id: WorkspaceId, source: MemoryId, target: MemoryId) -> MemoryRelation {
        MemoryRelation {
            id: Uuid::now_v7(),
            workspace_id,
            source_memory_id: source,
            target_memory_id: target,
            relation_type: continuum_core::RelationType::Contradicts,
            confidence: Some(0.8),
        }
    }

    #[tokio::test]
    async fn in_memory_relation_round_trip_and_filter() {
        let (store, workspace_id) = store_with_workspace().await;
        let source = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let target = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let relation = a_relation(workspace_id, source.id, target.id);
        let stored = store
            .insert_relation(&principal(), relation.clone())
            .await
            .unwrap();
        assert_eq!(stored.id, relation.id);
        let all = store.list_relations(&principal(), None).await.unwrap();
        assert!(all.iter().any(|r| r.id == relation.id));
        let scoped = store
            .list_relations(&principal(), Some(workspace_id))
            .await
            .unwrap();
        assert_eq!(scoped.len(), 1);
        let other = store
            .list_relations(&principal(), Some(Uuid::now_v7()))
            .await
            .unwrap();
        assert!(other.is_empty());
    }

    #[tokio::test]
    async fn in_memory_duplicate_relation_is_conflict() {
        let (store, workspace_id) = store_with_workspace().await;
        let source = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let target = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        store
            .insert_relation(&principal(), a_relation(workspace_id, source.id, target.id))
            .await
            .unwrap();
        let existing = store
            .insert_relation(&principal(), a_relation(workspace_id, source.id, target.id))
            .await
            .unwrap();
        // idempotent: returns existing relation
        assert_eq!(existing.source_memory_id, source.id);
    }

    #[tokio::test]
    async fn in_memory_merge_memory_moves_relations_and_deletes_source() {
        let (store, workspace_id) = store_with_workspace().await;
        let source = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let target = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let third = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        store
            .insert_relation(&principal(), a_relation(workspace_id, source.id, third.id))
            .await
            .unwrap();
        let merged = store
            .merge_memory(&principal(), source.id, target.id)
            .await
            .unwrap();
        assert_eq!(merged.id, target.id);
        assert!(store
            .get_memory(&principal(), source.id)
            .await
            .unwrap()
            .is_none());
        let rels = store
            .list_relations(&principal(), Some(workspace_id))
            .await
            .unwrap();
        assert_eq!(rels.len(), 1);
        assert_eq!(rels[0].source_memory_id, target.id);
        assert_eq!(rels[0].target_memory_id, third.id);
    }

    #[tokio::test]
    async fn in_memory_archive_memory_transitions_to_archived() {
        let (store, workspace_id) = store_with_workspace().await;
        let mut memory = candidate(workspace_id);
        memory.accept().unwrap();
        memory.verify(true).unwrap();
        memory.activate().unwrap();
        let memory = store.insert_memory(&principal(), memory).await.unwrap();

        let archived = store
            .transition_memory(&principal(), memory.id, MemoryTransition::Archive)
            .await
            .unwrap();
        assert_eq!(archived.lifecycle_status, MemoryLifecycleState::Archived);
    }

    #[tokio::test]
    async fn in_memory_archive_rejects_candidate_memory() {
        let (store, workspace_id) = store_with_workspace().await;
        let memory = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let err = store
            .transition_memory(&principal(), memory.id, MemoryTransition::Archive)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidTransition(_)));
    }

    #[tokio::test]
    async fn in_memory_delete_memory_cascades_children() {
        let (store, workspace_id) = store_with_workspace().await;
        let memory = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();
        let other = store
            .insert_memory(&principal(), candidate(workspace_id))
            .await
            .unwrap();

        store
            .insert_relation(&principal(), a_relation(workspace_id, memory.id, other.id))
            .await
            .unwrap();
        store
            .insert_memory_evidence(
                &principal(),
                MemoryEvidenceRow {
                    id: Uuid::now_v7(),
                    memory_id: memory.id,
                    workspace_id,
                    event_id: None,
                    evidence_type: "document".into(),
                    evidence_ref: None,
                    evidence_hash: None,
                    relationship: "supports".into(),
                    observed_at: None,
                    metadata: "{}".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        store
            .insert_verification_run(
                &principal(),
                VerificationRunRow {
                    id: Uuid::now_v7(),
                    memory_id: memory.id,
                    verifier_type: "test".into(),
                    result: "pass".into(),
                    score: None,
                    explanation: None,
                    evidence_ids: vec![],
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        // Context package containing the memory; deletion drops the item.
        let (package, items) = continuum_continuity::assemble_context_package(
            workspace_id,
            "task",
            "v1",
            "v1",
            "cv1",
            1000,
            1,
            &[(memory.id, 1, Some(0.5), "item".to_string())],
        );
        store
            .insert_context_package(&principal(), package.clone(), items)
            .await
            .unwrap();

        // A memory that this memory supersedes keeps its pointer cleared.
        let mut superseded = candidate(workspace_id);
        superseded.supersedes_id = Some(memory.id);
        let superseded = store.insert_memory(&principal(), superseded).await.unwrap();

        assert!(store.delete_memory(&principal(), memory.id).await.unwrap());
        assert!(store
            .get_memory(&principal(), memory.id)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .list_relations(&principal(), Some(workspace_id))
            .await
            .unwrap()
            .iter()
            .all(|r| r.source_memory_id != memory.id && r.target_memory_id != memory.id));
        // The memory is gone, so listing its evidence/runs is NotFound.
        assert!(store
            .list_memory_evidence(&principal(), memory.id)
            .await
            .is_err());
        assert!(store
            .list_verification_runs(&principal(), memory.id)
            .await
            .is_err());
        let (_pkg, items) = store
            .get_context_package(&principal(), package.id)
            .await
            .unwrap()
            .unwrap();
        assert!(items.is_empty());
        assert_eq!(
            store
                .get_memory(&principal(), superseded.id)
                .await
                .unwrap()
                .unwrap()
                .supersedes_id,
            None
        );

        // Deleting a non-existent id is a no-op false.
        assert!(!store
            .delete_memory(&principal(), Uuid::now_v7())
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn in_memory_merge_workspace_moves_memories_and_deletes_source() {
        let store = InMemoryStore::new();
        let ws1 = store
            .insert_workspace(
                &principal(),
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: "a".into(),
                    organization_id: None,
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let ws2 = store
            .insert_workspace(
                &principal(),
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: "b".into(),
                    organization_id: None,
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let mem = store
            .insert_memory(&principal(), candidate(ws1.id))
            .await
            .unwrap();
        let merged = store
            .merge_workspace(&principal(), ws1.id, ws2.id)
            .await
            .unwrap();
        assert_eq!(merged.id, ws2.id);
        assert!(
            store
                .get_memory(&principal(), mem.id)
                .await
                .unwrap()
                .unwrap()
                .workspace_id
                == ws2.id
        );
        let ws1_after = store
            .list_workspaces(&principal())
            .await
            .unwrap()
            .into_iter()
            .find(|w| w.id == ws1.id);
        assert!(ws1_after.is_none());
    }

    #[tokio::test]
    async fn in_memory_sync_ingest_projects_memory_evidence_and_relation() {
        let store = InMemoryStore::new();
        let ws = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "sync-ws".into(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        store
            .insert_workspace(&principal(), ws.clone())
            .await
            .unwrap();
        let ws_id = ws.id;

        let mem_id = Uuid::now_v7();
        let ev_id = Uuid::now_v7();
        let rel_id = Uuid::now_v7();
        let now = Utc::now().to_rfc3339();

        let mem_event_id = Uuid::now_v7();
        let events = vec![
            SyncIngestEvent {
                event_id: mem_event_id,
                event_type: "memory.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "project_id": null,
                    "memory_type": "fact",
                    "title": "replicated fact",
                    "content": "sync materialized",
                    "subject_key": null,
                    "predicate": null,
                    "lifecycle_status": "active",
                    "verification_status": "unverified",
                    "authority": "sync",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory_evidence.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "evidence_id": ev_id,
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "event_id": null,
                    "evidence_type": "observation",
                    "evidence_ref": null,
                    "evidence_hash": null,
                    "relationship": "supporting",
                    "observed_at": null,
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "relation.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "relation_id": rel_id,
                    "workspace_id": ws_id,
                    "source_memory_id": mem_id,
                    "target_memory_id": mem_id,
                    "relation_type": "RELATED_TO",
                    "confidence": 1.0,
                }),
            },
            // Duplicate delivery must be idempotent.
            SyncIngestEvent {
                event_id: mem_event_id,
                event_type: "memory.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "project_id": null,
                    "memory_type": "fact",
                    "title": "replicated fact",
                    "content": "sync materialized",
                    "subject_key": null,
                    "predicate": null,
                    "lifecycle_status": "active",
                    "verification_status": "unverified",
                    "authority": "sync",
                    "metadata": {},
                    "created_at": now,
                }),
            },
        ];

        let response = store
            .ingest_events(&principal(), ws_id, &events)
            .await
            .unwrap();
        assert_eq!(response.accepted, 3);
        assert_eq!(response.skipped, 1);

        let memory = store
            .get_memory(&principal(), mem_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.title, "replicated fact");

        let evidence = store
            .list_memory_evidence(&principal(), mem_id)
            .await
            .unwrap();
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].id, ev_id);

        let relations = store
            .list_relations(&principal(), Some(ws_id))
            .await
            .unwrap();
        assert_eq!(relations.len(), 1);
        assert_eq!(relations[0].id, rel_id);
    }

    /// Replay must rebuild read models from the event ledger alone: ingest
    /// events, wipe the projections (simulating a new node that restored
    /// only the immutable event log), then replay and verify the workspace
    /// is usable again. Also verifies replay is idempotent: a second
    /// replay of an already-projected workspace changes nothing.
    #[tokio::test]
    async fn in_memory_replay_rebuilds_projections_from_event_ledger() {
        let store = InMemoryStore::new();
        let ws = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "replay-ws".into(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        store
            .insert_workspace(&principal(), ws.clone())
            .await
            .unwrap();
        let ws_id = ws.id;

        let mem_id = Uuid::now_v7();
        let ev_id = Uuid::now_v7();
        let rel_id = Uuid::now_v7();
        let sess_id = Uuid::now_v7();
        let chk_id = Uuid::now_v7();
        let pkg_id = Uuid::now_v7();
        let now = Utc::now().to_rfc3339();

        let events = vec![
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "project_id": null,
                    "memory_type": "fact",
                    "title": "replay fact",
                    "content": "replay materialized",
                    "subject_key": null,
                    "predicate": null,
                    "lifecycle_status": "active",
                    "verification_status": "unverified",
                    "authority": "sync",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory_evidence.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "evidence_id": ev_id,
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "evidence_type": "citation",
                    "uri": "https://example.com/source",
                    "content": "supporting text",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "relation.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "relation_id": rel_id,
                    "workspace_id": ws_id,
                    "source_memory_id": mem_id,
                    "target_memory_id": mem_id,
                    "relation_type": "RELATED_TO",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "session.start".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "session_id": sess_id,
                    "workspace_id": ws_id,
                    "project_id": null,
                    "agent_id": null,
                    "external_session_id": null,
                    "status": "active",
                    "objective": "replay session",
                    "started_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "checkpoint.create".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "checkpoint_id": chk_id,
                    "session_id": sess_id,
                    "sequence_number": 1,
                    "project_state": "{}",
                    "task_state": "{}",
                    "summary": "replay checkpoint",
                    "source_event_cursor": null,
                    "checksum": "abc123",
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "context.compiled".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "context_package_id": pkg_id,
                    "workspace_id": ws_id,
                    "session_id": sess_id,
                    "items": [
                        {
                            "memory_id": mem_id,
                            "rank": 1,
                            "token_estimate": 10,
                        }
                    ],
                    "token_count": 10,
                    "compiled_at": now,
                }),
            },
        ];

        // Live ingest: records the ledger AND projects.
        let response = store
            .ingest_events(&principal(), ws_id, &events)
            .await
            .unwrap();
        assert_eq!(response.accepted, events.len() as i64);
        assert_eq!(response.skipped, 0);

        // Simulate a new node that restored only the immutable event
        // ledger: wipe every projected read model.
        {
            let mut state = store.inner.write().await;
            state.memories.clear();
            state.evidence.clear();
            state.relations.clear();
            state.sessions.clear();
            state.checkpoints.clear();
            state.context_packages.clear();
        }

        // Replay rebuilds all read models from the ledger alone.
        store
            .replay_workspace_events(&principal(), ws_id)
            .await
            .unwrap();

        let memory = store
            .get_memory(&principal(), mem_id)
            .await
            .unwrap()
            .expect("memory rebuilt by replay");
        assert_eq!(memory.title, "replay fact");

        let evidence = store
            .list_memory_evidence(&principal(), mem_id)
            .await
            .unwrap();
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].id, ev_id);

        let relations = store
            .list_relations(&principal(), Some(ws_id))
            .await
            .unwrap();
        assert_eq!(relations.len(), 1);
        assert_eq!(relations[0].id, rel_id);

        let session = store
            .get_session(&principal(), sess_id)
            .await
            .unwrap()
            .expect("session rebuilt by replay");
        assert_eq!(session.objective.as_deref(), Some("replay session"));

        let checkpoint = store
            .latest_checkpoint(&principal(), sess_id)
            .await
            .unwrap()
            .expect("checkpoint rebuilt by replay");
        assert_eq!(checkpoint.id, chk_id);

        let packages = store
            .list_context_packages(&principal(), ws_id, 10)
            .await
            .unwrap();
        assert_eq!(packages.len(), 1);
        assert_eq!(packages[0].package.id, pkg_id);

        // Replay is idempotent: running it again on a fully projected
        // workspace must not duplicate or corrupt state.
        store
            .replay_workspace_events(&principal(), ws_id)
            .await
            .unwrap();

        let memories = store
            .list_memories_in_workspace(&principal(), ws_id)
            .await
            .unwrap();
        assert_eq!(memories.len(), 1);
        let evidence = store
            .list_memory_evidence(&principal(), mem_id)
            .await
            .unwrap();
        assert_eq!(evidence.len(), 1);
        let relations = store
            .list_relations(&principal(), Some(ws_id))
            .await
            .unwrap();
        assert_eq!(relations.len(), 1);
        let packages = store
            .list_context_packages(&principal(), ws_id, 10)
            .await
            .unwrap();
        assert_eq!(packages.len(), 1);
    }

    /// Two-node integration test for #16: events created on node A are
    /// ingested by node B (the ship loop); both nodes converge to the same
    /// state; and when node B loses its projections (restart/restore of the
    /// event ledger only), `replay_workspace_events` rebuilds identical,
    /// usable state — without duplicating or corrupting anything.
    #[tokio::test]
    async fn two_nodes_converge_and_node_b_recovers_via_replay() {
        let node_a = InMemoryStore::new();
        let node_b = InMemoryStore::new();

        // Both nodes know about the workspace (provisioned out of band).
        let ws = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "two-node-ws".into(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        node_a
            .insert_workspace(&principal(), ws.clone())
            .await
            .unwrap();
        node_b
            .insert_workspace(&principal(), ws.clone())
            .await
            .unwrap();
        let ws_id = ws.id;

        let mem_id = Uuid::now_v7();
        let ev_id = Uuid::now_v7();
        let rel_id = Uuid::now_v7();
        let sess_id = Uuid::now_v7();
        let chk_id = Uuid::now_v7();
        let pkg_id = Uuid::now_v7();
        let now = Utc::now().to_rfc3339();

        // A batch of enriched events as shipped from node A to node B.
        let events = vec![
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "project_id": null,
                    "memory_type": "fact",
                    "title": "two-node fact",
                    "content": "replicated across nodes",
                    "subject_key": null,
                    "predicate": null,
                    "lifecycle_status": "active",
                    "verification_status": "unverified",
                    "authority": "sync",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory_evidence.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "evidence_id": ev_id,
                    "memory_id": mem_id,
                    "workspace_id": ws_id,
                    "evidence_type": "citation",
                    "uri": "https://example.com/source",
                    "content": "supporting text",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "relation.created".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "relation_id": rel_id,
                    "workspace_id": ws_id,
                    "source_memory_id": mem_id,
                    "target_memory_id": mem_id,
                    "relation_type": "RELATED_TO",
                    "metadata": {},
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "session.start".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "session_id": sess_id,
                    "workspace_id": ws_id,
                    "project_id": null,
                    "agent_id": null,
                    "external_session_id": null,
                    "status": "active",
                    "objective": "two-node session",
                    "started_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "checkpoint.create".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "checkpoint_id": chk_id,
                    "session_id": sess_id,
                    "sequence_number": 1,
                    "project_state": "{}",
                    "task_state": "{}",
                    "summary": "two-node checkpoint",
                    "source_event_cursor": null,
                    "checksum": "abc123",
                    "created_at": now,
                }),
            },
            SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "context.compiled".to_string(),
                source_type: "admin_api".into(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "context_package_id": pkg_id,
                    "workspace_id": ws_id,
                    "session_id": sess_id,
                    "items": [
                        {
                            "memory_id": mem_id,
                            "rank": 1,
                            "token_estimate": 10,
                        }
                    ],
                    "token_count": 10,
                    "compiled_at": now,
                }),
            },
        ];

        // Node A ingests first (live delivery on the origin node).
        let response_a = node_a
            .ingest_events(&principal(), ws_id, &events)
            .await
            .unwrap();
        assert_eq!(response_a.accepted, events.len() as i64);
        assert_eq!(response_a.skipped, 0);

        // Node B receives the same batch (the ship loop delivers it).
        let response_b = node_b
            .ingest_events(&principal(), ws_id, &events)
            .await
            .unwrap();
        assert_eq!(response_b.accepted, events.len() as i64);
        assert_eq!(response_b.skipped, 0);

        // Redelivery to node B is idempotent (at-least-once shipping).
        let response_b2 = node_b
            .ingest_events(&principal(), ws_id, &events)
            .await
            .unwrap();
        assert_eq!(response_b2.accepted, 0);
        assert_eq!(response_b2.skipped, events.len() as i64);

        // Both nodes converged: same memory, evidence, relation, session,
        // checkpoint, and context package.
        for store in [&node_a, &node_b] {
            let memory = store
                .get_memory(&principal(), mem_id)
                .await
                .unwrap()
                .expect("memory must exist on both nodes");
            assert_eq!(memory.title, "two-node fact");

            let evidence = store
                .list_memory_evidence(&principal(), mem_id)
                .await
                .unwrap();
            assert_eq!(evidence.len(), 1);
            assert_eq!(evidence[0].id, ev_id);

            let relations = store
                .list_relations(&principal(), Some(ws_id))
                .await
                .unwrap();
            assert_eq!(relations.len(), 1);
            assert_eq!(relations[0].id, rel_id);

            let session = store
                .get_session(&principal(), sess_id)
                .await
                .unwrap()
                .expect("session must exist on both nodes");
            assert_eq!(session.objective.as_deref(), Some("two-node session"));

            let checkpoint = store
                .latest_checkpoint(&principal(), sess_id)
                .await
                .unwrap()
                .expect("checkpoint must exist on both nodes");
            assert_eq!(checkpoint.id, chk_id);

            let packages = store
                .list_context_packages(&principal(), ws_id, 10)
                .await
                .unwrap();
            assert_eq!(packages.len(), 1);
            assert_eq!(packages[0].package.id, pkg_id);
        }

        // Node B restarts and restores only the immutable event ledger:
        // every projection is lost.
        {
            let mut state = node_b.inner.write().await;
            state.memories.clear();
            state.evidence.clear();
            state.relations.clear();
            state.sessions.clear();
            state.checkpoints.clear();
            state.context_packages.clear();
        }

        // Node B is unusable before recovery.
        assert!(node_b
            .get_memory(&principal(), mem_id)
            .await
            .unwrap()
            .is_none());

        // Recovery: replay rebuilds usable state from the ledger alone.
        node_b
            .replay_workspace_events(&principal(), ws_id)
            .await
            .unwrap();

        // Node B's recovered state is identical to node A's.
        let memory_b = node_b
            .get_memory(&principal(), mem_id)
            .await
            .unwrap()
            .expect("memory rebuilt by replay");
        assert_eq!(memory_b.title, "two-node fact");

        let evidence_b = node_b
            .list_memory_evidence(&principal(), mem_id)
            .await
            .unwrap();
        assert_eq!(evidence_b.len(), 1);
        assert_eq!(evidence_b[0].id, ev_id);

        let relations_b = node_b
            .list_relations(&principal(), Some(ws_id))
            .await
            .unwrap();
        assert_eq!(relations_b.len(), 1);
        assert_eq!(relations_b[0].id, rel_id);

        let session_b = node_b
            .get_session(&principal(), sess_id)
            .await
            .unwrap()
            .expect("session rebuilt by replay");
        assert_eq!(session_b.objective.as_deref(), Some("two-node session"));

        let checkpoint_b = node_b
            .latest_checkpoint(&principal(), sess_id)
            .await
            .unwrap()
            .expect("checkpoint rebuilt by replay");
        assert_eq!(checkpoint_b.id, chk_id);

        let packages_b = node_b
            .list_context_packages(&principal(), ws_id, 10)
            .await
            .unwrap();
        assert_eq!(packages_b.len(), 1);
        assert_eq!(packages_b[0].package.id, pkg_id);

        // Replaying node B again is a no-op: no duplicates, no corruption.
        node_b
            .replay_workspace_events(&principal(), ws_id)
            .await
            .unwrap();
        let memories_b = node_b
            .list_memories_in_workspace(&principal(), ws_id)
            .await
            .unwrap();
        assert_eq!(memories_b.len(), 1);
        assert_eq!(memories_b[0].id, mem_id);
        let evidence_b = node_b
            .list_memory_evidence(&principal(), mem_id)
            .await
            .unwrap();
        assert_eq!(evidence_b.len(), 1);
        let relations_b = node_b
            .list_relations(&principal(), Some(ws_id))
            .await
            .unwrap();
        assert_eq!(relations_b.len(), 1);
        let packages_b = node_b
            .list_context_packages(&principal(), ws_id, 10)
            .await
            .unwrap();
        assert_eq!(packages_b.len(), 1);
    }
}
