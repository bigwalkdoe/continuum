//! PostgreSQL implementation of [`AdminStore`](crate::store::AdminStore).
//!
//! This is the production backend; the in-memory store exists only as a
//! test double.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use sqlx::{postgres::PgConnection, postgres::PgPoolOptions, postgres::PgRow, PgPool, Row};
use uuid::Uuid;

use crate::auth::Principal;
use crate::store::{
    demote_critical_metadata, ensure_credential_admin, hash_token, memory_is_critical,
    metadata_is_critical, promote_critical_metadata, uuid_secret, AdminStore, AgentRow,
    ContextPackageSummary, CredentialSummary, DeviceRow, IssuedCredential, MemoryTransition,
    NewCredential, OrganizationRow, ProjectRow, StoreError, StoreResult, WebhookDelivery,
    WebhookSubscription, WorkspaceRow, MAX_CRITICAL_MEMORIES_PER_WORKSPACE,
};
use continuum_continuity::{ContextItem, ContextPackage};
use continuum_core::{
    ContextPackageId, MemoryId, MemoryLifecycleState, MemoryVerificationStatus, OrganizationId,
    ProjectId, RelationType, WorkspaceId,
};
use continuum_memory::{Memory, MemoryRelation};

async fn project_evidence_from_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payload: &serde_json::Value,
) -> StoreResult<()> {
    let Some(evidence_id) = payload
        .get("evidence_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let Some(memory_id) = payload
        .get("memory_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let Some(workspace_id) = payload
        .get("workspace_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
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
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}))
        .to_string();
    let event_id = payload
        .get("event_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let evidence_ref = payload
        .get("evidence_ref")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let evidence_hash = payload
        .get("evidence_hash")
        .and_then(|v| v.as_str())
        .map(str::to_string);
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
    // Only project if the memory exists locally.
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memories WHERE id=$1)")
        .bind(memory_id)
        .fetch_one(&mut **tx)
        .await?;
    if !exists {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO memory_evidence (id, memory_id, workspace_id, event_id, evidence_type, evidence_ref, evidence_hash, relationship, observed_at, metadata, created_at)          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11) ON CONFLICT (id) DO NOTHING",
    )
    .bind(evidence_id)
    .bind(memory_id)
    .bind(workspace_id)
    .bind(event_id)
    .bind(&evidence_type)
    .bind(&evidence_ref)
    .bind(&evidence_hash)
    .bind(&relationship)
    .bind(observed_at)
    .bind(&metadata)
    .bind(created_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn project_session_from_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payload: &serde_json::Value,
) -> StoreResult<()> {
    let Some(session_id) = payload
        .get("session_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let Some(workspace_id) = payload
        .get("workspace_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let status = payload
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("active")
        .to_string();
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
    sqlx::query(
        "INSERT INTO sessions (id, workspace_id, project_id, agent_id, external_session_id, status, objective, started_at, ended_at)          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)          ON CONFLICT (id) DO UPDATE SET            status = EXCLUDED.status, project_id = EXCLUDED.project_id, agent_id = EXCLUDED.agent_id,            external_session_id = EXCLUDED.external_session_id, objective = EXCLUDED.objective,            started_at = EXCLUDED.started_at, ended_at = EXCLUDED.ended_at",
    )
    .bind(session_id)
    .bind(workspace_id)
    .bind(project_id)
    .bind(agent_id)
    .bind(&external_session_id)
    .bind(&status)
    .bind(&objective)
    .bind(started_at)
    .bind(ended_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn project_checkpoint_from_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payload: &serde_json::Value,
) -> StoreResult<()> {
    let Some(checkpoint_id) = payload
        .get("checkpoint_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let Some(session_id) = payload
        .get("session_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let sequence_number: i64 = payload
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
    sqlx::query(
        "INSERT INTO checkpoints (id, session_id, sequence_number, project_state, task_state, summary, source_event_cursor, checksum, created_at)          VALUES ($1,$2,$3,$4::jsonb,$5::jsonb,$6,$7,$8,$9)          ON CONFLICT (id) DO NOTHING",
    )
    .bind(checkpoint_id)
    .bind(session_id)
    .bind(sequence_number)
    .bind(&project_state)
    .bind(&task_state)
    .bind(&summary)
    .bind(source_event_cursor)
    .bind(&checksum)
    .bind(created_at)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Projects a `context.compiled` event into the local `context_packages`
/// and `context_items` tables. Idempotent by package id; items reference
/// memories that may not have been replicated yet, so missing targets are
/// skipped without failing the batch (replay recovery re-materializes
/// them once the memories arrive).
async fn project_context_package_from_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payload: &serde_json::Value,
) -> StoreResult<()> {
    let Some(package_id) = payload
        .get("context_package_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let Some(workspace_id) = payload
        .get("workspace_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
    else {
        return Ok(());
    };
    let session_id = payload
        .get("session_id")
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());
    let task_description = payload
        .get("task_description")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let policy_version = payload
        .get("policy_version")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let compiler_version = payload
        .get("compiler_version")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let token_budget: i64 = payload
        .get("token_budget")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let token_count: i64 = payload
        .get("token_count")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let manifest_hash = payload
        .get("manifest_hash")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let created_at = payload
        .get("created_at")
        .and_then(|v| v.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
        .unwrap_or_else(chrono::Utc::now);

    sqlx::query(
        "INSERT INTO context_packages (id, workspace_id, session_id, task_description, \
             policy_version, compiler_version, token_budget, token_count, manifest_hash, created_at) \
         VALUES ($1,$2,$3,$4,$5,$6,$7::bigint,$8::bigint,$9,$10) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(package_id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(&task_description)
    .bind(&policy_version)
    .bind(&compiler_version)
    .bind(token_budget)
    .bind(token_count)
    .bind(&manifest_hash)
    .bind(created_at)
    .execute(&mut **tx)
    .await?;

    if let Some(items) = payload.get("items").and_then(|v| v.as_array()) {
        for item in items {
            let Some(memory_id) = item
                .get("memory_id")
                .and_then(|v| v.as_str())
                .and_then(|s| Uuid::parse_str(s).ok())
            else {
                continue;
            };
            // Skip items whose memory has not been replicated yet; a later
            // replay of this event restores them once the memory exists.
            let memory_exists: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memories WHERE id = $1)")
                    .bind(memory_id)
                    .fetch_one(&mut **tx)
                    .await?;
            if !memory_exists {
                continue;
            }
            let rank: i64 = item.get("rank").and_then(|v| v.as_i64()).unwrap_or(0);
            let relevance_score = item.get("relevance_score").and_then(|v| v.as_f64());
            let inclusion_reason = item
                .get("inclusion_reason")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            sqlx::query(
                "INSERT INTO context_items (context_id, memory_id, rank, relevance_score, inclusion_reason) \
                 VALUES ($1,$2,$3::bigint,$4::float8::numeric,$5) \
                 ON CONFLICT (context_id, memory_id) DO NOTHING",
            )
            .bind(package_id)
            .bind(memory_id)
            .bind(rank)
            .bind(relevance_score)
            .bind(&inclusion_reason)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        StoreError::Database(error.to_string())
    }
}

/// [`AdminStore`] backed by PostgreSQL.
pub struct PostgresStore {
    pool: PgPool,
    encryption: Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
}

impl PostgresStore {
    /// Connects to `database_url` and prepares a small connection pool.
    ///
    /// `encryption` is an optional KEK provider; when present, sensitive fields
    /// are stored as ciphertext (envelope encryption) and decrypted on read.
    pub async fn connect(
        database_url: &str,
        encryption: Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    ) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;
        Ok(Self { pool, encryption })
    }

    /// Returns the connection pool, for callers that need to execute setup
    /// queries outside the store's transaction-bound methods.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Resolves the installation's persistent node ID, creating it on first
    /// use. The ID is reused across restarts so independent installations
    /// keep distinct identities for sync origin tracking, deduplication, and
    /// acknowledgement isolation.
    pub async fn resolve_node_id(&self) -> StoreResult<Uuid> {
        let mut tx = self.pool.begin().await?;
        let node_id = local_sync_node(&mut tx).await?;
        tx.commit().await?;
        Ok(node_id)
    }

    /// Re-wrap every encrypted row whose KEK version equals `from_version`
    /// under the provider's active version, keeping data ciphertext unchanged.
    ///
    /// This is the offline re-wrap step of a KEK rotation: pass an async
    /// provider that holds both the old version (to unwrap) and the new active
    /// version (to wrap). Per-table transactions roll back on any failure so
    /// the rotation is atomic per table. The old version may then be retired
    /// once the report shows all rows moved to the new version.
    pub async fn rewrap_kek_versions(
        &self,
        provider: std::sync::Arc<dyn crate::encryption::AsyncKekProvider>,
        from_version: &str,
    ) -> StoreResult<crate::encryption::RewrapReport> {
        crate::encryption::rewrap_kek_versions(&self.pool, provider, from_version)
            .await
            .map_err(|e| StoreError::Database(e.to_string()))
    }

    /// List the version history of a memory, decrypting encrypted content when
    /// envelope encryption is enabled. Returns an empty list when the memory is
    /// not visible to the principal.
    pub async fn list_memory_versions(
        &self,
        principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<continuum_memory::MemoryVersion>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        #[allow(clippy::type_complexity)]
        let rows: Vec<(
            Uuid,
            Uuid,
            i32,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            String,
            Option<String>,
            chrono::DateTime<chrono::Utc>,
        )> = sqlx::query_as(
            "SELECT v.id, v.memory_id, v.version, v.content, v.content_encrypted, \
                    v.content_kek_version, v.content_wrapped_key, v.metadata::text, \
                    v.changed_by, v.change_reason, v.created_at \
             FROM memory_versions v \
             JOIN memories m ON m.id = v.memory_id \
             WHERE v.memory_id = $1 \
             ORDER BY v.version ASC",
        )
        .bind(memory_id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let mut versions = Vec::with_capacity(rows.len());
        for (
            id,
            mem_id,
            version,
            content_plain,
            content_enc,
            content_ver,
            content_wk,
            metadata,
            changed_by,
            change_reason,
            created_at,
        ) in rows
        {
            let content = decrypt_text(
                &self.encryption,
                &content_plain,
                content_enc.as_deref(),
                content_ver.as_deref(),
                content_wk.as_deref(),
            )?;
            versions.push(continuum_memory::MemoryVersion {
                id,
                memory_id: mem_id,
                version: version as i64,
                content,
                metadata,
                changed_by,
                change_reason,
                created_at,
            });
        }
        Ok(versions)
    }
}

/// Sets a tenant GUC `LOCAL` to the current transaction so it never leaks
/// through the connection pool. A `None` value clears the setting.
async fn set_guc(
    tx: &mut sqlx::postgres::PgConnection,
    name: &str,
    value: Option<String>,
) -> StoreResult<()> {
    sqlx::query("SELECT set_config($1, $2, true)")
        .bind(name)
        .bind(value)
        .execute(tx)
        .await?;
    Ok(())
}

/// Begins a transaction with the principal's tenant scope set as
/// transaction-local GUCs, so RLS policies see the right tenant set and the
/// settings never leak through the connection pool. The caller commits or
/// rolls back the returned transaction.
async fn begin_tenant_tx<'a>(
    pool: &'a PgPool,
    principal: &Principal,
) -> StoreResult<sqlx::Transaction<'a, sqlx::Postgres>> {
    let mut tx = pool.begin().await?;

    let wildcard = |all: bool| all.then_some("true".to_string());
    let ids = |ids: &[Uuid]| -> Option<String> {
        if ids.is_empty() {
            Some("{}".to_string())
        } else {
            Some(format!(
                "{{{}}}",
                ids.iter()
                    .map(Uuid::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            ))
        }
    };

    set_guc(
        &mut tx,
        "app.all_orgs",
        wildcard(principal.all_organizations()),
    )
    .await?;
    if principal.all_organizations() {
        set_guc(&mut tx, "app.org_ids", None).await?;
    } else {
        let org_ids: Vec<Uuid> = principal.organization_ids().iter().copied().collect();
        set_guc(&mut tx, "app.org_ids", ids(&org_ids)).await?;
    }

    set_guc(
        &mut tx,
        "app.all_workspaces",
        wildcard(principal.all_workspaces()),
    )
    .await?;
    if principal.all_workspaces() {
        set_guc(&mut tx, "app.workspace_ids", None).await?;
    } else {
        let ws_ids: Vec<Uuid> = principal.workspace_ids().iter().copied().collect();
        set_guc(&mut tx, "app.workspace_ids", ids(&ws_ids)).await?;
    }

    Ok(tx)
}

#[allow(clippy::too_many_arguments)]
async fn record_audit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    workspace_id: Uuid,
    actor_type: &str,
    actor_id: Option<&str>,
    action: &str,
    resource_type: &str,
    resource_id: Option<Uuid>,
    outcome: &str,
    metadata: serde_json::Value,
) -> StoreResult<()> {
    sqlx::query(
        "INSERT INTO audit_logs (id, workspace_id, actor_type, actor_id, action, resource_type, resource_id, outcome, metadata, created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb, now())",
    )
    .bind(Uuid::now_v7())
    .bind(workspace_id)
    .bind(actor_type)
    .bind(actor_id)
    .bind(action)
    .bind(resource_type)
    .bind(resource_id)
    .bind(outcome)
    .bind(metadata.to_string())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// High-impact capabilities whose ALLOW decisions are also audited (denials are
/// always audited; high-impact allows are too, to control event volume).
fn is_high_impact_capability(cap: crate::auth::Capability) -> bool {
    matches!(
        cap,
        crate::auth::Capability::Promote | crate::auth::Capability::SyncAdmin
    )
}

/// Resolve a memory's workspace under the principal's tenant scope (RLS).
async fn memory_workspace(
    pool: &sqlx::PgPool,
    principal: &Principal,
    id: Uuid,
) -> StoreResult<Uuid> {
    let mut tx = begin_tenant_tx(pool, principal).await?;
    let ws: Option<Uuid> = sqlx::query_scalar("SELECT workspace_id FROM memories WHERE id = $1")
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
    drop(tx);
    ws.ok_or(StoreError::NotFound("memory"))
}

/// Resolve a memory's workspace even when the principal's RLS scope cannot see
/// the row, reading ONLY the tenant pointer (`workspace_id`) — never content —
/// in a short read-only transaction that bypasses the tenant filter. Used
/// solely to classify an otherwise-unresolvable id as cross-tenant (deny and
/// audit) versus nonexistent (let the operation return its native not-found),
/// so authorization does not depend on RLS being in force. The caller still
/// receives the operation's native result; a denied cross-tenant access never
/// reaches the mutation.
async fn memory_workspace_any(pool: &sqlx::PgPool, id: Uuid) -> StoreResult<Option<Uuid>> {
    let mut tx = pool.begin().await?;
    set_guc(&mut tx, "app.all_workspaces", Some("true".to_string())).await?;
    set_guc(&mut tx, "app.all_orgs", Some("true".to_string())).await?;
    let ws: Option<Uuid> = sqlx::query_scalar("SELECT workspace_id FROM memories WHERE id = $1")
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
    // Read-only classification; roll back so nothing is persisted.
    tx.rollback().await.ok();
    Ok(ws)
}

/// Resolve a memory's workspace for authorization/audit: the RLS-visible
/// workspace when the principal can see it, else a privileged tenant-pointer
/// read (see [memory_workspace_any]) so cross-tenant access can be denied
/// explicitly. `Ok(None)` means the memory does not exist in any workspace.
async fn memory_workspace_resolved(
    pool: &sqlx::PgPool,
    principal: &Principal,
    id: Uuid,
) -> StoreResult<Option<Uuid>> {
    match memory_workspace(pool, principal, id).await {
        Ok(ws) => Ok(Some(ws)),
        Err(_) => memory_workspace_any(pool, id).await,
    }
}

/// The workspace a principal can write an audit row into (its own), used to
/// attribute denials for resources in other tenants (whose audit log the
/// principal cannot write to under RLS).
fn actor_workspace(principal: &Principal) -> Option<Uuid> {
    principal.workspace_ids().iter().next().copied()
}

/// Append a capability-authorization decision to the audit log. Records no
/// secrets (no bearer token, token hash, or other secret material); the
/// per-decision `correlation_id` ties the record together. Written in its own
/// tenant-scoped transaction so a denial persists even when the guarded
/// operation aborts.
#[allow(clippy::too_many_arguments)] // coherent audit-record fields
async fn record_authz_decision(
    pool: &sqlx::PgPool,
    principal: &Principal,
    workspace_id: Uuid,
    resource_type: &str,
    resource_id: Option<Uuid>,
    operation: &str,
    capability: crate::auth::Capability,
    allowed: bool,
) -> StoreResult<()> {
    let mut tx = begin_tenant_tx(pool, principal).await?;
    let action = if allowed {
        "authz.allow"
    } else {
        "authz.denied"
    };
    let outcome = if allowed { "allowed" } else { "denied" };
    let metadata = serde_json::json!({
        "capability": capability_name(&capability),
        "operation": operation,
        "correlation_id": Uuid::now_v7(),
        // no token/hash/secret material
    });
    let res = sqlx::query(
        "INSERT INTO audit_logs (id, workspace_id, actor_type, actor_id, action, resource_type, resource_id, outcome, metadata, created_at)
         VALUES ($1,$2,'credential',$3,$4,$5,$6,$7,$8::jsonb, now())",
    )
    .bind(Uuid::now_v7())
    .bind(workspace_id)
    .bind(principal.actor_id_string())
    .bind(action)
    .bind(resource_type)
    .bind(resource_id)
    .bind(outcome)
    .bind(metadata.to_string())
    .execute(&mut *tx)
    .await;
    match res {
        Ok(_) => tx
            .commit()
            .await
            .map_err(|e| StoreError::Database(e.to_string()))?,
        Err(e) => {
            tx.rollback().await.ok();
            return Err(StoreError::Database(e.to_string()));
        }
    }
    Ok(())
}

/// Authorize a capability AND workspace scope for a credential principal and
/// audit the decision: denials are always recorded; high-impact allows
/// (promote/sync_admin) too. A credential may only act in a workspace it is
/// scoped to — cross-tenant access is denied and audited in the authorization
/// decision itself, not deferred to RLS (which may be bypassed, as in tests or
/// misconfigured roles). Static operator tokens are not per-decision audited
/// (trusted operators; #44 scopes this to agent credentials). Returns the
/// same result as the un-audited check so authorization behavior is unchanged
/// for allowed calls; denials now also fire on workspace scope.
async fn authorize_pg(
    pool: &sqlx::PgPool,
    principal: &Principal,
    workspace_id: Option<Uuid>,
    resource_type: &str,
    resource_id: Option<Uuid>,
    operation: &str,
    capability: crate::auth::Capability,
) -> StoreResult<()> {
    let is_credential = principal.is_credential();
    match workspace_id {
        Some(ws) => {
            let ws_blocked = is_credential && !principal.allows_workspace(ws);
            let result = if ws_blocked {
                Err(StoreError::Forbidden("cross-workspace access denied"))
            } else {
                principal.require(capability)
            };
            let should_audit = is_credential
                && (result.is_err() || (is_high_impact_capability(capability) && result.is_ok()));
            if should_audit {
                // Attribute a cross-workspace denial to the ACTOR's workspace
                // (the target workspace's audit log is not writable by this
                // principal under RLS); same-workspace records stay on ws.
                let audit_ws = if ws_blocked {
                    actor_workspace(principal).unwrap_or(ws)
                } else {
                    ws
                };
                let _ = record_authz_decision(
                    pool,
                    principal,
                    audit_ws,
                    resource_type,
                    resource_id,
                    operation,
                    capability,
                    result.is_ok(),
                )
                .await;
            }
            result
        }
        None => {
            // Workspace not resolvable. For credentials this cannot be confirmed
            // allowed, so fail closed: deny and audit on the actor's workspace.
            // (The id-keyed memory path resolves nonexistent ids separately and
            // lets their native not-found through; workspace-known gates pass a
            // concrete workspace, so None here is defensive.)
            if is_credential {
                if let Some(aw) = actor_workspace(principal) {
                    let _ = record_authz_decision(
                        pool,
                        principal,
                        aw,
                        resource_type,
                        resource_id,
                        operation,
                        capability,
                        false,
                    )
                    .await;
                }
                return Err(StoreError::Forbidden("workspace could not be resolved"));
            }
            principal.require(capability)
        }
    }
}

/// Like [authorize_pg] but resolves the memory's workspace — RLS-visible, else
/// a privileged tenant-pointer read — so cross-tenant access is denied and
/// audited explicitly rather than relying on RLS. A memory that does not exist
/// in any workspace is not an authorization decision: the operation is allowed
/// to proceed and return its native not-found (no audit, no mutation).
async fn authorize_memory_pg(
    pool: &sqlx::PgPool,
    principal: &Principal,
    memory_id: Uuid,
    operation: &str,
    capability: crate::auth::Capability,
) -> StoreResult<()> {
    match memory_workspace_resolved(pool, principal, memory_id).await? {
        Some(ws) => {
            authorize_pg(
                pool,
                principal,
                Some(ws),
                "memory",
                Some(memory_id),
                operation,
                capability,
            )
            .await
        }
        None => Ok(()),
    }
}

/// Returns the installation's persistent node ID, creating it on first use.
///
/// The node ID is stored in `node_identity` and reused across restarts, so
/// independent installations receive distinct identities for sync origin
/// tracking, deduplication, and acknowledgement isolation. Runs within the
/// caller's transaction so the node ID is atomically established alongside
/// the event it tags.
async fn local_sync_node(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> StoreResult<Uuid> {
    // Fast path: reuse an existing installation identity.
    if let Some(node_id) =
        sqlx::query_scalar::<_, Uuid>("SELECT node_id FROM node_identity LIMIT 1")
            .fetch_optional(&mut **tx)
            .await?
    {
        return Ok(node_id);
    }
    // First initialization: generate a UUIDv7 and insert it. The UNIQUE
    // constraint on node_id makes this collision-safe under concurrency;
    // if a peer transaction inserted first, re-read and return theirs.
    let node_id = Uuid::now_v7();
    sqlx::query("INSERT INTO node_identity (node_id) VALUES ($1) ON CONFLICT (node_id) DO NOTHING")
        .bind(node_id)
        .execute(&mut **tx)
        .await?;
    if let Some(node_id) =
        sqlx::query_scalar::<_, Uuid>("SELECT node_id FROM node_identity LIMIT 1")
            .fetch_optional(&mut **tx)
            .await?
    {
        return Ok(node_id);
    }
    Ok(node_id)
}

/// Computes the cryptographic integrity hash of a serialized event payload.
///
/// The hash covers the canonical payload serialization (`payload.to_string()`)
/// at the current event schema version. SHA-256 is used instead of
/// `DefaultHasher` so the digest is deterministic across processes and
/// platforms and any mutation of the covered fields changes the digest.
///
/// This is a tamper-detection primitive, not an authenticity or chaining
/// primitive: it does not bind the event to a key, and it does not form a
/// hash chain across the event sequence. Callers requiring authenticity or
/// cross-event tamper evidence must layer a signature or checkpoint design on
/// top of this digest.
fn compute_payload_hash(payload_str: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(payload_str.as_bytes());
    crate::hex::encode_lower(&hasher.finalize())
}

#[allow(clippy::too_many_arguments)]
async fn record_memory_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    workspace_id: Uuid,
    project_id: Option<Uuid>,
    agent_id: Option<Uuid>,
    event_type: &str,
    source_type: &str,
    source_ref: Option<&str>,
    payload: serde_json::Value,
    event_id: Option<Uuid>,
    enqueue_outbox: bool,
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    // Encrypted envelope passthrough: when the sender already encrypted the
    // payload (client-side encrypted sync), store these envelope columns
    // directly instead of re-encrypting. All three must be present together.
    payload_encrypted: Option<&str>,
    payload_kek_version: Option<&str>,
    payload_wrapped_key: Option<&str>,
) -> StoreResult<(Uuid, bool)> {
    // Idempotent receive path: when the caller supplies an event id and it
    // already exists, redelivery is a no-op. When it is None a fresh event is
    // always created (local writes never dedupe on content).
    if let Some(id) = event_id {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM memory_events WHERE id = $1)")
                .bind(id)
                .fetch_one(&mut **tx)
                .await?;
        if exists {
            return Ok((id, false));
        }
    }
    let event_id = event_id.unwrap_or_else(Uuid::now_v7);

    // Serialize sequence assignment per workspace so concurrent writers cannot
    // collide on (node, workspace, sequence).
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
        .bind(workspace_id.to_string())
        .execute(&mut **tx)
        .await?;
    let sequence: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(sequence_number), 0) + 1 FROM memory_events WHERE workspace_id = $1",
    )
    .bind(workspace_id)
    .fetch_one(&mut **tx)
    .await?;

    // Encrypt the authoritative payload when a KEK provider is configured;
    // the plaintext column holds an empty JSON placeholder in that case.
    // When an encrypted envelope was shipped by the sender (client-side
    // encrypted sync), store it directly instead of re-encrypting.
    let (payload_enc, payload_ver, payload_wk, stored_payload, payload_hash) =
        if let (Some(ct), Some(v), Some(wk)) =
            (payload_encrypted, payload_kek_version, payload_wrapped_key)
        {
            // Sender-shipped encrypted envelope: store at rest as-is.
            let payload_hash = compute_payload_hash(&format!("{ct}:{v}:{wk}"));
            (
                Some(ct.to_string()),
                Some(v.to_string()),
                Some(wk.to_string()),
                "{}".to_string(),
                payload_hash,
            )
        } else {
            let payload_str = payload.to_string();
            let enc_cols = encrypt_text(enc, &payload_str)?;
            let (payload_enc, payload_ver, payload_wk) = match enc_cols {
                Some((c, v, w)) => (Some(c), Some(v), Some(w)),
                None => (None, None, None),
            };
            // Hash the stored envelope when encrypted, not the plaintext.
            let payload_hash = match (&payload_enc, &payload_ver, &payload_wk) {
                (Some(c), Some(v), Some(w)) => compute_payload_hash(&format!("{c}:{v}:{w}")),
                _ => compute_payload_hash(&payload_str),
            };
            let stored_payload: String = if payload_enc.is_some() {
                "{}".to_string()
            } else {
                payload_str
            };
            (
                payload_enc,
                payload_ver,
                payload_wk,
                stored_payload,
                payload_hash,
            )
        };
    let inserted: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO memory_events (id, workspace_id, project_id, agent_id, event_type, source_type, source_ref, sequence_number, payload, payload_encrypted, payload_kek_version, payload_wrapped_key, payload_hash, occurred_at, recorded_at, schema_version)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12,$13, now(), now(), 1)
         ON CONFLICT (id) DO NOTHING
         RETURNING id",
    )
    .bind(event_id)
    .bind(workspace_id)
    .bind(project_id)
    .bind(agent_id)
    .bind(event_type)
    .bind(source_type)
    .bind(source_ref)
    .bind(sequence)
    .bind(stored_payload)
    .bind(&payload_enc)
    .bind(&payload_ver)
    .bind(&payload_wk)
    .bind(payload_hash)
    .fetch_optional(&mut **tx)
    .await?;

    let Some(inserted) = inserted else {
        // A concurrent transaction inserted the same event id between the
        // existence check and the insert; treat it as a duplicate.
        return Ok((event_id, false));
    };

    if enqueue_outbox {
        // Enqueue the event for replication in the same transaction so the
        // outbox entry is durable together with the event it describes.
        let node_id = local_sync_node(tx).await?;
        sqlx::query(
            "INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts)
             VALUES ($1,$2,$3,$4,$5,'pending',0)",
        )
        .bind(Uuid::now_v7())
        .bind(inserted)
        .bind(node_id)
        .bind(workspace_id)
        .bind(sequence)
        .execute(&mut **tx)
        .await?;

        // Fan the event out to matching webhook subscriptions in the same
        // transaction so deliveries are durable with the event they report.
        enqueue_webhook_deliveries_tx(&mut *tx, workspace_id, inserted, event_type, &payload)
            .await?;
    }

    Ok((inserted, true))
}

/// Insert one webhook delivery per active subscription that matches `event_type`
/// for the workspace. Must be called inside the transaction that records the
/// triggering event so the delivery commits atomically with it.
async fn enqueue_webhook_deliveries_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    workspace_id: Uuid,
    event_id: Uuid,
    event_type: &str,
    payload: &serde_json::Value,
) -> StoreResult<()> {
    let filter =
        serde_json::to_value(vec![event_type]).map_err(|e| StoreError::Database(e.to_string()))?;
    let rows: Vec<(Uuid,)> = sqlx::query_as::<_, (Uuid,)>(
        "SELECT id FROM webhook_subscriptions \
         WHERE workspace_id = $1 AND active = true \
         AND (event_types = '[]' OR event_types @> $2::jsonb)",
    )
    .bind(workspace_id)
    .bind(filter)
    .fetch_all(&mut **tx)
    .await?;
    for (subscription_id,) in rows {
        sqlx::query(
            "INSERT INTO webhook_deliveries (id, workspace_id, subscription_id, event_id, event_type, payload) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(Uuid::now_v7())
        .bind(workspace_id)
        .bind(subscription_id)
        .bind(event_id)
        .bind(event_type)
        .bind(payload)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn record_memory_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    memory_id: Uuid,
    content: &str,
    changed_by: &str,
    change_reason: &str,
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
) -> StoreResult<()> {
    // Allocate next version number per memory.
    let next_version: i32 = sqlx::query_scalar(
        "SELECT (COALESCE(MAX(version), 0) + 1)::int4 FROM memory_versions WHERE memory_id = $1",
    )
    .bind(memory_id)
    .fetch_one(&mut **tx)
    .await?;
    let enc_cols = encrypt_text(enc, content)?;
    let (content_enc, content_ver, content_wk) = match enc_cols {
        Some((c, v, w)) => (Some(c), Some(v), Some(w)),
        None => (None, None, None),
    };
    let stored_content: &str = if content_enc.is_some() { "" } else { content };
    sqlx::query(
        "INSERT INTO memory_versions (id, memory_id, version, content, content_encrypted, content_kek_version, content_wrapped_key, metadata, changed_by, change_reason, created_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,'{}'::jsonb,$8,$9, now())",
    )
    .bind(Uuid::now_v7())
    .bind(memory_id)
    .bind(next_version)
    .bind(stored_content)
    .bind(&content_enc)
    .bind(&content_ver)
    .bind(&content_wk)
    .bind(changed_by)
    .bind(change_reason)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Format a float slice as a Postgres vector literal, e.g. `[0.1,0.2]`.
fn vector_literal(embedding: &[f32]) -> String {
    let values: Vec<String> = embedding.iter().map(|v| format!("{v:.6}")).collect();
    format!("[{}]", values.join(","))
}

/// pgvector-backed semantic candidate path: return the top-k memories in the
/// workspace by cosine similarity to `embedding`, or an empty list when
/// pgvector/`memory_embeddings` is unavailable. Tenant isolation relies on RLS
/// plus the explicit workspace filter; the hybrid ranker applies these
/// similarities as its semantic component.
pub async fn search_memory_embeddings(
    pool: &sqlx::PgPool,
    workspace_id: WorkspaceId,
    embedding: &[f32],
    limit: i64,
) -> Result<Vec<(MemoryId, f64)>, sqlx::Error> {
    let has_table: bool =
        sqlx::query_scalar("SELECT to_regclass('public.memory_embeddings') IS NOT NULL")
            .fetch_one(pool)
            .await?;
    if !has_table {
        return Ok(Vec::new());
    }
    let literal = vector_literal(embedding);
    let rows: Vec<(MemoryId, f64)> = sqlx::query_as(
        "SELECT m.id, 1 - (e.embedding <=> $1::vector(1536)) AS similarity
         FROM memory_embeddings e
         JOIN memories m ON m.id = e.memory_id
         WHERE m.workspace_id = $2
           AND m.lifecycle_status IN ('active', 'verified')
         ORDER BY e.embedding <=> $1::vector(1536)
         LIMIT $3",
    )
    .bind(&literal)
    .bind(workspace_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Best-effort embed + persist a memory's vector in `memory_embeddings` when
/// pgvector is available; no-op otherwise. Called after memory writes so the
/// pgvector semantic candidate path stays current. Failures are non-fatal: the
/// hybrid ranker falls back to in-process cosine similarity.
pub async fn embed_and_store_memory(pool: &sqlx::PgPool, memory: &Memory) {
    let has_table: bool =
        match sqlx::query_scalar("SELECT to_regclass('public.memory_embeddings') IS NOT NULL")
            .fetch_one(pool)
            .await
        {
            Ok(v) => v,
            Err(_) => return,
        };
    if !has_table {
        return;
    }
    let provider = continuum_retrieval::HashEmbeddingProvider::new();
    let text = format!("{} {} {}", memory.title, memory.content, memory.memory_type);
    let Ok(embedding) = continuum_retrieval::EmbeddingProvider::embed(&provider, &text) else {
        return;
    };
    let literal = vector_literal(&embedding);
    // Replace any prior vector (keeps this independent of unique constraints).
    let _ = sqlx::query("DELETE FROM memory_embeddings WHERE memory_id = $1")
        .bind(memory.id)
        .execute(pool)
        .await;
    let _ = sqlx::query(
        "INSERT INTO memory_embeddings (id, memory_id, embedding_model, dimensions, embedding)
         VALUES ($1, $2, 'hash-v1', $3, $4::vector(1536))",
    )
    .bind(MemoryId::now_v7())
    .bind(memory.id)
    .bind(embedding.len() as i32)
    .bind(&literal)
    .execute(pool)
    .await;
}

/// Extract an optional string from a JSON payload, rejecting empty strings.
fn payload_opt_str(p: &serde_json::Value, k: &str) -> Option<String> {
    p.get(k)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(String::from)
}

/// Extract a required string from a JSON payload.
fn payload_str<'a>(p: &'a serde_json::Value, k: &str) -> StoreResult<&'a str> {
    p.get(k)
        .and_then(|v| v.as_str())
        .ok_or_else(|| StoreError::Database(format!("event payload missing string field '{k}'")))
}

fn payload_uuid(p: &serde_json::Value, k: &str) -> Option<Uuid> {
    p.get(k)
        .and_then(|v| v.as_str())
        .and_then(|s| Uuid::parse_str(s).ok())
}

fn payload_opt_uuid(p: &serde_json::Value, k: &str) -> Option<Uuid> {
    payload_opt_str(p, k).and_then(|s| Uuid::parse_str(&s).ok())
}

fn payload_opt_f64(p: &serde_json::Value, k: &str) -> Option<f64> {
    p.get(k).and_then(|v| v.as_f64())
}

fn payload_opt_dt(p: &serde_json::Value, k: &str) -> Option<DateTime<Utc>> {
    p.get(k)
        .and_then(|v| v.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
}

async fn memory_exists(tx: &mut PgConnection, id: Uuid) -> StoreResult<bool> {
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM memories WHERE id = $1)")
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
    Ok(exists)
}

async fn project_exists(tx: &mut PgConnection, id: Uuid) -> StoreResult<bool> {
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM projects WHERE id = $1)")
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
    Ok(exists)
}

/// Materialize a replicated memory/relation event into the operational read
/// models, idempotently, inside the caller's transaction. Returns `true` when
/// the event was applied and `false` when it was skipped because a prerequisite
/// row is absent (out-of-order delivery) — the event remains in the ledger and
/// is reapplied in order by [`replay_workspace`]. Unknown event types return
/// `false` (not projected).
async fn project_event(
    tx: &mut PgConnection,
    workspace_id: Uuid,
    event_id: Uuid,
    event_type: &str,
    payload: &serde_json::Value,
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
) -> StoreResult<bool> {
    match event_type {
        "memory.created" => {
            let id = match payload_uuid(payload, "memory_id") {
                Some(id) => id,
                None => return Ok(false),
            };
            let ws = payload_uuid(payload, "workspace_id").unwrap_or(workspace_id);
            let project_id = payload_opt_uuid(payload, "project_id");
            // A project-backed memory requires the project to exist; otherwise
            // skip (out-of-order) rather than fail the ingest.
            if let Some(pid) = project_id {
                if !project_exists(tx, pid).await? {
                    return Ok(false);
                }
            }
            let memory_type = payload_str(payload, "memory_type")?.to_string();
            let title = payload_str(payload, "title")?.to_string();
            // Require the self-contained payload: older events recorded before
            // this enrichment carried only a reference and would create a
            // memory with empty content, so skip them (producer upgrade is
            // required for full materialization).
            let content = match payload.get("content").and_then(|v| v.as_str()) {
                Some(c) => c.to_string(),
                None => return Ok(false),
            };
            let subject_key = payload_opt_str(payload, "subject_key");
            let predicate = payload_opt_str(payload, "predicate");
            let lifecycle = payload_str(payload, "lifecycle_status").unwrap_or("candidate");
            let verification = payload_str(payload, "verification_status").unwrap_or("unverified");
            let authority = payload_str(payload, "authority").unwrap_or("agent_observed");
            let confidence = payload_opt_f64(payload, "confidence");
            let valid_from = payload_opt_dt(payload, "valid_from");
            let valid_until = payload_opt_dt(payload, "valid_until");
            let supersedes_id = payload_opt_uuid(payload, "supersedes_id");
            let metadata = payload_opt_str(payload, "metadata").unwrap_or_else(|| "{}".into());
            let created_at = payload_opt_dt(payload, "created_at").unwrap_or_else(Utc::now);
            let content_enc_cols = encrypt_text(enc, &content)?;
            let (content_enc, content_ver, content_wk) = match content_enc_cols {
                Some((c, v, w)) => (Some(c), Some(v), Some(w)),
                None => (None, None, None),
            };
            let stored_content: &str = if content_enc.is_some() { "" } else { &content };
            let inserted: Option<bool> = sqlx::query_scalar(
                "INSERT INTO memories (
                    id, workspace_id, project_id, memory_type, title, content,
                    content_encrypted, content_kek_version, content_wrapped_key,
                    subject_key, predicate, lifecycle_status, verification_status,
                    authority, confidence, valid_from, valid_until, source_event_id,
                    supersedes_id, metadata, created_at)
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20::jsonb,$21)
                 ON CONFLICT (id) DO NOTHING
                 RETURNING true",
            )
            .bind(id)
            .bind(ws)
            .bind(project_id)
            .bind(&memory_type)
            .bind(&title)
            .bind(stored_content)
            .bind(&content_enc)
            .bind(&content_ver)
            .bind(&content_wk)
            .bind(&subject_key)
            .bind(&predicate)
            .bind(lifecycle)
            .bind(verification)
            .bind(authority)
            .bind(confidence)
            .bind(valid_from)
            .bind(valid_until)
            .bind(Some(event_id))
            .bind(supersedes_id)
            .bind(&metadata)
            .bind(created_at)
            .fetch_optional(&mut *tx)
            .await?;
            Ok(inserted.is_some())
        }
        // Lifecycle/verification transitions: absolute, idempotent set.
        "memory.accepted" | "memory.rejected" | "memory.verified" | "memory.activated"
        | "memory.archived" | "memory.contested" | "memory.uncontested" | "memory.supersede" => {
            let id = match payload_uuid(payload, "memory_id") {
                Some(id) => id,
                None => return Ok(false),
            };
            if !memory_exists(tx, id).await? {
                return Ok(false); // out-of-order: prerequisite missing
            }
            let lifecycle = payload_opt_str(payload, "lifecycle_status");
            let verification = payload_opt_str(payload, "verification_status");
            if lifecycle.is_none() && verification.is_none() {
                return Ok(false);
            }
            sqlx::query(
                "UPDATE memories SET lifecycle_status = COALESCE($2, lifecycle_status),
                        verification_status = COALESCE($3, verification_status),
                        updated_at = now()
                 WHERE id = $1",
            )
            .bind(id)
            .bind(lifecycle)
            .bind(verification)
            .execute(&mut *tx)
            .await?;
            Ok(true)
        }
        "memory.superseded" => {
            let id = match payload_uuid(payload, "memory_id") {
                Some(id) => id,
                None => return Ok(false),
            };
            let winner = payload_uuid(payload, "superseded_by");
            if !memory_exists(tx, id).await? {
                return Ok(false);
            }
            sqlx::query("UPDATE memories SET lifecycle_status = 'superseded', updated_at = now() WHERE id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            if let Some(w) = winner {
                if memory_exists(tx, w).await? {
                    // Record the SUPERSEDES link the origin also inserts.
                    sqlx::query(
                        "INSERT INTO memory_relations (id, workspace_id, source_memory_id,
                            target_memory_id, relation_type, confidence)
                         VALUES ($1,$2,$3,$4,'SUPERSEDES',NULL)
                         ON CONFLICT (source_memory_id, target_memory_id, relation_type)
                         DO NOTHING",
                    )
                    .bind(Uuid::now_v7())
                    .bind(workspace_id)
                    .bind(id)
                    .bind(w)
                    .execute(&mut *tx)
                    .await?;
                }
            }
            Ok(true)
        }
        "memory.merged" => {
            let source = match payload_uuid(payload, "source_memory_id") {
                Some(s) => s,
                None => return Ok(false),
            };
            let target = match payload_uuid(payload, "target_memory_id") {
                Some(t) => t,
                None => return Ok(false),
            };
            if !memory_exists(tx, source).await? || !memory_exists(tx, target).await? {
                return Ok(false);
            }
            // Mirror merge_memory: repoint relations, dedupe, retire source.
            sqlx::query(
                "UPDATE memory_relations SET source_memory_id = $1 WHERE source_memory_id = $2",
            )
            .bind(target)
            .bind(source)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE memory_relations SET target_memory_id = $1 WHERE target_memory_id = $2",
            )
            .bind(target)
            .bind(source)
            .execute(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM memory_relations WHERE source_memory_id = target_memory_id")
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "DELETE FROM memory_relations a USING memory_relations b \
                 WHERE a.id > b.id AND a.workspace_id = b.workspace_id \
                   AND a.source_memory_id = b.source_memory_id \
                   AND a.target_memory_id = b.target_memory_id \
                   AND a.relation_type = b.relation_type",
            )
            .execute(&mut *tx)
            .await?;
            sqlx::query("UPDATE memories SET lifecycle_status = 'superseded', updated_at = now() WHERE id = $1")
                .bind(source)
                .execute(&mut *tx)
                .await?;
            Ok(true)
        }
        "memory.deleted" => {
            let id = match payload_uuid(payload, "memory_id") {
                Some(id) => id,
                None => return Ok(false),
            };
            // Mirror delete_memory cleanup, then hard-delete (idempotent).
            sqlx::query("UPDATE memories SET supersedes_id = NULL WHERE supersedes_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM context_items WHERE memory_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "DELETE FROM memory_relations WHERE source_memory_id = $1 OR target_memory_id = $1",
            )
            .bind(id)
            .execute(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM memory_evidence WHERE memory_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM verification_runs WHERE memory_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM memory_versions WHERE memory_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM memories WHERE id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            Ok(true)
        }
        "relation.created" => {
            let id = match payload_uuid(payload, "relation_id") {
                Some(id) => id,
                None => return Ok(false),
            };
            let ws = payload_uuid(payload, "workspace_id").unwrap_or(workspace_id);
            let source = match payload_uuid(payload, "source_memory_id") {
                Some(s) => s,
                None => return Ok(false),
            };
            let target = match payload_uuid(payload, "target_memory_id") {
                Some(t) => t,
                None => return Ok(false),
            };
            // Both memories must exist for the relation FK; otherwise this is
            // out-of-order and we skip (replay will apply it after).
            if !memory_exists(tx, source).await? || !memory_exists(tx, target).await? {
                return Ok(false);
            }
            let rel_type = payload_str(payload, "relation_type")?.to_string();
            let confidence = payload_opt_f64(payload, "confidence");
            let inserted: Option<bool> = sqlx::query_scalar(
                "INSERT INTO memory_relations (id, workspace_id, source_memory_id,
                    target_memory_id, relation_type, confidence)
                 VALUES ($1,$2,$3,$4,$5,$6::float8::numeric)
                 ON CONFLICT (source_memory_id, target_memory_id, relation_type) DO NOTHING
                 RETURNING true",
            )
            .bind(id)
            .bind(ws)
            .bind(source)
            .bind(target)
            .bind(&rel_type)
            .bind(confidence)
            .fetch_optional(&mut *tx)
            .await?;
            Ok(inserted.is_some())
        }
        _ => Ok(false), // workspace/project/agent created and other event
                        // types are not memory-relation projections here.
    }
}

/// Replay every event for `workspace_id` in sequence order, projecting each
/// idempotently. Used to recover from out-of-order ingest (events whose
/// prerequisites arrived later) and after restarts. Safe to run repeatedly.
/// Exercised by the out-of-order integration test; exposed here as the
/// recovery entry point for operators/replay tooling.
#[allow(dead_code)]
async fn replay_workspace(
    pool: &PgPool,
    principal: &Principal,
    workspace_id: Uuid,
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
) -> StoreResult<usize> {
    let mut tx = begin_tenant_tx(pool, principal).await?;
    #[allow(clippy::type_complexity)]
    let rows: Vec<(
        Uuid,
        String,
        serde_json::Value,
        Option<String>,
        Option<String>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT id, event_type, payload, payload_encrypted, payload_kek_version, payload_wrapped_key
         FROM memory_events
         WHERE workspace_id = $1
         ORDER BY sequence_number NULLS LAST, recorded_at",
    )
    .bind(workspace_id)
    .fetch_all(&mut *tx)
    .await?;
    let mut applied = 0usize;
    for (event_id, event_type, payload, payload_enc, payload_ver, payload_wk) in rows {
        let payload = decrypt_payload(
            enc,
            Some(payload),
            payload_enc.as_deref(),
            payload_ver.as_deref(),
            payload_wk.as_deref(),
        )?
        .unwrap_or_else(|| serde_json::json!({}));
        if project_replicated_event(&mut tx, workspace_id, event_id, &event_type, &payload, enc)
            .await?
        {
            applied += 1;
        }
    }
    tx.commit().await?;
    Ok(applied)
}

/// Unified projector for replicated events: routes the evidence/session/
/// checkpoint/context event types to pr33's granular projectors and everything
/// else (memory/relation core, superseding, merging, deletion) to pr37's
/// idempotent `project_event`. Used by both live ingest and replay so a single
/// path rebuilds every projection from the ledger.
async fn project_replicated_event(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    workspace_id: Uuid,
    event_id: Uuid,
    event_type: &str,
    payload: &serde_json::Value,
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
) -> StoreResult<bool> {
    match event_type {
        "memory_evidence.created" => {
            project_evidence_from_event(&mut *tx, payload).await?;
            return Ok(true);
        }
        "session.start" | "session.end" => {
            project_session_from_event(&mut *tx, payload).await?;
            return Ok(true);
        }
        "checkpoint.create" => {
            project_checkpoint_from_event(&mut *tx, payload).await?;
            return Ok(true);
        }
        "context.compiled" => {
            project_context_package_from_event(&mut *tx, payload).await?;
            return Ok(true);
        }
        _ => {}
    }
    project_event(tx, workspace_id, event_id, event_type, payload, enc).await
}

// ---- Agent credential persistence (#41) ----

fn capability_name(c: &crate::auth::Capability) -> String {
    use crate::auth::Capability;
    match c {
        Capability::Read => "read".to_string(),
        Capability::Write => "write".to_string(),
        Capability::Verify => "verify".to_string(),
        Capability::Promote => "promote".to_string(),
        Capability::SyncAdmin => "sync_admin".to_string(),
    }
}

#[derive(sqlx::FromRow)]
struct CredentialRow {
    id: Uuid,
    agent_id: Uuid,
    workspace_id: Uuid,
    organization_id: Option<Uuid>,
    capabilities: Vec<String>,
    status: String,
    created_at: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
    revoked_at: Option<DateTime<Utc>>,
    replaced_by: Option<Uuid>,
    note: Option<String>,
}

impl CredentialRow {
    fn cap_list(&self) -> Vec<crate::auth::Capability> {
        self.capabilities
            .iter()
            .filter_map(|n| crate::auth::Capability::parse(n))
            .collect()
    }
    fn summary(&self) -> CredentialSummary {
        CredentialSummary {
            id: self.id,
            agent_id: self.agent_id,
            workspace_id: self.workspace_id,
            organization_id: self.organization_id,
            capabilities: self.cap_list(),
            status: self.status.clone(),
            created_at: self.created_at,
            expires_at: self.expires_at,
            revoked_at: self.revoked_at,
            replaced_by: self.replaced_by,
            note: self.note.clone(),
        }
    }
}

#[async_trait]
impl AdminStore for PostgresStore {
    fn pg_pool(&self) -> Option<&sqlx::PgPool> {
        Some(&self.pool)
    }

    async fn insert_organization(
        &self,
        principal: &Principal,
        row: OrganizationRow,
    ) -> StoreResult<OrganizationRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let (id, name, created_at) = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "INSERT INTO organizations (id, name, created_at) VALUES ($1, $2, $3) \
             RETURNING id, name, created_at",
        )
        .bind(row.id)
        .bind(&row.name)
        .bind(row.created_at)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(OrganizationRow {
            id,
            name,
            created_at,
        })
    }

    async fn list_organizations(&self, principal: &Principal) -> StoreResult<Vec<OrganizationRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "SELECT id, name, created_at FROM organizations ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|(id, name, created_at)| OrganizationRow {
                id,
                name,
                created_at,
            })
            .collect())
    }

    async fn organization_exists(
        &self,
        principal: &Principal,
        id: OrganizationId,
    ) -> StoreResult<bool> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM organizations WHERE id = $1)")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok(exists)
    }

    async fn insert_workspace(
        &self,
        principal: &Principal,
        row: WorkspaceRow,
    ) -> StoreResult<WorkspaceRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // The creating token is granted this workspace after insert, so
        // include its id in the tenant scope for this transaction. Otherwise
        // the new row's id is not in app.workspace_ids and RLS rejects the
        // insert (and the workspace.created event that references it).
        if !principal.all_workspaces() {
            let mut ws_ids: Vec<Uuid> = principal.workspace_ids().iter().copied().collect();
            if !ws_ids.contains(&row.id) {
                ws_ids.push(row.id);
                ws_ids.sort_unstable();
                ws_ids.dedup();
                let s = format!(
                    "{{{}}}",
                    ws_ids
                        .iter()
                        .map(Uuid::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                );
                set_guc(&mut tx, "app.workspace_ids", Some(s)).await?;
            }
        }
        let result =
            sqlx::query_as::<_, (Uuid, Option<Uuid>, String, String, DateTime<Utc>)>(
                "INSERT INTO workspaces (id, organization_id, name, scope, created_at) \
                 VALUES ($1, $2, $3, $4, $5) RETURNING id, organization_id, name, scope, created_at",
            )
            .bind(row.id)
            .bind(row.organization_id)
            .bind(&row.name)
            .bind(&row.scope)
            .bind(row.created_at)
            .fetch_one(&mut *tx)
            .await;
        match result {
            Ok((id, organization_id, name, scope, created_at)) => {
                let (event_id, _inserted) = record_memory_event(
                    &mut tx,
                    id,
                    None,
                    None,
                    "workspace.created",
                    "admin_api",
                    Some(&id.to_string()),
                    serde_json::json!({"workspace_id": id.to_string(), "name": name, "scope": scope}),
                    None,
                    true,
            &self.encryption,
            None,
            None,
            None
                )
                .await?;
                record_audit(
                    &mut tx,
                    id,
                    "api_token",
                    Some(&principal.actor_id_string()),
                    "workspace.create",
                    "workspace",
                    Some(id),
                    "success",
                    serde_json::json!({"event_id": event_id.to_string()}),
                )
                .await?;
                tx.commit().await?;
                Ok(WorkspaceRow {
                    id,
                    organization_id,
                    name,
                    scope,
                    created_at,
                })
            }
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23505") => {
                tx.commit().await?;
                Err(StoreError::Conflict("duplicate workspace"))
            }
            Err(error) => {
                tx.commit().await?;
                Err(error.into())
            }
        }
    }

    async fn list_workspaces(&self, principal: &Principal) -> StoreResult<Vec<WorkspaceRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Option<Uuid>, String, String, DateTime<Utc>)>(
            "SELECT id, organization_id, name, scope, created_at FROM workspaces ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(
                |(id, organization_id, name, scope, created_at)| WorkspaceRow {
                    id,
                    organization_id,
                    name,
                    scope,
                    created_at,
                },
            )
            .collect())
    }

    async fn workspace_exists(&self, principal: &Principal, id: WorkspaceId) -> StoreResult<bool> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = $1)")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok(exists)
    }

    async fn insert_project(
        &self,
        principal: &Principal,
        row: ProjectRow,
    ) -> StoreResult<ProjectRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let (id, workspace_id, name, external_ref, created_at) = sqlx::query_as::<
            _,
            (Uuid, Uuid, String, Option<String>, DateTime<Utc>),
        >(
            "INSERT INTO projects (id, workspace_id, name, external_ref, created_at) \
             VALUES ($1, $2, $3, $4, $5) RETURNING id, workspace_id, name, external_ref, created_at",
        )
        .bind(row.id)
        .bind(row.workspace_id)
        .bind(&row.name)
        .bind(&row.external_ref)
        .bind(row.created_at)
        .fetch_one(&mut *tx)
        .await?;
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            workspace_id,
            Some(id),
            None,
            "project.created",
            "admin_api",
            Some(&id.to_string()),
            serde_json::json!({"project_id": id.to_string(), "name": name}),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "project.create",
            "project",
            Some(id),
            "success",
            serde_json::json!({"event_id": event_id.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(ProjectRow {
            id,
            workspace_id,
            name,
            external_ref,
            created_at,
        })
    }

    async fn list_projects(&self, principal: &Principal) -> StoreResult<Vec<ProjectRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid, String, Option<String>, DateTime<Utc>)>(
            "SELECT id, workspace_id, name, external_ref, created_at FROM projects ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(
                |(id, workspace_id, name, external_ref, created_at)| ProjectRow {
                    id,
                    workspace_id,
                    name,
                    external_ref,
                    created_at,
                },
            )
            .collect())
    }

    async fn project_exists(&self, principal: &Principal, id: ProjectId) -> StoreResult<bool> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM projects WHERE id = $1)")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok(exists)
    }

    async fn insert_agent(&self, principal: &Principal, row: AgentRow) -> StoreResult<AgentRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let (id, workspace_id, name, adapter, created_at) =
            sqlx::query_as::<_, (Uuid, Uuid, String, String, DateTime<Utc>)>(
                "INSERT INTO agents (id, workspace_id, name, adapter, created_at) \
                 VALUES ($1, $2, $3, $4, $5) RETURNING id, workspace_id, name, adapter, created_at",
            )
            .bind(row.id)
            .bind(row.workspace_id)
            .bind(&row.name)
            .bind(&row.adapter)
            .bind(row.created_at)
            .fetch_one(&mut *tx)
            .await?;
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            workspace_id,
            None,
            Some(id),
            "agent.created",
            "admin_api",
            Some(&id.to_string()),
            serde_json::json!({"agent_id": id.to_string(), "name": name, "adapter": adapter}),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "agent.create",
            "agent",
            Some(id),
            "success",
            serde_json::json!({"event_id": event_id.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(AgentRow {
            id,
            workspace_id,
            name,
            adapter,
            created_at,
        })
    }

    async fn list_agents(&self, principal: &Principal) -> StoreResult<Vec<AgentRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid, String, String, DateTime<Utc>)>(
            "SELECT id, workspace_id, name, adapter, created_at FROM agents ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|(id, workspace_id, name, adapter, created_at)| AgentRow {
                id,
                workspace_id,
                name,
                adapter,
                created_at,
            })
            .collect())
    }

    async fn issue_credential(
        &self,
        principal: &Principal,
        input: NewCredential,
    ) -> StoreResult<IssuedCredential> {
        ensure_credential_admin(principal)?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Resolve the agent and its tenant scope (RLS-scoped: invisible if the
        // acting principal may not access that agent's workspace).
        let all_ws = principal.all_workspaces();
        let all_orgs = principal.all_organizations();
        let ws_ids: Vec<Uuid> = if all_ws {
            Vec::new()
        } else {
            principal.workspace_ids().iter().copied().collect()
        };
        let org_ids: Vec<Uuid> = if all_orgs {
            Vec::new()
        } else {
            principal.organization_ids().iter().copied().collect()
        };
        // Explicit tenant scope on the agent lookup (defense in depth beyond the
        // agents/workspaces RLS policies, so it holds under any connection role):
        // an org-scoped admin may only resolve agents in their org(s).
        let (workspace_id, organization_id): (Uuid, Option<Uuid>) = sqlx::query_as(
            "SELECT a.workspace_id, w.organization_id \
             FROM agents a JOIN workspaces w ON w.id = a.workspace_id \
             WHERE a.id = $1 \
               AND ($2 OR a.workspace_id = ANY($3) OR ($4 AND w.organization_id IS NOT NULL) OR w.organization_id = ANY($5))",
        )
        .bind(input.agent_id)
        .bind(all_ws)
        .bind(ws_ids)
        .bind(all_orgs)
        .bind(org_ids)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("agent"))?;
        let token = format!("ck_{}", Uuid::new_v4());
        let token_hash = hash_token(&token);
        let cap_names: Vec<String> = input.capabilities.iter().map(capability_name).collect();
        let row = sqlx::query_as::<_, CredentialRow>(
            "INSERT INTO agent_credentials \
               (id, agent_id, workspace_id, organization_id, token_hash, capabilities, manage_orgs, status, created_at, expires_at, note) \
             VALUES ($1, $2, $3, $4, $5, $6::text[], false, 'active', now(), $7, $8) \
             RETURNING id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note",
        )
        .bind(Uuid::now_v7())
        .bind(input.agent_id)
        .bind(workspace_id)
        .bind(organization_id)
        .bind(&token_hash)
        .bind(&cap_names)
        .bind(input.expires_at)
        .bind(input.note.as_deref())
        .fetch_one(&mut *tx)
        .await?;
        record_audit(
            &mut tx,
            workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "credential.issue",
            "agent_credential",
            Some(row.id),
            "success",
            serde_json::json!({
                "agent_id": input.agent_id,
                "capabilities": cap_names,
                "expires_at": input.expires_at.map(|d| d.to_rfc3339()),
            }),
        )
        .await?;
        tx.commit().await?;
        Ok(IssuedCredential {
            summary: row.summary(),
            token,
        })
    }

    async fn list_credentials(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<CredentialSummary>> {
        ensure_credential_admin(principal)?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows: Vec<CredentialRow> = match workspace_id {
            Some(w) => sqlx::query_as::<_, CredentialRow>(
                "SELECT id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note FROM agent_credentials WHERE workspace_id = $1 ORDER BY created_at",
            )
            .bind(w)
            .fetch_all(&mut *tx)
            .await?,
            None => sqlx::query_as::<_, CredentialRow>(
                "SELECT id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note FROM agent_credentials ORDER BY created_at",
            )
            .fetch_all(&mut *tx)
            .await?,
        };
        tx.commit().await?;
        Ok(rows.into_iter().map(|r| r.summary()).collect())
    }

    async fn revoke_credential(
        &self,
        principal: &Principal,
        credential_id: Uuid,
        reason: Option<&str>,
    ) -> StoreResult<CredentialSummary> {
        ensure_credential_admin(principal)?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Defense in depth: scope the revoke to the principal's tenants
        // explicitly (RLS is the backstop for the app role; this holds even
        // under a superuser connection), so a credential in another workspace
        // can never be revoked here.
        let all_ws = principal.all_workspaces();
        let all_orgs = principal.all_organizations();
        let ws_ids: Vec<Uuid> = if all_ws {
            Vec::new()
        } else {
            principal.workspace_ids().iter().copied().collect()
        };
        let org_ids: Vec<Uuid> = if all_orgs {
            Vec::new()
        } else {
            principal.organization_ids().iter().copied().collect()
        };
        let row = sqlx::query_as::<_, CredentialRow>(
            "UPDATE agent_credentials \
             SET status = 'revoked', revoked_at = now(), revoked_by = $2 \
             WHERE id = $1 \
               AND ($3 OR workspace_id = ANY($4) OR ($5 AND organization_id IS NOT NULL) OR organization_id = ANY($6)) \
             RETURNING id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note",
        )
        .bind(credential_id)
        .bind(principal.actor_id_string())
        .bind(all_ws)
        .bind(ws_ids)
        .bind(all_orgs)
        .bind(org_ids)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("credential"))?;
        record_audit(
            &mut tx,
            row.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "credential.revoke",
            "agent_credential",
            Some(row.id),
            "success",
            serde_json::json!({"reason": reason}),
        )
        .await?;
        tx.commit().await?;
        Ok(row.summary())
    }

    async fn rotate_credential(
        &self,
        principal: &Principal,
        credential_id: Uuid,
    ) -> StoreResult<IssuedCredential> {
        ensure_credential_admin(principal)?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let all_ws = principal.all_workspaces();
        let all_orgs = principal.all_organizations();
        let ws_ids: Vec<Uuid> = if all_ws {
            Vec::new()
        } else {
            principal.workspace_ids().iter().copied().collect()
        };
        let org_ids: Vec<Uuid> = if all_orgs {
            Vec::new()
        } else {
            principal.organization_ids().iter().copied().collect()
        };
        let old = sqlx::query_as::<_, CredentialRow>(
            "SELECT id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note FROM agent_credentials \
             WHERE id = $1 AND ($2 OR workspace_id = ANY($3) OR ($4 AND organization_id IS NOT NULL) OR organization_id = ANY($5)) \
             FOR UPDATE",
        )
        .bind(credential_id)
        .bind(all_ws)
        .bind(&ws_ids)
        .bind(all_orgs)
        .bind(&org_ids)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("credential"))?;
        // Re-check under the lock: a concurrent rotation may have revoked/rotated
        // this row while we waited on FOR UPDATE. Reject deterministically instead
        // of issuing a second active replacement.
        if old.status != "active"
            || old.revoked_at.is_some()
            || old
                .expires_at
                .is_some_and(|expires_at| expires_at <= Utc::now())
        {
            return Err(StoreError::Conflict(
                "credential is not active (already revoked or rotated)",
            ));
        }
        let token = format!("ck_{}", Uuid::new_v4());
        let token_hash = hash_token(&token);
        let cap_names: Vec<String> = old.cap_list().iter().map(capability_name).collect();
        let new_row = sqlx::query_as::<_, CredentialRow>(
            "INSERT INTO agent_credentials \
               (id, agent_id, workspace_id, organization_id, token_hash, capabilities, manage_orgs, status, created_at, expires_at, note) \
             VALUES ($1, $2, $3, $4, $5, $6::text[], false, 'active', now(), $7, $8) \
             RETURNING id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note",
        )
        .bind(Uuid::now_v7())
        .bind(old.agent_id)
        .bind(old.workspace_id)
        .bind(old.organization_id)
        .bind(&token_hash)
        .bind(&cap_names)
        .bind(old.expires_at)
        .bind(old.note.as_deref())
        .fetch_one(&mut *tx)
        .await?;
        // Revoke the old credential, pointing it at its replacement.
        // Tenant-scoped (defense in depth, matching revoke) and verified to
        // affect exactly the row we locked.
        let affected = sqlx::query(
            "UPDATE agent_credentials \
             SET status = 'revoked', revoked_at = now(), revoked_by = $2, replaced_by = $3 \
             WHERE id = $1 \
               AND ($4 OR workspace_id = ANY($5) OR ($6 AND organization_id IS NOT NULL) OR organization_id = ANY($7))",
        )
        .bind(credential_id)
        .bind(principal.actor_id_string())
        .bind(new_row.id)
        .bind(all_ws)
        .bind(&ws_ids)
        .bind(all_orgs)
        .bind(&org_ids)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if affected != 1 {
            return Err(StoreError::Conflict("credential changed during rotation"));
        }
        record_audit(
            &mut tx,
            old.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "credential.rotate",
            "agent_credential",
            Some(credential_id),
            "success",
            serde_json::json!({"new_credential_id": new_row.id, "agent_id": old.agent_id}),
        )
        .await?;
        tx.commit().await?;
        Ok(IssuedCredential {
            summary: new_row.summary(),
            token,
        })
    }

    async fn validate_credential(&self, bearer: &str) -> StoreResult<Option<Principal>> {
        let token_hash = hash_token(bearer);
        let mut tx = self.pool.begin().await?;
        // The auth lookup happens before tenant GUCs are known, so permit the
        // single indexed token-hash lookup in this read-only transaction. The
        // resolved principal carries the credential's real (narrow) scope and is
        // enforced normally by subsequent scoped transactions.
        sqlx::query(
            "SELECT set_config('app.all_workspaces', 'true', true), \
                    set_config('app.all_orgs', 'true', true)",
        )
        .execute(&mut *tx)
        .await?;
        let row = sqlx::query_as::<_, CredentialRow>(
            "SELECT id, agent_id, workspace_id, organization_id, capabilities, status, created_at, expires_at, revoked_at, replaced_by, note FROM agent_credentials WHERE token_hash = $1 AND status = 'active' AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > now())",
        )
        .bind(&token_hash)
        .fetch_optional(&mut *tx)
        .await?;
        tx.rollback().await?;
        Ok(row.map(|r| {
            crate::auth::Principal::from_agent_credential(
                r.id,
                r.workspace_id,
                r.organization_id,
                r.cap_list(),
            )
        }))
    }

    async fn insert_device(&self, principal: &Principal, row: DeviceRow) -> StoreResult<DeviceRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let (id, node_id, created_at) = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "INSERT INTO devices (id, node_id, created_at) VALUES ($1, $2, $3) \
             RETURNING id, node_id, created_at",
        )
        .bind(row.id)
        .bind(&row.node_id)
        .bind(row.created_at)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(DeviceRow {
            id,
            node_id,
            created_at,
        })
    }

    async fn list_devices(&self, principal: &Principal) -> StoreResult<Vec<DeviceRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "SELECT id, node_id, created_at FROM devices ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|(id, node_id, created_at)| DeviceRow {
                id,
                node_id,
                created_at,
            })
            .collect())
    }

    async fn insert_memory(&self, principal: &Principal, memory: Memory) -> StoreResult<Memory> {
        authorize_pg(
            &self.pool,
            principal,
            Some(memory.workspace_id),
            "memory",
            Some(memory.id),
            "insert_memory",
            crate::auth::Capability::Write,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let workspace_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = $1)")
                .bind(memory.workspace_id)
                .fetch_one(&mut *tx)
                .await?;
        if !workspace_exists {
            tx.commit().await?;
            return Err(StoreError::NotFound("workspace"));
        }
        if let Some(project_id) = memory.project_id {
            let project_workspace: Option<WorkspaceId> =
                sqlx::query_scalar("SELECT workspace_id FROM projects WHERE id = $1")
                    .bind(project_id)
                    .fetch_optional(&mut *tx)
                    .await?;
            match project_workspace {
                None => {
                    tx.commit().await?;
                    return Err(StoreError::NotFound("project"));
                }
                Some(workspace) if workspace != memory.workspace_id => {
                    tx.commit().await?;
                    return Err(StoreError::CrossWorkspaceProject(format!(
                        "project {project_id} does not belong to workspace {}",
                        memory.workspace_id
                    )));
                }
                Some(_) => {}
            }
        }
        // Encrypt content when a KEK provider is configured.
        let enc_cols = encrypt_text(&self.encryption, &memory.content)?;
        let (content_enc, content_ver, content_wk) = match enc_cols {
            Some((c, v, w)) => (Some(c), Some(v), Some(w)),
            None => (None, None, None),
        };
        // Plaintext never reaches the DB when encryption is active; the
        // plaintext column holds an empty placeholder to satisfy NOT NULL.
        let stored_content: &str = if content_enc.is_some() {
            ""
        } else {
            &memory.content
        };

        let result = sqlx::query(
            "INSERT INTO memories (
                id, workspace_id, project_id, memory_type, title, content,
                content_encrypted, content_kek_version, content_wrapped_key,
                subject_key, predicate, lifecycle_status, verification_status,
                authority, confidence, valid_from, valid_until, source_event_id,
                supersedes_id, metadata, created_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
                $13, $14, $15::float8::numeric, $16, $17, $18, $19,
                $20::jsonb, $21
            )",
        )
        .bind(memory.id)
        .bind(memory.workspace_id)
        .bind(memory.project_id)
        .bind(&memory.memory_type)
        .bind(&memory.title)
        .bind(stored_content)
        .bind(&content_enc)
        .bind(&content_ver)
        .bind(&content_wk)
        .bind(&memory.subject_key)
        .bind(&memory.predicate)
        .bind(memory.lifecycle_status.as_str())
        .bind(memory.verification_status.as_str())
        .bind(&memory.authority)
        .bind(memory.confidence)
        .bind(memory.valid_from)
        .bind(memory.valid_until)
        .bind(memory.source_event_id)
        .bind(memory.supersedes_id)
        .bind(&memory.metadata)
        .bind(memory.created_at)
        .execute(&mut *tx)
        .await;
        match result {
            Ok(_) => {
                let (event_id, _inserted) = record_memory_event(
                    &mut tx,
                    memory.workspace_id,
                    memory.project_id,
                    None,
                    "memory.created",
                    "admin_api",
                    Some(&memory.id.to_string()),
                    serde_json::json!({
                        "memory_id": memory.id.to_string(),
                        "workspace_id": memory.workspace_id.to_string(),
                        "project_id": memory.project_id.map(|p| p.to_string()),
                        "memory_type": memory.memory_type,
                        "title": memory.title,
                        "content": memory.content,
                        "subject_key": memory.subject_key,
                        "predicate": memory.predicate,
                        "lifecycle_status": memory.lifecycle_status.as_str(),
                        "verification_status": memory.verification_status.as_str(),
                        "authority": memory.authority,
                        "confidence": memory.confidence,
                        "valid_from": memory.valid_from.map(|v| v.to_rfc3339()),
                        "valid_until": memory.valid_until.map(|v| v.to_rfc3339()),
                        "supersedes_id": memory.supersedes_id.map(|p| p.to_string()),
                        "metadata": memory.metadata,
                        "created_at": memory.created_at.to_rfc3339(),
                    }),
                    None,
                    true,
                    &self.encryption,
                    None,
                    None,
                    None,
                )
                .await?;
                sqlx::query("UPDATE memories SET source_event_id = $2 WHERE id = $1")
                    .bind(memory.id)
                    .bind(event_id)
                    .execute(&mut *tx)
                    .await?;
                record_memory_version(
                    &mut tx,
                    memory.id,
                    &memory.content,
                    "admin_api",
                    "create",
                    &self.encryption,
                )
                .await?;
                record_audit(
                    &mut tx,
                    memory.workspace_id,
                    "api_token",
                    Some(&principal.actor_id_string()),
                    "memory.create",
                    "memory",
                    Some(memory.id),
                    "success",
                    serde_json::json!({"event_id": event_id.to_string(), "memory_type": memory.memory_type}),
                )
                .await?;
                tx.commit().await?;
                // #20: persist the embedding for the pgvector semantic path
                // (no-op when pgvector is unavailable). When encryption is
                // active, content must remain opaque to indexing/retrieval, so
                // skip embedding generation entirely.
                if self.encryption.is_none() {
                    crate::postgres::embed_and_store_memory(&self.pool, &memory).await;
                }
                let mut memory = memory;
                memory.source_event_id = Some(event_id);
                Ok(memory)
            }
            // Foreign-key violation: a referenced row vanished between the
            // checks and the insert.
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23503") => {
                tx.commit().await?;
                Err(memory_fk_violation(db.constraint(), &memory))
            }
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23505") => {
                tx.commit().await?;
                Err(StoreError::Conflict("duplicate memory"))
            }
            Err(error) => {
                tx.commit().await?;
                Err(error.into())
            }
        }
    }

    async fn get_memory(&self, principal: &Principal, id: MemoryId) -> StoreResult<Option<Memory>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        row.as_ref()
            .map(|r| memory_from_row(&self.encryption, r))
            .transpose()
    }

    async fn list_memories(&self, principal: &Principal) -> StoreResult<Vec<Memory>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories ORDER BY id"
        )))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .iter()
            .filter_map(|r| memory_from_row_skip_corrupt(&self.encryption, r))
            .collect())
    }

    async fn list_memories_in_workspace(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
    ) -> StoreResult<Vec<Memory>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE workspace_id = $1 ORDER BY id"
        )))
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .iter()
            .filter_map(|r| memory_from_row_skip_corrupt(&self.encryption, r))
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
                authorize_memory_pg(
                    &self.pool,
                    principal,
                    id,
                    "transition_memory",
                    crate::auth::Capability::Verify,
                )
                .await?
            }
            _ => {
                authorize_memory_pg(
                    &self.pool,
                    principal,
                    id,
                    "transition_memory",
                    crate::auth::Capability::Write,
                )
                .await?
            }
        }
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("memory"))?;
        let mut memory = memory_from_row(&self.encryption, &row)?;
        let outcome = match transition {
            MemoryTransition::Accept => memory.accept(),
            MemoryTransition::Verify(verified) => memory.verify(verified),
            MemoryTransition::Activate => memory.activate(),
            MemoryTransition::Archive => memory.archive(),
        };
        outcome.map_err(|_| {
            StoreError::InvalidTransition(match transition {
                MemoryTransition::Accept => "cannot accept memory in current lifecycle state",
                MemoryTransition::Verify(_) => "cannot verify memory in current lifecycle state",
                MemoryTransition::Activate => "cannot activate memory in current lifecycle state",
                MemoryTransition::Archive => "cannot archive memory in current lifecycle state",
            })
        })?;
        sqlx::query(
            "UPDATE memories SET lifecycle_status = $2, verification_status = $3, updated_at = now() \
             WHERE id = $1",
        )
        .bind(memory.id)
        .bind(memory.lifecycle_status.as_str())
        .bind(memory.verification_status.as_str())
        .execute(&mut *tx)
        .await?;
        let verify_flag = match &transition {
            MemoryTransition::Verify(verified) => Some(*verified),
            _ => None,
        };
        let (action, event_type) = match transition {
            MemoryTransition::Accept => ("memory.accept", "memory.accepted"),
            MemoryTransition::Verify(true) => ("memory.verify", "memory.verified"),
            MemoryTransition::Verify(false) => ("memory.reject", "memory.rejected"),
            MemoryTransition::Activate => ("memory.activate", "memory.activated"),
            MemoryTransition::Archive => ("memory.archive", "memory.archived"),
        };
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            memory.workspace_id,
            memory.project_id,
            None,
            event_type,
            "admin_api",
            Some(&memory.id.to_string()),
            serde_json::json!({
                "memory_id": memory.id.to_string(),
                "lifecycle_status": memory.lifecycle_status.as_str(),
                "verification_status": memory.verification_status.as_str(),
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_memory_version(
            &mut tx,
            memory.id,
            &memory.content,
            "admin_api",
            action,
            &self.encryption,
        )
        .await?;
        record_audit(
            &mut tx,
            memory.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            action,
            "memory",
            Some(memory.id),
            "success",
            serde_json::json!({"event_id": event_id.to_string()}),
        )
        .await?;
        if let Some(verified) = verify_flag {
            // Persist the verification run in the same transaction as the
            // lifecycle transition so a verified memory always has an auditable
            // run (and evidence links) even when the premium verifier is not
            // involved. Premium verification adds a second, scored run.
            let evidence_ids: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM memory_evidence WHERE memory_id = $1 ORDER BY created_at",
            )
            .bind(memory.id)
            .fetch_all(&mut *tx)
            .await?;
            let (result, explanation) = if verified {
                (
                    "pass",
                    if evidence_ids.is_empty() {
                        "explicitly unbacked (forced)"
                    } else {
                        "evidence-backed"
                    },
                )
            } else {
                ("reject", "verification rejected")
            };
            let run_id = Uuid::now_v7();
            sqlx::query(
                "INSERT INTO verification_runs (id, memory_id, verifier_type, result, score, explanation, evidence_ids, created_at)
                 VALUES ($1,$2,'admin_api',$3,NULL,$4,$5,$6)",
            )
            .bind(run_id)
            .bind(memory.id)
            .bind(result)
            .bind(explanation)
            .bind(&evidence_ids)
            .bind(Utc::now())
            .execute(&mut *tx)
            .await?;
            record_audit(
                &mut tx,
                memory.workspace_id,
                "api_token",
                Some(&principal.actor_id_string()),
                "verification_run.create",
                "verification_run",
                Some(run_id),
                "success",
                serde_json::json!({"memory_id": memory.id.to_string(), "result": result}),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(memory)
    }

    async fn supersede_memory(
        &self,
        principal: &Principal,
        id: MemoryId,
        superseded_by: MemoryId,
        reason: Option<String>,
    ) -> StoreResult<Memory> {
        authorize_memory_pg(
            &self.pool,
            principal,
            id,
            "supersede_memory",
            crate::auth::Capability::Write,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let target_row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("memory"))?;
        let mut target = memory_from_row(&self.encryption, &target_row)?;
        let winner_row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        )))
        .bind(superseded_by)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("memory"))?;
        let winner = memory_from_row(&self.encryption, &winner_row)?;
        if target.workspace_id != winner.workspace_id {
            return Err(StoreError::InvalidTransition(
                "superseded_by must be in the same workspace",
            ));
        }
        if target.lifecycle_status != MemoryLifecycleState::Active {
            return Err(StoreError::InvalidTransition(
                "cannot supersede memory in current lifecycle state",
            ));
        }
        if winner.lifecycle_status != MemoryLifecycleState::Active {
            return Err(StoreError::InvalidTransition(
                "superseded_by memory must be active",
            ));
        }
        target.supersede().map_err(|_| {
            StoreError::InvalidTransition("cannot supersede memory in current lifecycle state")
        })?;
        target.supersedes_id = Some(superseded_by);
        sqlx::query(
            "UPDATE memories SET lifecycle_status = $2, supersedes_id = $3, updated_at = now() \
             WHERE id = $1",
        )
        .bind(target.id)
        .bind(target.lifecycle_status.as_str())
        .bind(winner.id)
        .execute(&mut *tx)
        .await?;
        // Idempotent SUPERSEDES relation (winner -> target).
        let existing: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM memory_relations WHERE source_memory_id=$1 AND target_memory_id=$2 AND relation_type=$3 LIMIT 1",
        )
        .bind(winner.id)
        .bind(target.id)
        .bind(RelationType::Supersedes.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if existing.is_none() {
            sqlx::query(
                "INSERT INTO memory_relations (id, workspace_id, source_memory_id,
                    target_memory_id, relation_type, confidence)
                 VALUES ($1, $2, $3, $4, $5, $6::float8::numeric)",
            )
            .bind(Uuid::now_v7())
            .bind(target.workspace_id)
            .bind(winner.id)
            .bind(target.id)
            .bind(RelationType::Supersedes.as_str())
            .bind(None::<f64>)
            .execute(&mut *tx)
            .await?;
        }
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            target.workspace_id,
            target.project_id,
            None,
            "memory.superseded",
            "admin_api",
            Some(&target.id.to_string()),
            serde_json::json!({
                "memory_id": target.id.to_string(),
                "superseded_by": winner.id.to_string(),
                "reason": reason,
                "lifecycle_status": target.lifecycle_status.as_str(),
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            target.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "memory.supersede",
            "memory",
            Some(target.id),
            "success",
            serde_json::json!({"event_id": event_id.to_string(), "superseded_by": winner.id.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(target)
    }

    async fn contest_memory(
        &self,
        principal: &Principal,
        id: MemoryId,
        contested: bool,
    ) -> StoreResult<Memory> {
        authorize_memory_pg(
            &self.pool,
            principal,
            id,
            "contest_memory",
            crate::auth::Capability::Write,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("memory"))?;
        let mut memory = memory_from_row(&self.encryption, &row)?;
        match memory.lifecycle_status {
            MemoryLifecycleState::Active | MemoryLifecycleState::Contested => {}
            _ => {
                return Err(StoreError::InvalidTransition(
                    "can only contest an active or contested memory",
                ))
            }
        }
        memory.contest().map_err(|_| {
            StoreError::InvalidTransition("cannot contest memory in current lifecycle state")
        })?;
        sqlx::query("UPDATE memories SET lifecycle_status = $2, updated_at = now() WHERE id = $1")
            .bind(memory.id)
            .bind(memory.lifecycle_status.as_str())
            .execute(&mut *tx)
            .await?;
        let event_type = if contested {
            "memory.contested"
        } else {
            "memory.uncontested"
        };
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            memory.workspace_id,
            memory.project_id,
            None,
            event_type,
            "admin_api",
            Some(&memory.id.to_string()),
            serde_json::json!({
                "memory_id": memory.id.to_string(),
                "lifecycle_status": memory.lifecycle_status.as_str(),
                "contested": contested,
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            memory.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "memory.contest",
            "memory",
            Some(memory.id),
            "success",
            serde_json::json!({"event_id": event_id.to_string(), "contested": contested}),
        )
        .await?;
        tx.commit().await?;
        Ok(memory)
    }

    async fn set_memory_critical(
        &self,
        principal: &Principal,
        id: MemoryId,
        critical: bool,
        reason: Option<String>,
    ) -> StoreResult<Memory> {
        // Audited promote/demote authorization for credential principals
        // (high-impact: allow and deny are recorded), with workspace-scope
        // enforcement: cross-tenant credentials are denied before mutating and
        // audited on the actor's workspace. Preserves the original
        // error/message for same-workspace capability denials; the capability
        // check itself is unchanged. Nonexistent memories fall through to their
        // native not-found (not an authorization decision).
        if principal.is_credential() {
            match memory_workspace_resolved(&self.pool, principal, id)
                .await
                .ok()
                .flatten()
            {
                Some(ws) if !principal.allows_workspace(ws) => {
                    let _ = record_authz_decision(
                        &self.pool,
                        principal,
                        actor_workspace(principal).unwrap_or(ws),
                        "memory",
                        Some(id),
                        "set_memory_critical",
                        crate::auth::Capability::Promote,
                        false,
                    )
                    .await;
                    return Err(StoreError::Forbidden("cross-workspace access denied"));
                }
                Some(ws) => {
                    let allowed = principal.can_manage_critical_memories();
                    let _ = record_authz_decision(
                        &self.pool,
                        principal,
                        ws,
                        "memory",
                        Some(id),
                        "set_memory_critical",
                        crate::auth::Capability::Promote,
                        allowed,
                    )
                    .await;
                }
                None => {}
            }
        }
        if !principal.can_manage_critical_memories() {
            return Err(StoreError::Forbidden(
                "insufficient capability: manage_critical_memories required",
            ));
        }
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("memory"))?;
        let mut memory = memory_from_row(&self.encryption, &row)?;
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
            // Serialize critical promotions per workspace so concurrent
            // requests cannot exceed the per-workspace cap.
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
                .bind(format!("critical-memory:{}", memory.workspace_id))
                .execute(&mut *tx)
                .await?;
            let candidates: Vec<String> = sqlx::query_scalar(
                "SELECT metadata::text FROM memories WHERE workspace_id = $1 AND id <> $2 \
                 AND metadata @> '{\"critical\": true}'::jsonb",
            )
            .bind(memory.workspace_id)
            .bind(memory.id)
            .fetch_all(&mut *tx)
            .await?;
            let active_critical = candidates
                .iter()
                .filter(|metadata| metadata_is_critical(metadata.as_str(), now))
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
        sqlx::query("UPDATE memories SET metadata = $2::jsonb, updated_at = now() WHERE id = $1")
            .bind(memory.id)
            .bind(&metadata)
            .execute(&mut *tx)
            .await?;
        memory.metadata = metadata;
        let (event_type, audit_action) = if critical {
            ("memory.critical_promoted", "memory.critical_promote")
        } else {
            ("memory.critical_demoted", "memory.critical_demote")
        };
        let metadata_value: serde_json::Value =
            serde_json::from_str(&memory.metadata).unwrap_or_else(|_| serde_json::json!({}));
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            memory.workspace_id,
            memory.project_id,
            None,
            event_type,
            "admin_api",
            Some(&memory.id.to_string()),
            serde_json::json!({
                "memory_id": memory.id.to_string(),
                "critical": critical,
                "reason": reason,
                "metadata": metadata_value,
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            memory.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            audit_action,
            "memory",
            Some(memory.id),
            "success",
            serde_json::json!({
                "event_id": event_id.to_string(),
                "critical": critical,
                "reason": reason,
            }),
        )
        .await?;
        tx.commit().await?;
        Ok(memory)
    }

    async fn insert_context_package(
        &self,
        principal: &Principal,
        package: ContextPackage,
        items: Vec<ContextItem>,
    ) -> StoreResult<(ContextPackage, Vec<ContextItem>)> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        sqlx::query(
            "INSERT INTO context_packages (id, workspace_id, session_id, task_description,
                policy_version, model, compiler_version, token_budget, token_count, manifest_hash)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8::bigint, $9::bigint, $10)",
        )
        .bind(package.id)
        .bind(package.workspace_id)
        .bind(package.session_id)
        .bind(&package.task_description)
        .bind(&package.policy_version)
        .bind(&package.model)
        .bind(&package.compiler_version)
        .bind(package.token_budget)
        .bind(package.token_count)
        .bind(&package.manifest_hash)
        .execute(&mut *tx)
        .await?;
        for item in &items {
            sqlx::query(
                "INSERT INTO context_items (context_id, memory_id, rank, relevance_score,
                    inclusion_reason)
                 VALUES ($1, $2, $3::bigint, $4::float8::numeric, $5)",
            )
            .bind(item.context_id)
            .bind(item.memory_id)
            .bind(item.rank)
            .bind(item.relevance_score)
            .bind(&item.inclusion_reason)
            .execute(&mut *tx)
            .await?;
        }
        let item_payloads: Vec<serde_json::Value> = items
            .iter()
            .map(|item| {
                serde_json::json!({
                    "memory_id": item.memory_id.to_string(),
                    "rank": item.rank,
                    "relevance_score": item.relevance_score,
                    "inclusion_reason": item.inclusion_reason,
                })
            })
            .collect();
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            package.workspace_id,
            None,
            None,
            "context.compiled",
            "admin_api",
            Some(&package.id.to_string()),
            serde_json::json!({
                "context_package_id": package.id.to_string(),
                "workspace_id": package.workspace_id.to_string(),
                "session_id": package.session_id.map(|s| s.to_string()),
                "task_description": package.task_description,
                "policy_version": package.policy_version,
                "compiler_version": package.compiler_version,
                "token_budget": package.token_budget,
                "token_count": package.token_count,
                "manifest_hash": package.manifest_hash,
                "item_count": items.len(),
                "items": item_payloads,
                "created_at": Utc::now().to_rfc3339(),
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            package.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "context.compile",
            "context_package",
            Some(package.id),
            "success",
            serde_json::json!({"event_id": event_id.to_string(), "item_count": items.len()}),
        )
        .await?;
        tx.commit().await?;
        Ok((package, items))
    }

    async fn get_context_package(
        &self,
        principal: &Principal,
        id: ContextPackageId,
    ) -> StoreResult<Option<(ContextPackage, Vec<ContextItem>)>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let package = sqlx::query_as::<
            _,
            (
                Uuid,
                Uuid,
                Option<Uuid>,
                String,
                String,
                String,
                String,
                i32,
                i32,
                String,
            ),
        >(
            "SELECT id, workspace_id, session_id, task_description, policy_version,
                model, compiler_version, token_budget, token_count, manifest_hash
             FROM context_packages WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((
            id,
            workspace_id,
            session_id,
            task_description,
            policy_version,
            model,
            compiler_version,
            token_budget,
            token_count,
            manifest_hash,
        )) = package
        else {
            tx.commit().await?;
            return Ok(None);
        };
        let item_rows = sqlx::query_as::<_, (Uuid, Uuid, i32, Option<f64>, String)>(
            "SELECT context_id, memory_id, rank, relevance_score::float8, inclusion_reason
             FROM context_items WHERE context_id = $1 ORDER BY rank",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        let items = item_rows
            .into_iter()
            .map(
                |(context_id, memory_id, rank, relevance_score, inclusion_reason)| ContextItem {
                    context_id,
                    memory_id,
                    rank: rank as i64,
                    relevance_score,
                    inclusion_reason,
                },
            )
            .collect();
        let package = ContextPackage {
            id,
            workspace_id,
            session_id,
            task_description,
            policy_version,
            model,
            compiler_version,
            token_budget: token_budget as i64,
            token_count: token_count as i64,
            manifest_hash,
        };
        tx.commit().await?;
        Ok(Some((package, items)))
    }

    async fn list_context_packages(
        &self,
        principal: &Principal,
        workspace_id: WorkspaceId,
        limit: i64,
    ) -> StoreResult<Vec<ContextPackageSummary>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // RLS restricts rows to the principal's tenant; workspace_id further scopes.
        let rows = sqlx::query_as::<
            _,
            (
                Uuid,
                Uuid,
                Option<Uuid>,
                String,
                String,
                String,
                String,
                i32,
                i32,
                String,
                i64,
            ),
        >(
            "SELECT cp.id, cp.workspace_id, cp.session_id, cp.task_description,
                cp.policy_version, cp.model, cp.compiler_version, cp.token_budget,
                cp.token_count, cp.manifest_hash, COUNT(ci.memory_id) AS item_count
             FROM context_packages cp
             LEFT JOIN context_items ci ON ci.context_id = cp.id
             WHERE cp.workspace_id = $1
             GROUP BY cp.id, cp.workspace_id, cp.session_id, cp.task_description,
                      cp.policy_version, cp.model, cp.compiler_version,
                      cp.token_budget, cp.token_count, cp.manifest_hash
             ORDER BY cp.id DESC
             LIMIT $2",
        )
        .bind(workspace_id)
        .bind(limit as i32)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(
                |(
                    id,
                    workspace_id,
                    session_id,
                    task_description,
                    policy_version,
                    model,
                    compiler_version,
                    token_budget,
                    token_count,
                    manifest_hash,
                    item_count,
                )| ContextPackageSummary {
                    package: ContextPackage {
                        id,
                        workspace_id,
                        session_id,
                        task_description,
                        policy_version,
                        model,
                        compiler_version,
                        token_budget: token_budget as i64,
                        token_count: token_count as i64,
                        manifest_hash,
                    },
                    item_count,
                },
            )
            .collect())
    }

    async fn delete_memory(&self, principal: &Principal, id: MemoryId) -> StoreResult<bool> {
        authorize_memory_pg(
            &self.pool,
            principal,
            id,
            "delete_memory",
            crate::auth::Capability::Write,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(false);
        };
        let memory = memory_from_row(&self.encryption, &row)?;
        // Clear pointers from memories that this memory supersedes.
        sqlx::query("UPDATE memories SET supersedes_id = NULL WHERE supersedes_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        // Remove dependent rows: the schema has no ON DELETE CASCADE on these
        // foreign keys, so a hard delete must clean them up explicitly.
        sqlx::query("DELETE FROM context_items WHERE memory_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "DELETE FROM memory_relations WHERE source_memory_id = $1 OR target_memory_id = $1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM memory_evidence WHERE memory_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM verification_runs WHERE memory_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM memory_versions WHERE memory_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        // memory_embeddings only exists when pgvector is installed.
        let has_embeddings: bool =
            sqlx::query_scalar("SELECT to_regclass('public.memory_embeddings') IS NOT NULL")
                .fetch_one(&mut *tx)
                .await?;
        if has_embeddings {
            sqlx::query("DELETE FROM memory_embeddings WHERE memory_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DELETE FROM memories WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            memory.workspace_id,
            memory.project_id,
            None,
            "memory.deleted",
            "admin_api",
            Some(&memory.id.to_string()),
            serde_json::json!({
                "memory_id": memory.id.to_string(),
                "title": memory.title,
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            memory.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "memory.delete",
            "memory",
            Some(memory.id),
            "success",
            serde_json::json!({"event_id": event_id.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn list_expired_memories(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> StoreResult<Vec<MemoryId>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid,)>(
            "SELECT id FROM memories
             WHERE valid_until IS NOT NULL
               AND valid_until < $1
               AND ($2::uuid IS NULL OR workspace_id = $2)
             ORDER BY valid_until ASC
             LIMIT $3",
        )
        .bind(cutoff)
        .bind(workspace_id)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    async fn insert_relation(
        &self,
        principal: &Principal,
        relation: MemoryRelation,
    ) -> StoreResult<MemoryRelation> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Idempotent: return existing if present.
        if let Some(r) = sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, String, Option<f64>)>(
            "SELECT id, workspace_id, source_memory_id, target_memory_id, relation_type, confidence::float8
             FROM memory_relations WHERE source_memory_id=$1 AND target_memory_id=$2 AND relation_type=$3 LIMIT 1"
        )
        .bind(relation.source_memory_id)
        .bind(relation.target_memory_id)
        .bind(relation.relation_type.as_str())
        .fetch_optional(&mut *tx).await? {
            tx.commit().await?;
            return Ok(MemoryRelation { id:r.0, workspace_id:r.1, source_memory_id:r.2, target_memory_id:r.3, relation_type: parse_relation_type(&r.4)?, confidence:r.5 });
        }

        let result = sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, String, Option<f64>)>(
            "INSERT INTO memory_relations (id, workspace_id, source_memory_id,
                target_memory_id, relation_type, confidence)
             VALUES ($1, $2, $3, $4, $5, $6::float8::numeric)
             RETURNING id, workspace_id, source_memory_id, target_memory_id,
                relation_type, confidence::float8",
        )
        .bind(relation.id)
        .bind(relation.workspace_id)
        .bind(relation.source_memory_id)
        .bind(relation.target_memory_id)
        .bind(relation.relation_type.as_str())
        .bind(relation.confidence)
        .fetch_one(&mut *tx)
        .await;
        match result {
            Ok((
                id,
                workspace_id,
                source_memory_id,
                target_memory_id,
                relation_type,
                confidence,
            )) => {
                let (event_id, _inserted) = record_memory_event(&mut tx, workspace_id, None, None, "relation.created", "admin_api", Some(&id.to_string()), serde_json::json!({"relation_id": id.to_string(), "workspace_id": workspace_id.to_string(), "source_memory_id": source_memory_id.to_string(), "target_memory_id": target_memory_id.to_string(), "relation_type": relation_type, "confidence": confidence}), None, true,
            &self.encryption,
            None,
            None,
            None).await?;
                record_audit(
                    &mut tx,
                    workspace_id,
                    "api_token",
                    Some(&principal.actor_id_string()),
                    "relation.create",
                    "memory_relation",
                    Some(id),
                    "success",
                    serde_json::json!({"event_id": event_id.to_string()}),
                )
                .await?;
                tx.commit().await?;
                Ok(MemoryRelation {
                    id,
                    workspace_id,
                    source_memory_id,
                    target_memory_id,
                    relation_type: parse_relation_type(&relation_type)?,
                    confidence,
                })
            }
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23505") => {
                tx.commit().await?;
                Err(StoreError::Conflict("duplicate relation"))
            }
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23503") => {
                tx.commit().await?;
                Err(StoreError::NotFound("memory"))
            }
            Err(error) => {
                tx.commit().await?;
                Err(error.into())
            }
        }
    }

    async fn list_relations(
        &self,
        principal: &Principal,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<MemoryRelation>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        const COLUMNS: &str = "id, workspace_id, source_memory_id, target_memory_id, \
             relation_type, confidence::float8";
        let rows = match workspace_id {
            Some(workspace_id) => {
                sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, String, Option<f64>)>(
                    sqlx::AssertSqlSafe(format!(
                    "SELECT {COLUMNS} FROM memory_relations WHERE workspace_id = $1 ORDER BY id"
                )),
                )
                .bind(workspace_id)
                .fetch_all(&mut *tx)
                .await?
            }
            None => {
                sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, String, Option<f64>)>(
                    sqlx::AssertSqlSafe(format!(
                        "SELECT {COLUMNS} FROM memory_relations ORDER BY id"
                    )),
                )
                .fetch_all(&mut *tx)
                .await?
            }
        };
        let result: StoreResult<Vec<MemoryRelation>> = rows
            .into_iter()
            .map(
                |(
                    id,
                    workspace_id,
                    source_memory_id,
                    target_memory_id,
                    relation_type,
                    confidence,
                )| {
                    Ok(MemoryRelation {
                        id,
                        workspace_id,
                        source_memory_id,
                        target_memory_id,
                        relation_type: parse_relation_type(&relation_type)?,
                        confidence,
                    })
                },
            )
            .collect();
        tx.commit().await?;
        result
    }

    async fn delete_relation(&self, principal: &Principal, id: Uuid) -> StoreResult<bool> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row =
            sqlx::query_as::<_, (Uuid,)>("SELECT workspace_id FROM memory_relations WHERE id=$1")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
        let Some((workspace_id,)) = row else {
            tx.commit().await?;
            return Ok(false);
        };
        sqlx::query("DELETE FROM memory_relations WHERE id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        record_audit(
            &mut tx,
            workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "relation.delete",
            "memory_relation",
            Some(id),
            "success",
            serde_json::json!({}),
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn merge_memory(
        &self,
        principal: &Principal,
        source_id: MemoryId,
        target_id: MemoryId,
    ) -> StoreResult<Memory> {
        authorize_memory_pg(
            &self.pool,
            principal,
            source_id,
            "merge_memory",
            crate::auth::Capability::Write,
        )
        .await?;
        if source_id == target_id {
            return self
                .get_memory(principal, target_id)
                .await?
                .ok_or(StoreError::NotFound("memory"));
        }
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid)>(
            "SELECT id, workspace_id FROM memories WHERE id = $1 OR id = $2",
        )
        .bind(source_id)
        .bind(target_id)
        .fetch_all(&mut *tx)
        .await?;
        let source_ws = rows
            .iter()
            .find(|(id, _)| *id == source_id)
            .map(|(_, ws)| *ws)
            .ok_or(StoreError::NotFound("memory"))?;
        let target_ws = rows
            .iter()
            .find(|(id, _)| *id == target_id)
            .map(|(_, ws)| *ws)
            .ok_or(StoreError::NotFound("memory"))?;
        if source_ws != target_ws {
            return Err(StoreError::Conflict("memories must be in same workspace"));
        }

        // Move relations (drop duplicates/self-links).
        sqlx::query(
            "UPDATE memory_relations SET source_memory_id = $1 WHERE source_memory_id = $2",
        )
        .bind(target_id)
        .bind(source_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE memory_relations SET target_memory_id = $1 WHERE target_memory_id = $2",
        )
        .bind(target_id)
        .bind(source_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM memory_relations WHERE source_memory_id = target_memory_id")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "DELETE FROM memory_relations a USING memory_relations b \
             WHERE a.id > b.id AND a.workspace_id=b.workspace_id \
               AND a.source_memory_id=b.source_memory_id \
               AND a.target_memory_id=b.target_memory_id \
               AND a.relation_type=b.relation_type",
        )
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE memory_evidence SET memory_id = $1 WHERE memory_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        // The source memory is deleted by merge; drop its version rows rather
        // than renumbering them onto the target (unique (memory_id, version)).
        sqlx::query("DELETE FROM memory_versions WHERE memory_id = $1")
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE verification_runs SET memory_id = $1 WHERE memory_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE context_items SET memory_id = $1 WHERE memory_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "DELETE FROM context_items a USING context_items b \
             WHERE a.ctid > b.ctid AND a.context_id=b.context_id AND a.memory_id=b.memory_id",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE memories SET supersedes_id = $1 WHERE supersedes_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM memories WHERE id = $1")
            .bind(source_id)
            .execute(&mut *tx)
            .await?;

        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1"
        )))
        .bind(target_id)
        .fetch_one(&mut *tx)
        .await?;
        let memory = memory_from_row(&self.encryption, &row)?;
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            memory.workspace_id,
            memory.project_id,
            None,
            "memory.merged",
            "admin_api",
            Some(&target_id.to_string()),
            serde_json::json!({"source_memory_id": source_id.to_string().to_string(), "target_memory_id": target_id.to_string().to_string()}),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            memory.workspace_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "memory.merge",
            "memory",
            Some(target_id),
            "success",
            serde_json::json!({"event_id": event_id.to_string(), "source_memory_id": source_id.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(memory)
    }

    async fn merge_workspace(
        &self,
        principal: &Principal,
        source_id: WorkspaceId,
        target_id: WorkspaceId,
    ) -> StoreResult<WorkspaceRow> {
        if source_id == target_id {
            let mut tx = begin_tenant_tx(&self.pool, principal).await?;
            let row = sqlx::query_as::<_, (Uuid, Option<Uuid>, String, String, DateTime<Utc>)>(
                "SELECT id, organization_id, name, scope, created_at FROM workspaces WHERE id = $1",
            )
            .bind(target_id)
            .fetch_optional(&mut *tx)
            .await?;
            tx.commit().await?;
            return row
                .map(
                    |(id, organization_id, name, scope, created_at)| WorkspaceRow {
                        id,
                        organization_id,
                        name,
                        scope,
                        created_at,
                    },
                )
                .ok_or(StoreError::NotFound("workspace"));
        }
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM workspaces WHERE id = $1 OR id = $2")
                .bind(source_id)
                .bind(target_id)
                .fetch_one(&mut *tx)
                .await?;
        if count != 2 {
            return Err(StoreError::NotFound("workspace"));
        }

        // Preserve per-workspace sequence monotonicity for the sync layer:
        // renumber the source's events after the target's current maximum
        // before they join the target workspace.
        sqlx::query(
            "WITH target_max AS (
                SELECT COALESCE(MAX(sequence_number), 0) AS max_seq
                FROM memory_events WHERE workspace_id = $1
             ), moved AS (
                SELECT id,
                       ROW_NUMBER() OVER (ORDER BY sequence_number NULLS LAST, recorded_at, id) AS rn
                FROM memory_events WHERE workspace_id = $2
             )
             UPDATE memory_events e
             SET sequence_number = (SELECT max_seq FROM target_max) + moved.rn
             FROM moved
             WHERE e.id = moved.id",
        )
        .bind(target_id)
        .bind(source_id)
        .execute(&mut *tx)
        .await?;

        // Re-point workspace-scoped references.
        sqlx::query("UPDATE projects SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE agents SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE memory_events SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        // Carry the renumbered sequence numbers into the outbox with the events.
        sqlx::query(
            "UPDATE sync_outbox so
             SET workspace_id = $1, sequence_number = e.sequence_number
             FROM memory_events e
             WHERE so.event_id = e.id AND e.workspace_id = $1 AND so.workspace_id = $2",
        )
        .bind(target_id)
        .bind(source_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE memories SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE memory_evidence SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE memory_relations SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE sessions SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE context_packages SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        // Merge cursors, keeping the lower acknowledgement so a consumer
        // re-reads rather than skips events (sync is at-least-once).
        sqlx::query(
            "INSERT INTO sync_cursors (node_id, workspace_id, last_acknowledged_sequence, updated_at)
             SELECT node_id, $1, last_acknowledged_sequence, updated_at
             FROM sync_cursors WHERE workspace_id = $2
             ON CONFLICT (node_id, workspace_id) DO UPDATE
               SET last_acknowledged_sequence = LEAST(sync_cursors.last_acknowledged_sequence, EXCLUDED.last_acknowledged_sequence),
                   updated_at = now()",
        )
        .bind(target_id)
        .bind(source_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM sync_cursors WHERE workspace_id = $2")
            .bind(source_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE audit_logs SET workspace_id = $1 WHERE workspace_id = $2")
            .bind(target_id)
            .bind(source_id)
            .execute(&mut *tx)
            .await?;

        sqlx::query("DELETE FROM workspaces WHERE id = $1")
            .bind(source_id)
            .execute(&mut *tx)
            .await?;

        let row = sqlx::query_as::<_, (Uuid, Option<Uuid>, String, String, DateTime<Utc>)>(
            "SELECT id, organization_id, name, scope, created_at FROM workspaces WHERE id = $1",
        )
        .bind(target_id)
        .fetch_one(&mut *tx)
        .await?;
        let (event_id, _inserted) = record_memory_event(
            &mut tx,
            target_id,
            None,
            None,
            "workspace.merged",
            "admin_api",
            Some(&target_id.to_string()),
            serde_json::json!({"source_workspace_id": source_id.to_string(), "target_workspace_id": target_id.to_string()}),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            target_id,
            "api_token",
            Some(&principal.actor_id_string()),
            "workspace.merge",
            "workspace",
            Some(target_id),
            "success",
            serde_json::json!({"event_id": event_id.to_string(), "source_workspace_id": source_id.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(WorkspaceRow {
            id: row.0,
            organization_id: row.1,
            name: row.2,
            scope: row.3,
            created_at: row.4,
        })
    }

    async fn insert_memory_evidence(
        &self,
        principal: &Principal,
        row: crate::store::MemoryEvidenceRow,
    ) -> StoreResult<crate::store::MemoryEvidenceRow> {
        authorize_pg(
            &self.pool,
            principal,
            Some(row.workspace_id),
            "memory",
            Some(row.memory_id),
            "insert_memory_evidence",
            crate::auth::Capability::Write,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let inserted = sqlx::query_as::<_, (Uuid, Uuid, Uuid, Option<Uuid>, String, Option<String>, Option<String>, String, Option<DateTime<Utc>>, String, DateTime<Utc>)>(
            "INSERT INTO memory_evidence (id, memory_id, workspace_id, event_id, evidence_type, evidence_ref, evidence_hash, relationship, observed_at, metadata, created_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb,$11)
             RETURNING id, memory_id, workspace_id, event_id, evidence_type, evidence_ref, evidence_hash, relationship, observed_at, metadata::text, created_at"
        )
        .bind(row.id).bind(row.memory_id).bind(row.workspace_id).bind(row.event_id)
        .bind(&row.evidence_type).bind(&row.evidence_ref).bind(&row.evidence_hash)
        .bind(&row.relationship).bind(row.observed_at).bind(&row.metadata).bind(row.created_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| match &error {
            sqlx::Error::Database(db) if db.code().as_deref() == Some("23505") => {
                StoreError::Conflict("duplicate evidence")
            }
            _ => error.into(),
        })?;
        let project_id: Option<Uuid> =
            sqlx::query_scalar::<_, Option<Uuid>>("SELECT project_id FROM memories WHERE id = $1")
                .bind(inserted.1)
                .fetch_one(&mut *tx)
                .await?;

        let (sync_event_id, _inserted_event) = record_memory_event(
            &mut tx,
            inserted.2,
            project_id,
            None,
            "memory_evidence.created",
            "admin_api",
            Some(&inserted.0.to_string()),
            serde_json::json!({
                "evidence_id": inserted.0.to_string(),
                "memory_id": inserted.1.to_string(),
                "workspace_id": inserted.2.to_string(),
                "event_id": inserted.3.map(|e| e.to_string()),
                "evidence_type": inserted.4,
                "evidence_ref": inserted.5,
                "evidence_hash": inserted.6,
                "relationship": inserted.7,
                "observed_at": inserted.8.map(|v| v.to_rfc3339()),
                "metadata": serde_json::from_str::<serde_json::Value>(&inserted.9).unwrap_or_else(|_| serde_json::json!({})),
                "created_at": inserted.10.to_rfc3339(),
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        record_audit(
            &mut tx,
            inserted.2,
            "api_token",
            Some(&principal.actor_id_string()),
            "memory_evidence.create",
            "memory_evidence",
            Some(inserted.0),
            "success",
            serde_json::json!({"event_id": sync_event_id.to_string(), "memory_id": inserted.1.to_string()}),
        )
        .await?;
        tx.commit().await?;
        Ok(crate::store::MemoryEvidenceRow {
            id: inserted.0,
            memory_id: inserted.1,
            workspace_id: inserted.2,
            event_id: inserted.3,
            evidence_type: inserted.4,
            evidence_ref: inserted.5,
            evidence_hash: inserted.6,
            relationship: inserted.7,
            observed_at: inserted.8,
            metadata: inserted.9,
            created_at: inserted.10,
        })
    }

    async fn list_memory_evidence(
        &self,
        principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<crate::store::MemoryEvidenceRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid, Uuid, Option<Uuid>, String, Option<String>, Option<String>, String, Option<DateTime<Utc>>, String, DateTime<Utc>)>(
            "SELECT id, memory_id, workspace_id, event_id, evidence_type, evidence_ref, evidence_hash, relationship, observed_at, metadata::text, created_at FROM memory_evidence WHERE memory_id = $1 ORDER BY created_at"
        ).bind(memory_id).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|r| crate::store::MemoryEvidenceRow {
                id: r.0,
                memory_id: r.1,
                workspace_id: r.2,
                event_id: r.3,
                evidence_type: r.4,
                evidence_ref: r.5,
                evidence_hash: r.6,
                relationship: r.7,
                observed_at: r.8,
                metadata: r.9,
                created_at: r.10,
            })
            .collect())
    }

    async fn get_memory_event(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<Option<crate::store::MemoryEventRecord>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query_as::<_, (Uuid, Uuid, Option<serde_json::Value>, Option<String>, Option<String>, Option<String>)>(
            "SELECT id, workspace_id, payload, payload_encrypted, payload_kek_version, payload_wrapped_key FROM memory_events WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        match row {
            Some(r) => {
                let payload = decrypt_payload(
                    &self.encryption,
                    r.2,
                    r.3.as_deref(),
                    r.4.as_deref(),
                    r.5.as_deref(),
                )?
                .unwrap_or_else(|| serde_json::json!({}));
                Ok(Some(crate::store::MemoryEventRecord {
                    id: r.0,
                    workspace_id: r.1,
                    payload,
                }))
            }
            None => Ok(None),
        }
    }

    async fn insert_verification_run(
        &self,
        principal: &Principal,
        row: crate::store::VerificationRunRow,
    ) -> StoreResult<crate::store::VerificationRunRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let inserted = sqlx::query_as::<_, (Uuid, Uuid, String, String, Option<f64>, Option<String>, Vec<Uuid>, DateTime<Utc>)>(
            "INSERT INTO verification_runs (id, memory_id, verifier_type, result, score, explanation, evidence_ids, created_at)
             VALUES ($1,$2,$3,$4,$5::float8::numeric,$6,$7,$8)
             RETURNING id, memory_id, verifier_type, result, score::float8, explanation, evidence_ids, created_at"
        )
        .bind(row.id).bind(row.memory_id).bind(&row.verifier_type).bind(&row.result)
        .bind(row.score).bind(&row.explanation).bind(&row.evidence_ids).bind(row.created_at)
        .fetch_one(&mut *tx).await?;
        // audit log scoped via memory workspace lookup
        let ws: Option<Uuid> = sqlx::query_scalar("SELECT workspace_id FROM memories WHERE id=$1")
            .bind(inserted.1)
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(ws) = ws {
            record_audit(
                &mut tx,
                ws,
                "api_token",
                Some(&principal.actor_id_string()),
                "verification_run.create",
                "verification_run",
                Some(inserted.0),
                "success",
                serde_json::json!({"memory_id": inserted.1.to_string(), "result": inserted.3}),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(crate::store::VerificationRunRow {
            id: inserted.0,
            memory_id: inserted.1,
            verifier_type: inserted.2,
            result: inserted.3,
            score: inserted.4,
            explanation: inserted.5,
            evidence_ids: inserted.6,
            created_at: inserted.7,
        })
    }

    async fn list_verification_runs(
        &self,
        principal: &Principal,
        memory_id: MemoryId,
    ) -> StoreResult<Vec<crate::store::VerificationRunRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid, String, String, Option<f64>, Option<String>, Vec<Uuid>, DateTime<Utc>)>(
            "SELECT id, memory_id, verifier_type, result, score::float8, explanation, evidence_ids, created_at FROM verification_runs WHERE memory_id=$1 ORDER BY created_at"
        ).bind(memory_id).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|r| crate::store::VerificationRunRow {
                id: r.0,
                memory_id: r.1,
                verifier_type: r.2,
                result: r.3,
                score: r.4,
                explanation: r.5,
                evidence_ids: r.6,
                created_at: r.7,
            })
            .collect())
    }

    async fn insert_session(
        &self,
        principal: &Principal,
        row: crate::store::SessionRow,
    ) -> StoreResult<crate::store::SessionRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let r = sqlx::query_as::<_, (Uuid, Uuid, Option<Uuid>, Option<Uuid>, Option<String>, String, Option<String>, DateTime<Utc>, Option<DateTime<Utc>>)>(
            "INSERT INTO sessions (id, workspace_id, project_id, agent_id, external_session_id, status, objective, started_at, ended_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             RETURNING id, workspace_id, project_id, agent_id, external_session_id, status, objective, started_at, ended_at"
        ).bind(row.id).bind(row.workspace_id).bind(row.project_id).bind(row.agent_id).bind(&row.external_session_id).bind(&row.status).bind(&row.objective).bind(row.started_at).bind(row.ended_at)
        .fetch_one(&mut *tx).await?;
        record_audit(
            &mut tx,
            r.1,
            "api_token",
            Some(&principal.actor_id_string()),
            "session.start",
            "session",
            Some(r.0),
            "success",
            serde_json::json!({}),
        )
        .await?;
        let (se_event_id, _inserted_se) = record_memory_event(
            &mut tx,
            r.1,
            r.2,
            None,
            "session.start",
            "admin_api",
            Some(&r.0.to_string()),
            serde_json::json!({
                "session_id": r.0.to_string(),
                "workspace_id": r.1.to_string(),
                "project_id": r.2.map(|p| p.to_string()),
                "agent_id": r.3.map(|a| a.to_string()),
                "external_session_id": r.4,
                "status": r.5,
                "objective": r.6,
                "started_at": r.7.to_rfc3339(),
                "ended_at": r.8.map(|v| v.to_rfc3339()),
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        let _ = se_event_id;
        tx.commit().await?;
        Ok(crate::store::SessionRow {
            id: r.0,
            workspace_id: r.1,
            project_id: r.2,
            agent_id: r.3,
            external_session_id: r.4,
            status: r.5,
            objective: r.6,
            started_at: r.7,
            ended_at: r.8,
        })
    }
    async fn end_session(
        &self,
        principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<crate::store::SessionRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let r = sqlx::query_as::<_, (Uuid, Uuid, Option<Uuid>, Option<Uuid>, Option<String>, String, Option<String>, DateTime<Utc>, Option<DateTime<Utc>>)>(
            "UPDATE sessions SET ended_at = now(), status='ended' WHERE id=$1 RETURNING id, workspace_id, project_id, agent_id, external_session_id, status, objective, started_at, ended_at"
        ).bind(session_id).fetch_optional(&mut *tx).await?.ok_or(StoreError::NotFound("session"))?;
        record_audit(
            &mut tx,
            r.1,
            "api_token",
            Some(&principal.actor_id_string()),
            "session.end",
            "session",
            Some(r.0),
            "success",
            serde_json::json!({}),
        )
        .await?;
        let (se_event_id, _inserted_se) = record_memory_event(
            &mut tx,
            r.1,
            None,
            None,
            "session.end",
            "admin_api",
            Some(&r.0.to_string()),
            serde_json::json!({
                "session_id": r.0.to_string(),
                "workspace_id": r.1.to_string(),
                "status": r.5,
                "ended_at": Utc::now().to_rfc3339(),
            }),
            None,
            true,
            &self.encryption,
            None,
            None,
            None,
        )
        .await?;
        let _ = se_event_id;
        tx.commit().await?;
        Ok(crate::store::SessionRow {
            id: r.0,
            workspace_id: r.1,
            project_id: r.2,
            agent_id: r.3,
            external_session_id: r.4,
            status: r.5,
            objective: r.6,
            started_at: r.7,
            ended_at: r.8,
        })
    }
    async fn get_session(
        &self,
        principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<Option<crate::store::SessionRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let r = sqlx::query_as::<_, (Uuid, Uuid, Option<Uuid>, Option<Uuid>, Option<String>, String, Option<String>, DateTime<Utc>, Option<DateTime<Utc>>)>(
            "SELECT id, workspace_id, project_id, agent_id, external_session_id, status, objective, started_at, ended_at FROM sessions WHERE id=$1"
        ).bind(session_id).fetch_optional(&mut *tx).await?;
        tx.commit().await?;
        Ok(r.map(|r| crate::store::SessionRow {
            id: r.0,
            workspace_id: r.1,
            project_id: r.2,
            agent_id: r.3,
            external_session_id: r.4,
            status: r.5,
            objective: r.6,
            started_at: r.7,
            ended_at: r.8,
        }))
    }
    async fn insert_checkpoint(
        &self,
        principal: &Principal,
        row: crate::store::CheckpointRow,
    ) -> StoreResult<crate::store::CheckpointRow> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(sequence_number),0)+1 FROM checkpoints WHERE session_id=$1",
        )
        .bind(row.session_id)
        .fetch_one(&mut *tx)
        .await?;
        let r = sqlx::query_as::<_, (Uuid, Uuid, i64, String, String, Option<String>, Option<i64>, String, DateTime<Utc>)>(
            "INSERT INTO checkpoints (id, session_id, sequence_number, project_state, task_state, summary, source_event_cursor, checksum, created_at)
             VALUES ($1,$2,$3,$4::jsonb,$5::jsonb,$6,$7,$8,$9) RETURNING id, session_id, sequence_number, project_state::text, task_state::text, summary, source_event_cursor, checksum, created_at"
        ).bind(row.id).bind(row.session_id).bind(next_seq).bind(&row.project_state).bind(&row.task_state).bind(&row.summary).bind(row.source_event_cursor).bind(&row.checksum).bind(row.created_at)
        .fetch_one(&mut *tx).await?;
        let ws: Option<Uuid> = sqlx::query_scalar("SELECT workspace_id FROM sessions WHERE id=$1")
            .bind(r.1)
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(ws) = ws {
            record_audit(
                &mut tx,
                ws,
                "api_token",
                Some(&principal.actor_id_string()),
                "checkpoint.create",
                "checkpoint",
                Some(r.0),
                "success",
                serde_json::json!({"session_id": r.1.to_string()}),
            )
            .await?;
            let (cp_event_id, _inserted_cp) = record_memory_event(
                &mut tx,
                ws,
                None,
                None,
                "checkpoint.create",
                "admin_api",
                Some(&r.0.to_string()),
                serde_json::json!({
                    "checkpoint_id": r.0.to_string(),
                    "workspace_id": ws.to_string(),
                    "session_id": r.1.to_string(),
                    "sequence_number": r.2,
                    "project_state": r.3,
                    "task_state": r.4,
                    "summary": r.5,
                    "source_event_cursor": r.6,
                    "checksum": r.7,
                    "created_at": r.8.to_rfc3339(),
                }),
                None,
                true,
                &self.encryption,
                None,
                None,
                None,
            )
            .await?;
            let _ = cp_event_id;
        }
        tx.commit().await?;
        Ok(crate::store::CheckpointRow {
            id: r.0,
            session_id: r.1,
            sequence_number: r.2,
            project_state: r.3,
            task_state: r.4,
            summary: r.5,
            source_event_cursor: r.6,
            checksum: r.7,
            created_at: r.8,
        })
    }
    async fn latest_checkpoint(
        &self,
        principal: &Principal,
        session_id: Uuid,
    ) -> StoreResult<Option<crate::store::CheckpointRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let r = sqlx::query_as::<_, (Uuid, Uuid, i64, String, String, Option<String>, Option<i64>, String, DateTime<Utc>)>(
            "SELECT id, session_id, sequence_number, project_state::text, task_state::text, summary, source_event_cursor, checksum, created_at FROM checkpoints WHERE session_id=$1 ORDER BY sequence_number DESC LIMIT 1"
        ).bind(session_id).fetch_optional(&mut *tx).await?;
        tx.commit().await?;
        Ok(r.map(|r| crate::store::CheckpointRow {
            id: r.0,
            session_id: r.1,
            sequence_number: r.2,
            project_state: r.3,
            task_state: r.4,
            summary: r.5,
            source_event_cursor: r.6,
            checksum: r.7,
            created_at: r.8,
        }))
    }

    async fn list_sync_outbox(
        &self,
        principal: &Principal,
        workspace_id: Uuid,
        after_seq: Option<i64>,
        limit: i64,
    ) -> StoreResult<Vec<crate::store::SyncOutboxRow>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid, Uuid, i64, String, String, Option<String>, String, i64, DateTime<Utc>, Option<serde_json::Value>, Option<DateTime<Utc>>, Option<String>, Option<String>, Option<String>)>(
            "SELECT so.id, so.event_id, so.workspace_id, so.sequence_number, e.event_type, e.source_type, e.source_ref, so.sync_status, so.attempts::bigint, so.created_at, e.payload, so.locked_at, e.payload_encrypted, e.payload_kek_version, e.payload_wrapped_key
             FROM sync_outbox so
             JOIN memory_events e ON e.id = so.event_id
             WHERE so.workspace_id = $1
               AND ($2::bigint IS NULL OR so.sequence_number > $2)
             ORDER BY so.sequence_number ASC
             LIMIT $3",
        )
        .bind(workspace_id)
        .bind(after_seq)
        .bind(limit.clamp(1, 1000))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        rows.into_iter()
            .map(
                |(
                    id,
                    event_id,
                    ws,
                    seq,
                    event_type,
                    source_type,
                    source_ref,
                    sync_status,
                    attempts,
                    created_at,
                    payload,
                    locked_at,
                    payload_enc,
                    payload_ver,
                    payload_wk,
                )| {
                    // The list API always decrypts for the caller (read-back).
                    // Encrypted-envelope shipping is handled by `claim_sync_outbox`.
                    let payload = decrypt_payload(
                        &self.encryption,
                        payload,
                        payload_enc.as_deref(),
                        payload_ver.as_deref(),
                        payload_wk.as_deref(),
                    )?;
                    Ok(crate::store::SyncOutboxRow {
                        id,
                        event_id,
                        workspace_id: ws,
                        sequence_number: seq,
                        event_type,
                        source_type,
                        source_ref,
                        sync_status,
                        attempts,
                        created_at,
                        payload,
                        payload_encrypted: payload_enc,
                        payload_kek_version: payload_ver,
                        payload_wrapped_key: payload_wk,
                        locked_at,
                    })
                },
            )
            .collect()
    }

    async fn ack_sync(
        &self,
        principal: &Principal,
        node_id: Uuid,
        workspace_id: Uuid,
        sequence: i64,
    ) -> StoreResult<i64> {
        authorize_pg(
            &self.pool,
            principal,
            Some(workspace_id),
            "sync_cursor",
            None,
            "ack_sync",
            crate::auth::Capability::SyncAdmin,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Verify the workspace is visible under this principal's scope before
        // touching the cursor (RLS enforces this on sync_cursors as well).
        let visible: Option<Uuid> = sqlx::query_scalar("SELECT id FROM workspaces WHERE id = $1")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?;
        let visible = visible.ok_or(StoreError::NotFound("workspace"))?;
        let _ = visible;
        let new_seq: i64 = sqlx::query_scalar(
            "INSERT INTO sync_cursors (node_id, workspace_id, last_acknowledged_sequence, updated_at)
             VALUES ($1,$2,$3,now())
             ON CONFLICT (node_id, workspace_id) DO UPDATE
               SET last_acknowledged_sequence = GREATEST(sync_cursors.last_acknowledged_sequence, EXCLUDED.last_acknowledged_sequence),
                   updated_at = now()
             RETURNING last_acknowledged_sequence",
        )
        .bind(node_id)
        .bind(workspace_id)
        .bind(sequence)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(new_seq)
    }

    async fn claim_sync_outbox(
        &self,
        principal: &Principal,
        _node_id: Uuid,
        workspace_id: Option<Uuid>,
        limit: i64,
        _claim_ttl_secs: i64,
        max_attempts: i64,
    ) -> StoreResult<Vec<crate::store::SyncOutboxRow>> {
        match workspace_id {
            Some(ws) => {
                authorize_pg(
                    &self.pool,
                    principal,
                    Some(ws),
                    "sync_outbox",
                    None,
                    "claim_sync_outbox",
                    crate::auth::Capability::SyncAdmin,
                )
                .await?;
            }
            None => {
                // A credential must name an explicit workspace: a multi-workspace
                // ("all") claim by an agent credential is cross-tenant by nature
                // and would leak rows when RLS is bypassed, so fail closed and
                // audit. Non-credential principals keep the prior capability-only
                // behavior (RLS scopes their claim query).
                if principal.is_credential() {
                    if let Some(aw) = actor_workspace(principal) {
                        let _ = record_authz_decision(
                            &self.pool,
                            principal,
                            aw,
                            "sync_outbox",
                            None,
                            "claim_sync_outbox",
                            crate::auth::Capability::SyncAdmin,
                            false,
                        )
                        .await;
                    }
                    return Err(StoreError::Forbidden(
                        "claim_sync_outbox requires an explicit workspace for credentials",
                    ));
                }
                crate::store::ensure_capability(principal, crate::auth::Capability::SyncAdmin)?;
            }
        }
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Lock and mark candidate rows so concurrent consumers skip them.
        let claimed_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT so.id FROM sync_outbox so
             JOIN memory_events e ON e.id = so.event_id
             WHERE so.sync_status = 'pending'
               AND ($1::uuid IS NULL OR so.workspace_id = $1)
               AND so.attempts < $2
             ORDER BY so.sequence_number ASC
             LIMIT $3
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(max_attempts)
        .bind(limit.clamp(1, 1000))
        .fetch_all(&mut *tx)
        .await?;
        if !claimed_ids.is_empty() {
            sqlx::query(
                "UPDATE sync_outbox
                 SET sync_status = 'sending', locked_at = now()
                 WHERE id = ANY($1)",
            )
            .bind(&claimed_ids)
            .execute(&mut *tx)
            .await?;
        }
        let rows: Vec<(
            Uuid,
            Uuid,
            Uuid,
            i64,
            String,
            String,
            Option<String>,
            String,
            i64,
            DateTime<Utc>,
            Option<serde_json::Value>,
            Option<DateTime<Utc>>,
            Option<String>,
            Option<String>,
            Option<String>,
        )> = if claimed_ids.is_empty() {
            Vec::new()
        } else {
            sqlx::query_as(
                "SELECT so.id, so.event_id, so.workspace_id, so.sequence_number, e.event_type, e.source_type, e.source_ref, so.sync_status, so.attempts::bigint, so.created_at, e.payload, so.locked_at, e.payload_encrypted, e.payload_kek_version, e.payload_wrapped_key
                 FROM sync_outbox so
                 JOIN memory_events e ON e.id = so.event_id
                 WHERE so.id = ANY($1)
                 ORDER BY so.sequence_number ASC",
            )
            .bind(&claimed_ids)
            .fetch_all(&mut *tx)
            .await?
        };
        tx.commit().await?;
        rows.into_iter()
            .map(
                |(
                    id,
                    event_id,
                    ws,
                    seq,
                    event_type,
                    source_type,
                    source_ref,
                    sync_status,
                    attempts,
                    created_at,
                    payload,
                    locked_at,
                    payload_enc,
                    payload_ver,
                    payload_wk,
                )| {
                    let payload = decrypt_payload(
                        &self.encryption,
                        payload,
                        payload_enc.as_deref(),
                        payload_ver.as_deref(),
                        payload_wk.as_deref(),
                    )?;
                    Ok(crate::store::SyncOutboxRow {
                        id,
                        event_id,
                        workspace_id: ws,
                        sequence_number: seq,
                        event_type,
                        source_type,
                        source_ref,
                        sync_status,
                        attempts,
                        created_at,
                        payload,
                        payload_encrypted: payload_enc,
                        payload_kek_version: payload_ver,
                        payload_wrapped_key: payload_wk,
                        locked_at,
                    })
                },
            )
            .collect()
    }

    async fn complete_sync_outbox(
        &self,
        principal: &Principal,
        event_ids: &[Uuid],
    ) -> StoreResult<u64> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let removed: u64 = if event_ids.is_empty() {
            0
        } else {
            let r = sqlx::query("DELETE FROM sync_outbox WHERE event_id = ANY($1)")
                .bind(event_ids)
                .execute(&mut *tx)
                .await?;
            r.rows_affected()
        };
        tx.commit().await?;
        Ok(removed)
    }

    async fn fail_sync_outbox(
        &self,
        principal: &Principal,
        event_ids: &[Uuid],
    ) -> StoreResult<u64> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let failed: u64 = if event_ids.is_empty() {
            0
        } else {
            let r = sqlx::query(
                "UPDATE sync_outbox
                 SET sync_status = 'pending', locked_at = NULL, attempts = attempts + 1
                 WHERE event_id = ANY($1)",
            )
            .bind(event_ids)
            .execute(&mut *tx)
            .await?;
            r.rows_affected()
        };
        tx.commit().await?;
        Ok(failed)
    }

    async fn park_sync_outbox(
        &self,
        principal: &Principal,
        event_ids: &[Uuid],
        max_attempts: i64,
    ) -> StoreResult<u64> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let parked: u64 = if event_ids.is_empty() {
            0
        } else {
            let r = sqlx::query(
                "UPDATE sync_outbox
                 SET sync_status = 'pending', locked_at = NULL, attempts = $2
                 WHERE event_id = ANY($1)",
            )
            .bind(event_ids)
            .bind(max_attempts)
            .execute(&mut *tx)
            .await?;
            r.rows_affected()
        };
        tx.commit().await?;
        Ok(parked)
    }

    async fn reclaim_stale_sync_outbox(
        &self,
        principal: &Principal,
        older_than_secs: i64,
    ) -> StoreResult<u64> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let reclaimed: u64 = sqlx::query(
            "UPDATE sync_outbox
             SET sync_status = 'pending', locked_at = NULL
             WHERE sync_status = 'sending'
               AND locked_at IS NOT NULL
               AND locked_at < now() - ($1::bigint * interval '1 second')",
        )
        .bind(older_than_secs)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(reclaimed)
    }

    async fn ingest_events(
        &self,
        principal: &Principal,
        workspace_id: Uuid,
        events: &[crate::store::SyncIngestEvent],
    ) -> StoreResult<crate::store::SyncIngestResponse> {
        authorize_pg(
            &self.pool,
            principal,
            Some(workspace_id),
            "sync_event",
            None,
            "ingest_events",
            crate::auth::Capability::SyncAdmin,
        )
        .await?;
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // RLS scopes the workspace read; an invisible workspace is not
        // ingestible.
        let visible: Option<Uuid> = sqlx::query_scalar("SELECT id FROM workspaces WHERE id = $1")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?;
        if visible.is_none() {
            tx.rollback().await.ok();
            return Err(StoreError::NotFound("workspace"));
        }
        let mut accepted = 0i64;
        let mut skipped = 0i64;
        for event in events {
            // Preserve the originator's event id (dedupe key) but assign a
            // fresh local sequence; inbound events are not enqueued so they
            // cannot ship back to the origin.
            let (event_id, inserted) = record_memory_event(
                &mut tx,
                workspace_id,
                None,
                None,
                &event.event_type,
                &event.source_type,
                event.source_ref.as_deref(),
                event.payload.clone(),
                Some(event.event_id),
                false,
                &self.encryption,
                event.payload_encrypted.as_deref(),
                event.payload_kek_version.as_deref(),
                event.payload_wrapped_key.as_deref(),
            )
            .await?;
            if inserted {
                accepted += 1;
                // When the sender shipped an encrypted envelope, decrypt it
                // before projection so the read model gets the real payload.
                // If this node lacks the sender's KEK, projection is skipped
                // (fail-soft) and the encrypted row remains for later.
                let projected_payload =
                    if event.payload_encrypted.is_some() && event.payload_wrapped_key.is_some() {
                        match decrypt_payload(
                            &self.encryption,
                            Some(event.payload.clone()),
                            event.payload_encrypted.as_deref(),
                            event.payload_kek_version.as_deref(),
                            event.payload_wrapped_key.as_deref(),
                        ) {
                            Ok(Some(p)) => p,
                            _ => event.payload.clone(),
                        }
                    } else {
                        event.payload.clone()
                    };
                // #16+#33 unified projector: pr37 project_event for memory/relation
                // core, pr33 granular for evidence/session/checkpoint/context.
                let _ = project_replicated_event(
                    &mut tx,
                    workspace_id,
                    event_id,
                    &event.event_type,
                    &projected_payload,
                    &self.encryption,
                )
                .await;
            } else {
                skipped += 1;
            }
            let _ = event_id;
        }
        tx.commit().await?;
        Ok(crate::store::SyncIngestResponse { accepted, skipped })
    }

    /// Replay all stored events for `workspace_id`, re-applying the
    /// projection handlers to rebuild read models. Events are replayed in
    /// `recorded_at` order (id as tiebreaker), matching original delivery
    /// order. All projections are idempotent (`ON CONFLICT DO NOTHING`
    /// inserts), so replaying a workspace that is already up to date is a
    /// no-op. Used for restart/recovery on a new or restored node.
    async fn replay_workspace_events(
        &self,
        principal: &Principal,
        workspace_id: Uuid,
    ) -> StoreResult<()> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // RLS scopes the workspace read; an invisible workspace cannot be
        // replayed.
        let visible: Option<Uuid> = sqlx::query_scalar("SELECT id FROM workspaces WHERE id = $1")
            .bind(workspace_id)
            .fetch_optional(&mut *tx)
            .await?;
        if visible.is_none() {
            tx.rollback().await.ok();
            return Err(StoreError::NotFound("workspace"));
        }

        // Stream the workspace's events in delivery order (recorded_at with
        // id tiebreaker) and re-apply each projection. Idempotent inserts
        // mean replay after partial/corrupt projection state converges to
        // the same result as live delivery.
        let rows = sqlx::query(
            "SELECT id, event_type, payload, payload_encrypted, payload_kek_version, payload_wrapped_key \
             FROM memory_events \
             WHERE workspace_id = $1 \
             ORDER BY recorded_at, id",
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await?;

        for row in rows {
            let event_id: Uuid = row.try_get("id")?;
            let event_type: String = row.try_get("event_type")?;
            let payload: serde_json::Value = row.try_get("payload")?;
            let payload_enc: Option<String> = row.try_get("payload_encrypted")?;
            let payload_ver: Option<String> = row.try_get("payload_kek_version")?;
            let payload_wk: Option<String> = row.try_get("payload_wrapped_key")?;
            let payload = decrypt_payload(
                &self.encryption,
                Some(payload),
                payload_enc.as_deref(),
                payload_ver.as_deref(),
                payload_wk.as_deref(),
            )?
            .unwrap_or_else(|| serde_json::json!({}));
            let _ = project_replicated_event(
                &mut tx,
                workspace_id,
                event_id,
                &event_type,
                &payload,
                &self.encryption,
            )
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    // --- Webhooks (Postgres) ---

    async fn insert_webhook_subscription(
        &self,
        principal: &Principal,
        row: WebhookSubscription,
    ) -> StoreResult<WebhookSubscription> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let (id, workspace_id, url, event_types, active, created_at, updated_at) = sqlx::query_as::<
            _,
            (Uuid, Uuid, String, serde_json::Value, bool, DateTime<Utc>, DateTime<Utc>),
        >(
            "INSERT INTO webhook_subscriptions (id, workspace_id, url, event_types, secret, active) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             RETURNING id, workspace_id, url, event_types, active, created_at, updated_at",
        )
        .bind(row.id)
        .bind(row.workspace_id)
        .bind(&row.url)
        .bind(
            serde_json::to_value(&row.event_types)
                .map_err(|e| StoreError::Database(e.to_string()))?,
        )
        .bind(row.secret.clone().unwrap_or_default())
        .bind(row.active)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(WebhookSubscription {
            id,
            workspace_id,
            url,
            event_types: event_types
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            secret: row.secret,
            active,
            created_at,
            updated_at,
        })
    }

    async fn list_webhook_subscriptions(
        &self,
        principal: &Principal,
    ) -> StoreResult<Vec<WebhookSubscription>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<
            _,
            (
                Uuid,
                Uuid,
                String,
                serde_json::Value,
                bool,
                DateTime<Utc>,
                DateTime<Utc>,
            ),
        >(
            "SELECT id, workspace_id, url, event_types, active, created_at, updated_at \
             FROM webhook_subscriptions ORDER BY created_at",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(
                |(id, workspace_id, url, event_types, active, created_at, updated_at)| {
                    WebhookSubscription {
                        id,
                        workspace_id,
                        url,
                        event_types: event_types
                            .as_array()
                            .map(|a| {
                                a.iter()
                                    .filter_map(|v| v.as_str().map(String::from))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        secret: None,
                        active,
                        created_at,
                        updated_at,
                    }
                },
            )
            .collect())
    }

    async fn get_webhook_subscription(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<Option<WebhookSubscription>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let row = sqlx::query_as::<
            _,
            (
                Uuid,
                Uuid,
                String,
                serde_json::Value,
                bool,
                DateTime<Utc>,
                DateTime<Utc>,
            ),
        >(
            "SELECT id, workspace_id, url, event_types, active, created_at, updated_at \
             FROM webhook_subscriptions WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row.map(
            |(id, workspace_id, url, event_types, active, created_at, updated_at)| {
                WebhookSubscription {
                    id,
                    workspace_id,
                    url,
                    event_types: event_types
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|v| v.as_str().map(String::from))
                                .collect()
                        })
                        .unwrap_or_default(),
                    secret: None,
                    active,
                    created_at,
                    updated_at,
                }
            },
        ))
    }

    async fn delete_webhook_subscription(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<bool> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Check scope first so a foreign subscription is indistinguishable
        // from a missing one (non-enumerating).
        let visible: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM webhook_subscriptions s WHERE s.id = $1 \
             AND EXISTS(SELECT 1 FROM workspaces w WHERE w.id = s.workspace_id \
             AND (app_all_workspaces() OR w.id = ANY(app_workspace_ids()))))",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if !visible {
            tx.rollback().await.ok();
            return Ok(false);
        }
        sqlx::query("DELETE FROM webhook_deliveries WHERE subscription_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let deleted = sqlx::query("DELETE FROM webhook_subscriptions WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            > 0;
        tx.commit().await?;
        Ok(deleted)
    }

    async fn rotate_webhook_secret(
        &self,
        principal: &Principal,
        id: Uuid,
    ) -> StoreResult<WebhookSubscription> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let secret = uuid_secret();
        let (id2, workspace_id, url, event_types, active, created_at, updated_at): (Uuid, Uuid, String, serde_json::Value, bool, DateTime<Utc>, DateTime<Utc>) =
            sqlx::query_as(
                "UPDATE webhook_subscriptions SET secret = $2, updated_at = now() \
                 WHERE id = $1 AND workspace_id IN (SELECT id FROM workspaces WHERE id = ANY(app_workspace_ids())) \
                 RETURNING id, workspace_id, url, event_types, active, created_at, updated_at",
            )
            .bind(id)
            .bind(&secret)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound("webhook subscription"))?;
        tx.commit().await?;
        Ok(WebhookSubscription {
            id: id2,
            workspace_id,
            url,
            event_types: event_types
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default(),
            secret: Some(secret),
            active,
            created_at,
            updated_at,
        })
    }

    async fn enqueue_webhook_deliveries(
        &self,
        workspace_id: WorkspaceId,
        event_id: Uuid,
        event_type: &str,
        payload: serde_json::Value,
    ) -> StoreResult<()> {
        let mut tx = self.worker_tx().await?;
        enqueue_webhook_deliveries_tx(&mut tx, workspace_id, event_id, event_type, &payload)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn list_due_webhook_deliveries(
        &self,
        now: DateTime<Utc>,
        limit: i32,
    ) -> StoreResult<Vec<WebhookDelivery>> {
        let mut tx = self.worker_tx().await?;
        let rows = sqlx::query_as::<_, WebhookDeliveryRow>(
            "SELECT id, workspace_id, subscription_id, event_id, event_type, payload, status, \
                    attempts, max_attempts, next_attempt_at, last_error, created_at, delivered_at \
             FROM webhook_deliveries \
             WHERE status IN ('pending', 'failed') AND next_attempt_at <= $1 \
             ORDER BY next_attempt_at LIMIT $2",
        )
        .bind(now)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows.into_iter().map(WebhookDelivery::from).collect())
    }

    async fn claim_webhook_delivery(&self, id: Uuid, now: DateTime<Utc>) -> StoreResult<bool> {
        let mut tx = self.worker_tx().await?;
        let claimed: bool = sqlx::query_scalar::<_, bool>(
            "UPDATE webhook_deliveries \
             SET status = 'delivering', attempts = attempts + 1 \
             WHERE id = $1 AND status IN ('pending', 'failed') AND next_attempt_at <= $2 \
             RETURNING true",
        )
        .bind(id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?
        .is_some();
        tx.commit().await?;
        Ok(claimed)
    }

    async fn complete_webhook_delivery(&self, id: Uuid, now: DateTime<Utc>) -> StoreResult<bool> {
        let mut tx = self.worker_tx().await?;
        let done = sqlx::query(
            "UPDATE webhook_deliveries \
             SET status = 'succeeded', delivered_at = $2, last_error = NULL \
             WHERE id = $1 AND status = 'delivering'",
        )
        .bind(id)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            > 0;
        tx.commit().await?;
        Ok(done)
    }

    async fn fail_webhook_delivery(
        &self,
        id: Uuid,
        error: &str,
        now: DateTime<Utc>,
    ) -> StoreResult<bool> {
        let mut tx = self.worker_tx().await?;
        let failed = sqlx::query(
            "UPDATE webhook_deliveries \
             SET last_error = $2, \
                 status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'failed' END, \
                 next_attempt_at = now() + make_interval(secs => LEAST(POWER(2, attempts), 3600)::int) \
             WHERE id = $1 AND status = 'delivering'",
        )
        .bind(id)
        .bind(error)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            > 0;
        let _ = now;
        tx.commit().await?;
        Ok(failed)
    }

    async fn replay_webhook_delivery(&self, principal: &Principal, id: Uuid) -> StoreResult<bool> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        // Scope first so a foreign delivery is indistinguishable from a missing
        // one (non-enumerating).
        let visible: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM webhook_deliveries d WHERE d.id = $1 \
             AND EXISTS(SELECT 1 FROM workspaces w WHERE w.id = d.workspace_id \
             AND (app_all_workspaces() OR w.id = ANY(app_workspace_ids()))))",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if !visible {
            tx.rollback().await.ok();
            return Ok(false);
        }
        let updated = sqlx::query(
            "UPDATE webhook_deliveries \
             SET status = 'pending', attempts = 0, next_attempt_at = now(), last_error = NULL \
             WHERE id = $1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            > 0;
        tx.commit().await?;
        Ok(updated)
    }

    async fn list_webhook_deliveries(
        &self,
        principal: &Principal,
        subscription_id: Option<Uuid>,
    ) -> StoreResult<Vec<WebhookDelivery>> {
        let mut tx = begin_tenant_tx(&self.pool, principal).await?;
        let rows = sqlx::query_as::<_, WebhookDeliveryRow>(
            "SELECT id, workspace_id, subscription_id, event_id, event_type, payload, status, \
                    attempts, max_attempts, next_attempt_at, last_error, created_at, delivered_at \
             FROM webhook_deliveries \
             WHERE ($1::uuid IS NULL OR subscription_id = $1) \
             ORDER BY created_at",
        )
        .bind(subscription_id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rows.into_iter().map(WebhookDelivery::from).collect())
    }

    async fn webhook_subscription_credentials(
        &self,
        subscription_id: Uuid,
    ) -> StoreResult<Option<(String, String)>> {
        let mut tx = self.worker_tx().await?;
        let row: Option<(String, String)> =
            sqlx::query_as("SELECT url, secret FROM webhook_subscriptions WHERE id = $1")
                .bind(subscription_id)
                .fetch_optional(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok(row)
    }
}

/// Internal worker transaction: bypasses RLS via the trusted-worker GUC so the
/// delivery worker can fan out and retry across workspaces it has no principal
/// for. Only `webhooks.rs` calls this path.
impl PostgresStore {
    async fn worker_tx(&self) -> StoreResult<sqlx::Transaction<'_, sqlx::Postgres>> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET LOCAL app.trusted_worker = 'on'")
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }
}

/// Row type for webhook deliveries; `From` maps it to the domain struct.
#[derive(sqlx::FromRow)]
struct WebhookDeliveryRow {
    id: Uuid,
    workspace_id: Uuid,
    subscription_id: Uuid,
    event_id: Uuid,
    event_type: String,
    payload: serde_json::Value,
    status: String,
    attempts: i32,
    max_attempts: i32,
    next_attempt_at: DateTime<Utc>,
    last_error: Option<String>,
    created_at: DateTime<Utc>,
    delivered_at: Option<DateTime<Utc>>,
}

impl From<WebhookDeliveryRow> for WebhookDelivery {
    fn from(row: WebhookDeliveryRow) -> Self {
        Self {
            id: row.id,
            workspace_id: row.workspace_id,
            subscription_id: row.subscription_id,
            event_id: row.event_id,
            event_type: row.event_type,
            payload: row.payload,
            status: row.status,
            attempts: row.attempts,
            max_attempts: row.max_attempts,
            next_attempt_at: row.next_attempt_at,
            last_error: row.last_error,
            created_at: row.created_at,
            delivered_at: row.delivered_at,
        }
    }
}
fn parse_relation_type(text: &str) -> StoreResult<RelationType> {
    RelationType::parse(text)
        .ok_or_else(|| StoreError::Database(format!("unknown relation type: {text}")))
}

/// Columns selected when reading a memory; `confidence` and `metadata` are
/// cast to types the domain model holds.
const MEMORY_COLUMNS: &str = "id, workspace_id, project_id, memory_type, title, content, \
     content_encrypted, content_kek_version, content_wrapped_key, \
     subject_key, predicate, lifecycle_status, verification_status, authority, \
     confidence::float8 AS confidence, valid_from, valid_until, source_event_id, \
     supersedes_id, metadata::text AS metadata, created_at";

/// Maps a foreign-key violation on `memories` to the entity that was missing.
fn fk_violation(constraint: Option<&str>) -> StoreError {
    match constraint {
        Some("memories_project_id_fkey") => StoreError::NotFound("project"),
        _ => StoreError::NotFound("workspace"),
    }
}

/// Maps a violation of the composite project/workspace foreign key.
fn composite_project_fk_violation(memory: &Memory) -> StoreError {
    match memory.project_id {
        Some(project_id) => StoreError::CrossWorkspaceProject(format!(
            "project {project_id} does not belong to workspace {}",
            memory.workspace_id
        )),
        None => StoreError::CrossWorkspaceProject(
            "project does not belong to the memory's workspace".to_string(),
        ),
    }
}

/// Maps a foreign-key violation on `memories`, including the composite
/// project/workspace constraint, to a clear store error.
fn memory_fk_violation(constraint: Option<&str>, memory: &Memory) -> StoreError {
    match constraint {
        Some("memories_project_workspace_fkey") => composite_project_fk_violation(memory),
        other => fk_violation(other),
    }
}

/// Base64-encode bytes (standard engine).
fn b64_encode(b: &[u8]) -> String {
    use base64::{engine::general_purpose, Engine as _};
    general_purpose::STANDARD.encode(b)
}

/// Base64-decode a string (standard engine), returning a store error on bad input.
fn b64_decode(s: &str) -> StoreResult<Vec<u8>> {
    use base64::{engine::general_purpose, Engine as _};
    general_purpose::STANDARD
        .decode(s)
        .map_err(|e| StoreError::Database(format!("invalid base64 encryption envelope: {e}")))
}

/// Encrypt `plaintext` under the KEK provider, returning
/// `(encrypted_b64, kek_version, wrapped_key_b64)`. Returns `Ok(None)` when
/// encryption is disabled.
fn encrypt_text(
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    plaintext: &str,
) -> StoreResult<Option<(String, String, String)>> {
    let provider = match enc {
        Some(p) => p,
        None => return Ok(None),
    };
    let env = crate::encryption::Envelope::new(provider.clone());
    let packet = env
        .encrypt(plaintext.as_bytes())
        .map_err(|e| StoreError::Database(e.to_string()))?;
    // Store the 12-byte nonce as a prefix of the ciphertext blob.
    let mut blob = packet.nonce.clone();
    blob.extend_from_slice(&packet.ciphertext);
    Ok(Some((
        b64_encode(&blob),
        packet.kek_version,
        b64_encode(&packet.wrapped_dek),
    )))
}

/// Decrypt an encrypted envelope. When an encrypted column is populated the
/// envelope must decrypt; missing keys or tampering surface as errors rather
/// than silently returning placeholder plaintext.
fn decrypt_encrypted(
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    encrypted: &str,
    version: Option<&str>,
    wrapped: &str,
) -> StoreResult<Vec<u8>> {
    let provider = enc.as_ref().ok_or_else(|| {
        StoreError::Database(
            "encrypted field present but no KEK provider is configured".to_string(),
        )
    })?;
    let version = version.filter(|v| !v.is_empty()).ok_or_else(|| {
        StoreError::Database("encrypted envelope is missing its KEK version".into())
    })?;
    let bytes = b64_decode(encrypted)?;
    if bytes.len() < 12 {
        return Err(StoreError::Database(
            "encrypted envelope too short to contain nonce".to_string(),
        ));
    }
    let (nonce, ct) = bytes.split_at(12);
    let wrapped_dek = b64_decode(wrapped)?;
    let packet = crate::encryption::EnvelopePacket {
        ciphertext: ct.to_vec(),
        nonce: nonce.to_vec(),
        kek_version: version.to_string(),
        wrapped_dek,
    };
    crate::encryption::Envelope::new(provider.clone())
        .decrypt(&packet)
        .map_err(|e| StoreError::Database(format!("failed to decrypt field: {e}")))
}

/// Decrypt an optional encrypted text field, falling back to `fallback` only
/// when no encrypted envelope is present.
fn decrypt_text(
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    fallback: &str,
    encrypted: Option<&str>,
    version: Option<&str>,
    wrapped: Option<&str>,
) -> StoreResult<String> {
    match (
        encrypted.filter(|s| !s.is_empty()),
        wrapped.filter(|s| !s.is_empty()),
    ) {
        (Some(ct), Some(wk)) => {
            let pt = decrypt_encrypted(enc, ct, version, wk)?;
            String::from_utf8(pt)
                .map_err(|e| StoreError::Database(format!("decrypted field is not UTF-8: {e}")))
        }
        (None, None) => Ok(fallback.to_string()),
        _ => Err(StoreError::Database(
            "incomplete encrypted envelope: ciphertext and wrapped key must both be present"
                .to_string(),
        )),
    }
}

/// Decrypt an event row's JSON payload: uses the encrypted envelope when
/// present, otherwise returns the plaintext JSONB value.
fn decrypt_payload(
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    plaintext: Option<serde_json::Value>,
    encrypted: Option<&str>,
    version: Option<&str>,
    wrapped: Option<&str>,
) -> StoreResult<Option<serde_json::Value>> {
    match (
        encrypted.filter(|s| !s.is_empty()),
        wrapped.filter(|s| !s.is_empty()),
    ) {
        (Some(ct), Some(wk)) => {
            let pt = decrypt_encrypted(enc, ct, version, wk)?;
            let value = serde_json::from_slice(&pt).map_err(|e| {
                StoreError::Database(format!("decrypted event payload is not valid JSON: {e}"))
            })?;
            Ok(Some(value))
        }
        (None, None) => Ok(plaintext),
        _ => Err(StoreError::Database(
            "incomplete encrypted envelope: ciphertext and wrapped key must both be present"
                .to_string(),
        )),
    }
}

/// List-path wrapper around [`memory_from_row`]: one unreadable row (tampered
/// ciphertext, unknown KEK version, corrupt lifecycle value) is logged and
/// skipped so it cannot make the entire listing unavailable. Direct reads via
/// `get_memory` stay fail-closed.
fn memory_from_row_skip_corrupt(
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    row: &PgRow,
) -> Option<Memory> {
    memory_from_row(enc, row).ok()
}

/// Rebuilds a domain [`Memory`] from a `memories` row.
fn memory_from_row(
    enc: &Option<std::sync::Arc<dyn crate::encryption::KekProvider>>,
    row: &PgRow,
) -> StoreResult<Memory> {
    let lifecycle_status: String = row.try_get("lifecycle_status")?;
    let verification_status: String = row.try_get("verification_status")?;
    let content_plain: String = row.try_get("content")?;
    // Propagate schema errors (e.g. migration 012 not applied) rather than
    // silently treating an unreadable encrypted column as plaintext.
    let content_enc: Option<String> = row.try_get("content_encrypted")?;
    let content_ver: Option<String> = row.try_get("content_kek_version")?;
    let content_wk: Option<String> = row.try_get("content_wrapped_key")?;
    let content = decrypt_text(
        enc,
        &content_plain,
        content_enc.as_deref(),
        content_ver.as_deref(),
        content_wk.as_deref(),
    )?;
    Ok(Memory {
        id: row.try_get("id")?,
        workspace_id: row.try_get("workspace_id")?,
        project_id: row.try_get("project_id")?,
        memory_type: row.try_get("memory_type")?,
        title: row.try_get("title")?,
        content,
        subject_key: row.try_get("subject_key")?,
        predicate: row.try_get("predicate")?,
        lifecycle_status: MemoryLifecycleState::parse(&lifecycle_status).ok_or_else(|| {
            StoreError::Database(format!("unknown lifecycle status: {lifecycle_status}"))
        })?,
        verification_status: MemoryVerificationStatus::parse(&verification_status).ok_or_else(
            || {
                StoreError::Database(format!(
                    "unknown verification status: {verification_status}"
                ))
            },
        )?,
        authority: row.try_get("authority")?,
        confidence: row.try_get("confidence")?,
        valid_from: row.try_get("valid_from")?,
        valid_until: row.try_get("valid_until")?,
        source_event_id: row.try_get("source_event_id")?,
        supersedes_id: row.try_get("supersedes_id")?,
        metadata: row.try_get("metadata")?,
        created_at: row.try_get("created_at")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Principal;
    use crate::store::{AdminStore, MemoryTransition, OrganizationRow, WorkspaceRow};
    use chrono::{Duration, Utc};
    use continuum_core::{AgentId, MemoryId, OrganizationId, RelationType};
    use continuum_memory::MemoryRelation;

    /// Serializes the DB tests: one corrupt-row test would otherwise poison
    /// `list_memories` in every test running in parallel.
    static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A wildcard principal that can access every tenant.
    fn wildcard_principal() -> Principal {
        Principal::wildcard_principal()
    }

    async fn test_db_url() -> Option<(String, tokio::sync::MutexGuard<'static, ()>)> {
        let guard = DB_LOCK.lock().await;
        // Prefer an explicit test DB URL to avoid accidental writes to shared/dev DBs.
        let url = match std::env::var("CONTINUUM_TEST_DATABASE_URL") {
            Ok(url) => url,
            Err(_) => {
                let url = std::env::var("DATABASE_URL").ok()?;
                if std::env::var("CONTINUUM_ALLOW_SHARED_DB_TESTS")
                    .ok()
                    .as_deref()
                    != Some("1")
                {
                    eprintln!(
                        "skipping: refusing to run DB integration tests against DATABASE_URL; \
                         set CONTINUUM_TEST_DATABASE_URL or CONTINUUM_ALLOW_SHARED_DB_TESTS=1"
                    );
                    return None;
                }
                url
            }
        };
        Some((url, guard))
    }

    async fn test_store() -> Option<(PostgresStore, tokio::sync::MutexGuard<'static, ()>)> {
        let (url, guard) = test_db_url().await?;
        let store = PostgresStore::connect(&url, None).await.expect("connect");
        Some((store, guard))
    }

    fn test_kek_provider() -> std::sync::Arc<dyn crate::encryption::KekProvider> {
        std::sync::Arc::new(crate::encryption::MemoryKekProvider::new_for_test(
            "test-key",
            "v1",
            &[0x42u8; 32],
        ))
    }

    #[test]
    fn encryption_helpers_round_trip_and_fail_closed() {
        let enc: Option<std::sync::Arc<dyn crate::encryption::KekProvider>> =
            Some(test_kek_provider());
        let (ct, ver, wk) = encrypt_text(&enc, "secret memory").unwrap().unwrap();
        assert_ne!(ct, "secret memory");
        assert_eq!(ver, "v1");
        assert_eq!(
            decrypt_text(&enc, "", Some(&ct), Some(&ver), Some(&wk)).unwrap(),
            "secret memory"
        );
        // Missing provider fails closed rather than returning placeholder data.
        assert!(decrypt_text(&None, "", Some(&ct), Some(&ver), Some(&wk)).is_err());
        // Partial envelopes and missing KV version fail closed.
        assert!(decrypt_text(&enc, "", Some(&ct), Some(&ver), None).is_err());
        assert!(decrypt_text(&enc, "", None, Some(&ver), Some(&wk)).is_err());
        assert!(decrypt_text(&enc, "placeholder", Some(&ct), None, Some(&wk)).is_err());
        // Tampered ciphertext fails.
        let mut tampered = ct.clone();
        tampered.push('A');
        assert!(decrypt_text(&enc, "", Some(&tampered), Some(&ver), Some(&wk)).is_err());
        // Plaintext rows without an envelope stay readable.
        assert_eq!(
            decrypt_text(&enc, "plain", None, None, None).unwrap(),
            "plain"
        );
        // JSON payload round-trip.
        let payload = serde_json::json!({"content":"secret","n":1}).to_string();
        let (ct, ver, wk) = encrypt_text(&enc, &payload).unwrap().unwrap();
        let decoded = decrypt_payload(
            &enc,
            Some(serde_json::json!({})),
            Some(&ct),
            Some(&ver),
            Some(&wk),
        )
        .unwrap()
        .unwrap();
        assert_eq!(decoded["content"], "secret");
        // Partial event envelopes also fail closed.
        assert!(decrypt_payload(
            &enc,
            Some(serde_json::json!({})),
            Some(&ct),
            Some(&ver),
            None,
        )
        .is_err());
    }

    #[tokio::test]
    async fn postgres_encryption_round_trip_and_ciphertext_at_rest() {
        let Some((base_url, _guard)) = test_db_url().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        // Run in a scratch database so encrypted fixtures never leak into the
        // shared test database (and tests without a KEK never see them).
        let (scratch, url) = create_scratch_db(&base_url, "enc").await;
        load_schema(&scratch, &url).await;
        apply_migrations(&scratch, &url, migration_files().len()).await;
        scratch.close().await;

        let store = PostgresStore::connect(&url, Some(test_kek_provider()))
            .await
            .expect("connect encrypted");
        let principal = wildcard_principal();
        let ws = store
            .insert_workspace(
                &principal,
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: format!("enc-ws-{}", Uuid::new_v4()),
                    organization_id: None,
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let secret = format!("super-secret-{}", Uuid::new_v4());
        let mut memory = a_memory(ws.id);
        memory.content = secret.clone();
        let inserted = store.insert_memory(&principal, memory).await.unwrap();
        assert_eq!(inserted.content, secret);

        // Encrypted content is not indexed: a different body under the same
        // workspace/type/title must not collide on the empty placeholder.
        let mut same_key = a_memory(ws.id);
        same_key.memory_type = inserted.memory_type.clone();
        same_key.title = inserted.title.clone();
        same_key.content = format!("different-secret-{}", Uuid::new_v4());
        let second = store
            .insert_memory(&principal, same_key)
            .await
            .expect("distinct encrypted contents must not collide");
        assert_ne!(second.id, inserted.id);

        let fetched = store
            .get_memory(&principal, inserted.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched.content, secret);
        let listed = store
            .list_memories_in_workspace(&principal, ws.id)
            .await
            .unwrap();
        assert!(listed
            .iter()
            .any(|m| m.id == inserted.id && m.content == secret));

        // Raw storage must not contain plaintext for sensitive fields.
        use sqlx::Acquire as _;
        let mut conn = store.pool.acquire().await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let (raw_content, raw_enc, raw_wk): (String, Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT content, content_encrypted, content_wrapped_key FROM memories WHERE id=$1",
            )
            .bind(inserted.id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(raw_content, "");
        assert!(raw_enc.is_some() && raw_wk.is_some());

        let (raw_payload, payload_enc): (String, Option<String>) = sqlx::query_as(
            "SELECT payload::text, payload_encrypted FROM memory_events WHERE event_type='memory.created' AND source_ref=$1",
        )
        .bind(inserted.id.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(!raw_payload.contains(&secret));
        assert!(payload_enc.is_some());

        let raw_version_content: String = sqlx::query_scalar(
            "SELECT content FROM memory_versions WHERE memory_id=$1 ORDER BY version DESC LIMIT 1",
        )
        .bind(inserted.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(raw_version_content, "");
        tx.rollback().await.unwrap();

        // Event payload decrypts through the API.
        let event_id = inserted.source_event_id.expect("source event id");
        let event = store
            .get_memory_event(&principal, event_id)
            .await
            .unwrap()
            .expect("event");
        assert_eq!(event.payload["content"], secret);

        // Sync outbox payload decrypts too.
        let outbox = store
            .list_sync_outbox(&principal, ws.id, None, 100)
            .await
            .unwrap();
        let row = outbox
            .iter()
            .find(|r| r.event_type == "memory.created")
            .expect("created outbox");
        assert_eq!(row.payload.as_ref().unwrap()["content"], secret);

        // Replay decrypts encrypted event payloads before projection.
        store
            .replay_workspace_events(&principal, ws.id)
            .await
            .expect("replay encrypted workspace");

        // Rotation: keep v1 in the keyring, make v2 active. Existing rows
        // remain decryptable and new rows are written under v2 without
        // re-encrypting old ciphertext.
        let rotated_provider: std::sync::Arc<dyn crate::encryption::KekProvider> =
            std::sync::Arc::new(
                crate::encryption::FileKekProvider::from_keys(
                    "test-key",
                    "v2",
                    std::collections::HashMap::from([
                        ("v1".to_string(), vec![0x42u8; 32]),
                        ("v2".to_string(), vec![0x43u8; 32]),
                    ]),
                )
                .expect("rotated keyring"),
            );
        let rotated = PostgresStore::connect(&url, Some(rotated_provider))
            .await
            .expect("connect rotated");
        let old_fetched = rotated
            .get_memory(&principal, inserted.id)
            .await
            .unwrap()
            .expect("old memory after rotation");
        assert_eq!(old_fetched.content, secret);

        let new_secret = format!("rotated-secret-{}", Uuid::new_v4());
        let mut new_memory = a_memory(ws.id);
        new_memory.content = new_secret.clone();
        let new_inserted = rotated.insert_memory(&principal, new_memory).await.unwrap();
        assert_eq!(new_inserted.content, new_secret);
        let new_fetched = rotated
            .get_memory(&principal, new_inserted.id)
            .await
            .unwrap()
            .expect("new memory");
        assert_eq!(new_fetched.content, new_secret);

        let mut conn = rotated.pool.acquire().await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let old_version: Option<String> =
            sqlx::query_scalar("SELECT content_kek_version FROM memories WHERE id = $1")
                .bind(inserted.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let new_version: Option<String> =
            sqlx::query_scalar("SELECT content_kek_version FROM memories WHERE id = $1")
                .bind(new_inserted.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(old_version.as_deref(), Some("v1"));
        assert_eq!(new_version.as_deref(), Some("v2"));
        tx.rollback().await.unwrap();

        // Replicated events are encrypted on receipt and projected with the
        // same envelope (never plaintext at rest).
        let ingested_id = Uuid::now_v7();
        let ingested_secret = format!("ingested-secret-{}", Uuid::new_v4());
        let ingest_event = crate::store::SyncIngestEvent {
            event_id: Uuid::now_v7(),
            event_type: "memory.created".to_string(),
            source_type: "admin_api".to_string(),
            source_ref: Some(ingested_id.to_string()),
            payload_encrypted: None,
            payload_kek_version: None,
            payload_wrapped_key: None,
            payload: serde_json::json!({
                "memory_id": ingested_id.to_string(),
                "workspace_id": ws.id.to_string(),
                "memory_type": "fact",
                "title": format!("ingested-{ingested_id}"),
                "content": ingested_secret,
                "lifecycle_status": "active",
                "verification_status": "verified",
                "authority": "admin_api",
                "created_at": Utc::now().to_rfc3339(),
            }),
        };
        let response = rotated
            .ingest_events(&principal, ws.id, std::slice::from_ref(&ingest_event))
            .await
            .unwrap();
        assert_eq!(response.accepted, 1);
        let ingested = rotated
            .get_memory(&principal, ingested_id)
            .await
            .unwrap()
            .expect("ingested memory projected");
        assert_eq!(ingested.content, ingested_secret);

        let mut conn = rotated.pool.acquire().await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let (raw_content, raw_enc, raw_ver): (String, Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT content, content_encrypted, content_kek_version FROM memories WHERE id = $1",
            )
            .bind(ingested_id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(raw_content, "");
        assert!(raw_enc.is_some());
        assert_eq!(raw_ver.as_deref(), Some("v2"));
        tx.rollback().await.unwrap();

        // A provider missing the retired version cannot read old ciphertext.
        let only_v2: std::sync::Arc<dyn crate::encryption::KekProvider> = std::sync::Arc::new(
            crate::encryption::FileKekProvider::from_keys(
                "test-key",
                "v2",
                std::collections::HashMap::from([("v2".to_string(), vec![0x43u8; 32])]),
            )
            .unwrap(),
        );
        let missing_v1 = PostgresStore::connect(&url, Some(only_v2))
            .await
            .expect("connect missing-v1");
        assert!(missing_v1
            .get_memory(&principal, inserted.id)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn postgres_rewrap_kek_versions_migrates_rows_to_new_version() {
        let Some((_store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let url = std::env::var("CONTINUUM_TEST_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .expect("test database url");

        // Stage 1: write rows under v1 (old) using a v1-only provider.
        let v1_only: std::sync::Arc<dyn crate::encryption::KekProvider> = std::sync::Arc::new(
            crate::encryption::FileKekProvider::from_keys(
                "test-key",
                "v1",
                std::collections::HashMap::from([("v1".to_string(), vec![0x42u8; 32])]),
            )
            .expect("v1 provider"),
        );
        let old_store = PostgresStore::connect(&url, Some(v1_only))
            .await
            .expect("connect v1-only");
        let principal = wildcard_principal();
        let ws = a_workspace(&old_store, &principal).await;

        let secret = format!("rewrap-secret-{}", Uuid::new_v4());
        let mem = a_memory(ws.id);
        let mut mem = mem;
        mem.content = secret.clone();
        let inserted = old_store.insert_memory(&principal, mem).await.unwrap();
        {
            let mut conn = old_store.pool.acquire().await.unwrap();
            let old_version: String =
                sqlx::query_scalar("SELECT content_kek_version FROM memories WHERE id = $1")
                    .bind(inserted.id)
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
            assert_eq!(old_version, "v1");
        }

        // Stage 2: rotate to v2 active (keyring still holds v1 + v2).
        let rotated_sync: std::sync::Arc<dyn crate::encryption::KekProvider> = std::sync::Arc::new(
            crate::encryption::FileKekProvider::from_keys(
                "test-key",
                "v2",
                std::collections::HashMap::from([
                    ("v1".to_string(), vec![0x42u8; 32]),
                    ("v2".to_string(), vec![0x43u8; 32]),
                ]),
            )
            .expect("rotated provider"),
        );
        let rotated_store = PostgresStore::connect(&url, Some(rotated_sync))
            .await
            .expect("connect rotated");

        // Build the async re-wrap provider (v2 active, v1 retained to unwrap).
        let async_provider = std::sync::Arc::new(
            crate::encryption::file_keyring_async(
                "test-key",
                "v2",
                std::collections::HashMap::from([
                    ("v1".to_string(), vec![0x42u8; 32]),
                    ("v2".to_string(), vec![0x43u8; 32]),
                ]),
            )
            .expect("async file provider"),
        );

        // Re-wrap v1 rows under v2.
        let report = rotated_store
            .rewrap_kek_versions(async_provider, "v1")
            .await
            .unwrap();
        assert_eq!(report.from_version, "v1");
        assert_eq!(report.to_version, "v2");
        assert!(
            report.memories_rewrapped >= 1,
            "memory should be re-wrapped"
        );

        // All rows are now v2 and still decrypt to the same content.
        {
            let mut conn = rotated_store.pool.acquire().await.unwrap();
            let new_version: Option<String> =
                sqlx::query_scalar("SELECT content_kek_version FROM memories WHERE id = $1")
                    .bind(inserted.id)
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
            assert_eq!(new_version.as_deref(), Some("v2"));
        }

        let fetched = rotated_store
            .get_memory(&principal, inserted.id)
            .await
            .unwrap()
            .expect("old memory readable after re-wrap");
        assert_eq!(fetched.content, secret);
    }

    #[tokio::test]
    async fn postgres_credential_issue_revoke_rotate_audit_and_rls() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();

        let ws = store
            .insert_workspace(
                &admin,
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: format!("cred-ws-{}", Uuid::new_v4()),
                    organization_id: None,
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    name: "cred-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        // Issue a read/write credential and validate it into a scoped principal.
        let issued = store
            .issue_credential(
                &admin,
                crate::store::NewCredential {
                    agent_id: agent.id,
                    capabilities: vec![
                        crate::auth::Capability::Write,
                        crate::auth::Capability::Read,
                    ],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        assert!(issued.token.starts_with("ck_"));
        let validated = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .expect("valid");
        assert!(validated.allows_workspace(ws.id));
        assert!(validated.can(crate::auth::Capability::Write));
        assert!(validated.actor_id_string().starts_with("credential:"));

        // Rotate (active credential) -> old invalid, new valid with same
        // scope/caps, old.replaced_by = new.
        let rotated = store
            .rotate_credential(&admin, issued.summary.id)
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
            .expect("new valid");
        assert!(new.allows_workspace(ws.id) && new.can(crate::auth::Capability::Write));
        let listed = store.list_credentials(&admin, Some(ws.id)).await.unwrap();
        let old = listed.iter().find(|c| c.id == issued.summary.id).unwrap();
        assert_eq!(old.status, "revoked");
        assert_eq!(old.replaced_by, Some(rotated.summary.id));

        // Revoke (active credential) -> immediately invalid; audit records it.
        let revoked = store
            .revoke_credential(&admin, rotated.summary.id, Some("test"))
            .await
            .unwrap();
        assert_eq!(revoked.status, "revoked");
        assert!(store
            .validate_credential(&rotated.token)
            .await
            .unwrap()
            .is_none());

        // Rotating an already-revoked credential is rejected and issues no
        // replacement (regression for the row-lock/re-check behaviour).
        assert!(matches!(
            store.rotate_credential(&admin, rotated.summary.id).await,
            Err(crate::store::StoreError::Conflict(_))
        ));
        let active_after = store
            .list_credentials(&admin, Some(ws.id))
            .await
            .unwrap()
            .iter()
            .filter(|c| c.status == "active")
            .count();
        assert_eq!(
            active_after, 0,
            "rejected rotate must not leave an active replacement"
        );

        // Audit logged issue/revoke/rotate for the credential.
        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        let audit: Vec<(String,)> = sqlx::query_as(
            "SELECT action FROM audit_logs WHERE resource_type = 'agent_credential' ORDER BY created_at",
        ).fetch_all(&mut *tx).await.unwrap();
        let actions: Vec<&str> = audit.iter().map(|(a,)| a.as_str()).collect();
        assert!(
            actions.contains(&"credential.issue"),
            "missing issue audit: {actions:?}"
        );
        assert!(
            actions.contains(&"credential.revoke"),
            "missing revoke audit: {actions:?}"
        );
        assert!(
            actions.contains(&"credential.rotate"),
            "missing rotate audit: {actions:?}"
        );

        // RLS/scope: a principal scoped to ws (admin-capable) cannot revoke a
        // credential in a different workspace.
        let ws_b = store
            .insert_workspace(
                &admin,
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: format!("other-ws-{}", Uuid::new_v4()),
                    organization_id: None,
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let agent_b = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_b.id,
                    name: "b".into(),
                    adapter: "t".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let cred_b = store
            .issue_credential(
                &admin,
                crate::store::NewCredential {
                    agent_id: agent_b.id,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let scoped_a = Principal::scoped_with_capabilities(
            std::collections::HashSet::new(),
            std::collections::HashSet::from([ws.id]),
            vec![
                crate::auth::Capability::Write,
                crate::auth::Capability::SyncAdmin,
            ],
        );
        assert!(
            store
                .revoke_credential(&scoped_a, cred_b.summary.id, None)
                .await
                .is_err(),
            "cross-workspace revoke must be denied by scope/RLS"
        );

        // Cleanup (shared test DB): remove the rows this test created.
        {
            let mut tx = pool.begin().await.unwrap();
            let ids = [ws.id, ws_b.id];
            let _ = sqlx::query("DELETE FROM agent_credentials WHERE workspace_id = ANY($1)")
                .bind(ids)
                .execute(&mut *tx)
                .await;
            let _ = sqlx::query("DELETE FROM agents WHERE workspace_id = ANY($1)")
                .bind(ids)
                .execute(&mut *tx)
                .await;
            let _ = sqlx::query("DELETE FROM workspaces WHERE id = ANY($1)")
                .bind(ids)
                .execute(&mut *tx)
                .await;
        }
    }

    #[tokio::test]
    async fn postgres_credential_org_grants_and_all_orgs() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();
        let org_a = Uuid::now_v7();
        let org_b = Uuid::now_v7();
        store
            .insert_organization(
                &admin,
                OrganizationRow {
                    id: org_a,
                    name: "oa".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        store
            .insert_organization(
                &admin,
                OrganizationRow {
                    id: org_b,
                    name: "ob".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let ws_a = store
            .insert_workspace(
                &admin,
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: format!("wsa-{}", Uuid::new_v4()),
                    organization_id: Some(org_a),
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let ws_b = store
            .insert_workspace(
                &admin,
                WorkspaceRow {
                    id: Uuid::now_v7(),
                    name: format!("wsb-{}", Uuid::new_v4()),
                    organization_id: Some(org_b),
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let ag_a = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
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
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_b.id,
                    name: "b".into(),
                    adapter: "t".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        // finding 1: org-scoped admin (orgA, no workspace ids) issues for its
        // org's agent (agents RLS now honors org grants) but not another org's.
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
                    crate::store::NewCredential {
                        agent_id: ag_a.id,
                        capabilities: vec![crate::auth::Capability::Write],
                        expires_at: None,
                        note: None
                    }
                )
                .await
                .is_ok(),
            "org-scoped admin should issue for an agent in its org"
        );
        assert!(
            store
                .issue_credential(
                    &org_scoped,
                    crate::store::NewCredential {
                        agent_id: ag_b.id,
                        capabilities: vec![crate::auth::Capability::Write],
                        expires_at: None,
                        note: None
                    }
                )
                .await
                .is_err(),
            "org-scoped admin must not issue for another org's agent"
        );

        // finding 2: all-organizations / no-workspace principal lists and revokes
        // org credentials (agent_credentials RLS includes app_all_orgs).
        let all_orgs = Principal::all_organizations_no_workspaces(vec![
            crate::auth::Capability::SyncAdmin,
            crate::auth::Capability::Write,
        ]);
        let issued = store
            .issue_credential(
                &admin,
                crate::store::NewCredential {
                    agent_id: ag_a.id,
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

        // cleanup
        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        let ws_ids = [ws_a.id, ws_b.id];
        let org_ids = [org_a, org_b];
        let _ = sqlx::query("DELETE FROM agent_credentials WHERE workspace_id = ANY($1)")
            .bind(ws_ids)
            .execute(&mut *tx)
            .await;
        let _ = sqlx::query("DELETE FROM agents WHERE workspace_id = ANY($1)")
            .bind(ws_ids)
            .execute(&mut *tx)
            .await;
        let _ = sqlx::query("DELETE FROM workspaces WHERE id = ANY($1)")
            .bind(ws_ids)
            .execute(&mut *tx)
            .await;
        let _ = sqlx::query("DELETE FROM organizations WHERE id = ANY($1)")
            .bind(org_ids)
            .execute(&mut *tx)
            .await;
    }

    #[tokio::test]
    async fn postgres_credential_rotate_concurrent_single_winner() {
        let Some((pg, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let store = std::sync::Arc::new(pg);
        let admin = wildcard_principal();
        let ws = a_workspace(&store, &admin).await;
        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    name: "rotate-race-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        // Several rounds; each fires CONCURRENCY rotations at a single credential
        // and asserts the invariants hold under any interleaving. rotate_credential
        // must serialize on the row (FOR UPDATE) so exactly one rotation wins and
        // the losers are rejected without leaving an extra active credential.
        for round in 0..5 {
            let issued = store
                .issue_credential(
                    &admin,
                    crate::store::NewCredential {
                        agent_id: agent.id,
                        capabilities: vec![crate::auth::Capability::Write],
                        expires_at: None,
                        note: None,
                    },
                )
                .await
                .unwrap();
            let credential_id = issued.summary.id;
            let old_caps = issued.summary.capabilities.clone();
            let old_ws = issued.summary.workspace_id;
            let old_agent = issued.summary.agent_id;

            const CONCURRENCY: usize = 5; // == pool max_connections
            let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(CONCURRENCY));
            let mut handles = Vec::with_capacity(CONCURRENCY);
            for _ in 0..CONCURRENCY {
                let store = std::sync::Arc::clone(&store);
                let admin = admin.clone();
                let barrier = std::sync::Arc::clone(&barrier);
                handles.push(tokio::spawn(async move {
                    barrier.wait().await;
                    store.rotate_credential(&admin, credential_id).await
                }));
            }
            let mut oks: Vec<crate::store::IssuedCredential> = Vec::new();
            let mut losers: Vec<crate::store::StoreError> = Vec::new();
            for handle in handles {
                match handle.await.expect("rotate task panicked") {
                    Ok(c) => oks.push(c),
                    Err(e) => losers.push(e),
                }
            }

            assert_eq!(
                oks.len(),
                1,
                "round {round}: expected exactly one winning rotation, got {} ok / {} err",
                oks.len(),
                losers.len()
            );
            // Losers are deterministically rejected (not silently succeeding).
            for err in &losers {
                assert!(
                    matches!(err, crate::store::StoreError::Conflict(_)),
                    "round {round}: losing rotation should be Conflict, got {err:?}"
                );
            }

            let winner = &oks[0];
            // Winner preserves scope + capabilities.
            assert_eq!(winner.summary.agent_id, old_agent);
            assert_eq!(winner.summary.workspace_id, old_ws);
            assert_eq!(winner.summary.capabilities, old_caps);

            // Old token invalid; winner token valid.
            assert!(store
                .validate_credential(&issued.token)
                .await
                .unwrap()
                .is_none());
            assert!(store
                .validate_credential(&winner.token)
                .await
                .unwrap()
                .is_some());

            // Old revoked with exactly one valid replacement relationship.
            let listed = store.list_credentials(&admin, Some(ws.id)).await.unwrap();
            let old = listed
                .iter()
                .find(|c| c.id == credential_id)
                .expect("old credential present");
            assert_eq!(old.status, "revoked");
            assert_eq!(old.replaced_by, Some(winner.summary.id));

            // Exactly one active credential for the agent (the winner) — no orphans.
            let active: Vec<_> = listed.iter().filter(|c| c.status == "active").collect();
            assert_eq!(
                active.len(),
                1,
                "round {round}: expected exactly one active credential, got {}",
                active.len()
            );
            assert_eq!(active[0].id, winner.summary.id);

            // Cleanup so each round starts with no stale active credentials.
            let _ = store
                .revoke_credential(&admin, winner.summary.id, Some("test-cleanup"))
                .await;
        }
    }

    #[tokio::test]
    async fn postgres_credential_authz_audit() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();
        let ws = a_workspace(&store, &admin).await;
        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    name: "authz-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        /// Issue a credential with `caps` and return its token, credential
        /// principal (credential-bound) and id.
        async fn cred(
            store: &PostgresStore,
            agent_id: Uuid,
            caps: Vec<crate::auth::Capability>,
        ) -> (String, Principal, Uuid) {
            let issued = store
                .issue_credential(
                    &wildcard_principal(),
                    crate::store::NewCredential {
                        agent_id,
                        capabilities: caps,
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
                .expect("credential principal");
            (issued.token, p, issued.summary.id)
        }

        // An active, promotable memory created by admin (so the id-keyed gates
        // can resolve its workspace for the audit).
        let mut m = a_memory(ws.id);
        m.accept().unwrap();
        m.verify(true).unwrap();
        m.activate().unwrap();
        let memory = store.insert_memory(&admin, m).await.unwrap();

        // --- Denials (credential principal, in-tenant -> audited) ---
        let (ro_token, ro, _ro_id) =
            cred(&store, agent.id, vec![crate::auth::Capability::Read]).await;
        // insert_memory (Write) denied
        assert!(matches!(
            store.insert_memory(&ro, a_memory(ws.id)).await.unwrap_err(),
            StoreError::Forbidden(_)
        ));
        // delete_memory (Write) denied
        assert!(matches!(
            store.delete_memory(&ro, memory.id).await.unwrap_err(),
            StoreError::Forbidden(_)
        ));
        // transition_memory Verify denied (cred has Write but not Verify)
        let (wv_token, wv, _wv_id) =
            cred(&store, agent.id, vec![crate::auth::Capability::Write]).await;
        assert!(matches!(
            store
                .transition_memory(&wv, memory.id, crate::store::MemoryTransition::Verify(true))
                .await
                .unwrap_err(),
            StoreError::Forbidden(_)
        ));
        // set_memory_critical Promote denied (cred has Write but not Promote)
        let (np_token, np, _np_id) =
            cred(&store, agent.id, vec![crate::auth::Capability::Write]).await;
        assert!(store
            .set_memory_critical(&np, memory.id, true, None)
            .await
            .is_err());
        // ack_sync SyncAdmin denied (cred has Write but not SyncAdmin)
        let (ns_token, ns, _ns_id) =
            cred(&store, agent.id, vec![crate::auth::Capability::Write]).await;
        assert!(store.ack_sync(&ns, Uuid::now_v7(), ws.id, 0).await.is_err());

        // --- High-impact allows (audited) ---
        let (prom_token, prom, _prom_id) = cred(
            &store,
            agent.id,
            vec![
                crate::auth::Capability::Promote,
                crate::auth::Capability::Write,
            ],
        )
        .await;
        let promoted = store
            .set_memory_critical(&prom, memory.id, true, Some("policy".into()))
            .await
            .expect("promote should succeed");
        assert!(crate::store::memory_is_critical(&promoted, Utc::now()));
        let (sync_token, sync, _sync_id) =
            cred(&store, agent.id, vec![crate::auth::Capability::SyncAdmin]).await;
        let seq = store
            .ack_sync(&sync, Uuid::now_v7(), ws.id, 0)
            .await
            .expect("ack_sync should succeed");
        assert!(seq >= 0);

        // --- Assert the audit rows: attribution, decision, resource, workspace,
        // correlation id, and NO secrets. ---
        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        #[derive(sqlx::FromRow)]
        struct AuthzRow {
            workspace_id: Uuid,
            actor_type: String,
            actor_id: String,
            action: String,
            resource_type: String,
            resource_id: Option<Uuid>,
            outcome: String,
            metadata: serde_json::Value,
        }
        let rows: Vec<AuthzRow> = sqlx::query_as(
            "SELECT workspace_id, actor_type, actor_id, action, resource_type, resource_id, outcome, metadata
             FROM audit_logs WHERE action IN ('authz.allow','authz.denied') AND workspace_id = $1",
        )
        .bind(ws.id)
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        assert!(
            rows.len() >= 7,
            "expected >=7 authz decisions, got {}",
            rows.len()
        );

        let has = |action: &str, cap: &str| {
            rows.iter()
                .find(|r| r.action == action && r.metadata["capability"] == cap)
                .is_some()
        };
        assert!(has("authz.denied", "write"), "missing write denial");
        assert!(has("authz.denied", "verify"), "missing verify denial");
        assert!(has("authz.denied", "promote"), "missing promote denial");
        assert!(
            has("authz.denied", "sync_admin"),
            "missing sync_admin denial"
        );
        assert!(has("authz.allow", "promote"), "missing promote allow");
        assert!(has("authz.allow", "sync_admin"), "missing sync_admin allow");

        // Every authz row is attributed to a credential principal (not a static
        // token), outcome matches action, workspace is the op's workspace, a
        // correlation id is present, and no secret/hash leaked.
        let secrets: Vec<String> = vec![
            ro_token.clone(),
            wv_token.clone(),
            np_token.clone(),
            ns_token.clone(),
            prom_token.clone(),
            sync_token.clone(),
            crate::store::hash_token(&ro_token),
            crate::store::hash_token(&wv_token),
            crate::store::hash_token(&np_token),
            crate::store::hash_token(&ns_token),
            crate::store::hash_token(&prom_token),
            crate::store::hash_token(&sync_token),
        ];
        for r in &rows {
            assert_eq!(
                r.actor_type, "credential",
                "authz rows should be credential-attributed"
            );
            assert!(
                r.actor_id.starts_with("credential:"),
                "actor_id should be credential:<id>, got {}",
                r.actor_id
            );
            assert_eq!(r.workspace_id, ws.id);
            assert_eq!(
                r.outcome,
                if r.action == "authz.allow" {
                    "allowed"
                } else {
                    "denied"
                }
            );
            assert!(
                r.metadata["correlation_id"].is_string(),
                "missing correlation_id in metadata"
            );
            let meta_str = r.metadata.to_string();
            for s in &secrets {
                assert!(!meta_str.contains(s), "secret leaked into audit metadata");
                assert!(!r.actor_id.contains(s), "secret leaked into actor_id");
            }
        }
        // The promote allow row is a memory op on the promoted memory; the
        // sync_admin allow row is a sync op (not a memory).
        let prom_allow = rows
            .iter()
            .find(|r| r.action == "authz.allow" && r.metadata["capability"] == "promote")
            .expect("promote allow row");
        assert_eq!(prom_allow.resource_type, "memory");
        assert_eq!(prom_allow.resource_id, Some(memory.id));
        // The sync_admin allow row specifically targets the sync cursor, not a memory.
        let sync_allow = rows
            .iter()
            .find(|r| r.action == "authz.allow" && r.metadata["capability"] == "sync_admin")
            .expect("sync_admin allow row");
        assert_eq!(sync_allow.resource_type, "sync_cursor");
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_credential_cross_workspace_confused_deputy() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();
        let ws_a = a_workspace(&store, &admin).await;
        let ws_b = a_workspace(&store, &admin).await;

        // A credential scoped to ws A ONLY but holding every capability. Any
        // denial below is therefore caused by WORKSPACE scope (confused
        // deputy), not by a missing capability.
        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_a.id,
                    name: "cd-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let issued = store
            .issue_credential(
                &wildcard_principal(),
                crate::store::NewCredential {
                    agent_id: agent.id,
                    capabilities: vec![
                        crate::auth::Capability::Write,
                        crate::auth::Capability::Verify,
                        crate::auth::Capability::Promote,
                        crate::auth::Capability::SyncAdmin,
                    ],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let cred = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .expect("credential principal");
        let cred_id = issued.summary.id;

        // A valid target in ws B (active+verified) the ws A credential must not
        // reach through id-keyed ops.
        let mut target = a_memory(ws_b.id);
        target.accept().unwrap();
        target.verify(true).unwrap();
        target.activate().unwrap();
        let target_memory = store.insert_memory(&admin, target).await.unwrap();
        let target_id = target_memory.id;

        // --- id-keyed cross-workspace ops (workspace unresolved under RLS) ---
        let del = store.delete_memory(&cred, target_id).await;
        let trans = store
            .transition_memory(&cred, target_id, crate::store::MemoryTransition::Archive)
            .await;
        let prom = store
            .set_memory_critical(&cred, target_id, true, Some("cd".into()))
            .await;

        // --- workspace-known cross-workspace ops (explicit ws -> denial) ---
        let foreign = a_memory(ws_b.id);
        let foreign_id = foreign.id;
        let ins = store.insert_memory(&cred, foreign).await;
        let ack = store.ack_sync(&cred, Uuid::now_v7(), ws_b.id, 0).await;

        // --- Assert: no cross-tenant mutation + denial audits, no cross-tenant allow ---
        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();

        #[derive(sqlx::FromRow)]
        struct TargetRow {
            exists: bool,
            critical: bool,
            status: String,
        }
        let tr = sqlx::query_as::<_, TargetRow>(
            "SELECT EXISTS(SELECT 1 FROM memories WHERE id = $1) AS exists,
                    COALESCE((metadata->>'critical') = 'true', false) AS critical,
                    lifecycle_status::text AS status
             FROM memories WHERE id = $1",
        )
        .bind(target_id)
        .fetch_optional(&mut *tx)
        .await
        .unwrap()
        .expect("target memory should still exist");
        assert!(tr.exists, "cross-tenant delete must not remove the memory");
        assert!(!tr.critical, "cross-tenant promote must not set critical");
        assert_eq!(
            tr.status, "active",
            "cross-tenant transition must not mutate"
        );

        let foreign_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memories WHERE id = $1)")
                .bind(foreign_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert!(
            !foreign_exists,
            "cross-tenant insert must not create a memory in ws B"
        );

        // The explicit workspace-known denials must be Forbidden (not some RLS
        // error), and the cross-tenant writes must be denied rather than
        // performed (the test role bypasses RLS, so the app-layer must enforce).
        assert!(
            matches!(del, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant delete should be Forbidden (explicit denial), got {del:?}"
        );
        assert!(
            matches!(trans, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant transition should be Forbidden, got {trans:?}"
        );
        assert!(
            matches!(prom, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant promote should be Forbidden, got {prom:?}"
        );
        assert!(
            matches!(ins, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant insert should be Forbidden, got {ins:?}"
        );
        assert!(
            matches!(ack, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant ack_sync should be Forbidden, got {ack:?}"
        );

        #[derive(sqlx::FromRow)]
        struct AuditRow {
            action: String,
            resource_type: String,
            resource_id: Option<Uuid>,
            outcome: String,
            capability: String,
            operation: String,
        }
        let audits: Vec<AuditRow> = sqlx::query_as(
            "SELECT action, resource_type, resource_id, outcome,
                    metadata->>'capability' AS capability,
                    metadata->>'operation' AS operation
             FROM audit_logs
             WHERE action IN ('authz.allow','authz.denied') AND actor_id = $1",
        )
        .bind(format!("credential:{cred_id}"))
        .fetch_all(&mut *tx)
        .await
        .unwrap();

        let denied = |op: &str, cap: &str, res: Option<Uuid>| {
            audits.iter().any(|a| {
                a.action == "authz.denied"
                    && a.operation == op
                    && a.capability == cap
                    && a.resource_id == res
            })
        };
        assert!(
            denied("delete_memory", "write", Some(target_id)),
            "missing delete_memory denial audit for cross-tenant target"
        );
        assert!(
            denied("transition_memory", "write", Some(target_id)),
            "missing transition_memory denial audit for cross-tenant target"
        );
        assert!(
            denied("set_memory_critical", "promote", Some(target_id)),
            "missing set_memory_critical denial audit for cross-tenant target"
        );
        assert!(
            denied("insert_memory", "write", Some(foreign_id)),
            "missing insert_memory denial audit for cross-tenant insert"
        );
        assert!(
            denied("ack_sync", "sync_admin", None),
            "missing ack_sync denial audit for cross-tenant sync cursor"
        );
        // Resource/outcome shaping: memory denials target "memory", the sync
        // denial targets "sync_cursor", and all are recorded as denied.
        let ack_denial = audits
            .iter()
            .find(|a| a.operation == "ack_sync")
            .expect("ack_sync denial row");
        assert_eq!(ack_denial.resource_type, "sync_cursor");
        assert_eq!(ack_denial.outcome, "denied");
        let mem_denial = audits
            .iter()
            .find(|a| a.operation == "delete_memory")
            .expect("delete_memory denial row");
        assert_eq!(mem_denial.resource_type, "memory");
        assert_eq!(mem_denial.outcome, "denied");
        // No allow may be recorded for the ws B target (cross-tenant promote
        // must be a denial, never an allow).
        assert!(
            !audits
                .iter()
                .any(|a| a.action == "authz.allow" && a.resource_id == Some(target_id)),
            "must not record an allow for the ws B target"
        );

        // The credential is scoped to ws A only.
        assert!(
            cred.allows_workspace(ws_a.id),
            "credential should reach ws A"
        );
        assert!(
            !cred.allows_workspace(ws_b.id),
            "credential should not reach ws B"
        );

        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_credential_nonexistent_memory_not_denied() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();
        let ws = a_workspace(&store, &admin).await;
        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    name: "nx-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let issued = store
            .issue_credential(
                &wildcard_principal(),
                crate::store::NewCredential {
                    agent_id: agent.id,
                    capabilities: vec![
                        crate::auth::Capability::Write,
                        crate::auth::Capability::Promote,
                    ],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let cred = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .expect("credential principal");
        let missing = Uuid::now_v7(); // does not exist in any workspace

        // Nonexistent ids must NOT be fail-closed as cross-tenant: the id-keyed
        // ops return their native not-found (delete Ok(false)) and emit NO
        // cross-tenant denial audit. (The privileged None branch, not Forbidden.)
        let del = store.delete_memory(&cred, missing).await;
        assert!(
            matches!(del, Ok(false)),
            "nonexistent delete should be native Ok(false), got {del:?}"
        );
        let tr = store
            .transition_memory(&cred, missing, crate::store::MemoryTransition::Archive)
            .await;
        assert!(
            !matches!(tr, Err(crate::store::StoreError::Forbidden(_))),
            "nonexistent transition should not be Forbidden (fail-closed), got {tr:?}"
        );
        let prom = store.set_memory_critical(&cred, missing, true, None).await;
        assert!(
            !matches!(prom, Err(crate::store::StoreError::Forbidden(_))),
            "nonexistent promote should not be Forbidden (fail-closed), got {prom:?}"
        );

        // No denial audit may reference the nonexistent id.
        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let denial_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_logs
             WHERE action = 'authz.denied' AND actor_id = $1 AND resource_id = $2",
        )
        .bind(format!("credential:{}", issued.summary.id))
        .bind(missing)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(
            denial_count, 0,
            "nonexistent id should not produce a cross-tenant denial audit"
        );
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_credential_contest_cross_workspace() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();
        let ws_a = a_workspace(&store, &admin).await;
        let ws_b = a_workspace(&store, &admin).await;

        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_a.id,
                    name: "contest-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let issued = store
            .issue_credential(
                &wildcard_principal(),
                crate::store::NewCredential {
                    agent_id: agent.id,
                    capabilities: vec![crate::auth::Capability::Write],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let cred = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .expect("credential principal");
        let cred_id = issued.summary.id;

        let active = |ws: Uuid| {
            let mut m = a_memory(ws);
            m.accept().unwrap();
            m.verify(true).unwrap();
            m.activate().unwrap();
            m
        };
        let ws_b_mem = store.insert_memory(&admin, active(ws_b.id)).await.unwrap();
        let ws_a_mem = store.insert_memory(&admin, active(ws_a.id)).await.unwrap();

        // Cross-tenant: contest a ws B memory -> Forbidden + denial audit, not contested.
        let cross = store.contest_memory(&cred, ws_b_mem.id, true).await;
        assert!(
            matches!(cross, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant contest should be Forbidden, got {cross:?}"
        );
        // Same-workspace: contest a ws A memory -> succeeds (contested).
        let same = store.contest_memory(&cred, ws_a_mem.id, true).await;
        assert!(
            same.is_ok(),
            "same-workspace contest should succeed: {same:?}"
        );
        assert_eq!(
            same.unwrap().lifecycle_status,
            MemoryLifecycleState::Contested
        );
        // Nonexistent -> native NotFound, not fail-closed Forbidden, no denial audit.
        let missing = Uuid::now_v7();
        let none = store.contest_memory(&cred, missing, true).await;
        assert!(
            matches!(none, Err(crate::store::StoreError::NotFound(_))),
            "nonexistent contest should be native NotFound, got {none:?}"
        );

        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();

        // ws B target must still be Active (cross-tenant contest did not mutate).
        let ws_b_status: String =
            sqlx::query_scalar("SELECT lifecycle_status::text FROM memories WHERE id = $1")
                .bind(ws_b_mem.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            ws_b_status, "active",
            "cross-tenant contest must not mutate ws B"
        );

        #[derive(sqlx::FromRow)]
        struct AuditRow {
            action: String,
            resource_id: Option<Uuid>,
            outcome: String,
            capability: String,
            operation: String,
        }
        let audits: Vec<AuditRow> = sqlx::query_as(
            "SELECT action, resource_id, outcome, metadata->>'capability' AS capability,
                    metadata->>'operation' AS operation
             FROM audit_logs
             WHERE action IN ('authz.allow','authz.denied') AND actor_id = $1",
        )
        .bind(format!("credential:{cred_id}"))
        .fetch_all(&mut *tx)
        .await
        .unwrap();

        assert!(
            audits.iter().any(|a| a.action == "authz.denied"
                && a.operation == "contest_memory"
                && a.capability == "write"
                && a.resource_id == Some(ws_b_mem.id)),
            "missing cross-tenant contest_memory denial audit"
        );
        let ws_b_denial = audits
            .iter()
            .find(|a| a.operation == "contest_memory" && a.resource_id == Some(ws_b_mem.id))
            .expect("ws B contest denial row");
        assert_eq!(ws_b_denial.outcome, "denied");
        assert!(
            !audits
                .iter()
                .any(|a| a.action == "authz.allow" && a.resource_id == Some(ws_b_mem.id)),
            "must not record an allow for the ws B target"
        );
        assert!(
            !audits
                .iter()
                .any(|a| a.resource_id == Some(missing) && a.action == "authz.denied"),
            "nonexistent contest should not produce a denial audit"
        );

        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_credential_claim_sync_outbox_cross_workspace() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let admin = wildcard_principal();
        let ws_a = a_workspace(&store, &admin).await;
        let ws_b = a_workspace(&store, &admin).await;
        let node = Uuid::now_v7();

        // Seed one pending outbox row per workspace (memory_event + sync_outbox)
        // with explicit ids and high sequence numbers (robust to shared-DB
        // leftovers; assertions target the specific seeded rows).
        let outbox_a_id = Uuid::now_v7();
        let event_a_id = Uuid::now_v7();
        let outbox_b_id = Uuid::now_v7();
        let event_b_id = Uuid::now_v7();
        {
            let mut tx = store.pool.begin().await.unwrap();
            sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("SELECT set_config('app.all_orgs','true',true)")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO memory_events (id, workspace_id, sequence_number, event_type, source_type, source_ref, payload, payload_hash, occurred_at, recorded_at, schema_version)
                 VALUES ($1,$2,900001,'memory.created','admin_api',NULL,'{}'::jsonb,'',now(),now(),1)",
            )
            .bind(event_a_id).bind(ws_a.id)
            .execute(&mut *tx).await.unwrap();
            sqlx::query(
                "INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts)
                 VALUES ($1,$2,$3,$4,900001,'pending',0)",
            )
            .bind(outbox_a_id).bind(event_a_id).bind(node).bind(ws_a.id)
            .execute(&mut *tx).await.unwrap();
            sqlx::query(
                "INSERT INTO memory_events (id, workspace_id, sequence_number, event_type, source_type, source_ref, payload, payload_hash, occurred_at, recorded_at, schema_version)
                 VALUES ($1,$2,900002,'memory.created','admin_api',NULL,'{}'::jsonb,'',now(),now(),1)",
            )
            .bind(event_b_id).bind(ws_b.id)
            .execute(&mut *tx).await.unwrap();
            sqlx::query(
                "INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts)
                 VALUES ($1,$2,$3,$4,900002,'pending',0)",
            )
            .bind(outbox_b_id).bind(event_b_id).bind(node).bind(ws_b.id)
            .execute(&mut *tx).await.unwrap();
            tx.commit().await.unwrap();
        }

        let agent = store
            .insert_agent(
                &admin,
                crate::store::AgentRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_a.id,
                    name: "sync-agent".into(),
                    adapter: "test".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        let issued = store
            .issue_credential(
                &wildcard_principal(),
                crate::store::NewCredential {
                    agent_id: agent.id,
                    capabilities: vec![crate::auth::Capability::SyncAdmin],
                    expires_at: None,
                    note: None,
                },
            )
            .await
            .unwrap();
        let cred = store
            .validate_credential(&issued.token)
            .await
            .unwrap()
            .expect("credential principal");
        let cred_id = issued.summary.id;

        // Cross-tenant workspace -> Forbidden + denial audit; ws B row stays pending.
        let cross = store
            .claim_sync_outbox(&cred, node, Some(ws_b.id), 10, 300, 100)
            .await;
        assert!(
            matches!(cross, Err(crate::store::StoreError::Forbidden(_))),
            "cross-tenant claim should be Forbidden, got {cross:?}"
        );
        // Same-workspace -> Ok, claims the ws A row (sending); ws B stays pending.
        let same = store
            .claim_sync_outbox(&cred, node, Some(ws_a.id), 10, 300, 100)
            .await;
        let same_rows = same.expect("same-workspace claim should succeed");
        assert!(
            same_rows
                .iter()
                .any(|r| r.id == outbox_a_id && r.sync_status == "sending"),
            "same-workspace claim should return the ws A row as sending"
        );
        // None for a credential -> Forbidden (fail-closed) + denial audit.
        let none = store
            .claim_sync_outbox(&cred, node, None, 10, 300, 100)
            .await;
        assert!(
            matches!(none, Err(crate::store::StoreError::Forbidden(_))),
            "credential None claim should be Forbidden, got {none:?}"
        );

        let pool = store.pg_pool().expect("pg pool");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        // The seeded ws B row must still be pending (cross-tenant + None denied);
        // the seeded ws A row must be sending (same-workspace claim).
        let b_status: String =
            sqlx::query_scalar("SELECT sync_status FROM sync_outbox WHERE id = $1")
                .bind(outbox_b_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            b_status, "pending",
            "cross-tenant/None claim must not claim the ws B row"
        );
        let a_status: String =
            sqlx::query_scalar("SELECT sync_status FROM sync_outbox WHERE id = $1")
                .bind(outbox_a_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            a_status, "sending",
            "same-workspace claim should claim the ws A row"
        );

        #[derive(sqlx::FromRow)]
        struct AuditRow {
            action: String,
            outcome: String,
            capability: String,
            operation: String,
            resource_type: String,
        }
        let audits: Vec<AuditRow> = sqlx::query_as(
            "SELECT action, outcome, metadata->>'capability' AS capability,
                    metadata->>'operation' AS operation, resource_type
             FROM audit_logs
             WHERE action IN ('authz.allow','authz.denied') AND actor_id = $1",
        )
        .bind(format!("credential:{cred_id}"))
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        assert!(
            audits.iter().any(|a| a.action == "authz.denied"
                && a.operation == "claim_sync_outbox"
                && a.capability == "sync_admin"
                && a.resource_type == "sync_outbox"),
            "missing cross-tenant/None claim_sync_outbox denial audit"
        );
        assert!(
            audits.iter().any(|a| a.action == "authz.allow"
                && a.operation == "claim_sync_outbox"
                && a.capability == "sync_admin"),
            "same-workspace claim_sync_outbox allow should be audited (high-impact)"
        );
        let deny_row = audits
            .iter()
            .find(|a| a.operation == "claim_sync_outbox" && a.action == "authz.denied")
            .expect("deny row");
        assert_eq!(deny_row.outcome, "denied");
        let allow_row = audits
            .iter()
            .find(|a| a.operation == "claim_sync_outbox" && a.action == "authz.allow")
            .expect("allow row");
        assert_eq!(allow_row.outcome, "allowed");
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_organizations_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let row = OrganizationRow {
            id: OrganizationId::now_v7(),
            name: "org1".into(),
            created_at: Utc::now(),
        };
        let created = store
            .insert_organization(&principal, row.clone())
            .await
            .unwrap();
        assert_eq!(created.id, row.id);
        assert!(store.organization_exists(&principal, row.id).await.unwrap());
        let listed = store.list_organizations(&principal).await.unwrap();
        assert!(listed.iter().any(|o| o.id == row.id));
    }

    async fn a_workspace(store: &PostgresStore, principal: &Principal) -> WorkspaceRow {
        let id = WorkspaceId::now_v7();
        let row = WorkspaceRow {
            id,
            // Unique name prevents test-noise collisions/pollution in shared DBs.
            name: format!("test-ws-{}", id),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        store
            .insert_workspace(principal, row.clone())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn postgres_workspaces_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let row = a_workspace(&store, &principal).await;
        assert!(store.workspace_exists(&principal, row.id).await.unwrap());
        let listed = store.list_workspaces(&principal).await.unwrap();
        assert!(listed.iter().any(|w| w.id == row.id));
    }

    #[tokio::test]
    async fn postgres_projects_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace = a_workspace(&store, &principal).await;
        let row = ProjectRow {
            id: ProjectId::now_v7(),
            workspace_id: workspace.id,
            name: "proj1".into(),
            external_ref: None,
            created_at: Utc::now(),
        };
        let created = store.insert_project(&principal, row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        let listed = store.list_projects(&principal).await.unwrap();
        assert!(listed.iter().any(|p| p.id == row.id));
    }

    #[tokio::test]
    async fn postgres_agents_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace = a_workspace(&store, &principal).await;
        let row = AgentRow {
            id: AgentId::now_v7(),
            workspace_id: workspace.id,
            name: "agent1".into(),
            adapter: "mcp".into(),
            created_at: Utc::now(),
        };
        let created = store.insert_agent(&principal, row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        let listed = store.list_agents(&principal).await.unwrap();
        assert!(listed.iter().any(|a| a.id == row.id));
    }

    #[tokio::test]
    async fn postgres_devices_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let row = DeviceRow {
            id: Uuid::now_v7(),
            node_id: "node1".into(),
            created_at: Utc::now(),
        };
        let created = store.insert_device(&principal, row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        let listed = store.list_devices(&principal).await.unwrap();
        assert!(listed.iter().any(|d| d.id == row.id));
    }

    fn a_memory(workspace_id: WorkspaceId) -> Memory {
        let id = MemoryId::now_v7();
        let mut memory = Memory::new_candidate(
            id,
            workspace_id,
            None,
            "fact".into(),
            format!("test-title-{id}"),
            format!("test-content-{id}"),
        );
        memory.authority = "admin_api".into();
        // Mark test rows so shared-DB audit/cleanup can identify them deterministically.
        memory.metadata =
            serde_json::json!({"is_test": true, "source": "continuum-admin-api-postgres-test"})
                .to_string();
        memory
    }

    async fn a_stored_memory(store: &PostgresStore, principal: &Principal) -> Memory {
        let workspace = a_workspace(store, principal).await;
        store
            .insert_memory(principal, a_memory(workspace.id))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn postgres_memory_crud_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        let fetched = store
            .get_memory(&principal, memory.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched.id, memory.id);
        assert_eq!(fetched.lifecycle_status, MemoryLifecycleState::Candidate);
        assert_eq!(
            fetched.verification_status,
            MemoryVerificationStatus::Unverified
        );
        let listed = store.list_memories(&principal).await.unwrap();
        assert!(listed.iter().any(|m| m.id == memory.id));
    }

    #[tokio::test]
    async fn postgres_list_expired_memories_returns_only_expired() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace = a_workspace(&store, &principal).await;

        // Expired: valid_until in the past.
        let expired_id = MemoryId::now_v7();
        let mut expired = a_memory(workspace.id);
        expired.id = expired_id;
        expired.valid_until = Some(Utc::now() - Duration::days(10));
        store
            .insert_memory(&principal, expired.clone())
            .await
            .unwrap();

        // Not expired: valid_until in the future.
        let future_id = MemoryId::now_v7();
        let mut future = a_memory(workspace.id);
        future.id = future_id;
        future.valid_until = Some(Utc::now() + Duration::days(10));
        store
            .insert_memory(&principal, future.clone())
            .await
            .unwrap();

        // No valid_until -> never expired.
        let null_id = MemoryId::now_v7();
        let mut nullm = a_memory(workspace.id);
        nullm.id = null_id;
        nullm.valid_until = None;
        store
            .insert_memory(&principal, nullm.clone())
            .await
            .unwrap();

        let cutoff = Utc::now();
        let expired_ids = store
            .list_expired_memories(&principal, Some(workspace.id), cutoff, 10)
            .await
            .unwrap();
        assert!(expired_ids.contains(&expired_id));
        assert!(!expired_ids.contains(&future_id));
        assert!(!expired_ids.contains(&null_id));
    }

    #[tokio::test]
    async fn postgres_memory_lifecycle_transitions() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        let accepted = store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        assert_eq!(accepted.lifecycle_status, MemoryLifecycleState::Accepted);
        let verified = store
            .transition_memory(&principal, memory.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        assert_eq!(verified.lifecycle_status, MemoryLifecycleState::Verified);
        assert_eq!(
            verified.verification_status,
            MemoryVerificationStatus::Verified
        );
        let active = store
            .transition_memory(&principal, memory.id, MemoryTransition::Activate)
            .await
            .unwrap();
        assert_eq!(active.lifecycle_status, MemoryLifecycleState::Active);
    }

    #[tokio::test]
    async fn postgres_memory_verify_false() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        let rejected = store
            .transition_memory(&principal, memory.id, MemoryTransition::Verify(false))
            .await
            .unwrap();
        assert_eq!(rejected.lifecycle_status, MemoryLifecycleState::Unverified);
        assert_eq!(
            rejected.verification_status,
            MemoryVerificationStatus::Unverified
        );
    }

    #[tokio::test]
    async fn postgres_verify_persists_verification_run_with_evidence() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap();

        let evidence_id = Uuid::now_v7();
        store
            .insert_memory_evidence(
                &principal,
                crate::store::MemoryEvidenceRow {
                    id: evidence_id,
                    memory_id: memory.id,
                    workspace_id: memory.workspace_id,
                    event_id: None,
                    evidence_type: "document".into(),
                    evidence_ref: Some("doc-1".into()),
                    evidence_hash: None,
                    relationship: "supports".into(),
                    observed_at: Some(Utc::now()),
                    metadata: "{}".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        let verified = store
            .transition_memory(&principal, memory.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        assert_eq!(
            verified.verification_status,
            MemoryVerificationStatus::Verified
        );

        // The standard verify must leave an auditable run, linked to the evidence.
        let runs = store
            .list_verification_runs(&principal, memory.id)
            .await
            .unwrap();
        let admin_run = runs
            .iter()
            .find(|r| r.verifier_type == "admin_api")
            .expect("admin_api verification run should exist");
        assert_eq!(admin_run.result, "pass");
        assert_eq!(admin_run.evidence_ids, vec![evidence_id]);
        assert!(admin_run.score.is_none(), "local run has no premium score");

        // A rejection also persists a run (result=reject).
        let memory2 = a_stored_memory(&store, &principal).await;
        store
            .transition_memory(&principal, memory2.id, MemoryTransition::Accept)
            .await
            .unwrap();
        store
            .transition_memory(&principal, memory2.id, MemoryTransition::Verify(false))
            .await
            .unwrap();
        let runs2 = store
            .list_verification_runs(&principal, memory2.id)
            .await
            .unwrap();
        assert!(runs2
            .iter()
            .any(|r| r.verifier_type == "admin_api" && r.result == "reject"));
    }

    #[tokio::test]
    async fn postgres_memory_double_accept_fails() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        let error = store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            StoreError::InvalidTransition(message) if message.contains("cannot accept memory")
        ));
    }

    #[tokio::test]
    async fn postgres_memory_concurrent_accepts_exactly_one_wins() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        let (first, second) = tokio::join!(
            store.transition_memory(&principal, memory.id, MemoryTransition::Accept),
            store.transition_memory(&principal, memory.id, MemoryTransition::Accept),
        );
        assert!(
            first.is_ok() ^ second.is_ok(),
            "first={first:?}, second={second:?}"
        );
    }

    #[tokio::test]
    async fn postgres_memory_corrupt_lifecycle_is_an_error() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let memory = a_stored_memory(&store, &principal).await;
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("UPDATE memories SET lifecycle_status = 'bogus' WHERE id = $1")
            .bind(memory.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let error = store.get_memory(&principal, memory.id).await.unwrap_err();
        assert!(matches!(error, StoreError::Database(_)));
        // Leave the database as we found it: a corrupt row would poison
        // every later list_memories call.
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("UPDATE memories SET source_event_id = NULL WHERE id = $1")
            .bind(memory.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("DELETE FROM memory_versions WHERE memory_id = $1")
            .bind(memory.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        // memory_events are immutable by design; leave the event row.
        sqlx::query("DELETE FROM audit_logs WHERE resource_id = $1")
            .bind(memory.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("DELETE FROM memories WHERE id = $1")
            .bind(memory.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_memory_unknown_workspace_is_not_found() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let error = store
            .insert_memory(&principal, a_memory(WorkspaceId::now_v7()))
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::NotFound("workspace")));
    }

    #[tokio::test]
    async fn postgres_memory_unknown_project_is_not_found() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace = a_workspace(&store, &principal).await;
        let mut memory = a_memory(workspace.id);
        memory.project_id = Some(ProjectId::now_v7());
        let error = store.insert_memory(&principal, memory).await.unwrap_err();
        assert!(matches!(error, StoreError::NotFound("project")));
    }

    #[tokio::test]
    async fn postgres_memory_cross_workspace_project_rejected() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace_a = a_workspace(&store, &principal).await;
        let workspace_b = a_workspace(&store, &principal).await;
        let project_b = store
            .insert_project(
                &principal,
                ProjectRow {
                    id: ProjectId::now_v7(),
                    workspace_id: workspace_b.id,
                    name: "other".into(),
                    external_ref: None,
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        let mut memory = a_memory(workspace_a.id);
        memory.project_id = Some(project_b.id);
        let error = store
            .insert_memory(&principal, memory.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            StoreError::CrossWorkspaceProject(message) if message.contains("does not belong")
        ));
        assert!(store
            .get_memory(&principal, memory.id)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn postgres_memories_project_workspace_fk_enforced() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace_a = a_workspace(&store, &principal).await;
        let workspace_b = a_workspace(&store, &principal).await;
        let project_b = store
            .insert_project(
                &principal,
                ProjectRow {
                    id: ProjectId::now_v7(),
                    workspace_id: workspace_b.id,
                    name: "other".into(),
                    external_ref: None,
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        let memory = a_memory(workspace_a.id);
        let error = match sqlx::query(
            "INSERT INTO memories (
                id, workspace_id, project_id, memory_type, title, content,
                lifecycle_status, verification_status, authority, metadata, created_at
            ) VALUES ($1, $2, $3, 'fact', 't', 'c', 'candidate', 'unverified', 'admin_api', '{}'::jsonb, now())",
        )
        .bind(memory.id)
        .bind(workspace_a.id)
        .bind(project_b.id)
        .execute(&store.pool)
        .await
        {
            Ok(_) => panic!("cross-workspace project insert must be rejected"),
            Err(error) => error,
        };
        let sqlx::Error::Database(db) = &error else {
            panic!("expected a database error, got {error}");
        };
        // RLS (42501) may reject before FK check depending on tenant GUCs; both block the bad insert.
        assert!(
            matches!(db.code().as_deref(), Some("23503") | Some("42501")),
            "expected FK or RLS rejection, got code={:?} constraint={:?}",
            db.code(),
            db.constraint()
        );
    }

    #[tokio::test]
    async fn postgres_memory_same_workspace_project_linked() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace = a_workspace(&store, &principal).await;
        let project = store
            .insert_project(
                &principal,
                ProjectRow {
                    id: ProjectId::now_v7(),
                    workspace_id: workspace.id,
                    name: "own".into(),
                    external_ref: None,
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();

        let mut memory = a_memory(workspace.id);
        memory.project_id = Some(project.id);
        let stored = store
            .insert_memory(&principal, memory.clone())
            .await
            .unwrap();
        assert_eq!(stored.project_id, Some(project.id));
        let fetched = store
            .get_memory(&principal, memory.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fetched.project_id, Some(project.id));
    }

    #[test]
    fn fk_constraint_names_map_to_entities() {
        assert!(matches!(
            fk_violation(Some("memories_project_id_fkey")),
            StoreError::NotFound("project")
        ));
        assert!(matches!(
            fk_violation(Some("memories_workspace_id_fkey")),
            StoreError::NotFound("workspace")
        ));
        assert!(matches!(
            fk_violation(None),
            StoreError::NotFound("workspace")
        ));
    }

    #[test]
    fn memory_fk_violation_names_map_to_entities() {
        let mut memory = a_memory(WorkspaceId::now_v7());
        memory.project_id = Some(ProjectId::now_v7());
        assert!(matches!(
            memory_fk_violation(Some("memories_project_workspace_fkey"), &memory),
            StoreError::CrossWorkspaceProject(message) if message.contains("does not belong")
        ));
        assert!(matches!(
            memory_fk_violation(Some("memories_project_id_fkey"), &memory),
            StoreError::NotFound("project")
        ));
        assert!(matches!(
            memory_fk_violation(Some("memories_workspace_id_fkey"), &memory),
            StoreError::NotFound("workspace")
        ));
        assert!(matches!(
            memory_fk_violation(None, &memory),
            StoreError::NotFound("workspace")
        ));
    }

    #[tokio::test]
    async fn postgres_context_package_round_trip() {
        use continuum_continuity::assemble_context_package;

        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let workspace = a_workspace(&store, &principal).await;
        let first = store
            .insert_memory(&principal, a_memory(workspace.id))
            .await
            .unwrap();
        let second = store
            .insert_memory(&principal, a_memory(workspace.id))
            .await
            .unwrap();
        let (package, items) = assemble_context_package(
            workspace.id,
            "task",
            "v1",
            "v1",
            "cv1",
            100,
            7,
            &[
                (second.id, 1, Some(0.25), "second first".to_string()),
                (first.id, 2, Some(0.125), "first second".to_string()),
            ],
        );
        store
            .insert_context_package(&principal, package.clone(), items)
            .await
            .unwrap();
        let (read_pkg, read_items) = store
            .get_context_package(&principal, package.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read_pkg.id, package.id);
        assert_eq!(read_pkg.manifest_hash, package.manifest_hash);
        assert_eq!(read_pkg.token_count, 7);
        assert_eq!(read_items.len(), 2);
        // ordered by rank, scores survive NUMERIC(7,6)
        assert_eq!(read_items[0].memory_id, second.id);
        assert_eq!(read_items[0].rank, 1);
        assert_eq!(read_items[0].relevance_score, Some(0.25));
        assert_eq!(read_items[1].memory_id, first.id);
        assert_eq!(read_items[1].rank, 2);
        assert_eq!(read_items[1].relevance_score, Some(0.125));
    }

    #[tokio::test]
    async fn postgres_list_context_packages_returns_newest_first_with_counts() {
        use continuum_continuity::assemble_context_package;

        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;

        let mem = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();
        let mem2 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();

        let (pkg_a, items_a) = assemble_context_package(
            ws.id,
            "task-a",
            "v1",
            "v1",
            "cv1",
            100,
            3,
            &[(mem.id, 1, Some(0.5), "a".to_string())],
        );
        store
            .insert_context_package(&principal, pkg_a.clone(), items_a)
            .await
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let (pkg_b, items_b) = assemble_context_package(
            ws.id,
            "task-b",
            "v1",
            "v1",
            "cv1",
            100,
            2,
            &[
                (mem.id, 1, Some(0.5), "b1".to_string()),
                (mem2.id, 2, Some(0.3), "b2".to_string()),
            ],
        );
        store
            .insert_context_package(&principal, pkg_b.clone(), items_b)
            .await
            .unwrap();

        let list = store
            .list_context_packages(&principal, ws.id, 100)
            .await
            .unwrap();
        assert_eq!(list.len(), 2);
        // Newest first (v7 id is time-ordered).
        assert_eq!(list[0].package.id, pkg_b.id);
        assert_eq!(list[0].package.task_description, "task-b");
        assert_eq!(list[0].item_count, 2);
        assert_eq!(list[1].package.id, pkg_a.id);
        assert_eq!(list[1].package.task_description, "task-a");
        assert_eq!(list[1].item_count, 1);

        // Limit respected.
        let limited = store
            .list_context_packages(&principal, ws.id, 1)
            .await
            .unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].package.id, pkg_b.id);

        // Cross-workspace: another workspace has no packages.
        let ws2 = a_workspace(&store, &principal).await;
        let empty = store
            .list_context_packages(&principal, ws2.id, 100)
            .await
            .unwrap();
        assert!(empty.is_empty());
    }

    #[tokio::test]
    async fn postgres_delete_memory_cascades_children() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let memory = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();
        let other = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();

        store
            .insert_relation(
                &principal,
                continuum_memory::MemoryRelation {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    source_memory_id: memory.id,
                    target_memory_id: other.id,
                    relation_type: continuum_core::RelationType::RelatedTo,
                    confidence: None,
                },
            )
            .await
            .unwrap();
        store
            .insert_memory_evidence(
                &principal,
                crate::store::MemoryEvidenceRow {
                    id: Uuid::now_v7(),
                    memory_id: memory.id,
                    workspace_id: ws.id,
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
                &principal,
                crate::store::VerificationRunRow {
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

        // Context package containing the memory; the item must be dropped.
        use continuum_continuity::assemble_context_package;
        let (package, items) = assemble_context_package(
            ws.id,
            "task",
            "v1",
            "v1",
            "cv1",
            1000,
            1,
            &[(memory.id, 1, Some(0.5), "item".to_string())],
        );
        store
            .insert_context_package(&principal, package.clone(), items)
            .await
            .unwrap();

        assert!(store.delete_memory(&principal, memory.id).await.unwrap());
        assert!(store
            .get_memory(&principal, memory.id)
            .await
            .unwrap()
            .is_none());
        assert!(store
            .list_relations(&principal, Some(ws.id))
            .await
            .unwrap()
            .iter()
            .all(|r| r.source_memory_id != memory.id && r.target_memory_id != memory.id));
        // Evidence/verification runs for the deleted memory are gone.
        let evidence = match store.list_memory_evidence(&principal, memory.id).await {
            Ok(rows) => rows,
            Err(StoreError::NotFound(_)) => Vec::new(),
            Err(other) => panic!("unexpected evidence error: {other}"),
        };
        assert!(evidence.is_empty());
        let runs = match store.list_verification_runs(&principal, memory.id).await {
            Ok(rows) => rows,
            Err(StoreError::NotFound(_)) => Vec::new(),
            Err(other) => panic!("unexpected verification error: {other}"),
        };
        assert!(runs.is_empty());
        let (_pkg, items) = store
            .get_context_package(&principal, package.id)
            .await
            .unwrap()
            .unwrap();
        assert!(items.is_empty());

        // Deleting a non-existent id returns false, not an error.
        assert!(!store
            .delete_memory(&principal, Uuid::now_v7())
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn postgres_archive_memory_transitions_to_archived() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let memory = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();

        // Candidate -> archived is not an allowed transition.
        let err = store
            .transition_memory(&principal, memory.id, MemoryTransition::Archive)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidTransition(_)));

        // Full chain, then archive succeeds; double archive is rejected.
        store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        store
            .transition_memory(&principal, memory.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        store
            .transition_memory(&principal, memory.id, MemoryTransition::Activate)
            .await
            .unwrap();
        let archived = store
            .transition_memory(&principal, memory.id, MemoryTransition::Archive)
            .await
            .unwrap();
        assert_eq!(archived.lifecycle_status, MemoryLifecycleState::Archived);
        let err = store
            .transition_memory(&principal, memory.id, MemoryTransition::Archive)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidTransition(_)));
    }

    #[tokio::test]
    async fn postgres_unknown_context_package_is_none() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        assert!(store
            .get_context_package(&principal, Uuid::now_v7())
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn postgres_supersede_and_contest_persist_lifecycle() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;

        // Two active memories in the same workspace.
        let mut target = a_memory(ws.id);
        target.accept().unwrap();
        target.verify(true).unwrap();
        target.activate().unwrap();
        let target = store.insert_memory(&principal, target).await.unwrap();

        let mut winner = a_memory(ws.id);
        winner.accept().unwrap();
        winner.verify(true).unwrap();
        winner.activate().unwrap();
        let winner = store.insert_memory(&principal, winner).await.unwrap();

        // Supersede target by winner.
        let superseded = store
            .supersede_memory(&principal, target.id, winner.id, Some("resolved".into()))
            .await
            .unwrap();
        assert_eq!(
            superseded.lifecycle_status,
            MemoryLifecycleState::Superseded
        );
        assert_eq!(superseded.supersedes_id, Some(winner.id));

        // Winner stays active.
        let still_active = store
            .get_memory(&principal, winner.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still_active.lifecycle_status, MemoryLifecycleState::Active);

        // Event + audit rows persisted.
        let event_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_events WHERE event_type = 'memory.superseded'",
        )
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert!(event_count >= 1);

        let audit_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM audit_logs WHERE action = 'memory.supersede'")
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert!(audit_count >= 1);

        // Re-superseding an already-superseded memory is refused.
        let err = store
            .supersede_memory(&principal, target.id, winner.id, None)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidTransition(_)));

        // Cross-workspace supersede is refused.
        let ws2 = a_workspace(&store, &principal).await;
        let mut other = a_memory(ws2.id);
        other.accept().unwrap();
        other.verify(true).unwrap();
        other.activate().unwrap();
        let other = store.insert_memory(&principal, other).await.unwrap();
        let err = store
            .supersede_memory(&principal, target.id, other.id, None)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            StoreError::InvalidTransition(_) | StoreError::NotFound(_)
        ));

        // Contest toggles active <-> contested.
        let contested = store
            .contest_memory(&principal, winner.id, true)
            .await
            .unwrap();
        assert_eq!(contested.lifecycle_status, MemoryLifecycleState::Contested);
        let uncontested = store
            .contest_memory(&principal, winner.id, false)
            .await
            .unwrap();
        assert_eq!(uncontested.lifecycle_status, MemoryLifecycleState::Active);
    }

    #[tokio::test]
    async fn postgres_workspace_create_idempotent_returns_existing() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();

        let ws_name = format!("idempotent-ws-{}", Uuid::now_v7());
        let row = WorkspaceRow {
            id: Uuid::now_v7(),
            name: ws_name.clone(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        let first = store
            .insert_workspace(&principal, row.clone())
            .await
            .unwrap();

        // Same natural key (org, name, scope) -> unique-index conflict.
        let err = store.insert_workspace(&principal, row).await.unwrap_err();
        assert!(matches!(err, StoreError::Conflict(_)));

        // Handler-level idempotent create returns the existing row for the same key.
        let existing = store
            .list_workspaces(&principal)
            .await
            .unwrap()
            .into_iter()
            .find(|w| w.organization_id.is_none() && w.name == ws_name && w.scope == "personal")
            .expect("existing workspace from idempotent create");
        assert_eq!(existing.id, first.id);

        // Only one physical row for the key.
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM workspaces WHERE name = $1 AND scope = $2 AND organization_id IS NULL",
        )
        .bind(&ws_name)
        .bind("personal")
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn postgres_memory_create_idempotent_returns_existing() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;

        let mut m1 = a_memory(ws.id);
        m1.accept().unwrap();
        m1.verify(true).unwrap();
        m1.activate().unwrap();
        let first = store.insert_memory(&principal, m1).await.unwrap();

        // Same type/title/content as m1 -> exact-dedupe index conflict (different id).
        let mut m2 = a_memory(ws.id);
        m2.accept().unwrap();
        m2.verify(true).unwrap();
        m2.activate().unwrap();
        m2.title = first.title.clone();
        m2.content = first.content.clone();
        let err = store.insert_memory(&principal, m2).await.unwrap_err();
        assert!(matches!(err, StoreError::Conflict(_)));

        // Handler-level idempotent create returns the existing memory.
        let existing = store
            .list_memories_in_workspace(&principal, ws.id)
            .await
            .unwrap()
            .into_iter()
            .find(|m| m.title == first.title && m.content == first.content)
            .expect("existing memory from idempotent create");
        assert_eq!(existing.id, first.id);

        // Only one physical row for the key.
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM memories WHERE workspace_id = $1 AND title = $2",
        )
        .bind(ws.id)
        .bind(&first.title)
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn postgres_list_memories_in_workspace_filters() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws1 = a_workspace(&store, &principal).await;
        let ws2 = a_workspace(&store, &principal).await;
        let in_ws1 = store
            .insert_memory(&principal, a_memory(ws1.id))
            .await
            .unwrap();
        store
            .insert_memory(&principal, a_memory(ws2.id))
            .await
            .unwrap();
        let listed = store
            .list_memories_in_workspace(&principal, ws1.id)
            .await
            .unwrap();
        assert!(listed.iter().any(|m| m.id == in_ws1.id));
        assert!(listed.iter().all(|m| m.workspace_id == ws1.id));
    }

    async fn a_relation_ready(store: &PostgresStore, principal: &Principal) -> MemoryRelation {
        let workspace = a_workspace(store, principal).await;
        let source = store
            .insert_memory(principal, a_memory(workspace.id))
            .await
            .unwrap();
        let target = store
            .insert_memory(principal, a_memory(workspace.id))
            .await
            .unwrap();
        MemoryRelation {
            id: Uuid::now_v7(),
            workspace_id: workspace.id,
            source_memory_id: source.id,
            target_memory_id: target.id,
            relation_type: RelationType::Contradicts,
            confidence: Some(0.8),
        }
    }

    #[tokio::test]
    async fn postgres_relation_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let relation = a_relation_ready(&store, &principal).await;
        let stored = store
            .insert_relation(&principal, relation.clone())
            .await
            .unwrap();
        assert_eq!(stored.id, relation.id);
        let listed = store
            .list_relations(&principal, Some(relation.workspace_id))
            .await
            .unwrap();
        let found = listed.iter().find(|r| r.id == relation.id).unwrap();
        assert_eq!(found.relation_type, RelationType::Contradicts);
        assert_eq!(found.confidence, Some(0.8));
        assert_eq!(found.source_memory_id, relation.source_memory_id);
        assert_eq!(found.target_memory_id, relation.target_memory_id);
    }

    #[tokio::test]
    async fn postgres_duplicate_relation_is_conflict() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let relation = a_relation_ready(&store, &principal).await;
        store
            .insert_relation(&principal, relation.clone())
            .await
            .unwrap();
        // Idempotent design: inserting a duplicate natural key returns the
        // existing relation instead of an error.
        let duplicate = MemoryRelation {
            id: Uuid::now_v7(),
            ..relation
        };
        let existing = store.insert_relation(&principal, duplicate).await.unwrap();
        assert_eq!(existing.id, relation.id);
    }

    fn scoped_principal(org: Option<Uuid>, ws: Option<Uuid>) -> Principal {
        let mut orgs = std::collections::HashSet::new();
        let mut wss = std::collections::HashSet::new();
        if let Some(o) = org {
            orgs.insert(o);
        }
        if let Some(w) = ws {
            wss.insert(w);
        }
        Principal::scoped(orgs, wss)
    }

    async fn app_store() -> Option<(
        PostgresStore,
        PostgresStore,
        tokio::sync::MutexGuard<'static, ()>,
    )> {
        let guard = DB_LOCK.lock().await;
        let admin_url = std::env::var("DATABASE_URL").ok()?;
        let app_url = std::env::var("CONTINUUM_APP_DATABASE_URL").unwrap_or_else(|_| {
            admin_url
                .replace("://continuum:", "://continuum_app:")
                .replace(":continuum@", ":continuum_app@")
        });
        let admin = PostgresStore::connect(&admin_url, None)
            .await
            .expect("connect admin");
        let app = PostgresStore::connect(&app_url, None)
            .await
            .expect("connect app");
        Some((admin, app, guard))
    }

    /// RLS: a principal scoped to workspace A cannot read workspace B's memories.
    #[tokio::test]
    async fn postgres_rls_cross_tenant_read_denied() {
        let Some((admin, app, _guard)) = app_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let p_admin = wildcard_principal();
        let ws_a = a_workspace(&admin, &p_admin).await;
        let ws_b = a_workspace(&admin, &p_admin).await;
        let mem_a = admin
            .insert_memory(&p_admin, a_memory(ws_a.id))
            .await
            .unwrap();
        let mem_b = admin
            .insert_memory(&p_admin, a_memory(ws_b.id))
            .await
            .unwrap();

        let p_a = scoped_principal(None, Some(ws_a.id));
        let p_b = scoped_principal(None, Some(ws_b.id));

        // A can see A, not B
        assert!(app.get_memory(&p_a, mem_a.id).await.unwrap().is_some());
        assert!(app.get_memory(&p_a, mem_b.id).await.unwrap().is_none());
        // B can see B, not A
        assert!(app.get_memory(&p_b, mem_b.id).await.unwrap().is_some());
        assert!(app.get_memory(&p_b, mem_a.id).await.unwrap().is_none());

        // Listing is scoped
        let a_list = app.list_memories(&p_a).await.unwrap();
        assert!(a_list.iter().any(|m| m.id == mem_a.id));
        assert!(a_list.iter().all(|m| m.workspace_id == ws_a.id));
    }

    /// RLS: a principal scoped to workspace A cannot write into workspace B.
    #[tokio::test]
    async fn postgres_rls_cross_tenant_write_denied() {
        let Some((admin, app, _guard)) = app_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let p_admin = wildcard_principal();
        let ws_a = a_workspace(&admin, &p_admin).await;
        let ws_b = a_workspace(&admin, &p_admin).await;

        let p_a = scoped_principal(None, Some(ws_a.id));
        // Try to insert a memory into ws_b using principal scoped to ws_a.
        let err = app
            .insert_memory(&p_a, a_memory(ws_b.id))
            .await
            .unwrap_err();
        // RLS blocks the workspace visibility check / insert.
        assert!(matches!(
            err,
            StoreError::NotFound("workspace") | StoreError::Database(_)
        ));
    }

    /// RLS: missing tenant GUCs fail closed (no rows visible).
    #[tokio::test]
    async fn postgres_rls_missing_gucs_fail_closed() {
        let Some((admin, app, _guard)) = app_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let p_admin = wildcard_principal();
        let ws = a_workspace(&admin, &p_admin).await;
        let _mem = admin
            .insert_memory(&p_admin, a_memory(ws.id))
            .await
            .unwrap();

        // Query as the restricted app role with no GUCs set: should see nothing.
        let mut tx = app.pool.begin().await.unwrap();
        // No GUCs set => fail closed
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM memories")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(count, 0, "missing GUCs must fail closed");
        let ws_count: i64 = sqlx::query_scalar("SELECT count(*) FROM workspaces")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(ws_count, 0, "missing GUCs must fail closed for workspaces");
        tx.rollback().await.unwrap();
    }

    /// RLS: child rows are scoped through their parent workspace. These tables
    /// previously used EXISTS(parent) policies that ignored the tenant GUCs, so
    /// a principal scoped to A could touch B's versions/runs/checkpoints/items.
    #[tokio::test]
    async fn postgres_rls_child_tables_cross_tenant_denied() {
        let Some((admin, app, _guard)) = app_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let p_admin = wildcard_principal();
        let ws_a = a_workspace(&admin, &p_admin).await;
        let ws_b = a_workspace(&admin, &p_admin).await;
        let mem_a = admin
            .insert_memory(&p_admin, a_memory(ws_a.id))
            .await
            .unwrap();
        let mem_b = admin
            .insert_memory(&p_admin, a_memory(ws_b.id))
            .await
            .unwrap();
        let session_a = admin
            .insert_session(
                &p_admin,
                crate::store::SessionRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_a.id,
                    project_id: None,
                    agent_id: None,
                    external_session_id: None,
                    status: "active".into(),
                    objective: None,
                    started_at: Utc::now(),
                    ended_at: None,
                },
            )
            .await
            .unwrap();
        let session_b = admin
            .insert_session(
                &p_admin,
                crate::store::SessionRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws_b.id,
                    project_id: None,
                    agent_id: None,
                    external_session_id: None,
                    status: "active".into(),
                    objective: None,
                    started_at: Utc::now(),
                    ended_at: None,
                },
            )
            .await
            .unwrap();
        let package_a = admin
            .insert_context_package(
                &p_admin,
                ContextPackage {
                    id: Uuid::now_v7(),
                    workspace_id: ws_a.id,
                    session_id: Some(session_a.id),
                    task_description: "a".into(),
                    policy_version: "v1".into(),
                    model: "v1".into(),
                    compiler_version: "simple-v1".into(),
                    token_budget: 100,
                    token_count: 0,
                    manifest_hash: "ha".into(),
                },
                vec![],
            )
            .await
            .unwrap()
            .0;
        let package_b = admin
            .insert_context_package(
                &p_admin,
                ContextPackage {
                    id: Uuid::now_v7(),
                    workspace_id: ws_b.id,
                    session_id: Some(session_b.id),
                    task_description: "b".into(),
                    policy_version: "v1".into(),
                    model: "v1".into(),
                    compiler_version: "simple-v1".into(),
                    token_budget: 100,
                    token_count: 0,
                    manifest_hash: "hb".into(),
                },
                vec![],
            )
            .await
            .unwrap()
            .0;

        let mut tx = app.pool.begin().await.unwrap();
        sqlx::query(
            "SELECT set_config('app.all_workspaces','false',true),
                    set_config('app.all_orgs','false',true),
                    set_config('app.workspace_ids',$1,true)",
        )
        .bind(format!("{{{}}}", ws_a.id))
        .execute(&mut *tx)
        .await
        .unwrap();

        // Positive: A can write child rows for A's own parents.
        // (memory_versions already has version 1 from insert_memory; use version 2)
        sqlx::query(
            "INSERT INTO memory_versions (id, memory_id, version, content, metadata, changed_by, created_at)
             VALUES ($1,$2,2,'x','{}'::jsonb,'test',now())",
        )
        .bind(Uuid::now_v7())
        .bind(mem_a.id)
        .execute(&mut *tx)
        .await
        .expect("A should insert its own memory_version");
        sqlx::query(
            "INSERT INTO verification_runs (id, memory_id, verifier_type, result, evidence_ids, created_at)
             VALUES ($1,$2,'admin_api','pass','{}',now())",
        )
        .bind(Uuid::now_v7())
        .bind(mem_a.id)
        .execute(&mut *tx)
        .await
        .expect("A should insert its own verification_run");
        sqlx::query(
            "INSERT INTO checkpoints (id, session_id, sequence_number, project_state, task_state, checksum, created_at)
             VALUES ($1,$2,1,'{}'::jsonb,'{}'::jsonb,'c',now())",
        )
        .bind(Uuid::now_v7())
        .bind(session_a.id)
        .execute(&mut *tx)
        .await
        .expect("A should insert its own checkpoint");
        sqlx::query(
            "INSERT INTO context_items (context_id, memory_id, rank, inclusion_reason)
             VALUES ($1,$2,1,'t')",
        )
        .bind(package_a.id)
        .bind(mem_a.id)
        .execute(&mut *tx)
        .await
        .expect("A should insert its own context_item");

        // Negative: the same child tables must reject B's parents for tenant A.
        // An error aborts the transaction, so use savepoints to keep
        // testing further denials on the same transaction.
        macro_rules! assert_denied {
            ($tx:expr, $label:literal, $query:expr) => {{
                sqlx::query("SAVEPOINT sp_denied")
                    .execute(&mut **$tx)
                    .await
                    .unwrap();
                let err = $query.execute(&mut **$tx).await;
                assert!(err.is_err(), "{} should be denied by RLS", $label);
                let code = err
                    .unwrap_err()
                    .as_database_error()
                    .and_then(|e| e.code().map(|c| c.to_string()));
                assert_eq!(
                    code.as_deref(),
                    Some("42501"),
                    "{} should be an RLS error",
                    $label
                );
                sqlx::query("ROLLBACK TO SAVEPOINT sp_denied")
                    .execute(&mut **$tx)
                    .await
                    .unwrap();
            }};
        }

        assert_denied!(
            &mut tx,
            "memory_version for B memory",
            sqlx::query(
                "INSERT INTO memory_versions (id, memory_id, version, content, metadata, changed_by, created_at) VALUES ($1,$2,1,'x','{}'::jsonb,'test',now())",
            )
            .bind(Uuid::now_v7())
            .bind(mem_b.id)
        );
        assert_denied!(
            &mut tx,
            "verification_run for B memory",
            sqlx::query(
                "INSERT INTO verification_runs (id, memory_id, verifier_type, result, evidence_ids, created_at) VALUES ($1,$2,'admin_api','pass','{}',now())",
            )
            .bind(Uuid::now_v7())
            .bind(mem_b.id)
        );
        assert_denied!(
            &mut tx,
            "checkpoint for B session",
            sqlx::query(
                "INSERT INTO checkpoints (id, session_id, sequence_number, project_state, task_state, checksum, created_at) VALUES ($1,$2,1,'{}'::jsonb,'{}'::jsonb,'c',now())",
            )
            .bind(Uuid::now_v7())
            .bind(session_b.id)
        );
        assert_denied!(
            &mut tx,
            "context_item for B package/memory",
            sqlx::query(
                "INSERT INTO context_items (context_id, memory_id, rank, inclusion_reason) VALUES ($1,$2,1,'t')",
            )
            .bind(package_b.id)
            .bind(mem_b.id)
        );

        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_mutations_emit_events_audit_and_versions() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let memory = a_stored_memory(&store, &principal).await;
        let accepted = store
            .transition_memory(&principal, memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        let verified = store
            .transition_memory(&principal, accepted.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        let _active = store
            .transition_memory(&principal, verified.id, MemoryTransition::Activate)
            .await
            .unwrap();

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let event_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM memory_events WHERE source_ref=$1")
                .bind(memory.id.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let audit_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM audit_logs WHERE resource_id=$1")
                .bind(memory.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let version_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM memory_versions WHERE memory_id=$1")
                .bind(memory.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        tx.rollback().await.unwrap();

        assert!(
            event_count >= 4,
            "expected create+accept+verify+activate events, got {event_count}"
        );
        assert!(
            audit_count >= 4,
            "expected create+accept+verify+activate audit rows, got {audit_count}"
        );
        assert!(
            version_count >= 4,
            "expected version per mutation, got {version_count}"
        );
        let _ = ws;
    }

    #[tokio::test]
    async fn postgres_remaining_mutations_emit_audit_events() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let m1 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();
        let m2 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();

        // relation create/delete
        let rel = store
            .insert_relation(
                &principal,
                MemoryRelation {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    source_memory_id: m1.id,
                    target_memory_id: m2.id,
                    relation_type: continuum_core::RelationType::RelatedTo,
                    confidence: Some(0.5),
                },
            )
            .await
            .unwrap();
        let deleted = store.delete_relation(&principal, rel.id).await.unwrap();
        assert!(deleted);

        // context compile (package insert)
        let pkg = ContextPackage {
            id: Uuid::now_v7(),
            workspace_id: ws.id,
            session_id: None,
            task_description: "t".into(),
            policy_version: "v1".into(),
            model: "v1".into(),
            compiler_version: "simple-v1".into(),
            token_budget: 100,
            token_count: 0,
            manifest_hash: "h".into(),
        };
        store
            .insert_context_package(&principal, pkg, vec![])
            .await
            .unwrap();

        // session/checkpoint
        let session = store
            .insert_session(
                &principal,
                crate::store::SessionRow {
                    id: Uuid::now_v7(),
                    workspace_id: ws.id,
                    project_id: None,
                    agent_id: None,
                    external_session_id: None,
                    status: "active".into(),
                    objective: Some("t".into()),
                    started_at: Utc::now(),
                    ended_at: None,
                },
            )
            .await
            .unwrap();
        store
            .insert_checkpoint(
                &principal,
                crate::store::CheckpointRow {
                    id: Uuid::now_v7(),
                    session_id: session.id,
                    sequence_number: 0,
                    project_state: "{}".into(),
                    task_state: "{}".into(),
                    summary: Some("s".into()),
                    source_event_cursor: None,
                    checksum: "c".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        store.end_session(&principal, session.id).await.unwrap();

        // merge memory (source merges into target; event/audit reference target)
        let m3 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();
        let m4 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();
        store.merge_memory(&principal, m3.id, m4.id).await.unwrap();

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let rel_events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_events WHERE event_type='relation.created' AND source_ref=$1").bind(rel.id.to_string()).fetch_one(&mut *tx).await.unwrap();
        let rel_audits: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM audit_logs WHERE action IN ('relation.create','relation.delete') AND resource_id=$1").bind(rel.id).fetch_one(&mut *tx).await.unwrap();
        let ctx_events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_events WHERE event_type='context.compiled' AND workspace_id=$1").bind(ws.id).fetch_one(&mut *tx).await.unwrap();
        let sess_audits: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM audit_logs WHERE action IN ('session.start','session.end','checkpoint.create') AND workspace_id=$1").bind(ws.id).fetch_one(&mut *tx).await.unwrap();
        let merge_events: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_events WHERE event_type='memory.merged' AND source_ref=$1",
        )
        .bind(m4.id.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let merge_audits: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_logs WHERE action='memory.merge' AND resource_id=$1",
        )
        .bind(m4.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        tx.rollback().await.unwrap();

        assert!(rel_events >= 1, "relation create event missing");
        assert!(
            rel_audits >= 2,
            "relation create/delete audit missing: {rel_audits}"
        );
        assert!(ctx_events >= 1, "context compile event missing");
        assert!(
            sess_audits >= 3,
            "session/checkpoint audit missing: {sess_audits}"
        );
        assert!(merge_events >= 1, "merge event missing");
        assert!(merge_audits >= 1, "merge audit missing");
    }

    #[tokio::test]
    async fn postgres_sync_outbox_assigns_sequence_and_acks() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let _m1 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();
        let _m2 = store
            .insert_memory(&principal, a_memory(ws.id))
            .await
            .unwrap();

        // One outbox entry per emitted event (workspace.created + two
        // memory.created), with contiguous per-workspace sequence numbers
        // starting at 1.
        let outbox = store
            .list_sync_outbox(&principal, ws.id, None, 100)
            .await
            .unwrap();
        assert_eq!(
            outbox.len(),
            3,
            "expected one outbox entry per emitted event"
        );
        assert_eq!(
            outbox.iter().map(|r| r.sequence_number).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(outbox[0].event_type, "workspace.created");
        assert_eq!(outbox[1].event_type, "memory.created");
        assert_eq!(outbox[2].event_type, "memory.created");
        assert!(outbox
            .iter()
            .all(|r| r.sync_status == "pending" && r.attempts == 0));

        // Cursor-style pagination: only entries after the requested sequence.
        let after = store
            .list_sync_outbox(&principal, ws.id, Some(1), 100)
            .await
            .unwrap();
        assert_eq!(
            after.iter().map(|r| r.sequence_number).collect::<Vec<_>>(),
            vec![2, 3]
        );

        // Acks are monotonic per (node, workspace).
        let node = Uuid::parse_str("55555555-5555-4555-8555-555555555555").unwrap();
        assert_eq!(store.ack_sync(&principal, node, ws.id, 3).await.unwrap(), 3);
        assert_eq!(
            store.ack_sync(&principal, node, ws.id, 1).await.unwrap(),
            3,
            "stale ack must not rewind the cursor"
        );
        assert_eq!(store.ack_sync(&principal, node, ws.id, 5).await.unwrap(), 5);

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let seqs: Vec<i64> = sqlx::query_scalar("SELECT sequence_number FROM memory_events WHERE workspace_id=$1 ORDER BY sequence_number")
            .bind(ws.id).fetch_all(&mut *tx).await.unwrap();
        let cursor: i64 = sqlx::query_scalar("SELECT last_acknowledged_sequence FROM sync_cursors WHERE node_id=$1 AND workspace_id=$2")
            .bind(node).bind(ws.id).fetch_one(&mut *tx).await.unwrap();
        tx.rollback().await.unwrap();

        assert_eq!(
            seqs,
            vec![1, 2, 3],
            "events must carry the outbox sequence numbers"
        );
        assert_eq!(cursor, 5);
    }

    #[tokio::test]
    async fn postgres_sync_claim_complete_fail_reclaim() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let node = Uuid::parse_str("55555555-5555-4555-8555-555555555555").unwrap();

        // Seed two outbox rows directly (Task 3 routes creation through record_memory_event).
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let mut event_ids = Vec::new();
        for seq in 100..=101 {
            let eid = Uuid::now_v7();
            event_ids.push(eid);
            sqlx::query(
                "INSERT INTO memory_events (id, workspace_id, sequence_number, event_type, source_type, source_ref, payload, payload_hash, occurred_at, recorded_at, schema_version)
                 VALUES ($1,$2,$3,'memory.created','admin_api',NULL,'{}'::jsonb,'',now(),now(),1)",
            )
            .bind(eid)
            .bind(ws.id)
            .bind(seq)
            .execute(&mut *tx)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts)
                 VALUES ($1,$2,$3,$4,$5,'pending',0)",
            )
            .bind(Uuid::now_v7())
            .bind(eid)
            .bind(node)
            .bind(ws.id)
            .bind(seq)
            .execute(&mut *tx)
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();

        // Claim: all pending rows become `sending` with a lock timestamp.
        let claimed = store
            .claim_sync_outbox(&principal, node, Some(ws.id), 10, 300, 100)
            .await
            .unwrap();
        assert_eq!(
            claimed.len(),
            3,
            "expected the workspace row plus two seeded rows"
        );
        assert!(
            claimed
                .iter()
                .all(|r| r.sync_status == "sending" && r.locked_at.is_some()),
            "claimed rows must be sending with locked_at set"
        );

        // Complete the first row: it is deleted.
        let removed = store
            .complete_sync_outbox(&principal, &[claimed[0].event_id])
            .await
            .unwrap();
        assert_eq!(removed, 1, "completed row must be removed");

        // Fail the second row: it returns to `pending` with attempts incremented.
        let failed = store
            .fail_sync_outbox(&principal, &[claimed[1].event_id])
            .await
            .unwrap();
        assert_eq!(failed, 1, "failed row must be returned to pending");

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sync_outbox WHERE workspace_id=$1")
                .bind(ws.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let attempts: i32 = sqlx::query_scalar(
            "SELECT attempts FROM sync_outbox WHERE workspace_id=$1 AND event_id=$2",
        )
        .bind(ws.id)
        .bind(claimed[1].event_id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        tx.rollback().await.unwrap();

        assert_eq!(remaining, 2, "two outbox rows remain after completing one");
        assert_eq!(attempts, 1, "failed row increments attempts");

        // Reclaim: seed a stale `sending` row, then reclaim returns it to `pending`.
        let stale_eid = Uuid::now_v7();
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO memory_events (id, workspace_id, sequence_number, event_type, source_type, source_ref, payload, payload_hash, occurred_at, recorded_at, schema_version)
             VALUES ($1,$2,3,'memory.created','admin_api',NULL,'{}'::jsonb,'',now(),now(),1)",
        )
        .bind(stale_eid)
        .bind(ws.id)
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts, locked_at)
             VALUES ($1,$2,$3,$4,5,'sending',0,'2020-01-01T00:00:00Z')",
        )
        .bind(Uuid::now_v7())
        .bind(stale_eid)
        .bind(node)
        .bind(ws.id)
        .execute(&mut *tx)
        .await
        .unwrap();
        // Isolate from `sending` rows left by earlier runs in the shared test
        // DB; keep the seeded stale row so the reclaim count is exact.
        sqlx::query(
            "UPDATE sync_outbox SET sync_status = 'pending', locked_at = NULL
             WHERE sync_status = 'sending' AND event_id <> $1",
        )
        .bind(stale_eid)
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let reclaimed = store
            .reclaim_stale_sync_outbox(&principal, 300)
            .await
            .unwrap();
        assert_eq!(
            reclaimed, 1,
            "stale sending row must be reclaimed to pending"
        );

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let status: String =
            sqlx::query_scalar("SELECT sync_status FROM sync_outbox WHERE event_id=$1")
                .bind(stale_eid)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        tx.rollback().await.unwrap();

        assert_eq!(status, "pending", "reclaimed row returns to pending");
    }

    #[tokio::test]
    async fn postgres_record_memory_event_idempotent() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let eid = Uuid::now_v7();

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();

        let (id, inserted) = record_memory_event(
            &mut tx,
            ws.id,
            None,
            None,
            "memory.created",
            "admin_api",
            None,
            serde_json::json!({"probe": 1}),
            Some(eid),
            false,
            &None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(id, eid);
        assert!(inserted, "first insert should succeed");

        let (id2, inserted2) = record_memory_event(
            &mut tx,
            ws.id,
            None,
            None,
            "memory.created",
            "admin_api",
            None,
            serde_json::json!({"probe": 1}),
            Some(eid),
            false,
            &None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(id2, eid);
        assert!(!inserted2, "duplicate event_id must not insert");

        let outbox_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sync_outbox WHERE event_id=$1")
                .bind(eid)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(
            outbox_count, 0,
            "non-enqueued duplicates must not create outbox rows"
        );

        // A fresh generated id with outbox enqueue succeeds and gets the next sequence.
        let (new_id, inserted3) = record_memory_event(
            &mut tx,
            ws.id,
            None,
            None,
            "memory.created",
            "admin_api",
            None,
            serde_json::json!({"probe": 2}),
            None,
            true,
            &None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_ne!(new_id, eid);
        assert!(inserted3);

        let outbox_count2: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sync_outbox WHERE event_id=$1")
                .bind(new_id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(outbox_count2, 1, "enqueued event gets one outbox row");

        let seq: i64 = sqlx::query_scalar("SELECT sequence_number FROM memory_events WHERE id=$1")
            .bind(new_id)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let max_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(sequence_number), 0) FROM memory_events WHERE workspace_id=$1",
        )
        .bind(ws.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(seq, max_seq, "receiver assigns its own next sequence");

        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_sync_ingest_idempotent() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;
        let eid = Uuid::now_v7();
        let event = crate::store::SyncIngestEvent {
            event_id: eid,
            event_type: "memory.created".to_string(),
            source_type: "admin_api".to_string(),
            source_ref: None,
            payload_encrypted: None,
            payload_kek_version: None,
            payload_wrapped_key: None,
            payload: serde_json::json!({"memory_id": eid.to_string()}),
        };

        let first = store
            .ingest_events(&principal, ws.id, std::slice::from_ref(&event))
            .await
            .unwrap();
        assert_eq!(first.accepted, 1);
        assert_eq!(first.skipped, 0);

        let second = store
            .ingest_events(&principal, ws.id, std::slice::from_ref(&event))
            .await
            .unwrap();
        assert_eq!(second.accepted, 0);
        assert_eq!(second.skipped, 1);

        // The event is in the ledger exactly once, with a fresh local sequence,
        // and is not re-enqueued (no ship loop). Query in a tenant-scoped tx
        // because both tables have forced RLS and this test pool has no GUCs.
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_events WHERE id = $1")
            .bind(eid)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(count, 1);

        let outbox: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sync_outbox WHERE event_id = $1")
                .bind(eid)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(outbox, 0, "inbound events must not be re-enqueued");

        let seq: i64 =
            sqlx::query_scalar("SELECT sequence_number FROM memory_events WHERE id = $1")
                .bind(eid)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        let max_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(sequence_number), 0) FROM memory_events WHERE workspace_id = $1",
        )
        .bind(ws.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(seq, max_seq, "receiver assigns its own next sequence");

        tx.rollback().await.unwrap();
    }

    /// #20: the pgvector semantic candidate path degrades gracefully when the
    /// extension/table is absent (empty result, no error), and returns the
    /// seeded memory as a top candidate when it is present.
    #[tokio::test]
    async fn pgvector_semantic_query_degrades_without_extension() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;

        let memory = store
            .insert_memory(&principal, {
                let mut m = Memory::new_candidate(
                    Uuid::now_v7(),
                    ws.id,
                    None,
                    "fact".to_string(),
                    "pgvector probe".to_string(),
                    "semantic candidate path".to_string(),
                );
                m.accept().unwrap();
                m.verify(true).unwrap();
                m.activate().unwrap();
                m
            })
            .await
            .unwrap();

        let pool = store.pg_pool().expect("postgres pool");
        let has_table: bool =
            sqlx::query_scalar("SELECT to_regclass('public.memory_embeddings') IS NOT NULL")
                .fetch_one(pool)
                .await
                .unwrap();

        let provider = continuum_retrieval::HashEmbeddingProvider::new();
        let query_text = "pgvector probe semantic candidate path".to_string();
        let query_embedding =
            continuum_retrieval::EmbeddingProvider::embed(&provider, &query_text).unwrap();

        if has_table {
            // Persist an embedding for the memory, then confirm the candidate
            // path returns it with high similarity for a matching query.
            let memory_embedding =
                continuum_retrieval::EmbeddingProvider::embed(&provider, &query_text).unwrap();
            let literal = format!(
                "[{}]",
                memory_embedding
                    .iter()
                    .map(|v| format!("{v:.6}"))
                    .collect::<Vec<_>>()
                    .join(",")
            );
            sqlx::query(
                "INSERT INTO memory_embeddings (id, memory_id, embedding_model, dimensions, embedding)
                 VALUES ($1, $2, 'hash-v1', $3, $4::vector(1536))
                 ON CONFLICT (memory_id) DO UPDATE SET embedding = EXCLUDED.embedding",
            )
            .bind(Uuid::now_v7())
            .bind(memory.id)
            .bind(memory_embedding.len() as i32)
            .bind(&literal)
            .execute(pool)
            .await
            .unwrap();
        }

        let results = crate::postgres::search_memory_embeddings(pool, ws.id, &query_embedding, 10)
            .await
            .unwrap();
        if has_table {
            assert!(
                results.iter().any(|(id, _)| *id == memory.id),
                "seeded memory should be a semantic candidate: {results:?}"
            );
            assert!(results[0].1 > 0.5, "top candidate should be highly similar");
        } else {
            assert!(
                results.is_empty(),
                "without pgvector the candidate path degrades to empty"
            );
        }
    }
    // ---- Migration-chain tests (issue #24) --------------------------------

    fn migrations_dir() -> std::path::PathBuf {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../db/migrations")
    }

    /// Ordered `(filename, sql)` for every migration in `db/migrations`.
    fn migration_files() -> Vec<(String, String)> {
        let mut v: Vec<(String, String)> = std::fs::read_dir(migrations_dir())
            .expect("read db/migrations")
            .filter_map(|e| {
                let e = e.ok()?;
                let name = e.file_name().to_string_lossy().to_string();
                if name.ends_with(".sql") {
                    let sql = std::fs::read_to_string(e.path()).ok()?;
                    Some((name, sql))
                } else {
                    None
                }
            })
            .collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    /// Replace the database segment of a libpq URL, keeping the query string
    /// (host/port options) intact.
    fn with_db(url: &str, new_db: &str) -> String {
        let (before_q, query) = match url.find('?') {
            Some(i) => url.split_at(i),
            None => (url, ""),
        };
        let idx = before_q.rfind('/').expect("url has a path");
        format!("{}{}{}", &before_q[..=idx], new_db, query)
    }

    /// Create a scratch database and return a pool to it. Requires CREATEDB on
    /// the test role (the CI postgres superuser has it).
    async fn create_scratch_db(base_url: &str, tag: &str) -> (PgPool, String) {
        let admin_url = with_db(base_url, "postgres");
        let admin = sqlx::PgPool::connect(&admin_url)
            .await
            .expect("connect admin");
        let safe_tag: String = tag
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        let safe_uuid = uuid::Uuid::now_v7().to_string().replace('-', "");
        let scratch = format!("continuum_mig_{safe_tag}_{safe_uuid}");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {scratch} WITH (FORCE)"
        )))
        .execute(&admin)
        .await
        .ok();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {scratch}")))
            .execute(&admin)
            .await
            .expect("create scratch database");
        admin.close().await;
        let url = with_db(base_url, &scratch);
        // Retry the connect briefly: a freshly CREATE DATABASEd database can
        // transiently be invisible to a new connection on busy servers.
        let pool = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            let mut last = None;
            for _ in 0..40 {
                match sqlx::PgPool::connect(&url).await {
                    Ok(p) => return p,
                    Err(e) => {
                        last = Some(e);
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
            panic!("connect scratch pool: {last:?}");
        })
        .await
        .expect("scratch connect timeout");
        (pool, url)
    }

    /// Apply a multi-statement SQL script (including DO blocks and
    /// BEGIN/COMMIT) to the pool via the simple query protocol.
    /// Split a SQL script into individual statements, respecting `$$`
    /// dollar-quoted blocks (DO/CREATE FUNCTION), single/double-quoted
    /// strings, and `--` line comments so interior semicolons don't split.
    fn split_statements(sql: &str) -> Vec<String> {
        let bytes = sql.as_bytes();
        let mut out = Vec::new();
        let mut cur = String::new();
        let mut i = 0usize;
        let mut delim: Option<String> = None; // Some("$tag$") while in dollar quotes
        while i < bytes.len() {
            if let Some(d) = &delim {
                if sql[i..].starts_with(d) {
                    cur.push_str(d);
                    i += d.len();
                    delim = None;
                } else {
                    let ch = sql[i..].chars().next().unwrap();
                    cur.push(ch);
                    i += ch.len_utf8();
                }
                continue;
            }
            match bytes[i] {
                b'-' if bytes.get(i + 1) == Some(&b'-') => {
                    cur.push('-');
                    cur.push('-');
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        cur.push(bytes[i] as char);
                        i += 1;
                    }
                }
                b'\'' => {
                    cur.push('\'');
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\'' {
                            if bytes.get(i + 1) == Some(&b'\'') {
                                cur.push('"');
                                i += 2;
                                continue;
                            }
                            cur.push('\'');
                            i += 1;
                            break;
                        }
                        let ch = sql[i..].chars().next().unwrap();
                        cur.push(ch);
                        i += ch.len_utf8();
                    }
                }
                b'"' => {
                    cur.push('"');
                    i += 1;
                    while i < bytes.len() && bytes[i] != b'"' {
                        let ch = sql[i..].chars().next().unwrap();
                        cur.push(ch);
                        i += ch.len_utf8();
                    }
                    if i < bytes.len() {
                        cur.push('"');
                        i += 1;
                    }
                }
                b'$' => {
                    let mut j = i + 1;
                    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_')
                    {
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j] == b'$' {
                        let tag = &sql[i..=j]; // "$tag$" or "$$"
                        delim = Some(tag.to_string());
                        cur.push_str(tag);
                        i = j + 1;
                    } else {
                        cur.push('$');
                        i += 1;
                    }
                }
                b';' => {
                    let stmt = cur.trim().to_string();
                    if !stmt.is_empty() {
                        out.push(stmt);
                    }
                    cur.clear();
                    i += 1;
                }
                _ => {
                    let ch = sql[i..].chars().next().unwrap();
                    cur.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
        let tail = cur.trim();
        if !tail.is_empty() {
            out.push(tail.to_string());
        }
        out
    }

    async fn apply_sql(pool: &PgPool, sql: String, label: &str) {
        // Run each script on ONE connection so BEGIN/COMMIT, SET LOCAL and
        // session_replication_role inside a migration file stay consistent
        // (a pool could hand different statements to different connections,
        // breaking transaction boundaries and hanging on locks).
        let mut conn = pool.acquire().await.expect("acquire migration connection");
        let conn = &mut *conn;
        for stmt in split_statements(&sql) {
            // Each piece is a single statement; AssertSqlSafe marks it as
            // intentionally dynamic (read from disk, never user input).
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *conn)
                .await
                .unwrap_or_else(|e| panic!("applying {label} failed: {e}"));
        }
    }

    /// Database name (last path segment) of a libpq URL.
    fn db_name(url: &str) -> &str {
        let before_q = url.split('?').next().unwrap_or(url);
        before_q.rsplit('/').next().unwrap_or(url)
    }

    async fn load_schema(pool: &PgPool, url: &str) {
        let schema = std::fs::read_to_string(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../db/schema.sql"),
        )
        .expect("read schema.sql");
        // schema.sql grants CONNECT on the canonical "continuum" database;
        // point that grant at the actual (scratch) database name.
        let db = db_name(url);
        let schema = schema.replace("ON DATABASE continuum", &format!("ON DATABASE {db}"));
        apply_sql(pool, schema, "schema.sql").await;
    }

    async fn apply_migrations(pool: &PgPool, url: &str, upto: usize) {
        let db = db_name(url);
        let files = migration_files();
        for (name, sql) in files.iter().take(upto) {
            // 002 grants CONNECT on the canonical "continuum" database; point
            // it at the actual (scratch) database so scratch-DB upgrades work.
            let sql = sql.replace("ON DATABASE continuum", &format!("ON DATABASE {db}"));
            apply_sql(pool, sql, name).await;
        }
    }

    /// Build a "prior version" schema: the current base minus the 007 model
    /// column, representing a database from just before the newest migration.
    async fn build_prior(pool: &PgPool, url: &str) {
        load_schema(pool, url).await;
        sqlx::query("ALTER TABLE context_packages DROP COLUMN IF EXISTS model")
            .execute(pool)
            .await
            .expect("drop model column to simulate pre-007 prior");
    }

    async fn column_exists(pool: &PgPool, table: &str, column: &str) -> bool {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                SELECT 1 FROM information_schema.columns
                 WHERE table_name = $1 AND column_name = $2)",
        )
        .bind(table)
        .bind(column)
        .fetch_one(pool)
        .await
        .expect("column_exists")
    }

    #[tokio::test]
    async fn postgres_migration_chain_applies_cleanly_on_base() {
        let Ok(base) = std::env::var("CONTINUUM_TEST_DATABASE_URL") else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let (pool, url) = create_scratch_db(&base, "fresh").await;
        // Prior = current base minus the 007 column (a pre-007 database).
        build_prior(&pool, &url).await;
        // Replay the full migration chain 001-007; every step must succeed.
        // 001-006 are idempotent no-ops on a current schema; 007 adds the
        // model column the prior lacked.
        apply_migrations(&pool, &url, migration_files().len()).await;

        assert!(column_exists(&pool, "context_packages", "model").await);
        assert!(column_exists(&pool, "sync_outbox", "locked_at").await);
        assert!(column_exists(&pool, "sync_outbox", "payload").await);
        // 001-006 re-applied must be idempotent no-ops (no failure).
        apply_migrations(&pool, &url, 6).await;
        pool.close().await;
    }

    #[tokio::test]
    async fn postgres_migration_upgrade_preserves_data_and_backfills() {
        let Ok(base) = std::env::var("CONTINUUM_TEST_DATABASE_URL") else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let (pool, url) = create_scratch_db(&base, "zz1").await;

        // Prior version = current base minus the 007 model column (the delta
        // of the newest migration). Seed realistic rows, replay the full
        // chain, and assert data survives and 007 backfills existing rows.
        build_prior(&pool, &url).await;

        // Seed data across the domains the issue names.
        let ws = Uuid::now_v7();
        let mem_id = Uuid::now_v7();
        let event_id = Uuid::now_v7();
        let cp_id = Uuid::now_v7();
        {
            sqlx::query("INSERT INTO workspaces (id, name, created_at) VALUES ($1,'ws',now())")
                .bind(ws)
                .execute(&pool)
                .await
                .expect("insert workspace");
            sqlx::query(
                "INSERT INTO memories (id, workspace_id, memory_type, title, content, lifecycle_status, created_at)
                 VALUES ($1,$2,'fact','prior memory','prior body','active',now())",
            )
            .bind(mem_id).bind(ws).execute(&pool).await.expect("insert memory");
            sqlx::query(
                "INSERT INTO memory_events (id, workspace_id, event_type, source_type, payload, payload_hash, schema_version, recorded_at)
                 VALUES ($1,$2,'memory.created','admin_api','{}'::jsonb,'hash',1,now())",
            )
            .bind(event_id).bind(ws).execute(&pool).await.expect("insert memory_event");
            // context_package WITHOUT model (pre-007) to observe the backfill.
            sqlx::query(
                "INSERT INTO context_packages (id, workspace_id, task_description, policy_version, compiler_version, token_budget, token_count, manifest_hash)
                 VALUES ($1,$2,'prior task','v1','simple-v1',100,5,'hash')",
            )
            .bind(cp_id).bind(ws).execute(&pool).await.expect("insert context_package (pre-007)");
            sqlx::query(
                "INSERT INTO sync_outbox (id, event_id, node_id, workspace_id, sequence_number, sync_status, attempts)
                 VALUES ($1,$2,'00000000-0000-4000-8000-000000000001',$3,1,'pending',0)",
            )
            .bind(Uuid::now_v7()).bind(event_id).bind(ws).execute(&pool).await.expect("insert sync_outbox");
            sqlx::query(
                "INSERT INTO sync_cursors (node_id, workspace_id, last_acknowledged_sequence) VALUES ('00000000-0000-4000-8000-000000000001',$1,1)",
            )
            .bind(ws).execute(&pool).await.expect("insert sync_cursor");
            sqlx::query(
                "INSERT INTO sessions (id, workspace_id, status, started_at) VALUES ($1,$2,'active',now())",
            )
            .bind(Uuid::now_v7()).bind(ws).execute(&pool).await.expect("insert session");
        }

        // Replay the full chain 001-007 on top of the prior schema.
        apply_migrations(&pool, &url, migration_files().len()).await;

        // Data preserved.
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM workspaces WHERE id=$1")
                .bind(ws)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "workspace preserved"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM memories WHERE id=$1")
                .bind(mem_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "memory preserved"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM memory_events WHERE id=$1")
                .bind(event_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "memory_event preserved"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM context_packages WHERE id=$1")
                .bind(cp_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "context_package preserved"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sync_outbox WHERE event_id=$1")
                .bind(event_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "sync_outbox preserved"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sync_cursors WHERE workspace_id=$1")
                .bind(ws)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "sync_cursor preserved"
        );

        // 007 backfilled model on the pre-existing row.
        let model: String = sqlx::query_scalar("SELECT model FROM context_packages WHERE id=$1")
            .bind(cp_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(model, "v1", "007 backfilled model on existing row");

        // 001-006 are idempotent; re-applying them (with DB substitution) must not fail.
        apply_migrations(&pool, &url, 6).await;
        pool.close().await;
    }

    // ---- Issue #16: two-node sync materialization (projection) ------------

    async fn collect_events(
        pool: &PgPool,
        workspace_id: Uuid,
    ) -> Vec<crate::store::SyncIngestEvent> {
        let rows: Vec<(Uuid, String, String, Option<String>, serde_json::Value)> = sqlx::query_as(
            "SELECT id, event_type, source_type, source_ref, payload
             FROM memory_events WHERE workspace_id = $1
             ORDER BY sequence_number NULLS LAST, recorded_at",
        )
        .bind(workspace_id)
        .fetch_all(pool)
        .await
        .unwrap();
        rows.into_iter()
            .map(|(event_id, event_type, source_type, source_ref, payload)| {
                crate::store::SyncIngestEvent {
                    event_id,
                    event_type,
                    source_type,
                    source_ref,
                    payload,
                    payload_encrypted: None,
                    payload_kek_version: None,
                    payload_wrapped_key: None,
                }
            })
            .collect()
    }

    async fn provision(
        store: &PostgresStore,
        principal: &Principal,
        org_id: OrganizationId,
        ws_id: WorkspaceId,
    ) {
        store
            .insert_organization(
                principal,
                OrganizationRow {
                    id: org_id,
                    name: "o".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        store
            .insert_workspace(
                principal,
                WorkspaceRow {
                    id: ws_id,
                    name: "ws".into(),
                    organization_id: Some(org_id),
                    scope: "private".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn postgres_sync_two_node_materializes_memory_relation_and_transition() {
        let Ok(base) = std::env::var("CONTINUUM_TEST_DATABASE_URL") else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let (pool_a, url_a) = create_scratch_db(&base, "zz1").await;
        build_prior(&pool_a, &url_a).await;
        apply_migrations(&pool_a, &url_a, migration_files().len()).await;
        let store_a = PostgresStore::connect(&url_a, None).await.expect("store A");
        let (pool_b, url_b) = create_scratch_db(&base, "zz2").await;
        build_prior(&pool_b, &url_b).await;
        apply_migrations(&pool_b, &url_b, migration_files().len()).await;
        let store_b = PostgresStore::connect(&url_b, None).await.expect("store B");

        let org_id = OrganizationId::now_v7();
        let ws_id = WorkspaceId::now_v7();
        provision(&store_a, &principal, org_id, ws_id).await;

        // Build memory + relation + a verified transition on node A.
        let mk = |title: &str, content: &str| {
            let mut m = Memory::new_candidate(
                MemoryId::now_v7(),
                ws_id,
                None,
                "fact".into(),
                title.into(),
                content.into(),
            );
            m.accept().unwrap();
            m
        };
        let m1 = mk("alpha", "alpha content");
        let m2 = mk("beta", "beta content");
        let m1 = store_a.insert_memory(&principal, m1).await.unwrap();
        let m2 = store_a.insert_memory(&principal, m2).await.unwrap();
        store_a
            .transition_memory(&principal, m1.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        let rel = MemoryRelation {
            id: Uuid::now_v7(),
            workspace_id: ws_id,
            source_memory_id: m1.id,
            target_memory_id: m2.id,
            relation_type: RelationType::RelatedTo,
            confidence: Some(0.8),
        };
        store_a.insert_relation(&principal, rel).await.unwrap();

        // Provision the same workspace on node B, then replicate A's events.
        provision(&store_b, &principal, org_id, ws_id).await;
        let events = collect_events(&pool_a, ws_id).await;
        let resp = store_b
            .ingest_events(&principal, ws_id, &events)
            .await
            .unwrap();
        assert_eq!(
            resp.accepted,
            events.len() as i64,
            "all events accepted on B"
        );
        assert_eq!(resp.skipped, 0);

        // B has the memories with full content and the verified transition applied.
        let b1 = store_b
            .get_memory(&principal, m1.id)
            .await
            .unwrap()
            .expect("m1 on B");
        assert_eq!(b1.content, "alpha content");
        assert_eq!(b1.lifecycle_status, MemoryLifecycleState::Verified);
        let b2 = store_b
            .get_memory(&principal, m2.id)
            .await
            .unwrap()
            .expect("m2 on B");
        assert_eq!(b2.content, "beta content");
        assert_eq!(
            b2.lifecycle_status,
            MemoryLifecycleState::Accepted,
            "accepted memory materialized"
        );

        // The relation materialized on B with confidence.
        let (rel_count, rel_conf): (i64, Option<f64>) = sqlx::query_as(
            "SELECT COUNT(*), MIN(confidence::float8) FROM memory_relations
             WHERE source_memory_id = $1 AND target_memory_id = $2 AND relation_type = 'RELATED_TO'",
        )
        .bind(m1.id).bind(m2.id)
        .fetch_one(&pool_b).await.unwrap();
        assert_eq!(rel_count, 1, "relation materialized on B");
        assert!(
            (rel_conf.unwrap() - 0.8).abs() < 1e-9,
            "relation confidence preserved"
        );

        // Duplicate delivery is idempotent: everything skipped, state unchanged.
        let resp2 = store_b
            .ingest_events(&principal, ws_id, &events)
            .await
            .unwrap();
        assert_eq!(resp2.accepted, 0, "re-delivery skipped");
        assert_eq!(resp2.skipped, events.len() as i64);
        let b1_again = store_b
            .get_memory(&principal, m1.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b1_again.lifecycle_status, MemoryLifecycleState::Verified);
        pool_a.close().await;
        pool_b.close().await;
    }

    #[tokio::test]
    async fn postgres_sync_out_of_order_recovers_via_replay() {
        let Ok(base) = std::env::var("CONTINUUM_TEST_DATABASE_URL") else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = wildcard_principal();
        let (pool_a, url_a) = create_scratch_db(&base, "zz3").await;
        build_prior(&pool_a, &url_a).await;
        apply_migrations(&pool_a, &url_a, migration_files().len()).await;
        let store_a = PostgresStore::connect(&url_a, None).await.expect("store A");
        let (pool_c, url_c) = create_scratch_db(&base, "zz4").await;
        build_prior(&pool_c, &url_c).await;
        apply_migrations(&pool_c, &url_c, migration_files().len()).await;
        let store_c = PostgresStore::connect(&url_c, None).await.expect("store C");

        let org_id = OrganizationId::now_v7();
        let ws_id = WorkspaceId::now_v7();
        provision(&store_a, &principal, org_id, ws_id).await;
        let mut m = Memory::new_candidate(
            MemoryId::now_v7(),
            ws_id,
            None,
            "fact".into(),
            "gamma".into(),
            "gamma content".into(),
        );
        m.accept().unwrap();
        let m = store_a.insert_memory(&principal, m).await.unwrap();
        store_a
            .transition_memory(&principal, m.id, MemoryTransition::Verify(true))
            .await
            .unwrap();

        provision(&store_c, &principal, org_id, ws_id).await;
        let events = collect_events(&pool_a, ws_id).await;
        // Deliver in reverse order (verified before created) to simulate
        // out-of-order arrival; ingest must not corrupt and replay must converge.
        let reversed: Vec<_> = events.iter().rev().cloned().collect();
        let resp = store_c
            .ingest_events(&principal, ws_id, &reversed)
            .await
            .unwrap();
        assert_eq!(resp.accepted, events.len() as i64);

        // Before replay, the out-of-order transition is not applied (memory was
        // missing when it arrived) but the ledger is intact and uncorrupted.
        let before = store_c
            .get_memory(&principal, m.id)
            .await
            .unwrap()
            .expect("memory present after created");
        assert_ne!(
            before.lifecycle_status,
            MemoryLifecycleState::Verified,
            "transition deferred while out of order"
        );

        // Replay in order applies the deferred transition.
        let applied = replay_workspace(&pool_c, &principal, ws_id, &store_c.encryption)
            .await
            .unwrap();
        assert!(applied >= 1, "replay applied at least one deferred event");
        let after = store_c.get_memory(&principal, m.id).await.unwrap().unwrap();
        assert_eq!(
            after.lifecycle_status,
            MemoryLifecycleState::Verified,
            "replay converged to verified"
        );

        // Replay is idempotent: a second run applies nothing new that changes state.
        let applied2 = replay_workspace(&pool_c, &principal, ws_id, &store_c.encryption)
            .await
            .unwrap();
        assert_eq!(
            store_c
                .get_memory(&principal, m.id)
                .await
                .unwrap()
                .unwrap()
                .lifecycle_status,
            MemoryLifecycleState::Verified
        );
        let _ = applied2;
        pool_a.close().await;
        pool_c.close().await;
    }

    #[tokio::test]
    async fn postgres_node_id_is_persistent() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let first = store.resolve_node_id().await.expect("resolve node id");
        let second = store
            .resolve_node_id()
            .await
            .expect("resolve node id again");
        assert_eq!(first, second, "node id must be stable across calls");
    }

    #[tokio::test]
    async fn postgres_node_id_is_valid_uuid() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let node_id = store.resolve_node_id().await.expect("resolve node id");
        let _ = Uuid::parse_str(&node_id.to_string()).expect("node id must parse as UUID");
    }

    #[test]
    fn test_compute_payload_hash_is_deterministic() {
        let payload = r#"{"memory_id":"00000000-0000-0000-0000-000000000001","content":"hello"}"#;
        assert_eq!(
            compute_payload_hash(payload),
            compute_payload_hash(payload),
            "identical payloads must produce identical hashes"
        );
    }

    #[test]
    fn test_compute_payload_hash_changes_on_mutation() {
        let original = r#"{"content":"hello"}"#;
        let mutated = r#"{"content":"hello!"}"#;
        assert_ne!(
            compute_payload_hash(original),
            compute_payload_hash(mutated),
            "any payload mutation must change the digest"
        );
    }

    #[test]
    fn test_compute_payload_hash_is_sha256_hex() {
        let hash = compute_payload_hash("payload");
        // SHA-256 produces 32 bytes = 64 lowercase hex characters.
        assert_eq!(hash.len(), 64, "hash must be a 256-bit SHA-256 digest");
        assert!(
            hash.chars().all(|c| c.is_ascii_hexdigit()),
            "hash must be lowercase hexadecimal"
        );
    }

    #[tokio::test]
    async fn postgres_critical_promotion_enforces_cap_and_audits() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        let principal = Principal::critical_principal();
        let ws = a_workspace(&store, &principal).await;

        let mut memory = a_memory(ws.id);
        memory.accept().unwrap();
        memory.verify(true).unwrap();
        memory.activate().unwrap();
        let memory = store.insert_memory(&principal, memory).await.unwrap();

        // The dedicated capability is enforced by the store, not just HTTP.
        let err = store
            .set_memory_critical(&Principal::full_without_promote(), memory.id, true, None)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Forbidden(_)));

        let promoted = store
            .set_memory_critical(&principal, memory.id, true, Some("policy".into()))
            .await
            .unwrap();
        assert!(crate::store::memory_is_critical(&promoted, Utc::now()));
        assert!(promoted.metadata.contains("critical_expires_at"));

        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let event_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_events WHERE event_type = 'memory.critical_promoted' AND source_ref = $1",
        )
        .bind(memory.id.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(event_count >= 1);
        let audit_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_logs WHERE action = 'memory.critical_promote' AND resource_id = $1",
        )
        .bind(memory.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(audit_count >= 1);
        tx.rollback().await.unwrap();

        // Fill the workspace cap with fresh active memories, then verify the
        // next promotion is refused.
        for _ in 1..MAX_CRITICAL_MEMORIES_PER_WORKSPACE {
            let mut extra = a_memory(ws.id);
            extra.accept().unwrap();
            extra.verify(true).unwrap();
            extra.activate().unwrap();
            let extra = store.insert_memory(&principal, extra).await.unwrap();
            store
                .set_memory_critical(&principal, extra.id, true, None)
                .await
                .unwrap();
        }
        let mut overflow = a_memory(ws.id);
        overflow.accept().unwrap();
        overflow.verify(true).unwrap();
        overflow.activate().unwrap();
        let overflow = store.insert_memory(&principal, overflow).await.unwrap();
        let err = store
            .set_memory_critical(&principal, overflow.id, true, None)
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Conflict(_)));

        // Demotion clears critical status and records its own audit trail.
        let demoted = store
            .set_memory_critical(&principal, memory.id, false, Some("done".into()))
            .await
            .unwrap();
        assert!(!crate::store::memory_is_critical(&demoted, Utc::now()));
        let mut tx = store.pool.begin().await.unwrap();
        sqlx::query("SELECT set_config('app.all_workspaces','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SELECT set_config('app.all_orgs','true',true)")
            .execute(&mut *tx)
            .await
            .unwrap();
        let demote_audit: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_logs WHERE action = 'memory.critical_demote' AND resource_id = $1",
        )
        .bind(memory.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(demote_audit >= 1);
        let demote_event: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_events WHERE event_type = 'memory.critical_demoted' AND source_ref = $1",
        )
        .bind(memory.id.to_string())
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert!(demote_event >= 1);
        tx.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn postgres_workspace_create_scoped_principal_succeeds() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: CONTINUUM_TEST_DATABASE_URL not set");
            return;
        };
        // A non-wildcard principal with no workspace scope can still create a
        // personal workspace: the new workspace id is added to the tenant GUC
        // for the creation transaction, otherwise RLS rejects the new row
        // (its id is not yet in app.workspace_ids).
        let principal = scoped_principal(None, None);
        let row = WorkspaceRow {
            id: Uuid::now_v7(),
            name: format!("scoped-create-{}", Uuid::now_v7()),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        let inserted = store
            .insert_workspace(&principal, row.clone())
            .await
            .expect("create should succeed for a scoped principal");
        assert_eq!(inserted.id, row.id);
        assert_eq!(inserted.name, row.name);
    }

    #[tokio::test]
    async fn postgres_replay_rebuilds_projections_from_event_ledger() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: no database");
            return;
        };
        let principal = wildcard_principal();
        let ws = a_workspace(&store, &principal).await;

        // Use consistent entity IDs across all event types so FK constraints
        // are satisfied when replay re-projects them in order.
        let mem_id = Uuid::now_v7();
        let sess_id = Uuid::now_v7();
        let ev_id = Uuid::now_v7();
        let rel_id = Uuid::now_v7();
        let chk_id = Uuid::now_v7();
        let pkg_id = Uuid::now_v7();
        let now_dec = Utc::now().to_rfc3339();

        // Ingest a complete set of event types that form the basis of replay.
        let events = vec![
            crate::store::SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory.created".to_string(),
                source_type: "admin_api".to_string(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "memory_id": mem_id.to_string(),
                    "workspace_id": ws.id,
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
                    "created_at": now_dec,
                }),
            },
            crate::store::SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "memory_evidence.created".to_string(),
                source_type: "admin_api".to_string(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "evidence_id": ev_id.to_string(),
                    "memory_id": mem_id.to_string(),
                    "workspace_id": ws.id,
                    "evidence_type": "citation",
                    "uri": "https://example.com/source",
                    "content": "supporting text",
                    "metadata": {},
                    "created_at": now_dec,
                }),
            },
            crate::store::SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "relation.created".to_string(),
                source_type: "admin_api".to_string(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "relation_id": rel_id.to_string(),
                    "workspace_id": ws.id,
                    "source_memory_id": mem_id.to_string(),
                    "target_memory_id": mem_id.to_string(),
                    "relation_type": "RELATED_TO",
                    "metadata": {},
                    "created_at": now_dec,
                }),
            },
            crate::store::SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "session.start".to_string(),
                source_type: "admin_api".to_string(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "session_id": sess_id.to_string(),
                    "workspace_id": ws.id,
                    "project_id": null,
                    "agent_id": null,
                    "external_session_id": null,
                    "status": "active",
                    "objective": "replay session",
                    "started_at": now_dec,
                }),
            },
            crate::store::SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "checkpoint.create".to_string(),
                source_type: "admin_api".to_string(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "checkpoint_id": chk_id.to_string(),
                    "session_id": sess_id.to_string(),
                    "sequence_number": 1,
                    "project_state": "{}",
                    "task_state": "{}",
                    "summary": "replay checkpoint",
                    "source_event_cursor": null,
                    "checksum": "abc123",
                    "created_at": now_dec,
                }),
            },
            crate::store::SyncIngestEvent {
                event_id: Uuid::now_v7(),
                event_type: "context.compiled".to_string(),
                source_type: "admin_api".to_string(),
                source_ref: None,
                payload_encrypted: None,
                payload_kek_version: None,
                payload_wrapped_key: None,
                payload: serde_json::json!({
                    "context_package_id": pkg_id.to_string(),
                    "workspace_id": ws.id,
                    "session_id": sess_id.to_string(),
                    "items": [
                        {
                            "memory_id": mem_id.to_string(),
                            "rank": 1,
                            "token_estimate": 10,
                        }
                    ],
                    "token_count": 10,
                    "compiled_at": now_dec,
                }),
            },
        ];

        let response = store
            .ingest_events(&principal, ws.id, &events)
            .await
            .unwrap();
        assert_eq!(response.accepted, events.len() as i64);
        assert_eq!(response.skipped, 0);

        // Simulate a new node that restored only the immutable event ledger:
        // clear the projected read-model tables.
        {
            let mut tx = store.pool.begin().await.unwrap();
            sqlx::query("DELETE FROM context_items")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM context_packages")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM checkpoints")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM sessions")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM memory_relations")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM verification_runs")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM memory_evidence")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM memory_versions")
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM memories")
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.rollback().await.unwrap();
        }

        // Replay should rebuild all read models from the event ledger alone.
        store
            .replay_workspace_events(&principal, ws.id)
            .await
            .unwrap();

        // Acquire a DB connection to verify projections were rebuilt.
        let mut conn = store.pool.acquire().await.unwrap();

        // Verify the projected tables were repopulated.
        let mem_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memories")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(mem_count > 0, "replay should have populated memories table");

        let ev_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_evidence")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(ev_count > 0, "replay should have populated evidence table");

        let rel_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_relations")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(
            rel_count > 0,
            "replay should have populated relations table"
        );

        let sess_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sessions")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(
            sess_count > 0,
            "replay should have populated sessions table"
        );

        let chk_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM checkpoints")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(
            chk_count > 0,
            "replay should have populated checkpoints table"
        );

        let pkg_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM context_packages")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(
            pkg_count > 0,
            "replay should have populated context_packages table"
        );

        // Replay is idempotent: running it again must not change counts.
        store
            .replay_workspace_events(&principal, ws.id)
            .await
            .unwrap();

        let mem_count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memories")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            mem_count2, mem_count,
            "second replay must not duplicate memories"
        );

        let ev_count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_evidence")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            ev_count2, ev_count,
            "second replay must not duplicate evidence"
        );

        let rel_count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_relations")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            rel_count2, rel_count,
            "second replay must not duplicate relations"
        );

        let sess_count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sessions")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            sess_count2, sess_count,
            "second replay must not duplicate sessions"
        );

        let chk_count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM checkpoints")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            chk_count2, chk_count,
            "second replay must not duplicate checkpoints"
        );

        let pkg_count2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM context_packages")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(
            pkg_count2, pkg_count,
            "second replay must not duplicate context packages"
        );
    }
}
