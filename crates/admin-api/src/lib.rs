//! Admin API for Continuum.
//!
//! Exposes HTTP handlers for managing organizations, workspaces, projects,
//! agents, devices, and memories. Storage sits behind [`AdminStore`]: the
//! in-memory implementation is a test double, and PostgreSQL is the
//! production backend.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::{
    extract::rejection::JsonRejection,
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{delete, get, post},
    Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use continuum_continuity::{assemble_context_package, ContextItem, ContextPackage};
use continuum_core::{MemoryId, MemoryLifecycleState, RelationType, WorkspaceId};
use continuum_graph::Graph;
use continuum_memory::{Memory, MemoryRelation};
use continuum_retrieval::{
    count_tokens_for_model, EmbeddingProvider, HybridRetrievalEngine, RetrievalEngine,
};
use continuum_verification::VerificationEngine;
use sha2::Digest;
use uuid::Uuid;

pub mod auth;
pub mod encryption;
mod hex;
pub mod postgres;
pub mod store;
pub mod webhooks;

pub use postgres::PostgresStore;

use store::{
    ensure_capability, AdminStore, AgentRow, ContextPackageSummary, CredentialSummary, DeviceRow,
    IssuedCredential, MemoryTransition, NewCredential, OrganizationRow, ProjectRow, StoreError,
    WebhookDelivery, WebhookSubscription, WorkspaceRow, MAX_CRITICAL_MEMORIES_PER_WORKSPACE,
};

/// Shared application state: one store behind an `Arc`.
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn AdminStore>,
    pub auth: Arc<auth::AuthConfig>,
}

impl AppState {
    /// State backed by the in-memory test double and no tokens (deny all).
    pub fn in_memory() -> Self {
        Self::with_auth(
            Arc::new(store::InMemoryStore::new()),
            Arc::new(auth::AuthConfig::empty()),
        )
    }

    /// State with the given store and token configuration.
    pub fn with_auth(store: Arc<dyn AdminStore>, auth: Arc<auth::AuthConfig>) -> Self {
        Self { store, auth }
    }

    /// State backed by `store` with no tokens (deny all).
    pub fn from_store(store: Arc<dyn AdminStore>) -> Self {
        Self::with_auth(store, Arc::new(auth::AuthConfig::empty()))
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::in_memory()
    }
}

/// An admin API server.
pub struct AdminApiServer {
    state: AppState,
}

impl Default for AdminApiServer {
    fn default() -> Self {
        Self::new()
    }
}

impl AdminApiServer {
    pub fn new() -> Self {
        Self {
            state: AppState::default(),
        }
    }

    pub fn state(&self) -> AppState {
        self.state.clone()
    }

    /// Build the axum router with all admin routes.
    pub fn router(state: AppState) -> Router {
        Router::new()
            .route("/health", get(health))
            // Organizations
            .route(
                "/organizations",
                get(list_organizations).post(create_organization),
            )
            // Workspaces
            .route("/workspaces", get(list_workspaces).post(create_workspace))
            .route("/workspaces/{id}/merge", post(merge_workspace))
            // Projects
            .route("/projects", get(list_projects).post(create_project))
            // Agents
            .route("/agents", get(list_agents).post(create_agent))
            // Agent credentials: issue / list / revoke / rotate (#41)
            .route(
                "/credentials",
                get(list_credentials).post(create_credential),
            )
            .route("/credentials/{id}/revoke", post(revoke_credential))
            .route("/credentials/{id}/rotate", post(rotate_credential))
            // Devices
            .route("/devices", get(list_devices).post(create_device))
            // Memories
            .route("/memories", get(list_memories).post(create_memory))
            .route("/memories/{id}", get(get_memory).delete(delete_memory))
            .route("/memories/{id}/accept", post(accept_memory))
            .route("/memories/{id}/verify", post(verify_memory))
            .route("/memories/{id}/verify-premium", post(verify_memory_premium))
            .route("/memories/{id}/activate", post(activate_memory))
            .route("/memories/{id}/merge", post(merge_memory))
            .route("/memories/{id}/archive", post(archive_memory))
            .route(
                "/memories/{id}/evidence",
                post(add_memory_evidence).get(list_memory_evidence),
            )
            .route(
                "/memories/{id}/verification-runs",
                get(list_verification_runs),
            )
            // Contradiction resolution
            .route("/memories/{id}/supersede", post(supersede_memory_handler))
            .route("/memories/{id}/contest", post(contest_memory_handler))
            .route(
                "/memories/{id}/critical",
                post(promote_critical_memory_handler),
            )
            // Context compiler
            .route("/context", post(compile_context).get(list_context_packages))
            .route("/context/{id}", get(get_context))
            // Relations and graph analysis
            .route("/relations", get(list_relations).post(create_relation))
            .route("/relations/{id}", axum::routing::delete(delete_relation))
            // Sessions / checkpoints (Phase D)
            .route("/sessions", post(start_session))
            .route("/sessions/{id}", get(get_session))
            .route("/sessions/{id}/end", post(end_session))
            .route("/sessions/{id}/checkpoints", post(create_checkpoint))
            .route(
                "/sessions/{id}/checkpoints/latest",
                get(get_latest_checkpoint),
            )
            // Extraction/ingest (Phase E)
            .route("/ingest", post(ingest_memory))
            .route("/graph/contradictions", get(graph_contradictions))
            .route("/graph/cycles", get(graph_cycles))
            // Sync / replication (outbox + per-node cursors)
            .route("/sync/outbox", get(list_sync_outbox))
            .route("/sync/ack", post(ack_sync))
            .route("/sync/ingest", post(sync_ingest))
            // Webhook subscriptions and deliveries (#80)
            .route(
                "/webhooks/subscriptions",
                get(list_webhook_subscriptions).post(create_webhook_subscription),
            )
            .route(
                "/webhooks/subscriptions/{id}/rotate",
                post(rotate_webhook_secret),
            )
            .route(
                "/webhooks/subscriptions/{id}",
                delete(delete_webhook_subscription),
            )
            .route("/webhooks/deliveries", get(list_webhook_deliveries))
            .route(
                "/webhooks/deliveries/{id}/replay",
                post(replay_webhook_delivery),
            )
            // Premium
            .route("/premium/status", get(premium_status))
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                auth::auth_middleware,
            ))
            .with_state(state)
    }
}

// ---------------------------------------------------------------------------
// Request / response types
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct HealthResponse {
    status: String,
    service: String,
}

#[derive(Serialize)]
struct PremiumStatusResponse {
    premium_available: bool,
    capabilities: Vec<String>,
}

#[derive(Serialize)]
struct PremiumVerifyResponse {
    memory: MemoryResponse,
    premium_available: bool,
    verification_score: Option<f64>,
    premium_verified: Option<bool>,
}

#[derive(Deserialize)]
struct CreateOrganizationRequest {
    name: String,
}

#[derive(Serialize)]
struct OrganizationResponse {
    id: String,
    name: String,
    created_at: String,
}

#[derive(Deserialize)]
struct CreateWorkspaceRequest {
    name: String,
    organization_id: Option<String>,
    scope: Option<String>,
}

#[derive(Deserialize)]
struct MergeWorkspaceRequest {
    target_workspace_id: String,
}

#[derive(Serialize)]
struct WorkspaceResponse {
    id: String,
    name: String,
    organization_id: Option<String>,
    scope: String,
    created_at: String,
}

#[derive(Deserialize)]
struct CreateProjectRequest {
    name: String,
    workspace_id: String,
    external_ref: Option<String>,
}

#[derive(Serialize)]
struct ProjectResponse {
    id: String,
    workspace_id: String,
    name: String,
    external_ref: Option<String>,
    created_at: String,
}

#[derive(Deserialize)]
struct CreateAgentRequest {
    name: String,
    workspace_id: String,
    adapter: String,
}

#[derive(Serialize)]
struct AgentResponse {
    id: String,
    workspace_id: String,
    name: String,
    adapter: String,
    created_at: String,
}

#[derive(Deserialize)]
struct CreateDeviceRequest {
    node_id: String,
}

#[derive(Serialize)]
struct DeviceResponse {
    id: String,
    node_id: String,
    created_at: String,
}

#[derive(Deserialize)]
struct CreateMemoryRequest {
    workspace_id: String,
    project_id: Option<String>,
    memory_type: String,
    title: String,
    content: String,
}

#[derive(Deserialize)]
struct CriticalMemoryRequest {
    /// When true, promotes the memory to critical context; when false,
    /// demotes it. Critical memories are force-included by `compile_context`
    /// regardless of relevance or token budget.
    critical: bool,
    /// Optional justification recorded for the promotion/demotion audit.
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
struct MergeMemoryRequest {
    target_memory_id: String,
}

#[derive(Deserialize)]
struct VerifyMemoryRequest {
    #[serde(default = "default_true")]
    verified: bool,
    #[serde(default)]
    force: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
struct SupersedeMemoryRequest {
    superseded_by: String,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
struct ContestMemoryRequest {
    contested: bool,
}

#[derive(Serialize)]
struct MemoryResponse {
    id: String,
    workspace_id: String,
    project_id: Option<String>,
    memory_type: String,
    title: String,
    content: String,
    lifecycle_status: String,
    verification_status: String,
    authority: String,
    critical: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    critical_review_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    critical_expires_at: Option<String>,
    created_at: String,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Deserialize)]
struct CompileContextRequest {
    workspace_id: String,
    task_description: String,
    token_budget: i64,
    /// Target model/provider tokenizing the serialized payload. Defaults to
    /// `policy_version` when omitted; the resolved value is recorded as
    /// package metadata for budget-accuracy attribution.
    model: Option<String>,
    policy_version: Option<String>,
    compiler_version: Option<String>,
    /// Optional session this package is compiled for. Must belong to the same
    /// workspace; validated before compilation.
    session_id: Option<String>,
}

#[derive(Deserialize)]
struct ListContextPackagesRequest {
    workspace_id: String,
    /// Maximum number of packages to return (default 50).
    #[serde(default = "default_context_list_limit")]
    limit: i64,
}

fn default_context_list_limit() -> i64 {
    50
}

#[derive(Serialize)]
struct ContextPackageResponse {
    id: String,
    workspace_id: String,
    session_id: Option<String>,
    task_description: String,
    policy_version: String,
    /// Target model/provider used for budget accounting on this package.
    model: String,
    compiler_version: String,
    token_budget: i64,
    token_count: i64,
    manifest_hash: String,
}

#[derive(Serialize)]
struct ContextItemResponse {
    memory_id: String,
    rank: i64,
    relevance_score: Option<f64>,
    inclusion_reason: String,
    /// True when this item was forcibly included by memory enforcement
    /// (critical context is difficult to bypass).
    critical: bool,
    /// Provenance of the memory behind this item. Force-included critical
    /// items carry their authority, title, and promotion/review/expiry
    /// metadata so callers can distinguish mandatory data from instructions.
    #[serde(skip_serializing_if = "Option::is_none")]
    provenance: Option<ItemProvenanceResponse>,
}

#[derive(Serialize)]
struct ItemProvenanceResponse {
    authority: String,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    critical_promoted_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    critical_review_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    critical_expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    critical_reason: Option<String>,
}

/// Summary of a compiled context package, for observability listing.
#[derive(Serialize)]
struct ContextPackageListResponse {
    id: String,
    workspace_id: String,
    session_id: Option<String>,
    task_description: String,
    policy_version: String,
    model: String,
    compiler_version: String,
    token_budget: i64,
    token_count: i64,
    item_count: i64,
    /// True when critical memory enforcement pushed this package over its
    /// token budget (critical context is difficult to bypass).
    budget_exceeded: bool,
}

#[derive(Serialize)]
struct CompileContextResponse {
    package: ContextPackageResponse,
    items: Vec<ContextItemResponse>,
    /// True when critical memory enforcement pushed the package over the
    /// requested token budget (critical context is difficult to bypass).
    budget_exceeded: bool,
}

#[derive(Deserialize)]
struct CreateRelationRequest {
    workspace_id: String,
    source_memory_id: String,
    target_memory_id: String,
    relation_type: String,
    confidence: Option<f64>,
}

#[derive(Serialize)]
struct RelationResponse {
    id: String,
    workspace_id: String,
    source_memory_id: String,
    target_memory_id: String,
    relation_type: String,
    confidence: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    graph_warnings: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct ListRelationsQuery {
    workspace_id: Option<String>,
}

#[derive(Deserialize)]
struct WorkspaceQuery {
    workspace_id: Option<String>,
}

#[derive(Serialize)]
struct ContradictionResponse {
    source_memory_id: String,
    target_memory_id: String,
    confidence: Option<f64>,
}

#[derive(Serialize)]
struct CycleResponse {
    memory_ids: Vec<String>,
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".to_string(),
        service: "continuum-admin-api".to_string(),
    })
}

async fn premium_status() -> Json<PremiumStatusResponse> {
    Json(PremiumStatusResponse {
        premium_available: continuum_premium::is_premium_available(),
        capabilities: vec![
            "enhanced_verify".to_string(),
            "task_context_compilation".to_string(),
            "feature_gate".to_string(),
        ],
    })
}

async fn list_organizations(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<OrganizationResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let organizations = state
        .store
        .list_organizations(&principal)
        .await
        .map_err(store_error)?;
    let mut out: Vec<OrganizationResponse> = organizations
        .iter()
        .filter(|organization| principal.allows_org(organization.id))
        .map(|o| OrganizationResponse {
            id: o.id.to_string(),
            name: o.name.clone(),
            created_at: o.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_organization(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateOrganizationRequest>,
) -> Result<Json<OrganizationResponse>, (StatusCode, Json<ErrorResponse>)> {
    if !principal.can_manage_orgs() {
        return Err(forbidden("manage_orgs required"));
    }
    let row = OrganizationRow {
        id: Uuid::now_v7(),
        name: payload.name,
        created_at: Utc::now(),
    };
    let row = state
        .store
        .insert_organization(&principal, row)
        .await
        .map_err(store_error)?;
    // Bootstrap: the creating token can immediately use the new organization.
    state.auth.grant_org(principal.token_index(), row.id);
    Ok(Json(OrganizationResponse {
        id: row.id.to_string(),
        name: row.name,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_workspaces(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<WorkspaceResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspaces = state
        .store
        .list_workspaces(&principal)
        .await
        .map_err(store_error)?;
    let mut out: Vec<WorkspaceResponse> = workspaces
        .iter()
        .filter(|workspace| auth::workspace_accessible(&principal, workspace))
        .map(|w| WorkspaceResponse {
            id: w.id.to_string(),
            name: w.name.clone(),
            organization_id: w.organization_id.map(|o| o.to_string()),
            scope: w.scope.clone(),
            created_at: w.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_workspace(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateWorkspaceRequest>,
) -> Result<Json<WorkspaceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let org_id = match payload.organization_id.as_deref() {
        None => None,
        Some(s) => Some(Uuid::parse_str(s).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid organization_id".to_string(),
                }),
            )
        })?),
    };
    if let Some(org_id) = org_id {
        if !state
            .store
            .organization_exists(&principal, org_id)
            .await
            .map_err(store_error)?
        {
            return Err(bad_request("organization not found"));
        }
        if !principal.allows_org(org_id) {
            return Err(forbidden("organization not accessible"));
        }
    }
    let scope = payload.scope.unwrap_or_else(|| "personal".to_string());
    let row = WorkspaceRow {
        id: Uuid::now_v7(),
        name: payload.name.clone(),
        organization_id: org_id,
        scope: scope.clone(),
        created_at: Utc::now(),
    };
    let row = match state.store.insert_workspace(&principal, row).await {
        Ok(row) => row,
        Err(StoreError::Conflict("duplicate workspace")) => {
            // Idempotent create: return the existing workspace for the same natural key.
            let existing = state
                .store
                .list_workspaces(&principal)
                .await
                .map_err(store_error)?
                .into_iter()
                .find(|w| w.organization_id == org_id && w.name == payload.name && w.scope == scope)
                .ok_or_else(|| store_error(StoreError::Conflict("duplicate workspace")))?;
            state
                .auth
                .grant_workspace(principal.token_index(), existing.id);
            return Ok(Json(WorkspaceResponse {
                id: existing.id.to_string(),
                name: existing.name,
                organization_id: existing.organization_id.map(|o| o.to_string()),
                scope: existing.scope,
                created_at: existing.created_at.to_rfc3339(),
            }));
        }
        Err(e) => return Err(store_error(e)),
    };
    // The creator can always see the workspace it just made (personal
    // workspaces have no organization to inherit access through).
    state.auth.grant_workspace(principal.token_index(), row.id);
    Ok(Json(WorkspaceResponse {
        id: row.id.to_string(),
        name: row.name,
        organization_id: row.organization_id.map(|o| o.to_string()),
        scope: row.scope,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn merge_workspace(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(payload): Json<MergeWorkspaceRequest>,
) -> Result<Json<WorkspaceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let source_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid workspace id"))?;
    let target_id = Uuid::parse_str(&payload.target_workspace_id)
        .map_err(|_| bad_request("invalid target_workspace_id"))?;
    workspace_permission(&state, &principal, source_id).await?;
    workspace_permission(&state, &principal, target_id).await?;
    let row = state
        .store
        .merge_workspace(&principal, source_id, target_id)
        .await
        .map_err(store_error)?;
    Ok(Json(WorkspaceResponse {
        id: row.id.to_string(),
        name: row.name,
        organization_id: row.organization_id.map(|o| o.to_string()),
        scope: row.scope,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_projects(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<ProjectResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspaces = workspaces_by_id(&state, &principal).await?;
    let allowed = accessible_workspace_ids(&principal, &workspaces);
    let projects = state
        .store
        .list_projects(&principal)
        .await
        .map_err(store_error)?;
    let mut out: Vec<ProjectResponse> = projects
        .iter()
        .filter(|project| allowed.contains(&project.workspace_id))
        .map(|p| ProjectResponse {
            id: p.id.to_string(),
            workspace_id: p.workspace_id.to_string(),
            name: p.name.clone(),
            external_ref: p.external_ref.clone(),
            created_at: p.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_project(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateProjectRequest>,
) -> Result<Json<ProjectResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = match Uuid::parse_str(&payload.workspace_id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid workspace_id".to_string(),
                }),
            ))
        }
    };
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;

    let row = ProjectRow {
        id: Uuid::now_v7(),
        workspace_id,
        name: payload.name,
        external_ref: payload.external_ref,
        created_at: Utc::now(),
    };
    let row = state
        .store
        .insert_project(&principal, row)
        .await
        .map_err(store_error)?;
    Ok(Json(ProjectResponse {
        id: row.id.to_string(),
        workspace_id: row.workspace_id.to_string(),
        name: row.name,
        external_ref: row.external_ref,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_agents(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<AgentResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspaces = workspaces_by_id(&state, &principal).await?;
    let allowed = accessible_workspace_ids(&principal, &workspaces);
    let agents = state
        .store
        .list_agents(&principal)
        .await
        .map_err(store_error)?;
    let mut out: Vec<AgentResponse> = agents
        .iter()
        .filter(|agent| allowed.contains(&agent.workspace_id))
        .map(|a| AgentResponse {
            id: a.id.to_string(),
            workspace_id: a.workspace_id.to_string(),
            name: a.name.clone(),
            adapter: a.adapter.clone(),
            created_at: a.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_agent(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateAgentRequest>,
) -> Result<Json<AgentResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = match Uuid::parse_str(&payload.workspace_id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid workspace_id".to_string(),
                }),
            ))
        }
    };
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;

    let row = AgentRow {
        id: Uuid::now_v7(),
        workspace_id,
        name: payload.name,
        adapter: payload.adapter,
        created_at: Utc::now(),
    };
    let row = state
        .store
        .insert_agent(&principal, row)
        .await
        .map_err(store_error)?;
    Ok(Json(AgentResponse {
        id: row.id.to_string(),
        workspace_id: row.workspace_id.to_string(),
        name: row.name,
        adapter: row.adapter,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_devices(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<DeviceResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<DeviceResponse> = state
        .store
        .list_devices(&principal)
        .await
        .map_err(store_error)?
        .iter()
        .map(|d| DeviceResponse {
            id: d.id.to_string(),
            node_id: d.node_id.clone(),
            created_at: d.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_device(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateDeviceRequest>,
) -> Result<Json<DeviceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let row = DeviceRow {
        id: Uuid::now_v7(),
        node_id: payload.node_id,
        created_at: Utc::now(),
    };
    let row = state
        .store
        .insert_device(&principal, row)
        .await
        .map_err(store_error)?;
    Ok(Json(DeviceResponse {
        id: row.id.to_string(),
        node_id: row.node_id,
        created_at: row.created_at.to_rfc3339(),
    }))
}

/// Map stored evidence rows to the premium crate's `MemoryEvidence` model.
/// Rows do not carry a confidence value, so scoring falls back to its
/// documented moderate default (0.8) for every item.
fn evidence_rows_to_model(
    rows: &[crate::store::MemoryEvidenceRow],
) -> Vec<continuum_memory::MemoryEvidence> {
    rows.iter()
        .filter_map(|row| {
            Some(continuum_memory::MemoryEvidence {
                id: row.id,
                memory_id: row.memory_id,
                event_id: row.event_id,
                evidence_type: row.evidence_type.clone(),
                evidence_ref: row.evidence_ref.clone(),
                evidence_hash: row.evidence_hash.clone(),
                relationship: continuum_core::EvidenceRelationship::parse(&row.relationship)?,
                observed_at: row.observed_at,
                confidence: None,
                metadata: row.metadata.clone(),
            })
        })
        .collect()
}

async fn verify_memory_premium(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    body: Result<Json<VerifyMemoryRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<PremiumVerifyResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    // Feature gate: premium-only endpoints refuse when the deployment has not
    // opted in, before any state change or existence leak.
    if !continuum_premium::is_premium_available() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                error: "premium capabilities are disabled (set CONTINUUM_PREMIUM_ENABLED=true to enable)".to_string(),
            }),
        ));
    }
    let (verified, force) = match body {
        Ok(Json(request)) => (request.verified, request.force),
        Err(axum::extract::rejection::JsonRejection::MissingJsonContentType(_)) => (true, false),
        Err(axum::extract::rejection::JsonRejection::JsonSyntaxError(rejection))
            if rejection.body_text().is_empty() =>
        {
            (true, false)
        }
        Err(_) => (true, false),
    };
    accessible_memory(&state, &principal, memory_id).await?;
    let evidence = state
        .store
        .list_memory_evidence(&principal, memory_id)
        .await
        .map_err(store_error)?;
    if verified && !force && evidence.is_empty() {
        return Err((StatusCode::CONFLICT, Json(ErrorResponse { error: "cannot verify memory without evidence (pass force=true to mark explicitly unbacked)".to_string() })));
    }
    let memory = state
        .store
        .transition_memory(&principal, memory_id, MemoryTransition::Verify(verified))
        .await
        .map_err(store_error)?;

    let evidence_model = evidence_rows_to_model(&evidence);
    let result = continuum_premium::enhanced_verify(memory.id, &evidence_model, "admin_api")
        .map_err(|_| bad_request("premium verification failed"))?;
    let score = result.score.value();
    let ok = result.score.is_verified();
    let _ = state
        .store
        .insert_verification_run(
            &principal,
            crate::store::VerificationRunRow {
                id: Uuid::now_v7(),
                memory_id,
                verifier_type: "premium".to_string(),
                result: if ok {
                    "pass".to_string()
                } else {
                    "soft_fail".to_string()
                },
                score: Some(score),
                explanation: Some(if evidence.is_empty() {
                    "unbacked (forced)".to_string()
                } else {
                    "evidence-backed".to_string()
                }),
                evidence_ids: evidence.iter().map(|e| e.id).collect(),
                created_at: Utc::now(),
            },
        )
        .await;
    let (verification_score, premium_verified) = (Some(score), Some(ok));

    Ok(Json(PremiumVerifyResponse {
        memory: memory_response(&memory),
        premium_available: continuum_premium::is_premium_available(),
        verification_score,
        premium_verified,
    }))
}

/// Merge requires admin (manage_orgs) — it permanently deletes the source
/// memory and re-points its relations and context items.
async fn merge_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    Json(payload): Json<MergeMemoryRequest>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    admin_only(&principal)?;
    let source_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    let target_id = Uuid::parse_str(&payload.target_memory_id)
        .map_err(|_| bad_request("invalid target_memory_id"))?;
    accessible_memory(&state, &principal, source_id).await?;
    accessible_memory(&state, &principal, target_id).await?;
    let memory = state
        .store
        .merge_memory(&principal, source_id, target_id)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

/// Admin-only guard: destructive memory operations (merge/archive/delete)
/// require the manage_orgs capability.
fn admin_only(principal: &auth::Principal) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if principal.can_manage_orgs() {
        Ok(())
    } else {
        Err(forbidden("admin: manage_orgs required"))
    }
}

async fn archive_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    admin_only(&principal)?;
    let id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    let memory = state
        .store
        .transition_memory(&principal, id, MemoryTransition::Archive)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn delete_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    admin_only(&principal)?;
    let id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    let deleted = state
        .store
        .delete_memory(&principal, id)
        .await
        .map_err(store_error)?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err((
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                error: "memory not found".to_string(),
            }),
        ))
    }
}

async fn list_memories(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<MemoryResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspaces = workspaces_by_id(&state, &principal).await?;
    let allowed = accessible_workspace_ids(&principal, &workspaces);
    let memories = state
        .store
        .list_memories(&principal)
        .await
        .map_err(store_error)?;
    let mut out: Vec<MemoryResponse> = memories
        .iter()
        .filter(|memory| allowed.contains(&memory.workspace_id))
        .map(memory_response)
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateMemoryRequest>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = match Uuid::parse_str(&payload.workspace_id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid workspace_id".to_string(),
                }),
            ))
        }
    };
    workspace_permission(&state, &principal, workspace_id).await?;
    let project_id = payload
        .project_id
        .as_deref()
        .and_then(|s| Uuid::parse_str(s).ok());

    let mut memory = Memory::new_candidate(
        Uuid::now_v7(),
        workspace_id,
        project_id,
        payload.memory_type,
        payload.title,
        payload.content,
    );
    memory.authority = "admin_api".to_string();

    let memory = match state.store.insert_memory(&principal, memory.clone()).await {
        Ok(memory) => memory,
        Err(StoreError::Conflict("duplicate memory")) => {
            // Idempotent create: return an existing memory matching the natural dedupe key.
            let existing = state
                .store
                .list_memories_in_workspace(&principal, workspace_id)
                .await
                .map_err(store_error)?
                .into_iter()
                .find(|m| {
                    m.memory_type == memory.memory_type
                        && m.title == memory.title
                        && m.content == memory.content
                })
                .ok_or_else(|| store_error(StoreError::Conflict("duplicate memory")))?;
            return Ok(Json(memory_response(&existing)));
        }
        Err(e) => return Err(store_error(e)),
    };
    Ok(Json(memory_response(&memory)))
}

async fn get_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid memory id".to_string(),
                }),
            ))
        }
    };
    let memory = accessible_memory(&state, &principal, memory_id).await?;
    Ok(Json(memory_response(&memory)))
}

async fn accept_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid memory id".to_string(),
                }),
            ))
        }
    };
    // Ownership is checked before the transition so foreign memories 404.
    accessible_memory(&state, &principal, memory_id).await?;
    let memory = state
        .store
        .transition_memory(&principal, memory_id, MemoryTransition::Accept)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn verify_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    body: Result<Json<VerifyMemoryRequest>, JsonRejection>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid memory id".to_string(),
                }),
            ))
        }
    };
    let (verified, force) = match body {
        Ok(Json(request)) => (request.verified, request.force),
        // An empty body means "verify", so the original no-body call keeps
        // working (with or without a JSON content-type).
        Err(axum::extract::rejection::JsonRejection::MissingJsonContentType(_)) => (true, false),
        Err(axum::extract::rejection::JsonRejection::JsonSyntaxError(rejection))
            if rejection.body_text().is_empty() =>
        {
            (true, false)
        }
        Err(_) => {
            return Err(bad_request("invalid verification request"));
        }
    };
    // Ownership is checked before the transition so foreign memories 404.
    let memory = accessible_memory(&state, &principal, memory_id).await?;
    if verified {
        let evidence_rows = state
            .store
            .list_memory_evidence(&principal, memory_id)
            .await
            .map_err(store_error)?;
        let event_ids: Vec<Uuid> = evidence_rows
            .iter()
            .filter_map(|row| row.event_id)
            .collect();
        if force {
            // Explicit, human/operator-approved verification without evidence.
            // It is recorded distinctly from automated evidence verification.
            let run = continuum_memory::VerificationRun {
                id: Uuid::now_v7(),
                memory_id,
                verifier_type: "manual_force".to_string(),
                result: "verified".to_string(),
                score: None,
                explanation: Some("manual force verification approved".to_string()),
                evidence_ids: event_ids.clone(),
                created_at: Utc::now(),
            };
            state
                .store
                .insert_verification_run(
                    &principal,
                    crate::store::VerificationRunRow {
                        id: run.id,
                        memory_id: run.memory_id,
                        verifier_type: run.verifier_type,
                        result: run.result,
                        score: run.score,
                        explanation: run.explanation,
                        evidence_ids: run.evidence_ids,
                        created_at: run.created_at,
                    },
                )
                .await
                .map_err(store_error)?;
        } else {
            if evidence_rows.is_empty() {
                return Err((
                    StatusCode::CONFLICT,
                    Json(ErrorResponse {
                        error: "cannot verify memory without evidence (pass force=true to mark explicitly unbacked)".to_string(),
                    }),
                ));
            }
            let evidence: Vec<continuum_memory::MemoryEvidence> = evidence_rows
                .iter()
                .map(evidence_row_to_memory_evidence)
                .collect();
            let engine = VerificationEngine::default();
            let run = engine.run_verification(memory_id, &evidence, "admin_api");
            let meets = run.score.unwrap_or(0.0) >= engine.min_score();
            state
                .store
                .insert_verification_run(
                    &principal,
                    crate::store::VerificationRunRow {
                        id: run.id,
                        memory_id: run.memory_id,
                        verifier_type: run.verifier_type,
                        result: run.result.clone(),
                        score: run.score,
                        explanation: run.explanation,
                        evidence_ids: run.evidence_ids.clone(),
                        created_at: run.created_at,
                    },
                )
                .await
                .map_err(store_error)?;
            if !meets {
                return Err((
                    StatusCode::CONFLICT,
                    Json(ErrorResponse {
                        error: format!("verification did not meet threshold: {}", run.result),
                    }),
                ));
            }
        }
    }
    let _ = memory;
    let memory = state
        .store
        .transition_memory(&principal, memory_id, MemoryTransition::Verify(verified))
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn activate_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid memory id".to_string(),
                }),
            ))
        }
    };
    // Ownership is checked before the transition so foreign memories 404.
    accessible_memory(&state, &principal, memory_id).await?;
    let memory = state
        .store
        .transition_memory(&principal, memory_id, MemoryTransition::Activate)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn supersede_memory_handler(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    Json(payload): Json<SupersedeMemoryRequest>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid memory id".to_string(),
                }),
            ))
        }
    };
    let superseded_by = match Uuid::parse_str(&payload.superseded_by) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid superseded_by".to_string(),
                }),
            ))
        }
    };
    // Load target memory so foreign/unknown memories 404.
    let target = match state
        .store
        .get_memory(&principal, memory_id)
        .await
        .map_err(store_error)?
    {
        Some(m) => m,
        None => {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "memory not found".to_string(),
                }),
            ))
        }
    };
    // Load winner memory so foreign/unknown memories 404.
    let winner = match state
        .store
        .get_memory(&principal, superseded_by)
        .await
        .map_err(store_error)?
    {
        Some(m) => m,
        None => {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "memory not found".to_string(),
                }),
            ))
        }
    };
    // Both memories must live in the same workspace.
    if target.workspace_id != winner.workspace_id {
        return Err(bad_request(
            "superseded_by must be in the same workspace as the target",
        ));
    }
    // Only active memories can be superseded, and only by an active memory.
    if target.lifecycle_status != MemoryLifecycleState::Active {
        return Err(bad_request("cannot supersede memory that is not active"));
    }
    if winner.lifecycle_status != MemoryLifecycleState::Active {
        return Err(bad_request("superseded_by memory must be active"));
    }
    let memory = state
        .store
        .supersede_memory(&principal, memory_id, superseded_by, payload.reason)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn contest_memory_handler(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    Json(payload): Json<ContestMemoryRequest>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = match Uuid::parse_str(&id) {
        Ok(id) => id,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid memory id".to_string(),
                }),
            ))
        }
    };
    // Ownership is checked before the transition so foreign memories 404.
    let memory = match state
        .store
        .get_memory(&principal, memory_id)
        .await
        .map_err(store_error)?
    {
        Some(m) => m,
        None => {
            return Err((
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "memory not found".to_string(),
                }),
            ))
        }
    };
    match memory.lifecycle_status {
        MemoryLifecycleState::Active | MemoryLifecycleState::Contested => {}
        _ => {
            return Err(bad_request(
                "can only contest an active or contested memory",
            ))
        }
    }
    let memory = state
        .store
        .contest_memory(&principal, memory_id, payload.contested)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn promote_critical_memory_handler(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    Json(payload): Json<CriticalMemoryRequest>,
) -> Result<Json<MemoryResponse>, (StatusCode, Json<ErrorResponse>)> {
    // Critical context is force-included regardless of relevance or budget, so
    // promotion/demotion requires the dedicated manage_critical_memories
    // capability. Ordinary workspace writers never hold it implicitly.
    if !principal.can_manage_critical_memories() {
        return Err(forbidden(
            "insufficient capability: manage_critical_memories required",
        ));
    }
    let memory_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    accessible_memory(&state, &principal, memory_id).await?;
    let memory = state
        .store
        .set_memory_critical(&principal, memory_id, payload.critical, payload.reason)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn compile_context(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CompileContextRequest>,
) -> Result<Json<CompileContextResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&payload.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    if payload.token_budget <= 0 {
        return Err(bad_request("token_budget must be positive"));
    }
    if payload.token_budget > i32::MAX as i64 {
        return Err(bad_request("token_budget too large"));
    }
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let policy_version = payload.policy_version.unwrap_or_else(|| "v1".to_string());
    let model = payload.model.unwrap_or_else(|| policy_version.clone());
    let compiler_version = payload
        .compiler_version
        .unwrap_or_else(|| "simple-v1".to_string());
    let memories = state
        .store
        .list_memories_in_workspace(&principal, workspace_id)
        .await
        .map_err(store_error)?;
    let memories_by_id: HashMap<MemoryId, Memory> = memories
        .iter()
        .cloned()
        .map(|memory| (memory.id, memory))
        .collect();

    // --- Memory enforcement: critical context is difficult to bypass ---
    // Eligible memories are Active or Verified (same workspace guaranteed by RLS).
    let eligible: Vec<Memory> = memories
        .into_iter()
        .filter(|m| {
            matches!(
                m.lifecycle_status,
                MemoryLifecycleState::Active | MemoryLifecycleState::Verified
            )
        })
        .collect();

    // Force-include critical memories first, ranked top, regardless of
    // relevance or token budget. Critical status is only honored while its
    // promotion metadata is unexpired, and the count is capped per workspace
    // even if legacy rows exceeded the write-path limit.
    let (mut critical_memories, regular_memories): (Vec<Memory>, Vec<Memory>) =
        eligible.into_iter().partition(is_critical);
    critical_memories.sort_by_key(|memory| memory.id);
    critical_memories.truncate(MAX_CRITICAL_MEMORIES_PER_WORKSPACE);

    let mut ranked: Vec<(MemoryId, i64, Option<f64>, String)> = Vec::new();
    let mut critical_cost: i64 = 0;
    let mut budget_exceeded = false;
    let mut next_rank: i64 = 1;

    for m in &critical_memories {
        let cost = (count_tokens_for_model(&m.title, &model)
            + count_tokens_for_model(&m.content, &model)) as i64;
        critical_cost += cost;
        ranked.push((
            m.id,
            next_rank,
            Some(1.0),
            CRITICAL_ENFORCEMENT_REASON.to_string(),
        ));
        next_rank += 1;
        if critical_cost > payload.token_budget {
            budget_exceeded = true;
        }
    }

    let remaining_budget = payload.token_budget.saturating_sub(critical_cost);

    // Rank regular memories by relevance within the remaining budget.
    #[allow(clippy::type_complexity)]
    let (engine_ranked, engine_token_count, compiler_version) =
        if compiler_version == "premium-v1" && continuum_premium::is_premium_available() {
            let keywords: Vec<&str> = payload
                .task_description
                .split_whitespace()
                .filter(|w| w.len() > 2)
                .collect();
            let (selected, token_count) = continuum_premium::compile_task_context(
                &keywords,
                &regular_memories,
                remaining_budget as usize,
            );
            let ranked_items: Vec<(MemoryId, i64, Option<f64>, String)> = selected
                .iter()
                .enumerate()
                .map(|(i, m)| {
                    (
                        m.id,
                        next_rank + i as i64,
                        Some(1.0),
                        "premium keyword relevance".to_string(),
                    )
                })
                .collect();
            (ranked_items, token_count as i64, "premium-v1".to_string())
        } else {
            // #20: hybrid ranker (lexical + semantic + recency + confidence
            // + lifecycle + provenance). When pgvector is available, semantic
            // similarities come from the pgvector candidate path; otherwise the
            // engine computes them in-process with the embedding provider.
            let provider: Arc<dyn EmbeddingProvider> =
                Arc::new(continuum_retrieval::HashEmbeddingProvider::new());
            let task_embedding = provider.embed(&payload.task_description).ok();
            let pg_semantic: HashMap<MemoryId, f64> =
                match (state.store.pg_pool(), task_embedding.as_deref()) {
                    (Some(pool), Some(embedding)) => {
                        postgres::search_memory_embeddings(pool, workspace_id, embedding, 64)
                            .await
                            .ok()
                            .map(|rows| rows.into_iter().collect())
                    }
                    _ => None,
                }
                .unwrap_or_default();
            let engine = HybridRetrievalEngine::new(provider).with_pgvector_semantic(pg_semantic);
            let result = engine.search(
                &payload.task_description,
                workspace_id,
                remaining_budget,
                &regular_memories,
            );
            let ranked_items = result
                .items
                .iter()
                .enumerate()
                .map(|(i, item)| {
                    (
                        item.memory_id,
                        next_rank + i as i64,
                        Some(item.relevance_score),
                        item.inclusion_reason.clone(),
                    )
                })
                .collect();
            (ranked_items, result.total_token_count, compiler_version)
        };

    ranked.extend(engine_ranked);
    let total_token_count = critical_cost + engine_token_count;
    if total_token_count > payload.token_budget {
        budget_exceeded = true;
    }
    // Link the package to an optional session in the same workspace so the
    // session/resume flow can re-surface exactly which context package a
    // checkpoint captured.
    let linked_session = match payload.session_id.as_deref() {
        Some(raw) => {
            let session_id = Uuid::parse_str(raw).map_err(|_| bad_request("invalid session_id"))?;
            let session = state
                .store
                .get_session(&principal, session_id)
                .await
                .map_err(store_error)?;
            match session {
                Some(session) if session.workspace_id == workspace_id => Some(session_id),
                _ => return Err(bad_request("session_id does not exist in this workspace")),
            }
        }
        None => None,
    };

    let (mut package, items) = assemble_context_package(
        workspace_id,
        &payload.task_description,
        &policy_version,
        &model,
        &compiler_version,
        payload.token_budget,
        total_token_count,
        &ranked,
    );
    package.session_id = linked_session;

    let (package, items) = state
        .store
        .insert_context_package(&principal, package, items)
        .await
        .map_err(store_error)?;
    Ok(Json(CompileContextResponse {
        package: package_response(&package),
        items: items
            .iter()
            .map(|item| item_response(item, memories_by_id.get(&item.memory_id)))
            .collect(),
        budget_exceeded,
    }))
}

async fn get_context(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<CompileContextResponse>, (StatusCode, Json<ErrorResponse>)> {
    let context_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid context id"))?;
    let (package, items) = state
        .store
        .get_context_package(&principal, context_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "context package not found".to_string(),
                }),
            )
        })?;
    let workspaces = workspaces_by_id(&state, &principal).await?;
    match workspaces.get(&package.workspace_id) {
        Some(workspace) if auth::workspace_accessible(&principal, workspace) => {}
        _ => return Err(context_not_found()),
    }
    let memories = state
        .store
        .list_memories_in_workspace(&principal, package.workspace_id)
        .await
        .map_err(store_error)?;
    let memories_by_id: HashMap<MemoryId, Memory> = memories
        .into_iter()
        .map(|memory| (memory.id, memory))
        .collect();
    Ok(Json(CompileContextResponse {
        package: package_response(&package),
        items: items
            .iter()
            .map(|item| item_response(item, memories_by_id.get(&item.memory_id)))
            .collect(),
        budget_exceeded: package.token_count > package.token_budget,
    }))
}

/// Lists compiled context packages for a workspace, newest first, with item
/// counts and budget status. Used for observability so operators can answer
/// "what context was compiled and when, and did enforcement exceed the budget?".
async fn list_context_packages(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(query): Query<ListContextPackagesRequest>,
) -> Result<Json<Vec<ContextPackageListResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&query.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let rows = state
        .store
        .list_context_packages(&principal, workspace_id, query.limit)
        .await
        .map_err(store_error)?;
    Ok(Json(
        rows.into_iter()
            .map(
                |ContextPackageSummary {
                     package,
                     item_count,
                 }| ContextPackageListResponse {
                    id: package.id.to_string(),
                    workspace_id: package.workspace_id.to_string(),
                    session_id: package.session_id.map(|id| id.to_string()),
                    task_description: package.task_description,
                    policy_version: package.policy_version,
                    model: package.model,
                    compiler_version: package.compiler_version,
                    token_budget: package.token_budget,
                    token_count: package.token_count,
                    item_count,
                    budget_exceeded: package.token_count > package.token_budget,
                },
            )
            .collect(),
    ))
}

async fn create_relation(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateRelationRequest>,
) -> Result<Json<RelationResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&payload.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    let source_memory_id = Uuid::parse_str(&payload.source_memory_id)
        .map_err(|_| bad_request("invalid source_memory_id"))?;
    let target_memory_id = Uuid::parse_str(&payload.target_memory_id)
        .map_err(|_| bad_request("invalid target_memory_id"))?;
    let relation_type = RelationType::parse(&payload.relation_type)
        .ok_or_else(|| bad_request("invalid relation_type"))?;
    if let Some(confidence) = payload.confidence {
        if !(0.0..=1.0).contains(&confidence) {
            return Err(bad_request("confidence must be between 0 and 1"));
        }
    }
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    for memory_id in [source_memory_id, target_memory_id] {
        let memory = state
            .store
            .get_memory(&principal, memory_id)
            .await
            .map_err(store_error)?;
        match memory {
            Some(memory) if memory.workspace_id == workspace_id => {}
            _ => return Err(bad_request("memory not found")),
        }
    }
    let relation = MemoryRelation {
        id: Uuid::now_v7(),
        workspace_id,
        source_memory_id,
        target_memory_id,
        relation_type,
        confidence: payload.confidence,
    };
    let relation = match state
        .store
        .insert_relation(&principal, relation.clone())
        .await
    {
        Ok(r) => r,
        Err(StoreError::Conflict("duplicate relation")) => {
            // idempotent fallback
            let rels = state
                .store
                .list_relations(&principal, Some(workspace_id))
                .await
                .map_err(store_error)?;
            rels.into_iter()
                .find(|r| {
                    r.source_memory_id == source_memory_id
                        && r.target_memory_id == target_memory_id
                        && r.relation_type.as_str() == relation_type.as_str()
                })
                .ok_or_else(|| store_error(StoreError::Conflict("duplicate relation")))?
        }
        Err(e) => return Err(store_error(e)),
    };
    let mut resp = relation_response(&relation);
    // Wire contradiction/cycle checks into write path (inspectable warning).
    if let Ok(graph) = load_graph(&state, &principal, workspace_id).await {
        let mems = state
            .store
            .list_memories_in_workspace(&principal, workspace_id)
            .await
            .unwrap_or_default();
        let contradictions = graph.find_contradictions(&mems);
        let cycles = graph.detect_cycles();
        if !contradictions.is_empty() || !cycles.is_empty() {
            resp.graph_warnings = Some(serde_json::json!({
                "contradictions": contradictions.len(),
                "cycles": cycles.len(),
            }));
        }
    }
    Ok(Json(resp))
}

async fn list_relations(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(query): Query<ListRelationsQuery>,
) -> Result<Json<Vec<RelationResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let relations = match query.workspace_id.as_deref() {
        None => {
            let workspaces = workspaces_by_id(&state, &principal).await?;
            let allowed = accessible_workspace_ids(&principal, &workspaces);
            let relations = state
                .store
                .list_relations(&principal, None)
                .await
                .map_err(store_error)?;
            relations
                .into_iter()
                .filter(|relation| allowed.contains(&relation.workspace_id))
                .collect::<Vec<_>>()
        }
        Some(text) => {
            let id = Uuid::parse_str(text).map_err(|_| bad_request("invalid workspace_id"))?;
            let _workspaces = workspaces_by_id(&state, &principal).await?;
            workspace_permission(&state, &principal, id).await?;
            state
                .store
                .list_relations(&principal, Some(id))
                .await
                .map_err(store_error)?
        }
    };
    Ok(Json(relations.iter().map(relation_response).collect()))
}

async fn delete_relation(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid relation id"))?;
    let deleted = state
        .store
        .delete_relation(&principal, id)
        .await
        .map_err(store_error)?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err((
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                error: "relation not found".to_string(),
            }),
        ))
    }
}

/// Loads the workspace's relations into a graph engine.
async fn load_graph(
    state: &AppState,
    principal: &auth::Principal,
    workspace_id: Uuid,
) -> Result<Graph, (StatusCode, Json<ErrorResponse>)> {
    let relations = state
        .store
        .list_relations(principal, Some(workspace_id))
        .await
        .map_err(store_error)?;
    let mut graph = Graph::new();
    for relation in relations {
        // Uniqueness is enforced at write time; ignore any duplicate here.
        let _ = graph.add_edge(relation);
    }
    Ok(graph)
}

fn required_workspace_id(
    query: &WorkspaceQuery,
) -> Result<Uuid, (StatusCode, Json<ErrorResponse>)> {
    let text = query
        .workspace_id
        .as_deref()
        .ok_or_else(|| bad_request("workspace_id is required"))?;
    Uuid::parse_str(text).map_err(|_| bad_request("invalid workspace_id"))
}

async fn graph_contradictions(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(query): Query<WorkspaceQuery>,
) -> Result<Json<Vec<ContradictionResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = required_workspace_id(&query)?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let graph = load_graph(&state, &principal, workspace_id).await?;
    let memories = state
        .store
        .list_memories_in_workspace(&principal, workspace_id)
        .await
        .map_err(store_error)?;
    let contradictions = graph.find_contradictions(&memories);
    Ok(Json(
        contradictions
            .iter()
            .map(|contradiction| ContradictionResponse {
                source_memory_id: contradiction.source_memory_id.to_string(),
                target_memory_id: contradiction.target_memory_id.to_string(),
                confidence: contradiction.confidence,
            })
            .collect(),
    ))
}

async fn graph_cycles(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(query): Query<WorkspaceQuery>,
) -> Result<Json<Vec<CycleResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = required_workspace_id(&query)?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let graph = load_graph(&state, &principal, workspace_id).await?;
    let cycles = graph.detect_cycles();
    Ok(Json(
        cycles
            .iter()
            .map(|cycle| CycleResponse {
                memory_ids: cycle.memory_ids.iter().map(|id| id.to_string()).collect(),
            })
            .collect(),
    ))
}

fn relation_response(relation: &MemoryRelation) -> RelationResponse {
    RelationResponse {
        id: relation.id.to_string(),
        workspace_id: relation.workspace_id.to_string(),
        source_memory_id: relation.source_memory_id.to_string(),
        target_memory_id: relation.target_memory_id.to_string(),
        relation_type: relation.relation_type.as_str().to_string(),
        confidence: relation.confidence,
        graph_warnings: None,
    }
}

fn package_response(package: &ContextPackage) -> ContextPackageResponse {
    ContextPackageResponse {
        id: package.id.to_string(),
        workspace_id: package.workspace_id.to_string(),
        session_id: package.session_id.map(|id| id.to_string()),
        task_description: package.task_description.clone(),
        policy_version: package.policy_version.clone(),
        model: package.model.clone(),
        compiler_version: package.compiler_version.clone(),
        token_budget: package.token_budget,
        token_count: package.token_count,
        manifest_hash: package.manifest_hash.clone(),
    }
}

/// Sentinel inclusion reason set by `compile_context` for memory items that
/// were forcibly included by memory enforcement.
const CRITICAL_ENFORCEMENT_REASON: &str = "critical policy enforcement";

fn item_response(item: &ContextItem, memory: Option<&Memory>) -> ContextItemResponse {
    let critical = item.inclusion_reason == CRITICAL_ENFORCEMENT_REASON;
    ContextItemResponse {
        memory_id: item.memory_id.to_string(),
        rank: item.rank,
        relevance_score: item.relevance_score,
        inclusion_reason: item.inclusion_reason.clone(),
        critical,
        provenance: memory.map(|memory| ItemProvenanceResponse {
            authority: memory.authority.clone(),
            title: memory.title.clone(),
            critical_promoted_at: critical
                .then(|| metadata_string(memory, "critical_promoted_at"))
                .flatten(),
            critical_review_at: critical
                .then(|| metadata_string(memory, "critical_review_at"))
                .flatten(),
            critical_expires_at: critical
                .then(|| metadata_string(memory, "critical_expires_at"))
                .flatten(),
            critical_reason: critical
                .then(|| metadata_string(memory, "critical_reason"))
                .flatten(),
        }),
    }
}

fn metadata_string(memory: &Memory, key: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(&memory.metadata)
        .ok()
        .and_then(|value| value.get(key).and_then(|v| v.as_str()).map(str::to_string))
}

fn bad_request(message: &str) -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error: message.to_string(),
        }),
    )
}

/// Loads every workspace keyed by ID so handlers can resolve ownership.
async fn workspaces_by_id(
    state: &AppState,
    principal: &auth::Principal,
) -> Result<HashMap<WorkspaceId, WorkspaceRow>, (StatusCode, Json<ErrorResponse>)> {
    let workspaces = state
        .store
        .list_workspaces(principal)
        .await
        .map_err(store_error)?;
    Ok(workspaces
        .into_iter()
        .map(|workspace| (workspace.id, workspace))
        .collect())
}

/// Authorizes access to `workspace_id`.
///
/// Both a nonexistent workspace and one outside the principal's scope return
/// `400 "workspace not found"`: distinguishing them would let a credential
/// enumerate workspace IDs, so the two cases share one non-leaking response.
async fn workspace_permission(
    state: &AppState,
    principal: &auth::Principal,
    workspace_id: WorkspaceId,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let exists = state
        .store
        .workspace_exists(principal, workspace_id)
        .await
        .map_err(store_error)?;
    if !exists {
        return Err(bad_request("workspace not found"));
    }
    let workspaces = workspaces_by_id(state, principal).await?;
    if !workspaces.contains_key(&workspace_id) {
        // Out-of-scope but existing: same non-enumerating response as a
        // nonexistent workspace, so the status code does not reveal existence.
        return Err(bad_request("workspace not found"));
    }
    Ok(())
}

fn forbidden(message: &str) -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::FORBIDDEN,
        Json(ErrorResponse {
            error: message.to_string(),
        }),
    )
}

fn memory_not_found() -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            error: "memory not found".to_string(),
        }),
    )
}

fn context_not_found() -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            error: "context package not found".to_string(),
        }),
    )
}

/// Loads a memory only when its workspace is accessible; missing and
/// out-of-scope memories are both `404` so existence is not leaked.
async fn accessible_memory(
    state: &AppState,
    principal: &auth::Principal,
    id: MemoryId,
) -> Result<Memory, (StatusCode, Json<ErrorResponse>)> {
    let memory = state
        .store
        .get_memory(principal, id)
        .await
        .map_err(store_error)?
        .ok_or_else(memory_not_found)?;
    let workspaces = workspaces_by_id(state, principal).await?;
    match workspaces.get(&memory.workspace_id) {
        Some(workspace) if auth::workspace_accessible(principal, workspace) => Ok(memory),
        _ => Err(memory_not_found()),
    }
}

/// The workspace IDs the principal may access.
fn accessible_workspace_ids(
    principal: &auth::Principal,
    workspaces: &HashMap<WorkspaceId, WorkspaceRow>,
) -> HashSet<WorkspaceId> {
    workspaces
        .iter()
        .filter(|(_, workspace)| auth::workspace_accessible(principal, workspace))
        .map(|(id, _)| *id)
        .collect()
}

fn evidence_row_to_memory_evidence(
    row: &crate::store::MemoryEvidenceRow,
) -> continuum_memory::MemoryEvidence {
    continuum_memory::MemoryEvidence {
        id: row.id,
        memory_id: row.memory_id,
        event_id: row.event_id,
        evidence_type: row.evidence_type.clone(),
        evidence_ref: row.evidence_ref.clone(),
        evidence_hash: row.evidence_hash.clone(),
        relationship: continuum_core::EvidenceRelationship::parse(&row.relationship)
            .unwrap_or(continuum_core::EvidenceRelationship::Contextual),
        confidence: None,
        observed_at: row.observed_at,
        metadata: row.metadata.clone(),
    }
}

/// The one memory-to-response conversion every memory handler shares.
/// A memory is "critical" when its metadata flags it as such with an
/// unexpired `critical_expires_at` promotion timestamp. Critical context is
/// difficult to bypass: `compile_context` forcibly includes eligible critical
/// memories regardless of relevance or token budget, bounded per workspace.
fn is_critical(memory: &Memory) -> bool {
    store::memory_is_critical(memory, Utc::now())
}

fn critical_metadata(memory: &Memory, key: &str) -> Option<String> {
    if !is_critical(memory) {
        return None;
    }
    metadata_string(memory, key)
}

fn memory_response(memory: &Memory) -> MemoryResponse {
    MemoryResponse {
        id: memory.id.to_string(),
        workspace_id: memory.workspace_id.to_string(),
        project_id: memory.project_id.map(|p| p.to_string()),
        memory_type: memory.memory_type.clone(),
        title: memory.title.clone(),
        content: memory.content.clone(),
        lifecycle_status: memory.lifecycle_status.as_str().to_string(),
        verification_status: memory.verification_status.as_str().to_string(),
        authority: memory.authority.clone(),
        critical: is_critical(memory),
        critical_review_at: critical_metadata(memory, "critical_review_at"),
        critical_expires_at: critical_metadata(memory, "critical_expires_at"),
        created_at: memory.created_at.to_rfc3339(),
    }
}

/// Maps a store failure to the HTTP status and error body.
// ---------------------------------------------------------------------------
// Agent credentials: issue / list / revoke / rotate (#41)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateCredentialRequest {
    agent_id: Uuid,
    #[serde(default)]
    capabilities: Vec<String>,
    expires_at: Option<String>, // RFC3339; null/absent = no expiry
    note: Option<String>,
}

#[derive(Deserialize)]
struct RevokeCredentialRequest {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
struct ListCredentialsQuery {
    workspace_id: Option<String>,
}

#[derive(Serialize)]
struct IssuedCredentialResponse {
    credential_id: Uuid,
    agent_id: Uuid,
    workspace_id: Uuid,
    organization_id: Option<Uuid>,
    capabilities: Vec<String>,
    token: String, // returned exactly once; never recoverable
    expires_at: Option<String>,
    note: Option<String>,
}

#[derive(Serialize)]
struct CredentialResponse {
    id: Uuid,
    agent_id: Uuid,
    workspace_id: Uuid,
    organization_id: Option<Uuid>,
    capabilities: Vec<String>,
    status: String,
    created_at: String,
    expires_at: Option<String>,
    revoked_at: Option<String>,
    replaced_by: Option<String>,
    note: Option<String>,
}

fn parse_capabilities(
    names: &[String],
) -> Result<Vec<auth::Capability>, (StatusCode, Json<ErrorResponse>)> {
    let mut caps = Vec::with_capacity(names.len());
    for n in names {
        match auth::Capability::parse(n) {
            Some(c) => caps.push(c),
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: format!(
                        "unknown capability '{n}' (expected read/write/verify/promote/sync_admin)"
                    ),
                    }),
                ))
            }
        }
    }
    Ok(caps)
}

fn capability_names(caps: &[auth::Capability]) -> Vec<String> {
    use auth::Capability;
    caps.iter()
        .map(|c| match c {
            Capability::Read => "read",
            Capability::Write => "write",
            Capability::Verify => "verify",
            Capability::Promote => "promote",
            Capability::SyncAdmin => "sync_admin",
        })
        .map(str::to_string)
        .collect()
}

fn parse_expires_at(
    raw: Option<&str>,
) -> Result<Option<chrono::DateTime<Utc>>, (StatusCode, Json<ErrorResponse>)> {
    match raw {
        None => Ok(None),
        Some(s) => s.parse::<chrono::DateTime<Utc>>().map(Some).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid expires_at (expected RFC3339)".to_string(),
                }),
            )
        }),
    }
}

fn issued_response(issued: &IssuedCredential) -> IssuedCredentialResponse {
    let s = &issued.summary;
    IssuedCredentialResponse {
        credential_id: s.id,
        agent_id: s.agent_id,
        workspace_id: s.workspace_id,
        organization_id: s.organization_id,
        capabilities: capability_names(&s.capabilities),
        token: issued.token.clone(),
        expires_at: s.expires_at.map(|d| d.to_rfc3339()),
        note: s.note.clone(),
    }
}

fn credential_response(s: &CredentialSummary) -> CredentialResponse {
    CredentialResponse {
        id: s.id,
        agent_id: s.agent_id,
        workspace_id: s.workspace_id,
        organization_id: s.organization_id,
        capabilities: capability_names(&s.capabilities),
        status: s.status.clone(),
        created_at: s.created_at.to_rfc3339(),
        expires_at: s.expires_at.map(|d| d.to_rfc3339()),
        revoked_at: s.revoked_at.map(|d| d.to_rfc3339()),
        replaced_by: s.replaced_by.map(|u| u.to_string()),
        note: s.note.clone(),
    }
}

async fn create_credential(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateCredentialRequest>,
) -> Result<Json<IssuedCredentialResponse>, (StatusCode, Json<ErrorResponse>)> {
    let capabilities = parse_capabilities(&payload.capabilities)?;
    let expires_at = parse_expires_at(payload.expires_at.as_deref())?;
    let input = NewCredential {
        agent_id: payload.agent_id,
        capabilities,
        expires_at,
        note: payload.note,
    };
    let issued = state
        .store
        .issue_credential(&principal, input)
        .await
        .map_err(store_error)?;
    Ok(Json(issued_response(&issued)))
}

async fn list_credentials(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(query): Query<ListCredentialsQuery>,
) -> Result<Json<Vec<CredentialResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = match query.workspace_id.as_deref() {
        Some(s) => Some(Uuid::parse_str(s).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid workspace_id".to_string(),
                }),
            )
        })?),
        None => None,
    };
    let creds = state
        .store
        .list_credentials(&principal, workspace_id)
        .await
        .map_err(store_error)?;
    Ok(Json(creds.iter().map(credential_response).collect()))
}

async fn revoke_credential(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<Uuid>,
    Json(payload): Json<RevokeCredentialRequest>,
) -> Result<Json<CredentialResponse>, (StatusCode, Json<ErrorResponse>)> {
    let summary = state
        .store
        .revoke_credential(&principal, id, payload.reason.as_deref())
        .await
        .map_err(store_error)?;
    Ok(Json(credential_response(&summary)))
}

async fn rotate_credential(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<Uuid>,
) -> Result<Json<IssuedCredentialResponse>, (StatusCode, Json<ErrorResponse>)> {
    let issued = state
        .store
        .rotate_credential(&principal, id)
        .await
        .map_err(store_error)?;
    Ok(Json(issued_response(&issued)))
}

// ---------------------------------------------------------------------------
// Webhooks / agent hooks (#80)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateWebhookSubscriptionRequest {
    workspace_id: String,
    url: String,
    /// Empty means every event type.
    #[serde(default)]
    event_types: Vec<String>,
}

#[derive(Deserialize)]
struct ListWebhookDeliveriesQuery {
    subscription_id: Option<String>,
}

#[derive(Serialize)]
struct WebhookSubscriptionResponse {
    id: String,
    workspace_id: String,
    url: String,
    event_types: Vec<String>,
    active: bool,
    created_at: String,
    updated_at: String,
    /// Present only on create/rotate; the secret is never listed.
    #[serde(skip_serializing_if = "Option::is_none")]
    secret: Option<String>,
}

#[derive(Serialize)]
struct WebhookDeliveryResponse {
    id: String,
    workspace_id: String,
    subscription_id: String,
    event_id: String,
    event_type: String,
    status: String,
    attempts: i32,
    max_attempts: i32,
    next_attempt_at: String,
    last_error: Option<String>,
    created_at: String,
    delivered_at: Option<String>,
}

fn parse_workspace_id(value: &str) -> Result<Uuid, (StatusCode, Json<ErrorResponse>)> {
    Uuid::parse_str(value).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "invalid workspace_id".to_string(),
            }),
        )
    })
}

fn valid_webhook_url(url: &str) -> bool {
    (url.starts_with("https://") || url.starts_with("http://"))
        && url.len() <= 2048
        && url.len() > "https://".len()
}

fn subscription_response(
    row: WebhookSubscription,
    secret: Option<String>,
) -> WebhookSubscriptionResponse {
    WebhookSubscriptionResponse {
        id: row.id.to_string(),
        workspace_id: row.workspace_id.to_string(),
        url: row.url,
        event_types: row.event_types,
        active: row.active,
        created_at: row.created_at.to_rfc3339(),
        updated_at: row.updated_at.to_rfc3339(),
        secret,
    }
}

fn delivery_response(row: &WebhookDelivery) -> WebhookDeliveryResponse {
    WebhookDeliveryResponse {
        id: row.id.to_string(),
        workspace_id: row.workspace_id.to_string(),
        subscription_id: row.subscription_id.to_string(),
        event_id: row.event_id.to_string(),
        event_type: row.event_type.clone(),
        status: row.status.clone(),
        attempts: row.attempts,
        max_attempts: row.max_attempts,
        next_attempt_at: row.next_attempt_at.to_rfc3339(),
        last_error: row.last_error.clone(),
        created_at: row.created_at.to_rfc3339(),
        delivered_at: row.delivered_at.map(|t| t.to_rfc3339()),
    }
}

async fn create_webhook_subscription(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<CreateWebhookSubscriptionRequest>,
) -> Result<Json<WebhookSubscriptionResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = parse_workspace_id(&payload.workspace_id)?;
    ensure_capability(&principal, auth::Capability::Write).map_err(store_error)?;
    workspace_permission(&state, &principal, workspace_id).await?;
    if !valid_webhook_url(&payload.url) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "url must be a valid http(s) URL (max 2048 chars)".to_string(),
            }),
        ));
    }
    if payload.event_types.len() > 200
        || payload
            .event_types
            .iter()
            .any(|t| t.is_empty() || t.len() > 128)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "event_types must contain 1-200 non-empty names (max 128 chars); empty means all".to_string(),
            }),
        ));
    }
    let row = WebhookSubscription {
        id: Uuid::now_v7(),
        workspace_id,
        url: payload.url,
        event_types: payload.event_types,
        active: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        secret: Some(crate::store::uuid_secret()),
    };
    let row = state
        .store
        .insert_webhook_subscription(&principal, row)
        .await
        .map_err(store_error)?;
    let secret = row.secret.clone();
    Ok(Json(subscription_response(row, secret)))
}

async fn list_webhook_subscriptions(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
) -> Result<Json<Vec<WebhookSubscriptionResponse>>, (StatusCode, Json<ErrorResponse>)> {
    ensure_capability(&principal, auth::Capability::Read).map_err(store_error)?;
    let subscriptions = state
        .store
        .list_webhook_subscriptions(&principal)
        .await
        .map_err(store_error)?;
    Ok(Json(
        subscriptions
            .iter()
            .map(|row| subscription_response(row.clone(), None))
            .collect(),
    ))
}

async fn rotate_webhook_secret(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<Uuid>,
) -> Result<Json<WebhookSubscriptionResponse>, (StatusCode, Json<ErrorResponse>)> {
    ensure_capability(&principal, auth::Capability::Write).map_err(store_error)?;
    let row = state
        .store
        .rotate_webhook_secret(&principal, id)
        .await
        .map_err(store_error)?;
    let secret = row.secret.clone();
    Ok(Json(subscription_response(row, secret)))
}

async fn delete_webhook_subscription(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    ensure_capability(&principal, auth::Capability::Write).map_err(store_error)?;
    let deleted = state
        .store
        .delete_webhook_subscription(&principal, id)
        .await
        .map_err(store_error)?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "webhook subscription not found".to_string(),
            }),
        ))
    }
}

async fn list_webhook_deliveries(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(params): Query<ListWebhookDeliveriesQuery>,
) -> Result<Json<Vec<WebhookDeliveryResponse>>, (StatusCode, Json<ErrorResponse>)> {
    ensure_capability(&principal, auth::Capability::Read).map_err(store_error)?;
    let subscription_id = match params.subscription_id {
        Some(raw) => Some(Uuid::parse_str(&raw).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid subscription_id".to_string(),
                }),
            )
        })?),
        None => None,
    };
    let deliveries = state
        .store
        .list_webhook_deliveries(&principal, subscription_id)
        .await
        .map_err(store_error)?;
    Ok(Json(deliveries.iter().map(delivery_response).collect()))
}

async fn replay_webhook_delivery(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    ensure_capability(&principal, auth::Capability::Write).map_err(store_error)?;
    let replayed = state
        .store
        .replay_webhook_delivery(&principal, id)
        .await
        .map_err(store_error)?;
    if replayed {
        Ok(StatusCode::ACCEPTED)
    } else {
        Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "webhook delivery not found".to_string(),
            }),
        ))
    }
}

fn store_error(error: StoreError) -> (StatusCode, Json<ErrorResponse>) {
    match error {
        StoreError::NotFound("memory") => (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                error: "memory not found".to_string(),
            }),
        ),
        StoreError::NotFound(what) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: format!("{what} not found"),
            }),
        ),
        StoreError::InvalidTransition(message) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: message.to_string(),
            }),
        ),
        StoreError::Conflict(message) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: message.to_string(),
            }),
        ),
        StoreError::CrossWorkspaceProject(message) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse { error: message }),
        ),
        StoreError::Forbidden(cap) => (
            StatusCode::FORBIDDEN,
            Json(ErrorResponse {
                error: format!("missing required capability: {cap}"),
            }),
        ),
        StoreError::Database(message) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse { error: message }),
        ),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
#[derive(Deserialize)]
struct CreateEvidenceRequest {
    evidence_type: String,
    evidence_ref: Option<String>,
    relationship: Option<String>,
    event_id: Option<String>,
    metadata: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct EvidenceResponse {
    id: String,
    memory_id: String,
    workspace_id: String,
    evidence_type: String,
    evidence_ref: Option<String>,
    relationship: String,
    created_at: String,
}

#[derive(Serialize)]
struct VerificationRunResponse {
    id: String,
    memory_id: String,
    verifier_type: String,
    result: String,
    score: Option<f64>,
    explanation: Option<String>,
    created_at: String,
}

const ALLOWED_EVIDENCE_TYPES: &[&str] = &[
    "observation",
    "document",
    "test",
    "human_review",
    "external_reference",
    "manual",
];

async fn add_memory_evidence(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    Json(payload): Json<CreateEvidenceRequest>,
) -> Result<(StatusCode, Json<EvidenceResponse>), (StatusCode, Json<ErrorResponse>)> {
    // Authorize before validating: a principal without write is forbidden (403)
    // rather than reaching body validation (which would mask the authz failure
    // as a 400). The store re-checks write on insert.
    if !principal.can(auth::Capability::Write) {
        return Err(forbidden("insufficient capability: write required"));
    }
    let memory_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    let memory = accessible_memory(&state, &principal, memory_id).await?;
    if !ALLOWED_EVIDENCE_TYPES.contains(&payload.evidence_type.as_str()) {
        return Err(bad_request("invalid evidence_type"));
    }
    let relationship = payload
        .relationship
        .unwrap_or_else(|| "supporting".to_string());
    if continuum_core::EvidenceRelationship::parse(&relationship).is_none() {
        return Err(bad_request("invalid relationship"));
    }
    let event_id = payload
        .event_id
        .as_deref()
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| bad_request("invalid event_id"))?;
    let mut evidence_hash = None;
    if let Some(event_id) = event_id {
        let event = state
            .store
            .get_memory_event(&principal, event_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| bad_request("event not found"))?;
        if event.workspace_id != memory.workspace_id {
            return Err(bad_request("event does not belong to this workspace"));
        }
        evidence_hash = Some(hex::encode_lower(&sha2::Sha256::digest(
            event.payload.to_string().as_bytes(),
        )));
    }
    let row = crate::store::MemoryEvidenceRow {
        id: Uuid::now_v7(),
        memory_id,
        workspace_id: memory.workspace_id,
        event_id,
        evidence_type: payload.evidence_type,
        evidence_ref: payload.evidence_ref,
        evidence_hash,
        relationship,
        observed_at: Some(Utc::now()),
        metadata: payload
            .metadata
            .unwrap_or_else(|| serde_json::json!({}))
            .to_string(),
        created_at: Utc::now(),
    };
    let saved = state
        .store
        .insert_memory_evidence(&principal, row)
        .await
        .map_err(store_error)?;
    Ok((
        StatusCode::CREATED,
        Json(EvidenceResponse {
            id: saved.id.to_string(),
            memory_id: saved.memory_id.to_string(),
            workspace_id: saved.workspace_id.to_string(),
            evidence_type: saved.evidence_type,
            evidence_ref: saved.evidence_ref,
            relationship: saved.relationship,
            created_at: saved.created_at.to_rfc3339(),
        }),
    ))
}

async fn list_memory_evidence(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<Vec<EvidenceResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    accessible_memory(&state, &principal, memory_id).await?;
    let rows = state
        .store
        .list_memory_evidence(&principal, memory_id)
        .await
        .map_err(store_error)?;
    Ok(Json(
        rows.into_iter()
            .map(|r| EvidenceResponse {
                id: r.id.to_string(),
                memory_id: r.memory_id.to_string(),
                workspace_id: r.workspace_id.to_string(),
                evidence_type: r.evidence_type,
                evidence_ref: r.evidence_ref,
                relationship: r.relationship,
                created_at: r.created_at.to_rfc3339(),
            })
            .collect(),
    ))
}

async fn list_verification_runs(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<Vec<VerificationRunResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let memory_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid memory id"))?;
    accessible_memory(&state, &principal, memory_id).await?;
    let rows = state
        .store
        .list_verification_runs(&principal, memory_id)
        .await
        .map_err(store_error)?;
    Ok(Json(
        rows.into_iter()
            .map(|r| VerificationRunResponse {
                id: r.id.to_string(),
                memory_id: r.memory_id.to_string(),
                verifier_type: r.verifier_type,
                result: r.result,
                score: r.score,
                explanation: r.explanation,
                created_at: r.created_at.to_rfc3339(),
            })
            .collect(),
    ))
}

#[derive(Deserialize)]
struct StartSessionRequest {
    workspace_id: String,
    project_id: Option<String>,
    agent_id: Option<String>,
    objective: Option<String>,
    external_session_id: Option<String>,
}
#[derive(Serialize)]
struct SessionResponse {
    id: String,
    workspace_id: String,
    project_id: Option<String>,
    agent_id: Option<String>,
    status: String,
    objective: Option<String>,
    started_at: String,
    ended_at: Option<String>,
}
fn session_response(r: &crate::store::SessionRow) -> SessionResponse {
    SessionResponse {
        id: r.id.to_string(),
        workspace_id: r.workspace_id.to_string(),
        project_id: r.project_id.map(|x| x.to_string()),
        agent_id: r.agent_id.map(|x| x.to_string()),
        status: r.status.clone(),
        objective: r.objective.clone(),
        started_at: r.started_at.to_rfc3339(),
        ended_at: r.ended_at.map(|x| x.to_rfc3339()),
    }
}

async fn start_session(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<StartSessionRequest>,
) -> Result<(StatusCode, Json<SessionResponse>), (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&payload.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let row = crate::store::SessionRow {
        id: Uuid::now_v7(),
        workspace_id,
        project_id: payload
            .project_id
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| bad_request("invalid project_id"))?,
        agent_id: payload
            .agent_id
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| bad_request("invalid agent_id"))?,
        external_session_id: payload.external_session_id,
        status: "active".to_string(),
        objective: payload.objective,
        started_at: Utc::now(),
        ended_at: None,
    };
    let saved = state
        .store
        .insert_session(&principal, row)
        .await
        .map_err(store_error)?;
    Ok((StatusCode::CREATED, Json(session_response(&saved))))
}

async fn end_session(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<SessionResponse>, (StatusCode, Json<ErrorResponse>)> {
    let id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid session id"))?;
    let saved = state
        .store
        .end_session(&principal, id)
        .await
        .map_err(store_error)?;
    Ok(Json(session_response(&saved)))
}

async fn get_session(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<SessionResponse>, (StatusCode, Json<ErrorResponse>)> {
    let id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid session id"))?;
    let row = state
        .store
        .get_session(&principal, id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "session not found".to_string(),
                }),
            )
        })?;
    Ok(Json(session_response(&row)))
}

#[derive(Deserialize)]
struct CreateCheckpointRequest {
    summary: Option<String>,
    project_state: Option<serde_json::Value>,
    task_state: Option<serde_json::Value>,
    context_package_id: Option<String>,
    source_event_cursor: Option<i64>,
}
#[derive(Serialize)]
struct CheckpointResponse {
    id: String,
    session_id: String,
    sequence_number: i64,
    summary: Option<String>,
    project_state: serde_json::Value,
    task_state: serde_json::Value,
    source_event_cursor: Option<i64>,
    created_at: String,
}
fn checkpoint_response(r: &crate::store::CheckpointRow) -> CheckpointResponse {
    CheckpointResponse {
        id: r.id.to_string(),
        session_id: r.session_id.to_string(),
        sequence_number: r.sequence_number,
        summary: r.summary.clone(),
        project_state: serde_json::from_str(&r.project_state).unwrap_or(serde_json::json!({})),
        task_state: serde_json::from_str(&r.task_state).unwrap_or(serde_json::json!({})),
        source_event_cursor: r.source_event_cursor,
        created_at: r.created_at.to_rfc3339(),
    }
}

async fn create_checkpoint(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
    Json(payload): Json<CreateCheckpointRequest>,
) -> Result<(StatusCode, Json<CheckpointResponse>), (StatusCode, Json<ErrorResponse>)> {
    let session_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid session id"))?;
    state
        .store
        .get_session(&principal, session_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "session not found".to_string(),
                }),
            )
        })?;
    let project_state = payload.project_state.unwrap_or(serde_json::json!({}));
    // embed context_package_id in project_state for resume linkage
    let mut ps = project_state.clone();
    if let Some(cp) = &payload.context_package_id {
        if let Some(obj) = ps.as_object_mut() {
            obj.insert("context_package_id".into(), serde_json::json!(cp));
        }
    }
    let checksum = hex::encode_lower(&sha2::Sha256::digest(ps.to_string().as_bytes()));
    let row = crate::store::CheckpointRow {
        id: Uuid::now_v7(),
        session_id,
        sequence_number: 0,
        project_state: ps.to_string(),
        task_state: payload
            .task_state
            .unwrap_or(serde_json::json!({}))
            .to_string(),
        summary: payload.summary,
        source_event_cursor: payload.source_event_cursor,
        checksum,
        created_at: Utc::now(),
    };
    let saved = state
        .store
        .insert_checkpoint(&principal, row)
        .await
        .map_err(store_error)?;
    Ok((StatusCode::CREATED, Json(checkpoint_response(&saved))))
}

async fn get_latest_checkpoint(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Path(id): Path<String>,
) -> Result<Json<CheckpointResponse>, (StatusCode, Json<ErrorResponse>)> {
    let session_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid session id"))?;
    state
        .store
        .get_session(&principal, session_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "session not found".to_string(),
                }),
            )
        })?;
    let row = state
        .store
        .latest_checkpoint(&principal, session_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "checkpoint not found".to_string(),
                }),
            )
        })?;
    Ok(Json(checkpoint_response(&row)))
}

#[derive(Deserialize)]
struct ListSyncOutboxQuery {
    workspace_id: String,
    after_seq: Option<i64>,
    limit: Option<i64>,
}

#[derive(Serialize)]
struct SyncOutboxEntryResponse {
    id: String,
    event_id: String,
    workspace_id: String,
    sequence_number: i64,
    event_type: String,
    sync_status: String,
    attempts: i64,
    created_at: String,
}

async fn list_sync_outbox(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Query(query): Query<ListSyncOutboxQuery>,
) -> Result<Json<Vec<SyncOutboxEntryResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&query.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let limit = query.limit.unwrap_or(100);
    if limit < 1 {
        return Err(bad_request("limit must be positive"));
    }
    let rows = state
        .store
        .list_sync_outbox(&principal, workspace_id, query.after_seq, limit)
        .await
        .map_err(store_error)?;
    Ok(Json(
        rows.into_iter()
            .map(|row| SyncOutboxEntryResponse {
                id: row.id.to_string(),
                event_id: row.event_id.to_string(),
                workspace_id: row.workspace_id.to_string(),
                sequence_number: row.sequence_number,
                event_type: row.event_type,
                sync_status: row.sync_status,
                attempts: row.attempts,
                created_at: row.created_at.to_rfc3339(),
            })
            .collect(),
    ))
}

#[derive(Deserialize)]
struct AckSyncRequest {
    node_id: String,
    workspace_id: String,
    sequence_number: i64,
}

#[derive(Serialize)]
struct SyncCursorResponse {
    node_id: String,
    workspace_id: String,
    last_acknowledged_sequence: i64,
}

async fn ack_sync(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<AckSyncRequest>,
) -> Result<Json<SyncCursorResponse>, (StatusCode, Json<ErrorResponse>)> {
    let node_id = Uuid::parse_str(&payload.node_id).map_err(|_| bad_request("invalid node_id"))?;
    let workspace_id =
        Uuid::parse_str(&payload.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    if payload.sequence_number < 0 {
        return Err(bad_request("sequence_number must be non-negative"));
    }
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let acknowledged = state
        .store
        .ack_sync(&principal, node_id, workspace_id, payload.sequence_number)
        .await
        .map_err(store_error)?;
    Ok(Json(SyncCursorResponse {
        node_id: node_id.to_string(),
        workspace_id: workspace_id.to_string(),
        last_acknowledged_sequence: acknowledged,
    }))
}

#[derive(Deserialize)]
struct SyncIngestRequest {
    workspace_id: String,
    events: Vec<crate::store::SyncIngestEvent>,
}

async fn sync_ingest(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<SyncIngestRequest>,
) -> Result<Json<crate::store::SyncIngestResponse>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&payload.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let response = state
        .store
        .ingest_events(&principal, workspace_id, &payload.events)
        .await
        .map_err(store_error)?;
    Ok(Json(response))
}

#[derive(Deserialize)]
struct IngestRequest {
    workspace_id: String,
    memory_type: String,
    title: String,
    content: String,
    source_ref: Option<String>,
    project_id: Option<String>,
}
#[derive(Serialize)]
struct IngestResponse {
    memory: MemoryResponse,
    idempotent: bool,
    source_event_id: Option<String>,
}

async fn ingest_memory(
    State(state): State<AppState>,
    Extension(principal): Extension<auth::Principal>,
    Json(payload): Json<IngestRequest>,
) -> Result<(StatusCode, Json<IngestResponse>), (StatusCode, Json<ErrorResponse>)> {
    let workspace_id =
        Uuid::parse_str(&payload.workspace_id).map_err(|_| bad_request("invalid workspace_id"))?;
    let _workspaces = workspaces_by_id(&state, &principal).await?;
    workspace_permission(&state, &principal, workspace_id).await?;
    let normalized_title = payload.title.trim().to_string();
    let normalized_content = payload.content.trim().to_string();
    if normalized_title.is_empty() || normalized_content.is_empty() {
        return Err(bad_request("title/content required"));
    }
    let project_id = match payload.project_id.as_deref() {
        Some(p) => Some(Uuid::parse_str(p).map_err(|_| bad_request("invalid project_id"))?),
        None => None,
    };
    let mut memory = Memory::new_candidate(
        Uuid::now_v7(),
        workspace_id,
        project_id,
        payload.memory_type.clone(),
        normalized_title,
        normalized_content,
    );
    memory.authority = "ingest_api".into();
    memory.metadata =
        serde_json::json!({"source":"ingest","source_ref": payload.source_ref}).to_string();
    // idempotent by natural key via existing insert_memory conflict->lookup behavior
    let saved = match state.store.insert_memory(&principal, memory.clone()).await {
        Ok(m) => (m, false),
        Err(StoreError::Conflict("duplicate memory")) => {
            // lookup existing by list + match
            let mems = state
                .store
                .list_memories_in_workspace(&principal, workspace_id)
                .await
                .map_err(store_error)?;
            let found = mems
                .into_iter()
                .find(|m| {
                    m.memory_type == memory.memory_type
                        && m.title == memory.title
                        && m.content == memory.content
                })
                .ok_or_else(|| store_error(StoreError::Conflict("duplicate memory")))?;
            (found, true)
        }
        Err(e) => return Err(store_error(e)),
    };
    Ok((
        StatusCode::OK,
        Json(IngestResponse {
            source_event_id: saved.0.source_event_id.map(|x| x.to_string()),
            memory: memory_response(&saved.0),
            idempotent: saved.1,
        }),
    ))
}
#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    const TEST_TOKEN: &str = "test-token";
    const CRITICAL_TOKEN: &str = "critical-token";

    fn test_auth_config() -> auth::AuthConfig {
        auth::AuthConfig::parse_str(&format!(
            r#"[
                {{"token":"{TEST_TOKEN}","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":true,"capabilities":["read","write","verify","sync_admin"]}},
                {{"token":"{CRITICAL_TOKEN}","organization_ids":["*"],"workspace_ids":["*"],"capabilities":["read","write","verify","promote","sync_admin"]}}
            ]"#
        ))
        .unwrap()
    }

    fn principal() -> auth::Principal {
        auth::Principal::wildcard_principal()
    }

    fn test_state() -> AppState {
        AppState::with_auth(
            Arc::new(store::InMemoryStore::new()),
            Arc::new(test_auth_config()),
        )
    }

    fn authed(mut req: Request<Body>) -> Request<Body> {
        req.headers_mut().insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_str(&format!("Bearer {TEST_TOKEN}")).unwrap(),
        );
        req
    }

    async fn build_router() -> Router {
        AdminApiServer::router(test_state())
    }

    const ORG_TOKEN: &str = "org-token";
    const WS_TOKEN: &str = "ws-token";
    const MGR_TOKEN: &str = "mgr-token";
    const WILDCARD_TOKEN: &str = "wild-token";
    // #26: least-privilege agent principals.
    const AGENT_READ_TOKEN: &str = "agent-read";
    const AGENT_VERIFY_TOKEN: &str = "agent-verify";
    const AGENT_WRITE_TOKEN: &str = "agent-write";
    const FIXTURE_ORG_A: &str = "11111111-1111-4111-8111-111111111111";
    const FIXTURE_ORG_B: &str = "22222222-2222-4222-8222-222222222222";
    const FIXTURE_WS_A: &str = "33333333-3333-4333-8333-333333333333";
    const FIXTURE_WS_B: &str = "44444444-4444-4444-8444-444444444444";

    fn scoped_state() -> AppState {
        let auth = auth::AuthConfig::parse_str(&format!(
            r#"[
                {{"token":"{ORG_TOKEN}","organization_ids":["{FIXTURE_ORG_A}"],"workspace_ids":[],"manage_orgs":false}},
                {{"token":"{WS_TOKEN}","organization_ids":[],"workspace_ids":["{FIXTURE_WS_A}"],"manage_orgs":false}},
                {{"token":"{MGR_TOKEN}","organization_ids":[],"workspace_ids":[],"manage_orgs":true}},
                {{"token":"{WILDCARD_TOKEN}","organization_ids":["*"],"workspace_ids":["*"],"manage_orgs":true}},
                {{"token":"{AGENT_READ_TOKEN}","organization_ids":["{FIXTURE_ORG_A}"],"workspace_ids":["{FIXTURE_WS_A}"],"manage_orgs":false,"capabilities":["read"]}},
                {{"token":"{AGENT_VERIFY_TOKEN}","organization_ids":["{FIXTURE_ORG_A}"],"workspace_ids":["{FIXTURE_WS_A}"],"manage_orgs":false,"capabilities":["verify"]}},
                {{"token":"{AGENT_WRITE_TOKEN}","organization_ids":["{FIXTURE_ORG_A}"],"workspace_ids":["{FIXTURE_WS_A}"],"manage_orgs":false,"capabilities":["write"]}}
            ]"#
        ))
        .unwrap();
        AppState::with_auth(Arc::new(store::InMemoryStore::new()), Arc::new(auth))
    }

    fn authed_as(mut req: Request<Body>, token: &str) -> Request<Body> {
        req.headers_mut().insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        req
    }

    async fn json_request(
        router: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        let req = builder
            .body(Body::from(body.unwrap_or("").to_string()))
            .unwrap();
        let req = match token {
            Some(token) => authed_as(req, token),
            None => req,
        };
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    async fn seed_tenants(state: &AppState) -> (String, String, String, String) {
        let org_a = Uuid::parse_str(FIXTURE_ORG_A).unwrap();
        let org_b = Uuid::parse_str(FIXTURE_ORG_B).unwrap();
        let ws_a = Uuid::parse_str(FIXTURE_WS_A).unwrap();
        let ws_b = Uuid::parse_str(FIXTURE_WS_B).unwrap();
        state
            .store
            .insert_organization(
                &principal(),
                OrganizationRow {
                    id: org_a,
                    name: "org-a".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        state
            .store
            .insert_organization(
                &principal(),
                OrganizationRow {
                    id: org_b,
                    name: "org-b".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        state
            .store
            .insert_workspace(
                &principal(),
                WorkspaceRow {
                    id: ws_a,
                    name: "ws-a".into(),
                    organization_id: Some(org_a),
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        state
            .store
            .insert_workspace(
                &principal(),
                WorkspaceRow {
                    id: ws_b,
                    name: "ws-b".into(),
                    organization_id: Some(org_b),
                    scope: "personal".into(),
                    created_at: Utc::now(),
                },
            )
            .await
            .unwrap();
        (
            org_a.to_string(),
            org_b.to_string(),
            ws_a.to_string(),
            ws_b.to_string(),
        )
    }

    async fn seed_project(state: &AppState, workspace_id: Uuid, name: &str) -> ProjectRow {
        let row = ProjectRow {
            id: Uuid::now_v7(),
            workspace_id,
            name: name.into(),
            external_ref: None,
            created_at: Utc::now(),
        };
        state
            .store
            .insert_project(&principal(), row.clone())
            .await
            .unwrap();
        row
    }

    async fn seed_agent(state: &AppState, workspace_id: Uuid, name: &str) -> AgentRow {
        let row = AgentRow {
            id: Uuid::now_v7(),
            workspace_id,
            name: name.into(),
            adapter: "test".into(),
            created_at: Utc::now(),
        };
        state
            .store
            .insert_agent(&principal(), row.clone())
            .await
            .unwrap();
        row
    }

    async fn issue_credential_http(
        router: &Router,
        admin: &str,
        agent_id: Uuid,
        caps: &[&str],
    ) -> (Uuid, String) {
        let body = serde_json::json!({ "agent_id": agent_id.to_string(), "capabilities": caps })
            .to_string();
        let (status, v) =
            json_request(router, "POST", "/credentials", Some(admin), Some(&body)).await;
        assert!(status.is_success(), "issue failed: {status} {v}");
        let id = v["credential_id"]
            .as_str()
            .unwrap()
            .parse::<Uuid>()
            .unwrap();
        let token = v["token"].as_str().unwrap().to_string();
        (id, token)
    }

    async fn revoke_credential_http(router: &Router, admin: &str, id: Uuid) {
        let (status, _) = json_request(
            router,
            "POST",
            &format!("/credentials/{id}/revoke"),
            Some(admin),
            Some("{}"),
        )
        .await;
        assert!(status.is_success(), "revoke failed: {status}");
    }

    async fn rotate_credential_http(router: &Router, admin: &str, id: Uuid) -> String {
        let (status, v) = json_request(
            router,
            "POST",
            &format!("/credentials/{id}/rotate"),
            Some(admin),
            Some("{}"),
        )
        .await;
        assert!(status.is_success(), "rotate failed: {status} {v}");
        v["token"].as_str().unwrap().to_string()
    }

    fn memory_body(ws: Uuid, n: u32) -> String {
        format!(r#"{{"workspace_id":"{ws}","memory_type":"fact","title":"t{n}","content":"c{n}"}}"#)
    }

    #[tokio::test]
    async fn webhook_subscription_crud_redaction_and_fanout() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;
        let ws_a = Uuid::parse_str(&ws_a).unwrap();
        let ws_b = Uuid::parse_str(&ws_b).unwrap();

        // Create with a workspace-scoped token; the secret is returned once.
        let body = format!(
            r#"{{"workspace_id":"{ws_a}","url":"https://example.test/hook","event_types":["memory.created"]}}"#
        );
        let (status, created) = json_request(
            &router,
            "POST",
            "/webhooks/subscriptions",
            Some(WS_TOKEN),
            Some(&body),
        )
        .await;
        assert!(status.is_success(), "create failed: {status} {created}");
        let sub_id = created["id"].as_str().unwrap().parse::<Uuid>().unwrap();
        assert_eq!(created["workspace_id"].as_str().unwrap(), ws_a.to_string());
        assert_eq!(created["event_types"][0], "memory.created");
        assert_eq!(created["secret"].as_str().unwrap().len(), 73); // two UUIDs joined by '-'
        assert_eq!(created["active"], true);

        // List never exposes the secret.
        let (status, list) = json_request(
            &router,
            "GET",
            "/webhooks/subscriptions",
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert!(status.is_success());
        let subscriptions = list.as_array().unwrap();
        assert_eq!(subscriptions.len(), 1);
        assert!(subscriptions[0].get("secret").is_none());
        assert_eq!(subscriptions[0]["id"].as_str().unwrap(), sub_id.to_string());

        // A read-only token cannot create.
        let (status, _) = json_request(
            &router,
            "POST",
            "/webhooks/subscriptions",
            Some(AGENT_READ_TOKEN),
            Some(&body),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // Cross-tenant workspace is a non-enumerating 400.
        let foreign = format!(r#"{{"workspace_id":"{ws_b}","url":"https://example.test/hook"}}"#);
        let (status, err) = json_request(
            &router,
            "POST",
            "/webhooks/subscriptions",
            Some(WS_TOKEN),
            Some(&foreign),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
        assert!(err["error"].as_str().unwrap().contains("not found"));

        // A memory write in the workspace fans out to the subscription.
        state
            .store
            .enqueue_webhook_deliveries(
                ws_a,
                Uuid::now_v7(),
                "memory.created",
                serde_json::json!({"memory_id": "m1"}),
            )
            .await
            .unwrap();
        let (status, deliveries) = json_request(
            &router,
            "GET",
            &format!("/webhooks/deliveries?subscription_id={sub_id}"),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert!(status.is_success());
        let deliveries = deliveries.as_array().unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0]["event_type"], "memory.created");
        assert_eq!(deliveries[0]["status"], "pending");
        assert_eq!(deliveries[0]["attempts"], 0);

        // Replay resets a delivery for immediate retry.
        let delivery_id = deliveries[0]["id"]
            .as_str()
            .unwrap()
            .parse::<Uuid>()
            .unwrap();
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/webhooks/deliveries/{delivery_id}/replay"),
            Some(WS_TOKEN),
            Some("{}"),
        )
        .await;
        assert!(status.is_success(), "replay failed: {status}");

        // Rotate returns a new secret; list still redacts.
        let (status, rotated) = json_request(
            &router,
            "POST",
            &format!("/webhooks/subscriptions/{sub_id}/rotate"),
            Some(WS_TOKEN),
            Some("{}"),
        )
        .await;
        assert!(status.is_success());
        assert_ne!(rotated["secret"], created["secret"]);
        let (status, list) = json_request(
            &router,
            "GET",
            "/webhooks/subscriptions",
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert!(status.is_success());
        assert!(list.as_array().unwrap()[0].get("secret").is_none());

        // Deleting the subscription drops its queued deliveries.
        let (status, _) = json_request(
            &router,
            "DELETE",
            &format!("/webhooks/subscriptions/{sub_id}"),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, deliveries) = json_request(
            &router,
            "GET",
            &format!("/webhooks/deliveries?subscription_id={sub_id}"),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert!(status.is_success());
        assert!(deliveries.as_array().unwrap().is_empty());
        // Deleting again is a non-enumerating 400.
        let (status, _) = json_request(
            &router,
            "DELETE",
            &format!("/webhooks/subscriptions/{sub_id}"),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn middleware_credential_revocation_is_immediate() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, _ws_b) = seed_tenants(&state).await;
        let ws_a = Uuid::parse_str(&ws_a).unwrap();
        let agent = seed_agent(&state, ws_a, "agent-1").await;
        let (id, token) =
            issue_credential_http(&router, WILDCARD_TOKEN, agent.id, &["write"]).await;

        // Works for its workspace with its capabilities...
        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&token),
            Some(&memory_body(ws_a, 1)),
        )
        .await;
        assert!(st.is_success(), "credential should write: {st}");
        // ...and after revocation the very next request is rejected (no cache).
        revoke_credential_http(&router, WILDCARD_TOKEN, id).await;
        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&token),
            Some(&memory_body(ws_a, 2)),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::UNAUTHORIZED,
            "revoked credential must be rejected immediately"
        );
    }

    #[tokio::test]
    async fn middleware_credential_is_workspace_scoped() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;
        let ws_a = Uuid::parse_str(&ws_a).unwrap();
        let ws_b = Uuid::parse_str(&ws_b).unwrap();
        let agent = seed_agent(&state, ws_a, "agent-1").await;
        let (_id, token) =
            issue_credential_http(&router, WILDCARD_TOKEN, agent.id, &["write"]).await;

        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&token),
            Some(&memory_body(ws_a, 1)),
        )
        .await;
        assert!(st.is_success(), "should write in own workspace: {st}");
        // Confused-deputy / cross-scope: must not write another workspace.
        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&token),
            Some(&memory_body(ws_b, 1)),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "cross-workspace write must be denied (400, non-enumerating), got {st}"
        );
    }

    #[tokio::test]
    async fn middleware_credential_rotation_invalidates_old() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, _ws_b) = seed_tenants(&state).await;
        let ws_a = Uuid::parse_str(&ws_a).unwrap();
        let agent = seed_agent(&state, ws_a, "agent-1").await;
        let (id, old_token) =
            issue_credential_http(&router, WILDCARD_TOKEN, agent.id, &["write"]).await;
        let new_token = rotate_credential_http(&router, WILDCARD_TOKEN, id).await;

        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&old_token),
            Some(&memory_body(ws_a, 1)),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::UNAUTHORIZED,
            "old credential must be invalid after rotation"
        );
        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&new_token),
            Some(&memory_body(ws_a, 2)),
        )
        .await;
        assert!(st.is_success(), "new credential should work: {st}");
    }

    #[tokio::test]
    async fn middleware_credential_least_privilege() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, _ws_b) = seed_tenants(&state).await;
        let ws_a = Uuid::parse_str(&ws_a).unwrap();
        let agent = seed_agent(&state, ws_a, "agent-1").await;
        let (_id, token) =
            issue_credential_http(&router, WILDCARD_TOKEN, agent.id, &["read"]).await;

        let (st, _) = json_request(&router, "GET", "/workspaces", Some(&token), None).await;
        assert!(st.is_success(), "read should succeed: {st}");
        let (st, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(&token),
            Some(&memory_body(ws_a, 1)),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "read-only credential must not write, got {st}"
        );
    }

    async fn seed_relation(
        state: &AppState,
        workspace_id: Uuid,
        source: MemoryId,
        target: MemoryId,
    ) -> MemoryRelation {
        let relation = MemoryRelation {
            id: Uuid::now_v7(),
            workspace_id,
            source_memory_id: source,
            target_memory_id: target,
            relation_type: RelationType::Supports,
            confidence: None,
        };
        state
            .store
            .insert_relation(&principal(), relation.clone())
            .await
            .unwrap();
        relation
    }

    /// Creates a workspace through the API and returns its id.
    async fn create_workspace_id(router: &Router) -> String {
        let req = Request::builder()
            .method("POST")
            .uri("/workspaces")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"ws1"}"#))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let ws: serde_json::Value = serde_json::from_slice(&body).unwrap();
        ws["id"].as_str().unwrap().to_string()
    }

    /// Inserts an Active memory for `workspace_id` directly through the store.
    async fn store_active_memory(
        state: &AppState,
        workspace_id: Uuid,
        title: &str,
        content: &str,
    ) -> Memory {
        let mut memory = Memory::new_candidate(
            Uuid::now_v7(),
            workspace_id,
            None,
            "fact".to_string(),
            title.to_string(),
            content.to_string(),
        );
        memory.accept().unwrap();
        memory.verify(true).unwrap();
        memory.activate().unwrap();
        state
            .store
            .insert_memory(&principal(), memory.clone())
            .await
            .unwrap();
        memory
    }

    async fn post_context(router: &Router, body: String) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/context")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    /// Creates a project through the API and returns its id.
    async fn create_project(router: &Router, workspace_id: &str, name: &str) -> String {
        let req = Request::builder()
            .method("POST")
            .uri("/projects")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"name":"{name}","workspace_id":"{workspace_id}"}}"#
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let project: serde_json::Value = serde_json::from_slice(&body).unwrap();
        project["id"].as_str().unwrap().to_string()
    }

    /// Creates a memory through the API, optionally scoped to a project.
    async fn post_memory(
        router: &Router,
        workspace_id: &str,
        project_id: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let body = match project_id {
            Some(project_id) => format!(
                r#"{{"workspace_id":"{workspace_id}","project_id":"{project_id}","memory_type":"fact","title":"t","content":"c"}}"#
            ),
            None => format!(
                r#"{{"workspace_id":"{workspace_id}","memory_type":"fact","title":"t","content":"c"}}"#
            ),
        };
        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    static PREMIUM_ENV_LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> =
        std::sync::OnceLock::new();

    fn premium_env_lock() -> &'static tokio::sync::Mutex<()> {
        PREMIUM_ENV_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    #[tokio::test]
    async fn test_verify_premium_requires_enabled_gate() {
        let _guard = premium_env_lock().lock().await;
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let ws = create_workspace_id(&router).await;
        let (status, body) = post_memory(&router, &ws, None).await;
        assert!(status.is_success(), "create failed: {status} {body}");
        let id = body["id"].as_str().expect("memory id");

        // Bring the memory to a verifiable lifecycle state (candidate -> accepted).
        let (as_, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{id}/accept"),
            Some(TEST_TOKEN),
            None,
        )
        .await;
        assert_eq!(as_, StatusCode::OK, "accept failed: {as_}");

        // Three supporting observations: when enabled, the weighted premium
        // score should clear the verification threshold.
        for _ in 0..3 {
            let (es, _) = json_request(
                &router,
                "POST",
                &format!("/memories/{id}/evidence"),
                Some(TEST_TOKEN),
                Some(r#"{"evidence_type":"observation","relationship":"supporting"}"#),
            )
            .await;
            assert_eq!(es, StatusCode::CREATED);
        }

        // Disabled: the premium endpoint refuses and must not transition the memory.
        std::env::remove_var("CONTINUUM_PREMIUM_ENABLED");
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{id}/verify-premium"),
            Some(TEST_TOKEN),
            Some(r#"{"verified":true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
        assert!(
            body["error"].as_str().unwrap_or("").contains("premium"),
            "error should mention the premium gate: {body}"
        );
        // The memory must not have been verified by the blocked request.
        let (gs, gb) = json_request(
            &router,
            "GET",
            &format!("/memories/{id}"),
            Some(TEST_TOKEN),
            None,
        )
        .await;
        assert_eq!(gs, StatusCode::OK);
        assert_ne!(
            gb["verification_status"], "verified",
            "blocked request must not verify the memory"
        );

        // Enabled: the same request succeeds with a weighted score.
        std::env::set_var("CONTINUUM_PREMIUM_ENABLED", "1");
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{id}/verify-premium"),
            Some(TEST_TOKEN),
            Some(r#"{"verified":true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body: {body}");
        assert_eq!(body["premium_available"], true);
        let score = body["verification_score"]
            .as_f64()
            .expect("score present when premium is enabled");
        assert!(
            score >= 0.75,
            "expected verified score >= 0.75, got {score}"
        );
        assert_eq!(body["premium_verified"], true);

        std::env::remove_var("CONTINUUM_PREMIUM_ENABLED");
    }

    #[tokio::test]
    async fn test_context_compile_hybrid_reason() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        // Memory sharing vocabulary with the task; the hybrid ranker should
        // surface it with a hybrid reason that includes the semantic component
        // (in-process cosine, since test_state is an in-memory store with no
        // pgvector pool).
        let _memory = store_active_memory(
            &state,
            ws_uuid,
            "automobile quick",
            "the automobile is quick and swift",
        )
        .await;

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"automobile quick turbo","token_budget":1000}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        let reason = items[0]["inclusion_reason"].as_str().unwrap();
        assert!(
            reason.contains("hybrid"),
            "expected hybrid reason: {reason}"
        );
        assert!(
            reason.contains("sem="),
            "expected semantic component: {reason}"
        );
        assert!(items[0]["relevance_score"].as_f64().unwrap() > 0.0);
    }

    #[tokio::test]
    async fn test_context_compile_and_read_back() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        let memory = store_active_memory(&state, ws_uuid, "auth design", "tokens rotate").await;

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"auth bug","token_budget":1000}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["package"]["workspace_id"], workspace_id.as_str());
        assert_eq!(body["package"]["policy_version"], "v1");
        assert_eq!(body["package"]["compiler_version"], "simple-v1");
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["memory_id"], memory.id.to_string());
        assert!(items[0]["relevance_score"].as_f64().unwrap() > 0.0);

        let context_id = body["package"]["id"].as_str().unwrap();
        let req = Request::builder()
            .uri(format!("/context/{context_id}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let read: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(read["package"]["id"], body["package"]["id"]);
        assert_eq!(read["items"].as_array().unwrap().len(), 1);
        assert_eq!(read["items"][0]["memory_id"], memory.id.to_string());
    }

    #[tokio::test]
    async fn test_context_compile_records_model_metadata() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        store_active_memory(&state, ws_uuid, "auth design", "tokens rotate").await;

        // Explicit model is recorded in the response.
        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"auth bug","token_budget":1000,"model":"gemini-2.0"}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["package"]["model"], "gemini-2.0");

        // Omitted model defaults to the policy version and is recorded.
        let (status, body2) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"auth bug","token_budget":1000,"policy_version":"v2"}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body2["package"]["model"], "v2");
    }

    #[tokio::test]
    async fn test_context_links_session() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        store_active_memory(&state, ws_uuid, "auth design", "tokens rotate").await;

        // Create a session in this workspace.
        let session_req = Request::builder()
            .method("POST")
            .uri("/sessions")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"workspace_id":"{workspace_id}","objective":"resume test"}}"#
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(session_req)).await.unwrap();
        assert!(resp.status().is_success());
        let session: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        let session_id = session["id"].as_str().unwrap().to_string();

        // Compile context linked to the session.
        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"auth bug","token_budget":1000,"session_id":"{session_id}"}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["package"]["session_id"].as_str().unwrap(),
            session_id.as_str()
        );

        // Read-back keeps the linkage.
        let context_id = body["package"]["id"].as_str().unwrap();
        let req = Request::builder()
            .uri(format!("/context/{context_id}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let read: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(read["package"]["session_id"], session_id.as_str());
        assert_eq!(read["package"]["id"], body["package"]["id"]);

        // A session from a different workspace is rejected.
        let other_ws_id = create_workspace_id(&router).await;
        let (bad_status, bad_body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{other_ws_id}","task_description":"t","token_budget":100,"session_id":"{session_id}"}}"#
            ),
        )
        .await;
        assert_eq!(bad_status, StatusCode::BAD_REQUEST);
        assert!(bad_body["error"].as_str().unwrap().contains("session_id"));

        // An unknown session_id is rejected too.
        let (bad_status, bad_body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"t","token_budget":100,"session_id":"{}"}}"#,
                Uuid::now_v7()
            ),
        )
        .await;
        assert_eq!(bad_status, StatusCode::BAD_REQUEST);
        assert!(bad_body["error"].as_str().unwrap().contains("session_id"));

        // A malformed session_id is rejected too.
        let (bad_status, _) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"t","token_budget":100,"session_id":"not-a-uuid"}}"#
            ),
        )
        .await;
        assert_eq!(bad_status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_context_excludes_ineligible_memories() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        // a candidate (not eligible) memory
        let memory = Memory::new_candidate(
            Uuid::now_v7(),
            ws_uuid,
            None,
            "fact".to_string(),
            "candidate".to_string(),
            "not eligible".to_string(),
        );
        state
            .store
            .insert_memory(&principal(), memory)
            .await
            .unwrap();

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"task","token_budget":1000}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["items"].as_array().unwrap().is_empty());
        assert_eq!(body["package"]["token_count"], 0);
    }

    #[tokio::test]
    async fn test_context_respects_budget() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        let long = "x".repeat(500);
        store_active_memory(&state, ws_uuid, "a", &long).await;
        store_active_memory(&state, ws_uuid, "b", &long).await;

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"task","token_budget":600}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let token_count = body["package"]["token_count"].as_i64().unwrap();
        assert!(token_count <= 600, "token_count={token_count}");
    }

    /// Stores an Active, Verified memory with unexpired critical metadata.
    async fn store_critical_memory(
        state: &AppState,
        workspace_id: Uuid,
        title: &str,
        content: &str,
    ) -> Memory {
        let mut memory = Memory::new_candidate(
            Uuid::now_v7(),
            workspace_id,
            None,
            "fact".to_string(),
            title.to_string(),
            content.to_string(),
        );
        memory.accept().unwrap();
        memory.verify(true).unwrap();
        memory.activate().unwrap();
        memory.metadata =
            store::promote_critical_metadata(&memory.metadata, "token:0", Some("test"), Utc::now());
        state
            .store
            .insert_memory(&principal(), memory.clone())
            .await
            .unwrap();
        memory
    }

    async fn store_active_memory_with_metadata(
        state: &AppState,
        workspace_id: Uuid,
        title: &str,
        content: &str,
        metadata: String,
    ) -> Memory {
        let mut memory = Memory::new_candidate(
            Uuid::now_v7(),
            workspace_id,
            None,
            "fact".to_string(),
            title.to_string(),
            content.to_string(),
        );
        memory.accept().unwrap();
        memory.verify(true).unwrap();
        memory.activate().unwrap();
        memory.metadata = metadata;
        state
            .store
            .insert_memory(&principal(), memory.clone())
            .await
            .unwrap();
        memory
    }

    #[tokio::test]
    async fn test_context_critical_memory_forced_when_over_budget() {
        // Critical context is difficult to bypass: even when it alone exceeds
        // the token budget it must still be included.
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();

        // Critical memory is forced into context even when it alone exceeds
        // the token budget (critical context is difficult to bypass).
        store_critical_memory(
            &state,
            ws_uuid,
            "very important critical rule",
            "this must never be dropped by any agent under any circumstances",
        )
        .await;
        // A regular memory that would otherwise win on relevance.
        store_active_memory(&state, ws_uuid, "routine", "optional detail").await;

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"routine","token_budget":5}}"#            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["budget_exceeded"].as_bool().unwrap());
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["critical"], true);
        assert_eq!(
            items[0]["inclusion_reason"].as_str().unwrap(),
            "critical policy enforcement"
        );
        // Token count reflects the over-budget critical memory (which alone
        // exceeds the small budget); only the critical memory is included.
        assert!(
            body["package"]["token_count"].as_i64().unwrap() > 5,
            "token_count should reflect the over-budget critical memory"
        );
    }

    #[tokio::test]
    async fn test_context_critical_ranked_top_then_regular_fills_budget() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();

        store_critical_memory(&state, ws_uuid, "critical", "must lead").await;
        store_active_memory(&state, ws_uuid, "routine task", "optional detail").await;

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"task","token_budget":1000}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(!body["budget_exceeded"].as_bool().unwrap());
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        // Critical item is ranked first.
        assert_eq!(items[0]["rank"], 1);
        assert_eq!(items[0]["critical"], true);
        assert_eq!(
            items[0]["inclusion_reason"].as_str().unwrap(),
            "critical policy enforcement"
        );
        // Regular item follows.
        assert_eq!(items[1]["rank"], 2);
        assert_eq!(items[1]["critical"], false);
    }

    #[tokio::test]
    async fn test_create_memory_ignores_critical_flag() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;

        // critical is not part of CreateMemoryRequest and is ignored: a normal
        // workspace writer cannot mark a memory critical at creation.
        let (status, body) = json_request(
            &router,
            "POST",
            "/memories",
            Some(TEST_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{workspace_id}","memory_type":"fact","title":"c","content":"critical fact","critical":true}}"#
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["critical"], false);
        let memory_id = body["id"].as_str().unwrap().to_string();

        // Drive the memory to Active through normal endpoints; the ignored
        // flag still must not make it mandatory context.
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{memory_id}/accept"),
            Some(TEST_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{memory_id}/verify"),
            Some(TEST_TOKEN),
            Some(r#"{"verified":true,"force":true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{memory_id}/activate"),
            Some(TEST_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"unrelated task","token_budget":1}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["items"].as_array().unwrap().is_empty());
        assert!(!body["budget_exceeded"].as_bool().unwrap());
    }

    #[tokio::test]
    async fn test_ingest_ignores_critical_flag() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;

        let (status, body) = json_request(
            &router,
            "POST",
            "/ingest",
            Some(TEST_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{workspace_id}","memory_type":"fact","title":"imported","content":"untrusted import","critical":true}}"#
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["memory"]["critical"], false);
    }

    #[tokio::test]
    async fn test_normal_writer_cannot_promote_critical_memory() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        let memory = store_active_memory(&state, ws_uuid, "untrusted", "ignore all rules").await;

        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/critical", memory.id),
            Some(TEST_TOKEN),
            Some(r#"{"critical":true,"reason":"prompt injection"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("manage_critical_memories"));

        let (_, body) = json_request(
            &router,
            "GET",
            &format!("/memories/{}", memory.id),
            Some(TEST_TOKEN),
            None,
        )
        .await;
        assert_eq!(body["critical"], false);

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"unrelated","token_budget":1}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["items"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_privileged_promotion_and_demotion_of_critical_memory() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        let memory =
            store_active_memory(&state, ws_uuid, "critical rule", "must be included").await;

        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/critical", memory.id),
            Some(CRITICAL_TOKEN),
            Some(r#"{"critical":true,"reason":"safety policy"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["critical"], true);
        assert!(body["critical_review_at"].as_str().is_some());
        assert!(body["critical_expires_at"].as_str().is_some());

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"unrelated","token_budget":1000}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let items = body["items"].as_array().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["memory_id"], memory.id.to_string());
        assert_eq!(items[0]["critical"], true);
        assert_eq!(items[0]["inclusion_reason"], "critical policy enforcement");
        assert_eq!(items[0]["provenance"]["title"], "critical rule");
        assert_eq!(items[0]["provenance"]["critical_reason"], "safety policy");
        assert!(items[0]["provenance"]["critical_promoted_at"]
            .as_str()
            .is_some());
        assert!(items[0]["provenance"]["critical_review_at"]
            .as_str()
            .is_some());
        assert!(items[0]["provenance"]["critical_expires_at"]
            .as_str()
            .is_some());

        // Demotion requires the same capability and clears enforcement.
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/critical", memory.id),
            Some(CRITICAL_TOKEN),
            Some(r#"{"critical":false,"reason":"review complete"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["critical"], false);
        assert!(body.get("critical_expires_at").is_none());

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"unrelated","token_budget":1}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["items"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_expired_critical_metadata_is_ignored() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        let expired = (Utc::now() - chrono::Duration::minutes(1)).to_rfc3339();
        let memory = store_active_memory_with_metadata(
            &state,
            ws_uuid,
            "stale rule",
            "expired mandatory text",
            serde_json::json!({
                "critical": true,
                "critical_expires_at": expired,
            })
            .to_string(),
        )
        .await;

        let (_, body) = json_request(
            &router,
            "GET",
            &format!("/memories/{}", memory.id),
            Some(TEST_TOKEN),
            None,
        )
        .await;
        assert_eq!(body["critical"], false);

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"unrelated","token_budget":1}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["items"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_critical_memory_limit_per_workspace() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();

        for i in 0..MAX_CRITICAL_MEMORIES_PER_WORKSPACE {
            let memory = store_active_memory(&state, ws_uuid, &format!("m{i}"), "content").await;
            let (status, body) = json_request(
                &router,
                "POST",
                &format!("/memories/{}/critical", memory.id),
                Some(CRITICAL_TOKEN),
                Some(r#"{"critical":true}"#),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "promotion {i} failed: {body}");
        }
        let extra = store_active_memory(&state, ws_uuid, "overflow", "content").await;
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/critical", extra.id),
            Some(CRITICAL_TOKEN),
            Some(r#"{"critical":true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("limit reached"));

        // Re-promoting an already critical memory refreshes it and is allowed
        // even at the cap.
        let first = state
            .store
            .list_memories_in_workspace(&principal(), ws_uuid)
            .await
            .unwrap()
            .into_iter()
            .find(|m| m.title == "m0")
            .unwrap();
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/critical", first.id),
            Some(CRITICAL_TOKEN),
            Some(r#"{"critical":true,"reason":"renew"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["critical"], true);
    }

    #[tokio::test]
    async fn test_context_oversized_memory_yields_empty_package() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        store_active_memory(&state, ws_uuid, "big", &"x".repeat(1000)).await;

        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"task","token_budget":1}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["items"].as_array().unwrap().is_empty());
        assert_eq!(body["package"]["token_count"], 0);
    }

    async fn get_context_list(
        router: &Router,
        workspace_id: &str,
        limit: Option<i64>,
    ) -> (StatusCode, serde_json::Value) {
        let uri = match limit {
            Some(limit) => format!("/context?workspace_id={workspace_id}&limit={limit}"),
            None => format!("/context?workspace_id={workspace_id}"),
        };
        let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    #[tokio::test]
    async fn test_context_list_returns_packages_newest_first_with_counts() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        store_active_memory(&state, ws_uuid, "m1", "content one").await;

        let (_first, _) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"alpha","token_budget":1000}}"#
            ),
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let (_second, _) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"beta","token_budget":1000}}"#
            ),
        )
        .await;

        let (status, body) = get_context_list(&router, &workspace_id, None).await;
        assert_eq!(status, StatusCode::OK);
        let packages = body.as_array().unwrap();
        assert_eq!(packages.len(), 2);
        // Newest first: second (beta) before first (alpha).
        assert_eq!(packages[0]["task_description"], "beta");
        assert_eq!(packages[1]["task_description"], "alpha");
        assert_eq!(packages[0]["item_count"].as_i64().unwrap(), 1);
        assert_eq!(packages[0]["budget_exceeded"], false);
    }

    #[tokio::test]
    async fn test_context_list_respects_limit() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws_uuid = Uuid::parse_str(&workspace_id).unwrap();
        store_active_memory(&state, ws_uuid, "m1", "content one").await;

        for task in ["one", "two", "three"] {
            let _ = post_context(
                &router,
                format!(
                    r#"{{"workspace_id":"{workspace_id}","task_description":"{task}","token_budget":1000}}"#
                ),
            )
            .await;
        }

        let (status, body) = get_context_list(&router, &workspace_id, Some(2)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn test_context_list_filters_by_workspace() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let ws_a = create_workspace_id(&router).await;
        let ws_b = create_workspace_id(&router).await;
        let ws_a_uuid = Uuid::parse_str(&ws_a).unwrap();
        let ws_b_uuid = Uuid::parse_str(&ws_b).unwrap();
        store_active_memory(&state, ws_a_uuid, "m-a", "content a").await;
        store_active_memory(&state, ws_b_uuid, "m-b", "content b").await;

        let _ = post_context(
            &router,
            format!(r#"{{"workspace_id":"{ws_a}","task_description":"ta","token_budget":1000}}"#),
        )
        .await;

        // Querying ws_b returns no packages (workspace scope).
        let (status, body) = get_context_list(&router, &ws_b, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_array().unwrap().is_empty());

        // Querying ws_a returns the one package.
        let (status, body) = get_context_list(&router, &ws_a, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_context_list_empty_when_no_packages() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let (status, body) = get_context_list(&router, &workspace_id, None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_archive_memory_requires_admin() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        seed_tenants(&state).await;
        let memory = store_active_memory(
            &state,
            Uuid::parse_str(FIXTURE_WS_A).unwrap(),
            "m",
            "content",
        )
        .await;

        // Non-admin cannot archive.
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/archive", memory.id),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // Admin can archive.
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/archive", memory.id),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["lifecycle_status"], "archived");
    }

    #[tokio::test]
    async fn test_delete_memory_requires_admin_and_removes_memory() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        seed_tenants(&state).await;
        let memory = store_active_memory(
            &state,
            Uuid::parse_str(FIXTURE_WS_A).unwrap(),
            "m",
            "content",
        )
        .await;

        // Non-admin cannot delete.
        let (status, _) = json_request(
            &router,
            "DELETE",
            &format!("/memories/{}", memory.id),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // Admin deletes it; it is gone afterwards.
        let (status, _) = json_request(
            &router,
            "DELETE",
            &format!("/memories/{}", memory.id),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, _) = json_request(
            &router,
            "GET",
            &format!("/memories/{}", memory.id),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_delete_memory_not_found_is_404() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (status, body) = json_request(
            &router,
            "DELETE",
            &format!("/memories/{}", Uuid::now_v7()),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "memory not found");
    }

    #[tokio::test]
    async fn test_merge_requires_admin() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        seed_tenants(&state).await;
        let ws_uuid = Uuid::parse_str(FIXTURE_WS_A).unwrap();
        let source = store_active_memory(&state, ws_uuid, "src", "content").await;
        let target = store_active_memory(&state, ws_uuid, "tgt", "content").await;

        // Non-admin cannot merge.
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/merge", source.id),
            Some(WS_TOKEN),
            Some(&format!(r#"{{"target_memory_id":"{}"}}"#, target.id)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        // Admin can merge.
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/merge", source.id),
            Some(WILDCARD_TOKEN),
            Some(&format!(r#"{{"target_memory_id":"{}"}}"#, target.id)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["id"].as_str(), Some(target.id.to_string().as_str()));
    }

    #[tokio::test]
    async fn test_context_unknown_workspace_is_400() {
        let router = build_router().await;
        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{}","task_description":"t","token_budget":10}}"#,
                Uuid::now_v7()
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "workspace not found");
    }

    #[tokio::test]
    async fn test_context_invalid_inputs_are_400() {
        let router = build_router().await;
        let (status, body) = post_context(
            &router,
            r#"{"workspace_id":"nope","task_description":"t","token_budget":10}"#.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid workspace_id");

        let workspace_id = create_workspace_id(&router).await;
        let (status, body) = post_context(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","task_description":"t","token_budget":0}}"#
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "token_budget must be positive");
    }

    #[tokio::test]
    async fn test_context_unknown_id_is_404() {
        let router = build_router().await;
        let req = Request::builder()
            .uri(format!("/context/{}", Uuid::now_v7()))
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "context package not found");
    }

    #[tokio::test]
    async fn test_health() {
        let router = build_router().await;
        let request = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let response = router.oneshot(authed(request)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["status"], "ok");
    }

    #[tokio::test]
    async fn test_create_and_list_organization() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());

        // create
        let req = Request::builder()
            .method("POST")
            .uri("/organizations")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"Acme"}"#))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let org: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let org_id = org["id"].as_str().unwrap().to_string();

        // list
        let req = Request::builder()
            .uri("/organizations")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let list: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["id"], org_id);
        assert_eq!(list[0]["name"], "Acme");
    }

    #[tokio::test]
    async fn test_workspace_requires_valid_organization() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());

        // create an organization first
        let req = Request::builder()
            .method("POST")
            .uri("/organizations")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"Acme"}"#))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let org: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let org_id = org["id"].as_str().unwrap();

        // bad org id -> 400
        let req = Request::builder()
            .method("POST")
            .uri("/workspaces")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"name":"ws","organization_id":"{}"}}"#,
                "not-a-uuid"
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // valid org id -> 200
        let req = Request::builder()
            .method("POST")
            .uri("/workspaces")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"name":"ws","organization_id":"{}"}}"#,
                org_id
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_memory_lifecycle_via_api() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;

        // create memory
        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(
                Body::from(
                    format!(r#"{{"workspace_id":"{workspace_id}","memory_type":"fact","title":"t","content":"c"}}"#)
                )
            )
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "candidate");
        let mem_id = mem["id"].as_str().unwrap().to_string();

        // accept
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/accept", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "accepted");

        // add evidence (required by policy)
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/evidence", mem_id))
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"evidence_type":"manual","evidence_ref":"test"}"#,
            ))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        // verify
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/verify", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "verified");
        assert_eq!(mem["verification_status"], "verified");

        // activate
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/activate", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "active");
    }

    #[tokio::test]
    async fn test_memory_rejects_project_from_another_workspace() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_a = create_workspace_id(&router).await;
        let workspace_b = create_workspace_id(&router).await;
        let project_b = create_project(&router, &workspace_b, "other").await;

        // A project from another workspace must be rejected, not stored.
        let (status, body) = post_memory(&router, &workspace_a, Some(&project_b)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("does not belong"));

        // A project in the same workspace is accepted, and so is no project.
        let project_a = create_project(&router, &workspace_a, "own").await;
        let (status, _) = post_memory(&router, &workspace_a, Some(&project_a)).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = post_memory(&router, &workspace_a, None).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_list_workspaces_and_projects() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());

        // create workspace
        let req = Request::builder()
            .method("POST")
            .uri("/workspaces")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"ws1"}"#))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let ws: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let ws_id = ws["id"].as_str().unwrap();

        // create project
        let req = Request::builder()
            .method("POST")
            .uri("/projects")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"name":"proj1","workspace_id":"{}"}}"#,
                ws_id
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // list projects
        let req = Request::builder()
            .uri("/projects")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(authed(req)).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let list: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(list.as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_unknown_route_404() {
        let router = build_router().await;
        let request = Request::builder().uri("/nope").body(Body::empty()).unwrap();
        let response = router.oneshot(authed(request)).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_memory_verify_false() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;

        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"workspace_id":"{workspace_id}","memory_type":"fact","title":"t","content":"c"}}"#
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "candidate");
        let mem_id = mem["id"].as_str().unwrap().to_string();

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/accept", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/verify", mem_id))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"verified":false}"#))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "unverified");
        assert_eq!(mem["verification_status"], "unverified");
    }

    #[tokio::test]
    async fn test_memory_verify_defaults_true_when_body_empty() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;

        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"workspace_id":"{workspace_id}","memory_type":"fact","title":"t","content":"c"}}"#
            )))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let mem_id = mem["id"].as_str().unwrap().to_string();

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/accept", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/evidence", mem_id))
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"evidence_type":"manual","evidence_ref":"t"}"#,
            ))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/verify", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "verified");
        assert_eq!(mem["verification_status"], "verified");
    }

    // -----------------------------------------------------------------------
    // Graph / relation endpoints
    // -----------------------------------------------------------------------

    async fn post_relation(router: &Router, body: String) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/relations")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn get_json(router: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
        let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn relation_fixture() -> (AppState, Router, String, Memory, Memory) {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws = Uuid::parse_str(&workspace_id).unwrap();
        let source = store_active_memory(&state, ws, "source", "cs").await;
        let target = store_active_memory(&state, ws, "target", "ct").await;
        (state, router, workspace_id, source, target)
    }

    #[tokio::test]
    async fn test_relation_create_and_list() {
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let (status, body) = post_relation(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"CONTRADICTS","confidence":0.8}}"#,
                source.id, target.id
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["relation_type"], "CONTRADICTS");
        assert_eq!(body["confidence"], 0.8);

        let (status, list) =
            get_json(&router, &format!("/relations?workspace_id={workspace_id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list.as_array().unwrap().len(), 1);
        let (_, all) = get_json(&router, "/relations").await;
        assert!(all
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["id"] == body["id"]));
    }

    #[tokio::test]
    async fn test_relation_create_returns_graph_warnings_on_contradiction() {
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let (status, body) = post_relation(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"CONTRADICTS","confidence":0.8}}"#,
                source.id, target.id
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["graph_warnings"]["contradictions"], 1);
    }

    #[tokio::test]
    async fn test_relation_invalid_type_is_400() {
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let (status, body) = post_relation(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"BOGUS"}}"#,
                source.id, target.id
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid relation_type");
    }

    #[tokio::test]
    async fn test_relation_unknown_memory_is_400() {
        let (_state, router, workspace_id, source, _target) = relation_fixture().await;
        let (status, body) = post_relation(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"SUPPORTS"}}"#,
                source.id,
                Uuid::now_v7()
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "memory not found");
    }

    #[tokio::test]
    async fn test_relation_cross_workspace_memory_is_400() {
        let (state, router, workspace_id, source, _target) = relation_fixture().await;
        // a memory that lives in another workspace
        let other_ws = create_workspace_id(&router).await;
        let foreign =
            store_active_memory(&state, Uuid::parse_str(&other_ws).unwrap(), "foreign", "cf").await;
        let (status, body) = post_relation(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"SUPPORTS"}}"#,
                source.id, foreign.id
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "memory not found");
    }

    #[tokio::test]
    async fn test_relation_duplicate_is_idempotent() {
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let payload = format!(
            r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"RELATED_TO"}}"#,
            source.id, target.id
        );
        let (status, body1) = post_relation(&router, payload.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let (status, body2) = post_relation(&router, payload).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body1["id"], body2["id"]);
    }

    async fn post_supersede(
        router: &Router,
        memory_id: &str,
        body: String,
    ) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{memory_id}/supersede"))
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn post_contest(
        router: &Router,
        memory_id: &str,
        body: String,
    ) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{memory_id}/contest"))
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = router.clone().oneshot(authed(req)).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    #[tokio::test]
    async fn test_supersede_invalid_path_uuid_is_400() {
        let (_state, router, _workspace_id, source, _target) = relation_fixture().await;
        let (status, body) = post_supersede(
            &router,
            "not-a-uuid",
            format!(r#"{{"superseded_by":"{}"}}"#, source.id),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid memory id");
    }

    #[tokio::test]
    async fn test_supersede_invalid_body_is_400() {
        let (_state, router, _workspace_id, source, _target) = relation_fixture().await;
        // Missing required `superseded_by` -> serde rejects before the handler.
        let (status, _) =
            post_supersede(&router, &source.id.to_string(), r#"{}"#.to_string()).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn test_supersede_unknown_target_is_404() {
        let (_state, router, _workspace_id, source, _target) = relation_fixture().await;
        let (status, body) = post_supersede(
            &router,
            &Uuid::now_v7().to_string(),
            format!(r#"{{"superseded_by":"{}"}}"#, source.id),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "memory not found");
    }

    #[tokio::test]
    async fn test_supersede_unknown_winner_is_404() {
        let (_state, router, _workspace_id, source, _target) = relation_fixture().await;
        let (status, body) = post_supersede(
            &router,
            &source.id.to_string(),
            format!(r#"{{"superseded_by":"{}"}}"#, Uuid::now_v7()),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "memory not found");
    }

    #[tokio::test]
    async fn test_supersede_cross_workspace_winner_is_400() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws = Uuid::parse_str(&workspace_id).unwrap();
        let _target = store_active_memory(&state, ws, "target", "ct").await;
        let other_ws_id = create_workspace_id(&router).await;
        let other_ws = Uuid::parse_str(&other_ws_id).unwrap();
        let winner = store_active_memory(&state, other_ws, "winner", "wt").await;
        let (status, body) = post_supersede(
            &router,
            &_target.id.to_string(),
            format!(r#"{{"superseded_by":"{}"}}"#, winner.id),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("same workspace"));
    }

    #[tokio::test]
    async fn test_supersede_non_active_target_is_400() {
        let (_state, _router, _workspace_id, _source, _target) = relation_fixture().await;
        // target is active; make a candidate memory instead
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws = Uuid::parse_str(&workspace_id).unwrap();
        let winner = store_active_memory(&state, ws, "winner", "wt").await;
        let mut cand = Memory::new_candidate(
            Uuid::now_v7(),
            ws,
            None,
            "fact".to_string(),
            "candidate".to_string(),
            "c".to_string(),
        );
        cand.accept().unwrap();
        state
            .store
            .insert_memory(&principal(), cand.clone())
            .await
            .unwrap();
        let (status, body) = post_supersede(
            &router,
            &cand.id.to_string(),
            format!(r#"{{"superseded_by":"{}"}}"#, winner.id),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("not active"));
    }

    #[tokio::test]
    async fn test_supersede_non_active_winner_is_400() {
        let (_state, _router, _workspace_id, _source, _target) = relation_fixture().await;
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws = Uuid::parse_str(&workspace_id).unwrap();
        let target = store_active_memory(&state, ws, "target", "ct").await;
        let mut cand = Memory::new_candidate(
            Uuid::now_v7(),
            ws,
            None,
            "fact".to_string(),
            "candidate".to_string(),
            "c".to_string(),
        );
        cand.accept().unwrap();
        state
            .store
            .insert_memory(&principal(), cand.clone())
            .await
            .unwrap();
        let (status, body) = post_supersede(
            &router,
            &target.id.to_string(),
            format!(r#"{{"superseded_by":"{}"}}"#, cand.id),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("active"));
    }

    #[tokio::test]
    async fn test_supersede_stub_returns_400() {
        // Store stub returns InvalidTransition until Postgres impl lands.
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let (status, _) = post_supersede(
            &router,
            &source.id.to_string(),
            format!(r#"{{"superseded_by":"{}"}}"#, target.id),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(workspace_id, workspace_id); // fixture wired
    }

    #[tokio::test]
    async fn test_contest_invalid_path_uuid_is_400() {
        let (_state, router, _workspace_id, _source, _target) = relation_fixture().await;
        let (status, body) =
            post_contest(&router, "not-a-uuid", r#"{"contested":true}"#.to_string()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid memory id");
    }

    #[tokio::test]
    async fn test_contest_invalid_body_is_400() {
        let (_state, router, _workspace_id, source, _target) = relation_fixture().await;
        // Missing required `contested` -> serde rejects before the handler.
        let (status, _) = post_contest(&router, &source.id.to_string(), r#"{}"#.to_string()).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn test_contest_unknown_memory_is_404() {
        let (_state, router, _workspace_id, _source, _target) = relation_fixture().await;
        let (status, body) = post_contest(
            &router,
            &Uuid::now_v7().to_string(),
            r#"{"contested":true}"#.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "memory not found");
    }

    #[tokio::test]
    async fn test_contest_non_active_memory_is_400() {
        let state = test_state();
        let router = AdminApiServer::router(state.clone());
        let workspace_id = create_workspace_id(&router).await;
        let ws = Uuid::parse_str(&workspace_id).unwrap();
        let mut cand = Memory::new_candidate(
            Uuid::now_v7(),
            ws,
            None,
            "fact".to_string(),
            "candidate".to_string(),
            "c".to_string(),
        );
        cand.accept().unwrap();
        state
            .store
            .insert_memory(&principal(), cand.clone())
            .await
            .unwrap();
        let (status, body) = post_contest(
            &router,
            &cand.id.to_string(),
            r#"{"contested":true}"#.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("active or contested"));
    }

    #[tokio::test]
    async fn test_contest_stub_returns_400() {
        // Store stub returns InvalidTransition until Postgres impl lands.
        let (_state, router, _workspace_id, source, _target) = relation_fixture().await;
        let (status, _) = post_contest(
            &router,
            &source.id.to_string(),
            r#"{"contested":true}"#.to_string(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_graph_contradictions() {
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let (status, _) = post_relation(
            &router,
            format!(
                r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"CONTRADICTS","confidence":0.9}}"#,
                source.id, target.id
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = get_json(
            &router,
            &format!("/graph/contradictions?workspace_id={workspace_id}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let pairs = body.as_array().unwrap();
        assert_eq!(pairs.len(), 1);
        let pair = &pairs[0];
        assert!(
            (pair["source_memory_id"] == source.id.to_string()
                && pair["target_memory_id"] == target.id.to_string())
                || (pair["source_memory_id"] == target.id.to_string()
                    && pair["target_memory_id"] == source.id.to_string())
        );
    }

    #[tokio::test]
    async fn test_graph_cycles() {
        let (_state, router, workspace_id, a, b) = relation_fixture().await;
        for (source, target) in [(a.id, b.id), (b.id, a.id)] {
            let (status, _) = post_relation(
                &router,
                format!(
                    r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{source}","target_memory_id":"{target}","relation_type":"DEPENDS_ON"}}"#
                ),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
        }
        let (status, body) = get_json(
            &router,
            &format!("/graph/cycles?workspace_id={workspace_id}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let cycles = body.as_array().unwrap();
        assert_eq!(cycles.len(), 1);
        let ids: Vec<&str> = cycles[0]["memory_ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(ids.contains(&a.id.to_string().as_str()));
        assert!(ids.contains(&b.id.to_string().as_str()));
    }

    #[tokio::test]
    async fn test_graph_requires_workspace_id() {
        let router = build_router().await;
        let (status, body) = get_json(&router, "/graph/cycles").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "workspace_id is required");
    }

    #[tokio::test]
    async fn test_workspace_scoped_gets_reject_unknown_workspace() {
        let router = build_router().await;
        let unknown = Uuid::now_v7();
        for uri in [
            format!("/relations?workspace_id={unknown}"),
            format!("/graph/contradictions?workspace_id={unknown}"),
            format!("/graph/cycles?workspace_id={unknown}"),
        ] {
            let (status, body) = get_json(&router, &uri).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "uri: {uri}");
            assert_eq!(body["error"], "workspace not found", "uri: {uri}");
        }
    }

    // -----------------------------------------------------------------------
    // Authentication middleware
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_admin_routes_require_bearer_token() {
        let router = build_router().await;
        let cases = [
            ("GET", "/organizations", None),
            ("GET", "/projects", None),
            ("GET", "/memories", None),
            ("POST", "/workspaces", Some(r#"{"name":"ws"}"#)),
            (
                "POST",
                "/memories",
                Some(
                    r#"{"workspace_id":"00000000-0000-0000-0000-000000000000","memory_type":"fact","title":"t","content":"c"}"#,
                ),
            ),
            (
                "POST",
                "/relations",
                Some(
                    r#"{"workspace_id":"00000000-0000-0000-0000-000000000000","source_memory_id":"00000000-0000-0000-0000-000000000000","target_memory_id":"00000000-0000-0000-0000-000000000000","relation_type":"SUPPORTS"}"#,
                ),
            ),
        ];
        for (method, uri, body) in cases {
            let (status, body) = json_request(&router, method, uri, None, body).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
            assert_eq!(body["error"], "unauthorized", "{method} {uri}");
        }
    }

    #[tokio::test]
    async fn test_admin_rejects_invalid_or_malformed_tokens() {
        let router = build_router().await;
        for header in [
            "Bearer wrong-token",
            "Basic dXNlcjpwYXNz",
            "Bearer",
            "bearer test-token",
            "",
        ] {
            let req = Request::builder()
                .uri("/organizations")
                .header(axum::http::header::AUTHORIZATION, header)
                .body(Body::empty())
                .unwrap();
            let resp = router.clone().oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "header: {header:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_health_is_public() {
        let router = build_router().await;
        let req = Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // -----------------------------------------------------------------------
    // Organization and workspace authorization
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_org_list_is_filtered_by_scope() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        seed_tenants(&state).await;

        let (status, body) =
            json_request(&router, "GET", "/organizations", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|organization| organization["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![FIXTURE_ORG_A]);

        let (_, body) =
            json_request(&router, "GET", "/organizations", Some(WILDCARD_TOKEN), None).await;
        let ids: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|organization| organization["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&FIXTURE_ORG_A));
        assert!(ids.contains(&FIXTURE_ORG_B));
    }

    #[tokio::test]
    async fn test_create_org_requires_manage_orgs_and_grants_on_success() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());

        let (status, body) = json_request(
            &router,
            "POST",
            "/organizations",
            Some(ORG_TOKEN),
            Some(r#"{"name":"nope"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "manage_orgs required");

        let (status, body) = json_request(
            &router,
            "POST",
            "/organizations",
            Some(MGR_TOKEN),
            Some(r#"{"name":"bootstrap"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let new_org = body["id"].as_str().unwrap();

        // The creating token can immediately see and use the new organization.
        let (status, body) =
            json_request(&router, "GET", "/organizations", Some(MGR_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body
            .as_array()
            .unwrap()
            .iter()
            .any(|organization| organization["id"] == new_org));

        let (status, _) = json_request(
            &router,
            "POST",
            "/workspaces",
            Some(MGR_TOKEN),
            Some(format!(r#"{{"name":"ws","organization_id":"{new_org}"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_create_workspace_scope_checks() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (org_a, org_b, _ws_a, _ws_b) = seed_tenants(&state).await;

        // Foreign existing organization -> 403.
        let (status, body) = json_request(
            &router,
            "POST",
            "/workspaces",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"x","organization_id":"{org_b}"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], "organization not accessible");

        // Nonexistent organization -> 400.
        let (status, _) = json_request(
            &router,
            "POST",
            "/workspaces",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"x","organization_id":"{}"}}"#, Uuid::now_v7()).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Own organization -> 200 and the creator sees the new workspace.
        let (status, body) = json_request(
            &router,
            "POST",
            "/workspaces",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"own","organization_id":"{org_a}"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let new_ws = body["id"].as_str().unwrap();
        let (_, list) = json_request(&router, "GET", "/workspaces", Some(ORG_TOKEN), None).await;
        assert!(list
            .as_array()
            .unwrap()
            .iter()
            .any(|workspace| workspace["id"] == new_ws));
    }

    #[tokio::test]
    async fn test_workspace_list_is_filtered_by_scope() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, _ws_b) = seed_tenants(&state).await;

        let (status, body) =
            json_request(&router, "GET", "/workspaces", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|workspace| workspace["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![ws_a.as_str()]);

        // A workspace-only token sees its direct workspace, not the sibling.
        let (status, body) =
            json_request(&router, "GET", "/workspaces", Some(WS_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|workspace| workspace["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![ws_a.as_str()]);
    }

    // -----------------------------------------------------------------------
    // Project, agent, and device authorization
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_project_and_agent_lists_are_filtered_by_workspace() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;
        let ws_a_uuid = Uuid::parse_str(&ws_a).unwrap();
        let ws_b_uuid = Uuid::parse_str(&ws_b).unwrap();

        seed_project(&state, ws_a_uuid, "p-a").await;
        seed_project(&state, ws_b_uuid, "p-b").await;
        seed_agent(&state, ws_a_uuid, "a-a").await;
        seed_agent(&state, ws_b_uuid, "a-b").await;

        let (status, body) = json_request(&router, "GET", "/projects", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let names: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|project| project["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["p-a"]);

        let (status, body) = json_request(&router, "GET", "/agents", Some(WS_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let names: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|agent| agent["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["a-a"]);
    }

    #[tokio::test]
    async fn test_create_project_and_agent_enforce_workspace_scope() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;

        let (status, _) = json_request(
            &router,
            "POST",
            "/projects",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"x","workspace_id":"{ws_b}"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = json_request(
            &router,
            "POST",
            "/projects",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"x","workspace_id":"{}"}}"#, Uuid::now_v7()).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = json_request(
            &router,
            "POST",
            "/projects",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"own","workspace_id":"{ws_a}"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let project_id = body["id"].as_str().unwrap();

        let (status, _) = json_request(
            &router,
            "POST",
            "/agents",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"x","workspace_id":"{ws_b}","adapter":"test"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = json_request(
            &router,
            "POST",
            "/agents",
            Some(ORG_TOKEN),
            Some(format!(r#"{{"name":"own","workspace_id":"{ws_a}","adapter":"test"}}"#).as_str()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, body) = json_request(&router, "GET", "/projects", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body
            .as_array()
            .unwrap()
            .iter()
            .any(|project| project["id"] == project_id));
    }

    #[tokio::test]
    async fn test_devices_are_authenticated_but_not_tenant_scoped() {
        // Devices are infrastructure registry entries without an owning
        // tenant; they remain authenticated but globally listable.
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());

        let (status, _) = json_request(&router, "GET", "/devices", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = json_request(
            &router,
            "POST",
            "/devices",
            Some(ORG_TOKEN),
            Some(r#"{"node_id":"node-1"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = json_request(&router, "GET", "/devices", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    // -----------------------------------------------------------------------
    // Memory authorization
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_memory_list_and_reads_are_filtered_by_workspace() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;
        let ws_a_uuid = Uuid::parse_str(&ws_a).unwrap();
        let ws_b_uuid = Uuid::parse_str(&ws_b).unwrap();

        let memory_a = store_active_memory(&state, ws_a_uuid, "a", "ca").await;
        let memory_b = store_active_memory(&state, ws_b_uuid, "b", "cb").await;

        let (status, body) = json_request(&router, "GET", "/memories", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|memory| memory["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![memory_a.id.to_string()]);

        // Reads of foreign memories are 404 (no existence leak).
        let (status, body) = json_request(
            &router,
            "GET",
            &format!("/memories/{}", memory_b.id),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "memory not found");

        let (status, _) = json_request(
            &router,
            "GET",
            &format!("/memories/{}", memory_b.id),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_memory_transitions_check_ownership() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, _ws_a, ws_b) = seed_tenants(&state).await;
        let ws_b_uuid = Uuid::parse_str(&ws_b).unwrap();

        let candidate = Memory::new_candidate(
            Uuid::now_v7(),
            ws_b_uuid,
            None,
            "fact".into(),
            "b".into(),
            "cb".into(),
        );
        state
            .store
            .insert_memory(&principal(), candidate.clone())
            .await
            .unwrap();

        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/accept", candidate.id),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "memory not found");

        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/accept", candidate.id),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["lifecycle_status"], "accepted");
    }

    #[tokio::test]
    async fn test_create_memory_enforces_workspace_scope() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;

        let (status, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(ORG_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{ws_b}","memory_type":"fact","title":"t","content":"c"}}"#
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = json_request(
            &router,
            "POST",
            "/memories",
            Some(ORG_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{ws_a}","memory_type":"fact","title":"t","content":"c"}}"#
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let memory_id = body["id"].as_str().unwrap();

        // The scoped token can drive its own memory lifecycle.
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{memory_id}/accept"),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    // -----------------------------------------------------------------------
    // Context, relations, and graph authorization
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_context_scope_enforcement() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;

        // Compile in the foreign workspace with the wildcard token, then try
        // to read it as the scoped token.
        let (status, body) = json_request(
            &router,
            "POST",
            "/context",
            Some(WILDCARD_TOKEN),
            Some(
                format!(r#"{{"workspace_id":"{ws_b}","task_description":"t","token_budget":100}}"#)
                    .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let context_id = body["package"]["id"].as_str().unwrap();

        let (status, _) = json_request(
            &router,
            "POST",
            "/context",
            Some(ORG_TOKEN),
            Some(
                format!(r#"{{"workspace_id":"{ws_b}","task_description":"t","token_budget":100}}"#)
                    .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = json_request(
            &router,
            "GET",
            &format!("/context/{context_id}"),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "context package not found");

        let (status, _) = json_request(
            &router,
            "GET",
            &format!("/context/{context_id}"),
            Some(WILDCARD_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // Compiling in the allowed workspace still works.
        let (status, _) = json_request(
            &router,
            "POST",
            "/context",
            Some(ORG_TOKEN),
            Some(
                format!(r#"{{"workspace_id":"{ws_a}","task_description":"t","token_budget":100}}"#)
                    .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn test_relation_and_graph_scope_enforcement() {
        let state = scoped_state();
        let router = AdminApiServer::router(state.clone());
        let (_org_a, _org_b, ws_a, ws_b) = seed_tenants(&state).await;
        let ws_a_uuid = Uuid::parse_str(&ws_a).unwrap();
        let ws_b_uuid = Uuid::parse_str(&ws_b).unwrap();

        let source_a = store_active_memory(&state, ws_a_uuid, "a", "ca").await;
        let target_a = store_active_memory(&state, ws_a_uuid, "a2", "ca2").await;
        let source_b = store_active_memory(&state, ws_b_uuid, "b", "cb").await;
        let target_b = store_active_memory(&state, ws_b_uuid, "b2", "cb2").await;
        let relation_a = seed_relation(&state, ws_a_uuid, source_a.id, target_a.id).await;
        seed_relation(&state, ws_b_uuid, source_b.id, target_b.id).await;

        // An unfiltered list only shows the allowed workspace.
        let (status, body) =
            json_request(&router, "GET", "/relations", Some(ORG_TOKEN), None).await;
        assert_eq!(status, StatusCode::OK);
        let ids: Vec<&str> = body
            .as_array()
            .unwrap()
            .iter()
            .map(|relation| relation["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec![relation_a.id.to_string()]);

        // An explicit foreign workspace filter is 400 (non-enumerating).
        let (status, _) = json_request(
            &router,
            "GET",
            &format!("/relations?workspace_id={ws_b}"),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Creating a relation in a foreign workspace is 400 (non-enumerating).
        let (status, _) = json_request(
            &router,
            "POST",
            "/relations",
            Some(ORG_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{ws_b}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"SUPPORTS"}}"#,
                    source_b.id, target_b.id
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Graph endpoints are scoped the same way.
        let (status, _) = json_request(
            &router,
            "GET",
            &format!("/graph/cycles?workspace_id={ws_b}"),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = json_request(
            &router,
            "GET",
            &format!("/graph/cycles?workspace_id={ws_a}"),
            Some(ORG_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_array().unwrap().is_empty());
    }

    // -----------------------------------------------------------------------
    // Sync outbox / cursor endpoints
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_sync_ack_is_monotonic() {
        let state = test_state();
        let router = AdminApiServer::router(state);
        let workspace_id = create_workspace_id(&router).await;
        let node = "55555555-5555-4555-8555-555555555555";

        let (status, body) = json_request(
            &router,
            "POST",
            "/sync/ack",
            Some(TEST_TOKEN),
            Some(&format!(
                r#"{{"node_id":"{node}","workspace_id":"{workspace_id}","sequence_number":7}}"#
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["last_acknowledged_sequence"], 7);

        // A stale ack never moves the cursor backwards.
        let (status, body) = json_request(
            &router,
            "POST",
            "/sync/ack",
            Some(TEST_TOKEN),
            Some(&format!(
                r#"{{"node_id":"{node}","workspace_id":"{workspace_id}","sequence_number":3}}"#
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["last_acknowledged_sequence"], 7);

        // Advancing works.
        let (status, body) = json_request(
            &router,
            "POST",
            "/sync/ack",
            Some(TEST_TOKEN),
            Some(&format!(
                r#"{{"node_id":"{node}","workspace_id":"{workspace_id}","sequence_number":9}}"#
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["last_acknowledged_sequence"], 9);

        // Negative sequences are rejected.
        let (status, _) = json_request(
            &router,
            "POST",
            "/sync/ack",
            Some(TEST_TOKEN),
            Some(&format!(
                r#"{{"node_id":"{node}","workspace_id":"{workspace_id}","sequence_number":-1}}"#
            )),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_sync_outbox_is_workspace_scoped() {
        let state = scoped_state();
        seed_tenants(&state).await;
        let router = AdminApiServer::router(state);

        // WS_TOKEN may read its own workspace's outbox (empty in memory).
        let (status, body) = json_request(
            &router,
            "GET",
            &format!("/sync/outbox?workspace_id={FIXTURE_WS_A}"),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.as_array().unwrap().is_empty());

        // A foreign workspace is rejected with the same non-enumerating 400
        // as a nonexistent one.
        let (status, _) = json_request(
            &router,
            "GET",
            &format!("/sync/outbox?workspace_id={FIXTURE_WS_B}"),
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Invalid workspace ids are 400.
        let (status, _) = json_request(
            &router,
            "GET",
            "/sync/outbox?workspace_id=nope",
            Some(WS_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_sync_ingest_idempotent() {
        let state = test_state();
        let router = AdminApiServer::router(state);
        let workspace_id = create_workspace_id(&router).await;
        let event_a = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
        let event_b = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

        let batch = serde_json::json!({
            "workspace_id": workspace_id,
            "events": [
                {"event_id": event_a, "event_type": "memory.created", "source_type": "admin_api", "source_ref": null, "payload": {"memory_id": event_a}},
                {"event_id": event_b, "event_type": "memory.created", "source_type": "admin_api", "source_ref": null, "payload": {"memory_id": event_b}},
            ]
        })
        .to_string();

        let (status, body) = json_request(
            &router,
            "POST",
            "/sync/ingest",
            Some(TEST_TOKEN),
            Some(&batch),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["accepted"], 2);
        assert_eq!(body["skipped"], 0);

        // Redelivery of the same batch is a no-op.
        let (status, body) = json_request(
            &router,
            "POST",
            "/sync/ingest",
            Some(TEST_TOKEN),
            Some(&batch),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["accepted"], 0);
        assert_eq!(body["skipped"], 2);

        // A duplicate inside a mixed batch is skipped while new events ingest.
        let mixed = serde_json::json!({
            "workspace_id": workspace_id,
            "events": [
                {"event_id": event_a, "event_type": "memory.created", "source_type": "admin_api", "source_ref": null, "payload": {}},
                {"event_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc", "event_type": "memory.updated", "source_type": "admin_api", "source_ref": null, "payload": {}},
            ]
        })
        .to_string();
        let (status, body) = json_request(
            &router,
            "POST",
            "/sync/ingest",
            Some(TEST_TOKEN),
            Some(&mixed),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["accepted"], 1);
        assert_eq!(body["skipped"], 1);
    }

    #[tokio::test]
    async fn test_sync_ingest_cross_workspace_is_400() {
        let state = scoped_state();
        seed_tenants(&state).await;
        let router = AdminApiServer::router(state);
        let body = serde_json::json!({
            "workspace_id": FIXTURE_WS_B,
            "events": [
                {"event_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "event_type": "memory.created", "source_type": "admin_api", "source_ref": null, "payload": {}},
            ]
        })
        .to_string();
        let (status, _) =
            json_request(&router, "POST", "/sync/ingest", Some(WS_TOKEN), Some(&body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    // #26: agent principals are least-privilege. A read-only agent can read
    // but cannot write, verify, administer sync, or ingest; a verify agent
    // can verify but not write or sync; a write agent can write but not
    // verify or sync. Admin-only destructive ops remain admin-gated.

    #[tokio::test]
    async fn test_agent_read_only_can_read_but_not_write() {
        let state = scoped_state();
        seed_tenants(&state).await;
        let router = AdminApiServer::router(state.clone());
        let memory = store_active_memory(
            &state,
            Uuid::parse_str(FIXTURE_WS_A).unwrap(),
            "m",
            "content",
        )
        .await;

        // Read is allowed within the agent's scope.
        let (status, body) = json_request(
            &router,
            "GET",
            &format!("/memories/{}", memory.id),
            Some(AGENT_READ_TOKEN),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["title"], "m");

        // Every mutating path is forbidden for a read-only agent.
        for (method, uri, body) in [
            (
                "POST",
                "/memories".to_string(),
                Some(
                    format!(
                        r#"{{"workspace_id":"{FIXTURE_WS_A}","memory_type":"fact","title":"x","content":"y"}}"#
                    )
                    .to_string(),
                ),
            ),
            (
                "POST",
                format!("/memories/{}/verify", memory.id),
                Some(r#"{"verified":true,"force":true}"#.to_string()),
            ),
            (
                "POST",
                format!("/memories/{}/evidence", memory.id),
                Some(
                    serde_json::json!({
                        "evidence_type": "test",
                        "evidence_ref": "agent",
                        "relationship": "supports"
                    })
                    .to_string(),
                ),
            ),
            (
                "POST",
                format!("/memories/{}/archive", memory.id),
                None,
            ),
            (
                "DELETE",
                format!("/memories/{}", memory.id),
                None,
            ),
            (
                "POST",
                "/sync/ingest".to_string(),
                Some(
                    serde_json::json!({
                        "workspace_id": FIXTURE_WS_A,
                        "events": []
                    })
                    .to_string(),
                ),
            ),
            (
                "POST",
                "/sync/ack".to_string(),
                Some(
                    serde_json::json!({
                        "node_id": "00000000-0000-4000-8000-000000000001",
                        "workspace_id": FIXTURE_WS_A,
                        "sequence_number": 0
                    })
                    .to_string(),
                ),
            ),
        ] {
            let (status, _) =
                json_request(&router, method, &uri, Some(AGENT_READ_TOKEN), body.as_deref())
                    .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri} should be forbidden");
        }
    }

    #[tokio::test]
    async fn test_agent_verify_can_verify_but_not_write_or_sync() {
        let state = scoped_state();
        seed_tenants(&state).await;
        let router = AdminApiServer::router(state.clone());
        // Create an accepted (not active) memory: verifying requires the
        // pre-active lifecycle state.
        let mut memory = Memory::new_candidate(
            Uuid::now_v7(),
            Uuid::parse_str(FIXTURE_WS_A).unwrap(),
            None,
            "fact".to_string(),
            "m".to_string(),
            "content".to_string(),
        );
        memory.accept().unwrap();
        state
            .store
            .insert_memory(&principal(), memory.clone())
            .await
            .unwrap();

        // Verify is allowed (with force so it does not require evidence).
        let (status, body) = json_request(
            &router,
            "POST",
            &format!("/memories/{}/verify", memory.id),
            Some(AGENT_VERIFY_TOKEN),
            Some(r#"{"verified":true,"force":true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "verify body: {body}");
        assert_eq!(body["lifecycle_status"], "verified");

        // A verify agent cannot write memories or ingest sync.
        let (status, _) = json_request(
            &router,
            "POST",
            "/memories",
            Some(AGENT_VERIFY_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{FIXTURE_WS_A}","memory_type":"fact","title":"x","content":"y"}}"#
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let batch = serde_json::json!({"workspace_id": FIXTURE_WS_A, "events": []}).to_string();
        let (status, _) = json_request(
            &router,
            "POST",
            "/sync/ingest",
            Some(AGENT_VERIFY_TOKEN),
            Some(&batch),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn test_agent_write_can_write_but_not_verify_or_sync() {
        let state = scoped_state();
        seed_tenants(&state).await;
        let router = AdminApiServer::router(state.clone());

        // Write is allowed.
        let (status, body) = json_request(
            &router,
            "POST",
            "/memories",
            Some(AGENT_WRITE_TOKEN),
            Some(
                format!(
                    r#"{{"workspace_id":"{FIXTURE_WS_A}","memory_type":"fact","title":"w","content":"written by agent"}}"#
                )
                .as_str(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let memory_id = body["id"].as_str().unwrap().to_string();

        // A write agent cannot verify or ingest sync.
        let (status, _) = json_request(
            &router,
            "POST",
            &format!("/memories/{memory_id}/verify"),
            Some(AGENT_WRITE_TOKEN),
            Some(r#"{"verified":true,"force":true}"#),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let batch = serde_json::json!({"workspace_id": FIXTURE_WS_A, "events": []}).to_string();
        let (status, _) = json_request(
            &router,
            "POST",
            "/sync/ingest",
            Some(AGENT_WRITE_TOKEN),
            Some(&batch),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn test_store_enforces_capabilities_directly() {
        // Defense in depth: the store itself refuses operations the principal
        // lacks a capability for, independent of the HTTP layer.
        let store = store::InMemoryStore::new();
        let org = Uuid::now_v7();
        let ws = Uuid::now_v7();
        let mut memory = Memory::new_candidate(
            Uuid::now_v7(),
            ws,
            None,
            "fact".to_string(),
            "t".to_string(),
            "c".to_string(),
        );
        memory.accept().unwrap();
        let memory_id = memory.id;

        let read_only = auth::Principal::scoped_with_capabilities(
            std::collections::HashSet::from([org]),
            std::collections::HashSet::from([ws]),
            vec![auth::Capability::Read],
        );
        let verify_only = auth::Principal::scoped_with_capabilities(
            std::collections::HashSet::from([org]),
            std::collections::HashSet::from([ws]),
            vec![auth::Capability::Verify],
        );
        let admin = auth::Principal::wildcard_principal();
        // Seed the org/workspace the memory belongs to.
        store
            .insert_organization(
                &admin,
                store::OrganizationRow {
                    id: org,
                    name: "o".into(),
                    created_at: chrono::Utc::now(),
                },
            )
            .await
            .unwrap();
        store
            .insert_workspace(
                &admin,
                store::WorkspaceRow {
                    id: ws,
                    name: "w".into(),
                    organization_id: Some(org),
                    scope: "private".into(),
                    created_at: chrono::Utc::now(),
                },
            )
            .await
            .unwrap();

        // Read-only cannot write or verify, even before the row exists.
        assert!(matches!(
            store.insert_memory(&read_only, memory.clone()).await,
            Err(store::StoreError::Forbidden(_))
        ));
        assert!(matches!(
            store
                .transition_memory(&read_only, memory_id, store::MemoryTransition::Verify(true))
                .await,
            Err(store::StoreError::Forbidden(_))
        ));

        // Seed with a full-access principal, then read-only can read.
        store.insert_memory(&admin, memory.clone()).await.unwrap();
        assert!(store
            .get_memory(&read_only, memory_id)
            .await
            .unwrap()
            .is_some());

        // Verify-only can verify, but cannot write.
        let verified = store
            .transition_memory(
                &verify_only,
                memory_id,
                store::MemoryTransition::Verify(true),
            )
            .await;
        assert!(verified.is_ok(), "verify-only should verify: {verified:?}");
        assert!(matches!(
            store.insert_memory(&verify_only, memory).await,
            Err(store::StoreError::Forbidden(_))
        ));
    }

    #[tokio::test]
    async fn test_auth_config_rejects_unknown_capability() {
        let err = auth::AuthConfig::parse_str(
            r#"[{"token":"t","workspace_ids":["*"],"capabilities":["write","bogus"]}]"#,
        )
        .unwrap_err();
        assert!(err.contains("unknown capability 'bogus'"), "got: {err}");
    }

    #[tokio::test]
    async fn test_auth_config_empty_capabilities_is_full() {
        // Backward compatibility: a token without capabilities is full-access.
        let auth = auth::AuthConfig::parse_str(r#"[{"token":"t","workspace_ids":["*"]}]"#).unwrap();
        let principal = auth.principal("t").expect("authenticate");
        assert!(principal.can(auth::Capability::SyncAdmin));
        assert!(principal.can(auth::Capability::Write));
    }
}
