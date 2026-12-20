//! Admin API for Continuum.
//!
//! Exposes HTTP handlers for managing organizations, workspaces, projects,
//! agents, devices, and memories. Storage sits behind [`AdminStore`]: the
//! in-memory implementation is a test double, and PostgreSQL is the
//! production backend.

use std::sync::Arc;

use axum::{
    extract::rejection::JsonRejection,
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use continuum_continuity::{assemble_context_package, ContextItem, ContextPackage};
use continuum_core::{MemoryId, RelationType};
use continuum_graph::Graph;
use continuum_memory::{Memory, MemoryRelation};
use continuum_retrieval::{RetrievalEngine, SimpleRetrievalEngine};
use uuid::Uuid;

pub mod postgres;
pub mod store;

pub use postgres::PostgresStore;

use store::{
    AdminStore, AgentRow, DeviceRow, MemoryTransition, OrganizationRow, ProjectRow, StoreError,
    WorkspaceRow,
};

/// Shared application state: one store behind an `Arc`.
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn AdminStore>,
}

impl AppState {
    /// State backed by the in-memory test double.
    pub fn in_memory() -> Self {
        Self::from_store(Arc::new(store::InMemoryStore::new()))
    }

    /// State backed by `store` (the PostgreSQL store in production).
    pub fn from_store(store: Arc<dyn AdminStore>) -> Self {
        Self { store }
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
            // Projects
            .route("/projects", get(list_projects).post(create_project))
            // Agents
            .route("/agents", get(list_agents).post(create_agent))
            // Devices
            .route("/devices", get(list_devices).post(create_device))
            // Memories
            .route("/memories", get(list_memories).post(create_memory))
            .route("/memories/:id", get(get_memory))
            .route("/memories/:id/accept", post(accept_memory))
            .route("/memories/:id/verify", post(verify_memory))
            .route("/memories/:id/activate", post(activate_memory))
            // Context compiler
            .route("/context", post(compile_context))
            .route("/context/:id", get(get_context))
            // Relations and graph analysis
            .route("/relations", get(list_relations).post(create_relation))
            .route("/graph/contradictions", get(graph_contradictions))
            .route("/graph/cycles", get(graph_cycles))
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
struct VerifyMemoryRequest {
    #[serde(default = "default_true")]
    verified: bool,
}

fn default_true() -> bool {
    true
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
    policy_version: Option<String>,
    compiler_version: Option<String>,
}

#[derive(Serialize)]
struct ContextPackageResponse {
    id: String,
    workspace_id: String,
    task_description: String,
    policy_version: String,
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
}

#[derive(Serialize)]
struct CompileContextResponse {
    package: ContextPackageResponse,
    items: Vec<ContextItemResponse>,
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

async fn list_organizations(
    State(state): State<AppState>,
) -> Result<Json<Vec<OrganizationResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<OrganizationResponse> = state
        .store
        .list_organizations()
        .await
        .map_err(store_error)?
        .iter()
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
    Json(payload): Json<CreateOrganizationRequest>,
) -> Result<Json<OrganizationResponse>, (StatusCode, Json<ErrorResponse>)> {
    let row = OrganizationRow {
        id: Uuid::now_v7(),
        name: payload.name,
        created_at: Utc::now(),
    };
    let row = state
        .store
        .insert_organization(row)
        .await
        .map_err(store_error)?;
    Ok(Json(OrganizationResponse {
        id: row.id.to_string(),
        name: row.name,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_workspaces(
    State(state): State<AppState>,
) -> Result<Json<Vec<WorkspaceResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<WorkspaceResponse> = state
        .store
        .list_workspaces()
        .await
        .map_err(store_error)?
        .iter()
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
            .organization_exists(org_id)
            .await
            .map_err(store_error)?
        {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "organization not found".to_string(),
                }),
            ));
        }
    }
    let row = WorkspaceRow {
        id: Uuid::now_v7(),
        name: payload.name,
        organization_id: org_id,
        scope: payload.scope.unwrap_or_else(|| "personal".to_string()),
        created_at: Utc::now(),
    };
    let row = state
        .store
        .insert_workspace(row)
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
) -> Result<Json<Vec<ProjectResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<ProjectResponse> = state
        .store
        .list_projects()
        .await
        .map_err(store_error)?
        .iter()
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
    if !state
        .store
        .workspace_exists(workspace_id)
        .await
        .map_err(store_error)?
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "workspace not found".to_string(),
            }),
        ));
    }

    let row = ProjectRow {
        id: Uuid::now_v7(),
        workspace_id,
        name: payload.name,
        external_ref: payload.external_ref,
        created_at: Utc::now(),
    };
    let row = state.store.insert_project(row).await.map_err(store_error)?;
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
) -> Result<Json<Vec<AgentResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<AgentResponse> = state
        .store
        .list_agents()
        .await
        .map_err(store_error)?
        .iter()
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
    if !state
        .store
        .workspace_exists(workspace_id)
        .await
        .map_err(store_error)?
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "workspace not found".to_string(),
            }),
        ));
    }

    let row = AgentRow {
        id: Uuid::now_v7(),
        workspace_id,
        name: payload.name,
        adapter: payload.adapter,
        created_at: Utc::now(),
    };
    let row = state.store.insert_agent(row).await.map_err(store_error)?;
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
) -> Result<Json<Vec<DeviceResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<DeviceResponse> = state
        .store
        .list_devices()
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
    Json(payload): Json<CreateDeviceRequest>,
) -> Result<Json<DeviceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let row = DeviceRow {
        id: Uuid::now_v7(),
        node_id: payload.node_id,
        created_at: Utc::now(),
    };
    let row = state.store.insert_device(row).await.map_err(store_error)?;
    Ok(Json(DeviceResponse {
        id: row.id.to_string(),
        node_id: row.node_id,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_memories(
    State(state): State<AppState>,
) -> Result<Json<Vec<MemoryResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let mut out: Vec<MemoryResponse> = state
        .store
        .list_memories()
        .await
        .map_err(store_error)?
        .iter()
        .map(memory_response)
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(out))
}

async fn create_memory(
    State(state): State<AppState>,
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

    let memory = state
        .store
        .insert_memory(memory)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn get_memory(
    State(state): State<AppState>,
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
    let memory = state
        .store
        .get_memory(memory_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: "memory not found".to_string(),
                }),
            )
        })?;
    Ok(Json(memory_response(&memory)))
}

async fn accept_memory(
    State(state): State<AppState>,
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
    let memory = state
        .store
        .transition_memory(memory_id, MemoryTransition::Accept)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn verify_memory(
    State(state): State<AppState>,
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
    let verified = match body {
        Ok(Json(request)) => request.verified,
        // An empty body means "verify", so the original no-body call keeps
        // working (with or without a JSON content-type).
        Err(JsonRejection::MissingJsonContentType(_)) => true,
        Err(JsonRejection::JsonSyntaxError(rejection)) if rejection.body_text().is_empty() => true,
        Err(_) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "invalid verify body".to_string(),
                }),
            ))
        }
    };
    let memory = state
        .store
        .transition_memory(memory_id, MemoryTransition::Verify(verified))
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn activate_memory(
    State(state): State<AppState>,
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
    let memory = state
        .store
        .transition_memory(memory_id, MemoryTransition::Activate)
        .await
        .map_err(store_error)?;
    Ok(Json(memory_response(&memory)))
}

async fn compile_context(
    State(state): State<AppState>,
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
    if !state
        .store
        .workspace_exists(workspace_id)
        .await
        .map_err(store_error)?
    {
        return Err(bad_request("workspace not found"));
    }
    let policy_version = payload.policy_version.unwrap_or_else(|| "v1".to_string());
    let compiler_version = payload
        .compiler_version
        .unwrap_or_else(|| "simple-v1".to_string());
    let memories = state
        .store
        .list_memories_in_workspace(workspace_id)
        .await
        .map_err(store_error)?;
    let result = SimpleRetrievalEngine.search(
        &payload.task_description,
        workspace_id,
        payload.token_budget,
        &memories,
    );
    let ranked: Vec<(MemoryId, i64, Option<f64>, String)> = result
        .items
        .iter()
        .map(|item| {
            (
                item.memory_id,
                item.rank,
                Some(item.relevance_score),
                item.inclusion_reason.clone(),
            )
        })
        .collect();
    let (package, items) = assemble_context_package(
        workspace_id,
        &payload.task_description,
        &policy_version,
        &compiler_version,
        payload.token_budget,
        result.total_token_count,
        &ranked,
    );
    let (package, items) = state
        .store
        .insert_context_package(package, items)
        .await
        .map_err(store_error)?;
    Ok(Json(CompileContextResponse {
        package: package_response(&package),
        items: items.iter().map(item_response).collect(),
    }))
}

async fn get_context(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<CompileContextResponse>, (StatusCode, Json<ErrorResponse>)> {
    let context_id = Uuid::parse_str(&id).map_err(|_| bad_request("invalid context id"))?;
    let (package, items) = state
        .store
        .get_context_package(context_id)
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
    Ok(Json(CompileContextResponse {
        package: package_response(&package),
        items: items.iter().map(item_response).collect(),
    }))
}

/// Ensures `workspace_id` names an existing workspace.
async fn validate_workspace(
    state: &AppState,
    workspace_id: Uuid,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if state
        .store
        .workspace_exists(workspace_id)
        .await
        .map_err(store_error)?
    {
        Ok(())
    } else {
        Err(bad_request("workspace not found"))
    }
}

async fn create_relation(
    State(state): State<AppState>,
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
    validate_workspace(&state, workspace_id).await?;
    for memory_id in [source_memory_id, target_memory_id] {
        let memory = state
            .store
            .get_memory(memory_id)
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
    let relation = state
        .store
        .insert_relation(relation)
        .await
        .map_err(store_error)?;
    Ok(Json(relation_response(&relation)))
}

async fn list_relations(
    State(state): State<AppState>,
    Query(query): Query<ListRelationsQuery>,
) -> Result<Json<Vec<RelationResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = match query.workspace_id.as_deref() {
        None => None,
        Some(text) => {
            let id = Uuid::parse_str(text).map_err(|_| bad_request("invalid workspace_id"))?;
            validate_workspace(&state, id).await?;
            Some(id)
        }
    };
    let relations = state
        .store
        .list_relations(workspace_id)
        .await
        .map_err(store_error)?;
    Ok(Json(relations.iter().map(relation_response).collect()))
}

/// Loads the workspace's relations into a graph engine.
async fn load_graph(
    state: &AppState,
    workspace_id: Uuid,
) -> Result<Graph, (StatusCode, Json<ErrorResponse>)> {
    let relations = state
        .store
        .list_relations(Some(workspace_id))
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
    Query(query): Query<WorkspaceQuery>,
) -> Result<Json<Vec<ContradictionResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = required_workspace_id(&query)?;
    validate_workspace(&state, workspace_id).await?;
    let graph = load_graph(&state, workspace_id).await?;
    let memories = state
        .store
        .list_memories_in_workspace(workspace_id)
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
    Query(query): Query<WorkspaceQuery>,
) -> Result<Json<Vec<CycleResponse>>, (StatusCode, Json<ErrorResponse>)> {
    let workspace_id = required_workspace_id(&query)?;
    validate_workspace(&state, workspace_id).await?;
    let graph = load_graph(&state, workspace_id).await?;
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
    }
}

fn package_response(package: &ContextPackage) -> ContextPackageResponse {
    ContextPackageResponse {
        id: package.id.to_string(),
        workspace_id: package.workspace_id.to_string(),
        task_description: package.task_description.clone(),
        policy_version: package.policy_version.clone(),
        compiler_version: package.compiler_version.clone(),
        token_budget: package.token_budget,
        token_count: package.token_count,
        manifest_hash: package.manifest_hash.clone(),
    }
}

fn item_response(item: &ContextItem) -> ContextItemResponse {
    ContextItemResponse {
        memory_id: item.memory_id.to_string(),
        rank: item.rank,
        relevance_score: item.relevance_score,
        inclusion_reason: item.inclusion_reason.clone(),
    }
}

fn bad_request(message: &str) -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error: message.to_string(),
        }),
    )
}

/// The one memory-to-response conversion every memory handler shares.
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
        created_at: memory.created_at.to_rfc3339(),
    }
}

/// Maps a store failure to the HTTP status and error body.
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
        StoreError::Database(message) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse { error: message }),
        ),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    async fn build_router() -> Router {
        AdminApiServer::router(AppState::default())
    }

    /// Creates a workspace through the API and returns its id.
    async fn create_workspace_id(router: &Router) -> String {
        let req = Request::builder()
            .method("POST")
            .uri("/workspaces")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"ws1"}"#))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        state.store.insert_memory(memory.clone()).await.unwrap();
        memory
    }

    async fn post_context(router: &Router, body: String) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/context")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    #[tokio::test]
    async fn test_context_compile_and_read_back() {
        let state = AppState::default();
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
        let resp = router.oneshot(req).await.unwrap();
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
    async fn test_context_excludes_ineligible_memories() {
        let state = AppState::default();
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
        state.store.insert_memory(memory).await.unwrap();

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
        let state = AppState::default();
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

    #[tokio::test]
    async fn test_context_oversized_memory_yields_empty_package() {
        let state = AppState::default();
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
        let resp = router.oneshot(req).await.unwrap();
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
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["status"], "ok");
    }

    #[tokio::test]
    async fn test_create_and_list_organization() {
        let state = AppState::default();
        let router = AdminApiServer::router(state.clone());

        // create
        let req = Request::builder()
            .method("POST")
            .uri("/organizations")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"Acme"}"#))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.oneshot(req).await.unwrap();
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
        let state = AppState::default();
        let router = AdminApiServer::router(state.clone());

        // create an organization first
        let req = Request::builder()
            .method("POST")
            .uri("/organizations")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"Acme"}"#))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_memory_lifecycle_via_api() {
        let state = AppState::default();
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
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "accepted");

        // verify
        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/verify", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let mem: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(mem["lifecycle_status"], "active");
    }

    #[tokio::test]
    async fn test_memory_rejects_project_from_another_workspace() {
        let state = AppState::default();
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
        let state = AppState::default();
        let router = AdminApiServer::router(state.clone());

        // create workspace
        let req = Request::builder()
            .method("POST")
            .uri("/workspaces")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"ws1"}"#))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // list projects
        let req = Request::builder()
            .uri("/projects")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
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
        let response = router.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_memory_verify_false() {
        let state = AppState::default();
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
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/verify", mem_id))
            .header("content-type", "application/json")
            .body(Body::from(r#"{"verified":false}"#))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let state = AppState::default();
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
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let req = Request::builder()
            .method("POST")
            .uri(format!("/memories/{}/verify", mem_id))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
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
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn get_json(router: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
        let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    async fn relation_fixture() -> (AppState, Router, String, Memory, Memory) {
        let state = AppState::default();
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
    async fn test_relation_duplicate_is_400() {
        let (_state, router, workspace_id, source, target) = relation_fixture().await;
        let payload = format!(
            r#"{{"workspace_id":"{workspace_id}","source_memory_id":"{}","target_memory_id":"{}","relation_type":"RELATED_TO"}}"#,
            source.id, target.id
        );
        let (status, _) = post_relation(&router, payload.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = post_relation(&router, payload).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "duplicate relation");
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
}
