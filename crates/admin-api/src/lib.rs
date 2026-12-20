//! Admin API for Continuum.
//!
//! Exposes HTTP handlers for managing organizations, workspaces, projects,
//! agents, devices, and memories. State is held in memory for local
//! development; a PostgreSQL-backed implementation can be swapped in later
//! behind the same `AdminApi` trait boundary.

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::rejection::JsonRejection,
    extract::{Path, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use continuum_core::{AgentId, MemoryId, OrganizationId, ProjectId, WorkspaceId};
use continuum_memory::Memory;
use uuid::Uuid;

/// Shared in-memory application state.
#[derive(Clone, Default)]
pub struct AppState {
    pub inner: Arc<RwLock<AppStateInner>>,
}

#[derive(Clone, Default, Debug)]
pub struct AppStateInner {
    pub organizations: HashMap<OrganizationId, OrganizationRow>,
    pub workspaces: HashMap<WorkspaceId, WorkspaceRow>,
    pub projects: HashMap<ProjectId, ProjectRow>,
    pub agents: HashMap<AgentId, AgentRow>,
    pub devices: HashMap<Uuid, DeviceRow>,
    pub memories: HashMap<MemoryId, Memory>,
}

/// An admin API built on in-memory state.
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

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok".to_string(),
        service: "continuum-admin-api".to_string(),
    })
}

async fn list_organizations(State(state): State<AppState>) -> Json<Vec<OrganizationResponse>> {
    let inner = state.inner.read().await;
    let mut out: Vec<OrganizationResponse> = inner
        .organizations
        .values()
        .map(|o| OrganizationResponse {
            id: o.id.to_string(),
            name: o.name.clone(),
            created_at: o.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Json(out)
}

async fn create_organization(
    State(state): State<AppState>,
    Json(payload): Json<CreateOrganizationRequest>,
) -> Result<Json<OrganizationResponse>, (StatusCode, Json<ErrorResponse>)> {
    let id = Uuid::now_v7();
    let row = OrganizationRow {
        id,
        name: payload.name,
        created_at: Utc::now(),
    };
    state
        .inner
        .write()
        .await
        .organizations
        .insert(id, row.clone());
    Ok(Json(OrganizationResponse {
        id: id.to_string(),
        name: row.name,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_workspaces(State(state): State<AppState>) -> Json<Vec<WorkspaceResponse>> {
    let inner = state.inner.read().await;
    let mut out: Vec<WorkspaceResponse> = inner
        .workspaces
        .values()
        .map(|w| WorkspaceResponse {
            id: w.id.to_string(),
            name: w.name.clone(),
            organization_id: w.organization_id.map(|o| o.to_string()),
            scope: w.scope.clone(),
            created_at: w.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Json(out)
}

async fn create_workspace(
    State(state): State<AppState>,
    Json(payload): Json<CreateWorkspaceRequest>,
) -> Result<Json<WorkspaceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let id = Uuid::now_v7();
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
        let inner = state.inner.read().await;
        if !inner.organizations.contains_key(&org_id) {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "organization not found".to_string(),
                }),
            ));
        }
    }
    let row = WorkspaceRow {
        id,
        name: payload.name,
        organization_id: org_id,
        scope: payload.scope.unwrap_or_else(|| "personal".to_string()),
        created_at: Utc::now(),
    };
    state.inner.write().await.workspaces.insert(id, row.clone());
    Ok(Json(WorkspaceResponse {
        id: id.to_string(),
        name: row.name,
        organization_id: row.organization_id.map(|o| o.to_string()),
        scope: row.scope,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_projects(State(state): State<AppState>) -> Json<Vec<ProjectResponse>> {
    let inner = state.inner.read().await;
    let mut out: Vec<ProjectResponse> = inner
        .projects
        .values()
        .map(|p| ProjectResponse {
            id: p.id.to_string(),
            workspace_id: p.workspace_id.to_string(),
            name: p.name.clone(),
            external_ref: p.external_ref.clone(),
            created_at: p.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Json(out)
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
    let inner = state.inner.read().await;
    if !inner.workspaces.contains_key(&workspace_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "workspace not found".to_string(),
            }),
        ));
    }
    drop(inner);

    let id = Uuid::now_v7();
    let row = ProjectRow {
        id,
        workspace_id,
        name: payload.name,
        external_ref: payload.external_ref,
        created_at: Utc::now(),
    };
    state.inner.write().await.projects.insert(id, row.clone());
    Ok(Json(ProjectResponse {
        id: id.to_string(),
        workspace_id: row.workspace_id.to_string(),
        name: row.name,
        external_ref: row.external_ref,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_agents(State(state): State<AppState>) -> Json<Vec<AgentResponse>> {
    let inner = state.inner.read().await;
    let mut out: Vec<AgentResponse> = inner
        .agents
        .values()
        .map(|a| AgentResponse {
            id: a.id.to_string(),
            workspace_id: a.workspace_id.to_string(),
            name: a.name.clone(),
            adapter: a.adapter.clone(),
            created_at: a.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Json(out)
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
    let inner = state.inner.read().await;
    if !inner.workspaces.contains_key(&workspace_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "workspace not found".to_string(),
            }),
        ));
    }
    drop(inner);

    let id = Uuid::now_v7();
    let row = AgentRow {
        id,
        workspace_id,
        name: payload.name,
        adapter: payload.adapter,
        created_at: Utc::now(),
    };
    state.inner.write().await.agents.insert(id, row.clone());
    Ok(Json(AgentResponse {
        id: id.to_string(),
        workspace_id: row.workspace_id.to_string(),
        name: row.name,
        adapter: row.adapter,
        created_at: row.created_at.to_rfc3339(),
    }))
}

async fn list_devices(State(state): State<AppState>) -> Json<Vec<DeviceResponse>> {
    let inner = state.inner.read().await;
    let mut out: Vec<DeviceResponse> = inner
        .devices
        .values()
        .map(|d| DeviceResponse {
            id: d.id.to_string(),
            node_id: d.node_id.clone(),
            created_at: d.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Json(out)
}

async fn create_device(
    State(state): State<AppState>,
    Json(payload): Json<CreateDeviceRequest>,
) -> Json<DeviceResponse> {
    let id = Uuid::now_v7();
    let row = DeviceRow {
        id,
        node_id: payload.node_id,
        created_at: Utc::now(),
    };
    state.inner.write().await.devices.insert(id, row.clone());
    Json(DeviceResponse {
        id: id.to_string(),
        node_id: row.node_id,
        created_at: row.created_at.to_rfc3339(),
    })
}

async fn list_memories(State(state): State<AppState>) -> Json<Vec<MemoryResponse>> {
    let inner = state.inner.read().await;
    let mut out: Vec<MemoryResponse> = inner
        .memories
        .values()
        .map(|m| MemoryResponse {
            id: m.id.to_string(),
            workspace_id: m.workspace_id.to_string(),
            project_id: m.project_id.map(|p| p.to_string()),
            memory_type: m.memory_type.clone(),
            title: m.title.clone(),
            content: m.content.clone(),
            lifecycle_status: m.lifecycle_status.as_str().to_string(),
            verification_status: m.verification_status.as_str().to_string(),
            authority: m.authority.clone(),
            created_at: m.created_at.to_rfc3339(),
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Json(out)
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

    let id = Uuid::now_v7();
    let mut memory = Memory::new_candidate(
        id,
        workspace_id,
        project_id,
        payload.memory_type,
        payload.title,
        payload.content,
    );
    memory.authority = "admin_api".to_string();

    let response = MemoryResponse {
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
    };

    state.inner.write().await.memories.insert(id, memory);
    Ok(Json(response))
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
    let inner = state.inner.read().await;
    let memory = match inner.memories.get(&memory_id) {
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
    Ok(Json(MemoryResponse {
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
    }))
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
    let mut inner = state.inner.write().await;
    let memory = match inner.memories.get_mut(&memory_id) {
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
    memory.accept().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "cannot accept memory in current lifecycle state".to_string(),
            }),
        )
    })?;
    Ok(Json(MemoryResponse {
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
    }))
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
    let mut inner = state.inner.write().await;
    let memory = match inner.memories.get_mut(&memory_id) {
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
    memory.verify(verified).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "cannot verify memory in current lifecycle state".to_string(),
            }),
        )
    })?;
    Ok(Json(MemoryResponse {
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
    }))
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
    let mut inner = state.inner.write().await;
    let memory = match inner.memories.get_mut(&memory_id) {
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
    memory.activate().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "cannot activate memory in current lifecycle state".to_string(),
            }),
        )
    })?;
    Ok(Json(MemoryResponse {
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
    }))
}

// ---------------------------------------------------------------------------
// Internal row types
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct OrganizationRow {
    id: OrganizationId,
    name: String,
    created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct WorkspaceRow {
    id: WorkspaceId,
    name: String,
    organization_id: Option<OrganizationId>,
    scope: String,
    created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct ProjectRow {
    id: ProjectId,
    workspace_id: WorkspaceId,
    name: String,
    external_ref: Option<String>,
    created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct AgentRow {
    id: AgentId,
    workspace_id: WorkspaceId,
    name: String,
    adapter: String,
    created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct DeviceRow {
    id: Uuid,
    node_id: String,
    created_at: DateTime<Utc>,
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

        // create memory
        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(
                Body::from(
                    r#"{"workspace_id":"00000000-0000-0000-0000-000000000001","memory_type":"fact","title":"t","content":"c"}"#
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

        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"workspace_id":"00000000-0000-0000-0000-000000000001","memory_type":"fact","title":"t","content":"c"}"#,
            ))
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

        let req = Request::builder()
            .method("POST")
            .uri("/memories")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"workspace_id":"00000000-0000-0000-0000-000000000001","memory_type":"fact","title":"t","content":"c"}"#,
            ))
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
}
