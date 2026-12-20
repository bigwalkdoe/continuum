//! PostgreSQL implementation of [`AdminStore`](crate::store::AdminStore).
//!
//! This is the production backend; the in-memory store exists only as a
//! test double.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{postgres::PgPoolOptions, postgres::PgRow, PgPool, Row};
use uuid::Uuid;

use crate::store::{
    AdminStore, AgentRow, DeviceRow, MemoryTransition, OrganizationRow, ProjectRow, StoreError,
    StoreResult, WorkspaceRow,
};
use continuum_continuity::{ContextItem, ContextPackage};
use continuum_core::{
    ContextPackageId, MemoryId, MemoryLifecycleState, MemoryVerificationStatus, OrganizationId,
    ProjectId, RelationType, WorkspaceId,
};
use continuum_memory::{Memory, MemoryRelation};

impl From<sqlx::Error> for StoreError {
    fn from(error: sqlx::Error) -> Self {
        StoreError::Database(error.to_string())
    }
}

/// [`AdminStore`] backed by PostgreSQL.
pub struct PostgresStore {
    pool: PgPool,
}

impl PostgresStore {
    /// Connects to `database_url` and prepares a small connection pool.
    pub async fn connect(database_url: &str) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }
}

#[async_trait]
impl AdminStore for PostgresStore {
    async fn insert_organization(&self, row: OrganizationRow) -> StoreResult<OrganizationRow> {
        let (id, name, created_at) = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "INSERT INTO organizations (id, name, created_at) VALUES ($1, $2, $3) \
             RETURNING id, name, created_at",
        )
        .bind(row.id)
        .bind(&row.name)
        .bind(row.created_at)
        .fetch_one(&self.pool)
        .await?;
        Ok(OrganizationRow {
            id,
            name,
            created_at,
        })
    }

    async fn list_organizations(&self) -> StoreResult<Vec<OrganizationRow>> {
        let rows = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "SELECT id, name, created_at FROM organizations ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(id, name, created_at)| OrganizationRow {
                id,
                name,
                created_at,
            })
            .collect())
    }

    async fn organization_exists(&self, id: OrganizationId) -> StoreResult<bool> {
        let (exists,) = sqlx::query_as::<_, (bool,)>(
            "SELECT EXISTS(SELECT 1 FROM organizations WHERE id = $1)",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await?;
        Ok(exists)
    }

    async fn insert_workspace(&self, row: WorkspaceRow) -> StoreResult<WorkspaceRow> {
        let (id, organization_id, name, scope, created_at) =
            sqlx::query_as::<_, (Uuid, Option<Uuid>, String, String, DateTime<Utc>)>(
                "INSERT INTO workspaces (id, organization_id, name, scope, created_at) \
             VALUES ($1, $2, $3, $4, $5) RETURNING id, organization_id, name, scope, created_at",
            )
            .bind(row.id)
            .bind(row.organization_id)
            .bind(&row.name)
            .bind(&row.scope)
            .bind(row.created_at)
            .fetch_one(&self.pool)
            .await?;
        Ok(WorkspaceRow {
            id,
            organization_id,
            name,
            scope,
            created_at,
        })
    }

    async fn list_workspaces(&self) -> StoreResult<Vec<WorkspaceRow>> {
        let rows = sqlx::query_as::<_, (Uuid, Option<Uuid>, String, String, DateTime<Utc>)>(
            "SELECT id, organization_id, name, scope, created_at FROM workspaces ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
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

    async fn workspace_exists(&self, id: WorkspaceId) -> StoreResult<bool> {
        let (exists,) =
            sqlx::query_as::<_, (bool,)>("SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = $1)")
                .bind(id)
                .fetch_one(&self.pool)
                .await?;
        Ok(exists)
    }

    async fn insert_project(&self, row: ProjectRow) -> StoreResult<ProjectRow> {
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
        .fetch_one(&self.pool)
        .await?;
        Ok(ProjectRow {
            id,
            workspace_id,
            name,
            external_ref,
            created_at,
        })
    }

    async fn list_projects(&self) -> StoreResult<Vec<ProjectRow>> {
        let rows = sqlx::query_as::<_, (Uuid, Uuid, String, Option<String>, DateTime<Utc>)>(
            "SELECT id, workspace_id, name, external_ref, created_at FROM projects ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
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

    async fn project_exists(&self, id: ProjectId) -> StoreResult<bool> {
        let (exists,) =
            sqlx::query_as::<_, (bool,)>("SELECT EXISTS(SELECT 1 FROM projects WHERE id = $1)")
                .bind(id)
                .fetch_one(&self.pool)
                .await?;
        Ok(exists)
    }

    async fn insert_agent(&self, row: AgentRow) -> StoreResult<AgentRow> {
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
            .fetch_one(&self.pool)
            .await?;
        Ok(AgentRow {
            id,
            workspace_id,
            name,
            adapter,
            created_at,
        })
    }

    async fn list_agents(&self) -> StoreResult<Vec<AgentRow>> {
        let rows = sqlx::query_as::<_, (Uuid, Uuid, String, String, DateTime<Utc>)>(
            "SELECT id, workspace_id, name, adapter, created_at FROM agents ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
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

    async fn insert_device(&self, row: DeviceRow) -> StoreResult<DeviceRow> {
        let (id, node_id, created_at) = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "INSERT INTO devices (id, node_id, created_at) VALUES ($1, $2, $3) \
             RETURNING id, node_id, created_at",
        )
        .bind(row.id)
        .bind(&row.node_id)
        .bind(row.created_at)
        .fetch_one(&self.pool)
        .await?;
        Ok(DeviceRow {
            id,
            node_id,
            created_at,
        })
    }

    async fn list_devices(&self) -> StoreResult<Vec<DeviceRow>> {
        let rows = sqlx::query_as::<_, (Uuid, String, DateTime<Utc>)>(
            "SELECT id, node_id, created_at FROM devices ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(id, node_id, created_at)| DeviceRow {
                id,
                node_id,
                created_at,
            })
            .collect())
    }

    async fn insert_memory(&self, memory: Memory) -> StoreResult<Memory> {
        if !self.workspace_exists(memory.workspace_id).await? {
            return Err(StoreError::NotFound("workspace"));
        }
        if let Some(project_id) = memory.project_id {
            let project_workspace: Option<WorkspaceId> =
                sqlx::query_scalar("SELECT workspace_id FROM projects WHERE id = $1")
                    .bind(project_id)
                    .fetch_optional(&self.pool)
                    .await?;
            match project_workspace {
                None => return Err(StoreError::NotFound("project")),
                Some(workspace) if workspace != memory.workspace_id => {
                    return Err(StoreError::CrossWorkspaceProject(format!(
                        "project {project_id} does not belong to workspace {}",
                        memory.workspace_id
                    )));
                }
                Some(_) => {}
            }
        }
        let result = sqlx::query(
            "INSERT INTO memories (
                id, workspace_id, project_id, memory_type, title, content,
                subject_key, predicate, lifecycle_status, verification_status,
                authority, confidence, valid_from, valid_until, source_event_id,
                supersedes_id, metadata, created_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                $12::float8::numeric, $13, $14, $15, $16, $17::jsonb, $18
            )",
        )
        .bind(memory.id)
        .bind(memory.workspace_id)
        .bind(memory.project_id)
        .bind(&memory.memory_type)
        .bind(&memory.title)
        .bind(&memory.content)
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
        .execute(&self.pool)
        .await;
        match result {
            Ok(_) => Ok(memory),
            // Foreign-key violation: a referenced row vanished between the
            // checks and the insert.
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23503") => {
                Err(memory_fk_violation(db.constraint(), &memory))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn get_memory(&self, id: MemoryId) -> StoreResult<Option<Memory>> {
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(memory_from_row).transpose()
    }

    async fn list_memories(&self) -> StoreResult<Vec<Memory>> {
        let rows = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories ORDER BY id"
        ))
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(memory_from_row).collect()
    }

    async fn list_memories_in_workspace(
        &self,
        workspace_id: WorkspaceId,
    ) -> StoreResult<Vec<Memory>> {
        let rows = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE workspace_id = $1 ORDER BY id"
        ))
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(memory_from_row).collect()
    }

    async fn transition_memory(
        &self,
        id: MemoryId,
        transition: MemoryTransition,
    ) -> StoreResult<Memory> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(&format!(
            "SELECT {MEMORY_COLUMNS} FROM memories WHERE id = $1 FOR UPDATE"
        ))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound("memory"))?;
        let mut memory = memory_from_row(&row)?;
        let outcome = match transition {
            MemoryTransition::Accept => memory.accept(),
            MemoryTransition::Verify(verified) => memory.verify(verified),
            MemoryTransition::Activate => memory.activate(),
        };
        outcome.map_err(|_| {
            StoreError::InvalidTransition(match transition {
                MemoryTransition::Accept => "cannot accept memory in current lifecycle state",
                MemoryTransition::Verify(_) => "cannot verify memory in current lifecycle state",
                MemoryTransition::Activate => "cannot activate memory in current lifecycle state",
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
        tx.commit().await?;
        Ok(memory)
    }

    async fn insert_context_package(
        &self,
        package: ContextPackage,
        items: Vec<ContextItem>,
    ) -> StoreResult<(ContextPackage, Vec<ContextItem>)> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO context_packages (id, workspace_id, session_id, task_description,
                policy_version, compiler_version, token_budget, token_count, manifest_hash)
             VALUES ($1, $2, $3, $4, $5, $6, $7::bigint, $8::bigint, $9)",
        )
        .bind(package.id)
        .bind(package.workspace_id)
        .bind(package.session_id)
        .bind(&package.task_description)
        .bind(&package.policy_version)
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
        tx.commit().await?;
        Ok((package, items))
    }

    async fn get_context_package(
        &self,
        id: ContextPackageId,
    ) -> StoreResult<Option<(ContextPackage, Vec<ContextItem>)>> {
        let package = sqlx::query_as::<
            _,
            (
                Uuid,
                Uuid,
                Option<Uuid>,
                String,
                String,
                String,
                i32,
                i32,
                String,
            ),
        >(
            "SELECT id, workspace_id, session_id, task_description, policy_version,
                compiler_version, token_budget, token_count, manifest_hash
             FROM context_packages WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        let Some((
            id,
            workspace_id,
            session_id,
            task_description,
            policy_version,
            compiler_version,
            token_budget,
            token_count,
            manifest_hash,
        )) = package
        else {
            return Ok(None);
        };
        let item_rows = sqlx::query_as::<_, (Uuid, Uuid, i32, Option<f64>, String)>(
            "SELECT context_id, memory_id, rank, relevance_score::float8, inclusion_reason
             FROM context_items WHERE context_id = $1 ORDER BY rank",
        )
        .bind(id)
        .fetch_all(&self.pool)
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
            compiler_version,
            token_budget: token_budget as i64,
            token_count: token_count as i64,
            manifest_hash,
        };
        Ok(Some((package, items)))
    }

    async fn insert_relation(&self, relation: MemoryRelation) -> StoreResult<MemoryRelation> {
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
        .fetch_one(&self.pool)
        .await;
        match result {
            Ok((
                id,
                workspace_id,
                source_memory_id,
                target_memory_id,
                relation_type,
                confidence,
            )) => Ok(MemoryRelation {
                id,
                workspace_id,
                source_memory_id,
                target_memory_id,
                relation_type: parse_relation_type(&relation_type)?,
                confidence,
            }),
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23505") => {
                Err(StoreError::Conflict("duplicate relation"))
            }
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23503") => {
                Err(StoreError::NotFound("memory"))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn list_relations(
        &self,
        workspace_id: Option<WorkspaceId>,
    ) -> StoreResult<Vec<MemoryRelation>> {
        const COLUMNS: &str = "id, workspace_id, source_memory_id, target_memory_id, \
             relation_type, confidence::float8";
        let rows = match workspace_id {
            Some(workspace_id) => {
                sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, String, Option<f64>)>(&format!(
                    "SELECT {COLUMNS} FROM memory_relations WHERE workspace_id = $1 ORDER BY id"
                ))
                .bind(workspace_id)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query_as::<_, (Uuid, Uuid, Uuid, Uuid, String, Option<f64>)>(&format!(
                    "SELECT {COLUMNS} FROM memory_relations ORDER BY id"
                ))
                .fetch_all(&self.pool)
                .await?
            }
        };
        rows.into_iter()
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
            .collect()
    }
}

/// Parses a stored relation type, surfacing corrupt text as a store error.
fn parse_relation_type(text: &str) -> StoreResult<RelationType> {
    RelationType::parse(text)
        .ok_or_else(|| StoreError::Database(format!("unknown relation type: {text}")))
}

/// Columns selected when reading a memory; `confidence` and `metadata` are
/// cast to types the domain model holds.
const MEMORY_COLUMNS: &str = "id, workspace_id, project_id, memory_type, title, content, \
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

/// Rebuilds a domain [`Memory`] from a `memories` row.
fn memory_from_row(row: &PgRow) -> StoreResult<Memory> {
    let lifecycle_status: String = row.try_get("lifecycle_status")?;
    let verification_status: String = row.try_get("verification_status")?;
    Ok(Memory {
        id: row.try_get("id")?,
        workspace_id: row.try_get("workspace_id")?,
        project_id: row.try_get("project_id")?,
        memory_type: row.try_get("memory_type")?,
        title: row.try_get("title")?,
        content: row.try_get("content")?,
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
    use crate::store::AdminStore;
    use chrono::Utc;
    use continuum_core::{AgentId, RelationType};

    /// Serializes the DB tests: one corrupt-row test would otherwise poison
    /// `list_memories` in every test running in parallel.
    static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn test_store() -> Option<(PostgresStore, tokio::sync::MutexGuard<'static, ()>)> {
        let guard = DB_LOCK.lock().await;
        let url = std::env::var("DATABASE_URL").ok()?;
        let store = PostgresStore::connect(&url).await.expect("connect");
        Some((store, guard))
    }

    #[tokio::test]
    async fn postgres_organizations_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let row = OrganizationRow {
            id: OrganizationId::now_v7(),
            name: "org1".into(),
            created_at: Utc::now(),
        };
        let created = store.insert_organization(row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        assert!(store.organization_exists(row.id).await.unwrap());
        let listed = store.list_organizations().await.unwrap();
        assert!(listed.iter().any(|o| o.id == row.id));
    }

    async fn a_workspace(store: &PostgresStore) -> WorkspaceRow {
        let row = WorkspaceRow {
            id: WorkspaceId::now_v7(),
            name: "ws1".into(),
            organization_id: None,
            scope: "personal".into(),
            created_at: Utc::now(),
        };
        store.insert_workspace(row.clone()).await.unwrap()
    }

    #[tokio::test]
    async fn postgres_workspaces_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let row = a_workspace(&store).await;
        assert!(store.workspace_exists(row.id).await.unwrap());
        let listed = store.list_workspaces().await.unwrap();
        assert!(listed.iter().any(|w| w.id == row.id));
    }

    #[tokio::test]
    async fn postgres_projects_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let workspace = a_workspace(&store).await;
        let row = ProjectRow {
            id: ProjectId::now_v7(),
            workspace_id: workspace.id,
            name: "proj1".into(),
            external_ref: None,
            created_at: Utc::now(),
        };
        let created = store.insert_project(row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        let listed = store.list_projects().await.unwrap();
        assert!(listed.iter().any(|p| p.id == row.id));
    }

    #[tokio::test]
    async fn postgres_agents_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let workspace = a_workspace(&store).await;
        let row = AgentRow {
            id: AgentId::now_v7(),
            workspace_id: workspace.id,
            name: "agent1".into(),
            adapter: "mcp".into(),
            created_at: Utc::now(),
        };
        let created = store.insert_agent(row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        let listed = store.list_agents().await.unwrap();
        assert!(listed.iter().any(|a| a.id == row.id));
    }

    #[tokio::test]
    async fn postgres_devices_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let row = DeviceRow {
            id: Uuid::now_v7(),
            node_id: "node1".into(),
            created_at: Utc::now(),
        };
        let created = store.insert_device(row.clone()).await.unwrap();
        assert_eq!(created.id, row.id);
        let listed = store.list_devices().await.unwrap();
        assert!(listed.iter().any(|d| d.id == row.id));
    }

    fn a_memory(workspace_id: WorkspaceId) -> Memory {
        let mut memory = Memory::new_candidate(
            MemoryId::now_v7(),
            workspace_id,
            None,
            "fact".into(),
            "title".into(),
            "content".into(),
        );
        memory.authority = "admin_api".into();
        memory
    }

    async fn a_stored_memory(store: &PostgresStore) -> Memory {
        let workspace = a_workspace(store).await;
        store.insert_memory(a_memory(workspace.id)).await.unwrap()
    }

    #[tokio::test]
    async fn postgres_memory_crud_round_trip() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let memory = a_stored_memory(&store).await;
        let fetched = store.get_memory(memory.id).await.unwrap().unwrap();
        assert_eq!(fetched.id, memory.id);
        assert_eq!(fetched.lifecycle_status, MemoryLifecycleState::Candidate);
        assert_eq!(
            fetched.verification_status,
            MemoryVerificationStatus::Unverified
        );
        let listed = store.list_memories().await.unwrap();
        assert!(listed.iter().any(|m| m.id == memory.id));
    }

    #[tokio::test]
    async fn postgres_memory_lifecycle_transitions() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let memory = a_stored_memory(&store).await;
        let accepted = store
            .transition_memory(memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        assert_eq!(accepted.lifecycle_status, MemoryLifecycleState::Accepted);
        let verified = store
            .transition_memory(memory.id, MemoryTransition::Verify(true))
            .await
            .unwrap();
        assert_eq!(verified.lifecycle_status, MemoryLifecycleState::Verified);
        assert_eq!(
            verified.verification_status,
            MemoryVerificationStatus::Verified
        );
        let active = store
            .transition_memory(memory.id, MemoryTransition::Activate)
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
        let memory = a_stored_memory(&store).await;
        store
            .transition_memory(memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        let rejected = store
            .transition_memory(memory.id, MemoryTransition::Verify(false))
            .await
            .unwrap();
        assert_eq!(rejected.lifecycle_status, MemoryLifecycleState::Unverified);
        assert_eq!(
            rejected.verification_status,
            MemoryVerificationStatus::Unverified
        );
    }

    #[tokio::test]
    async fn postgres_memory_double_accept_fails() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let memory = a_stored_memory(&store).await;
        store
            .transition_memory(memory.id, MemoryTransition::Accept)
            .await
            .unwrap();
        let error = store
            .transition_memory(memory.id, MemoryTransition::Accept)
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
        let memory = a_stored_memory(&store).await;
        let (first, second) = tokio::join!(
            store.transition_memory(memory.id, MemoryTransition::Accept),
            store.transition_memory(memory.id, MemoryTransition::Accept),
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
        let memory = a_stored_memory(&store).await;
        sqlx::query("UPDATE memories SET lifecycle_status = 'bogus' WHERE id = $1")
            .bind(memory.id)
            .execute(&store.pool)
            .await
            .unwrap();
        let error = store.get_memory(memory.id).await.unwrap_err();
        assert!(matches!(error, StoreError::Database(_)));
        // Leave the database as we found it: a corrupt row would poison
        // every later list_memories call.
        sqlx::query("DELETE FROM memories WHERE id = $1")
            .bind(memory.id)
            .execute(&store.pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn postgres_memory_unknown_workspace_is_not_found() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let error = store
            .insert_memory(a_memory(WorkspaceId::now_v7()))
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
        let workspace = a_workspace(&store).await;
        let mut memory = a_memory(workspace.id);
        memory.project_id = Some(ProjectId::now_v7());
        let error = store.insert_memory(memory).await.unwrap_err();
        assert!(matches!(error, StoreError::NotFound("project")));
    }

    #[tokio::test]
    async fn postgres_memory_cross_workspace_project_rejected() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let workspace_a = a_workspace(&store).await;
        let workspace_b = a_workspace(&store).await;
        let project_b = store
            .insert_project(ProjectRow {
                id: ProjectId::now_v7(),
                workspace_id: workspace_b.id,
                name: "other".into(),
                external_ref: None,
                created_at: Utc::now(),
            })
            .await
            .unwrap();

        let mut memory = a_memory(workspace_a.id);
        memory.project_id = Some(project_b.id);
        let error = store.insert_memory(memory.clone()).await.unwrap_err();
        assert!(matches!(
            error,
            StoreError::CrossWorkspaceProject(message) if message.contains("does not belong")
        ));
        assert!(store.get_memory(memory.id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn postgres_memories_project_workspace_fk_enforced() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let workspace_a = a_workspace(&store).await;
        let workspace_b = a_workspace(&store).await;
        let project_b = store
            .insert_project(ProjectRow {
                id: ProjectId::now_v7(),
                workspace_id: workspace_b.id,
                name: "other".into(),
                external_ref: None,
                created_at: Utc::now(),
            })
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
        assert_eq!(db.code().as_deref(), Some("23503"));
        assert_eq!(db.constraint(), Some("memories_project_workspace_fkey"));
    }

    #[tokio::test]
    async fn postgres_memory_same_workspace_project_linked() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let workspace = a_workspace(&store).await;
        let project = store
            .insert_project(ProjectRow {
                id: ProjectId::now_v7(),
                workspace_id: workspace.id,
                name: "own".into(),
                external_ref: None,
                created_at: Utc::now(),
            })
            .await
            .unwrap();

        let mut memory = a_memory(workspace.id);
        memory.project_id = Some(project.id);
        let stored = store.insert_memory(memory.clone()).await.unwrap();
        assert_eq!(stored.project_id, Some(project.id));
        let fetched = store.get_memory(memory.id).await.unwrap().unwrap();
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
        let workspace = a_workspace(&store).await;
        let first = store.insert_memory(a_memory(workspace.id)).await.unwrap();
        let second = store.insert_memory(a_memory(workspace.id)).await.unwrap();
        let (package, items) = assemble_context_package(
            workspace.id,
            "task",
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
            .insert_context_package(package.clone(), items)
            .await
            .unwrap();
        let (read_pkg, read_items) = store
            .get_context_package(package.id)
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
    async fn postgres_unknown_context_package_is_none() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        assert!(store
            .get_context_package(Uuid::now_v7())
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn postgres_list_memories_in_workspace_filters() {
        let Some((store, _guard)) = test_store().await else {
            eprintln!("skipping: DATABASE_URL not set");
            return;
        };
        let ws1 = a_workspace(&store).await;
        let ws2 = a_workspace(&store).await;
        let in_ws1 = store.insert_memory(a_memory(ws1.id)).await.unwrap();
        store.insert_memory(a_memory(ws2.id)).await.unwrap();
        let listed = store.list_memories_in_workspace(ws1.id).await.unwrap();
        assert!(listed.iter().any(|m| m.id == in_ws1.id));
        assert!(listed.iter().all(|m| m.workspace_id == ws1.id));
    }

    async fn a_relation_ready(store: &PostgresStore) -> MemoryRelation {
        let workspace = a_workspace(store).await;
        let source = store.insert_memory(a_memory(workspace.id)).await.unwrap();
        let target = store.insert_memory(a_memory(workspace.id)).await.unwrap();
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
        let relation = a_relation_ready(&store).await;
        let stored = store.insert_relation(relation.clone()).await.unwrap();
        assert_eq!(stored.id, relation.id);
        let listed = store
            .list_relations(Some(relation.workspace_id))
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
        let relation = a_relation_ready(&store).await;
        store.insert_relation(relation.clone()).await.unwrap();
        let duplicate = MemoryRelation {
            id: Uuid::now_v7(),
            ..relation
        };
        let error = store.insert_relation(duplicate).await.unwrap_err();
        assert!(matches!(error, StoreError::Conflict("duplicate relation")));
    }
}
