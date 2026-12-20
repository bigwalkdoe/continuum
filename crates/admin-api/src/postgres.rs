//! PostgreSQL implementation of [`AdminStore`](crate::store::AdminStore).
//!
//! This is the production backend; the in-memory store exists only as a
//! test double.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use crate::store::{
    AdminStore, AgentRow, DeviceRow, MemoryTransition, OrganizationRow, ProjectRow, StoreError,
    StoreResult, WorkspaceRow,
};
use continuum_core::{MemoryId, OrganizationId, WorkspaceId};
use continuum_memory::Memory;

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

    async fn insert_memory(&self, _memory: Memory) -> StoreResult<Memory> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn get_memory(&self, _id: MemoryId) -> StoreResult<Option<Memory>> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn list_memories(&self) -> StoreResult<Vec<Memory>> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn transition_memory(
        &self,
        _id: MemoryId,
        _transition: MemoryTransition,
    ) -> StoreResult<Memory> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::AdminStore;
    use chrono::Utc;
    use continuum_core::{AgentId, OrganizationId, ProjectId};

    async fn test_store() -> Option<PostgresStore> {
        let url = std::env::var("DATABASE_URL").ok()?;
        Some(PostgresStore::connect(&url).await.expect("connect"))
    }

    #[tokio::test]
    async fn postgres_organizations_round_trip() {
        let Some(store) = test_store().await else {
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
        let Some(store) = test_store().await else {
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
        let Some(store) = test_store().await else {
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
        let Some(store) = test_store().await else {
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
        let Some(store) = test_store().await else {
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
}
