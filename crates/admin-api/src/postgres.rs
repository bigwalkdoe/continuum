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

    async fn insert_workspace(&self, _row: WorkspaceRow) -> StoreResult<WorkspaceRow> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn list_workspaces(&self) -> StoreResult<Vec<WorkspaceRow>> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn workspace_exists(&self, _id: WorkspaceId) -> StoreResult<bool> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn insert_project(&self, _row: ProjectRow) -> StoreResult<ProjectRow> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn list_projects(&self) -> StoreResult<Vec<ProjectRow>> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn insert_agent(&self, _row: AgentRow) -> StoreResult<AgentRow> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn list_agents(&self) -> StoreResult<Vec<AgentRow>> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn insert_device(&self, _row: DeviceRow) -> StoreResult<DeviceRow> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
    }

    async fn list_devices(&self) -> StoreResult<Vec<DeviceRow>> {
        unimplemented!("implemented in a later task of the postgres-admin-api plan")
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
    use continuum_core::OrganizationId;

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
}
