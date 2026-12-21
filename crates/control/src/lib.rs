use uuid::Uuid;

use continuum_core::{assert_same_workspace, EventId, ScopeViolation, WorkspaceId};

pub struct SyncOutboxEntry {
    pub id: Uuid,
    pub event_id: EventId,
    pub node_id: String,
    pub workspace_id: WorkspaceId,
    pub sequence_number: i64,
    pub sync_status: String,
    pub attempts: i64,
}

pub struct SyncCursor {
    pub node_id: String,
    pub workspace_id: WorkspaceId,
    pub last_acknowledged_sequence: i64,
}

pub struct AuditLogEntry {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub actor_type: String,
    pub actor_id: Option<String>,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Option<Uuid>,
    pub outcome: String,
    pub metadata: String,
}

pub fn check_scope(
    actor_workspace: WorkspaceId,
    target_workspace: WorkspaceId,
) -> Result<(), ScopeViolation> {
    assert_same_workspace(actor_workspace, target_workspace)
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::WorkspaceId;

    #[test]
    fn test_check_scope_ok() {
        let ws = WorkspaceId::now_v7();
        assert!(check_scope(ws, ws).is_ok());
    }

    #[test]
    fn test_check_scope_err() {
        let ws1 = WorkspaceId::now_v7();
        let ws2 = WorkspaceId::now_v7();
        assert!(check_scope(ws1, ws2).is_err());
    }

    #[test]
    fn test_structs_constructible() {
        let _ = SyncOutboxEntry {
            id: Uuid::now_v7(),
            event_id: EventId::now_v7(),
            node_id: "node1".to_string(),
            workspace_id: WorkspaceId::now_v7(),
            sequence_number: 1,
            sync_status: "pending".to_string(),
            attempts: 0,
        };
        let _ = SyncCursor {
            node_id: "node1".to_string(),
            workspace_id: WorkspaceId::now_v7(),
            last_acknowledged_sequence: 0,
        };
        let _ = AuditLogEntry {
            id: Uuid::now_v7(),
            workspace_id: WorkspaceId::now_v7(),
            actor_type: "user".to_string(),
            actor_id: Some("user1".to_string()),
            action: "create".to_string(),
            resource_type: "memory".to_string(),
            resource_id: Some(Uuid::now_v7()),
            outcome: "success".to_string(),
            metadata: "{}".to_string(),
        };
    }
}
