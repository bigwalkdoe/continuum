use uuid::Uuid;

use continuum_core::{AgentId, DeviceId, OrganizationId, ProjectId, WorkspaceId};

pub struct AdminApi;

impl AdminApi {
    pub fn create_organization(&self, _name: &str) -> OrganizationId {
        Uuid::new_v4()
    }

    pub fn create_workspace(&self, _name: &str) -> WorkspaceId {
        Uuid::new_v4()
    }

    pub fn create_project(&self, _workspace_id: WorkspaceId, _name: &str) -> ProjectId {
        Uuid::new_v4()
    }

    pub fn create_agent(&self, _workspace_id: WorkspaceId, _name: &str, _adapter: &str) -> AgentId {
        Uuid::new_v4()
    }

    pub fn create_device(&self, _node_id: &str) -> DeviceId {
        Uuid::new_v4()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_admin_creates_distinct_uuids() {
        let api = AdminApi;
        let org1 = api.create_organization("org1");
        let org2 = api.create_organization("org2");
        let ws1 = api.create_workspace("ws1");
        let ws2 = api.create_workspace("ws2");
        let proj1 = api.create_project(ws1, "proj1");
        let proj2 = api.create_project(ws2, "proj2");
        let agent1 = api.create_agent(ws1, "agent1", "adapter1");
        let agent2 = api.create_agent(ws1, "agent2", "adapter2");
        let dev1 = api.create_device("node1");
        let dev2 = api.create_device("node2");

        let uuids = [
            org1, org2, ws1, ws2, proj1, proj2, agent1, agent2, dev1, dev2,
        ];
        for i in 0..uuids.len() {
            for j in i + 1..uuids.len() {
                assert_ne!(
                    uuids[i], uuids[j],
                    "uuids at {} and {} should be distinct",
                    i, j
                );
            }
        }
    }
}
