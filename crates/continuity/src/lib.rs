use chrono::{DateTime, Utc};
use std::hash::{DefaultHasher, Hash, Hasher};

use continuum_core::{
    AgentId, CheckpointId, ContextPackageId, MemoryId, MemoryLifecycleState, ProjectId, SessionId,
    WorkspaceId,
};
use continuum_memory::Memory;

pub struct Session {
    pub id: SessionId,
    pub workspace_id: WorkspaceId,
    pub project_id: Option<ProjectId>,
    pub agent_id: Option<AgentId>,
    pub external_session_id: Option<String>,
    pub status: String,
    pub objective: Option<String>,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

pub struct Checkpoint {
    pub id: CheckpointId,
    pub session_id: SessionId,
    pub sequence_number: i64,
    pub project_state: String,
    pub task_state: String,
    pub summary: Option<String>,
    pub source_event_cursor: Option<i64>,
    pub checksum: String,
}

pub struct ContextPackage {
    pub id: ContextPackageId,
    pub workspace_id: WorkspaceId,
    pub session_id: Option<SessionId>,
    pub task_description: String,
    pub policy_version: String,
    pub compiler_version: String,
    pub token_budget: i64,
    pub token_count: i64,
    pub manifest_hash: String,
}

pub struct ContextItem {
    pub context_id: ContextPackageId,
    pub memory_id: MemoryId,
    pub rank: i64,
    pub relevance_score: Option<f64>,
    pub inclusion_reason: String,
}

pub fn compile_task_context(
    task: &str,
    policy_version: &str,
    compiler_version: &str,
    token_budget: i64,
    memories: &[Memory],
) -> (ContextPackage, Vec<ContextItem>) {
    let mut selected: Vec<&Memory> = memories
        .iter()
        .filter(|m| {
            matches!(
                m.lifecycle_status,
                MemoryLifecycleState::Active | MemoryLifecycleState::Verified
            )
        })
        .collect();

    let mut token_count: i64 = selected
        .iter()
        .map(|m| (m.title.chars().count() + m.content.chars().count()) as i64)
        .sum();

    while token_count > token_budget && !selected.is_empty() {
        let dropped = selected.pop().unwrap();
        token_count -= (dropped.title.chars().count() + dropped.content.chars().count()) as i64;
    }

    let items: Vec<ContextItem> = selected
        .iter()
        .enumerate()
        .map(|(i, m)| ContextItem {
            context_id: ContextPackageId::now_v7(),
            memory_id: m.id,
            rank: (i + 1) as i64,
            relevance_score: None,
            inclusion_reason: format!("task context: {}", m.title),
        })
        .collect();

    let manifest_str = format!(
        "{}|{}|{}|{}",
        task,
        policy_version,
        compiler_version,
        items
            .iter()
            .map(|item| format!("{}:{}", item.memory_id, item.rank))
            .collect::<Vec<_>>()
            .join(",")
    );
    let mut hasher = DefaultHasher::new();
    manifest_str.hash(&mut hasher);
    let manifest_hash = format!("{:x}", hasher.finish());

    let pkg = ContextPackage {
        id: ContextPackageId::now_v7(),
        workspace_id: selected
            .first()
            .map(|m| m.workspace_id)
            .unwrap_or_else(WorkspaceId::nil),
        session_id: None,
        task_description: task.to_string(),
        policy_version: policy_version.to_string(),
        compiler_version: compiler_version.to_string(),
        token_budget,
        token_count,
        manifest_hash,
    };

    (pkg, items)
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::{MemoryLifecycleState, WorkspaceId};
    use continuum_memory::Memory;

    fn make_memory(status: MemoryLifecycleState, title: &str, content: &str) -> Memory {
        let mut m = Memory::new_candidate(
            MemoryId::now_v7(),
            WorkspaceId::now_v7(),
            None,
            "fact".to_string(),
            title.to_string(),
            content.to_string(),
        );
        match status {
            MemoryLifecycleState::Candidate => {}
            MemoryLifecycleState::Accepted => {
                m.accept().unwrap();
            }
            MemoryLifecycleState::Verified => {
                m.accept().unwrap();
                m.verify(true).unwrap();
            }
            MemoryLifecycleState::Active => {
                m.accept().unwrap();
                m.verify(true).unwrap();
                m.activate().unwrap();
            }
            MemoryLifecycleState::Contested => {
                m.accept().unwrap();
                m.verify(true).unwrap();
                m.activate().unwrap();
                m.lifecycle_status = MemoryLifecycleState::Contested;
            }
            MemoryLifecycleState::Superseded => {
                m.accept().unwrap();
                m.verify(true).unwrap();
                m.activate().unwrap();
                m.supersede().unwrap();
            }
            MemoryLifecycleState::Archived => {
                m.accept().unwrap();
                m.verify(true).unwrap();
                m.activate().unwrap();
                m.archive().unwrap();
            }
            _ => {}
        }
        m
    }

    #[test]
    fn test_compile_selects_only_active_verified() {
        let memories = vec![
            make_memory(MemoryLifecycleState::Candidate, "cand", "content"),
            make_memory(MemoryLifecycleState::Active, "active1", "content"),
            make_memory(MemoryLifecycleState::Verified, "verified1", "content"),
            make_memory(MemoryLifecycleState::Contested, "contested", "content"),
            make_memory(MemoryLifecycleState::Superseded, "super", "content"),
            make_memory(MemoryLifecycleState::Archived, "archived", "content"),
        ];

        let (_pkg, items) = compile_task_context("task", "v1", "v1", 10000, &memories);
        assert_eq!(items.len(), 2);
        assert!(items.iter().any(|i| i.inclusion_reason.contains("active1")));
        assert!(items
            .iter()
            .any(|i| i.inclusion_reason.contains("verified1")));
    }

    #[test]
    fn test_compile_drops_when_over_budget() {
        let long = "x".repeat(1000);
        let memories = vec![
            make_memory(MemoryLifecycleState::Active, "a", &long),
            make_memory(MemoryLifecycleState::Active, "b", &long),
            make_memory(MemoryLifecycleState::Active, "c", &long),
        ];
        let budget = 1500;
        let (pkg, items) = compile_task_context("task", "v1", "v1", budget, &memories);
        assert!(pkg.token_count <= budget);
        assert!(!items.is_empty());
        assert_eq!(pkg.token_count, items.iter().map(|_| 1001).sum::<i64>());
    }

    #[test]
    fn test_compile_ranks_1_to_n() {
        let memories = vec![
            make_memory(MemoryLifecycleState::Active, "a", "content"),
            make_memory(MemoryLifecycleState::Active, "b", "content"),
            make_memory(MemoryLifecycleState::Active, "c", "content"),
        ];
        let (_pkg, items) = compile_task_context("task", "v1", "v1", 10000, &memories);
        let ranks: Vec<i64> = items.iter().map(|i| i.rank).collect();
        assert_eq!(ranks, vec![1, 2, 3]);
    }

    #[test]
    fn test_manifest_hash_non_empty() {
        let memories = vec![make_memory(MemoryLifecycleState::Active, "a", "content")];
        let (pkg, items) = compile_task_context("task", "v1", "v1", 10000, &memories);
        assert!(!pkg.manifest_hash.is_empty());
        assert!(!items.is_empty());
    }

    #[test]
    fn test_excludes_contested_superseded() {
        let memories = vec![
            make_memory(MemoryLifecycleState::Contested, "c", "content"),
            make_memory(MemoryLifecycleState::Superseded, "s", "content"),
        ];
        let (_pkg, items) = compile_task_context("task", "v1", "v1", 10000, &memories);
        assert_eq!(items.len(), 0);
        assert_eq!(_pkg.token_count, 0);
    }
}
