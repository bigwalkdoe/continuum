use std::collections::{HashMap, HashSet};

use continuum_core::{MemoryId, MemoryLifecycleState, MemoryVerificationStatus, RelationType};
use continuum_memory::{Memory, MemoryRelation};

/// A contradiction between two memories in the same workspace.
pub struct Contradiction {
    pub source_memory_id: MemoryId,
    pub target_memory_id: MemoryId,
    pub confidence: Option<f64>,
}

/// A dependency cycle detected among DEPENDS_ON relations.
pub struct DependencyCycle {
    pub memory_ids: Vec<MemoryId>,
}

/// In-memory graph engine that manages memory relationships and detects contradictions.
pub struct Graph {
    edges: Vec<MemoryRelation>,
}

impl Default for Graph {
    fn default() -> Self {
        Self::new()
    }
}

impl Graph {
    pub fn new() -> Self {
        Self { edges: Vec::new() }
    }

    /// Add a relationship edge. Returns an error if a duplicate
    /// (source, target, relation_type) already exists.
    pub fn add_edge(&mut self, edge: MemoryRelation) -> Result<(), GraphError> {
        let duplicate = self.edges.iter().any(|e| {
            e.source_memory_id == edge.source_memory_id
                && e.target_memory_id == edge.target_memory_id
                && e.relation_type == edge.relation_type
        });
        if duplicate {
            return Err(GraphError::DuplicateRelation);
        }
        self.edges.push(edge);
        Ok(())
    }

    /// Return all outgoing edges from a memory, optionally filtered by relation type.
    pub fn outgoing(
        &self,
        source_memory_id: MemoryId,
        relation_type: Option<RelationType>,
    ) -> Vec<&MemoryRelation> {
        self.edges
            .iter()
            .filter(|e| e.source_memory_id == source_memory_id)
            .filter(|e| relation_type.is_none_or(|rt| e.relation_type == rt))
            .collect()
    }

    /// Return all incoming edges to a memory, optionally filtered by relation type.
    pub fn incoming(
        &self,
        target_memory_id: MemoryId,
        relation_type: Option<RelationType>,
    ) -> Vec<&MemoryRelation> {
        self.edges
            .iter()
            .filter(|e| e.target_memory_id == target_memory_id)
            .filter(|e| relation_type.is_none_or(|rt| e.relation_type == rt))
            .collect()
    }

    /// Detect contradictions: pairs of Active or Verified memories in the same workspace
    /// linked by a CONTRADICTS relation.
    pub fn find_contradictions(&self, memories: &[Memory]) -> Vec<Contradiction> {
        let by_id: HashMap<MemoryId, &Memory> = memories.iter().map(|m| (m.id, m)).collect();

        let mut contradictions: Vec<Contradiction> = Vec::new();
        let mut seen: HashSet<(MemoryId, MemoryId)> = HashSet::new();

        for edge in &self.edges {
            if edge.relation_type != RelationType::Contradicts {
                continue;
            }
            let source = match by_id.get(&edge.source_memory_id) {
                Some(m) => m,
                None => continue,
            };
            let target = match by_id.get(&edge.target_memory_id) {
                Some(m) => m,
                None => continue,
            };

            // Both must be retrievable-eligible (Active or Verified) and same workspace.
            let eligible = |m: &Memory| {
                matches!(
                    m.lifecycle_status,
                    MemoryLifecycleState::Active | MemoryLifecycleState::Verified
                ) && m.verification_status == MemoryVerificationStatus::Verified
            };
            if !(eligible(source) && eligible(target)) {
                continue;
            }
            if source.workspace_id != target.workspace_id {
                continue;
            }

            let pair = if edge.source_memory_id < edge.target_memory_id {
                (edge.source_memory_id, edge.target_memory_id)
            } else {
                (edge.target_memory_id, edge.source_memory_id)
            };
            if seen.insert(pair) {
                contradictions.push(Contradiction {
                    source_memory_id: edge.source_memory_id,
                    target_memory_id: edge.target_memory_id,
                    confidence: edge.confidence,
                });
            }
        }

        contradictions
    }

    /// Detect cycles among DEPENDS_ON relations using DFS.
    pub fn detect_cycles(&self) -> Vec<DependencyCycle> {
        let deps: HashMap<MemoryId, Vec<MemoryId>> = self
            .edges
            .iter()
            .filter(|e| e.relation_type == RelationType::DependsOn)
            .fold(HashMap::new(), |mut acc, e| {
                acc.entry(e.source_memory_id)
                    .or_default()
                    .push(e.target_memory_id);
                acc
            });

        let mut cycles: Vec<DependencyCycle> = Vec::new();
        let mut visited: HashSet<MemoryId> = HashSet::new();
        let mut on_stack: HashSet<MemoryId> = HashSet::new();
        let mut stack: Vec<MemoryId> = Vec::new();

        fn dfs(
            node: MemoryId,
            deps: &HashMap<MemoryId, Vec<MemoryId>>,
            visited: &mut HashSet<MemoryId>,
            on_stack: &mut HashSet<MemoryId>,
            stack: &mut Vec<MemoryId>,
            cycles: &mut Vec<DependencyCycle>,
        ) {
            visited.insert(node);
            on_stack.insert(node);
            stack.push(node);

            if let Some(neighbors) = deps.get(&node) {
                for &next in neighbors {
                    if on_stack.contains(&next) {
                        // Found a cycle: capture from next back to next.
                        let cycle_start = stack.iter().position(|&id| id == next).unwrap_or(0);
                        let cycle_ids: Vec<MemoryId> = stack[cycle_start..].to_vec();
                        cycles.push(DependencyCycle {
                            memory_ids: cycle_ids,
                        });
                    } else if !visited.contains(&next) {
                        dfs(next, deps, visited, on_stack, stack, cycles);
                    }
                }
            }

            stack.pop();
            on_stack.remove(&node);
        }

        for node in deps.keys().copied().collect::<Vec<MemoryId>>() {
            if !visited.contains(&node) {
                dfs(
                    node,
                    &deps,
                    &mut visited,
                    &mut on_stack,
                    &mut stack,
                    &mut cycles,
                );
            }
        }

        cycles
    }

    /// Return the set of memory ids that directly depend on the given memory
    /// (incoming DEPENDS_ON edges where this memory is the target).
    pub fn dependents(&self, memory_id: MemoryId) -> Vec<MemoryId> {
        self.incoming(memory_id, Some(RelationType::DependsOn))
            .iter()
            .map(|e| e.source_memory_id)
            .collect()
    }

    /// Return the set of memory ids that the given memory directly depends on
    /// (outgoing DEPENDS_ON edges).
    pub fn dependencies(&self, memory_id: MemoryId) -> Vec<MemoryId> {
        self.outgoing(memory_id, Some(RelationType::DependsOn))
            .iter()
            .map(|e| e.target_memory_id)
            .collect()
    }

    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphError {
    DuplicateRelation,
}

impl std::fmt::Display for GraphError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GraphError::DuplicateRelation => write!(f, "duplicate relation"),
        }
    }
}

impl std::error::Error for GraphError {}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::{MemoryLifecycleState, MemoryVerificationStatus, WorkspaceId};
    use continuum_memory::Memory;

    fn make_memory(
        ws: WorkspaceId,
        id: MemoryId,
        lifecycle: MemoryLifecycleState,
        verified: bool,
    ) -> Memory {
        let mut m = Memory::new_candidate(
            id,
            ws,
            None,
            "fact".to_string(),
            "t".to_string(),
            "c".to_string(),
        );
        match lifecycle {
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
        if !verified {
            m.verification_status = MemoryVerificationStatus::Unverified;
            m.lifecycle_status = MemoryLifecycleState::Unverified;
        }
        m
    }

    #[test]
    fn test_add_and_outgoing_edges() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();
        let c = MemoryId::now_v7();

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: c,
                relation_type: RelationType::Supports,
                confidence: None,
            })
            .unwrap();

        assert_eq!(graph.edge_count(), 2);
        let deps = graph.outgoing(a, Some(RelationType::DependsOn));
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].target_memory_id, b);
        let all = graph.outgoing(a, None);
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn test_duplicate_edge_rejected() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();
        let mut graph = Graph::new();
        let edge = MemoryRelation {
            id: uuid::Uuid::now_v7(),
            workspace_id: ws,
            source_memory_id: a,
            target_memory_id: b,
            relation_type: RelationType::DependsOn,
            confidence: None,
        };
        graph.add_edge(edge.clone()).unwrap();
        assert!(graph.add_edge(edge).is_err());
    }

    #[test]
    fn test_find_contradictions() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();
        let c = MemoryId::now_v7(); // superseded, should be excluded

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::Contradicts,
                confidence: Some(0.9),
            })
            .unwrap();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: b,
                target_memory_id: c,
                relation_type: RelationType::Contradicts,
                confidence: Some(0.5),
            })
            .unwrap();

        let memories = vec![
            make_memory(ws, a, MemoryLifecycleState::Active, true),
            make_memory(ws, b, MemoryLifecycleState::Verified, true),
            make_memory(ws, c, MemoryLifecycleState::Superseded, true),
        ];

        let contradictions = graph.find_contradictions(&memories);
        assert_eq!(contradictions.len(), 1);
        assert_eq!(contradictions[0].source_memory_id, a);
        assert_eq!(contradictions[0].target_memory_id, b);
        assert_eq!(contradictions[0].confidence, Some(0.9));
    }

    #[test]
    fn test_contradiction_cross_workspace_excluded() {
        let ws1 = WorkspaceId::now_v7();
        let ws2 = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws1,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::Contradicts,
                confidence: None,
            })
            .unwrap();

        let memories = vec![
            make_memory(ws1, a, MemoryLifecycleState::Active, true),
            make_memory(ws2, b, MemoryLifecycleState::Active, true),
        ];

        let contradictions = graph.find_contradictions(&memories);
        assert_eq!(contradictions.len(), 0);
    }

    #[test]
    fn test_contradiction_unverified_excluded() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::Contradicts,
                confidence: None,
            })
            .unwrap();

        let memories = vec![
            make_memory(ws, a, MemoryLifecycleState::Active, false),
            make_memory(ws, b, MemoryLifecycleState::Active, true),
        ];

        let contradictions = graph.find_contradictions(&memories);
        assert_eq!(contradictions.len(), 0);
    }

    #[test]
    fn test_detect_cycles() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();
        let c = MemoryId::now_v7();

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: b,
                target_memory_id: c,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: c,
                target_memory_id: a,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();

        let cycles = graph.detect_cycles();
        assert!(!cycles.is_empty());
        assert!(cycles.iter().any(|cyc| cyc.memory_ids.contains(&a)));
    }

    #[test]
    fn test_no_cycle_when_acyclic() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();
        let c = MemoryId::now_v7();

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: b,
                target_memory_id: c,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();

        let cycles = graph.detect_cycles();
        assert_eq!(cycles.len(), 0);
    }

    #[test]
    fn test_dependents_and_dependencies() {
        let ws = WorkspaceId::now_v7();
        let a = MemoryId::now_v7();
        let b = MemoryId::now_v7();
        let c = MemoryId::now_v7();

        let mut graph = Graph::new();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: a,
                target_memory_id: b,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();
        graph
            .add_edge(MemoryRelation {
                id: uuid::Uuid::now_v7(),
                workspace_id: ws,
                source_memory_id: c,
                target_memory_id: b,
                relation_type: RelationType::DependsOn,
                confidence: None,
            })
            .unwrap();

        // a depends on b, c depends on b
        assert_eq!(graph.dependencies(a), vec![b]);
        assert_eq!(graph.dependencies(c), vec![b]);
        // b is depended on by a and c
        let mut dep = graph.dependents(b);
        dep.sort();
        assert_eq!(dep, vec![a, c]);
    }
}
