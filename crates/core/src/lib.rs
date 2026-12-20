use uuid::Uuid;

pub type OrganizationId = Uuid;
pub type WorkspaceId = Uuid;
pub type ProjectId = Uuid;
pub type AgentId = Uuid;
pub type DeviceId = Uuid;
pub type EventId = Uuid;
pub type MemoryId = Uuid;
pub type SessionId = Uuid;
pub type CheckpointId = Uuid;
pub type ContextPackageId = Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryLifecycleState {
    Candidate,
    Accepted,
    Verified,
    Unverified,
    Active,
    Contested,
    Superseded,
    Archived,
}

impl MemoryLifecycleState {
    pub fn can_transition_to(&self, next: MemoryLifecycleState) -> bool {
        matches!(
            (self, next),
            (
                MemoryLifecycleState::Candidate,
                MemoryLifecycleState::Accepted
            ) | (
                MemoryLifecycleState::Accepted,
                MemoryLifecycleState::Verified
            ) | (
                MemoryLifecycleState::Accepted,
                MemoryLifecycleState::Unverified
            ) | (MemoryLifecycleState::Verified, MemoryLifecycleState::Active)
                | (
                    MemoryLifecycleState::Unverified,
                    MemoryLifecycleState::Active
                )
                | (
                    MemoryLifecycleState::Active,
                    MemoryLifecycleState::Superseded
                )
                | (MemoryLifecycleState::Active, MemoryLifecycleState::Archived)
                | (
                    MemoryLifecycleState::Active,
                    MemoryLifecycleState::Contested
                )
                | (
                    MemoryLifecycleState::Contested,
                    MemoryLifecycleState::Active
                )
        )
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            MemoryLifecycleState::Candidate => "candidate",
            MemoryLifecycleState::Accepted => "accepted",
            MemoryLifecycleState::Verified => "verified",
            MemoryLifecycleState::Unverified => "unverified",
            MemoryLifecycleState::Active => "active",
            MemoryLifecycleState::Contested => "contested",
            MemoryLifecycleState::Superseded => "superseded",
            MemoryLifecycleState::Archived => "archived",
        }
    }

    pub fn parse(s: &str) -> Option<MemoryLifecycleState> {
        match s {
            "candidate" => Some(MemoryLifecycleState::Candidate),
            "accepted" => Some(MemoryLifecycleState::Accepted),
            "verified" => Some(MemoryLifecycleState::Verified),
            "unverified" => Some(MemoryLifecycleState::Unverified),
            "active" => Some(MemoryLifecycleState::Active),
            "contested" => Some(MemoryLifecycleState::Contested),
            "superseded" => Some(MemoryLifecycleState::Superseded),
            "archived" => Some(MemoryLifecycleState::Archived),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryVerificationStatus {
    Unverified,
    Verified,
}

impl MemoryVerificationStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            MemoryVerificationStatus::Unverified => "unverified",
            MemoryVerificationStatus::Verified => "verified",
        }
    }

    pub fn parse(s: &str) -> Option<MemoryVerificationStatus> {
        match s {
            "unverified" => Some(MemoryVerificationStatus::Unverified),
            "verified" => Some(MemoryVerificationStatus::Verified),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationType {
    DependsOn,
    Supersedes,
    Contradicts,
    Supports,
    DerivedFrom,
    BelongsTo,
    ImplementedBy,
    BlockedBy,
    RelatedTo,
}

impl RelationType {
    pub fn as_str(&self) -> &'static str {
        match self {
            RelationType::DependsOn => "DEPENDS_ON",
            RelationType::Supersedes => "SUPERSEDES",
            RelationType::Contradicts => "CONTRADICTS",
            RelationType::Supports => "SUPPORTS",
            RelationType::DerivedFrom => "DERIVED_FROM",
            RelationType::BelongsTo => "BELONGS_TO",
            RelationType::ImplementedBy => "IMPLEMENTED_BY",
            RelationType::BlockedBy => "BLOCKED_BY",
            RelationType::RelatedTo => "RELATED_TO",
        }
    }

    pub fn parse(s: &str) -> Option<RelationType> {
        match s {
            "DEPENDS_ON" => Some(RelationType::DependsOn),
            "SUPERSEDES" => Some(RelationType::Supersedes),
            "CONTRADICTS" => Some(RelationType::Contradicts),
            "SUPPORTS" => Some(RelationType::Supports),
            "DERIVED_FROM" => Some(RelationType::DerivedFrom),
            "BELONGS_TO" => Some(RelationType::BelongsTo),
            "IMPLEMENTED_BY" => Some(RelationType::ImplementedBy),
            "BLOCKED_BY" => Some(RelationType::BlockedBy),
            "RELATED_TO" => Some(RelationType::RelatedTo),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceRelationship {
    Supporting,
    Contradicting,
    Contextual,
}

impl EvidenceRelationship {
    pub fn as_str(&self) -> &'static str {
        match self {
            EvidenceRelationship::Supporting => "supporting",
            EvidenceRelationship::Contradicting => "contradicting",
            EvidenceRelationship::Contextual => "contextual",
        }
    }

    pub fn parse(s: &str) -> Option<EvidenceRelationship> {
        match s {
            "supporting" => Some(EvidenceRelationship::Supporting),
            "contradicting" => Some(EvidenceRelationship::Contradicting),
            "contextual" => Some(EvidenceRelationship::Contextual),
            _ => None,
        }
    }
}

pub fn new_event_id() -> EventId {
    Uuid::now_v7()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceKind {
    SourceEvent,
    MemoryAssertion,
    Verification,
    ContextPackage,
    ExecutionOutcome,
}

#[derive(Debug, Clone)]
pub struct TraceStep {
    pub kind: TraceKind,
    pub description: String,
}

#[derive(Debug, Clone, Default)]
pub struct TraceChain {
    pub steps: Vec<TraceStep>,
}

impl TraceChain {
    pub fn source_event(event_id: EventId) -> TraceChain {
        TraceChain {
            steps: vec![TraceStep {
                kind: TraceKind::SourceEvent,
                description: format!("source event: {event_id}"),
            }],
        }
    }

    pub fn assertion(memory_id: MemoryId) -> TraceChain {
        TraceChain {
            steps: vec![TraceStep {
                kind: TraceKind::MemoryAssertion,
                description: format!("memory assertion: {memory_id}"),
            }],
        }
    }

    pub fn verification(memory_id: MemoryId, verified: bool) -> TraceChain {
        TraceChain {
            steps: vec![TraceStep {
                kind: TraceKind::Verification,
                description: format!("verification: {} verified={}", memory_id, verified),
            }],
        }
    }

    pub fn context_package(package_id: ContextPackageId) -> TraceChain {
        TraceChain {
            steps: vec![TraceStep {
                kind: TraceKind::ContextPackage,
                description: format!("context package: {package_id}"),
            }],
        }
    }

    pub fn execution_outcome(session_id: SessionId) -> TraceChain {
        TraceChain {
            steps: vec![TraceStep {
                kind: TraceKind::ExecutionOutcome,
                description: format!("execution outcome: {session_id}"),
            }],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopeViolation;

pub fn assert_same_workspace(a: WorkspaceId, b: WorkspaceId) -> Result<(), ScopeViolation> {
    if a != b {
        Err(ScopeViolation)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lifecycle_transitions_allowed() {
        let allowed = [
            (
                MemoryLifecycleState::Candidate,
                MemoryLifecycleState::Accepted,
            ),
            (
                MemoryLifecycleState::Accepted,
                MemoryLifecycleState::Verified,
            ),
            (
                MemoryLifecycleState::Accepted,
                MemoryLifecycleState::Unverified,
            ),
            (MemoryLifecycleState::Verified, MemoryLifecycleState::Active),
            (
                MemoryLifecycleState::Unverified,
                MemoryLifecycleState::Active,
            ),
            (
                MemoryLifecycleState::Active,
                MemoryLifecycleState::Superseded,
            ),
            (MemoryLifecycleState::Active, MemoryLifecycleState::Archived),
            (
                MemoryLifecycleState::Active,
                MemoryLifecycleState::Contested,
            ),
            (
                MemoryLifecycleState::Contested,
                MemoryLifecycleState::Active,
            ),
        ];
        for (from, to) in allowed {
            assert!(
                from.can_transition_to(to),
                "{:?} -> {:?} should be allowed",
                from,
                to
            );
        }
    }

    #[test]
    fn test_lifecycle_transitions_disallowed() {
        let states = [
            MemoryLifecycleState::Candidate,
            MemoryLifecycleState::Accepted,
            MemoryLifecycleState::Verified,
            MemoryLifecycleState::Unverified,
            MemoryLifecycleState::Active,
            MemoryLifecycleState::Contested,
            MemoryLifecycleState::Superseded,
            MemoryLifecycleState::Archived,
        ];
        let allowed: std::collections::HashSet<_> = [
            (
                MemoryLifecycleState::Candidate,
                MemoryLifecycleState::Accepted,
            ),
            (
                MemoryLifecycleState::Accepted,
                MemoryLifecycleState::Verified,
            ),
            (
                MemoryLifecycleState::Accepted,
                MemoryLifecycleState::Unverified,
            ),
            (MemoryLifecycleState::Verified, MemoryLifecycleState::Active),
            (
                MemoryLifecycleState::Unverified,
                MemoryLifecycleState::Active,
            ),
            (
                MemoryLifecycleState::Active,
                MemoryLifecycleState::Superseded,
            ),
            (MemoryLifecycleState::Active, MemoryLifecycleState::Archived),
            (
                MemoryLifecycleState::Active,
                MemoryLifecycleState::Contested,
            ),
            (
                MemoryLifecycleState::Contested,
                MemoryLifecycleState::Active,
            ),
        ]
        .into_iter()
        .collect();

        for from in states {
            for to in states {
                let is_allowed = allowed.contains(&(from, to));
                let result = from.can_transition_to(to);
                if is_allowed {
                    assert!(result, "{:?} -> {:?} should be allowed", from, to);
                } else {
                    assert!(!result, "{:?} -> {:?} should be disallowed", from, to);
                }
            }
        }
    }

    #[test]
    fn test_relation_type_parse_roundtrip() {
        let types = [
            RelationType::DependsOn,
            RelationType::Supersedes,
            RelationType::Contradicts,
            RelationType::Supports,
            RelationType::DerivedFrom,
            RelationType::BelongsTo,
            RelationType::ImplementedBy,
            RelationType::BlockedBy,
            RelationType::RelatedTo,
        ];
        for rt in types {
            let s = rt.as_str();
            let parsed = RelationType::parse(s);
            assert_eq!(parsed, Some(rt), "roundtrip failed for {:?}", rt);
        }
        assert_eq!(RelationType::parse("UNKNOWN"), None);
    }

    #[test]
    fn test_evidence_relationship_parse_roundtrip() {
        let types = [
            EvidenceRelationship::Supporting,
            EvidenceRelationship::Contradicting,
            EvidenceRelationship::Contextual,
        ];
        for er in types {
            let s = er.as_str();
            let parsed = EvidenceRelationship::parse(s);
            assert_eq!(parsed, Some(er), "roundtrip failed for {:?}", er);
        }
        assert_eq!(EvidenceRelationship::parse("unknown"), None);
    }

    #[test]
    fn test_new_event_id_distinct() {
        let id1 = new_event_id();
        let id2 = new_event_id();
        assert_ne!(id1, id2);
        assert_eq!(id1.get_variant(), uuid::Variant::RFC4122);
    }

    #[test]
    fn test_assert_same_workspace_ok() {
        let ws = WorkspaceId::now_v7();
        assert!(assert_same_workspace(ws, ws).is_ok());
    }

    #[test]
    fn test_assert_same_workspace_err() {
        let ws1 = WorkspaceId::now_v7();
        let ws2 = WorkspaceId::now_v7();
        assert!(assert_same_workspace(ws1, ws2).is_err());
    }

    #[test]
    fn test_trace_chain_constructors() {
        let event_id = EventId::now_v7();
        let memory_id = MemoryId::now_v7();
        let package_id = ContextPackageId::now_v7();
        let session_id = SessionId::now_v7();

        let tc1 = TraceChain::source_event(event_id);
        assert_eq!(tc1.steps.len(), 1);
        assert_eq!(tc1.steps[0].kind, TraceKind::SourceEvent);

        let tc2 = TraceChain::assertion(memory_id);
        assert_eq!(tc2.steps.len(), 1);
        assert_eq!(tc2.steps[0].kind, TraceKind::MemoryAssertion);

        let tc3 = TraceChain::verification(memory_id, true);
        assert_eq!(tc3.steps.len(), 1);
        assert_eq!(tc3.steps[0].kind, TraceKind::Verification);
        assert!(tc3.steps[0].description.contains("verified=true"));

        let tc4 = TraceChain::verification(memory_id, false);
        assert!(tc4.steps[0].description.contains("verified=false"));

        let tc5 = TraceChain::context_package(package_id);
        assert_eq!(tc5.steps[0].kind, TraceKind::ContextPackage);

        let tc6 = TraceChain::execution_outcome(session_id);
        assert_eq!(tc6.steps[0].kind, TraceKind::ExecutionOutcome);
    }

    #[test]
    fn lifecycle_state_round_trips_through_str() {
        for state in [
            MemoryLifecycleState::Candidate,
            MemoryLifecycleState::Accepted,
            MemoryLifecycleState::Verified,
            MemoryLifecycleState::Unverified,
            MemoryLifecycleState::Active,
            MemoryLifecycleState::Contested,
            MemoryLifecycleState::Superseded,
            MemoryLifecycleState::Archived,
        ] {
            assert_eq!(MemoryLifecycleState::parse(state.as_str()), Some(state));
        }
        assert_eq!(MemoryLifecycleState::parse("bogus"), None);
    }

    #[test]
    fn verification_status_round_trips_through_str() {
        for status in [
            MemoryVerificationStatus::Unverified,
            MemoryVerificationStatus::Verified,
        ] {
            assert_eq!(
                MemoryVerificationStatus::parse(status.as_str()),
                Some(status)
            );
        }
        assert_eq!(MemoryVerificationStatus::parse("bogus"), None);
    }
}
