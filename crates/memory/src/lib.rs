use chrono::{DateTime, Utc};
use uuid::Uuid;

pub use continuum_core::{MemoryLifecycleState, MemoryVerificationStatus};

use continuum_core::{
    AgentId, EventId, EvidenceRelationship, MemoryId, ProjectId, RelationType, TraceChain,
    WorkspaceId,
};

pub struct MemoryEvent {
    pub id: EventId,
    pub workspace_id: WorkspaceId,
    pub project_id: Option<ProjectId>,
    pub agent_id: Option<AgentId>,
    pub event_type: String,
    pub source_type: String,
    pub source_ref: Option<String>,
    pub sequence_number: Option<i64>,
    pub payload: String,
    pub payload_hash: String,
    pub occurred_at: Option<DateTime<Utc>>,
    pub recorded_at: DateTime<Utc>,
    pub schema_version: i64,
}

impl MemoryEvent {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: EventId,
        workspace_id: WorkspaceId,
        project_id: Option<ProjectId>,
        agent_id: Option<AgentId>,
        event_type: String,
        source_type: String,
        source_ref: Option<String>,
        sequence_number: Option<i64>,
        payload: String,
        payload_hash: String,
        occurred_at: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            id,
            workspace_id,
            project_id,
            agent_id,
            event_type,
            source_type,
            source_ref,
            sequence_number,
            payload,
            payload_hash,
            occurred_at,
            recorded_at: Utc::now(),
            schema_version: 1,
        }
    }

    pub fn id(&self) -> EventId {
        self.id
    }
}

#[derive(Clone, Debug)]
pub struct Memory {
    pub id: MemoryId,
    pub workspace_id: WorkspaceId,
    pub project_id: Option<ProjectId>,
    pub memory_type: String,
    pub title: String,
    pub content: String,
    pub subject_key: Option<String>,
    pub predicate: Option<String>,
    pub lifecycle_status: MemoryLifecycleState,
    pub verification_status: MemoryVerificationStatus,
    pub authority: String,
    pub confidence: Option<f64>,
    pub valid_from: Option<DateTime<Utc>>,
    pub valid_until: Option<DateTime<Utc>>,
    pub source_event_id: Option<EventId>,
    pub supersedes_id: Option<MemoryId>,
    pub metadata: String,
    pub created_at: DateTime<Utc>,
}

impl Memory {
    pub fn new_candidate(
        id: MemoryId,
        workspace_id: WorkspaceId,
        project_id: Option<ProjectId>,
        memory_type: String,
        title: String,
        content: String,
    ) -> Self {
        Self {
            id,
            workspace_id,
            project_id,
            memory_type,
            title,
            content,
            subject_key: None,
            predicate: None,
            lifecycle_status: MemoryLifecycleState::Candidate,
            verification_status: MemoryVerificationStatus::Unverified,
            authority: "agent_observed".to_string(),
            confidence: None,
            valid_from: None,
            valid_until: None,
            source_event_id: None,
            supersedes_id: None,
            metadata: "{}".to_string(),
            created_at: Utc::now(),
        }
    }

    pub fn accept(&mut self) -> Result<(), LifecycleError> {
        if self.lifecycle_status != MemoryLifecycleState::Candidate {
            return Err(LifecycleError);
        }
        self.lifecycle_status = MemoryLifecycleState::Accepted;
        Ok(())
    }

    pub fn verify(&mut self, verified: bool) -> Result<(), LifecycleError> {
        if self.lifecycle_status != MemoryLifecycleState::Accepted {
            return Err(LifecycleError);
        }
        if verified {
            self.lifecycle_status = MemoryLifecycleState::Verified;
            self.verification_status = MemoryVerificationStatus::Verified;
        } else {
            self.lifecycle_status = MemoryLifecycleState::Unverified;
            self.verification_status = MemoryVerificationStatus::Unverified;
        }
        Ok(())
    }

    pub fn activate(&mut self) -> Result<(), LifecycleError> {
        if self.lifecycle_status != MemoryLifecycleState::Verified
            && self.lifecycle_status != MemoryLifecycleState::Unverified
        {
            return Err(LifecycleError);
        }
        self.lifecycle_status = MemoryLifecycleState::Active;
        Ok(())
    }

    pub fn supersede(&mut self) -> Result<(), LifecycleError> {
        if self.lifecycle_status != MemoryLifecycleState::Active {
            return Err(LifecycleError);
        }
        self.lifecycle_status = MemoryLifecycleState::Superseded;
        Ok(())
    }

    pub fn contest(&mut self) -> Result<(), LifecycleError> {
        match self.lifecycle_status {
            MemoryLifecycleState::Active => {
                self.lifecycle_status = MemoryLifecycleState::Contested;
                Ok(())
            }
            MemoryLifecycleState::Contested => {
                self.lifecycle_status = MemoryLifecycleState::Active;
                Ok(())
            }
            _ => Err(LifecycleError),
        }
    }

    pub fn archive(&mut self) -> Result<(), LifecycleError> {
        if self.lifecycle_status != MemoryLifecycleState::Active {
            return Err(LifecycleError);
        }
        self.lifecycle_status = MemoryLifecycleState::Archived;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleError;

pub struct MemoryVersion {
    pub id: Uuid,
    pub memory_id: MemoryId,
    pub version: i64,
    pub content: String,
    pub metadata: String,
    pub changed_by: String,
    pub change_reason: Option<String>,
    pub created_at: DateTime<Utc>,
}

pub struct MemoryEvidence {
    pub id: Uuid,
    pub memory_id: MemoryId,
    pub event_id: Option<EventId>,
    pub evidence_type: String,
    pub evidence_ref: Option<String>,
    pub evidence_hash: Option<String>,
    pub relationship: EvidenceRelationship,
    pub observed_at: Option<DateTime<Utc>>,
    pub confidence: Option<f64>,
    pub metadata: String,
}

pub struct VerificationRun {
    pub id: Uuid,
    pub memory_id: MemoryId,
    pub verifier_type: String,
    pub result: String,
    pub score: Option<f64>,
    pub explanation: Option<String>,
    pub evidence_ids: Vec<EventId>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct MemoryRelation {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub source_memory_id: MemoryId,
    pub target_memory_id: MemoryId,
    pub relation_type: RelationType,
    pub confidence: Option<f64>,
}

pub fn build_memory_trace(event: &MemoryEvent, memory: &Memory) -> TraceChain {
    let mut chain = TraceChain::source_event(event.id);
    chain
        .steps
        .push(TraceChain::assertion(memory.id).steps[0].clone());
    let verified = memory.verification_status == MemoryVerificationStatus::Verified;
    chain
        .steps
        .push(TraceChain::verification(memory.id, verified).steps[0].clone());
    chain
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::MemoryVerificationStatus;

    fn make_event() -> MemoryEvent {
        MemoryEvent::new(
            EventId::now_v7(),
            WorkspaceId::now_v7(),
            None,
            None,
            "observation".to_string(),
            "user_input".to_string(),
            None,
            None,
            "test payload".to_string(),
            "hash123".to_string(),
            None,
        )
    }

    fn make_memory() -> Memory {
        Memory::new_candidate(
            MemoryId::now_v7(),
            WorkspaceId::now_v7(),
            None,
            "fact".to_string(),
            "test title".to_string(),
            "test content".to_string(),
        )
    }

    #[test]
    fn test_lifecycle_candidate_accept_verify_true_activate() {
        let mut m = make_memory();
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Candidate);

        m.accept().unwrap();
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Accepted);

        m.verify(true).unwrap();
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Verified);
        assert_eq!(m.verification_status, MemoryVerificationStatus::Verified);

        m.activate().unwrap();
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Active);
    }

    #[test]
    fn test_lifecycle_verify_false_path() {
        let mut m = make_memory();
        m.accept().unwrap();
        m.verify(false).unwrap();
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Unverified);
        assert_eq!(m.verification_status, MemoryVerificationStatus::Unverified);
        m.activate().unwrap();
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Active);
    }

    #[test]
    fn test_lifecycle_invalid_transitions() {
        let mut m = make_memory();

        // accept on Active should fail
        m.accept().unwrap();
        m.verify(true).unwrap();
        m.activate().unwrap();
        assert!(m.accept().is_err());

        // activate on Candidate should fail
        let mut m2 = make_memory();
        assert!(m2.activate().is_err());

        // supersede on non-Active should fail
        let mut m3 = make_memory();
        m3.accept().unwrap();
        assert!(m3.supersede().is_err());

        // archive on non-Active should fail
        let mut m4 = make_memory();
        m4.accept().unwrap();
        assert!(m4.archive().is_err());
    }

    #[test]
    fn test_contest_toggles_active_and_contested() {
        let mut m = make_memory();
        m.accept().unwrap();
        m.verify(true).unwrap();
        m.activate().unwrap();

        assert!(m.contest().is_ok());
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Contested);

        assert!(m.contest().is_ok());
        assert_eq!(m.lifecycle_status, MemoryLifecycleState::Active);

        // cannot contest a non-active memory
        let mut cand = make_memory();
        assert!(cand.contest().is_err());
    }

    #[test]
    fn test_build_memory_trace() {
        let event = make_event();
        let mut memory = make_memory();
        memory.accept().unwrap();
        memory.verify(true).unwrap();

        let trace = build_memory_trace(&event, &memory);
        assert_eq!(trace.steps.len(), 3);
        assert_eq!(
            trace.steps[0].kind,
            TraceChain::source_event(event.id).steps[0].kind
        );
        assert_eq!(
            trace.steps[1].kind,
            TraceChain::assertion(memory.id).steps[0].kind
        );
        assert_eq!(
            trace.steps[2].kind,
            TraceChain::verification(memory.id, true).steps[0].kind
        );
        assert!(trace.steps[2].description.contains("verified=true"));

        // test unverified
        let mut memory2 = make_memory();
        memory2.accept().unwrap();
        memory2.verify(false).unwrap();
        let trace2 = build_memory_trace(&event, &memory2);
        assert!(trace2.steps[2].description.contains("verified=false"));
    }
}
