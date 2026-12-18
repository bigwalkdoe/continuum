use chrono::Utc;
use uuid::Uuid;

use continuum_core::{EventId, EvidenceRelationship, MemoryId};
use continuum_memory::{MemoryEvidence, VerificationRun};

/// Result of evaluating evidence for a memory.
pub struct VerificationOutcome {
    pub score: f64,
    pub result: String,
    pub meets_threshold: bool,
}

/// Configuration for the verification engine.
pub struct VerificationConfig {
    /// Minimum score required for a memory to be considered verified.
    pub min_score: f64,
    /// Weight applied to supporting evidence.
    pub supporting_weight: f64,
    /// Weight applied to contradicting evidence.
    pub contradicting_weight: f64,
}

impl Default for VerificationConfig {
    fn default() -> Self {
        Self {
            min_score: 0.5,
            supporting_weight: 1.0,
            contradicting_weight: 1.0,
        }
    }
}

/// Evaluates evidence and produces verification runs.
///
/// Evidence records distinguish supporting, contradicting and contextual evidence.
/// A memory's score is the weighted sum of its evidence; contradicting evidence
/// lowers the score. Contextual evidence does not move the score.
pub struct VerificationEngine {
    config: VerificationConfig,
}

impl Default for VerificationEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl VerificationEngine {
    pub fn new() -> Self {
        Self {
            config: VerificationConfig::default(),
        }
    }

    pub fn with_config(config: VerificationConfig) -> Self {
        Self { config }
    }

    /// Evaluate a list of evidence and produce an outcome.
    pub fn evaluate(&self, evidence: &[MemoryEvidence]) -> VerificationOutcome {
        let mut score = 0.0_f64;

        for e in evidence {
            match e.relationship {
                EvidenceRelationship::Supporting => {
                    score += self.config.supporting_weight * e.confidence.unwrap_or(1.0);
                }
                EvidenceRelationship::Contradicting => {
                    score -= self.config.contradicting_weight * e.confidence.unwrap_or(1.0);
                }
                EvidenceRelationship::Contextual => {
                    // Contextual evidence does not move the score.
                }
            }
        }

        let meets_threshold = score >= self.config.min_score;
        let result = if meets_threshold {
            "verified".to_string()
        } else if score <= -self.config.min_score {
            "contradicted".to_string()
        } else {
            "inconclusive".to_string()
        };

        VerificationOutcome {
            score,
            result,
            meets_threshold,
        }
    }

    /// Run a verification for a memory given its evidence and record it.
    pub fn run_verification(
        &self,
        memory_id: MemoryId,
        evidence: &[MemoryEvidence],
        verifier_type: &str,
    ) -> VerificationRun {
        let outcome = self.evaluate(evidence);
        let evidence_ids: Vec<EventId> = evidence.iter().filter_map(|e| e.event_id).collect();

        VerificationRun {
            id: Uuid::now_v7(),
            memory_id,
            verifier_type: verifier_type.to_string(),
            result: outcome.result.clone(),
            score: Some(outcome.score),
            explanation: Some(format!(
                "score {:.2} ({} evidence items), threshold {}",
                outcome.score,
                evidence.len(),
                self.config.min_score
            )),
            evidence_ids,
            created_at: Utc::now(),
        }
    }

    /// Convenience: verify a memory and return whether it meets threshold.
    pub fn verify(
        &self,
        memory_id: MemoryId,
        evidence: &[MemoryEvidence],
        verifier_type: &str,
    ) -> bool {
        let run = self.run_verification(memory_id, evidence, verifier_type);
        run.score.is_some_and(|s| s >= self.config.min_score)
    }

    pub fn min_score(&self) -> f64 {
        self.config.min_score
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use continuum_core::{MemoryVerificationStatus, WorkspaceId};
    use continuum_memory::Memory;

    fn make_evidence(
        id: Uuid,
        memory_id: MemoryId,
        relationship: EvidenceRelationship,
        event_id: Option<EventId>,
        confidence: Option<f64>,
    ) -> MemoryEvidence {
        MemoryEvidence {
            id,
            memory_id,
            event_id,
            evidence_type: "observation".to_string(),
            evidence_ref: None,
            evidence_hash: None,
            relationship,
            confidence,
            observed_at: Some(Utc::now()),
            metadata: "{}".to_string(),
        }
    }

    fn make_memory(ws: WorkspaceId, id: MemoryId) -> Memory {
        let mut m = Memory::new_candidate(
            id,
            ws,
            None,
            "fact".to_string(),
            "t".to_string(),
            "c".to_string(),
        );
        m.accept().unwrap();
        m.verify(true).unwrap();
        m.activate().unwrap();
        m
    }

    #[test]
    fn test_supporting_evidence_meets_threshold() {
        let engine = VerificationEngine::default();
        let memory_id = MemoryId::now_v7();
        let evidence = vec![make_evidence(
            Uuid::now_v7(),
            memory_id,
            EvidenceRelationship::Supporting,
            None,
            Some(1.0),
        )];

        let outcome = engine.evaluate(&evidence);
        assert!(outcome.meets_threshold);
        assert_eq!(outcome.result, "verified");
        assert!((outcome.score - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_contradicting_evidence_lowers_score() {
        let engine = VerificationEngine::default();
        let memory_id = MemoryId::now_v7();
        let evidence = vec![
            make_evidence(
                Uuid::now_v7(),
                memory_id,
                EvidenceRelationship::Supporting,
                None,
                Some(1.0),
            ),
            make_evidence(
                Uuid::now_v7(),
                memory_id,
                EvidenceRelationship::Contradicting,
                None,
                Some(1.0),
            ),
        ];

        let outcome = engine.evaluate(&evidence);
        assert!((outcome.score - 0.0).abs() < f64::EPSILON);
        assert!(!outcome.meets_threshold);
        assert_eq!(outcome.result, "inconclusive");
    }

    #[test]
    fn test_contradicted_result() {
        let engine = VerificationEngine::default();
        let memory_id = MemoryId::now_v7();
        let evidence = vec![
            make_evidence(
                Uuid::now_v7(),
                memory_id,
                EvidenceRelationship::Contradicting,
                None,
                Some(1.0),
            ),
            make_evidence(
                Uuid::now_v7(),
                memory_id,
                EvidenceRelationship::Contradicting,
                None,
                Some(1.0),
            ),
        ];

        let outcome = engine.evaluate(&evidence);
        assert_eq!(outcome.result, "contradicted");
        assert!((outcome.score - (-2.0)).abs() < f64::EPSILON);
    }

    #[test]
    fn test_contextual_evidence_does_not_move_score() {
        let engine = VerificationEngine::default();
        let memory_id = MemoryId::now_v7();
        let evidence = vec![make_evidence(
            Uuid::now_v7(),
            memory_id,
            EvidenceRelationship::Contextual,
            None,
            Some(1.0),
        )];

        let outcome = engine.evaluate(&evidence);
        assert!((outcome.score - 0.0).abs() < f64::EPSILON);
        assert!(!outcome.meets_threshold);
        assert_eq!(outcome.result, "inconclusive");
    }

    #[test]
    fn test_empty_evidence_inconclusive() {
        let engine = VerificationEngine::default();
        let outcome = engine.evaluate(&[]);
        assert!((outcome.score - 0.0).abs() < f64::EPSILON);
        assert!(!outcome.meets_threshold);
        assert_eq!(outcome.result, "inconclusive");
    }

    #[test]
    fn test_custom_threshold() {
        let config = VerificationConfig {
            min_score: 2.0,
            ..Default::default()
        };
        let engine = VerificationEngine::with_config(config);
        let memory_id = MemoryId::now_v7();
        let evidence = vec![
            make_evidence(
                Uuid::now_v7(),
                memory_id,
                EvidenceRelationship::Supporting,
                None,
                Some(1.0),
            ),
            make_evidence(
                Uuid::now_v7(),
                memory_id,
                EvidenceRelationship::Supporting,
                None,
                Some(1.0),
            ),
        ];

        let outcome = engine.evaluate(&evidence);
        assert!((outcome.score - 2.0).abs() < f64::EPSILON);
        assert!(outcome.meets_threshold);
    }

    #[test]
    fn test_run_verification_produces_run() {
        let engine = VerificationEngine::default();
        let memory_id = MemoryId::now_v7();
        let evidence = vec![make_evidence(
            Uuid::now_v7(),
            memory_id,
            EvidenceRelationship::Supporting,
            None,
            Some(1.0),
        )];

        let run = engine.run_verification(memory_id, &evidence, "technical_review");
        assert_eq!(run.memory_id, memory_id);
        assert_eq!(run.verifier_type, "technical_review");
        assert_eq!(run.result, "verified");
        assert_eq!(run.score, Some(1.0));
        assert!(run.explanation.is_some());
        assert_eq!(run.evidence_ids.len(), 0); // no event_ids set on evidence
    }

    #[test]
    fn test_run_verification_captures_event_ids() {
        let engine = VerificationEngine::default();
        let memory_id = MemoryId::now_v7();
        let event_id = EventId::now_v7();
        let evidence = vec![make_evidence(
            Uuid::now_v7(),
            memory_id,
            EvidenceRelationship::Supporting,
            Some(event_id),
            Some(1.0),
        )];

        let run = engine.run_verification(memory_id, &evidence, "technical_review");
        assert_eq!(run.evidence_ids, vec![event_id]);
    }

    #[test]
    fn test_memory_not_verified_by_default() {
        // Principle: no memory is considered verified merely because an agent generated it.
        let ws = WorkspaceId::now_v7();
        let _m = make_memory(ws, MemoryId::now_v7());
        // A fresh candidate memory has verification_status Unverified.
        let fresh = Memory::new_candidate(
            MemoryId::now_v7(),
            ws,
            None,
            "fact".to_string(),
            "t".to_string(),
            "c".to_string(),
        );
        assert_eq!(
            fresh.verification_status,
            MemoryVerificationStatus::Unverified
        );
    }
}
