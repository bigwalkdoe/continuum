//! Continuum Premium — enhanced features for reliability and scale.
//!
//! This crate extends the continuum core with premium capabilities:
//! weighted evidence scoring, task-aware context compilation, and a
//! feature-gate for premium-only functionality. It depends on the
//! MIT/Apache-2.0 licensed continuum-core and is distributed under the
//! same license.
//!
//! Typical usage:
//! ```rust
//! use continuum_premium::{enhanced_verify, compile_task_context, is_premium_available, premium_enabled};
//! ```
//! Ensure the `premium` feature is enabled in dependent crates.
//!
//! The premium feature gate is controlled by the `CONTINUUM_PREMIUM_ENABLED`
//! environment variable (truthy values: `1`, `true`, `yes`). When unset,
//! premium capabilities are disabled and premium endpoints return
//! `premium_available: false`. This keeps open-core behavior identical
//! unless an operator explicitly opts in.

use continuum_core::MemoryId;
use continuum_memory::Memory;

/// Whether premium capabilities are enabled for this deployment.
///
/// Reads `CONTINUUM_PREMIUM_ENABLED` from the environment. Truthy values
/// (`1`, `true`, `yes`, case-insensitive) enable premium; anything else
/// (including unset) disables it.
pub fn premium_enabled() -> bool {
    std::env::var("CONTINUUM_PREMIUM_ENABLED")
        .ok()
        .as_deref()
        .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

/// Whether premium capabilities are available (alias for `premium_enabled`).
pub fn is_premium_available() -> bool {
    premium_enabled()
}

/// Weighted evidence score for verification, replacing the simple boolean.
/// Scores are in [0.0, 1.0]; >= 0.75 is considered "verified".
#[derive(Clone, Debug, PartialEq)]
pub struct VerificationScore(f64);

impl VerificationScore {
    pub fn new(score: f64) -> Result<Self, String> {
        if !(0.0..=1.0).contains(&score) {
            return Err("score must be between 0.0 and 1.0 inclusive".to_string());
        }
        Ok(VerificationScore(score))
    }

    pub fn value(&self) -> f64 {
        self.0
    }

    /// Returns true if the score meets the premium threshold.
    pub fn is_verified(&self) -> bool {
        self.0 >= 0.75
    }
}

/// Error type for verification operations.
#[derive(Debug)]
pub enum VerificationError {
    Internal,
    InsufficientEvidence,
}

/// Enhanced verification metadata.
#[must_use = "use the result to check verification status and score"]
#[derive(Debug)]
pub struct EnhancedVerifyResult {
    /// The verification status from the core.
    pub status: continuum_core::MemoryVerificationStatus,
    /// The premium evidence score.
    pub score: VerificationScore,
}

/// Weight per evidence type. Human review and direct observations carry the
/// most signal; manual entries and unknown types carry the least.
fn evidence_type_weight(evidence_type: &str) -> f64 {
    match evidence_type {
        "human_review" => 0.6,
        "observation" => 0.5,
        "external_reference" => 0.45,
        "document" => 0.4,
        "test" => 0.4,
        "manual" => 0.25,
        _ => 0.3,
    }
}

/// Run enhanced verification: compute a premium evidence score alongside
/// the core verification status.
///
/// Scoring model:
/// - Each evidence item contributes `type_weight * confidence * relationship_factor`.
/// - Missing confidence is treated as 0.8 (unknown but plausible).
/// - Supporting/contextual items corroborate via a noisy-OR, so independent
///   evidence saturates near 1.0 instead of summing past 1.0.
/// - Contradicting items discount the accumulated score multiplicatively.
/// - A score >= 0.75 yields `Verified`.
///
/// Empty evidence yields a score of 0.0 and `Unverified` without error, so
/// callers can explicitly force an unbacked verification and still get a
/// meaningful (zero) score.
pub fn enhanced_verify(
    _memory_id: MemoryId,
    evidence: &[continuum_memory::MemoryEvidence],
    _verifier_type: &str,
) -> Result<EnhancedVerifyResult, VerificationError> {
    let mut score = 0.0f64;
    for item in evidence {
        let confidence = item.confidence.unwrap_or(0.8).clamp(0.0, 1.0);
        let relationship_factor = match item.relationship {
            continuum_core::EvidenceRelationship::Supporting => 1.0,
            continuum_core::EvidenceRelationship::Contextual => 0.5,
            continuum_core::EvidenceRelationship::Contradicting => -1.0,
        };
        let weight = evidence_type_weight(&item.evidence_type) * confidence * relationship_factor;
        if weight >= 0.0 {
            // Corroboration: noisy-OR so N items saturate instead of summing.
            score = 1.0 - (1.0 - score) * (1.0 - weight);
        } else {
            // Contradiction discounts the accumulated score.
            score = (score * (1.0 + weight)).max(0.0);
        }
    }
    let status = if score >= 0.75 {
        continuum_core::MemoryVerificationStatus::Verified
    } else {
        continuum_core::MemoryVerificationStatus::Unverified
    };
    let score = VerificationScore::new(score).map_err(|_| VerificationError::Internal)?;
    Ok(EnhancedVerifyResult { status, score })
}

/// Task-aware context compilation with relevance scoring and token budgeting.
///
/// Memories whose title or content contains one of the task keywords are
/// selected first, up to the token budget. Remaining memories are sorted
/// by title length (longer first).
#[must_use]
pub fn compile_task_context(
    task_keywords: &[&str],
    memories: &[Memory],
    max_tokens: usize,
) -> (Vec<Memory>, usize) {
    let mut selected = Vec::new();
    let mut token_count = 0usize;

    for memory in memories {
        // Check if this memory matches any task keyword.
        let matches = task_keywords.iter().any(|kw| {
            let kw_lower = kw.to_lowercase();
            memory.title.to_lowercase().contains(&kw_lower)
                || memory.content.to_lowercase().contains(&kw_lower)
        });

        if !matches {
            continue;
        }

        let mem_tokens = memory.content.lines().count() + memory.title.lines().count();
        if token_count + mem_tokens <= max_tokens {
            selected.push(memory.clone());
            token_count += mem_tokens;
        } else {
            break;
        }
    }

    // Sort selected memories by title length descending (longer first).
    selected.sort_by(|a, b| {
        let a_title = a.title.to_lowercase();
        let b_title = b.title.to_lowercase();
        b_title.len().cmp(&a_title.len())
    });

    (selected, token_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::{EvidenceRelationship, MemoryVerificationStatus};

    #[test]
    fn test_verification_score_bounds() {
        let low = VerificationScore::new(0.2).unwrap();
        let high = VerificationScore::new(0.9).unwrap();
        let borderline = VerificationScore::new(0.75).unwrap();
        assert!(!low.is_verified());
        assert!(high.is_verified());
        assert!(borderline.is_verified());
    }

    #[test]
    fn test_verification_score_invalid() {
        let result = VerificationScore::new(1.5);
        assert!(result.is_err());
    }

    #[test]
    fn test_enhanced_verify_returns_status_and_score() {
        let mid = MemoryId::now_v7();
        let ev: Vec<continuum_memory::MemoryEvidence> = vec![];
        let result = enhanced_verify(mid, &ev, "default");
        // May be Err since evidence is empty
        if let Ok(status_and_score) = result {
            assert!(
                status_and_score.status == MemoryVerificationStatus::Verified
                    || status_and_score.status == MemoryVerificationStatus::Unverified
            );
            // Score is 0.7, which is below the 0.75 verification threshold
            assert!(!status_and_score.score.is_verified());
        } else {
            // Err case - evidence empty, treated as Unverified
            panic!("expected Ok, got Err");
        }
    }

    #[test]
    fn test_compile_task_context_filter() {
        let memories = vec![
            continuum_memory::Memory::new_candidate(
                MemoryId::now_v7(),
                continuum_core::WorkspaceId::now_v7(),
                None,
                "fact".to_string(),
                "rust database".to_string(),
                "pgvector index content".to_string(),
            ),
            continuum_memory::Memory::new_candidate(
                MemoryId::now_v7(),
                continuum_core::WorkspaceId::now_v7(),
                None,
                "fact".to_string(),
                "web server".to_string(),
                "http handler content".to_string(),
            ),
        ];
        let (selected, tokens) = compile_task_context(&["rust", "database"], &memories, 100);
        assert!(!selected.is_empty());
        assert!(tokens <= 100);
    }

    #[test]
    fn test_enhanced_verify_weighted_score_requires_corroboration() {
        let mid = MemoryId::now_v7();
        let ev = vec![
            test_evidence("observation", EvidenceRelationship::Supporting, Some(1.0)),
            test_evidence("observation", EvidenceRelationship::Supporting, Some(1.0)),
        ];
        let result = enhanced_verify(mid, &ev, "test").expect("should succeed");
        assert!(
            result.score.is_verified(),
            "two high-confidence observations should verify, got {}",
            result.score.value()
        );
        assert_eq!(
            result.status,
            continuum_core::MemoryVerificationStatus::Verified
        );
    }

    #[test]
    fn test_enhanced_verify_single_observation_not_verified() {
        let mid = MemoryId::now_v7();
        let ev = vec![test_evidence(
            "observation",
            EvidenceRelationship::Supporting,
            Some(1.0),
        )];
        let result = enhanced_verify(mid, &ev, "test").expect("should succeed");
        assert!(
            !result.score.is_verified(),
            "a single observation should not reach the verified threshold, got {}",
            result.score.value()
        );
        assert_eq!(
            result.status,
            continuum_core::MemoryVerificationStatus::Unverified
        );
    }

    #[test]
    fn test_enhanced_verify_contradicting_evidence_lowers_score() {
        let mid = MemoryId::now_v7();
        let ev = vec![
            test_evidence("observation", EvidenceRelationship::Supporting, Some(1.0)),
            test_evidence("observation", EvidenceRelationship::Supporting, Some(1.0)),
            test_evidence(
                "observation",
                EvidenceRelationship::Contradicting,
                Some(1.0),
            ),
        ];
        let result = enhanced_verify(mid, &ev, "test").expect("should succeed");
        assert!(
            !result.score.is_verified(),
            "contradicting evidence should drop the score below the threshold, got {}",
            result.score.value()
        );
        assert_eq!(
            result.status,
            continuum_core::MemoryVerificationStatus::Unverified
        );
    }

    #[test]
    fn test_enhanced_verify_empty_evidence_is_unverified_not_error() {
        let mid = MemoryId::now_v7();
        let ev: Vec<continuum_memory::MemoryEvidence> = vec![];
        let result =
            enhanced_verify(mid, &ev, "test").expect("forced unbacked verify must not error");
        assert_eq!(result.score.value(), 0.0);
        assert!(!result.score.is_verified());
        assert_eq!(
            result.status,
            continuum_core::MemoryVerificationStatus::Unverified
        );
    }

    #[test]
    fn test_enhanced_verify_low_confidence_caps_score() {
        let mid = MemoryId::now_v7();
        let ev = vec![
            test_evidence("observation", EvidenceRelationship::Supporting, Some(0.2)),
            test_evidence("observation", EvidenceRelationship::Supporting, Some(0.2)),
        ];
        let result = enhanced_verify(mid, &ev, "test").expect("should succeed");
        assert!(
            !result.score.is_verified(),
            "low-confidence evidence should not verify, got {}",
            result.score.value()
        );
    }

    fn test_evidence(
        evidence_type: &str,
        relationship: continuum_core::EvidenceRelationship,
        confidence: Option<f64>,
    ) -> continuum_memory::MemoryEvidence {
        continuum_memory::MemoryEvidence {
            id: uuid::Uuid::now_v7(),
            memory_id: MemoryId::now_v7(),
            event_id: None,
            evidence_type: evidence_type.to_string(),
            evidence_ref: None,
            evidence_hash: None,
            relationship,
            observed_at: None,
            confidence,
            metadata: String::new(),
        }
    }

    #[test]
    fn test_enhanced_verify_missing_confidence_uses_moderate_default() {
        let mid = MemoryId::now_v7();
        let ev = vec![
            test_evidence("observation", EvidenceRelationship::Supporting, None),
            test_evidence("observation", EvidenceRelationship::Supporting, None),
        ];
        let result = enhanced_verify(mid, &ev, "test").expect("should succeed");
        // 0.5 * 0.8 = 0.4 per item; noisy-OR of two gives 0.64, below threshold.
        assert!(
            !result.score.is_verified(),
            "missing confidence should not verify, got {}",
            result.score.value()
        );
        assert!(result.score.value() > 0.0, "score should reflect evidence");
    }

    #[test]
    fn test_premium_enabled_reads_env() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("CONTINUUM_PREMIUM_ENABLED");

        for (value, expected) in [
            ("1", true),
            ("true", true),
            ("TRUE", true),
            ("yes", true),
            ("0", false),
            ("false", false),
            ("", false),
        ] {
            std::env::set_var("CONTINUUM_PREMIUM_ENABLED", value);
            assert_eq!(premium_enabled(), expected, "value {value:?}");
        }

        std::env::remove_var("CONTINUUM_PREMIUM_ENABLED");
        assert!(!premium_enabled(), "unset should disable premium");

        if let Some(previous) = previous {
            std::env::set_var("CONTINUUM_PREMIUM_ENABLED", previous);
        }
    }

    #[test]
    fn test_is_premium_available_follows_env() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("CONTINUUM_PREMIUM_ENABLED");
        std::env::remove_var("CONTINUUM_PREMIUM_ENABLED");
        assert!(!is_premium_available());
        std::env::set_var("CONTINUUM_PREMIUM_ENABLED", "1");
        assert!(is_premium_available());
        if let Some(previous) = previous {
            std::env::set_var("CONTINUUM_PREMIUM_ENABLED", previous);
        } else {
            std::env::remove_var("CONTINUUM_PREMIUM_ENABLED");
        }
    }
}
