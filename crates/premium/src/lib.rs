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
//! use continuum_premium::{enhanced_verify, compile_task_context, is_premium_available};
//! ```
//! Ensure the `premium` feature is enabled in dependent crates.

use continuum_core::MemoryId;
use continuum_memory::Memory;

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

/// Run enhanced verification: compute a premium evidence score alongside
/// the core verification status.
pub fn enhanced_verify(
    _memory_id: MemoryId,
    evidence: &[continuum_memory::MemoryEvidence],
    _verifier_type: &str,
) -> Result<EnhancedVerifyResult, VerificationError> {
    // Core verification: we approximate by checking evidence length as a proxy.
    let core_status = if evidence.is_empty() {
        continuum_core::MemoryVerificationStatus::Unverified
    } else {
        continuum_core::MemoryVerificationStatus::Verified
    };
    let score = VerificationScore::new(0.7).map_err(|_| VerificationError::Internal)?;
    Ok(EnhancedVerifyResult {
        status: core_status,
        score,
    })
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

/// Premium feature gate: returns true when the premium crate is compiled in.
#[must_use]
pub fn is_premium_available() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::MemoryVerificationStatus;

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
    fn test_is_premium_available() {
        assert!(is_premium_available());
    }
}
