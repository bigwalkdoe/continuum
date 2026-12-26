use chrono::Utc;

use continuum_core::{MemoryId, MemoryLifecycleState, WorkspaceId};
use continuum_memory::Memory;

/// Abstraction over model-aware token counting. Implementations may use a real
/// tokenizer for a target model/provider; [`HeuristicTokenizer`] provides a
/// conservative fallback when no tokenizer is available.
pub trait Tokenizer: Send + Sync {
    fn count_tokens(&self, text: &str) -> usize;
}

/// Conservative fallback tokenizer: approximates tokens as ~4 characters per
/// token, rounding up, so budgets are never exceeded.
pub struct HeuristicTokenizer;

impl Tokenizer for HeuristicTokenizer {
    fn count_tokens(&self, text: &str) -> usize {
        (text.chars().count() + 3) / 4
    }
}

/// Counts tokens for `text` using the provided tokenizer, falling back to the
/// heuristic when none is supplied.
pub fn count_tokens(text: &str) -> usize {
    HeuristicTokenizer.count_tokens(text)
}

/// A retrieved candidate memory with a relevance score and a reason.
pub struct RetrievedMemory {
    pub memory_id: MemoryId,
    pub rank: i64,
    pub relevance_score: f64,
    pub inclusion_reason: String,
}

/// Result of a retrieval operation.
pub struct RetrievalResult {
    pub items: Vec<RetrievedMemory>,
    pub total_token_count: i64,
}

/// Abstracts how relevant memories are selected for a task.
pub trait RetrievalEngine {
    fn search(
        &self,
        task: &str,
        workspace_id: WorkspaceId,
        token_budget: i64,
        memories: &[Memory],
    ) -> RetrievalResult;
}

/// Simple, deterministic retrieval engine used when pgvector is not available.
///
/// Scores memories by lifecycle state (Active > Verified > everything else),
/// recency (via created_at proximity to now), and text overlap with the task.
pub struct SimpleRetrievalEngine;

impl Default for SimpleRetrievalEngine {
    fn default() -> Self {
        Self
    }
}

impl RetrievalEngine for SimpleRetrievalEngine {
    fn search(
        &self,
        task: &str,
        workspace_id: WorkspaceId,
        token_budget: i64,
        memories: &[Memory],
    ) -> RetrievalResult {
        let task_words: Vec<String> = task.split_whitespace().map(|w| w.to_lowercase()).collect();

        let mut scored: Vec<(f64, &Memory)> = memories
            .iter()
            .filter(|m| m.workspace_id == workspace_id)
            .filter(|m| {
                matches!(
                    m.lifecycle_status,
                    MemoryLifecycleState::Active | MemoryLifecycleState::Verified
                )
            })
            .map(|m| {
                let score = score_memory(m, &task_words);
                (score, m)
            })
            .collect();

        // Sort by relevance descending; tie-break by title for determinism.
        scored.sort_by(|a, b| {
            b.0.partial_cmp(&a.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.1.title.cmp(&b.1.title))
        });

        let mut items: Vec<RetrievedMemory> = Vec::new();
        let mut token_count: i64 = 0;

        for (rank, (score, m)) in (1_i64..).zip(scored) {
            let cost = (count_tokens(&m.title) + count_tokens(&m.content)) as i64;
            if token_count + cost > token_budget {
                break;
            }
            token_count += cost;
            items.push(RetrievedMemory {
                memory_id: m.id,
                rank,
                relevance_score: score,
                inclusion_reason: format!("task relevance {:.2}: {}", score, m.title),
            });
        }

        RetrievalResult {
            items,
            total_token_count: token_count,
        }
    }
}

/// Score a single memory for relevance to the task words.
fn score_memory(memory: &Memory, task_words: &[String]) -> f64 {
    let mut score = 0.0_f64;

    // Lifecycle weighting: Active memories are most eligible.
    score += match memory.lifecycle_status {
        MemoryLifecycleState::Active => 1.0,
        MemoryLifecycleState::Verified => 0.7,
        _ => 0.0,
    };

    // Recency boost: memories created more recently score slightly higher.
    let age_hours = (Utc::now() - memory.created_at).num_hours().abs() as f64;
    score += 1.0 / (1.0 + age_hours / 24.0);

    // Text overlap with task description.
    let haystack =
        format!("{} {} {}", memory.title, memory.content, memory.memory_type).to_lowercase();
    let hits: i64 = task_words
        .iter()
        .filter(|w| !w.is_empty() && haystack.contains(w.as_str()))
        .count() as i64;
    if !task_words.is_empty() {
        score += 0.5 * hits as f64 / task_words.len() as f64;
    }

    // Confidence weighting.
    score += memory.confidence.unwrap_or(0.5);

    score
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::WorkspaceId;
    use continuum_memory::Memory;

    fn make_memory(
        ws: WorkspaceId,
        status: MemoryLifecycleState,
        title: &str,
        content: &str,
    ) -> Memory {
        let mut m = Memory::new_candidate(
            MemoryId::now_v7(),
            ws,
            None,
            "fact".to_string(),
            title.to_string(),
            content.to_string(),
        );
        match status {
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
    fn test_search_scopes_to_workspace() {
        let ws1 = WorkspaceId::now_v7();
        let ws2 = WorkspaceId::now_v7();
        let memories = vec![
            make_memory(
                ws1,
                MemoryLifecycleState::Active,
                "rust query",
                "database content",
            ),
            make_memory(
                ws2,
                MemoryLifecycleState::Active,
                "other item",
                "different workspace",
            ),
        ];

        let engine = SimpleRetrievalEngine;
        let result = engine.search("rust", ws1, 10000, &memories);
        assert_eq!(result.items.len(), 1);
        assert_eq!(result.items[0].rank, 1);
        assert!(result.total_token_count > 0);
    }

    #[test]
    fn test_search_excludes_non_eligible() {
        let ws = WorkspaceId::now_v7();
        let memories = vec![
            make_memory(ws, MemoryLifecycleState::Candidate, "candidate", "content"),
            make_memory(
                ws,
                MemoryLifecycleState::Superseded,
                "superseded",
                "content",
            ),
            make_memory(ws, MemoryLifecycleState::Active, "active", "content"),
        ];
        let engine = SimpleRetrievalEngine;
        let result = engine.search("active", ws, 10000, &memories);
        assert_eq!(result.items.len(), 1);
        assert!(result.items[0].inclusion_reason.contains("active"));
    }

    #[test]
    fn test_search_respects_token_budget() {
        let ws = WorkspaceId::now_v7();
        let long = "x".repeat(1000);
        let memories = vec![
            make_memory(ws, MemoryLifecycleState::Active, "a", &long),
            make_memory(ws, MemoryLifecycleState::Active, "b", &long),
            make_memory(ws, MemoryLifecycleState::Active, "c", &long),
        ];
        let engine = SimpleRetrievalEngine;
        let result = engine.search("task", ws, 1500, &memories);
        assert!(result.total_token_count <= 1500);
        assert!(!result.items.is_empty());
    }

    #[test]
    fn test_search_strict_budget_drops_oversized_first_item() {
        let ws = WorkspaceId::now_v7();
        let huge = "x".repeat(1000);
        let memories = vec![make_memory(ws, MemoryLifecycleState::Active, "big", &huge)];
        let engine = SimpleRetrievalEngine;
        let result = engine.search("task", ws, 10, &memories);
        assert!(result.items.is_empty());
        assert_eq!(result.total_token_count, 0);
    }

    #[test]
    fn test_search_empty_when_no_eligible() {
        let ws = WorkspaceId::now_v7();
        let memories = vec![make_memory(
            ws,
            MemoryLifecycleState::Candidate,
            "c",
            "content",
        )];
        let engine = SimpleRetrievalEngine;
        let result = engine.search("task", ws, 10000, &memories);
        assert_eq!(result.items.len(), 0);
        assert_eq!(result.total_token_count, 0);
    }

    #[test]
    fn test_scores_are_deterministic() {
        let ws = WorkspaceId::now_v7();
        let memories = vec![
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "rust database",
                "pgvector index",
            ),
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "web server",
                "http handler",
            ),
        ];
        let engine = SimpleRetrievalEngine;
        let r1 = engine.search("rust pgvector", ws, 10000, &memories);
        let r2 = engine.search("rust pgvector", ws, 10000, &memories);
        assert_eq!(r1.items.len(), r2.items.len());
        for (a, b) in r1.items.iter().zip(r2.items.iter()) {
            assert_eq!(a.memory_id, b.memory_id);
            assert_eq!(a.rank, b.rank);
        }
    }

    #[test]
    fn test_result_ranks_start_at_one() {
        let ws = WorkspaceId::now_v7();
        let memories = vec![
            make_memory(ws, MemoryLifecycleState::Active, "alpha", "content alpha"),
            make_memory(ws, MemoryLifecycleState::Verified, "beta", "content beta"),
        ];
        let engine = SimpleRetrievalEngine;
        let result = engine.search("alpha beta", ws, 10000, &memories);
        assert!(!result.items.is_empty());
        assert_eq!(result.items.first().unwrap().rank, 1);
        let ranks: Vec<i64> = result.items.iter().map(|i| i.rank).collect();
        assert_eq!(ranks, (1..=result.items.len() as i64).collect::<Vec<_>>());
    }
}
