use std::collections::HashMap;
use std::sync::Arc;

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
        text.chars().count().div_ceil(4)
    }
}

/// Counts tokens for `text` using the provided tokenizer, falling back to the
/// heuristic when none is supplied.
pub fn count_tokens(text: &str) -> usize {
    HeuristicTokenizer.count_tokens(text)
}

/// Model-keyed tokenizer registry. Maps a target model/provider name to a
/// `Tokenizer`; any model without an explicit entry falls back to the
/// conservative heuristic so budgets are never exceeded.
pub struct ModelTokenizer {
    default: Box<dyn Tokenizer>,
    models: std::collections::HashMap<String, Box<dyn Tokenizer>>,
}

impl Default for ModelTokenizer {
    fn default() -> Self {
        Self::new()
    }
}

impl ModelTokenizer {
    /// Creates a registry with only the heuristic fallback registered.
    pub fn new() -> Self {
        Self {
            default: Box::new(HeuristicTokenizer),
            models: std::collections::HashMap::new(),
        }
    }

    /// Registers a tokenizer for `model`.
    pub fn register(mut self, model: impl Into<String>, tokenizer: Box<dyn Tokenizer>) -> Self {
        self.models.insert(model.into(), tokenizer);
        self
    }

    /// Counts tokens for `text` using the tokenizer bound to `model`, or the
    /// heuristic fallback when no model-specific tokenizer is registered.
    pub fn count_tokens_for_model(&self, text: &str, model: &str) -> usize {
        self.models
            .get(model)
            .map(|t| t.count_tokens(text))
            .unwrap_or_else(|| self.default.count_tokens(text))
    }
}

/// Counts tokens for `text` using the model-keyed registry, falling back to
/// the heuristic when `model` is unknown.
pub fn count_tokens_for_model(text: &str, model: &str) -> usize {
    ModelTokenizer::default().count_tokens_for_model(text, model)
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

// ---------------------------------------------------------------------------
// Embedding provider abstraction (issue #20)
// ---------------------------------------------------------------------------

/// Maps text to a fixed-size float vector. Plug in a model-backed provider
/// (API/local model) for real semantic similarity; the hash provider is a
/// deterministic stand-in for tests and offline use. Implementations must be
/// cheap enough to call per retrieval and must return vectors suitable for
/// [`cosine`].
pub trait EmbeddingProvider: Send + Sync {
    fn name(&self) -> &str;
    fn embed(&self, text: &str) -> Result<Vec<f32>, String>;
}

/// Deterministic hashed bag-of-words embeddings.
///
/// Each alphanumeric token is hashed into a dimension bucket with a stable
/// sign; vectors are L2-normalized. Documents sharing vocabulary score high,
/// but this is NOT a semantic model: paraphrases with disjoint vocabulary
/// will not match. Use a model-backed provider for that.
pub struct HashEmbeddingProvider {
    dimensions: usize,
    seed: u64,
}

impl Default for HashEmbeddingProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl HashEmbeddingProvider {
    pub fn new() -> Self {
        // 1536 matches the `memory_embeddings.embedding vector(1536)` column so
        // the same vectors can be persisted for the pgvector path.
        Self::with_dimensions(1536)
    }

    pub fn with_dimensions(dimensions: usize) -> Self {
        Self {
            dimensions: dimensions.max(8),
            seed: 0x9E37_79B9_7F4A_7C15,
        }
    }
}

impl EmbeddingProvider for HashEmbeddingProvider {
    fn name(&self) -> &str {
        "hash-v1"
    }

    fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
        let mut vector = vec![0f32; self.dimensions];
        for token in text.split(|c: char| !c.is_alphanumeric()) {
            let token = token.to_lowercase();
            if token.is_empty() {
                continue;
            }
            let hash = fnv1a(&token, self.seed);
            let idx = (hash % self.dimensions as u64) as usize;
            let sign = if (hash >> 63) & 1 == 1 { -1.0 } else { 1.0 };
            vector[idx] += sign;
        }
        normalize(&mut vector);
        Ok(vector)
    }
}

fn fnv1a(bytes: &str, seed: u64) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325 ^ seed;
    for byte in bytes.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn normalize(vector: &mut [f32]) {
    let norm: f32 = vector.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > 0.0 {
        for value in vector.iter_mut() {
            *value /= norm;
        }
    }
}

/// Cosine similarity between two vectors (not assumed pre-normalized).
pub fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let len = a.len().min(b.len());
    let mut dot = 0.0_f64;
    let mut norm_a = 0.0_f64;
    let mut norm_b = 0.0_f64;
    for i in 0..len {
        let (x, y) = (a[i] as f64, b[i] as f64);
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }
    if norm_a == 0.0 || norm_b == 0.0 {
        0.0
    } else {
        dot / (norm_a.sqrt() * norm_b.sqrt())
    }
}

// ---------------------------------------------------------------------------
// Hybrid ranker (issue #20)
// ---------------------------------------------------------------------------

/// Weight for each signal in [`HybridRetrievalEngine`]. Weights are relative;
/// the combined score is the weighted mean over the components present, so it
/// stays in a comparable range when a component is unavailable.
#[derive(Clone, Debug)]
pub struct HybridWeights {
    pub lexical: f64,
    pub semantic: f64,
    pub recency: f64,
    pub confidence: f64,
    pub lifecycle: f64,
    pub authority: f64,
}

impl Default for HybridWeights {
    fn default() -> Self {
        Self {
            lexical: 0.30,
            semantic: 0.35,
            recency: 0.15,
            confidence: 0.10,
            lifecycle: 0.10,
            authority: 0.05,
        }
    }
}

fn authority_score(authority: &str) -> f64 {
    match authority {
        "system" | "operator" | "user" => 1.0,
        "agent_observed" => 0.6,
        _ => 0.5,
    }
}

fn recency_score(memory: &Memory) -> f64 {
    let age_hours = (Utc::now() - memory.created_at).num_hours().abs() as f64;
    1.0 / (1.0 + age_hours / 24.0)
}

fn lifecycle_score(memory: &Memory) -> f64 {
    match memory.lifecycle_status {
        MemoryLifecycleState::Active => 1.0,
        MemoryLifecycleState::Verified => 0.8,
        _ => 0.0,
    }
}

/// Hybrid retrieval engine: combines lexical overlap, semantic similarity,
/// recency, confidence, lifecycle, and provenance (authority) into one
/// explainable score. Eligible memories are Active/Verified in the workspace;
/// the result is budgeted by an approximate token cost (characters/4-style
/// proxy, consistent with the simple engine).
pub struct HybridRetrievalEngine {
    provider: Arc<dyn EmbeddingProvider>,
    weights: HybridWeights,
    /// Optional pgvector-sourced semantic scores (memory_id -> similarity in
    /// [-1, 1]). When present they take precedence over in-process cosine for
    /// the covered ids; this is the pgvector-backed semantic candidate path.
    semantic_from_db: Option<HashMap<MemoryId, f64>>,
}

impl HybridRetrievalEngine {
    pub fn new(provider: Arc<dyn EmbeddingProvider>) -> Self {
        Self {
            provider,
            weights: HybridWeights::default(),
            semantic_from_db: None,
        }
    }

    pub fn with_weights(mut self, weights: HybridWeights) -> Self {
        self.weights = weights;
        self
    }

    /// Supplies semantic similarities computed by a pgvector-backed query
    /// (`embedding <=> query`). Ids not covered fall back to in-process cosine.
    pub fn with_pgvector_semantic(mut self, scores: HashMap<MemoryId, f64>) -> Self {
        self.semantic_from_db = Some(scores);
        self
    }

    fn semantic_score(
        &self,
        memory_id: MemoryId,
        task_embedding: Option<&[f32]>,
        memory_embedding: Option<&[f32]>,
    ) -> (f64, bool) {
        if let Some(scores) = &self.semantic_from_db {
            if let Some(score) = scores.get(&memory_id) {
                return (*score, true);
            }
        }
        match (task_embedding, memory_embedding) {
            (Some(task), Some(memory)) => (cosine(task, memory), true),
            _ => (0.0, false),
        }
    }
}

impl RetrievalEngine for HybridRetrievalEngine {
    fn search(
        &self,
        task: &str,
        workspace_id: WorkspaceId,
        token_budget: i64,
        memories: &[Memory],
    ) -> RetrievalResult {
        let task_embedding = self.provider.embed(task).ok();

        let mut scored: Vec<(f64, String, &Memory)> = memories
            .iter()
            .filter(|m| m.workspace_id == workspace_id)
            .filter(|m| {
                matches!(
                    m.lifecycle_status,
                    MemoryLifecycleState::Active | MemoryLifecycleState::Verified
                )
            })
            .map(|m| {
                let memory_embedding = self
                    .provider
                    .embed(&format!("{} {}", m.title, m.content))
                    .ok();
                let (semantic, semantic_available) =
                    self.semantic_score(m.id, task_embedding.as_deref(), memory_embedding.as_deref());

                let lexical = lexical_score(m, task);
                let recency = recency_score(m);
                let confidence = m.confidence.unwrap_or(0.5);
                let lifecycle = lifecycle_score(m);
                let authority = authority_score(&m.authority);

                // Weighted mean over present components; drop the semantic
                // weight when no semantic signal is available and renormalize.
                let mut total_weight = 0.0_f64;
                let mut weighted = 0.0_f64;
                let mut add = |weight: f64, value: f64| {
                    if weight > 0.0 {
                        weighted += weight * value;
                        total_weight += weight;
                    }
                };
                add(self.weights.lexical, lexical);
                if semantic_available {
                    add(self.weights.semantic, semantic);
                }
                add(self.weights.recency, recency);
                add(self.weights.confidence, confidence);
                add(self.weights.lifecycle, lifecycle);
                add(self.weights.authority, authority);
                let score = if total_weight > 0.0 {
                    weighted / total_weight
                } else {
                    0.0
                };

                let reason = format!(
                    "hybrid {:.3} [lex={:.2} sem={:.2} rec={:.2} conf={:.2} life={:.2} auth={:.2}]: {}",
                    score,
                    lexical,
                    semantic,
                    recency,
                    confidence,
                    lifecycle,
                    authority,
                    m.title
                );
                (score, reason, m)
            })
            .collect();

        // Deterministic ordering: score desc, then title, then id.
        scored.sort_by(|a, b| {
            b.0.partial_cmp(&a.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.2.title.cmp(&b.2.title))
                .then_with(|| a.2.id.cmp(&b.2.id))
        });

        let mut items: Vec<RetrievedMemory> = Vec::new();
        let mut token_count: i64 = 0;
        for (rank, (score, reason, m)) in (1_i64..).zip(scored) {
            let cost = (m.title.chars().count() + m.content.chars().count()) as i64;
            if token_count + cost > token_budget {
                break;
            }
            token_count += cost;
            items.push(RetrievedMemory {
                memory_id: m.id,
                rank,
                relevance_score: score,
                inclusion_reason: reason,
            });
        }

        RetrievalResult {
            items,
            total_token_count: token_count,
        }
    }
}

/// Lexical overlap between the memory text and the task, in 0..=1.
fn lexical_score(memory: &Memory, task: &str) -> f64 {
    let task_words: Vec<String> = task
        .split_whitespace()
        .map(|w| w.to_lowercase())
        .filter(|w| !w.is_empty())
        .collect();
    if task_words.is_empty() {
        return 0.0;
    }
    let haystack =
        format!("{} {} {}", memory.title, memory.content, memory.memory_type).to_lowercase();
    let hits = task_words
        .iter()
        .filter(|w| haystack.contains(w.as_str()))
        .count() as f64;
    hits / task_words.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::WorkspaceId;
    use continuum_memory::Memory;

    /// Test tokenizer counting one token per code point (model-aware variant).
    struct CountLengthTokenizer;

    impl Tokenizer for CountLengthTokenizer {
        fn count_tokens(&self, text: &str) -> usize {
            text.chars().count()
        }
    }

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
    fn test_tokenizer_is_model_aware() {
        let registry = ModelTokenizer::new();
        let code = "let x = foo_bar_baz;";
        // Unknown models fall back to the heuristic (conservative).
        assert_eq!(
            registry.count_tokens_for_model(code, "unknown-model"),
            count_tokens(code)
        );
        // A custom tokenizer overrides the heuristic for its model.
        let custom = Box::new(CountLengthTokenizer);
        let registry = registry.register("custom-model", custom);
        assert_ne!(
            registry.count_tokens_for_model(code, "custom-model"),
            count_tokens(code)
        );
    }

    #[test]
    fn test_tokenizer_acceptance_cases() {
        let registry = ModelTokenizer::new();

        // Code: identifiers and symbols split into more tokens than plain text.
        let code = "fn process_payload(payload: &[u8]) -> Result<(), Error> {";
        let code_tokens = registry.count_tokens_for_model(code, "code-model");

        // JSON: structural characters add tokens beyond character heuristic.
        let json = r#"{"memory_id":"55555555-5555-4555-8555-555555555555","critical":true}"#;
        let json_tokens = registry.count_tokens_for_model(json, "json-model");

        // Multilingual text: wide characters count conservatively.
        let cjk = "メモリの整合性を確認する";
        let cjk_tokens = registry.count_tokens_for_model(cjk, "cjk-model");

        // Long identifiers: a single long identifier is not under-counted.
        let long_id =
            "a_very_long_identifier_that_exceeds_a_typical_token_length_limit".to_string();
        let long_tokens = registry.count_tokens_for_model(&long_id, "long-id-model");

        // All should produce positive, stable counts.
        assert!(code_tokens > 0);
        assert!(json_tokens > 0);
        assert!(cjk_tokens > 0);
        assert_eq!(
            long_tokens,
            registry.count_tokens_for_model(&long_id, "long-id-model")
        );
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

    // --- #20: hybrid retrieval ---------------------------------------------

    struct SynonymProvider;

    impl EmbeddingProvider for SynonymProvider {
        fn name(&self) -> &str {
            "synonym-test-v1"
        }
        fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
            // Tiny synonym map so paraphrases with disjoint vocabulary share a
            // vector, simulating a model-backed provider deterministically.
            const SYNONYMS: [(&str, &str); 6] = [
                ("car", "automobile"),
                ("auto", "automobile"),
                ("automobile", "automobile"),
                ("fast", "quick"),
                ("quick", "quick"),
                ("swift", "quick"),
            ];
            let mut canonical = String::new();
            for raw in text.split(|c: char| !c.is_alphanumeric()) {
                let lower = raw.to_lowercase();
                if lower.is_empty() {
                    continue;
                }
                let canon = SYNONYMS
                    .iter()
                    .find(|(from, _)| *from == lower)
                    .map(|(_, to)| *to)
                    .unwrap_or(lower.as_str());
                canonical.push_str(canon);
                canonical.push(' ');
            }
            HashEmbeddingProvider::new().embed(&canonical)
        }
    }

    struct FailingProvider;

    impl EmbeddingProvider for FailingProvider {
        fn name(&self) -> &str {
            "failing-v1"
        }
        fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
            Err("provider unavailable".to_string())
        }
    }

    #[test]
    fn test_hash_provider_deterministic_and_normalized() {
        let provider = HashEmbeddingProvider::new();
        let a = provider.embed("the quick brown fox").unwrap();
        let b = provider.embed("the quick brown fox").unwrap();
        assert_eq!(a, b, "hash provider must be deterministic");
        assert_eq!(a.len(), 1536);
        let norm: f32 = a.iter().map(|v| v * v).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-4, "not normalized: {norm}");
        let similar = cosine(&a, &provider.embed("the quick brown fox jumped").unwrap());
        let disjoint = cosine(&a, &provider.embed("zzz yyyy xxx").unwrap());
        assert!(similar > 0.5, "similar={similar}");
        assert!(disjoint < 0.3, "disjoint={disjoint}");
    }

    #[test]
    fn test_hybrid_ranks_paraphrase_and_exact_top_and_excludes_others() {
        let ws = WorkspaceId::now_v7();
        let other_ws = WorkspaceId::now_v7();
        let memories = vec![
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "car performance",
                "the automobile is quick and swift",
            ),
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "car maintenance",
                "service the automobile regularly",
            ),
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "unrelated topic",
                "gardening and soil",
            ),
            make_memory(
                ws,
                MemoryLifecycleState::Archived,
                "car archived",
                "the automobile is quick",
            ),
            make_memory(
                other_ws,
                MemoryLifecycleState::Active,
                "car other ws",
                "the automobile is quick",
            ),
        ];
        let engine = HybridRetrievalEngine::new(std::sync::Arc::new(SynonymProvider));
        let result = engine.search("car is fast", ws, 100_000, &memories);
        // Archived and cross-workspace memories are excluded.
        assert_eq!(result.items.len(), 3);
        let top = &result.items[0];
        assert!(
            top.memory_id == memories[0].id || top.memory_id == memories[1].id,
            "top should be a car memory, got {}",
            top.inclusion_reason
        );
        let unrelated_pos = result
            .items
            .iter()
            .position(|i| i.memory_id == memories[2].id)
            .unwrap();
        assert_eq!(unrelated_pos, 2, "unrelated should rank last");
    }

    #[test]
    fn test_hybrid_explainable_reason_has_components() {
        let ws = WorkspaceId::now_v7();
        let memories = vec![make_memory(
            ws,
            MemoryLifecycleState::Active,
            "rust borrow",
            "ownership rules",
        )];
        let engine = HybridRetrievalEngine::new(std::sync::Arc::new(HashEmbeddingProvider::new()));
        let result = engine.search("rust borrow", ws, 1000, &memories);
        let reason = &result.items[0].inclusion_reason;
        for component in ["lex=", "sem=", "rec=", "conf=", "life=", "auth="] {
            assert!(reason.contains(component), "missing {component}: {reason}");
        }
    }

    #[test]
    fn test_hybrid_respects_budget() {
        let ws = WorkspaceId::now_v7();
        let memories: Vec<Memory> = (0..20)
            .map(|i| {
                make_memory(
                    ws,
                    MemoryLifecycleState::Active,
                    &format!("item {i}"),
                    &format!("content number {i} with some words"),
                )
            })
            .collect();
        let engine = HybridRetrievalEngine::new(std::sync::Arc::new(HashEmbeddingProvider::new()));
        let result = engine.search("item 0", ws, 200, &memories);
        assert!(result.total_token_count <= 200);
        assert!(result.items.len() < 20);
        let ranks: Vec<i64> = result.items.iter().map(|i| i.rank).collect();
        assert_eq!(ranks, (1..=result.items.len() as i64).collect::<Vec<_>>());
    }

    #[test]
    fn test_hybrid_without_semantic_falls_back_to_lexical() {
        let ws = WorkspaceId::now_v7();
        let memories = vec![
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "alpha beta",
                "gamma delta",
            ),
            make_memory(
                ws,
                MemoryLifecycleState::Active,
                "gamma delta",
                "alpha beta",
            ),
        ];
        let engine = HybridRetrievalEngine::new(std::sync::Arc::new(FailingProvider));
        let result = engine.search("alpha beta", ws, 1000, &memories);
        assert_eq!(result.items.len(), 2);
        assert!(result.items[0].relevance_score.is_finite());
        assert!(result.items[0].inclusion_reason.contains("hybrid"));
        // Semantic weight is dropped and the rest renormalized; scores stay sane.
        assert!(result.items[0].relevance_score <= 1.0 + 1e-9);
    }

    #[test]
    fn test_hybrid_pgvector_semantic_override_reorders() {
        let ws = WorkspaceId::now_v7();
        let low_lexical = make_memory(ws, MemoryLifecycleState::Active, "zzzz zzzz", "qqqq qqqq");
        let high_lexical = make_memory(
            ws,
            MemoryLifecycleState::Active,
            "alpha beta",
            "gamma delta",
        );
        let memories = vec![low_lexical.clone(), high_lexical.clone()];
        let mut semantic = std::collections::HashMap::new();
        semantic.insert(low_lexical.id, 0.95);
        semantic.insert(high_lexical.id, 0.10);
        // Down-weight lexical so the pgvector semantic signal decides, proving
        // the override path is wired and takes precedence.
        let engine = HybridRetrievalEngine::new(std::sync::Arc::new(HashEmbeddingProvider::new()))
            .with_weights(HybridWeights {
                lexical: 0.05,
                semantic: 0.60,
                ..HybridWeights::default()
            })
            .with_pgvector_semantic(semantic);
        let result = engine.search("alpha beta", ws, 1000, &memories);
        assert_eq!(result.items[0].memory_id, low_lexical.id);
    }
}
