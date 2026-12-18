use continuum_memory::MemoryEvent;

pub struct NormalizedInput {
    pub event_type: String,
    pub payload: String,
}

pub trait Normalizer {
    fn normalize(&self, raw: &str) -> NormalizedInput;
}

pub struct SimpleNormalizer;

impl Normalizer for SimpleNormalizer {
    fn normalize(&self, raw: &str) -> NormalizedInput {
        NormalizedInput {
            event_type: "observation".to_string(),
            payload: raw.to_string(),
        }
    }
}

pub struct MemoryCandidate {
    pub memory_type: String,
    pub title: String,
    pub content: String,
}

pub trait Extractor {
    fn extract(&self, event: &MemoryEvent) -> Vec<MemoryCandidate>;
}

pub struct SimpleExtractor;

impl Extractor for SimpleExtractor {
    fn extract(&self, event: &MemoryEvent) -> Vec<MemoryCandidate> {
        vec![MemoryCandidate {
            memory_type: "fact".to_string(),
            title: event.event_type.clone(),
            content: event.payload.clone(),
        }]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use continuum_core::{EventId, WorkspaceId};
    use continuum_memory::MemoryEvent;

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

    #[test]
    fn test_simple_normalizer() {
        let n = SimpleNormalizer;
        let out = n.normalize("hello world");
        assert_eq!(out.event_type, "observation");
        assert_eq!(out.payload, "hello world");
    }

    #[test]
    fn test_simple_extractor() {
        let e = SimpleExtractor;
        let event = make_event();
        let candidates = e.extract(&event);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].memory_type, "fact");
        assert_eq!(candidates[0].title, "observation");
        assert_eq!(candidates[0].content, "test payload");
    }
}
