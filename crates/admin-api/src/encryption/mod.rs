//! Encryption scaffolding for Continuum production readiness (Phase 2).
//!
//! Provides a KEK provider abstraction, a file-based provider, and envelope
//! encryption (AES-256-GCM data key + KEK-wrapped DEK). Everything is opt-in
//! at runtime via `CONTINUUM_ENCRYPTION_ENABLED`; when disabled the module is
//! compiled but no behavior changes.

mod config;
mod envelope;
mod kek;

pub use config::{EncryptionConfig, ProviderConfig};
pub use envelope::{open_with, Envelope, EnvelopePacket};
#[cfg(test)]
pub use kek::MemoryKekProvider;
pub use kek::{FileKekProvider, KekProvider};
