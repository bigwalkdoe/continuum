//! Encryption configuration, read from environment.
//!
//! All variables are opt-in: when `CONTINUUM_ENCRYPTION_ENABLED` is not set to
//! a truthy value, `from_env` returns `None` and no encryption behavior is
//! activated.

use anyhow::{anyhow, Result};
use std::sync::Arc;

use super::kek::KekProvider;

/// How the KEK is obtained.
#[derive(Clone, Debug)]
pub enum ProviderKind {
    /// Read the KEK from a file (`CONTINUUM_ENC_KEY_FILE`) or base64 env var
    /// (`CONTINUUM_ENC_KEY_B64`).
    File,
}

/// Fully resolved encryption configuration.
#[derive(Clone, Debug)]
pub struct EncryptionConfig {
    /// Whether envelope encryption is active.
    pub enabled: bool,
    /// KEK provider to use.
    pub provider: ProviderConfig,
}

/// KEK provider configuration.
#[derive(Clone, Debug)]
pub struct ProviderConfig {
    pub kind: ProviderKind,
    /// Logical key identifier (stored with each envelope for rotation lookup).
    pub key_id: String,
    /// Key version (rotated independently of `key_id`).
    pub version: String,
}

impl EncryptionConfig {
    /// Read configuration from environment. Returns `None` when encryption is
    /// disabled (`CONTINUUM_ENCRYPTION_ENABLED` is not `1`/`true`/`yes`).
    pub fn from_env() -> Option<Result<Self>> {
        let enabled = std::env::var("CONTINUUM_ENCRYPTION_ENABLED")
            .ok()
            .as_deref()
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
        if !enabled {
            return None;
        }

        let key_provider =
            std::env::var("CONTINUUM_ENC_KEY_PROVIDER").unwrap_or_else(|_| "file".to_string());

        let kind = match key_provider.as_str() {
            "file" => ProviderKind::File,
            other => {
                return Some(Err(anyhow!(
                    "unknown CONTINUUM_ENC_KEY_PROVIDER {other:?}; expected 'file'"
                )));
            }
        };

        let key_id = std::env::var("CONTINUUM_ENC_KEY_ID")
            .unwrap_or_else(|_| "continuum-enc-key".to_string());
        let version =
            std::env::var("CONTINUUM_ENC_KEY_VERSION").unwrap_or_else(|_| "v1".to_string());

        Some(Ok(Self {
            enabled: true,
            provider: ProviderConfig {
                kind,
                key_id,
                version,
            },
        }))
    }

    /// Build a `FileKekProvider` from this config, validating the key source.
    pub fn build_provider(&self) -> Result<Arc<dyn KekProvider>> {
        match &self.provider.kind {
            ProviderKind::File => {
                let provider = super::kek::FileKekProvider::from_env(
                    &self.provider.key_id,
                    &self.provider.version,
                )?
                .ok_or_else(|| anyhow!("CONTINUUM_ENCRYPTION_ENABLED but no KEK source set"))?;
                Ok(Arc::new(provider))
            }
        }
    }
}
