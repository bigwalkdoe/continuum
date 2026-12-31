//! Encryption configuration, read from environment.
//!
//! All variables are opt-in: when `CONTINUUM_ENCRYPTION_ENABLED` is not set to
//! a truthy value, `from_env` returns `None` and no encryption behavior is
//! activated.

use anyhow::{anyhow, Result};
use std::sync::Arc;

use super::kek::KekProvider;
use super::AsyncKekProvider;

/// How the KEK is obtained.
#[derive(Clone, Debug)]
pub enum ProviderKind {
    /// Read the KEK from a file (`CONTINUUM_ENC_KEY_FILE`) or base64 env var
    /// (`CONTINUUM_ENC_KEY_B64`).
    File,
    /// Remote KMS via a `KmsClient` (async; used by the re-wrap job and
    /// future async runtime paths).
    Kms,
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
            "kms" => ProviderKind::Kms,
            other => {
                return Some(Err(anyhow!(
                    "unknown CONTINUUM_ENC_KEY_PROVIDER {other:?}; expected 'file' or 'kms'"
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
            ProviderKind::Kms => anyhow::bail!(
                "KMS provider needs a KmsClient; call build_kms_provider(client) instead"
            ),
        }
    }

    /// Build an async KMS-backed provider from a `KmsClient` (the narrow
    /// trait a KMS SDK implements) and the full KEK keyring (all versions the
    /// KMS still serves, including retired ones needed to unwrap old
    /// envelopes). Used by the re-wrap job and future async runtime paths; the
    /// sync runtime path remains file-based.
    pub fn build_kms_provider(
        &self,
        client: Arc<dyn super::kms::KmsClient>,
        versions: std::collections::HashMap<String, Vec<u8>>,
    ) -> Result<Arc<dyn AsyncKekProvider>> {
        match &self.provider.kind {
            ProviderKind::Kms => {
                let provider = super::kms_provider(
                    &self.provider.key_id,
                    &self.provider.version,
                    client,
                    versions,
                )
                .map_err(|e| anyhow!("building KMS KEK provider: {e}"))?;
                Ok(Arc::new(provider))
            }
            ProviderKind::File => anyhow::bail!("build_kms_provider requires a KMS provider"),
        }
    }
}
