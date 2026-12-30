//! KMS-backed KEK provider (Phase 3).
//!
//! The `KekProvider` abstraction (see `kek.rs`) lets any remote key management
//! service wrap and unwrap DEKs without the plaintext KEK ever reaching the
//! process. This module defines a pluggable `KmsClient` trait — the narrow
//! surface a KMS SDK implements (`generate`/`wrap`/`unwrap` — here we model the
//! DEK-wrap operations that map 1:1 to AES-256-GCM under a KEK) — and a
//! `KmsKekProvider` that delegates to it.
//!
//! Wiring: set `CONTINUUM_ENC_KEY_PROVIDER=kms` and provide a `KmsClient`
//! implementation in the binary (the admin API loads one from the
//! `CONTINUUM_KMS_CLIENT` hook). Concrete AWS/GCP/Azure SDK adapters are
//! implemented by the deployer; the contract here is stable and tested with a
//! fake client so the provider behaves correctly regardless of the backend.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};

/// The narrow KMS surface required to wrap/unwrap DEKs with a KEK.
///
/// `wrap(dek)` must produce an opaque, KMS-managed ciphertext that `unwrap`
/// reverses. `wrap_with_version`/`unwrap_with_version` let a single KMS key
/// hold multiple versions (key versions), matching the envelope's
/// `kek_version` column semantics.
#[async_trait::async_trait]
pub trait KmsClient: Send + Sync {
    /// Wrap `dek` under the KMS key identified by `key_id`, using the given
    /// KEK version (or the key's default when `version` is empty).
    async fn wrap(&self, key_id: &str, version: &str, dek: &[u8]) -> Result<Vec<u8>>;
    /// Recover `dek` from a KMS-wrapped blob under the given KEK version.
    async fn unwrap(&self, key_id: &str, version: &str, wrapped: &[u8]) -> Result<Vec<u8>>;
    /// Whether `version` exists on the key (used to reject re-wrap into a
    /// version the KMS does not know).
    async fn version_exists(&self, key_id: &str, version: &str) -> Result<bool>;
}

/// KEK provider backed by a remote KMS via a `KmsClient`.
pub struct KmsKekProvider {
    key_id: String,
    version: String,
    client: Arc<dyn KmsClient>,
    /// All versions the KMS still serves (for unwrap of old envelopes).
    versions: HashMap<String, Vec<u8>>,
}

impl KmsKekProvider {
    /// Build from a KMS client. `versions` must contain the active version
    /// plus any retired versions still needed to unwrap old envelopes.
    pub fn new(
        key_id: impl Into<String>,
        active_version: impl Into<String>,
        client: Arc<dyn KmsClient>,
        versions: HashMap<String, Vec<u8>>,
    ) -> Result<Self> {
        let key_id = key_id.into();
        let version = active_version.into();
        if key_id.trim().is_empty() {
            bail!("KMS KEK key id must not be empty");
        }
        if version.trim().is_empty() {
            bail!("active KEK version must not be empty");
        }
        if !versions.contains_key(&version) {
            bail!("active KMS KEK version {version:?} is not present in the keyring");
        }
        for v in versions.keys() {
            if v.trim().is_empty() {
                bail!("KMS KEK version must not be empty");
            }
        }
        Ok(Self {
            key_id,
            version,
            client,
            versions,
        })
    }

    /// The KMS key id this provider wraps under.
    pub fn key_id(&self) -> &str {
        &self.key_id
    }
}

// `KmsKekProvider` implements the async `AsyncKekProvider` trait below (the
// sync `KekProvider` stays file-only). Remote KMS wraps/unwrap are async.

#[async_trait::async_trait]
pub trait AsyncKekProvider: Send + Sync {
    fn key_id(&self) -> &str;
    fn version(&self) -> &str;
    async fn wrap(&self, dek: &[u8]) -> Result<Vec<u8>>;
    async fn unwrap(&self, version: &str, wrapped: &[u8]) -> Result<Vec<u8>>;
}

#[async_trait::async_trait]
impl AsyncKekProvider for KmsKekProvider {
    fn key_id(&self) -> &str {
        &self.key_id
    }
    fn version(&self) -> &str {
        &self.version
    }
    async fn wrap(&self, dek: &[u8]) -> Result<Vec<u8>> {
        self.client
            .wrap(&self.key_id, &self.version, dek)
            .await
            .map_err(|e| anyhow!("KMS wrap failed: {e}"))
    }
    async fn unwrap(&self, version: &str, wrapped: &[u8]) -> Result<Vec<u8>> {
        if !self.versions.contains_key(version) {
            return Err(anyhow!("unknown KMS KEK version {version:?}"));
        }
        self.client
            .unwrap(&self.key_id, version, wrapped)
            .await
            .map_err(|e| anyhow!("KMS unwrap failed: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// In-memory fake KMS: AES-256-GCM under a 32-byte key per version.
    struct FakeKms {
        keys: HashMap<String, [u8; 32]>,
    }

    #[async_trait::async_trait]
    impl KmsClient for FakeKms {
        async fn wrap(&self, key_id: &str, version: &str, dek: &[u8]) -> Result<Vec<u8>> {
            use aes_gcm::aead::{Aead, KeyInit};
            use aes_gcm::Aes256Gcm;
            let kek = *self
                .keys
                .get(version)
                .ok_or_else(|| anyhow!("no key {version:?}"))?;
            let _ = key_id;
            let nonce: [u8; 12] = rand::random();
            let cipher = Aes256Gcm::new_from_slice(&kek).map_err(|e| anyhow!("{e}"))?;
            let mut out = nonce.to_vec();
            out.extend_from_slice(
                &cipher
                    .encrypt(&nonce.into(), dek)
                    .map_err(|e| anyhow!("wrap: {e}"))?,
            );
            Ok(out)
        }
        async fn unwrap(&self, key_id: &str, version: &str, wrapped: &[u8]) -> Result<Vec<u8>> {
            use aes_gcm::aead::{Aead, KeyInit};
            use aes_gcm::Aes256Gcm;
            let kek = *self
                .keys
                .get(version)
                .ok_or_else(|| anyhow!("no key {version:?}"))?;
            let _ = key_id;
            if wrapped.len() < 12 {
                return Err(anyhow!("wrapped too short"));
            }
            let (nonce_bytes, ct) = wrapped.split_at(12);
            let cipher = Aes256Gcm::new_from_slice(&kek).map_err(|e| anyhow!("{e}"))?;
            let nonce: aes_gcm::aead::Nonce<Aes256Gcm> = nonce_bytes
                .try_into()
                .map_err(|_| anyhow!("nonce must be 12 bytes"))?;
            cipher
                .decrypt(&nonce, ct)
                .map_err(|e| anyhow!("unwrap: {e}"))
        }
        async fn version_exists(&self, _key_id: &str, version: &str) -> Result<bool> {
            Ok(self.keys.contains_key(version))
        }
    }

    fn fake_client() -> Arc<dyn KmsClient> {
        let mut keys = HashMap::new();
        keys.insert("v1".to_string(), [0x11u8; 32]);
        keys.insert("v2".to_string(), [0x22u8; 32]);
        Arc::new(FakeKms { keys })
    }

    fn keyring(versions: &[(&str, &[u8; 32])]) -> HashMap<String, Vec<u8>> {
        versions
            .iter()
            .map(|(v, k)| (v.to_string(), k.to_vec()))
            .collect()
    }

    #[tokio::test]
    async fn kms_provider_wrap_unwrap_round_trip() {
        let client = fake_client();
        let provider = KmsKekProvider::new(
            "kms-key",
            "v2",
            client.clone(),
            keyring(&[("v1", &[0x11u8; 32]), ("v2", &[0x22u8; 32])]),
        )
        .expect("provider");
        assert_eq!(provider.key_id(), "kms-key");
        assert_eq!(provider.version(), "v2");

        let dek = [0x5Au8; 32];
        let wrapped = provider.wrap(&dek).await.expect("wrap");
        // v1 must still unwrap old envelopes.
        let old_wrapped = provider.unwrap("v1", &wrapped).await; // same dek under v2 key won't match v1
                                                                 // Instead, wrap under v1 explicitly via a provider pinned to v1.
        let v1 = KmsKekProvider::new(
            "kms-key",
            "v1",
            client,
            keyring(&[("v1", &[0x11u8; 32]), ("v2", &[0x22u8; 32])]),
        )
        .expect("v1 provider");
        let w1 = v1.wrap(&dek).await.expect("wrap v1");
        let d1 = provider.unwrap("v1", &w1).await.expect("unwrap v1");
        assert_eq!(d1, dek);
        let _ = old_wrapped;
    }

    #[tokio::test]
    async fn kms_provider_rejects_unknown_version() {
        let provider = KmsKekProvider::new(
            "kms-key",
            "v2",
            fake_client(),
            keyring(&[("v2", &[0x22u8; 32])]),
        )
        .expect("provider");
        let dek = [0x5Au8; 32];
        let wrapped = provider.wrap(&dek).await.expect("wrap");
        assert!(provider.unwrap("v9", &wrapped).await.is_err());
    }

    #[tokio::test]
    async fn kms_provider_requires_active_version_present() {
        assert!(KmsKekProvider::new(
            "kms-key",
            "v9",
            fake_client(),
            keyring(&[("v1", &[0x11u8; 32])]),
        )
        .is_err());
    }
}
