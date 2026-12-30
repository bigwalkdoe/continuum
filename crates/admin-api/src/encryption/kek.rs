//! Key encryption key (KEK) providers.
//!
//! A KEK wraps/unwraps data encryption keys (DEKs) for envelope encryption.
//! The plaintext KEK never reaches PostgreSQL; only wrapped DEKs are stored.

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use aes_gcm::Aes256Gcm;
use aes_gcm::{aead::Aead, KeyInit};
use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;

/// Concrete nonce size for AES-256-GCM (96-bit), derived from the cipher.
type AesNonce = aes_gcm::aead::Nonce<Aes256Gcm>;

/// A key encryption key that can wrap and unwrap data encryption keys.
///
/// Implementations hold the active KEK material (or a reference to a remote
/// KMS key) and any retired versions still needed to unwrap existing DEKs.
/// `wrap(dek)` uses the active version; `unwrap(version, wrapped)` selects the
/// version recorded with the envelope.
pub trait KekProvider: Send + Sync {
    /// Logical key identifier (e.g. `continuum-enc-key`).
    fn key_id(&self) -> &str;
    /// Active key version; new wraps use this version.
    fn version(&self) -> &str;
    /// Encrypt `dek` under the active KEK version. Returns wrapped key bytes.
    fn wrap(&self, dek: &[u8]) -> Result<Vec<u8>>;
    /// Decrypt `wrapped` using the named KEK version, recovering the DEK.
    fn unwrap(&self, version: &str, wrapped: &[u8]) -> Result<Vec<u8>>;
}

/// File-based KEK provider (alpha default).
///
/// Reads the active 256-bit KEK from `CONTINUUM_ENC_KEY_FILE` (path to a file
/// containing raw 32 bytes, a base64-encoded 32-byte key, or a JSON keyring) or
/// `CONTINUUM_ENC_KEY_B64` (base64-encoded 32-byte key). The file must not be
/// accessible by group/other (`chmod 600`); the provider fails closed
/// otherwise.
///
/// A JSON keyring file enables rotation without re-encrypting data:
/// `{"keys": {"v1": "<base64 32-byte key>", "v2": "<base64 32-byte key>"}}`.
/// The active version comes from `CONTINUUM_ENC_KEY_VERSION`; all listed
/// versions remain available to unwrap existing envelopes.
pub struct FileKekProvider {
    key_id: String,
    version: String,
    keys: HashMap<String, Vec<u8>>,
}

#[derive(Debug, Deserialize)]
struct KeyRingFile {
    keys: HashMap<String, String>,
}

impl FileKekProvider {
    /// Build from environment. Returns `Ok(None)` when no KEK source is
    /// configured.
    pub fn from_env(key_id: &str, version: &str) -> Result<Option<Self>> {
        let b64 = std::env::var("CONTINUUM_ENC_KEY_B64")
            .ok()
            .filter(|v| !v.trim().is_empty());
        let file = std::env::var("CONTINUUM_ENC_KEY_FILE")
            .ok()
            .filter(|v| !v.trim().is_empty());

        match (b64, file) {
            (Some(b64), None) => {
                let key = decode_key_b64(b64.trim()).context("decoding CONTINUUM_ENC_KEY_B64")?;
                let mut keys = HashMap::new();
                keys.insert(version.to_string(), key);
                Self::from_keys(key_id, version, keys).map(Some)
            }
            (None, Some(path)) => {
                let provider = Self::from_file(key_id, version, Path::new(&path))
                    .with_context(|| format!("loading KEK file {path}"))?;
                Ok(Some(provider))
            }
            (None, None) => Ok(None),
            (Some(_), Some(_)) => {
                bail!("set only one of CONTINUUM_ENC_KEY_B64 or CONTINUUM_ENC_KEY_FILE")
            }
        }
    }

    fn from_file(key_id: &str, active_version: &str, path: &Path) -> Result<Self> {
        // Validate permissions before reading key material: reject any
        // group/other access (read, write, or execute) so a key file must be
        // mode 600 (or stricter) for the service user.
        let mode = std::fs::metadata(path)
            .with_context(|| "reading KEK file metadata")?
            .permissions()
            .mode();
        if (mode & 0o077) != 0 {
            bail!(
                "KEK file is accessible by group/others (mode {:o}); chmod 600 it",
                mode & 0o777
            );
        }

        let data = std::fs::read(path).with_context(|| "reading KEK file")?;
        Self::from_file_bytes(key_id, active_version, &data)
    }

    fn from_file_bytes(key_id: &str, active_version: &str, data: &[u8]) -> Result<Self> {
        // Raw 32-byte key material.
        if data.len() == 32 {
            let mut keys = HashMap::new();
            keys.insert(active_version.to_string(), data.to_vec());
            return Self::from_keys(key_id, active_version, keys);
        }

        let text = std::str::from_utf8(data).context("KEK file is not valid UTF-8")?;
        let trimmed = text.trim();
        if trimmed.starts_with('{') {
            let ring: KeyRingFile =
                serde_json::from_str(trimmed).context("parsing JSON KEK keyring")?;
            let mut keys = HashMap::new();
            for (version, encoded) in ring.keys {
                let key = decode_key_b64(encoded.trim())
                    .with_context(|| format!("decoding key version {version:?}"))?;
                keys.insert(version, key);
            }
            return Self::from_keys(key_id, active_version, keys);
        }

        let key = decode_key_b64(trimmed).context("decoding base64 KEK file")?;
        let mut keys = HashMap::new();
        keys.insert(active_version.to_string(), key);
        Self::from_keys(key_id, active_version, keys)
    }

    /// Build a provider directly from versioned key material. Useful for
    /// rotation-aware callers and tests; each key must be 32 bytes and
    /// `active_version` must be present.
    pub fn from_keys(
        key_id: &str,
        active_version: &str,
        keys: HashMap<String, Vec<u8>>,
    ) -> Result<Self> {
        if key_id.trim().is_empty() {
            bail!("KEK key id must not be empty");
        }
        if active_version.trim().is_empty() {
            bail!("active KEK version must not be empty");
        }
        if keys.is_empty() {
            bail!("KEK keyring has no versions");
        }
        for (version, key) in &keys {
            if key.len() != 32 {
                bail!(
                    "KEK version {version:?} must be exactly 32 bytes (AES-256), got {}",
                    key.len()
                );
            }
        }
        if !keys.contains_key(active_version) {
            bail!("active KEK version {active_version:?} is not present in the keyring");
        }
        Ok(Self {
            key_id: key_id.to_string(),
            version: active_version.to_string(),
            keys,
        })
    }
}

impl KekProvider for FileKekProvider {
    fn key_id(&self) -> &str {
        &self.key_id
    }

    fn version(&self) -> &str {
        &self.version
    }

    fn wrap(&self, dek: &[u8]) -> Result<Vec<u8>> {
        let key = self
            .keys
            .get(&self.version)
            .ok_or_else(|| anyhow!("active KEK version {:?} is missing", self.version))?;
        wrap_dek(key, dek)
    }

    fn unwrap(&self, version: &str, wrapped: &[u8]) -> Result<Vec<u8>> {
        let key = self
            .keys
            .get(version)
            .ok_or_else(|| anyhow!("unknown KEK version {version:?}"))?;
        unwrap_dek(key, wrapped)
    }
}

/// In-memory KEK provider (tests only — key lives in process memory).
#[cfg(test)]
pub struct MemoryKekProvider {
    key_id: String,
    version: String,
    key: Vec<u8>,
}

#[cfg(test)]
impl MemoryKekProvider {
    pub fn new_for_test(key_id: &str, version: &str, key: &[u8]) -> Self {
        Self {
            key_id: key_id.to_string(),
            version: version.to_string(),
            key: key.to_vec(),
        }
    }
}

#[cfg(test)]
impl KekProvider for MemoryKekProvider {
    fn key_id(&self) -> &str {
        &self.key_id
    }

    fn version(&self) -> &str {
        &self.version
    }

    fn wrap(&self, dek: &[u8]) -> Result<Vec<u8>> {
        wrap_dek(&self.key, dek)
    }

    fn unwrap(&self, version: &str, wrapped: &[u8]) -> Result<Vec<u8>> {
        if version != self.version {
            bail!("unknown KEK version {version:?}");
        }
        unwrap_dek(&self.key, wrapped)
    }
}

/// Encrypt a 32-byte DEK under the KEK using AES-256-GCM.
pub(crate) fn wrap_dek(kek: &[u8], dek: &[u8]) -> Result<Vec<u8>> {
    let cipher =
        aes_gcm::Aes256Gcm::new_from_slice(kek).map_err(|e| anyhow!("invalid KEK: {e}"))?;
    let nonce = new_nonce();
    let ciphertext = cipher
        .encrypt(&nonce, dek)
        .map_err(|e| anyhow!("wrap failed: {e}"))?;
    let mut out = nonce.to_vec();
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Recover a DEK wrapped under the KEK.
pub(crate) fn unwrap_dek(kek: &[u8], wrapped: &[u8]) -> Result<Vec<u8>> {
    if wrapped.len() < 12 {
        return Err(anyhow!("wrapped DEK too short"));
    }
    let (nonce_bytes, ciphertext) = wrapped.split_at(12);
    let nonce = nonce_from_bytes(nonce_bytes)?;
    let cipher =
        aes_gcm::Aes256Gcm::new_from_slice(kek).map_err(|e| anyhow!("invalid KEK: {e}"))?;
    cipher
        .decrypt(&nonce, ciphertext)
        .map_err(|e| anyhow!("unwrap failed: {e}"))
}

/// Fresh 96-bit nonce for AES-GCM.
fn new_nonce() -> AesNonce {
    let mut n = [0u8; 12];
    getrandom::getrandom(&mut n).expect("getrandom failed");
    n.into()
}

/// Convert a 12-byte slice into a nonce.
fn nonce_from_bytes(bytes: &[u8]) -> Result<AesNonce> {
    let arr: [u8; 12] = bytes
        .try_into()
        .map_err(|_| anyhow!("nonce must be 12 bytes"))?;
    Ok(arr.into())
}

pub(crate) fn decode_key_b64(input: &str) -> Result<Vec<u8>> {
    use base64::{engine::general_purpose, Engine as _};
    general_purpose::STANDARD
        .decode(input)
        .map_err(|e| anyhow!("invalid base64: {e}"))
}

/// Parse a KEK file's raw bytes into a versioned keyring keyed by `active_version`
/// (or explicit versions from a JSON keyring). Used by the async re-wrap job's
/// file provider so it reads the same formats as the sync provider.
pub(crate) fn parse_keyring_bytes(
    data: &[u8],
    active_version: &str,
) -> Result<HashMap<String, Vec<u8>>> {
    // Raw 32-byte key material.
    if data.len() == 32 {
        let mut keys = HashMap::new();
        keys.insert(active_version.to_string(), data.to_vec());
        return Ok(keys);
    }

    let text = std::str::from_utf8(data).context("KEK file is not valid UTF-8")?;
    let trimmed = text.trim();
    if trimmed.starts_with('{') {
        let ring: KeyRingFile =
            serde_json::from_str(trimmed).context("parsing JSON KEK keyring")?;
        let mut keys = HashMap::new();
        for (version, encoded) in ring.keys {
            let key = decode_key_b64(encoded.trim())
                .with_context(|| format!("decoding key version {version:?}"))?;
            keys.insert(version, key);
        }
        return Ok(keys);
    }

    let key = decode_key_b64(trimmed).context("decoding base64 KEK file")?;
    let mut keys = HashMap::new();
    keys.insert(active_version.to_string(), key);
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::Envelope;
    use std::sync::Arc;

    fn keyring(keys: &[(&str, [u8; 32])], active: &str) -> FileKekProvider {
        let map = keys
            .iter()
            .map(|(version, key)| (version.to_string(), key.to_vec()))
            .collect();
        FileKekProvider::from_keys("test-key", active, map).expect("keyring")
    }

    #[test]
    fn file_provider_wrap_unwrap_round_trip() {
        let kek = [0x42u8; 32];
        let provider = MemoryKekProvider::new_for_test("test-key", "v1", &kek);
        let dek = [0x07u8; 32];
        let wrapped = provider.wrap(&dek).expect("wrap");
        let unwrapped = provider.unwrap("v1", &wrapped).expect("unwrap");
        assert_eq!(unwrapped, dek);
        // wrapped must differ from raw DEK (it is encrypted).
        assert_ne!(wrapped, dek);
    }

    #[test]
    fn unwrap_tampered_ciphertext_fails() {
        let kek = [0x42u8; 32];
        let provider = MemoryKekProvider::new_for_test("test-key", "v1", &kek);
        let wrapped = provider.wrap(&[0x07u8; 32]).expect("wrap");
        let mut tampered = wrapped.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0xff;
        assert!(provider.unwrap("v1", &tampered).is_err());
    }

    #[test]
    fn wrong_kek_fails_to_unwrap() {
        let provider_a = MemoryKekProvider::new_for_test("a", "v1", &[0x11u8; 32]);
        let provider_b = MemoryKekProvider::new_for_test("b", "v1", &[0x22u8; 32]);
        let wrapped = provider_a.wrap(&[0x07u8; 32]).expect("wrap");
        assert!(provider_b.unwrap("v1", &wrapped).is_err());
    }

    #[test]
    fn unknown_version_fails_to_unwrap() {
        let provider = MemoryKekProvider::new_for_test("a", "v1", &[0x11u8; 32]);
        let wrapped = provider.wrap(&[0x07u8; 32]).expect("wrap");
        assert!(provider.unwrap("v2", &wrapped).is_err());
    }

    #[test]
    fn keyring_rotation_decrypts_old_and_writes_new_version() {
        let old_key = [0x11u8; 32];
        let new_key = [0x22u8; 32];

        let before = Arc::new(keyring(&[("v1", old_key)], "v1"));
        let old_packet = Envelope::new(before.clone())
            .encrypt(b"written under v1")
            .expect("encrypt v1");
        assert_eq!(old_packet.kek_version, "v1");

        // Rotate: v2 becomes active, v1 remains in the keyring for old rows.
        let rotated = Arc::new(keyring(&[("v1", old_key), ("v2", new_key)], "v2"));
        let rotated_env = Envelope::new(rotated.clone());
        let old_plaintext = rotated_env.decrypt(&old_packet).expect("decrypt old");
        assert_eq!(old_plaintext, b"written under v1");

        let new_packet = rotated_env
            .encrypt(b"written under v2")
            .expect("encrypt v2");
        assert_eq!(new_packet.kek_version, "v2");
        assert_eq!(
            rotated_env.decrypt(&new_packet).expect("decrypt new"),
            b"written under v2"
        );
        // The new ciphertext is not decryptable with only the retired key.
        assert!(Envelope::new(before).decrypt(&new_packet).is_err());
    }

    #[test]
    fn json_keyring_file_parses_multiple_versions() {
        use base64::{engine::general_purpose, Engine as _};
        let k1 = general_purpose::STANDARD.encode([0x11u8; 32]);
        let k2 = general_purpose::STANDARD.encode([0x22u8; 32]);
        let json = format!(r#"{{"keys": {{"v1": "{k1}", "v2": "{k2}"}}}}"#);
        let provider = FileKekProvider::from_file_bytes("test-key", "v2", json.as_bytes())
            .expect("parse keyring");
        assert_eq!(provider.version(), "v2");
        let wrapped = provider.wrap(&[0x07u8; 32]).expect("wrap");
        assert_eq!(
            provider.unwrap("v2", &wrapped).expect("unwrap v2"),
            [0x07u8; 32]
        );
        assert!(provider.unwrap("v3", &wrapped).is_err());
    }

    #[test]
    fn keyring_missing_active_version_is_rejected() {
        let map = HashMap::from([("v1".to_string(), vec![0x11u8; 32])]);
        assert!(FileKekProvider::from_keys("test", "v2", map).is_err());
        assert!(FileKekProvider::from_keys(
            "",
            "v1",
            HashMap::from([("v1".to_string(), vec![0x11u8; 32])])
        )
        .is_err());
        assert!(FileKekProvider::from_keys(
            "test",
            "",
            HashMap::from([("".to_string(), vec![0x11u8; 32])])
        )
        .is_err());
    }

    #[test]
    fn key_file_permissions_are_enforced_before_read() {
        use base64::Engine as _;
        use std::os::unix::fs::PermissionsExt;
        use std::time::{SystemTime, UNIX_EPOCH};

        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("continuum-kek-test-{unique}.b64"));
        let encoded = base64::engine::general_purpose::STANDARD.encode([0x42u8; 32]);
        std::fs::write(&path, encoded.as_bytes()).unwrap();

        // Group/other-readable files fail closed.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = FileKekProvider::from_file("test-key", "v1", &path)
            .err()
            .expect("mode 644 must be rejected");
        assert!(err.to_string().contains("chmod 600"), "unexpected: {err}");

        // Mode 600 succeeds.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let provider = FileKekProvider::from_file("test-key", "v1", &path).expect("mode 600");
        assert_eq!(provider.version(), "v1");
        assert_eq!(
            provider
                .unwrap("v1", &provider.wrap(&[0x07u8; 32]).unwrap())
                .unwrap(),
            [0x07u8; 32]
        );
        std::fs::remove_file(&path).ok();
    }
}
