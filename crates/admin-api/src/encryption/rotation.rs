//! Offline KEK re-wrap / retirement job (Phase 3).
//!
//! After rotating the active KEK version (add the new version to the keyring,
//! bump `CONTINUUM_ENC_KEY_VERSION`, restart), existing rows still reference
//! the old version. This job re-wraps each row's DEK under the new active KEK
//! while keeping the data ciphertext and nonce unchanged — the efficient
//! "re-wrap" (as opposed to full re-encryption). Once every row references the
//! new version, the old version can be retired (removed from the keyring).
//!
//! The job is a maintenance operation, run by an operator or a scheduled task.
//! It is fail-closed: any row that cannot be unwrapped (unknown old version,
//! wrong KEK, corrupted envelope) aborts the run so a partial re-wrap cannot
//! leave the database half-rotated.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use base64::{engine::general_purpose, Engine as _};
use uuid::Uuid;

use super::kek::unwrap_dek;
use super::kms::AsyncKekProvider;

/// Per-table re-wrap counts.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct RewrapReport {
    pub from_version: String,
    pub to_version: String,
    pub memories_rewrapped: u64,
    pub memory_versions_rewrapped: u64,
    pub memory_events_rewrapped: u64,
}

impl RewrapReport {
    pub fn total(&self) -> u64 {
        self.memories_rewrapped + self.memory_versions_rewrapped + self.memory_events_rewrapped
    }
}

/// File-keyring async provider: holds the full keyring (old + new) and
/// performs local AES-256-GCM wraps/uns. Useful to run the re-wrap job with
/// the same keyring the app uses (or a `KmsKekProvider` for remote keys).
pub struct FileKeyringAsync {
    key_id: String,
    version: String,
    keys: HashMap<String, Vec<u8>>,
}

impl FileKeyringAsync {
    pub fn new(
        key_id: impl Into<String>,
        active_version: impl Into<String>,
        keys: HashMap<String, Vec<u8>>,
    ) -> Result<Self> {
        let key_id = key_id.into();
        let version = active_version.into();
        if key_id.trim().is_empty() {
            anyhow::bail!("key id must not be empty");
        }
        if version.trim().is_empty() {
            anyhow::bail!("active version must not be empty");
        }
        if !keys.contains_key(&version) {
            anyhow::bail!("active version {version:?} is not in the keyring");
        }
        for (v, k) in &keys {
            if k.len() != 32 {
                anyhow::bail!("KEK version {v:?} must be 32 bytes, got {}", k.len());
            }
        }
        Ok(Self {
            key_id,
            version,
            keys,
        })
    }
}

#[async_trait::async_trait]
impl AsyncKekProvider for FileKeyringAsync {
    fn key_id(&self) -> &str {
        &self.key_id
    }
    fn version(&self) -> &str {
        &self.version
    }
    async fn wrap(&self, dek: &[u8]) -> Result<Vec<u8>> {
        let key = self
            .keys
            .get(&self.version)
            .ok_or_else(|| anyhow!("active KEK version {:?} is missing", self.version))?;
        super::kek::wrap_dek(key, dek)
    }
    async fn unwrap(&self, version: &str, wrapped: &[u8]) -> Result<Vec<u8>> {
        let key = self
            .keys
            .get(version)
            .ok_or_else(|| anyhow!("unknown KEK version {version:?}"))?;
        unwrap_dek(key, wrapped)
    }
}

/// A single encrypted column triple (ciphertext blob, wrapped DEK, KEK version).
struct ColumnTriple {
    // Data ciphertext/nonce blob; retained for envelope completeness and
    // validation. Re-wrap leaves it untouched (only the DEK wrapping changes).
    #[allow(dead_code)]
    ciphertext: String,
    wrapped_key: String,
    kek_version: String,
}

impl ColumnTriple {
    fn parse(ciphertext: &str, wrapped_key: &str, kek_version: &str) -> Result<Self> {
        if ciphertext.is_empty() || wrapped_key.is_empty() || kek_version.is_empty() {
            anyhow::bail!(
                "incomplete encrypted envelope: ciphertext, wrapped key, and version must all be present"
            );
        }
        Ok(Self {
            ciphertext: ciphertext.to_string(),
            wrapped_key: wrapped_key.to_string(),
            kek_version: kek_version.to_string(),
        })
    }

    /// Re-wrap the DEK under the provider's active KEK version, leaving the
    /// data ciphertext/nonce unchanged. Returns the new wrapped-key blob (b64)
    /// and the new version.
    async fn rewrap(&self, provider: &dyn AsyncKekProvider) -> Result<(String, String)> {
        let wrapped = general_purpose::STANDARD
            .decode(&self.wrapped_key)
            .map_err(|e| anyhow!("wrapped key is not valid base64: {e}"))?;
        let dek = provider.unwrap(&self.kek_version, &wrapped).await?;
        if dek.len() != 32 {
            anyhow::bail!("unwrapped DEK is not 32 bytes (got {})", dek.len());
        }
        let new_wrapped = provider.wrap(&dek).await?;
        Ok((
            general_purpose::STANDARD.encode(&new_wrapped),
            provider.version().to_string(),
        ))
    }
}

/// Re-wrap every encrypted row whose KEK version equals `from_version` under
/// the provider's active version. Returns a report with per-table counts.
///
/// The provider must contain both `from_version` (to unwrap) and the new active
/// version (to wrap). The job is transactional per table: if any row fails, the
/// whole table rolls back and the error is returned (fail-closed).
pub async fn rewrap_kek_versions(
    pool: &sqlx::PgPool,
    provider: Arc<dyn AsyncKekProvider>,
    from_version: &str,
) -> Result<RewrapReport> {
    if from_version == provider.version() {
        anyhow::bail!(
            "from_version ({from_version}) equals the active version ({}); nothing to re-wrap",
            provider.version()
        );
    }

    let mut report = RewrapReport {
        from_version: from_version.to_string(),
        to_version: provider.version().to_string(),
        ..Default::default()
    };

    report.memories_rewrapped = rewrap_table(
        pool,
        provider.as_ref(),
        from_version,
        "content_encrypted",
        "content_wrapped_key",
        "content_kek_version",
        "memories",
    )
    .await?;

    report.memory_versions_rewrapped = rewrap_table(
        pool,
        provider.as_ref(),
        from_version,
        "content_encrypted",
        "content_wrapped_key",
        "content_kek_version",
        "memory_versions",
    )
    .await?;

    report.memory_events_rewrapped = rewrap_table(
        pool,
        provider.as_ref(),
        from_version,
        "payload_encrypted",
        "payload_wrapped_key",
        "payload_kek_version",
        "memory_events",
    )
    .await?;

    Ok(report)
}

#[allow(clippy::too_many_arguments)]
async fn rewrap_table(
    pool: &sqlx::PgPool,
    provider: &dyn AsyncKekProvider,
    from_version: &str,
    ciphertext_col: &str,
    wrapped_col: &str,
    version_col: &str,
    table: &str,
) -> Result<u64> {
    // Identifiers are internal constants, not user input.
    let sql = format!(
        "SELECT id, {ciphertext_col}, {wrapped_col}, {version_col} \
         FROM {table} \
         WHERE {version_col} = $1 AND {ciphertext_col} IS NOT NULL",
    );
    let rows: Vec<(Uuid, String, String, String)> =
        sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(from_version)
            .fetch_all(pool)
            .await?;

    // A single transaction per table so a failure rolls back the whole table.
    let mut tx = pool.begin().await?;
    let mut rewrapped = 0u64;
    for (id, ciphertext, wrapped, version) in rows {
        let triple = ColumnTriple::parse(&ciphertext, &wrapped, &version)?;
        let (new_wrapped_b64, new_version) = triple.rewrap(provider).await?;
        let update =
            format!("UPDATE {table} SET {wrapped_col} = $2, {version_col} = $3 WHERE id = $1",);
        sqlx::query(sqlx::AssertSqlSafe(update.clone()))
            .bind(id)
            .bind(&new_wrapped_b64)
            .bind(&new_version)
            .execute(&mut *tx)
            .await?;
        rewrapped += 1;
    }
    tx.commit().await?;
    Ok(rewrapped)
}

/// Build a `KmsKekProvider` from a `KmsClient` and a version map, for wiring
/// into the re-wrap job or the runtime.
pub fn kms_provider(
    key_id: impl Into<String>,
    active_version: impl Into<String>,
    client: Arc<dyn super::kms::KmsClient>,
    versions: HashMap<String, Vec<u8>>,
) -> Result<super::kms::KmsKekProvider> {
    super::kms::KmsKekProvider::new(key_id, active_version, client, versions)
}

/// Convenience: build a `FileKeyringAsync` from an explicit keyring map.
pub fn file_keyring_async(
    key_id: impl Into<String>,
    active_version: impl Into<String>,
    keys: HashMap<String, Vec<u8>>,
) -> Result<FileKeyringAsync> {
    FileKeyringAsync::new(key_id, active_version, keys)
}

/// Build an async file-keyring provider from the environment using the same
/// variables as the sync file provider (`CONTINUUM_ENC_KEY_B64` or
/// `CONTINUUM_ENC_KEY_FILE`, plus `CONTINUUM_ENC_KEY_ID`/`CONTINUUM_ENC_KEY_VERSION`).
/// Returns `Ok(None)` when no KEK source is configured.
pub async fn file_keyring_async_from_env(
    key_id: &str,
    version: &str,
) -> Result<Option<FileKeyringAsync>> {
    let b64 = std::env::var("CONTINUUM_ENC_KEY_B64")
        .ok()
        .filter(|v| !v.trim().is_empty());
    let file = std::env::var("CONTINUUM_ENC_KEY_FILE")
        .ok()
        .filter(|v| !v.trim().is_empty());

    let keys = match (b64, file) {
        (Some(b64), None) => {
            let key = super::kek::decode_key_b64(b64.trim())
                .map_err(|e| anyhow::anyhow!("decoding CONTINUUM_ENC_KEY_B64: {e}"))?;
            let mut m = HashMap::new();
            m.insert(version.to_string(), key);
            m
        }
        (None, Some(path)) => {
            // Read the keyring JSON (or raw/base64 single key) exactly like the
            // sync provider, then build the async wrapper.
            let data = tokio::fs::read(&path)
                .await
                .map_err(|e| anyhow::anyhow!("reading KEK file {path}: {e}"))?;
            super::kek::parse_keyring_bytes(&data, version)?
        }
        (Some(_), Some(_)) => {
            anyhow::bail!("set only one of CONTINUUM_ENC_KEY_B64 or CONTINUUM_ENC_KEY_FILE")
        }
        (None, None) => return Ok(None),
    };
    Ok(Some(FileKeyringAsync::new(key_id, version, keys)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn keyring(keys: &[(&str, &[u8; 32])], _active: &str) -> HashMap<String, Vec<u8>> {
        keys.iter()
            .map(|(v, k)| (v.to_string(), k.to_vec()))
            .collect()
    }

    #[tokio::test]
    async fn file_keyring_async_wrap_unwrap_round_trip() {
        let keys = keyring(&[("v1", &[0x11u8; 32]), ("v2", &[0x22u8; 32])], "v2");
        let p = FileKeyringAsync::new("k", "v2", keys).expect("provider");
        assert_eq!(p.version(), "v2");
        let dek = [0x5Au8; 32];
        let w = p.wrap(&dek).await.expect("wrap");
        let d = p.unwrap("v2", &w).await.expect("unwrap");
        assert_eq!(d, dek);
        // old version still usable for unwrapping old envelopes
        let v1 = FileKeyringAsync::new(
            "k",
            "v1",
            keyring(&[("v1", &[0x11u8; 32]), ("v2", &[0x22u8; 32])], "v1"),
        )
        .expect("v1 provider");
        let w1 = v1.wrap(&dek).await.expect("wrap v1");
        let d1 = p.unwrap("v1", &w1).await.expect("unwrap v1");
        assert_eq!(d1, dek);
    }

    #[tokio::test]
    async fn file_keyring_async_rejects_missing_active() {
        assert!(
            FileKeyringAsync::new("k", "v9", keyring(&[("v1", &[0x11u8; 32])], "v1"),).is_err()
        );
    }

    #[tokio::test]
    async fn rewrap_report_total_sums() {
        let r = RewrapReport {
            from_version: "v1".into(),
            to_version: "v2".into(),
            memories_rewrapped: 1,
            memory_versions_rewrapped: 2,
            memory_events_rewrapped: 3,
        };
        assert_eq!(r.total(), 6);
    }

    #[tokio::test]
    async fn rewrap_requires_version_change() {
        let pool = test_pool().await;
        if pool.is_none() {
            return;
        }
        let p = FileKeyringAsync::new("k", "v1", keyring(&[("v1", &[0x11u8; 32])], "v1"))
            .expect("provider");
        let err = rewrap_kek_versions(pool.as_ref().unwrap(), Arc::new(p), "v1")
            .await
            .err();
        assert!(err.is_some(), "re-wrap to the active version must error");
    }

    async fn test_pool() -> Option<sqlx::PgPool> {
        let url = std::env::var("CONTINUUM_TEST_DATABASE_URL").ok()?;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .ok()?;
        Some(pool)
    }
}
