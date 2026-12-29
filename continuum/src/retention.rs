//! Retention background task.
//!
//! Periodically evicts expired memories (those whose `valid_until` has passed)
//! using the controlled erasure path (`AdminStore::delete_memory`): each
//! deletion appends an audited `memory.deleted` event to the append-only
//! `memory_events` ledger, so retention never bypasses the ledger immutability
//! trigger and every removal is traceable.
//!
//! The task is opt-in: it runs only when `CONTINUUM_RETENTION_ENABLED=1` (or
//! `true`/`yes`). Local-only deployments are unchanged when the variable is
//! unset.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::Utc;
use continuum_admin_api::auth::Principal;
use continuum_admin_api::store::AdminStore;
use uuid::Uuid;

/// Number of days after `valid_until` before a memory is eligible for
/// retention eviction. A memory whose `valid_until` is more than this many
/// days in the past is considered expired.
const DEFAULT_TTL_DAYS: i64 = 365;

/// Configuration for the retention task.
#[derive(Debug, Clone)]
pub struct RetentionConfig {
    /// How old (days past `valid_until`) a memory must be before eviction.
    pub retention_ttl_days: i64,
    /// Poll interval between retention cycles.
    pub poll_interval_secs: u64,
    /// Max memories to consider per cycle.
    pub batch_size: i64,
    /// Evict a single workspace, or `None` for all workspaces.
    pub workspace_id: Option<Uuid>,
}

impl RetentionConfig {
    /// Builds a config with production defaults.
    pub fn new() -> Self {
        Self {
            retention_ttl_days: DEFAULT_TTL_DAYS,
            poll_interval_secs: 3600,
            batch_size: 100,
            workspace_id: None,
        }
    }

    /// Reads configuration from environment variables. Returns `None` when
    /// retention is disabled (`CONTINUUM_RETENTION_ENABLED` is not
    /// `1`/`true`/`yes`), so local-only deployments are unaffected.
    pub fn from_env() -> Option<Self> {
        let pairs = [
            (
                "CONTINUUM_RETENTION_ENABLED",
                std::env::var("CONTINUUM_RETENTION_ENABLED").ok(),
            ),
            (
                "CONTINUUM_RETENTION_TTL_DAYS",
                std::env::var("CONTINUUM_RETENTION_TTL_DAYS").ok(),
            ),
            (
                "CONTINUUM_RETENTION_POLL_INTERVAL_SECS",
                std::env::var("CONTINUUM_RETENTION_POLL_INTERVAL_SECS").ok(),
            ),
            (
                "CONTINUUM_RETENTION_BATCH_SIZE",
                std::env::var("CONTINUUM_RETENTION_BATCH_SIZE").ok(),
            ),
            (
                "CONTINUUM_RETENTION_WORKSPACE_ID",
                std::env::var("CONTINUUM_RETENTION_WORKSPACE_ID").ok(),
            ),
        ];
        Self::from_env_map(pairs.into_iter().filter_map(|(k, v)| v.map(|v| (k, v))))
    }

    /// Pure environment parsing (exposed for tests without touching process
    /// env). Returns `None` when retention is disabled.
    fn from_env_map<I>(env: I) -> Option<Self>
    where
        I: IntoIterator<Item = (&'static str, String)>,
    {
        let mut enabled = false;
        let mut retention_ttl_days = DEFAULT_TTL_DAYS;
        let mut poll_interval_secs: Option<u64> = None;
        let mut batch_size: Option<i64> = None;
        let mut workspace_id: Option<Uuid> = None;
        // Track whether a provided workspace id failed to parse, so we can fail
        // closed (disable the task) rather than silently widening to all
        // workspaces.
        let mut workspace_id_invalid = false;

        for (key, value) in env {
            match key {
                "CONTINUUM_RETENTION_ENABLED" => {
                    enabled = matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes");
                }
                "CONTINUUM_RETENTION_TTL_DAYS" => {
                    if let Ok(d) = value.parse::<i64>() {
                        retention_ttl_days = d.max(0);
                    }
                }
                "CONTINUUM_RETENTION_POLL_INTERVAL_SECS" => {
                    poll_interval_secs = value.parse::<u64>().ok();
                }
                "CONTINUUM_RETENTION_BATCH_SIZE" => {
                    batch_size = value.parse::<i64>().ok();
                }
                "CONTINUUM_RETENTION_WORKSPACE_ID" => match Uuid::parse_str(&value) {
                    Ok(id) => workspace_id = Some(id),
                    Err(_) => workspace_id_invalid = true,
                },
                _ => {}
            }
        }

        if !enabled {
            return None;
        }
        // Fail closed: an invalid workspace id would otherwise widen the scope
        // to every workspace. Disable the task instead.
        if workspace_id_invalid {
            return None;
        }

        let mut config = Self::new();
        config.retention_ttl_days = retention_ttl_days;
        if let Some(s) = poll_interval_secs {
            config.poll_interval_secs = s.max(1);
        }
        if let Some(b) = batch_size {
            config.batch_size = b.clamp(1, 10_000);
        }
        config.workspace_id = workspace_id;
        Some(config)
    }
}

/// Evicts one batch of expired memories. Returns the number deleted.
async fn retention_once(store: &Arc<dyn AdminStore>, config: &RetentionConfig) -> Result<i64> {
    let principal = Principal::retention_system_principal();
    // A memory is eligible for eviction once its `valid_until` is more than
    // `retention_ttl_days` in the past (a grace period after expiry).
    let cutoff = Utc::now()
        .checked_sub_signed(chrono::Duration::days(config.retention_ttl_days))
        .unwrap_or(Utc::now());

    let expired = store
        .list_expired_memories(&principal, config.workspace_id, cutoff, config.batch_size)
        .await?;

    let mut deleted = 0i64;
    for id in expired {
        match store.delete_memory(&principal, id).await {
            Ok(true) => {
                deleted += 1;
                tracing::info!(%id, "retention deleted expired memory");
            }
            Ok(false) => {
                tracing::warn!(%id, "retention: memory already gone");
            }
            Err(err) => {
                tracing::warn!(%id, error = %err, "retention delete failed");
            }
        }
    }
    if deleted > 0 {
        tracing::info!(deleted, "retention cycle complete");
    }
    Ok(deleted)
}

/// Runs the retention loop until the process exits.
pub async fn run(store: Arc<dyn AdminStore>, config: RetentionConfig) {
    let mut ticker = tokio::time::interval(Duration::from_secs(config.poll_interval_secs.max(1)));
    loop {
        ticker.tick().await;
        if let Err(err) = retention_once(&store, &config).await {
            tracing::error!(error = %err, "retention cycle failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_defaults() {
        let config = RetentionConfig::new();
        assert_eq!(config.retention_ttl_days, DEFAULT_TTL_DAYS);
        assert_eq!(config.poll_interval_secs, 3600);
        assert_eq!(config.batch_size, 100);
        assert_eq!(config.workspace_id, None);
    }

    #[test]
    fn config_disabled_without_env() {
        assert!(RetentionConfig::from_env_map([]).is_none());
    }

    #[test]
    fn config_from_env_parses_overrides() {
        let ws = Uuid::now_v7();
        let config = RetentionConfig::from_env_map([
            ("CONTINUUM_RETENTION_ENABLED", "1".to_string()),
            ("CONTINUUM_RETENTION_TTL_DAYS", "90".to_string()),
            ("CONTINUUM_RETENTION_POLL_INTERVAL_SECS", "300".to_string()),
            ("CONTINUUM_RETENTION_BATCH_SIZE", "25".to_string()),
            ("CONTINUUM_RETENTION_WORKSPACE_ID", ws.to_string()),
        ])
        .expect("enabled config");
        assert_eq!(config.retention_ttl_days, 90);
        assert_eq!(config.poll_interval_secs, 300);
        assert_eq!(config.batch_size, 25);
        assert_eq!(config.workspace_id, Some(ws));
    }

    #[test]
    fn config_from_env_accepts_truthy_variants() {
        for val in ["1", "true", "yes", "TRUE"] {
            let config =
                RetentionConfig::from_env_map([("CONTINUUM_RETENTION_ENABLED", val.to_string())]);
            assert!(
                config.is_some(),
                "expected CONTINUUM_RETENTION_ENABLED={val} to enable retention"
            );
        }
        for val in ["0", "false", "no", ""] {
            let config =
                RetentionConfig::from_env_map([("CONTINUUM_RETENTION_ENABLED", val.to_string())]);
            assert!(
                config.is_none(),
                "expected CONTINUUM_RETENTION_ENABLED={val:?} to disable retention"
            );
        }
    }
}
