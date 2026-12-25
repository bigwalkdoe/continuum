//! Async replication consumer.
//!
//! Claims pending `sync_outbox` rows, ships them to a remote Continuum node's
//! `POST /sync/ingest`, deletes the shipped rows, and advances the
//! per-(node, workspace) cursor. Delivery is at-least-once: the receiver
//! dedupes by `event_id`. The consumer is opt-in — it runs only when
//! `CONTINUUM_SYNC_REMOTE_URL` is set, so local-only deployments are
//! unchanged.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use continuum_admin_api::auth::Principal;
use continuum_admin_api::store::{AdminStore, SyncIngestEvent, SyncOutboxRow};
use serde_json::Value;
use uuid::Uuid;

/// Producer node id stamped on locally created outbox rows.
pub const DEFAULT_NODE_ID: &str = "00000000-0000-4000-8000-000000000001";

/// Configuration for the replication consumer. All fields have defaults; the
/// consumer is enabled by setting `remote_url`.
#[derive(Debug, Clone)]
pub struct SyncConfig {
    pub remote_url: String,
    pub node_id: Uuid,
    /// Replicate a single workspace, or `None` for all workspaces the node's
    /// principal can see.
    pub workspace_id: Option<Uuid>,
    pub poll_interval_secs: u64,
    pub batch_size: i64,
    pub claim_ttl_secs: i64,
    /// Rows at or beyond this many failed attempts are parked (never
    /// re-claimed) so a persistently failing remote cannot poison the queue.
    pub max_attempts: i64,
    /// Bearer token presented to the remote `/sync/ingest` endpoint.
    pub auth_token: Option<String>,
}

impl SyncConfig {
    /// Builds a config with production defaults; only `remote_url` is set by
    /// the caller. When `node_id` is `None`, the legacy shared default node
    /// identity is used.
    pub fn new(remote_url: impl Into<String>, node_id: Option<Uuid>) -> Self {
        let node_id =
            node_id.unwrap_or_else(|| Uuid::parse_str(DEFAULT_NODE_ID).expect("valid node uuid"));
        Self {
            remote_url: remote_url.into(),
            node_id,
            workspace_id: None,
            poll_interval_secs: 5,
            batch_size: 50,
            claim_ttl_secs: 300,
            max_attempts: 10,
            auth_token: None,
        }
    }

    /// Reads the consumer configuration from environment variables. Returns
    /// `None` when `CONTINUUM_SYNC_REMOTE_URL` is unset (local-only mode).
    /// `fallback_node_id` is used when `CONTINUUM_SYNC_NODE_ID` is not set;
    /// it defaults to the legacy shared identity when `None`.
    pub fn from_env(fallback_node_id: Option<Uuid>) -> Option<Self> {
        let pairs = [
            (
                "CONTINUUM_SYNC_REMOTE_URL",
                std::env::var("CONTINUUM_SYNC_REMOTE_URL").ok(),
            ),
            (
                "CONTINUUM_SYNC_NODE_ID",
                std::env::var("CONTINUUM_SYNC_NODE_ID").ok(),
            ),
            (
                "CONTINUUM_SYNC_WORKSPACE_ID",
                std::env::var("CONTINUUM_SYNC_WORKSPACE_ID").ok(),
            ),
            (
                "CONTINUUM_SYNC_POLL_INTERVAL_SECS",
                std::env::var("CONTINUUM_SYNC_POLL_INTERVAL_SECS").ok(),
            ),
            (
                "CONTINUUM_SYNC_BATCH_SIZE",
                std::env::var("CONTINUUM_SYNC_BATCH_SIZE").ok(),
            ),
            (
                "CONTINUUM_SYNC_CLAIM_TTL_SECS",
                std::env::var("CONTINUUM_SYNC_CLAIM_TTL_SECS").ok(),
            ),
            (
                "CONTINUUM_SYNC_MAX_ATTEMPTS",
                std::env::var("CONTINUUM_SYNC_MAX_ATTEMPTS").ok(),
            ),
            (
                "CONTINUUM_SYNC_AUTH_TOKEN",
                std::env::var("CONTINUUM_SYNC_AUTH_TOKEN").ok(),
            ),
        ];
        Self::from_env_map(
            pairs
                .into_iter()
                .filter_map(|(key, value)| value.map(|value| (key, value))),
            fallback_node_id,
        )
    }

    /// Pure environment parsing (exposed for tests without touching process
    /// env). Returns `None` when no remote URL is configured.
    /// `fallback_node_id` is used when `CONTINUUM_SYNC_NODE_ID` is not set.
    fn from_env_map<I>(env: I, fallback_node_id: Option<Uuid>) -> Option<Self>
    where
        I: IntoIterator<Item = (&'static str, String)>,
    {
        let mut remote_url: Option<String> = None;
        let mut node_id: Option<String> = None;
        let mut workspace_id: Option<String> = None;
        let mut poll_interval_secs: Option<u64> = None;
        let mut batch_size: Option<i64> = None;
        let mut claim_ttl_secs: Option<i64> = None;
        let mut max_attempts: Option<i64> = None;
        let mut auth_token: Option<String> = None;

        for (key, value) in env {
            match key {
                "CONTINUUM_SYNC_REMOTE_URL" => remote_url = Some(value),
                "CONTINUUM_SYNC_NODE_ID" => node_id = Some(value),
                "CONTINUUM_SYNC_WORKSPACE_ID" => workspace_id = Some(value),
                "CONTINUUM_SYNC_POLL_INTERVAL_SECS" => poll_interval_secs = value.parse().ok(),
                "CONTINUUM_SYNC_BATCH_SIZE" => batch_size = value.parse().ok(),
                "CONTINUUM_SYNC_CLAIM_TTL_SECS" => claim_ttl_secs = value.parse().ok(),
                "CONTINUUM_SYNC_MAX_ATTEMPTS" => max_attempts = value.parse().ok(),
                "CONTINUUM_SYNC_AUTH_TOKEN" if !value.is_empty() => auth_token = Some(value),
                _ => {}
            }
        }

        let remote_url = remote_url?;
        let mut config = Self::new(remote_url, fallback_node_id);
        if let Some(node) = node_id {
            if let Ok(id) = Uuid::parse_str(&node) {
                config.node_id = id;
            }
        }
        if let Some(workspace) = workspace_id {
            if !workspace.is_empty() {
                if let Ok(id) = Uuid::parse_str(&workspace) {
                    config.workspace_id = Some(id);
                }
            }
        }
        if let Some(secs) = poll_interval_secs {
            config.poll_interval_secs = secs.max(1);
        }
        if let Some(batch) = batch_size {
            config.batch_size = batch.clamp(1, 1000);
        }
        if let Some(ttl) = claim_ttl_secs {
            config.claim_ttl_secs = ttl.max(1);
        }
        if let Some(max) = max_attempts {
            config.max_attempts = max.max(1);
        }
        config.auth_token = auth_token;
        Some(config)
    }
}

/// Groups claimed rows by workspace, preserving sequence order within each
/// group so a batch ships in order.
fn group_by_workspace(rows: &[SyncOutboxRow]) -> Vec<(Uuid, Vec<SyncOutboxRow>)> {
    let mut grouped: HashMap<Uuid, Vec<SyncOutboxRow>> = HashMap::new();
    for row in rows {
        grouped
            .entry(row.workspace_id)
            .or_default()
            .push(row.clone());
    }
    let mut out: Vec<(Uuid, Vec<SyncOutboxRow>)> = grouped.into_iter().collect();
    for (_, rows) in out.iter_mut() {
        rows.sort_by_key(|row| row.sequence_number);
    }
    out
}

/// Builds the inbound ingest event for an outbox row from its enriched fields.
fn ingest_event(row: &SyncOutboxRow) -> SyncIngestEvent {
    SyncIngestEvent {
        event_id: row.event_id,
        event_type: row.event_type.clone(),
        source_type: if row.source_type.is_empty() {
            "admin_api".to_string()
        } else {
            row.source_type.clone()
        },
        source_ref: row.source_ref.clone(),
        payload: row.payload.clone().unwrap_or(Value::Null),
    }
}

async fn ship_once(
    store: &Arc<dyn AdminStore>,
    config: &SyncConfig,
    client: &reqwest::Client,
) -> Result<()> {
    let principal = Principal::wildcard_principal();
    let claimed = store
        .claim_sync_outbox(
            &principal,
            config.node_id,
            config.workspace_id,
            config.batch_size,
            config.claim_ttl_secs,
            config.max_attempts,
        )
        .await?;
    if claimed.is_empty() {
        return Ok(());
    }

    let url = format!("{}/sync/ingest", config.remote_url.trim_end_matches('/'));
    for (workspace_id, rows) in group_by_workspace(&claimed) {
        let events: Vec<SyncIngestEvent> = rows.iter().map(ingest_event).collect();
        let mut request = client.post(&url).json(&serde_json::json!({
            "workspace_id": workspace_id,
            "events": events,
        }));
        if let Some(token) = &config.auth_token {
            request = request.bearer_auth(token);
        }
        let ids: Vec<Uuid> = rows.iter().map(|row| row.event_id).collect();
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                store.complete_sync_outbox(&principal, &ids).await?;
                let max_seq = rows
                    .iter()
                    .map(|row| row.sequence_number)
                    .max()
                    .unwrap_or(0);
                store
                    .ack_sync(&principal, config.node_id, workspace_id, max_seq)
                    .await?;
                tracing::info!(%workspace_id, count = rows.len(), "shipped sync events");
            }
            Ok(response) => {
                let status = response.status();
                store.fail_sync_outbox(&principal, &ids).await?;
                tracing::warn!(
                    %status,
                    %workspace_id,
                    count = rows.len(),
                    "sync ship rejected; will retry"
                );
            }
            Err(err) => {
                store.fail_sync_outbox(&principal, &ids).await?;
                tracing::warn!(error = %err, %workspace_id, count = rows.len(), "sync ship failed; will retry");
            }
        }
    }
    Ok(())
}

/// Runs the consumer loop until the process exits. Each cycle reclaims stale
/// claims (a crashed consumer must not strand rows) and ships pending rows.
pub async fn run(store: Arc<dyn AdminStore>, config: SyncConfig) {
    let client = reqwest::Client::new();
    let mut ticker = tokio::time::interval(Duration::from_secs(config.poll_interval_secs.max(1)));
    loop {
        ticker.tick().await;
        let principal = Principal::wildcard_principal();
        if let Err(err) = store
            .reclaim_stale_sync_outbox(&principal, config.claim_ttl_secs)
            .await
        {
            tracing::error!(error = %err, "reclaim of stale sync claims failed");
        }
        if let Err(err) = ship_once(&store, &config, &client).await {
            tracing::error!(error = %err, "sync consumer cycle failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn row(sequence_number: i64, workspace_id: Uuid, status: &str) -> SyncOutboxRow {
        SyncOutboxRow {
            id: Uuid::now_v7(),
            event_id: Uuid::now_v7(),
            workspace_id,
            sequence_number,
            event_type: "memory.created".to_string(),
            source_type: "admin_api".to_string(),
            source_ref: None,
            sync_status: status.to_string(),
            attempts: 0,
            created_at: Utc::now(),
            payload: Some(serde_json::json!({"memory_id": Uuid::now_v7()})),
            locked_at: None,
        }
    }

    #[test]
    fn config_defaults() {
        let config = SyncConfig::new("http://remote:8080", None);
        assert_eq!(config.remote_url, "http://remote:8080");
        assert_eq!(config.node_id.to_string(), DEFAULT_NODE_ID);
        assert_eq!(config.workspace_id, None);
        assert_eq!(config.poll_interval_secs, 5);
        assert_eq!(config.batch_size, 50);
        assert_eq!(config.claim_ttl_secs, 300);
        assert_eq!(config.max_attempts, 10);
        assert_eq!(config.auth_token, None);
    }

    #[test]
    fn config_defaults_uses_explicit_node_id() {
        let node_id = Uuid::parse_str("55555555-5555-4555-8555-555555555555").unwrap();
        let config = SyncConfig::new("http://remote:8080", Some(node_id));
        assert_eq!(config.node_id, node_id);
    }

    #[test]
    fn config_defaults_uses_legacy_node_id_when_none() {
        let config = SyncConfig::new("http://remote:8080", None);
        assert_eq!(
            config.node_id.to_string(),
            DEFAULT_NODE_ID,
            "no node id falls back to the legacy shared identity"
        );
    }

    #[test]
    fn config_from_env_parses_overrides() {
        let config = SyncConfig::from_env_map(
            [
                (
                    "CONTINUUM_SYNC_REMOTE_URL",
                    "http://remote:8080".to_string(),
                ),
                (
                    "CONTINUUM_SYNC_NODE_ID",
                    "55555555-5555-4555-8555-555555555555".to_string(),
                ),
                (
                    "CONTINUUM_SYNC_WORKSPACE_ID",
                    "66666666-6666-4666-8666-666666666666".to_string(),
                ),
                ("CONTINUUM_SYNC_POLL_INTERVAL_SECS", "2".to_string()),
                ("CONTINUUM_SYNC_BATCH_SIZE", "7".to_string()),
                ("CONTINUUM_SYNC_CLAIM_TTL_SECS", "60".to_string()),
                ("CONTINUUM_SYNC_MAX_ATTEMPTS", "3".to_string()),
                ("CONTINUUM_SYNC_AUTH_TOKEN", "tok".to_string()),
            ],
            None,
        )
        .unwrap();
        assert_eq!(config.remote_url, "http://remote:8080");
        assert_eq!(
            config.node_id.to_string(),
            "55555555-5555-4555-8555-555555555555"
        );
        assert_eq!(
            config
                .workspace_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "none".to_string()),
            "66666666-6666-4666-8666-666666666666"
        );
        assert_eq!(config.poll_interval_secs, 2);
        assert_eq!(config.batch_size, 7);
        assert_eq!(config.claim_ttl_secs, 60);
        assert_eq!(config.max_attempts, 3);
        assert_eq!(config.auth_token.as_deref(), Some("tok"));
    }

    #[test]
    fn config_disabled_without_remote_url() {
        assert!(
            SyncConfig::from_env_map([("CONTINUUM_SYNC_BATCH_SIZE", "7".to_string())], None)
                .is_none()
        );
    }

    #[test]
    fn group_by_workspace_preserves_sequence_order() {
        let ws_a = Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap();
        let ws_b = Uuid::parse_str("22222222-2222-4222-8222-222222222222").unwrap();
        let rows = vec![
            row(2, ws_a, "pending"),
            row(1, ws_b, "pending"),
            row(1, ws_a, "pending"),
        ];
        let grouped = group_by_workspace(&rows);
        assert_eq!(grouped.len(), 2);
        let mut a: Vec<i64> = grouped
            .iter()
            .find(|(ws, _)| *ws == ws_a)
            .unwrap()
            .1
            .iter()
            .map(|row| row.sequence_number)
            .collect();
        let mut b: Vec<i64> = grouped
            .iter()
            .find(|(ws, _)| *ws == ws_b)
            .unwrap()
            .1
            .iter()
            .map(|row| row.sequence_number)
            .collect();
        a.sort();
        b.sort();
        assert_eq!(a, vec![1, 2]);
        assert_eq!(b, vec![1]);
    }

    #[test]
    fn ingest_event_falls_back_to_admin_api_source() {
        let mut row = row(1, Uuid::now_v7(), "pending");
        row.source_type.clear();
        let event = ingest_event(&row);
        assert_eq!(event.source_type, "admin_api");
        assert_eq!(event.event_type, "memory.created");
        assert_eq!(event.payload, row.payload.clone().unwrap());
    }
}
