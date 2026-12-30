//! Async replication puller (Phase 3 cross-device replication client).
//!
//! The counterpart of `sync_consumer` (push side): polls a remote Continuum
//! node's `GET /sync/outbox` for events newer than a per-workspace cursor,
//! ingests them into the local store via `POST /sync/ingest`-equivalent
//! `ingest_events`, and advances the remote cursor with `/sync/ack`.
//!
//! Cross-device replication: a node sets `CONTINUUM_SYNC_PULL_URL` (and a
//! bearer token) to mirror a remote node's workspaces locally. The puller is
//! opt-in — it runs only when the env var is set.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use continuum_admin_api::auth::Principal;
use continuum_admin_api::store::AdminStore;
use serde::Deserialize;
use uuid::Uuid;

/// Configuration for the replication puller.
#[derive(Debug, Clone)]
pub struct PullConfig {
    pub remote_url: String,
    pub auth_token: String,
    pub workspace_id: Option<Uuid>,
    pub poll_interval_secs: u64,
    pub batch_size: i64,
    pub cursor: HashMap<Uuid, i64>, // workspace -> last acked sequence
}

impl PullConfig {
    pub fn new(remote_url: impl Into<String>, auth_token: impl Into<String>) -> Self {
        Self {
            remote_url: remote_url.into(),
            auth_token: auth_token.into(),
            workspace_id: None,
            poll_interval_secs: 5,
            batch_size: 50,
            cursor: HashMap::new(),
        }
    }

    pub fn from_env() -> Option<Self> {
        let remote_url = std::env::var("CONTINUUM_SYNC_PULL_URL").ok()?;
        let auth_token = std::env::var("CONTINUUM_SYNC_PULL_AUTH_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())?;
        let (scheme, host) = parse_remote_url(&remote_url);
        let is_https = scheme == "https";
        let is_loopback = matches!(host, "127.0.0.1" | "::1" | "localhost");
        if !is_https && !is_loopback {
            tracing::warn!(remote_url = %remote_url, "pull sync over plain HTTP to non-loopback refused");
            return None;
        }
        let mut config = Self::new(remote_url, auth_token);
        if let Ok(ws) = std::env::var("CONTINUUM_SYNC_PULL_WORKSPACE_ID") {
            if !ws.is_empty() {
                if let Ok(id) = Uuid::parse_str(&ws) {
                    config.workspace_id = Some(id);
                }
            }
        }
        if let Ok(s) = std::env::var("CONTINUUM_SYNC_PULL_POLL_INTERVAL_SECS") {
            if let Ok(n) = s.parse::<u64>() {
                config.poll_interval_secs = n.max(1);
            }
        }
        if let Ok(s) = std::env::var("CONTINUUM_SYNC_PULL_BATCH_SIZE") {
            if let Ok(n) = s.parse::<i64>() {
                config.batch_size = n.clamp(1, 1000);
            }
        }
        Some(config)
    }
}

fn parse_remote_url(url: &str) -> (&str, &str) {
    let rest = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let host_port = rest.split('/').next().unwrap_or(rest);
    let host = host_port.split(':').next().unwrap_or(host_port);
    let scheme = url.split_once("://").map(|(s, _)| s).unwrap_or("");
    (scheme, host)
}

#[derive(Debug, Deserialize)]
struct RemoteOutboxRow {
    event_id: Uuid,
    event_type: String,
    source_type: String,
    source_ref: Option<String>,
    sequence_number: i64,
    payload: Option<serde_json::Value>,
    payload_encrypted: Option<String>,
    payload_kek_version: Option<String>,
    payload_wrapped_key: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RemoteOutboxResponse {
    events: Vec<RemoteOutboxRow>,
}

/// Pull once. Returns the number of events ingested.
pub async fn pull_once(
    store: &Arc<dyn AdminStore>,
    config: &mut PullConfig,
    client: &reqwest::Client,
    principal: &Principal,
) -> Result<usize> {
    let workspaces: Vec<Uuid> = if let Some(ws) = config.workspace_id {
        vec![ws]
    } else {
        // Puller requires an explicit workspace (no wildcard list endpoint
        // iteration here to keep the client minimal).
        return Ok(0);
    };
    let mut total = 0usize;
    for ws in workspaces {
        let after_seq = *config.cursor.get(&ws).unwrap_or(&0);
        let url = format!(
            "{}/sync/outbox?workspace_id={}&after_seq={}&limit={}",
            config.remote_url.trim_end_matches('/'),
            ws,
            after_seq,
            config.batch_size,
        );
        let resp = client
            .get(&url)
            .bearer_auth(&config.auth_token)
            .send()
            .await?;
        if !resp.status().is_success() {
            tracing::warn!(status = %resp.status(), "pull outbox failed");
            continue;
        }
        let body: RemoteOutboxResponse = resp.json().await?;
        if body.events.is_empty() {
            continue;
        }
        let mut ingest_events = Vec::with_capacity(body.events.len());
        let mut max_seq = after_seq;
        for ev in &body.events {
            ingest_events.push(continuum_admin_api::store::SyncIngestEvent {
                event_id: ev.event_id,
                event_type: ev.event_type.clone(),
                source_type: if ev.source_type.is_empty() {
                    "admin_api".to_string()
                } else {
                    ev.source_type.clone()
                },
                source_ref: ev.source_ref.clone(),
                payload: ev.payload.clone().unwrap_or(serde_json::Value::Null),
                payload_encrypted: ev.payload_encrypted.clone(),
                payload_kek_version: ev.payload_kek_version.clone(),
                payload_wrapped_key: ev.payload_wrapped_key.clone(),
            });
            max_seq = max_seq.max(ev.sequence_number);
        }
        let resp = store.ingest_events(principal, ws, &ingest_events).await?;
        total += resp.accepted as usize;
        // Ack the high-water mark.
        let ack_url = format!("{}/sync/ack", config.remote_url.trim_end_matches('/'));
        let _ = client
            .post(&ack_url)
            .bearer_auth(&config.auth_token)
            .json(&serde_json::json!({
                "node_id": Uuid::nil(),
                "workspace_id": ws,
                "sequence_number": max_seq,
            }))
            .send()
            .await;
        config.cursor.insert(ws, max_seq);
    }
    Ok(total)
}

/// Run the puller loop forever.
pub async fn run_puller(
    store: Arc<dyn AdminStore>,
    mut config: PullConfig,
    principal: Principal,
) {
    let client = reqwest::Client::new();
    let interval = Duration::from_secs(config.poll_interval_secs.max(1));
    loop {
        if let Err(e) = pull_once(&store, &mut config, &client, &principal).await {
            tracing::warn!(error = %e, "pull once failed");
        }
        tokio::time::sleep(interval).await;
    }
}