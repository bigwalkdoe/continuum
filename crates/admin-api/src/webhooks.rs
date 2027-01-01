//! Outbound webhook deliveries.
//!
//! A subscription fans memory events out to a URL with an HMAC-SHA256
//! signature. Deliveries are queued in the same transaction as the event that
//! triggered them (see migration 015), so a delivery is never lost when the
//! event commits. This module owns the retry/backoff worker and the signing
//! format; the store owns the queue.

use std::sync::Arc;
use std::time::Duration;

use hmac::{digest::KeyInit, Hmac, Mac};
use sha2::Sha256;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

use crate::store::{AdminStore, StoreError};

type HmacSha256 = Hmac<Sha256>;

/// Sign a delivery body: `sha256=<hex>` over `"{timestamp}.{body}"`.
///
/// The timestamp lets receivers reject stale deliveries; the signature covers
/// both so the timestamp cannot be replayed with a different body.
pub fn sign_delivery(secret: &str, timestamp: u64, body: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(format!("{timestamp}.").as_bytes());
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("sha256={hex}")
}

/// Configuration for the delivery worker.
#[derive(Clone, Debug)]
pub struct WebhookWorkerConfig {
    /// Poll interval between due-delivery sweeps.
    pub interval: Duration,
    /// Maximum deliveries claimed per sweep.
    pub batch: i32,
    /// Per-request timeout.
    pub request_timeout: Duration,
}

impl Default for WebhookWorkerConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(2),
            batch: 50,
            request_timeout: Duration::from_secs(10),
        }
    }
}

impl WebhookWorkerConfig {
    /// Reads `CONTINUUM_WEBHOOK_INTERVAL_MS`, `CONTINUUM_WEBHOOK_BATCH` and
    /// `CONTINUUM_WEBHOOK_TIMEOUT_MS`; invalid values fall back to defaults.
    pub fn from_env() -> Self {
        let default = Self::default();
        let parse = |key: &str, fallback: Duration| -> Duration {
            std::env::var(key)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .map(Duration::from_millis)
                .filter(|value| *value > Duration::ZERO)
                .unwrap_or(fallback)
        };
        Self {
            interval: parse("CONTINUUM_WEBHOOK_INTERVAL_MS", default.interval),
            batch: std::env::var("CONTINUUM_WEBHOOK_BATCH")
                .ok()
                .and_then(|value| value.parse::<i32>().ok())
                .filter(|batch| *batch > 0)
                .unwrap_or(default.batch),
            request_timeout: parse("CONTINUUM_WEBHOOK_TIMEOUT_MS", default.request_timeout),
        }
    }
}

/// Run the webhook delivery worker until the process exits.
///
/// Intended to be spawned with `tokio::spawn`; failures to deliver are
/// recorded on the delivery row and retried with exponential backoff.
pub async fn run_worker(store: Arc<dyn AdminStore>, config: WebhookWorkerConfig) {
    let client = match reqwest::Client::builder()
        .timeout(config.request_timeout)
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            error!(%error, "webhook HTTP client unavailable; deliveries will not be sent");
            return;
        }
    };

    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    info!(
        interval_ms = config.interval.as_millis() as u64,
        batch = config.batch,
        "webhook delivery worker started"
    );

    loop {
        ticker.tick().await;
        if let Err(error) = process_batch(&store, &client, config.batch).await {
            warn!(%error, "webhook delivery sweep failed");
        }
        // Sleep explicitly so a slow sweep cannot spin the loop.
        sleep(config.interval).await;
    }
}

async fn process_batch(
    store: &Arc<dyn AdminStore>,
    client: &reqwest::Client,
    batch: i32,
) -> Result<(), StoreError> {
    let now = chrono::Utc::now();
    let deliveries = store.list_due_webhook_deliveries(now, batch).await?;
    for delivery in deliveries {
        // Claim atomically; another worker (or a previous sweep) may have
        // taken it while we were listing.
        if !store.claim_webhook_delivery(delivery.id, now).await? {
            continue;
        }

        let (url, secret) = match store
            .webhook_subscription_credentials(delivery.subscription_id)
            .await
        {
            Ok(Some(credentials)) => credentials,
            Ok(None) => {
                let _ = store
                    .fail_webhook_delivery(delivery.id, "subscription not found", now)
                    .await;
                continue;
            }
            Err(error) => {
                error!(%error, delivery = %delivery.id, "failed to load webhook subscription");
                let _ = store
                    .fail_webhook_delivery(delivery.id, "subscription lookup failed", now)
                    .await;
                continue;
            }
        };

        let body = match serde_json::to_vec(&delivery.payload) {
            Ok(body) => body,
            Err(error) => {
                let _ = store
                    .fail_webhook_delivery(delivery.id, &format!("serialize payload: {error}"), now)
                    .await;
                continue;
            }
        };

        let timestamp = now.timestamp() as u64;
        let signature = sign_delivery(&secret, timestamp, &body);

        let response = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("X-Continuum-Event", &delivery.event_type)
            .header("X-Continuum-Delivery", delivery.id.to_string())
            .header("X-Continuum-Timestamp", timestamp.to_string())
            .header("X-Continuum-Signature", signature)
            .body(body)
            .send()
            .await;

        match response {
            Ok(response) if response.status().is_success() => {
                store.complete_webhook_delivery(delivery.id, now).await?;
                debug!(
                    delivery = %delivery.id,
                    subscription = %delivery.subscription_id,
                    status = %response.status(),
                    "webhook delivered"
                );
            }
            Ok(response) => {
                let status = response.status();
                let snippet = response.text().await.unwrap_or_default();
                let snippet: String = snippet.chars().take(500).collect();
                let error = format!("HTTP {status}: {snippet}");
                warn!(
                    delivery = %delivery.id,
                    status = %status,
                    attempts = delivery.attempts,
                    "webhook delivery failed"
                );
                store
                    .fail_webhook_delivery(delivery.id, &error, now)
                    .await?;
            }
            Err(error) => {
                warn!(
                    delivery = %delivery.id,
                    error = %error,
                    attempts = delivery.attempts,
                    "webhook delivery transport error"
                );
                store
                    .fail_webhook_delivery(delivery.id, &error.to_string(), now)
                    .await?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Principal;
    use crate::store::{InMemoryStore, WebhookSubscription, WorkspaceRow};
    use axum::{
        http::{HeaderMap, StatusCode},
        routing::post,
        Router,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use uuid::Uuid;

    #[derive(Clone, Debug)]
    struct Captured {
        body: String,
        headers: HeaderMap,
    }

    async fn start_receiver() -> (
        String,
        Arc<Mutex<Vec<Captured>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let captured = Arc::new(Mutex::new(Vec::new()));
        let state = captured.clone();
        let app = Router::new().route(
            "/hook",
            post(move |headers: HeaderMap, body: String| {
                let state = state.clone();
                async move {
                    state.lock().unwrap().push(Captured { body, headers });
                    (StatusCode::OK, "ok")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/hook"), captured, handle)
    }

    async fn store_with_workspace() -> (InMemoryStore, Uuid) {
        let store = InMemoryStore::new();
        let workspace = WorkspaceRow {
            id: Uuid::now_v7(),
            name: "ws".to_string(),
            organization_id: None,
            scope: "personal".to_string(),
            created_at: chrono::Utc::now(),
        };
        let workspace_id = workspace.id;
        store
            .insert_workspace(&Principal::wildcard_principal(), workspace)
            .await
            .unwrap();
        (store, workspace_id)
    }

    fn subscription(
        workspace_id: Uuid,
        url: String,
        event_types: Vec<String>,
        secret: &str,
    ) -> WebhookSubscription {
        let now = chrono::Utc::now();
        WebhookSubscription {
            id: Uuid::now_v7(),
            workspace_id,
            url,
            event_types,
            active: true,
            created_at: now,
            updated_at: now,
            secret: Some(secret.to_string()),
        }
    }

    #[test]
    fn signing_is_deterministic_and_hex() {
        // Generated at runtime so test fixtures never look like real key material.
        let key = uuid::Uuid::new_v4().to_string();
        let other_key = uuid::Uuid::new_v4().to_string();
        let signature = sign_delivery(&key, 123, b"{\"a\":1}");
        assert!(signature.starts_with("sha256="));
        let hex = &signature["sha256=".len()..];
        assert_eq!(hex.len(), 64);
        assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(signature, sign_delivery(&key, 123, b"{\"a\":1}"));
        assert_ne!(signature, sign_delivery(&key, 124, b"{\"a\":1}"));
        assert_ne!(signature, sign_delivery(&other_key, 123, b"{\"a\":1}"));
    }

    #[tokio::test]
    async fn worker_delivers_signed_payload_and_marks_succeeded() {
        let (url, captured, _handle) = start_receiver().await;
        let (store, workspace_id) = store_with_workspace().await;
        // Generated at runtime so test fixtures never look like real key material.
        let secret = uuid::Uuid::new_v4().to_string();
        let sub = subscription(
            workspace_id,
            url,
            vec!["memory.created".to_string()],
            &secret,
        );
        store
            .insert_webhook_subscription(&Principal::wildcard_principal(), sub.clone())
            .await
            .unwrap();

        let event_id = Uuid::now_v7();
        store
            .enqueue_webhook_deliveries(
                workspace_id,
                event_id,
                "memory.created",
                json!({"memory_id": "m1", "title": "hello"}),
            )
            .await
            .unwrap();

        let store: Arc<dyn AdminStore> = Arc::new(store);
        let client = reqwest::Client::new();
        process_batch(&store, &client, 10).await.unwrap();

        let captured_snapshot = captured.lock().unwrap().clone();
        assert_eq!(captured_snapshot.len(), 1);
        assert_eq!(
            captured_snapshot[0].body,
            r#"{"memory_id":"m1","title":"hello"}"#
        );
        let timestamp: u64 = captured_snapshot[0]
            .headers
            .get("x-continuum-timestamp")
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let signature = captured_snapshot[0]
            .headers
            .get("x-continuum-signature")
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(
            signature,
            sign_delivery(&secret, timestamp, captured_snapshot[0].body.as_bytes())
        );
        assert_eq!(
            captured_snapshot[0]
                .headers
                .get("x-continuum-event")
                .unwrap()
                .to_str()
                .unwrap(),
            "memory.created"
        );

        let deliveries = store
            .list_webhook_deliveries(&Principal::wildcard_principal(), Some(sub.id))
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].status, "succeeded");
        assert_eq!(deliveries[0].event_id, event_id);
        assert!(deliveries[0].delivered_at.is_some());
    }

    #[tokio::test]
    async fn worker_respects_event_type_filter() {
        let (url, captured, _handle) = start_receiver().await;
        let (store, workspace_id) = store_with_workspace().await;
        let secret = uuid::Uuid::new_v4().to_string();
        let sub = subscription(
            workspace_id,
            url,
            vec!["memory.verified".to_string()],
            &secret,
        );
        store
            .insert_webhook_subscription(&Principal::wildcard_principal(), sub)
            .await
            .unwrap();

        store
            .enqueue_webhook_deliveries(workspace_id, Uuid::now_v7(), "memory.created", json!({}))
            .await
            .unwrap();
        let deliveries = store
            .list_webhook_deliveries(&Principal::wildcard_principal(), None)
            .await
            .unwrap();
        assert!(deliveries.is_empty());
        assert!(captured.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn worker_retries_on_http_failure_with_backoff() {
        let state = Arc::new(Mutex::new(0));
        let handler_state = state.clone();
        let app = Router::new().route(
            "/hook",
            post(move |_headers: HeaderMap, _body: String| {
                let state = handler_state.clone();
                async move {
                    *state.lock().unwrap() += 1;
                    (StatusCode::INTERNAL_SERVER_ERROR, "nope")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let url = format!("http://{addr}/hook");

        let (store, workspace_id) = store_with_workspace().await;
        let secret = uuid::Uuid::new_v4().to_string();
        let sub = subscription(workspace_id, url, vec![], &secret);
        store
            .insert_webhook_subscription(&Principal::wildcard_principal(), sub)
            .await
            .unwrap();
        store
            .enqueue_webhook_deliveries(workspace_id, Uuid::now_v7(), "memory.created", json!({}))
            .await
            .unwrap();

        let store: Arc<dyn AdminStore> = Arc::new(store);
        let client = reqwest::Client::new();
        process_batch(&store, &client, 10).await.unwrap();

        let deliveries = store
            .list_webhook_deliveries(&Principal::wildcard_principal(), None)
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].status, "failed");
        assert_eq!(deliveries[0].attempts, 1);
        assert!(deliveries[0]
            .last_error
            .as_deref()
            .unwrap_or("")
            .contains("500"));
        assert!(deliveries[0].next_attempt_at > chrono::Utc::now());
        assert_eq!(*state.lock().unwrap(), 1);

        // Replay resets it for an immediate attempt.
        store
            .replay_webhook_delivery(&Principal::wildcard_principal(), deliveries[0].id)
            .await
            .unwrap();
        let due = store
            .list_due_webhook_deliveries(chrono::Utc::now(), 10)
            .await
            .unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].attempts, 0);

        drop(handle);
    }
}
