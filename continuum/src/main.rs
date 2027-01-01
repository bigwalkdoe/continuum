//! Continuum binary - wires the crates together and exposes the admin API.
//!
//! Run with (default binds loopback only):
//!   cargo run --bin continuum
//! To expose it on a non-loopback address, opt in explicitly:
//!   cargo run --bin continuum -- --host 0.0.0.0 --port 8080 --allow-remote

use clap::Parser;
mod retention;
mod sync_consumer;
mod sync_puller;
mod tls;
use std::net::{IpAddr, SocketAddr};
use tracing_subscriber::{EnvFilter, FmtSubscriber};

/// Whether `host` names a loopback IP address.
///
/// Bracketed IPv6 (`[::1]`) is accepted; a bare hostname that is not an IP
/// address returns false (treated as non-loopback, conservatively).
fn is_loopback(host: &str) -> bool {
    let host = host.trim();
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Decide the address to bind, refusing non-loopback binds without opt-in.
fn resolve_bind(host: &str, port: u16, allow_remote: bool) -> Result<SocketAddr, String> {
    let host = host.trim();
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    let ip: IpAddr = host.parse().map_err(|_| {
        format!(
            "bind host {host:?} is not an IP address; hostnames are not supported, \
             pass a numeric IP address (--allow-remote does not change this)"
        )
    })?;
    let addr = SocketAddr::new(ip, port);
    if allow_remote || is_loopback(host) {
        Ok(addr)
    } else {
        Err(format!(
            "refusing to bind the admin API to non-loopback address {addr} without an explicit opt-in; \
             pass --allow-remote or set CONTINUUM_ALLOW_REMOTE=1. The API has no authentication yet \
             (see issue #6), so remote exposure is not safe by default."
        ))
    }
}

/// Rejects DATABASE_URL values that contain repository-default or weak
/// credentials, so a clean deployment fails closed instead of starting with
/// exposed secrets.
fn validate_database_credentials(database_url: &str) -> anyhow::Result<()> {
    let weak_patterns = ["continuum_app:continuum_app", "continuum:continuum"];
    for pattern in &weak_patterns {
        if database_url.contains(pattern) {
            return Err(anyhow::anyhow!(
                "DATABASE_URL contains repository-default credentials ({pattern}); \
                 set CONTINUUM_DATABASE_URL to a connection string with deployment-specific secrets"
            ));
        }
    }
    Ok(())
}

#[derive(Parser, Debug)]
#[command(author, version, about = "Continuum - Agent Continuity Infrastructure")]
struct Args {
    /// Bind address for the admin API server.
    #[arg(long, env = "HOST", default_value = "127.0.0.1")]
    host: String,

    /// Port for the admin API server.
    #[arg(long, env = "PORT", default_value = "8080")]
    port: u16,

    /// Logging level (e.g. error, warn, info, debug, trace).
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Allow binding the admin API to a non-loopback address despite the
    /// loopback-only guard. Exposes an unauthenticated API (see issue #6).
    #[arg(long, default_value_t = false)]
    allow_remote: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Initialize tracing.
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new(format!(
            "continuum={},continuum_admin_api={}",
            args.log_level, args.log_level
        ))
    });
    let subscriber = FmtSubscriber::builder().with_env_filter(filter).finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting tracing default failed");

    let allow_remote = args.allow_remote
        || std::env::var("CONTINUUM_ALLOW_REMOTE")
            .ok()
            .as_deref()
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));

    let addr = resolve_bind(&args.host, args.port, allow_remote)
        .map_err(|error| anyhow::anyhow!("{error}"))?;

    if allow_remote && !is_loopback(&args.host) {
        tracing::warn!(
            "binding the admin API to non-loopback address {addr} with --allow-remote / \
             CONTINUUM_ALLOW_REMOTE; authentication is required, so verify the configured \
             token scopes are appropriate for this network — see issue #6"
        );
    }

    // Optional app-layer TLS. Fail closed if only one of the cert/key pair is
    // configured, or if the PEM material cannot be loaded.
    let tls_acceptor = tls::acceptor_from_env()?;
    if tls_acceptor.is_none() && !is_loopback(&args.host) {
        tracing::warn!(
            %addr,
            "serving plain HTTP on a non-loopback address; terminate TLS at ingress/reverse proxy \
             or set CONTINUUM_TLS_CERT_FILE and CONTINUUM_TLS_KEY_FILE. A production exposure \
             without TLS is a misconfiguration."
        );
    }

    let database_url = std::env::var("DATABASE_URL")
        .map_err(|_| anyhow::anyhow!("DATABASE_URL is required (PostgreSQL connection string)"))?;
    validate_database_credentials(&database_url)?;

    // Resolve encryption configuration up front: if encryption is enabled but
    // misconfigured, fail closed rather than silently writing plaintext.
    let encryption_provider = match continuum_admin_api::encryption::EncryptionConfig::from_env() {
        Some(Ok(config)) => match config.build_provider() {
            Ok(provider) => {
                tracing::info!(
                    key_id = %config.provider.key_id,
                    version = %config.provider.version,
                    "encryption enabled"
                );
                Some(provider)
            }
            Err(error) => {
                anyhow::bail!("encryption enabled but KEK provider could not be built: {error}");
            }
        },
        Some(Err(error)) => {
            anyhow::bail!("invalid encryption configuration: {error}");
        }
        None => {
            tracing::info!("encryption disabled (local-only)");
            None
        }
    };

    let store = std::sync::Arc::new(
        continuum_admin_api::PostgresStore::connect(&database_url, encryption_provider).await?,
    );
    let auth = std::sync::Arc::new(
        continuum_admin_api::auth::AuthConfig::from_env()
            .map_err(|error| anyhow::anyhow!("{error}"))?,
    );
    let state = continuum_admin_api::AppState::with_auth(store.clone(), auth);
    let app = continuum_admin_api::AdminApiServer::router(state);

    // Resolve the installation's persistent node ID before starting the sync
    // consumer so outbox rows and cursors carry the correct origin identity.
    let node_id = store.resolve_node_id().await?;

    let sync_auth_token = std::env::var("CONTINUUM_SYNC_AUTH_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());

    if let Some(config) = sync_consumer::SyncConfig::from_env(Some(node_id)) {
        tracing::info!(remote_url = %config.remote_url, node_id = %config.node_id, "sync consumer enabled");
        let consumer_store: std::sync::Arc<dyn continuum_admin_api::store::AdminStore> =
            store.clone();
        tokio::spawn(sync_consumer::run(consumer_store, config));
    } else if sync_auth_token.is_some() {
        tracing::warn!("CONTINUUM_SYNC_AUTH_TOKEN set without CONTINUUM_SYNC_REMOTE_URL; sync consumer disabled");
    } else {
        tracing::info!("sync consumer disabled (local-only)");
    }

    // Cross-device replication puller (Phase 3): pulls remote outbox into the
    // local store when CONTINUUM_SYNC_PULL_URL is set.
    if let Some(config) = sync_puller::PullConfig::from_env() {
        tracing::info!(remote_url = %config.remote_url, "sync puller enabled");
        let puller_store: std::sync::Arc<dyn continuum_admin_api::store::AdminStore> =
            store.clone();
        let principal = continuum_admin_api::auth::Principal::wildcard_principal();
        tokio::spawn(sync_puller::run_puller(puller_store, config, principal));
    } else {
        tracing::info!("sync puller disabled (set CONTINUUM_SYNC_PULL_URL to enable)");
    }

    if let Some(config) = retention::RetentionConfig::from_env() {
        tracing::info!(
            ttl_days = %config.retention_ttl_days,
            poll_interval_secs = %config.poll_interval_secs,
            "retention task enabled"
        );
        let retention_store: std::sync::Arc<dyn continuum_admin_api::store::AdminStore> =
            store.clone();
        tokio::spawn(retention::run(retention_store, config));
    } else {
        tracing::info!("retention task disabled (local-only)");
    }

    // Outbound webhook deliveries (#80): signs and POSTs queued events with
    // exponential backoff. Enabled by default; no configuration required.
    let webhook_store: std::sync::Arc<dyn continuum_admin_api::store::AdminStore> = store.clone();
    tokio::spawn(continuum_admin_api::webhooks::run_worker(
        webhook_store,
        continuum_admin_api::webhooks::WebhookWorkerConfig::from_env(),
    ));

    let listener = tokio::net::TcpListener::bind(addr).await?;
    match tls_acceptor {
        Some(acceptor) => {
            tracing::info!("Continuum admin API listening on https://{}", addr);
            axum::serve(tls::TlsListener::new(listener, acceptor), app).await?;
        }
        None => {
            tracing::info!("Continuum admin API listening on http://{}", addr);
            axum::serve(listener, app).await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{is_loopback, resolve_bind, validate_database_credentials};

    #[test]
    fn loopback_allowed_without_opt_in() {
        assert!(resolve_bind("127.0.0.1", 8080, false).is_ok());
        assert!(resolve_bind("::1", 8080, false).is_ok());
    }

    #[test]
    fn non_loopback_refused_without_opt_in() {
        assert!(resolve_bind("0.0.0.0", 8080, false).is_err());
        assert!(resolve_bind("::", 8080, false).is_err());
    }

    #[test]
    fn non_loopback_allowed_with_opt_in() {
        assert!(resolve_bind("0.0.0.0", 8080, true).is_ok());
        assert!(resolve_bind("192.168.1.10", 8080, true).is_ok());
    }

    #[test]
    fn loopback_ip_helper() {
        assert!(is_loopback("127.0.0.1"));
        assert!(is_loopback("::1"));
        assert!(!is_loopback("0.0.0.0"));
        assert!(!is_loopback("::"));
    }

    #[test]
    fn non_ip_host_rejected_even_with_opt_in() {
        // Ledger ruling (progress.md): non-IP hosts are refused even with
        // --allow-remote; the API binds numeric addresses only.
        let err = resolve_bind("localhost", 8080, true).unwrap_err();
        assert!(err.contains("hostnames"), "unexpected message: {err}");
    }

    #[test]
    fn database_url_with_default_app_credentials_rejected() {
        let err = validate_database_credentials(
            "postgres://continuum_app:continuum_app@localhost:15532/continuum",
        )
        .unwrap_err();
        assert!(err.to_string().contains("continuum_app:continuum_app"));
    }

    #[test]
    fn database_url_with_default_postgres_credentials_rejected() {
        let err = validate_database_credentials(
            "postgres://continuum:continuum@localhost:15532/continuum",
        )
        .unwrap_err();
        assert!(err.to_string().contains("continuum:continuum"));
    }

    #[test]
    fn database_url_with_strong_credentials_accepted() {
        assert!(validate_database_credentials(
            "postgres://continuum_app:S3cr3t!@localhost:15532/continuum",
        )
        .is_ok());
    }
}
