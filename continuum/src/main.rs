//! Continuum binary - wires the crates together and exposes the admin API.
//!
//! Run with (default binds loopback only):
//!   cargo run --bin continuum
//! To expose it on a non-loopback address, opt in explicitly:
//!   cargo run --bin continuum -- --host 0.0.0.0 --port 8080 --allow-remote

use clap::Parser;
mod sync_consumer;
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

    let database_url = std::env::var("DATABASE_URL")
        .map_err(|_| anyhow::anyhow!("DATABASE_URL is required (PostgreSQL connection string)"))?;
    let store =
        std::sync::Arc::new(continuum_admin_api::PostgresStore::connect(&database_url).await?);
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

    tracing::info!("Continuum admin API listening on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{is_loopback, resolve_bind};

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
}
