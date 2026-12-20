//! Continuum binary - wires the crates together and exposes the admin API.
//!
//! Run with:
//!   cargo run --bin continuum -- --host 0.0.0.0 --port 8080

use clap::Parser;
use std::net::SocketAddr;
use tracing_subscriber::{EnvFilter, FmtSubscriber};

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

    let addr: SocketAddr = format!("{}:{}", args.host, args.port).parse()?;

    let database_url = std::env::var("DATABASE_URL")
        .map_err(|_| anyhow::anyhow!("DATABASE_URL is required (PostgreSQL connection string)"))?;
    let store = continuum_admin_api::PostgresStore::connect(&database_url).await?;
    let state = continuum_admin_api::AppState::from_store(std::sync::Arc::new(store));
    let app = continuum_admin_api::AdminApiServer::router(state);

    tracing::info!("Continuum admin API listening on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
