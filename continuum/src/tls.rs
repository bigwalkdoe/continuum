//! Optional application-layer TLS for the admin API.
//!
//! TLS is enabled when both `CONTINUUM_TLS_CERT_FILE` and
//! `CONTINUUM_TLS_KEY_FILE` are set. Setting only one of them fails closed at
//! startup rather than silently serving plaintext.

use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::serve::Listener;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;

/// Resolve the TLS certificate/key paths from environment-style values.
///
/// Empty values are treated as unset. If exactly one of the pair is set, this
/// returns an error so the server fails closed instead of serving plain HTTP.
pub fn resolve_tls_paths(
    cert_file: Option<String>,
    key_file: Option<String>,
) -> Result<Option<(String, String)>> {
    let cert_file = cert_file.filter(|v| !v.trim().is_empty());
    let key_file = key_file.filter(|v| !v.trim().is_empty());
    match (cert_file, key_file) {
        (None, None) => Ok(None),
        (Some(cert), Some(key)) => Ok(Some((cert, key))),
        (Some(_), None) => Err(anyhow!(
            "CONTINUUM_TLS_CERT_FILE is set but CONTINUUM_TLS_KEY_FILE is missing"
        )),
        (None, Some(_)) => Err(anyhow!(
            "CONTINUUM_TLS_KEY_FILE is set but CONTINUUM_TLS_CERT_FILE is missing"
        )),
    }
}

/// Load the TLS configuration from `CONTINUUM_TLS_CERT_FILE` and
/// `CONTINUUM_TLS_KEY_FILE`. Returns `Ok(None)` when neither is configured.
pub fn acceptor_from_env() -> Result<Option<TlsAcceptor>> {
    let paths = resolve_tls_paths(
        std::env::var("CONTINUUM_TLS_CERT_FILE").ok(),
        std::env::var("CONTINUUM_TLS_KEY_FILE").ok(),
    )?;
    match paths {
        Some((cert, key)) => load_acceptor(Path::new(&cert), Path::new(&key)).map(Some),
        None => Ok(None),
    }
}

/// Build a rustls `TlsAcceptor` from PEM certificate-chain and private-key
/// files.
pub fn load_acceptor(cert_path: &Path, key_path: &Path) -> Result<TlsAcceptor> {
    let certs = load_certs(cert_path)
        .with_context(|| format!("loading TLS certificate chain from {}", cert_path.display()))?;
    let key = load_private_key(key_path)
        .with_context(|| format!("loading TLS private key from {}", key_path.display()))?;
    // Use the ring provider explicitly (enabled via the `ring` feature). The
    // constructor is deprecated upstream only because ring lacks post-quantum
    // hybrid suites; classic TLS 1.2/1.3 suites are sufficient for Phase 2.
    #[allow(deprecated)]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| anyhow!("invalid TLS protocol configuration: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| anyhow!("invalid TLS certificate/key configuration: {e}"))?;
    Ok(TlsAcceptor::from(std::sync::Arc::new(config)))
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path).with_context(|| "opening certificate file")?;
    let mut reader = BufReader::new(file);
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<std::io::Result<Vec<_>>>()
        .with_context(|| "parsing PEM certificate chain")?;
    if certs.is_empty() {
        return Err(anyhow!("certificate file contains no CERTIFICATE blocks"));
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let file = File::open(path).with_context(|| "opening private key file")?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .with_context(|| "parsing PEM private key")?
        .ok_or_else(|| anyhow!("private key file contains no supported PRIVATE KEY block"))
}

/// A listener wrapper that terminates TLS on each accepted TCP connection.
pub struct TlsListener {
    inner: TcpListener,
    acceptor: TlsAcceptor,
}

impl TlsListener {
    pub fn new(inner: TcpListener, acceptor: TlsAcceptor) -> Self {
        Self { inner, acceptor }
    }
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        /// Bound how long a stalled client can hold up the accept loop with an
        /// incomplete TLS handshake.
        const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
        loop {
            match self.inner.accept().await {
                Ok((stream, addr)) => {
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, self.acceptor.accept(stream))
                        .await
                    {
                        Ok(Ok(tls_stream)) => return (tls_stream, addr),
                        Ok(Err(error)) => {
                            // A failed handshake is isolated to this connection;
                            // keep serving other clients.
                            tracing::debug!(peer = %addr, %error, "TLS handshake failed");
                        }
                        Err(_) => {
                            tracing::debug!(peer = %addr, "TLS handshake timed out");
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "TCP accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

#[cfg(test)]
mod tests {
    use super::resolve_tls_paths;

    #[test]
    fn tls_disabled_when_unset_or_empty() {
        assert!(resolve_tls_paths(None, None).unwrap().is_none());
        assert!(resolve_tls_paths(Some(String::new()), Some(" ".into()))
            .unwrap()
            .is_none());
    }

    #[test]
    fn tls_requires_both_cert_and_key() {
        assert!(resolve_tls_paths(Some("/tmp/cert.pem".into()), None).is_err());
        assert!(resolve_tls_paths(None, Some("/tmp/key.pem".into())).is_err());
        let paths =
            resolve_tls_paths(Some("/tmp/cert.pem".into()), Some("/tmp/key.pem".into())).unwrap();
        assert_eq!(
            paths,
            Some(("/tmp/cert.pem".to_string(), "/tmp/key.pem".to_string()))
        );
    }
}
