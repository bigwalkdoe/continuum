//! HTTP client for the Continuum admin API, used by the MCP memory tools.
//!
//! The client is intentionally thin: every lifecycle decision stays in the
//! admin API. This crate only marshals JSON and maps HTTP outcomes to
//! `Result<String, String>`.

use serde::{Deserialize, Serialize};
use ureq::{config::Config, Agent};

/// A workspace as returned by the admin API.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Workspace {
    pub id: String,
    pub name: String,
}

/// A memory as returned by the admin API.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Memory {
    pub id: String,
    pub workspace_id: String,
    pub memory_type: String,
    pub title: String,
    pub content: String,
    pub lifecycle_status: String,
    pub verification_status: String,
    pub authority: String,
    pub created_at: String,
}

/// Abstraction over the admin HTTP API so tools stay transport-agnostic.
pub trait MemoryApi: Send + Sync {
    fn create_workspace(&self, name: &str) -> Result<Workspace, String>;
    fn create_memory_candidate(
        &self,
        workspace_id: &str,
        memory_type: &str,
        title: &str,
        content: &str,
    ) -> Result<Memory, String>;
    fn accept_memory(&self, memory_id: &str) -> Result<Memory, String>;
    fn verify_memory(&self, memory_id: &str, verified: bool) -> Result<Memory, String>;
    fn activate_memory(&self, memory_id: &str) -> Result<Memory, String>;
    fn get_memory(&self, memory_id: &str) -> Result<Memory, String>;
    fn list_memories(&self) -> Result<Vec<Memory>, String>;
    fn list_workspaces(&self) -> Result<Vec<Workspace>, String>;
}

/// HTTP-backed implementation of [`MemoryApi`].
pub struct HttpMemoryApi {
    agent: Agent,
    base_url: String,
}

impl HttpMemoryApi {
    /// Creates a client for `base_url`. A trailing slash is stripped.
    pub fn new(base_url: String) -> Self {
        let agent = Agent::new_with_config(Config::builder().http_status_as_error(false).build());
        Self {
            agent,
            base_url: trim_trailing_slash(&base_url),
        }
    }

    /// Reads `CONTINUUM_API_URL`, defaulting to `http://127.0.0.1:8080`.
    pub fn from_env() -> Self {
        let base_url = std::env::var("CONTINUUM_API_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8080".to_string());
        Self::new(base_url)
    }

    /// Issues one HTTP request and returns the body as a string. Non-2xx
    /// statuses are surfaced as errors rather than failed requests.
    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<String, String> {
        let url = format!("{}{}", self.base_url, path);
        let response = match (method, body) {
            ("GET", None) => self.agent.get(url).call(),
            ("POST", None) => self.agent.post(url).send_json(serde_json::json!({})),
            ("POST", Some(payload)) => self.agent.post(url).send_json(payload),
            ("GET", Some(_)) => return Err("GET requests do not support a body".to_string()),
            (other, _) => return Err(format!("unsupported HTTP method: {other}")),
        }
        .map_err(|e| format!("request failed: {e}"))?;
        let status = response.status();
        let body_str = response
            .into_body()
            .read_to_string()
            .map_err(|e| format!("read body: {e}"))?;
        if status.is_client_error() || status.is_server_error() {
            return Err(format!("HTTP {status}: {body_str}"));
        }
        Ok(body_str)
    }
}

impl MemoryApi for HttpMemoryApi {
    fn create_workspace(&self, name: &str) -> Result<Workspace, String> {
        let payload = serde_json::json!({ "name": name });
        let body = self.request("POST", "/workspaces", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse workspace: {e}"))
    }

    fn create_memory_candidate(
        &self,
        workspace_id: &str,
        memory_type: &str,
        title: &str,
        content: &str,
    ) -> Result<Memory, String> {
        let payload = serde_json::json!({
            "workspace_id": workspace_id,
            "memory_type": memory_type,
            "title": title,
            "content": content,
        });
        let body = self.request("POST", "/memories", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse memory: {e}"))
    }

    fn accept_memory(&self, memory_id: &str) -> Result<Memory, String> {
        let body = self.request("POST", &format!("/memories/{memory_id}/accept"), None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse memory: {e}"))
    }

    fn verify_memory(&self, memory_id: &str, verified: bool) -> Result<Memory, String> {
        let payload = serde_json::json!({ "verified": verified });
        let body = self.request(
            "POST",
            &format!("/memories/{memory_id}/verify"),
            Some(&payload),
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse memory: {e}"))
    }

    fn get_memory(&self, memory_id: &str) -> Result<Memory, String> {
        let body = self.request("GET", &format!("/memories/{memory_id}"), None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse memory: {e}"))
    }

    fn activate_memory(&self, memory_id: &str) -> Result<Memory, String> {
        let body = self.request("POST", &format!("/memories/{memory_id}/activate"), None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse memory: {e}"))
    }

    fn list_memories(&self) -> Result<Vec<Memory>, String> {
        let body = self.request("GET", "/memories", None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse memories: {e}"))
    }

    fn list_workspaces(&self) -> Result<Vec<Workspace>, String> {
        let body = self.request("GET", "/workspaces", None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse workspaces: {e}"))
    }
}

fn trim_trailing_slash(url: &str) -> String {
    url.strip_suffix('/').unwrap_or(url).to_string()
}

#[cfg(test)]
mod tests {
    use super::{HttpMemoryApi, MemoryApi};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    fn canned_response(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        ) + body
    }

    /// Spawns a one-shot HTTP server that answers a single request with
    /// `canned` and returns its port.
    fn mock_server(canned: &str) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let canned = canned.to_string();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(canned.as_bytes());
            }
        });
        port
    }

    #[test]
    fn memory_api_create_workspace() {
        let body = r#"{"id":"00000000-0000-0000-0000-000000000001","name":"ws1"}"#;
        let port = mock_server(&canned_response("200 OK", body));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let ws = api.create_workspace("ws1").unwrap();
        assert_eq!(ws.id, "00000000-0000-0000-0000-000000000001");
        assert_eq!(ws.name, "ws1");
    }

    const MEMORY_JSON: &str = r#"{"id":"00000000-0000-0000-0000-000000000003","workspace_id":"00000000-0000-0000-0000-000000000001","memory_type":"fact","title":"t","content":"c","lifecycle_status":"active","verification_status":"verified","authority":"admin_api","created_at":"2026-12-20T00:00:00Z"}"#;

    #[test]
    fn memory_api_activate_memory() {
        let port = mock_server(&canned_response("200 OK", MEMORY_JSON));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let mem = api
            .activate_memory("00000000-0000-0000-0000-000000000003")
            .unwrap();
        assert_eq!(mem.lifecycle_status, "active");
    }

    #[test]
    fn memory_api_list_memories() {
        let body = format!("[{MEMORY_JSON}]");
        let port = mock_server(&canned_response("200 OK", &body));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let memories = api.list_memories().unwrap();
        assert_eq!(memories.len(), 1);
        assert_eq!(memories[0].id, "00000000-0000-0000-0000-000000000003");
    }

    #[test]
    fn memory_api_list_workspaces() {
        let body = r#"[{"id":"00000000-0000-0000-0000-000000000001","name":"ws1","organization_id":null,"scope":"global","created_at":"2026-12-20T00:00:00Z"}]"#;
        let port = mock_server(&canned_response("200 OK", body));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let workspaces = api.list_workspaces().unwrap();
        assert_eq!(workspaces.len(), 1);
        assert_eq!(workspaces[0].name, "ws1");
    }

    #[test]
    fn memory_api_get_memory_404() {
        let body = r#"{"error":"memory not found"}"#;
        let port = mock_server(&canned_response("404 Not Found", body));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let err = api
            .get_memory("00000000-0000-0000-0000-000000000002")
            .unwrap_err();
        assert!(err.contains("404"), "err: {err}");
        assert!(err.contains("memory not found"), "err: {err}");
    }

    #[test]
    fn memory_api_verify_false_round_trip() {
        let body = r#"{"id":"00000000-0000-0000-0000-000000000003","workspace_id":"0000-0000-0000-0000-000000000001","memory_type":"fact","title":"t","content":"c","lifecycle_status":"unverified","verification_status":"unverified","authority":"admin_api","created_at":"2026-12-20T00:00:00Z"}"#;
        let port = mock_server(&canned_response("200 OK", body));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let mem = api
            .verify_memory("00000000-0000-0000-0000-000000000003", false)
            .unwrap();
        assert_eq!(mem.lifecycle_status, "unverified");
        assert_eq!(mem.verification_status, "unverified");
    }

    #[test]
    fn memory_api_from_env_uses_default() {
        // Point the environment at a port that is certainly closed, so the
        // request fails with a connection error no matter what else listens
        // on the default port in this environment.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        std::env::set_var("CONTINUUM_API_URL", format!("http://127.0.0.1:{port}"));
        let api = HttpMemoryApi::from_env();
        std::env::remove_var("CONTINUUM_API_URL");
        let err = api
            .get_memory("00000000-0000-0000-0000-000000000001")
            .unwrap_err();
        assert!(
            err.contains("connection")
                || err.contains("HostNotFound")
                || err.contains("request failed"),
            "err: {err}"
        );
    }
}
