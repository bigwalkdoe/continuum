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

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Relation {
    pub id: String,
    pub workspace_id: String,
    pub source_memory_id: String,
    pub target_memory_id: String,
    pub relation_type: String,
    pub confidence: Option<f64>,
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
    /// Premium verification with a weighted evidence score (0..=1).
    /// Requires `CONTINUUM_PREMIUM_ENABLED` on the target node.
    fn verify_memory_premium(
        &self,
        memory_id: &str,
        verified: bool,
        force: bool,
    ) -> Result<serde_json::Value, String>;
    fn add_memory_evidence(
        &self,
        memory_id: &str,
        evidence_type: &str,
        evidence_ref: Option<&str>,
        relationship: Option<&str>,
        event_id: Option<&str>,
        metadata: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, String>;
    fn activate_memory(&self, memory_id: &str) -> Result<Memory, String>;
    fn get_memory(&self, memory_id: &str) -> Result<Memory, String>;
    fn list_memories(&self) -> Result<Vec<Memory>, String>;
    fn list_workspaces(&self) -> Result<Vec<Workspace>, String>;
    fn merge_memory(
        &self,
        source_memory_id: &str,
        target_memory_id: &str,
    ) -> Result<Memory, String>;
    fn merge_workspace(
        &self,
        source_workspace_id: &str,
        target_workspace_id: &str,
    ) -> Result<Workspace, String>;
    fn compile_context(
        &self,
        workspace_id: &str,
        task_description: &str,
        token_budget: i64,
        compiler_version: Option<&str>,
    ) -> Result<serde_json::Value, String>;
    fn create_relation(
        &self,
        workspace_id: &str,
        source_memory_id: &str,
        target_memory_id: &str,
        relation_type: &str,
        confidence: Option<f64>,
    ) -> Result<Relation, String>;
    fn list_relations(&self, workspace_id: &str) -> Result<Vec<Relation>, String>;
    fn delete_relation(&self, relation_id: &str) -> Result<bool, String>;
    fn start_session(
        &self,
        workspace_id: &str,
        objective: Option<&str>,
    ) -> Result<serde_json::Value, String>;
    fn end_session(&self, session_id: &str) -> Result<serde_json::Value, String>;
    fn create_checkpoint(
        &self,
        session_id: &str,
        summary: &str,
        context_package_id: Option<&str>,
        last_event_id: Option<&str>,
    ) -> Result<serde_json::Value, String>;
    fn latest_checkpoint(&self, session_id: &str) -> Result<serde_json::Value, String>;
    fn ingest_memory(
        &self,
        workspace_id: &str,
        memory_type: &str,
        title: &str,
        content: &str,
        source_ref: Option<&str>,
    ) -> Result<serde_json::Value, String>;
    fn list_sync_outbox(
        &self,
        workspace_id: &str,
        after_seq: Option<i64>,
        limit: Option<i64>,
    ) -> Result<serde_json::Value, String>;
    fn ack_sync(
        &self,
        node_id: &str,
        workspace_id: &str,
        sequence_number: i64,
    ) -> Result<serde_json::Value, String>;
}

/// HTTP-backed implementation of [`MemoryApi`].
pub struct HttpMemoryApi {
    agent: Agent,
    base_url: String,
    /// Optional bearer token sent as `Authorization: Bearer <token>`.
    token: Option<String>,
}

impl HttpMemoryApi {
    /// Creates a client for `base_url` with no bearer token. A trailing
    /// slash is stripped.
    pub fn new(base_url: String) -> Self {
        Self::with_token(base_url, None)
    }

    /// Creates a client that sends `Authorization: Bearer <token>` when a
    /// token is configured.
    pub fn with_token(base_url: String, token: Option<String>) -> Self {
        let agent = Agent::new_with_config(Config::builder().http_status_as_error(false).build());
        Self {
            agent,
            base_url: trim_trailing_slash(&base_url),
            token,
        }
    }

    /// Reads `CONTINUUM_API_URL` (default `http://127.0.0.1:8080`) and
    /// `CONTINUUM_API_TOKEN`.
    pub fn from_env() -> Self {
        let base_url = std::env::var("CONTINUUM_API_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8080".to_string());
        let token = std::env::var("CONTINUUM_API_TOKEN").ok();
        Self::with_token(base_url, token)
    }

    /// Attaches `Authorization: Bearer <token>` when a token is configured.
    fn with_authorization<B>(
        request: ureq::RequestBuilder<B>,
        header: &Option<String>,
    ) -> ureq::RequestBuilder<B> {
        match header {
            Some(value) => request.header("Authorization", value.as_str()),
            None => request,
        }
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
        let header = self.token.as_ref().map(|token| format!("Bearer {token}"));
        let response = match (method, body) {
            ("GET", None) => Self::with_authorization(self.agent.get(url), &header).call(),
            ("POST", None) => Self::with_authorization(self.agent.post(url), &header)
                .send_json(serde_json::json!({})),
            ("POST", Some(payload)) => {
                Self::with_authorization(self.agent.post(url), &header).send_json(payload)
            }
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

    fn verify_memory_premium(
        &self,
        memory_id: &str,
        verified: bool,
        force: bool,
    ) -> Result<serde_json::Value, String> {
        let payload = serde_json::json!({ "verified": verified, "force": force });
        let body = self.request(
            "POST",
            &format!("/memories/{memory_id}/verify-premium"),
            Some(&payload),
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse premium verify: {e}"))
    }

    fn add_memory_evidence(
        &self,
        memory_id: &str,
        evidence_type: &str,
        evidence_ref: Option<&str>,
        relationship: Option<&str>,
        event_id: Option<&str>,
        metadata: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        let mut payload = serde_json::json!({"evidence_type": evidence_type});
        if let Some(r) = evidence_ref {
            payload["evidence_ref"] = serde_json::json!(r);
        }
        if let Some(rel) = relationship {
            payload["relationship"] = serde_json::json!(rel);
        }
        if let Some(id) = event_id {
            payload["event_id"] = serde_json::json!(id);
        }
        if let Some(meta) = metadata {
            payload["metadata"] = meta;
        }
        let body = self.request(
            "POST",
            &format!("/memories/{memory_id}/evidence"),
            Some(&payload),
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse evidence: {e}"))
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

    fn merge_memory(
        &self,
        source_memory_id: &str,
        target_memory_id: &str,
    ) -> Result<Memory, String> {
        let payload = serde_json::json!({ "target_memory_id": target_memory_id });
        let body = self.request(
            "POST",
            &format!("/memories/{source_memory_id}/merge"),
            Some(&payload),
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse memory: {e}"))
    }

    fn merge_workspace(
        &self,
        source_workspace_id: &str,
        target_workspace_id: &str,
    ) -> Result<Workspace, String> {
        let payload = serde_json::json!({ "target_workspace_id": target_workspace_id });
        let body = self.request(
            "POST",
            &format!("/workspaces/{source_workspace_id}/merge"),
            Some(&payload),
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse workspace: {e}"))
    }

    fn compile_context(
        &self,
        workspace_id: &str,
        task_description: &str,
        token_budget: i64,
        compiler_version: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let mut payload = serde_json::json!({
            "workspace_id": workspace_id,
            "task_description": task_description,
            "token_budget": token_budget
        });
        if let Some(v) = compiler_version {
            payload["compiler_version"] = serde_json::json!(v);
        }
        let body = self.request("POST", "/context", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse context: {e}"))
    }

    fn create_relation(
        &self,
        workspace_id: &str,
        source_memory_id: &str,
        target_memory_id: &str,
        relation_type: &str,
        confidence: Option<f64>,
    ) -> Result<Relation, String> {
        let mut payload = serde_json::json!({"workspace_id": workspace_id, "source_memory_id": source_memory_id, "target_memory_id": target_memory_id, "relation_type": relation_type});
        if let Some(c) = confidence {
            payload["confidence"] = serde_json::json!(c);
        }
        let body = self.request("POST", "/relations", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse relation: {e}"))
    }

    fn list_relations(&self, workspace_id: &str) -> Result<Vec<Relation>, String> {
        let body = self.request(
            "GET",
            &format!("/relations?workspace_id={workspace_id}"),
            None,
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse relations: {e}"))
    }

    fn delete_relation(&self, relation_id: &str) -> Result<bool, String> {
        let url = format!("{}/relations/{relation_id}", self.base_url);
        let mut req = self.agent.delete(&url);
        if let Some(token) = &self.token {
            req = req.header("Authorization", &format!("Bearer {token}"));
        }
        let resp = req.call().map_err(|e| format!("request failed: {e}"))?;
        let status = resp.status().as_u16();
        if status == 204 {
            return Ok(true);
        }
        if status == 404 {
            return Ok(false);
        }
        let mut body = resp.into_body();
        let text = body
            .read_to_string()
            .map_err(|e| format!("read body: {e}"))?;
        Err(format!("admin API error {status}: {text}"))
    }

    fn start_session(
        &self,
        workspace_id: &str,
        objective: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let mut payload = serde_json::json!({"workspace_id": workspace_id});
        if let Some(o) = objective {
            payload["objective"] = serde_json::json!(o);
        }
        let body = self.request("POST", "/sessions", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse session: {e}"))
    }
    fn end_session(&self, session_id: &str) -> Result<serde_json::Value, String> {
        let body = self.request("POST", &format!("/sessions/{session_id}/end"), None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse session: {e}"))
    }
    fn create_checkpoint(
        &self,
        session_id: &str,
        summary: &str,
        context_package_id: Option<&str>,
        last_event_id: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let mut project_state = serde_json::json!({});
        if let Some(e) = last_event_id {
            project_state["last_event_id"] = serde_json::json!(e);
        }
        let mut payload = serde_json::json!({"summary": summary, "project_state": project_state, "task_state": {"next_actions": ["resume"]}});
        if let Some(cp) = context_package_id {
            payload["context_package_id"] = serde_json::json!(cp);
        }
        let body = self.request(
            "POST",
            &format!("/sessions/{session_id}/checkpoints"),
            Some(&payload),
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse checkpoint: {e}"))
    }
    fn latest_checkpoint(&self, session_id: &str) -> Result<serde_json::Value, String> {
        let body = self.request(
            "GET",
            &format!("/sessions/{session_id}/checkpoints/latest"),
            None,
        )?;
        serde_json::from_str(&body).map_err(|e| format!("parse checkpoint: {e}"))
    }
    fn ingest_memory(
        &self,
        workspace_id: &str,
        memory_type: &str,
        title: &str,
        content: &str,
        source_ref: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let mut payload = serde_json::json!({"workspace_id": workspace_id, "memory_type": memory_type, "title": title, "content": content});
        if let Some(s) = source_ref {
            payload["source_ref"] = serde_json::json!(s);
        }
        let body = self.request("POST", "/ingest", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse ingest: {e}"))
    }
    fn list_sync_outbox(
        &self,
        workspace_id: &str,
        after_seq: Option<i64>,
        limit: Option<i64>,
    ) -> Result<serde_json::Value, String> {
        let mut path = format!("/sync/outbox?workspace_id={workspace_id}");
        if let Some(a) = after_seq {
            path.push_str(&format!("&after_seq={a}"));
        }
        if let Some(l) = limit {
            path.push_str(&format!("&limit={l}"));
        }
        let body = self.request("GET", &path, None)?;
        serde_json::from_str(&body).map_err(|e| format!("parse outbox: {e}"))
    }
    fn ack_sync(
        &self,
        node_id: &str,
        workspace_id: &str,
        sequence_number: i64,
    ) -> Result<serde_json::Value, String> {
        let payload = serde_json::json!({"node_id": node_id, "workspace_id": workspace_id, "sequence_number": sequence_number});
        let body = self.request("POST", "/sync/ack", Some(&payload))?;
        serde_json::from_str(&body).map_err(|e| format!("parse ack: {e}"))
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
    fn memory_api_add_memory_evidence() {
        let body = r#"{"id":"00000000-0000-0000-0000-0000000000e1","memory_id":"00000000-0000-0000-0000-000000000003","workspace_id":"00000000-0000-0000-0000-000000000001","evidence_type":"document","evidence_ref":"r","relationship":"supports","created_at":"2026-12-20T00:00:00Z"}"#;
        let port = mock_server(&canned_response("201 Created", body));
        let api = HttpMemoryApi::new(format!("http://127.0.0.1:{port}"));
        let ev = api
            .add_memory_evidence(
                "00000000-0000-0000-0000-000000000003",
                "document",
                Some("r"),
                None,
                None,
                None,
            )
            .unwrap();
        assert_eq!(ev["id"], "00000000-0000-0000-0000-0000000000e1");
        assert_eq!(ev["evidence_type"], "document");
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

    #[test]
    fn http_api_sends_bearer_token() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0u8; 1024];
            let read = stream.read(&mut buffer).unwrap();
            let request = String::from_utf8_lossy(&buffer[..read]);
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains("authorization: bearer test-token"),
                "request: {request}"
            );
            assert!(request.contains("GET /workspaces"), "request: {request}");
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n[]",
                )
                .unwrap();
        });

        let api = HttpMemoryApi::with_token(
            format!("http://127.0.0.1:{port}"),
            Some("test-token".into()),
        );
        let workspaces = api.list_workspaces().unwrap();
        assert!(workspaces.is_empty());
        server.join().unwrap();
    }
}
