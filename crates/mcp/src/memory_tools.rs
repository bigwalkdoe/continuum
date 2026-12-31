//! Memory tools for `continuum-mcp`.
//!
//! Each tool is a thin client of the admin HTTP API; lifecycle decisions stay
//! server-side.

use serde_json::{json, Value};
use std::sync::Arc;

use super::memory_api::MemoryApi;
use super::McpTool;

/// Extracts a required string field, or returns a clear MCP error.
fn field<'a>(params: &'a Value, key: &str) -> Result<&'a str, String> {
    params
        .get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("missing required field: {key}"))
}

/// Parses `input` as a JSON object, or returns a clear MCP error.
fn parse_input(input: &str) -> Result<Value, String> {
    serde_json::from_str(input).map_err(|e| format!("invalid JSON input: {e}"))
}

/// Builds the memory tools, each backed by `api`.
pub fn memory_tools(api: Arc<dyn MemoryApi>) -> Vec<Box<dyn McpTool>> {
    vec![
        Box::new(CreateWorkspace { api: api.clone() }),
        Box::new(CreateMemoryCandidate { api: api.clone() }),
        Box::new(AcceptMemory { api: api.clone() }),
        Box::new(VerifyMemory { api: api.clone() }),
        Box::new(VerifyMemoryPremium { api: api.clone() }),
        Box::new(AddMemoryEvidence { api: api.clone() }),
        Box::new(ActivateMemory { api: api.clone() }),
        Box::new(GetMemory { api: api.clone() }),
        Box::new(ListMemories { api: api.clone() }),
        Box::new(ListWorkspaces { api: api.clone() }),
        Box::new(MergeMemory { api: api.clone() }),
        Box::new(MergeWorkspace { api: api.clone() }),
        Box::new(PremiumStatus),
        Box::new(CompileContext { api: api.clone() }),
        Box::new(CreateRelation { api: api.clone() }),
        Box::new(ListRelations { api: api.clone() }),
        Box::new(DeleteRelation { api: api.clone() }),
        Box::new(StartSession { api: api.clone() }),
        Box::new(EndSession { api: api.clone() }),
        Box::new(CreateCheckpoint { api: api.clone() }),
        Box::new(GetLatestCheckpoint { api: api.clone() }),
        Box::new(IngestMemory { api: api.clone() }),
        Box::new(SyncOutbox { api: api.clone() }),
        Box::new(AckSync { api }),
    ]
}

struct CreateWorkspace {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for CreateWorkspace {
    fn name(&self) -> &str {
        "continuum_create_workspace"
    }
    fn description(&self) -> &str {
        "Create a workspace."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": { "name": { "type": "string" } },
            "required": ["name"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let name = field(&params, "name")?;
        let workspace = self.api.create_workspace(name)?;
        serde_json::to_string(&workspace).map_err(|e| format!("serialize workspace: {e}"))
    }
}

struct CreateMemoryCandidate {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for CreateMemoryCandidate {
    fn name(&self) -> &str {
        "continuum_create_memory_candidate"
    }
    fn description(&self) -> &str {
        "Create a candidate memory."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "workspace_id": { "type": "string" },
                "memory_type": { "type": "string" },
                "title": { "type": "string" },
                "content": { "type": "string" }
            },
            "required": ["workspace_id", "memory_type", "title", "content"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let workspace_id = field(&params, "workspace_id")?;
        let memory_type = field(&params, "memory_type")?;
        let title = field(&params, "title")?;
        let content = field(&params, "content")?;
        let memory = self
            .api
            .create_memory_candidate(workspace_id, memory_type, title, content)?;
        serde_json::to_string(&memory).map_err(|e| format!("serialize memory: {e}"))
    }
}

struct AcceptMemory {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for AcceptMemory {
    fn name(&self) -> &str {
        "continuum_accept_memory"
    }
    fn description(&self) -> &str {
        "Accept a candidate memory."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": { "memory_id": { "type": "string" } },
            "required": ["memory_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let memory_id = field(&params, "memory_id")?;
        let memory = self.api.accept_memory(memory_id)?;
        serde_json::to_string(&memory).map_err(|e| format!("serialize memory: {e}"))
    }
}

struct VerifyMemory {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for VerifyMemory {
    fn name(&self) -> &str {
        "continuum_verify_memory"
    }
    fn description(&self) -> &str {
        "Verify or reject a memory."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "memory_id": { "type": "string" },
                "verified": { "type": "boolean" }
            },
            "required": ["memory_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let memory_id = field(&params, "memory_id")?;
        let verified = params
            .get("verified")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let memory = self.api.verify_memory(memory_id, verified)?;
        serde_json::to_string(&memory).map_err(|e| format!("serialize memory: {e}"))
    }
}

/// Premium verification with a weighted evidence score. Requires
/// `CONTINUUM_PREMIUM_ENABLED` on the target node; the API returns 403 when
/// premium is disabled, which surfaces here as a tool error.
struct VerifyMemoryPremium {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for VerifyMemoryPremium {
    fn name(&self) -> &str {
        "continuum_verify_memory_premium"
    }
    fn description(&self) -> &str {
        "Verify or reject a memory with premium weighted evidence scoring. Returns a score in [0,1]; requires premium to be enabled on the target node."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "memory_id": { "type": "string" },
                "verified": { "type": "boolean" },
                "force": { "type": "boolean" }
            },
            "required": ["memory_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let memory_id = field(&params, "memory_id")?;
        let verified = params
            .get("verified")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let force = params
            .get("force")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let result = self.api.verify_memory_premium(memory_id, verified, force)?;
        serde_json::to_string(&result).map_err(|e| format!("serialize premium verify: {e}"))
    }
}

struct AddMemoryEvidence {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for AddMemoryEvidence {
    fn name(&self) -> &str {
        "continuum_add_memory_evidence"
    }
    fn description(&self) -> &str {
        "Attach evidence (type + optional source reference/event) to a memory so it can be verified with evidence."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{
            "memory_id":{"type":"string"},
            "evidence_type":{"type":"string"},
            "evidence_ref":{"type":"string"},
            "relationship":{"type":"string"},
            "event_id":{"type":"string"},
            "metadata":{"type":"object"}
        },"required":["memory_id","evidence_type"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.add_memory_evidence(
            field(&p, "memory_id")?,
            field(&p, "evidence_type")?,
            p.get("evidence_ref").and_then(|v| v.as_str()),
            p.get("relationship").and_then(|v| v.as_str()),
            p.get("event_id").and_then(|v| v.as_str()),
            p.get("metadata").cloned(),
        )?;
        serde_json::to_string(&v).map_err(|e| format!("serialize: {e}"))
    }
}

struct GetMemory {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for GetMemory {
    fn name(&self) -> &str {
        "continuum_get_memory"
    }
    fn description(&self) -> &str {
        "Get a memory by id."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": { "memory_id": { "type": "string" } },
            "required": ["memory_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let memory_id = field(&params, "memory_id")?;
        let memory = self.api.get_memory(memory_id)?;
        serde_json::to_string(&memory).map_err(|e| format!("serialize memory: {e}"))
    }
}

struct ActivateMemory {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for ActivateMemory {
    fn name(&self) -> &str {
        "continuum_activate_memory"
    }
    fn description(&self) -> &str {
        "Activate a verified memory."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": { "memory_id": { "type": "string" } },
            "required": ["memory_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let memory_id = field(&params, "memory_id")?;
        let memory = self.api.activate_memory(memory_id)?;
        serde_json::to_string(&memory).map_err(|e| format!("serialize memory: {e}"))
    }
}

struct ListMemories {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for ListMemories {
    fn name(&self) -> &str {
        "continuum_list_memories"
    }
    fn description(&self) -> &str {
        "List all memories."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let _params = parse_input(input)?;
        let memories = self.api.list_memories()?;
        serde_json::to_string(&memories).map_err(|e| format!("serialize memories: {e}"))
    }
}

struct ListWorkspaces {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for ListWorkspaces {
    fn name(&self) -> &str {
        "continuum_list_workspaces"
    }
    fn description(&self) -> &str {
        "List all workspaces."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let _params = parse_input(input)?;
        let workspaces = self.api.list_workspaces()?;
        serde_json::to_string(&workspaces).map_err(|e| format!("serialize workspaces: {e}"))
    }
}

struct MergeMemory {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for MergeMemory {
    fn name(&self) -> &str {
        "continuum_merge_memory"
    }
    fn description(&self) -> &str {
        "Merge a source memory into a target memory (same workspace)."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "source_memory_id": { "type": "string" },
                "target_memory_id": { "type": "string" }
            },
            "required": ["source_memory_id", "target_memory_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let source = field(&params, "source_memory_id")?;
        let target = field(&params, "target_memory_id")?;
        let memory = self.api.merge_memory(source, target)?;
        serde_json::to_string(&memory).map_err(|e| format!("serialize memory: {e}"))
    }
}

struct MergeWorkspace {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for MergeWorkspace {
    fn name(&self) -> &str {
        "continuum_merge_workspace"
    }
    fn description(&self) -> &str {
        "Merge a source workspace into a target workspace."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "source_workspace_id": { "type": "string" },
                "target_workspace_id": { "type": "string" }
            },
            "required": ["source_workspace_id", "target_workspace_id"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let source = field(&params, "source_workspace_id")?;
        let target = field(&params, "target_workspace_id")?;
        let workspace = self.api.merge_workspace(source, target)?;
        serde_json::to_string(&workspace).map_err(|e| format!("serialize workspace: {e}"))
    }
}

struct CreateRelation {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for CreateRelation {
    fn name(&self) -> &str {
        "continuum_create_relation"
    }
    fn description(&self) -> &str {
        "Create (idempotent) a memory relation in a workspace."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"workspace_id":{"type":"string"},"source_memory_id":{"type":"string"},"target_memory_id":{"type":"string"},"relation_type":{"type":"string"},"confidence":{"type":"number"}},"required":["workspace_id","source_memory_id","target_memory_id","relation_type"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let c = p.get("confidence").and_then(|v| v.as_f64());
        let r = self.api.create_relation(
            field(&p, "workspace_id")?,
            field(&p, "source_memory_id")?,
            field(&p, "target_memory_id")?,
            field(&p, "relation_type")?,
            c,
        )?;
        serde_json::to_string(&r).map_err(|e| format!("serialize: {e}"))
    }
}

struct ListRelations {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for ListRelations {
    fn name(&self) -> &str {
        "continuum_list_relations"
    }
    fn description(&self) -> &str {
        "List memory relations for a workspace."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"workspace_id":{"type":"string"}},"required":["workspace_id"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let r = self.api.list_relations(field(&p, "workspace_id")?)?;
        serde_json::to_string(&r).map_err(|e| format!("serialize: {e}"))
    }
}

struct DeleteRelation {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for DeleteRelation {
    fn name(&self) -> &str {
        "continuum_delete_relation"
    }
    fn description(&self) -> &str {
        "Delete a memory relation by id (idempotent)."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"relation_id":{"type":"string"}},"required":["relation_id"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let ok = self.api.delete_relation(field(&p, "relation_id")?)?;
        Ok(json!({"deleted": ok}).to_string())
    }
}

struct StartSession {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for StartSession {
    fn name(&self) -> &str {
        "continuum_start_session"
    }
    fn description(&self) -> &str {
        "Start a workspace session."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"workspace_id":{"type":"string"},"objective":{"type":"string"}},"required":["workspace_id"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.start_session(
            field(&p, "workspace_id")?,
            p.get("objective").and_then(|v| v.as_str()),
        )?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}
struct EndSession {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for EndSession {
    fn name(&self) -> &str {
        "continuum_end_session"
    }
    fn description(&self) -> &str {
        "End a session."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"session_id":{"type":"string"}},"required":["session_id"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.end_session(field(&p, "session_id")?)?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}
struct CreateCheckpoint {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for CreateCheckpoint {
    fn name(&self) -> &str {
        "continuum_create_checkpoint"
    }
    fn description(&self) -> &str {
        "Create a session checkpoint (resume state)."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"session_id":{"type":"string"},"summary":{"type":"string"},"context_package_id":{"type":"string"},"last_event_id":{"type":"string"}},"required":["session_id","summary"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.create_checkpoint(
            field(&p, "session_id")?,
            field(&p, "summary")?,
            p.get("context_package_id").and_then(|v| v.as_str()),
            p.get("last_event_id").and_then(|v| v.as_str()),
        )?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}
struct GetLatestCheckpoint {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for GetLatestCheckpoint {
    fn name(&self) -> &str {
        "continuum_latest_checkpoint"
    }
    fn description(&self) -> &str {
        "Get latest session checkpoint for resume."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"session_id":{"type":"string"}},"required":["session_id"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.latest_checkpoint(field(&p, "session_id")?)?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}
struct IngestMemory {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for IngestMemory {
    fn name(&self) -> &str {
        "continuum_ingest_memory"
    }
    fn description(&self) -> &str {
        "Normalize + idempotently ingest a memory candidate with provenance."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"workspace_id":{"type":"string"},"memory_type":{"type":"string"},"title":{"type":"string"},"content":{"type":"string"},"source_ref":{"type":"string"}},"required":["workspace_id","memory_type","title","content"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.ingest_memory(
            field(&p, "workspace_id")?,
            field(&p, "memory_type")?,
            field(&p, "title")?,
            field(&p, "content")?,
            p.get("source_ref").and_then(|v| v.as_str()),
        )?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}

struct SyncOutbox {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for SyncOutbox {
    fn name(&self) -> &str {
        "continuum_sync_outbox"
    }
    fn description(&self) -> &str {
        "List sync outbox entries for a workspace after an optional sequence number."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"workspace_id":{"type":"string"},"after_seq":{"type":"integer"},"limit":{"type":"integer"}},"required":["workspace_id"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let v = self.api.list_sync_outbox(
            field(&p, "workspace_id")?,
            p.get("after_seq").and_then(|v| v.as_i64()),
            p.get("limit").and_then(|v| v.as_i64()),
        )?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}

struct AckSync {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for AckSync {
    fn name(&self) -> &str {
        "continuum_ack_sync"
    }
    fn description(&self) -> &str {
        "Acknowledge sync up to a sequence number for a (node, workspace) cursor (monotonic)."
    }
    fn input_schema(&self) -> Value {
        json!({"type":"object","properties":{"node_id":{"type":"string"},"workspace_id":{"type":"string"},"sequence_number":{"type":"integer"}},"required":["node_id","workspace_id","sequence_number"],"additionalProperties":false})
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let p = parse_input(input)?;
        let sequence_number = p
            .get("sequence_number")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| "missing required field: sequence_number".to_string())?;
        let v = self.api.ack_sync(
            field(&p, "node_id")?,
            field(&p, "workspace_id")?,
            sequence_number,
        )?;
        serde_json::to_string(&v).map_err(|e| e.to_string())
    }
}

struct CompileContext {
    api: Arc<dyn MemoryApi>,
}
impl McpTool for CompileContext {
    fn name(&self) -> &str {
        "continuum_compile_context"
    }
    fn description(&self) -> &str {
        "Compile a task-aware context package for a workspace (supports compiler_version, e.g. premium-v1)."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "workspace_id": { "type": "string" },
                "task_description": { "type": "string" },
                "token_budget": { "type": "integer" },
                "compiler_version": { "type": "string" }
            },
            "required": ["workspace_id", "task_description", "token_budget"],
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let params = parse_input(input)?;
        let workspace_id = field(&params, "workspace_id")?;
        let task_description = field(&params, "task_description")?;
        let token_budget = params
            .get("token_budget")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| "missing required field: token_budget".to_string())?;
        let compiler_version = params.get("compiler_version").and_then(|v| v.as_str());
        let result = self.api.compile_context(
            workspace_id,
            task_description,
            token_budget,
            compiler_version,
        )?;
        serde_json::to_string(&result).map_err(|e| format!("serialize context: {e}"))
    }
}

struct PremiumStatus;
impl McpTool for PremiumStatus {
    fn name(&self) -> &str {
        "continuum_premium_status"
    }
    fn description(&self) -> &str {
        "Report whether Continuum premium capabilities are available."
    }
    fn input_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String> {
        let _params = parse_input(input)?;
        let out = json!({
            "premium_available": continuum_premium::is_premium_available(),
            "capabilities": ["enhanced_verify", "task_context_compilation", "feature_gate"]
        });
        serde_json::to_string(&out).map_err(|e| format!("serialize: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::super::memory_api::{Memory, MemoryApi, Workspace};
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use uuid::Uuid;

    struct FakeApi {
        workspaces: Mutex<HashMap<String, Workspace>>,
        memories: Mutex<HashMap<String, Memory>>,
        calls: Mutex<Vec<String>>,
    }

    impl FakeApi {
        fn new() -> Self {
            Self {
                workspaces: Mutex::new(HashMap::new()),
                memories: Mutex::new(HashMap::new()),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl MemoryApi for FakeApi {
        fn create_workspace(&self, name: &str) -> Result<Workspace, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("create_workspace {name}"));
            let id = Uuid::now_v7().to_string();
            let ws = Workspace {
                id: id.clone(),
                name: name.to_string(),
            };
            self.workspaces
                .lock()
                .unwrap()
                .insert(id.clone(), ws.clone());
            Ok(ws)
        }

        fn create_memory_candidate(
            &self,
            workspace_id: &str,
            memory_type: &str,
            title: &str,
            content: &str,
        ) -> Result<Memory, String> {
            self.calls.lock().unwrap().push(format!(
                "create_memory_candidate {workspace_id} {memory_type} {title}"
            ));
            let id = Uuid::now_v7().to_string();
            let mem = Memory {
                id: id.clone(),
                workspace_id: workspace_id.to_string(),
                memory_type: memory_type.to_string(),
                title: title.to_string(),
                content: content.to_string(),
                lifecycle_status: "candidate".to_string(),
                verification_status: "unverified".to_string(),
                authority: "agent_observed".to_string(),
                created_at: "2026-12-20T00:00:00Z".to_string(),
            };
            self.memories
                .lock()
                .unwrap()
                .insert(id.clone(), mem.clone());
            Ok(mem)
        }

        fn accept_memory(&self, memory_id: &str) -> Result<Memory, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("accept_memory {memory_id}"));
            let mut memories = self.memories.lock().unwrap();
            let mem = memories
                .get_mut(memory_id)
                .ok_or_else(|| format!("memory not found: {memory_id}"))?;
            mem.lifecycle_status = "accepted".to_string();
            Ok(mem.clone())
        }

        fn verify_memory(&self, memory_id: &str, verified: bool) -> Result<Memory, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("verify_memory {memory_id} {verified}"));
            let mut memories = self.memories.lock().unwrap();
            let mem = memories
                .get_mut(memory_id)
                .ok_or_else(|| format!("memory not found: {memory_id}"))?;
            if verified {
                mem.lifecycle_status = "verified".to_string();
                mem.verification_status = "verified".to_string();
            } else {
                mem.lifecycle_status = "unverified".to_string();
                mem.verification_status = "unverified".to_string();
            }
            Ok(mem.clone())
        }

        fn verify_memory_premium(
            &self,
            memory_id: &str,
            verified: bool,
            force: bool,
        ) -> Result<serde_json::Value, String> {
            self.calls.lock().unwrap().push(format!(
                "verify_memory_premium {memory_id} {verified} {force}"
            ));
            Ok(json!({
                "memory": {"id": memory_id, "verification_status": if verified { "verified" } else { "unverified" }},
                "premium_available": true,
                "verification_score": 0.85,
                "premium_verified": true,
            }))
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
            self.calls.lock().unwrap().push(format!(
                "add_memory_evidence {memory_id} {evidence_type} {evidence_ref:?} {relationship:?} {event_id:?} {metadata:?}"
            ));
            Ok(json!({
                "id": "ev1",
                "memory_id": memory_id,
                "workspace_id": "ws1",
                "evidence_type": evidence_type,
                "evidence_ref": evidence_ref,
                "relationship": relationship.unwrap_or("supports"),
                "created_at": "2026-12-20T00:00:00Z"
            }))
        }

        fn get_memory(&self, memory_id: &str) -> Result<Memory, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("get_memory {memory_id}"));
            self.memories
                .lock()
                .unwrap()
                .get(memory_id)
                .cloned()
                .ok_or_else(|| format!("memory not found: {memory_id}"))
        }

        fn activate_memory(&self, memory_id: &str) -> Result<Memory, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("activate_memory {memory_id}"));
            let mut memories = self.memories.lock().unwrap();
            let mem = memories
                .get_mut(memory_id)
                .ok_or_else(|| format!("memory not found: {memory_id}"))?;
            mem.lifecycle_status = "active".to_string();
            Ok(mem.clone())
        }

        fn list_memories(&self) -> Result<Vec<Memory>, String> {
            self.calls.lock().unwrap().push("list_memories".to_string());
            Ok(self.memories.lock().unwrap().values().cloned().collect())
        }

        fn list_workspaces(&self) -> Result<Vec<Workspace>, String> {
            self.calls
                .lock()
                .unwrap()
                .push("list_workspaces".to_string());
            Ok(self.workspaces.lock().unwrap().values().cloned().collect())
        }

        fn merge_memory(
            &self,
            source_memory_id: &str,
            target_memory_id: &str,
        ) -> Result<Memory, String> {
            self.calls.lock().unwrap().push(format!(
                "merge_memory {source_memory_id} {target_memory_id}"
            ));
            let mut memories = self.memories.lock().unwrap();
            let target_ws = memories
                .get(target_memory_id)
                .ok_or_else(|| "memory not found".to_string())?
                .workspace_id
                .clone();
            let source = memories
                .remove(source_memory_id)
                .ok_or_else(|| "memory not found".to_string())?;
            if source.workspace_id != target_ws {
                return Err("memories must be in same workspace".to_string());
            }
            Ok(memories.get(target_memory_id).cloned().unwrap())
        }

        fn merge_workspace(
            &self,
            source_workspace_id: &str,
            target_workspace_id: &str,
        ) -> Result<Workspace, String> {
            self.calls.lock().unwrap().push(format!(
                "merge_workspace {source_workspace_id} {target_workspace_id}"
            ));
            let mut workspaces = self.workspaces.lock().unwrap();
            workspaces
                .remove(source_workspace_id)
                .ok_or_else(|| "workspace not found".to_string())?;
            workspaces
                .get(target_workspace_id)
                .cloned()
                .ok_or_else(|| "workspace not found".to_string())
        }

        fn compile_context(
            &self,
            workspace_id: &str,
            task_description: &str,
            token_budget: i64,
            compiler_version: Option<&str>,
        ) -> Result<serde_json::Value, String> {
            self.calls.lock().unwrap().push(format!(
                "compile_context {} {} {} {:?}",
                workspace_id, task_description, token_budget, compiler_version
            ));
            Ok(json!({
                "package": {"workspace_id": workspace_id},
                "items": []
            }))
        }

        fn create_relation(
            &self,
            workspace_id: &str,
            source_memory_id: &str,
            target_memory_id: &str,
            relation_type: &str,
            confidence: Option<f64>,
        ) -> Result<crate::memory_api::Relation, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("create_relation {relation_type}"));
            Ok(crate::memory_api::Relation {
                id: Uuid::now_v7().to_string(),
                workspace_id: workspace_id.to_string(),
                source_memory_id: source_memory_id.to_string(),
                target_memory_id: target_memory_id.to_string(),
                relation_type: relation_type.to_string(),
                confidence,
            })
        }
        fn list_relations(
            &self,
            workspace_id: &str,
        ) -> Result<Vec<crate::memory_api::Relation>, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("list_relations {workspace_id}"));
            Ok(vec![])
        }
        fn delete_relation(&self, relation_id: &str) -> Result<bool, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("delete_relation {relation_id}"));
            Ok(true)
        }
        fn start_session(
            &self,
            workspace_id: &str,
            objective: Option<&str>,
        ) -> Result<serde_json::Value, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("start_session {workspace_id}"));
            Ok(json!({"id":"s1","workspace_id":workspace_id,"objective":objective}))
        }
        fn end_session(&self, session_id: &str) -> Result<serde_json::Value, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("end_session {session_id}"));
            Ok(json!({"id":session_id,"status":"ended"}))
        }
        fn create_checkpoint(
            &self,
            session_id: &str,
            summary: &str,
            _context_package_id: Option<&str>,
            _last_event_id: Option<&str>,
        ) -> Result<serde_json::Value, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("create_checkpoint {session_id}"));
            Ok(json!({"id":"cp1","session_id":session_id,"summary":summary}))
        }
        fn latest_checkpoint(&self, session_id: &str) -> Result<serde_json::Value, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("latest_checkpoint {session_id}"));
            Ok(json!({"id":"cp1","session_id":session_id}))
        }
        fn ingest_memory(
            &self,
            workspace_id: &str,
            _memory_type: &str,
            title: &str,
            _content: &str,
            _source_ref: Option<&str>,
        ) -> Result<serde_json::Value, String> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("ingest {workspace_id}"));
            Ok(
                json!({"memory":{"id":"m1","title":title},"idempotent":false,"source_event_id":"e1"}),
            )
        }
        fn list_sync_outbox(
            &self,
            workspace_id: &str,
            after_seq: Option<i64>,
            limit: Option<i64>,
        ) -> Result<serde_json::Value, String> {
            self.calls.lock().unwrap().push(format!(
                "sync_outbox {workspace_id} {after_seq:?} {limit:?}"
            ));
            Ok(json!([{"sequence_number":1,"event_type":"memory.created"}]))
        }
        fn ack_sync(
            &self,
            node_id: &str,
            workspace_id: &str,
            sequence_number: i64,
        ) -> Result<serde_json::Value, String> {
            self.calls.lock().unwrap().push(format!(
                "ack_sync {node_id} {workspace_id} {sequence_number}"
            ));
            Ok(
                json!({"node_id":node_id,"workspace_id":workspace_id,"last_acknowledged_sequence":sequence_number}),
            )
        }
    }

    fn tool_by_name<'a>(tools: &'a [Box<dyn McpTool>], name: &str) -> &'a dyn McpTool {
        tools
            .iter()
            .find(|t| t.name() == name)
            .map(|t| t.as_ref())
            .unwrap_or_else(|| panic!("tool {name} not found"))
    }

    #[test]
    fn tools_register_all() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api);
        let names: Vec<&str> = tools.iter().map(|t| t.name()).collect();
        assert_eq!(tools.len(), 24);
        assert!(names.contains(&"continuum_create_workspace"));
        assert!(names.contains(&"continuum_create_memory_candidate"));
        assert!(names.contains(&"continuum_accept_memory"));
        assert!(names.contains(&"continuum_verify_memory"));
        assert!(names.contains(&"continuum_verify_memory_premium"));
        assert!(names.contains(&"continuum_add_memory_evidence"));
        assert!(names.contains(&"continuum_activate_memory"));
        assert!(names.contains(&"continuum_get_memory"));
        assert!(names.contains(&"continuum_list_memories"));
        assert!(names.contains(&"continuum_list_workspaces"));
        assert!(names.contains(&"continuum_merge_memory"));
        assert!(names.contains(&"continuum_merge_workspace"));
        assert!(names.contains(&"continuum_premium_status"));
        assert!(names.contains(&"continuum_compile_context"));
        assert!(names.contains(&"continuum_create_relation"));
        assert!(names.contains(&"continuum_list_relations"));
        assert!(names.contains(&"continuum_delete_relation"));
        assert!(names.contains(&"continuum_start_session"));
        assert!(names.contains(&"continuum_end_session"));
        assert!(names.contains(&"continuum_create_checkpoint"));
        assert!(names.contains(&"continuum_latest_checkpoint"));
        assert!(names.contains(&"continuum_ingest_memory"));
        assert!(names.contains(&"continuum_sync_outbox"));
        assert!(names.contains(&"continuum_ack_sync"));
    }

    #[test]
    fn tool_schemas_require_the_right_fields() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api);
        let required = |name: &str| {
            let schema = tool_by_name(&tools, name).input_schema();
            schema["required"]
                .as_array()
                .map(|fields| {
                    fields
                        .iter()
                        .map(|v| v.as_str().unwrap().to_string())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        };
        assert_eq!(required("continuum_create_workspace"), vec!["name"]);
        assert_eq!(
            required("continuum_create_memory_candidate"),
            vec!["workspace_id", "memory_type", "title", "content"]
        );
        assert_eq!(required("continuum_accept_memory"), vec!["memory_id"]);
        assert_eq!(required("continuum_verify_memory"), vec!["memory_id"]);
        assert_eq!(
            required("continuum_add_memory_evidence"),
            vec!["memory_id", "evidence_type"]
        );
        assert_eq!(required("continuum_activate_memory"), vec!["memory_id"]);
        assert_eq!(required("continuum_get_memory"), vec!["memory_id"]);
        assert!(required("continuum_list_memories").is_empty());
        assert!(required("continuum_list_workspaces").is_empty());
    }

    #[test]
    fn create_workspace_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let tool = tool_by_name(&tools, "continuum_create_workspace");
        let out = tool.call(r#"{"name":"ws1"}"#).unwrap();
        let ws: Workspace = serde_json::from_str(&out).unwrap();
        assert_eq!(ws.name, "ws1");
        assert!(!ws.id.is_empty());
        assert!(api.calls().contains(&"create_workspace ws1".to_string()));
    }

    #[test]
    fn create_memory_candidate_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let tool = tool_by_name(&tools, "continuum_create_memory_candidate");
        let out = tool
            .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
            .unwrap();
        let mem: Memory = serde_json::from_str(&out).unwrap();
        assert_eq!(mem.lifecycle_status, "candidate");
        assert_eq!(mem.verification_status, "unverified");
        assert_eq!(mem.title, "t");
    }

    #[test]
    fn accept_memory_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let mem_id = {
            let create = tool_by_name(&tools, "continuum_create_memory_candidate");
            let out = create
                .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
                .unwrap();
            serde_json::from_str::<Memory>(&out).unwrap().id
        };
        let accept = tool_by_name(&tools, "continuum_accept_memory");
        let out = accept
            .call(&format!(r#"{{"memory_id":"{mem_id}"}}"#))
            .unwrap();
        let mem: Memory = serde_json::from_str(&out).unwrap();
        assert_eq!(mem.lifecycle_status, "accepted");
    }

    #[test]
    fn verify_memory_true_and_false() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let mem_id = {
            let create = tool_by_name(&tools, "continuum_create_memory_candidate");
            let out = create
                .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
                .unwrap();
            serde_json::from_str::<Memory>(&out).unwrap().id
        };
        // accept first (required lifecycle predecessor)
        let accept = tool_by_name(&tools, "continuum_accept_memory");
        accept
            .call(&format!(r#"{{"memory_id":"{mem_id}"}}"#))
            .unwrap();

        let verify = tool_by_name(&tools, "continuum_verify_memory");
        let out = verify
            .call(&format!(r#"{{"memory_id":"{mem_id}","verified":true}}"#))
            .unwrap();
        let mem: Memory = serde_json::from_str(&out).unwrap();
        assert_eq!(mem.lifecycle_status, "verified");
        assert_eq!(mem.verification_status, "verified");

        // a second memory, verify false
        let mem_id2 = {
            let create = tool_by_name(&tools, "continuum_create_memory_candidate");
            let out = create
                .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t2","content":"c2"}"#)
                .unwrap();
            serde_json::from_str::<Memory>(&out).unwrap().id
        };
        accept
            .call(&format!(r#"{{"memory_id":"{mem_id2}"}}"#))
            .unwrap();
        let out = verify
            .call(&format!(r#"{{"memory_id":"{mem_id2}","verified":false}}"#))
            .unwrap();
        let mem: Memory = serde_json::from_str(&out).unwrap();
        assert_eq!(mem.lifecycle_status, "unverified");
        assert_eq!(mem.verification_status, "unverified");
    }

    #[test]
    fn verify_memory_premium_reports_weighted_score() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let mem_id = {
            let create = tool_by_name(&tools, "continuum_create_memory_candidate");
            let out = create
                .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
                .unwrap();
            serde_json::from_str::<Memory>(&out).unwrap().id
        };
        let accept = tool_by_name(&tools, "continuum_accept_memory");
        accept
            .call(&format!(r#"{{"memory_id":"{mem_id}"}}"#))
            .unwrap();

        let verify = tool_by_name(&tools, "continuum_verify_memory_premium");
        let out = verify
            .call(&format!(r#"{{"memory_id":"{mem_id}","verified":true}}"#))
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["premium_available"], true);
        assert_eq!(v["verification_score"], 0.85);
        assert_eq!(v["premium_verified"], true);
        assert_eq!(v["memory"]["id"], mem_id);

        // force defaults to false and is forwarded to the API
        let calls = api.calls.lock().unwrap();
        assert!(calls
            .iter()
            .any(|c| c == &format!("verify_memory_premium {mem_id} true false")));
    }

    #[test]
    fn add_memory_evidence_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let tool = tool_by_name(&tools, "continuum_add_memory_evidence");
        let out = tool
            .call(
                r#"{"memory_id":"m1","evidence_type":"document","evidence_ref":"https://example.com/a","relationship":"supports"}"#,
            )
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["id"], "ev1");
        assert_eq!(v["evidence_type"], "document");
        assert_eq!(v["evidence_ref"], "https://example.com/a");
        assert!(api
            .calls()
            .iter()
            .any(|c| c.starts_with("add_memory_evidence m1 document")));
    }

    #[test]
    fn get_memory_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let mem_id = {
            let create = tool_by_name(&tools, "continuum_create_memory_candidate");
            let out = create
                .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
                .unwrap();
            serde_json::from_str::<Memory>(&out).unwrap().id
        };
        let get = tool_by_name(&tools, "continuum_get_memory");
        let out = get.call(&format!(r#"{{"memory_id":"{mem_id}"}}"#)).unwrap();
        let mem: Memory = serde_json::from_str(&out).unwrap();
        assert_eq!(mem.id, mem_id);
        assert_eq!(mem.lifecycle_status, "candidate");
    }

    #[test]
    fn activate_memory_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let create = tool_by_name(&tools, "continuum_create_memory_candidate");
        let out = create
            .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
            .unwrap();
        let mem_id = serde_json::from_str::<Memory>(&out).unwrap().id;
        let activate = tool_by_name(&tools, "continuum_activate_memory");
        let out = activate
            .call(&format!(r#"{{"memory_id":"{mem_id}"}}"#))
            .unwrap();
        let mem: Memory = serde_json::from_str(&out).unwrap();
        assert_eq!(mem.lifecycle_status, "active");
    }

    #[test]
    fn list_memories_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let create = tool_by_name(&tools, "continuum_create_memory_candidate");
        create
            .call(r#"{"workspace_id":"ws1","memory_type":"fact","title":"t","content":"c"}"#)
            .unwrap();
        let list = tool_by_name(&tools, "continuum_list_memories");
        let out = list.call("{}").unwrap();
        let memories: Vec<Memory> = serde_json::from_str(&out).unwrap();
        assert_eq!(memories.len(), 1);
    }

    #[test]
    fn list_workspaces_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let create = tool_by_name(&tools, "continuum_create_workspace");
        create.call(r#"{"name":"ws1"}"#).unwrap();
        let list = tool_by_name(&tools, "continuum_list_workspaces");
        let out = list.call("{}").unwrap();
        let workspaces: Vec<Workspace> = serde_json::from_str(&out).unwrap();
        assert_eq!(workspaces.len(), 1);
        assert_eq!(workspaces[0].name, "ws1");
    }

    #[test]
    fn missing_required_field_is_an_error() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let tool = tool_by_name(&tools, "continuum_create_workspace");
        let err = tool.call("{}").unwrap_err();
        assert!(err.contains("missing required field: name"), "err: {err}");
    }

    #[test]
    fn malformed_json_input_is_an_error() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let tool = tool_by_name(&tools, "continuum_get_memory");
        let err = tool.call("{not json").unwrap_err();
        assert!(err.contains("invalid JSON input"), "err: {err}");
    }

    #[test]
    fn unknown_memory_is_an_error() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let get = tool_by_name(&tools, "continuum_get_memory");
        let err = get
            .call(r#"{"memory_id":"00000000-0000-0000-0000-000000000000"}"#)
            .unwrap_err();
        assert!(err.contains("memory not found"), "err: {err}");
    }

    #[test]
    fn sync_tools_round_trip() {
        let api = Arc::new(FakeApi::new());
        let tools = memory_tools(api.clone());
        let outbox = tool_by_name(&tools, "continuum_sync_outbox")
            .call(r#"{"workspace_id":"ws1","after_seq":0,"limit":10}"#)
            .unwrap();
        let rows: serde_json::Value = serde_json::from_str(&outbox).unwrap();
        assert_eq!(rows[0]["sequence_number"], 1);

        let ack = tool_by_name(&tools, "continuum_ack_sync")
            .call(r#"{"node_id":"n1","workspace_id":"ws1","sequence_number":5}"#)
            .unwrap();
        let cursor: serde_json::Value = serde_json::from_str(&ack).unwrap();
        assert_eq!(cursor["last_acknowledged_sequence"], 5);

        let err = tool_by_name(&tools, "continuum_ack_sync")
            .call(r#"{"node_id":"n1","workspace_id":"ws1"}"#)
            .unwrap_err();
        assert!(err.contains("sequence_number"), "err: {err}");
        let calls = api.calls.lock().unwrap();
        assert!(calls
            .iter()
            .any(|c| c == "sync_outbox ws1 Some(0) Some(10)"));
        assert!(calls.iter().any(|c| c == "ack_sync n1 ws1 5"));
    }

    #[test]
    fn stdio_initialize_list_and_call() {
        let api = Arc::new(FakeApi::new());
        let input_bytes = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}\
                         \n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\
                         \n{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":\
                         {\"name\":\"continuum_create_workspace\",\"arguments\":{\"name\":\"ws1\"}}}\n";
        let mut input: &[u8] = input_bytes;
        let mut output = Vec::new();
        crate::run_with(&mut input, &mut output, api).unwrap();
        let text = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "lines: {lines:?}");

        let init: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(init["result"]["serverInfo"]["name"], "continuum");
        assert_eq!(init["result"]["protocolVersion"], "2025-06-18");

        let list: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 24);

        let call: serde_json::Value = serde_json::from_str(lines[2]).unwrap();
        let text = call["result"]["content"][0]["text"].as_str().unwrap();
        let ws: Workspace = serde_json::from_str(text).unwrap();
        assert_eq!(ws.name, "ws1");
    }

    #[test]
    fn stdio_tool_error_is_error_frame() {
        let api = Arc::new(FakeApi::new());
        let input_bytes = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":\
                         {\"name\":\"continuum_get_memory\",\"arguments\":\
                         {\"memory_id\":\"00000000-0000-0000-0000-000000000000\"}}}\n";
        let mut input: &[u8] = input_bytes;
        let mut output = Vec::new();
        crate::run_with(&mut input, &mut output, api).unwrap();
        let line = String::from_utf8(output).unwrap();
        let response: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(response["result"]["isError"], true);
        assert!(response["error"].is_null());
    }
}
