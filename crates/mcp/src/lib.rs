use std::io::{self, BufRead, Write};
use std::sync::Arc;

use memory_api::{HttpMemoryApi, MemoryApi};
use memory_tools::memory_tools;

pub trait McpTool {
    fn name(&self) -> &str;
    fn description(&self) -> &str;
    fn input_schema(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })
    }
    fn call(&self, input: &str) -> Result<String, String>;
}

pub struct ToolInfo {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Value,
}

pub struct ToolRegistry {
    tools: Vec<Box<dyn McpTool>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self { tools: Vec::new() }
    }

    pub fn register(&mut self, tool: Box<dyn McpTool>) {
        self.tools.push(tool);
    }

    pub fn list(&self) -> Vec<ToolInfo> {
        self.tools
            .iter()
            .map(|tool| ToolInfo {
                name: tool.name().to_string(),
                description: tool.description().to_string(),
                input_schema: tool.input_schema(),
            })
            .collect()
    }

    pub fn call(&self, name: &str, input: &str) -> Result<String, String> {
        self.tools
            .iter()
            .find(|t| t.name() == name)
            .map(|t| t.call(input))
            .unwrap_or_else(|| Err(format!("tool not found: {name}")))
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// JSON-RPC tool call arguments may arrive as a string (legacy form) or as
/// a JSON object (MCP standard form). Normalize to a string that tools
/// receive as their `input`.
fn normalize_tool_arguments(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Object(_) => value.to_string(),
        _ => "{}".to_string(),
    }
}

/// JSON-RPC 2.0 error codes.
#[allow(dead_code)]
mod error {
    pub const PARSE_ERROR: i32 = -32700;
    pub const INVALID_REQUEST: i32 = -32600;
    pub const METHOD_NOT_FOUND: i32 = -32601;
    pub const INVALID_PARAMS: i32 = -32602;
    pub const INTERNAL_ERROR: i32 = -32603;
}

/// MCP server exposing registered tools over stdio JSON-RPC 2.0.
pub mod memory_api;
pub mod memory_tools;
pub struct McpServer {
    registry: ToolRegistry,
    name: String,
    version: String,
}

impl McpServer {
    pub fn new(registry: ToolRegistry) -> Self {
        Self {
            registry,
            name: "continuum".to_string(),
            version: "0.1.0".to_string(),
        }
    }

    /// Handle a single JSON-RPC request value. Returns `None` for notifications
    /// (requests without an `id`), which per JSON-RPC 2.0 must not get a response.
    pub fn handle_request(&self, request: &serde_json::Value) -> Option<serde_json::Value> {
        let method = request.get("method")?.as_str()?;
        let id = request.get("id");

        let result = match method {
            "initialize" => self.handle_initialize(request),
            "notifications/initialized" => return None,
            "tools/list" => self.handle_tools_list(),
            "tools/call" => self.handle_tools_call(request),
            _ => return Some(self.error_response(id, error::METHOD_NOT_FOUND, "method not found")),
        };

        Some(match id {
            Some(id) => serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result
            }),
            None => serde_json::json!({
                "jsonrpc": "2.0",
                "result": result
            }),
        })
    }

    fn handle_initialize(&self, request: &serde_json::Value) -> serde_json::Value {
        let protocol_version = request
            .get("params")
            .and_then(|p| p.get("protocolVersion"))
            .and_then(|v| v.as_str())
            .unwrap_or("2025-06-18");

        serde_json::json!({
            "protocolVersion": protocol_version,
            "capabilities": {
                "tools": {}
            },
            "serverInfo": {
                "name": self.name,
                "version": self.version
            }
        })
    }

    fn handle_tools_list(&self) -> serde_json::Value {
        let tools: Vec<serde_json::Value> = self
            .registry
            .list()
            .iter()
            .map(|tool| {
                serde_json::json!({
                    "name": tool.name,
                    "description": tool.description,
                    "inputSchema": tool.input_schema
                })
            })
            .collect();
        serde_json::json!({ "tools": tools })
    }

    fn handle_tools_call(&self, request: &serde_json::Value) -> serde_json::Value {
        let params = request.get("params").and_then(|p| p.as_object());
        let name = params
            .and_then(|p| p.get("name"))
            .and_then(|n| n.as_str())
            .unwrap_or("");
        let input = params
            .and_then(|p| p.get("arguments"))
            .map(normalize_tool_arguments)
            .unwrap_or_else(|| "{}".to_string());

        match self.registry.call(name, &input) {
            Ok(output) => serde_json::json!({
                "content": [
                    {
                        "type": "text",
                        "text": output
                    }
                ]
            }),
            Err(message) => serde_json::json!({
                "isError": true,
                "content": [
                    {
                        "type": "text",
                        "text": message
                    }
                ]
            }),
        }
    }

    fn error_response(
        &self,
        id: Option<&serde_json::Value>,
        code: i32,
        message: &str,
    ) -> serde_json::Value {
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": message
            }
        })
    }

    /// Process one line of input, writing the response line (if any) to stdout.
    pub fn process_line(&self, line: &str) -> Option<String> {
        let line = line.trim();
        if line.is_empty() {
            return None;
        }
        let request: serde_json::Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(_) => {
                return Some(
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": serde_json::Value::Null,
                        "error": {
                            "code": error::PARSE_ERROR,
                            "message": "parse error"
                        }
                    })
                    .to_string(),
                );
            }
        };
        self.handle_request(&request).map(|v| v.to_string())
    }
}

impl Default for McpServer {
    fn default() -> Self {
        Self::new(ToolRegistry::new())
    }
}

/// Drives one MCP session over `input`/`output`, dispatching JSON-RPC lines
/// to the memory tools backed by `api`. Reads until EOF.
pub fn run_with<R: BufRead, W: Write>(
    input: &mut R,
    output: &mut W,
    api: Arc<dyn MemoryApi>,
) -> io::Result<()> {
    let mut registry = ToolRegistry::new();
    for tool in memory_tools(api) {
        registry.register(tool);
    }
    let server = McpServer::new(registry);
    let mut line = String::new();
    loop {
        line.clear();
        match input.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                if let Some(response) = server.process_line(&line) {
                    writeln!(output, "{response}")?;
                    output.flush()?;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Entry point for the `continuum-mcp` stdio binary.
///
/// Reads `CONTINUUM_API_URL` (default `http://127.0.0.1:8080`) and proxies
/// the stdio MCP session to the admin API.
pub fn run_stdio() -> io::Result<()> {
    let api = HttpMemoryApi::from_env();
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_with(&mut stdin.lock(), &mut stdout.lock(), Arc::new(api))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestTool;
    impl McpTool for TestTool {
        fn name(&self) -> &str {
            "test_tool"
        }
        fn description(&self) -> &str {
            "A test tool"
        }
        fn call(&self, input: &str) -> Result<String, String> {
            Ok(format!("output: {input}"))
        }
    }

    struct SchemaTool;
    impl McpTool for SchemaTool {
        fn name(&self) -> &str {
            "schema_tool"
        }
        fn description(&self) -> &str {
            "Tool with a schema"
        }
        fn input_schema(&self) -> serde_json::Value {
            serde_json::json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"],
                "additionalProperties": false
            })
        }
        fn call(&self, input: &str) -> Result<String, String> {
            Ok(input.to_string())
        }
    }

    #[test]
    fn test_registry_register_list_call() {
        let mut reg = ToolRegistry::new();
        reg.register(Box::new(TestTool));

        let list = reg.list();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "test_tool");
        assert_eq!(list[0].description, "A test tool");

        let result = reg.call("test_tool", "hello").unwrap();
        assert_eq!(result, "output: hello");

        let err = reg.call("unknown", "x").unwrap_err();
        assert!(err.contains("not found"));
    }

    #[test]
    fn test_tools_list_includes_input_schema() {
        let mut registry = ToolRegistry::new();
        registry.register(Box::new(SchemaTool));
        let tools = registry.list();
        assert_eq!(tools[0].input_schema["required"][0], "text");
    }

    #[test]
    fn test_tools_call_with_object_arguments() {
        let mut registry = ToolRegistry::new();
        registry.register(Box::new(SchemaTool));
        let server = McpServer::new(registry);
        let response = server
            .handle_request(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "schema_tool", "arguments": { "text": "hello" } }
            }))
            .unwrap();
        assert_eq!(
            response["result"]["content"][0]["text"],
            r#"{"text":"hello"}"#
        );
    }

    #[test]
    fn test_server_initialize() {
        let server = McpServer::default();
        let request: serde_json::Value =
            serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0"}}}"#)
                .unwrap();
        let response = server.handle_request(&request).unwrap();
        assert_eq!(response.get("id").unwrap(), &serde_json::json!(1));
        assert_eq!(response["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(
            response["result"]["capabilities"]["tools"],
            serde_json::json!({})
        );
        assert_eq!(response["result"]["serverInfo"]["name"], "continuum");
        assert_eq!(response["result"]["serverInfo"]["version"], "0.1.0");
    }

    #[test]
    fn test_server_initialize_defaults_protocol_version() {
        let server = McpServer::default();
        let request: serde_json::Value =
            serde_json::from_str(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
                .unwrap();
        let response = server.handle_request(&request).unwrap();
        assert_eq!(response["result"]["protocolVersion"], "2025-06-18");
    }

    #[test]
    fn test_server_tools_list() {
        let mut server = McpServer::default();
        server.registry.register(Box::new(TestTool));

        let request: serde_json::Value =
            serde_json::from_str(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#).unwrap();
        let response = server.handle_request(&request).unwrap();
        let tools = response["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], "test_tool");
    }

    #[test]
    fn test_server_tools_call() {
        let mut server = McpServer::default();
        server.registry.register(Box::new(TestTool));

        let request: serde_json::Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"test_tool","arguments":"hello"}}"#,
        )
        .unwrap();
        let response = server.handle_request(&request).unwrap();
        let text = response["result"]["content"][0]["text"].as_str().unwrap();
        assert_eq!(text, "output: hello");
    }

    #[test]
    fn test_server_unknown_method() {
        let server = McpServer::default();
        let request: serde_json::Value =
            serde_json::from_str(r#"{"jsonrpc":"2.0","id":4,"method":"unknown_method"}"#).unwrap();
        let response = server.handle_request(&request).unwrap();
        assert_eq!(response["error"]["code"], -32601);
    }

    #[test]
    fn test_notification_no_response() {
        let server = McpServer::default();
        let request: serde_json::Value =
            serde_json::from_str(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
                .unwrap();
        assert!(server.handle_request(&request).is_none());
    }

    #[test]
    fn test_process_line() {
        let server = McpServer::default();
        let response = server
            .process_line(r#"{"jsonrpc":"2.0","id":5,"method":"initialize"}"#)
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(parsed["result"]["serverInfo"]["name"], "continuum");
    }

    #[test]
    fn test_process_line_parse_error() {
        let server = McpServer::default();
        let response = server.process_line("not json").unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&response).unwrap();
        assert_eq!(parsed["error"]["code"], -32700);
    }
}
