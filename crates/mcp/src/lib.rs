pub trait McpTool {
    fn name(&self) -> &str;
    fn description(&self) -> &str;
    fn call(&self, input: &str) -> Result<String, String>;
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

    pub fn list(&self) -> Vec<(String, String)> {
        self.tools
            .iter()
            .map(|t| (t.name().to_string(), t.description().to_string()))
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

    #[test]
    fn test_registry_register_list_call() {
        let mut reg = ToolRegistry::new();
        reg.register(Box::new(TestTool));

        let list = reg.list();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].0, "test_tool");
        assert_eq!(list[0].1, "A test tool");

        let result = reg.call("test_tool", "hello").unwrap();
        assert_eq!(result, "output: hello");

        let err = reg.call("unknown", "x").unwrap_err();
        assert!(err.contains("not found"));
    }
}
