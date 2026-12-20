use serde_json::Value;

use crate::domain::agent::mcp::{McpInvocationContext, McpToolDescriptor};
use crate::domain::errors::Result;
use crate::ports::outbound::runtime::store_bounds::StoreBound;

/// Projects selected Stasis tools outward as MCP tools (ADR-0007).
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait McpToolExporter: StoreBound {
    async fn exported_tools(&self) -> Result<Vec<McpToolDescriptor>>;
    async fn invoke_exported(
        &self,
        tool_name: &str,
        input: Value,
        context: McpInvocationContext,
    ) -> Result<Value>;
}
