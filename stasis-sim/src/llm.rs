//! Tool-loop payload and echo tool for the scripted model.
//!
//! [`ScriptedChat`](stasis::infrastructure::llm::scripted_chat::ScriptedChat)
//! lives in `stasis` so it compiles both with and without `llm-genai`.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use stasis::application::orchestration::runtime_job_payloads::ToolLoopJobPayload;
use stasis::application::orchestration::tool_registry::{InMemoryToolRegistry, StasisTool};
use stasis::domain::errors::Result;

pub use stasis::infrastructure::llm::scripted_chat::ScriptedChat;

pub struct EchoTool;

#[async_trait]
impl StasisTool for EchoTool {
    fn name(&self) -> &'static str {
        "sim_echo"
    }

    async fn invoke(&self, input: Value) -> Result<Value> {
        Ok(json!({ "echo": input }))
    }
}

pub fn tool_loop_payload(job_id: &str) -> Result<String> {
    ToolLoopJobPayload {
        user_prompt: format!("sim-job:{job_id} answer"),
        system_prompt: None,
        policy_profile: None,
        model_hint: None,
        reasoning_effort: None,
        tool_name: "sim_echo".into(),
        tool_input: Some(json!({})),
        tool_call_mode: None,
        memory_policy: None,
    }
    .to_payload_ref()
}

pub fn registry() -> Result<Arc<InMemoryToolRegistry>> {
    let tools = Arc::new(InMemoryToolRegistry::default());
    tools.register_tool(EchoTool)?;
    Ok(tools)
}
