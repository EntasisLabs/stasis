//! Scripted chat client for `workflow.stasis.tool_loop` jobs.
//!
//! Responses are a function of the job id embedded in the prompt and the llm
//! seed. No network. Errors, timeouts, and malformed tool calls are included.
//! Heal forces a plain text reply so a retry can finish.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use stasis::application::orchestration::runtime_job_payloads::ToolLoopJobPayload;
use stasis::application::orchestration::tool_registry::{InMemoryToolRegistry, StasisTool};
use stasis::domain::errors::{Result, StasisError};
use stasis::ports::outbound::ai_chat_client::AiChatClient;
use stasis::ports::outbound::portable_chat::{ChatOptions, ChatRequest, ChatResponse, ToolCall};

use crate::clock::SimClock;
use crate::rng::hash_key;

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

enum Mode {
    Text,
    Error,
    Timeout,
    Malformed,
    ToolThenText,
}

pub struct ScriptedChat {
    seed: u64,
    enabled: bool,
    clock: Arc<SimClock>,
    heal: Arc<AtomicBool>,
    calls: Mutex<HashMap<String, u32>>,
}

impl ScriptedChat {
    pub fn new(seed: u64, enabled: bool, clock: Arc<SimClock>, heal: Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self {
            seed,
            enabled,
            clock,
            heal,
            calls: Mutex::new(HashMap::new()),
        })
    }

    fn job_tag(request: &ChatRequest) -> String {
        for message in &request.messages {
            let Some(text) = message.content.as_deref() else {
                continue;
            };
            let Some(at) = text.find("sim-job:") else {
                continue;
            };
            let rest = &text[at + "sim-job:".len()..];
            let id: String = rest
                .chars()
                .take_while(|ch| ch.is_ascii_alphanumeric() || *ch == '-')
                .collect();
            if !id.is_empty() {
                return id;
            }
        }
        "unknown".into()
    }

    fn mode(&self, job: &str) -> Mode {
        if !self.enabled || self.heal.load(Ordering::SeqCst) {
            return Mode::Text;
        }
        match hash_key(job, 0, self.seed) % 5 {
            0 => Mode::Text,
            1 => Mode::Error,
            2 => Mode::Timeout,
            3 => Mode::Malformed,
            _ => Mode::ToolThenText,
        }
    }
}

#[async_trait]
impl AiChatClient for ScriptedChat {
    async fn complete(
        &self,
        request: ChatRequest,
        _options: Option<&ChatOptions>,
    ) -> Result<ChatResponse> {
        let job = Self::job_tag(&request);
        let call = {
            let mut calls = self.calls.lock().expect("llm calls");
            let entry = calls.entry(job.clone()).or_insert(0);
            let call = *entry;
            *entry = entry.saturating_add(1);
            call
        };
        match self.mode(&job) {
            Mode::Text => Ok(ChatResponse {
                text: Some(format!("sim-ok {job}")),
                tool_calls: Vec::new(),
            }),
            Mode::Error => Err(StasisError::PortFailure("simulated llm error".into())),
            Mode::Timeout => {
                if call == 0 {
                    self.clock.advance(3);
                }
                Err(StasisError::PortFailure("simulated llm timeout".into()))
            }
            Mode::Malformed => Ok(ChatResponse {
                text: None,
                tool_calls: vec![ToolCall {
                    call_id: format!("call-{job}"),
                    fn_name: "missing_tool".into(),
                    fn_arguments: Value::String("{".into()),
                }],
            }),
            Mode::ToolThenText if call == 0 => Ok(ChatResponse {
                text: None,
                tool_calls: vec![ToolCall {
                    call_id: format!("call-{job}"),
                    fn_name: "sim_echo".into(),
                    fn_arguments: json!({}),
                }],
            }),
            Mode::ToolThenText => Ok(ChatResponse {
                text: Some(format!("sim-ok {job}")),
                tool_calls: Vec::new(),
            }),
        }
    }
}
