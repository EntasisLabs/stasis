//! Seeded chat client for deterministic simulation.
//!
//! Native `llm-genai` builds and slim `llm-chat` builds use different chat
//! types. The client lives in this crate so those cfgs match the build.
//! A workspace check (genai on) and a sim-only build (genai off) both compile.
//!
//! Replies are a function of the job id embedded in the prompt: text, an
//! error, a timeout, a malformed tool call, or one `sim_echo` call followed
//! by text. `on_timeout` runs once on the first timeout so the sim clock can
//! move. `heal` forces text.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::domain::errors::{Result, StasisError};
use crate::ports::outbound::ai_chat_client::AiChatClient;

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
use crate::ports::outbound::portable_chat::{ChatOptions, ChatRequest, ChatResponse, ToolCall};
#[cfg(feature = "llm-genai")]
use genai::ModelIden;
#[cfg(feature = "llm-genai")]
use genai::adapter::AdapterKind;
#[cfg(feature = "llm-genai")]
use genai::chat::{ChatOptions, ChatRequest, ChatResponse, MessageContent, ToolCall, Usage};

enum Reply {
    Text(String),
    Error(&'static str),
    Tool {
        id: String,
        name: String,
        args: Value,
    },
}

/// Deterministic stand-in for a model.
pub struct ScriptedChat {
    seed: u64,
    enabled: bool,
    heal: Arc<AtomicBool>,
    on_timeout: Arc<dyn Fn() + Send + Sync>,
    calls: Mutex<HashMap<String, u32>>,
}

impl ScriptedChat {
    pub fn new(
        seed: u64,
        enabled: bool,
        heal: Arc<AtomicBool>,
        on_timeout: Arc<dyn Fn() + Send + Sync>,
    ) -> Arc<Self> {
        Arc::new(Self {
            seed,
            enabled,
            heal,
            on_timeout,
            calls: Mutex::new(HashMap::new()),
        })
    }

    fn job_tag(texts: &[String]) -> String {
        for text in texts {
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

    fn reply(&self, job: &str, call: u32) -> Reply {
        if !self.enabled || self.heal.load(Ordering::SeqCst) {
            return Reply::Text(format!("sim-ok {job}"));
        }
        match hash_job(job, self.seed) % 5 {
            0 => Reply::Text(format!("sim-ok {job}")),
            1 => Reply::Error("simulated llm error"),
            2 => {
                if call == 0 {
                    (self.on_timeout)();
                }
                Reply::Error("simulated llm timeout")
            }
            3 => Reply::Tool {
                id: format!("call-{job}"),
                name: "missing_tool".into(),
                args: Value::String("{".into()),
            },
            _ if call == 0 => Reply::Tool {
                id: format!("call-{job}"),
                name: "sim_echo".into(),
                args: json!({}),
            },
            _ => Reply::Text(format!("sim-ok {job}")),
        }
    }
}

fn hash_job(job: &str, seed: u64) -> u64 {
    let mut x = seed;
    for byte in job.bytes() {
        x ^= u64::from(byte);
        x = x.wrapping_mul(0x9e3779b97f4a7c15);
        x ^= x >> 33;
    }
    x
}

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
fn request_texts(request: &ChatRequest) -> Vec<String> {
    request
        .messages
        .iter()
        .filter_map(|message| message.content.clone())
        .collect()
}

#[cfg(feature = "llm-genai")]
fn request_texts(request: &ChatRequest) -> Vec<String> {
    request
        .messages
        .iter()
        .filter_map(|message| message.content.joined_texts())
        .collect()
}

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
fn text_response(text: &str) -> ChatResponse {
    ChatResponse {
        text: Some(text.to_string()),
        tool_calls: Vec::new(),
    }
}

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
fn tool_response(id: String, name: String, args: Value) -> ChatResponse {
    ChatResponse {
        text: None,
        tool_calls: vec![ToolCall {
            call_id: id,
            fn_name: name,
            fn_arguments: args,
        }],
    }
}

#[cfg(feature = "llm-genai")]
fn text_response(text: &str) -> ChatResponse {
    ChatResponse {
        content: MessageContent::from_text(text),
        reasoning_content: None,
        model_iden: ModelIden::new(AdapterKind::OpenAI, "sim"),
        provider_model_iden: ModelIden::new(AdapterKind::OpenAI, "sim"),
        stop_reason: None,
        usage: Usage::default(),
        captured_raw_body: None,
        response_id: None,
    }
}

#[cfg(feature = "llm-genai")]
fn tool_response(id: String, name: String, args: Value) -> ChatResponse {
    ChatResponse {
        content: MessageContent::from_tool_calls(vec![ToolCall {
            call_id: id,
            fn_name: name,
            fn_arguments: args,
            thought_signatures: None,
        }]),
        reasoning_content: None,
        model_iden: ModelIden::new(AdapterKind::OpenAI, "sim"),
        provider_model_iden: ModelIden::new(AdapterKind::OpenAI, "sim"),
        stop_reason: None,
        usage: Usage::default(),
        captured_raw_body: None,
        response_id: None,
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl AiChatClient for ScriptedChat {
    async fn complete(
        &self,
        request: ChatRequest,
        _options: Option<&ChatOptions>,
    ) -> Result<ChatResponse> {
        // Suspension point for the sim scheduler. With no hook this is ready
        // on the same poll, so a production caller does not observe a yield.
        crate::infrastructure::runtime::task_seam::coop_yield().await;
        let job = Self::job_tag(&request_texts(&request));
        let call = {
            let mut calls = self.calls.lock().expect("scripted chat calls");
            let entry = calls.entry(job.clone()).or_insert(0);
            let current = *entry;
            *entry = entry.saturating_add(1);
            current
        };
        match self.reply(&job, call) {
            Reply::Text(text) => Ok(text_response(&text)),
            Reply::Error(message) => Err(StasisError::PortFailure(message.into())),
            Reply::Tool { id, name, args } => Ok(tool_response(id, name, args)),
        }
    }
}
