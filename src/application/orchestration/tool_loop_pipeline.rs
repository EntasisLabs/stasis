use std::sync::Arc;

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
use crate::ports::outbound::portable_chat::{ChatMessage, ChatRequest, ChatTool, ToolResponse};
#[cfg(feature = "llm-genai")]
use genai::chat::{ChatMessage, ChatRequest, ToolResponse};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::application::orchestration::prompt_pipeline::{
    PromptExecutionContext, PromptExecutionPipeline, PromptExecutionRequest,
};
use crate::application::orchestration::tool_registry::ToolRegistry;
use crate::domain::errors::{Result, StasisError};
use crate::ports::outbound::ai_chat_client::StreamDelta;

const DEFAULT_MAX_TOOL_ROUNDS: usize = 10;

#[derive(Clone, Debug, Eq, PartialEq, Default)]
pub enum ToolCallMode {
    #[default]
    Auto,
    Strict,
}

#[derive(Clone, Debug, Serialize)]
pub struct ToolInvocation {
    pub tool_name: String,
    pub tool_input: Value,
    pub tool_output: Value,
}

#[derive(Clone, Debug)]
pub struct ToolLoopExecutionRequest {
    pub user_prompt: String,
    pub system_prompt: Option<String>,
    pub context: PromptExecutionContext,
    pub tool_name: String,
    pub tool_input: Value,
    pub tool_call_mode: ToolCallMode,
}

#[derive(Clone, Debug)]
pub struct ToolLoopExecutionResponse {
    pub text: String,
    pub metadata: PromptExecutionContext,
    pub tool_name: String,
    pub tool_output: Value,
    pub tool_invocations: Vec<ToolInvocation>,
    pub rounds_executed: usize,
    pub termination_reason: String,
}

#[derive(Clone)]
pub struct ToolLoopPipeline {
    prompt_pipeline: PromptExecutionPipeline,
    tool_registry: Arc<dyn ToolRegistry>,
}

#[derive(Clone)]
struct ToolLoopSharedInputs {
    user_prompt: Arc<str>,
    system_prompt: Option<Arc<str>>,
    context: Arc<PromptExecutionContext>,
    selected_tool_name: Arc<str>,
    tool_input: Arc<Value>,
    tool_call_mode: ToolCallMode,
}

impl ToolLoopSharedInputs {
    fn context_clone(&self) -> PromptExecutionContext {
        (*self.context).clone()
    }

    fn selected_tool_name(&self) -> &str {
        &self.selected_tool_name
    }
}

impl ToolLoopPipeline {
    pub fn new(
        prompt_pipeline: PromptExecutionPipeline,
        tool_registry: Arc<dyn ToolRegistry>,
    ) -> Self {
        Self {
            prompt_pipeline,
            tool_registry,
        }
    }

    pub async fn execute(
        &self,
        request: ToolLoopExecutionRequest,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_with_defaults(request, Vec::new(), None).await
    }

    pub async fn execute_with_prior_messages(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_with_defaults(request, prior_messages, None)
            .await
    }

    pub async fn execute_with_stream(
        &self,
        request: ToolLoopExecutionRequest,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_with_defaults(request, Vec::new(), chunk_tx)
            .await
    }

    pub async fn execute_with_stream_prior_messages(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_with_defaults(request, prior_messages, chunk_tx)
            .await
    }

    pub async fn execute_with_stream_prior_messages_max_rounds(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
        max_tool_rounds: usize,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_internal(request, prior_messages, chunk_tx, max_tool_rounds)
            .await
    }

    async fn execute_with_defaults(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_internal(request, prior_messages, chunk_tx, DEFAULT_MAX_TOOL_ROUNDS)
            .await
    }

    async fn execute_internal(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
        max_tool_rounds: usize,
    ) -> Result<ToolLoopExecutionResponse> {
        let ToolLoopExecutionRequest {
            user_prompt,
            system_prompt,
            context,
            tool_name,
            tool_input,
            tool_call_mode,
        } = request;

        let max_tool_rounds = max_tool_rounds.max(1);
        let shared_inputs = ToolLoopSharedInputs {
            user_prompt: Arc::<str>::from(user_prompt),
            system_prompt: system_prompt.map(Arc::<str>::from),
            context: Arc::new(context),
            selected_tool_name: Arc::<str>::from(tool_name),
            tool_input: Arc::new(tool_input),
            tool_call_mode,
        };
        let has_selected_tool = !shared_inputs.selected_tool_name().trim().is_empty();

        let mut messages = Vec::with_capacity(2 + prior_messages.len());
        if let Some(system_prompt) = shared_inputs.system_prompt.as_ref() {
            messages.push(ChatMessage::system(system_prompt.to_string()));
        }
        messages.extend(prior_messages);
        messages.push(ChatMessage::user(shared_inputs.user_prompt.to_string()));

        let mut tools = self.tool_registry.list_tools().await?;
        if has_selected_tool {
            let selected_sanitized =
                sanitize_tool_name_for_model(shared_inputs.selected_tool_name());
            let selected_prefix = format!("{selected_sanitized}_");
            tools.retain(|tool| {
                let tool_name =
                    crate::application::orchestration::tool_registry::tool_advertised_name(tool);
                tool_name == shared_inputs.selected_tool_name()
                    || tool_name == selected_sanitized
                    || tool_name.starts_with(&selected_prefix)
            });
        }

        let mut invocations = Vec::new();
        let mut should_use_legacy_fallback = false;
        let mut fallback_draft_text: Option<String> = None;
        let mut rounds_executed = 0usize;
        if !tools.is_empty() {
            for _ in 0..max_tool_rounds {
                rounds_executed += 1;
                #[cfg(feature = "llm-genai")]
                let chat_request = ChatRequest::new(messages.clone()).with_tools(tools.clone());
                #[cfg(not(feature = "llm-genai"))]
                let chat_request = ChatRequest::new(messages.clone()).with_tools(
                    tools
                        .iter()
                        .map(|tool| ChatTool {
                            name: tool.name.clone(),
                            description: tool.description.clone(),
                            schema: tool.schema.clone(),
                        })
                        .collect(),
                );
                let completion = match chunk_tx {
                    Some(tx) => {
                        self.prompt_pipeline
                            .complete_chat_stream(
                                chat_request,
                                shared_inputs.context_clone(),
                                Some(tx),
                            )
                            .await?
                    }
                    None => {
                        self.prompt_pipeline
                            .complete_chat(chat_request, shared_inputs.context_clone())
                            .await?
                    }
                };
                let response = completion.response;
                let maybe_text = response
                    .first_text()
                    .map(|value| value.trim().to_string())
                    .filter(|value| !value.is_empty());
                let tool_calls = response.clone().into_tool_calls();

                if tool_calls.is_empty() {
                    if invocations.is_empty() && has_selected_tool {
                        if shared_inputs.tool_call_mode == ToolCallMode::Strict {
                            return Err(StasisError::PortFailure(
                                "policy violation: strict tool-call mode expected model tool call but none was returned"
                                    .to_string(),
                            ));
                        }

                        should_use_legacy_fallback = true;
                        fallback_draft_text = maybe_text;
                        break;
                    }

                    if let Some(text) = maybe_text {
                        let last = invocations.last().cloned().unwrap_or(ToolInvocation {
                            tool_name: shared_inputs.selected_tool_name().to_string(),
                            tool_input: (*shared_inputs.tool_input).clone(),
                            tool_output: Value::Null,
                        });

                        return Ok(ToolLoopExecutionResponse {
                            text,
                            metadata: shared_inputs.context_clone(),
                            tool_name: last.tool_name,
                            tool_output: last.tool_output,
                            tool_invocations: invocations,
                            rounds_executed,
                            termination_reason: "model_completed_no_tool_calls".to_string(),
                        });
                    }

                    return Err(StasisError::PortFailure(
                        "chat response was empty after tool loop".to_string(),
                    ));
                }

                messages.push(ChatMessage::from(tool_calls.clone()));
                for call in tool_calls {
                    let mut tool_ctx =
                        crate::application::orchestration::tool_context::ToolContext::new(
                            call.call_id.clone(),
                        );
                    let prompt_ctx = shared_inputs.context_clone();
                    if let Some(correlation_id) = prompt_ctx.correlation_id {
                        tool_ctx = tool_ctx.with_correlation_id(correlation_id);
                    }
                    if let Some(trace_id) = prompt_ctx.trace_id {
                        tool_ctx = tool_ctx.with_trace_id(trace_id);
                    }
                    let tool_output = self
                        .tool_registry
                        .invoke_tool_with_context(&call.fn_name, call.fn_arguments.clone(), tool_ctx)
                        .await?;

                    let tool_output_text = tool_output.to_string();
                    messages.push(ChatMessage::from(ToolResponse::new(
                        call.call_id,
                        tool_output_text,
                    )));
                    invocations.push(ToolInvocation {
                        tool_name: call.fn_name,
                        tool_input: call.fn_arguments,
                        tool_output,
                    });
                }
            }

            if !should_use_legacy_fallback {
                return Err(StasisError::PortFailure(format!(
                    "tool loop exceeded max rounds ({max_tool_rounds}) without final response"
                )));
            }
        }

        if !should_use_legacy_fallback {
            return Err(StasisError::PortFailure(
                "no matching tools available for tool loop execution".to_string(),
            ));
        }

        let draft_text = if let Some(text) = fallback_draft_text {
            text
        } else {
            let mut first_request =
                PromptExecutionRequest::from_user_prompt(shared_inputs.user_prompt.to_string())
                    .with_context(shared_inputs.context_clone());
            if let Some(system_prompt) = shared_inputs.system_prompt.as_ref() {
                first_request = first_request.with_system_prompt(system_prompt.to_string());
            }
            self.prompt_pipeline
                .execute_with_stream(first_request, chunk_tx)
                .await?
                .text
        };
        let mut fallback_ctx = crate::application::orchestration::tool_context::ToolContext::new(
            format!("fallback:{}", shared_inputs.selected_tool_name()),
        );
        let prompt_ctx = shared_inputs.context_clone();
        if let Some(correlation_id) = prompt_ctx.correlation_id {
            fallback_ctx = fallback_ctx.with_correlation_id(correlation_id);
        }
        if let Some(trace_id) = prompt_ctx.trace_id {
            fallback_ctx = fallback_ctx.with_trace_id(trace_id);
        }
        let tool_output = self
            .tool_registry
            .invoke_tool_with_context(
                shared_inputs.selected_tool_name(),
                (*shared_inputs.tool_input).clone(),
                fallback_ctx,
            )
            .await?;

        let synthesis_prompt = build_fallback_synthesis_prompt(
            &shared_inputs.user_prompt,
            &draft_text,
            shared_inputs.selected_tool_name(),
            &tool_output,
        );

        let mut final_request = PromptExecutionRequest::from_user_prompt(synthesis_prompt)
            .with_context(shared_inputs.context_clone());
        if let Some(system_prompt) = shared_inputs.system_prompt.as_ref() {
            final_request = final_request.with_system_prompt(system_prompt.to_string());
        }

        let final_response = self
            .prompt_pipeline
            .execute_with_stream(final_request, chunk_tx)
            .await?;

        let fallback_invocation = ToolInvocation {
            tool_name: shared_inputs.selected_tool_name().to_string(),
            tool_input: (*shared_inputs.tool_input).clone(),
            tool_output: tool_output.clone(),
        };

        Ok(ToolLoopExecutionResponse {
            text: final_response.text,
            metadata: final_response.metadata,
            tool_name: shared_inputs.selected_tool_name().to_string(),
            tool_output,
            tool_invocations: vec![fallback_invocation],
            rounds_executed,
            termination_reason: "legacy_fallback_no_model_tool_call".to_string(),
        })
    }
}

fn build_fallback_synthesis_prompt(
    user_prompt: &str,
    draft_text: &str,
    tool_name: &str,
    tool_output: &Value,
) -> String {
    let tool_output_text = tool_output.to_string();
    let mut prompt = String::with_capacity(
        user_prompt.len() + draft_text.len() + tool_name.len() + tool_output_text.len() + 128,
    );
    prompt.push_str("User request:\n");
    prompt.push_str(user_prompt);
    prompt.push_str("\n\nDraft analysis:\n");
    prompt.push_str(draft_text);
    prompt.push_str("\n\nTool '");
    prompt.push_str(tool_name);
    prompt.push_str("' output JSON:\n");
    prompt.push_str(&tool_output_text);
    prompt.push_str("\n\nProduce final answer grounded in the tool output.");
    prompt
}

fn sanitize_tool_name_for_model(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }

    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "tool".to_string()
    } else {
        trimmed.to_string()
    }
}
