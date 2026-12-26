use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
use crate::ports::outbound::portable_chat::{
    ChatMessage, ChatRequest, ChatTool, ToolCall, ToolResponse,
};
#[cfg(feature = "llm-genai")]
use genai::chat::{ChatMessage, ChatRequest, ToolCall, ToolResponse};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::application::orchestration::prompt_pipeline::{
    PromptChatCompletion, PromptExecutionContext, PromptExecutionPipeline, PromptExecutionRequest,
};
use crate::application::orchestration::tool_context::ToolContext;
use crate::application::orchestration::tool_registry::ToolRegistry;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::Job;
use crate::ports::outbound::ai_chat_client::StreamDelta;

const DEFAULT_MAX_TOOL_ROUNDS: usize = 10;

/// Stable execution scope bound to one [`ToolLoopPipeline`] orchestration run.
///
/// Durable job handlers pass [`ToolLoopExecutionScope::from_job`] so retries of the same
/// durable orchestration job retain stable tool invocation identities, while standalone
/// runs receive a fresh collision-resistant ephemeral scope automatically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolLoopExecutionScope {
    pub execution_scope: String,
    pub job_id: Option<String>,
    pub attempt: Option<u32>,
}

impl ToolLoopExecutionScope {
    pub fn new(execution_scope: impl Into<String>) -> Self {
        Self {
            execution_scope: execution_scope.into(),
            job_id: None,
            attempt: None,
        }
    }

    pub fn from_job(job: &Job) -> Self {
        Self {
            execution_scope: format!("job:{}:inc:{}", job.id, job.incarnation),
            job_id: Some(job.id.clone()),
            attempt: Some(job.attempts.saturating_add(1)),
        }
    }

    pub fn sub_scope(&self, label: &str, id: &str) -> Self {
        Self {
            execution_scope: format!("{}:{label}:{id}", self.execution_scope),
            job_id: self.job_id.clone(),
            attempt: self.attempt,
        }
    }

    pub fn with_job_id(mut self, job_id: impl Into<String>) -> Self {
        self.job_id = Some(job_id.into());
        self
    }

    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
    }
}

fn allocate_ephemeral_execution_scope() -> String {
    static PROCESS_SALT: OnceLock<(u64, u64)> = OnceLock::new();
    static RUN_SEQ: AtomicU64 = AtomicU64::new(1);

    let (hi, lo) = *PROCESS_SALT.get_or_init(|| {
        let mut h1 = RandomState::new().build_hasher();
        h1.write(b"stasis.tool_loop.scope.hi");
        let mut h2 = RandomState::new().build_hasher();
        h2.write(b"stasis.tool_loop.scope.lo");
        (h1.finish(), h2.finish())
    });
    let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("tool-loop:{hi:016x}{lo:016x}:{seq}")
}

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

/// Persist with the host transcript and execution scope at a completed round boundary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct ToolLoopCounters {
    pub rounds: usize,
    pub batches: usize,
    /// Last reserved sequence, including skipped calls in an approved batch.
    pub invocation_seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoundDecision {
    Continue,
    Finish,
    Pause,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolLoopStop {
    Finished,
    Paused,
    RoundLimit,
    BatchLimit,
    Uncertain,
}

/// Approve the entire batch or reject every call before dispatch.
pub enum BatchPlan {
    Serial,
    Parallel,
    Reject(Value),
}

#[derive(Debug)]
pub enum ToolOutcome {
    Output(Value),
    Recoverable(Value),
    Uncertain(StasisError),
    /// Batch limit reached or an earlier serial call had an uncertain outcome.
    Skipped,
}

/// Host owns history, including provider reasoning and tool receipts. Compile a new
/// view each round; the pipeline never appends to or trims that view. Streaming
/// deltas are forwarded as received, not emitted again at the round boundary.
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait ToolLoopHost: crate::ports::outbound::runtime::store_bounds::StoreBound {
    async fn request(
        &mut self,
        counters: ToolLoopCounters,
    ) -> Result<(ChatRequest, PromptExecutionContext)>;

    /// Validate IDs, arguments and current permissions for all calls before approving.
    async fn prepare(&mut self, calls: &[ToolCall]) -> Result<BatchPlan>;

    /// Return a model-safe receipt only for known, correctable failures.
    fn recover(&self, _call: &ToolCall, _error: &StasisError) -> Option<Value> {
        None
    }

    /// Called after text or a settled batch, in provider order. Uncertainty and
    /// batch exhaustion force a stop regardless of the requested decision.
    async fn after_round(
        &mut self,
        counters: ToolLoopCounters,
        completion: PromptChatCompletion,
        outcomes: Vec<(ToolCall, ToolOutcome)>,
    ) -> RoundDecision;
}

struct DefaultRounds {
    messages: Vec<ChatMessage>,
    tools: Vec<crate::application::orchestration::tool_registry::Tool>,
    context: PromptExecutionContext,
    invocations: Vec<ToolInvocation>,
    text: Option<String>,
    error: Option<StasisError>,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl ToolLoopHost for DefaultRounds {
    async fn request(
        &mut self,
        _: ToolLoopCounters,
    ) -> Result<(ChatRequest, PromptExecutionContext)> {
        #[cfg(feature = "llm-genai")]
        let tools = self.tools.clone();
        #[cfg(not(feature = "llm-genai"))]
        let tools = self
            .tools
            .iter()
            .map(|tool| ChatTool {
                name: tool.name.clone(),
                description: tool.description.clone(),
                schema: tool.schema.clone(),
            })
            .collect();
        Ok((
            ChatRequest::new(self.messages.clone()).with_tools(tools),
            self.context.clone(),
        ))
    }

    async fn prepare(&mut self, _: &[ToolCall]) -> Result<BatchPlan> {
        Ok(BatchPlan::Serial)
    }

    async fn after_round(
        &mut self,
        _: ToolLoopCounters,
        completion: PromptChatCompletion,
        outcomes: Vec<(ToolCall, ToolOutcome)>,
    ) -> RoundDecision {
        if outcomes.is_empty() {
            self.text = completion
                .response
                .first_text()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            return RoundDecision::Finish;
        }
        self.messages
            .push(ChatMessage::from(completion.response.into_tool_calls()));
        for (call, outcome) in outcomes {
            let tool_output = match outcome {
                ToolOutcome::Output(output) => output,
                ToolOutcome::Uncertain(error) => {
                    self.error = Some(error);
                    return RoundDecision::Finish;
                }
                _ => unreachable!("default serial policy never rejects or recovers"),
            };
            self.messages.push(ChatMessage::from(ToolResponse::new(
                call.call_id,
                tool_output.to_string(),
            )));
            self.invocations.push(ToolInvocation {
                tool_name: call.fn_name,
                tool_input: call.fn_arguments,
                tool_output,
            });
        }
        RoundDecision::Continue
    }
}

impl ToolLoopPipeline {
    /// Run with absolute limits (zero permits none). Resume a pause with the same
    /// scope, counters, limits and host history. Never retry an uncertain effect.
    /// A batch consumes budget even if rejected; a final text round needs no batch.
    /// Request, inference and preparation errors propagate without retry. Counters
    /// alone are not a checkpoint: persist only settled history, never in-flight work.
    pub async fn execute_controlled(
        &self,
        host: &mut dyn ToolLoopHost,
        scope: &ToolLoopExecutionScope,
        counters: &mut ToolLoopCounters,
        max_rounds: usize,
        max_batches: usize,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
    ) -> Result<ToolLoopStop> {
        while counters.rounds < max_rounds {
            let (request, context) = host.request(*counters).await?;
            counters.rounds += 1;
            let completion = match chunk_tx {
                Some(tx) => {
                    self.prompt_pipeline
                        .complete_chat_stream(request, context, Some(tx))
                        .await?
                }
                None => self.prompt_pipeline.complete_chat(request, context).await?,
            };
            let calls = completion.response.clone().into_tool_calls();
            let mut forced = None;
            let outcomes = if calls.is_empty() {
                Vec::new()
            } else if counters.batches >= max_batches {
                forced = Some(ToolLoopStop::BatchLimit);
                calls
                    .into_iter()
                    .map(|call| (call, ToolOutcome::Skipped))
                    .collect()
            } else {
                counters.batches += 1;
                let plan = host.prepare(&calls).await?;
                self.dispatch_batch(host, scope, counters, &completion.metadata, calls, plan)
                    .await?
            };
            if outcomes
                .iter()
                .any(|(_, result)| matches!(result, ToolOutcome::Uncertain(_)))
            {
                forced = Some(ToolLoopStop::Uncertain);
            }
            let decision = host.after_round(*counters, completion, outcomes).await;
            if let Some(stop) = forced {
                return Ok(stop);
            }
            match decision {
                RoundDecision::Continue => (),
                RoundDecision::Finish => return Ok(ToolLoopStop::Finished),
                RoundDecision::Pause => return Ok(ToolLoopStop::Paused),
            }
        }
        Ok(ToolLoopStop::RoundLimit)
    }

    async fn dispatch_batch(
        &self,
        host: &dyn ToolLoopHost,
        scope: &ToolLoopExecutionScope,
        counters: &mut ToolLoopCounters,
        context: &PromptExecutionContext,
        calls: Vec<ToolCall>,
        plan: BatchPlan,
    ) -> Result<Vec<(ToolCall, ToolOutcome)>> {
        use futures_util::{FutureExt, future::join_all};
        if let BatchPlan::Reject(receipt) = plan {
            return Ok(calls
                .into_iter()
                .map(|call| (call, ToolOutcome::Recoverable(receipt.clone())))
                .collect());
        }
        let base = counters.invocation_seq;
        counters.invocation_seq = base
            .checked_add(calls.len() as u64)
            .ok_or_else(|| StasisError::PortFailure("tool invocation sequence exhausted".into()))?;
        let round = counters.rounds;
        let invoke = |(index, call): (usize, ToolCall)| async move {
            let seq = base + index as u64 + 1;
            let id = format!("round:{round}:seq:{seq}:call:{}", call.call_id);
            let ctx = Self::build_tool_context(id, scope, context.clone());
            let effect = async {
                self.tool_registry
                    .invoke_tool_with_context(&call.fn_name, call.fn_arguments.clone(), ctx)
                    .await
            };
            let outcome = match std::panic::AssertUnwindSafe(effect).catch_unwind().await {
                Ok(Ok(output)) => ToolOutcome::Output(output),
                Ok(Err(error)) => match host.recover(&call, &error) {
                    Some(receipt) => ToolOutcome::Recoverable(receipt),
                    None => ToolOutcome::Uncertain(error),
                },
                Err(_) => ToolOutcome::Uncertain(StasisError::PortFailure(
                    "tool panicked during dispatch".into(),
                )),
            };
            (call, outcome)
        };
        if matches!(plan, BatchPlan::Parallel) {
            return Ok(join_all(calls.into_iter().enumerate().map(invoke)).await);
        }
        let mut results = Vec::with_capacity(calls.len());
        let mut stopped = false;
        for (index, call) in calls.into_iter().enumerate() {
            if stopped {
                results.push((call, ToolOutcome::Skipped));
                continue;
            }
            let result = invoke((index, call)).await;
            stopped = matches!(result.1, ToolOutcome::Uncertain(_));
            results.push(result);
        }
        Ok(results)
    }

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

    pub async fn execute_scoped(
        &self,
        request: ToolLoopExecutionRequest,
        scope: ToolLoopExecutionScope,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_internal(
            request,
            Vec::new(),
            None,
            DEFAULT_MAX_TOOL_ROUNDS,
            Some(scope),
        )
        .await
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
        self.execute_internal(request, prior_messages, chunk_tx, max_tool_rounds, None)
            .await
    }

    pub async fn execute_scoped_with_stream_prior_messages_max_rounds(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
        max_tool_rounds: usize,
        scope: ToolLoopExecutionScope,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_internal(
            request,
            prior_messages,
            chunk_tx,
            max_tool_rounds,
            Some(scope),
        )
        .await
    }

    async fn execute_with_defaults(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
    ) -> Result<ToolLoopExecutionResponse> {
        self.execute_internal(
            request,
            prior_messages,
            chunk_tx,
            DEFAULT_MAX_TOOL_ROUNDS,
            None,
        )
        .await
    }

    async fn execute_internal(
        &self,
        request: ToolLoopExecutionRequest,
        prior_messages: Vec<ChatMessage>,
        chunk_tx: Option<&mpsc::Sender<StreamDelta>>,
        max_tool_rounds: usize,
        scope: Option<ToolLoopExecutionScope>,
    ) -> Result<ToolLoopExecutionResponse> {
        let ToolLoopExecutionRequest {
            user_prompt,
            system_prompt,
            context,
            tool_name,
            tool_input,
            tool_call_mode,
        } = request;

        let run_scope = scope
            .unwrap_or_else(|| ToolLoopExecutionScope::new(allocate_ephemeral_execution_scope()));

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

        if tools.is_empty() {
            return Err(StasisError::PortFailure(
                "no matching tools available for tool loop execution".to_string(),
            ));
        }
        let mut host = DefaultRounds {
            messages,
            tools,
            context: shared_inputs.context_clone(),
            invocations: Vec::new(),
            text: None,
            error: None,
        };
        let mut counters = ToolLoopCounters::default();
        let stop = self
            .execute_controlled(
                &mut host,
                &run_scope,
                &mut counters,
                max_tool_rounds,
                max_tool_rounds,
                chunk_tx,
            )
            .await?;
        if let Some(error) = host.error {
            return Err(error);
        }
        if stop == ToolLoopStop::RoundLimit {
            return Err(StasisError::PortFailure(format!(
                "tool loop exceeded max rounds ({max_tool_rounds}) without final response"
            )));
        }
        let rounds_executed = counters.rounds;
        let invocations = host.invocations;
        if !invocations.is_empty() || !has_selected_tool {
            let text = host.text.ok_or_else(|| {
                StasisError::PortFailure("chat response was empty after tool loop".to_string())
            })?;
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
        if shared_inputs.tool_call_mode == ToolCallMode::Strict {
            return Err(StasisError::PortFailure(
                "policy violation: strict tool-call mode expected model tool call but none was returned".to_string(),
            ));
        }
        let draft_text = if let Some(text) = host.text {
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
        let invocation_seq = counters.invocation_seq.saturating_add(1);
        let fallback_invocation_id = format!(
            "fallback:seq:{invocation_seq}:tool:{}",
            shared_inputs.selected_tool_name()
        );
        let fallback_ctx = Self::build_tool_context(
            fallback_invocation_id,
            &run_scope,
            shared_inputs.context_clone(),
        );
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

    fn build_tool_context(
        invocation_id: String,
        run_scope: &ToolLoopExecutionScope,
        prompt_ctx: PromptExecutionContext,
    ) -> ToolContext {
        let mut tool_ctx =
            ToolContext::new(invocation_id).with_execution_scope(run_scope.execution_scope.clone());
        if let Some(job_id) = run_scope.job_id.as_ref() {
            tool_ctx = tool_ctx.with_job_id(job_id.clone());
        }
        if let Some(attempt) = run_scope.attempt {
            tool_ctx = tool_ctx.with_attempt(attempt);
        }
        if let Some(correlation_id) = prompt_ctx.correlation_id {
            tool_ctx = tool_ctx.with_correlation_id(correlation_id);
        }
        if let Some(trace_id) = prompt_ctx.trace_id {
            tool_ctx = tool_ctx.with_trace_id(trace_id);
        }
        tool_ctx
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
