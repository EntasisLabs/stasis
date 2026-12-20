//! Expose an explicitly selected typed [`StasisJob`] through the [`StasisTool`] interface
//! (Workstream F).
//!
//! # Explicit exposure & security boundary
//!
//! Stasis never exposes registered jobs as tools automatically. Applications opt in
//! per job contract by constructing [`JobTool::<J>::new(runtime)`] and registering it
//! on their [`InMemoryToolRegistry`](crate::application::orchestration::tool_registry::InMemoryToolRegistry).
//!
//! Metadata visibility does not grant execution authority. Use
//! [`JobTool::admission_policy`] to enforce application-specific authorization, quota,
//! or approval rules before any durable job is admitted.
//!
//! # Avoiding worker pool deadlocks
//!
//! The default execution mode is [`JobExecutionMode::Enqueue`], which submits a durable
//! job and returns an admission receipt immediately. Use [`JobExecutionMode::Wait`] only
//! for short-running jobs and **never** inside a job that submits work to the same
//! single-worker queue (which would deadlock waiting for a worker slot).

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use schemars::JsonSchema;
use serde_json::{Value, json};

use crate::application::orchestration::tool_context::ToolContext;
use crate::application::orchestration::tool_registry::StasisTool;
use crate::application::orchestration::tools::{decode_tool_input, json_schema_for};
use crate::application::runtime::job_handle::JobWaitOutcome;
use crate::domain::errors::Result;
use crate::domain::runtime::job::JobState;
use crate::domain::runtime::placement::PlacementConstraints;
use crate::domain::runtime::typed_contract::{RetryPolicy, StasisJob};
use crate::sdk::runtime_sdk::RuntimeSdk;

/// Execution mode for [`JobTool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobExecutionMode {
    /// Submit the durable job and return an admission receipt immediately (default).
    Enqueue,
    /// Submit the durable job and wait up to `timeout` for a terminal outcome.
    ///
    /// If `timeout` expires, the tool returns a structured receipt with `"timed_out": true`
    /// and the durable `job_id` without cancelling the running job.
    Wait { timeout: Duration },
}

/// Application-provided admission policy evaluated after typed input validation and
/// **before** any durable job is submitted.
pub trait JobToolAdmissionPolicy<J: StasisJob>: Send + Sync {
    fn check(&self, input: &J, context: &ToolContext) -> Result<()>;
}

impl<J, F> JobToolAdmissionPolicy<J> for F
where
    J: StasisJob,
    F: Fn(&J, &ToolContext) -> Result<()> + Send + Sync,
{
    fn check(&self, input: &J, context: &ToolContext) -> Result<()> {
        self(input, context)
    }
}

type IdempotencyKeyFn<J> = Arc<dyn Fn(&J, &ToolContext) -> Option<String> + Send + Sync>;

/// Exposes a selected typed [`StasisJob`] `J` through the [`StasisTool`] contract.
pub struct JobTool<J: StasisJob> {
    runtime: RuntimeSdk,
    name: String,
    description: Option<String>,
    input_schema: Option<Value>,
    output_schema: Option<Value>,
    execution_mode: JobExecutionMode,
    poll_interval: Duration,
    queue: Option<String>,
    priority: Option<i32>,
    retry: Option<RetryPolicy>,
    placement: Option<PlacementConstraints>,
    admission_policy: Option<Arc<dyn JobToolAdmissionPolicy<J>>>,
    idempotency_key_fn: Option<IdempotencyKeyFn<J>>,
    _marker: PhantomData<fn() -> J>,
}

impl<J: StasisJob> Clone for JobTool<J> {
    fn clone(&self) -> Self {
        Self {
            runtime: self.runtime.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            input_schema: self.input_schema.clone(),
            output_schema: self.output_schema.clone(),
            execution_mode: self.execution_mode,
            poll_interval: self.poll_interval,
            queue: self.queue.clone(),
            priority: self.priority,
            retry: self.retry.clone(),
            placement: self.placement.clone(),
            admission_policy: self.admission_policy.clone(),
            idempotency_key_fn: self.idempotency_key_fn.clone(),
            _marker: PhantomData,
        }
    }
}

impl<J: StasisJob> JobTool<J> {
    /// Creates a new [`JobTool`] exposing `J` in [`JobExecutionMode::Enqueue`] mode.
    ///
    /// Uses `J::NAME`, `J::description()` / `J::declaration().description`, and any
    /// schemas provided by [`StasisJob::input_schema`] / [`StasisJob::output_schema`].
    pub fn new(runtime: RuntimeSdk) -> Self {
        let declaration = J::declaration();
        let description = declaration
            .description
            .or_else(|| J::description().map(str::to_string));
        Self {
            runtime,
            name: J::NAME.to_string(),
            description,
            input_schema: J::input_schema(),
            output_schema: J::output_schema(),
            execution_mode: JobExecutionMode::Enqueue,
            poll_interval: Duration::from_millis(25),
            queue: None,
            priority: None,
            retry: None,
            placement: None,
            admission_policy: None,
            idempotency_key_fn: None,
            _marker: PhantomData,
        }
    }

    /// Creates a [`JobTool`] and automatically generates input JSON Schema from `J: JsonSchema`
    /// when [`StasisJob::input_schema`] returned `None`.
    pub fn with_json_schema(runtime: RuntimeSdk) -> Self
    where
        J: JsonSchema,
    {
        let mut tool = Self::new(runtime);
        if tool.input_schema.is_none() {
            tool.input_schema = json_schema_for::<J>();
        }
        tool
    }

    /// Overrides the exposed tool name (defaults to `J::NAME`).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Overrides the exposed tool description.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Attaches an explicit input JSON Schema.
    pub fn input_schema(mut self, schema: Value) -> Self {
        self.input_schema = Some(schema);
        self
    }

    /// Attaches an explicit output JSON Schema.
    pub fn output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }

    /// Sets [`JobExecutionMode::Enqueue`] (default) or [`JobExecutionMode::Wait`].
    pub fn execution_mode(mut self, mode: JobExecutionMode) -> Self {
        self.execution_mode = mode;
        self
    }

    /// Sets the store polling interval used in [`JobExecutionMode::Wait`].
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Overrides the target queue from `J::declaration()`.
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    /// Overrides the job priority from `J::declaration()`.
    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Overrides the retry policy from `J::declaration()`.
    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Overrides placement constraints from `J::declaration()`.
    pub fn placement(mut self, placement: PlacementConstraints) -> Self {
        self.placement = Some(placement);
        self
    }

    /// Attaches an application admission policy evaluated before durable submission.
    ///
    /// If the policy returns `Err`, no durable job is created.
    pub fn admission_policy<P: JobToolAdmissionPolicy<J> + 'static>(mut self, policy: P) -> Self {
        self.admission_policy = Some(Arc::new(policy));
        self
    }

    /// Customizes how an idempotency key is derived from the typed payload and [`ToolContext`].
    ///
    /// By default, when `context.invocation_id` is non-empty, `JobTool` derives a stable
    /// idempotency key (`"tool:{tool_name}:{invocation_id}"`) so retries of the same tool
    /// invocation return the original admitted job.
    pub fn idempotency_key_fn<F>(mut self, f: F) -> Self
    where
        F: Fn(&J, &ToolContext) -> Option<String> + Send + Sync + 'static,
    {
        self.idempotency_key_fn = Some(Arc::new(f));
        self
    }

    fn job_state_label(state: JobState) -> &'static str {
        match state {
            JobState::Enqueued => "queued",
            JobState::Leased => "leased",
            JobState::Running => "running",
            JobState::Succeeded => "succeeded",
            JobState::Failed => "failed",
            JobState::DeadLetter => "dead_letter",
            JobState::Canceled => "canceled",
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl<J: StasisJob> StasisTool for JobTool<J> {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    fn input_schema(&self) -> Option<Value> {
        self.input_schema.clone()
    }

    fn output_schema(&self) -> Option<Value> {
        self.output_schema.clone()
    }

    async fn invoke(&self, input: Value) -> Result<Value> {
        self.invoke_with_context(input, ToolContext::default()).await
    }

    async fn invoke_with_context(&self, input: Value, context: ToolContext) -> Result<Value> {
        context.check_cancelled()?;
        let now = self.runtime.clock().now();
        context.check_deadline(now)?;

        // 1. Typed input validation.
        let payload: J = decode_tool_input(&self.name, input)?;

        // 2. Application admission policy (before any durable write).
        if let Some(policy) = self.admission_policy.as_ref() {
            policy.check(&payload, &context)?;
        }

        // 3. Derive idempotency key from custom strategy or stable invocation_id.
        let idempotency_key = match self.idempotency_key_fn.as_ref() {
            Some(f) => f(&payload, &context),
            None if !context.invocation_id.is_empty() => {
                Some(format!("tool:{}:{}", self.name, context.invocation_id))
            }
            None => None,
        };

        // 4. Construct typed submission preserving declaration defaults, overrides, and context.
        let mut builder = self.runtime.enqueue_job(payload);
        if let Some(queue) = self.queue.as_ref() {
            builder = builder.queue(queue.clone());
        }
        if let Some(priority) = self.priority {
            builder = builder.priority(priority);
        }
        if let Some(retry) = self.retry.as_ref() {
            builder = builder.retry(retry.clone());
        }
        if let Some(placement) = self.placement.as_ref() {
            builder = builder.placement(placement.clone());
        }
        if let Some(key) = idempotency_key {
            builder = builder.idempotency_key(key);
        }
        if let Some(correlation_id) = context.correlation_id.as_ref() {
            builder = builder.correlation_id(correlation_id.clone());
        }
        if let Some(causation) = context
            .job_id
            .as_ref()
            .or(context.causation_id.as_ref())
        {
            builder = builder.causation_id(causation.clone());
        }
        if let Some(trace_id) = context.trace_id.as_ref() {
            builder = builder.trace_id(trace_id.clone());
        }

        let handle = builder.submit().await?;
        let job_id = handle.id().to_string();

        match self.execution_mode {
            JobExecutionMode::Enqueue => {
                let status = handle
                    .status()
                    .await?
                    .map(Self::job_state_label)
                    .unwrap_or("missing");
                Ok(json!({
                    "job_id": job_id,
                    "job_type": J::NAME,
                    "contract_version": J::VERSION,
                    "status": status,
                }))
            }
            JobExecutionMode::Wait { timeout } => {
                let effective_timeout = match context.remaining_time(self.runtime.clock().now()) {
                    Some(remaining) => timeout.min(remaining),
                    None => timeout,
                };
                match handle
                    .wait_timeout_with_cancellation(
                        effective_timeout,
                        self.poll_interval,
                        context.cancellation_receiver(),
                    )
                    .await?
                {
                    JobWaitOutcome::Succeeded(output) => Ok(json!({
                        "job_id": job_id,
                        "job_type": J::NAME,
                        "contract_version": J::VERSION,
                        "status": "succeeded",
                        "output": output,
                    })),
                    JobWaitOutcome::Failed { state, error } => Ok(json!({
                        "job_id": job_id,
                        "job_type": J::NAME,
                        "contract_version": J::VERSION,
                        "status": Self::job_state_label(state),
                        "error": error,
                    })),
                    JobWaitOutcome::Canceled { error } => Ok(json!({
                        "job_id": job_id,
                        "job_type": J::NAME,
                        "contract_version": J::VERSION,
                        "status": "canceled",
                        "error": error,
                    })),
                    JobWaitOutcome::TimedOut { state } => Ok(json!({
                        "job_id": job_id,
                        "job_type": J::NAME,
                        "contract_version": J::VERSION,
                        "status": Self::job_state_label(state),
                        "timed_out": true,
                    })),
                    JobWaitOutcome::Missing => Ok(json!({
                        "job_id": job_id,
                        "job_type": J::NAME,
                        "contract_version": J::VERSION,
                        "status": "missing",
                    })),
                }
            }
        }
    }
}
