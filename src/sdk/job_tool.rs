//! Expose an explicitly selected typed [`StasisJob`] through the [`StasisTool`] interface
//! (Workstream F).
//!
//! # Explicit exposure & security boundary
//!
//! Stasis never exposes registered jobs as tools automatically. Applications opt in
//! per job contract by constructing [`JobTool::new`] (`JobTool::<J>::new(runtime)`) and registering it
//! on their [`InMemoryToolRegistry`](crate::application::orchestration::tool_registry::InMemoryToolRegistry).
//!
//! Metadata visibility does not grant execution authority. Use
//! [`JobTool::admission_policy`] to enforce application-specific authorization, quota,
//! or approval rules before any durable job is admitted.
//!
//! # Output schema contracts
//!
//! [`StasisTool::output_schema`] always describes the actual serialized tool receipt:
//! - In [`JobExecutionMode::Enqueue`] mode, it advertises [`JobSubmissionReceipt`].
//! - In [`JobExecutionMode::Wait`] mode, it advertises [`JobCompletionReceipt`] with
//!   the underlying job's output schema embedded into `properties.output` (hoisting any
//!   nested `$ref` definitions into the root document cleanly).
//!
//! # Avoiding worker pool deadlocks
//!
//! The default execution mode is [`JobExecutionMode::Enqueue`], which submits a durable
//! job and returns an admission receipt immediately. Use [`JobExecutionMode::Wait`] only
//! for short-running jobs and **never** inside a job that submits work to the same
//! single-worker queue (which would deadlock waiting for a worker slot).

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::application::orchestration::tool_context::ToolContext;
use crate::application::orchestration::tool_registry::StasisTool;
use crate::application::orchestration::tools::{
    decode_tool_input, encode_tool_output, json_schema_for,
};
use crate::application::runtime::job_handle::JobWaitOutcome;
use crate::domain::errors::Result;
use crate::domain::runtime::job::{JobId, JobState};
use crate::domain::runtime::placement::PlacementConstraints;
use crate::domain::runtime::typed_contract::{RetryPolicy, StasisJob};
use crate::sdk::runtime_sdk::RuntimeSdk;

/// Wire-format lifecycle status reported inside [`JobSubmissionReceipt`] and
/// [`JobCompletionReceipt`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum JobReceiptStatus {
    Queued,
    Leased,
    Running,
    Succeeded,
    Failed,
    DeadLetter,
    Canceled,
    Missing,
}

impl From<JobState> for JobReceiptStatus {
    fn from(state: JobState) -> Self {
        match state {
            JobState::Enqueued => Self::Queued,
            JobState::Leased => Self::Leased,
            JobState::Running => Self::Running,
            JobState::Succeeded => Self::Succeeded,
            JobState::Failed => Self::Failed,
            JobState::DeadLetter => Self::DeadLetter,
            JobState::Canceled => Self::Canceled,
        }
    }
}

/// Serialized receipt returned by [`JobTool`] in [`JobExecutionMode::Enqueue`] mode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct JobSubmissionReceipt {
    pub job_id: JobId,
    pub job_type: String,
    pub contract_version: u32,
    pub status: JobReceiptStatus,
}

/// Serialized receipt returned by [`JobTool`] in [`JobExecutionMode::Wait`] mode.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JobCompletionReceipt<O = Value> {
    pub job_id: JobId,
    pub job_type: String,
    pub contract_version: u32,
    pub status: JobReceiptStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<O>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timed_out: Option<bool>,
}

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
    job_output_schema: Option<Value>,
    custom_output_schema: Option<Value>,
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
            job_output_schema: self.job_output_schema.clone(),
            custom_output_schema: self.custom_output_schema.clone(),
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
    ///
    /// Advertised tool output schemas describe the actual returned receipt
    /// ([`JobSubmissionReceipt`] in enqueue mode; [`JobCompletionReceipt`] with `J`'s
    /// output schema embedded in `properties.output` in wait mode).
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
            job_output_schema: J::output_schema(),
            custom_output_schema: None,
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

    /// Creates a [`JobTool`] and automatically generates a complete input JSON Schema
    /// from `J: JsonSchema` when [`StasisJob::input_schema`] returned `None`.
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

    /// Creates a [`JobTool`] and generates complete input and nested job-output JSON
    /// Schemas from `J: JsonSchema` and `J::Output: JsonSchema` when the job contract
    /// did not already provide them.
    pub fn with_schemas(runtime: RuntimeSdk) -> Self
    where
        J: JsonSchema,
        J::Output: JsonSchema,
    {
        let mut tool = Self::with_json_schema(runtime);
        if tool.job_output_schema.is_none() {
            tool.job_output_schema = json_schema_for::<J::Output>();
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

    /// Attaches an explicit tool output JSON Schema, overriding the mode-derived receipt schema.
    pub fn output_schema(mut self, schema: Value) -> Self {
        self.custom_output_schema = Some(schema);
        self
    }

    /// Attaches an explicit schema for the underlying job's `J::Output`, embedded into
    /// `properties.output` when running in [`JobExecutionMode::Wait`] mode.
    pub fn job_output_schema(mut self, schema: Value) -> Self {
        self.job_output_schema = Some(schema);
        self
    }

    /// Sets [`JobExecutionMode::Enqueue`] (default) or [`JobExecutionMode::Wait`].
    ///
    /// Changing the execution mode immediately updates the advertised receipt output schema
    /// unless a custom override was supplied via [`Self::output_schema`].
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
    /// By default, `JobTool` delegates to [`ToolContext::idempotency_key_for_tool`],
    /// producing an unambiguous scoped key when `context.invocation_id` is non-empty and
    /// `None` (fresh submission per call) for unkeyed direct invocations.
    pub fn idempotency_key_fn<F>(mut self, f: F) -> Self
    where
        F: Fn(&J, &ToolContext) -> Option<String> + Send + Sync + 'static,
    {
        self.idempotency_key_fn = Some(Arc::new(f));
        self
    }

    fn effective_output_schema(&self) -> Option<Value> {
        if let Some(custom) = self.custom_output_schema.as_ref() {
            return Some(custom.clone());
        }
        match self.execution_mode {
            JobExecutionMode::Enqueue => json_schema_for::<JobSubmissionReceipt>(),
            JobExecutionMode::Wait { .. } => {
                let mut envelope = json_schema_for::<JobCompletionReceipt<Value>>()?;
                if let Some(job_out) = self.job_output_schema.as_ref() {
                    embed_job_output_schema(&mut envelope, job_out.clone());
                }
                Some(envelope)
            }
        }
    }
}

/// Embeds a job output JSON Schema into the `output` property of a [`JobCompletionReceipt`]
/// root schema, hoisting any root-level `definitions` / `$defs` into the outer schema's
/// `definitions` map and rewriting `$ref` pointers collision-free.
fn embed_job_output_schema(outer: &mut Value, mut embedded: Value) {
    let Some(outer_obj) = outer.as_object_mut() else {
        return;
    };

    let mut extracted_defs: BTreeMap<String, Value> = BTreeMap::new();
    if let Some(embedded_obj) = embedded.as_object_mut() {
        embedded_obj.remove("$schema");
        for defs_key in ["definitions", "$defs"] {
            if let Some(Value::Object(map)) = embedded_obj.remove(defs_key) {
                for (name, def_schema) in map {
                    extracted_defs.insert(name, def_schema);
                }
            }
        }
    }

    let outer_defs = outer_obj
        .entry("definitions")
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(outer_defs_map) = outer_defs.as_object_mut() else {
        return;
    };

    // Build deterministic collision-free remap table for hoisted definitions.
    let mut rename_map: BTreeMap<String, String> = BTreeMap::new();
    for (orig_name, def_schema) in &extracted_defs {
        let target_name = match outer_defs_map.get(orig_name) {
            None => orig_name.clone(),
            Some(existing) if existing == def_schema => orig_name.clone(),
            Some(_) => {
                let mut candidate = format!("JobOutput_{orig_name}");
                let mut suffix = 2u32;
                while outer_defs_map.contains_key(&candidate)
                    || extracted_defs.contains_key(&candidate)
                    || rename_map.values().any(|v| v == &candidate)
                {
                    candidate = format!("JobOutput_{orig_name}_{suffix}");
                    suffix += 1;
                }
                candidate
            }
        };
        rename_map.insert(orig_name.clone(), target_name);
    }

    rewrite_schema_refs(&mut embedded, &rename_map);
    for (orig_name, mut def_schema) in extracted_defs {
        rewrite_schema_refs(&mut def_schema, &rename_map);
        let target_name = rename_map
            .get(&orig_name)
            .cloned()
            .unwrap_or(orig_name);
        outer_defs_map.insert(target_name, def_schema);
    }

    // Wrap the embedded schema as nullable since `output` is omitted on failure/timeout/cancel.
    let output_prop = serde_json::json!({
        "anyOf": [
            embedded,
            { "type": "null" }
        ]
    });

    if let Some(Value::Object(props)) = outer_obj.get_mut("properties") {
        props.insert("output".to_string(), output_prop);
    }
}

fn rewrite_schema_refs(value: &mut Value, rename_map: &BTreeMap<String, String>) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(ref_str)) = map.get_mut("$ref") {
                let orig_name = ref_str
                    .strip_prefix("#/definitions/")
                    .or_else(|| ref_str.strip_prefix("#/$defs/"));
                if let Some(orig) = orig_name {
                    let target = rename_map.get(orig).map(String::as_str).unwrap_or(orig);
                    *ref_str = format!("#/definitions/{target}");
                }
            }
            for child in map.values_mut() {
                rewrite_schema_refs(child, rename_map);
            }
        }
        Value::Array(items) => {
            for item in items {
                rewrite_schema_refs(item, rename_map);
            }
        }
        _ => {}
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
        self.effective_output_schema()
    }

    async fn invoke(&self, input: Value) -> Result<Value> {
        self.invoke_with_context(input, ToolContext::default())
            .await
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

        // 3. Derive idempotency key from custom strategy or scoped invocation identity.
        let idempotency_key = match self.idempotency_key_fn.as_ref() {
            Some(f) => f(&payload, &context),
            None => context.idempotency_key_for_tool(&self.name),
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
        if let Some(causation) = context.job_id.as_ref().or(context.causation_id.as_ref()) {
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
                    .map(JobReceiptStatus::from)
                    .unwrap_or(JobReceiptStatus::Missing);
                let receipt = JobSubmissionReceipt {
                    job_id,
                    job_type: J::NAME.to_string(),
                    contract_version: J::VERSION,
                    status,
                };
                encode_tool_output(&self.name, receipt)
            }
            JobExecutionMode::Wait { timeout } => {
                let effective_timeout = match context.remaining_time(self.runtime.clock().now()) {
                    Some(remaining) => timeout.min(remaining),
                    None => timeout,
                };
                let receipt: JobCompletionReceipt<J::Output> = match handle
                    .wait_timeout_with_cancellation(
                        effective_timeout,
                        self.poll_interval,
                        context.cancellation_receiver(),
                    )
                    .await?
                {
                    JobWaitOutcome::Succeeded(output) => JobCompletionReceipt {
                        job_id,
                        job_type: J::NAME.to_string(),
                        contract_version: J::VERSION,
                        status: JobReceiptStatus::Succeeded,
                        output: Some(output),
                        error: None,
                        timed_out: None,
                    },
                    JobWaitOutcome::Failed { state, error } => JobCompletionReceipt {
                        job_id,
                        job_type: J::NAME.to_string(),
                        contract_version: J::VERSION,
                        status: JobReceiptStatus::from(state),
                        output: None,
                        error,
                        timed_out: None,
                    },
                    JobWaitOutcome::Canceled { error } => JobCompletionReceipt {
                        job_id,
                        job_type: J::NAME.to_string(),
                        contract_version: J::VERSION,
                        status: JobReceiptStatus::Canceled,
                        output: None,
                        error,
                        timed_out: None,
                    },
                    JobWaitOutcome::TimedOut { state } => JobCompletionReceipt {
                        job_id,
                        job_type: J::NAME.to_string(),
                        contract_version: J::VERSION,
                        status: JobReceiptStatus::from(state),
                        output: None,
                        error: None,
                        timed_out: Some(true),
                    },
                    JobWaitOutcome::Missing => JobCompletionReceipt {
                        job_id,
                        job_type: J::NAME.to_string(),
                        contract_version: J::VERSION,
                        status: JobReceiptStatus::Missing,
                        output: None,
                        error: None,
                        timed_out: None,
                    },
                };
                encode_tool_output(&self.name, receipt)
            }
        }
    }
}
