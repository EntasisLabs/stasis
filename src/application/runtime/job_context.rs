use std::collections::BTreeSet;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::watch;

use crate::application::runtime::job_continuation::ContinuationBuilder;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::durable_wait::{DurableWaitRecord, DurableWaitStatus};
use crate::domain::runtime::job::{Job, NewJob};
use crate::domain::runtime::outbox::{OutboxEvent, OutboxStatus, RuntimeEvent, RuntimeEventType};
use crate::domain::runtime::resource_lease::FencingToken;
use crate::domain::runtime::typed_contract::{StasisEvent, StasisJob, TypedJobEnvelope};
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::durable_wait_store::DurableWaitStore;
use crate::ports::outbound::runtime::id_generator::IdGenerator;
use crate::ports::outbound::runtime::job_continuation_store::JobContinuationStore;
use crate::ports::outbound::runtime::job_store::JobStore;
use crate::ports::outbound::runtime::outbox_store::OutboxStore;
use crate::workload_cache::WorkloadCache;

#[derive(Debug)]
pub enum JobConsumeError {
    /// Run the job again. `after` replaces the backoff delay. `None` uses the job's retry policy.
    /// The attempt still counts, and the job dead-letters when attempts are exhausted.
    Retry {
        after: Option<Duration>,
        message: String,
    },
    Deferred {
        scheduled_at: DateTime<Utc>,
        message: String,
    },
    Fatal(String),
    Timeout(String),
    Cancelled,
    Port(StasisError),
}

impl JobConsumeError {
    pub fn retry(message: impl std::fmt::Display) -> Self {
        Self::Retry {
            after: None,
            message: message.to_string(),
        }
    }

    pub fn retry_after(after: Duration, message: impl std::fmt::Display) -> Self {
        Self::Retry {
            after: Some(after),
            message: message.to_string(),
        }
    }
}

impl From<StasisError> for JobConsumeError {
    fn from(value: StasisError) -> Self {
        Self::Port(value)
    }
}

impl From<anyhow::Error> for JobConsumeError {
    fn from(value: anyhow::Error) -> Self {
        match value.downcast::<JobConsumeError>() {
            Ok(err) => err,
            Err(err) => match err.downcast::<StasisError>() {
                Ok(err) => Self::Port(err),
                Err(err) => Self::retry(err),
            },
        }
    }
}

impl std::fmt::Display for JobConsumeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retry { message, .. } => write!(f, "{message}"),
            Self::Deferred { message, .. } => write!(f, "deferred: {message}"),
            Self::Fatal(message) => write!(f, "{message}"),
            Self::Timeout(message) => write!(f, "{message}"),
            Self::Cancelled => write!(f, "job cancelled"),
            Self::Port(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for JobConsumeError {}

#[cfg(test)]
mod consume_error_tests {
    use super::{JobConsumeError, JobResult};

    fn boom() -> anyhow::Result<()> {
        Err(anyhow::anyhow!("gateway down"))
    }

    fn consume() -> JobResult<()> {
        boom()?;
        Ok(())
    }

    #[test]
    fn anyhow_question_mark_is_a_retry() {
        match consume() {
            Err(JobConsumeError::Retry {
                after: None,
                message,
            }) => {
                assert!(message.contains("gateway down"));
            }
            other => panic!("expected retry, got {other:?}"),
        }
    }
}

pub type JobResult<T> = std::result::Result<T, JobConsumeError>;

#[derive(Clone)]
pub struct JobContextServices {
    pub job_store: Arc<dyn JobStore>,
    pub outbox_store: Arc<dyn OutboxStore>,
    pub wait_store: Arc<dyn DurableWaitStore>,
    pub continuation_store: Arc<dyn JobContinuationStore>,
    pub clock: Arc<dyn Clock>,
    pub id_generator: Arc<dyn IdGenerator>,
    pub app_services: Arc<super::service_map::ServiceMap>,
}

#[derive(Clone)]
pub struct JobContext {
    pub job_id: String,
    pub attempt: u32,
    pub correlation_id: String,
    pub causation_id: Option<String>,
    pub cancellation: watch::Receiver<bool>,
    pub deadline: Option<DateTime<Utc>>,
    pub fencing_token: Option<FencingToken>,
    pub execution_grant: Option<crate::application::runtime::execution_commit::ExecutionGrant>,
    lease_seconds: i64,
    job: Job,
    services: JobContextServices,
    app_services: Arc<super::service_map::ServiceMap>,
    /// Step names resolved in this handler invocation. A second use is a fatal error.
    ///
    /// `Mutex` rather than `RefCell` so `&JobContext` stays `Sync` and wait futures stay `Send`.
    seen_steps: Arc<Mutex<BTreeSet<String>>>,
    workload_cache: Option<WorkloadCache>,
}

impl JobContext {
    pub fn new(
        job: &Job,
        worker_id: impl Into<String>,
        cancellation: watch::Receiver<bool>,
        services: JobContextServices,
        lease_seconds: i64,
    ) -> Self {
        let worker_id = worker_id.into();
        let execution_grant = crate::domain::runtime::execution::ExecutionGrant::from_job(job)
            .filter(|grant| {
                grant.owner == worker_id
                    && grant.epoch != 0
                    && matches!(
                        job.state,
                        crate::domain::runtime::job::JobState::Leased
                            | crate::domain::runtime::job::JobState::Running
                    )
            });
        Self {
            job_id: job.id.clone(),
            attempt: job.attempts.saturating_add(1),
            correlation_id: job.correlation_id.clone(),
            causation_id: Some(job.causation_id.clone()),
            cancellation,
            deadline: None,
            fencing_token: execution_grant
                .as_ref()
                .map(|grant| FencingToken(grant.epoch)),
            execution_grant,
            lease_seconds,
            job: job.clone(),
            app_services: services.app_services.clone(),
            services,
            seen_steps: Arc::new(Mutex::new(BTreeSet::new())),
            workload_cache: None,
        }
    }

    pub(crate) fn with_workload_cache(mut self, cache: Option<WorkloadCache>) -> Self {
        self.workload_cache = cache;
        self
    }

    /// Returns the durable job's distributed trace identifier.
    pub fn trace_id(&self) -> &str {
        &self.job.trace_id
    }

    /// Returns the monotonic incarnation identifier of the durable job.
    pub fn incarnation(&self) -> u64 {
        self.job.incarnation
    }

    /// Returns a stable execution scope identifier for this durable job incarnation.
    ///
    /// Retries of the same job incarnation share the same execution scope, while a
    /// deleted-and-recreated job sharing the same `job_id` receives a new scope.
    pub fn execution_scope(&self) -> String {
        format!("job:{}:inc:{}", self.job_id, self.job.incarnation)
    }

    /// Creates a [`ToolContext`](crate::application::orchestration::tool_context::ToolContext)
    /// propagating this job's identity, execution scope, attempt number, correlation,
    /// causation, trace ID, deadline, and cooperative cancellation channel.
    pub fn tool_context(
        &self,
        invocation_id: impl Into<String>,
    ) -> crate::application::orchestration::tool_context::ToolContext {
        crate::application::orchestration::tool_context::ToolContext::from_job_context(
            invocation_id,
            self,
        )
    }

    /// The explicitly configured workload cache, if present. No jobs are cached automatically.
    pub fn workload_cache(&self) -> Option<&WorkloadCache> {
        self.workload_cache.as_ref()
    }

    /// Cache a successful load if configured; otherwise call the loader directly.
    pub async fn load_cached<E, F>(
        &self,
        key: &str,
        load: impl FnOnce() -> F,
    ) -> std::result::Result<Arc<[u8]>, E>
    where
        F: Future<Output = std::result::Result<Vec<u8>, E>>,
    {
        match self.workload_cache() {
            Some(cache) => cache.get_or_try_insert_with(key, load).await,
            None => load().await.map(Arc::from),
        }
    }

    /// Service registered on the runtime builder.
    pub fn service<T>(&self) -> JobResult<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.app_services.get::<T>().ok_or_else(|| {
            JobConsumeError::Fatal(format!(
                "service {} is not registered",
                std::any::type_name::<T>()
            ))
        })
    }

    /// The builder's service map. A per-message factory uses this to construct a consumer.
    pub fn services(&self) -> &super::service_map::ServiceMap {
        &self.app_services
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.services.clock.now()
    }

    pub fn clock(&self) -> &dyn Clock {
        self.services.clock.as_ref()
    }

    pub(crate) fn lease_seconds(&self) -> i64 {
        self.lease_seconds
    }

    pub async fn heartbeat(&self) -> Result<()> {
        let grant = self
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        self.services
            .job_store
            .heartbeat_granted(grant, self.services.clock.now(), self.lease_seconds, None)
            .await
    }
    pub async fn progress<T: Serialize>(&self, value: T) -> Result<()> {
        let grant = self
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        let progress =
            serde_json::to_string(&value).map_err(|e| StasisError::PortFailure(e.to_string()))?;
        self.services
            .job_store
            .heartbeat_granted(
                grant,
                self.services.clock.now(),
                self.lease_seconds,
                Some(progress),
            )
            .await
    }

    /// Cleanup-only authority exists only after native cancellation. Evidence is retained for
    /// this retired execution; it cannot change the job state, output or newer attempt.
    pub async fn acknowledge_cleanup<T: Serialize>(
        &self,
        evidence: T,
    ) -> Result<crate::application::runtime::execution_commit::CommitResult> {
        let grant = self
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        let json = serde_json::to_string(&evidence)
            .map_err(|e| StasisError::PortFailure(e.to_string()))?;
        self.services
            .job_store
            .acknowledge_cleanup(grant, json)
            .await
    }

    pub async fn publish<E: StasisEvent>(&self, event: E) -> Result<()> {
        let payload = serde_json::to_string(&event)
            .map_err(|err| StasisError::PortFailure(format!("serialize published event: {err}")))?;
        let now = self.services.clock.now();
        let event_id = self
            .services
            .id_generator
            .allocate(&format!("evt-{}", self.job_id))
            .await?;
        let grant = self
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        self.services
            .job_store
            .publish_granted(
                grant,
                OutboxEvent {
                    event_id,
                    status: OutboxStatus::Pending,
                    publish_attempts: 0,
                    published_at: None,
                    next_attempt_at: None,
                    last_publish_error: None,
                    claimed_by: None,
                    claim_expires_at: None,
                    claim_token: 0,
                    event: RuntimeEvent {
                        event_type: RuntimeEventType::JobPublished,
                        job_id: self.job_id.clone(),
                        thread_id: None,
                        correlation_id: self.correlation_id.clone(),
                        causation_id: self.job_id.clone(),
                        trace_id: self.job.trace_id.clone(),
                        input_provenance: self.job.input_provenance.clone(),
                        output_provenance: None,
                        execution_id: None,
                        input_memory_query_id: None,
                        input_memory_query_fingerprint: None,
                        output_memory_node_id: None,
                        retrieval_path: None,
                        occurred_at: now,
                        message: Some(format!("{}:{payload}", E::NAME)),
                    },
                },
            )
            .await
    }

    pub async fn enqueue<T: StasisJob>(&self, payload: T) -> Result<String> {
        let declared = T::declaration();
        let envelope = TypedJobEnvelope {
            version: T::VERSION,
            payload,
        };
        let payload_ref = serde_json::to_string(&envelope)
            .map_err(|err| StasisError::PortFailure(format!("serialize child job: {err}")))?;
        let now = self.services.clock.now();
        let id = self.services.id_generator.allocate("job").await?;
        let grant = self
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        self.services
            .job_store
            .stage_child(
                grant,
                NewJob {
                    id: id.clone(),
                    queue: declared.queue,
                    job_type: T::NAME.to_string(),
                    payload_ref,
                    priority: declared.priority,
                    max_attempts: declared.retry.max_attempts,
                    idempotency_key: format!("idem-{id}"),
                    correlation_id: self.correlation_id.clone(),
                    causation_id: self.job_id.clone(),
                    trace_id: self.job.trace_id.clone(),
                    input_provenance: self.job.input_provenance.clone(),
                    placement: declared.placement,
                    scheduled_at: now,
                    backoff_policy: declared.retry.backoff,
                }
                .into_job(),
            )
            .await?;
        Ok(id)
    }

    /// Register a child that runs after this job reaches `trigger` (default: succeeded).
    pub fn continue_with<C: StasisJob>(&self, child: C) -> ContinuationBuilder<C> {
        ContinuationBuilder::new(
            self.job_id.clone(),
            child,
            self.services.clock.clone(),
            self.services.id_generator.clone(),
            self.services.job_store.clone(),
            self.services.continuation_store.clone(),
        )
        .execution_grant(self.execution_grant.clone())
    }

    pub async fn parent_job_id(&self) -> Result<Option<String>> {
        Ok(self
            .services
            .continuation_store
            .get_by_child(&self.job_id)
            .await?
            .map(|record| record.parent_job_id))
    }

    pub async fn parent_output_json(&self) -> Result<Option<String>> {
        Ok(self
            .services
            .continuation_store
            .get_by_child(&self.job_id)
            .await?
            .and_then(|record| record.parent_output_json))
    }

    /// Stable provider idempotency key for `name` at the job's current step generation.
    ///
    /// The key does not change when the handler re-enters after a wait, a retry, or a
    /// crash that lost the result commit. [`replay_dead_letter`](crate::application::runtime::store_runtime::StoreRuntime::replay_dead_letter_resetting_steps)
    /// with a step reset bumps the generation, and the key changes with it.
    pub async fn step_key(&self, name: &str) -> JobResult<String> {
        validate_step_name(name)?;
        let generation = self
            .services
            .job_store
            .step_generation(&self.job_id)
            .await?;
        Ok(crate::domain::runtime::step::step_provider_key(
            &self.job_id,
            generation,
            name,
        ))
    }

    /// Run `body` once for `name`. A later entry of this job returns the stored result
    /// and does not call `body`.
    ///
    /// The result is committed on its own, before this future resolves. It is not
    /// written in the same transaction as the job's later success, retry, or wait.
    /// If the process dies after `body` returns and before that commit, the next
    /// entry runs `body` again. Pass [`StepKey::key`](StepKey::key) to the provider
    /// so that retry is the same charge.
    ///
    /// A second call with the same name in one handler invocation is a fatal error.
    /// Names are the identity: reordering steps does not invalidate stored results,
    /// and a completed step is not re-run when its closure changes.
    ///
    /// A failure from `body` is not stored. The job's retry policy applies. There is
    /// no per-step retry policy.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn step<'a, T, F, Fut>(&'a self, name: &'a str, body: F) -> StepFuture<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: FnOnce(StepKey) -> Fut + Send + 'a,
        Fut: Future<Output = JobResult<T>> + Send + 'a,
    {
        Box::pin(self.run_step(name, body))
    }

    /// Run `body` once for `name`. See the native [`JobContext::step`] docs.
    ///
    /// On `wasm32` the returned future is not `Send`, matching the store traits.
    #[cfg(target_arch = "wasm32")]
    pub fn step<'a, T, F, Fut>(&'a self, name: &'a str, body: F) -> StepFuture<'a, T>
    where
        T: Serialize + DeserializeOwned + 'static,
        F: FnOnce(StepKey) -> Fut + 'a,
        Fut: Future<Output = JobResult<T>> + 'a,
    {
        Box::pin(self.run_step(name, body))
    }

    async fn run_step<T, F, Fut>(&self, name: &str, body: F) -> JobResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(StepKey) -> Fut,
        Fut: Future<Output = JobResult<T>>,
    {
        validate_step_name(name)?;
        {
            let mut seen = self
                .seen_steps
                .lock()
                .map_err(|_| JobConsumeError::Fatal("step name set lock poisoned".into()))?;
            if !seen.insert(name.to_string()) {
                return Err(JobConsumeError::Fatal(format!(
                    "step `{name}` was already used in this attempt"
                )));
            }
        }
        let grant = self
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        if let Some(stored) = self.services.job_store.read_step(grant, name).await? {
            return decode_step(&stored.result_json);
        }
        let generation = self
            .services
            .job_store
            .step_generation(&self.job_id)
            .await?;
        let key = StepKey {
            name: name.to_string(),
            key: crate::domain::runtime::step::step_provider_key(&self.job_id, generation, name),
        };
        let value = body(key).await?;
        if let Some(loss) = self
            .app_services
            .get::<crate::domain::runtime::step::LoseStepCommit>()
            && loss.take()
        {
            return Err(JobConsumeError::retry(
                "step result commit lost before it became durable",
            ));
        }
        let result_json = serde_json::to_string(&value)
            .map_err(|err| JobConsumeError::Fatal(format!("serialize step `{name}`: {err}")))?;
        if result_json.len() > crate::domain::runtime::step::MAX_STEP_RESULT_BYTES {
            return Err(JobConsumeError::Fatal(format!(
                "step `{name}` result exceeds {} bytes",
                crate::domain::runtime::step::MAX_STEP_RESULT_BYTES
            )));
        }
        let stored = self
            .services
            .job_store
            .commit_step(grant, name, result_json)
            .await?;
        decode_step(&stored.result_json)
    }

    pub fn wait_for<E: StasisEvent>(&self) -> WaitRequest<'_, E> {
        WaitRequest {
            ctx: self,
            correlation_key: None,
            timeout: None,
            _ty: PhantomData,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancellation.borrow()
    }
}

pub struct WaitRequest<'a, E> {
    ctx: &'a JobContext,
    correlation_key: Option<String>,
    timeout: Option<Duration>,
    _ty: PhantomData<E>,
}

impl<'a, E: StasisEvent> WaitRequest<'a, E> {
    pub fn correlated_by(mut self, key: impl Into<String>) -> Self {
        self.correlation_key = Some(key.into());
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    async fn poll(self) -> JobResult<E> {
        if self.ctx.is_cancelled() {
            return Err(JobConsumeError::Cancelled);
        }
        let correlation_key = self
            .correlation_key
            .unwrap_or_else(|| self.ctx.job_id.clone());
        let now = self.ctx.services.clock.now();
        let deadline = self.timeout.map(|timeout| {
            now + chrono::Duration::from_std(timeout).unwrap_or(chrono::Duration::seconds(0))
        });

        let wait = DurableWaitRecord {
            wait_id: wait_id(
                &self.ctx.job_id,
                self.ctx.job.incarnation,
                E::NAME,
                &correlation_key,
            ),
            job_id: self.ctx.job_id.clone(),
            incarnation: self.ctx.job.incarnation,
            signal_type: E::NAME.to_string(),
            correlation_key: correlation_key.clone(),
            status: DurableWaitStatus::Pending,
            deadline_at: deadline,
            created_at: now,
            updated_at: now,
            signal_payload: None,
            consumed_signal_ids: Vec::new(),
        };
        let grant = self
            .ctx
            .execution_grant
            .as_ref()
            .ok_or_else(|| StasisError::PortFailure("native execution grant missing".into()))?;
        let wait = self.ctx.services.job_store.poll_wait(grant, wait).await?;
        match wait.status {
            DurableWaitStatus::Signaled => decode_signal(wait.signal_payload.as_deref()),
            DurableWaitStatus::TimedOut => Err(JobConsumeError::Timeout(format!(
                "wait for {} timed out",
                E::NAME
            ))),
            DurableWaitStatus::Cancelled => Err(JobConsumeError::Cancelled),
            DurableWaitStatus::Pending => Err(JobConsumeError::Deferred {
                scheduled_at: next_poll_at(now, wait.deadline_at),
                message: format!("waiting for signal {}", E::NAME),
            }),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
type WaitFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
#[cfg(target_arch = "wasm32")]
type WaitFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Native step futures are `Send`. On `wasm32` they are not, matching store traits.
#[cfg(not(target_arch = "wasm32"))]
pub type StepFuture<'a, T> = Pin<Box<dyn Future<Output = JobResult<T>> + Send + 'a>>;
/// Step futures on `wasm32` are not `Send`.
#[cfg(target_arch = "wasm32")]
pub type StepFuture<'a, T> = Pin<Box<dyn Future<Output = JobResult<T>> + 'a>>;

/// The name and provider idempotency key for the step that is about to run.
///
/// Passed into the closure only when the step actually executes. A replay does
/// not construct one and does not call the closure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepKey {
    name: String,
    key: String,
}

impl StepKey {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Hand this to Stripe or any provider that dedupes on an idempotency key.
    pub fn key(&self) -> &str {
        &self.key
    }
}

fn validate_step_name(name: &str) -> JobResult<()> {
    crate::domain::runtime::step::validate_step_name(name).map_err(JobConsumeError::Fatal)
}

fn decode_step<T: DeserializeOwned>(payload: &str) -> JobResult<T> {
    serde_json::from_str(payload)
        .map_err(|err| JobConsumeError::Fatal(format!("decode stored step result: {err}")))
}

impl<'a, E: StasisEvent> IntoFuture for WaitRequest<'a, E> {
    type Output = JobResult<E>;
    /// Native wait futures are `Send`. On `wasm32` they are not, matching the
    /// store traits (`async_trait(?Send)`), so a `!Send` Durable Object store
    /// can be awaited from a job.
    type IntoFuture = WaitFuture<'a, JobResult<E>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.poll())
    }
}

fn decode_signal<E: StasisEvent>(payload: Option<&str>) -> JobResult<E> {
    let Some(payload) = payload else {
        return Err(JobConsumeError::Fatal(
            "signaled wait is missing payload".into(),
        ));
    };
    serde_json::from_str(payload)
        .map_err(|err| JobConsumeError::Fatal(format!("decode signal payload: {err}")))
}

fn wait_id(job_id: &str, incarnation: u64, signal_type: &str, correlation_key: &str) -> String {
    format!("wait:{job_id}:incarnation:{incarnation}:{signal_type}:{correlation_key}")
}

fn next_poll_at(now: DateTime<Utc>, deadline: Option<DateTime<Utc>>) -> DateTime<Utc> {
    let poll = now + chrono::Duration::seconds(5);
    match deadline {
        Some(deadline) if deadline < poll => deadline,
        _ => poll,
    }
}
