use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
use crate::application::runtime::job_context::{JobConsumeError, JobContext, JobResult};
use crate::application::runtime::job_lifecycle::JobLifecycleEvent;
use crate::application::telemetry::propagation::W3cTraceIds;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::{Job, NewJob};
use crate::domain::runtime::typed_contract::{RetryPolicy, StasisJob, TypedJobEnvelope};
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::id_generator::IdGenerator;
use crate::ports::outbound::runtime::job_store::JobStore;

pub struct TypedJobHandler<T, H> {
    handler: H,
    _ty: std::marker::PhantomData<T>,
}

impl<T, H> TypedJobHandler<T, H> {
    pub fn new(handler: H) -> Self {
        Self {
            handler,
            _ty: std::marker::PhantomData,
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait JobConsumer<T: StasisJob>: Send + Sync {
    async fn consume(&self, job: T, ctx: JobContext) -> JobResult<T::Output>;
    async fn on_lifecycle_committed(
        &self,
        job: &Job,
        event: &JobLifecycleEvent,
        _idempotency_key: &str,
    ) -> Result<()> {
        self.on_lifecycle(job, event).await
    }
    async fn on_lifecycle(&self, job: &Job, event: &JobLifecycleEvent) -> Result<()> {
        let _ = (job, event);
        Ok(())
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl<T, H> JobHandler for TypedJobHandler<T, H>
where
    T: StasisJob,
    H: JobConsumer<T> + 'static,
{
    fn job_type(&self) -> &'static str {
        T::NAME
    }

    async fn execute(&self, job: &Job) -> Result<JobExecutionOutcome> {
        let _ = job;
        Ok(JobExecutionOutcome::FatalFailure {
            message: format!(
                "typed consumer {} requires JobContext; execute_with_context was not called",
                T::NAME
            ),
            execution_id: None,
            diagnostics: None,
        })
    }

    async fn execute_with_context(
        &self,
        job: &Job,
        ctx: JobContext,
    ) -> Result<JobExecutionOutcome> {
        let envelope: TypedJobEnvelope<T> = match serde_json::from_str(&job.payload_ref) {
            Ok(envelope) => envelope,
            Err(err) => {
                return Ok(JobExecutionOutcome::FatalFailure {
                    message: format!("malformed typed payload for {}: {err}", T::NAME),
                    execution_id: None,
                    diagnostics: Some(
                        serde_json::json!({
                            "status": "failure",
                            "guardrail_code": "POLICY_VIOLATION",
                            "policy_reason": format!("invalid payload json: {err}"),
                        })
                        .to_string(),
                    ),
                });
            }
        };

        if envelope.version != T::VERSION {
            return Ok(JobExecutionOutcome::FatalFailure {
                message: format!(
                    "contract version mismatch for '{}': job payload is version {}, consumer expects version {}",
                    T::NAME,
                    envelope.version,
                    T::VERSION
                ),
                execution_id: Some(job.id.clone()),
                diagnostics: Some(
                    serde_json::json!({
                        "status": "failure",
                        "guardrail_code": "POLICY_VIOLATION",
                        "policy_reason": format!(
                            "contract version mismatch: expected {}, got {}",
                            T::VERSION,
                            envelope.version
                        ),
                    })
                    .to_string(),
                ),
            });
        }

        match self.handler.consume(envelope.payload, ctx).await {
            Ok(output) => {
                let diagnostics = serialize_output(&output)?;
                Ok(JobExecutionOutcome::Success {
                    output_provenance: Some(
                        crate::domain::runtime::provenance::ProvenanceRef::cas(
                            crate::domain::runtime::provenance::ContentDigest::sha256_bytes(
                                diagnostics.as_bytes(),
                            ),
                        ),
                    ),
                    execution_id: Some(job.id.clone()),
                    diagnostics: Some(diagnostics),
                })
            }
            Err(JobConsumeError::Retry { after, message }) => {
                Ok(JobExecutionOutcome::RetryableFailure {
                    message,
                    execution_id: Some(job.id.clone()),
                    diagnostics: None,
                    retry_after_ms: after
                        .map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
                })
            }
            Err(JobConsumeError::Deferred {
                scheduled_at,
                message,
            }) => Ok(JobExecutionOutcome::Deferred {
                scheduled_at,
                message,
                execution_id: Some(job.id.clone()),
                diagnostics: None,
            }),
            Err(JobConsumeError::Timeout(message) | JobConsumeError::Fatal(message)) => {
                Ok(JobExecutionOutcome::FatalFailure {
                    message,
                    execution_id: Some(job.id.clone()),
                    diagnostics: None,
                })
            }
            Err(JobConsumeError::Cancelled) => Ok(JobExecutionOutcome::FatalFailure {
                message: "job cancelled".into(),
                execution_id: Some(job.id.clone()),
                diagnostics: None,
            }),
            Err(JobConsumeError::Port(err)) => Err(err),
        }
    }

    async fn on_lifecycle_committed(
        &self,
        job: &Job,
        event: &JobLifecycleEvent,
        idempotency_key: &str,
    ) -> Result<()> {
        self.handler
            .on_lifecycle_committed(job, event, idempotency_key)
            .await
    }
    async fn on_lifecycle(&self, job: &Job, event: &JobLifecycleEvent) -> Result<()> {
        self.handler.on_lifecycle(job, event).await
    }
}

fn serialize_output<T: Serialize>(output: &T) -> Result<String> {
    serde_json::to_string(&serde_json::json!({
        "status": "success",
        "output": output,
    }))
    .map_err(|err| StasisError::PortFailure(format!("serialize typed job output: {err}")))
}

/// Decodes a typed job's output `O` from the JSON diagnostics persisted by [`TypedJobHandler`].
pub fn decode_typed_output<O: DeserializeOwned>(diagnostics: &str) -> Result<O> {
    let envelope: serde_json::Value = serde_json::from_str(diagnostics)
        .map_err(|err| StasisError::PortFailure(format!("parse typed job output envelope: {err}")))?;
    let output_value = envelope.get("output").cloned().ok_or_else(|| {
        StasisError::PortFailure("typed job output envelope is missing 'output' field".into())
    })?;
    serde_json::from_value(output_value)
        .map_err(|err| StasisError::PortFailure(format!("decode typed job output: {err}")))
}

pub fn encode_typed_payload<T: StasisJob>(payload: &T) -> Result<String> {
    serde_json::to_string(&TypedJobEnvelope {
        version: T::VERSION,
        payload,
    })
    .map_err(|err| StasisError::PortFailure(format!("serialize typed job: {err}")))
}

/// Accepts a raw payload document or a [`TypedJobEnvelope`].
///
/// Built-in handlers keep reading the raw document `RuntimeWorkflowJobBuilder` writes.
/// `enqueue_job` writes the envelope. Either form decodes to `T`.
pub fn decode_typed_or_raw<T: DeserializeOwned>(
    raw: &str,
) -> std::result::Result<T, serde_json::Error> {
    match serde_json::from_str::<T>(raw) {
        Ok(value) => Ok(value),
        Err(raw_err) => match serde_json::from_str::<TypedJobEnvelope<T>>(raw) {
            Ok(envelope) => Ok(envelope.payload),
            Err(_) => Err(raw_err),
        },
    }
}

enum Schedule {
    Immediate,
    At(DateTime<Utc>),
    After(Duration),
}

pub struct TypedEnqueueBuilder<T> {
    payload: T,
    job_id: Option<String>,
    queue: String,
    priority: i32,
    retry: RetryPolicy,
    idempotency_key: Option<String>,
    correlation_id: Option<String>,
    causation_id: Option<String>,
    trace_id: Option<String>,
    input_provenance: Option<crate::domain::runtime::provenance::ProvenanceRef>,
    placement: crate::domain::runtime::placement::PlacementConstraints,
    schedule: Schedule,
    clock: Arc<dyn Clock>,
    id_generator: Arc<dyn IdGenerator>,
    trace_ids: Arc<W3cTraceIds>,
    job_store: Arc<dyn JobStore>,
    job_attempt_store: Option<Arc<dyn crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore>>,
    in_flight: Option<crate::application::runtime::runtime_job_dx::InFlightMap>,
}

impl<T: StasisJob> TypedEnqueueBuilder<T> {
    pub fn new(
        payload: T,
        clock: Arc<dyn Clock>,
        id_generator: Arc<dyn IdGenerator>,
        trace_ids: Arc<W3cTraceIds>,
        job_store: Arc<dyn JobStore>,
    ) -> Self {
        let declared = T::declaration();
        Self {
            payload,
            job_id: None,
            queue: declared.queue,
            priority: declared.priority,
            retry: declared.retry,
            idempotency_key: None,
            correlation_id: None,
            causation_id: None,
            trace_id: None,
            input_provenance: None,
            placement: declared.placement,
            schedule: Schedule::Immediate,
            clock,
            id_generator,
            trace_ids,
            job_store,
            job_attempt_store: None,
            in_flight: None,
        }
    }

    pub(crate) fn with_handle_stores(
        mut self,
        job_attempt_store: Arc<dyn crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore>,
        in_flight: crate::application::runtime::runtime_job_dx::InFlightMap,
    ) -> Self {
        self.job_attempt_store = Some(job_attempt_store);
        self.in_flight = Some(in_flight);
        self
    }

    /// Assigns an explicit durable job ID rather than allocating one during submission.
    ///
    /// The ID is validated against Stasis identity rules and preserved through admission,
    /// storage, execution, attempts, and receipts. Retrying an equivalent submission with
    /// the same job ID returns the canonical admitted identity; submitting a conflicting
    /// payload or configuration under an existing job ID fails with [`StasisError::JobConflict`].
    pub fn job_id(mut self, job_id: impl Into<String>) -> Self {
        self.job_id = Some(job_id.into());
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn correlation_id(mut self, correlation_id: impl Into<String>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    /// Identifies the upstream operation or parent job responsible for creating this job.
    pub fn causation_id(mut self, causation_id: impl Into<String>) -> Self {
        self.causation_id = Some(causation_id.into());
        self
    }

    /// Attaches a distributed trace identifier instead of generating a new one.
    pub fn trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    pub fn input_provenance(
        mut self,
        provenance: crate::domain::runtime::provenance::ProvenanceRef,
    ) -> Self {
        self.input_provenance = Some(provenance);
        self
    }

    pub fn sttp_input_node_id(mut self, node_id: impl AsRef<str>) -> Self {
        self.input_provenance = Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
            node_id,
        ));
        self
    }

    pub fn placement(
        mut self,
        placement: crate::domain::runtime::placement::PlacementConstraints,
    ) -> Self {
        self.placement = placement;
        self
    }

    /// Run the job at an absolute time. The runtime clock decides when it is due.
    /// A later [`Self::delay`] replaces this.
    pub fn scheduled_at(mut self, scheduled_at: DateTime<Utc>) -> Self {
        self.schedule = Schedule::At(scheduled_at);
        self
    }

    /// Run the job after `delay`, measured from the runtime clock at [`Self::send`].
    /// A later [`Self::scheduled_at`] replaces this.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.schedule = Schedule::After(delay);
        self
    }

    /// Admits the typed job and returns its canonical durable job ID.
    pub async fn send(self) -> Result<String> {
        let (job_id, _, _, _, _) = self.admit_inner().await?;
        Ok(job_id)
    }

    /// Admits the typed job through the same path as [`Self::send`] and returns a
    /// typed [`JobHandle<T>`](crate::application::runtime::job_handle::JobHandle) for
    /// inspecting status, decoding typed results, waiting, or cancelling.
    pub async fn submit(self) -> Result<crate::application::runtime::job_handle::JobHandle<T>> {
        let (job_id, job_store, job_attempt_store, clock, in_flight) = self.admit_inner().await?;
        let job_attempt_store = job_attempt_store.ok_or_else(|| {
            StasisError::PortFailure(
                "TypedEnqueueBuilder::submit requires a runtime-backed builder".into(),
            )
        })?;
        let incarnation = if let Some(admitted) = job_store.get(&job_id).await? {
            crate::application::runtime::job_handle::validate_job_contract::<T>(&admitted, None)?;
            (admitted.incarnation > 0).then_some(admitted.incarnation)
        } else {
            None
        };
        let in_flight =
            in_flight.unwrap_or_else(crate::application::runtime::runtime_job_dx::new_in_flight_map);
        Ok(
            crate::application::runtime::job_handle::JobHandle::new_bound(
                job_id,
                incarnation,
                job_store,
                job_attempt_store,
                clock,
                in_flight,
            ),
        )
    }

    #[allow(clippy::type_complexity)]
    async fn admit_inner(
        self,
    ) -> Result<(
        String,
        Arc<dyn JobStore>,
        Option<Arc<dyn crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore>>,
        Arc<dyn Clock>,
        Option<crate::application::runtime::runtime_job_dx::InFlightMap>,
    )> {
        let payload_ref = encode_typed_payload(&self.payload)?;
        let (id, explicit_id) = match self.job_id {
            Some(id) => {
                crate::domain::runtime::job::validate_job_id(&id)?;
                (id, true)
            }
            None => (self.id_generator.allocate("job").await?, false),
        };
        let now = self.clock.now();
        let scheduled_at = match self.schedule {
            Schedule::Immediate => now,
            Schedule::At(at) => at,
            Schedule::After(delay) => {
                let delay = chrono::Duration::from_std(delay).map_err(|err| {
                    StasisError::PortFailure(format!("delay is too large: {err}"))
                })?;
                now + delay
            }
        };
        let explicit_key = self.idempotency_key.is_some();
        let idempotency_key = self.idempotency_key.unwrap_or_else(|| format!("idem-{id}"));
        let correlation_id = self.correlation_id.unwrap_or_else(|| id.clone());
        let causation_id = self
            .causation_id
            .unwrap_or_else(|| "stasis-client".to_string());
        let trace_id = self.trace_id.unwrap_or_else(|| self.trace_ids.next(now));
        let job = NewJob {
            id: id.clone(),
            queue: self.queue,
            job_type: T::NAME.to_string(),
            payload_ref,
            priority: self.priority,
            max_attempts: self.retry.max_attempts,
            idempotency_key,
            correlation_id,
            causation_id,
            trace_id,
            input_provenance: self.input_provenance,
            placement: self.placement,
            scheduled_at,
            backoff_policy: self.retry.backoff,
        }
        .into_job();
        let submission =
            crate::domain::runtime::job::JobSubmission::new(job, explicit_id, explicit_key);
        let admitted_id = self.job_store.submit_job(submission).await?;
        Ok((
            admitted_id,
            self.job_store,
            self.job_attempt_store,
            self.clock,
            self.in_flight,
        ))
    }
}
