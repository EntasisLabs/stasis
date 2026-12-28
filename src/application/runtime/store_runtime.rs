//! One orchestration engine for every durable backend.
//!
//! `InMemoryRuntime`, `SurrealRuntime`, and `SqliteRuntime` are type aliases of
//! [`StoreRuntime`] over their concrete stores. A new backend implements the
//! store ports and constructs `StoreRuntime` — it does not copy enqueue,
//! `process_once`, leases, retries, waits, continuations, recurring schedules,
//! or inbound triggers.
//!
//! Public store fields keep their concrete types (`rt.job_store` is still a
//! `SurrealJobStore` on the Surreal alias), so adapter helpers such as
//! `job_store.db()` and `job_store.session()` stay available.

use crate::application::runtime::execution_commit::{CommitResult, ExecutionGrant};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Duration, Utc};

use crate::application::runtime::inbound_trigger::{
    accept_inbound_trigger, decode_inbound_json, trigger_from_job,
};
use crate::application::runtime::job_context::JobContextServices;
use crate::application::runtime::job_continuation::{ContinuationBuilder, settle_continuations};
use crate::application::runtime::job_lifecycle::{
    DEFAULT_JOB_LEASE_SECONDS, JobLifecycleEvent, StaleRecoverReport,
};
use crate::application::runtime::replay_report::ReplayReport;
use crate::application::runtime::retention::{RetentionPolicy, RetentionPruneReport};
use crate::application::runtime::runtime_job_dx::{self, InFlightMap};
use crate::application::runtime::runtime_job_identity_context::RuntimeJobIdentityContext;
use crate::application::runtime::typed_job::{JobConsumer, TypedEnqueueBuilder, TypedJobHandler};
use crate::application::telemetry::keys as metric_keys;
use crate::application::telemetry::operation::{OperationTelemetry, runtime_event_type_name};
use crate::application::telemetry::propagation::{
    W3cTraceIds, job_execute_span_attributes, parent_trace_context,
};
use crate::application::telemetry::request_context::{
    inbound_trace_context_for_propagation, trace_id_for_enqueue,
};
use crate::application::telemetry::spans as span_names;
use crate::application::use_cases::investigate_runtime_lineage::{
    InvestigateRuntimeLineage, RuntimeLineageQuery, RuntimeLineageReport,
};
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundProtocol};
use crate::domain::runtime::job::{CancelOutcome, Job, JobState, NewJob};
use crate::domain::runtime::job_attempt::JobAttempt;
use crate::domain::runtime::outbox::{OutboxEvent, OutboxPublishPolicy, OutboxStatus};
use crate::domain::runtime::recurring::{RecurringDefinition, recurring_fire_key};
use crate::domain::runtime::resource_lease::{FencingToken, OwnerId, ResourceKey, ResourceLease};
use crate::domain::runtime::typed_contract::{StasisEvent, StasisJob};
use crate::infrastructure::runtime::portable_time::Instant;
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::event_publisher::EventPublisher;
use crate::ports::outbound::runtime::id_generator::IdGenerator;
use crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use crate::ports::outbound::runtime::job_store::JobStore;
use crate::ports::outbound::runtime::outbox_store::OutboxStore;
use crate::ports::outbound::runtime::recurring_store::RecurringStore;
use crate::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore;
use crate::ports::outbound::runtime::runtime_metrics::RuntimeMetrics;
use crate::ports::outbound::runtime::runtime_tracing::{OtelAttribute, RuntimeTracing};

use crate::application::runtime::job_handler::{JobExecutionOutcome, JobHandler};

struct ArcJobHandler(Arc<dyn JobHandler>);

crate::async_store! {
impl JobHandler for ArcJobHandler {
    fn job_type(&self) -> &'static str {
        self.0.job_type()
    }

    async fn execute(&self, job: &crate::domain::runtime::job::Job) -> Result<JobExecutionOutcome> {
        self.0.execute(job).await
    }

    async fn execute_with_context(
        &self,
        job: &crate::domain::runtime::job::Job,
        ctx: crate::application::runtime::job_context::JobContext,
    ) -> Result<JobExecutionOutcome> {
        self.0.execute_with_context(job, ctx).await
    }

    async fn on_lifecycle_committed(
        &self,
        job: &crate::domain::runtime::job::Job,
        event: &crate::application::runtime::job_lifecycle::JobLifecycleEvent,
        idempotency_key: &str,
    ) -> Result<()> {
        self.0
            .on_lifecycle_committed(job, event, idempotency_key)
            .await
    }

    async fn on_lifecycle(
        &self,
        job: &crate::domain::runtime::job::Job,
        event: &crate::application::runtime::job_lifecycle::JobLifecycleEvent,
    ) -> Result<()> {
        self.0.on_lifecycle(job, event).await
    }
}
}
use crate::ports::outbound::runtime::{
    durable_wait_store::DurableWaitStore, inbound_trigger_store::InboundTriggerStore,
    job_continuation_store::JobContinuationStore,
};
use crate::workload_cache::WorkloadCache;
#[derive(Clone)]
struct RawHandlerEntry {
    handler: Arc<dyn JobHandler>,
    legacy_only: bool,
}

type VersionedHandlerMap = Arc<RwLock<HashMap<(String, u32), Arc<dyn JobHandler>>>>;

const DEFAULT_AUTO_RECOVERY_INTERVAL_MS: i64 = 1_000;

#[derive(Clone)]
enum RecoveryFlightOutcome {
    Running,
    Completed,
    Failed(String),
    Cancelled,
}

struct RecoveryFlight {
    target_now: DateTime<Utc>,
    tx: tokio::sync::watch::Sender<RecoveryFlightOutcome>,
}

impl RecoveryFlight {
    fn new(target_now: DateTime<Utc>) -> Self {
        let (tx, _rx) = tokio::sync::watch::channel(RecoveryFlightOutcome::Running);
        Self { target_now, tx }
    }

    fn finish(&self, outcome: RecoveryFlightOutcome) {
        self.tx.send_if_modified(|current| {
            if matches!(current, RecoveryFlightOutcome::Running) {
                *current = outcome;
                true
            } else {
                false
            }
        });
    }

    async fn wait(&self) -> RecoveryFlightOutcome {
        let mut rx = self.tx.subscribe();
        loop {
            let current = rx.borrow_and_update().clone();
            if !matches!(current, RecoveryFlightOutcome::Running) {
                return current;
            }
            if rx.changed().await.is_err() {
                return RecoveryFlightOutcome::Cancelled;
            }
        }
    }
}

struct AutoRecoveryState {
    in_flight: Option<Arc<RecoveryFlight>>,
    last_clean_at: Option<DateTime<Utc>>,
    dirty_epoch: u64,
    clean_epoch: u64,
    interval_ms: i64,
}

struct AutoRecoveryCoordinator {
    state: std::sync::Mutex<AutoRecoveryState>,
}

impl AutoRecoveryCoordinator {
    fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(AutoRecoveryState {
                in_flight: None,
                last_clean_at: None,
                dirty_epoch: 1,
                clean_epoch: 0,
                interval_ms: DEFAULT_AUTO_RECOVERY_INTERVAL_MS,
            }),
        }
    }

    fn set_interval(&self, interval: Duration) {
        if let Ok(mut state) = self.state.lock() {
            state.interval_ms = interval.num_milliseconds().max(0);
        }
    }

    fn note_recovery_needed(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.dirty_epoch = state.dirty_epoch.saturating_add(1);
        }
    }

    fn snapshot_epoch(&self) -> u64 {
        self.state
            .lock()
            .map(|state| state.dirty_epoch)
            .unwrap_or(0)
    }

    fn mark_clean_if_unchanged(&self, start_epoch: u64, now: DateTime<Utc>) {
        if let Ok(mut state) = self.state.lock()
            && state.dirty_epoch == start_epoch
            && state.in_flight.is_none()
        {
            state.clean_epoch = start_epoch;
            state.last_clean_at = Some(now);
        }
    }

    fn is_covered(now: DateTime<Utc>, covered_at: DateTime<Utc>, interval: Duration) -> bool {
        let elapsed = now.signed_duration_since(covered_at);
        elapsed >= Duration::zero() && elapsed < interval
    }
}

struct RecoveryFlightGuard {
    coordinator: Arc<AutoRecoveryCoordinator>,
    flight: Arc<RecoveryFlight>,
    completed: bool,
}

impl Drop for RecoveryFlightGuard {
    fn drop(&mut self) {
        if !self.completed {
            if let Ok(mut state) = self.coordinator.state.lock() {
                if state
                    .in_flight
                    .as_ref()
                    .is_some_and(|active| Arc::ptr_eq(active, &self.flight))
                {
                    state.in_flight = None;
                }
                state.dirty_epoch = state.dirty_epoch.saturating_add(1);
            }
            self.flight.finish(RecoveryFlightOutcome::Cancelled);
        }
    }
}

/// Store parameters: job, recurring, outbox, attempt, wait, continuation, inbound, lease.
#[derive(Clone)]
pub struct StoreRuntime<J, R, O, A, W, Cn, I, L> {
    pub job_store: J,
    pub recurring_store: R,
    pub outbox_store: O,
    pub job_attempt_store: A,
    pub wait_store: W,
    pub continuation_store: Cn,
    pub inbound_trigger_store: I,
    pub lease_store: L,
    handlers: Arc<RwLock<HashMap<String, RawHandlerEntry>>>,
    versioned_handlers: VersionedHandlerMap,
    job_contracts: crate::application::runtime::job_registry::JobContractRegistry,
    publisher: Arc<RwLock<Option<Arc<dyn EventPublisher>>>>,
    publish_policy: Arc<RwLock<OutboxPublishPolicy>>,
    clock: Arc<dyn Clock>,
    id_generator: Arc<dyn IdGenerator>,
    trace_ids: Arc<W3cTraceIds>,
    metrics: Arc<dyn RuntimeMetrics>,
    tracing: Arc<dyn RuntimeTracing>,
    retention_policy: Arc<RwLock<RetentionPolicy>>,
    in_flight: InFlightMap,
    lifecycle_delivery: Arc<tokio::sync::Mutex<()>>,
    auto_recovery: Arc<AutoRecoveryCoordinator>,
    app_services: Arc<crate::application::runtime::service_map::ServiceMap>,
    inbox: Arc<crate::application::runtime::receive::InboxSources>,
    poison: Arc<dyn crate::ports::outbound::runtime::poison_store::PoisonRecordStore>,
    workload_cache: Option<WorkloadCache>,
}

impl<J, R, O, A, W, Cn, I, L> StoreRuntime<J, R, O, A, W, Cn, I, L>
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    /// Assemble an engine from already-built stores.
    ///
    /// Backends call this from their constructors. Stores must be cheap to clone
    /// (shared handles); the engine clones them into `Arc<dyn _>` for job context,
    /// typed enqueue, and continuations.
    #[allow(clippy::too_many_arguments)]
    pub fn from_stores(
        job_store: J,
        recurring_store: R,
        outbox_store: O,
        job_attempt_store: A,
        wait_store: W,
        continuation_store: Cn,
        inbound_trigger_store: I,
        lease_store: L,
        clock: Arc<dyn Clock>,
        id_generator: Arc<dyn IdGenerator>,
        metrics: Arc<dyn RuntimeMetrics>,
        tracing: Arc<dyn RuntimeTracing>,
    ) -> Self {
        Self {
            job_store,
            recurring_store,
            outbox_store,
            job_attempt_store,
            wait_store,
            continuation_store,
            inbound_trigger_store,
            lease_store,
            handlers: Arc::new(RwLock::new(HashMap::new())),
            versioned_handlers: Arc::new(RwLock::new(HashMap::new())),
            job_contracts: crate::application::runtime::job_registry::JobContractRegistry::new(),
            publisher: Arc::new(RwLock::new(None)),
            publish_policy: Arc::new(RwLock::new(OutboxPublishPolicy::default())),
            clock,
            id_generator,
            trace_ids: Arc::new(W3cTraceIds::new()),
            metrics,
            tracing,
            retention_policy: Arc::new(RwLock::new(RetentionPolicy::default())),
            in_flight: runtime_job_dx::new_in_flight_map(),
            lifecycle_delivery: Arc::new(tokio::sync::Mutex::new(())),
            auto_recovery: Arc::new(AutoRecoveryCoordinator::new()),
            workload_cache: None,
            app_services: Arc::new(crate::application::runtime::service_map::ServiceMap::new()),
            inbox: Arc::new(crate::application::runtime::receive::InboxSources::default()),
            poison: Arc::new(
                crate::infrastructure::runtime::in_memory_poison_store::InMemoryPoisonStore::new(),
            ),
        }
    }

    /// Configures the minimum injected-clock interval between automatic stale-lease
    /// recovery sweeps triggered by [`Self::process_once_with_capabilities`].
    ///
    /// Explicit [`Self::recover_stale`] / [`Self::recover_stale_now`] calls always run
    /// immediately regardless of this interval.
    pub fn with_auto_recovery_interval(self, interval: Duration) -> Self {
        self.auto_recovery.set_interval(interval);
        self
    }

    pub fn with_poison_store(
        mut self,
        poison: Arc<dyn crate::ports::outbound::runtime::poison_store::PoisonRecordStore>,
    ) -> Self {
        self.poison = poison;
        self
    }

    pub fn set_app_services(
        &mut self,
        services: Arc<crate::application::runtime::service_map::ServiceMap>,
    ) {
        self.app_services = services;
    }

    pub fn inbox_sources(&self) -> Arc<crate::application::runtime::receive::InboxSources> {
        self.inbox.clone()
    }

    pub async fn install_receive_endpoints(
        &self,
        credentials: crate::application::runtime::receive::CredentialStore,
        endpoints: Vec<crate::application::runtime::receive::EndpointDraft>,
    ) -> Result<()> {
        use crate::application::runtime::receive::{PreparedSource, validate_source};

        self.inbox.install_credentials(credentials).await;
        #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
        let mut http_paths = std::collections::HashSet::new();
        for endpoint in endpoints {
            if endpoint.consumers.is_empty() {
                return Err(StasisError::PortFailure(format!(
                    "receive endpoint '{}' has no consumer",
                    endpoint.queue
                )));
            }
            if endpoint.source.is_some() && endpoint.consumers.len() != 1 {
                return Err(StasisError::PortFailure(format!(
                    "receive endpoint '{}' admits one message type; add another endpoint for the other consumer",
                    endpoint.queue
                )));
            }
            let meta = endpoint.consumers[0].meta.clone();
            for consumer in endpoint.consumers {
                let contract = crate::domain::runtime::typed_contract::JobContract {
                    name: consumer.meta.job_type.to_string(),
                    version: consumer.meta.version,
                    description: None,
                    input_schema: None,
                    output_schema: None,
                    queue: endpoint.queue.clone(),
                    priority: consumer.meta.priority,
                    retry: crate::domain::runtime::typed_contract::RetryPolicy {
                        max_attempts: consumer.meta.max_attempts,
                        backoff: consumer.meta.backoff.clone(),
                    },
                    timeout: None,
                    placement: consumer.meta.placement.clone(),
                };
                self.register_handler(ArcJobHandler(consumer.handler))?;
                let _ = self.job_contracts.register_contract_with_consumer(contract);
            }
            let Some(source) = endpoint.source else {
                continue;
            };
            match validate_source(&endpoint.queue, source, &meta)? {
                PreparedSource::Memory(source) => self.inbox.push_memory(source).await,
                #[cfg(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq"))]
                PreparedSource::Rabbit(spec) => self.inbox.push_rabbit(spec).await,
                #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
                PreparedSource::Http(spec) => {
                    if !http_paths.insert(spec.path.clone()) {
                        return Err(StasisError::PortFailure(format!(
                            "http receive path '{}' is already registered",
                            spec.path
                        )));
                    }
                    self.inbox.push_http(spec).await;
                }
            }
        }
        Ok(())
    }

    pub async fn pump_inbox(&self) -> Result<usize> {
        let runtime = self.clone();
        let recorder = self.clone();
        self.inbox
            .pump_memory(
                move |meta, queue, key, envelope| {
                    let runtime = runtime.clone();
                    let meta = meta.clone();
                    let queue = queue.to_string();
                    let key = key.to_string();
                    let envelope = envelope.to_string();
                    Box::pin(async move {
                        runtime
                            .admit_received(
                                crate::domain::runtime::inbound_trigger::InboundProtocol::InMemory,
                                &meta,
                                &queue,
                                &key,
                                &envelope,
                            )
                            .await
                    })
                },
                move |rejected| {
                    let recorder = recorder.clone();
                    Box::pin(async move {
                        let _ = recorder
                            .record_poison_rejection(
                                "in_memory",
                                &rejected.queue,
                                rejected.reason,
                                rejected.idempotency_key,
                                None,
                                &rejected.body,
                            )
                            .await;
                        Ok(())
                    })
                },
            )
            .await
    }

    pub async fn list_poison_records(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::domain::runtime::poison::PoisonRecord>> {
        self.poison.list_recent(limit.min(200).max(1)).await
    }

    pub async fn record_poison_rejection(
        &self,
        source: &str,
        endpoint: &str,
        reason: &str,
        idempotency_key: Option<String>,
        message_id: Option<String>,
        body: &[u8],
    ) -> Result<()> {
        use crate::domain::runtime::poison::{PoisonRecord, body_fingerprint};
        let (body_sha256, body_preview) = body_fingerprint(body);
        let id = self.id_generator.allocate("poison").await?;
        self.poison
            .insert(PoisonRecord {
                id,
                source: source.to_string(),
                endpoint: endpoint.to_string(),
                reason: reason.to_string(),
                idempotency_key,
                message_id,
                body_sha256,
                body_preview,
                recorded_at: self.clock.now(),
            })
            .await
    }

    pub(crate) async fn admit_received(
        &self,
        protocol: crate::domain::runtime::inbound_trigger::InboundProtocol,
        meta: &crate::application::runtime::receive::ConsumerMeta,
        queue: &str,
        idempotency_key: &str,
        payload_ref: &str,
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        use crate::domain::runtime::inbound_trigger::InboundJobTrigger;
        let trigger = InboundJobTrigger {
            protocol,
            idempotency_key: idempotency_key.to_string(),
            job_type: meta.job_type.clone(),
            payload_ref: payload_ref.to_string(),
            queue: queue.to_string(),
            priority: meta.priority,
            max_attempts: meta.max_attempts.max(1),
            backoff: meta.backoff.clone(),
            correlation_id: None,
            placement: meta.placement.clone(),
        };
        self.accept_inbound_trigger(trigger).await
    }

    /// Attach a workload cache to this runtime handle. Later clones share it.
    pub fn set_workload_cache(&mut self, cache: WorkloadCache) {
        self.workload_cache = Some(cache);
    }

    /// The cache shared by this runtime's handler contexts, if configured.
    pub fn workload_cache(&self) -> Option<&WorkloadCache> {
        self.workload_cache.as_ref()
    }

    pub fn replace_telemetry(
        &mut self,
        metrics: Arc<dyn RuntimeMetrics>,
        tracing: Arc<dyn RuntimeTracing>,
    ) {
        self.metrics = metrics;
        self.tracing = tracing;
    }

    pub fn tracing(&self) -> Arc<dyn RuntimeTracing> {
        self.tracing.clone()
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }

    /// Seed full-jitter retry delays. The sim passes a split of `DST_SEED`.
    pub fn set_backoff_seed(&self, seed: u64) {
        self.job_store.set_backoff_seed(seed);
    }

    pub fn id_generator(&self) -> Arc<dyn IdGenerator> {
        self.id_generator.clone()
    }

    pub fn trace_ids(&self) -> Arc<W3cTraceIds> {
        self.trace_ids.clone()
    }

    pub fn configure_retention_policy(&self, policy: RetentionPolicy) -> Result<()> {
        let mut state = self
            .retention_policy
            .write()
            .map_err(|_| StasisError::PortFailure("retention policy lock poisoned".to_string()))?;
        *state = policy;
        Ok(())
    }

    pub fn register_handler<H: JobHandler + 'static>(&self, handler: H) -> Result<()> {
        self.register_raw_handler(handler, false)
    }

    /// Register a raw JSON handler explicitly eligible to coexist with typed versions.
    /// Top-level `version` and `payload` are reserved for typed envelopes.
    pub fn register_legacy_handler<H: JobHandler + 'static>(&self, handler: H) -> Result<()> {
        self.register_raw_handler(handler, true)
    }

    fn register_raw_handler<H: JobHandler + 'static>(
        &self,
        handler: H,
        legacy_only: bool,
    ) -> Result<()> {
        let mut handlers = self
            .handlers
            .write()
            .map_err(|_| StasisError::PortFailure("handlers lock poisoned".to_string()))?;
        let versioned = self.versioned_handlers.read().map_err(|_| {
            StasisError::PortFailure("versioned handlers lock poisoned".to_string())
        })?;

        let job_type = handler.job_type().to_string();
        if handlers.contains_key(&job_type)
            || (!legacy_only && versioned.keys().any(|(name, _)| name == &job_type))
        {
            return Err(StasisError::PortFailure(format!(
                "consumer for job type '{job_type}' is already registered"
            )));
        }
        handlers.insert(
            job_type,
            RawHandlerEntry {
                handler: Arc::new(handler),
                legacy_only,
            },
        );
        Ok(())
    }

    /// Registers a portable typed job contract without registering an executable consumer.
    pub fn register_job<T: StasisJob>(&self) -> Result<()> {
        self.job_contracts.register_typed::<T>()
    }

    /// Registers a portable typed job contract, generating JSON Schema for `T` when
    /// [`StasisJob::input_schema`] is not overridden.
    pub fn register_job_with_schema<T: StasisJob + schemars::JsonSchema>(&self) -> Result<()> {
        self.job_contracts.register_typed_with_schema::<T>()
    }

    /// Registers an explicit portable [`crate::domain::runtime::typed_contract::JobContract`].
    pub fn register_job_contract(
        &self,
        contract: crate::domain::runtime::typed_contract::JobContract,
    ) -> Result<()> {
        self.job_contracts.register_contract(contract)
    }

    pub fn register_consumer<T, H>(&self, handler: H) -> Result<()>
    where
        T: StasisJob,
        H: JobConsumer<T> + 'static,
    {
        self.register_typed_consumer_inner::<T, H>(handler, false)
    }

    /// Explicitly replaces an already-registered typed consumer for `(T::NAME, T::VERSION)`.
    pub fn replace_consumer<T, H>(&self, handler: H) -> Result<()>
    where
        T: StasisJob,
        H: JobConsumer<T> + 'static,
    {
        self.register_typed_consumer_inner::<T, H>(handler, true)
    }

    fn register_typed_consumer_inner<T, H>(&self, handler: H, replace: bool) -> Result<()>
    where
        T: StasisJob,
        H: JobConsumer<T> + 'static,
    {
        let key = (T::NAME.to_string(), T::VERSION);
        let handlers = self
            .handlers
            .read()
            .map_err(|_| StasisError::PortFailure("handlers lock poisoned".to_string()))?;
        if handlers
            .get(T::NAME)
            .is_some_and(|entry| !entry.legacy_only)
        {
            return Err(StasisError::PortFailure(format!(
                "consumer for job type '{}' is already registered",
                T::NAME
            )));
        }
        let mut versioned = self.versioned_handlers.write().map_err(|_| {
            StasisError::PortFailure("versioned handlers lock poisoned".to_string())
        })?;
        if !replace && versioned.contains_key(&key) {
            return Err(StasisError::PortFailure(format!(
                "consumer for job type '{}' version {} is already registered",
                T::NAME,
                T::VERSION
            )));
        }
        // Keep the raw registry read lock through insertion (raw registration takes
        // the locks in the same order). Collision checks are atomic.
        // Validate or insert the contract before committing the consumer so an
        // incompatible contract never leaves a partial registration behind.
        self.job_contracts
            .register_contract_with_consumer(T::contract())?;
        versioned.insert(key, Arc::new(TypedJobHandler::<T, H>::new(handler)));
        Ok(())
    }

    /// Returns a read-only discovery handle for registered job contracts.
    pub fn jobs(&self) -> crate::application::runtime::job_registry::JobRegistryView {
        self.job_contracts.view()
    }

    pub async fn accept_inbound_json(
        &self,
        protocol: InboundProtocol,
        body: &[u8],
    ) -> Result<InboundAccept> {
        let trigger = decode_inbound_json(protocol, body)?;
        self.accept_inbound_trigger(trigger).await
    }

    pub async fn accept_inbound_job<T: StasisJob>(
        &self,
        protocol: InboundProtocol,
        idempotency_key: impl Into<String>,
        payload: T,
    ) -> Result<InboundAccept> {
        let trigger = trigger_from_job(protocol, idempotency_key, &payload)?;
        self.accept_inbound_trigger(trigger).await
    }

    async fn accept_inbound_trigger(
        &self,
        trigger: crate::domain::runtime::inbound_trigger::InboundJobTrigger,
    ) -> Result<InboundAccept> {
        accept_inbound_trigger(
            &self.job_store,
            &self.inbound_trigger_store,
            self.clock.as_ref(),
            self.id_generator.as_ref(),
            self.trace_ids.as_ref(),
            trigger,
        )
        .await
    }

    /// Allocates a new durable job ID from the runtime's configured ID generator.
    ///
    /// ID allocation is separate from durable job admission: it does not insert a job,
    /// reserve a slot, schedule execution, or create a worker assignment.
    pub async fn allocate_job_id(&self) -> Result<String> {
        self.id_generator.allocate("job").await
    }

    pub fn enqueue_job<T: StasisJob>(&self, payload: T) -> TypedEnqueueBuilder<T> {
        TypedEnqueueBuilder::new(
            payload,
            self.clock.clone(),
            self.id_generator.clone(),
            self.trace_ids.clone(),
            Arc::new(self.job_store.clone()),
        )
        .with_handle_stores(
            Arc::new(self.job_attempt_store.clone()),
            self.in_flight.clone(),
        )
    }

    /// Reconstructs a typed [`JobHandle<T>`](crate::application::runtime::job_handle::JobHandle)
    /// for an existing job ID. Contract identity is validated before decoding results.
    pub fn job_handle<T: StasisJob>(
        &self,
        job_id: impl Into<String>,
    ) -> crate::application::runtime::job_handle::JobHandle<T> {
        crate::application::runtime::job_handle::JobHandle::new(
            job_id.into(),
            Arc::new(self.job_store.clone()),
            Arc::new(self.job_attempt_store.clone()),
            self.clock.clone(),
            self.in_flight.clone(),
        )
    }

    /// Loads an existing job, validates that it exists and matches `(T::NAME, T::VERSION)`,
    /// and returns an incarnation-bound typed [`JobHandle<T>`](crate::application::runtime::job_handle::JobHandle).
    pub async fn attach_job<T: StasisJob>(
        &self,
        job_id: impl Into<String>,
    ) -> Result<crate::application::runtime::job_handle::JobHandle<T>> {
        let job_id = job_id.into();
        let job = self
            .job_store
            .get(&job_id)
            .await?
            .ok_or_else(|| StasisError::PortFailure(format!("job not found: {job_id}")))?;
        crate::application::runtime::job_handle::validate_job_contract::<T>(&job, None)?;
        let incarnation = (job.incarnation > 0).then_some(job.incarnation);
        Ok(
            crate::application::runtime::job_handle::JobHandle::new_bound(
                job_id,
                incarnation,
                Arc::new(self.job_store.clone()),
                Arc::new(self.job_attempt_store.clone()),
                self.clock.clone(),
                self.in_flight.clone(),
            ),
        )
    }

    pub fn continue_with<C: StasisJob>(
        &self,
        parent_job_id: impl Into<String>,
        child: C,
    ) -> ContinuationBuilder<C> {
        ContinuationBuilder::new(
            parent_job_id.into(),
            child,
            self.clock.clone(),
            self.id_generator.clone(),
            Arc::new(self.job_store.clone()),
            Arc::new(self.continuation_store.clone()),
        )
    }

    pub fn job_context_services(&self) -> JobContextServices {
        JobContextServices {
            job_store: Arc::new(self.job_store.clone()),
            outbox_store: Arc::new(self.outbox_store.clone()),
            wait_store: Arc::new(self.wait_store.clone()),
            continuation_store: Arc::new(self.continuation_store.clone()),
            clock: self.clock.clone(),
            id_generator: self.id_generator.clone(),
            app_services: self.app_services.clone(),
        }
    }

    fn resolve_handler(&self, job: &Job) -> Result<Option<Arc<dyn JobHandler>>> {
        use crate::domain::runtime::typed_contract::{
            TypedEnvelopeInspection, inspect_typed_envelope,
        };
        let handlers = self
            .handlers
            .read()
            .map_err(|_| StasisError::PortFailure("handlers lock poisoned".into()))?;
        let raw = handlers.get(&job.job_type);
        // Unrestricted raw handlers keep their existing opaque-wire semantics.
        if let Some(entry) = raw.filter(|entry| !entry.legacy_only) {
            return Ok(Some(entry.handler.clone()));
        }
        let versioned = self
            .versioned_handlers
            .read()
            .map_err(|_| StasisError::PortFailure("versioned handlers lock poisoned".into()))?;
        match inspect_typed_envelope(&job.payload_ref) {
            TypedEnvelopeInspection::Versioned(version) => {
                Ok(versioned.get(&(job.job_type.clone(), version)).cloned())
            }
            TypedEnvelopeInspection::LegacyRawJson if raw.is_some() => {
                Ok(raw.map(|entry| entry.handler.clone()))
            }
            _ => {
                // Preserve typed-only diagnostics for unversioned/malformed input.
                Ok(versioned
                    .iter()
                    .filter(|((name, _), _)| name == &job.job_type)
                    .min_by_key(|((_, version), _)| *version)
                    .map(|(_, handler)| handler.clone()))
            }
        }
    }

    async fn emit_lifecycle_with_output(
        &self,
        job: &Job,
        event: JobLifecycleEvent,
        parent_output_json: Option<String>,
    ) -> Result<()> {
        if let Some(handler) = self.resolve_handler(job)?
            && let Err(err) = handler
                .on_lifecycle_committed(
                    job,
                    &event,
                    &format!(
                        "{}:{}:{}:{}",
                        job.id, job.incarnation, job.execution_epoch, job.version
                    ),
                )
                .await
        {
            self.metrics
                .incr_counter(metric_keys::JOB_LIFECYCLE_HOOK_FAILURE_TOTAL, 1);
            return Err(err);
        }
        settle_continuations(
            &self.continuation_store,
            &self.job_store,
            self.clock.as_ref(),
            self.id_generator.as_ref(),
            job,
            &event,
            parent_output_json,
        )
        .await
    }

    pub async fn recover_stale_now(&self) -> Result<StaleRecoverReport> {
        self.recover_stale(self.clock.now()).await
    }

    pub async fn recover_stale(&self, now: DateTime<Utc>) -> Result<StaleRecoverReport> {
        let start_epoch = self.auto_recovery.snapshot_epoch();
        match self.run_recover_stale(now).await {
            Ok(report) => {
                self.auto_recovery.mark_clean_if_unchanged(start_epoch, now);
                Ok(report)
            }
            Err(err) => {
                self.auto_recovery.note_recovery_needed();
                Err(err)
            }
        }
    }

    async fn run_recover_stale(&self, now: DateTime<Utc>) -> Result<StaleRecoverReport> {
        let expired = self.job_store.list_expired_leases(now).await?;
        let mut report = StaleRecoverReport::default();
        for job in expired {
            let result = self.job_store.recover_execution(&job).await?;
            if result == CommitResult::Committed {
                let current = self.job_store.get(&job.id).await?.unwrap();
                if current.state == JobState::DeadLetter {
                    report.dead_lettered += 1;
                } else {
                    report.recovered += 1;
                }
            }
        }
        self.replay_lifecycle().await?;
        Ok(report)
    }

    async fn recover_stale_for_poll(&self, now: DateTime<Utc>) -> Result<()> {
        if crate::application::runtime::task_seam::installed() {
            self.recover_stale(now).await?;
            return Ok(());
        }
        loop {
            enum Action {
                Skip,
                Wait {
                    flight: Arc<RecoveryFlight>,
                    sufficient: bool,
                },
                Lead {
                    flight: Arc<RecoveryFlight>,
                    start_epoch: u64,
                },
            }

            let action = {
                let mut state = self.auto_recovery.state.lock().map_err(|_| {
                    StasisError::PortFailure("auto recovery lock poisoned".to_string())
                })?;
                let interval = Duration::milliseconds(state.interval_ms.max(0));
                let is_dirty = state.dirty_epoch != state.clean_epoch;
                if !is_dirty
                    && let Some(last) = state.last_clean_at
                    && AutoRecoveryCoordinator::is_covered(now, last, interval)
                {
                    Action::Skip
                } else if let Some(flight) = state.in_flight.clone() {
                    let sufficient = now <= flight.target_now
                        || AutoRecoveryCoordinator::is_covered(now, flight.target_now, interval);
                    Action::Wait { flight, sufficient }
                } else {
                    let flight = Arc::new(RecoveryFlight::new(now));
                    let start_epoch = state.dirty_epoch;
                    state.in_flight = Some(flight.clone());
                    Action::Lead {
                        flight,
                        start_epoch,
                    }
                }
            };

            match action {
                Action::Skip => return Ok(()),
                Action::Wait { flight, sufficient } => match flight.wait().await {
                    RecoveryFlightOutcome::Completed => {
                        if sufficient {
                            return Ok(());
                        }
                    }
                    RecoveryFlightOutcome::Failed(message) => {
                        return Err(StasisError::PortFailure(message));
                    }
                    RecoveryFlightOutcome::Cancelled | RecoveryFlightOutcome::Running => {}
                },
                Action::Lead {
                    flight,
                    start_epoch,
                } => {
                    let mut guard = RecoveryFlightGuard {
                        coordinator: self.auto_recovery.clone(),
                        flight: flight.clone(),
                        completed: false,
                    };
                    let result = self.run_recover_stale(now).await;
                    guard.completed = true;
                    match result {
                        Ok(_report) => {
                            if let Ok(mut state) = self.auto_recovery.state.lock() {
                                if state
                                    .in_flight
                                    .as_ref()
                                    .is_some_and(|active| Arc::ptr_eq(active, &flight))
                                {
                                    state.in_flight = None;
                                }
                                if state.dirty_epoch == start_epoch {
                                    state.clean_epoch = start_epoch;
                                    state.last_clean_at = Some(now);
                                }
                            }
                            flight.finish(RecoveryFlightOutcome::Completed);
                            return Ok(());
                        }
                        Err(err) => {
                            let message = err.to_string();
                            if let Ok(mut state) = self.auto_recovery.state.lock() {
                                if state
                                    .in_flight
                                    .as_ref()
                                    .is_some_and(|active| Arc::ptr_eq(active, &flight))
                                {
                                    state.in_flight = None;
                                }
                                state.dirty_epoch = state.dirty_epoch.saturating_add(1);
                            }
                            flight.finish(RecoveryFlightOutcome::Failed(message));
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    /// Atomically cancel the observed incarnation only in the authorized states.
    /// Lifecycle receipts remain durable for normal replay.
    pub async fn cancel_if(
        &self,
        job_id: &str,
        incarnation: u64,
        allowed_states: &[JobState],
    ) -> Result<CancelOutcome> {
        let outcome = self
            .job_store
            .cancel_execution_if(job_id, incarnation, allowed_states)
            .await?;
        if let CancelOutcome::Committed(job) = &outcome {
            runtime_job_dx::request_cancel(&self.in_flight, job_id, job.execution_epoch);
            self.auto_recovery.note_recovery_needed();
        }
        Ok(outcome)
    }

    pub async fn cancel(&self, job_id: &str) -> Result<bool> {
        let Some(job) = self.job_store.cancel_execution(job_id).await? else {
            return Ok(false);
        };
        self.job_store.delete_steps(job_id).await?;
        runtime_job_dx::request_cancel(&self.in_flight, job_id, job.execution_epoch);
        if let Err(err) = self.replay_lifecycle().await {
            self.auto_recovery.note_recovery_needed();
            return Err(err);
        }
        Ok(true)
    }

    pub async fn replay_lifecycle(&self) -> Result<usize> {
        // The sim scheduler is single-threaded. Tokio's fair `lock` can queue
        // behind a waiter the scheduler will not poll, even when `try_lock`
        // can take the free permit. Production still awaits `lock`.
        let _delivery = if crate::application::runtime::task_seam::installed() {
            loop {
                if let Ok(guard) = self.lifecycle_delivery.try_lock() {
                    break guard;
                }
                crate::application::runtime::task_seam::coop_yield().await;
            }
        } else {
            self.lifecycle_delivery.lock().await
        };
        let pending = self.job_store.pending_lifecycle().await?;
        let count = pending.len();
        for (key, receipt) in pending {
            let job: Job = serde_json::from_str(&receipt.job_json)
                .map_err(|e| StasisError::PortFailure(e.to_string()))?;
            self.emit_lifecycle_with_output(&job, receipt.lifecycle, receipt.output_json)
                .await?;
            self.job_store
                .mark_lifecycle_delivered(&key, &receipt.digest)
                .await?;
        }
        Ok(count)
    }

    pub async fn fail(&self, job_id: &str) -> Result<bool> {
        let Some(job) = self.job_store.fail_execution(job_id).await? else {
            return Ok(false);
        };
        runtime_job_dx::request_cancel(&self.in_flight, job_id, job.execution_epoch);
        if let Err(err) = self.replay_lifecycle().await {
            self.auto_recovery.note_recovery_needed();
            return Err(err);
        }
        self.metrics
            .incr_counter(metric_keys::JOB_DEAD_LETTER_TOTAL, 1);
        Ok(true)
    }

    pub async fn delete(&self, job_id: &str) -> Result<bool> {
        let Some(job) = self.job_store.get(job_id).await? else {
            return Ok(false);
        };
        if !runtime_job_dx::is_terminal(&job.state) {
            return Err(StasisError::PortFailure(format!(
                "refusing to delete non-terminal job {} ({:?}); cancel or fail first",
                job.id, job.state
            )));
        }
        self.job_store.delete(job_id).await
    }

    pub async fn signal<E: StasisEvent>(
        &self,
        correlation_key: impl Into<String>,
        event: E,
    ) -> Result<bool> {
        runtime_job_dx::signal_event(
            &self.job_store,
            &self.wait_store,
            self.clock.as_ref(),
            correlation_key.into(),
            event,
        )
        .await
    }

    pub async fn acquire_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        self.lease_store
            .acquire(
                ResourceKey(resource.into()),
                OwnerId(owner.into()),
                runtime_job_dx::chrono_ttl(ttl),
                self.clock.now(),
                false,
            )
            .await
    }

    pub async fn force_acquire_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        self.lease_store
            .acquire(
                ResourceKey(resource.into()),
                OwnerId(owner.into()),
                runtime_job_dx::chrono_ttl(ttl),
                self.clock.now(),
                true,
            )
            .await
    }

    pub async fn renew_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        fencing_token: FencingToken,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        self.lease_store
            .renew(
                &ResourceKey(resource.into()),
                &OwnerId(owner.into()),
                fencing_token,
                runtime_job_dx::chrono_ttl(ttl),
                self.clock.now(),
            )
            .await
    }

    pub async fn release_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        fencing_token: FencingToken,
    ) -> Result<bool> {
        self.lease_store
            .release(
                &ResourceKey(resource.into()),
                &OwnerId(owner.into()),
                fencing_token,
                self.clock.now(),
            )
            .await
    }

    pub async fn transfer_lease(
        &self,
        resource: impl Into<String>,
        from: impl Into<String>,
        to: impl Into<String>,
        fencing_token: FencingToken,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        self.lease_store
            .transfer(
                &ResourceKey(resource.into()),
                &OwnerId(from.into()),
                OwnerId(to.into()),
                fencing_token,
                runtime_job_dx::chrono_ttl(ttl),
                self.clock.now(),
            )
            .await
    }

    pub async fn validate_fence(
        &self,
        resource: impl Into<String>,
        fencing_token: FencingToken,
    ) -> Result<bool> {
        self.lease_store
            .validate_fence(
                &ResourceKey(resource.into()),
                fencing_token,
                self.clock.now(),
            )
            .await
    }

    pub async fn watch_lease(&self, resource: impl Into<String>) -> Result<Option<ResourceLease>> {
        self.lease_store.get(&ResourceKey(resource.into())).await
    }

    pub fn register_event_publisher<P: EventPublisher + 'static>(
        &self,
        publisher: P,
    ) -> Result<()> {
        let mut state = self
            .publisher
            .write()
            .map_err(|_| StasisError::PortFailure("publisher lock poisoned".to_string()))?;

        *state = Some(Arc::new(publisher));
        Ok(())
    }

    pub fn configure_outbox_publish_policy(&self, policy: OutboxPublishPolicy) -> Result<()> {
        let mut state = self
            .publish_policy
            .write()
            .map_err(|_| StasisError::PortFailure("publish policy lock poisoned".to_string()))?;

        *state = policy;
        Ok(())
    }

    pub async fn enqueue(&self, job: NewJob) -> Result<()> {
        self.job_store.insert(job.into_job()).await
    }

    pub async fn register_recurring(&self, definition: RecurringDefinition) -> Result<()> {
        self.recurring_store.insert(definition).await
    }

    pub async fn list_job_attempts(&self, job_id: &str) -> Result<Vec<JobAttempt>> {
        self.job_attempt_store.list_by_job_id(job_id).await
    }

    pub async fn list_attempts_by_guardrail_code(
        &self,
        guardrail_code: &str,
    ) -> Result<Vec<JobAttempt>> {
        self.job_attempt_store
            .list_by_guardrail_code(guardrail_code)
            .await
    }

    pub async fn list_attempts_by_execution_id(
        &self,
        execution_id: &str,
    ) -> Result<Vec<JobAttempt>> {
        self.job_attempt_store
            .list_by_execution_id(execution_id)
            .await
    }

    pub async fn list_lineage_events(&self, job_id: &str) -> Result<Vec<OutboxEvent>> {
        self.outbox_store.list_by_job_id(job_id).await
    }

    pub async fn list_lineage_events_by_execution_id(
        &self,
        execution_id: &str,
    ) -> Result<Vec<OutboxEvent>> {
        self.outbox_store.list_by_execution_id(execution_id).await
    }

    pub async fn list_lineage_events_by_thread_id(
        &self,
        thread_id: &str,
    ) -> Result<Vec<OutboxEvent>> {
        self.outbox_store.list_by_thread_id(thread_id).await
    }

    pub async fn investigate_lineage(
        &self,
        query: RuntimeLineageQuery,
    ) -> Result<RuntimeLineageReport> {
        InvestigateRuntimeLineage::new(self.job_attempt_store.clone(), self.outbox_store.clone())
            .execute(query)
            .await
    }

    pub async fn get_replay_report(&self, job_id: &str) -> Result<ReplayReport> {
        Ok(ReplayReport {
            job_id: job_id.to_string(),
            attempts: self.list_job_attempts(job_id).await?,
            lineage_events: self.list_lineage_events(job_id).await?,
        })
    }

    pub async fn process_once_now(&self, queue: &str, worker_id: &str) -> Result<Option<String>> {
        self.process_once(queue, worker_id, self.clock.now()).await
    }

    pub async fn process_once_now_with_capabilities(
        &self,
        queue: &str,
        worker_id: &str,
        worker: &crate::domain::runtime::placement::WorkerCapabilities,
    ) -> Result<Option<String>> {
        self.process_once_with_capabilities(queue, worker_id, self.clock.now(), worker)
            .await
    }

    pub async fn replay_dead_letter_now(&self, job_id: &str) -> Result<bool> {
        self.replay_dead_letter(job_id, self.clock.now()).await
    }

    pub async fn replay_dead_letter_resetting_steps_now(&self, job_id: &str) -> Result<bool> {
        self.replay_dead_letter_resetting_steps(job_id, self.clock.now())
            .await
    }

    pub async fn publish_pending_events_now(&self, limit: usize) -> Result<usize> {
        self.publish_pending_events(limit, self.clock.now()).await
    }

    pub async fn materialize_recurring_now(&self, scheduler_id: &str) -> Result<usize> {
        self.materialize_recurring(self.clock.now(), scheduler_id)
            .await
    }

    pub async fn prune_terminal_records(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        Ok(RetentionPruneReport {
            jobs_pruned: self.job_store.prune_terminal_before(cutoff).await?,
            attempts_pruned: self.job_attempt_store.prune_finished_before(cutoff).await?,
            outbox_events_pruned: self.outbox_store.prune_non_pending_before(cutoff).await?,
            ..RetentionPruneReport::default()
        })
    }

    pub async fn enforce_retention(&self, now: DateTime<Utc>) -> Result<RetentionPruneReport> {
        let policy = self
            .retention_policy
            .read()
            .map_err(|_| StasisError::PortFailure("retention policy lock poisoned".to_string()))?
            .clone();
        let cutoff = now - Duration::days(policy.terminal_ttl_days.max(0));
        let mut report = self.prune_terminal_records(cutoff).await?;
        let receipt_cutoff = now - Duration::days(policy.receipt_ttl_days.max(0));
        let cleanup_cutoff = now - Duration::days(policy.cleanup_ttl_days.max(0));
        let (receipts, cleanups) = self
            .job_store
            .prune_retained_before(receipt_cutoff, cleanup_cutoff)
            .await?;
        report.receipts_pruned = receipts;
        report.cleanups_pruned = cleanups;
        Ok(report)
    }

    pub async fn enforce_retention_now(&self) -> Result<RetentionPruneReport> {
        self.enforce_retention(self.clock.now()).await
    }

    /// Coalesce due slots into one root per definition. The scheduler ID remains
    /// for API compatibility; a snapshot compare-and-swap fences publication.
    ///
    /// The idempotency key is [`recurring_fire_key`]: `recurring:{id}:{next_run_at}`.
    /// A root that was stored without its cadence update commits again as the
    /// same key, so the cadence advances and no second job is inserted.
    pub async fn materialize_recurring(
        &self,
        now: DateTime<Utc>,
        _scheduler_id: &str,
    ) -> Result<usize> {
        let mut due = self.recurring_store.list_due(now).await?;
        due.sort_by(|left, right| left.id.cmp(&right.id));
        let mut produced = 0usize;
        let mut unresolved = Vec::new();

        for definition in due {
            // Only the split-write scheduler persists leases. With a legacy
            // lease we cannot tell whether its slot was already published.
            if definition.lease_owner.is_some() || definition.lease_expires_at.is_some() {
                unresolved.push(definition.id);
                continue;
            }
            let next = definition.compute_next_run_at(now)?;
            let id = self
                .id_generator
                .allocate(&definition.id)
                .await?
                .to_string();
            let job = self.recurring_fire_job(&definition, &id, now);
            if self
                .job_store
                .commit_recurring(
                    &self.recurring_store,
                    &definition,
                    job.into_job(),
                    now,
                    next,
                )
                .await?
            {
                produced += 1;
            }
        }

        if !unresolved.is_empty() {
            return Err(StasisError::PortFailure(format!(
                "unresolved legacy lease on recurring definitions [{}]; reconcile pending slots before resuming their scheduling",
                unresolved.join(", "),
            )));
        }
        Ok(produced)
    }

    /// Publish due fires and return before the cadence commit.
    ///
    /// The sim crash fault calls this. It does not take a scheduler lease:
    /// a leftover lease is an unresolved legacy slot, and materialize will not
    /// guess at it. The next [`Self::materialize_recurring`] sees the same
    /// [`recurring_fire_key`], advances the cadence, and does not insert again.
    pub async fn enqueue_due_recurring_without_advancing(
        &self,
        now: DateTime<Utc>,
        _scheduler_id: &str,
    ) -> Result<usize> {
        let mut due = self.recurring_store.list_due(now).await?;
        due.sort_by(|left, right| left.id.cmp(&right.id));
        let mut produced = 0usize;
        for definition in due {
            if definition.lease_owner.is_some() || definition.lease_expires_at.is_some() {
                continue;
            }
            if self.enqueue_recurring_fire(&definition, now).await? {
                produced += 1;
            }
        }
        Ok(produced)
    }

    fn recurring_fire_job(
        &self,
        definition: &RecurringDefinition,
        id: &str,
        now: DateTime<Utc>,
    ) -> NewJob {
        NewJob {
            id: id.to_string(),
            queue: definition.queue.clone(),
            job_type: definition.job_type.clone(),
            payload_ref: definition.payload_template_ref.clone(),
            priority: 100,
            max_attempts: definition.max_attempts,
            idempotency_key: recurring_fire_key(&definition.id, definition.next_run_at),
            correlation_id: definition.id.clone(),
            causation_id: definition.id.clone(),
            trace_id: trace_id_for_enqueue(|| definition.id.clone()),
            input_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                definition.payload_template_ref.clone(),
            )),
            placement: crate::domain::runtime::placement::PlacementConstraints::default(),
            scheduled_at: now + Duration::seconds(definition.jitter_seconds.max(0)),
            backoff_policy: Default::default(),
        }
    }

    async fn enqueue_recurring_fire(
        &self,
        definition: &RecurringDefinition,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let id = self.id_generator.allocate(&definition.id).await?;
        let job = self.recurring_fire_job(definition, &id, now);
        let stored = self
            .job_store
            .insert_if_new_idempotency_key(job.into_job())
            .await?;
        Ok(stored == id)
    }

    pub async fn process_once(
        &self,
        queue: &str,
        worker_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<String>> {
        self.process_once_with_capabilities(
            queue,
            worker_id,
            now,
            &crate::domain::runtime::placement::WorkerCapabilities::any(),
        )
        .await
    }

    pub async fn process_once_with_capabilities(
        &self,
        queue: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        worker: &crate::domain::runtime::placement::WorkerCapabilities,
    ) -> Result<Option<String>> {
        #[allow(clippy::disallowed_methods)] // metrics duration only
        let worker_started = Instant::now();
        let worker_parent = inbound_trace_context_for_propagation();
        let _worker_span = self.tracing.start_span_with_trace_context(
            span_names::WORKER_PROCESS_ONCE,
            &[
                OtelAttribute::string("stasis.queue", queue.to_string()),
                OtelAttribute::string("stasis.worker_id", worker_id.to_string()),
            ],
            worker_parent.as_ref(),
        );
        self.metrics
            .incr_counter(metric_keys::WORKER_PROCESS_ONCE_TOTAL, 1);

        self.recover_stale_for_poll(now).await?;
        // Recovery commits inside the native lock at `clock.now()`, which can
        // be later than the caller's sample. A zero-delay retry is scheduled
        // at that later reading (`native_completion_atomicity`). Move forward
        // on this same clock so the retry is due in this tick. The SDK passes
        // `clock.now()`, not `Utc::now()`, so this cannot pull in a second clock.
        let now = now.max(self.clock.now());

        let Some(mut job) = self
            .job_store
            .lease_due(queue, worker_id, now, DEFAULT_JOB_LEASE_SECONDS, worker)
            .await?
        else {
            self.metrics.observe_duration_ms(
                metric_keys::WORKER_PROCESS_ONCE_DURATION_MS,
                worker_started.elapsed().as_millis() as u64,
            );
            return Ok(None);
        };
        // A newly leased job can expire (or be forced to expire with ttl=0); ensure the
        // next poll does not skip stale-lease recovery based on a pre-lease clean sweep.
        self.auto_recovery.note_recovery_needed();

        job.state = JobState::Running;
        job.started_at = job.started_at.or(Some(now));
        let job_identity = RuntimeJobIdentityContext::from(&job);
        let Some(running) = runtime_job_dx::running_snapshot(&self.job_store, job).await? else {
            return Ok(None);
        };
        job = running;
        #[allow(clippy::disallowed_methods)] // metrics duration only
        let processing_started = Instant::now();

        let handler = self.resolve_handler(&job)?;

        let job_parent =
            parent_trace_context(&job.trace_id).or_else(inbound_trace_context_for_propagation);
        let _job_span = self.tracing.start_span_with_trace_context(
            span_names::JOB_EXECUTE,
            &job_execute_span_attributes(&job),
            job_parent.as_ref(),
        );

        let outcome = {
            let (outcome, _guard) = runtime_job_dx::execute_handler_with_cache(
                handler,
                &job,
                worker_id,
                self.job_context_services(),
                &self.in_flight,
                self.workload_cache.clone(),
            )
            .await?;
            outcome
        };

        let counter = match &outcome {
            JobExecutionOutcome::Success { .. } => metric_keys::JOB_SUCCEEDED_TOTAL,
            JobExecutionOutcome::RetryableFailure { .. } => {
                metric_keys::JOB_RETRYABLE_FAILURE_TOTAL
            }
            JobExecutionOutcome::FatalFailure { .. } => metric_keys::JOB_FATAL_FAILURE_TOTAL,
            JobExecutionOutcome::Deferred { .. } => metric_keys::JOB_DEFERRED_TOTAL,
        };
        self.metrics.observe_duration_ms(
            metric_keys::JOB_PROCESS_DURATION_MS,
            processing_started.elapsed().as_millis() as u64,
        );
        let observation =
            serde_json::to_string(&outcome).map_err(|e| StasisError::PortFailure(e.to_string()))?;
        let drop_steps = matches!(outcome, JobExecutionOutcome::Success { .. });
        let step_job_id = job.id.clone();
        let committed = self.job_store.commit_execution(&job, outcome).await;
        if !matches!(
            &committed,
            Ok(CommitResult::Committed | CommitResult::AlreadyCommittedSameDigest)
        ) && let Some(grant) = ExecutionGrant::from_job(&job)
        {
            self.job_store.observe_cleanup(&grant, observation).await?;
        }
        let committed = committed?;
        if committed == CommitResult::Committed {
            if drop_steps {
                self.job_store.delete_steps(&step_job_id).await?;
            }
            self.metrics.incr_counter(counter, 1);
            if let Err(err) = self.replay_lifecycle().await {
                self.auto_recovery.note_recovery_needed();
                return Err(err);
            }
        }

        self.metrics.observe_duration_ms(
            metric_keys::WORKER_PROCESS_ONCE_DURATION_MS,
            worker_started.elapsed().as_millis() as u64,
        );
        Ok(Some(job_identity.job_id))
    }

    pub async fn replay_dead_letter(&self, job_id: &str, now: DateTime<Utc>) -> Result<bool> {
        self.job_store.replay_dead_letter(job_id, now, false).await
    }

    /// Replay a dead-lettered job and drop its completed steps.
    ///
    /// The generation bump and the state change commit together, so a crash
    /// cannot leave the job runnable against a half-reset step log. The provider
    /// idempotency key changes with the generation. Stasis does not void the
    /// earlier provider charge.
    pub async fn replay_dead_letter_resetting_steps(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        self.job_store.replay_dead_letter(job_id, now, true).await
    }

    pub async fn publish_pending_events(&self, limit: usize, now: DateTime<Utc>) -> Result<usize> {
        let publisher = {
            let state = self
                .publisher
                .read()
                .map_err(|_| StasisError::PortFailure("publisher lock poisoned".to_string()))?;
            state.clone()
        };

        let Some(publisher) = publisher else {
            return Ok(0);
        };

        let policy = self
            .publish_policy
            .read()
            .map_err(|_| StasisError::PortFailure("publish policy lock poisoned".to_string()))?
            .clone();

        let claims = self
            .outbox_store
            .claim_pending("outbox-publisher", now, DEFAULT_JOB_LEASE_SECONDS, limit)
            .await?;
        let mut published = 0usize;
        let operation_telemetry =
            OperationTelemetry::new(self.metrics.clone(), self.tracing.clone());

        for claim in claims {
            let token = claim.claim_token;
            let mut event = claim.event;
            let event_type = runtime_event_type_name(&event.event.event_type);
            let _publish_span =
                operation_telemetry.outbox_publish_span(event_type, &event.event.job_id);

            match publisher.publish(&event).await {
                Ok(()) => {
                    event.status = OutboxStatus::Published;
                    event.publish_attempts = event.publish_attempts.saturating_add(1);
                    event.published_at = Some(now);
                    event.next_attempt_at = None;
                    event.last_publish_error = None;
                    event.claimed_by = None;
                    event.claim_expires_at = None;
                    if self.outbox_store.settle(event, token).await? {
                        published += 1;
                        self.metrics
                            .incr_counter(metric_keys::OUTBOX_PUBLISH_SUCCESS_TOTAL, 1);
                    }
                }
                Err(err) => {
                    event.publish_attempts = event.publish_attempts.saturating_add(1);
                    event.published_at = None;
                    event.last_publish_error = Some(err.to_string());

                    if event.publish_attempts >= policy.max_attempts {
                        event.status = OutboxStatus::Failed;
                        event.next_attempt_at = None;
                    } else {
                        let exponent = event.publish_attempts - 1;
                        let mut delay = policy
                            .base_delay_seconds
                            .saturating_mul(2_i64.saturating_pow(exponent));
                        delay = delay.min(policy.max_delay_seconds);
                        event.status = OutboxStatus::Pending;
                        event.next_attempt_at = Some(now + Duration::seconds(delay.max(0)));
                    }
                    event.claimed_by = None;
                    event.claim_expires_at = None;

                    self.outbox_store.settle(event, token).await?;
                    self.metrics
                        .incr_counter(metric_keys::OUTBOX_PUBLISH_FAILURE_TOTAL, 1);
                }
            }
        }

        Ok(published)
    }
}
