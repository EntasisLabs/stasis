use crate::application::runtime::in_memory_runtime::JobHandler;
use crate::application::runtime::job_continuation::ContinuationBuilder;
use crate::application::runtime::job_lifecycle::StaleRecoverReport;
use crate::application::runtime::recurring_schedule::RecurringSchedule;
use crate::application::runtime::runtime_factory::RuntimeBackend;
use crate::application::runtime::runtime_factory::RuntimeComposition;
#[cfg(feature = "surreal")]
use crate::application::runtime::runtime_factory::SurrealAuth;
use crate::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
use crate::application::runtime::typed_job::{JobConsumer, TypedEnqueueBuilder};
use crate::domain::errors::Result;
use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundProtocol};
use crate::domain::runtime::job::{CancelOutcome, JobState, NewJob};
use crate::domain::runtime::placement::WorkerCapabilities;
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::domain::runtime::resource_lease::{FencingToken, ResourceLease};
use crate::domain::runtime::typed_contract::{StasisEvent, StasisJob};
use crate::ports::outbound::runtime::job_store::JobStore;
use crate::ports::outbound::runtime::outbox_store::OutboxStore;
use crate::ports::outbound::runtime::recurring_store::RecurringStore;
use crate::sdk::worker::Worker;

/// Snapshot of high-level runtime queue, outbox, and recurring workload counts.
#[derive(Clone, Debug, Default)]
pub struct RuntimeStatsSnapshot {
    pub enqueued_jobs: usize,
    pub running_jobs: usize,
    pub succeeded_jobs: usize,
    pub failed_jobs: usize,
    pub dead_letter_jobs: usize,
    pub pending_outbox_events: usize,
    pub recurring_definitions: usize,
}

async fn finish_receive(task: tokio::task::JoinHandle<Result<()>>, label: &str) -> Result<()> {
    task.await.map_err(|err| {
        crate::domain::errors::StasisError::PortFailure(format!("{label} receive task: {err}"))
    })?
}

/// Backend-agnostic facade for runtime queue, outbox, and recurring operations.
#[derive(Clone)]
pub struct RuntimeSdk {
    runtime: RuntimeComposition,
}

/// Preferred public runtime naming.
pub type StasisRuntime = RuntimeSdk;

crate::async_store! {
impl crate::ports::outbound::runtime::inbox::Inbox for RuntimeSdk {
    async fn admit_json(
        &self,
        protocol: InboundProtocol,
        body: &[u8],
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        self.accept_inbound_json(protocol, body).await
    }
}
}

impl RuntimeSdk {
    /// Creates a new facade over a pre-built runtime composition.
    pub fn new(runtime: RuntimeComposition) -> Self {
        Self { runtime }
    }

    /// Opt in on an already-built SDK handle. Later SDK/worker clones share the cache.
    pub fn with_workload_cache(mut self, cache: crate::workload_cache::WorkloadCache) -> Self {
        self.runtime.set_workload_cache(cache);
        self
    }

    /// Access the cache also injected into handler contexts, if configured.
    pub fn workload_cache(&self) -> Option<&crate::workload_cache::WorkloadCache> {
        self.runtime.workload_cache()
    }

    /// Builds an in-memory runtime facade with default wiring.
    pub async fn in_memory() -> Result<Self> {
        Self::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::InMemory)).await
    }

    /// Builds a surreal-mem runtime facade with default wiring.
    #[cfg(feature = "surreal-native")]
    pub async fn surreal_mem(
        namespace: impl Into<String>,
        database: impl Into<String>,
    ) -> Result<Self> {
        Self::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::surreal_mem(
            namespace, database,
        )))
        .await
    }

    /// Builds a remote websocket surreal runtime facade with default wiring.
    #[cfg(feature = "surreal")]
    pub async fn surreal_ws(
        endpoint: impl Into<String>,
        namespace: impl Into<String>,
        database: impl Into<String>,
    ) -> Result<Self> {
        Self::surreal_ws_with_auth(endpoint, namespace, database, None).await
    }

    /// Builds a remote websocket surreal runtime facade with optional root credentials.
    #[cfg(feature = "surreal")]
    pub async fn surreal_ws_with_auth(
        endpoint: impl Into<String>,
        namespace: impl Into<String>,
        database: impl Into<String>,
        auth: Option<SurrealAuth>,
    ) -> Result<Self> {
        let mut backend = RuntimeBackend::surreal_ws(endpoint, namespace, database);
        if let Some(auth) = auth {
            backend = backend.with_surreal_auth(auth);
        }
        Self::from_builder(StasisRuntimeBuilder::new(backend)).await
    }

    /// Builds an embedded surreal-kv runtime facade with default wiring.
    #[cfg(feature = "surreal-native")]
    pub async fn surreal_kv(
        path: impl Into<String>,
        namespace: impl Into<String>,
        database: impl Into<String>,
    ) -> Result<Self> {
        Self::surreal_kv_with_auth(path, namespace, database, None).await
    }

    /// Builds an embedded surreal-kv runtime facade with optional root credentials.
    #[cfg(feature = "surreal-native")]
    pub async fn surreal_kv_with_auth(
        path: impl Into<String>,
        namespace: impl Into<String>,
        database: impl Into<String>,
        auth: Option<SurrealAuth>,
    ) -> Result<Self> {
        let mut backend = RuntimeBackend::surreal_kv(path, namespace, database);
        if let Some(auth) = auth {
            backend = backend.with_surreal_auth(auth);
        }
        Self::from_builder(StasisRuntimeBuilder::new(backend)).await
    }

    /// Builds a surreal-mem runtime facade with optional root credentials.
    #[cfg(feature = "surreal-native")]
    pub async fn surreal_mem_with_auth(
        namespace: impl Into<String>,
        database: impl Into<String>,
        auth: Option<SurrealAuth>,
    ) -> Result<Self> {
        let mut backend = RuntimeBackend::surreal_mem(namespace, database);
        if let Some(auth) = auth {
            backend = backend.with_surreal_auth(auth);
        }
        Self::from_builder(StasisRuntimeBuilder::new(backend)).await
    }

    /// Builds an in-memory SQLite runtime facade with default wiring.
    #[cfg(feature = "sqlite")]
    pub async fn sqlite_memory() -> Result<Self> {
        Self::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::sqlite_memory())).await
    }

    /// Builds a file-backed SQLite runtime facade with default wiring.
    #[cfg(feature = "sqlite")]
    pub async fn sqlite_file(path: impl Into<String>) -> Result<Self> {
        Self::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::sqlite_file(path))).await
    }

    /// Builds a runtime facade from a fully configured runtime builder.
    pub async fn from_builder(builder: StasisRuntimeBuilder) -> Result<Self> {
        let runtime = builder.build().await?;
        Ok(Self::new(runtime))
    }

    /// Builds a runtime facade and returns composition-root bridge handles (MCP/agent).
    pub async fn from_builder_with_handles(
        builder: StasisRuntimeBuilder,
    ) -> Result<(
        Self,
        crate::application::runtime::stasis_runtime_builder::McpBridgeHandles,
    )> {
        let (runtime, handles) = builder.build_with_handles().await?;
        Ok((Self::new(runtime), handles))
    }

    /// Returns a shared reference to the underlying runtime composition.
    pub fn runtime(&self) -> &RuntimeComposition {
        &self.runtime
    }

    /// Clock the runtime was built with. `process_once` and `publish_pending_events` read it.
    pub fn clock(&self) -> std::sync::Arc<dyn crate::ports::outbound::runtime::clock::Clock> {
        self.runtime.clock()
    }

    /// Consumes this facade and returns the owned runtime composition.
    pub fn into_runtime(self) -> RuntimeComposition {
        self.runtime
    }

    /// Enqueues a single runtime job.
    pub async fn enqueue(&self, job: NewJob) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.enqueue(job).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.enqueue(job).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.enqueue(job).await,
        }
    }

    /// Allocates a new job ID from the runtime's configured ID allocator without
    /// inserting or scheduling a job.
    ///
    /// ID allocation and durable job admission are separate operations: allocation does
    /// not reserve a job row, schedule execution, or imply successful submission.
    /// Pass the returned ID to [`TypedEnqueueBuilder::job_id`] when submitting.
    pub async fn allocate_job_id(&self) -> Result<String> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.allocate_job_id().await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.allocate_job_id().await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.allocate_job_id().await,
        }
    }

    /// Enqueues a typed job payload. Call `.job_id(...)`, `.queue(...)`, `.delay(...)`,
    /// `.retry(...)`, `.idempotency_key(...)`, `.correlation_id(...)`, `.causation_id(...)`,
    /// `.trace_id(...)`, then `.send().await`.
    ///
    /// Queue, priority, retry, and placement start from [`StasisJob::declaration`].
    /// Equivalent retries for an existing job ID or idempotency key return the canonical
    /// admitted ID; conflicting submissions return [`crate::domain::errors::StasisError::JobConflict`].
    pub fn enqueue_job<T: StasisJob>(&self, payload: T) -> TypedEnqueueBuilder<T> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.enqueue_job(payload),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.enqueue_job(payload),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.enqueue_job(payload),
        }
    }

    /// Reconstructs a typed [`JobHandle<T>`](crate::application::runtime::job_handle::JobHandle)
    /// for an existing job ID.
    ///
    /// Contract identity (`T::NAME` and `T::VERSION`) is validated before decoding results.
    pub fn job_handle<T: StasisJob>(
        &self,
        job_id: impl Into<String>,
    ) -> crate::application::runtime::job_handle::JobHandle<T> {
        let job_id = job_id.into();
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.job_handle(job_id),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.job_handle(job_id),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.job_handle(job_id),
        }
    }

    /// Loads an existing job and eagerly validates its contract identity (`T::NAME` and
    /// `T::VERSION`) before returning a typed [`JobHandle<T>`](crate::application::runtime::job_handle::JobHandle).
    pub async fn attach_job<T: StasisJob>(
        &self,
        job_id: impl Into<String>,
    ) -> Result<crate::application::runtime::job_handle::JobHandle<T>> {
        let job_id = job_id.into();
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.attach_job(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.attach_job(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.attach_job(job_id).await,
        }
    }

    /// Accepts a canonical inbound document from a webhook, TCP line, Kafka record, or queue delivery.
    ///
    /// The listener owns the socket or consumer. Duplicate `idempotency_key` values return the original job.
    pub async fn accept_inbound_json(
        &self,
        protocol: InboundProtocol,
        body: &[u8],
    ) -> Result<InboundAccept> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.accept_inbound_json(protocol, body).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.accept_inbound_json(protocol, body).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.accept_inbound_json(protocol, body).await,
        }
    }

    /// Accepts a typed job from an external source. Queue and retry come from [`StasisJob::declaration`].
    pub async fn accept_inbound_job<T: StasisJob>(
        &self,
        protocol: InboundProtocol,
        idempotency_key: impl Into<String>,
        payload: T,
    ) -> Result<InboundAccept> {
        let idempotency_key = idempotency_key.into();
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.accept_inbound_job(protocol, idempotency_key, payload)
                    .await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.accept_inbound_job(protocol, idempotency_key, payload)
                    .await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.accept_inbound_job(protocol, idempotency_key, payload)
                    .await
            }
        }
    }

    /// Registers a child job that is inserted when `parent_job_id` reaches the trigger.
    ///
    /// Default trigger is success. If the parent is already terminal, the child is inserted now.
    pub fn continue_with<C: StasisJob>(
        &self,
        parent_job_id: impl Into<String>,
        child: C,
    ) -> ContinuationBuilder<C> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.continue_with(parent_job_id, child),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.continue_with(parent_job_id, child),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.continue_with(parent_job_id, child),
        }
    }

    /// Registers a raw job handler.
    pub fn register_handler<H: JobHandler + 'static>(&self, handler: H) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_handler(handler),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_handler(handler),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_handler(handler),
        }
    }

    /// Register a legacy raw JSON handler alongside typed versions of the same name.
    pub fn register_legacy_handler<H: JobHandler + 'static>(&self, handler: H) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_legacy_handler(handler),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_legacy_handler(handler),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_legacy_handler(handler),
        }
    }

    /// Registers a portable typed job contract without registering a local executable consumer.
    ///
    /// Suitable for distributed producers that declare and discover contracts without hosting
    /// workers. Equivalent repeated registration is idempotent; incompatible definitions under
    /// the same `(name, version)` fail with [`crate::domain::errors::StasisError::ContractConflict`].
    pub fn register_job<T: StasisJob>(&self) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_job::<T>(),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_job::<T>(),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_job::<T>(),
        }
    }

    /// Registers a portable typed job contract, automatically populating JSON Schema for `T`
    /// when [`StasisJob::input_schema`] returns `None`.
    pub fn register_job_with_schema<T: StasisJob + schemars::JsonSchema>(&self) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_job_with_schema::<T>(),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_job_with_schema::<T>(),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_job_with_schema::<T>(),
        }
    }

    /// Registers an explicit portable [`crate::domain::runtime::typed_contract::JobContract`]
    /// without attaching a local consumer.
    pub fn register_job_contract(
        &self,
        contract: crate::domain::runtime::typed_contract::JobContract,
    ) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_job_contract(contract),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_job_contract(contract),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_job_contract(contract),
        }
    }

    /// Registers a typed job consumer and associates it with its versioned contract declaration.
    pub fn register_consumer<T, H>(&self, handler: H) -> Result<()>
    where
        T: StasisJob,
        H: JobConsumer<T> + 'static,
    {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_consumer(handler),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_consumer(handler),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_consumer(handler),
        }
    }

    /// Explicitly replaces an existing typed consumer for `(T::NAME, T::VERSION)` while
    /// validating contract compatibility.
    pub fn replace_consumer<T, H>(&self, handler: H) -> Result<()>
    where
        T: StasisJob,
        H: JobConsumer<T> + 'static,
    {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.replace_consumer(handler),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.replace_consumer(handler),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.replace_consumer(handler),
        }
    }

    /// Returns a read-only view of registered job contracts and local consumer availability.
    pub fn jobs(&self) -> crate::application::runtime::job_registry::JobRegistryView {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.jobs(),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.jobs(),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.jobs(),
        }
    }

    /// Admits deliveries already waiting on in-memory receive sources.
    ///
    /// A duplicate idempotency key is acknowledged and does not insert a second job.
    pub async fn pump_inbox(&self) -> Result<usize> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.pump_inbox().await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.pump_inbox().await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.pump_inbox().await,
        }
    }

    /// Runs RabbitMQ and HTTP receive loops until `stop` is signaled.
    ///
    /// RabbitMQ reconnects with backoff from 250ms to 8s. HTTP listeners are the
    /// endpoints that set `listen`. Mount [`Self::http_router`] when the host
    /// already has a server. In-memory sources stay on [`Self::pump_inbox`].
    pub async fn serve_inbox(&self, stop: tokio::sync::watch::Receiver<bool>) -> Result<()> {
        #[cfg(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq"))]
        let rabbit = {
            let runtime = self.runtime.clone();
            let stop = stop.clone();
            Some(tokio::spawn(async move {
                crate::infrastructure::runtime::rabbitmq_receive::serve(&runtime, stop).await
            }))
        };
        #[cfg(not(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq")))]
        let rabbit: Option<tokio::task::JoinHandle<Result<()>>> = None;

        #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
        let http = {
            let runtime = self.runtime.clone();
            let stop = stop.clone();
            Some(tokio::spawn(async move {
                crate::infrastructure::runtime::http_receive::serve(&runtime, stop).await
            }))
        };
        #[cfg(not(all(not(target_arch = "wasm32"), feature = "transport-http")))]
        let http: Option<tokio::task::JoinHandle<Result<()>>> = None;

        match (rabbit, http) {
            (Some(rabbit), Some(http)) => {
                tokio::try_join!(
                    finish_receive(rabbit, "rabbit"),
                    finish_receive(http, "http")
                )?;
            }
            (Some(rabbit), None) => finish_receive(rabbit, "rabbit").await?,
            (None, Some(http)) => finish_receive(http, "http").await?,
            (None, None) => {
                let _ = stop;
            }
        }
        Ok(())
    }

    /// Router for every HTTP receive endpoint. Mount this on a host server.
    ///
    /// Endpoints with `listen` are also bound by [`Self::serve_inbox`].
    #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
    pub async fn http_router(&self) -> Result<axum::Router> {
        crate::infrastructure::runtime::http_receive::router(&self.runtime).await
    }

    /// Newest poison records, oldest dropped past the retention cap.
    pub async fn list_poison_records(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::domain::runtime::poison::PoisonRecord>> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.list_poison_records(limit).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.list_poison_records(limit).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.list_poison_records(limit).await,
        }
    }

    /// Atomically cancel the observed incarnation only in the authorized states.
    pub async fn cancel_if(
        &self,
        job_id: &str,
        incarnation: u64,
        allowed_states: &[JobState],
    ) -> Result<CancelOutcome> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.cancel_if(job_id, incarnation, allowed_states).await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.cancel_if(job_id, incarnation, allowed_states).await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.cancel_if(job_id, incarnation, allowed_states).await
            }
        }
    }

    /// Cancels a non-terminal job, completes pending waits, and fires the cancel hook.
    pub async fn cancel(&self, job_id: &str) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.cancel(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.cancel(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.cancel(job_id).await,
        }
    }

    /// Recovers expired `Leased`/`Running` jobs as retryable failures.
    pub async fn recover_stale(&self) -> Result<StaleRecoverReport> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.recover_stale_now().await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.recover_stale_now().await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.recover_stale_now().await,
        }
    }

    /// Replays a dead-lettered job back to `Enqueued`.
    pub async fn replay_dead_letter(&self, job_id: &str) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.replay_dead_letter_now(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.replay_dead_letter_now(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.replay_dead_letter_now(job_id).await,
        }
    }

    /// Replay a dead-lettered job and forget its completed steps.
    ///
    /// The next run executes those steps again. Their provider keys change.
    /// [`replay_dead_letter`](Self::replay_dead_letter) keeps the stored results.
    pub async fn replay_dead_letter_resetting_steps(&self, job_id: &str) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.replay_dead_letter_resetting_steps_now(job_id).await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.replay_dead_letter_resetting_steps_now(job_id).await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.replay_dead_letter_resetting_steps_now(job_id).await
            }
        }
    }

    /// Operator abort: mark a non-terminal job dead-lettered.
    pub async fn fail(&self, job_id: &str) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.fail(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.fail(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.fail(job_id).await,
        }
    }

    /// Deletes a terminal job. Refuse in-flight jobs; cancel or fail first.
    pub async fn delete(&self, job_id: &str) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.delete(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.delete(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.delete(job_id).await,
        }
    }

    /// Publishes a typed signal. Duplicate `(type, key, payload)` ids are ignored.
    pub async fn signal<E: StasisEvent>(
        &self,
        correlation_key: impl Into<String>,
        event: E,
    ) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.signal(correlation_key, event).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.signal(correlation_key, event).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.signal(correlation_key, event).await,
        }
    }

    pub async fn acquire_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.acquire_lease(resource, owner, ttl).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.acquire_lease(resource, owner, ttl).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.acquire_lease(resource, owner, ttl).await,
        }
    }

    pub async fn force_acquire_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.force_acquire_lease(resource, owner, ttl).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.force_acquire_lease(resource, owner, ttl).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.force_acquire_lease(resource, owner, ttl).await,
        }
    }

    pub async fn renew_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        fencing_token: FencingToken,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.renew_lease(resource, owner, fencing_token, ttl).await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.renew_lease(resource, owner, fencing_token, ttl).await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.renew_lease(resource, owner, fencing_token, ttl).await
            }
        }
    }

    pub async fn release_lease(
        &self,
        resource: impl Into<String>,
        owner: impl Into<String>,
        fencing_token: FencingToken,
    ) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.release_lease(resource, owner, fencing_token).await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.release_lease(resource, owner, fencing_token).await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.release_lease(resource, owner, fencing_token).await
            }
        }
    }

    pub async fn transfer_lease(
        &self,
        resource: impl Into<String>,
        from: impl Into<String>,
        to: impl Into<String>,
        fencing_token: FencingToken,
        ttl: std::time::Duration,
    ) -> Result<ResourceLease> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.transfer_lease(resource, from, to, fencing_token, ttl)
                    .await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.transfer_lease(resource, from, to, fencing_token, ttl)
                    .await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.transfer_lease(resource, from, to, fencing_token, ttl)
                    .await
            }
        }
    }

    pub async fn validate_fence(
        &self,
        resource: impl Into<String>,
        fencing_token: FencingToken,
    ) -> Result<bool> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.validate_fence(resource, fencing_token).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.validate_fence(resource, fencing_token).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.validate_fence(resource, fencing_token).await,
        }
    }

    pub async fn watch_lease(&self, resource: impl Into<String>) -> Result<Option<ResourceLease>> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.watch_lease(resource).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.watch_lease(resource).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.watch_lease(resource).await,
        }
    }

    /// Upserts a typed cron schedule. `.await` computes the next run and hides lease fields.
    ///
    /// [`Self::register_recurring`] still accepts a full [`RecurringDefinition`].
    pub fn recurring<T: StasisJob>(
        &self,
        id: impl Into<String>,
        cron_expr: impl Into<String>,
        payload: T,
    ) -> RecurringSchedule {
        let (clock, store) = match &self.runtime {
            RuntimeComposition::InMemory(rt) => (
                rt.clock(),
                std::sync::Arc::new(rt.recurring_store.clone())
                    as std::sync::Arc<dyn RecurringStore>,
            ),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => (
                rt.clock(),
                std::sync::Arc::new(rt.recurring_store.clone())
                    as std::sync::Arc<dyn RecurringStore>,
            ),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => (
                rt.clock(),
                std::sync::Arc::new(rt.recurring_store.clone())
                    as std::sync::Arc<dyn RecurringStore>,
            ),
        };
        RecurringSchedule::new(id, cron_expr, &payload, clock, store)
    }

    /// Loop that recovers stale leases, materializes cron jobs, leases work, and publishes the outbox.
    pub fn worker(&self) -> Worker {
        Worker::new(self.clone())
    }

    /// Registers a recurring job definition.
    pub async fn register_recurring(&self, definition: RecurringDefinition) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.register_recurring(definition).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.register_recurring(definition).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.register_recurring(definition).await,
        }
    }

    /// Lists all recurring definitions currently registered in the runtime store.
    pub async fn list_recurring(&self) -> Result<Vec<RecurringDefinition>> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.recurring_store.list().await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.recurring_store.list().await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.recurring_store.list().await,
        }
    }

    /// Upserts a recurring definition (used by declarative reconcile updates).
    pub async fn save_recurring(&self, definition: RecurringDefinition) -> Result<()> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.recurring_store.save(definition).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.recurring_store.save(definition).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.recurring_store.save(definition).await,
        }
    }

    /// Attempts to process one job from a queue using the provided worker id.
    pub async fn process_once(&self, queue: &str, worker_id: &str) -> Result<Option<String>> {
        self.process_once_with_capabilities(queue, worker_id, &WorkerCapabilities::any())
            .await
    }

    /// Attempts to process one compatible job using the worker's declared placement capabilities.
    pub async fn process_once_with_capabilities(
        &self,
        queue: &str,
        worker_id: &str,
        worker: &WorkerCapabilities,
    ) -> Result<Option<String>> {
        let now = self.clock().now();
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => {
                rt.process_once_with_capabilities(queue, worker_id, now, worker)
                    .await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                rt.process_once_with_capabilities(queue, worker_id, now, worker)
                    .await
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                rt.process_once_with_capabilities(queue, worker_id, now, worker)
                    .await
            }
        }
    }

    /// Publishes pending outbox events up to `limit`.
    pub async fn publish_pending_events(&self, limit: usize) -> Result<usize> {
        let now = self.clock().now();
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.publish_pending_events(limit, now).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.publish_pending_events(limit, now).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.publish_pending_events(limit, now).await,
        }
    }

    /// Materializes any due recurring jobs at the current wall-clock time.
    pub async fn materialize_recurring_now(&self, scheduler_id: &str) -> Result<usize> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.materialize_recurring_now(scheduler_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.materialize_recurring_now(scheduler_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.materialize_recurring_now(scheduler_id).await,
        }
    }

    /// Aggregates common runtime counts into a single snapshot.
    pub async fn stats_snapshot(&self, pending_limit: usize) -> Result<RuntimeStatsSnapshot> {
        Ok(RuntimeStatsSnapshot {
            enqueued_jobs: self.job_count_by_state(JobState::Enqueued).await?,
            running_jobs: self.job_count_by_state(JobState::Running).await?,
            succeeded_jobs: self.job_count_by_state(JobState::Succeeded).await?,
            failed_jobs: self.job_count_by_state(JobState::Failed).await?,
            dead_letter_jobs: self.job_count_by_state(JobState::DeadLetter).await?,
            pending_outbox_events: self.pending_outbox_count(pending_limit).await?,
            recurring_definitions: self.recurring_count().await?,
        })
    }

    /// Counts jobs currently in the specified state.
    pub async fn job_count_by_state(&self, state: JobState) -> Result<usize> {
        let jobs = match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.job_store.list_by_state(state).await?,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.job_store.list_by_state(state).await?,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.job_store.list_by_state(state).await?,
        };
        Ok(jobs.len())
    }

    /// Counts pending outbox events, bounded by `limit`.
    pub async fn pending_outbox_count(&self, limit: usize) -> Result<usize> {
        let pending = match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.outbox_store.list_pending(limit).await?,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.outbox_store.list_pending(limit).await?,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.outbox_store.list_pending(limit).await?,
        };
        Ok(pending.len())
    }

    /// Counts registered recurring definitions.
    pub async fn recurring_count(&self) -> Result<usize> {
        let definitions = match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.recurring_store.list().await?,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.recurring_store.list().await?,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.recurring_store.list().await?,
        };
        Ok(definitions.len())
    }

    /// Loads a job by id from the backing job store.
    pub async fn get_job(&self, job_id: &str) -> Result<Option<crate::domain::runtime::job::Job>> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.job_store.get(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.job_store.get(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.job_store.get(job_id).await,
        }
    }

    /// Attempt history for a job (diagnostics, outcomes, execution ids).
    pub async fn list_job_attempts(
        &self,
        job_id: &str,
    ) -> Result<Vec<crate::domain::runtime::job_attempt::JobAttempt>> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.list_job_attempts(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.list_job_attempts(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.list_job_attempts(job_id).await,
        }
    }

    /// Outbox lineage events for a job.
    pub async fn list_lineage_events(
        &self,
        job_id: &str,
    ) -> Result<Vec<crate::domain::runtime::outbox::OutboxEvent>> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.list_lineage_events(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.list_lineage_events(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.list_lineage_events(job_id).await,
        }
    }

    /// Combined attempt + lineage snapshot used by replay / "run again" UIs.
    pub async fn get_replay_report(
        &self,
        job_id: &str,
    ) -> Result<crate::application::runtime::replay_report::ReplayReport> {
        match &self.runtime {
            RuntimeComposition::InMemory(rt) => rt.get_replay_report(job_id).await,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => rt.get_replay_report(job_id).await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => rt.get_replay_report(job_id).await,
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "surreal-native")]
    use std::env;
    #[cfg(feature = "surreal-native")]
    use std::fs;
    #[cfg(feature = "surreal-native")]
    use std::time::{SystemTime, UNIX_EPOCH};

    #[cfg(feature = "surreal")]
    use crate::application::runtime::runtime_factory::RuntimeComposition;

    use super::RuntimeSdk;

    #[tokio::test]
    async fn runtime_sdk_in_memory_constructor_builds() {
        let runtime = RuntimeSdk::in_memory()
            .await
            .expect("in-memory runtime should build");
        let stats = runtime
            .stats_snapshot(10)
            .await
            .expect("stats snapshot should succeed");
        assert_eq!(stats.enqueued_jobs, 0);
    }

    #[cfg(feature = "surreal-native")]
    #[tokio::test]
    async fn runtime_sdk_surreal_mem_constructor_builds() {
        let runtime = RuntimeSdk::surreal_mem("stasis", "runtime")
            .await
            .expect("surreal-mem runtime should build");
        assert!(matches!(runtime.runtime(), RuntimeComposition::Surreal(_)));
    }

    #[cfg(feature = "surreal")]
    #[tokio::test]
    async fn runtime_sdk_surreal_ws_constructor_rejects_invalid_endpoint() {
        let result = RuntimeSdk::surreal_ws("not-a-valid-endpoint", "stasis", "runtime").await;
        assert!(result.is_err(), "invalid websocket endpoint should fail");
        let err = result.err().expect("result should contain an error");
        assert!(err.to_string().contains("connect surreal db"));
    }

    #[cfg(feature = "surreal-native")]
    #[tokio::test]
    async fn runtime_sdk_surreal_kv_constructor_builds() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after epoch")
            .as_nanos();
        let path = env::temp_dir().join(format!("stasis-surrealkv-{nanos}"));
        let path_str = path.to_string_lossy().into_owned();

        let runtime = RuntimeSdk::surreal_kv(path_str, "stasis", "runtime")
            .await
            .expect("surreal-kv runtime should build");
        assert!(matches!(runtime.runtime(), RuntimeComposition::Surreal(_)));

        drop(runtime);
        let _ = fs::remove_dir_all(path);
    }
}
