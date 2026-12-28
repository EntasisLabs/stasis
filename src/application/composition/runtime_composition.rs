use std::sync::Arc;

#[cfg(feature = "surreal")]
use surrealdb::Surreal;
#[cfg(feature = "surreal")]
use surrealdb::engine::any::Any;
#[cfg(feature = "surreal")]
use surrealdb::opt::auth::Root;

use crate::application::runtime::in_memory_runtime::InMemoryRuntime;
#[cfg(feature = "sqlite")]
use crate::application::runtime::sqlite_runtime::SqliteRuntime;
#[cfg(feature = "surreal")]
use crate::application::runtime::surreal_runtime::SurrealRuntime;
use crate::domain::errors::Result;
#[cfg(feature = "surreal")]
use crate::domain::errors::StasisError;
use crate::infrastructure::agent::in_memory_turn_wait_store::InMemoryTurnWaitStore;
use crate::infrastructure::agent::json_agent_message_codec::JsonAgentMessageCodec;
#[cfg(feature = "llm-genai")]
use crate::infrastructure::llm::genai_chat_client::GenaiChatClient;
#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
use crate::infrastructure::llm::mock_chat_client::MockAiChatClient;
#[cfg(feature = "locus")]
use crate::infrastructure::memory::locus_context_reader::LocusContextReader;
#[cfg(feature = "locus")]
use crate::infrastructure::memory::locus_context_writer::LocusContextWriter;
#[cfg(feature = "locus")]
use crate::infrastructure::memory::locus_memory_operations::LocusMemoryOperations;
#[cfg(feature = "locus")]
use crate::infrastructure::memory::locus_node_store_factory::{
    LocusMemoryStore, LocusNodeStoreFactory,
};
#[cfg(feature = "surreal")]
use crate::infrastructure::memory::surreal_identity_memory_store::SurrealIdentityMemoryStore;
use crate::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use crate::infrastructure::runtime::endpoint_routing_event_publisher::EndpointRoutingEventPublisher;
#[cfg(all(
    feature = "grapheme",
    feature = "grapheme-host",
    not(target_arch = "wasm32")
))]
use crate::infrastructure::runtime::grapheme_sdk_workflow_engine::GraphemeSdkWorkflowEngine;
#[cfg(all(
    feature = "grapheme",
    any(target_arch = "wasm32", not(feature = "grapheme-host"))
))]
use crate::infrastructure::runtime::grapheme_wasm_workflow_engine::GraphemeWasmWorkflowEngine;
use crate::infrastructure::runtime::in_memory_cluster_node_store::InMemoryClusterNodeStore;
use crate::infrastructure::runtime::in_memory_delivery_endpoint_store::InMemoryDeliveryEndpointStore;
use crate::infrastructure::runtime::in_memory_endpoint_delivery_status_store::InMemoryEndpointDeliveryStatusStore;
use crate::infrastructure::runtime::in_memory_thread_store::InMemoryThreadStore;
#[cfg(feature = "surreal")]
use crate::infrastructure::runtime::surreal_cluster_node_store::SurrealClusterNodeStore;
#[cfg(feature = "surreal")]
use crate::infrastructure::runtime::surreal_delivery_endpoint_store::SurrealDeliveryEndpointStore;
#[cfg(feature = "surreal")]
use crate::infrastructure::runtime::surreal_endpoint_delivery_status_store::SurrealEndpointDeliveryStatusStore;
#[cfg(feature = "surreal")]
use crate::infrastructure::runtime::surreal_thread_store::SurrealThreadStore;
use crate::infrastructure::runtime::system_clock::SystemClock;
#[cfg(feature = "sqlite")]
use crate::infrastructure::sqlite::cluster_node_store::SqliteClusterNodeStore;
#[cfg(feature = "sqlite")]
use crate::infrastructure::sqlite::delivery_endpoint_store::SqliteDeliveryEndpointStore;
#[cfg(feature = "sqlite")]
use crate::infrastructure::sqlite::endpoint_delivery_status_store::SqliteEndpointDeliveryStatusStore;
#[cfg(feature = "sqlite")]
use crate::infrastructure::sqlite::identity_memory_store::SqliteIdentityMemoryStore;
#[cfg(feature = "sqlite")]
use crate::infrastructure::sqlite::thread_store::SqliteThreadStore;
use crate::ports::outbound::agent::message_codec::AgentMessageCodec;
use crate::ports::outbound::agent::turn_wait_store::TurnWaitStore;
#[cfg(feature = "llm-chat")]
use crate::ports::outbound::ai_chat_client::AiChatClient;
use crate::ports::outbound::memory::identity_memory_store::IdentityMemoryStore;
use crate::ports::outbound::memory::memory_context_reader::MemoryContextReader;
use crate::ports::outbound::memory::memory_context_writer::MemoryContextWriter;
use crate::ports::outbound::memory::memory_operations::MemoryOperations;
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::cluster_node_store::ClusterNodeStore;
use crate::ports::outbound::runtime::delivery_endpoint_store::DeliveryEndpointStore;
use crate::ports::outbound::runtime::endpoint_delivery_status_store::EndpointDeliveryStatusStore;
use crate::ports::outbound::runtime::endpoint_routing_policy::EndpointRoutingPolicy;
use crate::ports::outbound::runtime::endpoint_transport_publisher::EndpointTransportPublisher;
use crate::ports::outbound::runtime::id_generator::IdGenerator;
use crate::ports::outbound::runtime::runtime_metrics::RuntimeMetrics;
use crate::ports::outbound::runtime::runtime_tracing::RuntimeTracing;
use crate::ports::outbound::runtime::thread_store::ThreadStore;
#[cfg(feature = "grapheme")]
use crate::ports::outbound::runtime::workflow_engine::WorkflowEngine;

#[derive(Clone, Debug)]
pub enum RuntimeBackend {
    InMemory,
    #[cfg(feature = "surreal-native")]
    SurrealMem {
        namespace: String,
        database: String,
        auth: Option<SurrealAuth>,
    },
    #[cfg(feature = "surreal")]
    SurrealWs {
        endpoint: String,
        namespace: String,
        database: String,
        auth: Option<SurrealAuth>,
    },
    #[cfg(feature = "surreal-native")]
    SurrealKv {
        path: String,
        namespace: String,
        database: String,
        auth: Option<SurrealAuth>,
    },
    /// Native SQLite runtime. `path` is `:memory:` or a filesystem path.
    #[cfg(feature = "sqlite")]
    Sqlite {
        path: String,
    },
}

pub use crate::application::composition::surreal_backend_config::SurrealAuth;

impl RuntimeBackend {
    #[cfg(feature = "surreal-native")]
    pub fn surreal_mem(namespace: impl Into<String>, database: impl Into<String>) -> Self {
        Self::SurrealMem {
            namespace: namespace.into(),
            database: database.into(),
            auth: None,
        }
    }

    #[cfg(feature = "surreal")]
    pub fn surreal_ws(
        endpoint: impl Into<String>,
        namespace: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self::SurrealWs {
            endpoint: endpoint.into(),
            namespace: namespace.into(),
            database: database.into(),
            auth: None,
        }
    }

    #[cfg(feature = "surreal-native")]
    pub fn surreal_kv(
        path: impl Into<String>,
        namespace: impl Into<String>,
        database: impl Into<String>,
    ) -> Self {
        Self::SurrealKv {
            path: path.into(),
            namespace: namespace.into(),
            database: database.into(),
            auth: None,
        }
    }

    /// In-process SQLite database. Each runtime owns a private connection.
    #[cfg(feature = "sqlite")]
    pub fn sqlite_memory() -> Self {
        Self::Sqlite {
            path: ":memory:".to_string(),
        }
    }

    /// File-backed SQLite database. Parent directories are created on open.
    #[cfg(feature = "sqlite")]
    pub fn sqlite_file(path: impl Into<String>) -> Self {
        Self::Sqlite { path: path.into() }
    }

    pub fn with_surreal_auth(mut self, auth: SurrealAuth) -> Self {
        match &mut self {
            #[cfg(feature = "surreal-native")]
            Self::SurrealMem { auth: slot, .. } => *slot = Some(auth),
            #[cfg(feature = "surreal")]
            Self::SurrealWs { auth: slot, .. } => *slot = Some(auth),
            #[cfg(feature = "surreal-native")]
            Self::SurrealKv { auth: slot, .. } => *slot = Some(auth),
            Self::InMemory => {
                let _ = auth;
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite { .. } => {
                let _ = auth;
            }
        }
        self
    }
}

#[derive(Clone)]
pub enum RuntimeComposition {
    InMemory(InMemoryRuntime),
    #[cfg(feature = "sqlite")]
    Sqlite(SqliteRuntime),
    #[cfg(feature = "surreal")]
    Surreal(SurrealRuntime),
}

impl RuntimeComposition {
    pub(crate) fn set_workload_cache(&mut self, cache: crate::workload_cache::WorkloadCache) {
        match self {
            Self::InMemory(rt) => rt.set_workload_cache(cache),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(rt) => rt.set_workload_cache(cache),
            #[cfg(feature = "surreal")]
            Self::Surreal(rt) => rt.set_workload_cache(cache),
        }
    }

    pub(crate) fn workload_cache(&self) -> Option<&crate::workload_cache::WorkloadCache> {
        match self {
            Self::InMemory(rt) => rt.workload_cache(),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(rt) => rt.workload_cache(),
            #[cfg(feature = "surreal")]
            Self::Surreal(rt) => rt.workload_cache(),
        }
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        match self {
            Self::InMemory(runtime) => runtime.clock(),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(runtime) => runtime.clock(),
            #[cfg(feature = "surreal")]
            Self::Surreal(runtime) => runtime.clock(),
        }
    }

    pub fn id_generator(&self) -> Arc<dyn IdGenerator> {
        match self {
            Self::InMemory(runtime) => runtime.id_generator(),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(runtime) => runtime.id_generator(),
            #[cfg(feature = "surreal")]
            Self::Surreal(runtime) => runtime.id_generator(),
        }
    }

    pub fn replace_telemetry(
        &mut self,
        metrics: Arc<dyn RuntimeMetrics>,
        tracing: Arc<dyn RuntimeTracing>,
    ) {
        match self {
            Self::InMemory(runtime) => runtime.replace_telemetry(metrics, tracing),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(runtime) => runtime.replace_telemetry(metrics, tracing),
            #[cfg(feature = "surreal")]
            Self::Surreal(runtime) => runtime.replace_telemetry(metrics, tracing),
        }
    }
}

pub struct RuntimeFactory;

impl RuntimeFactory {
    pub fn default_clock() -> Arc<dyn Clock> {
        Arc::new(SystemClock)
    }

    pub fn default_id_generator() -> Arc<dyn IdGenerator> {
        Arc::new(AtomicIdGenerator::new(1))
    }

    #[cfg(feature = "surreal")]
    async fn connect_surreal_any(
        endpoint: &str,
        namespace: String,
        database: String,
        auth: Option<SurrealAuth>,
        clock: Arc<dyn Clock>,
        id_generator: Option<Arc<dyn IdGenerator>>,
    ) -> Result<RuntimeComposition> {
        #[cfg(all(target_arch = "wasm32", not(feature = "surreal-native")))]
        {
            let scheme = endpoint.trim().to_ascii_lowercase();
            if !(scheme.starts_with("ws://") || scheme.starts_with("wss://")) {
                return Err(StasisError::PortFailure(format!(
                    "surreal-ws on wasm32 requires ws:// or wss:// endpoint, got {endpoint}"
                )));
            }
        }

        let db = Surreal::<Any>::init();
        db.connect(endpoint).await.map_err(|e| {
            StasisError::PortFailure(format!("connect surreal db ({endpoint}): {e}"))
        })?;

        if let Some(auth) = auth {
            db.signin(Root {
                username: auth.username,
                password: auth.password,
            })
            .await
            .map_err(|e| StasisError::PortFailure(format!("signin surreal db: {e}")))?;
        }

        db.use_ns(namespace).use_db(database).await.map_err(|e| {
            StasisError::PortFailure(format!("select surreal namespace/database: {e}"))
        })?;

        SurrealIdentityMemoryStore::ensure_schema_for_db(&db).await?;

        #[cfg(not(target_arch = "wasm32"))]
        let id_generator = id_generator
            .unwrap_or_else(|| crate::infrastructure::runtime::surreal_ids::arc(db.clone()));
        #[cfg(target_arch = "wasm32")]
        let id_generator = id_generator.unwrap_or_else(Self::default_id_generator);

        let runtime = SurrealRuntime::with_dependencies(db, clock, id_generator);
        runtime
            .job_store
            .ensure_execution_schema_initialized()
            .await?;

        Ok(RuntimeComposition::Surreal(runtime))
    }

    pub async fn build(config: RuntimeBackend) -> Result<RuntimeComposition> {
        Self::build_with(config, None, None).await
    }

    /// Build a runtime. `None` clock uses [`SystemClock`]. `None` id generator
    /// uses [`AtomicIdGenerator`] starting at 1 for memory, a persisted counter
    /// for file-backed SQLite and native Surreal, and the same atomic counter
    /// for in-memory SQLite (`:memory:`).
    pub async fn build_with(
        config: RuntimeBackend,
        clock: Option<Arc<dyn Clock>>,
        id_generator: Option<Arc<dyn IdGenerator>>,
    ) -> Result<RuntimeComposition> {
        let clock = clock.unwrap_or_else(Self::default_clock);
        match config {
            RuntimeBackend::InMemory => {
                let id_generator = id_generator.unwrap_or_else(Self::default_id_generator);
                Ok(RuntimeComposition::InMemory(
                    InMemoryRuntime::with_dependencies(clock, id_generator),
                ))
            }
            #[cfg(feature = "sqlite")]
            RuntimeBackend::Sqlite { path } => {
                let session = crate::infrastructure::sqlite::session::SqliteSession::open(&path)?;
                let id_generator = if path == ":memory:" {
                    id_generator.unwrap_or_else(Self::default_id_generator)
                } else {
                    id_generator.unwrap_or_else(|| {
                        Arc::new(
                            crate::infrastructure::sqlite::durable_ids::DurableIds::native(
                                session.clone(),
                            ),
                        ) as Arc<dyn IdGenerator>
                    })
                };
                let runtime = SqliteRuntime::with_dependencies(session, clock, id_generator);
                runtime.job_store.validate()?;
                Ok(RuntimeComposition::Sqlite(runtime))
            }
            #[cfg(feature = "surreal-native")]
            RuntimeBackend::SurrealMem {
                namespace,
                database,
                auth,
            } => {
                Self::connect_surreal_any("mem://", namespace, database, auth, clock, id_generator)
                    .await
            }
            #[cfg(feature = "surreal")]
            RuntimeBackend::SurrealWs {
                endpoint,
                namespace,
                database,
                auth,
            } => {
                Self::connect_surreal_any(&endpoint, namespace, database, auth, clock, id_generator)
                    .await
            }
            #[cfg(feature = "surreal-native")]
            RuntimeBackend::SurrealKv {
                path,
                namespace,
                database,
                auth,
            } => {
                let endpoint = if path.starts_with("surrealkv://") {
                    path
                } else {
                    format!("surrealkv://{path}")
                };
                Self::connect_surreal_any(&endpoint, namespace, database, auth, clock, id_generator)
                    .await
            }
        }
    }

    #[cfg(feature = "surreal")]
    pub fn from_db(db: Surreal<Any>) -> RuntimeComposition {
        RuntimeComposition::Surreal(SurrealRuntime::new(db))
    }

    #[cfg(feature = "llm-genai")]
    pub fn default_chat_client() -> Arc<dyn AiChatClient> {
        Arc::new(GenaiChatClient::from_env())
    }

    #[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
    pub fn default_chat_client() -> Arc<dyn AiChatClient> {
        Arc::new(MockAiChatClient::new("stasis mock completion"))
    }

    pub fn default_turn_wait_store() -> Arc<dyn TurnWaitStore> {
        Arc::new(InMemoryTurnWaitStore::new())
    }

    pub fn default_agent_message_codec() -> Arc<dyn AgentMessageCodec> {
        Arc::new(JsonAgentMessageCodec::v1())
    }

    #[cfg(all(
        feature = "grapheme",
        feature = "grapheme-host",
        not(target_arch = "wasm32")
    ))]
    pub fn default_workflow_engine() -> Arc<dyn WorkflowEngine> {
        Arc::new(GraphemeSdkWorkflowEngine::new())
    }

    #[cfg(all(
        feature = "grapheme",
        any(target_arch = "wasm32", not(feature = "grapheme-host"))
    ))]
    pub fn default_workflow_engine() -> Arc<dyn WorkflowEngine> {
        Arc::new(GraphemeWasmWorkflowEngine::new())
    }

    #[cfg(feature = "locus")]
    pub async fn locus_memory_for(runtime: &RuntimeComposition) -> Result<Arc<LocusMemoryStore>> {
        match runtime {
            RuntimeComposition::InMemory(_) => LocusNodeStoreFactory::in_memory().await,
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                LocusNodeStoreFactory::from_sqlite_session(rt.job_store.session()).await
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                LocusNodeStoreFactory::from_surreal_db(rt.job_store.db()).await
            }
        }
    }

    pub async fn ensure_locus_memory_adapters(
        runtime: &RuntimeComposition,
        enable_locus_memory: bool,
        memory_context_reader: Option<Arc<dyn MemoryContextReader>>,
        memory_context_writer: Option<Arc<dyn MemoryContextWriter>>,
        memory_operations: Option<Arc<dyn MemoryOperations>>,
    ) -> Result<(
        Option<Arc<dyn MemoryContextReader>>,
        Option<Arc<dyn MemoryContextWriter>>,
        Option<Arc<dyn MemoryOperations>>,
    )> {
        if !enable_locus_memory {
            return Ok((
                memory_context_reader,
                memory_context_writer,
                memory_operations,
            ));
        }

        #[cfg(not(feature = "locus"))]
        {
            let _ = runtime;
            return Err(crate::domain::errors::StasisError::PortFailure(
                "with_locus_memory requires the `locus` feature".to_string(),
            ));
        }

        #[cfg(feature = "locus")]
        {
            let mut memory_context_reader = memory_context_reader;
            let mut memory_context_writer = memory_context_writer;
            let mut memory_operations = memory_operations;
            if memory_context_reader.is_none()
                || memory_context_writer.is_none()
                || memory_operations.is_none()
            {
                let memory = Self::locus_memory_for(runtime).await?;
                if memory_context_reader.is_none() {
                    memory_context_reader = Some(Arc::new(LocusContextReader::new(memory.clone())));
                }
                if memory_context_writer.is_none() {
                    memory_context_writer = Some(Arc::new(LocusContextWriter::new(memory.clone())));
                }
                if memory_operations.is_none() {
                    memory_operations = Some(Arc::new(LocusMemoryOperations::new(memory, None)));
                }
            }

            Ok((
                memory_context_reader,
                memory_context_writer,
                memory_operations,
            ))
        }
    }

    /// Identity store for the runtime backend when the caller did not set one.
    ///
    /// SQLite and Surreal use the same database as the job store. The in-memory
    /// runtime leaves identity unset until `.with_identity_memory_store` so an
    /// empty snapshot is not injected into every prompt.
    pub async fn resolve_identity_memory_store(
        runtime: &RuntimeComposition,
        configured: Option<Arc<dyn IdentityMemoryStore>>,
        clock: Arc<dyn Clock>,
    ) -> Result<Option<Arc<dyn IdentityMemoryStore>>> {
        #[cfg(not(any(feature = "sqlite", feature = "surreal")))]
        let _ = &clock;
        if configured.is_some() {
            return Ok(configured);
        }
        match runtime {
            RuntimeComposition::InMemory(_) => Ok(None),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => Ok(Some(Arc::new(
                SqliteIdentityMemoryStore::from_session(rt.job_store.session()).with_clock(clock),
            ))),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                let store = SurrealIdentityMemoryStore::new(rt.job_store.db()).with_clock(clock);
                store.ensure_schema().await?;
                Ok(Some(Arc::new(store)))
            }
        }
    }

    pub fn resolve_thread_store(
        runtime: &RuntimeComposition,
        configured: Option<Arc<dyn ThreadStore>>,
    ) -> Arc<dyn ThreadStore> {
        if let Some(store) = configured {
            return store;
        }

        match runtime {
            RuntimeComposition::InMemory(_) => Arc::new(InMemoryThreadStore::default()),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                Arc::new(SqliteThreadStore::new(rt.job_store.session()))
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => Arc::new(SurrealThreadStore::new(rt.job_store.db())),
        }
    }

    pub fn resolve_cluster_node_store(
        runtime: &RuntimeComposition,
        configured: Option<Arc<dyn ClusterNodeStore>>,
    ) -> Arc<dyn ClusterNodeStore> {
        if let Some(store) = configured {
            return store;
        }

        match runtime {
            RuntimeComposition::InMemory(_) => Arc::new(InMemoryClusterNodeStore::default()),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                Arc::new(SqliteClusterNodeStore::new(rt.job_store.session()))
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                Arc::new(SurrealClusterNodeStore::new(rt.job_store.db()))
            }
        }
    }

    pub fn resolve_delivery_endpoint_store(
        runtime: &RuntimeComposition,
        configured: Option<Arc<dyn DeliveryEndpointStore>>,
    ) -> Arc<dyn DeliveryEndpointStore> {
        if let Some(store) = configured {
            return store;
        }

        match runtime {
            RuntimeComposition::InMemory(_) => Arc::new(InMemoryDeliveryEndpointStore::default()),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                Arc::new(SqliteDeliveryEndpointStore::new(rt.job_store.session()))
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                Arc::new(SurrealDeliveryEndpointStore::new(rt.job_store.db()))
            }
        }
    }

    pub fn resolve_endpoint_delivery_status_store(
        runtime: &RuntimeComposition,
        configured: Option<Arc<dyn EndpointDeliveryStatusStore>>,
    ) -> Arc<dyn EndpointDeliveryStatusStore> {
        if let Some(store) = configured {
            return store;
        }

        match runtime {
            RuntimeComposition::InMemory(_) => {
                Arc::new(InMemoryEndpointDeliveryStatusStore::default())
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => Arc::new(SqliteEndpointDeliveryStatusStore::new(
                rt.job_store.session(),
            )),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                Arc::new(SurrealEndpointDeliveryStatusStore::new(rt.job_store.db()))
            }
        }
    }

    pub fn build_endpoint_routing_publisher(
        endpoint_store: Arc<dyn DeliveryEndpointStore>,
        status_store: Arc<dyn EndpointDeliveryStatusStore>,
        transports: &[Arc<dyn EndpointTransportPublisher>],
        routing_policy: Option<Arc<dyn EndpointRoutingPolicy>>,
    ) -> EndpointRoutingEventPublisher {
        let mut routing_publisher =
            EndpointRoutingEventPublisher::new(endpoint_store).fail_on_unsupported_protocol(false);

        if transports.is_empty() {
            #[cfg(feature = "http-client")]
            {
                routing_publisher = routing_publisher.with_http_webhook_transport();
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                routing_publisher = routing_publisher.with_tcp_socket_transport();
            }
        } else {
            for transport in transports {
                routing_publisher = routing_publisher.with_transport_arc(transport.clone());
            }
        }

        if let Some(policy) = routing_policy {
            routing_publisher = routing_publisher.with_routing_policy_arc(policy);
        }

        routing_publisher.with_status_store_arc(status_store)
    }
}
