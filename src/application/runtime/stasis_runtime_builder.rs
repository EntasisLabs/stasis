use std::sync::Arc;

use crate::application::orchestration::allowlisted_mcp_tool_exporter::AllowlistedLocalMcpExporter;
use crate::application::orchestration::mcp_bridged_tool_registry::McpBridgedToolRegistry;
use crate::application::orchestration::tool_registry::{
    InMemoryToolRegistry, StasisTool, ToolRegistry,
};
#[cfg(feature = "llm-genai")]
use crate::application::runtime::agent_session_job_handler::AgentSessionJobHandler;
#[cfg(feature = "llm-genai")]
use crate::application::runtime::agent_turn_job_handler::AgentTurnJobHandler;
use crate::application::runtime::agent_turn_waitable_job_handler::AgentTurnWaitableJobHandler;
#[cfg(feature = "llm-genai")]
use crate::application::runtime::chat_client_middleware::ChatClientMiddleware;
#[cfg(feature = "llm-genai")]
use crate::application::runtime::concurrent_pattern_job_handler::ConcurrentPatternJobHandler;
use crate::application::runtime::coordinator_failover_job_handler::CoordinatorFailoverJobHandler;
#[cfg(feature = "llm-genai")]
use crate::application::runtime::default_chat_middlewares::{
    CacheChatMiddleware, LoggingChatMiddleware, TelemetryChatMiddleware,
    ToolCallInterceptionChatMiddleware,
};
#[cfg(feature = "grapheme")]
use crate::application::runtime::grapheme_echo_job_handler::GraphemeEchoJobHandler;
#[cfg(feature = "grapheme")]
use crate::application::runtime::grapheme_healthcheck_job_handler::GraphemeHealthcheckJobHandler;
#[cfg(feature = "grapheme")]
use crate::application::runtime::grapheme_job_handler::GraphemeJobHandler;
#[cfg(feature = "grapheme")]
use crate::application::runtime::grapheme_textops_job_handler::GraphemeTextOpsJobHandler;
#[cfg(feature = "llm-genai")]
use crate::application::runtime::handoff_pattern_job_handler::HandoffPatternJobHandler;
use crate::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
use crate::application::runtime::memory_aggregate_job_handler::MemoryAggregateJobHandler;
use crate::application::runtime::memory_evict_job_handler::MemoryEvictJobHandler;
use crate::application::runtime::memory_find_job_handler::MemoryFindJobHandler;
use crate::application::runtime::memory_graph_job_handler::MemoryGraphJobHandler;
use crate::application::runtime::memory_recall_job_handler::MemoryRecallJobHandler;
use crate::application::runtime::memory_reflex_job_handler::MemoryReflexJobHandler;
use crate::application::runtime::memory_rollup_job_handler::MemoryRollupJobHandler;
use crate::application::runtime::memory_schema_job_handler::MemorySchemaJobHandler;
use crate::application::runtime::memory_transform_job_handler::MemoryTransformJobHandler;
#[cfg(feature = "llm-genai")]
use crate::application::runtime::orchestrator_pattern_job_handler::OrchestratorPatternJobHandler;
#[cfg(feature = "llm-chat")]
use crate::application::runtime::prompt_chat_job_handler::PromptChatJobHandler;
use crate::application::runtime::queue_ownership_rebalance_job_handler::QueueOwnershipRebalanceJobHandler;
use crate::application::runtime::runtime_factory::{
    RuntimeBackend, RuntimeComposition, RuntimeFactory,
};
#[cfg(feature = "llm-genai")]
use crate::application::runtime::sequential_pattern_job_handler::SequentialPatternJobHandler;
#[cfg(feature = "llm-chat")]
use crate::application::runtime::tool_loop_job_handler::ToolLoopJobHandler;
use crate::application::telemetry::operation::OperationTelemetry;
use crate::domain::errors::Result;
use crate::ports::outbound::agent::event_ingress::AgentEventIngress;
use crate::ports::outbound::agent::mcp_tool_exporter::McpToolExporter;
use crate::ports::outbound::agent::mcp_tool_provider::McpToolProvider;
use crate::ports::outbound::agent::message_codec::AgentMessageCodec;
use crate::ports::outbound::agent::transport::AgentTransport;
use crate::ports::outbound::agent::turn_wait_store::TurnWaitStore;
#[cfg(feature = "llm-chat")]
use crate::ports::outbound::ai_chat_client::AiChatClient;
#[cfg(feature = "llm-genai")]
use crate::ports::outbound::ai_chat_response_cache::AiChatResponseCache;
#[cfg(feature = "llm-genai")]
use crate::ports::outbound::ai_chat_tool_interceptor::AiChatToolInterceptor;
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
use crate::ports::outbound::runtime::runtime_telemetry::RuntimeTelemetry;
use crate::ports::outbound::runtime::runtime_tracing::RuntimeTracing;
use crate::ports::outbound::runtime::thread_store::ThreadStore;

#[derive(Clone)]
struct DelegatingJobHandler {
    inner: Arc<dyn JobHandler>,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl JobHandler for DelegatingJobHandler {
    fn job_type(&self) -> &'static str {
        self.inner.job_type()
    }

    async fn execute(&self, job: &crate::domain::runtime::job::Job) -> Result<JobExecutionOutcome> {
        self.inner.execute(job).await
    }

    async fn execute_with_context(
        &self,
        job: &crate::domain::runtime::job::Job,
        ctx: crate::application::runtime::job_context::JobContext,
    ) -> Result<JobExecutionOutcome> {
        self.inner.execute_with_context(job, ctx).await
    }

    async fn on_lifecycle_committed(
        &self,
        job: &crate::domain::runtime::job::Job,
        event: &crate::application::runtime::job_lifecycle::JobLifecycleEvent,
        idempotency_key: &str,
    ) -> Result<()> {
        self.inner
            .on_lifecycle_committed(job, event, idempotency_key)
            .await
    }

    async fn on_lifecycle(
        &self,
        job: &crate::domain::runtime::job::Job,
        event: &crate::application::runtime::job_lifecycle::JobLifecycleEvent,
    ) -> Result<()> {
        self.inner.on_lifecycle(job, event).await
    }
}

#[derive(Clone)]
pub struct StasisRuntimeBuilder {
    backend: RuntimeBackend,
    workload_cache: Option<crate::workload_cache::WorkloadCache>,
    #[cfg(feature = "llm-chat")]
    chat_client: Option<Arc<dyn AiChatClient>>,
    #[cfg(feature = "llm-genai")]
    chat_middlewares: Vec<Arc<dyn ChatClientMiddleware>>,
    memory_context_reader: Option<Arc<dyn MemoryContextReader>>,
    memory_context_writer: Option<Arc<dyn MemoryContextWriter>>,
    identity_memory_store: Option<Arc<dyn IdentityMemoryStore>>,
    memory_operations: Option<Arc<dyn MemoryOperations>>,
    thread_store: Option<Arc<dyn ThreadStore>>,
    cluster_node_store: Option<Arc<dyn ClusterNodeStore>>,
    delivery_endpoint_store: Option<Arc<dyn DeliveryEndpointStore>>,
    endpoint_delivery_status_store: Option<Arc<dyn EndpointDeliveryStatusStore>>,
    endpoint_transport_publishers: Vec<Arc<dyn EndpointTransportPublisher>>,
    endpoint_routing_policy: Option<Arc<dyn EndpointRoutingPolicy>>,
    enable_endpoint_routing_delivery: bool,
    enable_locus_memory: bool,
    tool_registry: InMemoryToolRegistry,
    mcp_tool_providers: Vec<Arc<dyn McpToolProvider>>,
    mcp_tool_exporter: Option<Arc<dyn McpToolExporter>>,
    mcp_export_allowlist: Vec<String>,
    turn_wait_store: Option<Arc<dyn TurnWaitStore>>,
    agent_message_codec: Option<Arc<dyn AgentMessageCodec>>,
    agent_event_ingress: Option<Arc<dyn AgentEventIngress>>,
    agent_transport: Option<Arc<dyn AgentTransport>>,
    include_grapheme_handlers: bool,
    include_prompt_handler: bool,
    include_tool_loop_handler: bool,
    include_agent_handlers: bool,
    include_memory_operation_handlers: bool,
    include_orchestration_pattern_handlers: bool,
    include_cluster_control_handlers: bool,
    extra_handlers: Vec<Arc<dyn JobHandler>>,
    clock: Option<Arc<dyn Clock>>,
    id_generator: Option<Arc<dyn IdGenerator>>,
    runtime_telemetry_metrics: Option<Arc<dyn RuntimeMetrics>>,
    runtime_telemetry_tracing: Option<Arc<dyn RuntimeTracing>>,
    #[cfg(feature = "llm-genai")]
    explicit_telemetry_chat_middleware: bool,
    services: crate::application::runtime::service_map::ServiceMap,
    credentials: crate::application::runtime::receive::CredentialStore,
    receive_endpoints: std::sync::Arc<
        std::sync::Mutex<Vec<crate::application::runtime::receive::EndpointDraft>>,
    >,
    configure_error: Option<String>,
}

/// Handles retained for the composition root after [`StasisRuntimeBuilder::build_with_handles`].
#[derive(Clone, Default)]
pub struct McpBridgeHandles {
    /// Optional MCP exporter (explicit via builder, or auto from export allowlist).
    pub exporter: Option<Arc<dyn McpToolExporter>>,
    pub turn_wait_store: Option<Arc<dyn TurnWaitStore>>,
    pub agent_event_ingress: Option<Arc<dyn AgentEventIngress>>,
    pub agent_transport: Option<Arc<dyn AgentTransport>>,
    pub delivery_endpoint_store: Option<Arc<dyn DeliveryEndpointStore>>,
}

macro_rules! define_arc_option_setter {
    ($fn_name:ident, $field:ident, $ty:ty) => {
        pub fn $fn_name(mut self, value: Arc<$ty>) -> Self {
            self.$field = Some(value);
            self
        }
    };
}

macro_rules! define_enable_flag_setter {
    ($fn_name:ident, $field:ident) => {
        pub fn $fn_name(mut self) -> Self {
            self.$field = true;
            self
        }
    };
}

pub struct ConsumerAttach<T> {
    builder: StasisRuntimeBuilder,
    consumer: crate::application::runtime::receive::RegisteredConsumer,
    needs: Vec<crate::application::runtime::receive::ServiceNeed>,
    _ty: std::marker::PhantomData<fn() -> T>,
}

impl<T> ConsumerAttach<T>
where
    T: crate::domain::runtime::typed_contract::StasisJob,
{
    pub fn requires<S: Send + Sync + 'static>(mut self) -> Self {
        self.needs
            .push(crate::application::runtime::receive::ServiceNeed {
                type_name: std::any::type_name::<S>(),
                type_id: std::any::TypeId::of::<S>(),
            });
        self
    }

    pub fn from(
        self,
        bind: impl Into<crate::application::runtime::receive::ReceiveBind>,
    ) -> StasisRuntimeBuilder {
        let queue = T::declaration().queue;
        let mut endpoint = crate::application::runtime::receive::EndpointBuilder::new(queue);
        endpoint.push_registered(self.consumer);
        endpoint.extend_needs(self.needs);
        endpoint.from(bind);
        self.builder
            .receive_endpoints
            .lock()
            .expect("receive endpoints")
            .push(endpoint.finish());
        self.builder
    }
}

macro_rules! define_disable_flag_setter {
    ($fn_name:ident, $field:ident) => {
        pub fn $fn_name(mut self) -> Self {
            self.$field = false;
            self
        }
    };
}

impl StasisRuntimeBuilder {
    pub fn new(backend: RuntimeBackend) -> Self {
        Self {
            backend,
            workload_cache: None,
            #[cfg(feature = "llm-chat")]
            chat_client: None,
            #[cfg(feature = "llm-genai")]
            chat_middlewares: Vec::new(),
            memory_context_reader: None,
            memory_context_writer: None,
            identity_memory_store: None,
            memory_operations: None,
            thread_store: None,
            cluster_node_store: None,
            delivery_endpoint_store: None,
            endpoint_delivery_status_store: None,
            endpoint_transport_publishers: Vec::new(),
            endpoint_routing_policy: None,
            enable_endpoint_routing_delivery: false,
            enable_locus_memory: false,
            tool_registry: InMemoryToolRegistry::default(),
            mcp_tool_providers: Vec::new(),
            mcp_tool_exporter: None,
            mcp_export_allowlist: Vec::new(),
            turn_wait_store: None,
            agent_message_codec: None,
            agent_event_ingress: None,
            agent_transport: None,
            include_grapheme_handlers: cfg!(feature = "ai"),
            include_prompt_handler: cfg!(feature = "ai"),
            include_tool_loop_handler: cfg!(feature = "ai"),
            include_agent_handlers: cfg!(feature = "ai"),
            include_memory_operation_handlers: cfg!(feature = "ai"),
            include_orchestration_pattern_handlers: cfg!(feature = "ai"),
            include_cluster_control_handlers: true,
            extra_handlers: Vec::new(),
            clock: None,
            id_generator: None,
            runtime_telemetry_metrics: None,
            runtime_telemetry_tracing: None,
            #[cfg(feature = "llm-genai")]
            explicit_telemetry_chat_middleware: false,
            services: crate::application::runtime::service_map::ServiceMap::new(),
            credentials: crate::application::runtime::receive::CredentialStore::default(),
            receive_endpoints: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            configure_error: None,
        }
    }

    /// Registers one service by type. A second value of the same type fails at [`Self::build`].
    pub fn with_service<T>(mut self, service: T) -> Self
    where
        T: Send + Sync + 'static,
    {
        if let Err(err) = self.services.insert(service) {
            self.note_error(err.to_string());
        }
        self
    }

    /// Fills the service map the handlers later read with [`JobContext::service`](crate::application::runtime::job_context::JobContext::service).
    pub fn services(
        mut self,
        configure: impl FnOnce(&mut crate::application::runtime::service_map::ServiceMap) -> crate::domain::errors::Result<()>,
    ) -> Self {
        if let Err(err) = configure(&mut self.services) {
            self.note_error(err.to_string());
        }
        self
    }

    /// Stores a broker connection string under `name`. Endpoints keep the name only.
    pub fn credential(mut self, name: impl Into<String>, connection: impl Into<String>) -> Self {
        self.credentials.insert(name, connection);
        self
    }

    /// Registers consumers for `queue`. Call [`EndpointBuilder::from`](crate::application::runtime::receive::EndpointBuilder::from) to attach a listener.
    pub fn receive_endpoint(
        self,
        queue: impl Into<String>,
        configure: impl FnOnce(&mut crate::application::runtime::receive::EndpointBuilder),
    ) -> Self {
        let mut endpoint = crate::application::runtime::receive::EndpointBuilder::new(queue);
        configure(&mut endpoint);
        self.receive_endpoints
            .lock()
            .expect("receive endpoints")
            .push(endpoint.finish());
        self
    }

    /// Registers one consumer. [`ConsumerAttach::from`] chooses the queue and the listener.
    pub fn consumer<T>(
        self,
        handler: impl crate::application::runtime::receive::RegisterConsumer<T>,
    ) -> ConsumerAttach<T>
    where
        T: crate::domain::runtime::typed_contract::StasisJob,
    {
        ConsumerAttach {
            builder: self,
            consumer: handler.into_registered(),
            needs: Vec::new(),
            _ty: std::marker::PhantomData,
        }
    }

    fn note_error(&mut self, message: String) {
        if self.configure_error.is_none() {
            self.configure_error = Some(message);
        }
    }

    #[cfg(feature = "llm-chat")]
    define_arc_option_setter!(with_chat_client, chat_client, dyn AiChatClient);

    #[cfg(feature = "llm-genai")]
    pub fn with_chat_middleware<M: ChatClientMiddleware + 'static>(
        mut self,
        middleware: M,
    ) -> Self {
        self.chat_middlewares.push(Arc::new(middleware));
        self
    }

    #[cfg(feature = "llm-genai")]
    pub fn with_chat_middleware_arc(mut self, middleware: Arc<dyn ChatClientMiddleware>) -> Self {
        self.chat_middlewares.push(middleware);
        self
    }

    #[cfg(feature = "llm-genai")]
    pub fn with_logging_chat_middleware(self) -> Self {
        self.with_chat_middleware(LoggingChatMiddleware)
    }

    #[cfg(feature = "llm-genai")]
    pub fn with_telemetry_chat_middleware(mut self, metrics: Arc<dyn RuntimeMetrics>) -> Self {
        self.explicit_telemetry_chat_middleware = true;
        self.with_chat_middleware(TelemetryChatMiddleware::new(metrics))
    }

    pub fn with_runtime_telemetry<T: RuntimeTelemetry + 'static>(
        mut self,
        telemetry: Arc<T>,
    ) -> Self {
        self.runtime_telemetry_metrics = Some(telemetry.clone());
        self.runtime_telemetry_tracing = Some(telemetry);
        self
    }

    #[cfg(feature = "otel")]
    pub fn with_otel_from_env(self) -> Result<Self> {
        let telemetry = crate::infrastructure::telemetry::OpenTelemetryTelemetry::from_env()?;
        Ok(self.with_runtime_telemetry(telemetry))
    }

    #[cfg(not(feature = "otel"))]
    pub fn with_otel_from_env(self) -> Result<Self> {
        Err(crate::domain::errors::StasisError::PortFailure(
            "OpenTelemetry support requires the `otel` Cargo feature".to_string(),
        ))
    }

    #[cfg(feature = "llm-genai")]
    pub fn with_cache_chat_middleware(self, cache: Arc<dyn AiChatResponseCache>) -> Self {
        self.with_chat_middleware(CacheChatMiddleware::new(cache))
    }

    #[cfg(feature = "llm-genai")]
    pub fn with_tool_call_interception_chat_middleware(
        self,
        interceptor: Arc<dyn AiChatToolInterceptor>,
    ) -> Self {
        self.with_chat_middleware(ToolCallInterceptionChatMiddleware::new(interceptor))
    }

    define_arc_option_setter!(
        with_memory_context_reader,
        memory_context_reader,
        dyn MemoryContextReader
    );
    define_arc_option_setter!(
        with_memory_context_writer,
        memory_context_writer,
        dyn MemoryContextWriter
    );
    define_enable_flag_setter!(with_locus_memory, enable_locus_memory);
    define_arc_option_setter!(
        with_identity_memory_store,
        identity_memory_store,
        dyn IdentityMemoryStore
    );
    define_arc_option_setter!(
        with_memory_operations,
        memory_operations,
        dyn MemoryOperations
    );
    define_arc_option_setter!(with_thread_store, thread_store, dyn ThreadStore);
    define_arc_option_setter!(
        with_cluster_node_store,
        cluster_node_store,
        dyn ClusterNodeStore
    );
    define_arc_option_setter!(
        with_delivery_endpoint_store,
        delivery_endpoint_store,
        dyn DeliveryEndpointStore
    );
    define_arc_option_setter!(
        with_endpoint_delivery_status_store,
        endpoint_delivery_status_store,
        dyn EndpointDeliveryStatusStore
    );

    pub fn with_endpoint_transport_publisher<P: EndpointTransportPublisher + 'static>(
        mut self,
        transport: P,
    ) -> Self {
        self.endpoint_transport_publishers.push(Arc::new(transport));
        self
    }

    pub fn with_endpoint_transport_publisher_arc(
        mut self,
        transport: Arc<dyn EndpointTransportPublisher>,
    ) -> Self {
        self.endpoint_transport_publishers.push(transport);
        self
    }

    define_enable_flag_setter!(
        with_endpoint_routing_delivery,
        enable_endpoint_routing_delivery
    );

    pub fn with_endpoint_routing_policy<P: EndpointRoutingPolicy + 'static>(
        mut self,
        policy: P,
    ) -> Self {
        self.endpoint_routing_policy = Some(Arc::new(policy));
        self
    }

    define_arc_option_setter!(
        with_endpoint_routing_policy_arc,
        endpoint_routing_policy,
        dyn EndpointRoutingPolicy
    );

    pub fn with_tool<T: StasisTool + 'static>(self, tool: T) -> Result<Self> {
        self.tool_registry.register_tool(tool)?;
        Ok(self)
    }

    /// Uses an existing local registry. Clones of the registry remain live after build,
    /// allowing language bindings to bootstrap host-defined tools dynamically.
    pub fn with_local_tool_registry(mut self, registry: InMemoryToolRegistry) -> Self {
        self.tool_registry = registry;
        self
    }

    /// Inject an MCP tool provider; tools are merged into the runtime tool registry.
    pub fn with_mcp_tool_provider(mut self, provider: Arc<dyn McpToolProvider>) -> Self {
        self.mcp_tool_providers.push(provider);
        self
    }

    /// Provide an MCP exporter handle retained for the composition root.
    pub fn with_mcp_tool_exporter(mut self, exporter: Arc<dyn McpToolExporter>) -> Self {
        self.mcp_tool_exporter = Some(exporter);
        self
    }

    /// Allowlist local tool names for the default [`AllowlistedLocalMcpExporter`].
    ///
    /// Ignored when [`Self::with_mcp_tool_exporter`] is set. Empty allowlist (default)
    /// means export nothing.
    pub fn with_mcp_export_allowlist<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.mcp_export_allowlist
            .extend(names.into_iter().map(Into::into));
        self
    }

    define_arc_option_setter!(with_turn_wait_store, turn_wait_store, dyn TurnWaitStore);
    define_arc_option_setter!(
        with_agent_message_codec,
        agent_message_codec,
        dyn AgentMessageCodec
    );
    define_arc_option_setter!(
        with_agent_event_ingress,
        agent_event_ingress,
        dyn AgentEventIngress
    );
    define_arc_option_setter!(with_agent_transport, agent_transport, dyn AgentTransport);

    pub fn with_extra_handler<H: JobHandler + 'static>(mut self, handler: H) -> Self {
        self.extra_handlers.push(Arc::new(handler));
        self
    }

    /// Register prompt, tool-loop, agent, memory, orchestration, and workflow handlers
    /// that this build compiled in.
    pub fn with_ai(mut self) -> Self {
        self.include_grapheme_handlers = true;
        self.include_prompt_handler = true;
        self.include_tool_loop_handler = true;
        self.include_agent_handlers = true;
        self.include_memory_operation_handlers = true;
        self.include_orchestration_pattern_handlers = true;
        self
    }

    /// Skip the handlers [`Self::with_ai`] would register. Cluster control handlers stay.
    pub fn without_ai(mut self) -> Self {
        self.include_grapheme_handlers = false;
        self.include_prompt_handler = false;
        self.include_tool_loop_handler = false;
        self.include_agent_handlers = false;
        self.include_memory_operation_handlers = false;
        self.include_orchestration_pattern_handlers = false;
        self
    }

    define_disable_flag_setter!(without_grapheme_handlers, include_grapheme_handlers);
    define_disable_flag_setter!(without_prompt_handler, include_prompt_handler);
    define_disable_flag_setter!(without_tool_loop_handler, include_tool_loop_handler);
    define_disable_flag_setter!(without_agent_handlers, include_agent_handlers);
    define_disable_flag_setter!(
        without_memory_operation_handlers,
        include_memory_operation_handlers
    );
    define_disable_flag_setter!(
        without_orchestration_pattern_handlers,
        include_orchestration_pattern_handlers
    );
    define_disable_flag_setter!(
        without_cluster_control_handlers,
        include_cluster_control_handlers
    );

    /// Opt in to a workload cache shared by this runtime's handlers and SDK.
    pub fn with_workload_cache(mut self, cache: crate::workload_cache::WorkloadCache) -> Self {
        self.workload_cache = Some(cache);
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    pub fn with_id_generator(mut self, id_generator: Arc<dyn IdGenerator>) -> Self {
        self.id_generator = Some(id_generator);
        self
    }

    pub async fn build(self) -> Result<RuntimeComposition> {
        Ok(self.build_with_handles().await?.0)
    }

    /// Build the runtime plus MCP bridge handles for the composition root.
    #[cfg_attr(not(feature = "llm-chat"), allow(unused_variables))]
    pub async fn build_with_handles(mut self) -> Result<(RuntimeComposition, McpBridgeHandles)> {
        let services = std::mem::take(&mut self.services);
        let credentials = std::mem::take(&mut self.credentials);
        let endpoints = std::mem::take(
            &mut *self
                .receive_endpoints
                .lock()
                .map_err(|_| crate::domain::errors::StasisError::PortFailure(
                    "receive endpoints lock poisoned".into(),
                ))?,
        );
        let configure_error = self.configure_error.take();
        let clock = self
            .clock
            .clone()
            .unwrap_or_else(RuntimeFactory::default_clock);
        let id_generator = self.id_generator.clone();
        let mut runtime =
            RuntimeFactory::build_with(self.backend, Some(clock.clone()), id_generator).await?;
        #[cfg(feature = "llm-genai")]
        let mut chat_middlewares = self.chat_middlewares;

        if let Some(cache) = self.workload_cache {
            runtime.set_workload_cache(cache);
        }

        if let (Some(metrics), Some(tracing)) = (
            self.runtime_telemetry_metrics.clone(),
            self.runtime_telemetry_tracing.clone(),
        ) {
            runtime.replace_telemetry(metrics.clone(), tracing.clone());
            #[cfg(feature = "llm-genai")]
            if !self.explicit_telemetry_chat_middleware {
                chat_middlewares.push(Arc::new(
                    TelemetryChatMiddleware::new(metrics.clone()).with_tracing(tracing),
                ));
            }
        }

        #[cfg(feature = "grapheme")]
        let workflow_engine = RuntimeFactory::default_workflow_engine();
        #[cfg(feature = "grapheme")]
        if self.include_grapheme_handlers {
            self.tool_registry.register_tool(
                crate::infrastructure::runtime::grapheme_run_tool::GraphemeRunTool::new(
                    workflow_engine.clone(),
                ),
            )?;
        }
        #[cfg(all(feature = "llm-chat", feature = "llm-genai"))]
        let chat_client = {
            let chat_client = self
                .chat_client
                .unwrap_or_else(RuntimeFactory::default_chat_client);
            Self::compose_chat_client(chat_client, &chat_middlewares)
        };
        #[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
        let chat_client = self
            .chat_client
            .unwrap_or_else(RuntimeFactory::default_chat_client);
        let (memory_context_reader, memory_context_writer, memory_operations) =
            RuntimeFactory::ensure_locus_memory_adapters(
                &runtime,
                self.enable_locus_memory,
                self.memory_context_reader,
                self.memory_context_writer,
                self.memory_operations,
            )
            .await?;
        let identity_memory_store = RuntimeFactory::resolve_identity_memory_store(
            &runtime,
            self.identity_memory_store,
            clock,
        )
        .await?;
        #[cfg(any(feature = "llm-genai", feature = "surreal", feature = "sqlite"))]
        #[cfg(any(feature = "surreal", feature = "llm-genai"))]
        let default_thread_store = self.thread_store.clone();
        let configured_cluster_store = self.cluster_node_store.clone();
        let configured_endpoint_store = self.delivery_endpoint_store.clone();
        let configured_endpoint_status_store = self.endpoint_delivery_status_store.clone();
        let configured_endpoint_transports = self.endpoint_transport_publishers.clone();
        let configured_endpoint_routing_policy = self.endpoint_routing_policy.clone();

        let bridged =
            McpBridgedToolRegistry::connect(self.tool_registry, self.mcp_tool_providers).await?;
        let mcp_exporter = match self.mcp_tool_exporter {
            Some(exporter) => Some(exporter),
            None if !self.mcp_export_allowlist.is_empty() => {
                Some(Arc::new(AllowlistedLocalMcpExporter::new(
                    Arc::new(bridged.local_registry().clone()),
                    self.mcp_export_allowlist,
                )) as Arc<dyn McpToolExporter>)
            }
            None => None,
        };
        let tool_registry: Arc<dyn ToolRegistry> = Arc::new(bridged);

        let turn_wait_store = self
            .turn_wait_store
            .clone()
            .unwrap_or_else(RuntimeFactory::default_turn_wait_store);
        let agent_message_codec = self
            .agent_message_codec
            .clone()
            .unwrap_or_else(RuntimeFactory::default_agent_message_codec);
        let agent_event_ingress = self.agent_event_ingress.clone();
        let agent_transport = self.agent_transport.clone();
        let resolved_endpoint_store = RuntimeFactory::resolve_delivery_endpoint_store(
            &runtime,
            configured_endpoint_store.clone(),
        );

        let operation_telemetry = self.runtime_telemetry_metrics.as_ref().and_then(|metrics| {
            self.runtime_telemetry_tracing
                .as_ref()
                .map(|tracing| OperationTelemetry::new(metrics.clone(), tracing.clone()))
        });

        match &runtime {
            RuntimeComposition::InMemory(rt) => {
                #[cfg(feature = "llm-genai")]
                let thread_store =
                    RuntimeFactory::resolve_thread_store(&runtime, default_thread_store.clone());
                let cluster_store = RuntimeFactory::resolve_cluster_node_store(
                    &runtime,
                    configured_cluster_store.clone(),
                );

                if self.enable_endpoint_routing_delivery {
                    let endpoint_store = RuntimeFactory::resolve_delivery_endpoint_store(
                        &runtime,
                        configured_endpoint_store.clone(),
                    );
                    let status_store = RuntimeFactory::resolve_endpoint_delivery_status_store(
                        &runtime,
                        configured_endpoint_status_store.clone(),
                    );

                    let routing_publisher = RuntimeFactory::build_endpoint_routing_publisher(
                        endpoint_store,
                        status_store,
                        &configured_endpoint_transports,
                        configured_endpoint_routing_policy.clone(),
                    );

                    rt.register_event_publisher(routing_publisher)?;
                }

                #[cfg(feature = "grapheme")]
                if self.include_grapheme_handlers {
                    rt.register_handler(
                        GraphemeJobHandler::new(workflow_engine.clone())
                            .with_operation_telemetry(operation_telemetry.clone()),
                    )?;
                    rt.register_handler(GraphemeHealthcheckJobHandler::new(
                        workflow_engine.clone(),
                    ))?;
                    rt.register_handler(GraphemeEchoJobHandler::new(workflow_engine.clone()))?;
                    rt.register_handler(GraphemeTextOpsJobHandler::new(workflow_engine.clone()))?;
                }

                #[cfg(feature = "llm-chat")]
                if self.include_prompt_handler {
                    rt.register_handler(PromptChatJobHandler::new_with_memory_and_identity(
                        chat_client.clone(),
                        memory_context_reader.clone(),
                        memory_context_writer.clone(),
                        identity_memory_store.clone(),
                    ))?;
                }

                #[cfg(feature = "llm-chat")]
                if self.include_tool_loop_handler {
                    rt.register_handler(ToolLoopJobHandler::new_with_memory_and_identity(
                        chat_client.clone(),
                        tool_registry.clone(),
                        memory_context_reader.clone(),
                        memory_context_writer.clone(),
                        identity_memory_store.clone(),
                    ))?;
                }

                if self.include_agent_handlers {
                    #[cfg(feature = "llm-genai")]
                    {
                        rt.register_handler(AgentTurnJobHandler::new_with_memory_and_identity(
                            chat_client.clone(),
                            tool_registry.clone(),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ))?;
                        rt.register_handler(AgentSessionJobHandler::new_with_memory_and_identity(
                            chat_client.clone(),
                            tool_registry.clone(),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ))?;
                    }
                    // Phase 2A/4: wait store is process-local even on Surreal backends unless injected.
                    let mut waitable = AgentTurnWaitableJobHandler::new(
                        turn_wait_store.clone(),
                        agent_message_codec.clone(),
                        agent_event_ingress.clone(),
                    );
                    if let Some(transport) = agent_transport.clone() {
                        waitable = waitable
                            .with_endpoint_publish(resolved_endpoint_store.clone(), transport);
                    }
                    rt.register_handler(waitable)?;
                }

                if self.include_memory_operation_handlers {
                    if let Some(reader) = memory_context_reader.clone() {
                        rt.register_handler(
                            MemoryRecallJobHandler::new(reader.clone())
                                .with_operation_telemetry(operation_telemetry.clone()),
                        )?;
                        rt.register_handler(MemoryFindJobHandler::new(reader.clone()))?;
                        rt.register_handler(MemoryGraphJobHandler::new(reader))?;
                    }
                    if let Some(operations) = memory_operations.clone() {
                        rt.register_handler(MemoryAggregateJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryTransformJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryRollupJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryEvictJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryReflexJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemorySchemaJobHandler::new(operations))?;
                    }
                }

                #[cfg(feature = "llm-genai")]
                if self.include_orchestration_pattern_handlers {
                    rt.register_handler(
                        ConcurrentPatternJobHandler::new_with_thread_store_and_memory(
                            chat_client.clone(),
                            tool_registry.clone(),
                            Some(thread_store.clone()),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ),
                    )?;
                    rt.register_handler(HandoffPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store.clone()),
                    ))?;
                    rt.register_handler(OrchestratorPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store.clone()),
                    ))?;
                    rt.register_handler(SequentialPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store),
                    ))?;
                }

                if self.include_cluster_control_handlers {
                    rt.register_handler(CoordinatorFailoverJobHandler::new(cluster_store.clone()))?;
                    rt.register_handler(QueueOwnershipRebalanceJobHandler::new(cluster_store))?;
                }

                for handler in &self.extra_handlers {
                    rt.register_handler(DelegatingJobHandler {
                        inner: handler.clone(),
                    })?;
                }
            }
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(rt) => {
                let thread_store =
                    RuntimeFactory::resolve_thread_store(&runtime, default_thread_store.clone());
                let cluster_store = RuntimeFactory::resolve_cluster_node_store(
                    &runtime,
                    configured_cluster_store.clone(),
                );

                if self.enable_endpoint_routing_delivery {
                    let endpoint_store = RuntimeFactory::resolve_delivery_endpoint_store(
                        &runtime,
                        configured_endpoint_store.clone(),
                    );
                    let status_store = RuntimeFactory::resolve_endpoint_delivery_status_store(
                        &runtime,
                        configured_endpoint_status_store.clone(),
                    );

                    let routing_publisher = RuntimeFactory::build_endpoint_routing_publisher(
                        endpoint_store,
                        status_store,
                        &configured_endpoint_transports,
                        configured_endpoint_routing_policy.clone(),
                    );

                    rt.register_event_publisher(routing_publisher)?;
                }

                #[cfg(feature = "grapheme")]
                if self.include_grapheme_handlers {
                    rt.register_handler(
                        GraphemeJobHandler::new(workflow_engine.clone())
                            .with_operation_telemetry(operation_telemetry.clone()),
                    )?;
                    rt.register_handler(GraphemeHealthcheckJobHandler::new(
                        workflow_engine.clone(),
                    ))?;
                    rt.register_handler(GraphemeEchoJobHandler::new(workflow_engine.clone()))?;
                    rt.register_handler(GraphemeTextOpsJobHandler::new(workflow_engine.clone()))?;
                }

                #[cfg(feature = "llm-chat")]
                if self.include_prompt_handler {
                    rt.register_handler(PromptChatJobHandler::new_with_memory_and_identity(
                        chat_client.clone(),
                        memory_context_reader.clone(),
                        memory_context_writer.clone(),
                        identity_memory_store.clone(),
                    ))?;
                }

                #[cfg(feature = "llm-chat")]
                if self.include_tool_loop_handler {
                    rt.register_handler(ToolLoopJobHandler::new_with_memory_and_identity(
                        chat_client.clone(),
                        tool_registry.clone(),
                        memory_context_reader.clone(),
                        memory_context_writer.clone(),
                        identity_memory_store.clone(),
                    ))?;
                }

                if self.include_agent_handlers {
                    #[cfg(feature = "llm-genai")]
                    {
                        rt.register_handler(AgentTurnJobHandler::new_with_memory_and_identity(
                            chat_client.clone(),
                            tool_registry.clone(),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ))?;
                        rt.register_handler(AgentSessionJobHandler::new_with_memory_and_identity(
                            chat_client.clone(),
                            tool_registry.clone(),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ))?;
                    }
                    // Phase 2A/4: wait store is process-local even on Surreal backends unless injected.
                    let mut waitable = AgentTurnWaitableJobHandler::new(
                        turn_wait_store.clone(),
                        agent_message_codec.clone(),
                        agent_event_ingress.clone(),
                    );
                    if let Some(transport) = agent_transport.clone() {
                        waitable = waitable
                            .with_endpoint_publish(resolved_endpoint_store.clone(), transport);
                    }
                    rt.register_handler(waitable)?;
                }

                if self.include_memory_operation_handlers {
                    if let Some(reader) = memory_context_reader.clone() {
                        rt.register_handler(
                            MemoryRecallJobHandler::new(reader.clone())
                                .with_operation_telemetry(operation_telemetry.clone()),
                        )?;
                        rt.register_handler(MemoryFindJobHandler::new(reader.clone()))?;
                        rt.register_handler(MemoryGraphJobHandler::new(reader))?;
                    }
                    if let Some(operations) = memory_operations.clone() {
                        rt.register_handler(MemoryAggregateJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryTransformJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryRollupJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryEvictJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryReflexJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemorySchemaJobHandler::new(operations))?;
                    }
                }

                #[cfg(feature = "llm-genai")]
                if self.include_orchestration_pattern_handlers {
                    rt.register_handler(
                        ConcurrentPatternJobHandler::new_with_thread_store_and_memory(
                            chat_client.clone(),
                            tool_registry.clone(),
                            Some(thread_store.clone()),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ),
                    )?;
                    rt.register_handler(HandoffPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store.clone()),
                    ))?;
                    rt.register_handler(OrchestratorPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store.clone()),
                    ))?;
                    rt.register_handler(SequentialPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store),
                    ))?;
                }

                if self.include_cluster_control_handlers {
                    rt.register_handler(CoordinatorFailoverJobHandler::new(cluster_store.clone()))?;
                    rt.register_handler(QueueOwnershipRebalanceJobHandler::new(cluster_store))?;
                }

                for handler in &self.extra_handlers {
                    rt.register_handler(DelegatingJobHandler {
                        inner: handler.clone(),
                    })?;
                }
            }
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(rt) => {
                #[cfg(feature = "llm-genai")]
                let thread_store =
                    RuntimeFactory::resolve_thread_store(&runtime, default_thread_store.clone());
                let cluster_store = RuntimeFactory::resolve_cluster_node_store(
                    &runtime,
                    configured_cluster_store.clone(),
                );

                if self.enable_endpoint_routing_delivery {
                    let endpoint_store = RuntimeFactory::resolve_delivery_endpoint_store(
                        &runtime,
                        configured_endpoint_store.clone(),
                    );
                    let status_store = RuntimeFactory::resolve_endpoint_delivery_status_store(
                        &runtime,
                        configured_endpoint_status_store.clone(),
                    );

                    let routing_publisher = RuntimeFactory::build_endpoint_routing_publisher(
                        endpoint_store,
                        status_store,
                        &configured_endpoint_transports,
                        configured_endpoint_routing_policy.clone(),
                    );

                    rt.register_event_publisher(routing_publisher)?;
                }

                #[cfg(feature = "grapheme")]
                if self.include_grapheme_handlers {
                    rt.register_handler(
                        GraphemeJobHandler::new(workflow_engine.clone())
                            .with_operation_telemetry(operation_telemetry.clone()),
                    )?;
                    rt.register_handler(GraphemeHealthcheckJobHandler::new(
                        workflow_engine.clone(),
                    ))?;
                    rt.register_handler(GraphemeEchoJobHandler::new(workflow_engine.clone()))?;
                    rt.register_handler(GraphemeTextOpsJobHandler::new(workflow_engine.clone()))?;
                }

                #[cfg(feature = "llm-chat")]
                if self.include_prompt_handler {
                    rt.register_handler(PromptChatJobHandler::new_with_memory_and_identity(
                        chat_client.clone(),
                        memory_context_reader.clone(),
                        memory_context_writer.clone(),
                        identity_memory_store.clone(),
                    ))?;
                }

                #[cfg(feature = "llm-chat")]
                if self.include_tool_loop_handler {
                    rt.register_handler(ToolLoopJobHandler::new_with_memory_and_identity(
                        chat_client.clone(),
                        tool_registry.clone(),
                        memory_context_reader.clone(),
                        memory_context_writer.clone(),
                        identity_memory_store.clone(),
                    ))?;
                }

                if self.include_agent_handlers {
                    #[cfg(feature = "llm-genai")]
                    {
                        rt.register_handler(AgentTurnJobHandler::new_with_memory_and_identity(
                            chat_client.clone(),
                            tool_registry.clone(),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ))?;
                        rt.register_handler(AgentSessionJobHandler::new_with_memory_and_identity(
                            chat_client.clone(),
                            tool_registry.clone(),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ))?;
                    }
                    // Phase 2A/4: wait store is process-local even on Surreal backends unless injected.
                    let mut waitable = AgentTurnWaitableJobHandler::new(
                        turn_wait_store.clone(),
                        agent_message_codec.clone(),
                        agent_event_ingress.clone(),
                    );
                    if let Some(transport) = agent_transport.clone() {
                        waitable = waitable
                            .with_endpoint_publish(resolved_endpoint_store.clone(), transport);
                    }
                    rt.register_handler(waitable)?;
                }

                if self.include_memory_operation_handlers {
                    if let Some(reader) = memory_context_reader.clone() {
                        rt.register_handler(
                            MemoryRecallJobHandler::new(reader.clone())
                                .with_operation_telemetry(operation_telemetry.clone()),
                        )?;
                        rt.register_handler(MemoryFindJobHandler::new(reader.clone()))?;
                        rt.register_handler(MemoryGraphJobHandler::new(reader))?;
                    }
                    if let Some(operations) = memory_operations.clone() {
                        rt.register_handler(MemoryAggregateJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryTransformJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryRollupJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryEvictJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemoryReflexJobHandler::new(operations.clone()))?;
                        rt.register_handler(MemorySchemaJobHandler::new(operations))?;
                    }
                }

                #[cfg(feature = "llm-genai")]
                if self.include_orchestration_pattern_handlers {
                    rt.register_handler(
                        ConcurrentPatternJobHandler::new_with_thread_store_and_memory(
                            chat_client.clone(),
                            tool_registry.clone(),
                            Some(thread_store.clone()),
                            memory_context_reader.clone(),
                            memory_context_writer.clone(),
                            identity_memory_store.clone(),
                        ),
                    )?;
                    rt.register_handler(HandoffPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store.clone()),
                    ))?;
                    rt.register_handler(OrchestratorPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store.clone()),
                    ))?;
                    rt.register_handler(SequentialPatternJobHandler::new_with_thread_store(
                        chat_client.clone(),
                        Some(thread_store),
                    ))?;
                }

                if self.include_cluster_control_handlers {
                    rt.register_handler(CoordinatorFailoverJobHandler::new(cluster_store.clone()))?;
                    rt.register_handler(QueueOwnershipRebalanceJobHandler::new(cluster_store))?;
                }

                for handler in &self.extra_handlers {
                    rt.register_handler(DelegatingJobHandler {
                        inner: handler.clone(),
                    })?;
                }
            }
        }

        if let Some(message) = configure_error {
            return Err(crate::domain::errors::StasisError::PortFailure(message));
        }
        install_receive_endpoints(&mut runtime, services, credentials, endpoints).await?;

        Ok((
            runtime,
            McpBridgeHandles {
                exporter: mcp_exporter,
                turn_wait_store: Some(turn_wait_store),
                agent_event_ingress,
                agent_transport,
                delivery_endpoint_store: Some(resolved_endpoint_store),
            },
        ))
    }

    /// Builds and returns the primary runtime facade.
    pub async fn build_stasis_runtime(self) -> Result<crate::sdk::runtime_sdk::StasisRuntime> {
        let composition = self.build().await?;
        Ok(crate::sdk::runtime_sdk::RuntimeSdk::new(composition))
    }

    #[cfg(feature = "llm-genai")]
    fn compose_chat_client(
        chat_client: Arc<dyn AiChatClient>,
        middlewares: &[Arc<dyn ChatClientMiddleware>],
    ) -> Arc<dyn AiChatClient> {
        let mut wrapped = chat_client;
        for middleware in middlewares.iter().rev() {
            wrapped = middleware.wrap(wrapped);
        }
        wrapped
    }
}

async fn install_receive_endpoints(
    runtime: &mut RuntimeComposition,
    services: crate::application::runtime::service_map::ServiceMap,
    credentials: crate::application::runtime::receive::CredentialStore,
    endpoints: Vec<crate::application::runtime::receive::EndpointDraft>,
) -> crate::domain::errors::Result<()> {
    let mut missing: Vec<&str> = endpoints
        .iter()
        .flat_map(|endpoint| endpoint.needs.iter())
        .filter(|need| !services.contains_id(need.type_id))
        .map(|need| need.type_name)
        .collect();
    missing.sort_unstable();
    missing.dedup();
    if !missing.is_empty() {
        return Err(crate::domain::errors::StasisError::PortFailure(format!(
            "missing required services: {}",
            missing.join(", ")
        )));
    }
    let services = std::sync::Arc::new(services);
    match runtime {
        RuntimeComposition::InMemory(runtime) => {
            runtime.set_app_services(services);
            runtime
                .install_receive_endpoints(credentials, endpoints)
                .await
        }
        #[cfg(feature = "sqlite")]
        RuntimeComposition::Sqlite(runtime) => {
            runtime.set_app_services(services);
            runtime
                .install_receive_endpoints(credentials, endpoints)
                .await
        }
        #[cfg(feature = "surreal")]
        RuntimeComposition::Surreal(runtime) => {
            runtime.set_app_services(services);
            runtime
                .install_receive_endpoints(credentials, endpoints)
                .await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use chrono::Utc;

    use crate::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
    use crate::application::runtime::runtime_factory::{RuntimeBackend, RuntimeComposition};
    use crate::domain::errors::{Result, StasisError};
    use crate::domain::runtime::delivery_endpoint::{
        DeliveryEndpoint, DeliveryProtocol, NewDeliveryEndpoint,
    };
    use crate::domain::runtime::job::{BackoffPolicy, NewJob};
    use crate::domain::runtime::outbox::OutboxEvent;
    use crate::infrastructure::runtime::in_memory_delivery_endpoint_store::InMemoryDeliveryEndpointStore;
    use crate::ports::outbound::runtime::delivery_endpoint_store::DeliveryEndpointStore;
    use crate::ports::outbound::runtime::endpoint_transport_publisher::EndpointTransportPublisher;

    use super::StasisRuntimeBuilder;

    #[derive(Clone)]
    struct SuccessHandler;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl JobHandler for SuccessHandler {
        fn job_type(&self) -> &'static str {
            "test.success"
        }

        async fn execute(
            &self,
            _job: &crate::domain::runtime::job::Job,
        ) -> Result<JobExecutionOutcome> {
            Ok(JobExecutionOutcome::Success {
                output_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                    "sttp:out:test",
                )),
                execution_id: Some("exec:test".to_string()),
                diagnostics: None,
            })
        }
    }

    #[derive(Clone)]
    struct RecordingTransport {
        calls: Arc<RwLock<Vec<String>>>,
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl EndpointTransportPublisher for RecordingTransport {
        fn supports(&self, protocol: &DeliveryProtocol) -> bool {
            matches!(protocol, DeliveryProtocol::HttpWebhook)
        }

        async fn publish_to_endpoint(
            &self,
            endpoint: &DeliveryEndpoint,
            _event: &OutboxEvent,
        ) -> Result<()> {
            let mut calls = self
                .calls
                .write()
                .map_err(|_| StasisError::PortFailure("calls lock poisoned".to_string()))?;
            calls.push(endpoint.endpoint_id.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn builder_wires_endpoint_routing_delivery_for_in_memory_runtime() {
        let endpoint_store = InMemoryDeliveryEndpointStore::default();
        endpoint_store
            .insert(NewDeliveryEndpoint {
                endpoint_id: "endpoint.webhook.builder".to_string(),
                name: "Builder Webhook".to_string(),
                protocol: DeliveryProtocol::HttpWebhook,
                target: "https://example.com/hook".to_string(),
                metadata: None,
                created_at: Utc::now(),
            })
            .await
            .expect("endpoint should insert");

        let calls = Arc::new(RwLock::new(Vec::new()));
        let runtime = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .with_delivery_endpoint_store(Arc::new(endpoint_store))
            .with_endpoint_transport_publisher(RecordingTransport {
                calls: Arc::clone(&calls),
            })
            .with_endpoint_routing_delivery()
            .with_extra_handler(SuccessHandler)
            .without_grapheme_handlers()
            .without_prompt_handler()
            .without_tool_loop_handler()
            .without_agent_handlers()
            .without_memory_operation_handlers()
            .without_orchestration_pattern_handlers()
            .build()
            .await
            .expect("runtime should build");

        let rt = match runtime {
            RuntimeComposition::InMemory(rt) => rt,
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(_) => panic!("expected in-memory runtime composition"),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(_) => panic!("expected in-memory runtime composition"),
        };

        let now = Utc::now();
        rt.enqueue(NewJob {
            id: "job-builder-routing".to_string(),
            queue: "default".to_string(),
            job_type: "test.success".to_string(),
            payload_ref: "sttp:in:test".to_string(),
            priority: 100,
            max_attempts: 1,
            idempotency_key: "idem-builder-routing".to_string(),
            correlation_id: "corr-builder-routing".to_string(),
            causation_id: "cause-builder-routing".to_string(),
            trace_id: "trace-builder-routing".to_string(),
            input_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                "sttp:in:test",
            )),
            placement: crate::domain::runtime::placement::PlacementConstraints::default(),
            scheduled_at: now,
            backoff_policy: BackoffPolicy::default(),
        })
        .await
        .expect("job should enqueue");

        rt.process_once("default", "worker-builder", now)
            .await
            .expect("process should succeed");

        let published = rt
            .publish_pending_events(10, now)
            .await
            .expect("publish should succeed");
        assert_eq!(published, 1);

        let calls = calls.read().expect("calls read lock should succeed");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0], "endpoint.webhook.builder");
    }
}
