//! Durable background jobs and workflows for Rust.
//!
//! Jobs are plain structs with queues, retries, schedules, and continuations.
//! State lives in SQLite, SurrealDB, or memory, and the same kernel runs on
//! Cloudflare Durable Objects. LLM and agent work is one job kind.
//!
//! Use the [prelude] module for the common imports.
//!
//! ```rust,no_run
//! use stasis::prelude::*;
//!
//! # #[derive(serde::Serialize, serde::Deserialize)]
//! # struct Ping;
//! # impl StasisJob for Ping { const NAME: &'static str = "ping"; const VERSION: u32 = 1; type Output = (); }
//! # struct PingHandler;
//! # #[async_trait]
//! # impl JobConsumer<Ping> for PingHandler {
//! #     async fn consume(&self, _job: Ping, _ctx: JobContext) -> JobResult<()> { Ok(()) }
//! # }
//! # #[tokio::main]
//! # async fn main() -> Result<()> {
//! let stasis = RuntimeSdk::in_memory().await?;
//! stasis.register_consumer(PingHandler)?;
//! stasis.enqueue_job(Ping).send().await?;
//! let worker = stasis.worker().queues(["default"]).concurrency(1);
//! let handle = worker.handle();
//! handle.shutdown();
//! worker.run().await?;
//! # Ok(())
//! # }
//! ```

// `async_trait` marks the generated method `#[must_use]` and the boxed future
// is already `#[must_use]`. Clippy reports that pair on every async trait method.
#![allow(clippy::double_must_use)]
#![cfg_attr(test, allow(clippy::disallowed_methods))]

#[cfg(all(target_arch = "wasm32", any(feature = "native", feature = "full")))]
compile_error!(
    "`native` and `full` are not supported on wasm32; build with the default features (or `--no-default-features`) and enable only wasm-safe features"
);

#[cfg(all(target_arch = "wasm32", feature = "surreal-native"))]
compile_error!(
    "`surreal-native` is not supported on wasm32; use `--features surreal-ws` for remote `wss://`"
);

pub mod application;
#[cfg(feature = "dashboard")]
pub mod dashboard;
pub mod domain;
pub mod infrastructure;
pub mod ports;
pub mod sdk;
pub mod workload_cache;

pub use stasis_macros::{StasisJob, stasis_tool};

/// README examples. Compiled by `cargo test --doc` and omitted from rustdoc output.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub mod readme_doctests {}

/// Book guides. Compiled by `cargo test --doc` and omitted from rustdoc output.
#[cfg(doctest)]
mod book_guides {
    macro_rules! guide {
        ($name:ident, $path:literal) => {
            #[doc = include_str!($path)]
            pub mod $name {}
        };
    }

    guide!(getting_started, "../docs-book/src/getting-started.md");
    guide!(defining_jobs, "../docs-book/src/defining-jobs.md");
    guide!(typed_job_identity, "../docs-book/src/typed-job-identity.md");
    guide!(job_contracts, "../docs-book/src/job-contracts.md");
    guide!(composable_tools, "../docs-book/src/composable-tools.md");
    guide!(scheduling, "../docs-book/src/scheduling.md");
    guide!(continuations, "../docs-book/src/continuations.md");
    guide!(waits_and_signals, "../docs-book/src/waits-and-signals.md");
    guide!(durable_steps, "../docs-book/src/durable-steps.md");
    guide!(execution_model, "../docs-book/src/execution-model.md");
    guide!(receiving_messages, "../docs-book/src/receiving-messages.md");
    guide!(workers, "../docs-book/src/workers.md");
    guide!(storage_backends, "../docs-book/src/storage-backends.md");
    guide!(clusters, "../docs-book/src/clusters.md");
    guide!(recurring_jobs, "../docs-book/src/recurring-jobs.md");
}

#[cfg(doctest)]
mod grapheme_engine_stub {
    //! ```
    //! use std::sync::Arc;
    //! use stasis::async_trait;
    //! use stasis::domain::errors::Result;
    //! use stasis::ports::outbound::runtime::workflow_engine::{
    //!     WorkflowEngine, WorkflowExecutionOutput,
    //! };
    //!
    //! struct Stub;
    //!
    //! #[async_trait]
    //! impl WorkflowEngine for Stub {
    //!     async fn execute_grapheme_source(
    //!         &self,
    //!         _source: &str,
    //!         _state_current: Option<&serde_json::Value>,
    //!     ) -> Result<WorkflowExecutionOutput> {
    //!         Ok(WorkflowExecutionOutput {
    //!             run_id: "grapheme:stub".into(),
    //!             execution: serde_json::json!({}),
    //!             final_state: serde_json::json!({}),
    //!             lint_warnings: serde_json::json!([]),
    //!         })
    //!     }
    //! }
    //!
    //! fn main() {
    //!     let _engine = Arc::new(Stub);
    //! }
    //! ```
}

/// [`async_trait`](https://docs.rs/async-trait) attribute used by
/// [`JobConsumer`](crate::application::runtime::typed_job::JobConsumer).
pub use async_trait::async_trait;

#[doc(hidden)]
pub mod macro_support {
    pub use async_trait;
    pub use schemars;
    pub use serde;
    pub use serde_json;
}

/// Minimal runtime imports for consumers integrating job handlers and runtime wiring.
///
/// `JobConsumer::on_lifecycle` receives [`JobLifecycleEvent`](crate::application::runtime::job_lifecycle::JobLifecycleEvent) after each persisted
/// transition so app-level pending/finishing status can roll back on defer, retry,
/// cancel, or dead-letter.
pub mod runtime_prelude {
    pub use crate::application::runtime::in_memory_runtime::{
        InMemoryRuntime, JobExecutionOutcome, JobHandler,
    };
    pub use crate::application::runtime::inbound_trigger::decode_inbound_json;
    pub use crate::application::runtime::ingress::Settlement;
    pub use crate::application::runtime::job_context::{
        JobConsumeError, JobContext, JobResult, StepKey,
    };
    pub use crate::application::runtime::job_continuation::{
        ContinuationBuilder, ContinuationReceipt,
    };
    pub use crate::application::runtime::job_handle::{JobHandle, JobOutcome, JobWaitOutcome};
    pub use crate::application::runtime::job_lifecycle::{JobLifecycleEvent, StaleRecoverReport};
    pub use crate::application::runtime::job_registry::JobRegistryView;
    pub use crate::application::runtime::receive::{InMemoryIngress, Transport};
    pub use crate::application::runtime::runtime_factory::{
        RuntimeBackend, RuntimeComposition, RuntimeFactory, SurrealAuth,
    };
    pub use crate::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
    pub use crate::application::runtime::store_runtime::StoreRuntime;
    pub use crate::application::runtime::typed_job::{
        JobConsumer, TypedEnqueueBuilder, TypedJobHandler,
    };
    pub use crate::domain::errors::{Result, StasisError};
    pub use crate::domain::runtime::inbound_trigger::{
        InboundAccept, InboundDisposition, InboundProtocol,
    };
    pub use crate::domain::runtime::job::{
        BackoffPolicy, CancelOutcome, JobId, JobState, JobSubmission, NewJob, validate_job_id,
    };
    pub use crate::domain::runtime::job_continuation::ContinuationTrigger;
    pub use crate::domain::runtime::placement::{PlacementConstraints, WorkerCapabilities};
    pub use crate::domain::runtime::provenance::{
        ProvenanceRef, ProvenanceScheme, SttpProvenanceAdapter,
    };
    pub use crate::domain::runtime::recurring::RecurringDefinition;
    pub use crate::domain::runtime::resource_lease::{
        FencingToken, OwnerId, ResourceKey, ResourceLease,
    };
    pub use crate::domain::runtime::step::LoseStepCommit;
    pub use crate::domain::runtime::typed_contract::{
        JobContract, JobDeclaration, RegisteredJobContract, RetryPolicy, StasisEvent, StasisJob,
        project_job_payload,
    };
    pub use stasis_macros::StasisJob;
}

/// Extended runtime imports including orchestration payloads, endpoint routing, and store adapters.
pub mod runtime_prelude_ext {
    pub use crate::application::dto::{
        HeartbeatClusterNodeRequest, RegisterClusterNodeRequest, RegisterDeliveryEndpointRequest,
    };
    pub use crate::application::orchestration::runtime_job_payloads::{
        AgentSessionJobPayload, AgentTurnJobPayload, ConcurrentPatternJobPayload,
        HandoffPatternJobPayload, OrchestratorPatternJobPayload, PromptJobPayload,
        SequentialPatternJobPayload, ToolLoopJobPayload,
    };
    pub use crate::application::orchestration::runtime_workflow_job_builder::RuntimeWorkflowJobBuilder;
    pub use crate::application::runtime::in_memory_runtime::{
        InMemoryRuntime, JobExecutionOutcome, JobHandler,
    };
    pub use crate::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
    pub use crate::domain::runtime::blob_descriptor::BlobDescriptor;
    pub use crate::domain::runtime::cluster_node::ClusterNodeRole;
    pub use crate::domain::runtime::delivery_endpoint::{
        DeliveryEndpoint, DeliveryProtocol, NewDeliveryEndpoint,
    };
    pub use crate::domain::runtime::federation::{
        FederatedSignalEnvelope, FederatedTerminalResult, sign_federated_signal,
        sign_federated_terminal_result, verify_federated_signal, verify_federated_terminal_result,
    };
    pub use crate::domain::runtime::outbox::OutboxEvent;
    pub use crate::domain::runtime::placement::{PlacementConstraints, WorkerCapabilities};
    pub use crate::domain::runtime::provenance::{ProvenanceRef, SttpProvenanceAdapter};
    pub use crate::domain::runtime::remote_job_envelope::{
        OriginAuthority, RemoteJobEnvelope, TerminalDeliveryEndpoint, sign_remote_job_envelope,
        verify_remote_job_envelope,
    };
    pub use crate::infrastructure::runtime::composite_control_plane_store::CompositeControlPlaneStore;
    pub use crate::infrastructure::runtime::endpoint_routing_event_publisher::EndpointRoutingEventPublisher;
    #[cfg(feature = "http-client")]
    pub use crate::infrastructure::runtime::http_cluster_command_forwarder::HttpClusterCommandForwarder;
    #[cfg(feature = "http-client")]
    pub use crate::infrastructure::runtime::http_webhook_event_publisher::{
        HttpWebhookEventPublisher, HttpWebhookTransportPublisher,
    };
    pub use crate::infrastructure::runtime::in_memory_blob_transfer::InMemoryBlobTransfer;
    pub use crate::infrastructure::runtime::in_memory_cluster_node_store::InMemoryClusterNodeStore;
    pub use crate::infrastructure::runtime::in_memory_delivery_endpoint_store::InMemoryDeliveryEndpointStore;
    pub use crate::infrastructure::runtime::in_memory_endpoint_delivery_status_store::InMemoryEndpointDeliveryStatusStore;
    pub use crate::infrastructure::runtime::in_memory_federated_bus::InMemoryFederatedBus;
    pub use crate::infrastructure::runtime::in_memory_ownership_handoff_store::InMemoryOwnershipHandoffStore;
    #[cfg(feature = "surreal")]
    pub use crate::infrastructure::runtime::surreal_cluster_node_store::SurrealClusterNodeStore;
    #[cfg(feature = "surreal")]
    pub use crate::infrastructure::runtime::surreal_delivery_endpoint_store::SurrealDeliveryEndpointStore;
    #[cfg(feature = "surreal")]
    pub use crate::infrastructure::runtime::surreal_endpoint_delivery_status_store::SurrealEndpointDeliveryStatusStore;
    pub use crate::ports::outbound::runtime::blob_transfer::BlobTransferPort;
    pub use crate::ports::outbound::runtime::delivery_endpoint_store::DeliveryEndpointStore;
    pub use crate::ports::outbound::runtime::endpoint_delivery_status_store::EndpointDeliveryStatusStore;
    pub use crate::ports::outbound::runtime::endpoint_transport_publisher::EndpointTransportPublisher;
    pub use crate::ports::outbound::runtime::federated_delivery::{
        FederatedDeliveryPort, FederatedIngressPort,
    };
    pub use crate::ports::outbound::runtime::ownership_handoff_store::{
        OwnershipHandoffStore, ReserveOwnershipHandoff,
    };
}

/// Minimal memory imports for consumers using context store/recall/transform APIs.
pub mod memory_prelude {
    pub use crate::ports::outbound::memory::memory_models::{
        MemoryAggregateRequest, MemoryRecallRequest, MemoryReflexRequest, MemoryReflexResponse,
        MemoryRollupRequest, MemoryScope, MemoryStoreRequest, MemoryTransformRequest,
    };
    pub use crate::ports::outbound::memory::memory_operations::MemoryOperations;
}

/// Extended memory imports including concrete Locus adapters and context reader/writer traits.
pub mod memory_prelude_ext {
    #[cfg(feature = "locus")]
    pub use crate::infrastructure::memory::locus_context_reader::LocusContextReader;
    #[cfg(feature = "locus")]
    pub use crate::infrastructure::memory::locus_context_writer::LocusContextWriter;
    #[cfg(feature = "locus")]
    pub use crate::infrastructure::memory::locus_memory_operations::LocusMemoryOperations;
    #[cfg(feature = "locus")]
    pub use crate::infrastructure::memory::locus_node_store_factory::{
        LocusMemoryStore, LocusNodeStoreFactory,
    };
    pub use crate::ports::outbound::memory::memory_context_reader::MemoryContextReader;
    pub use crate::ports::outbound::memory::memory_context_writer::MemoryContextWriter;
    pub use crate::ports::outbound::memory::memory_models::{
        MemoryAggregateRequest, MemoryRecallRequest, MemoryReflexRequest, MemoryReflexResponse,
        MemoryRollupRequest, MemoryScope, MemoryStoreRequest, MemoryTransformRequest,
    };
    pub use crate::ports::outbound::memory::memory_operations::MemoryOperations;
}

/// Minimal SDK imports for common external consumers.
pub mod sdk_prelude {
    pub use crate::application::dto::{InvokeAgentRequest, RegisterAgentRequest};
    pub use crate::application::runtime::runtime_factory::{
        RuntimeBackend, RuntimeFactory, SurrealAuth,
    };
    pub use crate::domain::errors::{Result, StasisError};
    pub use crate::domain::runtime::job::{BackoffPolicy, NewJob};
    #[cfg(feature = "llm-chat")]
    pub use crate::infrastructure::llm::mock_chat_client::MockAiChatClient;
    pub use crate::infrastructure::llm::mock_gateway::MockLlmGateway;
    pub use crate::infrastructure::persistence::in_memory_agent_repository::InMemoryAgentRepository;
    pub use crate::sdk::runtime_sdk::{RuntimeSdk, StasisRuntime};
    pub use crate::sdk::stasis_sdk::StasisSdk;
}

/// Extended SDK imports including control-plane and provider-specific integration types.
pub mod sdk_prelude_ext {
    pub use crate::application::dto::InvokeAgentResponse;
    pub use crate::application::runtime::runtime_factory::RuntimeComposition;
    pub use crate::domain::runtime::job::JobState;
    pub use crate::domain::runtime::recurring::RecurringDefinition;
    #[cfg(feature = "llm-genai")]
    pub use crate::infrastructure::llm::genai_gateway::GenaiLlmGateway;
    #[cfg(feature = "llm-chat")]
    pub use crate::infrastructure::llm::mock_chat_client::MockAiChatClient;
    #[cfg(all(feature = "llm-openai-http", not(feature = "llm-genai")))]
    pub use crate::infrastructure::llm::openai_http_chat_client::OpenAiHttpChatClient;
    #[cfg(feature = "llm-openai-http")]
    pub use crate::infrastructure::llm::openai_http_gateway::OpenAiHttpGateway;
    pub use crate::sdk::control_plane_sdk::ControlPlaneSdk;
    pub use crate::sdk::runtime_sdk::RuntimeStatsSnapshot;
}

/// Composable tool wrappers, invocation context, and tool registry primitives.
pub mod tool_prelude {
    pub use crate::application::orchestration::tool_context::{
        ToolCancellation, ToolCancellationHandle, ToolContext,
    };
    pub use crate::application::orchestration::tool_registry::{
        InMemoryToolRegistry, StasisTool, Tool, ToolBundle, ToolMetadata, ToolRegistry,
        ToolRegistryBuilder, ToolSet,
    };
    pub use crate::application::orchestration::tools::{
        DynamicTool, FunctionTool, IntoToolError, StatefulTool, json_schema_for,
    };
    pub use crate::sdk::job_tool::{
        JobCompletionReceipt, JobExecutionMode, JobReceiptStatus, JobSubmissionReceipt, JobTool,
        JobToolAdmissionPolicy,
    };
    pub use stasis_macros::stasis_tool;
}

/// Re-exported minimal public API surface for common Stasis consumers.
pub mod prelude {
    pub use crate::async_trait;
    pub use crate::memory_prelude::*;
    pub use crate::runtime_prelude::*;
    pub use crate::sdk_prelude::*;
    pub use crate::tool_prelude::*;
}

/// Environment and secrets configuration helpers.
pub mod config_prelude {
    #[cfg(feature = "env-fs")]
    pub use crate::application::config::env::load_dotenv_from;
    pub use crate::application::config::env::{
        EnvBootstrapOptions, EnvBootstrapReport, EnvError, bootstrap, bootstrap_with,
        first_non_empty, non_empty, required, truthy, with_default,
    };
    pub use crate::application::config::secrets::{
        ChainedSecretsSource, FileSecretsSource, OsEnvSource, SecretsSource, default_secrets_dir,
    };
}

/// OpenTelemetry contract keys, span names, and runtime telemetry ports.
pub mod telemetry_prelude {
    pub use crate::application::telemetry::keys;
    pub use crate::application::telemetry::operation::OperationTelemetry;
    pub use crate::application::telemetry::propagation::{
        TracePropagationMode, generate_w3c_trace_id, is_w3c_trace_id, job_execute_span_attributes,
        parent_trace_context, parse_traceparent, trace_propagation_mode,
    };
    pub use crate::application::telemetry::request_context::{
        inbound_trace_context, inbound_trace_context_for_propagation, scope_inbound_trace,
        trace_id_for_enqueue,
    };
    pub use crate::application::telemetry::spans;
    pub use crate::infrastructure::telemetry::{NoopRuntimeTelemetry, NoopRuntimeTracing};
    pub use crate::ports::outbound::runtime::runtime_metrics::RuntimeMetrics;
    pub use crate::ports::outbound::runtime::runtime_telemetry::RuntimeTelemetry;
    pub use crate::ports::outbound::runtime::runtime_tracing::{
        OtelAttribute, OtelAttributeValue, RuntimeTracing, SpanGuard, TraceContext, in_span,
    };

    #[cfg(feature = "otel")]
    pub use crate::infrastructure::telemetry::OpenTelemetryTelemetry;
}

/// Re-exported extended API surface for advanced integrations.
pub mod prelude_ext {
    pub use crate::config_prelude::*;
    pub use crate::memory_prelude_ext::*;
    pub use crate::runtime_prelude_ext::*;
    pub use crate::sdk_prelude_ext::*;
}

#[cfg(test)]
mod tests {
    use crate::application::dto::{InvokeAgentRequest, RegisterAgentRequest};
    use crate::infrastructure::llm::mock_gateway::MockLlmGateway;
    use crate::infrastructure::persistence::in_memory_agent_repository::InMemoryAgentRepository;
    use crate::sdk::stasis_sdk::StasisSdk;

    #[tokio::test]
    async fn end_to_end_agent_registration_and_invocation_works() {
        let repository = InMemoryAgentRepository::default();
        let llm = MockLlmGateway::new("mock completion");
        let sdk = StasisSdk::new(repository, llm);

        let registration = RegisterAgentRequest {
            id: "planner".to_string(),
            name: "Task Planner".to_string(),
            system_prompt: "Break work down into ordered steps".to_string(),
        };

        sdk.register_agent(registration)
            .await
            .expect("agent should register");

        let response = sdk
            .invoke_agent(InvokeAgentRequest {
                agent_id: "planner".to_string(),
                user_prompt: "Plan a release checklist".to_string(),
            })
            .await
            .expect("agent should invoke");

        assert_eq!(response.completion, "mock completion");
    }
}
