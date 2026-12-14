# Extension Points and Port Contracts

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer, Architect
- Stability: Stable
- Last Verified: 2026-10-11
- Verified Against:
    - src/ports/inbound/control_plane_commands.rs
  - src/ports/outbound/ai_chat_client.rs
  - src/ports/outbound/ai_chat_response_cache.rs
  - src/ports/outbound/ai_chat_tool_interceptor.rs
    - src/ports/outbound/runtime/delivery_endpoint_store.rs
    - src/ports/outbound/runtime/event_publisher.rs
  - src/ports/outbound/runtime/runtime_metrics.rs
  - src/ports/outbound/runtime/thread_store.rs
  - src/ports/outbound/runtime/store_bounds.rs
  - src/application/runtime/store_runtime.rs
  - src/ports/outbound/runtime/workflow_engine.rs
  - src/ports/outbound/memory/memory_context_reader.rs
  - src/ports/outbound/memory/memory_context_writer.rs
  - src/ports/outbound/memory/memory_operations.rs
  - src/application/orchestration/tool_registry.rs

## Purpose

Document all port contracts that SDK consumers can implement to extend or replace Stasis infrastructure. Each entry covers the trait signature, what Stasis guarantees about call semantics, and the built-in implementation(s) provided.

This reference includes both outbound ports and selected inbound control-plane contracts used to drive runtime operations.

## Architecture Principle

Stasis follows hexagonal architecture. All external dependencies are hidden behind ports (traits). Consumers implement ports to substitute infrastructure without touching domain or orchestration logic. The runtime builder (`StasisRuntimeBuilder`) is the single wiring point where port implementations are injected.

---

## Control Plane Inbound Port

### ControlPlaneCommands

Defines operator-facing endpoint registry commands.

```rust
#[async_trait]
pub trait ControlPlaneCommands {
    async fn register_delivery_endpoint(
        &self,
        request: RegisterDeliveryEndpointRequest,
    ) -> Result<RegisterDeliveryEndpointResponse>;
    async fn set_delivery_endpoint_enabled(
        &self,
        request: SetDeliveryEndpointEnabledRequest,
    ) -> Result<()>;
    async fn list_delivery_endpoints(&self) -> Result<Vec<DeliveryEndpoint>>;
}
```

**Built-in implementations:**

| Type | Description |
|---|---|
| `ControlPlaneSdk` | Application-level command service that orchestrates endpoint registry use cases |

---

---

## AI Layer Ports

### AiChatClient

The primary interface for all model interactions. Every prompt, tool loop, and agent turn goes through this port.

```rust
#[async_trait]
pub trait AiChatClient: Send + Sync {
    async fn complete(
        &self,
        request: ChatRequest,
        options: Option<&ChatOptions>,
    ) -> Result<ChatResponse>;
}
```

**Stasis guarantees:**
- `complete` is called for every model interaction, including all pipeline patterns.
- The middleware chain wraps this port — all registered middleware decorates the implementation provided at build time.
- `ChatRequest`, `ChatOptions`, and `ChatResponse` are from the `genai` crate.

**Built-in implementations:**

| Type | Description |
|---|---|
| `GenaiChatClient` | Production client backed by `genai`. Uses `from_env()` for model selection via environment variables |
| `MockLlmGateway` | Test stub with configurable canned responses |
| `OpenAiHttpGateway` | OpenAI Chat Completions HTTP (`llm-openai-http`). WASM-safe (`fetch`); also works natively without `genai` |
| `HttpWebhookEventPublisher` / `HttpClusterCommandForwarder` | HTTP outbox + cluster forward (`http-client`, also enabled by `http-wasm`, `full`, `dashboard`, `llm-genai`, and `transport-http`) |

**Wiring:**

```rust
builder.with_chat_client(Arc::new(GenaiChatClient::from_env()))
```

---

### AiChatResponseCache

Backing store for `CacheChatMiddleware`. Implement this to use a persistent or distributed cache.

```rust
pub trait AiChatResponseCache: Send + Sync {
    fn get(&self, key: &str) -> Option<ChatResponse>;
    fn set(&self, key: &str, response: ChatResponse);
}
```

**Stasis guarantees:**
- Keys are deterministic SHA-256 hashes of `ChatRequest` + `ChatOptions` — key format is `"chat:<hex>"`.
- `get` and `set` are called synchronously. Implementations must not block the async runtime.

**Built-in implementations:**

| Type | Description |
|---|---|
| `InMemoryAiChatResponseCache` | In-process cache with no expiry. For testing and single-process deployments |

---

### AiChatToolInterceptor

Receives an envelope for every model response that contains tool calls.

```rust
pub trait AiChatToolInterceptor: Send + Sync {
    fn on_tool_calls(&self, envelope: AiToolCallEnvelope);
}
```

**AiToolCallEnvelope fields:**

| Field | Type | Description |
|---|---|---|
| `request_fingerprint` | `String` | Hash of the originating request |
| `tool_call_count` | `usize` | Number of tool calls in the response |
| `tool_names` | `Vec<String>` | Names of the tools called |

**Stasis guarantees:**
- `on_tool_calls` is called once per response that contains at least one tool call.
- The call is synchronous and happens before the tool loop processes the calls.
- Return value is `()` — this is an observation hook, not a veto.

---

## Runtime store ports

Job orchestration (`StoreRuntime`) calls eight store ports: `JobStore`, `RecurringStore`, `OutboxStore`, `JobAttemptStore`, `DurableWaitStore`, `JobContinuationStore`, `InboundTriggerStore`, and `ResourceLeaseStore`. `OwnershipHandoffStore` follows the same bound because it holds a lease store.

Implementations use `stasis::async_store!` (or the same `cfg_attr` pair). On native the traits require `Send + Sync` and `Send` futures. On `wasm32` those bounds are dropped (`async_trait(?Send)`), so a Durable Object SQLite store can be `!Send` and still plug into `StoreRuntime::from_stores` without a second orchestration engine. In-memory, Surreal, and SQLite adapters are the built-ins. Side stores (threads, cluster, delivery, workflow definitions) are not part of that engine yet and still require `Send + Sync` on every target.

---

## Observability Port

### RuntimeMetrics

Receives counter increments and duration observations from the runtime's job processing loop and chat middleware.

```rust
pub trait RuntimeMetrics: Send + Sync {
    fn incr_counter(&self, name: &str, value: u64);
    fn observe_duration_ms(&self, name: &str, duration_ms: u64);
}
```

**Stasis guarantees:**
- `incr_counter` and `observe_duration_ms` are called on hot paths. Implementations must not block.
- All metric key strings are stable `&'static str` constants. See [Lineage and Observability](./lineage-observability.md) for the full key table.

**Built-in implementations:**

| Type | Description |
|---|---|
| `InMemoryRuntimeMetrics` | In-process counter/duration store for testing |
| `NoopRuntimeMetrics` | Silent discard — used by default when no metrics port is provided |

**Wiring:**

```rust
builder.with_telemetry_chat_middleware(Arc::new(my_metrics_impl))
```

---

## Delivery Endpoint Store Port

### DeliveryEndpointStore

Persists and retrieves delivery endpoint registrations used by control-plane and delivery routing flows.

```rust
#[async_trait]
pub trait DeliveryEndpointStore: Send + Sync {
    async fn insert(&self, endpoint: NewDeliveryEndpoint) -> Result<DeliveryEndpoint>;
    async fn get(&self, endpoint_id: &str) -> Result<Option<DeliveryEndpoint>>;
    async fn list(&self) -> Result<Vec<DeliveryEndpoint>>;
    async fn set_enabled(&self, endpoint_id: &str, enabled: bool) -> Result<bool>;
}
```

**Built-in implementations:**

| Type | Description |
|---|---|
| `InMemoryDeliveryEndpointStore` | In-process endpoint registry for tests and local development |
| `SurrealDeliveryEndpointStore` | SurrealDB-backed durable endpoint registry |

---

## Event Publisher Port

### EventPublisher

Publishes outbox events to external subscribers after durability has been established in runtime stores.

```rust
#[async_trait]
pub trait EventPublisher: Send + Sync {
    async fn publish(&self, event: &OutboxEvent) -> Result<()>;
}
```

**Stasis guarantees:**

- Called only from outbox publish flows after event persistence.
- Publish failures are recorded on outbox events and retried per outbox publish policy.

**Built-in implementations:**

| Type | Description |
|---|---|
| `TokioChannelEventPublisher` | In-process channel adapter for tests and local integration |
| `HttpWebhookEventPublisher` | HTTP POST webhook adapter for external event delivery |

---

## Thread Store Port

### ThreadStore

Manages execution continuity records for orchestration patterns and agent sessions.

```rust
#[async_trait]
pub trait ThreadStore: Send + Sync {
    async fn create_thread(&self, thread: NewThread) -> Result<ThreadSnapshot>;
    async fn get_thread(&self, thread_id: &str) -> Result<Option<ThreadSnapshot>>;
    async fn append_event(&self, event: NewThreadEvent) -> Result<ThreadEvent>;
    async fn list_events(&self, thread_id: &str) -> Result<Vec<ThreadEvent>>;
    async fn fork_thread(
        &self,
        parent_thread_id: &str,
        child_thread_id: &str,
        branch_label: Option<String>,
        created_at: DateTime<Utc>,
    ) -> Result<ThreadSnapshot>;
    async fn list_lineage(&self, thread_id: &str) -> Result<Vec<ThreadSnapshot>>;
}
```

**Stasis guarantees:**
- `fork_thread` creates a child `ThreadSnapshot` with `parent_thread_id` set — used by concurrent pattern to track branches.
- `list_lineage` returns the full ancestry chain from the given thread ID back to the root.
- `list_events` returns events in store order for the given thread.

**Built-in implementations:**

| Type | Description |
|---|---|
| `InMemoryThreadStore` | In-process store. Used automatically with `RuntimeBackend::InMemory` |
| `SurrealThreadStore` | SurrealDB-backed durable store. Used automatically with `RuntimeBackend::Surreal` |

**Wiring:**

```rust
builder.with_thread_store(Arc::new(SurrealThreadStore::new(db.clone())))
```

---

## Workflow Engine Port

### WorkflowEngine

Executes Grapheme workflow source programs. Required by Grapheme job handlers.

```rust
#[async_trait]
pub trait WorkflowEngine: Send + Sync {
    async fn execute_grapheme_source(&self, source: &str) -> Result<WorkflowExecutionOutput>;
}
```

**WorkflowExecutionOutput:**

| Field | Type | Description |
|---|---|---|
| `run_id` | `String` | Execution run identifier |
| `execution` | `Value` | Runtime execution summary |
| `final_state` | `Value` | Final workflow state |
| `lint_warnings` | `Value` | Non-fatal compiler warnings (Grapheme 0.7.x) |

**Built-in implementations:**

| Type | Description |
|---|---|
| `GraphemeSdkWorkflowEngine` | Production Grapheme SDK execution engine. Wired automatically by the builder |

---

## Memory Ports

Memory ports are documented in full in [Memory Operations Reference](./memory-operations.md). Summary:

| Port | Method | Purpose |
|---|---|---|
| `MemoryContextReader` | `recall(request)`, `find(request)` | Resonance/semantic recall and predicate-based inventory |
| `MemoryContextWriter` | `store_context(request)` | Persist execution output after job completion |
| `MemoryOperations` | `aggregate`, `transform`, `rollup`, `schema` | Bulk memory maintenance operations |

**Built-in implementations:**

| Type | Ports implemented | Description |
|---|---|---|
| `LocusMemoryStore` | Bootstrap bundle | In-memory `NodeStore` + `SemanticIndexStore` |
| `LocusContextReader` | `MemoryContextReader` | Locus-backed recall, find, and graph |
| `LocusContextWriter` | `MemoryContextWriter` | Locus-backed store (semantic index sync on ingest) |
| `LocusMemoryOperations` | `MemoryOperations` | Locus-backed aggregate/transform/rollup/schema/evict |

Custom implementations can replace any built-in adapter. Explicit builder ports take precedence over `.with_locus_memory()` auto-bootstrap.

---

## Agent Platform Ports (ADR-0007)

Vendor-neutral agent platform ports and Phase 1 reference adapters.

| Port | Module | Purpose |
|---|---|---|
| `AgentMessageCodec` | `ports::outbound::agent::message_codec` | Encode/decode canonical `AgentEnvelope` |
| `AgentEventIngress` | `ports::outbound::agent::event_ingress` | Accept inbound agent envelopes |
| `AgentTransport` | `ports::outbound::agent::transport` | Publish encoded messages to delivery endpoints |
| `McpToolProvider` | `ports::outbound::agent::mcp_tool_provider` | Inject MCP tools into Stasis |
| `McpToolExporter` | `ports::outbound::agent::mcp_tool_exporter` | Export Stasis tools as MCP tools |

| Adapter | Module | Notes |
|---|---|---|
| `JsonAgentMessageCodec` | `infrastructure::agent::json_agent_message_codec` | JSON v1 reference codec |
| `InMemoryAgentEventIngress` | `infrastructure::agent::in_memory_agent_event_ingress` | Idempotent in-process ingress |
| `McpBridgedToolRegistry` | `application::orchestration::mcp_bridged_tool_registry` | Merges providers into tool loops |
| `AllowlistedLocalMcpExporter` | `application::orchestration::allowlisted_mcp_tool_exporter` | Explicit export allowlist + recursion budget |

Canonical types live in `domain::agent` (`AgentEnvelope`, `McpToolDescriptor`, `McpInvocationContext`).

**MCP + agent builder wiring:**

```rust
let provider: Arc<dyn McpToolProvider> = /* gateway outside core */;
let (runtime, handles) = StasisRuntimeBuilder::new(backend)
    .with_tool(MyLocalTool)?
    .with_mcp_tool_provider(provider)
    .with_mcp_export_allowlist(["my_local_tool"])
    .with_delivery_endpoint_store(endpoints)
    .with_turn_wait_store(waits)
    .with_agent_message_codec(codec)
    .with_agent_event_ingress(ingress)
    .with_agent_transport(transport)
    .build_with_handles()
    .await?;
// Serve MCP with handles.exporter; complete external turns via ingress.
```

Duplicate local/provider tool names are rejected at build time. Recursive export → provider → export bounce fails with `mcp recursion budget exhausted`.

See [Agent Platform Runtime Contracts](./agent-platform-contracts.md).

---

## Tool Registry

### StasisTool

Implement this trait to register a tool with the runtime for use in tool loop and agent handlers.

```rust
#[async_trait]
pub trait StasisTool: Send + Sync {
    fn name(&self) -> &'static str;
    fn description(&self) -> Option<&'static str> { None }
    fn input_schema(&self) -> Option<Value> { None }
    fn output_schema(&self) -> Option<Value> { None }
    async fn invoke(&self, input: Value) -> Result<Value>;
}
```

**Stasis guarantees:**
- `input_schema` is used to validate tool input at invocation time. Schema validation enforces: `required` fields, `type` constraints, `enum` values, and `additionalProperties`.
- `output_schema` is optional and intended for documentation/inspection contracts.
- `name` must be unique across all registered tools. Duplicate registration returns a `PortFailure` error.
- `description` and `input_schema` are exposed to the model via the `genai` tool interface — descriptive values improve model tool-call accuracy.

For lower-boilerplate implementations, prefer `#[stasis_tool(...)]` documented in [Stasis Tool Macro](./stasis-tool-macro.md).

**Wiring:**

```rust
builder.with_tool(MyWebSearchTool)?
       .with_tool(MyDatabaseTool)?
```

**Built-in implementations:**

The `InMemoryToolRegistry` is the only provided registry. It is always used internally by the builder. Custom `ToolRegistry` implementations can be provided to the pipeline constructors directly if needed outside the builder path.

---

## Summary Table

| Port | Required | Default | Builder method |
|---|---|---|---|
| `AiChatClient` | No | `GenaiChatClient::from_env()` | `.with_chat_client(...)` |
| `AiChatResponseCache` | No | None | `.with_cache_chat_middleware(cache)` |
| `AiChatToolInterceptor` | No | None | `.with_tool_call_interception_chat_middleware(interceptor)` |
| `RuntimeMetrics` | No | `NoopRuntimeMetrics` | `.with_telemetry_chat_middleware(metrics)` |
| `DeliveryEndpointStore` | No | None | Inject through control-plane composition |
| `EventPublisher` | No | None | `runtime.register_event_publisher(...)` |
| `ThreadStore` | No | `InMemoryThreadStore` / `SurrealThreadStore` | `.with_thread_store(...)` |
| `WorkflowEngine` | No | `GraphemeSdkWorkflowEngine` | Auto-wired |
| `MemoryContextReader` | No | Auto-bootstrapped with `.with_locus_memory()` | `.with_memory_context_reader(...)` |
| `MemoryContextWriter` | No | Auto-bootstrapped with `.with_locus_memory()` | `.with_memory_context_writer(...)` |
| `MemoryOperations` | No | Auto-bootstrapped with `.with_locus_memory()` | `.with_memory_operations(...)` |
| `StasisTool` | No | None | `.with_tool(tool)?` |
| `McpToolProvider` | No | None | `.with_mcp_tool_provider(provider)` |
| `McpToolExporter` | No | None (export nothing) | `.with_mcp_tool_exporter(...)` / `.with_mcp_export_allowlist([...])` |
| `AgentMessageCodec` | No | JSON v1 for waitable | `.with_agent_message_codec(...)` |
| `AgentEventIngress` | No | None | `.with_agent_event_ingress(...)` |
| `AgentTransport` | No | None | `.with_agent_transport(...)` |
| `TurnWaitStore` | No | process-local in-memory | `.with_turn_wait_store(...)` |

No port is strictly required. The runtime boots with all defaults when `StasisRuntimeBuilder::new(backend).build().await?` is called with no additional configuration.
