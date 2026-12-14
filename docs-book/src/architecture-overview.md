# Stasis Architecture Overview

## Document Metadata

- Document Type: Architecture Standard
- Audience: Engineer, SRE, Security, Architect
- Stability: Stable
- Last Verified: 2026-05-17
- Verified Against:
  - src/application/runtime/stasis_runtime_builder.rs
  - src/application/use_cases/investigate_runtime_lineage.rs
  - src/application/use_cases/manage_delivery_endpoints.rs
  - src/domain/runtime/outbox.rs
  - src/domain/runtime/delivery_endpoint.rs
  - src/ports/outbound/runtime/delivery_endpoint_store.rs
  - src/sdk/control_plane_sdk.rs
  - src/infrastructure/runtime/http_webhook_event_publisher.rs
  - tests/runtime_backend_parity.rs
  - tests/architecture_conformance.rs

## Document Status

- Version: v1-draft
- Audience: Engineering, Platform, SRE, Security
- Scope: Runtime architecture for durable job orchestration in Stasis

## Executive Summary

Stasis uses DDD + Hexagonal architecture and an event-driven runtime. Job state lives in memory, SQLite, SurrealDB, or a Cloudflare Durable Object. SurrealDB is one of those stores. The platform composes three capability planes under one framework boundary:

1. Stasis orchestration/runtime core for durable job execution and observability.
2. Grapheme workflow execution for policy-governed workflow jobs.
3. Locus memory services for retrieval, storage, transform, rollup, schema, evict, and graph workflows.

The runtime now includes an explicit control-plane foundation for command-center operations:

1. Delivery endpoint registry (HTTP webhook, TCP, Kafka, RabbitMQ target definitions).
2. Control-plane endpoint commands for register, enable/disable, and list operations.
3. Durable endpoint persistence adapters (in-memory and Surreal).

The runtime is designed for at-least-once job execution with deterministic idempotent handlers, durable leases, retries, dead-letter handling, replay, and lineage investigation.

## Architecture Principles

1. Durable by default: critical execution state lives in the configured store (memory, SQLite, SurrealDB, or Durable Object SQLite).
2. Event-driven orchestration: capabilities coordinate via events, not direct coupling.
3. Local determinism: chain-of-responsibility pipelines are used inside a single job execution path.
4. Context by reference: STTP node IDs are passed across job boundaries rather than large payload blobs.
5. Replaceable infrastructure: adapters implement ports so backends can evolve without domain rewrites.
6. Capability isolation with unified contracts: Grapheme and Locus integrations remain behind Stasis ports and handlers.
7. Diagnostics and lineage by default: orchestration handlers emit standardized diagnostics and outbox lineage metadata.
8. Operator-first control plane: runtime and delivery controls are modeled as explicit command contracts.

## Capability Planes

### 1) Stasis Core Plane

- Runtime lifecycle: enqueue, lease, run, retry, dead-letter, replay.
- Orchestration patterns: sequential, concurrent, handoff, orchestrator-routed.
- Middleware chain: logging, telemetry, cache, and tool-call interception.
- Outbox/eventing: durable event capture and publish retries.

### 2) Grapheme Plane

- Workflow job execution via Grapheme-backed handlers.
- Guardrail-aware outcomes with policy classification in attempt diagnostics.
- Runtime parity behavior across in-memory and Surreal backends.

### 3) Locus Plane

- Memory recall/write, find, graph, reflex, and advanced memory operations (aggregate, transform, rollup, schema, evict).
- Memory lineage projection into runtime outbox metadata:
  - input query IDs/fingerprint
  - output memory node IDs
  - retrieval path

### 4) Control and Delivery Plane

- Control-plane command contracts for endpoint management.
- Delivery endpoint registry with protocol-aware target definitions.
- Event publisher adapters for external fanout and system integration.

## System Context

```mermaid
flowchart LR
  subgraph Clients
    API[API Client]
    CRON[Scheduler API]
    OPS[Ops Replay Tool]
  end

  subgraph StasisSDK[Stasis Runtime]
    CMD[Command Layer]
    CORESVC[Application Use Cases]
    BUS[Event Bus Port]
    WORKER[Worker Runtime]
    SCH[Recurring Scheduler]
  end

  subgraph DataPlane[Durable Data Plane]
    SDB[(SurrealDB)]
    LOCUS[Locus SDK]
  end

  API --> CMD
  CRON --> CMD
  OPS --> CMD
  CMD --> CORESVC
  CORESVC --> BUS
  BUS --> WORKER
  SCH --> BUS
  WORKER --> SDB
  SCH --> SDB
  WORKER --> LOCUS
  LOCUS --> SDB
```

## Runtime Components

1. Command Layer
- Accepts job commands, validates contracts, and routes to use cases.

2. Application Use Cases
- Coordinates domain invariants and state transitions through ports.

3. Worker Runtime
- Leases jobs, executes handlers, heartbeats, and writes results.

4. Orchestration Pattern Handlers
- Typed orchestration handlers for sequential, concurrent, handoff, and orchestrator-routed flows.
- Thread-bound execution with explicit `thread_id` support and branch lineage semantics.

5. Grapheme Workflow Handlers
- Grapheme echo, textops, healthcheck, and guarded workflow execution.

6. Locus Memory Handlers
- Recall/write-aware prompt and tool-loop flows.
- Dedicated memory operation job handlers for aggregate/transform/rollup/schema.

7. Recurring Scheduler
- Materializes due recurring definitions into executable jobs.

8. Outbox Publisher
- Publishes committed runtime/domain events safely after persistence.

9. Observability Pipeline
- Emits metrics and traces keyed by correlation and trace IDs.
- Preserves attempt diagnostics with guardrail and orchestration metadata.
- Supports lineage investigation by job, execution, guardrail code, and thread selectors.

10. Control Plane Endpoint Registry
- Maintains outbound endpoint definitions used by delivery routing.
- Supports protocol metadata and enabled/disabled state transitions.
- Persists endpoint records through pluggable store adapters.

11. Delivery Publisher Adapters
- Bridges outbox events to external delivery targets.
- Supports adapter-per-protocol evolution without domain rewrites.
- Starts with HTTP webhook publishing and expands to additional transports.

## Thread and Lineage Model

Stasis treats thread continuity as a first-class concern for orchestration observability.

- `thread_id` is persisted in runtime lineage events.
- Concurrent branches create descendant thread IDs using `root::branch::<branch_id>` semantics.
- Concurrent completions emit explicit merge metadata (`ThreadMergeMetadata`) in diagnostics.
- Lineage investigation supports thread-only selectors with optional ancestry expansion.
- Root thread selectors can expand descendant branch lineage through indexed thread-prefix queries.

## Request and Execution Flow

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant A as API/Command Layer
  participant J as JobStore
  participant W as Worker
  participant L as Locus SDK
  participant O as Outbox

  C->>A: enqueue_job(command, sttp_input_node_id)
  A->>J: insert job(state=enqueued)
  A-->>C: accepted(job_id)

  W->>J: lease due job
  J-->>W: lease granted(job_id, lease_expires_at)
  W->>J: transition leased->running + heartbeat start
  W->>L: resolve STTP context by sttp_input_node_id
  L-->>W: context payload
  W->>W: execute CoR + handler
  W->>L: persist output STTP node
  L-->>W: sttp_output_node_id
  W->>J: transition running->succeeded
  W->>O: append JobSucceeded event
```

## Job Lifecycle

```mermaid
stateDiagram-v2
  [*] --> enqueued
  enqueued --> leased: lease acquired
  leased --> running: worker starts
  running --> succeeded: handler success
  running --> waiting: wait_for parks the attempt
  waiting --> enqueued: job row is Enqueued until the next lease
  running --> failed: handler error
  failed --> enqueued: retry scheduled
  failed --> dead_letter: retries exhausted
  enqueued --> canceled: canceled before lease
  leased --> enqueued: lease timeout recovery
  dead_letter --> enqueued: operator replay
  succeeded --> [*]
  canceled --> [*]
```

`waiting` is not a `JobState`. `wait_for` stores the job as `Enqueued` with a future `scheduled_at` and a `DurableWaitRecord` in `Pending`. The next lease starts the handler from the top. See [Waits and signals](./waits-and-signals.md).

## Chain of Responsibility Boundary

Use CoR for ordered, in-process concerns inside one job execution:
- request validation
- policy and guardrails
- prompt/context enrichment
- result shaping

Use events and jobs for cross-capability orchestration:
- planner to executor handoffs
- asynchronous tool operations
- delayed and recurring workloads
- saga compensation and replay
- cross-plane interactions (Stasis core + Grapheme + Locus)
- external event fanout via outbox publishers

## Distributed Deployment Mode

Stasis supports single-node deployment by default and is evolving toward an optional distributed deployment mode.

Distributed mode direction:

1. Global coordinator cluster for control-plane policies and rollups.
2. Regional or edge orchestration clusters for locality-aware execution.
3. Worker pools with lease-safe job processing across shared durable state.
4. Event fanout from outbox pipelines to protocol endpoints through pluggable publishers.

Operational behavior in distributed mode:

- At-least-once processing semantics remain unchanged.
- Lease ownership and idempotency keys remain the duplicate-prevention boundary.
- Edge clusters can continue local execution and sync upstream when available.

## Reliability and SLO Controls

- Delivery semantics: at-least-once.
- Lease safety: owner token + expiration + heartbeat.
- Duplicate safety: idempotency key + deterministic handlers.
- Failure isolation: retry with backoff and dead-letter queue.
- Recovery: operator replay with full causation chain.
- External delivery safety: outbox publish retries and failed-event status tracking.

## Security and Compliance Considerations

1. Restrict sensitive secrets in job payload metadata.
2. Keep tenant and auth context explicit in command contracts.
3. Preserve immutable audit fields for state transitions.
4. Apply queue-level policy controls for privileged job types.
5. Separate endpoint credentials from endpoint metadata and rotate secrets independently.
6. Restrict control-plane write operations (endpoint registration and routing changes) by role.

## Decision Diagram

```mermaid
flowchart TD
  START([Need new runtime behavior]) --> D1{Single request scope?}
  D1 -- Yes --> D2{Order-sensitive pipeline?}
  D2 -- Yes --> C1[Use local CoR middleware]
  D2 -- No --> C2[Use direct use case call]
  D1 -- No --> D3{Durability required?}
  D3 -- Yes --> C3[Create durable job + event]
  D3 -- No --> C4[Use transient event path]
  C3 --> D4{Periodic schedule?}
  D4 -- Yes --> C5[Model as recurring definition]
  D4 -- No --> C6[Model as one-off job]
```

## Related Documents

- Job runtime design: [Job Runtime Design](./runtime-job-design.md)
- Runtime builder and wiring: [Runtime Builder and Wiring Guide](./runtime-builder.md)
- Extension points and ports: [Extension Points and Port Contracts](./extension-points.md)
- Control plane and endpoint routing: [Control Plane and Endpoint Routing](./control-plane-endpoint-routing.md)
- Database schema: [SurrealDB Schema](./surrealdb-schema.md)
- ADR index: [Architecture Decision Records](./adr.md)
