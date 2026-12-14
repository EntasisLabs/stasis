# Architecture Decision Records

## Document Metadata

- Document Type: Architecture Standard
- Audience: Engineer, Security, Architect
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - docs/adr/README.md
  - docs/adr/ADR-0007-agent-platform-runtime-contracts.md
  - docs/adr/ADR-0008-stasisd-declarative-engine.md
  - docs/adr/ADR-0009-wasm-target-profile.md
  - docs/adr/ADR-0010-federated-job-contract.md
  - docs/adr/ADR-0011-typed-job-framework.md
  - docs/adr/ADR-0012-inbound-job-triggers.md
  - docs/adr/ADR-0013-receive-endpoints.md
  - docs/adr/ADR-0014-http-receive-and-poison.md
  - docs/adr/ADR-0015-durable-steps.md
  - docs/design/agent-platform-runtime-contracts-plan.md
  - docs/design/stasisd-declarative-engine-plan.md
  - docs/design/wasm-target-phase-plan.md
  - docs/design/federated-job-contract.md
  - docs/design/typed-job-framework.md
  - docs/design/inbound-job-triggers.md
  - docs-book/src/adr.md

## Purpose

Track major architectural decisions with rationale, alternatives, and consequences.

## ADR Index

| ADR | Title | Status | Date |
| --- | --- | --- | --- |
| ADR-0001 | Durable Job Runtime on SurrealDB | Accepted | 2026-05-07 |
| ADR-0002 | Event-Driven Orchestration with Local CoR | Accepted | 2026-05-07 |
| ADR-0003 | STTP Reference-Only Job Context Contract | Accepted | 2026-05-07 |
| ADR-0004 | Recurring Jobs via Materialized Schedule Definitions | Accepted | 2026-05-07 |
| ADR-0005 | Agentic Workflow Skill Graph Contract | Accepted | 2026-05-25 |
| ADR-0006 | OpenTelemetry First-Class Observability | Accepted | 2026-06-04 |
| ADR-0007 | Agent Platform Runtime Contracts | Accepted | 2026-07-22 |
| ADR-0008 | `stasisd` Declarative Engine | Accepted | 2026-07-22 |
| ADR-0009 | WASM Target Profile | Accepted | 2026-08-24 |
| ADR-0010 | Runtime-Neutral Federated Job Contract | Accepted | 2026-08-28 |
| ADR-0011 | Typed Job Framework | Accepted | 2026-09-22 |
| ADR-0012 | Inbound Job Triggers | Accepted | 2026-09-22 |
| ADR-0013 | Receive Endpoints and a Durable Inbox | Accepted | 2026-12-13 |
| ADR-0014 | HTTP Receive, Poison Records, and Service Checks | Accepted | 2026-12-14 |
| ADR-0015 | Durable Steps | Accepted | 2026-12-14 |

## Decision Dependency Diagram

```mermaid
flowchart TD
  A1[ADR-0001 Durable Job Runtime] --> A2[ADR-0002 Event-Driven Orchestration]
  A1 --> A3[ADR-0003 STTP Reference Contract]
  A1 --> A4[ADR-0004 Recurring Definitions]
  A2 --> A5[ADR-0005 Agentic Workflow Skill Graph Contract]
  A4 --> A5
  A3 --> A2
  A4 --> A2
  A1 --> A6[ADR-0006 OpenTelemetry Observability]
  A2 --> A6
  A1 --> A7[ADR-0007 Agent Platform Runtime Contracts]
  A2 --> A7
  A3 --> A7
  A4 --> A8[ADR-0008 stasisd Declarative Engine]
  A7 --> A8
  A1 --> A9[ADR-0009 WASM Target Profile]
  A2 --> A9
  A7 --> A9
  A1 --> A10[ADR-0010 Federated Job Contract]
  A3 --> A10
  A7 --> A10
  A1 --> A11[ADR-0011 Typed Job Framework]
  A10 --> A11
  A1 --> A12[ADR-0012 Inbound Job Triggers]
  A7 --> A12
  A11 --> A12
  A12 --> A13[ADR-0013 Receive Endpoints]
  A13 --> A14[ADR-0014 HTTP Receive and Poison]
  A11 --> A15[ADR-0015 Durable Steps]
  A1 --> A15
```

## ADR-0015 Durable Steps

- Status: Accepted
- Context: `wait_for` re-runs the handler from the top. An enqueue idempotency key dedupes intake and does not protect a charge before the wait.
- Decision: `ctx.step(name, closure)` stores the first successful result under job id, generation, and name, and returns it on later entry without running the closure. The result is its own commit. `step.key()` is the stable provider idempotency key for the crash between the external call and that commit. Failed steps store nothing. Dead-letter replay keeps the rows unless `replay_dead_letter_resetting_steps` bumps the generation.
- Consequences:
  - Positive: a charge inside a step survives a wait, a retry, and a process restart. The provider key closes the remaining crash window.
  - Tradeoff: completed steps are memoized by name, not by position. A changed closure does not re-run. This is not Temporal's ordered history.
- Full ADR: [ADR-0015-durable-steps.md](ADR-0015-durable-steps.md)

## ADR-0014 HTTP Receive, Poison Records, and Service Checks

- Status: Accepted
- Context: HTTP receive was a reserved source. Poison lived only at the broker. A missing service failed the job at runtime.
- Decision: `http_router` is the HTTP receiver. `serve_inbox` binds it when `listen` is set. `202` follows the inbox commit. Poison rows are durable, capped, and listed from the SDK and `GET /inspect/poison`. `requires::<T>()` fails `build` with every missing service.
- Consequences:
  - Positive: a webhook is durable before the client is told it was accepted, and poison is visible without the broker.
  - Tradeoff: the HTTP idempotency key is the header. `401`/`400`/`413` are poison. `429` and `503` are not. Kafka stays reserved.
- Full ADR: [ADR-0014-http-receive-and-poison.md](ADR-0014-http-receive-and-poison.md)

## ADR-0013 Receive Endpoints and a Durable Inbox

- Status: Accepted
- Context: Inbound admit wrote the receipt and the job as two commits, so a crash between them could drop a message. Consumers were registered after build and a duplicate job type was overwritten. Handlers had no service lookup.
- Decision: `admit_inbound` commits the receipt and the job in one store transaction. Consumers are registered on `StasisRuntimeBuilder` with `receive_endpoint` or `consumer().from(...)`. `ctx.service::<T>()` reads the builder's type map. In-memory and RabbitMQ listeners ack only after that commit.
- Consequences:
  - Positive: a crash or a concurrent delivery cannot lose the job or insert it twice. Registration matches the MassTransit shape closely enough to extend later.
  - Tradeoff: a source admits one message type. Kafka stays reserved. HTTP receive is ADR-0014.
- Full ADR: [ADR-0013-receive-endpoints.md](ADR-0013-receive-endpoints.md)

## ADR-0012 Inbound Job Triggers

- Status: Accepted. ADR-0013 supersedes the listener non-goal for in-memory and RabbitMQ, and the two-step admit.
- Context: Outbound webhook, TCP, Kafka, and RabbitMQ publishers push lifecycle events. Agent ingress only completes a parked turn. External sources still cannot start a job through one contract.
- Decision: `accept_inbound_json` / `accept_inbound_job` enqueue from one canonical document. The listener supplies `InboundProtocol` (`HttpWebhook`, `Tcp`, `Kafka`, `RabbitMq`, `InMemory`) and the kernel dedupes on `idempotency_key`.
- Consequences:
  - Positive: webhook, TCP, Kafka, and queue deliveries share enqueue and idempotency.
  - Tradeoff: HTTP, Kafka, and TCP listeners stay outside the kernel. Receipt and job now commit together (ADR-0013).
- Plan: [design/inbound-job-triggers.md](../design/inbound-job-triggers.md)
- Full ADR: [ADR-0012-inbound-job-triggers.md](ADR-0012-inbound-job-triggers.md)

## ADR-0011 Typed Job Framework

- Status: Accepted
- Context: The durable kernel and 0.9.0 typed payloads still make callers repeat queue/retry on every enqueue, and they have no Hangfire-style continuation. A job should be declared once and run by the framework.
- Decision: `StasisJob::declaration` supplies queue, priority, retry, and placement. `continue_with` stores a durable parent→child edge and inserts the child only when the parent succeeds, fails, is canceled, or hits any terminal state.
- Consequences:
  - Positive: declaration defaults and durable continuations sit on the existing lease/retry/outbox kernel.
  - Tradeoff: in-job enqueue follows the child declaration, not the parent queue. Typed cron, batches, and concurrency caps stay follow-on work.
- Plan: [design/typed-job-framework.md](../design/typed-job-framework.md)
- Full ADR: [ADR-0011-typed-job-framework.md](ADR-0011-typed-job-framework.md)

## ADR-0010 Runtime-Neutral Federated Job Contract

- Status: Accepted
- Context: Multi-runtime deployments need optional (non-STTP-mandatory) provenance, signed remote job envelopes, placement-aware leasing, fenced ownership handoff, content-addressed blobs, and cross-runtime signals/results without a shared database.
- Decision: Adopt a federated job contract with `ProvenanceRef`, `RemoteJobEnvelope`, placement constraints on lease, `OwnershipHandoffStore`, `BlobTransferPort`, and `FederatedDeliveryPort`/`FederatedIngressPort`.
- Consequences:
  - Positive: STTP becomes an adapter; runtimes can federate safely; placement/fencing harden execution.
  - Tradeoff: Surreal keeps STTP compat columns; workers must declare capabilities for constrained work.
- Plan: [design/federated-job-contract.md](../design/federated-job-contract.md)
- Full ADR: [ADR-0010-federated-job-contract.md](ADR-0010-federated-job-contract.md)

## ADR-0009 WASM Target Profile

- Status: Accepted
- Context: Locus 0.5 and Grapheme 0.7 can target WASM, but `stasis-rs` was a native-only crate graph (Axum, SurrealKV, genai, `rt-multi-thread`) with no `wasm32` cfg or CI gate.
- Decision: Compile the Stasis *kernel* to `wasm32-unknown-unknown` behind `--no-default-features`; keep `stasisd`, dashboard, SurrealKV, and native transports on a `native` default feature bundle.
- Consequences:
  - Positive: browser/edge hosts can embed the same job/memory/tool contracts; Locus WASM work becomes consumable.
  - Tradeoff: optional-dependency and cfg churn; Grapheme host and dashboard stay native-first.
- Plan: [design/wasm-target-phase-plan.md](../design/wasm-target-phase-plan.md)
- Full ADR: [ADR-0009-wasm-target-profile.md](ADR-0009-wasm-target-profile.md)

## ADR-0008 `stasisd` Declarative Engine

- Status: Accepted
- Context: Operators need a small deployable that turns YAML/TOML desired state into live agent schedules — the nginx of AI orchestration — without reinventing recurring registration in every app.
- Decision: Ship `stasisd` as a thin reconcile+tick engine on top of the Stasis runtime: watch config files, map them to managed `RecurringDefinition`s, and apply drain/cancel/orphan policies on remove.
- Consequences:
  - Positive: GitOps-friendly schedules; clear kernel vs deployable split; reuses existing materialization/leases.
  - Tradeoff: versioned config schema, provenance ownership, and explicit delete/drain semantics required.
- Plan: [design/stasisd-declarative-engine-plan.md](../design/stasisd-declarative-engine-plan.md)
- Full ADR: [ADR-0008-stasisd-declarative-engine.md](ADR-0008-stasisd-declarative-engine.md)
- Epic: [design/agent-platform-and-stasisd-epic.md](../design/agent-platform-and-stasisd-epic.md)

## ADR-0007 Agent Platform Runtime Contracts

- Status: Accepted
- Context: Stasis should be the durable work runtime for agent platforms (MassTransit/Hangfire role), not a vendor integration hub for IDE/CLI agents.
- Decision: Ship three vendor-neutral contracts — Comms (bidirectional durable messaging), Translation (canonical envelope codecs), and MCP tool bridge (injectable provider/exporter around `StasisTool`) — with gateways implemented outside core.
- Consequences:
  - Positive: platform builders can inject gateways via DI; core stays product-agnostic; durability/leases/outbox remain the coordination backbone.
  - Tradeoff: requires frozen canonical envelope versioning, ingress/waitable-turn state, and MCP recursion guards.
- Plan: [design/agent-platform-runtime-contracts-plan.md](../design/agent-platform-runtime-contracts-plan.md)
- Full ADR: [ADR-0007-agent-platform-runtime-contracts.md](ADR-0007-agent-platform-runtime-contracts.md)
- Epic: [design/agent-platform-and-stasisd-epic.md](../design/agent-platform-and-stasisd-epic.md)

## ADR-0006 OpenTelemetry First-Class Observability

- Status: Accepted
- Context: Runtime metrics default to noop; no OTLP traces; operators need one complete observability path.
- Decision: Ship OpenTelemetry (metrics + traces + W3C propagation) in a single 0.3.0 release behind optional `otel` feature; freeze contract in opentelemetry-integration-rfc-plan.md.
- Consequences:
  - Positive: OTLP export, linked traces across jobs/LLM/memory/outbox, stable instrument names.
  - Tradeoff: concentrated instrumentation work; contract maintenance obligation.
- Plan: [design/opentelemetry-integration-rfc-plan.md](../design/opentelemetry-integration-rfc-plan.md)

## ADR-0001 Durable Job Runtime on SurrealDB

- Status: Accepted
- Context: Need durable orchestration semantics with lease and retry support.
- Decision: Use SurrealDB as primary runtime backing store.
- Consequences:
  - Positive: durable, queryable runtime state.
  - Tradeoff: careful index and lease query tuning required.

## ADR-0002 Event-Driven Orchestration with Local CoR

- Status: Accepted
- Context: Need composable cross-capability execution while preserving deterministic local processing.
- Decision: Use events/jobs across capabilities and CoR within a single execution path.
- Consequences:
  - Positive: clean boundaries and flexible orchestration.
  - Tradeoff: eventual consistency and idempotency discipline required.

## ADR-0003 STTP Reference-Only Job Context Contract

- Status: Accepted
- Context: Large payloads in job rows reduce performance and complicate lifecycle management.
- Decision: Store only STTP references and artifact handles in job metadata.
- Consequences:
  - Positive: small hot rows and better queue scan performance.
  - Tradeoff: additional fetch step during execution.

## ADR-0004 Recurring Jobs via Materialized Schedule Definitions

- Status: Accepted
- Context: Need periodic automation (for example web scraping) with distributed safety.
- Decision: Scheduler materializes recurring definitions into standard jobs under lease.
- Consequences:
  - Positive: unified runtime semantics for one-off and recurring jobs.
  - Tradeoff: scheduler lock and drift monitoring required.

## ADR-0005 Agentic Workflow Skill Graph Contract

- Status: Accepted
- Context: Workflow builder semantics drifted between visual placeholders and source-first implementation details.
- Decision: Define workflow as a versioned AI skill graph where nodes are Grapheme function steps and edges are piped function contracts; compile graph to Grapheme source and execute via trigger-bound jobs referencing immutable workflow revisions.
- Consequences:
  - Positive: deterministic graph->source->runtime parity and clearer product semantics.
  - Tradeoff: requires graph schema/versioning, compiler determinism, and round-trip policy for advanced source edits.
