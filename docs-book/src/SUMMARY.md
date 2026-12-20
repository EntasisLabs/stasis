# Summary

- [Introduction](./introduction.md)
- [Quickstart](./getting-started.md)
- [Core concepts](./core-concepts.md)

# Guides

- [Defining jobs](./defining-jobs.md)
  - [Typed job identity and handles](./typed-job-identity.md)
  - [Job contracts and discovery](./job-contracts.md)
- [Composable tools and JobTool](./composable-tools.md)
- [Scheduling](./scheduling.md)
  - [Recurring jobs](./recurring-jobs.md)
- [Continuations](./continuations.md)
- [Waits and signals](./waits-and-signals.md)
- [Durable steps](./durable-steps.md)
  - [Execution model](./execution-model.md)
- [Receiving messages](./receiving-messages.md)
- [Workers](./workers.md)
- [Storage backends](./storage-backends.md)
  - [SQLite schema](./sqlite-schema.md)
  - [SurrealDB schema](./surrealdb-schema.md)
  - [Workers Durable Object SQLite](./workers-durable-sqlite.md)
- [Testing with stasis-sim](./testing-with-stasis-sim.md)
- [Upgrading from 0.18.x](./upgrading-0.19.md)
- [Runtime builder](./runtime-builder.md)
- [Job runtime design](./runtime-job-design.md)
- [Architecture overview](./architecture-overview.md)

# Operations

- [Dashboard](./dashboard-operations-guide.md)
  - [Dashboard concept](./command-center-dashboard.md)
- [Deployment](./deployment.md)
  - [Environment configuration](./environment-configuration.md)
- [Retention and replay](./retention-replay.md)
- [Observability](./observability.md)
  - [Lineage](./lineage-observability.md)
  - [OpenTelemetry](./opentelemetry.md)
- [Clusters](./clusters.md)
  - [Outbound endpoint routing](./control-plane-endpoint-routing.md)
- [`stasisd`](./stasisd.md)
  - [`stasisd` operator runbook](./stasisd-runbook.md)

# Integrations

- [AI jobs](./llm-providers.md)
  - [Orchestration patterns](./orchestration-patterns.md)
  - [Chat middleware](./chat-middleware.md)
  - [Tool macro](./stasis-tool-macro.md)
  - [Agent coordination](./agent-coordination.md)
  - [Agent platform contracts](./agent-platform-contracts.md)
- [Grapheme workflows](./grapheme-workflow-handlers.md)
- [Locus memory](./memory-operations.md)
  - [Identity memory](./identity-memory-layer.md)
- [WebAssembly](./cookbook/embed-stasis-browser-host.md)
- [Extension points](./extension-points.md)

# Cookbook

- [Cookbook overview](./cookbook.md)
- [Platform builder: external participants](./cookbook/platform-builder-external-participant.md)
- [Production agentic workflows](./cookbook/production-agentic-workflows.md)
- [Runtime and dashboard bootstrap](./cookbook/runtime-dashboard-bootstrap.md)
- [Workflow builder starting object](./cookbook/workflow-builder-starting-object.md)
- [Identity memory change control](./cookbook/identity-memory-change-control.md)
- [Memory maintenance and rollups](./cookbook/memory-maintenance-rollups.md)

# Reference

- [API reference](./api-reference.md)
- [Feature flags](./feature-flags.md)
- [Changelog](./changelog.md)
- [Architecture decision records](./adr.md)
