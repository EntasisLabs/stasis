# Core concepts

## Document Metadata

- Document Type: Quickstart Guide
- Audience: Beginner, Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/domain/runtime/job.rs
  - src/domain/runtime/typed_contract.rs
  - src/application/runtime/store_runtime.rs
  - src/application/runtime/execution_commit.rs
  - docs/adr/ADR-0015-durable-steps.md

A Stasis program has four pieces.

**A job** is a serde struct that implements `StasisJob`. The runtime stores it as a row: queue, type, payload, schedule, and state. `StasisJob::NAME` is that type.

**A consumer** implements `JobConsumer<T>`. The runtime calls `consume` when a worker leases a job of that type. Register it with `register_consumer`, or attach it to a receive endpoint when the runtime is built. A second consumer for the same type is an error.

**A runtime** is a `RuntimeSdk` over an in-memory, SQLite, SurrealDB, or Durable Object store. `RuntimeSdk::in_memory` needs no extra features. The other stores are feature-gated. See [Storage backends](./storage-backends.md).

**A worker** leases due jobs, runs the consumer, and publishes the outbox. `process_once` does one lease. `worker()` loops. See [Workers](./workers.md).

## Lifecycle

`JobState` is `Enqueued`, `Leased`, `Running`, `Succeeded`, `Failed`, `DeadLetter`, or `Canceled`.

There is no `Waiting` variant. `wait_for` ends the attempt and stores the job as `Enqueued` again, with `scheduled_at` in the future, plus a durable wait record in `Pending`. The diagram in [Architecture overview](./architecture-overview.md) draws that pair as `waiting`. The next lease starts the handler from the top.

A retry does the same kind of re-entry. Code above a wait or a retry runs again. A side effect that must not repeat goes in [`ctx.step`](./durable-steps.md).

## What is durable

The job row, the wait, the step result, and an inbound receipt are store rows. The in-memory store keeps them for the process. SQLite, SurrealDB, and Durable Object SQLite keep them across restarts. `enqueue_job(...).send()` returns only after the insert commits. An HTTP or RabbitMQ receive acks only after `admit_inbound` commits the receipt and the job in one transaction.

## What is not in the default build

The default feature set is empty. Prompt jobs, the dashboard, Grapheme, Locus, and HTTP clients are opt-in. [Feature flags](./feature-flags.md) is the table. Calling `.with_ai()` registers the AI handlers that this build compiled in. It does not, by itself, link a provider crate.
