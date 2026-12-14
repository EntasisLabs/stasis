# ADR-0015 Durable Steps

## Document Metadata

- Document Type: Architecture Standard
- Audience: Engineer, Architect
- Stability: Evolving
- Last Verified: 2026-12-13
- Verified Against:
  - src/domain/runtime/step.rs
  - src/application/runtime/job_context.rs
  - src/ports/outbound/runtime/job_store.rs
  - src/application/runtime/in_memory_runtime.rs
  - src/infrastructure/sqlite/schema.rs
  - src/infrastructure/runtime/surreal_job_store.rs
  - stasis-sim/src/model.rs
  - docs-book/src/execution-model.md

## Status

Accepted

## Date

2026-12-13

## Context

`wait_for` parks a job and the next entry runs the handler from the top. The README told callers to keep the prefix idempotent. A charge placed before the wait is not idempotent, and the enqueue idempotency key only dedupes intake. The marketing line "charge, wait for a yes, ship" was ahead of the execution model.

Temporal closes this with an event history and recorded activity results. Restate closes it with `ctx.run`. Stasis needs its own primitive that fits leases, retries, dead-letter replay, and the four stores (in-memory, SQLite, SurrealDB 4.1, Durable Object SQLite) without a second orchestration engine. Store futures stay `?Send` on wasm32.

## Decision

### 1) A step is a named memoized result

`ctx.step(name, |step| async move { ... }).await?` runs the closure at most once per `(job id, generation, name)` for a successful result. The stored JSON is returned on later entry and the closure is not called.

The attempt number is not part of the key. Attempts increment on retry, and a retry must not repeat a charge that already committed. The generation starts at 0 and changes only when dead-letter replay asks for a reset.

The same name twice in one attempt is a fatal error. Stasis does not suffix names and does not reject a reordering. The name is the identity. A completed step is not re-executed when its closure changes.

### 2) The result is its own commit

The row is written when the closure returns, under the execution grant, in its own store transaction. It is not atomic with the later job transition (defer, retry, success, dead-letter).

The remaining window is the external call itself: the provider can accept, and the process can die before the row commits. The step then runs again. `StepKey::key` (and `ctx.step_key(name)`) is stable across that re-run so the caller can hand it to the provider.

A failed closure stores nothing. The job retry policy applies. There is no per-step retry policy.

Results above 256 KiB are a fatal handler error and are not stored.

### 3) Replay keeps steps unless asked not to

`replay_dead_letter` keeps the rows. `replay_dead_letter_resetting_steps` deletes them and increments the generation in the same transition as the move back to `Enqueued`, so a crash cannot leave a runnable job against a half-reset log. The provider key changes. Stasis does not void the earlier charge.

Succeeded and canceled jobs drop step rows. Delete and terminal prune drop them too. Dead-letter keeps them.

### 4) Stores

In-memory state holds the rows. SQLite and the Durable Object executor persist them through migration v6 (`runtime_step`, `runtime_step_scope`) and the row engine, so the transition stays the in-memory one inside one SQL transaction. Version 5 is the poison table from ADR-0014. SurrealDB uses schemaless `job_step` and `job_step_scope`. Surreal stays on 4.1.0.

## Alternatives considered

1. Positional journal, Temporal-style. Rejected for this slice. It detects reorder nondeterminism and rejects inserted commands. It also requires recording every command, not only side effects, and a replay driver that is not "run the handler from the top." Name memoization matches the existing re-entry model and still stops the double charge. Order checking can be added later without changing the key.
2. Bundle the step row into the job's next state transition. Rejected. The window would then include everything between the provider call and the wait or the success, which is the bug.
3. Key the row by attempt. Rejected. A retry would run the charge again.
4. Per-step retry policy. Rejected for this slice. A failed step is a failed attempt. Callers who need activity-level backoff can ask for it as a follow-on.
5. Auto-suffix duplicate names. Rejected. The suffix would depend on how many times the name had already been used, which makes the provider key change when a prior call is skipped.

## Consequences

### Positive

1. A charge inside a step survives `wait_for`, retry, and process restart.
2. The provider key gives the caller a way to close the crash window Stasis cannot close alone.
3. Dead-letter replay does not repeat a stored side effect unless the operator resets steps.

### Tradeoffs

1. A changed closure for a completed name does not run. Operators who need the new body reset steps or use a new name.
2. Reorder is not detected. Two names that swap still return their own results.
3. The provider must honor the idempotency key. Stasis cannot see a charge that committed only at the provider.
4. Surreal's step reset and the in-memory/SQLite reset both bump the generation with the replay. Success cleanup on Surreal is a follow-up statement after the job commit; a crash there can leave an orphan row on a job that will not run again. SQLite deletes those rows with the job delete and with prune.

## Non-goals

1. No workflow-history replay and no command log of ordinary Rust between steps.
2. No change to enqueue idempotency or to receive/ingress.
3. No per-step retry, timeout, or heartbeat policy.
