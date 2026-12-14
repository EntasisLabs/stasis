# Execution model

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Evolving
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/runtime/job_context.rs
  - src/domain/runtime/step.rs
  - src/application/runtime/store_runtime.rs
  - docs/adr/ADR-0015-durable-steps.md

## A step in a handler

`step.key()` is the provider idempotency key for this run. The [durable steps](./durable-steps.md) page shows a retry that does not call the closure twice. The shape of the call is:

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct Charge {
    cents: u64,
}

impl StasisJob for Charge {
    const NAME: &'static str = "charge";
    const VERSION: u32 = 1;
    type Output = String;
}

struct ChargeHandler;

#[stasis::async_trait]
impl JobConsumer<Charge> for ChargeHandler {
    async fn consume(&self, job: Charge, ctx: JobContext) -> JobResult<String> {
        let cents = job.cents;
        ctx.step("charge", move |step| async move {
            let key = step.key().to_string();
            Ok(format!("{key}:{cents}"))
        })
        .await
    }
}

fn main() {}
```

## What a handler re-runs

Stasis leases a job and calls the handler. `wait_for` parks the job and releases the worker. The next entry, whether the signal arrived, the lease was recovered, or the handler returned a retryable error, starts the function from the top. There is no stored program counter.

Anything that ran before the park runs again. A charge, a mail send, or a ticket create in that prefix runs again too.

## What a step stores

`ctx.step(name, closure).await?` is the memoized unit.

On the first successful completion Stasis serializes the value and commits it under `(job id, generation, name)`. The generation starts at 0. The attempt number is not part of the key: a retry must see the stored result, and the attempt number changes on every retry. The next entry of that name returns the stored value and does not call the closure.

A second use of the same name in one attempt is a fatal error. Names are the identity. Reordering calls does not invalidate a stored result. Changing the closure body does not re-run a step that already completed. A new name runs as a new step.

A closure that returns an error stores nothing. The job's retry policy is the only retry policy. There is no per-step backoff.

Results larger than 256 KiB fail the job and are not stored. The closure has already run, so the provider key below is what keeps the side effect from doubling when the job is replayed after the handler is fixed to return a smaller value.

## The commit, and the window it does not close

The result commit is its own store transaction. It happens after the closure returns and before `step` resolves. It is not the same transaction as the job moving to waiting, enqueued, succeeded, or dead-letter.

That leaves one crash window. The provider can accept the call, and the process can die before the result row commits. The next entry does not find a row, so it runs the closure again.

`step.key()` is stable across that re-run. It is `stasis-step:{job id length}:{job id}:{generation}:{name}`. Pass it to the provider as the idempotency key. `ctx.step_key(name).await?` is the same string, readable before the closure runs. The provider then returns the original charge instead of creating another one.

Stasis cannot close this window by itself. The external call is not inside the store transaction.

## Intake dedup and side effects

`enqueue_job(...).idempotency_key(...)` and inbound accept dedupe the job row. A second delivery returns the original id and does not insert another job. That key is not consulted when the handler calls a provider. Use a step for the call, and the step key for the provider.

## Replay and cleanup

`replay_dead_letter` puts a dead-lettered job back to `Enqueued` and keeps completed steps. The next run returns those results.

`replay_dead_letter_resetting_steps` does the same transition and, in the same commit, deletes the step rows and increments the generation. The closures run again. The provider key changes. Stasis does not void the earlier provider charge.

Succeeded and canceled jobs delete their step rows after the terminal transition. Deleting the job, or pruning it, deletes them too. Dead-letter keeps them until replay-with-reset, delete, or prune.

## Compared with Temporal

Temporal records a workflow history and replays the workflow code against that log. An activity's result is substituted when the replay reaches the recorded command, in order. A code change that inserts a command in the middle fails the replay.

Stasis does not keep that log. The handler runs from the top every time. A step substitutes by name, not by position. A new name runs. A completed name returns what it stored, even if the closure around it has moved. Restate's `ctx.run` is the closer analogy: a named unit whose result is journaled. Stasis journals only the result row, not the surrounding statements, and the handler is ordinary Rust rather than a replayed fiber.
