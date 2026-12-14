# Defining jobs

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/domain/runtime/typed_contract.rs
  - src/application/runtime/typed_job.rs
  - src/application/runtime/job_context.rs

A job type is a serde struct, a name, a version, and an output type.

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct ChargeCard {
    order_id: String,
    cents: u64,
}

impl StasisJob for ChargeCard {
    const NAME: &'static str = "charge_card";
    const VERSION: u32 = 1;
    type Output = String;

    fn declaration() -> JobDeclaration {
        JobDeclaration::default()
            .queue("payments")
            .retry(RetryPolicy {
                max_attempts: 5,
                backoff: BackoffPolicy {
                    base_delay_seconds: 10,
                    max_delay_seconds: 600,
                },
            })
    }
}

struct ChargeHandler;

#[stasis::async_trait]
impl JobConsumer<ChargeCard> for ChargeHandler {
    async fn consume(&self, job: ChargeCard, _ctx: JobContext) -> JobResult<String> {
        if job.cents == 0 {
            return Err(JobConsumeError::Fatal("nothing to charge".into()));
        }
        Err(JobConsumeError::retry_after(
            std::time::Duration::from_secs(15),
            "gateway busy",
        ))
    }
}

fn main() {}
```

`declaration` is the default queue, priority, retry policy, and placement. `enqueue_job` can override them for one send. A receive endpoint's name replaces the queue for messages that endpoint admits. In-process `enqueue_job` still uses the declaration.

## Outcomes

`Ok(value)` succeeds the job. The value is serde-encoded into the attempt diagnostics.

`JobConsumeError::retry` schedules another attempt with the job's backoff. `retry_after` sets the delay and still counts the attempt. `Fatal` dead-letters immediately. `?` on `anyhow::Error` retries, because `From<anyhow::Error>` is implemented. `From<StasisError>` maps to a port failure, which also retries.

When `attempts` reaches `max_attempts`, the job is `DeadLetter`. `replay_dead_letter` puts it back on the queue and keeps step rows. `replay_dead_letter_resetting_steps` drops those rows and bumps the step generation. See [Durable steps](./durable-steps.md) and [Retention and replay](./retention-replay.md).

## Registration

`RuntimeSdk::register_consumer` installs the handler after `build`. `StasisRuntimeBuilder::consumer` and `receive_endpoint` install it at build. Registering the same `StasisJob::NAME` twice returns an error, including a second `register_consumer` after build.

`ctx.service::<T>()` returns `Arc<T>` for a value passed to `with_service`. A missing service fails the job as fatal. `requires::<T>()` on the endpoint makes `build` fail first, listing every missing type. See [Receiving messages](./receiving-messages.md).
