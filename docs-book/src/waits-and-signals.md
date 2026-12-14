# Waits and signals

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/runtime/job_context.rs
  - src/domain/runtime/durable_wait.rs
  - src/sdk/runtime_sdk.rs

`ctx.wait_for::<E>()` parks the job until a signal of type `E` arrives. `E` implements `StasisEvent`: a serde type with `NAME` and `VERSION`.

```rust
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct Pay {
    order_id: String,
}

impl StasisJob for Pay {
    const NAME: &'static str = "pay";
    const VERSION: u32 = 1;
    type Output = String;
}

#[derive(Serialize, Deserialize)]
struct Approved {
    by: String,
}

impl StasisEvent for Approved {
    const NAME: &'static str = "pay.approved";
    const VERSION: u32 = 1;
}

struct PayHandler {
    runs: Arc<AtomicUsize>,
}

#[stasis::async_trait]
impl JobConsumer<Pay> for PayHandler {
    async fn consume(&self, job: Pay, ctx: JobContext) -> JobResult<String> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let approval = ctx
            .wait_for::<Approved>()
            .correlated_by(&job.order_id)
            .timeout(std::time::Duration::from_secs(3600))
            .await?;
        Ok(approval.by)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let runs = Arc::new(AtomicUsize::new(0));
    let stasis = RuntimeSdk::in_memory().await?;
    stasis.register_consumer(PayHandler { runs: runs.clone() })?;

    let id = stasis
        .enqueue_job(Pay {
            order_id: "order-7".into(),
        })
        .send()
        .await?;

    // A signal can arrive before the handler parks. The first poll consumes it.
    stasis
        .signal("order-7", Approved { by: "ap".into() })
        .await?;

    let finished = stasis.process_once("default", "worker").await?;
    assert_eq!(finished.as_deref(), Some(id.as_str()));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    Ok(())
}
```

`correlated_by` defaults to the job id when you omit it. `signal` is idempotent for the same type, correlation key, and payload.

## When the signal is not there yet

The first `wait_for` that does not find a signal returns a deferred outcome. The job row goes back to `Enqueued` with `scheduled_at` about five seconds out (or sooner, if the timeout deadline is closer). A `DurableWaitRecord` stays `Pending`. The worker leases the job again and starts `consume` from the top.

That re-entry is why a charge above the wait must be a [step](./durable-steps.md). The wait record is not a `JobState`. The lifecycle diagram names the pair `waiting`.

A timeout becomes `JobConsumeError::Timeout`, which dead-letters the job. Cancel becomes `JobConsumeError::Cancelled`.

`RuntimeSdk::signal` publishes into the same store the worker reads. RabbitMQ and HTTP receive are a different path: they admit a new job, they do not complete a wait. See [Receiving messages](./receiving-messages.md).
