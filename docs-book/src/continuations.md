# Continuations

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/sdk/runtime_sdk.rs
  - src/application/runtime/job_continuation.rs
  - src/application/runtime/job_context.rs

A continuation is a child job inserted when the parent reaches a terminal state. The default trigger is success. `trigger(ContinuationTrigger::Failed)` runs the child when the parent is dead-lettered. `ContinuationTrigger::Canceled` runs it when the parent is canceled.

Register the continuation before the parent finishes. If the parent is already terminal, `send` inserts the child immediately.

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct ChargeCard {
    order_id: String,
}

impl StasisJob for ChargeCard {
    const NAME: &'static str = "charge_card";
    const VERSION: u32 = 1;
    type Output = String;
}

#[derive(Serialize, Deserialize)]
struct SendReceipt {
    order_id: String,
}

impl StasisJob for SendReceipt {
    const NAME: &'static str = "send_receipt";
    const VERSION: u32 = 1;
    type Output = ();
}

struct ChargeHandler;

#[stasis::async_trait]
impl JobConsumer<ChargeCard> for ChargeHandler {
    async fn consume(&self, job: ChargeCard, _ctx: JobContext) -> JobResult<String> {
        Ok(format!("ch-{}", job.order_id))
    }
}

struct ReceiptHandler;

#[stasis::async_trait]
impl JobConsumer<SendReceipt> for ReceiptHandler {
    async fn consume(&self, _job: SendReceipt, ctx: JobContext) -> JobResult<()> {
        let _parent = ctx.parent_output_json().await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let stasis = RuntimeSdk::in_memory().await?;
    stasis.register_consumer(ChargeHandler)?;
    stasis.register_consumer(ReceiptHandler)?;

    let charge = stasis
        .enqueue_job(ChargeCard {
            order_id: "order-7".into(),
        })
        .send()
        .await?;

    stasis
        .continue_with(charge.as_str(), SendReceipt {
            order_id: "order-7".into(),
        })
        .send()
        .await?;

    while stasis.process_once("default", "worker-1").await?.is_some() {}
    Ok(())
}
```

The child can read the parent's output with `ctx.parent_output_json()` and the parent id with `ctx.parent_job_id()`.

Inside a handler, `ctx.continue_with(child).send().await?` registers the next job under the execution grant. `ctx.enqueue(other).send().await?` inserts an independent job. Both are available on `JobContext`.

`queue`, `retry`, `idempotency_key`, and `correlation_id` on the builder override the child's declaration for that one edge.
