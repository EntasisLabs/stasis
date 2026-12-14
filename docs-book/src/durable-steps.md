# Durable steps

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/runtime/job_context.rs
  - src/domain/runtime/step.rs
  - docs/adr/ADR-0015-durable-steps.md
  - docs-book/src/execution-model.md

`ctx.step(name, closure)` runs the closure at most once for a successful result. The key is the job id, a generation, and the name. The attempt number is not part of the key, so a retry sees the stored value.

The program below charges once, asks for a retry, and charges zero times on the second entry.

```rust
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct Invoice {
    cents: u64,
}

impl StasisJob for Invoice {
    const NAME: &'static str = "invoice";
    const VERSION: u32 = 1;
    type Output = u32;
}

struct InvoiceHandler {
    entries: Arc<AtomicUsize>,
    charges: Arc<AtomicUsize>,
}

#[stasis::async_trait]
impl JobConsumer<Invoice> for InvoiceHandler {
    async fn consume(&self, _job: Invoice, ctx: JobContext) -> JobResult<u32> {
        let entry = self.entries.fetch_add(1, Ordering::SeqCst);
        let charges = self.charges.clone();
        let n = ctx
            .step("charge", move |_step| {
                let charges = charges.clone();
                async move {
                    charges.fetch_add(1, Ordering::SeqCst);
                    Ok(1u32)
                }
            })
            .await?;
        if entry == 0 {
            return Err(JobConsumeError::retry_after(Duration::ZERO, "again"));
        }
        Ok(n)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let entries = Arc::new(AtomicUsize::new(0));
    let charges = Arc::new(AtomicUsize::new(0));
    let stasis = RuntimeSdk::in_memory().await?;
    stasis.register_consumer(InvoiceHandler {
        entries: entries.clone(),
        charges: charges.clone(),
    })?;
    stasis.enqueue_job(Invoice { cents: 4200 }).send().await?;
    assert!(stasis.process_once("default", "worker").await?.is_some());
    assert!(stasis.process_once("default", "worker").await?.is_some());
    assert_eq!(entries.load(Ordering::SeqCst), 2);
    assert_eq!(charges.load(Ordering::SeqCst), 1);
    Ok(())
}
```

## Rules

The result is its own commit, after the closure returns and before `step` resolves. It is not in the same transaction as the later success, retry, or wait. If the process dies after the provider accepts and before that commit, the next entry runs the closure again.

`step.key()` is stable across that re-run. It looks like `stasis-step:{job id length}:{job id}:{generation}:{name}`. Pass it to the provider. `ctx.step_key(name)` is the same string, readable before the closure runs.

A second use of the same name in one attempt is fatal. Names are the identity. Reordering calls does not invalidate a stored result. Changing the closure does not re-run a step that already completed. A new name is a new step.

A closure that returns an error stores nothing. The job's retry policy applies. There is no per-step backoff. Results larger than 256 KiB fail the job and are not stored.

`replay_dead_letter` keeps the rows. `replay_dead_letter_resetting_steps` deletes them and increments the generation in the same transition as the move back to `Enqueued`. Succeeded and canceled jobs drop step rows. Dead-letter keeps them.

The comparison with Temporal and Restate, and the crash window, are in [Execution model](./execution-model.md).
