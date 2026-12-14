# Workers

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/sdk/worker.rs
  - src/sdk/runtime_sdk.rs

`process_once(queue, worker_id)` leases one due job, runs it, and returns the job id. It is the right call for tests and for the quickstart loop.

`worker()` repeats that work until `WorkerHandle::shutdown`:

1. Recover stale leases.
2. Materialize due cron schedules.
3. Lease one job on each configured queue.
4. Publish pending outbox events.
5. Sleep `idle_backoff` when nothing was runnable (default one second).

```rust
use stasis::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let stasis = RuntimeSdk::in_memory().await?;
    let worker = stasis
        .worker()
        .queues(["default", "payments"])
        .concurrency(4)
        .worker_id("api");
    let handle = worker.handle();
    handle.shutdown();
    worker.run().await?;
    Ok(())
}
```

`concurrency` is how many loops lease at once. `0` is treated as one. Worker ids are `{prefix}-0`, `{prefix}-1`, and so on. The default prefix is `stasis-worker`.

Native builds spawn one task per worker. `wasm32` keeps every worker on the calling task, because store futures there are not `Send`.

`run` returns when shutdown is set. The in-flight `process_once` finishes first. Call `handle.shutdown()` from another task. The snippet above shuts down before `run`, so it returns immediately.

Due times come from the runtime clock. The idle wait is a sleep of the configured `Duration`. It does not read a wall clock.
