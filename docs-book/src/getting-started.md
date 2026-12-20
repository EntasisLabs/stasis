# Quickstart

## Document Metadata

- Document Type: Quickstart Guide
- Audience: Beginner, Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/sdk/runtime_sdk.rs
  - src/sdk/worker.rs
  - src/domain/runtime/typed_contract.rs
  - src/application/runtime/typed_job.rs
  - README.md

## Purpose

Define a job, enqueue it, and run it on the in-memory kernel. The program below compiles with the default features, which are empty.

`RuntimeSdk` is the runtime handle. `StasisRuntime` is a type alias of the same type.

## Install

```toml
[dependencies]
stasis-rs = "0.19"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The package name is `stasis-rs`. The library name is `stasis`. `#[stasis::async_trait]` comes from this crate.

`cargo add stasis-rs` builds the in-memory kernel: jobs, queues, retries, waits, steps, and receive endpoints. SQLite, SurrealDB, the dashboard, Grapheme, Locus, and HTTP are the `full` feature (see [Feature flags](./feature-flags.md)).

## A job that runs

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct SendWelcomeEmail {
    user_id: u64,
}

impl StasisJob for SendWelcomeEmail {
    const NAME: &'static str = "send_welcome_email";
    const VERSION: u32 = 1;
    type Output = ();
}

struct SendWelcomeEmailHandler;

#[stasis::async_trait]
impl JobConsumer<SendWelcomeEmail> for SendWelcomeEmailHandler {
    async fn consume(&self, job: SendWelcomeEmail, _ctx: JobContext) -> JobResult<()> {
        println!("sending welcome email to user {}", job.user_id);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let stasis = RuntimeSdk::in_memory().await?;
    stasis.register_consumer(SendWelcomeEmailHandler)?;

    stasis
        .enqueue_job(SendWelcomeEmail { user_id: 42 })
        .send()
        .await?;

    while stasis.process_once("default", "worker-1").await?.is_some() {}
    Ok(())
}
```

`NAME` is the job type stored on the row. `enqueue_job` writes the job before `send` returns. `process_once` leases one due job. A production process uses [`worker()`](./workers.md) instead of the loop.

## What the handler can do

`JobContext` is the second argument. From a handler you can:

- memoize a side effect with [`ctx.step`](./durable-steps.md)
- park for a signal with [`ctx.wait_for`](./waits-and-signals.md)
- enqueue a follow-up with [`ctx.continue_with`](./continuations.md)
- read a service registered on the builder with `ctx.service::<T>()`

Those pages are the next stop. The same kernel accepts messages on a [receive endpoint](./receiving-messages.md).

## Environment files

`bootstrap()` reads process environment on every build. Loading a `.env` file needs the `env-fs` feature, which `full` includes.

```rust
use stasis::config_prelude::{bootstrap, with_default};

fn main() -> Result<(), stasis::config_prelude::EnvError> {
    let _report = bootstrap()?;
    let _model = with_default("STASIS_LLM_MODEL", "gpt-4o-mini");
    Ok(())
}
```

`bootstrap` returns `EnvError`, not `StasisError`. See [Environment configuration](./environment-configuration.md).

Prompt, tool-loop, and agent jobs are off until you enable the `ai` feature or call `.with_ai()`. They also need an LLM client (`llm-genai` or `llm-openai-http`). That path is [AI jobs](./llm-providers.md), not this page.

## What to read next

1. [Core concepts](./core-concepts.md)
2. [Defining jobs](./defining-jobs.md)
3. [Workers](./workers.md)
4. [Feature flags](./feature-flags.md)
