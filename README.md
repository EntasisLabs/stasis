# Stasis

[![Crates.io](https://img.shields.io/crates/v/stasis-rs.svg)](https://crates.io/crates/stasis-rs)
[![Documentation](https://docs.rs/stasis-rs/badge.svg)](https://docs.rs/stasis-rs)
[![License](https://img.shields.io/crates/l/stasis-rs.svg)](LICENSE-MIT)

Durable background jobs and workflows for Rust.

Stasis runs **fire-and-forget**, **delayed**, **recurring**, and **chained** jobs with retries, dead letters, and a dashboard. Jobs are plain Rust structs. State lives in SQLite, SurrealDB, or memory, and the same kernel runs on Cloudflare Durable Objects.

Use it for things like:

- sending emails, webhooks, and notifications
- payment and order pipelines that must not run twice
- nightly reports, cleanups, and syncs on a cron schedule
- imports and exports that take minutes, not milliseconds
- steps that wait for a person or another system to answer
- LLM calls and agent runs that need retries and a paper trail

## Installation

```bash
# Slim kernel (in-memory jobs). This is the default.
cargo add stasis-rs

# The 0.16 host graph: SQLite, SurrealDB, dashboard, Grapheme, Locus, and HTTP.
cargo add stasis-rs --features full
```

```toml
stasis-rs = { version = "0.18", features = ["full"] }
```

The crate is published as `stasis-rs` 0.18.0 and imported as `stasis`. Requires Rust 1.94+. `native` is an alias of `full`, so existing `features = ["native"]` manifests keep the same graph.

## Quick start

Define a job, register a handler, enqueue, and process it:

```rust,no_run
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

The example uses the in-memory store, which is always compiled. For a file that survives a restart, enable `sqlite` or `full` and call `RuntimeSdk::sqlite_file("./stasis.sqlite")`. The job is written before `send()` returns. Add `serde` and `tokio` to your dependencies. `#[stasis::async_trait]` comes from this crate.

## Usage

The snippets below assume `use stasis::prelude::*;` and `std::time::Duration`.

### Fire-and-forget

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct SendWelcomeEmail { user_id: u64 }
# impl StasisJob for SendWelcomeEmail {
#     const NAME: &'static str = "send_welcome_email";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
stasis
    .enqueue_job(SendWelcomeEmail { user_id: 42 })
    .send()
    .await?;
# Ok(())
# }
```

### Delayed

```rust,no_run
# use std::time::Duration;
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct SendWelcomeEmail { user_id: u64 }
# impl StasisJob for SendWelcomeEmail {
#     const NAME: &'static str = "send_welcome_email";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
stasis
    .enqueue_job(SendWelcomeEmail { user_id: 42 })
    .delay(Duration::from_secs(30 * 60))
    .send()
    .await?;
# Ok(())
# }
```

`.scheduled_at(Utc::now() + chrono::Duration::minutes(30))` sets an absolute time. Whichever of `.delay` or `.scheduled_at` you call last is the schedule `send` uses. Due times are read from the runtime clock.

### Recurring

Cron expressions have a seconds field and run in the time zone you give. The call upserts: a second registration with the same id replaces the schedule and keeps the last run.

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct BuildDailyReport { team: String }
# impl StasisJob for BuildDailyReport {
#     const NAME: &'static str = "build_daily_report";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
stasis
    .recurring(
        "daily-report",
        "0 0 9 * * Mon-Fri *",
        BuildDailyReport { team: "ops".into() },
    )
    .timezone("America/Phoenix")
    .await?;
# Ok(())
# }
```

`register_recurring` still accepts a full `RecurringDefinition` when you need the lower-level fields.

### Continuations

Run a job after another one finishes. The child can read the parent's output.

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct ChargeCard { order_id: String, cents: u64 }
# impl StasisJob for ChargeCard {
#     const NAME: &'static str = "charge_card";
#     const VERSION: u32 = 1;
#     type Output = String;
# }
# #[derive(Serialize, Deserialize)]
# struct SendReceipt { order_id: String }
# impl StasisJob for SendReceipt {
#     const NAME: &'static str = "send_receipt";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# #[derive(Serialize, Deserialize)]
# struct NotifySupport { order_id: String }
# impl StasisJob for NotifySupport {
#     const NAME: &'static str = "notify_support";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
let charge = stasis
    .enqueue_job(ChargeCard {
        order_id: "order-7".into(),
        cents: 4200,
    })
    .send()
    .await?;

stasis
    .continue_with(charge.as_str(), SendReceipt { order_id: "order-7".into() })
    .send()
    .await?;

stasis
    .continue_with(charge.as_str(), NotifySupport { order_id: "order-7".into() })
    .trigger(ContinuationTrigger::Failed)
    .send()
    .await?;
# Ok(())
# }
```

A handler can also chain the next step itself with `ctx.continue_with(...)`, or start an independent job with `ctx.enqueue(...)`.

### Retries and dead letters

Each job type declares its queue and retry policy. Callers can override them per enqueue.

```rust,no_run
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

Return `Err(JobConsumeError::Retry { after: None, message })` to retry with the job's backoff. Set `after` to wait a specific duration. The attempt still counts. Return `JobConsumeError::Fatal` to stop and dead-letter the job now. `From<anyhow::Error>` is implemented, so `?` on an `anyhow` error retries.

Jobs that run out of attempts land in the dead-letter state. Send one back with `stasis.replay_dead_letter(&job_id)`.

### Execution model

A handler starts again from the top after `wait_for` parks, after a retry, and after a crash recovers the lease. Code before a wait runs on every entry. An enqueue idempotency key dedupes intake. It does not make a charge, an email, or any other call inside the handler safe to repeat.

Put that call in a step. The first successful return is stored under the job id, a generation, and the step name. The next entry returns the stored value and does not run the closure.

```rust,no_run
# use std::time::Duration;
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct ShipOrder { order_id: String, cents: u64 }
# impl StasisJob for ShipOrder {
#     const NAME: &'static str = "ship_order";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# #[derive(Serialize, Deserialize)]
# struct OrderApproved { approver: String }
# impl StasisEvent for OrderApproved {
#     const NAME: &'static str = "order_approved";
#     const VERSION: u32 = 1;
# }
# async fn charge(order_id: &str, cents: u64, idempotency_key: &str) -> JobResult<String> {
#     let _ = (order_id, cents, idempotency_key);
#     Ok("ch_123".into())
# }
# async fn ship(_: &str, _: &str, _: &str) -> JobResult<()> { Ok(()) }
# struct Handler;
# #[stasis::async_trait]
# impl JobConsumer<ShipOrder> for Handler {
async fn consume(&self, job: ShipOrder, ctx: JobContext) -> JobResult<()> {
    let receipt = ctx
        .step("charge", |step| {
            let order_id = job.order_id.clone();
            let cents = job.cents;
            async move { charge(&order_id, cents, step.key()).await }
        })
        .await?;
    let approval = ctx
        .wait_for::<OrderApproved>()
        .correlated_by(&job.order_id)
        .timeout(Duration::from_secs(24 * 60 * 60))
        .await?;
    ship(&job.order_id, &approval.approver, &receipt).await
}
# }
```

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct OrderApproved { approver: String }
# impl StasisEvent for OrderApproved {
#     const NAME: &'static str = "order_approved";
#     const VERSION: u32 = 1;
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
stasis
    .signal("order-7", OrderApproved { approver: "dana".into() })
    .await?;
# Ok(())
# }
```

The step result is its own commit. It is written when the closure returns, not in the same transaction as the later wait, retry, or success. One window remains: the process can die after the provider has accepted the call and before that commit lands. The step then runs again. `step.key()` is the same string on that re-run. Pass it to the provider as the idempotency key. `ctx.step_key("charge").await?` is that string before the closure runs.

A closure that returns an error stores nothing. The job's retry policy applies. There is no separate per-step retry policy. The same step name twice in one attempt is a fatal error. Names are the identity, so reordering steps does not throw away stored results, and editing a closure does not re-run a step that already completed.

Results larger than 256 KiB fail the job and are not stored. Succeeded and canceled jobs drop their step rows. A dead-lettered job keeps them. `replay_dead_letter` keeps them too. `replay_dead_letter_resetting_steps` drops them and changes the provider key. Stasis does not void the earlier charge.

This is not Temporal's event history. Temporal replays the workflow against a log and substitutes recorded activity results in order. Stasis always runs the handler from the top and substitutes by step name. A new name runs. A completed name returns what it stored.

### Idempotent intake

`enqueue_job(...).idempotency_key(key)` stores the key on the job. A second `send` with the same key returns the original job id and leaves that row unchanged. The key is global across job types.

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct ChargeCard { order_id: String, cents: u64 }
# impl StasisJob for ChargeCard {
#     const NAME: &'static str = "charge_card";
#     const VERSION: u32 = 1;
#     type Output = String;
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
let first = stasis
    .enqueue_job(ChargeCard { order_id: "order-7".into(), cents: 4200 })
    .idempotency_key("stripe:evt_123")
    .send()
    .await?;
let repeat = stasis
    .enqueue_job(ChargeCard { order_id: "order-7".into(), cents: 4200 })
    .idempotency_key("stripe:evt_123")
    .send()
    .await?;
assert_eq!(first, repeat);
# Ok(())
# }
```

Jobs that arrive from outside (a webhook, a Kafka record, a queue delivery) can also be accepted through the inbound API. A repeat delivery returns the original job.

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct ChargeCard { order_id: String, cents: u64 }
# impl StasisJob for ChargeCard {
#     const NAME: &'static str = "charge_card";
#     const VERSION: u32 = 1;
#     type Output = String;
# }
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
let accepted = stasis
    .accept_inbound_job(
        InboundProtocol::HttpWebhook,
        "stripe:evt_123",
        ChargeCard { order_id: "order-7".into(), cents: 4200 },
    )
    .await?;
let _ = accepted.disposition; // Accepted the first time, Duplicate after that.
# Ok(())
# }
```

### Receive endpoints

Register a consumer while the runtime is built, and choose where its messages come from. The endpoint name is the queue the listener admits onto. The handler reads services from the builder with `ctx.service::<T>()`. A second registration of the same job type is an error.

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct OrderPlaced { order_id: String }
# impl StasisJob for OrderPlaced {
#     const NAME: &'static str = "orders.placed";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# struct Handler;
# #[async_trait]
# impl JobConsumer<OrderPlaced> for Handler {
#     async fn consume(&self, _job: OrderPlaced, ctx: JobContext) -> JobResult<()> {
#         let _label = ctx.service::<String>()?;
#         Ok(())
#     }
# }
# async fn demo() -> Result<()> {
let source = Transport::in_memory().queue("orders");
let ingress = source.ingress();
let runtime = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
    .with_service("hello".to_string())
    .receive_endpoint("orders", |endpoint| {
        endpoint.from(source);
        endpoint.consumer::<OrderPlaced>(Handler);
    })
    .build()
    .await?;
let stasis = RuntimeSdk::new(runtime);
let _ = ingress.publish("order-1", br#"{"order_id":"o-1"}"#);
let _ = stasis.pump_inbox().await?;
let _ = stasis.process_once("orders", "worker").await?;
# Ok(())
# }
```

The same registration as one chain, when the queue lives on the source:

```rust,no_run
# use serde::{Deserialize, Serialize};
# use stasis::prelude::*;
# #[derive(Serialize, Deserialize)]
# struct OrderPlaced { order_id: String }
# impl StasisJob for OrderPlaced {
#     const NAME: &'static str = "orders.placed";
#     const VERSION: u32 = 1;
#     type Output = ();
# }
# struct Handler;
# #[async_trait]
# impl JobConsumer<OrderPlaced> for Handler {
#     async fn consume(&self, _job: OrderPlaced, _ctx: JobContext) -> JobResult<()> { Ok(()) }
# }
# async fn demo() -> Result<()> {
# let source = Transport::in_memory().queue("orders");
let _runtime = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
    .consumer::<OrderPlaced>(Handler)
    .from(source)
    .build()
    .await?;
# Ok(())
# }
```

RabbitMQ (feature `transport-rabbitmq`) uses the same chain. The address has no userinfo. The connection string is stored under a credential name:

```text
.credential("orders-bus", "amqp://user:pass@rabbit.internal:5672/%2f")
.consumer::<OrderPlaced>(Handler)
.from(
    Transport::rabbitmq("amqp://rabbit.internal:5672/%2f")
        .queue("orders")
        .credential_ref("orders-bus"),
)
```

`serve_inbox` runs that listener. It acks only after the job is committed, rejects poison messages without requeue, and reconnects with backoff from 250ms to 8s.

HTTP (feature `transport-http`, native only) uses the same registration. Mount `http_router` on a server you already run, or set `listen` and let `serve_inbox` bind it. The response is `202` only after the job is committed. `Idempotency-Key` is required. A duplicate key returns the same job id. A bad request is 4xx. A store or capacity failure is `503` with `Retry-After` and does not admit the message. The API key, when required, is a credential name:

```text
.credential("orders-hook", "the-api-key-value")
.consumer::<OrderPlaced>(Handler)
.requires::<String>()
.from(
    Transport::http("/orders")
        .listen("127.0.0.1:8080")
        .credential_ref("orders-hook"),
)
```

`requires::<T>()` fails `build` when that service was not registered, and the error lists every missing service. A poison rejection (RabbitMQ `requeue = false`, or an HTTP 4xx) also writes a capped poison row. `list_poison_records` reads it, and the dashboard shows it at `/inspect/poison`. Kafka stays reserved.

### Leases and fencing tokens

Take an exclusive, expiring lease on any resource. The fencing token lets a downstream write reject a holder whose lease has already moved on.

```rust,no_run
# use std::time::Duration;
# use stasis::prelude::*;
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
let lease = stasis
    .acquire_lease("ledger:2026-11", "worker-1", Duration::from_secs(30))
    .await?;
assert!(stasis.validate_fence("ledger:2026-11", lease.fencing_token).await?);
# Ok(())
# }
```

### Cancel, progress, and lifecycle hooks

`stasis.cancel(&job_id)` cancels a queued, waiting, or running job. A running handler sees the cancel through `ctx.is_cancelled()`. Inside a handler, `ctx.heartbeat()` extends the lease and `ctx.progress(...)` records progress. Implement `JobConsumer::on_lifecycle` to react when a job succeeds, retries, defers, is canceled, or is dead-lettered.

## Running workers

A worker is a loop over the runtime. Run it in your web server, a separate binary, or both.

```rust,no_run
# use stasis::prelude::*;
# async fn demo() -> Result<()> {
# let stasis = RuntimeSdk::in_memory().await?;
let worker = stasis
    .worker()
    .queues(["default", "payments"])
    .concurrency(4);
let handle = worker.handle();
let running = worker.run();
// handle.shutdown() finishes the current job, then `running` returns.
# handle.shutdown();
running.await?;
# Ok(())
# }
```

Each pass recovers leases whose worker died, enqueues due cron jobs, leases one job per queue, and publishes the outbox. When a pass finds nothing, the loop sleeps for the idle backoff (one second unless you set `.idle_backoff`). Due times come from the clock the runtime was built with.

Each job is leased to one worker at a time. `heartbeat` extends the lease, and a job whose lease expires is recovered as a retry.

The same steps are still available one call at a time: `recover_stale`, `materialize_recurring_now`, `process_once`, and `publish_pending_events`.

## Workload cache

Workloads can opt into a bounded local cache with an optional shared tier (like Redis).
The cache is disabled by default and never changes durable job behavior. See the
[workload cache guide](docs/design/workload-cache.md) and
[runnable example](examples/workload_cache.rs).

## Storage

| Backend | Constructor | Feature |
| --- | --- | --- |
| SQLite file | `RuntimeSdk::sqlite_file("./stasis.sqlite")` | `sqlite` (included in `full`) |
| SQLite in memory | `RuntimeSdk::sqlite_memory()` | `sqlite` (included in `full`) |
| SurrealDB embedded (SurrealKV) | `RuntimeSdk::surreal_kv(path, ns, db)` | `surreal-native` (included in `full`) |
| SurrealDB remote | `RuntimeSdk::surreal_ws(endpoint, ns, db)` | `surreal-ws` |
| In memory | `RuntimeSdk::in_memory()` | always (default) |
| Cloudflare Durable Objects | see [the Workers example](examples/cloudflare-durable-object) | default features on `wasm32` |

Every backend runs the same job engine, so code written against one runs on the others. For full control over wiring, start from `StasisRuntimeBuilder::new(RuntimeBackend::...)`.

## Events and transports

Handlers publish typed events with `ctx.publish(event)`. Events are stored in an outbox and delivered with retries by `publish_pending_events`.

| Transport | Feature |
| --- | --- |
| HTTP webhook | `http-client` (included in `full`, `transport-http`, `llm-genai`, `dashboard`) |
| TCP | native targets |
| Kafka | `transport-kafka` |
| RabbitMQ | `transport-rabbitmq` |

See [endpoint routing](docs-book/src/control-plane-endpoint-routing.md).

## Dashboard

<img width="1920" height="1080" alt="Stasis dashboard main view" src="https://github.com/user-attachments/assets/b1a083f5-79b9-4a7b-ae4b-70310da81840" />

Stasis ships a dashboard for queues, jobs, attempts, recurring schedules, and dead letters. Run it standalone:

```bash
cargo run --bin stasis_dashboard
```

Or mount it in an existing Axum app with the `dashboard-embedded` feature:

```rust,no_run
# #[cfg(feature = "dashboard-embedded")]
# mod mount_demo {
use std::sync::Arc;

use axum::Router;
use stasis::dashboard::{DashboardRouterExt, RuntimeDashboardQueryService};
use stasis::prelude::*;

async fn mount(stasis: RuntimeSdk, token: &str) -> Result<()> {
    let service = Arc::new(RuntimeDashboardQueryService::from_runtime_composition(
        stasis.runtime().clone(),
    ));
    let app = Router::new().add_dashboard_with(service, |state| {
        state
            .with_action_auth_bearer_token(token)
            .with_action_required_role("scheduler.admin")
    });
    let _ = app;
    Ok(())
}
# }
# fn main() {}
```

See the [dashboard guide](docs-book/src/dashboard-operations-guide.md).

## AI jobs

LLM prompts, tool loops, and agent turns are built-in job types. They use the same queues, retries, and history as any other job. `PromptJobPayload` implements `StasisJob`, so `enqueue_job` accepts it. The handlers are off until you opt in:

```rust,no_run
use stasis::application::orchestration::runtime_job_payloads::PromptJobPayload;
use stasis::prelude::*;

# async fn demo() -> Result<()> {
let stasis = RuntimeSdk::from_builder(
    StasisRuntimeBuilder::new(RuntimeBackend::InMemory).with_ai(),
)
.await?;

stasis
    .enqueue_job(PromptJobPayload {
        user_prompt: "Summarize ticket #42 for the on-call engineer.".into(),
        system_prompt: Some("You are a concise support lead.".into()),
        policy_profile: None,
        model_hint: None,
        reasoning_effort: None,
        memory_policy: None,
    })
    .send()
    .await?;
# Ok(())
# }
```

The `ai` feature turns those handlers on for every `StasisRuntimeBuilder::new`. Providers are configured from the environment (`STASIS_LLM_PROVIDER`, `STASIS_LLM_MODEL`, and the provider's API key). Typed tools come from `#[stasis_tool]`. See [LLM providers](docs-book/src/llm-providers.md), [the tool macro](docs-book/src/stasis-tool-macro.md), and [orchestration patterns](docs-book/src/orchestration-patterns.md).

`RuntimeWorkflowJobBuilder::for_prompt` still builds the same job as a `NewJob` for callers that already use it.

## More

- **Workflows**: run [Grapheme](https://github.com/EntasisLabs/grapheme) graphs as jobs, with a visual builder in the dashboard. [Guide](docs-book/src/grapheme-workflow-handlers.md)
- **Memory**: store and recall context through [Locus](https://github.com/EntasisLabs/locus). [Guide](docs-book/src/memory-operations.md)
- **Clusters**: node heartbeats, queue ownership, coordinator failover, and signed job hand-off between nodes. [Guide](docs-book/src/clusters.md)
- **WebAssembly**: the kernel builds for `wasm32-unknown-unknown`, with an npm package in [`stasis-wasm`](stasis-wasm). [Browser guide](docs-book/src/cookbook/embed-stasis-browser-host.md), [Durable Objects guide](docs-book/src/workers-durable-sqlite.md)
- **OpenTelemetry**: traces and metrics behind the `otel` feature. [Guide](docs-book/src/opentelemetry.md)
- **stasisd**: declare recurring schedules in TOML or YAML and let a daemon reconcile them. [Guide](docs-book/src/stasisd.md)

## Feature flags

Default features are empty. `cargo add stasis-rs` builds the in-memory kernel.

| Feature | What it adds |
| --- | --- |
| `full` | The 0.16 host graph: `dashboard`, `surreal-native`, `sqlite`, `llm-genai`, `grapheme-host`, `env-fs`, `locus`, `locus-http`, `transport-http` |
| `native` | Alias of `full`. `stasisd` and existing manifests keep working |
| `ai` | Registers prompt, tool-loop, agent, memory, orchestration, and workflow handlers from `StasisRuntimeBuilder::new`. Does not link Locus; enable `locus` for those adapters |
| `sqlite` | SQLite job storage (rusqlite). Locus-on-SQLite is the `locus` feature |
| `surreal` / `surreal-native` / `surreal-ws` | SurrealDB adapters / embedded engines / remote WebSocket only |
| `dashboard` | Axum dashboard. In-memory backend unless you also enable `sqlite` or `surreal-native` |
| `dashboard-embedded` | `add_dashboard_with` for mounting the dashboard in your Axum router |
| `http-client` | `reqwest` for webhooks and the cluster forwarder (rustls on native, `fetch` on wasm32) |
| `http-wasm` | Alias of `http-client` |
| `transport-http` | Native HTTP receive listener (axum) plus `http-client` |
| `llm-genai` / `llm-openai-http` | LLM jobs through `genai` / any OpenAI-compatible HTTP API (wasm-safe). Both enable `http-client` |
| `locus` | Locus memory (`locus-core-rs`, `locus-sdk`, and on native the SQLite adapter) |
| `locus-http` | `system1_endpoint` via locus-sdk `HttpSystem1` (included in `full`) |
| `locus-persist` | Browser and remote Locus storage (`locus-surreal-adapter`) |
| `grapheme` / `grapheme-host` | Grapheme workflows in-process (wasm-safe) / with the native host SDK |
| `env-fs` | `.env` files via dotenvy |
| `transport-kafka`, `transport-rabbitmq` | Kafka and RabbitMQ delivery |
| `otel` | OpenTelemetry export |

`stasis-rs = { version = "0.18", features = ["full"] }` restores the 0.16 default graph. `--no-default-features` is the same as the default, including on `wasm32`. Do not enable `native`, `full`, `surreal-native`, or `grapheme-host` on `wasm32`.

## How Stasis is tested

Besides unit and backend parity tests, Stasis runs a deterministic simulation suite ([`stasis-sim`](stasis-sim)). A seed generates a script of enqueues, workers, retries, and clock jumps, then injects SQL faults, crashes, a lossy outbox, and a scripted LLM from that same seed. The script runs on the in-memory, SQLite, and Durable Object stores with a simulated clock, and checks that all three end in the same state. The same run checks every step against an independent job-state spec (`stasis-sim/src/model.rs`). When a fault flag is on for that step, a lost commit or a crash is one of the states the spec allows. A second run polls concurrent workers, recovery, and cancel in an order chosen by that seed, on one SQLite file shared by several connections. Every pull request runs a fixed seed set, and a nightly job runs a wider set. Any failure replays from its seed:

```bash
DST_SEED=1234 cargo test -p stasis-sim
```

## Documentation

- [Getting started](docs-book/src/getting-started.md)
- [Book](docs-book/src/SUMMARY.md) (`mdbook serve docs-book --open`)
- [API reference](https://docs.rs/stasis-rs)
- [Examples](examples)
- [Changelog](CHANGELOG.md)

## License

Licensed under either of [Apache License 2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
