# Job Contracts and Discovery

Stasis separates **portable job contract knowledge** from **local executable
consumers**. A producer process can register and discover contracts without
hosting workers, while worker processes register executable consumers that
validate and bind to those contracts.

## Defining a typed contract

You can implement `StasisJob` manually or derive it with `#[derive(StasisJob)]`:

```rust
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(
    name = "billing.generate_report",
    version = 1,
    output = ReportResult,
    description = "Generate a billing report",
    queue = "reports",
    max_attempts = 4,
    timeout_secs = 120,
    schema = true
)]
struct GenerateReport {
    account_id: String,
    report_type: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
struct ReportResult {
    url: String,
}
```

## Producer-only registration vs. consumer registration

- `runtime.register_job::<T>()`: registers the portable `JobContract` without
  registering a local consumer.
- `runtime.register_consumer::<T, _>(consumer)`: registers or validates the
  matching `JobContract` and attaches the executable consumer for
  `(T::NAME, T::VERSION)`.
- `runtime.replace_consumer::<T, _>(consumer)`: explicitly replaces a local
  consumer for `(T::NAME, T::VERSION)`.

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, StasisJob)]
#[stasis_job(name = "docs.notify", version = 1, output = (), queue = "notifications")]
struct Notify {
    recipient: String,
}

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let runtime = StasisRuntime::in_memory().await?;

// Producer registers the contract only.
runtime.register_job::<Notify>()?;

// Read-only discovery exposes contract metadata separately from local consumer availability.
let contract = runtime.jobs().describe("docs.notify", 1)?.unwrap();
assert_eq!(contract.queue, "notifications");
assert!(!runtime.jobs().has_local_consumer("docs.notify", 1)?);

// Contract registration does not launch workers or expose the job as a tool.
let _id = runtime
    .enqueue_job(Notify { recipient: "ops@example.com".into() })
    .send()
    .await?;
# stasis::domain::errors::Result::Ok(())
# }).unwrap();
```

## Composable registration and metadata enrichment

Producer-side schema registration (`register_job_with_schema::<T>()`) and
consumer registration (`register_consumer::<T, _>(consumer)`) compose cleanly in
either order via `JobContract::reconcile`:

```rust
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(name = "docs.enrich", version = 1, output = String)]
struct EnrichDemo {
    value: String,
}

struct EnrichConsumer;

#[async_trait]
impl JobConsumer<EnrichDemo> for EnrichConsumer {
    async fn consume(&self, job: EnrichDemo, _ctx: JobContext) -> JobResult<String> {
        Ok(job.value)
    }
}

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let runtime = StasisRuntime::in_memory().await?;
runtime.register_job_with_schema::<EnrichDemo>()?;
runtime.register_consumer(EnrichConsumer)?;

let contract = runtime.jobs().describe("docs.enrich", 1)?.unwrap();
assert!(contract.input_schema.is_some());
assert!(runtime.jobs().has_local_consumer("docs.enrich", 1)?);
# stasis::domain::errors::Result::Ok(())
# }).unwrap();
```

Optional descriptive metadata (`input_schema`, `output_schema`, `description`)
follows deterministic enrichment rules while execution semantics (`queue`,
`priority`, `retry`, `timeout`, `placement`) are validated strictly:

| Existing optional metadata | Incoming optional metadata | Behavior |
| --- | --- | --- |
| Absent (`None`) | Absent (`None`) | Accept |
| Absent (`None`) | Present (`Some(A)`) | Enrich with `A` |
| Present (`Some(A)`) | Absent (`None`) | Preserve `A` |
| Present (`Some(A)`) | Equal (`Some(A)`) | Accept |
| Present (`Some(A)`) | Different (`Some(B)`) | Reject with `StasisError::ContractConflict` |

When schema generation is enabled (`schema = true` on `#[derive(StasisJob)]` or
`register_job_with_schema::<T>()`), Stasis serializes the complete JSON Schema
root document—preserving root-level `definitions` / `$defs` so nested struct,
enum, and shared `$ref` targets remain resolvable.

## Versioned registration and dispatch rules

- Equivalent repeated contract registration of `(name, version)` is idempotent.
- Registering an incompatible contract (differing execution semantics or
  conflicting optional metadata) under the same `(name, version)` fails
  atomically with `StasisError::ContractConflict` without mutating existing
  contract or consumer registrations.
- Duplicate local consumer registration for the same `(name, version)` fails
  explicitly unless `replace_consumer::<T, _>(...)` is used.
- Multiple versions of the same job name (for example, v1 and v2) are stored
  and dispatched independently.
- A payload encoded with version 2 is never silently routed to a version 1
  consumer.

