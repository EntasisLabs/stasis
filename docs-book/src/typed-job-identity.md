# Typed Job Identity and Handles

Stasis lets applications establish durable job identities before submission,
attach full correlation and provenance metadata, retry submissions safely, and
interact with submitted jobs through typed handles.

## Preallocating and assigning job IDs

Call `runtime.allocate_job_id().await?` when your application needs a durable
job ID before submitting the job (for example, to persist application-level
links, audit entries, or relationships first):

```rust
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, StasisJob)]
#[stasis_job(name = "docs.generate_report", version = 1, output = String)]
struct GenerateReport {
    account_id: String,
}

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let runtime = StasisRuntime::in_memory().await?;

// Allocation does not insert a job, reserve a slot, or schedule execution.
let job_id = runtime.allocate_job_id().await?;
assert!(runtime.get_job(&job_id).await?.is_none());

let submitted = runtime
    .enqueue_job(GenerateReport {
        account_id: "acct-123".into(),
    })
    .job_id(job_id.clone())
    .idempotency_key("report-acct-123")
    .correlation_id("workflow-42")
    .causation_id("parent-job-1")
    .trace_id("0123456789abcdef0123456789abcdef")
    .send()
    .await?;

assert_eq!(submitted, job_id);
# stasis::domain::errors::Result::Ok(())
# }).unwrap();
```

> **Allocation vs. admission:** `allocate_job_id()` only reads the runtime's
> configured ID allocator. It does not insert an incomplete job, reserve a
> queue slot, or imply that submission succeeded.

You may also supply any custom caller-assigned ID matching Stasis identity rules
(non-empty, at most 256 bytes, no whitespace or control characters, and no
reserved internal composite delimiters such as `:execution:` or
`:incarnation:`). Invalid IDs fail with `StasisError::InvalidJobId`.

Stasis never derives job type or execution authority from a job ID.

## Identity and provenance fields

| Field | Purpose |
| --- | --- |
| `job_id` | Identifies a specific durable job |
| `job_type` (`StasisJob::NAME`) | Identifies the executable contract |
| `version` (`StasisJob::VERSION`) | Contract version embedded in the typed envelope |
| `idempotency_key` | Identifies a logical submission across retries |
| `correlation_id` | Groups related operations across services |
| `causation_id` | Identifies the operation or parent job that triggered this job |
| `trace_id` | Distributed tracing identifier |

## Idempotency and conflict semantics

Every backend enforces job ID and idempotency-key uniqueness atomically in the
storage layer:

| Scenario | Behavior |
| --- | --- |
| No explicit ID | Allocates an ID and admits the job |
| New explicit ID | Validates and admits using the supplied ID |
| Existing ID, equivalent submission | Returns the canonical admitted ID without modifying or resetting the job |
| Existing ID, conflicting submission | Returns `StasisError::JobConflict` |
| Existing idempotency key, equivalent submission | Returns the canonical admitted ID (including when a retry auto-allocated a fresh ID before resolution) |
| Existing idempotency key, conflicting submission | Returns `StasisError::JobConflict` |
| Explicit ID and idempotency key resolve to different jobs | Returns `StasisError::JobConflict` |

Submission equivalence compares contract identity (`job_type` and typed
`payload_ref` containing the contract version and payload), execution
configuration (`queue`, `priority`, `max_attempts`, `backoff_policy`,
`placement`), `input_provenance`, and explicit `idempotency_key`. Incidental
per-attempt metadata (`trace_id`, defaulted `correlation_id`, `causation_id`,
and runtime lifecycle state) does not trigger false conflicts on retry.

Idempotent submission guarantees at most one durable job row per logical
submission. Worker execution remains at-least-once across lease expiry and
process crashes; use durable steps (`ctx.step`) or idempotent handlers for
external side effects.

## Typed job handles

Use `.submit().await?` instead of `.send().await?` to receive a
backend-independent `JobHandle<J>`:

```rust
use std::time::Duration;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, StasisJob)]
#[stasis_job(name = "docs.ping", version = 1, output = String)]
struct Ping(String);

struct PingConsumer;

#[async_trait]
impl JobConsumer<Ping> for PingConsumer {
    async fn consume(&self, job: Ping, _ctx: JobContext) -> JobResult<String> {
        Ok(format!("pong:{}", job.0))
    }
}

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let runtime = StasisRuntime::in_memory().await?;
runtime.register_consumer(PingConsumer)?;

let handle = runtime.enqueue_job(Ping("hello".into())).submit().await?;
assert_eq!(handle.status().await?, Some(JobState::Enqueued));

runtime.process_once("default", "w1").await?;

let outcome = handle.wait_timeout(Duration::from_secs(1)).await?;
assert_eq!(outcome, JobWaitOutcome::Succeeded("pong:hello".into()));

// Reconstructing a handle validates contract name, version, envelope, and binds the native incarnation.
let attached = runtime.attach_job::<Ping>(handle.id()).await?;
assert_eq!(
    attached.result().await?,
    JobOutcome::Succeeded("pong:hello".into())
);
# stasis::domain::errors::Result::Ok(())
# }).unwrap();
```

### Contract validation and version compatibility

Every typed observation and mutation method on `JobHandle<J>` (`job()`,
`status()`, `attempts()`, `result()`, `wait_timeout()`, and `cancel()`)
validates the stored job against `J` before returning data or mutating state:

- **Contract name:** The stored `job_type` must equal `J::NAME`; mismatches
  fail with `StasisError::ContractMismatch`.
- **Typed envelope version:** Versioned envelopes must carry `J::VERSION`;
  version mismatches fail with `StasisError::ContractMismatch`.
- **Malformed envelopes:** Payloads that declare the typed envelope structure
  with a missing, non-integer, or invalid `version` (or missing `payload`) fail
  explicitly with `StasisError::ContractMismatch` rather than silently bypassing
  version checks.
- **Legacy compatibility:** Unversioned raw JSON payloads written prior to
  versioned envelopes are accepted **only** when `J::VERSION == 1` and the raw
  JSON deserializes cleanly as `J`. For `J::VERSION != 1` or incompatible JSON,
  validation fails with `StasisError::ContractMismatch`.

### Native job incarnation safety

Each durable job admission carries a monotonically assigned native
`incarnation`. Handles returned by `.submit().await?` and
`runtime.attach_job::<J>(id).await?` bind to that incarnation (`handle.incarnation()`):

- If a terminal job is deleted and a replacement job is later created under the
  same caller-assigned `job_id`, the replacement receives a new incarnation.
- Any subsequent call on the stale handle (`job()`, `status()`, `attempts()`,
  `result()`, `wait_timeout()`, or `cancel()`) rejects the replacement with
  `StasisError::ContractMismatch`.
- `handle.cancel().await?` uses atomic backend incarnation fencing
  (`JobStore::cancel_execution_fenced`) across InMemory, SQLite, and
  SurrealDB so a concurrent delete-and-recreate cannot be mutated by a stale
  handle.

Use `runtime.attach_job::<J>(id).await?` whenever you want immediate existence,
contract, and incarnation binding. Unbound handles created via
`runtime.job_handle::<J>(id)` still enforce full contract name, envelope, and
version validation on every operation, but do not carry an incarnation fence
unless bound.

### Typed handles vs. untyped runtime operations

- **`JobHandle<J>`** is for contract-aware application code: every read and
  cancellation enforces contract identity and bound incarnation.
- **Untyped `RuntimeSdk` methods** (`get_job`, `cancel`, `list_attempts`,
  `delete`) operate on raw job IDs and remain available for generic operational
  tooling, inspection, and recovery.

Dropping a `JobHandle<J>` or hitting a timeout in `wait_timeout` never cancels
the durable job. Call `handle.cancel().await?` explicitly to request
cancellation.


## State-conditional cancellation

A caller that authorizes cancellation only while a job is pending should use
`RuntimeSdk::cancel_if` (or `StoreRuntime::cancel_if` / `JobStore::cancel_execution_if`),
not a status check followed by `cancel`. Carry the native incarnation from the
job snapshot used for the authorization decision:

```rust,ignore
use stasis::prelude::{CancelOutcome, JobState};

let outcome = runtime.cancel_if(
    &job.id,
    job.incarnation,
    &[JobState::Enqueued, JobState::Leased],
).await?;
match outcome {
    CancelOutcome::Committed(_) | CancelOutcome::AlreadyCanceled => { /* success */ }
    CancelOutcome::Missing => { /* no longer exists */ }
    CancelOutcome::StaleIncarnation => { /* replacement; reauthorize explicitly */ }
    CancelOutcome::DisallowedState(state) => { /* state changed; do not widen authority */ }
}
```

The incarnation is mandatory and zero is not valid. The state predicate is
part of native publication: memory checks it under the write lock, SQLite and
the Durable Object SQL executor use their existing cancellation transaction,
and Surreal checks the exact authorized snapshot state together with version,
execution epoch and incarnation in its publication CAS. No terminal state can
be overwritten, and a matching canceled incarnation is reported separately
regardless of the allowed states. An empty allowed set cannot commit. The
committed result includes the canceled job; cancellation receipts, outbox and
execution cleanup are committed together. Lifecycle hooks are delivered through
normal durable receipt replay; a hook failure does not change this outcome.
Unsupported stores return a port error. Unrestricted `cancel` and typed handle
`cancel` are unchanged.

## Rolling migration of a logical job name

Existing raw handlers registered with `register_handler` remain exclusive and
can still consume opaque payload references. For jobs whose old persisted input
is JSON, opt into `register_legacy_handler` instead, then register the typed
consumer under the **same** logical name (either order):

```rust,ignore
runtime.register_legacy_handler(OldReportHandler)?;
runtime.register_consumer::<GenerateReport, _>(ReportConsumer)?;
```

The legacy handler receives the original job without a wire rewrite. Old
recurring templates materialize the same raw JSON. New `enqueue_job` and
`recurring` submissions use the typed envelope and dispatch to the exact
registered `(job_type, version)` consumer. Top-level `version` and `payload`
are reserved in this mode; malformed JSON, incomplete or duplicate envelope
fields, unknown versions, and invalid typed inputs cannot fall back to a raw
handler. Do not opt in for a legacy schema that uses those reserved fields.
Duplicates still fail registration. Keep the old handler installed until all
pending, retryable, replayable and recurring raw jobs have drained or migrated.

For external readers of job inputs (e.g. dashboards that need a top-level
`display_name` or retention values), use `project_job_payload` from the prelude:

```rust,ignore
let (version, input) = stasis::prelude::project_job_payload(&job.payload_ref)?;
// Check `version` against the application's supported input contracts.
let display_name = input.get("display_name").and_then(|v| v.as_str());
```

This stable projection returns `(None, raw_json)` for legacy inputs and
`(Some(version), envelope.payload)` for typed inputs; it rejects malformed
envelopes without applying schema defaults. It does not validate the application's
schema or supported versions. Do not decode the outer typed envelope as the
old serde struct (defaulted fields may silently change meaning). Raw handlers
retain their own diagnostics format; typed consumers retain the typed output
envelope, so external result readers must likewise distinguish wire forms.
