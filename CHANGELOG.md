# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).


## [Unreleased]

## [0.19.0] - 2026-12-20

### Breaking

- **`StasisTool` borrowed metadata (#57).** `StasisTool::name(&self) -> &str` and `StasisTool::description(&self) -> Option<&str>` replace `&'static str` so dynamic tools (`DynamicTool`, `FunctionTool`, `StatefulTool`, `JobTool`) own runtime strings without `Box::leak`. `#[stasis_tool]` users require no code changes; manual `impl StasisTool` implementations drop `'static` from `name` and `description` (and use `#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]` on `wasm32`).
- **Idempotency-key conflict detection (#57).** Reusing an `idempotency_key` with a different job type, contract version, payload, or execution configuration now returns `StasisError::JobConflict` instead of silently returning the original job ID. Equivalent retries continue returning the canonical admitted ID.
- **Duplicate tool registration (#57).** `InMemoryToolRegistry::register_tool` now rejects duplicate logical tool names with `StasisError::DuplicateTool`. Use `replace_tool` for explicit replacement.
- **New `StasisError` variants (#57).** Added `InvalidJobId`, `JobConflict`, `ContractConflict`, `ContractMismatch`, `DuplicateTool`, and `ToolCancelled`, with helper methods `is_conflict()`, `is_invalid_job_id()`, and `is_cancelled()`.
- **Complete root JSON Schema serialization (#58).** `json_schema_for::<T>()`, `#[stasis_tool]`, `#[derive(StasisJob)]`, `FunctionTool`, `StatefulTool`, and `JobTool` now serialize complete root JSON Schema documents (`$schema`, `definitions` / `$defs`, and resolvable `$ref` pointers) instead of stripping root definitions.

### Added

- **Typed job identity and preallocation (#57).** Added `RuntimeSdk::allocate_job_id()`, `TypedEnqueueBuilder::job_id(...)`, `.causation_id(...)`, `.trace_id(...)`, `JobId`, `validate_job_id`, `JobSubmission`, `check_submission_equivalence`, and atomic `JobStore::submit_job` across Memory, SQLite (native and Durable Objects), and SurrealDB.
- **SQLite migration v7 (#57).** Adds an indexed `idempotency_key` column to `runtime_job` with automatic backfill during migration, eliminating JSON substring scans and fixing deleted-ID epoch conflicts during idempotent submission.
- **SurrealDB atomic idempotency (#57).** Adds `{table}_idempotency` claim records created atomically in the same transaction as the job row and cleaned up on `delete` and `prune_terminal_before`.
- **Composable job contract registration and discovery (#57, #58).** Added `JobContract`, `JobContract::reconcile`, `RegisteredJobContract`, `JobContractRegistry`, `JobRegistryView` (`runtime.jobs()`), `RuntimeSdk::register_job::<T>()`, `register_job_with_schema::<T>()`, `register_job_contract(...)`, `replace_consumer::<T, _>(...)`, `#[derive(StasisJob)]`, and strict version-aware dispatch that never routes incompatible contract versions to another consumer. Optional metadata (`input_schema`, `output_schema`, `description`) composes deterministically in either registration order (`register_job_with_schema` + `register_consumer`), while conflicting schemas or execution semantics fail atomically with `StasisError::ContractConflict`.
- **Composable tool wrappers (#57, #58).** Added `FunctionTool`, `StatefulTool`, `DynamicTool`, `IntoToolError`, `ToolMetadata`, `ToolRegistryBuilder` (`InMemoryToolRegistry::builder()`), `ToolBundle`, `ToolSet`, and `json_schema_for`, exported via `stasis::tool_prelude` and `stasis::prelude`.
- **Scoped tool invocation context and identity (#57, #58).** Added `ToolContext` (distinguishing `execution_scope`, `invocation_id`, and `attempt`), `ToolContext::idempotency_key_for_tool`, `ToolLoopExecutionScope`, `ToolCancellation`, `ToolCancellationHandle`, `StasisTool::invoke_with_context`, `ToolRegistry::invoke_tool_with_context`, `JobContext::incarnation()`, `JobContext::execution_scope()`, `JobContext::trace_id()`, and `JobContext::tool_context(...)`, with propagation across `InMemoryToolRegistry`, `McpBridgedToolRegistry`, `ToolLoopPipeline`, `AgentSessionPipeline`, and `ConcurrentPatternPipeline`. Independent runs, fallback calls, and reused provider `call_id`s are isolated while scoped retries remain idempotent.
- **Typed job handles and native incarnation fencing (#57, #58).** Added `TypedEnqueueBuilder::submit()`, `JobHandle<J>`, `JobOutcome<O>`, `JobWaitOutcome<O>`, `RuntimeSdk::job_handle::<J>()`, `RuntimeSdk::attach_job::<J>()`, and fail-closed atomic `JobStore::cancel_execution_fenced` across InMemory, SQLite (native and Durable Objects), and SurrealDB. All `JobHandle<J>` methods (`job`, `status`, `attempts`, `result`, `wait_timeout`, `cancel`) validate contract name, version, envelope structure (with an explicit legacy v1 raw JSON rule), and bound native `incarnation`, preventing stale handles from observing or cancelling replacement jobs on reused IDs.
- **Durable jobs as tools with receipt output schemas (#57, #58).** Added `JobTool<J>`, `JobTool::with_schemas`, `JobExecutionMode::Enqueue` / `Wait { timeout }`, `JobToolAdmissionPolicy<J>`, `JobReceiptStatus`, `JobSubmissionReceipt`, and `JobCompletionReceipt<O>`. `JobTool` derives its advertised `output_schema()` dynamically from its execution mode and embeds complex job output schemas with collision-free `$ref` definition hoisting.
- **Examples, external-consumer fixture, and documentation (#57, #58).** Added five compile-checked public SDK examples (`embedded_typed_identity`, `producer_and_worker`, `application_tools`, `durable_job_tool`, `backend_portability`), an external-consumer integration fixture (`tests/external_sdk_consumer.rs`) depending only on `stasis::prelude::*`, and guides for typed job identity, job contracts, composable tools, and upgrading from `0.18.x`.

### Changed

- `stasis-rs`, `stasis-rs-macros`, and npm `stasis-wasm` are **0.19.0**. `rust-version` stays **1.94**. `stasis-rs-macros` adds `#[derive(StasisJob)]` and complete root JSON Schema generation, and must be published to crates.io before `stasis-rs` **0.19.0**.
- **Default features are unchanged from 0.18.** `default = []`. `full` is still the host graph, and `native` is still an alias of `full`. No new mandatory AI or model-provider dependencies were added.

## [0.18.0] - 2026-12-15

### Breaking

- **Recurring idempotency key (#52, #54).** A recurring fire is keyed `recurring:{id}:{next_run_at}`. Quiesce schedulers still on 0.17 before upgrade. Reconcile retained legacy leases as described in the recurring jobs guide.
- **rusqlite 0.37 → 0.43 (#53),** on feature `sqlite`. rusqlite types are in the public API. `enqueue_on` takes `&rusqlite::Transaction`. `enqueue_on_connection` takes `&mut rusqlite::Connection`. `SqliteSession::enqueue_with` and `with_tx` pass `&rusqlite::Transaction` into the caller closure. `SqliteSession::execute`, `query_map`, and `query_opt` take `rusqlite::Params` and `rusqlite::Row`. `RusqliteExecutor::from_shared` takes `Arc<Mutex<rusqlite::Connection>>`. Callers that name those types must depend on rusqlite 0.43. Bundled `libsqlite3-sys` is 0.40.0. `locus-sqlite-adapter` is 0.1.1.

### Added

- **`stasis-sim` interleaving (#51).** A seeded single-threaded scheduler polls concurrent `process_once`, recover, and cancel calls, including handler and scripted-model yields, in an order chosen by the seed (uniform or PCT). The same seed run twice produces the same trace. SQLite opens at least two connections on one file, and `SQLITE_BUSY` is reported as `sqlite busy` instead of waiting out `busy_timeout`. A delta-debugging shrinker shortens a failing schedule. `PlantedBug::OverlapSuccess` (also `STASIS_SIM_PLANT=overlap`) is an interleaving-only failure: it stays quiet unless a yielded handler was preempted. Pull-request seeds and the nightly job both run the interleaving set.
- **Task seam (#51).** Concurrent-pattern joins, the grapheme blocking timeout, and in-flight lease renewal go through `application::runtime::task_seam`. Nothing is installed in production, so those calls still use Tokio. A simulation installs a hook and the same calls become scheduler tasks. While that hook is installed, lifecycle delivery takes the free permit with `try_lock` so Tokio's fair mutex queue cannot stall the single-threaded scheduler. Public pipeline and engine APIs are unchanged.
- **Outbox claim (#52).** `claim_pending` takes a soft lease. Settlement checks the claim fence, so a publisher whose lease expired cannot mark a row another worker has claimed.
- **Enqueue inside the caller's SQLite transaction (#52).** `enqueue_on`, `enqueue_on_connection`, and `SqliteSession::enqueue_with` write the job and its outbox row on a transaction the caller owns. Commit and rollback stay with that caller.
- **Full jitter on retry backoff (#52).** The delay is drawn from the full backoff window. The simulator seeds the draw so a replay stays deterministic.
- **Supply-chain checks (#52).** Pull requests run `cargo audit`, `cargo deny check`, gitleaks on the new commits, and fuzz targets for the untrusted parsers.

### Fixed

- **Recurring root and cadence (#54).** Materialization commits the root and the cadence in one transaction. A failed commit no longer leaves a root behind an unadvanced schedule. A retry after a lost commit acknowledgment reads the advanced cadence.

### Changed

- `stasis-rs`, `stasis-rs-macros`, and npm `stasis-wasm` are **0.18.0**. `rust-version` stays **1.94**. The macros crate's public API is unchanged. Its version stays in lockstep with `stasis-rs` because the path dependency is pinned to `stasis-rs-macros` **0.18.0**.
- **Default features are unchanged from 0.17.** `default = []`. `full` is still the 0.16 host graph, and `native` is still an alias of `full`.
- **`grapheme-runtime` 0.12.1 (#53).** The direct dependency requires `0.12.1`, so a crates.io resolve cannot pick 0.12.0. That release uses wasmer 7.4.2, wasmer-wasix 0.704, and ruzstd 0.9.1.
- **`locus-sqlite-adapter` 0.1.1 (#53).** The SQLite feature requires `0.1.1` (rusqlite 0.43, `libsqlite3-sys` 0.40).
- **Compatible dependency floors (#52).** `serde_json` 1.0.157, `lettre` 0.11.26, `zstd` 0.13.6, `zstd-safe` 7.4.2, `curve25519-dalek` 5.1.0, `rskafka` 0.6, `heapless` 0.9.4, and the current `rustix` line. SurrealDB stays **4.1.0**.

### Security

- `libsqlite3-sys` 0.35.0 and `ruzstd` 0.8.3 are gone (#53). `cargo audit` still reports `crypto-bigint` 0.5.5, `curve25519-dalek` 4.1.3, and `rsa` 0.9.10 through SurrealDB 4.1.0 and `jsonwebtoken` 11. No published SurrealDB release clears them. `cargo deny` also reports `chrono` and `chrono-tz` as unmaintained. This release does not ignore those advisories.

## [0.17.1] - 2026-12-14

### Fixed

- **Provider retries (#48).** A prompt or tool-loop job treats HTTP 429 and 5xx, and a connection failure, as a retryable attempt. The job's `max_attempts`, backoff, and an integer `Retry-After` still apply. An HTTP-date `Retry-After` falls back to the job backoff. A 4xx other than 429, a policy violation, and any error that does not name a transient HTTP status stay fatal. The OpenAI-compatible HTTP transport keeps the status on the error when the body only has `error.message`. The `genai` client does not attach a status, so those failures stay fatal unless the message contains a clear `http 503`, `status=503`, or the same for 429 and other 5xx.
- **Job lease renewal (#48).** While a handler is running inside a Tokio runtime, the worker extends that job's lease at one third of the lease (at least one second) and once more before commit. Renewal stops when the handler is dropped, the job is cancelled, or the execution grant is no longer valid, so a stale owner cannot commit. This is the job lease, not a cluster-node heartbeat. `process_once` still returns `Ok` when the commit is stale; the persisted job is the authority. Wasm builds, and a caller that is not inside a Tokio runtime, do not renew in the background. They still heartbeat once before commit.
- **Durable producer ids (#48).** `RuntimeSdk::sqlite_file` and native Surreal (`RuntimeFactory` / `RuntimeSdk::surreal_kv`) allocate `{prefix}-{n}` from the database, including after a process restart. SQLite raises `runtime_id_alloc` to the highest existing numeric suffix before issuing the next id, so a file written by the old in-memory counter is not reused. An explicit `with_id_generator`, in-memory runtimes, `:memory:` SQLite, and `stasis-sim`'s `AtomicIdGenerator::new(1)` are unchanged. Native Surreal reserves 64 ids at a time under the allocator lock and hands them out without another query, so the counter claim does not run beside another task's job transaction on the same connection. A restart continues after the reserved high-water mark, which can skip ids that were reserved but not used. When `stasis_id_alloc:sequence` is missing, the first reservation starts after the highest `{prefix}-{n}` already stored. SurrealKV allows one open process at a time. Wasm Surreal still uses the process-local counter. `IdGenerator::allocate` is a default method that calls `try_next_id`. Native Surreal's `try_next_id` returns an error so a sync call cannot skip the durable counter. No schema migration: SQLite already has `runtime_id_alloc`, and Surreal creates `stasis_id_alloc:sequence` on the first allocation.

### Changed

- `stasis-rs`, `stasis-rs-macros`, and npm `stasis-wasm` are **0.17.1**. `rust-version` stays **1.94**. The macros crate's public API is unchanged. Its version stays in lockstep with `stasis-rs` because the path dependency is pinned to `stasis-rs-macros` **0.17.1**.

## [0.17.0] - 2026-12-14

### Added

- **Receive endpoints, services, and one-commit admit (ADR-0013, #44).** `JobStore::admit_inbound` writes the inbound receipt and the job in one transaction. `StasisRuntimeBuilder::receive_endpoint` and `.consumer().from(...)` register a typed consumer when the runtime is built. A second handler for the same job type is an error. `with_service` / `ctx.service::<T>()` is the handler's dependency map. In-memory and RabbitMQ listeners ack only after that commit. Poison bodies are rejected without requeue.
- **HTTP receive, poison records, and `requires` (ADR-0014, #45).** Feature `transport-http` (native only) exposes `RuntimeSdk::http_router`. Mount it, or set `listen` and let `serve_inbox` bind it. The response is `202` with the job id only after admit. `Idempotency-Key` is required. A duplicate key returns the same job id. A bad request is 4xx and is not admitted. A store or capacity failure is `503` with `Retry-After`. `requires::<T>()` fails `build` when that service was not registered. A poison rejection also writes a capped poison row. `list_poison_records` reads it. The dashboard shows it at `/inspect/poison`.
- **Durable `ctx.step` (ADR-0015, #46).** `ctx.step(name, |step| async move { ... })` stores a successful result under the job id, generation, and step name. A later entry, including after `wait_for`, a retry, or a crash, returns the stored value and does not run the closure. `step.key()` is stable across that re-run so a provider can use it as an idempotency key. A closure error stores nothing. The same step name twice in one attempt is fatal. Succeeded and canceled jobs drop step rows. A dead-lettered job keeps them. `replay_dead_letter_resetting_steps` drops them and changes the provider key. This is not an event-sourced replay: the handler still starts from the top and substitutes by name.
- **`stasis-sim` job-state spec.** Each simulated step has to land in the set of states allowed by `stasis-sim/src/model.rs` (lifecycle, leases, fencing, retries, schedules, waits and signals, cancellation, idempotency). The check runs in the fixed pull-request seeds and the nightly seed set. `STASIS_SIM_PLANT=1` distorts one observation so the check fails; it is off unless that variable is set. A lost commit or crash, when a fault flag is on, stays in the allowed set.
- **`stasis-sim` faults.** `FaultPlan` injects seeded SQL faults (error before commit, commit-then-lost-ack, latency, timeout), worker crashes that rebuild on the same store, a lossy outbox (drop, duplicate, reorder, delay), a scripted tool-loop LLM, and forward clock jumps or stalls. `SqliteSession` takes an optional `SqlFaultHook` that stays unset in production. New checks live in `stasis-sim`'s `oracles` module: no lost job, no double success, monotonic attempts, one live lease holder per fence, outbox delivery, and idempotency under lost acks. Each check has a planted bug that is off unless a test turns it on. A failure names the seed and the invariant. The fixed PR seeds and the nightly seed set both run the faults. The spec model still runs after every step.

### Changed

- **Breaking: default features are empty.** `default = []`. The 0.16 `native` bundle is the new `full` feature. `native = ["full"]`, so `features = ["native"]` and `stasisd` keep the previous graph.
- **Breaking: `http-client` gates `reqwest`.** Webhook delivery and the cluster HTTP forwarder compile only when `http-client` is on. `transport-http`, `llm-openai-http`, `llm-genai`, and `dashboard` enable it. `http-wasm` is an alias of `http-client`. Default endpoint routing attaches the webhook transport only when that client is compiled in.
- **Breaking: `locus` gates Locus memory.** `locus-core-rs` and `locus-sdk` are optional. `full` enables `locus`, `locus-sdk/genai-provider`, and `locus-http` (`system1_endpoint`). `locus-persist` enables `locus`. The `ai` feature does not pull Locus.
- **Breaking: `dashboard` no longer forces stores.** It no longer enables `grapheme-host`, `surreal-native`, `sqlite`, or `env-fs`. The default dashboard backend is in-memory. `STASIS_DASHBOARD_RUNTIME_BACKEND=sqlite` or a Surreal backend needs that feature; otherwise the process logs a line and stays in memory.
- **Security floors moved behind the features that pull those crates.** `portable-floors` (`crossbeam-epoch`, `chacha20`) is on `surreal` and `grapheme`. `tls-floors` (`rustls`, `rustls-webpki`, `webpki-roots`, `webpki-root-certs`, `h2`) is on `dashboard`, `transport-http`, `llm-genai`, and, through `native-floors`, on `surreal-native` and `grapheme-host`. `native-floors` also pins `ammonia`, `ctutils`, and both `spin` lines. The direct `quinn-proto` pin is gone: the `full` graph does not depend on it. The unused `regex` dependency is gone.
- `stasis-rs`, `stasis-rs-macros`, and npm `stasis-wasm` are **0.17.0**. `rust-version` stays **1.94**. SurrealDB stays **4.1.0**. `stasis-wasm` enables the new `locus` feature so browser memory keeps compiling.

### Migration

```toml
# 0.16 default graph
stasis-rs = { version = "0.17", features = ["full"] }
# equivalent:
# stasis-rs = { version = "0.17", features = ["native"] }
```

| Need | Feature |
| --- | --- |
| Nothing extra (in-memory kernel, wasm32) | default |
| Previous `cargo add stasis-rs` | `full` or `native` |
| SQLite jobs | `sqlite` |
| Embedded SurrealDB | `surreal-native` |
| Remote SurrealDB | `surreal-ws` |
| Dashboard UI | `dashboard` (add `sqlite` or `surreal-native` for those backends) |
| Outbound HTTP (webhooks, cluster forward, OpenAI HTTP) | `http-client` |
| HTTP receive listener | `transport-http` |
| `genai` chat | `llm-genai` |
| OpenAI-compatible HTTP chat, including wasm | `llm-openai-http` |
| Locus memory | `locus` |
| `system1_endpoint` | `locus-http` (in `full`) |
| Browser / remote Locus store | `locus-persist` |
| Grapheme guest / native host | `grapheme` / `grapheme-host` |
| `.env` files | `env-fs` |
| RabbitMQ / Kafka | `transport-rabbitmq` / `transport-kafka` |
| OpenTelemetry | `otel` |

`with_locus_memory()` returns an error when `locus` is off. `STASIS_DASHBOARD_LOCUS_MEMORY` is ignored in that build and the process logs why.

### Security

- Floors that remain active under `full`: `tokio` 1.54.1, `rustls` 0.23.46, `rustls-webpki` 0.103.16, `webpki-roots` 1.0.10, `webpki-root-certs` 1.0.11, `h2` 0.4.16, `ammonia` 4.2.4, `crossbeam-epoch` 0.9.20, `ctutils` 0.4.4, `chacha20` 0.10.2, `spin` 0.9.9 / 0.10.1, and `rkyv` 0.8.17 / `enumset` 1.1.13 with `grapheme-full`.
- `quinn-proto` is no longer a direct dependency. Confirm with `cargo tree -e normal,build -p stasis-rs --features full` that it is absent and that the crates above are not below those floors.

## [0.16.0] - 2026-12-11

### Added

- **Idempotent `enqueue_job`.** `TypedEnqueueBuilder::idempotency_key` returns the existing job id on a repeat key and does not insert a second row. The key is global. The stored payload, queue, and schedule stay as they were on the first enqueue. In-memory and SQLite (including the Durable Object executor) decide this inside one lock or transaction. SurrealDB looks the key up and then inserts. A concurrent pair on Surreal can still create two rows.
- **`RuntimeSdk::worker`.** `stasis.worker().queues(["default", "payments"]).concurrency(n).idle_backoff(duration).run().await` recovers stale leases, materializes due cron rows, leases one job per queue, publishes the outbox, and sleeps when a pass finds nothing. `handle()` returns a `WorkerHandle` whose `shutdown()` stops the loop after the current `process_once`. Due times use the injected clock. Native builds spawn one task per worker. On `wasm32` the same loop stays on the calling task, because store futures there are not `Send`.
- **`RuntimeSdk::recurring`.** `stasis.recurring::<T>(id, cron, payload).timezone(tz).await` upserts a typed schedule, computes `next_run_at`, and does not ask the caller for lease fields. `register_recurring` is unchanged.
- **Enqueue `.delay(Duration)`.** Sets the schedule to the runtime clock plus that duration. A later `.scheduled_at` replaces it, and the reverse is also true.
- **`JobConsumeError::Retry { after, message }`.** Counts as an attempt. `after: Some(duration)` waits that long. `None` uses the job backoff. `From<anyhow::Error>` maps `?` onto this retry. `From<StasisError>` is still a port error.
- **`stasis::async_trait`** re-exports the `async_trait` attribute.
- **`ai` feature and `StasisRuntimeBuilder::with_ai()`.** Prompt, tool-loop, agent, memory, orchestration, and workflow handlers register when the feature is on or when the builder calls `.with_ai()`. Those payload types implement `StasisJob`, and the built-in handlers accept both the raw document and the typed envelope.
- **`stasis-sim` op `EnqueueIdempotent`.** Every script inserts one key twice and checks that a key belongs to one job.
- **Native CI.** `.github/workflows/native.yml` runs clippy's clock lint, the dashboard/llm library and integration tests, and a fixed release-mode DST seed set on every pull request. A nightly schedule runs a larger seed set and uploads `dst-failure.txt` when a seed fails. `wasm.yml` is unchanged.
- **`stasis-sim` (publish = false).** Dev-only deterministic simulation of one node: sim clock, per-subsystem seeds, an op script, and the same script against in-memory, native SQLite, and the Durable Object executor. Memory versus SQLite (and the executor) is the differential oracle. `DST_SEED` replays one seed. Fault injection is a stub on the script runner so a later phase can drop, crash, and delay without a new driver.
- **Injectable clock and id generator.** `StasisRuntimeBuilder::with_clock` / `with_id_generator` and `RuntimeSdk::clock`. `process_once` and `publish_pending_events` read that clock instead of `Utc::now()`. After `recover_stale`, the same clock is read again so a zero-delay retry scheduled during recovery is due in that tick.
- Job handlers, cluster and delivery use cases, identity and locus stores, the HTTP cluster forwarder, and trace ids take the runtime clock or a per-instance sequence instead of `Utc::now()` and process-global counters. The default builder still uses `SystemClock` and `AtomicIdGenerator` starting at 1.
- `list_by_state`, `list_expired_leases`, and recurring `list` / `lease_due` return rows sorted by id.
- Clippy `disallowed_methods` rejects `Utc::now`, `SystemTime::now`, and `Instant::now` outside `SystemClock`, metrics durations, and explicit allows.

### Changed

- `stasis-rs` and npm `stasis-wasm` are **0.16.0**. `rust-version` stays **1.94**. `stasis-rs-macros` stays **0.1.0**.
- **SurrealDB 4.1.0.** `surrealdb` and `surrealdb-types` move from **=3.0.5** to **=4.1.0**. Two `LIMIT` queries now `ORDER BY id` before the limit: continuation lookup by child job, and the identity-context relationship cap. SurrealDB 4 returns an arbitrary subset for `LIMIT` without `ORDER BY`; `id` keeps the lowest record ids, which is the 3.x key order. Transaction `RETURN` values were already the last statement before `COMMIT`. Top-level `LET $parent` and the SDK parameter `$parent` still bind. SurrealDB 4 only refuses those names on a `LET` inside a block, function, or closure.
- **Grapheme 0.12.0.** `grapheme-sdk`, `grapheme-compiler`, `grapheme-wasm`, and `grapheme-lsp` move from **0.7.2** to **0.12.0**. Transitive `grapheme-artifact` is **0.6.0** and `grapheme-aot-container` is **0.12.1**. Grapheme uses SurrealDB **4.1.0**, the same copy as Stasis and `locus-surreal-adapter` 0.2.0, so the lockfile has one SurrealDB and no longer contains **3.0.5**.
- **Locus 0.5.3 / adapter 0.2.0.** `locus-core-rs` is pinned to **=0.5.3**. `locus-sdk` stays **=0.5.1**. `locus-sqlite-adapter` stays **0.1.0**. `locus-surreal-adapter` moves from **0.1.1** to **0.2.0** and uses SurrealDB **4.1.0** (`locus-core-rs` **^0.5.3**). The Rust connect API is unchanged. Core function signatures are unchanged; SurrealQL tag lookup no longer uses `HAVING` or `DISTINCT`. The `wasm` feature enables `kv-surrealkv` instead of `kv-indxdb`. Browser persistence is SurrealKV in the origin private file system (`surrealkv://<name>`). `indxdb://<name>` still opens that engine. The first open of either scheme copies an IndexedDB database of the same name and leaves the IndexedDB database in place. A persistent browser database has to be opened from a dedicated worker, one tab at a time. Embedded adapter connections honor `SURREAL_EXPERIMENTAL_UPGRADE_FROM_3X=true` (or `1`). Durable Object storage stays SQLite (`SqlExecutor`) and does not use this adapter.
- Crate description and keywords, and the crate docs, describe durable jobs and workflows. LLM and agent work is one job kind.
- **Breaking:** `StasisRuntimeBuilder::new` and `RuntimeSdk::in_memory` / `sqlite_file` / `surreal_*` no longer register agent, memory, prompt, tool-loop, orchestration, or workflow handlers. Call `.with_ai()` or enable the `ai` feature. `stasisd` and the dashboard call `.with_ai()` so those programs keep the handlers. Cluster control handlers still register by default.
- **Breaking:** `JobExecutionOutcome::RetryableFailure` has `retry_after_ms: Option<u64>`. It is skipped when empty, so stored receipts without the field still decode.

### Security

- Existing manifest floors stay (`tokio` 1.54.1, `rustls` 0.23.46, and the rest listed under 0.15.0). The lockfile's `ammonia` copy moved from 4.2.4 to 4.2.6, still above the 4.2.4 floor. There is no `cargo deny` or `cargo audit` config in the repo. `cargo audit` 0.23.0 reports no advisory against `surrealdb` 4.1.0. `locus-surreal-adapter` 0.2.0 and Grapheme 0.12.0 both resolve that 4.1.0 copy, so the lockfile no longer contains `surrealkv` 0.21.4 (RUSTSEC-2026-0452, patched in >=1.2.0) or SurrealDB 3.0.5 (RUSTSEC-2026-0453 and RUSTSEC-2026-0454). The only `surrealkv` is 1.4.0, from SurrealDB 4.1.0. `rsa` 0.9.10 and `ruzstd` 0.8.3 are unchanged. `object_store` 0.14.2, via `surrealdb-core` 4.1.0, adds `quick-xml` 0.41.0 beside the existing 0.42.0; `cargo audit` does not report it. No advisory ignore was added.

### Notes

- **SurrealDB 3.x stores.** A 3.x datastore does not open on 4.1 until it is upgraded. Stop every writer and take a `surreal db export` (or a copy of the data directory) first. The in-place upgrade is one-way: start the datastore once with `SURREAL_EXPERIMENTAL_UPGRADE_FROM_3X=true` on a SurrealDB 4.1 server, or, for an embedded engine, `Config::datastore_option("experimental_upgrade_from_3x", true)`. A path query parameter does not set that option, and an embedded engine does not read the environment variable. Stasis opens `surrealkv://` with `connect` and does not pass the option, so upgrade the directory before pointing `SurrealKv` at it. Later starts omit the flag. A 3.x build cannot open the upgraded store. Restoring the export into a new 3.x datastore is the way back, and it drops writes made on 4.1. `mem://` databases used by tests are empty and need nothing. `locus-persist` uses `locus-surreal-adapter` 0.2.0 on SurrealDB 4.1.0. Browser storage is SurrealKV in the origin private file system. `indxdb://<name>` is still accepted and opens that engine; the first open of `surrealkv://<name>` or `indxdb://<name>` copies an IndexedDB database of the same name and leaves the IndexedDB database in place. A persistent browser database has to be opened from a dedicated worker, one tab at a time. The adapter passes `experimental_upgrade_from_3x` when `SURREAL_EXPERIMENTAL_UPGRADE_FROM_3X` is `true` or `1`. Stasis's own job-store `surrealkv://` connect does not.
- Surreal SQL still uses database `time::now()` as the trusted commit clock inside the transaction (`execution_transactions.surql.rs` and the job-store statements). That clock is not simulatable. Surreal stays on parity tests.

## [0.15.0] - 2026-10-14

### Added

- **SQLite and Durable Object memory.** `.with_locus_memory()` follows the runtime backend. In-memory stays in memory. Native SQLite uses `locus-sqlite-adapter` 0.1.0 on the job database (migration v4: `temporal_node`, `calibration`, `sync_checkpoint`, `semantic_tag_index`). Surreal uses the database the runtime already opened. Durable Objects keep the `SqlExecutor` store, because the adapter does not build for `wasm32`.
- **SQLite identity on the runtime.** A SQLite runtime attaches `SqliteIdentityMemoryStore` when the builder does not set one. A Surreal runtime attaches `SurrealIdentityMemoryStore`. The in-memory runtime still waits for `.with_identity_memory_store`. `SqliteIdentityMemoryStore` talks to `SqlExecutor`, so native rusqlite and the Durable Object bridge share one implementation.
- `StasisDurableSqlite.store_memory`, `recall_memory`, `upsert_identity`, and `identity_context`. Those rows survive rebuilding the kernel on the same SQLite database.

### Changed

- `stasis-rs` and npm `stasis-wasm` are **0.15.0**. `rust-version` is **1.94** (Grapheme 0.7.2). `stasis-rs-macros` stays **0.1.0**.
- **Grapheme 0.7.2.** `grapheme-sdk`, `grapheme-compiler`, `grapheme-wasm`, and `grapheme-lsp` move to **0.7.2**. `grapheme-artifact` stays **0.3.0**. Grapheme's host stack is sqlx **0.9** (`libsqlite3-sys` `>=0.30.1, <0.38`), so it links the same sqlite as `rusqlite` 0.37 / `libsqlite3-sys` 0.35. The `vendor/sqlx-sqlite` patch is gone, and so is the `grapheme-runtime` wasm clock patch: upstream skips `@timeout` on `wasm32-unknown-unknown` instead of panicking in `Instant::now`. `websearch`, `reqwest` 0.11, `rustls-webpki` 0.101, and `webpki-roots` 0.25 leave the tree.
- **Locus 0.5.2 / 0.5.1.** `locus-core-rs` is pinned to **=0.5.2** and `locus-sdk` to **=0.5.1**. `locus-sqlite-adapter` stays **0.1.0**. `locus-surreal-adapter` stays **0.1.1**.
- Native SQLite still depends on `locus-sqlite-adapter` 0.1.0 and `rusqlite` 0.37 (`bundled`). The adapter opens its own connection: file paths share the job database file, and in-memory sessions use a shared-cache URI. Identity and Stasis migrations stay on `SqliteSession`. The Durable Object store still applies migration v4 through `SqlExecutor`. `locus-durable-object` 0.1.0 is a private npm package; the SQL layout matches the published SQLite adapter.

### Security

- Manifest floors stop a crates.io consumer from staying on a vulnerable release that the old ranges still allowed: `tokio` **1.54.1** (RUSTSEC-2026-0386; 1.54.0 is yanked, RUSTSEC-2026-0384), `rustls` **0.23.46**, `rustls-webpki` **0.103.16** (RUSTSEC-2026-0382), `webpki-roots` **1.0.10** (RUSTSEC-2026-0381), `webpki-root-certs` **1.0.11**, `h2` **0.4.16**, `quinn-proto` **0.11.18**, `ammonia` **4.2.4**, `crossbeam-epoch` **0.9.20**, `ctutils` **0.4.4**, `rkyv` **0.8.17** (with `grapheme-full`), and non-yanked `chacha20` **0.10.2**, `spin` **0.9.9** / **0.10.1**, and `enumset` **1.1.13**.
- `rsa` 0.9.10 (RUSTSEC-2023-0071, Marvin Attack) has no patched release. SurrealDB's `jsonwebtoken` 10 still depends on it.
- `ruzstd` 0.8.3 (RUSTSEC-2026-0344) stays because `wasmer-compiler` 7.2.1 and `ar_archive_writer` 0.5 require `object` ^0.39, which requires `ruzstd` ^0.8. The fix is `ruzstd` >= 0.9 (`object` 0.40). `quick-xml` 0.39 is not in this resolve; the only copy is 0.42.0.
- `.github/workflows/wasm.yml` already installs Node 22. There is no Node 20 workflow to bump.
- `surrealdb` and `surrealdb-types` stay pinned at **3.0.5**. 3.3.4 is inside the old `version = "3"` range, but it enlarges async state enough to overflow the default 2 MiB stack on Surreal runtime tests. Grapheme's `^3.0.5` requirement accepts this pin.

## [0.14.0] - 2026-10-03

### Added

- **High-level agent SDK for browser and Node hosts.** `createStasis`, sessions, reconnectable async event streams, lifecycle snapshots, cancellation, idempotent operation IDs, and safe/unsafe replay policy wrap the WASM runtime while preserving access to the raw client.
- **Schema-native tools.** TypeBox schemas infer callback inputs directly; TypeBox, Zod, Valibot, and generic adapters can parse inputs immediately before execution while Stasis retains JSON Schema validation for the model-facing contract.

### Changed

- npm `stasis-wasm` is **0.14.0** and exports the SDK from `stasis-wasm/sdk` for browser ESM, Node ESM, and Node CommonJS consumers.
- Host tool callbacks support structured errors, configurable deadlines, abort signals, and runtime-backed job cancellation.

## [0.13.0] - 2026-09-26

### Added

- **Memory reflex (`workflow.stasis.memory.reflex`).** `MemoryOperations::reflex` turns a stimulus into a bus envelope (`dispatch`, `ignore`, or `escalate`) using locus-sdk `MemoryReflexService`. The default decider is the offline heuristic. A `system1Response` body applies a Laya / sys1 / Jev forward pass the host already ran. On the `native` feature, `system1Endpoint` posts the catalog to that server. The reflex does not read or write the store; runnable recall, find, aggregate, and persist hints are filled only when the gate accepts the decision. `stasis-wasm` exposes `decide_memory_reflex`.

### Changed

- **locus-sdk 0.5.0.** Pin moves from `=0.4.0` to `=0.5.0`. `locus-core-rs` stays **0.5.1**. `locus-surreal-adapter` stays **0.1.1**. Memory schema reported by `workflow.stasis.memory.schema` is **`locus-sdk.memory.v4`**, including `reflex_actions` and `decision_types`. Find, recall, explain, aggregate, transform, and evict contracts are unchanged.
- `stasis-rs` and npm `stasis-wasm` are **0.13.0**.

## [0.12.0] - 2026-09-22

### Added

- **Inbound job triggers (ADR-0012).** `RuntimeSdk::accept_inbound_json` enqueues a durable job from one document delivered by a webhook, TCP line, Kafka record, or RabbitMQ queue. `accept_inbound_job` does the same for a `StasisJob`. Duplicate `idempotency_key` values return the original job. Listeners stay outside the kernel. `AgentEventIngress` still only completes parked agent turns.
- **Typed job framework (ADR-0011).** `StasisJob::declaration` sets queue, priority, retry, and placement for `enqueue_job` and `JobContext::enqueue`. `RuntimeSdk::continue_with` / `JobContext::continue_with` register a durable continuation that inserts the child only after the parent succeeds, dead-letters, or is canceled (`ContinuationTrigger::AnyTerminal` matches all three). Already-terminal parents materialize the child immediately. Children read `parent_job_id` and `parent_output_json`.
- **`stasis-wasm` 0.12.0 agent loop.** Browser/Node hosts can run a real in-memory loop: `StasisWasmClient.create({ apiKey, model?, baseUrl? })` via `OpenAiHttpGateway` (mock `create()` kept for CI), tool-loop + Grapheme handlers, Locus in-memory memory + identity, and kernel job-store replay (`job_history` / `resume_from_history` does not re-call the LLM on succeeded jobs).
- **WASM Grapheme guest (`grapheme` without `grapheme-host`).** Published `grapheme-wasm` 0.7.1 compiles and executes workflows in-process (stdlib `core`/`json`/`csv`/`yaml`/`html`). Native process hosts keep `grapheme-host` (`grapheme-sdk` host). Honest gaps: no `grapheme:file:`, host-only ops (`http`/`sql`/…) fail in-guest, no preemptive timeout. Workspace `[patch.crates-io]` swaps `grapheme-runtime` `Instant` to `web-time` on wasm32 (`std::time::Instant::now` panics on `wasm32-unknown-unknown`).
- Portable `llm-chat` path: prompt + tool-loop handlers run with `llm-openai-http` (no `genai`) using `OpenAiHttpChatClient`.
- Crates.io publish runbook ([RELEASE.md](RELEASE.md)) and `scripts/publish-crates.sh` (dry-run by default; uses `rustup run stable` when the default toolchain is older than 1.85).
- npm publish runbook for `stasis-wasm` (`scripts/publish-npm.sh`; package is no longer `"private": true`).

### Changed

- **locus-sdk 0.4.0.** Pin stays exact (`=0.4.0`). `locus-core-rs` remains **0.5.1**. Multi-word `query_text` on recall/explain now ranks by content-term overlap (context summary, tags, raw text) over the newest 2000 scoped nodes; `strictness` sets how many terms must hit. Single-token `query_text` and `fallback_policy=never` stay on the previous path. `locus-surreal-adapter` is unchanged (0.1.1).
- **`JobContext::enqueue` uses the child declaration.** Queue, priority, retry, and placement come from `StasisJob::declaration` instead of the parent attempt. Correlation, causation, and trace still follow the parent.
- `native` / `dashboard` enable `grapheme-host` (`grapheme-sdk` host). Feature `grapheme` alone is the portable handler graph and uses `grapheme-wasm` 0.7.1 on WASM (and on slim native hosts without `grapheme-host`).
- `stasis-rs` / `stasis-rs-macros` declare `rust-version = "1.85"` (edition 2024). docs.rs metadata pins the native docs graph.

## [0.11.0] - 2026-09-17

### Added

- **WASM kernel profile (ADR-0009, Accepted).** `stasis-rs` compiles to `wasm32-unknown-unknown` with `--no-default-features`. Native process hosts stay on a `native` default-feature bundle (`dashboard`, `surreal-native`, `llm-genai`, `grapheme`, `env-fs`). CI gate: `.github/workflows/wasm.yml`. See [docs/design/wasm-target-phase-plan.md](docs/design/wasm-target-phase-plan.md).
- **WASM in-memory runtime smoke (W2).** `tests/wasm_kernel_smoke.rs` proves `StasisSdk` register/invoke with `MockLlmGateway` and one typed `RuntimeSdk` job completion on native and `wasm32-unknown-unknown` (Node `wasm-bindgen-test` harness). Wall/monotonic clocks on wasm use `web-time` so `SystemTime`/`Instant` do not panic.
- **OpenAI-compatible HTTP LLM gateway (`llm-openai-http`).** `OpenAiHttpGateway` implements `LlmGateway` against the OpenAI Chat Completions spec (`POST /v1/chat/completions`) using `reqwest` (`fetch` on wasm32, rustls on native). Works with OpenAI, Groq, OpenRouter, Ollama `/v1`, and other compatible servers without `genai`.
- **WASM HTTP adapters (`http-wasm`).** Webhook publisher and cluster command forwarder compile on `wasm32-unknown-unknown` via `reqwest`/`fetch`. Native HTTP paths are unchanged.
- **WASM remote Surreal (`surreal-ws`).** Job/outbox/identity adapters compile with `protocol-ws` only (`wss://` / `ws://`). `SurrealKv` / `surreal-native` stay off wasm32.
- **WASM Locus memory plane.** In-memory store + recall jobs run under the WASM harness. Opt-in `locus-persist` wires `locus-surreal-adapter` for `indxdb://`, `mem://`, and remote `wss://` (Stasis does not reimplement STTP).
- **`stasis-wasm` bindings crate (W5).** Optional workspace `cdylib` with `version()`, `StasisWasmClient::create()`, register/invoke, and ping enqueue/process. Not published yet.
- **`stasis-wasm` npm package.** `wasm-bindgen` artifacts for bundlers (`pkg/`) and Node (`pkg-node/`), with TypeScript types and a Node smoke test. Still `"private": true` (not on the npm registry).

### Changed

- **Default features now mean something.** `default = ["native"]`. `--no-default-features` is a slim in-memory kernel (no dashboard, genai client, Grapheme host, SurrealKV, or dotenv/file secrets). Existing `cargo add stasis-rs` consumers keep today's native graph.

### Migration

```toml
# Native process hosts (same graph as 0.10.0 `cargo add stasis-rs`)
stasis-rs = "0.11"

# Slim WASM / embed kernel
stasis-rs = { version = "0.11", default-features = false }
# optional:
# features = ["llm-openai-http", "http-wasm", "surreal-ws", "locus-persist"]
```

On 0.10.0, `--no-default-features` still pulled most native crates (they were unconditional). On 0.11.0 it is a true slim kernel — enable `native` or specific opt-ins. Do not enable `native` / `dashboard` / `surreal-native` / `llm-genai` / `grapheme` on `wasm32-unknown-unknown`.

### Notes

- `stasis-wasm` remains workspace-optional (`publish = false`); browser hosts can depend on `stasis-rs` `--no-default-features` until bindings are published.
- Medousa (or a fixture browser host) adoption is an external consumer step.
- Cookbook: [embed Stasis in a browser host](docs-book/src/cookbook/embed-stasis-browser-host.md).

## [0.10.0] - 2026-08-28

### Added

- **Runtime-neutral federated job contract (ADR-0010).** Optional `ProvenanceRef` input/output lineage replaces mandatory STTP fields (STTP retained via `SttpProvenanceAdapter`). Signed `RemoteJobEnvelope` carries job type, content-addressed payload descriptor, idempotency/correlation/causation, deadline, origin authority, terminal-delivery endpoint, and placement. Per-job `PlacementConstraints` are matched atomically in `JobStore::lease_due`. Fenced `OwnershipHandoffStore` (reserve/commit/abort) prevents dual execution of a resource generation. `BlobTransferPort` keeps artifacts out of band; `FederatedDeliveryPort`/`FederatedIngressPort` move signals and terminal results across independent runtimes without a shared DB.

### Changed

- **Job lineage fields are optional and scheme-neutral.** `NewJob` / `Job` / `RuntimeEvent` no longer require `sttp_input_node_id: String`. Use `input_provenance: Option<ProvenanceRef>` and `output_provenance: Option<ProvenanceRef>` (STTP helpers: `ProvenanceRef::sttp(...)`, `Job::sttp_input_node_id()`, `NewJob::with_sttp_input_node_id(...)`).
- **Successful execution is scheme-neutral.** `JobExecutionOutcome::Success` now carries `output_provenance: Option<ProvenanceRef>`; typed generic jobs use CAS output provenance instead of fabricating STTP ids. Job attempts and durable outbox events persist structured provenance while retaining STTP compatibility columns.
- **Placement is first-class on every job.** `NewJob` / `Job` include `placement: PlacementConstraints` (default unrestricted).
- **Workers can declare placement capabilities.** `JobStore::lease_due` takes `&WorkerCapabilities`; `RuntimeSdk::process_once_with_capabilities` and the backend equivalents expose the same contract. Existing `process_once` remains the unrestricted compatibility path.
- **Federated ingress authenticates every message type.** Remote jobs, signals, and terminal results have canonical signing/verification helpers. The reference in-memory bus requires registered verification keys, rejects expired/tampered work, and deduplicates deliveries.
- **Placement and handoff claims are enforced atomically.** Surreal lease CAS includes the selected placement representation; in-memory ownership handoff reservation performs conflict-check and insert under one state lock.

### Migration

```rust
use stasis::domain::runtime::placement::{PlacementConstraints, WorkerCapabilities};
use stasis::domain::runtime::provenance::ProvenanceRef;

// Before
NewJob {
    // ...
    sttp_input_node_id: "sttp:in:1".into(),
    // ...
}

// After
NewJob {
    // ...
    input_provenance: Some(ProvenanceRef::sttp("sttp:in:1")),
    placement: PlacementConstraints::default(),
    // ...
}

// Leasing
job_store
    .lease_due("default", "worker-1", now, 30, &WorkerCapabilities::any())
    .await?;

// Runtime facade worker placement
runtime
    .process_once_with_capabilities("default", "worker-1", &worker_capabilities)
    .await?;

// Successful generic handler outcome
JobExecutionOutcome::Success {
    output_provenance: Some(ProvenanceRef::cas(output_digest)),
    execution_id: Some(execution_id),
    diagnostics: None,
}
```

### Notes

- Surreal job/outbox rows keep STTP string columns for compatibility and populate them from the STTP adapter when scheme is `sttp`.
- `InMemoryFederatedBus` requires `register_verification_key(key_id, key)` before accepting signed federation messages.
- See `docs/adr/ADR-0010-federated-job-contract.md` and `docs/design/federated-job-contract.md`.

## [0.9.4] - 2026-08-25

### Changed

- **Locus 0.5.1 / locus-sdk 0.3.1** — `locus-core-rs` bumped to **0.5.1** and `locus-sdk` to **0.3.1**. Pulls `SttpDocumentBuilder` for strict canonical STTP composition (shallow content-slice merge, metadata-driven provenance/envelope, finalized metrics, `render_canonical()`), with round-trip coverage through `TreeSitterValidator` + `StrictTypedIr`.

### Notes

- Native defaults unchanged (`genai-provider` + `http-providers`).
- Stasis prompt/session memory helpers still emit STTP via existing templates; adopting `SttpDocumentBuilder` for `render_prompt_response_sttp_node` / `render_session_summary_sttp_node` is a follow-up (wire-format shift away from `⏣0` tagged templates).

## [0.9.3] - 2026-08-23

### Changed

- **Locus 0.5.0 / locus-sdk 0.3.0** — `locus-core-rs` bumped to **0.5.0** and `locus-sdk` to **0.3.0**. Pulls WASM compilation support (in-memory stores, parsing, and services on `wasm32-unknown-unknown`), the `surreal-runtime` feature gate for native Surreal filesystem hosts, and SDK feature splits (`http-providers`, `testing`) so browser builds can opt out of `reqwest`/`genai`.

### Notes

- Native Stasis defaults keep `locus-sdk` default features (`genai-provider` + `http-providers`).
- Locus's separate `locus-wasm` / `locus-surreal-adapter` crates enable IndexedDB (`kv-indxdb`) and remote WS Surreal clients in browser hosts; Stasis still runs the native in-memory Locus bootstrap via `.with_locus_memory()`.

## [0.9.2] - 2026-08-22

### Changed

- **Grapheme 0.7.1** — `grapheme-sdk`, `grapheme-compiler`, and `grapheme-lsp` bumped to **0.7.1**. Default Stasis build now opts into Grapheme's lean host profile (`default-features = false`, `features = ["host"]`) and drops the unused `grapheme-lsp` dependency from the default graph (Stage B / AOT container no longer pulled transitively).

### Notes

- Enable `dashboard-lsp` when you need the Grapheme language server wired into the dashboard build.
- `grapheme-full` still opts into extended stdlib modules (`data`, `pdf`, `image`, `plot`, `media`) and Stage B.

## [0.9.1] - 2026-08-22

### Changed

- **Grapheme 0.7.0** — `grapheme-sdk`, `grapheme-compiler`, and `grapheme-lsp` bumped to **0.7.0**. Brings executable parameters / tagged `using` scopes (RFC-0004) and Stage B slim Wasm AOT / host-fulfillment paths (RFC-0005). Default Stasis build stays lean (`default-features = false`); use `grapheme-full` for extended stdlib modules (`data`, `pdf`, `image`, `plot`, `media`).

### Notes

- Grapheme 0.7 requires **Rust 1.92+** (edition 2024).
- Stage B Wasix sandbox remains opt-in upstream (`wasix-runtime` / `prefer_stage_b_wasix`); Stasis continues to execute via the in-process SDK path by default.

## [0.9.0] - 2026-08-15

### Added

- **Typed jobs, durable waits, and fenced resource leases.** `StasisJob` / `JobConsumer` enqueue via `runtime.enqueue_job(payload).queue(...).retry(...).send().await`. Handlers receive `JobContext` (`heartbeat`, `progress`, `publish`, `enqueue`, `wait_for`). `wait_for` is re-entrant (`Deferred`); `runtime.signal` resumes waiters. `runtime.cancel` marks non-terminal jobs `Canceled` and trips in-flight watches. Resource leases (`acquire_lease` / `renew_lease` / `release_lease` / `transfer_lease` / `force_acquire_lease` / `validate_fence`) carry a generation fencing token. Raw `JobHandler::execute` and `enqueue(NewJob)` remain.

Migration:

```rust
#[derive(Serialize, Deserialize)]
struct PrepareReplica { replica_id: String }
impl StasisJob for PrepareReplica {
    const NAME: &'static str = "prepare_replica";
    const VERSION: u32 = 1;
    type Output = ();
}

runtime.register_consumer(MyConsumer)?;
runtime.enqueue_job(PrepareReplica { replica_id: "r1".into() })
    .queue("replicas")
    .retry(RetryPolicy::exponential(8))
    .send()
    .await?;
```

- **Job lifecycle recovery.** Expired `Leased`/`Running` jobs are recovered as retryable failures (attempt consumed, backoff, dead-letter at `max_attempts`). `JobContext::heartbeat` extends `lease_expires_at`. `JobHandler` / `JobConsumer::on_lifecycle` fires after persist for success, defer, retry, dead-letter, and cancel. `RuntimeSdk` adds `recover_stale`, `fail`, `delete` (terminal only), and `replay_dead_letter`. `cancel` completes pending durable waits and emits `JobCanceled`. `stasisd` sweeps stale leases before processing.

Migration:

```rust
async fn consume(&self, job: PrepareReplica, ctx: JobContext) -> JobResult<()> {
    mark_pending(&job)?;
    ctx.wait_for::<ReplicaReady>().correlated_by(&job.replica_id).await?;
    mark_finishing(&job)?;
    Ok(())
}

async fn on_lifecycle(&self, job: &Job, event: &JobLifecycleEvent) -> Result<()> {
    match event {
        JobLifecycleEvent::Succeeded => mark_done(job),
        JobLifecycleEvent::Deferred { .. } => revert_pending(job),
        JobLifecycleEvent::Canceled { .. } | JobLifecycleEvent::DeadLettered { .. } => fail_card(job),
        JobLifecycleEvent::RetryScheduled { .. } => revert_pending(job),
    }
}
```

### Changed

- **Breaking: bounded provider streaming.** `AiChatClient::complete_stream`, `PromptExecutionPipeline::complete_chat_stream`, and `ToolLoopPipeline::execute_with_stream*` now take `Option<&tokio::sync::mpsc::Sender<StreamDelta>>`. The caller owns channel capacity; every delta awaits capacity. A closed receiver returns `StasisError::StreamClosed` and is not treated as a successful completion. Chat middlewares forward `complete_stream` so backpressure reaches the provider.

Migration:

```rust
let (tx, mut rx) = tokio::sync::mpsc::channel::<StreamDelta>(32);
client.complete_stream(request, options, Some(&tx)).await?;
```

### Notes

- **`stasisd` is not published to crates.io** in this release (`publish = false`); ship/run from the workspace binary.
- Resource leases recover via TTL; this release does not scan-and-release leases on cancel/fail, and `JobContext::acquire_lease` is not added yet.
- `JobState::Failed` remains unused as a persisted intermediate; retries stay `Enqueued` with a future `scheduled_at`.
- No generic inbox — `runtime.signal` and `AgentEventIngress` stay the inbound paths.

## [0.8.0] - 2026-07-22

### Added

- **Agent platform runtime contracts (ADR-0007)** — vendor-neutral ports for comms, translation, and MCP tool bridge under `ports::outbound::agent`.
- **Canonical agent envelopes** — `AgentEnvelope` kinds plus `JsonAgentMessageCodec` encode/decode (JSON v1).
- **Agent event ingress** — `AgentEventIngress` with in-memory and wait-correlating adapters; idempotent accept for grant → complete/fail/cancel.
- **Waitable external turns** — `workflow.stasis.agent_turn.waitable` parks via `JobExecutionOutcome::Deferred` until ingress completes, fails, cancels, or times out (`TurnWaitStore`).
- **MCP tool bridge** — `McpToolProvider` / `McpToolExporter`; `McpBridgedToolRegistry` merges provider tools beside local `StasisTool`s; `AllowlistedLocalMcpExporter` + recursion budget.
- **Builder DI** — `StasisRuntimeBuilder` methods: `with_agent_message_codec`, `with_agent_event_ingress`, `with_agent_transport`, `with_turn_wait_store`, `with_mcp_tool_provider`, `with_mcp_tool_exporter`, `with_mcp_export_allowlist`, and `build_with_handles()` → `McpBridgeHandles`.
- **Declarative external participants** — `AgentParticipantKindPayload::{LocalToolLoop, External}` on session participants; `endpoint_ref` / `mcp_gateway_ref` / timeout fields for external turns.
- **`stasisd` workspace crate** (ADR-0008, `publish = false`) — YAML/TOML desired-state engine: validate, reconcile managed `stasisd:<id>` schedules, filesystem watch + tick host (materialize / process / publish), `--once` / `--strict`, optional `/healthz`, systemd unit + runbook.
- **Docs** — ADR-0007/0008, epic + delivery plans, docs-book pages for platform contracts / `stasisd` / external-participant cookbook.

### Changed

- **`AgentSessionParticipantPayload`** — additive fields with serde defaults (`kind` defaults to `local_tool_loop`; `tool_name` defaults empty). Rust struct literals must set the new fields.
- **Runtime composition** — tool registry is MCP-bridged when providers are configured; waitable agent-turn handler registered with default handlers.
- **Production examples / cookbook** — `MemoryPolicyPayload` initializers include `tenant_id`, `gamma`, and `filter`.

### Notes

- **`stasisd` is not published to crates.io** in this release (`publish = false`); ship/run from the workspace binary.
- Core Stasis still ships **no vendor agent adapters** — platform builders inject codecs/gateways at the composition root.
- Turn wait store remains **process-local** in this release (including when using Surreal job backends).

## [0.7.1] - 2026-06-23

### Changed

- **Locus 0.4.2 / locus-sdk 0.2.2** — fixes semantic tag/link `null` handling in the STTP parser and SurrealDB storage (`semantic_tags` / `semantic_links` treated as absent; optional fields written as `NONE` not `NULL`).

## [0.7.0] - 2026-06-23

### Added

- **Locus 0.4.1 / locus-sdk 0.2.1** — semantic tags, semantic index, eviction policy, and memory graph primitives (canonical sync-key tag index sync on ingest).
- **`LocusMemoryStore`** — shared in-memory bundle (`NodeStore` + `SemanticIndexStore`) wired through reader, writer, and operations adapters.
- **Semantic memory** — `MemoryNode.semantic_tags` / `semantic_links`; extended `MemoryFilter` (tag/link predicates, including `indexed_tags`); recall `gamma` and `filter`; `MemoryPolicyPayload.filter` for agent-time tag-aware recall.
- **`workflow.stasis.memory.evict`** — governed deletion with modes `by_sync_keys`, `by_node_ids`, `by_filter`, `purge_session`; `dry_run` (default `true`), `force`, reference safety.
- **`workflow.stasis.memory.graph`** — session topology, lineage, and semantic link edges at read time.
- **Transform ops** — `embed_tag_backfill`, `reindex_tag_embeddings` on the semantic tag index.

### Changed

- **Memory ports** — `MemoryContextReader::graph()`; `MemoryOperations::evict()`; `MemorySchemaResponse.evict_operations`.
- **Bootstrap** — `.with_locus_memory()` initializes semantic index and wires `with_semantic_index()` on Locus ingest, find/recall, transform, and evict paths.
- **Schema version** — Locus memory schema **`locus-sdk.memory.v3`**.

## [0.6.1] - 2026-06-02

### Added

- **`grapheme-full` Cargo feature** — opt-in `grapheme-sdk/full` + `grapheme-compiler/full` for extended stdlib modules (`data`, `pdf`, `image`, `plot`, `media`).
- **Grapheme 0.6.1** — language/compiler upgrades (fragments, state machines, flow/match sugar, typed signatures, AOT paths, lint warnings).
- **`lint_warnings`** and **`description`** on workflow execution/reflection diagnostics.

### Changed

- **Grapheme deps** — `grapheme-sdk`, `grapheme-compiler`, and `grapheme-lsp` bumped to **0.6.1** (default build stays lean; use `grapheme-full` for extended modules).
- **Import guardrails** — default allowlist is `grapheme/*` with prefix wildcard matching (docs corrected).

## [0.6.0] - 2026-06-02

### Added

- **genai 0.6.5 baseline** — Bedrock, Vertex, OpenRouter, native Ollama adapter, GPT-5 / Responses improvements, prompt cache hooks, streaming capture updates.
- **`reasoning_effort` on runtime job payloads** — optional string keywords on prompt, tool-loop, agent, and orchestration payloads; branch/stage/turn/route override → pattern default (same semantics as 0.5.0 concurrent overrides).
- **`chat_options_resolver`** — keyword validation, `PromptExecutionContext` → `ChatOptions`, model suffix fallback in `GenaiChatClient`.
- **Provider docs** — [llm-providers.md](docs-book/src/llm-providers.md); orchestration patterns updated for `reasoning_effort`.
- **Roadmap:** [genai-0.6.0-runtime-upgrade-roadmap.md](docs/design/genai-0.6.0-runtime-upgrade-roadmap.md)

### Changed

- **`PromptExecutionPipeline`** — passes resolved `ChatOptions` (reasoning effort) to `AiChatClient`.
- **Groq models** — require `groq::` namespace prefix (genai 0.6.x).

### Deferred

- Built-in provider WebSearch tools (Slice 6)
- `STASIS_LLM_REASONING_EFFORT` env alias
- Full `model_hint` model routing (Track B → ~0.7.0)

## [0.5.0] - 2026-06-02

### Added

- **Concurrent tool_loop branches** — `ConcurrentBranchExecutionMode` (`prompt` / `tool_loop`) on concurrent orchestration branches; branches can run full `ToolLoopPipeline` in parallel via the existing `JoinSet`.
- **Payload helpers** — `ConcurrentBranchJobPayload::prompt(...)` and `::tool_loop(...)`; pattern-level `tool_call_mode` and `memory_policy` defaults.
- **Concurrent tool branch memory** — identity snapshot + memory recall prepend and optional store per `tool_loop` branch (`concurrent_tool_branch_memory.rs`).
- **Roadmap:** [concurrent-capabilities-0.5.0-roadmap.md](docs/design/concurrent-capabilities-0.5.0-roadmap.md)

### Changed

- **`ConcurrentPatternJobHandler`** — wires `ToolRegistry` and memory/identity deps; reports `prompt_branch_count`, `tool_loop_branch_count`, and per-branch summaries (including memory fields) in diagnostics.

### Documentation

- **Orchestration patterns** — concurrent branch execution modes, memory policy semantics, updated cookbook example.

## [0.4.0]

### Added

- **Identity model 0.4.0 foundation** — `UserEntity.preferences`, `ContactEntity`, typed `RelationshipKind` enum (`knows`, `prefers`, `delegation`, `colleague` + structural kinds), and `GetIdentityContextRequest.mode` (`Full` / `Policy` / `Cognitive`) with shared mode filtering in both identity store adapters.
- **Roadmap:** [identity-model-0.4.0-roadmap.md](docs/design/identity-model-0.4.0-roadmap.md)

### Changed

- **Runtime identity compiler** — prompt path now requests `IdentityContextMode::Cognitive` and reports contact/preference counts in diagnostics snapshots.

### Documentation

- **Identity memory layer** — documents 0.4.0 model (`ContactEntity`, `UserEntity.preferences`, `RelationshipKind`, `IdentityContextMode`), Surreal schema additions, and updated cookbook recipes.

## [0.3.0] - 2026-06-04

### Added

- **OpenTelemetry first-class observability** behind optional Cargo feature `otel` (ADR-0006, [RFC plan](docs/design/opentelemetry-integration-rfc-plan.md)).
- **`RuntimeTracing` / `RuntimeTelemetry` ports** with `NoopRuntimeTracing`, `NoopRuntimeTelemetry`, and `OpenTelemetryTelemetry::from_env()`.
- **`StasisRuntimeBuilder::with_runtime_telemetry()`** and **`with_otel_from_env()`** — wires metrics + tracing into the job loop and chat middleware.
- **`stasis::telemetry_prelude`** — frozen metric keys, span names, propagation helpers, and telemetry types.
- **Span instrumentation** for worker loop, job execution, chat completion, memory recall, outbox publish, and grapheme execution.
- **W3C trace propagation** via `RuntimeWorkflowJobBuilder::with_traceparent()` / `with_trace_context()` and job-loop parent rehydration (`STASIS_OTEL_TRACE_PROPAGATION`).
- **Dashboard HTTP trace propagation** — incoming `traceparent` headers propagate to scheduler materialization and runtime spans during dashboard actions.
- **`dashboard::bootstrap`** — shared `build_dashboard_query_service()` for the standalone binary and embedded apps (`StasisRuntimeBuilder`, optional Locus memory, OTEL, demo seed).
- **`tests/otel_runtime_parity.rs`** and **`tests/dashboard_bootstrap.rs`** — OTEL parity and production-like dashboard bootstrap coverage.

### Changed

- **Dashboard bootstrap** — `stasis_dashboard` builds the runtime via `StasisRuntimeBuilder` with full default handlers; in-memory control-plane stores are shared with the runtime.
- **Dashboard workflow execute** — saved workflow execute enqueues a `workflow.grapheme.run` job from the latest persisted revision and runs it via `process_once` (empty queue falls back to the saved workflow queue).
- **Dashboard UI honesty pass** — relabeled synthetic cluster metrics, wired endpoint trends to delivery history where available, clarified queue lanes vs persisted workflows, draft canvas node status, lineage preview disclosures, honest diagnostics provider naming, and demo-seed badge in the shell.
- **`RuntimeWorkflowJobBuilder`** now generates a W3C-style trace id by default when none is supplied (replacing the previous job-id fallback).
- **Dashboard service** — consolidated runtime and control-plane dispatch helpers to remove duplicated in-memory/Surreal match arms.

## [0.2.4]

### Added

- **`stasis::config_prelude`** — safe environment helpers: `bootstrap()`, `non_empty()`, `required()`, `with_default()`, `first_non_empty()`, `truthy()`.
- **Optional `.env` loading** via `dotenvy` (never overrides existing process env). Alternate path via `STASIS_ENV_FILE`.
- **`STASIS_SECRETS_DIR` file-backed secrets** for Vault Agent / External Secrets file mounts, plus `SecretsSource` trait for custom vault clients.
- **`.env.example`** template and [Environment Configuration](docs-book/src/environment-configuration.md) reference doc.
- Dashboard binary now calls `bootstrap()` on startup.

## [0.2.3]

### Fixed

- **`MemoryRecallResponse` and `MemoryFindResponse` now include full `nodes`** (`MemoryNode` with `raw` STTP content and metadata), matching Locus `MemoryRecallResponseDto` / `MemoryFindResponseDto` instead of returning sync keys only.
- **Memory-enabled runtime handlers** (prompt, tool-loop, agent-turn, agent-session) now **inject recalled node context into the user prompt** before LLM execution.
- Memory recall/find workflow job diagnostics now include serialized `nodes` alongside `node_sync_keys`.

## [0.2.2]

### Changed

- SurrealDB authentication now uses **root-level sign-in** (`username` + `password`) before `use_ns` / `use_db`, matching typical secured remote deployments. Replaces the 0.2.1 database-scoped sign-in behavior.

## [0.2.1]

### Added

- **`SurrealAuth`** and optional `auth` on all Surreal `RuntimeBackend` variants (`SurrealMem`, `SurrealWs`, `SurrealKv`).
- **`RuntimeBackend::surreal_mem` / `surreal_ws` / `surreal_kv`** helper constructors and **`.with_surreal_auth(...)`** chaining.
- **`RuntimeSdk::surreal_*_with_auth(...)`** helpers for authenticated remote/KV runtimes.
- Environment variables for database sign-in: `STASIS_DASHBOARD_SURREAL_USERNAME`, `STASIS_DASHBOARD_SURREAL_PASSWORD` (and example equivalents).


### Fixed

- Remote SurrealDB connections no longer skip authentication — Stasis signs in with database credentials before selecting namespace/database, avoiding privilege errors on secured deployments.


## [0.2.0]

### Added

- **`workflow.stasis.memory.find`** — durable job for predicate-based memory inventory (filter, sort, paginate) without AVEC resonance scoring.
- **`MemoryContextReader::find`** — port method backed by Locus `MemoryFindService` in the default adapter.
- Port types: `MemoryFindRequest`, `MemoryFindResponse`, `MemoryFilter`, `MemoryMetricRange`, `MemorySortField`, `MemorySortDirection`.
- **`RuntimeWorkflowJobBuilder::for_memory_find(...)`** — enqueue helper for the find workflow.

### Changed

- **`locus-core-rs`** pinned `0.2.1` → **`0.3.0`**
- **`locus-sdk`** pinned `0.1.1` → **`0.1.2`**
- **`LocusContextWriter`** — updated for `StoreContextService::new(store, validator, SttpNodeParser::new())` required by `locus-core-rs` 0.3.0.

### Breaking

- Custom **`MemoryContextReader`** implementations must implement **`find()`** in addition to **`recall()`**.

### Notes

- **Bring-your-own memory unchanged.** Wire custom backends with `.with_memory_context_reader(...)`, `.with_memory_context_writer(...)`, and `.with_memory_operations(...)`. Explicit ports still override `.with_locus_memory()` defaults.
- Embedding migration and sync coordination remain available in Locus core but are not exposed as Stasis workflow handlers in this release.
