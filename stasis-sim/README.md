# App-level simulation controls (dev only)

`stasis-sim` is unpublished and is not a dependency of the runtime. Its fixed
seed tests already exercise an independent state model and separate oracles on
memory, native SQLite and the Durable Object SQL executor (native emulation).
The interleaving suite polls cooperative tasks in a seeded order; the charge
and recurring tests cover lost step commits, runtime reconstruction and schedule
redelivery. None of these is a real multi-process or network timing test.

## Reuse the existing seams

- `SimClock::new()` starts at 2026-01-01 UTC; `starting_at(epoch)` sets an
  explicit UTC epoch. `advance(seconds)` and `jump(seconds)` only move forward.
  Inject the same `Arc` into runtime and app ports. `AtomicIdGenerator::new(1)`
  implements Stasis `IdGenerator`; share it within a run and across simulated
  reconstruction (do not reset it while durable IDs survive). For independently
  scheduled nodes, allocate disjoint ID namespaces or implement `IdGenerator`.
- `InMemoryRuntime::with_dependencies(clock, ids)`,
  `SqliteRuntime::with_dependencies(session, clock, ids)`, or
  `StasisRuntimeBuilder::with_clock(clock).with_id_generator(ids)` are existing
  production injection points. No new production feature or dependency is needed.
- `SqlFaultControl::new(clock)` plus `SqliteSession::with_fault_hook(control)`
  arms the next transaction using `control.arm(SqlFault::LostAck)` (commit then
  error), `ErrorBeforeCommit` (rollback), `Timeout { secs }` (no commit), or
  `Latency { secs }` (advance then commit). The arm is consumed once; explicitly
  clear with `SqlFault::None` if the intended transaction was never reached.
  For the executor stores, wrap the `Arc<dyn SqlExecutor>` with
  `FaultySqlExecutor::new(inner, control)` before constructing stores. This does
  not intercept arbitrary external SQL clients or transactions outside the seam.
- `LossyPublisher::new(lossy_seed, inner_seed, enabled, heal_flag)` implements
  `EventPublisher`; install with `runtime.register_event_publisher(publisher.clone())`.
  `log()` exposes delivery count, held IDs and deduplicated effect IDs. To heal,
  set the shared `AtomicBool` true and call `flush()`; drain pending outbox work.
  This is a synthetic effect ledger, not a transport implementation. Even with
  `enabled=false` the inner seeded failure path runs until healed.
- `split(root, label)`, `Rng(split(...))`, `Rng::below`, `hash_key` provide
  independent reproducible streams. Use stable labels and logical operation IDs
  for fault decisions so an unrelated random draw cannot perturb other streams.
  `FaultPlan::from_seed`, `SimConfig::from_seed`, and `script(seed, steps, &config)`
  describe the existing Stasis-specific workload, not an app scenario format.
- `run_seed`, `run_interleave_seed`, `run_charge_seed`, `prove_recurring_redelivery`
  remain Stasis-owned regression entry points. `DST_SEED=42 cargo test --locked
  -p stasis-sim --test dst_fixed` replays a seed. `ddmin` and `ddmin_async` shrink
  deterministic failing subsequences; preserve stable operation IDs and validate
  the **same** invariant failure, not merely any error.

## Deterministic orchestration

```rust
use stasis_sim::{Exec, SimClock, mode_for, trace_hash};
use stasis::application::runtime::task_seam;
use std::time::Duration;

let clock = SimClock::new();
let exec = Exec::new(42, mode_for(42), clock.clone());
exec.spawn("worker-1", async {
    task_seam::coop_yield().await;
    task_seam::sleep(Duration::from_secs(5)).await;
});
exec.drive().unwrap(); // installs and restores the thread-local hook
assert_eq!(exec.pending_tasks(), 1); // idle is not necessarily finished
exec.advance(5); // wake virtual timers; no wall-time waiting
exec.drive().unwrap();
assert_eq!(exec.pending_tasks(), 0);
let tape = exec.choices();
let trace = exec.trace();
let digest = trace_hash(&trace);
// Fresh clock, stores, IDs and tasks for replay:
let replay = Exec::replay(42, mode_for(42), SimClock::new(), tape);
```

Recreate the same tasks and external advance/fault sequence with `replay`, then
compare both `choices()` and `trace()` (including application observations via
`log()`). Tape values index the sorted runnable set; missing values default to
zero and out-of-range values wrap for shrinking. A tape is not a strict replay
validator on its own. `trace_hash` hashes newline-delimited lines; use one
canonical single-line JSON record per observation. Keep output hashes as a
convenience, not a replacement for trace and invariant evidence.

Drive synchronously on one thread, outside simulated tasks. Do not spawn real
Tokio tasks or use wall-clock sleeps, OS threads, network I/O, or random UUIDs
inside a deterministic scenario. Hooks are thread-local; the scheduler is not
an OS scheduler or a complete Tokio emulator. Timers have whole-second
resolution; direct clock advances (including SQL latency) need
`exec.wake_timers()` before the next drive. Scenario code owns time advancement,
healing and a bounded drain; do not treat parked tasks as success. Complete
or drain tasks before dropping the scheduler. Real blocking work must be
bounded and synchronous; its execution is not preemptible by virtual time.

## Dispositor runner contract (proposed consumer API)

Own the app-specific scenario and oracle in Dispositor's dev-only simulator,
not in Stasis. Suggested serializable shape (versioned):

```json
{"version":1,"seed":42,"epoch":"2026-12-19T00:00:00Z","steps":[{"id":1,"op":"advance","seconds":5},{"id":2,"op":"fault","target":"store","kind":"lost_ack"},{"id":3,"op":"restart","target":"worker-1"},{"id":4,"op":"heal"},{"id":5,"op":"drain","max_steps":100}]}
```

Keep domain commands as typed app-specific variants; no generated business
systems yet. Recommended API: `Scenario::from_seed(seed, config)` generates the
entire ordered input once; `DeterministicRunner::run(&Scenario, Option<Vec<u64>>)`
and `ProcessRunner::run(&Scenario)` consume the same file. Both return
`RunReport { scenario, backend, schedule_choices, observations, violations,
final_projection }` (process runner has no deterministic schedule tape).
Record artifact schema, Stasis and Dispositor revisions, runner type, config,
seed, resolved scenario, chosen tape, ordered trace and normalized final state.

Deterministic runner creates fresh ports, drives `Exec`, explicitly arms faults
and restarts runtime on retained stores. Process runner uses isolated test DBs,
actual worker processes, readiness/barrier acknowledgements, real clocks and
transport fault adapters; restart is terminate/reopen, not just drop a handle.
Translate virtual advance to bounded elapsed-time/deadline barriers there;
unsupported faults must fail explicitly, not silently pass. Never change the
host clock. Check shared domain invariants at logical checkpoints and after
bounded healing (e.g. one logical effect per idempotency key, no lost durable
work, stale ownership fenced, eventual drain). Compare canonical projections,
not byte-identical OS traces. Only deterministic replay requires identical
ordered trace and tape. Preserve real-process failures with observed timings
and the original scenario, but do not promise exact OS replay.

## Pinning without publishing

On Linux, retain the dedicated Stasis simulation branch and its commit. Obtain
its exact OID with `git -C /home/theelevators/entasis-labs/stasis-linux-sim-foundation-20261219 rev-parse HEAD`.
In a separate Dispositor lab workspace/manifest (not the production manifest or
lockfile), use the local Git repository and that full OID, e.g.:

```toml
[dev-dependencies]
stasis-sim = { git = "file:///home/theelevators/entasis-labs/stasis", rev = "<full-oid>" }
stasis-rs = { git = "file:///home/theelevators/entasis-labs/stasis", rev = "<same-full-oid>", default-features = false, features = ["sqlite"] }
```

If the simulator links Dispositor itself, unify its Stasis source identity with
this same revision (including any transitive workspace packages). For a registry
Stasis dependency, use a lab-workspace-only `[patch.crates-io]` entry with the
same `git` and `rev`; for a git dependency patch the original git source URL.
Otherwise Rust will see distinct `Clock`/`IdGenerator`/runtime types. Check
`cargo tree -d` and `cargo tree -i stasis-rs`, generate and retain the **lab**
lockfile, then use `cargo test --locked -j 2`. Use a separate lab manifest for
binaries that need normal dependencies; do not add `stasis-sim` to production
normal dependencies. The file URL is deliberately local and not portable to
CI/Mac; once both changes are reviewed, replace with an approved remote pin.
A path dependency also works for a lab checkout, but does not itself pin a
commit; check HEAD and cleanliness before every run. No publication required.
