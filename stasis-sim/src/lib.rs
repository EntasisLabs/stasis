//! Dev-only deterministic simulation of one Stasis node.
//!
//! The scheduler writes an op script from a seed, then runs that script against
//! the in-memory reference, native SQLite, and the Durable Object `SqlExecutor`.
//! [`model`] is a separate job-state spec: after every step the runtime's jobs
//! have to sit in the set of states that spec allows. Fault injection is a
//! [`faults::FaultPlan`] stub: the script already has a `Fault` op so a later
//! phase can drop, crash, and delay without a new driver. When a fault flag is
//! on, the spec keeps both the applied state and the lost one.
//!
//! `DST_SEED` replays one seed. `DST_SEEDS` and `DST_STEPS` widen the fixed set.

mod clock;
mod faults;
pub mod model;
mod rng;
mod run;
mod script;

use std::sync::Arc;

use stasis::application::runtime::in_memory_runtime::InMemoryRuntime;
use stasis::application::runtime::sqlite_runtime::SqliteRuntime;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use stasis::infrastructure::runtime::noop_runtime_metrics::NoopRuntimeMetrics;
use stasis::infrastructure::sqlite::executor_attempt_store::ExecutorJobAttemptStore;
use stasis::infrastructure::sqlite::executor_inbound_store::ExecutorInboundTriggerStore;
use stasis::infrastructure::sqlite::executor_job_store::ExecutorJobStore;
use stasis::infrastructure::sqlite::executor_lease_store::ExecutorResourceLeaseStore;
use stasis::infrastructure::sqlite::safety_stores::{
    ExecutorDurableWaitStore, ExecutorJobContinuationStore, ExecutorOutboxStore,
    ExecutorRecurringStore,
};
use stasis::infrastructure::sqlite::session::SqliteSession;
use stasis::infrastructure::sqlite::{DurableSqliteKernel, RusqliteExecutor};
use stasis::infrastructure::telemetry::NoopRuntimeTracing;

pub use faults::FaultPlan;
pub use run::Outcome;
pub use script::SimConfig;

use clock::SimClock;
use run::{run_backend, trace_hash};

/// Seeds the PR job runs unless `DST_SEED` or `DST_SEEDS` is set.
pub fn fixed_seeds() -> Vec<u64> {
    if let Ok(seed) = std::env::var("DST_SEED") {
        return vec![seed.parse().unwrap_or(1)];
    }
    let count = std::env::var("DST_SEEDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8);
    (1..=count).collect()
}

pub fn fixed_steps() -> usize {
    std::env::var("DST_STEPS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(40)
}

pub struct SeedReport {
    pub seed: u64,
    pub config: SimConfig,
    pub trace_hash: String,
    pub steps: usize,
}

pub async fn run_seed(seed: u64, steps: usize) -> Result<SeedReport, String> {
    let config = SimConfig::from_seed(seed);
    let faults = FaultPlan::default();
    let memory_a = run_memory(seed, steps, &faults).await?;
    let memory_b = run_memory(seed, steps, &faults).await?;
    let sqlite = run_sqlite(seed, steps, &faults).await?;
    let executor = run_executor(seed, steps, &faults).await?;

    if memory_a.trace != memory_b.trace || memory_a.projection != memory_b.projection {
        return Err(diverge(seed, &config, "replay", &memory_a, &memory_b));
    }
    if memory_a.trace != sqlite.trace || memory_a.projection != sqlite.projection {
        return Err(diverge(seed, &config, "sqlite", &memory_a, &sqlite));
    }
    if memory_a.trace != executor.trace || memory_a.projection != executor.projection {
        return Err(diverge(seed, &config, "executor", &memory_a, &executor));
    }
    if !memory_a.violations.is_empty() {
        let text = format!(
            "seed {seed} config {config:?} invariants:\n{}",
            memory_a.violations.join("\n")
        );
        let _ = std::fs::write("dst-failure.txt", &text);
        return Err(text);
    }
    Ok(SeedReport {
        seed,
        config,
        trace_hash: trace_hash(&memory_a.trace),
        steps: memory_a.trace.len(),
    })
}

fn diverge(seed: u64, config: &SimConfig, which: &str, left: &Outcome, right: &Outcome) -> String {
    let index = left
        .trace
        .iter()
        .zip(right.trace.iter())
        .position(|(a, b)| a != b);
    let detail = if let Some(index) = index {
        format!(
            "trace step {index}\n  memory: {}\n  {which}: {}",
            left.trace[index], right.trace[index]
        )
    } else if left.projection != right.projection {
        format!(
            "projection\n  memory:\n{}\n  {which}:\n{}",
            left.projection, right.projection
        )
    } else {
        "projection matched but a replay field did not".into()
    };
    let text = format!("seed {seed} config {config:?} diverged on {which}: {detail}");
    let _ = std::fs::write("dst-failure.txt", &text);
    text
}

async fn run_memory(seed: u64, steps: usize, faults: &FaultPlan) -> Result<Outcome, String> {
    let clock = SimClock::new();
    let runtime =
        InMemoryRuntime::with_dependencies(clock.clone(), Arc::new(AtomicIdGenerator::new(1)));
    run_backend(&runtime, clock, seed, steps, faults)
        .await
        .map_err(|err| err.to_string())
}

async fn run_sqlite(seed: u64, steps: usize, faults: &FaultPlan) -> Result<Outcome, String> {
    let clock = SimClock::new();
    let session = SqliteSession::open(":memory:").map_err(|err| err.to_string())?;
    let runtime = SqliteRuntime::with_dependencies(
        session,
        clock.clone(),
        Arc::new(AtomicIdGenerator::new(1)),
    );
    run_backend(&runtime, clock, seed, steps, faults)
        .await
        .map_err(|err| err.to_string())
}

async fn run_executor(seed: u64, steps: usize, faults: &FaultPlan) -> Result<Outcome, String> {
    let clock = SimClock::new();
    let exec = RusqliteExecutor::open_in_memory().map_err(|err| err.to_string())?;
    let exec = Arc::new(exec);
    DurableSqliteKernel::open(exec.clone()).map_err(|err| err.to_string())?;
    let runtime = StoreRuntime::from_stores(
        ExecutorJobStore::new(exec.clone()).with_clock(clock.clone()),
        ExecutorRecurringStore::new(exec.clone()).with_clock(clock.clone()),
        ExecutorOutboxStore::new(exec.clone()).with_clock(clock.clone()),
        ExecutorJobAttemptStore::new(exec.clone()).with_clock(clock.clone()),
        ExecutorDurableWaitStore::new(exec.clone()).with_clock(clock.clone()),
        ExecutorJobContinuationStore::new(exec.clone()).with_clock(clock.clone()),
        ExecutorInboundTriggerStore::new(exec.clone()),
        ExecutorResourceLeaseStore::new(exec),
        clock.clone(),
        Arc::new(AtomicIdGenerator::new(1)),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    );
    run_backend(&runtime, clock, seed, steps, faults)
        .await
        .map_err(|err| err.to_string())
}
