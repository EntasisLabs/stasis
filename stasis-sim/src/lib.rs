//! Dev-only deterministic simulation of one Stasis node.
//!
//! The scheduler writes an op script from a seed, then runs that script against
//! the in-memory reference, native SQLite, and the Durable Object `SqlExecutor`.
//! [`faults::FaultPlan`] arms SQL faults, crashes, a lossy publisher, a scripted
//! LLM, and clock jumps from splits of that same seed. [`model`] is a separate
//! job-state spec: after every step the runtime's jobs have to sit in the set
//! of states that spec allows. [`oracles`] checks the same step and is not
//! that state machine. When a fault flag is on for the step, the spec keeps
//! both the applied state and the lost one.
//!
//! `DST_SEED` replays one seed. `DST_SEEDS` and `DST_STEPS` widen the fixed set.

mod clock;
mod exec;
mod faults;
mod interleave;
mod llm;
pub mod model;
mod oracles;
mod publish;
mod rng;
mod run;
mod script;
mod shrink;
mod sql_fault;

use std::sync::Arc;

use stasis::application::runtime::in_memory_runtime::InMemoryRuntime;
use stasis::application::runtime::sqlite_runtime::SqliteRuntime;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::recurring::{RecurringDefinition, recurring_fire_key};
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
use stasis::infrastructure::sqlite::{
    DurableSqliteKernel, RusqliteExecutor, SqlExecutor, SqlFaultHook,
};
use stasis::infrastructure::telemetry::NoopRuntimeTracing;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::ports::outbound::runtime::id_generator::IdGenerator;
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::ports::outbound::runtime::recurring_store::RecurringStore;

// App-level simulation controls; all remain in this unpublished dev crate.
pub use clock::SimClock;
pub use exec::{DEFAULT_POLL_BUDGET, Exec, ExecStats, Mode, mode_for};
use faults::Host;
pub use faults::{ClockFault, CrashKind, FaultPlan, SqlFaultControl};
pub use interleave::shrink_overlap_plant;
pub use publish::{LossyPublisher, PublishLog};
pub use rng::{Rng, hash_key, split};
pub use run::trace_hash;
pub use run::{ChargeReport, Outcome};
pub use script::SimConfig;
pub use script::{Op, script};
pub use shrink::{ddmin, ddmin_async};
pub use sql_fault::FaultySqlExecutor;
pub use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
pub use stasis::infrastructure::sqlite::SqlFault;

use crate::oracles::PlantedBug;
use run::{run_backend, run_charge};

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

/// Interleaving seeds. A single `DST_SEED` replays that seed. Nightly sets
/// `DST_INTERLEAVE_SEEDS`; otherwise a wide `DST_SEEDS` stays capped so the
/// extra backends stay inside the job.
pub fn interleave_seeds() -> Vec<u64> {
    if std::env::var("DST_SEED").is_ok() {
        return fixed_seeds();
    }
    if let Some(count) = std::env::var("DST_INTERLEAVE_SEEDS")
        .ok()
        .and_then(|value| value.parse().ok())
    {
        return (1..=count).collect();
    }
    let base = fixed_seeds();
    if base.len() > 16 {
        (1..=32).collect()
    } else {
        base
    }
}

pub fn interleave_steps() -> usize {
    std::env::var("DST_INTERLEAVE_STEPS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(12)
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
    let faults = FaultPlan::from_seed(seed);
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

/// One seed, three backends, with concurrent ops polled in seed order.
/// Memory is run twice so the schedule has to replay. SQLite uses one file
/// and at least two connections.
fn overlap_from_env() -> PlantedBug {
    match std::env::var("STASIS_SIM_PLANT").ok().as_deref() {
        Some("overlap") | Some("interleave") => PlantedBug::OverlapSuccess,
        _ => PlantedBug::None,
    }
}

pub async fn run_interleave_seed(seed: u64, steps: usize) -> Result<SeedReport, String> {
    let mode = mode_for(seed);
    let plant = overlap_from_env();
    let memory_a = interleave::run_memory(seed, steps, mode, None, plant, None, true).await?;
    let memory_b = interleave::run_memory(seed, steps, mode, None, plant, None, true).await?;
    if memory_a.outcome.trace != memory_b.outcome.trace
        || memory_a.outcome.projection != memory_b.outcome.projection
    {
        return Err(diverge_il(
            seed,
            "replay",
            &memory_a.outcome,
            &memory_b.outcome,
        ));
    }
    let sqlite = interleave::run_sqlite_file(seed, steps, mode, None, plant).await?;
    let executor = interleave::run_executor(seed, steps, mode, None, plant).await?;
    for (name, report) in [
        ("memory", &memory_a),
        ("sqlite", &sqlite),
        ("executor", &executor),
    ] {
        if !report.outcome.violations.is_empty() {
            let text = format!(
                "seed {seed} interleave {name}:\n{}\n{}",
                report.outcome.violations.join("\n"),
                report.outcome.trace.join("\n")
            );
            let _ = std::fs::write("dst-failure.txt", &text);
            return Err(text);
        }
    }
    if memory_a.outcome.trace != sqlite.outcome.trace
        || memory_a.outcome.projection != sqlite.outcome.projection
    {
        return Err(diverge_il(
            seed,
            "sqlite",
            &memory_a.outcome,
            &sqlite.outcome,
        ));
    }
    if memory_a.outcome.trace != executor.outcome.trace
        || memory_a.outcome.projection != executor.outcome.projection
    {
        return Err(diverge_il(
            seed,
            "executor",
            &memory_a.outcome,
            &executor.outcome,
        ));
    }
    if !memory_a.outcome.violations.is_empty() {
        let text = format!(
            "seed {seed} interleave invariants:\n{}\n{}",
            memory_a.outcome.violations.join("\n"),
            memory_a.outcome.trace.join("\n")
        );
        let _ = std::fs::write("dst-failure.txt", &text);
        return Err(text);
    }
    Ok(SeedReport {
        seed,
        config: SimConfig::from_seed(seed),
        trace_hash: trace_hash(&memory_a.outcome.trace),
        steps: memory_a.outcome.trace.len(),
    })
}

fn diverge_il(seed: u64, which: &str, left: &Outcome, right: &Outcome) -> String {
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
    let text = format!("seed {seed} interleave diverged on {which}: {detail}");
    let _ = std::fs::write("dst-failure.txt", &text);
    text
}

/// One charge, a lost step commit, a retry on the same provider key, a runtime
/// drop, then a resume. Runs on the caller's store. The fixed-seed test runs it
/// on memory, SQLite, and the Durable Object executor.
pub async fn run_charge_seed(seed: u64) -> Result<(), String> {
    let memory = run_charge_memory(seed).await?;
    let sqlite = run_charge_sqlite(seed).await?;
    let executor = run_charge_executor(seed).await?;
    if memory.trace != sqlite.trace || memory.trace != executor.trace {
        return Err(format!(
            "seed {seed} charge script diverged\nmemory: {:?}\nsqlite: {:?}\nexecutor: {:?}",
            memory.trace, sqlite.trace, executor.trace
        ));
    }
    for (name, report) in [
        ("memory", &memory),
        ("sqlite", &sqlite),
        ("executor", &executor),
    ] {
        if !report.violations.is_empty() {
            return Err(format!(
                "seed {seed} {name} left the step spec:\n{}\ntrace:\n{}",
                report.violations.join("\n"),
                report.trace.join("\n")
            ));
        }
        if report.charges != 1
            || report.runs != 2
            || !report.keys_stable
            || report.receipt != "charged"
        {
            return Err(format!(
                "seed {seed} {name} charge oracle runs={} charges={} stable={} receipt={}",
                report.runs, report.charges, report.keys_stable, report.receipt
            ));
        }
    }
    Ok(())
}

async fn run_charge_memory(seed: u64) -> Result<ChargeReport, String> {
    let clock = SimClock::new();
    let runtime = InMemoryRuntime::with_dependencies(clock.clone(), ids());
    run_charge(runtime, clock, seed)
        .await
        .map_err(|err| err.to_string())
}

async fn run_charge_sqlite(seed: u64) -> Result<ChargeReport, String> {
    let clock = SimClock::new();
    let session = SqliteSession::open(":memory:").map_err(|err| err.to_string())?;
    let runtime = SqliteRuntime::with_dependencies(session, clock.clone(), ids());
    run_charge(runtime, clock, seed)
        .await
        .map_err(|err| err.to_string())
}

async fn run_charge_executor(seed: u64) -> Result<ChargeReport, String> {
    let clock = SimClock::new();
    let exec: Arc<dyn SqlExecutor> =
        Arc::new(RusqliteExecutor::open_in_memory().map_err(|err| err.to_string())?);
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
        ids(),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    );
    run_charge(runtime, clock, seed)
        .await
        .map_err(|err| err.to_string())
}

fn ids() -> Arc<dyn IdGenerator> {
    Arc::new(AtomicIdGenerator::new(1))
}

async fn run_memory(seed: u64, steps: usize, faults: &FaultPlan) -> Result<Outcome, String> {
    let clock = SimClock::new();
    let control = SqlFaultControl::new(clock.clone());
    let ids = ids();
    let runtime = InMemoryRuntime::with_dependencies(clock.clone(), ids.clone());
    run_backend(
        runtime,
        clock,
        ids,
        seed,
        steps,
        faults,
        control,
        Host::Memory,
    )
    .await
    .map_err(|err| err.to_string())
}

async fn run_sqlite(seed: u64, steps: usize, faults: &FaultPlan) -> Result<Outcome, String> {
    let clock = SimClock::new();
    let control = SqlFaultControl::new(clock.clone());
    let hook: Arc<dyn SqlFaultHook> = control.clone();
    let session = SqliteSession::open(":memory:")
        .map_err(|err| err.to_string())?
        .with_fault_hook(hook);
    let ids = ids();
    let runtime = SqliteRuntime::with_dependencies(session, clock.clone(), ids.clone());
    run_backend(runtime, clock, ids, seed, steps, faults, control, Host::Sql)
        .await
        .map_err(|err| err.to_string())
}

async fn run_executor(seed: u64, steps: usize, faults: &FaultPlan) -> Result<Outcome, String> {
    let clock = SimClock::new();
    let control = SqlFaultControl::new(clock.clone());
    let raw: Arc<dyn SqlExecutor> =
        Arc::new(RusqliteExecutor::open_in_memory().map_err(|err| err.to_string())?);
    let exec: Arc<dyn SqlExecutor> = Arc::new(FaultySqlExecutor::new(raw, control.clone()));
    DurableSqliteKernel::open(exec.clone()).map_err(|err| err.to_string())?;
    let ids = ids();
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
        ids.clone(),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    );
    run_backend(runtime, clock, ids, seed, steps, faults, control, Host::Sql)
        .await
        .map_err(|err| err.to_string())
}

/// Crash after the recurring enqueue and before the schedule save, then
/// materialize again after the lease expires. One job remains, keyed on the
/// original fire time. Memory, SQLite, and the Durable Object executor.
pub async fn prove_recurring_redelivery() -> Result<(), String> {
    {
        let clock = SimClock::new();
        let runtime = InMemoryRuntime::with_dependencies(clock.clone(), ids());
        prove_redelivery(runtime, clock).await?;
    }
    {
        let clock = SimClock::new();
        let session = SqliteSession::open(":memory:").map_err(|err| err.to_string())?;
        let runtime = SqliteRuntime::with_dependencies(session, clock.clone(), ids());
        prove_redelivery(runtime, clock).await?;
    }
    {
        let clock = SimClock::new();
        let exec: Arc<dyn SqlExecutor> =
            Arc::new(RusqliteExecutor::open_in_memory().map_err(|err| err.to_string())?);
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
            ids(),
            Arc::new(NoopRuntimeMetrics),
            Arc::new(NoopRuntimeTracing),
        );
        prove_redelivery(runtime, clock).await?;
    }
    Ok(())
}

async fn prove_redelivery<J, R, O, A, W, Cn, I, L>(
    runtime: StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: Arc<SimClock>,
) -> Result<(), String>
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: stasis::ports::outbound::runtime::outbox_store::OutboxStore + Clone + 'static,
    A: stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore + Clone + 'static,
    W: stasis::ports::outbound::runtime::durable_wait_store::DurableWaitStore + Clone + 'static,
    Cn: stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore
        + Clone
        + 'static,
    I: stasis::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore
        + Clone
        + 'static,
    L: stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore + Clone + 'static,
{
    let now = clock.now();
    let id = "rec-redelivery";
    runtime
        .register_recurring(RecurringDefinition {
            id: id.into(),
            queue: "q0".into(),
            job_type: "sim".into(),
            payload_template_ref: "{}".into(),
            cron_expr: "0/1 * * * * * *".into(),
            timezone: "UTC".into(),
            jitter_seconds: 0,
            enabled: true,
            max_attempts: 3,
            next_run_at: now,
            last_run_at: None,
            lease_owner: None,
            lease_expires_at: None,
        })
        .await
        .map_err(|err| err.to_string())?;
    let first = runtime
        .enqueue_due_recurring_without_advancing(now, "sim-scheduler")
        .await
        .map_err(|err| err.to_string())?;
    if first != 1 {
        return Err(format!("crash window enqueued {first}, want 1"));
    }
    clock.advance(40);
    let later = clock.now();
    let second = runtime
        .materialize_recurring(later, "sim-scheduler")
        .await
        .map_err(|err| err.to_string())?;
    if second != 0 {
        return Err(format!("redelivery inserted {second} new jobs"));
    }
    let mut jobs = Vec::new();
    for state in [
        JobState::Enqueued,
        JobState::Leased,
        JobState::Running,
        JobState::Succeeded,
        JobState::Failed,
        JobState::DeadLetter,
        JobState::Canceled,
    ] {
        jobs.extend(
            runtime
                .job_store
                .list_by_state(state)
                .await
                .map_err(|err| err.to_string())?,
        );
    }
    if jobs.len() != 1 {
        return Err(format!(
            "{} jobs after one fire was redelivered",
            jobs.len()
        ));
    }
    let expected = recurring_fire_key(id, now);
    if jobs[0].idempotency_key != expected {
        return Err(format!(
            "key {} is not the scheduled fire {expected}",
            jobs[0].idempotency_key
        ));
    }
    let defs = runtime
        .recurring_store
        .list()
        .await
        .map_err(|err| err.to_string())?;
    let Some(definition) = defs.into_iter().find(|row| row.id == id) else {
        return Err("recurring definition missing after redelivery".into());
    };
    if definition.next_run_at <= now {
        return Err("schedule did not advance after the redelivery".into());
    }
    if definition.lease_owner.is_some() {
        return Err("schedule lease still held after the redelivery".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{FaultPlan, run_memory};

    #[tokio::test(flavor = "current_thread")]
    async fn seeded_run_records_faults_without_an_invariant_failure() {
        let faults = FaultPlan::from_seed(1);
        let outcome = run_memory(1, 40, &faults).await.unwrap();
        let text = outcome.trace.join("\n");
        assert!(
            text.contains("dup lost"),
            "lost-ack idempotency missing\n{text}"
        );
        assert!(text.contains("fault "), "explicit fault missing\n{text}");
        assert!(
            outcome.violations.is_empty(),
            "{}",
            outcome.violations.join("\n")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recurring_crash_redelivery_is_one_job_on_memory_sqlite_and_executor() {
        super::prove_recurring_redelivery().await.unwrap();
    }
}
