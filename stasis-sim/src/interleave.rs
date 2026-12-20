//! Concurrent waves. A seed groups racing ops and polls them on [`Exec`]
//! until the wave is idle, then the spec and the oracles see the result.
//!
//! SQLite opens one connection per worker on a single file. `surface_busy`
//! turns `SQLITE_BUSY` into an error instead of the production five-second wait.

use std::path::PathBuf;
use std::sync::Arc;

use stasis::application::runtime::in_memory_runtime::InMemoryRuntime;
use stasis::application::runtime::sqlite_runtime::SqliteRuntime;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::application::runtime::task_seam;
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
use stasis::infrastructure::sqlite::{DurableSqliteKernel, RusqliteExecutor, SqlExecutor};
use stasis::infrastructure::telemetry::NoopRuntimeTracing;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::ports::outbound::runtime::id_generator::IdGenerator;
use stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore;
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::ports::outbound::runtime::outbox_store::OutboxStore;
use stasis::ports::outbound::runtime::recurring_store::RecurringStore;
use stasis::ports::outbound::runtime::{
    durable_wait_store::DurableWaitStore, inbound_trigger_store::InboundTriggerStore,
    resource_lease_store::ResourceLeaseStore,
};

use crate::clock::SimClock;
use crate::exec::{Exec, Mode};
use crate::faults::FaultPlan;
use crate::llm::{self, ScriptedChat};
use crate::model;
use crate::oracles::PlantedBug;
use crate::publish::LossyPublisher;
use crate::run::{
    Outcome, Rig, admit_wave, boot, liveness, observe_and_admit, perform, project, record_oracle,
};
use crate::script::{Op, SimConfig, quiesce, script};
use crate::shrink::ddmin_async;

pub struct DriveReport {
    pub outcome: Outcome,
    pub choices: Vec<u64>,
    pub preempted: bool,
}

struct Step {
    index: usize,
    op: Op,
}

fn races(op: &Op) -> bool {
    matches!(
        op,
        Op::Process { .. } | Op::Recover | Op::Cancel { .. } | Op::Advance { .. }
    )
}

fn waves(ops: &[Op]) -> Vec<Vec<Step>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    for (index, op) in ops.iter().cloned().enumerate() {
        if races(&op) && current.len() < 3 {
            current.push(Step { index, op });
            if current.len() == 3 {
                out.push(std::mem::take(&mut current));
            }
        } else {
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
            }
            out.push(vec![Step { index, op }]);
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn step_name(step: &Step) -> String {
    let kind = match &step.op {
        Op::Enqueue { .. } => "enq",
        Op::Process { queue, worker } => {
            return format!("p{}-proc-q{queue}-w{worker}", step.index);
        }
        Op::Recover => "recover",
        Op::Materialize => "materialize",
        Op::Publish => "publish",
        Op::Cancel { n } => return format!("p{}-cancel-{n}", step.index),
        Op::Fail { .. } => "fail",
        Op::Replay { .. } => "replay",
        Op::Delete { .. } => "delete",
        Op::Signal { .. } => "signal",
        Op::Trigger { .. } => "trigger",
        Op::Lease { .. } => "lease",
        Op::Advance { secs } => return format!("p{}-advance-{secs}", step.index),
        Op::Fault => "fault",
        Op::EnqueueIdempotent => "dup",
    };
    format!("p{}-{kind}", step.index)
}

fn node_index(op: &Op, slot: usize, len: usize) -> usize {
    let len = len.max(1);
    match op {
        Op::Process { worker, .. } => *worker as usize % len,
        _ => slot % len,
    }
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub(crate) async fn drive<J, R, O, A, W, Cn, I, L>(
    nodes: Vec<StoreRuntime<J, R, O, A, W, Cn, I, L>>,
    clock: Arc<SimClock>,
    seed: u64,
    steps: usize,
    mode: Mode,
    tape: Option<Vec<u64>>,
    plant: PlantedBug,
    custom: Option<Vec<Op>>,
    check_liveness: bool,
) -> Result<DriveReport, String>
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    if nodes.is_empty() {
        return Err("interleave needs a runtime".into());
    }
    let faults = FaultPlan::default().with_plant(plant);
    let config = SimConfig::from_seed(seed);
    let (ops, heal_after) = match custom {
        Some(ops) => {
            let end = ops.len();
            (ops, end)
        }
        None => {
            let mut ops = script(seed, steps, &config);
            let heal_after = ops.len();
            ops.extend(quiesce(&config));
            (ops, heal_after)
        }
    };
    let heal = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tools = llm::registry().map_err(|err| err.to_string())?;
    let rig = Rig {
        clock: clock.clone(),
        heal: heal.clone(),
        handler_seed: crate::rng::split(seed, "handler"),
        publisher: LossyPublisher::new(
            faults.lossy_seed,
            crate::rng::split(seed, "publisher"),
            faults.live,
            heal.clone(),
        ),
        chat: {
            let timeout_clock = clock.clone();
            ScriptedChat::new(
                faults.llm_seed,
                faults.live,
                heal.clone(),
                Arc::new(move || timeout_clock.advance(3)),
            )
        },
        tools,
        config: config.clone(),
        seed,
    };
    for (index, node) in nodes.iter().enumerate() {
        boot(node, &rig, index == 0)
            .await
            .map_err(|err| err.to_string())?;
    }

    let exec = match tape {
        Some(tape) => Exec::replay(seed, mode, clock.clone(), tape),
        None => Exec::new(seed, mode, clock.clone()),
    };
    let _guard = task_seam::install(Arc::new(exec.clone()));

    let mut spec = model::Spec::boot(seed, &config, clock.now());
    let mut violations = Vec::new();
    let mut model_stopped = false;
    if let Err(err) = observe_and_admit(&nodes[0], &clock, &mut spec, None, &faults).await {
        violations.push(err);
        model_stopped = true;
    }
    let mut oracle = crate::oracles::OracleState::default();

    if !model_stopped {
        for wave in waves(&ops) {
            if wave.iter().any(|step| step.index >= heal_after) {
                heal.store(true, std::sync::atomic::Ordering::SeqCst);
                rig.publisher.flush();
            }
            let mut names = Vec::new();
            for (slot, step) in wave.iter().enumerate() {
                let name = step_name(step);
                names.push(name.clone());
                let node = nodes[node_index(&step.op, slot, nodes.len())].clone();
                let rig = rig.clone();
                let faults = faults.clone();
                let op = step.op.clone();
                let index = step.index;
                let healing = index >= heal_after;
                let clock = clock.clone();
                let task_exec = exec.clone();
                let task_name = name.clone();
                exec.spawn(name, async move {
                    let now = clock.now();
                    let line = perform(&node, &rig, &faults, index, healing, &op, now).await;
                    if matches!(op, Op::Advance { .. }) {
                        task_exec.wake_timers();
                    }
                    task_exec.log(format!("done {task_name} {line}"));
                });
            }
            if let Err(err) = exec.run_until_idle() {
                violations.push(format!("seed {seed} {err}"));
                model_stopped = true;
                break;
            }
            let trace = exec.trace();
            for name in &names {
                let marker = format!("done {name} ");
                if !trace.iter().any(|line| line.starts_with(&marker)) {
                    violations.push(format!("seed {seed} task {name} did not finish"));
                    model_stopped = true;
                }
            }
            if model_stopped {
                break;
            }
            let wave_ops: Vec<Op> = wave.iter().map(|step| step.op.clone()).collect();
            if let Err(err) = admit_wave(&nodes[0], &clock, &mut spec, &wave_ops, &faults).await {
                violations.push(format!("seed {seed} {err}"));
                model_stopped = true;
                break;
            }
            let delete = wave
                .iter()
                .find(|step| matches!(step.op, Op::Delete { .. }));
            let (oracle_op, oracle_line) = if let Some(step) = delete {
                let name = step_name(step);
                let deleted = trace.iter().any(|line| {
                    line.starts_with(&format!("done {name} ")) && line.contains("delete true")
                });
                (
                    step.op.clone(),
                    if deleted {
                        "delete true".to_string()
                    } else {
                        "delete false".to_string()
                    },
                )
            } else {
                (wave[0].op.clone(), String::new())
            };
            if let Err(err) = record_oracle(
                &nodes[0],
                &rig,
                &mut oracle,
                &mut violations,
                seed,
                &oracle_op,
                &oracle_line,
                false,
                &faults,
                false,
            )
            .await
            {
                return Err(err.to_string());
            }
        }
    }

    if !model_stopped && check_liveness {
        rig.publisher.flush();
        if let Err(err) = liveness(&nodes[0], clock.now(), &mut violations).await {
            return Err(err.to_string());
        }
        if let Err(err) = record_oracle(
            &nodes[0],
            &rig,
            &mut oracle,
            &mut violations,
            seed,
            &Op::Publish,
            "",
            true,
            &faults,
            false,
        )
        .await
        {
            return Err(err.to_string());
        }
    }
    if plant == PlantedBug::OverlapSuccess
        && let Err(err) = record_oracle(
            &nodes[0],
            &rig,
            &mut oracle,
            &mut violations,
            seed,
            &Op::Publish,
            "",
            false,
            &faults,
            exec.preempted(),
        )
        .await
    {
        return Err(err.to_string());
    }

    let projection = if model_stopped {
        String::new()
    } else {
        project(&nodes[0]).await.map_err(|err| err.to_string())?
    };
    Ok(DriveReport {
        outcome: Outcome {
            trace: exec.trace(),
            projection,
            violations,
        },
        choices: exec.choices(),
        preempted: exec.preempted(),
    })
}

fn ids() -> Arc<dyn IdGenerator> {
    Arc::new(AtomicIdGenerator::new(1))
}

pub(crate) async fn run_memory(
    seed: u64,
    steps: usize,
    mode: Mode,
    tape: Option<Vec<u64>>,
    plant: PlantedBug,
    custom: Option<Vec<Op>>,
    check_liveness: bool,
) -> Result<DriveReport, String> {
    let clock = SimClock::new();
    let runtime = InMemoryRuntime::with_dependencies(clock.clone(), ids());
    drive(
        vec![runtime],
        clock,
        seed,
        steps,
        mode,
        tape,
        plant,
        custom,
        check_liveness,
    )
    .await
}

pub(crate) async fn run_sqlite_file(
    seed: u64,
    steps: usize,
    mode: Mode,
    tape: Option<Vec<u64>>,
    plant: PlantedBug,
) -> Result<DriveReport, String> {
    let config = SimConfig::from_seed(seed);
    let path = std::env::temp_dir().join(format!(
        "stasis-sim-il-{seed}-{}-{}.sqlite",
        std::process::id(),
        crate::rng::split(seed, "file")
    ));
    let _cleanup = TempDb(path.clone());
    let clock = SimClock::new();
    let shared_ids = ids();
    let mut nodes = Vec::new();
    for _ in 0..usize::from(config.workers.max(2)) {
        let session = SqliteSession::open(path.to_str().ok_or("sqlite path")?)
            .map_err(|err| err.to_string())?;
        session.surface_busy().map_err(|err| err.to_string())?;
        nodes.push(SqliteRuntime::with_dependencies(
            session,
            clock.clone(),
            shared_ids.clone(),
        ));
    }
    drive(nodes, clock, seed, steps, mode, tape, plant, None, true).await
}

pub(crate) async fn run_executor(
    seed: u64,
    steps: usize,
    mode: Mode,
    tape: Option<Vec<u64>>,
    plant: PlantedBug,
) -> Result<DriveReport, String> {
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
    drive(
        vec![runtime],
        clock,
        seed,
        steps,
        mode,
        tape,
        plant,
        None,
        true,
    )
    .await
}

struct TempDb(PathBuf);

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        for suffix in ["-wal", "-shm"] {
            let mut side = self.0.clone().into_os_string();
            side.push(suffix);
            let _ = std::fs::remove_file(side);
        }
    }
}

/// Fixed script that yields inside two workers and a cancel. The overlap plant
/// fires only because the scheduler preempts. The returned lengths are the
/// schedule tape before and after [`ddmin`].
pub async fn shrink_overlap_plant() -> Result<(usize, usize, usize), String> {
    let ops = vec![
        Op::Enqueue {
            n: 1,
            queue: 0,
            priority: 0,
        },
        Op::Process {
            queue: 0,
            worker: 0,
        },
        Op::Process {
            queue: 0,
            worker: 1,
        },
        Op::Cancel { n: 1 },
    ];
    let first = run_memory(
        1,
        0,
        Mode::Switch,
        None,
        PlantedBug::OverlapSuccess,
        Some(ops.clone()),
        false,
    )
    .await?;
    if !first.preempted || first.outcome.violations.is_empty() {
        return Err(format!(
            "overlap plant did not fire\npreempted {}\n{}",
            first.preempted,
            first.outcome.trace.join("\n")
        ));
    }
    let original = first.choices.len();
    let ops_for_fail = ops.clone();
    let shrunk = ddmin_async(first.choices.clone(), |tape| {
        let ops = ops_for_fail.clone();
        let tape = tape.to_vec();
        async move {
            run_memory(
                1,
                0,
                Mode::Switch,
                Some(tape),
                PlantedBug::OverlapSuccess,
                Some(ops),
                false,
            )
            .await
            .map(|report| !report.outcome.violations.is_empty())
            .unwrap_or(true)
        }
    })
    .await;
    if shrunk.len() >= original {
        return Err(format!(
            "shrinker left the tape at {original}: {shrunk:?}\n{}",
            first.outcome.trace.join("\n")
        ));
    }
    let replay = run_memory(
        1,
        0,
        Mode::Switch,
        Some(shrunk.clone()),
        PlantedBug::OverlapSuccess,
        Some(ops.clone()),
        false,
    )
    .await?;
    if replay.outcome.violations.is_empty() {
        return Err(format!(
            "shrunk tape {} no longer fails: {shrunk:?}",
            shrunk.len()
        ));
    }
    let again = run_memory(
        1,
        0,
        Mode::Switch,
        Some(shrunk.clone()),
        PlantedBug::OverlapSuccess,
        Some(ops.clone()),
        false,
    )
    .await?;
    if again.outcome.trace != replay.outcome.trace {
        return Err("shrunk tape diverged across two replays".into());
    }
    let clean = run_memory(
        1,
        0,
        Mode::Switch,
        Some(shrunk.clone()),
        PlantedBug::None,
        Some(ops),
        false,
    )
    .await?;
    if !clean.outcome.violations.is_empty() {
        return Err(format!(
            "seed 1 interleave found a real bug on the shrunk tape\n{}",
            clean.outcome.violations.join("\n")
        ));
    }
    Ok((original, shrunk.len(), replay.outcome.trace.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_busy_is_an_error_instead_of_a_wait() {
        let path = std::env::temp_dir().join(format!(
            "stasis-sim-busy-{}-{}.sqlite",
            std::process::id(),
            crate::rng::split(9, "busy")
        ));
        let _cleanup = TempDb(path.clone());
        let path_str = path.to_str().expect("path");
        let first = SqliteSession::open(path_str).expect("open");
        first.surface_busy().expect("busy");
        let second = SqliteSession::open(path_str).expect("open");
        second.surface_busy().expect("busy");
        let held = rusqlite::Connection::open(path_str).expect("raw");
        held.busy_timeout(std::time::Duration::ZERO)
            .expect("timeout");
        held.execute_batch("BEGIN IMMEDIATE").expect("lock");
        let err = second
            .execute(
                "INSERT INTO stasis_schema_migration (version, applied_at) VALUES (999999, 0)",
                [],
            )
            .expect_err("locked write");
        assert!(
            err.to_string().contains("sqlite busy"),
            "expected sqlite busy, got {err}"
        );
    }

    #[test]
    fn racing_ops_share_a_wave_and_enqueue_does_not() {
        let ops = vec![
            Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            Op::Process {
                queue: 0,
                worker: 0,
            },
            Op::Recover,
            Op::Cancel { n: 1 },
            Op::Publish,
        ];
        let grouped = waves(&ops);
        assert_eq!(grouped.len(), 3);
        assert_eq!(grouped[1].len(), 3);
        assert!(matches!(grouped[2][0].op, Op::Publish));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scheduler_interleaves_two_publishers_onto_one_claim() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use chrono::{TimeZone, Utc};
        use stasis::domain::runtime::outbox::{
            OutboxEvent, OutboxStatus, RuntimeEvent, RuntimeEventType,
        };
        use stasis::domain::runtime::provenance::ProvenanceRef;
        use stasis::ports::outbound::runtime::outbox_store::OutboxStore;

        let clock = SimClock::new();
        let runtime = InMemoryRuntime::with_dependencies(clock.clone(), ids());
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        runtime
            .outbox_store
            .insert(OutboxEvent {
                event_id: "evt".into(),
                status: OutboxStatus::Pending,
                publish_attempts: 0,
                published_at: None,
                next_attempt_at: None,
                last_publish_error: None,
                claimed_by: None,
                claim_expires_at: None,
                claim_token: 0,
                event: RuntimeEvent {
                    event_type: RuntimeEventType::JobSucceeded,
                    job_id: "job-1".into(),
                    thread_id: None,
                    correlation_id: "c".into(),
                    causation_id: "c".into(),
                    trace_id: "t".into(),
                    input_provenance: Some(ProvenanceRef::sttp("sttp:in")),
                    output_provenance: None,
                    execution_id: None,
                    input_memory_query_id: None,
                    input_memory_query_fingerprint: None,
                    output_memory_node_id: None,
                    retrieval_path: None,
                    occurred_at: now,
                    message: None,
                },
            })
            .await
            .unwrap();

        let exec = Exec::new(7, Mode::Switch, clock);
        let _guard = task_seam::install(Arc::new(exec.clone()));
        let wins = Arc::new(AtomicUsize::new(0));
        for name in ["pub-a", "pub-b"] {
            let store = runtime.outbox_store.clone();
            let wins = wins.clone();
            let task = exec.clone();
            let label = name.to_string();
            exec.spawn(name, async move {
                let claimed = store
                    .claim_pending(&label, now, 30, 10)
                    .await
                    .expect("claim")
                    .len();
                if claimed == 1 {
                    wins.fetch_add(1, Ordering::SeqCst);
                }
                task.log(format!("done {label} {claimed}"));
            });
        }
        exec.run_until_idle().unwrap();
        assert_eq!(wins.load(Ordering::SeqCst), 1);
        let trace = exec.trace();
        assert!(trace.iter().any(|line| line.contains("done pub-a")));
        assert!(trace.iter().any(|line| line.contains("done pub-b")));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scheduler_interleaves_concurrent_typed_job_submissions_and_conflicts() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use serde::{Deserialize, Serialize};
        use stasis::domain::runtime::typed_contract::StasisJob;

        #[derive(Clone, Serialize, Deserialize)]
        struct SimReport {
            account: String,
        }

        impl StasisJob for SimReport {
            const NAME: &'static str = "sim.report";
            const VERSION: u32 = 1;
            type Output = ();
        }

        let clock = SimClock::new();
        let runtime = Arc::new(InMemoryRuntime::with_dependencies(clock.clone(), ids()));
        let exec = Exec::new(11, Mode::Switch, clock);
        let _guard = task_seam::install(Arc::new(exec.clone()));

        // Race two equivalent submissions under the same explicit job_id & idempotency_key.
        let equiv_ok = Arc::new(AtomicUsize::new(0));
        for name in ["equiv-a", "equiv-b"] {
            let rt = runtime.clone();
            let equiv_ok = equiv_ok.clone();
            exec.spawn(name, async move {
                task_seam::coop_yield().await;
                let id = rt
                    .enqueue_job(SimReport {
                        account: "acct-1".into(),
                    })
                    .job_id("sim-job-equiv")
                    .idempotency_key("sim-idem-equiv")
                    .send()
                    .await
                    .expect("equivalent race should succeed");
                assert_eq!(id, "sim-job-equiv");
                equiv_ok.fetch_add(1, Ordering::SeqCst);
            });
        }

        // Race two conflicting submissions under the same explicit job_id.
        let conflict_ok = Arc::new(AtomicUsize::new(0));
        let conflict_err = Arc::new(AtomicUsize::new(0));
        for (name, acct) in [("conf-a", "acct-A"), ("conf-b", "acct-B")] {
            let rt = runtime.clone();
            let conflict_ok = conflict_ok.clone();
            let conflict_err = conflict_err.clone();
            let acct = acct.to_string();
            exec.spawn(name, async move {
                task_seam::coop_yield().await;
                match rt
                    .enqueue_job(SimReport { account: acct })
                    .job_id("sim-job-conflict")
                    .send()
                    .await
                {
                    Ok(id) => {
                        assert_eq!(id, "sim-job-conflict");
                        conflict_ok.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(err) => {
                        assert!(err.is_conflict(), "expected JobConflict, got {err:?}");
                        conflict_err.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
        }

        exec.run_until_idle().unwrap();
        assert_eq!(equiv_ok.load(Ordering::SeqCst), 2);
        assert_eq!(conflict_ok.load(Ordering::SeqCst), 1);
        assert_eq!(conflict_err.load(Ordering::SeqCst), 1);
        assert_eq!(
            runtime
                .job_store
                .list_by_state(stasis::domain::runtime::job::JobState::Enqueued)
                .await
                .unwrap()
                .len(),
            2
        );
    }
}
