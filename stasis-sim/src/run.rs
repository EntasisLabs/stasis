use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stasis::application::orchestration::tool_registry::ToolRegistry;
use stasis::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
use stasis::application::runtime::job_context::{JobContext, JobResult};
use stasis::application::runtime::job_lifecycle::DEFAULT_JOB_LEASE_SECONDS;
use stasis::application::runtime::retention::RetentionPolicy;
use stasis::application::runtime::service_map::ServiceMap;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::application::runtime::tool_loop_job_handler::ToolLoopJobHandler;
use stasis::application::runtime::typed_job::JobConsumer;
use stasis::domain::errors::{Result, StasisError};
use stasis::domain::runtime::inbound_trigger::{
    INBOUND_TRIGGER_SCHEMA_VERSION_V1, InboundProtocol,
};
use stasis::domain::runtime::job::{BackoffPolicy, Job, JobState, NewJob};
use stasis::domain::runtime::outbox::OutboxPublishPolicy;
use stasis::domain::runtime::placement::WorkerCapabilities;
use stasis::domain::runtime::recurring::RecurringDefinition;
use stasis::domain::runtime::resource_lease::FencingToken;
use stasis::domain::runtime::step::LoseStepCommit;
use stasis::domain::runtime::typed_contract::{StasisEvent, StasisJob};
use stasis::infrastructure::runtime::noop_runtime_metrics::NoopRuntimeMetrics;
use stasis::infrastructure::sqlite::{
    SIMULATED_ERROR_BEFORE_COMMIT, SIMULATED_LOST_ACK, SIMULATED_TIMEOUT, SqlFault, SqlFaultHook,
    simulated_sql_error,
};
use stasis::infrastructure::telemetry::NoopRuntimeTracing;
use stasis::ports::outbound::ai_chat_client::AiChatClient;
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
use crate::faults::{ClockFault, CrashKind, FaultPlan, Host, SqlFaultControl};
use crate::llm::{self, ScriptedChat};
use crate::model::{self, Snapshot};
use crate::oracles::{self, LeaseView, OracleState};
use crate::publish::LossyPublisher;
use crate::rng::hash_key;
use crate::script::{Op, SimConfig, quiesce, script};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SimSignal {
    n: u64,
}

impl StasisEvent for SimSignal {
    const NAME: &'static str = "sim.signal";
    const VERSION: u32 = 1;
}

struct SimHandler {
    clock: Arc<SimClock>,
    seed: u64,
    heal: Arc<AtomicBool>,
}

#[async_trait]
impl JobHandler for SimHandler {
    fn job_type(&self) -> &'static str {
        "sim"
    }

    async fn execute(&self, job: &Job) -> Result<JobExecutionOutcome> {
        // With the sim scheduler installed this stays pending until another
        // task is allowed to run. Sequential runs have no scheduler, so the
        // yield is ready on this same poll.
        stasis::application::runtime::task_seam::coop_yield().await;
        if self.heal.load(Ordering::SeqCst) {
            return Ok(JobExecutionOutcome::Success {
                output_provenance: None,
                execution_id: None,
                diagnostics: None,
            });
        }
        let roll = hash_key(&job.id, u64::from(job.attempts), self.seed) % 10;
        Ok(match roll {
            0..=4 => JobExecutionOutcome::Success {
                output_provenance: None,
                execution_id: None,
                diagnostics: None,
            },
            5..=6 => JobExecutionOutcome::RetryableFailure {
                message: "flaky".into(),
                execution_id: None,
                diagnostics: None,
                retry_after_ms: None,
            },
            7 => JobExecutionOutcome::FatalFailure {
                message: "boom".into(),
                execution_id: None,
                diagnostics: None,
            },
            8 => JobExecutionOutcome::Deferred {
                scheduled_at: self.clock.now() + chrono::Duration::seconds(3),
                message: "wait".into(),
                execution_id: None,
                diagnostics: None,
            },
            _ => return Err(StasisError::PortFailure("handler error".into())),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub trace: Vec<String>,
    pub projection: String,
    pub violations: Vec<String>,
}

struct Spine<J, R, O, A, W, Cn, I, L> {
    job: J,
    recurring: R,
    outbox: O,
    attempt: A,
    wait: W,
    continuation: Cn,
    inbound: I,
    lease: L,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGenerator>,
}

impl<J, R, O, A, W, Cn, I, L> Spine<J, R, O, A, W, Cn, I, L>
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
    fn rebuild(&self) -> StoreRuntime<J, R, O, A, W, Cn, I, L> {
        StoreRuntime::from_stores(
            self.job.clone(),
            self.recurring.clone(),
            self.outbox.clone(),
            self.attempt.clone(),
            self.wait.clone(),
            self.continuation.clone(),
            self.inbound.clone(),
            self.lease.clone(),
            self.clock.clone(),
            self.ids.clone(),
            Arc::new(NoopRuntimeMetrics),
            Arc::new(NoopRuntimeTracing),
        )
    }
}

#[derive(Clone)]
pub(crate) struct Rig {
    pub(crate) clock: Arc<SimClock>,
    pub(crate) heal: Arc<AtomicBool>,
    pub(crate) handler_seed: u64,
    pub(crate) publisher: LossyPublisher,
    pub(crate) chat: Arc<ScriptedChat>,
    pub(crate) tools: Arc<dyn ToolRegistry>,
    pub(crate) config: SimConfig,
    pub(crate) seed: u64,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn boot<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    rig: &Rig,
    first: bool,
) -> Result<()>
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
    runtime.set_backoff_seed(crate::rng::split(rig.seed, "backoff"));
    runtime.register_handler(SimHandler {
        clock: rig.clock.clone(),
        seed: rig.handler_seed,
        heal: rig.heal.clone(),
    })?;
    runtime.register_handler(ToolLoopJobHandler::new(
        rig.chat.clone() as Arc<dyn AiChatClient>,
        rig.tools.clone(),
    ))?;
    runtime.register_event_publisher(rig.publisher.clone())?;
    runtime.configure_outbox_publish_policy(OutboxPublishPolicy {
        max_attempts: rig.config.publish_max_attempts,
        base_delay_seconds: rig.config.backoff_base_seconds,
        max_delay_seconds: rig.config.backoff_max_seconds,
    })?;
    runtime.configure_retention_policy(RetentionPolicy {
        terminal_ttl_days: rig.config.receipt_ttl_days,
        receipt_ttl_days: rig.config.receipt_ttl_days,
        cleanup_ttl_days: rig.config.receipt_ttl_days,
    })?;
    if first {
        runtime
            .register_recurring(RecurringDefinition {
                id: format!("rec-{}", rig.seed),
                queue: "q0".into(),
                job_type: "sim".into(),
                payload_template_ref: "{}".into(),
                cron_expr: "0/1 * * * * * *".into(),
                timezone: "UTC".into(),
                jitter_seconds: 0,
                enabled: true,
                max_attempts: rig.config.max_attempts,
                next_run_at: rig.clock.now(),
                last_run_at: None,
                lease_owner: None,
                lease_expires_at: None,
            })
            .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn run_backend<J, R, O, A, W, Cn, I, L>(
    runtime: StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: Arc<SimClock>,
    ids: Arc<dyn IdGenerator>,
    seed: u64,
    steps: usize,
    faults: &FaultPlan,
    sql: Arc<SqlFaultControl>,
    host: Host,
) -> Result<Outcome>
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
    let config = SimConfig::from_seed(seed);
    let heal = Arc::new(AtomicBool::new(false));
    let tools = llm::registry()?;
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
    let clock_dyn: Arc<dyn Clock> = clock.clone();
    let spine = Spine {
        job: runtime.job_store.clone(),
        recurring: runtime.recurring_store.clone(),
        outbox: runtime.outbox_store.clone(),
        attempt: runtime.job_attempt_store.clone(),
        wait: runtime.wait_store.clone(),
        continuation: runtime.continuation_store.clone(),
        inbound: runtime.inbound_trigger_store.clone(),
        lease: runtime.lease_store.clone(),
        clock: clock_dyn,
        ids,
    };
    let mut runtime = runtime;
    boot(&runtime, &rig, true).await?;

    let mut ops = script(seed, steps, &config);
    let heal_after = ops.len();
    ops.extend(quiesce(&config));

    let mut trace = Vec::new();
    let mut violations = Vec::new();
    let mut spec = model::Spec::boot(seed, &config, clock.now());
    let mut model_stopped = false;
    if let Err(err) = observe_and_admit(&runtime, &clock, &mut spec, None, faults).await {
        violations.push(err);
        model_stopped = true;
    }
    let mut seen_version: BTreeMap<String, u64> = BTreeMap::new();
    let mut seen_epoch: BTreeMap<String, u64> = BTreeMap::new();
    let mut seen_incarnation: BTreeMap<String, u64> = BTreeMap::new();
    let mut seen_cycle: BTreeMap<String, u64> = BTreeMap::new();
    let mut seen_attempts: BTreeMap<String, u32> = BTreeMap::new();
    let mut seen_state: BTreeMap<String, String> = BTreeMap::new();
    let mut retired: BTreeSet<String> = BTreeSet::new();
    let mut live: BTreeSet<String> = BTreeSet::new();
    let mut lease_token: BTreeMap<String, u64> = BTreeMap::new();
    let mut oracle = OracleState::default();

    for (index, op) in ops.iter().enumerate() {
        if model_stopped {
            break;
        }
        let healing = index >= heal_after;
        if healing {
            heal.store(true, Ordering::SeqCst);
            rig.publisher.flush();
        }
        let now = clock.now();
        let line = if let Some(kind) = (!healing).then(|| faults.crash(index, op)).flatten() {
            crash_step(&mut runtime, &spine, &rig, kind, op, now).await?
        } else if matches!(op, Op::Fault) {
            explicit_fault(&mut runtime, &spine, &rig, &sql, host, faults).await?
        } else {
            apply(&runtime, &rig, &sql, host, faults, index, healing, op, now).await
        };
        trace.push(line.clone());
        let step_faults = faults.for_step(index, op, healing);
        if let Err(err) =
            observe_and_admit(&runtime, &clock, &mut spec, Some(op), &step_faults).await
        {
            violations.push(format!("seed {seed} step {index}: {err}"));
            model_stopped = true;
        }
        audit(
            &runtime,
            now,
            &mut seen_version,
            &mut seen_epoch,
            &mut seen_incarnation,
            &mut seen_cycle,
            &mut seen_attempts,
            &mut seen_state,
            &mut retired,
            &mut live,
            &mut lease_token,
            &mut violations,
        )
        .await?;
        record_oracle(
            &runtime,
            &rig,
            &mut oracle,
            &mut violations,
            seed,
            op,
            &line,
            false,
            faults,
            false,
        )
        .await?;
    }

    rig.publisher.flush();
    let now = clock.now();
    if !model_stopped {
        liveness(&runtime, now, &mut violations).await?;
        record_oracle(
            &runtime,
            &rig,
            &mut oracle,
            &mut violations,
            seed,
            &Op::Publish,
            "",
            true,
            faults,
            false,
        )
        .await?;
    }
    let projection = project(&runtime).await?;
    Ok(Outcome {
        trace,
        projection,
        violations,
    })
}

async fn crash_step<J, R, O, A, W, Cn, I, L>(
    runtime: &mut StoreRuntime<J, R, O, A, W, Cn, I, L>,
    spine: &Spine<J, R, O, A, W, Cn, I, L>,
    rig: &Rig,
    kind: CrashKind,
    op: &Op,
    now: DateTime<Utc>,
) -> Result<String>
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
    let line = match kind {
        CrashKind::MidLease => {
            let Op::Process { queue, worker } = op else {
                return Ok("crash mid-lease -".into());
            };
            let leased = runtime
                .job_store
                .lease_due(
                    &queue_name(*queue),
                    &format!("w{worker}"),
                    now,
                    DEFAULT_JOB_LEASE_SECONDS,
                    &WorkerCapabilities::any(),
                )
                .await?;
            let id = leased.map(|job| job.id).unwrap_or_else(|| "-".into());
            format!("crash mid-lease {id}")
        }
        CrashKind::AfterCommit => {
            let proc = apply(
                runtime,
                rig,
                &SqlFaultControl::new(rig.clock.clone()),
                Host::Memory,
                &FaultPlan::default(),
                0,
                false,
                op,
                now,
            )
            .await;
            format!("{proc}; crash after-commit")
        }
        CrashKind::AfterRecurringEnqueue => {
            let produced = runtime
                .enqueue_due_recurring_without_advancing(now, "sim-scheduler")
                .await?;
            format!("crash recurring-enqueue {produced}")
        }
    };
    *runtime = spine.rebuild();
    boot(runtime, rig, false).await?;
    Ok(line)
}

async fn explicit_fault<J, R, O, A, W, Cn, I, L>(
    runtime: &mut StoreRuntime<J, R, O, A, W, Cn, I, L>,
    spine: &Spine<J, R, O, A, W, Cn, I, L>,
    rig: &Rig,
    sql: &SqlFaultControl,
    host: Host,
    faults: &FaultPlan,
) -> Result<String>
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
    if !faults.live {
        return Ok("fault none".into());
    }
    match faults.explicit() {
        0 => {
            rig.clock.jump(90);
            Ok("fault clock-jump 90".into())
        }
        1 => Ok("fault clock-stall".into()),
        2 => {
            *runtime = spine.rebuild();
            boot(runtime, rig, false).await?;
            Ok("fault crash-restart".into())
        }
        3 => {
            let now = rig.clock.now();
            let fault = SqlFault::Timeout { secs: 2 };
            let line = if host == Host::Memory {
                sql.arm(fault);
                let _ = sql.next_fault();
                skipped(&Op::Publish, fault)
            } else {
                sql.arm(fault);
                apply(
                    runtime,
                    rig,
                    sql,
                    host,
                    &FaultPlan::default(),
                    0,
                    true,
                    &Op::Publish,
                    now,
                )
                .await
            };
            Ok(format!("fault {line}"))
        }
        _ => {
            rig.clock.jump(30);
            Ok("fault clock-jump 30".into())
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_oracle<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    rig: &Rig,
    oracle: &mut OracleState,
    violations: &mut Vec<String>,
    seed: u64,
    op: &Op,
    line: &str,
    quiesce: bool,
    faults: &FaultPlan,
    overlap: bool,
) -> Result<()>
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
    let mut leases = Vec::new();
    if let Some(lease) = runtime.watch_lease("res-0").await? {
        leases.push(LeaseView {
            resource: lease.resource.0.clone(),
            owner: lease.owner.0.clone(),
            token: lease.fencing_token.0,
            expires_at: lease.expires_at,
        });
    }
    let mut stale_fence_valid = false;
    if let (Some(lease), Some(prev)) = (leases.first(), oracle.lease_token.get("res-0").copied())
        && lease.token > prev
    {
        stale_fence_valid = runtime.validate_fence("res-0", FencingToken(prev)).await?;
    }
    let snap = oracles::snapshot(
        &runtime.job_store,
        &runtime.outbox_store,
        &runtime.job_attempt_store,
        leases,
        &rig.publisher.log(),
        oracles::deleted_ids(op, line),
        rig.clock.now(),
        stale_fence_valid,
    )
    .await?;
    for item in oracles::evaluate(oracle, &snap, faults.plant, quiesce, overlap) {
        violations.push(format!("seed {seed} {item}"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn apply<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    rig: &Rig,
    sql: &SqlFaultControl,
    host: Host,
    faults: &FaultPlan,
    index: usize,
    healing: bool,
    op: &Op,
    now: DateTime<Utc>,
) -> String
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
    let fault = if healing || matches!(op, Op::EnqueueIdempotent | Op::Fault | Op::Advance { .. }) {
        SqlFault::None
    } else {
        faults.sql_fault(index, op)
    };
    if host == Host::Memory
        && matches!(
            fault,
            SqlFault::ErrorBeforeCommit | SqlFault::Timeout { .. }
        )
    {
        sql.arm(fault);
        let taken = sql.next_fault();
        return skipped(op, taken);
    }
    if host == Host::Memory && matches!(fault, SqlFault::LostAck) {
        sql.arm(fault);
        let _ = sql.next_fault();
        let line = perform(runtime, rig, faults, index, healing, op, now).await;
        return rewrite_lost(op, line);
    }
    if host == Host::Memory && matches!(fault, SqlFault::Latency { .. }) {
        sql.arm(fault);
        let _ = sql.next_fault();
    }
    if host == Host::Sql && fault != SqlFault::None {
        sql.arm(fault);
    }
    if host == Host::Sql && !healing && faults.live && matches!(op, Op::EnqueueIdempotent) {
        sql.arm(SqlFault::LostAck);
    }
    perform(runtime, rig, faults, index, healing, op, now).await
}

fn skipped(op: &Op, fault: SqlFault) -> String {
    let prefix = op_prefix(op);
    let detail = match fault {
        SqlFault::Timeout { .. } => SIMULATED_TIMEOUT,
        _ => SIMULATED_ERROR_BEFORE_COMMIT,
    };
    format!("{prefix} err {}", simulated_sql_error(detail))
}

fn rewrite_lost(op: &Op, line: String) -> String {
    if line.contains(" err ") {
        return line;
    }
    format!(
        "{} err {}",
        op_prefix(op),
        simulated_sql_error(SIMULATED_LOST_ACK)
    )
}

fn op_prefix(op: &Op) -> &'static str {
    match op {
        Op::Enqueue { .. } => "enq",
        Op::Process { .. } => "proc",
        Op::Recover => "recover",
        Op::Materialize => "materialize",
        Op::Publish => "publish",
        Op::Cancel { .. } => "cancel",
        Op::Fail { .. } => "fail",
        Op::Replay { .. } => "replay",
        Op::Delete { .. } => "delete",
        Op::Signal { .. } => "signal",
        Op::Trigger { .. } => "trigger",
        Op::Lease { .. } => "lease",
        Op::Advance { .. } => "advance",
        Op::Fault => "fault",
        Op::EnqueueIdempotent => "dup",
    }
}

pub(crate) async fn perform<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    rig: &Rig,
    faults: &FaultPlan,
    index: usize,
    healing: bool,
    op: &Op,
    now: DateTime<Utc>,
) -> String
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
    let clock = &rig.clock;
    let config = &rig.config;
    let show = |prefix: &str, result: Result<String>| match result {
        Ok(value) => format!("{prefix} {value}"),
        Err(err) => format!("{prefix} err {err}"),
    };
    match op {
        Op::Enqueue { n, queue, priority } => {
            let mut job = new_job(*n, *queue, *priority, config, now);
            if !healing && faults.ai_enqueue(index) {
                let id = format!("job-{n}");
                job.job_type = "workflow.stasis.tool_loop".into();
                match llm::tool_loop_payload(&id) {
                    Ok(payload) => job.payload_ref = payload,
                    Err(err) => return format!("enq err {err}"),
                }
            }
            show(
                "enq",
                runtime.enqueue(job).await.map(|()| format!("job-{n}")),
            )
        }
        Op::Process { queue, worker } => show(
            "proc",
            runtime
                .process_once(&queue_name(*queue), &format!("w{worker}"), now)
                .await
                .map(|id| id.unwrap_or_else(|| "-".into())),
        ),
        Op::Recover => show(
            "recover",
            runtime
                .recover_stale(now)
                .await
                .map(|report| format!("{}:{}", report.recovered, report.dead_lettered)),
        ),
        Op::Materialize => show(
            "materialize",
            runtime
                .materialize_recurring(now, "sim-scheduler")
                .await
                .map(|count| count.to_string()),
        ),
        Op::Publish => show(
            "publish",
            runtime
                .publish_pending_events(8, now)
                .await
                .map(|count| count.to_string()),
        ),
        Op::Cancel { n } => show(
            "cancel",
            runtime
                .cancel(&format!("job-{n}"))
                .await
                .map(|ok| ok.to_string()),
        ),
        Op::Fail { n } => show(
            "fail",
            runtime
                .fail(&format!("job-{n}"))
                .await
                .map(|ok| ok.to_string()),
        ),
        Op::Replay { n } => show(
            "replay",
            runtime
                .replay_dead_letter(&format!("job-{n}"), now)
                .await
                .map(|ok| ok.to_string()),
        ),
        Op::Delete { n } => show(
            "delete",
            runtime
                .delete(&format!("job-{n}"))
                .await
                .map(|ok| ok.to_string()),
        ),
        Op::Signal { n } => show(
            "signal",
            runtime
                .signal(format!("sig-{n}"), SimSignal { n: *n })
                .await
                .map(|ok| ok.to_string()),
        ),
        Op::Trigger { n } => {
            let bytes = format!(
                r#"{{"schema_version":{},"idempotency_key":"in-{n}","job_type":"sim","payload":{{}},"queue":"q0","max_attempts":{}}}"#,
                INBOUND_TRIGGER_SCHEMA_VERSION_V1, config.max_attempts
            )
            .into_bytes();
            show(
                "trigger",
                runtime
                    .accept_inbound_json(InboundProtocol::HttpWebhook, &bytes)
                    .await
                    .map(|accept| format!("{}:{}", accept.job_id, accept.disposition as u8)),
            )
        }
        Op::Lease { resource, owner } => show(
            "lease",
            runtime
                .acquire_lease(
                    format!("res-{resource}"),
                    format!("owner-{owner}"),
                    StdDuration::from_secs(30),
                )
                .await
                .map(|lease| lease.fencing_token.0.to_string()),
        ),
        Op::Advance { secs } => match if healing {
            ClockFault::None
        } else {
            faults.clock(index, op)
        } {
            ClockFault::Stall => format!("advance stall {secs}"),
            ClockFault::Jump(extra) => {
                clock.jump(secs.saturating_add(extra));
                format!("advance {secs}+{extra}")
            }
            ClockFault::None => {
                clock.advance(*secs);
                format!("advance {secs}")
            }
        },
        Op::Fault => "fault none".into(),
        Op::EnqueueIdempotent => {
            let mut first = new_job(10_000, 0, 0, config, now).into_job();
            first.id = "dup-a".into();
            first.idempotency_key = "sim-dup".into();
            let mut second = new_job(10_001, 0, 0, config, now).into_job();
            second.id = "dup-b".into();
            second.idempotency_key = "sim-dup".into();
            if faults.live && !healing {
                // The caller armed lost-ack on the SQL host before `perform`.
                // Memory commits the first insert and still reports the error.
                let _left = runtime.job_store.insert_if_new_idempotency_key(first).await;
                return match runtime
                    .job_store
                    .insert_if_new_idempotency_key(second)
                    .await
                {
                    Ok(id) => format!("dup lost {id} {id}"),
                    Err(err) => format!("dup err {err}"),
                };
            }
            let left = runtime.job_store.insert_if_new_idempotency_key(first).await;
            let right = runtime
                .job_store
                .insert_if_new_idempotency_key(second)
                .await;
            match (left, right) {
                (Ok(a), Ok(b)) => format!("dup {a} {b}"),
                (Err(err), _) | (_, Err(err)) => format!("dup err {err}"),
            }
        }
    }
}

fn new_job(n: u64, queue: u8, priority: i32, config: &SimConfig, now: DateTime<Utc>) -> NewJob {
    let id = format!("job-{n}");
    NewJob {
        id: id.clone(),
        queue: queue_name(queue),
        job_type: "sim".into(),
        payload_ref: "{}".into(),
        priority,
        max_attempts: config.max_attempts,
        idempotency_key: id.clone(),
        correlation_id: id.clone(),
        causation_id: id,
        trace_id: "sim".into(),
        input_provenance: None,
        placement: Default::default(),
        scheduled_at: now,
        backoff_policy: BackoffPolicy {
            base_delay_seconds: config.backoff_base_seconds,
            max_delay_seconds: config.backoff_max_seconds,
        },
    }
}

fn queue_name(queue: u8) -> String {
    format!("q{queue}")
}

pub(crate) async fn observe_and_admit<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: &SimClock,
    spec: &mut model::Spec,
    op: Option<&Op>,
    faults: &FaultPlan,
) -> std::result::Result<(), String>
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
    let mut observed: Snapshot = model::snapshot_from(runtime).await?;
    let mut keys = spec.resource_keys();
    if let Some(Op::Lease { resource, .. }) = op {
        keys.insert(format!("res-{resource}"));
    }
    model::attach_leases(runtime, &mut observed, &keys).await?;
    model::probe_fences(runtime, &observed, clock.now()).await?;
    if model::planted_bug_enabled() {
        model::plant_illegal_success(&mut observed);
    }
    match op {
        None => spec.admit_boot(&observed),
        Some(op) => spec.admit(op, faults, &observed),
    }
}

pub(crate) async fn admit_wave<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: &SimClock,
    spec: &mut model::Spec,
    ops: &[Op],
    faults: &FaultPlan,
) -> std::result::Result<(), String>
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
    if ops.len() <= 1 {
        return observe_and_admit(runtime, clock, spec, ops.first(), faults).await;
    }
    let mut observed: Snapshot = model::snapshot_from(runtime)
        .await
        .map_err(|err| err.to_string())?;
    let mut keys = spec.resource_keys();
    for op in ops {
        if let Op::Lease { resource, .. } = op {
            keys.insert(format!("res-{resource}"));
        }
    }
    model::attach_leases(runtime, &mut observed, &keys)
        .await
        .map_err(|err| err.to_string())?;
    model::probe_fences(runtime, &observed, clock.now())
        .await
        .map_err(|err| err.to_string())?;
    if model::planted_bug_enabled() {
        model::plant_illegal_success(&mut observed);
    }
    spec.admit_concurrent(ops, faults, &observed)
}

#[allow(clippy::too_many_arguments)]
async fn audit<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    now: DateTime<Utc>,
    seen_version: &mut BTreeMap<String, u64>,
    seen_epoch: &mut BTreeMap<String, u64>,
    seen_incarnation: &mut BTreeMap<String, u64>,
    seen_cycle: &mut BTreeMap<String, u64>,
    seen_attempts: &mut BTreeMap<String, u32>,
    seen_state: &mut BTreeMap<String, String>,
    retired: &mut BTreeSet<String>,
    live: &mut BTreeSet<String>,
    lease_token: &mut BTreeMap<String, u64>,
    violations: &mut Vec<String>,
) -> Result<()>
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
    let _ = (now, lease_token);
    let mut current_ids = BTreeSet::new();
    let mut jobs = Vec::new();
    for state in ALL_STATES {
        for job in runtime.job_store.list_by_state(state).await? {
            jobs.push(job);
        }
    }
    let mut key_counts: BTreeMap<String, usize> = BTreeMap::new();
    for job in &jobs {
        *key_counts.entry(job.idempotency_key.clone()).or_default() += 1;
        current_ids.insert(job.id.clone());
        if job.attempts > job.max_attempts {
            violations.push(format!(
                "{} attempts {} over max {}",
                job.id, job.attempts, job.max_attempts
            ));
        }
        if job.state == JobState::Enqueued
            && job.attempts >= job.max_attempts
            && job.max_attempts > 0
        {
            violations.push(format!("{} enqueued at max attempts", job.id));
        }
        monotonic(seen_version, &job.id, job.version, "version", violations);
        monotonic(
            seen_epoch,
            &job.id,
            job.execution_epoch,
            "epoch",
            violations,
        );
        monotonic(
            seen_incarnation,
            &job.id,
            job.incarnation,
            "incarnation",
            violations,
        );
        monotonic(
            seen_cycle,
            &job.id,
            job.terminal_cycle,
            "terminal_cycle",
            violations,
        );
        if let Some(prev) = seen_attempts.get(&job.id).copied()
            && job.attempts > prev.saturating_add(2)
        {
            violations.push(format!(
                "{} attempts jumped {prev} -> {}",
                job.id, job.attempts
            ));
        }
        seen_attempts.insert(job.id.clone(), job.attempts);
        let label = format!("{:?}", job.state);
        if let Some(prev) = seen_state.get(&job.id)
            && matches!(prev.as_str(), "Succeeded" | "Canceled")
            && prev != &label
        {
            violations.push(format!("{} left terminal {prev} for {label}", job.id));
        }
        seen_state.insert(job.id.clone(), label);

        let mut epochs = BTreeSet::new();
        for epoch in 1..=job.execution_epoch {
            if let Some(receipt) = runtime.job_store.execution_receipt(&job.id, epoch).await? {
                if !epochs.insert(epoch) {
                    violations.push(format!("{} epoch {epoch} has two receipts", job.id));
                }
                current_ids.insert(format!("receipt:{}:{epoch}:{}", job.id, receipt.digest));
                let _ = receipt;
            }
        }
        for attempt in runtime.job_attempt_store.list_by_job_id(&job.id).await? {
            current_ids.insert(format!("attempt:{}", attempt.attempt_id));
            if attempt.attempt_number > job.max_attempts.saturating_add(1) {
                violations.push(format!(
                    "{} attempt {} over max",
                    job.id, attempt.attempt_number
                ));
            }
        }
        for event in runtime.outbox_store.list_by_job_id(&job.id).await? {
            current_ids.insert(format!("event:{}", event.event_id));
        }
    }
    for (key, count) in key_counts {
        if count > 1 {
            violations.push(format!("idempotency key {key} owned by {count} jobs"));
        }
    }
    for id in live.difference(&current_ids) {
        retired.insert(id.clone());
    }
    for id in current_ids.difference(live) {
        if retired.contains(id) {
            violations.push(format!("id reused after retirement: {id}"));
        }
    }
    *live = current_ids;
    Ok(())
}

fn monotonic(
    seen: &mut BTreeMap<String, u64>,
    id: &str,
    value: u64,
    name: &str,
    violations: &mut Vec<String>,
) {
    if let Some(prev) = seen.get(id).copied()
        && value < prev
    {
        violations.push(format!("{id} {name} decreased {prev} -> {value}"));
    }
    seen.insert(id.to_string(), value);
}

pub(crate) async fn liveness<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    now: DateTime<Utc>,
    violations: &mut Vec<String>,
) -> Result<()>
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
    for state in [JobState::Leased, JobState::Running, JobState::Enqueued] {
        for job in runtime.job_store.list_by_state(state).await? {
            match job.state {
                JobState::Leased | JobState::Running => {
                    let expired = job.lease_expires_at.is_some_and(|expiry| expiry <= now);
                    if expired {
                        violations.push(format!(
                            "{} still {:?} past lease expiry",
                            job.id, job.state
                        ));
                    }
                }
                JobState::Enqueued if job.scheduled_at <= now => {
                    violations.push(format!("{} still enqueued and due at quiesce", job.id));
                }
                _ => {}
            }
        }
    }
    let pending = runtime.outbox_store.list_pending(64).await?;
    for event in pending {
        let due = event.next_attempt_at.is_none_or(|at| at <= now);
        if due && event.publish_attempts < 8 {
            violations.push(format!(
                "outbox {} still pending after quiesce",
                event.event_id
            ));
        }
    }
    Ok(())
}

pub(crate) async fn project<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
) -> Result<String>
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
    let mut lines = Vec::new();
    for state in ALL_STATES {
        for job in runtime.job_store.list_by_state(state).await? {
            let mut attempts: Vec<_> = runtime
                .job_attempt_store
                .list_by_job_id(&job.id)
                .await?
                .into_iter()
                .map(|attempt| attempt.attempt_id)
                .collect();
            attempts.sort();
            let mut events: Vec<_> = runtime
                .outbox_store
                .list_by_job_id(&job.id)
                .await?
                .into_iter()
                .map(|event| format!("{}:{:?}", event.event_id, event.status))
                .collect();
            events.sort();
            lines.push(format!(
                "{} {:?} a={} ep={} v={} inc={} cyc={} at={} ev={}",
                job.id,
                job.state,
                job.attempts,
                job.execution_epoch,
                job.version,
                job.incarnation,
                job.terminal_cycle,
                attempts.join(","),
                events.join(",")
            ));
        }
    }
    lines.sort();
    Ok(lines.join("\n"))
}

const ALL_STATES: [JobState; 7] = [
    JobState::Enqueued,
    JobState::Leased,
    JobState::Running,
    JobState::Succeeded,
    JobState::Failed,
    JobState::DeadLetter,
    JobState::Canceled,
];

#[derive(Clone, Debug)]
pub struct ChargeReport {
    pub runs: u32,
    pub charges: u32,
    pub keys_stable: bool,
    pub receipt: String,
    pub trace: Vec<String>,
    pub violations: Vec<String>,
}

struct ChargeGate {
    runs: AtomicU32,
    charges: AtomicU32,
    receipts: Mutex<HashMap<String, String>>,
    keys: Mutex<Vec<String>>,
    seen: Mutex<Option<String>>,
}

struct ChargeHandler {
    gate: Arc<ChargeGate>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ChargeJob;

impl StasisJob for ChargeJob {
    const NAME: &'static str = "sim.charge";
    const VERSION: u32 = 1;
    type Output = String;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Approved {
    approver: String,
}

impl StasisEvent for Approved {
    const NAME: &'static str = "sim.approved";
    const VERSION: u32 = 1;
}

#[async_trait]
impl JobConsumer<ChargeJob> for ChargeHandler {
    async fn consume(&self, _job: ChargeJob, ctx: JobContext) -> JobResult<String> {
        let gate = self.gate.clone();
        let receipt = ctx
            .step("charge", move |step| {
                let gate = gate.clone();
                async move {
                    gate.runs.fetch_add(1, Ordering::SeqCst);
                    let key = step.key().to_string();
                    gate.keys.lock().expect("keys").push(key.clone());
                    let mut receipts = gate.receipts.lock().expect("receipts");
                    if let Some(existing) = receipts.get(&key) {
                        return Ok(existing.clone());
                    }
                    gate.charges.fetch_add(1, Ordering::SeqCst);
                    receipts.insert(key, "charged".into());
                    Ok("charged".into())
                }
            })
            .await?;
        let _approval = ctx
            .wait_for::<Approved>()
            .correlated_by(&ctx.job_id)
            .timeout(StdDuration::from_secs(86_400))
            .await?;
        *self.gate.seen.lock().expect("seen") = Some(receipt.clone());
        Ok(receipt)
    }
}

fn arm_charge<J, R, O, A, W, Cn, I, L>(
    runtime: &mut StoreRuntime<J, R, O, A, W, Cn, I, L>,
    gate: &Arc<ChargeGate>,
    lose: u32,
) -> Result<()>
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
    runtime.register_consumer(ChargeHandler { gate: gate.clone() })?;
    let mut services = ServiceMap::new();
    services.insert(LoseStepCommit::times(lose))?;
    runtime.set_app_services(Arc::new(services));
    Ok(())
}

/// Charge inside a step, lose the result commit, retry with the same provider
/// key, wait, drop the runtime, then resume. The provider is charged once.
pub async fn run_charge<J, R, O, A, W, Cn, I, L>(
    runtime: StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: Arc<SimClock>,
    seed: u64,
) -> Result<ChargeReport>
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
    let config = SimConfig::from_seed(seed);
    let now = clock.now();
    let mut runtime = runtime;
    runtime.set_backoff_seed(crate::rng::split(seed, "backoff"));
    runtime
        .register_recurring(RecurringDefinition {
            id: format!("rec-{seed}"),
            queue: "q0".into(),
            job_type: "sim".into(),
            payload_template_ref: "{}".into(),
            cron_expr: "0/1 * * * * * *".into(),
            timezone: "UTC".into(),
            jitter_seconds: 0,
            enabled: true,
            max_attempts: config.max_attempts,
            next_run_at: now,
            last_run_at: None,
            lease_owner: None,
            lease_expires_at: None,
        })
        .await?;
    let gate = Arc::new(ChargeGate {
        runs: AtomicU32::new(0),
        charges: AtomicU32::new(0),
        receipts: Mutex::new(HashMap::new()),
        keys: Mutex::new(Vec::new()),
        seen: Mutex::new(None),
    });
    arm_charge(&mut runtime, &gate, 1)?;
    let mut spec =
        model::Spec::boot(seed, &config, now).with_handler(model::HandlerModel::ChargeWait {
            signal_type: "sim.approved".into(),
            correlation: "job-1".into(),
            timeout_secs: 86_400,
        });
    let quiet = FaultPlan::default();
    let mut trace = Vec::new();
    let mut violations = Vec::new();
    if let Err(err) = observe_and_admit(&runtime, &clock, &mut spec, None, &quiet).await {
        violations.push(err);
    }
    let mut job = new_job(1, 0, 0, &config, clock.now());
    job.job_type = "sim.charge".into();
    job.payload_ref = serde_json::json!({ "version": 1, "payload": null }).to_string();
    let enqueued = runtime.enqueue(job).await.map(|()| "job-1".to_string());
    trace.push(format!("enq {}", show_result(&enqueued)));
    admit(
        &runtime,
        &clock,
        &mut spec,
        &Op::Enqueue {
            n: 1,
            queue: 0,
            priority: 0,
        },
        &quiet,
        &mut violations,
    )
    .await;
    let processed = runtime
        .process_once("q0", "w0", clock.now())
        .await
        .map(|id| id.unwrap_or_else(|| "-".into()));
    trace.push(format!("proc {}", show_result(&processed)));
    let mut lost = quiet.clone();
    lost.step_commit_lost = true;
    admit(
        &runtime,
        &clock,
        &mut spec,
        &Op::Process {
            queue: 0,
            worker: 0,
        },
        &lost,
        &mut violations,
    )
    .await;
    let jump = config.backoff_max_seconds.max(1);
    clock.advance(jump);
    trace.push(format!("advance {jump}"));
    admit(
        &runtime,
        &clock,
        &mut spec,
        &Op::Advance { secs: jump },
        &quiet,
        &mut violations,
    )
    .await;
    let processed = runtime
        .process_once("q0", "w0", clock.now())
        .await
        .map(|id| id.unwrap_or_else(|| "-".into()));
    trace.push(format!("proc {}", show_result(&processed)));
    admit(
        &runtime,
        &clock,
        &mut spec,
        &Op::Process {
            queue: 0,
            worker: 0,
        },
        &quiet,
        &mut violations,
    )
    .await;

    let spine = Spine {
        job: runtime.job_store.clone(),
        recurring: runtime.recurring_store.clone(),
        outbox: runtime.outbox_store.clone(),
        attempt: runtime.job_attempt_store.clone(),
        wait: runtime.wait_store.clone(),
        continuation: runtime.continuation_store.clone(),
        inbound: runtime.inbound_trigger_store.clone(),
        lease: runtime.lease_store.clone(),
        clock: clock.clone(),
        ids: spine_ids(&runtime),
    };
    runtime = spine.rebuild();
    arm_charge(&mut runtime, &gate, 0)?;
    trace.push("crash after-step".into());

    let signaled = runtime
        .signal(
            "job-1",
            Approved {
                approver: "dana".into(),
            },
        )
        .await
        .map(|ok| ok.to_string());
    trace.push(format!("signal {}", show_result(&signaled)));
    let observed = model::snapshot_from(&runtime)
        .await
        .map_err(StasisError::PortFailure)?;
    if let Err(err) = spec.admit_signal("sim.approved", "job-1", &quiet, &observed) {
        violations.push(err);
    }
    let processed = runtime
        .process_once("q0", "w0", clock.now())
        .await
        .map(|id| id.unwrap_or_else(|| "-".into()));
    trace.push(format!("proc {}", show_result(&processed)));
    admit(
        &runtime,
        &clock,
        &mut spec,
        &Op::Process {
            queue: 0,
            worker: 0,
        },
        &quiet,
        &mut violations,
    )
    .await;

    let keys = gate.keys.lock().expect("keys").clone();
    let keys_stable = keys.len() >= 2 && keys.iter().all(|key| key == &keys[0]);
    Ok(ChargeReport {
        runs: gate.runs.load(Ordering::SeqCst),
        charges: gate.charges.load(Ordering::SeqCst),
        keys_stable,
        receipt: gate.seen.lock().expect("seen").clone().unwrap_or_default(),
        trace,
        violations,
    })
}

fn spine_ids<J, R, O, A, W, Cn, I, L>(
    _runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
) -> Arc<dyn IdGenerator> {
    // Rebuild keeps the stores. The id generator is only used for new ids, and
    // this script does not allocate one after the crash. A fresh generator is unused.
    Arc::new(stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator::new(1))
}

fn show_result<T: std::fmt::Display>(value: &Result<T>) -> String {
    match value {
        Ok(value) => value.to_string(),
        Err(err) => format!("err {err}"),
    }
}

async fn admit<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: &SimClock,
    spec: &mut model::Spec,
    op: &Op,
    faults: &FaultPlan,
    violations: &mut Vec<String>,
) where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    if let Err(err) = observe_and_admit(runtime, clock, spec, Some(op), faults).await {
        violations.push(err);
    }
}

pub fn trace_hash(lines: &[String]) -> String {
    let mut hasher = Sha256::new();
    for line in lines {
        hasher.update(line.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}
