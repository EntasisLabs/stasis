use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration as StdDuration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stasis::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
use stasis::application::runtime::retention::RetentionPolicy;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::domain::errors::{Result, StasisError};
use stasis::domain::runtime::inbound_trigger::{
    INBOUND_TRIGGER_SCHEMA_VERSION_V1, InboundProtocol,
};
use stasis::domain::runtime::job::{BackoffPolicy, Job, JobState, NewJob};
use stasis::domain::runtime::outbox::OutboxPublishPolicy;
use stasis::domain::runtime::recurring::RecurringDefinition;
use stasis::domain::runtime::typed_contract::StasisEvent;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::ports::outbound::runtime::event_publisher::EventPublisher;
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
use crate::faults::FaultPlan;
use crate::model::{self, Snapshot};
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

struct SimPublisher {
    seed: u64,
    heal: Arc<AtomicBool>,
}

#[async_trait]
impl EventPublisher for SimPublisher {
    async fn publish(&self, event: &stasis::domain::runtime::outbox::OutboxEvent) -> Result<()> {
        if self.heal.load(Ordering::SeqCst) {
            return Ok(());
        }
        if hash_key(
            &event.event_id,
            u64::from(event.publish_attempts),
            self.seed,
        )
        .is_multiple_of(4)
        {
            Err(StasisError::PortFailure("net".into()))
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub trace: Vec<String>,
    pub projection: String,
    pub violations: Vec<String>,
}

pub async fn run_backend<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: Arc<SimClock>,
    seed: u64,
    steps: usize,
    faults: &FaultPlan,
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
    runtime.register_handler(SimHandler {
        clock: clock.clone(),
        seed: crate::rng::split(seed, "handler"),
        heal: heal.clone(),
    })?;
    runtime.register_event_publisher(SimPublisher {
        seed: crate::rng::split(seed, "publisher"),
        heal: heal.clone(),
    })?;
    runtime.configure_outbox_publish_policy(OutboxPublishPolicy {
        max_attempts: config.publish_max_attempts,
        base_delay_seconds: config.backoff_base_seconds,
        max_delay_seconds: config.backoff_max_seconds,
    })?;
    runtime.configure_retention_policy(RetentionPolicy {
        terminal_ttl_days: config.receipt_ttl_days,
        receipt_ttl_days: config.receipt_ttl_days,
        cleanup_ttl_days: config.receipt_ttl_days,
    })?;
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
            next_run_at: clock.now(),
            last_run_at: None,
            lease_owner: None,
            lease_expires_at: None,
        })
        .await?;

    let mut ops = script(seed, steps, &config);
    let heal_after = ops.len();
    ops.extend(quiesce(&config));

    let mut trace = Vec::new();
    let mut violations = Vec::new();
    let mut spec = model::Spec::boot(seed, &config, clock.now());
    let mut model_stopped = false;
    if let Err(err) = observe_and_admit(runtime, &clock, &mut spec, None, faults).await {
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

    for (index, op) in ops.iter().enumerate() {
        if model_stopped {
            break;
        }
        if index >= heal_after {
            heal.store(true, Ordering::SeqCst);
        }
        let now = clock.now();
        let line = apply(runtime, &clock, &config, op, now).await;
        trace.push(line);
        if let Err(err) = observe_and_admit(runtime, &clock, &mut spec, Some(op), faults).await {
            violations.push(format!("step {index}: {err}"));
            model_stopped = true;
            break;
        }
        audit(
            runtime,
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
    }

    let now = clock.now();
    if !model_stopped {
        liveness(runtime, now, &mut violations).await?;
    }
    let projection = project(runtime).await?;
    Ok(Outcome {
        trace,
        projection,
        violations,
    })
}

async fn apply<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    clock: &SimClock,
    config: &SimConfig,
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
    let show = |prefix: &str, result: Result<String>| match result {
        Ok(value) => format!("{prefix} {value}"),
        Err(err) => format!("{prefix} err {err}"),
    };
    match op {
        Op::Enqueue { n, queue, priority } => {
            let job = new_job(*n, *queue, *priority, config, now);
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
        Op::Advance { secs } => {
            clock.advance(*secs);
            format!("advance {secs}")
        }
        Op::Fault => "fault none".into(),
        Op::EnqueueIdempotent => {
            let mut first = new_job(10_000, 0, 0, config, now).into_job();
            first.id = "dup-a".into();
            first.idempotency_key = "sim-dup".into();
            let mut second = new_job(10_001, 0, 0, config, now).into_job();
            second.id = "dup-b".into();
            second.idempotency_key = "sim-dup".into();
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

async fn observe_and_admit<J, R, O, A, W, Cn, I, L>(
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

async fn liveness<J, R, O, A, W, Cn, I, L>(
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

async fn project<J, R, O, A, W, Cn, I, L>(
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

pub fn trace_hash(lines: &[String]) -> String {
    let mut hasher = Sha256::new();
    for line in lines {
        hasher.update(line.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}
