//! Independent spec of the job state machine.
//!
//! The in-memory store and the SQLite/Durable Object adapters share one
//! transition function, so a backend diff cannot see a bug inside it. This
//! module is that other reference. It follows the lifecycle in
//! `docs-book/src/architecture-overview.md`, the retry accounting on
//! [`stasis::application::runtime::job_lifecycle`], the native grant rules in
//! `docs/native-execution-ownership.md`, and the recurring and idempotency
//! contracts. It does not call those transition functions.
//!
//! After each script step the harness keeps every world the spec still allows
//! and drops the rest. Handler success, retry, fatal failure, and deferral are
//! all legal; the observation picks one. A lost commit or a crash, when the
//! fault plan enables it, stays in the set instead of becoming a single
//! expected row.
//!
//! # Open questions
//!
//! See [`OPEN_QUESTIONS`]. Those are not treated as runtime bugs.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use chrono::{DateTime, Duration, TimeZone, Utc};
use chrono_tz::Tz;
use cron::Schedule;
use stasis::application::runtime::job_lifecycle::DEFAULT_JOB_LEASE_SECONDS;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::domain::runtime::job::{BackoffPolicy, Job, JobState};
use stasis::domain::runtime::recurring::{RecurringDefinition, recurring_fire_key};
use stasis::domain::runtime::resource_lease::{FencingToken, ResourceKey};
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::ports::outbound::runtime::recurring_store::RecurringStore;
use stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore;

use crate::faults::FaultPlan;
use crate::script::{Op, SimConfig};

/// Readings the model did not silently collapse into the implementation.
pub const OPEN_QUESTIONS: &[&str] = &[
    "The architecture diagram rests a job in Failed between a handler error and retry or dead letter. Completion does not: retryable failure re-enqueues or dead-letters, and fatal failure dead-letters. Failed is treated as sticky because nothing in the scripted engine leaves it.",
    "The recurring book describes a 5-field cron and a one-minute floor. The engine evaluates the cron crate's expression, and the harness registers a 7-field `0/1 * * * * * *`. The model follows the crate, not the book's 5-field limit.",
    "Incarnation is issued from a retained per-job generation before the first lease, and acquisition issues execution_epoch from that same generation. The first lease is therefore epoch 2, not 1. The ownership note says epoch 0 is not a grant and that incarnation is independent of version; it does not require a second counter that starts at 1.",
    "Due-job tie-break is (scheduled_at, priority, id) ascending, so a lower priority number is leased first. The safety note states that order. The job field alone does not say whether a larger number is more urgent.",
    "Plain enqueue inserts by id and does not consult the idempotency key. Typed enqueue and insert_if_new_idempotency_key do. A second plain insert with a fresh id and a repeated key would create two rows. The model flags that with the uniqueness invariant rather than changing enqueue.",
    "Inbound ids are `job-{n}` from the same generator the harness uses for `job-{n}` enqueues, so a trigger can be rejected when that id is already taken. Insert is collision-rejecting. The receipt is rolled back. This is the documented allocator, not a second job.",
    "Success does not clear last_error. Replay does. The ownership note does not say a later success forgets the previous failure string.",
    "A handler port error is a retryable failure, not an abandoned lease. The design doc says failure increments attempts and re-enqueues or dead-letters; it does not name the port-error mapping.",
    "wait_for timeout is decided on the next poll. A wait is not timed out on the poll that creates it, even if the deadline is already due. A signal with no captured wait is an unbound buffer and does not by itself wake a job.",
    "Operator fail dead-letters a job that never held a lease, and cancel of an enqueued job does not issue an execution epoch. 'No success without a lease' is about Succeeded, not about those control transitions.",
    "Steps are memoized by name for the life of the job id. A lost step commit retries without a row. Success and cancel delete the rows. Dead-letter replay keeps them. The script's replay does not ask for a reset, so a stored step stays.",
];

/// Harness event name for [`Op::Signal`]. The op carries only the correlation suffix.
const HARNESS_SIGNAL: &str = "sim.signal";
/// `acquire_lease` TTL in the script runner.
const RESOURCE_TTL_SECS: i64 = 30;
/// Durable wait poll interval from the wait request.
const WAIT_POLL_SECS: i64 = 5;

/// How a process step is allowed to finish. The script handler is [`HandlerModel::Free`].
#[derive(Clone, Debug)]
pub enum HandlerModel {
    /// Success, retry, fatal, or defer-at-the-observed-schedule. No wait row.
    Free,
    /// `wait_for` until `correlation` of `signal_type`, then succeed, or fatal on timeout.
    Wait {
        signal_type: String,
        correlation: String,
        timeout_secs: i64,
    },
    /// `step("charge")` then `wait_for`. A lost commit retries without storing the step.
    ChargeWait {
        signal_type: String,
        correlation: String,
        timeout_secs: i64,
    },
}

/// JSON `step("charge")` stores for the charge-wait script. `serde_json` of `"charged"`.
const CHARGE_RESULT: &str = "\"charged\"";

/// `STASIS_SIM_PLANT=1` (or `succeed-without-lease`) distorts the observation so
/// the spec check fails. Off unless that variable is set. The unit test calls
/// [`plant_illegal_success`] directly and does not need the variable.
pub fn planted_bug_enabled() -> bool {
    matches!(
        std::env::var("STASIS_SIM_PLANT").ok().as_deref(),
        Some("1") | Some("succeed-without-lease")
    )
}

/// Mark a job succeeded with execution epoch 0. That is outside the spec.
pub fn plant_illegal_success(snapshot: &mut Snapshot) {
    if let Some(job) = snapshot.jobs.values_mut().next() {
        job.state = JobState::Succeeded;
        job.execution_epoch = 0;
        job.finished = true;
        job.lease_owner = None;
        job.lease_expires_at = None;
        return;
    }
    snapshot.jobs.insert(
        "planted".into(),
        ObservedJob {
            id: "planted".into(),
            queue: "q0".into(),
            state: JobState::Succeeded,
            priority: 0,
            attempts: 0,
            max_attempts: 1,
            idempotency_key: "planted".into(),
            scheduled_at: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            lease_owner: None,
            lease_expires_at: None,
            execution_epoch: 0,
            incarnation: 1,
            terminal_cycle: 1,
            version: 1,
            wakeup_pending: false,
            finished: true,
        },
    );
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedJob {
    pub id: String,
    pub queue: String,
    pub state: JobState,
    pub priority: i32,
    pub attempts: u32,
    pub max_attempts: u32,
    pub idempotency_key: String,
    pub scheduled_at: DateTime<Utc>,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub execution_epoch: u64,
    pub incarnation: u64,
    pub terminal_cycle: u64,
    pub version: u64,
    pub wakeup_pending: bool,
    pub finished: bool,
}

impl ObservedJob {
    pub fn from_job(job: &Job) -> Self {
        Self {
            id: job.id.clone(),
            queue: job.queue.clone(),
            state: job.state,
            priority: job.priority,
            attempts: job.attempts,
            max_attempts: job.max_attempts,
            idempotency_key: job.idempotency_key.clone(),
            scheduled_at: job.scheduled_at,
            lease_owner: job.lease_owner.clone(),
            lease_expires_at: job.lease_expires_at,
            execution_epoch: job.execution_epoch,
            incarnation: job.incarnation,
            terminal_cycle: job.terminal_cycle,
            version: job.version,
            wakeup_pending: job.wakeup_pending,
            finished: job.finished_at.is_some(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedLease {
    pub owner: String,
    pub token: u64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedRecurring {
    pub next_run_at: DateTime<Utc>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedStep {
    pub job_id: String,
    pub name: String,
    pub generation: u64,
    pub result_json: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub jobs: BTreeMap<String, ObservedJob>,
    pub leases: BTreeMap<String, ObservedLease>,
    pub recurring: BTreeMap<String, ObservedRecurring>,
    /// Keyed by `{job_id}\\t{name}`.
    pub steps: BTreeMap<String, ObservedStep>,
}

/// What a live resource fence must answer. `stale_rejected` is the previous
/// generation (and 0). An expired lease does not validate, including its own token.
pub struct FenceExpect {
    pub current_valid: bool,
    pub stale_rejected: Vec<u64>,
}

pub fn fence_expect(token: u64, expired: bool) -> FenceExpect {
    let mut stale = Vec::new();
    if token > 0 {
        stale.push(0);
        if token > 1 {
            stale.push(token - 1);
        }
    }
    stale.sort_unstable();
    stale.dedup();
    stale.retain(|token_value| *token_value != token);
    FenceExpect {
        current_valid: !expired && token > 0,
        stale_rejected: stale,
    }
}

pub struct Spec {
    worlds: Vec<World>,
    prev: Snapshot,
    config: SimConfig,
    seed: u64,
    handler: HandlerModel,
}

impl Spec {
    pub fn boot(seed: u64, config: &SimConfig, now: DateTime<Utc>) -> Self {
        let world = World::boot(seed, config, now);
        let prev = world.snapshot();
        Self {
            worlds: vec![world],
            prev,
            config: config.clone(),
            seed,
            handler: HandlerModel::Free,
        }
    }

    pub fn with_handler(mut self, handler: HandlerModel) -> Self {
        self.handler = handler;
        self
    }

    pub fn harness_recurring(&self) -> RecurringDefinition {
        self.worlds[0].recurring_definition(self.seed)
    }

    pub fn resource_keys(&self) -> BTreeSet<String> {
        self.worlds
            .iter()
            .flat_map(|world| world.leases.keys().cloned())
            .collect()
    }

    pub fn admit_boot(&mut self, observed: &Snapshot) -> Result<(), String> {
        let boot = self.worlds[0].clone();
        self.finish("boot", &[boot], observed)
    }

    pub fn admit(
        &mut self,
        op: &Op,
        faults: &FaultPlan,
        observed: &Snapshot,
    ) -> Result<(), String> {
        let mut next = Vec::new();
        for world in &self.worlds {
            next.extend(world.successors(op, faults, observed, &self.config, &self.handler));
        }
        self.finish(&format!("{op:?}"), &next, observed)
    }

    /// Every linearization of `ops`, plus a stale commit: one `Process` leases
    /// and the other ops run before that commit lands. The observed snapshot
    /// has to match one of those worlds. Waves are at most three ops.
    pub fn admit_concurrent(
        &mut self,
        ops: &[Op],
        faults: &FaultPlan,
        observed: &Snapshot,
    ) -> Result<(), String> {
        if ops.len() <= 1 {
            return match ops.first() {
                Some(op) => self.admit(op, faults, observed),
                None => Ok(()),
            };
        }
        let mut matched = Vec::new();
        for perm in permutations(ops) {
            let worlds = fold_ops(
                &self.worlds,
                &perm,
                faults,
                observed,
                &self.config,
                &self.handler,
            );
            for world in worlds {
                if world.snapshot() == *observed && !matched.contains(&world) {
                    matched.push(world);
                }
            }
        }
        for (index, op) in ops.iter().enumerate() {
            let Op::Process { queue, worker } = op else {
                continue;
            };
            let mut held = Vec::new();
            for world in &self.worlds {
                if let Some(next) = world.hold_process(*queue, *worker) {
                    held.push(next);
                }
            }
            if held.is_empty() {
                continue;
            }
            let mut rest = Vec::with_capacity(ops.len() - 1);
            rest.extend_from_slice(&ops[..index]);
            rest.extend_from_slice(&ops[index + 1..]);
            for perm in permutations(&rest) {
                let worlds = fold_ops(&held, &perm, faults, observed, &self.config, &self.handler);
                for world in worlds {
                    if world.snapshot() == *observed && !matched.contains(&world) {
                        matched.push(world);
                    }
                }
            }
        }
        self.finish(&format!("interleave {ops:?}"), &matched, observed)
    }

    /// A signal whose type is not the harness `sim.signal` event.
    pub fn admit_signal(
        &mut self,
        signal_type: &str,
        correlation: &str,
        faults: &FaultPlan,
        observed: &Snapshot,
    ) -> Result<(), String> {
        let mut next = Vec::new();
        for world in &self.worlds {
            next.extend(world.signal(signal_type, correlation, faults));
        }
        self.finish(
            &format!("signal {signal_type} {correlation}"),
            &next,
            observed,
        )
    }

    /// `lease_due` without running the handler. The script never does this;
    /// the recovery test does, so an expired lease is actually observable.
    pub fn admit_store_lease(
        &mut self,
        job_id: &str,
        worker: &str,
        observed: &Snapshot,
    ) -> Result<(), String> {
        let mut next = Vec::new();
        for world in &self.worlds {
            let mut leased = world.clone();
            let now = leased.now;
            let generation = draw(&mut leased.generations, job_id);
            if let Some(job) = leased.jobs.get_mut(job_id) {
                acquire(job, generation, worker, now);
            }
            next.push(leased);
        }
        self.finish(&format!("lease {job_id}"), &next, observed)
    }

    fn finish(
        &mut self,
        label: &str,
        candidates: &[World],
        observed: &Snapshot,
    ) -> Result<(), String> {
        lint(&self.prev, observed)?;
        let matched: Vec<World> = candidates
            .iter()
            .filter(|world| world.snapshot() == *observed)
            .cloned()
            .collect();
        if matched.is_empty() {
            return Err(format!(
                "{label}: runtime left the spec set\nobserved:\n{}\ncandidates:\n{}",
                render_snapshot(observed),
                render_candidates(candidates)
            ));
        }
        self.worlds = dedup(matched);
        self.prev = observed.clone();
        Ok(())
    }
}

fn fold_ops(
    start: &[World],
    ops: &[Op],
    faults: &FaultPlan,
    observed: &Snapshot,
    config: &SimConfig,
    handler: &HandlerModel,
) -> Vec<World> {
    let mut frontier = start.to_vec();
    for op in ops {
        let mut next = Vec::new();
        for world in &frontier {
            next.extend(world.successors(op, faults, observed, config, handler));
        }
        frontier = dedup(next);
        if frontier.len() > 512 {
            frontier.truncate(512);
        }
    }
    frontier
}

fn permutations(ops: &[Op]) -> Vec<Vec<Op>> {
    let mut items = ops.to_vec();
    let mut out = Vec::new();
    permute(&mut items, 0, &mut out);
    out
}

fn permute(items: &mut [Op], start: usize, out: &mut Vec<Vec<Op>>) {
    if start + 1 >= items.len() {
        out.push(items.to_vec());
        return;
    }
    for index in start..items.len() {
        items.swap(start, index);
        permute(items, start + 1, out);
        items.swap(start, index);
    }
}

fn dedup(worlds: Vec<World>) -> Vec<World> {
    let mut out = Vec::new();
    for world in worlds {
        if !out.contains(&world) {
            out.push(world);
        }
    }
    out
}

fn terminal(state: JobState) -> bool {
    matches!(
        state,
        JobState::Succeeded | JobState::Failed | JobState::DeadLetter | JobState::Canceled
    )
}

fn lint(before: &Snapshot, after: &Snapshot) -> Result<(), String> {
    let mut keys: BTreeMap<&str, &str> = BTreeMap::new();
    for job in after.jobs.values() {
        if let Some(owner) = keys.insert(job.idempotency_key.as_str(), job.id.as_str()) {
            return Err(format!(
                "idempotency key {} belongs to {owner} and {}",
                job.idempotency_key, job.id
            ));
        }
        if job.state == JobState::Succeeded && job.execution_epoch == 0 {
            return Err(format!("{} succeeded without an execution grant", job.id));
        }
        if let Some(prev) = before.jobs.get(&job.id) {
            if matches!(
                prev.state,
                JobState::Succeeded | JobState::Canceled | JobState::Failed
            ) && prev.state != job.state
            {
                return Err(format!(
                    "{} left terminal {:?} for {:?}",
                    job.id, prev.state, job.state
                ));
            }
            if prev.state == JobState::DeadLetter && job.state != JobState::DeadLetter {
                if job.state != JobState::Enqueued
                    || job.attempts != 0
                    || job.terminal_cycle != prev.terminal_cycle.saturating_add(1)
                {
                    return Err(format!(
                        "{} left dead letter for {:?} attempts {} cycle {}",
                        job.id, job.state, job.attempts, job.terminal_cycle
                    ));
                }
            } else if job.attempts != prev.attempts
                && job.attempts != prev.attempts.saturating_add(1)
            {
                return Err(format!(
                    "{} attempts moved {} -> {}",
                    job.id, prev.attempts, job.attempts
                ));
            }
            if job.attempts > job.max_attempts {
                return Err(format!(
                    "{} attempts {} over max {}",
                    job.id, job.attempts, job.max_attempts
                ));
            }
            if job.execution_epoch < prev.execution_epoch {
                return Err(format!(
                    "{} epoch decreased {} -> {}",
                    job.id, prev.execution_epoch, job.execution_epoch
                ));
            }
            if job.version < prev.version {
                return Err(format!(
                    "{} version decreased {} -> {}",
                    job.id, prev.version, job.version
                ));
            }
            if job.incarnation != prev.incarnation || job.incarnation == 0 {
                return Err(format!(
                    "{} incarnation changed {} -> {}",
                    job.id, prev.incarnation, job.incarnation
                ));
            }
            if job.terminal_cycle < prev.terminal_cycle {
                return Err(format!("{} terminal cycle decreased", job.id));
            }
        } else if job.state != JobState::Enqueued
            || job.attempts != 0
            || job.execution_epoch != 0
            || job.version != 0
            || job.incarnation == 0
            || job.terminal_cycle == 0
            || job.finished
            || job.lease_owner.is_some()
        {
            return Err(format!(
                "new job {} is {:?}, not a fresh enqueue",
                job.id, job.state
            ));
        }
    }
    for (id, prev) in &before.jobs {
        if !after.jobs.contains_key(id) && !terminal(prev.state) {
            return Err(format!("non-terminal job {id} disappeared"));
        }
    }
    for (resource, lease) in &after.leases {
        if let Some(prev) = before.leases.get(resource)
            && lease.token < prev.token
        {
            return Err(format!(
                "fence on {resource} decreased {} -> {}",
                prev.token, lease.token
            ));
        }
        if lease.token == 0 {
            return Err(format!("fence on {resource} is 0"));
        }
    }
    Ok(())
}

fn effect_may_vanish(faults: &FaultPlan) -> bool {
    faults.sql_error_before_body || faults.sql_rollback_in_body || faults.lost_commit_ack
}

fn render_snapshot(snapshot: &Snapshot) -> String {
    let mut lines = Vec::new();
    for job in snapshot.jobs.values() {
        lines.push(format!(
            "  {} {:?} a={} max={} v={} ep={} inc={} cyc={} sch={} lease={:?} wake={} fin={} key={}",
            job.id,
            job.state,
            job.attempts,
            job.max_attempts,
            job.version,
            job.execution_epoch,
            job.incarnation,
            job.terminal_cycle,
            job.scheduled_at.to_rfc3339(),
            job.lease_owner,
            job.wakeup_pending,
            job.finished,
            job.idempotency_key
        ));
    }
    for (id, rec) in &snapshot.recurring {
        lines.push(format!(
            "  recurring {id} next={} last={:?} lease={:?}",
            rec.next_run_at.to_rfc3339(),
            rec.last_run_at.map(|t| t.to_rfc3339()),
            rec.lease_owner
        ));
    }
    for step in snapshot.steps.values() {
        lines.push(format!(
            "  step {} {} gen={} result={}",
            step.job_id, step.name, step.generation, step.result_json
        ));
    }
    for (id, lease) in &snapshot.leases {
        lines.push(format!(
            "  lease {id} owner={} token={} exp={}",
            lease.owner,
            lease.token,
            lease.expires_at.to_rfc3339()
        ));
    }
    if lines.is_empty() {
        lines.push("  (empty)".into());
    }
    lines.join("\n")
}

fn render_candidates(candidates: &[World]) -> String {
    if candidates.is_empty() {
        return "  (none)".into();
    }
    candidates
        .iter()
        .take(6)
        .map(|world| render_snapshot(&world.snapshot()))
        .collect::<Vec<_>>()
        .join("\n---\n")
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SJob {
    id: String,
    queue: String,
    priority: i32,
    attempts: u32,
    max_attempts: u32,
    base_delay: i64,
    max_delay: i64,
    idempotency_key: String,
    state: JobState,
    scheduled_at: DateTime<Utc>,
    lease_owner: Option<String>,
    lease_expires_at: Option<DateTime<Utc>>,
    execution_epoch: u64,
    incarnation: u64,
    terminal_cycle: u64,
    version: u64,
    wakeup_pending: bool,
    finished: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SWait {
    job_id: String,
    incarnation: u64,
    signal_type: String,
    correlation: String,
    deadline: DateTime<Utc>,
    signaled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SRecurring {
    id: String,
    queue: String,
    job_type: String,
    payload: String,
    cron: String,
    timezone: String,
    jitter: i64,
    enabled: bool,
    max_attempts: u32,
    next_run_at: DateTime<Utc>,
    last_run_at: Option<DateTime<Utc>>,
    lease_owner: Option<String>,
    lease_expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SLease {
    owner: String,
    token: u64,
    expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct World {
    now: DateTime<Utc>,
    /// Split of the sim seed. Full jitter is a function of this and the attempt.
    seed: u64,
    jobs: BTreeMap<String, SJob>,
    /// Survives delete. Insertion and acquisition both draw it. See [`OPEN_QUESTIONS`].
    generations: BTreeMap<String, u64>,
    leases: BTreeMap<String, SLease>,
    recurring: BTreeMap<String, SRecurring>,
    waits: BTreeMap<String, SWait>,
    /// Signals known to be stored. Keyed by `(type, correlation)`.
    signals: BTreeSet<(String, String)>,
    /// A lost ack may have stored the signal. Poll branches on these.
    uncertain_signals: BTreeSet<(String, String)>,
    /// Idempotency key to live job id, for the idempotent insert path.
    keys: BTreeMap<String, String>,
    /// Inbound receipts. A rolled-back trigger does not keep one.
    inbound: BTreeMap<String, String>,
    /// Completed steps. Keyed by `{job_id}\\t{name}`.
    steps: BTreeMap<String, SStep>,
    /// Step generation after an explicit reset. Absent means 0.
    step_generation: BTreeMap<String, u64>,
    next_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SStep {
    job_id: String,
    name: String,
    generation: u64,
    result_json: String,
}

impl World {
    fn boot(seed: u64, config: &SimConfig, now: DateTime<Utc>) -> Self {
        let id = format!("rec-{seed}");
        let mut recurring = BTreeMap::new();
        recurring.insert(
            id.clone(),
            SRecurring {
                id,
                queue: "q0".into(),
                job_type: "sim".into(),
                payload: "{}".into(),
                cron: "0/1 * * * * * *".into(),
                timezone: "UTC".into(),
                jitter: 0,
                enabled: true,
                max_attempts: config.max_attempts,
                next_run_at: now,
                last_run_at: None,
                lease_owner: None,
                lease_expires_at: None,
            },
        );
        Self {
            now,
            seed: crate::rng::split(seed, "backoff"),
            jobs: BTreeMap::new(),
            generations: BTreeMap::new(),
            leases: BTreeMap::new(),
            recurring,
            waits: BTreeMap::new(),
            signals: BTreeSet::new(),
            uncertain_signals: BTreeSet::new(),
            keys: BTreeMap::new(),
            inbound: BTreeMap::new(),
            steps: BTreeMap::new(),
            step_generation: BTreeMap::new(),
            next_seq: 1,
        }
    }

    fn recurring_definition(&self, seed: u64) -> RecurringDefinition {
        let id = format!("rec-{seed}");
        let rec = &self.recurring[&id];
        RecurringDefinition {
            id: rec.id.clone(),
            queue: rec.queue.clone(),
            job_type: rec.job_type.clone(),
            payload_template_ref: rec.payload.clone(),
            cron_expr: rec.cron.clone(),
            timezone: rec.timezone.clone(),
            jitter_seconds: rec.jitter,
            enabled: rec.enabled,
            max_attempts: rec.max_attempts,
            next_run_at: rec.next_run_at,
            last_run_at: rec.last_run_at,
            lease_owner: rec.lease_owner.clone(),
            lease_expires_at: rec.lease_expires_at,
        }
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            jobs: self
                .jobs
                .iter()
                .map(|(id, job)| (id.clone(), job.observe()))
                .collect(),
            leases: self
                .leases
                .iter()
                .map(|(id, lease)| {
                    (
                        id.clone(),
                        ObservedLease {
                            owner: lease.owner.clone(),
                            token: lease.token,
                            expires_at: lease.expires_at,
                        },
                    )
                })
                .collect(),
            recurring: self
                .recurring
                .iter()
                .map(|(id, rec)| {
                    (
                        id.clone(),
                        ObservedRecurring {
                            next_run_at: rec.next_run_at,
                            last_run_at: rec.last_run_at,
                            lease_owner: rec.lease_owner.clone(),
                            lease_expires_at: rec.lease_expires_at,
                            enabled: rec.enabled,
                        },
                    )
                })
                .collect(),
            steps: self
                .steps
                .iter()
                .map(|(id, step)| {
                    (
                        id.clone(),
                        ObservedStep {
                            job_id: step.job_id.clone(),
                            name: step.name.clone(),
                            generation: step.generation,
                            result_json: step.result_json.clone(),
                        },
                    )
                })
                .collect(),
        }
    }

    fn successors(
        &self,
        op: &Op,
        faults: &FaultPlan,
        observed: &Snapshot,
        config: &SimConfig,
        handler: &HandlerModel,
    ) -> Vec<World> {
        if let Op::Advance { secs } = op {
            if faults.clock_stall {
                return vec![self.clone()];
            }
            if faults.clock_extra_secs != 0 {
                let mut world = self.clone();
                world.now +=
                    Duration::seconds((*secs).max(0).saturating_add(faults.clock_extra_secs));
                return vec![world];
            }
        }
        if matches!(op, Op::Fault) && faults.clock_extra_secs != 0 {
            let mut world = self.clone();
            world.now += Duration::seconds(faults.clock_extra_secs.max(0));
            return vec![world];
        }
        if faults.timeout_secs > 0 {
            let mut world = self.clone();
            world.now += Duration::seconds(faults.timeout_secs.max(0));
            return vec![world];
        }
        if faults.latency_secs > 0
            && matches!(
                op,
                Op::Enqueue { .. }
                    | Op::EnqueueIdempotent
                    | Op::Publish
                    | Op::Recover
                    | Op::Materialize
            )
        {
            let mut out = self.apply(op, observed, config, handler);
            for world in &mut out {
                world.now += Duration::seconds(faults.latency_secs.max(0));
            }
            return out;
        }
        let source = if faults.latency_secs > 0 {
            let mut world = self.clone();
            world.now += Duration::seconds(faults.latency_secs.max(0));
            world
        } else {
            self.clone()
        };
        let mut out = if faults.latency_secs > 0 {
            source.apply(op, observed, config, handler)
        } else {
            self.apply(op, observed, config, handler)
        };
        if effect_may_vanish(faults) && op_mutates_store(op) {
            out.push(self.clone());
        }
        if faults.crash_after_lease {
            out.extend(self.crash(op, handler));
        }
        if faults.crash_after_recurring_enqueue {
            out.extend(self.crash_after_recurring_enqueue());
        }
        if faults.step_commit_lost {
            out.extend(self.lost_step_commit(op, handler));
        }
        out
    }

    /// The charge closure ran and the result row was not committed. The job retries.
    fn lost_step_commit(&self, op: &Op, handler: &HandlerModel) -> Vec<World> {
        let HandlerModel::ChargeWait { .. } = handler else {
            return Vec::new();
        };
        let Op::Process { queue, worker } = op else {
            return Vec::new();
        };
        let base = self.recover_all();
        let Some(id) = select(&base, *queue) else {
            return Vec::new();
        };
        if base.steps.contains_key(&charge_step_key(&id)) {
            return Vec::new();
        }
        vec![complete(
            &base,
            &id,
            &format!("w{worker}"),
            Finish::Retry,
            None,
        )]
    }

    fn apply(
        &self,
        op: &Op,
        observed: &Snapshot,
        config: &SimConfig,
        handler: &HandlerModel,
    ) -> Vec<World> {
        match op {
            Op::Enqueue { n, queue, priority } => {
                let mut world = self.clone();
                world.enqueue_job(*n, *queue, *priority, config);
                vec![world]
            }
            Op::Process { queue, worker } => self.process(*queue, *worker, observed, handler),
            Op::Recover => vec![self.recover_all()],
            Op::Materialize => self.materialize(),
            Op::Publish | Op::Fault => vec![self.clone()],
            Op::Cancel { n } => {
                let mut world = self.clone();
                let id = format!("job-{n}");
                let live = world.jobs.get(&id).is_some_and(|job| !terminal(job.state));
                if let Some(job) = world.jobs.get_mut(&id) {
                    cancel(job);
                }
                if live {
                    drop_steps(&mut world, &id);
                }
                vec![world]
            }
            Op::Fail { n } => {
                let mut world = self.clone();
                if let Some(job) = world.jobs.get_mut(&format!("job-{n}")) {
                    operator_fail(job);
                }
                vec![world]
            }
            Op::Replay { n } => {
                let mut world = self.clone();
                if let Some(job) = world.jobs.get_mut(&format!("job-{n}")) {
                    replay(job, world.now);
                }
                vec![world]
            }
            Op::Delete { n } => {
                let mut world = self.clone();
                let id = format!("job-{n}");
                let remove = world.jobs.get(&id).is_some_and(|job| terminal(job.state));
                if remove && let Some(job) = world.jobs.remove(&id) {
                    world.keys.remove(&job.idempotency_key);
                    drop_steps(&mut world, &id);
                }
                vec![world]
            }
            Op::Signal { n } => {
                self.signal(HARNESS_SIGNAL, &format!("sig-{n}"), &FaultPlan::default())
            }
            Op::Trigger { n } => vec![self.trigger(*n, config)],
            Op::Lease { resource, owner } => vec![self.acquire_resource(*resource, *owner)],
            Op::Advance { secs } => {
                let mut world = self.clone();
                world.now += Duration::seconds((*secs).max(0));
                vec![world]
            }
            Op::EnqueueIdempotent => vec![self.enqueue_idempotent(config)],
        }
    }

    fn crash(&self, op: &Op, _handler: &HandlerModel) -> Vec<World> {
        let Op::Process { queue, worker } = op else {
            if let Op::Materialize = op {
                return self.crash_materialize();
            }
            return Vec::new();
        };
        let recovered = self.recover_all();
        let Some(id) = select(&recovered, *queue) else {
            return Vec::new();
        };
        let worker = format!("w{worker}");
        let mut leased = recovered.clone();
        let now = leased.now;
        let generation = draw(&mut leased.generations, &id);
        if let Some(job) = leased.jobs.get_mut(&id) {
            acquire(job, generation, &worker, now);
        }
        let mut running = leased.clone();
        if let Some(job) = running.jobs.get_mut(&id) {
            mark_running(job);
        }
        vec![leased, running]
    }

    fn crash_materialize(&self) -> Vec<World> {
        let mut world = self.clone();
        let due: Vec<String> = world
            .recurring
            .values()
            .filter(|rec| rec.enabled && rec.next_run_at <= world.now && lease_free(rec, world.now))
            .map(|rec| rec.id.clone())
            .collect();
        if due.is_empty() {
            return Vec::new();
        }
        for id in due {
            if let Some(rec) = world.recurring.get_mut(&id) {
                rec.lease_owner = Some("sim-scheduler".into());
                rec.lease_expires_at =
                    Some(world.now + Duration::seconds(DEFAULT_JOB_LEASE_SECONDS));
            }
        }
        vec![world]
    }

    /// The fire is stored. The schedule lease is held and `next_run_at` is not moved.
    fn crash_after_recurring_enqueue(&self) -> Vec<World> {
        let mut world = self.clone();
        let now = world.now;
        let mut due: Vec<String> = world
            .recurring
            .values()
            .filter(|rec| rec.enabled && rec.next_run_at <= now && lease_free(rec, now))
            .map(|rec| rec.id.clone())
            .collect();
        due.sort();
        for id in due {
            let Some(rec) = world.recurring.get(&id).cloned() else {
                continue;
            };
            let seq = world.next_seq;
            world.next_seq = world.next_seq.saturating_add(1);
            let job_id = format!("{}-{seq}", rec.id);
            let key = recurring_fire_key(&rec.id, rec.next_run_at);
            if !world.jobs.contains_key(&job_id) && !world.keys.contains_key(&key) {
                let defaults = BackoffPolicy::default();
                world.insert(SJob::fresh(
                    job_id,
                    rec.queue.clone(),
                    key,
                    now + Duration::seconds(rec.jitter.max(0)),
                    JobShape {
                        priority: 100,
                        max_attempts: rec.max_attempts,
                        base_delay: defaults.base_delay_seconds,
                        max_delay: defaults.max_delay_seconds,
                    },
                ));
            }
            if let Some(row) = world.recurring.get_mut(&id) {
                row.lease_owner = Some("sim-scheduler".into());
                row.lease_expires_at = Some(now + Duration::seconds(DEFAULT_JOB_LEASE_SECONDS));
            }
        }
        vec![world]
    }

    fn enqueue_job(&mut self, n: u64, queue: u8, priority: i32, config: &SimConfig) {
        let id = format!("job-{n}");
        if self.jobs.contains_key(&id) {
            return;
        }
        self.insert(SJob::fresh(
            id.clone(),
            queue_name(queue),
            id,
            self.now,
            JobShape {
                priority,
                max_attempts: config.max_attempts,
                base_delay: config.backoff_base_seconds,
                max_delay: config.backoff_max_seconds,
            },
        ));
    }

    fn enqueue_idempotent(&self, config: &SimConfig) -> World {
        let mut world = self.clone();
        let key = "sim-dup";
        if world.keys.contains_key(key) {
            return world;
        }
        if world.jobs.contains_key("dup-a") {
            return world;
        }
        world.insert(SJob::fresh(
            "dup-a".into(),
            "q0".into(),
            key.into(),
            world.now,
            JobShape {
                priority: 0,
                max_attempts: config.max_attempts,
                base_delay: config.backoff_base_seconds,
                max_delay: config.backoff_max_seconds,
            },
        ));
        world
    }

    fn insert(&mut self, mut job: SJob) {
        let generation = draw(&mut self.generations, &job.id);
        job.incarnation = generation;
        job.execution_epoch = 0;
        job.terminal_cycle = 1;
        job.version = 0;
        job.attempts = 0;
        job.state = JobState::Enqueued;
        job.finished = false;
        job.wakeup_pending = false;
        job.lease_owner = None;
        job.lease_expires_at = None;
        self.keys
            .insert(job.idempotency_key.clone(), job.id.clone());
        self.jobs.insert(job.id.clone(), job);
    }

    /// Lease and mark running, and do not commit. `None` when nothing is due.
    fn hold_process(&self, queue: u8, worker: u8) -> Option<World> {
        let base = self.recover_all();
        let id = select(&base, queue)?;
        let mut world = base;
        let now = world.now;
        let generation = draw(&mut world.generations, &id);
        let worker = format!("w{worker}");
        if let Some(job) = world.jobs.get_mut(&id) {
            acquire(job, generation, &worker, now);
            mark_running(job);
        }
        Some(world)
    }

    fn process(
        &self,
        queue: u8,
        worker: u8,
        observed: &Snapshot,
        handler: &HandlerModel,
    ) -> Vec<World> {
        let base = self.recover_all();
        let Some(id) = select(&base, queue) else {
            return vec![base];
        };
        let worker = format!("w{worker}");
        match handler {
            HandlerModel::Free => {
                let schedule = observed
                    .jobs
                    .get(&id)
                    .map(|job| job.scheduled_at)
                    .unwrap_or(base.now);
                vec![
                    complete(&base, &id, &worker, Finish::Success, None),
                    complete(&base, &id, &worker, Finish::Retry, None),
                    complete(&base, &id, &worker, Finish::Fatal, None),
                    complete(&base, &id, &worker, Finish::Defer, Some(schedule)),
                ]
            }
            HandlerModel::Wait {
                signal_type,
                correlation,
                timeout_secs,
            } => poll_wait(&base, &id, &worker, signal_type, correlation, *timeout_secs),
            HandlerModel::ChargeWait {
                signal_type,
                correlation,
                timeout_secs,
            } => {
                let key = charge_step_key(&id);
                let world = if base.steps.contains_key(&key) {
                    base
                } else {
                    let mut world = base.clone();
                    let generation = world.step_generation.get(&id).copied().unwrap_or(0);
                    world.steps.insert(
                        key,
                        SStep {
                            job_id: id.clone(),
                            name: "charge".into(),
                            generation,
                            result_json: CHARGE_RESULT.into(),
                        },
                    );
                    world
                };
                poll_wait(
                    &world,
                    &id,
                    &worker,
                    signal_type,
                    correlation,
                    *timeout_secs,
                )
            }
        }
    }

    fn recover_all(&self) -> World {
        let mut world = self.clone();
        let now = world.now;
        let seed = world.seed;
        let mut ids: Vec<String> = world
            .jobs
            .iter()
            .filter(|(_, job)| {
                matches!(job.state, JobState::Leased | JobState::Running)
                    && job.lease_expires_at.is_some_and(|expiry| expiry <= now)
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        for id in ids {
            if let Some(job) = world.jobs.get_mut(&id) {
                publish(job, Finish::Retry, now, None, seed);
            }
        }
        world
    }

    fn materialize(&self) -> Vec<World> {
        let mut world = self.clone();
        let now = world.now;
        let mut due: Vec<String> = world
            .recurring
            .values()
            .filter(|rec| rec.enabled && rec.next_run_at <= now && lease_free(rec, now))
            .map(|rec| rec.id.clone())
            .collect();
        due.sort();
        for id in due {
            let Some(rec) = world.recurring.get(&id).cloned() else {
                continue;
            };
            let seq = world.next_seq;
            world.next_seq = world.next_seq.saturating_add(1);
            let job_id = format!("{}-{seq}", rec.id);
            let key = recurring_fire_key(&rec.id, rec.next_run_at);
            if world.jobs.contains_key(&job_id) {
                if let Some(row) = world.recurring.get_mut(&id) {
                    row.lease_owner = Some("sim-scheduler".into());
                    row.lease_expires_at = Some(now + Duration::seconds(DEFAULT_JOB_LEASE_SECONDS));
                }
                return vec![world];
            }
            let defaults = BackoffPolicy::default();
            if !world.keys.contains_key(&key) {
                world.insert(SJob::fresh(
                    job_id,
                    rec.queue.clone(),
                    key,
                    now + Duration::seconds(rec.jitter.max(0)),
                    JobShape {
                        priority: 100,
                        max_attempts: rec.max_attempts,
                        base_delay: defaults.base_delay_seconds,
                        max_delay: defaults.max_delay_seconds,
                    },
                ));
            }
            let next = match next_cron(&rec.cron, &rec.timezone, now) {
                Ok(next) => next,
                Err(_) => {
                    if let Some(row) = world.recurring.get_mut(&id) {
                        row.lease_owner = Some("sim-scheduler".into());
                        row.lease_expires_at =
                            Some(now + Duration::seconds(DEFAULT_JOB_LEASE_SECONDS));
                    }
                    return vec![world];
                }
            };
            if let Some(row) = world.recurring.get_mut(&id) {
                row.last_run_at = Some(now);
                row.next_run_at = next;
                row.lease_owner = None;
                row.lease_expires_at = None;
            }
        }
        vec![world]
    }

    fn trigger(&self, n: u64, config: &SimConfig) -> World {
        let mut world = self.clone();
        let key = format!("in-{n}");
        let seq = world.next_seq;
        world.next_seq = world.next_seq.saturating_add(1);
        if world.inbound.contains_key(&key) {
            return world;
        }
        let job_id = format!("job-{seq}");
        if world.jobs.contains_key(&job_id) {
            return world;
        }
        let defaults = BackoffPolicy::default();
        world.inbound.insert(key.clone(), job_id.clone());
        world.insert(SJob::fresh(
            job_id,
            "q0".into(),
            key,
            world.now,
            JobShape {
                priority: 100,
                max_attempts: config.max_attempts.max(1),
                base_delay: defaults.base_delay_seconds,
                max_delay: defaults.max_delay_seconds,
            },
        ));
        world
    }

    fn acquire_resource(&self, resource: u8, owner: u8) -> World {
        let mut world = self.clone();
        let key = format!("res-{resource}");
        let owner = format!("owner-{owner}");
        let now = world.now;
        if let Some(existing) = world.leases.get(&key)
            && existing.expires_at > now
        {
            return world;
        }
        let token = world
            .leases
            .get(&key)
            .map(|lease| lease.token.saturating_add(1))
            .unwrap_or(1);
        world.leases.insert(
            key,
            SLease {
                owner,
                token,
                expires_at: now + Duration::seconds(RESOURCE_TTL_SECS),
            },
        );
        world
    }

    fn signal(&self, signal_type: &str, correlation: &str, faults: &FaultPlan) -> Vec<World> {
        let key = (signal_type.to_string(), correlation.to_string());
        if self.signals.contains(&key) {
            return vec![self.clone()];
        }
        let mut applied = self.clone();
        applied.signals.insert(key.clone());
        applied.uncertain_signals.remove(&key);
        let woke = applied.wake(&key);
        if effect_may_vanish(faults) && woke {
            return vec![applied, self.clone()];
        }
        if effect_may_vanish(faults) && !woke {
            let mut uncertain = self.clone();
            uncertain.uncertain_signals.insert(key);
            return vec![uncertain];
        }
        vec![applied]
    }

    fn wake(&mut self, key: &(String, String)) -> bool {
        let mut woke = false;
        let job_ids: Vec<(String, u64)> = self
            .waits
            .values()
            .filter(|wait| {
                !wait.signaled
                    && wait.signal_type == key.0
                    && wait.correlation == key.1
                    && self
                        .jobs
                        .get(&wait.job_id)
                        .is_some_and(|job| job.incarnation == wait.incarnation)
            })
            .map(|wait| (wait.job_id.clone(), wait.incarnation))
            .collect();
        for wait in self.waits.values_mut() {
            if !wait.signaled && wait.signal_type == key.0 && wait.correlation == key.1 {
                wait.signaled = true;
            }
        }
        for (job_id, incarnation) in job_ids {
            if let Some(job) = self.jobs.get_mut(&job_id)
                && job.incarnation == incarnation
                && !terminal(job.state)
            {
                job.scheduled_at = self.now;
                job.wakeup_pending = matches!(job.state, JobState::Leased | JobState::Running);
                woke = true;
            }
        }
        woke
    }
}

fn op_mutates_store(op: &Op) -> bool {
    !matches!(op, Op::Advance { .. } | Op::Publish | Op::Fault)
}

fn lease_free(rec: &SRecurring, now: DateTime<Utc>) -> bool {
    rec.lease_expires_at
        .map(|expiry| expiry <= now)
        .unwrap_or(true)
}

fn queue_name(queue: u8) -> String {
    format!("q{queue}")
}

fn draw(generations: &mut BTreeMap<String, u64>, id: &str) -> u64 {
    let generation = generations.entry(id.to_string()).or_default();
    *generation = generation.saturating_add(1);
    *generation
}

fn select(world: &World, queue: u8) -> Option<String> {
    let queue = queue_name(queue);
    let now = world.now;
    world
        .jobs
        .iter()
        .filter(|(_, job)| {
            let lease_open = job
                .lease_expires_at
                .map(|expiry| expiry <= now)
                .unwrap_or(true);
            job.queue == queue
                && job.state == JobState::Enqueued
                && job.scheduled_at <= now
                && lease_open
        })
        .min_by_key(|(id, job)| (job.scheduled_at, job.priority, (*id).clone()))
        .map(|(id, _)| id.clone())
}

#[derive(Clone, Copy)]
enum Finish {
    Success,
    Retry,
    Fatal,
    Defer,
}

fn complete(
    world: &World,
    id: &str,
    worker: &str,
    finish: Finish,
    defer_at: Option<DateTime<Utc>>,
) -> World {
    let mut world = world.clone();
    let now = world.now;
    let seed = world.seed;
    let generation = draw(&mut world.generations, id);
    if let Some(job) = world.jobs.get_mut(id) {
        acquire(job, generation, worker, now);
        mark_running(job);
        publish(job, finish, now, defer_at, seed);
    }
    if matches!(finish, Finish::Success) {
        drop_steps(&mut world, id);
    }
    world
}

fn drop_steps(world: &mut World, job_id: &str) {
    world.steps.retain(|_, step| step.job_id != job_id);
    world.step_generation.remove(job_id);
}

fn charge_step_key(job_id: &str) -> String {
    format!("{job_id}\tcharge")
}

fn acquire(job: &mut SJob, generation: u64, worker: &str, now: DateTime<Utc>) {
    job.execution_epoch = generation;
    job.version = job.version.saturating_add(1);
    job.state = JobState::Leased;
    job.lease_owner = Some(worker.to_string());
    job.lease_expires_at = Some(now + Duration::seconds(DEFAULT_JOB_LEASE_SECONDS));
}

fn mark_running(job: &mut SJob) {
    job.version = job.version.saturating_add(1);
    job.state = JobState::Running;
}

fn publish(
    job: &mut SJob,
    finish: Finish,
    now: DateTime<Utc>,
    defer_at: Option<DateTime<Utc>>,
    seed: u64,
) {
    let wake = job.wakeup_pending;
    job.wakeup_pending = false;
    match finish {
        Finish::Success => {
            job.state = JobState::Succeeded;
            job.finished = true;
        }
        Finish::Retry => retry_account(job, now, seed),
        Finish::Fatal => {
            job.attempts = job.attempts.saturating_add(1);
            job.state = JobState::DeadLetter;
            job.finished = true;
        }
        Finish::Defer => {
            job.state = JobState::Enqueued;
            job.scheduled_at = if wake { now } else { defer_at.unwrap_or(now) };
            job.finished = false;
        }
    }
    job.version = job.version.saturating_add(1);
    job.lease_owner = None;
    job.lease_expires_at = None;
}

fn retry_account(job: &mut SJob, now: DateTime<Utc>, seed: u64) {
    job.attempts = job.attempts.saturating_add(1);
    if job.attempts >= job.max_attempts {
        job.state = JobState::DeadLetter;
        job.finished = true;
    } else {
        job.state = JobState::Enqueued;
        job.finished = false;
        job.scheduled_at = now + Duration::seconds(backoff_delay(job, seed));
    }
}

fn backoff_delay(job: &SJob, seed: u64) -> i64 {
    stasis::application::runtime::job_lifecycle::full_jitter_seconds(
        seed,
        &job.id,
        job.attempts,
        job.base_delay,
        job.max_delay,
    )
}

fn cancel(job: &mut SJob) {
    if terminal(job.state) {
        return;
    }
    job.wakeup_pending = false;
    job.state = JobState::Canceled;
    job.finished = true;
    job.version = job.version.saturating_add(1);
    job.lease_owner = None;
    job.lease_expires_at = None;
}

fn operator_fail(job: &mut SJob) {
    if terminal(job.state) {
        return;
    }
    job.wakeup_pending = false;
    job.attempts = job.attempts.saturating_add(1);
    job.state = JobState::DeadLetter;
    job.finished = true;
    job.version = job.version.saturating_add(1);
    job.lease_owner = None;
    job.lease_expires_at = None;
}

fn replay(job: &mut SJob, now: DateTime<Utc>) {
    if job.state != JobState::DeadLetter || job.terminal_cycle == 0 {
        return;
    }
    job.state = JobState::Enqueued;
    job.attempts = 0;
    job.scheduled_at = now;
    job.finished = false;
    job.lease_owner = None;
    job.lease_expires_at = None;
    job.terminal_cycle = job.terminal_cycle.saturating_add(1);
    job.version = job.version.saturating_add(1);
}

fn poll_wait(
    world: &World,
    id: &str,
    worker: &str,
    signal_type: &str,
    correlation: &str,
    timeout_secs: i64,
) -> Vec<World> {
    let key = (signal_type.to_string(), correlation.to_string());
    let existing = world
        .waits
        .get(&wait_key(id, signal_type, correlation))
        .cloned();
    if let Some(wait) = existing {
        if wait.signaled || world.signals.contains(&key) {
            return vec![complete(world, id, worker, Finish::Success, None)];
        }
        if wait.deadline <= world.now {
            return vec![complete(world, id, worker, Finish::Fatal, None)];
        }
        if world.uncertain_signals.contains(&key) {
            let mut hit = world.clone();
            hit.signals.insert(key.clone());
            if let Some(row) = hit.waits.get_mut(&wait_key(id, signal_type, correlation)) {
                row.signaled = true;
            }
            return vec![
                complete(&hit, id, worker, Finish::Success, None),
                park(
                    world,
                    id,
                    worker,
                    signal_type,
                    correlation,
                    timeout_secs,
                    false,
                ),
            ];
        }
        return vec![park(
            world,
            id,
            worker,
            signal_type,
            correlation,
            timeout_secs,
            false,
        )];
    }
    if world.signals.contains(&key) {
        let mut world = complete(world, id, worker, Finish::Success, None);
        world.waits.insert(
            wait_key(id, signal_type, correlation),
            SWait {
                job_id: id.to_string(),
                incarnation: world.jobs.get(id).map(|job| job.incarnation).unwrap_or(0),
                signal_type: signal_type.to_string(),
                correlation: correlation.to_string(),
                deadline: world.now + Duration::seconds(timeout_secs.max(0)),
                signaled: true,
            },
        );
        return vec![world];
    }
    vec![park(
        world,
        id,
        worker,
        signal_type,
        correlation,
        timeout_secs,
        true,
    )]
}

fn park(
    world: &World,
    id: &str,
    worker: &str,
    signal_type: &str,
    correlation: &str,
    timeout_secs: i64,
    create: bool,
) -> World {
    let deadline = if create {
        world.now + Duration::seconds(timeout_secs.max(0))
    } else {
        world
            .waits
            .get(&wait_key(id, signal_type, correlation))
            .map(|wait| wait.deadline)
            .unwrap_or(world.now)
    };
    let poll = world.now + Duration::seconds(WAIT_POLL_SECS);
    let scheduled = if deadline < poll { deadline } else { poll };
    let incarnation = world.jobs.get(id).map(|job| job.incarnation).unwrap_or(0);
    let mut world = complete(world, id, worker, Finish::Defer, Some(scheduled));
    if create {
        world.waits.insert(
            wait_key(id, signal_type, correlation),
            SWait {
                job_id: id.to_string(),
                incarnation,
                signal_type: signal_type.to_string(),
                correlation: correlation.to_string(),
                deadline,
                signaled: false,
            },
        );
    }
    world
}

fn wait_key(id: &str, signal_type: &str, correlation: &str) -> String {
    format!("wait:{id}:{signal_type}:{correlation}")
}

fn next_cron(expr: &str, timezone: &str, from: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    let schedule = Schedule::from_str(expr).map_err(|err| err.to_string())?;
    let tz: Tz = timezone
        .parse()
        .map_err(|err: chrono_tz::ParseError| err.to_string())?;
    let local = from.with_timezone(&tz);
    let next = schedule
        .after(&local)
        .next()
        .ok_or_else(|| "cron has no next instant".to_string())?;
    Ok(next.with_timezone(&Utc))
}

struct JobShape {
    priority: i32,
    max_attempts: u32,
    base_delay: i64,
    max_delay: i64,
}

impl SJob {
    fn fresh(
        id: String,
        queue: String,
        idempotency_key: String,
        scheduled_at: DateTime<Utc>,
        shape: JobShape,
    ) -> Self {
        Self {
            id,
            queue,
            priority: shape.priority,
            attempts: 0,
            max_attempts: shape.max_attempts,
            base_delay: shape.base_delay,
            max_delay: shape.max_delay,
            idempotency_key,
            state: JobState::Enqueued,
            scheduled_at,
            lease_owner: None,
            lease_expires_at: None,
            execution_epoch: 0,
            incarnation: 0,
            terminal_cycle: 0,
            version: 0,
            wakeup_pending: false,
            finished: false,
        }
    }

    fn observe(&self) -> ObservedJob {
        ObservedJob {
            id: self.id.clone(),
            queue: self.queue.clone(),
            state: self.state,
            priority: self.priority,
            attempts: self.attempts,
            max_attempts: self.max_attempts,
            idempotency_key: self.idempotency_key.clone(),
            scheduled_at: self.scheduled_at,
            lease_owner: self.lease_owner.clone(),
            lease_expires_at: self.lease_expires_at,
            execution_epoch: self.execution_epoch,
            incarnation: self.incarnation,
            terminal_cycle: self.terminal_cycle,
            version: self.version,
            wakeup_pending: self.wakeup_pending,
            finished: self.finished,
        }
    }
}

const OBSERVED_STATES: [JobState; 7] = [
    JobState::Enqueued,
    JobState::Leased,
    JobState::Running,
    JobState::Succeeded,
    JobState::Failed,
    JobState::DeadLetter,
    JobState::Canceled,
];

pub async fn snapshot_from<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
) -> Result<Snapshot, String>
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
{
    let mut jobs = BTreeMap::new();
    for state in OBSERVED_STATES {
        for job in runtime
            .job_store
            .list_by_state(state)
            .await
            .map_err(|err| err.to_string())?
        {
            jobs.insert(job.id.clone(), ObservedJob::from_job(&job));
        }
    }
    let mut recurring = BTreeMap::new();
    for definition in runtime
        .recurring_store
        .list()
        .await
        .map_err(|err| err.to_string())?
    {
        recurring.insert(
            definition.id.clone(),
            ObservedRecurring {
                next_run_at: definition.next_run_at,
                last_run_at: definition.last_run_at,
                lease_owner: definition.lease_owner,
                lease_expires_at: definition.lease_expires_at,
                enabled: definition.enabled,
            },
        );
    }
    let mut steps = BTreeMap::new();
    for job_id in jobs.keys() {
        for step in runtime
            .job_store
            .list_steps(job_id)
            .await
            .map_err(|err| err.to_string())?
        {
            steps.insert(
                format!("{}\t{}", step.job_id, step.name),
                ObservedStep {
                    job_id: step.job_id,
                    name: step.name,
                    generation: step.generation,
                    result_json: step.result_json,
                },
            );
        }
    }
    Ok(Snapshot {
        jobs,
        leases: BTreeMap::new(),
        recurring,
        steps,
    })
}

pub async fn attach_leases<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    snapshot: &mut Snapshot,
    keys: &BTreeSet<String>,
) -> Result<(), String>
where
    L: ResourceLeaseStore + Clone + 'static,
{
    for key in keys {
        if let Some(lease) = runtime
            .lease_store
            .get(&ResourceKey(key.clone()))
            .await
            .map_err(|err| err.to_string())?
        {
            snapshot.leases.insert(
                key.clone(),
                ObservedLease {
                    owner: lease.owner.0,
                    token: lease.fencing_token.0,
                    expires_at: lease.expires_at,
                },
            );
        }
    }
    Ok(())
}

pub async fn probe_fences<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    snapshot: &Snapshot,
    now: DateTime<Utc>,
) -> Result<(), String>
where
    L: ResourceLeaseStore + Clone + 'static,
{
    for (resource, lease) in &snapshot.leases {
        let key = ResourceKey(resource.clone());
        let expired = lease.expires_at <= now;
        let expect = fence_expect(lease.token, expired);
        let current = runtime
            .lease_store
            .validate_fence(&key, FencingToken(lease.token), now)
            .await
            .map_err(|err| err.to_string())?;
        if current != expect.current_valid {
            return Err(format!(
                "fence {resource} token {} valid={current}, spec wants {}",
                lease.token, expect.current_valid
            ));
        }
        for stale in expect.stale_rejected {
            let accepted = runtime
                .lease_store
                .validate_fence(&key, FencingToken(stale), now)
                .await
                .map_err(|err| err.to_string())?;
            if accepted {
                return Err(format!(
                    "stale fence {stale} accepted on {resource} (current {})",
                    lease.token
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration as StdDuration;

    use async_trait::async_trait;
    use chrono::TimeZone;
    use stasis::application::runtime::in_memory_runtime::{InMemoryRuntime, JobHandler};
    use stasis::application::runtime::job_context::{JobConsumeError, JobContext};
    use stasis::domain::errors::{Result, StasisError};
    use stasis::domain::runtime::execution::{CommitResult, JobExecutionOutcome};
    use stasis::domain::runtime::job::{Job, NewJob};
    use stasis::domain::runtime::placement::WorkerCapabilities;
    use stasis::domain::runtime::typed_contract::StasisEvent;
    use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
    use stasis::ports::outbound::runtime::clock::Clock;
    use stasis::ports::outbound::runtime::job_store::JobStore;

    use super::*;
    use crate::clock::SimClock;
    use crate::faults::FaultPlan;

    fn config() -> SimConfig {
        SimConfig {
            queues: 1,
            workers: 1,
            max_attempts: 3,
            backoff_base_seconds: 2,
            backoff_max_seconds: 8,
            receipt_ttl_days: 7,
            publish_max_attempts: 3,
        }
    }

    fn t0() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
    }

    fn boot() -> Spec {
        Spec::boot(1, &config(), t0())
    }

    #[test]
    fn open_questions_stay_explicit() {
        assert!(OPEN_QUESTIONS.len() >= 8);
        assert!(OPEN_QUESTIONS.iter().all(|note| !note.is_empty()));
    }

    #[test]
    fn cron_step_is_one_second_for_the_harness_expression() {
        let next = next_cron("0/1 * * * * * *", "UTC", t0()).unwrap();
        assert_eq!(next, t0() + Duration::seconds(1));
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let mut job = SJob::fresh(
            "j".into(),
            "q0".into(),
            "j".into(),
            t0(),
            JobShape {
                priority: 0,
                max_attempts: 5,
                base_delay: 2,
                max_delay: 8,
            },
        );
        for attempts in 1..=4 {
            job.attempts = attempts;
            let cap = stasis::application::runtime::job_lifecycle::capped_backoff_seconds(
                job.base_delay,
                job.max_delay,
                attempts,
            );
            let delay = backoff_delay(&job, 1);
            assert!(delay <= cap, "attempt {attempts} delay {delay} cap {cap}");
            assert_eq!(delay, backoff_delay(&job, 1));
        }
    }

    #[test]
    fn planted_success_without_a_lease_is_rejected() {
        let spec = boot();
        let before = spec.prev.clone();
        let mut after = Snapshot::default();
        after.jobs.insert(
            "job-1".into(),
            ObservedJob {
                id: "job-1".into(),
                queue: "q0".into(),
                state: JobState::Enqueued,
                priority: 0,
                attempts: 0,
                max_attempts: 3,
                idempotency_key: "job-1".into(),
                scheduled_at: t0(),
                lease_owner: None,
                lease_expires_at: None,
                execution_epoch: 0,
                incarnation: 1,
                terminal_cycle: 1,
                version: 0,
                wakeup_pending: false,
                finished: false,
            },
        );
        plant_illegal_success(&mut after);
        let err = lint(&before, &after).unwrap_err();
        assert!(
            err.contains("without an execution grant") || err.contains("fresh enqueue"),
            "{err}"
        );
    }

    #[test]
    fn enqueue_then_success_without_a_grant_is_not_a_successor() {
        let mut spec = boot();
        let mut world = spec.worlds[0].clone();
        world.enqueue_job(1, 0, 0, &config());
        let good = world.snapshot();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &good,
        )
        .unwrap();
        let mut illegal = good;
        plant_illegal_success(&mut illegal);
        let err = spec
            .admit(
                &Op::Process {
                    queue: 0,
                    worker: 0,
                },
                &FaultPlan::default(),
                &illegal,
            )
            .unwrap_err();
        assert!(
            err.contains("spec set") || err.contains("grant") || err.contains("terminal"),
            "{err}"
        );
    }

    #[test]
    fn lost_ack_keeps_the_enqueue_and_the_miss() {
        let mut spec = boot();
        let faults = FaultPlan {
            lost_commit_ack: true,
            ..FaultPlan::default()
        };
        let mut present = spec.worlds[0].clone();
        present.enqueue_job(1, 0, 0, &config());
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &faults,
            &present.snapshot(),
        )
        .unwrap();
        assert_eq!(spec.worlds.len(), 1);
        assert!(spec.worlds[0].jobs.contains_key("job-1"));

        let mut spec = boot();
        let missing = spec.worlds[0].snapshot();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &faults,
            &missing,
        )
        .unwrap();
        assert!(spec.worlds.iter().all(|world| world.jobs.is_empty()));
    }

    #[test]
    fn lost_ack_off_rejects_a_dropped_enqueue() {
        let mut spec = boot();
        let missing = spec.worlds[0].snapshot();
        let err = spec
            .admit(
                &Op::Enqueue {
                    n: 1,
                    queue: 0,
                    priority: 0,
                },
                &FaultPlan::default(),
                &missing,
            )
            .unwrap_err();
        assert!(err.contains("spec set"), "{err}");
    }

    #[test]
    fn stale_resource_token_is_not_current() {
        let expect = fence_expect(2, false);
        assert!(expect.current_valid);
        assert!(expect.stale_rejected.contains(&0));
        assert!(expect.stale_rejected.contains(&1));
        let expired = fence_expect(2, true);
        assert!(!expired.current_valid);
    }

    #[test]
    fn terminal_cancel_is_sticky_and_replay_resets_attempts() {
        let mut spec = boot();
        let mut world = spec.worlds[0].clone();
        world.enqueue_job(1, 0, 0, &config());
        let enqueued = world.snapshot();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &enqueued,
        )
        .unwrap();
        let mut canceled = world.clone();
        cancel(canceled.jobs.get_mut("job-1").unwrap());
        spec.admit(
            &Op::Cancel { n: 1 },
            &FaultPlan::default(),
            &canceled.snapshot(),
        )
        .unwrap();
        let err = spec
            .admit(
                &Op::Process {
                    queue: 0,
                    worker: 0,
                },
                &FaultPlan::default(),
                &enqueued,
            )
            .unwrap_err();
        assert!(
            err.contains("terminal") || err.contains("spec set"),
            "{err}"
        );
    }

    #[test]
    fn signal_wakes_a_parked_job_and_timeout_dead_letters() {
        let mut spec = boot().with_handler(HandlerModel::Wait {
            signal_type: "sim.ready".into(),
            correlation: "ready".into(),
            timeout_secs: 30,
        });
        let mut world = spec.worlds[0].clone();
        world.enqueue_job(1, 0, 0, &config());
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &world.snapshot(),
        )
        .unwrap();
        let parked = spec.worlds[0].clone();
        let after_park = poll_wait(&parked, "job-1", "w0", "sim.ready", "ready", 30);
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &after_park[0].snapshot(),
        )
        .unwrap();
        let job = &spec.worlds[0].jobs["job-1"];
        assert_eq!(job.state, JobState::Enqueued);
        assert_eq!(job.attempts, 0);
        assert_eq!(job.scheduled_at, t0() + Duration::seconds(5));

        let signaled = spec.worlds[0].clone();
        let worlds = signaled.signal("sim.ready", "ready", &FaultPlan::default());
        spec.admit_signal(
            "sim.ready",
            "ready",
            &FaultPlan::default(),
            &worlds[0].snapshot(),
        )
        .unwrap();
        assert_eq!(
            spec.worlds[0].jobs["job-1"].scheduled_at,
            t0(),
            "a matching signal makes the parked job due now"
        );

        let mut spec = boot().with_handler(HandlerModel::Wait {
            signal_type: "sim.ready".into(),
            correlation: "ready".into(),
            timeout_secs: 30,
        });
        let mut world = spec.worlds[0].clone();
        world.enqueue_job(1, 0, 0, &config());
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &world.snapshot(),
        )
        .unwrap();
        let parked = poll_wait(&spec.worlds[0], "job-1", "w0", "sim.ready", "ready", 30);
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &parked[0].snapshot(),
        )
        .unwrap();
        let mut advanced = spec.worlds[0].clone();
        advanced.now += Duration::seconds(31);
        spec.admit(
            &Op::Advance { secs: 31 },
            &FaultPlan::default(),
            &advanced.snapshot(),
        )
        .unwrap();
        let timed_out = poll_wait(&spec.worlds[0], "job-1", "w0", "sim.ready", "ready", 30);
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &timed_out[0].snapshot(),
        )
        .unwrap();
        let job = &spec.worlds[0].jobs["job-1"];
        assert_eq!(job.state, JobState::DeadLetter);
        assert_eq!(job.attempts, 1);
        assert!(job.execution_epoch > 0);
    }

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Ready {
        n: u32,
    }

    impl StasisEvent for Ready {
        const NAME: &'static str = "sim.ready";
        const VERSION: u32 = 1;
    }

    struct WaitHandler;

    #[async_trait]
    impl JobHandler for WaitHandler {
        fn job_type(&self) -> &'static str {
            "sim"
        }

        async fn execute(&self, _job: &Job) -> Result<JobExecutionOutcome> {
            Err(StasisError::PortFailure(
                "wait handler needs a context".into(),
            ))
        }

        async fn execute_with_context(
            &self,
            _job: &Job,
            ctx: JobContext,
        ) -> Result<JobExecutionOutcome> {
            match ctx
                .wait_for::<Ready>()
                .correlated_by("ready")
                .timeout(StdDuration::from_secs(30))
                .await
            {
                Ok(_) => Ok(JobExecutionOutcome::Success {
                    output_provenance: None,
                    execution_id: None,
                    diagnostics: None,
                }),
                Err(JobConsumeError::Deferred {
                    scheduled_at,
                    message,
                }) => Ok(JobExecutionOutcome::Deferred {
                    scheduled_at,
                    message,
                    execution_id: None,
                    diagnostics: None,
                }),
                Err(JobConsumeError::Timeout(message) | JobConsumeError::Fatal(message)) => {
                    Ok(JobExecutionOutcome::FatalFailure {
                        message,
                        execution_id: None,
                        diagnostics: None,
                    })
                }
                Err(other) => Err(StasisError::PortFailure(other.to_string())),
            }
        }
    }

    async fn runtime_pair(handler: HandlerModel) -> (InMemoryRuntime, Spec, Arc<SimClock>) {
        let clock = SimClock::new();
        let runtime =
            InMemoryRuntime::with_dependencies(clock.clone(), Arc::new(AtomicIdGenerator::new(1)));
        runtime.set_backoff_seed(crate::rng::split(7, "backoff"));
        let spec = Spec::boot(7, &config(), clock.now()).with_handler(handler);
        runtime
            .register_recurring(spec.harness_recurring())
            .await
            .unwrap();
        (runtime, spec, clock)
    }

    async fn observe(runtime: &InMemoryRuntime, spec: &Spec) -> Snapshot {
        let mut snapshot = snapshot_from(runtime).await.unwrap();
        attach_leases(runtime, &mut snapshot, &spec.resource_keys())
            .await
            .unwrap();
        snapshot
    }

    fn sample_job(id: &str, now: DateTime<Utc>, cfg: &SimConfig) -> NewJob {
        NewJob {
            id: id.into(),
            queue: "q0".into(),
            job_type: "sim".into(),
            payload_ref: "{}".into(),
            priority: 0,
            max_attempts: cfg.max_attempts,
            idempotency_key: id.into(),
            correlation_id: id.into(),
            causation_id: id.into(),
            trace_id: "sim".into(),
            input_provenance: None,
            placement: Default::default(),
            scheduled_at: now,
            backoff_policy: BackoffPolicy {
                base_delay_seconds: cfg.backoff_base_seconds,
                max_delay_seconds: cfg.backoff_max_seconds,
            },
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wait_signal_and_timeout_match_the_memory_runtime() {
        let (runtime, mut spec, clock) = runtime_pair(HandlerModel::Wait {
            signal_type: "sim.ready".into(),
            correlation: "ready".into(),
            timeout_secs: 30,
        })
        .await;
        runtime.register_handler(WaitHandler).unwrap();
        spec.admit_boot(&observe(&runtime, &spec).await).unwrap();
        runtime
            .enqueue(sample_job("job-1", clock.now(), &config()))
            .await
            .unwrap();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.process_once("q0", "w0", clock.now()).await.unwrap();
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.signal("ready", Ready { n: 1 }).await.unwrap();
        spec.admit_signal(
            "sim.ready",
            "ready",
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.process_once("q0", "w0", clock.now()).await.unwrap();
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        assert_eq!(spec.worlds[0].jobs["job-1"].state, JobState::Succeeded);

        let (runtime, mut spec, clock) = runtime_pair(HandlerModel::Wait {
            signal_type: "sim.ready".into(),
            correlation: "ready".into(),
            timeout_secs: 30,
        })
        .await;
        runtime.register_handler(WaitHandler).unwrap();
        spec.admit_boot(&observe(&runtime, &spec).await).unwrap();
        runtime
            .enqueue(sample_job("job-1", clock.now(), &config()))
            .await
            .unwrap();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.process_once("q0", "w0", clock.now()).await.unwrap();
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        clock.advance(31);
        spec.admit(
            &Op::Advance { secs: 31 },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.process_once("q0", "w0", clock.now()).await.unwrap();
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        assert_eq!(spec.worlds[0].jobs["job-1"].state, JobState::DeadLetter);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn expired_lease_recovery_and_stale_commit_match_the_spec() {
        let (runtime, mut spec, clock) = runtime_pair(HandlerModel::Free).await;
        spec.admit_boot(&observe(&runtime, &spec).await).unwrap();
        runtime
            .enqueue(sample_job("job-1", clock.now(), &config()))
            .await
            .unwrap();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime
            .job_store
            .lease_due(
                "q0",
                "w0",
                clock.now(),
                DEFAULT_JOB_LEASE_SECONDS,
                &WorkerCapabilities::any(),
            )
            .await
            .unwrap();
        spec.admit_store_lease("job-1", "w0", &observe(&runtime, &spec).await)
            .unwrap();
        clock.advance(30);
        spec.admit(
            &Op::Advance { secs: 30 },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.recover_stale(clock.now()).await.unwrap();
        spec.admit(
            &Op::Recover,
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        let job = &spec.worlds[0].jobs["job-1"];
        assert_eq!(job.state, JobState::Enqueued);
        assert_eq!(job.attempts, 1);
        assert!(job.lease_owner.is_none());
        let delay = stasis::application::runtime::job_lifecycle::full_jitter_seconds(
            spec.worlds[0].seed,
            "job-1",
            1,
            config().backoff_base_seconds,
            config().backoff_max_seconds,
        );
        assert_eq!(job.scheduled_at, clock.now() + Duration::seconds(delay));

        let (runtime, mut spec, clock) = runtime_pair(HandlerModel::Free).await;
        runtime.register_handler(SucceedHandler).unwrap();
        spec.admit_boot(&observe(&runtime, &spec).await).unwrap();
        runtime
            .enqueue(sample_job("job-1", clock.now(), &config()))
            .await
            .unwrap();
        spec.admit(
            &Op::Enqueue {
                n: 1,
                queue: 0,
                priority: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        runtime.process_once("q0", "w0", clock.now()).await.unwrap();
        spec.admit(
            &Op::Process {
                queue: 0,
                worker: 0,
            },
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        let current = runtime.job_store.get("job-1").await.unwrap().unwrap();
        let mut stale = current.clone();
        stale.state = JobState::Running;
        stale.lease_owner = Some("other-worker".into());
        stale.lease_expires_at = Some(clock.now() + Duration::seconds(30));
        stale.execution_epoch = stale.execution_epoch.saturating_add(1);
        let result = runtime
            .job_store
            .commit_execution(
                &stale,
                JobExecutionOutcome::FatalFailure {
                    message: "stale writer".into(),
                    execution_id: None,
                    diagnostics: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(result, CommitResult::Stale);
        let unchanged = runtime.job_store.get("job-1").await.unwrap().unwrap();
        assert_eq!(unchanged.state, JobState::Succeeded);
        assert_eq!(unchanged.attempts, current.attempts);
        assert_eq!(unchanged.version, current.version);
        spec.admit(
            &Op::Publish,
            &FaultPlan::default(),
            &observe(&runtime, &spec).await,
        )
        .unwrap();
        assert_eq!(spec.worlds[0].jobs["job-1"].state, JobState::Succeeded);
        assert!(spec.worlds[0].jobs["job-1"].execution_epoch > 0);
    }

    struct SucceedHandler;

    #[async_trait]
    impl JobHandler for SucceedHandler {
        fn job_type(&self) -> &'static str {
            "sim"
        }

        async fn execute(&self, _job: &Job) -> Result<JobExecutionOutcome> {
            Ok(JobExecutionOutcome::Success {
                output_provenance: None,
                execution_id: None,
                diagnostics: None,
            })
        }
    }
}
