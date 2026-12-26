use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Duration, Utc};

use crate::application::runtime::runtime_job_dx;
use crate::application::runtime::store_runtime::StoreRuntime;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::{CancelOutcome, Job, JobState, cancellation_denial};
use crate::domain::runtime::job_attempt::JobAttempt;
use crate::domain::runtime::outbox::{OutboxClaim, OutboxEvent, OutboxStatus, outbox_claim_open};
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use crate::infrastructure::runtime::in_memory_durable_wait_store::InMemoryDurableWaitStore;
use crate::infrastructure::runtime::in_memory_inbound_trigger_store::InMemoryInboundTriggerStore;
use crate::infrastructure::runtime::in_memory_job_continuation_store::InMemoryJobContinuationStore;
use crate::infrastructure::runtime::in_memory_resource_lease_store::InMemoryResourceLeaseStore;
use crate::infrastructure::runtime::noop_runtime_metrics::NoopRuntimeMetrics;
use crate::infrastructure::runtime::system_clock::SystemClock;
use crate::infrastructure::telemetry::NoopRuntimeTracing;
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::id_generator::IdGenerator;
use crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use crate::ports::outbound::runtime::job_store::JobStore;
use crate::ports::outbound::runtime::outbox_store::OutboxStore;
use crate::ports::outbound::runtime::recurring_store::RecurringStore;
use crate::ports::outbound::runtime::runtime_metrics::RuntimeMetrics;
use crate::ports::outbound::runtime::runtime_tracing::RuntimeTracing;

pub use crate::application::runtime::job_handler::{JobExecutionOutcome, JobHandler};

/// In-memory backend: [`StoreRuntime`] over the process-local stores.
pub type InMemoryRuntime = StoreRuntime<
    InMemoryJobStore,
    InMemoryRecurringStore,
    InMemoryOutboxStore,
    InMemoryJobAttemptStore,
    InMemoryDurableWaitStore,
    InMemoryJobContinuationStore,
    InMemoryInboundTriggerStore,
    InMemoryResourceLeaseStore,
>;

impl
    StoreRuntime<
        InMemoryJobStore,
        InMemoryRecurringStore,
        InMemoryOutboxStore,
        InMemoryJobAttemptStore,
        InMemoryDurableWaitStore,
        InMemoryJobContinuationStore,
        InMemoryInboundTriggerStore,
        InMemoryResourceLeaseStore,
    >
{
    pub fn new() -> Self {
        Self::with_dependencies_and_telemetry(
            Arc::new(SystemClock),
            Arc::new(AtomicIdGenerator::new(1)),
            Arc::new(NoopRuntimeMetrics),
            Arc::new(NoopRuntimeTracing),
        )
    }

    pub fn with_dependencies(clock: Arc<dyn Clock>, id_generator: Arc<dyn IdGenerator>) -> Self {
        Self::with_dependencies_and_telemetry(
            clock,
            id_generator,
            Arc::new(NoopRuntimeMetrics),
            Arc::new(NoopRuntimeTracing),
        )
    }

    pub fn with_dependencies_and_metrics(
        clock: Arc<dyn Clock>,
        id_generator: Arc<dyn IdGenerator>,
        metrics: Arc<dyn RuntimeMetrics>,
    ) -> Self {
        Self::with_dependencies_and_telemetry(
            clock,
            id_generator,
            metrics,
            Arc::new(NoopRuntimeTracing),
        )
    }

    pub fn with_dependencies_and_telemetry(
        clock: Arc<dyn Clock>,
        id_generator: Arc<dyn IdGenerator>,
        metrics: Arc<dyn RuntimeMetrics>,
        tracing: Arc<dyn RuntimeTracing>,
    ) -> Self {
        let job_store = InMemoryJobStore {
            state: Default::default(),
            inbound: Default::default(),
            clock: clock.clone(),
            backoff_seed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        };
        Self::from_stores(
            job_store.clone(),
            InMemoryRecurringStore::default(),
            job_store.native_outbox_store(),
            job_store.native_attempt_store(),
            job_store.native_wait_store(),
            job_store.native_continuation_store(),
            InMemoryInboundTriggerStore::shared(job_store.inbound.clone()),
            InMemoryResourceLeaseStore::default(),
            clock,
            id_generator,
            metrics,
            tracing,
        )
    }
}

impl Default for InMemoryRuntime {
    fn default() -> Self {
        Self::new()
    }
}

use crate::application::runtime::execution_commit::{
    CleanupRecord, CommitResult, ExecutionGrant, ExecutionReceipt, cancellation, outcome_digest,
    publication,
};
use crate::application::runtime::job_lifecycle::STALE_LEASE_MESSAGE;
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct StagedEffects {
    pub(crate) children: Vec<Job>,
    pub(crate) continuations: Vec<crate::domain::runtime::job_continuation::JobContinuation>,
    pub(crate) events: Vec<OutboxEvent>,
}
impl StagedEffects {
    fn count(&self) -> usize {
        self.children.len() + self.continuations.len() + self.events.len()
    }
}
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct NativeState {
    pub(crate) jobs: HashMap<String, Job>,
    pub(crate) continuations:
        HashMap<String, crate::domain::runtime::job_continuation::JobContinuation>,
    #[serde(with = "crate::infrastructure::sqlite::atomic_state::map_entries")]
    pub(crate) staged: HashMap<(String, u64, u64), StagedEffects>,
    pub(crate) waits: HashMap<String, crate::domain::runtime::durable_wait::DurableWaitRecord>,
    pub(crate) signals: HashMap<String, crate::domain::runtime::durable_wait::DurableSignalRecord>,
    pub(crate) epochs: HashMap<String, u64>,
    pub(crate) attempts: HashMap<String, Vec<JobAttempt>>,
    pub(crate) events: HashMap<String, OutboxEvent>,
    #[serde(with = "crate::infrastructure::sqlite::atomic_state::map_entries")]
    pub(crate) receipts: HashMap<(String, u64), ExecutionReceipt>,
    #[serde(with = "crate::infrastructure::sqlite::atomic_state::map_entries")]
    pub(crate) cleanup: HashMap<(String, u64), CleanupRecord>,
    pub(crate) cancellations: HashMap<String, ExecutionReceipt>,
    /// Completed steps, keyed by [`crate::domain::runtime::step::step_storage_id`].
    #[serde(default)]
    pub(crate) steps: HashMap<String, crate::domain::runtime::step::StepRecord>,
    /// Step-key generation. Absent means 0. Reset increments it; success drops it.
    #[serde(default)]
    pub(crate) step_generations: HashMap<String, u64>,
}
#[derive(Clone)]
pub struct InMemoryJobStore {
    pub(crate) state: Arc<RwLock<NativeState>>,
    pub(crate) inbound: Arc<
        RwLock<HashMap<String, crate::domain::runtime::inbound_trigger::InboundTriggerReceipt>>,
    >,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) backoff_seed: Arc<std::sync::atomic::AtomicU64>,
}
impl Default for InMemoryJobStore {
    fn default() -> Self {
        Self {
            state: Default::default(),
            inbound: Default::default(),
            clock: Arc::new(SystemClock),
            backoff_seed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }
}

impl InMemoryJobStore {
    /// Native views share this store's single transaction boundary. Do not mix unrelated defaults.
    pub fn native_outbox_store(&self) -> InMemoryOutboxStore {
        InMemoryOutboxStore {
            state: self.state.clone(),
        }
    }
    pub fn native_attempt_store(&self) -> InMemoryJobAttemptStore {
        InMemoryJobAttemptStore {
            state: self.state.clone(),
        }
    }
    pub fn native_continuation_store(&self) -> InMemoryJobContinuationStore {
        InMemoryJobContinuationStore::from_native(self.state.clone())
    }
    pub fn native_wait_store(&self) -> InMemoryDurableWaitStore {
        InMemoryDurableWaitStore::from_native(self.state.clone())
    }

    async fn commit_native(
        &self,
        snapshot: &Job,
        outcome: JobExecutionOutcome,
        recovery: bool,
    ) -> Result<CommitResult> {
        let Some(grant) = ExecutionGrant::from_job(snapshot) else {
            return Ok(CommitResult::Stale);
        };
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let key = (snapshot.id.clone(), grant.epoch);
        let staged_key = (snapshot.id.clone(), grant.epoch, grant.version);
        let digest = outcome_digest(&outcome);
        if let Some(receipt) = state.receipts.get(&key) {
            return Ok(if receipt.grant == grant && receipt.digest == digest {
                CommitResult::AlreadyCommittedSameDigest
            } else {
                CommitResult::Conflict
            });
        }
        let now = self.clock.now(); // Read INSIDE native lock, never worker's process timestamp.
        let Some(current) = state.jobs.get(&snapshot.id) else {
            return Ok(CommitResult::Stale);
        };
        let valid = if recovery {
            grant.matches(current)
                && matches!(current.state, JobState::Running | JobState::Leased)
                && current.lease_expires_at.is_some_and(|expiry| expiry <= now)
        } else {
            grant.permits(current, now)
        };
        if !valid {
            return Ok(CommitResult::Stale);
        }
        // The worker snapshot supplies only a grant; all job metadata and counters
        // come from the canonical row held under this same native commit lock.
        let mut snapshot = current.clone();
        let outcome = match outcome {
            JobExecutionOutcome::Deferred {
                message,
                execution_id,
                diagnostics,
                ..
            } if current.wakeup_pending => JobExecutionOutcome::Deferred {
                scheduled_at: now,
                message,
                execution_id,
                diagnostics,
            },
            other => other,
        };
        snapshot.wakeup_pending = false;
        let seed = self.backoff_seed.load(std::sync::atomic::Ordering::Relaxed);
        let mut publication = publication(&snapshot, outcome, now, seed);
        // Receipt digest identifies the submitted outcome, not the native wakeup adjustment.
        publication.receipt.digest = digest;
        if !recovery && let Some(staged) = state.staged.get(&staged_key) {
            let mut child_ids = std::collections::HashSet::new();
            if staged.children.iter().any(|j| {
                state.jobs.contains_key(&j.id)
                    || !child_ids.insert(j.id.clone())
                    || state.epochs.get(&j.id).copied() == Some(u64::MAX)
            }) || staged
                .continuations
                .iter()
                .any(|c| state.continuations.contains_key(&c.id))
                || staged
                    .events
                    .iter()
                    .any(|e| state.events.contains_key(&e.event_id))
            {
                return Err(StasisError::PortFailure(
                    "staged canonical identity conflict".into(),
                ));
            }
        }
        let staged = state.staged.remove(&staged_key).unwrap_or_default();
        state
            .staged
            .retain(|(id, epoch, _), _| id != &snapshot.id || *epoch != grant.epoch);
        if !recovery {
            for mut child in staged.children {
                issue_incarnation(&mut state, &mut child)?;
                state.jobs.insert(child.id.clone(), child);
            }
            for continuation in staged.continuations {
                state
                    .continuations
                    .insert(continuation.id.clone(), continuation);
            }
            for event in staged.events {
                state.events.insert(event.event_id.clone(), event);
            }
        }
        state.jobs.insert(snapshot.id.clone(), publication.job);
        state
            .attempts
            .entry(snapshot.id.clone())
            .or_default()
            .push(publication.attempt);
        state
            .events
            .insert(publication.outbox.event_id.clone(), publication.outbox);
        state.receipts.insert(key, publication.receipt);
        Ok(CommitResult::Committed)
    }

    pub fn cleanup_record(&self, job_id: &str, epoch: u64) -> Result<Option<CleanupRecord>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        Ok(state.cleanup.get(&(job_id.into(), epoch)).cloned())
    }
}

fn drop_steps(state: &mut NativeState, job_id: &str) {
    state.steps.retain(|_, step| step.job_id != job_id);
    state.step_generations.remove(job_id);
}

fn bump_step_generation(state: &mut NativeState, job_id: &str) -> Result<()> {
    state.steps.retain(|_, step| step.job_id != job_id);
    let next = state
        .step_generations
        .get(job_id)
        .copied()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| StasisError::PortFailure("step generation exhausted".into()))?;
    state.step_generations.insert(job_id.to_string(), next);
    Ok(())
}

fn require_step_grant(
    state: &NativeState,
    grant: &crate::domain::runtime::execution::ExecutionGrant,
    now: DateTime<Utc>,
) -> Result<()> {
    if state
        .jobs
        .get(&grant.job_id)
        .is_some_and(|job| grant.permits(job, now))
    {
        Ok(())
    } else {
        Err(StasisError::PortFailure("stale execution step".into()))
    }
}

fn issue_incarnation(state: &mut NativeState, job: &mut Job) -> Result<()> {
    job.normalize_new()?;
    let generation = state.epochs.entry(job.id.clone()).or_default();
    *generation = generation
        .checked_add(1)
        .ok_or_else(|| StasisError::PortFailure("native incarnation exhausted".into()))?;
    job.incarnation = *generation;
    job.terminal_cycle = 1;
    job.wakeup_pending = false;
    Ok(())
}

impl InMemoryJobStore {
    fn insert_new(&self, mut job: Job) -> Result<()> {
        crate::domain::runtime::job::validate_job_id(&job.id)?;
        if job.state != JobState::Enqueued || job.output_provenance.is_some() {
            return Err(StasisError::PortFailure(
                "insert requires a new enqueued job without terminal output".into(),
            ));
        }
        job.lease_owner = None;
        job.lease_expires_at = None;
        job.heartbeat_at = None;
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if state.jobs.contains_key(&job.id) {
            return Err(StasisError::JobConflict(format!(
                "job already exists: '{}'",
                job.id
            )));
        }
        issue_incarnation(&mut state, &mut job)?;
        job.wakeup_pending = false;
        job.execution_epoch = 0;
        job.version = 0;
        state.jobs.insert(job.id.clone(), job);
        Ok(())
    }

    /// Insert the fire, or return false when that idempotency key is already stored.
    /// A duplicate key is not an error: the cadence commit still proceeds.
    pub(crate) fn insert_absent_key(&self, mut job: Job) -> Result<bool> {
        crate::domain::runtime::job::validate_job_id(&job.id)?;
        if job.state != JobState::Enqueued || job.output_provenance.is_some() {
            return Err(StasisError::PortFailure(
                "insert requires a new enqueued job without terminal output".into(),
            ));
        }
        job.lease_owner = None;
        job.lease_expires_at = None;
        job.heartbeat_at = None;
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if state
            .jobs
            .values()
            .any(|stored| stored.idempotency_key == job.idempotency_key)
        {
            return Ok(false);
        }
        if state.jobs.contains_key(&job.id) {
            return Err(StasisError::JobConflict(format!(
                "job already exists: '{}'",
                job.id
            )));
        }
        issue_incarnation(&mut state, &mut job)?;
        job.wakeup_pending = false;
        job.execution_epoch = 0;
        job.version = 0;
        state.jobs.insert(job.id.clone(), job);
        Ok(true)
    }

    fn cancel_execution_locked(
        &self,
        state: &mut NativeState,
        job_id: &str,
        fence: Option<(&str, Option<u32>, Option<u64>)>,
        condition: Option<(u64, &[JobState])>,
    ) -> Result<CancelOutcome> {
        let Some(current) = state.jobs.get(job_id).cloned() else {
            return Ok(CancelOutcome::Missing);
        };
        if let Some((expected_job_type, expected_version, expected_incarnation)) = fence {
            crate::domain::runtime::typed_contract::validate_job_identity_fields(
                &current,
                expected_job_type,
                expected_version,
                expected_incarnation,
            )?;
        }
        if let Some(denial) = cancellation_denial(&current, condition) {
            return Ok(denial);
        }
        let now = self.clock.now();
        if let Some(grant) = ExecutionGrant::from_job(&current) {
            state.cleanup.insert(
                (job_id.into(), grant.epoch),
                CleanupRecord {
                    grant,
                    evidence_json: None,
                    return_observations: Vec::new(),
                    acknowledged_at: None,
                    retained_at: Some(now),
                },
            );
        }
        for wait in state.waits.values_mut().filter(|w| {
            w.job_id == job_id
                && w.incarnation == current.incarnation
                && w.status == crate::domain::runtime::durable_wait::DurableWaitStatus::Pending
        }) {
            wait.status = crate::domain::runtime::durable_wait::DurableWaitStatus::Cancelled;
            wait.updated_at = now;
        }
        state
            .staged
            .retain(|(id, epoch, _), _| id != job_id || *epoch != current.execution_epoch);
        let (job, event, receipt) = cancellation(&current, now);
        state.jobs.insert(job_id.into(), job.clone());
        state.events.insert(event.event_id.clone(), event);
        state.cancellations.insert(
            format!(
                "{}:incarnation:{}:cancel:{}",
                current.id, current.incarnation, current.version
            ),
            receipt,
        );
        Ok(CancelOutcome::Committed(Box::new(job)))
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl JobStore for InMemoryJobStore {
    fn set_backoff_seed(&self, seed: u64) {
        self.backoff_seed
            .store(seed, std::sync::atomic::Ordering::Relaxed);
    }
    async fn pending_lifecycle(&self) -> Result<Vec<(String, ExecutionReceipt)>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let mut receipts = Vec::new();
        for ((id, epoch), receipt) in &state.receipts {
            if !receipt.delivered {
                receipts.push((
                    serde_json::to_string(&(id, epoch))
                        .map_err(|e| StasisError::PortFailure(e.to_string()))?,
                    receipt.clone(),
                ));
            }
        }
        for (id, receipt) in &state.cancellations {
            if !receipt.delivered {
                receipts.push((format!("control:{id}"), receipt.clone()));
            }
        }
        Ok(receipts)
    }
    async fn mark_lifecycle_delivered(&self, key: &str, digest: &str) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let receipt = if let Some(id) = key.strip_prefix("control:") {
            state.cancellations.get_mut(id)
        } else {
            let key: (String, u64) =
                serde_json::from_str(key).map_err(|e| StasisError::PortFailure(e.to_string()))?;
            state.receipts.get_mut(&key)
        };
        if let Some(receipt) = receipt.filter(|r| r.digest == digest) {
            receipt.delivered = true;
        }
        Ok(())
    }
    async fn insert(&self, job: Job) -> Result<()> {
        self.insert_new(job)
    }
    async fn commit_recurring(
        &self,
        recurring: &dyn RecurringStore,
        expected: &RecurringDefinition,
        job: Job,
        tick: DateTime<Utc>,
        next: DateTime<Utc>,
    ) -> Result<bool> {
        let recurring = (recurring as &dyn std::any::Any)
            .downcast_ref::<InMemoryRecurringStore>()
            .ok_or_else(|| {
                StasisError::PortFailure("incompatible recurring store for in-memory commit".into())
            })?;
        let mut fresh = false;
        let advanced = recurring.commit_occurrence(expected, tick, next, || {
            fresh = self.insert_absent_key(job)?;
            Ok(())
        })?;
        Ok(advanced && fresh)
    }
    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<Job>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        Ok(state
            .jobs
            .values()
            .filter(|job| job.idempotency_key == key)
            .min_by(|left, right| left.id.cmp(&right.id))
            .cloned())
    }
    async fn insert_if_new_idempotency_key(&self, job: Job) -> Result<String> {
        self.submit_job(crate::domain::runtime::job::JobSubmission::new(
            job, false, true,
        ))
        .await
    }
    async fn submit_job(
        &self,
        mut submission: crate::domain::runtime::job::JobSubmission,
    ) -> Result<String> {
        use crate::domain::runtime::job::{check_submission_equivalence, validate_job_id};

        validate_job_id(&submission.job.id)?;
        if submission.job.state != JobState::Enqueued || submission.job.output_provenance.is_some()
        {
            return Err(StasisError::PortFailure(
                "insert requires a new enqueued job without terminal output".into(),
            ));
        }
        submission.job.lease_owner = None;
        submission.job.lease_expires_at = None;
        submission.job.heartbeat_at = None;

        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;

        let by_id = state.jobs.get(&submission.job.id).cloned();
        let by_key = if submission.explicit_idempotency_key {
            state
                .jobs
                .values()
                .filter(|stored| stored.idempotency_key == submission.job.idempotency_key)
                .min_by(|left, right| left.id.cmp(&right.id))
                .cloned()
        } else {
            None
        };

        match (by_id, by_key) {
            (Some(existing_id), Some(existing_key)) => {
                if existing_id.id != existing_key.id {
                    return Err(StasisError::JobConflict(format!(
                        "job id '{}' and idempotency_key '{}' resolve to different jobs ('{}' vs '{}')",
                        submission.job.id,
                        submission.job.idempotency_key,
                        existing_id.id,
                        existing_key.id
                    )));
                }
                check_submission_equivalence(
                    &existing_id,
                    &submission.job,
                    submission.explicit_idempotency_key,
                )?;
                Ok(existing_id.id)
            }
            (Some(existing), None) => {
                if !submission.explicit_id {
                    return Err(StasisError::JobConflict(format!(
                        "job already exists: '{}'",
                        existing.id
                    )));
                }
                check_submission_equivalence(
                    &existing,
                    &submission.job,
                    submission.explicit_idempotency_key,
                )?;
                Ok(existing.id)
            }
            (None, Some(existing)) => {
                if submission.explicit_id && existing.id != submission.job.id {
                    return Err(StasisError::JobConflict(format!(
                        "idempotency_key '{}' already belongs to job '{}' (incoming explicit job_id '{}')",
                        submission.job.idempotency_key, existing.id, submission.job.id
                    )));
                }
                check_submission_equivalence(
                    &existing,
                    &submission.job,
                    submission.explicit_idempotency_key,
                )?;
                Ok(existing.id)
            }
            (None, None) => {
                let id = submission.job.id.clone();
                issue_incarnation(&mut state, &mut submission.job)?;
                submission.job.wakeup_pending = false;
                submission.job.execution_epoch = 0;
                submission.job.version = 0;
                state.jobs.insert(id.clone(), submission.job);
                Ok(id)
            }
        }
    }
    async fn admit_inbound(
        &self,
        receipt: crate::domain::runtime::inbound_trigger::InboundTriggerReceipt,
        mut job: Job,
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundDisposition};
        if job.state != JobState::Enqueued || job.output_provenance.is_some() {
            return Err(StasisError::PortFailure(
                "insert requires a new enqueued job without terminal output".into(),
            ));
        }
        job.lease_owner = None;
        job.lease_expires_at = None;
        job.heartbeat_at = None;
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let mut inbound = self
            .inbound
            .write()
            .map_err(|_| StasisError::PortFailure("inbound trigger store lock poisoned".into()))?;
        if let Some(existing) = inbound.get(&receipt.idempotency_key).cloned() {
            if state.jobs.contains_key(&existing.job_id) {
                return Ok(InboundAccept {
                    disposition: InboundDisposition::Duplicate,
                    job_id: existing.job_id,
                });
            }
            job.id = existing.job_id.clone();
            job.idempotency_key = existing.idempotency_key.clone();
            let id = job.id.clone();
            issue_incarnation(&mut state, &mut job)?;
            job.wakeup_pending = false;
            job.execution_epoch = 0;
            job.version = 0;
            state.jobs.insert(id.clone(), job);
            return Ok(InboundAccept {
                disposition: InboundDisposition::Accepted,
                job_id: id,
            });
        }
        if state.jobs.contains_key(&job.id) {
            return Err(StasisError::JobConflict(format!(
                "job already exists: '{}'",
                job.id
            )));
        }
        let id = job.id.clone();
        issue_incarnation(&mut state, &mut job)?;
        job.wakeup_pending = false;
        job.execution_epoch = 0;
        job.version = 0;
        state.jobs.insert(id.clone(), job);
        inbound.insert(receipt.idempotency_key.clone(), receipt);
        Ok(InboundAccept {
            disposition: InboundDisposition::Accepted,
            job_id: id,
        })
    }
    async fn save(&self, mut job: Job) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let current = state
            .jobs
            .get(&job.id)
            .ok_or_else(|| StasisError::PortFailure("job missing".into()))?;
        if runtime_job_dx::is_terminal(&job.state)
            || (runtime_job_dx::is_terminal(&current.state)
                && !(current.state == JobState::DeadLetter && job.state == JobState::Enqueued))
            || job.incarnation != current.incarnation
            || job.terminal_cycle != current.terminal_cycle
            || job.lease_owner != current.lease_owner
            || job.lease_expires_at != current.lease_expires_at
            || job.heartbeat_at != current.heartbeat_at
            || (matches!(current.state, JobState::Leased | JobState::Running)
                && !ExecutionGrant::from_job(&job)
                    .is_some_and(|g| g.permits(current, self.clock.now())))
        {
            return Err(StasisError::PortFailure(
                "save is control-plane CAS only; terminal publication requires native commit"
                    .into(),
            ));
        }
        if job.version != current.version
            || job.execution_epoch != current.execution_epoch
            || (job.state == JobState::Running
                && !ExecutionGrant::from_job(&job)
                    .is_some_and(|g| g.permits(current, self.clock.now())))
        {
            return Err(StasisError::PortFailure("stale job snapshot".into()));
        }
        if current.state == JobState::DeadLetter && job.state == JobState::Enqueued {
            if current.terminal_cycle == 0 {
                return Err(StasisError::PortFailure(
                    "legacy terminal cycle requires reconciliation".into(),
                ));
            }
            job.terminal_cycle = current
                .terminal_cycle
                .checked_add(1)
                .ok_or_else(|| StasisError::PortFailure("terminal cycle exhausted".into()))?;
        }
        job.wakeup_pending = current.wakeup_pending;
        if current.wakeup_pending {
            job.scheduled_at = current.scheduled_at;
        }
        job.version = job
            .version
            .checked_add(1)
            .ok_or_else(|| StasisError::PortFailure("version exhausted".into()))?;
        state.jobs.insert(job.id.clone(), job);
        Ok(())
    }
    async fn wake_incarnation(&self, job_id: &str, incarnation: u64) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if let Some(job) = state.jobs.get_mut(job_id).filter(|j| {
            j.incarnation == incarnation
                && incarnation != 0
                && !runtime_job_dx::is_terminal(&j.state)
        }) {
            job.scheduled_at = self.clock.now();
            job.wakeup_pending = matches!(job.state, JobState::Leased | JobState::Running);
        }
        Ok(())
    }
    async fn wake_execution(&self, job_id: &str) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if let Some(job) = state
            .jobs
            .get_mut(job_id)
            .filter(|j| !runtime_job_dx::is_terminal(&j.state))
        {
            job.scheduled_at = self.clock.now();
            job.wakeup_pending = matches!(job.state, JobState::Leased | JobState::Running);
        }
        Ok(())
    }
    async fn commit_execution(
        &self,
        snapshot: &Job,
        outcome: JobExecutionOutcome,
    ) -> Result<CommitResult> {
        self.commit_native(snapshot, outcome, false).await
    }
    async fn recover_execution(&self, snapshot: &Job) -> Result<CommitResult> {
        self.commit_native(
            snapshot,
            JobExecutionOutcome::RetryableFailure {
                message: STALE_LEASE_MESSAGE.into(),
                execution_id: None,
                diagnostics: None,
                retry_after_ms: None,
            },
            true,
        )
        .await
    }
    async fn heartbeat_granted(
        &self,
        grant: &ExecutionGrant,
        _now: DateTime<Utc>,
        lease_seconds: i64,
        progress: Option<String>,
    ) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let now = self.clock.now();
        let Some(job) = state.jobs.get_mut(&grant.job_id) else {
            return Err(StasisError::PortFailure("stale execution grant".into()));
        };
        if !grant.permits(job, now) {
            return Err(StasisError::PortFailure("stale execution grant".into()));
        }
        if let Some(progress) = progress {
            job.progress_json = Some(progress);
        } else {
            job.heartbeat_at = Some(now);
            job.lease_expires_at = Some(now + Duration::seconds(lease_seconds.max(0)));
        }
        Ok(())
    }
    async fn cancel_execution(&self, job_id: &str) -> Result<Option<Job>> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        self.cancel_execution_locked(&mut state, job_id, None, None)
            .map(CancelOutcome::into_committed)
    }
    async fn cancel_execution_fenced(
        &self,
        job_id: &str,
        expected_job_type: &str,
        expected_version: Option<u32>,
        expected_incarnation: Option<u64>,
    ) -> Result<Option<Job>> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        self.cancel_execution_locked(
            &mut state,
            job_id,
            Some((expected_job_type, expected_version, expected_incarnation)),
            None,
        )
        .map(CancelOutcome::into_committed)
    }
    async fn cancel_execution_if(
        &self,
        job_id: &str,
        incarnation: u64,
        allowed_states: &[JobState],
    ) -> Result<CancelOutcome> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        self.cancel_execution_locked(
            &mut state,
            job_id,
            None,
            Some((incarnation, allowed_states)),
        )
    }
    async fn acknowledge_cleanup(
        &self,
        grant: &ExecutionGrant,
        evidence_json: String,
    ) -> Result<CommitResult> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let Some(record) = state
            .cleanup
            .get_mut(&(grant.job_id.clone(), grant.epoch))
            .filter(|r| r.grant == *grant)
        else {
            return Ok(CommitResult::Stale);
        };
        if let Some(existing) = &record.evidence_json {
            return Ok(if existing == &evidence_json {
                CommitResult::AlreadyCommittedSameDigest
            } else {
                CommitResult::Conflict
            });
        }
        record.evidence_json = Some(evidence_json);
        record.acknowledged_at = Some(self.clock.now());
        Ok(CommitResult::Committed)
    }
    async fn publish_granted(&self, grant: &ExecutionGrant, event: OutboxEvent) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if !state
            .jobs
            .get(&grant.job_id)
            .is_some_and(|j| grant.permits(j, self.clock.now()))
            || event.event.job_id != grant.job_id
        {
            return Err(StasisError::PortFailure(
                "stale execution publication".into(),
            ));
        }
        let count = state
            .staged
            .iter()
            .filter(|((id, epoch, _), _)| id == &grant.job_id && *epoch == grant.epoch)
            .map(|(_, effects)| effects.count())
            .sum::<usize>();
        if count >= 128 {
            return Err(StasisError::PortFailure(
                "execution staging limit exceeded".into(),
            ));
        }
        let staged = state
            .staged
            .entry((grant.job_id.clone(), grant.epoch, grant.version))
            .or_default();
        if staged.count() >= 128 {
            return Err(StasisError::PortFailure(
                "execution staging limit exceeded".into(),
            ));
        }
        staged.events.push(event);
        Ok(())
    }
    async fn stage_child(&self, grant: &ExecutionGrant, mut child: Job) -> Result<()> {
        child.normalize_new()?;
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if !state
            .jobs
            .get(&grant.job_id)
            .is_some_and(|j| grant.permits(j, self.clock.now()))
        {
            return Err(StasisError::PortFailure("stale execution child".into()));
        }
        let count = state
            .staged
            .iter()
            .filter(|((id, epoch, _), _)| id == &grant.job_id && *epoch == grant.epoch)
            .map(|(_, effects)| effects.count())
            .sum::<usize>();
        if count >= 128 {
            return Err(StasisError::PortFailure(
                "execution staging limit exceeded".into(),
            ));
        }
        let staged = state
            .staged
            .entry((grant.job_id.clone(), grant.epoch, grant.version))
            .or_default();
        if staged.count() >= 128 {
            return Err(StasisError::PortFailure(
                "execution staging limit exceeded".into(),
            ));
        }
        staged.children.push(child);
        Ok(())
    }
    async fn stage_continuation(
        &self,
        grant: &ExecutionGrant,
        continuation: crate::domain::runtime::job_continuation::JobContinuation,
    ) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        if continuation.parent_job_id != grant.job_id
            || !state.jobs.get(&grant.job_id).is_some_and(|j| {
                j.incarnation == continuation.parent_incarnation
                    && continuation.parent_version_floor == Some(j.version)
                    && continuation.parent_terminal_cycle == j.terminal_cycle
                    && j.terminal_cycle != 0
            })
            || !state
                .jobs
                .get(&grant.job_id)
                .is_some_and(|j| grant.permits(j, self.clock.now()))
        {
            return Err(StasisError::PortFailure(
                "stale execution continuation".into(),
            ));
        }
        let count = state
            .staged
            .iter()
            .filter(|((id, epoch, _), _)| id == &grant.job_id && *epoch == grant.epoch)
            .map(|(_, effects)| effects.count())
            .sum::<usize>();
        if count >= 128 {
            return Err(StasisError::PortFailure(
                "execution staging limit exceeded".into(),
            ));
        }
        let staged = state
            .staged
            .entry((grant.job_id.clone(), grant.epoch, grant.version))
            .or_default();
        if staged.count() >= 128 {
            return Err(StasisError::PortFailure(
                "execution staging limit exceeded".into(),
            ));
        }
        staged.continuations.push(continuation);
        Ok(())
    }
    async fn settle_continuation(
        &self,
        parent: &Job,
        mut record: crate::domain::runtime::job_continuation::JobContinuation,
        child: Option<Job>,
        detail: Option<String>,
    ) -> Result<bool> {
        use crate::domain::runtime::job_continuation::ContinuationStatus;
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let matches_parent = |j: &Job| {
            j.id == parent.id
                && j.version == parent.version
                && j.execution_epoch == parent.execution_epoch
                && j.incarnation == parent.incarnation
                && j.terminal_cycle == parent.terminal_cycle
                && j.state == parent.state
                && runtime_job_dx::is_terminal(&j.state)
        };
        let retained = state
            .receipts
            .values()
            .chain(state.cancellations.values())
            .any(|r| serde_json::from_str::<Job>(&r.job_json).is_ok_and(|j| matches_parent(&j)));
        if !state.jobs.get(&parent.id).is_some_and(matches_parent) && !retained {
            return Ok(false);
        }
        let Some(current) = state.continuations.get(&record.id) else {
            return Ok(false);
        };
        if current.parent_job_id != parent.id
            || current.parent_incarnation != parent.incarnation
            || record.parent_incarnation != current.parent_incarnation
            || current.parent_terminal_cycle == 0
            || current.parent_terminal_cycle != parent.terminal_cycle
            || record.parent_terminal_cycle != current.parent_terminal_cycle
            || current.parent_version_floor.is_none()
            || current.parent_version_floor != record.parent_version_floor
            || current
                .parent_version_floor
                .is_some_and(|floor| parent.version < floor)
        {
            return Ok(false);
        }
        let actual = match parent.state {
            JobState::Succeeded => {
                crate::domain::runtime::job_continuation::ContinuationTrigger::Succeeded
            }
            JobState::Canceled => {
                crate::domain::runtime::job_continuation::ContinuationTrigger::Canceled
            }
            _ => crate::domain::runtime::job_continuation::ContinuationTrigger::Failed,
        };
        if child.is_some() != current.trigger.matches_actual(actual) {
            return Ok(false);
        }
        record = current.clone();
        if current.status == ContinuationStatus::Materialized
            || current.status == ContinuationStatus::Discarded
        {
            return Ok(false);
        }
        if let Some(mut child) = child {
            child.normalize_new()?;
            if state.jobs.contains_key(&child.id) {
                return Err(StasisError::PortFailure(
                    "continuation child identity conflict".into(),
                ));
            }
            issue_incarnation(&mut state, &mut child)?;
            record.child_job_id = Some(child.id.clone());
            state.jobs.insert(child.id.clone(), child);
            record.status = ContinuationStatus::Materialized;
        } else {
            record.status = ContinuationStatus::Discarded;
        }
        record.parent_output_json = detail;
        record.claim_token = None;
        state.continuations.insert(record.id.clone(), record);
        Ok(true)
    }
    async fn poll_wait(
        &self,
        grant: &ExecutionGrant,
        template: crate::domain::runtime::durable_wait::DurableWaitRecord,
    ) -> Result<crate::domain::runtime::durable_wait::DurableWaitRecord> {
        use crate::domain::runtime::durable_wait::DurableWaitStatus;
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let now = self.clock.now();
        if state
            .waits
            .values()
            .any(|w| w.job_id == grant.job_id && w.incarnation == 0)
        {
            return Err(StasisError::PortFailure(
                "legacy wait identity requires reconciliation".into(),
            ));
        }
        if template.job_id != grant.job_id
            || !state
                .jobs
                .get(&grant.job_id)
                .is_some_and(|j| j.incarnation == template.incarnation && template.incarnation != 0)
            || !state
                .jobs
                .get(&grant.job_id)
                .is_some_and(|j| grant.permits(j, now))
        {
            return Err(StasisError::PortFailure("stale execution wait".into()));
        }
        let is_new = !state.waits.contains_key(&template.wait_id);
        let mut wait = state
            .waits
            .get(&template.wait_id)
            .cloned()
            .unwrap_or(template);
        if wait.job_id != grant.job_id || wait.incarnation != state.jobs[&grant.job_id].incarnation
        {
            return Err(StasisError::PortFailure("wait identity conflict".into()));
        }
        if wait.status == DurableWaitStatus::Pending {
            if !is_new && wait.deadline_at.is_some_and(|d| d <= now) {
                wait.status = DurableWaitStatus::TimedOut;
            } else if let Some(signal) = state
                .signals
                .values()
                .filter(|signal| {
                    signal.signal_type == wait.signal_type
                        && signal.correlation_key == wait.correlation_key
                        && signal
                            .target_incarnations
                            .as_ref()
                            .is_none_or(|targets| targets.contains(&wait.target_identity()))
                        && !wait.consumed_signal_ids.contains(&signal.signal_id)
                        && !state.waits.values().any(|old| {
                            old.job_id == wait.job_id
                                && old.incarnation != wait.incarnation
                                && old.consumed_signal_ids.contains(&signal.signal_id)
                        })
                })
                .min_by_key(|s| (s.created_at, s.signal_id.clone()))
            {
                wait.status = DurableWaitStatus::Signaled;
                wait.signal_payload = Some(signal.payload_json.clone());
                wait.consumed_signal_ids.push(signal.signal_id.clone());
            }
            wait.updated_at = now;
            state.waits.insert(wait.wait_id.clone(), wait.clone());
        }
        Ok(wait)
    }
    async fn fail_execution(&self, job_id: &str) -> Result<Option<Job>> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let Some(current) = state
            .jobs
            .get(job_id)
            .cloned()
            .filter(|j| !runtime_job_dx::is_terminal(&j.state))
        else {
            return Ok(None);
        };
        let now = self.clock.now();
        if let Some(grant) = ExecutionGrant::from_job(&current) {
            state.cleanup.insert(
                (job_id.into(), grant.epoch),
                CleanupRecord {
                    grant,
                    evidence_json: None,
                    return_observations: Vec::new(),
                    acknowledged_at: None,
                    retained_at: Some(now),
                },
            );
        }
        let p = crate::application::runtime::execution_commit::operator_failure(&current, now);
        state
            .staged
            .retain(|(id, epoch, _), _| id != job_id || *epoch != current.execution_epoch);
        for wait in state.waits.values_mut().filter(|w| {
            w.job_id == job_id
                && w.incarnation == current.incarnation
                && w.status == crate::domain::runtime::durable_wait::DurableWaitStatus::Pending
        }) {
            wait.status = crate::domain::runtime::durable_wait::DurableWaitStatus::Cancelled;
            wait.updated_at = now;
        }
        let job = p.job.clone();
        state.jobs.insert(job_id.into(), p.job);
        state
            .attempts
            .entry(job_id.into())
            .or_default()
            .push(p.attempt);
        state.events.insert(p.outbox.event_id.clone(), p.outbox);
        state.cancellations.insert(
            format!(
                "{}:incarnation:{}:operator-fail:{}",
                current.id, current.incarnation, current.version
            ),
            p.receipt,
        );
        Ok(Some(job))
    }
    async fn execution_receipt(
        &self,
        job_id: &str,
        epoch: u64,
    ) -> Result<Option<ExecutionReceipt>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        Ok(state.receipts.get(&(job_id.into(), epoch)).cloned())
    }
    async fn cleanup_receipt(&self, job_id: &str, epoch: u64) -> Result<Option<CleanupRecord>> {
        self.cleanup_record(job_id, epoch)
    }

    async fn observe_cleanup(
        &self,
        grant: &ExecutionGrant,
        observation: String,
    ) -> Result<CommitResult> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let Some(record) = state
            .cleanup
            .get_mut(&(grant.job_id.clone(), grant.epoch))
            .filter(|r| r.grant == *grant)
        else {
            return Ok(CommitResult::Stale);
        };
        if record.return_observations.contains(&observation) {
            return Ok(CommitResult::AlreadyCommittedSameDigest);
        }
        if observation.len() > 65536 || record.return_observations.len() >= 8 {
            return Ok(CommitResult::Conflict);
        }
        record.return_observations.push(observation);
        Ok(CommitResult::Committed)
    }
    async fn get(&self, id: &str) -> Result<Option<Job>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let state = &state.jobs;

        Ok(state.get(id).cloned())
    }

    async fn lease_due(
        &self,
        queue: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        worker: &crate::domain::runtime::placement::WorkerCapabilities,
    ) -> Result<Option<Job>> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let native = &mut *state;
        let state = &mut native.jobs;

        let selected_id = state
            .iter()
            .filter(|(_, job)| {
                let lease_expired = job
                    .lease_expires_at
                    .map(|expiry| expiry <= now)
                    .unwrap_or(true);

                job.queue == queue
                    && job.state == JobState::Enqueued
                    && job.scheduled_at <= now
                    && lease_expired
                    && job.placement.matches(worker)
            })
            .min_by_key(|(id, job)| (job.scheduled_at, job.priority, (*id).clone()))
            .map(|(id, _)| id.clone());

        let Some(job_id) = selected_id else {
            return Ok(None);
        };

        let Some(job) = state.get_mut(&job_id) else {
            return Ok(None);
        };

        let epoch = native.epochs.entry(job_id.clone()).or_default();
        *epoch = epoch
            .checked_add(1)
            .ok_or_else(|| StasisError::PortFailure("execution epoch exhausted".into()))?;
        job.execution_epoch = *epoch;
        job.version = job
            .version
            .checked_add(1)
            .ok_or_else(|| StasisError::PortFailure("version exhausted".into()))?;
        job.state = JobState::Leased;
        job.lease_owner = Some(worker_id.to_string());
        job.lease_expires_at = Some(self.clock.now() + Duration::seconds(lease_seconds));
        job.heartbeat_at = Some(self.clock.now());

        Ok(Some(job.clone()))
    }

    async fn heartbeat(
        &self,
        _job_id: &str,
        _worker_id: &str,
        _now: DateTime<Utc>,
        _lease_seconds: i64,
    ) -> Result<()> {
        Err(StasisError::PortFailure(
            "owner-only heartbeat retired; use ExecutionGrant".into(),
        ))
    }

    async fn list_by_state(&self, state_filter: JobState) -> Result<Vec<Job>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let state = &state.jobs;

        let mut jobs: Vec<Job> = state
            .values()
            .filter(|job| job.state == state_filter)
            .cloned()
            .collect();
        jobs.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(jobs)
    }

    async fn list_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Job>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let state = &state.jobs;
        let mut jobs: Vec<Job> = state
            .values()
            .filter(|job| {
                matches!(job.state, JobState::Leased | JobState::Running)
                    && job
                        .lease_expires_at
                        .map(|expiry| expiry <= now)
                        .unwrap_or(false)
            })
            .cloned()
            .collect();
        jobs.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(jobs)
    }

    async fn step_generation(&self, job_id: &str) -> Result<u64> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        Ok(state.step_generations.get(job_id).copied().unwrap_or(0))
    }

    async fn read_step(
        &self,
        grant: &ExecutionGrant,
        name: &str,
    ) -> Result<Option<crate::domain::runtime::step::StepRecord>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        require_step_grant(&state, grant, self.clock.now())?;
        let generation = state
            .step_generations
            .get(&grant.job_id)
            .copied()
            .unwrap_or(0);
        let id = crate::domain::runtime::step::step_storage_id(&grant.job_id, generation, name);
        Ok(state.steps.get(&id).cloned())
    }

    async fn commit_step(
        &self,
        grant: &ExecutionGrant,
        name: &str,
        result_json: String,
    ) -> Result<crate::domain::runtime::step::StepRecord> {
        if result_json.len() > crate::domain::runtime::step::MAX_STEP_RESULT_BYTES {
            return Err(StasisError::PortFailure(
                "step result exceeds 256 KiB".into(),
            ));
        }
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let now = self.clock.now();
        require_step_grant(&state, grant, now)?;
        let generation = state
            .step_generations
            .get(&grant.job_id)
            .copied()
            .unwrap_or(0);
        let id = crate::domain::runtime::step::step_storage_id(&grant.job_id, generation, name);
        if let Some(existing) = state.steps.get(&id) {
            return Ok(existing.clone());
        }
        let record = crate::domain::runtime::step::StepRecord {
            job_id: grant.job_id.clone(),
            generation,
            name: name.to_string(),
            idempotency_key: crate::domain::runtime::step::step_provider_key(
                &grant.job_id,
                generation,
                name,
            ),
            result_json,
            completed_at: now,
            attempt: state
                .jobs
                .get(&grant.job_id)
                .map(|job| job.attempts.saturating_add(1))
                .unwrap_or(0),
            execution_epoch: grant.epoch,
        };
        state.steps.insert(id, record.clone());
        Ok(record)
    }

    async fn list_steps(
        &self,
        job_id: &str,
    ) -> Result<Vec<crate::domain::runtime::step::StepRecord>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let mut steps: Vec<_> = state
            .steps
            .values()
            .filter(|step| step.job_id == job_id)
            .cloned()
            .collect();
        steps.sort_by(|left, right| {
            (&left.generation, left.name.as_str()).cmp(&(&right.generation, right.name.as_str()))
        });
        Ok(steps)
    }

    async fn delete_steps(&self, job_id: &str) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        drop_steps(&mut state, job_id);
        Ok(())
    }

    async fn replay_dead_letter(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
        reset_steps: bool,
    ) -> Result<bool> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("native state poisoned".into()))?;
        let Some(current) = state.jobs.get(job_id).cloned() else {
            return Ok(false);
        };
        if current.state != JobState::DeadLetter {
            return Ok(false);
        }
        if current.terminal_cycle == 0 {
            return Err(StasisError::PortFailure(
                "legacy terminal cycle requires reconciliation".into(),
            ));
        }
        let mut job = current.clone();
        job.state = JobState::Enqueued;
        job.attempts = 0;
        job.last_error = None;
        job.scheduled_at = now;
        job.lease_owner = None;
        job.lease_expires_at = None;
        job.heartbeat_at = None;
        job.finished_at = None;
        job.terminal_cycle = current
            .terminal_cycle
            .checked_add(1)
            .ok_or_else(|| StasisError::PortFailure("terminal cycle exhausted".into()))?;
        job.wakeup_pending = current.wakeup_pending;
        if current.wakeup_pending {
            job.scheduled_at = current.scheduled_at;
        }
        job.version = current
            .version
            .checked_add(1)
            .ok_or_else(|| StasisError::PortFailure("version exhausted".into()))?;
        state.jobs.insert(job.id.clone(), job);
        if reset_steps {
            bump_step_generation(&mut state, job_id)?;
        }
        Ok(true)
    }

    async fn delete(&self, id: &str) -> Result<bool> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let removed = state
            .jobs
            .get(id)
            .is_some_and(|j| runtime_job_dx::is_terminal(&j.state));
        if removed {
            state.jobs.remove(id);
            state.staged.retain(|(parent, _, _), _| parent != id);
            drop_steps(&mut state, id);
        }
        Ok(removed)
    }

    async fn prune_terminal_before(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        let state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let mut native = state;
        let state = &mut native.jobs;

        let before = state.len();
        state.retain(|_, job| {
            let terminal = matches!(
                job.state,
                JobState::Succeeded | JobState::Failed | JobState::DeadLetter | JobState::Canceled
            );
            let old_enough = job.finished_at.map(|t| t <= cutoff).unwrap_or(false);
            !(terminal && old_enough)
        });

        let removed = before.saturating_sub(state.len());
        let live = native
            .jobs
            .keys()
            .cloned()
            .collect::<std::collections::HashSet<_>>();
        native.staged.retain(|(id, _, _), _| live.contains(id));
        native.steps.retain(|_, step| live.contains(&step.job_id));
        native.step_generations.retain(|id, _| live.contains(id));
        Ok(removed)
    }

    async fn prune_retained_before(
        &self,
        receipt_cutoff: DateTime<Utc>,
        cleanup_cutoff: DateTime<Utc>,
    ) -> Result<(usize, usize)> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("job store lock poisoned".to_string()))?;
        let receipts_before = state.receipts.len() + state.cancellations.len();
        state.receipts.retain(|_, receipt| {
            receipt
                .retained_at
                .is_none_or(|retained| retained > receipt_cutoff)
        });
        state.cancellations.retain(|_, receipt| {
            receipt
                .retained_at
                .is_none_or(|retained| retained > receipt_cutoff)
        });
        let receipts =
            receipts_before.saturating_sub(state.receipts.len() + state.cancellations.len());
        let cleanups_before = state.cleanup.len();
        state.cleanup.retain(|_, record| {
            record
                .retained_at
                .is_none_or(|retained| retained > cleanup_cutoff)
        });
        let cleanups = cleanups_before.saturating_sub(state.cleanup.len());
        Ok((receipts, cleanups))
    }
}

#[derive(Clone, Default)]
pub struct InMemoryRecurringStore {
    pub(crate) defs: Arc<RwLock<HashMap<String, RecurringDefinition>>>,
}

#[derive(Clone, Default)]
pub struct InMemoryOutboxStore {
    state: Arc<RwLock<NativeState>>,
}

#[derive(Clone, Default)]
pub struct InMemoryJobAttemptStore {
    state: Arc<RwLock<NativeState>>,
}

impl InMemoryJobAttemptStore {
    fn list_filtered_attempts<F>(&self, predicate: F) -> Result<Vec<JobAttempt>>
    where
        F: Fn(&JobAttempt) -> bool,
    {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("job attempt store lock poisoned".to_string()))?;
        let state = &state.attempts;

        let mut attempts: Vec<JobAttempt> = state
            .values()
            .flat_map(|attempts| attempts.iter())
            .filter(|attempt| predicate(attempt))
            .cloned()
            .collect();
        attempts.sort_by_key(|attempt| attempt.attempt_number);
        Ok(attempts)
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl JobAttemptStore for InMemoryJobAttemptStore {
    async fn insert(&self, attempt: JobAttempt) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("job attempt store lock poisoned".to_string()))?;
        let state = &mut state.attempts;

        state
            .entry(attempt.job_id.clone())
            .or_insert_with(Vec::new)
            .push(attempt);
        Ok(())
    }

    async fn list_by_job_id(&self, job_id: &str) -> Result<Vec<JobAttempt>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("job attempt store lock poisoned".to_string()))?;
        let state = &state.attempts;

        let mut attempts = state.get(job_id).cloned().unwrap_or_default();
        attempts.sort_by_key(|attempt| attempt.attempt_number);
        Ok(attempts)
    }

    async fn list_by_guardrail_code(&self, guardrail_code: &str) -> Result<Vec<JobAttempt>> {
        self.list_filtered_attempts(|attempt| {
            attempt.guardrail_code.as_deref() == Some(guardrail_code)
        })
    }

    async fn list_by_execution_id(&self, execution_id: &str) -> Result<Vec<JobAttempt>> {
        self.list_filtered_attempts(|attempt| attempt.execution_id.as_deref() == Some(execution_id))
    }

    async fn prune_finished_before(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("job attempt store lock poisoned".to_string()))?;
        let state = &mut state.attempts;

        let mut removed = 0usize;
        for attempts in state.values_mut() {
            let before = attempts.len();
            attempts.retain(|attempt| attempt.finished_at > cutoff);
            removed += before.saturating_sub(attempts.len());
        }
        state.retain(|_, attempts| !attempts.is_empty());

        Ok(removed)
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl OutboxStore for InMemoryOutboxStore {
    async fn insert(&self, event: OutboxEvent) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &mut state.events;

        state.insert(event.event_id.clone(), event);
        Ok(())
    }

    async fn save(&self, event: OutboxEvent) -> Result<()> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &mut state.events;

        state.insert(event.event_id.clone(), event);
        Ok(())
    }

    async fn get(&self, event_id: &str) -> Result<Option<OutboxEvent>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &state.events;

        Ok(state.get(event_id).cloned())
    }

    async fn list_pending(&self, limit: usize) -> Result<Vec<OutboxEvent>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &state.events;

        let mut pending: Vec<OutboxEvent> = state
            .values()
            .filter(|evt| evt.status == OutboxStatus::Pending)
            .cloned()
            .collect();

        pending.sort_by(|a, b| {
            let left = a.next_attempt_at.unwrap_or(a.event.occurred_at);
            let right = b.next_attempt_at.unwrap_or(b.event.occurred_at);
            left.cmp(&right).then_with(|| a.event_id.cmp(&b.event_id))
        });
        pending.truncate(limit);
        Ok(pending)
    }

    async fn claim_pending(
        &self,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        limit: usize,
    ) -> Result<Vec<OutboxClaim>> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let events = &mut state.events;
        let mut ids: Vec<String> = events
            .values()
            .filter(|event| outbox_claim_open(event, now))
            .map(|event| event.event_id.clone())
            .collect();
        ids.sort_by(|left_id, right_id| {
            let left = &events[left_id];
            let right = &events[right_id];
            let left_due = left.next_attempt_at.unwrap_or(left.event.occurred_at);
            let right_due = right.next_attempt_at.unwrap_or(right.event.occurred_at);
            left_due.cmp(&right_due).then_with(|| left_id.cmp(right_id))
        });
        ids.truncate(limit);
        let expiry = now + Duration::seconds(lease_seconds.max(0));
        let mut claims = Vec::with_capacity(ids.len());
        for id in ids {
            let event = events
                .get_mut(&id)
                .expect("claim id was taken from this map");
            event.claim_token = event.claim_token.saturating_add(1);
            event.claimed_by = Some(worker_id.to_string());
            event.claim_expires_at = Some(expiry);
            claims.push(OutboxClaim {
                claim_token: event.claim_token,
                event: event.clone(),
            });
        }
        Ok(claims)
    }

    async fn settle(&self, mut event: OutboxEvent, claim_token: u64) -> Result<bool> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let Some(current) = state.events.get(&event.event_id) else {
            return Ok(false);
        };
        if current.claim_token != claim_token {
            return Ok(false);
        }
        event.claim_token = claim_token;
        state.events.insert(event.event_id.clone(), event);
        Ok(true)
    }

    async fn list_by_job_id(&self, job_id: &str) -> Result<Vec<OutboxEvent>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &state.events;

        let mut events: Vec<OutboxEvent> = state
            .values()
            .filter(|evt| evt.event.job_id == job_id)
            .cloned()
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn list_by_thread_id(&self, thread_id: &str) -> Result<Vec<OutboxEvent>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &state.events;

        let mut events: Vec<OutboxEvent> = state
            .values()
            .filter(|evt| evt.event.thread_id.as_deref() == Some(thread_id))
            .cloned()
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn list_by_thread_prefix(&self, thread_prefix: &str) -> Result<Vec<OutboxEvent>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &state.events;

        let mut events: Vec<OutboxEvent> = state
            .values()
            .filter(|evt| {
                evt.event
                    .thread_id
                    .as_deref()
                    .map(|thread_id| thread_id.starts_with(thread_prefix))
                    .unwrap_or(false)
            })
            .cloned()
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn list_by_execution_id(&self, execution_id: &str) -> Result<Vec<OutboxEvent>> {
        let state = self
            .state
            .read()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &state.events;

        let mut events: Vec<OutboxEvent> = state
            .values()
            .filter(|evt| evt.event.execution_id.as_deref() == Some(execution_id))
            .cloned()
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn prune_non_pending_before(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        let mut state = self
            .state
            .write()
            .map_err(|_| StasisError::PortFailure("outbox store lock poisoned".to_string()))?;
        let state = &mut state.events;

        let before = state.len();
        state.retain(|_, evt| {
            let terminal = evt.status != OutboxStatus::Pending;
            let old_enough = evt.event.occurred_at <= cutoff;
            !(terminal && old_enough)
        });

        Ok(before.saturating_sub(state.len()))
    }
}

impl InMemoryRecurringStore {
    pub(crate) fn commit_occurrence(
        &self,
        expected: &RecurringDefinition,
        tick: DateTime<Utc>,
        next: DateTime<Utc>,
        insert: impl FnOnce() -> Result<()>,
    ) -> Result<bool> {
        let mut state = self
            .defs
            .write()
            .map_err(|_| StasisError::PortFailure("recurring store lock poisoned".into()))?;
        let Some(current) = state.get_mut(&expected.id) else {
            return Ok(false);
        };
        if current != expected
            || !current.is_due(tick)
            || current.lease_owner.is_some()
            || current.lease_expires_at.is_some()
        {
            return Ok(false);
        }
        // The definition lock covers admission and cadence. Readers/schedulers
        // cannot observe the old cadence after the root becomes visible.
        insert()?;
        current.last_run_at = Some(tick);
        current.next_run_at = next;
        Ok(true)
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl RecurringStore for InMemoryRecurringStore {
    async fn insert(&self, definition: RecurringDefinition) -> Result<()> {
        let mut state = self
            .defs
            .write()
            .map_err(|_| StasisError::PortFailure("recurring store lock poisoned".to_string()))?;

        state.insert(definition.id.clone(), definition);
        Ok(())
    }

    async fn save(&self, definition: RecurringDefinition) -> Result<()> {
        let mut state = self
            .defs
            .write()
            .map_err(|_| StasisError::PortFailure("recurring store lock poisoned".to_string()))?;

        if state
            .get(&definition.id)
            .is_some_and(|current| current.last_run_at > definition.last_run_at)
        {
            return Err(StasisError::PortFailure(format!(
                "stale recurring save for {}; reload the definition before changing it",
                definition.id,
            )));
        }
        state.insert(definition.id.clone(), definition);
        Ok(())
    }

    async fn lease_due(
        &self,
        now: DateTime<Utc>,
        scheduler_id: &str,
        lease_seconds: i64,
    ) -> Result<Vec<RecurringDefinition>> {
        let mut state = self
            .defs
            .write()
            .map_err(|_| StasisError::PortFailure("recurring store lock poisoned".to_string()))?;

        let mut leased = Vec::new();

        for definition in state.values_mut() {
            if definition.is_due(now) {
                definition.lease_owner = Some(scheduler_id.to_string());
                definition.lease_expires_at = Some(now + Duration::seconds(lease_seconds));
                leased.push(definition.clone());
            }
        }

        leased.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(leased)
    }

    async fn list(&self) -> Result<Vec<RecurringDefinition>> {
        let state = self
            .defs
            .read()
            .map_err(|_| StasisError::PortFailure("recurring store lock poisoned".to_string()))?;

        let mut definitions: Vec<RecurringDefinition> = state.values().cloned().collect();
        definitions.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(definitions)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::runtime::{job::NewJob, outbox::OutboxPublishPolicy};
    use crate::ports::outbound::runtime::event_publisher::EventPublisher;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use chrono::{Duration, Utc};

    use super::*;

    struct AlwaysSuccessHandler;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl JobHandler for AlwaysSuccessHandler {
        fn job_type(&self) -> &'static str {
            "test.success"
        }

        async fn execute(&self, _job: &Job) -> Result<JobExecutionOutcome> {
            Ok(JobExecutionOutcome::Success {
                output_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                    "sttp:out:1",
                )),
                execution_id: None,
                diagnostics: None,
            })
        }
    }

    struct FlakyHandler {
        failures_before_success: usize,
        calls: AtomicUsize,
    }

    impl FlakyHandler {
        fn new(failures_before_success: usize) -> Self {
            Self {
                failures_before_success,
                calls: AtomicUsize::new(0),
            }
        }
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl JobHandler for FlakyHandler {
        fn job_type(&self) -> &'static str {
            "test.flaky"
        }

        async fn execute(&self, _job: &Job) -> Result<JobExecutionOutcome> {
            let calls = self.calls.fetch_add(1, Ordering::SeqCst) + 1;

            if calls <= self.failures_before_success {
                Ok(JobExecutionOutcome::RetryableFailure {
                    message: "transient failure".to_string(),
                    execution_id: None,
                    diagnostics: None,
                    retry_after_ms: None,
                })
            } else {
                Ok(JobExecutionOutcome::Success {
                    output_provenance: Some(
                        crate::domain::runtime::provenance::ProvenanceRef::sttp("sttp:out:flaky"),
                    ),
                    execution_id: None,
                    diagnostics: None,
                })
            }
        }
    }

    struct AlwaysFatalHandler;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl JobHandler for AlwaysFatalHandler {
        fn job_type(&self) -> &'static str {
            "test.fatal"
        }

        async fn execute(&self, _job: &Job) -> Result<JobExecutionOutcome> {
            Ok(JobExecutionOutcome::FatalFailure {
                message: "non retryable".to_string(),
                execution_id: None,
                diagnostics: None,
            })
        }
    }

    #[derive(Clone)]
    struct FlakyPublisher {
        failures_before_success: usize,
        calls: Arc<AtomicUsize>,
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl EventPublisher for FlakyPublisher {
        async fn publish(&self, _event: &OutboxEvent) -> Result<()> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if call <= self.failures_before_success {
                return Err(StasisError::PortFailure(
                    "synthetic publish failure".to_string(),
                ));
            }

            Ok(())
        }
    }

    fn build_new_job(job_type: &str, now: chrono::DateTime<Utc>) -> NewJob {
        NewJob {
            id: format!("job-{job_type}"),
            queue: "default".to_string(),
            job_type: job_type.to_string(),
            payload_ref: "payload:ref".to_string(),
            priority: 100,
            max_attempts: 3,
            idempotency_key: format!("idem-{job_type}"),
            correlation_id: "corr-1".to_string(),
            causation_id: "cause-1".to_string(),
            trace_id: "trace-1".to_string(),
            input_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                "sttp:in:1",
            )),
            placement: crate::domain::runtime::placement::PlacementConstraints::default(),
            scheduled_at: now,
            backoff_policy: crate::domain::runtime::job::BackoffPolicy {
                base_delay_seconds: 1,
                max_delay_seconds: 8,
            },
        }
    }

    #[tokio::test]
    async fn lease_and_successful_processing_works() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(AlwaysSuccessHandler)
            .expect("handler should register");

        let now = Utc::now();
        runtime
            .enqueue(build_new_job("test.success", now))
            .await
            .expect("job should enqueue");

        let processed = runtime
            .process_once("default", "worker-1", now)
            .await
            .expect("processing should succeed");

        assert_eq!(processed, Some("job-test.success".to_string()));

        let job = runtime
            .job_store
            .get("job-test.success")
            .await
            .expect("job get should succeed")
            .expect("job should exist");

        assert_eq!(job.state, JobState::Succeeded);
        assert_eq!(job.sttp_output_node_id(), Some("sttp:out:1".to_string()));
    }

    #[tokio::test]
    async fn retry_path_reenqueues_then_succeeds() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(FlakyHandler::new(1))
            .expect("handler should register");

        let now = Utc::now();
        runtime
            .enqueue(build_new_job("test.flaky", now))
            .await
            .expect("job should enqueue");

        runtime
            .process_once("default", "worker-1", now)
            .await
            .expect("first run should complete");

        let retry_job = runtime
            .job_store
            .get("job-test.flaky")
            .await
            .expect("job get should succeed")
            .expect("job should exist");

        assert_eq!(retry_job.state, JobState::Enqueued);
        assert_eq!(retry_job.attempts, 1);
        assert!(retry_job.scheduled_at > now);

        runtime
            .process_once("default", "worker-2", now + Duration::seconds(2))
            .await
            .expect("second run should complete");

        let final_job = runtime
            .job_store
            .get("job-test.flaky")
            .await
            .expect("job get should succeed")
            .expect("job should exist");

        assert_eq!(final_job.state, JobState::Succeeded);
        assert_eq!(final_job.attempts, 1);
    }

    #[tokio::test]
    async fn dead_letter_path_works_for_fatal_error() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(AlwaysFatalHandler)
            .expect("handler should register");

        let now = Utc::now();
        runtime
            .enqueue(build_new_job("test.fatal", now))
            .await
            .expect("job should enqueue");

        runtime
            .process_once("default", "worker-1", now)
            .await
            .expect("processing should complete");

        let job = runtime
            .job_store
            .get("job-test.fatal")
            .await
            .expect("job get should succeed")
            .expect("job should exist");

        assert_eq!(job.state, JobState::DeadLetter);
        assert_eq!(job.attempts, 1);
        assert_eq!(job.last_error, Some("non retryable".to_string()));
    }

    #[tokio::test]
    async fn dead_letter_jobs_can_be_replayed() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(AlwaysFatalHandler)
            .expect("handler should register");

        let now = Utc::now();
        runtime
            .enqueue(build_new_job("test.fatal", now))
            .await
            .expect("job should enqueue");

        runtime
            .process_once("default", "worker-1", now)
            .await
            .expect("processing should complete");

        let replayed = runtime
            .replay_dead_letter("job-test.fatal", now + Duration::seconds(5))
            .await
            .expect("replay should succeed");
        assert!(replayed);

        let replayed_job = runtime
            .job_store
            .get("job-test.fatal")
            .await
            .expect("job get should succeed")
            .expect("job should exist");

        assert_eq!(replayed_job.state, JobState::Enqueued);
        assert_eq!(replayed_job.attempts, 0);
        assert_eq!(replayed_job.last_error, None);
    }

    #[tokio::test]
    async fn outbox_publish_failures_are_retried_with_backoff() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(AlwaysSuccessHandler)
            .expect("handler should register");
        runtime
            .configure_outbox_publish_policy(OutboxPublishPolicy {
                max_attempts: 3,
                base_delay_seconds: 1,
                max_delay_seconds: 8,
            })
            .expect("policy should configure");

        let calls = Arc::new(AtomicUsize::new(0));
        runtime
            .register_event_publisher(FlakyPublisher {
                failures_before_success: 1,
                calls: calls.clone(),
            })
            .expect("publisher should register");

        let now = Utc::now();
        runtime
            .enqueue(build_new_job("test.success", now))
            .await
            .expect("job should enqueue");

        runtime
            .process_once("default", "worker-1", now)
            .await
            .expect("processing should succeed");

        let first_publish = runtime
            .publish_pending_events(10, now)
            .await
            .expect("first publish attempt should complete");
        assert_eq!(first_publish, 0);

        let pending = runtime
            .outbox_store
            .list_pending(10)
            .await
            .expect("pending list should succeed");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].publish_attempts, 1);
        assert_eq!(pending[0].status, OutboxStatus::Pending);
        assert_eq!(
            pending[0].last_publish_error,
            Some("port failure: synthetic publish failure".to_string())
        );
        assert_eq!(pending[0].next_attempt_at, Some(now + Duration::seconds(1)));

        let premature = runtime
            .publish_pending_events(10, now)
            .await
            .expect("premature publish attempt should complete");
        assert_eq!(premature, 0);

        let second_publish = runtime
            .publish_pending_events(10, now + Duration::seconds(1))
            .await
            .expect("second publish attempt should complete");
        assert_eq!(second_publish, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let pending_after = runtime
            .outbox_store
            .list_pending(10)
            .await
            .expect("pending list should succeed");
        assert!(pending_after.is_empty());
    }

    #[tokio::test]
    async fn due_outbox_event_is_not_starved_by_future_retry_when_limit_is_low() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(AlwaysSuccessHandler)
            .expect("handler should register");
        runtime
            .configure_outbox_publish_policy(OutboxPublishPolicy {
                max_attempts: 3,
                base_delay_seconds: 1,
                max_delay_seconds: 8,
            })
            .expect("policy should configure");

        let calls = Arc::new(AtomicUsize::new(0));
        runtime
            .register_event_publisher(FlakyPublisher {
                failures_before_success: 1,
                calls: Arc::clone(&calls),
            })
            .expect("publisher should register");

        let now = Utc::now();
        runtime
            .enqueue(NewJob {
                id: "job-fairness-1".to_string(),
                queue: "default".to_string(),
                job_type: "test.success".to_string(),
                payload_ref: "payload:fairness-1".to_string(),
                priority: 100,
                max_attempts: 1,
                idempotency_key: "idem-fairness-1".to_string(),
                correlation_id: "corr-fairness-1".to_string(),
                causation_id: "cause-fairness-1".to_string(),
                trace_id: "trace-fairness-1".to_string(),
                input_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                    "sttp:in:fairness-1",
                )),
                placement: crate::domain::runtime::placement::PlacementConstraints::default(),
                scheduled_at: now,
                backoff_policy: crate::domain::runtime::job::BackoffPolicy::default(),
            })
            .await
            .expect("first job should enqueue");
        runtime
            .enqueue(NewJob {
                id: "job-fairness-2".to_string(),
                queue: "default".to_string(),
                job_type: "test.success".to_string(),
                payload_ref: "payload:fairness-2".to_string(),
                priority: 100,
                max_attempts: 1,
                idempotency_key: "idem-fairness-2".to_string(),
                correlation_id: "corr-fairness-2".to_string(),
                causation_id: "cause-fairness-2".to_string(),
                trace_id: "trace-fairness-2".to_string(),
                input_provenance: Some(crate::domain::runtime::provenance::ProvenanceRef::sttp(
                    "sttp:in:fairness-2",
                )),
                placement: crate::domain::runtime::placement::PlacementConstraints::default(),
                scheduled_at: now,
                backoff_policy: crate::domain::runtime::job::BackoffPolicy::default(),
            })
            .await
            .expect("second job should enqueue");

        runtime
            .process_once("default", "worker-1", now)
            .await
            .expect("first processing should succeed");
        runtime
            .process_once("default", "worker-1", now + Duration::milliseconds(1))
            .await
            .expect("second processing should succeed");

        let first_attempt = runtime
            .publish_pending_events(1, now + Duration::milliseconds(2))
            .await
            .expect("first publish attempt should complete");
        assert_eq!(first_attempt, 0);

        let second_attempt = runtime
            .publish_pending_events(1, now + Duration::milliseconds(2))
            .await
            .expect("second publish attempt should complete");
        assert_eq!(second_attempt, 1);

        let pending_after_second = runtime
            .outbox_store
            .list_pending(10)
            .await
            .expect("pending list should succeed");
        assert_eq!(pending_after_second.len(), 1);
        assert_eq!(pending_after_second[0].publish_attempts, 1);
        assert_eq!(
            pending_after_second[0].next_attempt_at,
            Some(now + Duration::milliseconds(2) + Duration::seconds(1))
        );

        let third_attempt = runtime
            .publish_pending_events(1, now + Duration::seconds(1) + Duration::milliseconds(2))
            .await
            .expect("third publish attempt should complete");
        assert_eq!(third_attempt, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let pending_final = runtime
            .outbox_store
            .list_pending(10)
            .await
            .expect("pending list should succeed");
        assert!(pending_final.is_empty());
    }

    #[tokio::test]
    async fn outbox_backlog_completes_within_bounded_ticks_under_mixed_failures() {
        let runtime = InMemoryRuntime::new();
        runtime
            .register_handler(AlwaysSuccessHandler)
            .expect("handler should register");
        runtime
            .configure_outbox_publish_policy(OutboxPublishPolicy {
                max_attempts: 5,
                base_delay_seconds: 1,
                max_delay_seconds: 8,
            })
            .expect("policy should configure");

        let calls = Arc::new(AtomicUsize::new(0));
        runtime
            .register_event_publisher(FlakyPublisher {
                failures_before_success: 3,
                calls: Arc::clone(&calls),
            })
            .expect("publisher should register");

        let now = Utc::now();
        let mut job_ids = Vec::new();
        for idx in 0..12 {
            let job_id = format!("job-backlog-{idx}");
            runtime
                .enqueue(NewJob {
                    id: job_id.clone(),
                    queue: "default".to_string(),
                    job_type: "test.success".to_string(),
                    payload_ref: format!("payload:backlog-{idx}"),
                    priority: 100,
                    max_attempts: 1,
                    idempotency_key: format!("idem-backlog-{idx}"),
                    correlation_id: format!("corr-backlog-{idx}"),
                    causation_id: format!("cause-backlog-{idx}"),
                    trace_id: format!("trace-backlog-{idx}"),
                    input_provenance: Some(
                        crate::domain::runtime::provenance::ProvenanceRef::sttp(format!(
                            "sttp:in:backlog-{idx}"
                        )),
                    ),
                    placement: crate::domain::runtime::placement::PlacementConstraints::default(),
                    scheduled_at: now,
                    backoff_policy: crate::domain::runtime::job::BackoffPolicy::default(),
                })
                .await
                .expect("job should enqueue");
            job_ids.push(job_id);
        }

        for idx in 0..job_ids.len() {
            runtime
                .process_once(
                    "default",
                    "worker-1",
                    now + Duration::milliseconds(idx as i64),
                )
                .await
                .expect("processing should succeed");
        }

        let mut total_published = 0usize;
        for tick in 0..20 {
            total_published += runtime
                .publish_pending_events(3, now + Duration::seconds(tick))
                .await
                .expect("publish sweep should succeed");

            let pending = runtime
                .outbox_store
                .list_pending(50)
                .await
                .expect("pending list should succeed");
            if pending.is_empty() {
                break;
            }
        }

        let pending_final = runtime
            .outbox_store
            .list_pending(50)
            .await
            .expect("pending list should succeed");
        assert!(
            pending_final.is_empty(),
            "expected backlog to drain within bounded ticks"
        );
        assert_eq!(total_published, job_ids.len());

        for job_id in job_ids {
            let events = runtime
                .outbox_store
                .list_by_job_id(&job_id)
                .await
                .expect("outbox list by job should succeed");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].status, OutboxStatus::Published);
            assert!(events[0].publish_attempts >= 1);
        }

        assert_eq!(calls.load(Ordering::SeqCst), 15);
    }

    #[tokio::test]
    async fn recurring_materialization_creates_due_jobs() {
        let runtime = InMemoryRuntime::new();

        let now = Utc::now();
        runtime
            .register_recurring(RecurringDefinition {
                id: "recur.scrape".to_string(),
                queue: "default".to_string(),
                job_type: "test.success".to_string(),
                payload_template_ref: "sttp:in:recurring".to_string(),
                cron_expr: "0/1 * * * * * *".to_string(),
                timezone: "UTC".to_string(),
                jitter_seconds: 0,
                enabled: true,
                max_attempts: 4,
                next_run_at: now,
                last_run_at: None,
                lease_owner: None,
                lease_expires_at: None,
            })
            .await
            .expect("recurring should register");

        let created = runtime
            .materialize_recurring(now, "scheduler-1")
            .await
            .expect("materialization should succeed");

        assert_eq!(created, 1);

        let enqueued = runtime
            .job_store
            .list_by_state(JobState::Enqueued)
            .await
            .expect("list should succeed");

        assert_eq!(enqueued.len(), 1);
        assert!(enqueued[0].id.starts_with("recur.scrape-"));

        let defs = runtime
            .recurring_store
            .list()
            .await
            .expect("list recurring should succeed");

        assert_eq!(defs.len(), 1);
        assert_eq!(defs[0].last_run_at, Some(now));
        assert!(defs[0].next_run_at > now);
    }
}
