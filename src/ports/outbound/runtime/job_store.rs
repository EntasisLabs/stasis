use chrono::{DateTime, Utc};

use crate::domain::errors::Result;
use crate::domain::runtime::job::{CancelOutcome, Job, JobState};
use crate::domain::runtime::placement::WorkerCapabilities;
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::ports::outbound::runtime::recurring_store::RecurringStore;

use crate::ports::outbound::runtime::store_bounds::StoreBound;

crate::async_store! {
pub trait JobStore: StoreBound {
    async fn insert(&self, job: Job) -> Result<()>;
    /// Publish a recurring root and advance cadence in one transaction against
    /// the paired recurring store. Return false on a stale definition, without
    /// inserting the job. There is intentionally no split-write fallback.
    async fn commit_recurring(
        &self,
        _recurring: &dyn RecurringStore,
        _expected: &RecurringDefinition,
        _job: Job,
        _tick: DateTime<Utc>,
        _next: DateTime<Utc>,
    ) -> Result<bool> {
        Err(crate::domain::errors::StasisError::PortFailure(
            "atomic recurring commit unsupported".into(),
        ))
    }
    /// Retained receipts are independent of current job existence and incarnation.
    async fn pending_lifecycle(&self) -> Result<Vec<(String, crate::domain::runtime::execution::ExecutionReceipt)>> {
        Err(crate::domain::errors::StasisError::PortFailure("native lifecycle receipts unsupported".into()))
    }
    async fn mark_lifecycle_delivered(&self, key: &str, digest: &str) -> Result<()> {
        let _ = (key, digest);
        Err(crate::domain::errors::StasisError::PortFailure("native lifecycle acknowledgement unsupported".into()))
    }
    /// Native atomic publication. Third-party stores must implement this; never fall back to save.
    async fn commit_execution(
        &self,
        snapshot: &Job,
        outcome: crate::domain::runtime::execution::JobExecutionOutcome,
    ) -> Result<crate::domain::runtime::execution::CommitResult> {
        let _ = (snapshot, outcome);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native atomic execution commit unsupported".into(),
        ))
    }
    /// Native recovery has a FIXED failure outcome; it cannot accept a worker's success.
    async fn recover_execution(
        &self,
        snapshot: &Job,
    ) -> Result<crate::domain::runtime::execution::CommitResult> {
        let _ = snapshot;
        Err(crate::domain::errors::StasisError::PortFailure(
            "native recovery unsupported".into(),
        ))
    }
    async fn heartbeat_granted(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        now: DateTime<Utc>,
        lease_seconds: i64,
        progress: Option<String>,
    ) -> Result<()> {
        let _ = (grant, now, lease_seconds, progress);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native granted update unsupported".into(),
        ))
    }
    async fn cancel_execution(&self, job_id: &str) -> Result<Option<Job>> {
        let _ = job_id;
        Err(crate::domain::errors::StasisError::PortFailure(
            "native atomic cancellation unsupported".into(),
        ))
    }

    /// Atomically cancels `job_id` only if the stored job matches `expected_job_type`,
    /// optional `expected_version`, and optional `expected_incarnation`.
    ///
    /// - Returns `Ok(None)` when no job exists at `job_id`, or when the matching job is
    ///   already terminal.
    /// - Returns `Err(crate::domain::errors::StasisError::ContractMismatch)` without
    ///   mutating the stored job if the contract name, envelope version, or incarnation
    ///   does not match.
    ///
    /// The default implementation fails closed rather than performing a non-atomic
    /// read-then-cancel; backends that support fenced typed cancellation must override
    /// this method inside an atomic lock, transaction, or CAS fence.
    async fn cancel_execution_fenced(
        &self,
        job_id: &str,
        expected_job_type: &str,
        expected_version: Option<u32>,
        expected_incarnation: Option<u64>,
    ) -> Result<Option<Job>> {
        let _ = (
            job_id,
            expected_job_type,
            expected_version,
            expected_incarnation,
        );
        Err(crate::domain::errors::StasisError::PortFailure(
            "native atomic fenced cancellation unsupported".into(),
        ))
    }
    /// Cancel only the specified native incarnation in one of the allowed states.
    /// Zero is not a valid incarnation fence. Terminal jobs are never modified.
    /// Unsupported stores fail closed; there is no read/check/cancel fallback.
    async fn cancel_execution_if(
        &self, job_id: &str, incarnation: u64, allowed_states: &[JobState],
    ) -> Result<CancelOutcome> {
        let _ = (job_id, incarnation, allowed_states);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native conditional cancellation unsupported".into(),
        ))
    }
    async fn acknowledge_cleanup(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        evidence_json: String,
    ) -> Result<crate::domain::runtime::execution::CommitResult> {
        let _ = (grant, evidence_json);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native cleanup authority unsupported".into(),
        ))
    }
    async fn publish_granted(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        event: crate::domain::runtime::outbox::OutboxEvent,
    ) -> Result<()> {
        let _ = (grant, event);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native granted publication unsupported".into(),
        ))
    }
    async fn stage_child(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        child: Job,
    ) -> Result<()> {
        let _ = (grant, child);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native staged child unsupported".into(),
        ))
    }
    async fn stage_continuation(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        continuation: crate::domain::runtime::job_continuation::JobContinuation,
    ) -> Result<()> {
        let _ = (grant, continuation);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native staged continuation unsupported".into(),
        ))
    }
    async fn settle_continuation(
        &self,
        parent: &Job,
        record: crate::domain::runtime::job_continuation::JobContinuation,
        child: Option<Job>,
        detail: Option<String>,
    ) -> Result<bool> {
        let _ = (parent, record, child, detail);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native atomic continuation unsupported".into(),
        ))
    }
    async fn poll_wait(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        wait: crate::domain::runtime::durable_wait::DurableWaitRecord,
    ) -> Result<crate::domain::runtime::durable_wait::DurableWaitRecord> {
        let _ = (grant, wait);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native granted wait unsupported".into(),
        ))
    }
    async fn fail_execution(&self, job_id: &str) -> Result<Option<Job>> {
        let _ = job_id;
        Err(crate::domain::errors::StasisError::PortFailure(
            "native atomic failure unsupported".into(),
        ))
    }
    /// Read the retained native commit receipt, including after job deletion.
    async fn execution_receipt(
        &self,
        job_id: &str,
        epoch: u64,
    ) -> Result<Option<crate::domain::runtime::execution::ExecutionReceipt>> {
        let _ = (job_id, epoch);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native receipt inspection unsupported".into(),
        ))
    }
    async fn cleanup_receipt(
        &self,
        job_id: &str,
        epoch: u64,
    ) -> Result<Option<crate::domain::runtime::execution::CleanupRecord>> {
        let _ = (job_id, epoch);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native cleanup inspection unsupported".into(),
        ))
    }
    async fn observe_cleanup(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        observation: String,
    ) -> Result<crate::domain::runtime::execution::CommitResult> {
        let _ = (grant, observation);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native cleanup observations unsupported".into(),
        ))
    }
    /// Wake only the stable incarnation captured by the wait dispatcher.
    async fn wake_incarnation(&self, job_id: &str, incarnation: u64) -> Result<()> {
        let _ = (job_id, incarnation);
        Err(crate::domain::errors::StasisError::PortFailure(
            "native incarnation wakeup unsupported".into(),
        ))
    }
    /// Atomic signal wakeup: active grant/version must remain unchanged.
    async fn wake_execution(&self, job_id: &str) -> Result<()> {
        let _ = job_id;
        Err(crate::domain::errors::StasisError::PortFailure(
            "native atomic wakeup unsupported".into(),
        ))
    }

    /// Generation for step keys. Missing scope means `0`.
    async fn step_generation(&self, job_id: &str) -> Result<u64> {
        let _ = job_id;
        Err(crate::domain::errors::StasisError::PortFailure(
            "durable steps unsupported".into(),
        ))
    }

    /// Stored result for `name` at the job's current generation, if the grant still owns the run.
    async fn read_step(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        name: &str,
    ) -> Result<Option<crate::domain::runtime::step::StepRecord>> {
        let _ = (grant, name);
        Err(crate::domain::errors::StasisError::PortFailure(
            "durable steps unsupported".into(),
        ))
    }

    /// Insert the result if this generation and name have none. A repeat returns the stored row.
    ///
    /// This is its own commit. It is not atomic with the later job-state transition.
    async fn commit_step(
        &self,
        grant: &crate::domain::runtime::execution::ExecutionGrant,
        name: &str,
        result_json: String,
    ) -> Result<crate::domain::runtime::step::StepRecord> {
        let _ = (grant, name, result_json);
        Err(crate::domain::errors::StasisError::PortFailure(
            "durable steps unsupported".into(),
        ))
    }

    /// Every step row still stored for the job, at any generation.
    async fn list_steps(&self, job_id: &str) -> Result<Vec<crate::domain::runtime::step::StepRecord>> {
        let _ = job_id;
        Err(crate::domain::errors::StasisError::PortFailure(
            "durable steps unsupported".into(),
        ))
    }

    /// Drop step rows and the generation counter. Used when a job finishes or is deleted.
    async fn delete_steps(&self, job_id: &str) -> Result<()> {
        let _ = job_id;
        Err(crate::domain::errors::StasisError::PortFailure(
            "durable steps unsupported".into(),
        ))
    }

    /// Move a dead-lettered job back to `Enqueued`.
    ///
    /// `reset_steps` drops completed results and bumps the step generation in the
    /// same transition. Without it, the next run replays stored step results.
    async fn replay_dead_letter(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
        reset_steps: bool,
    ) -> Result<bool> {
        let Some(mut job) = self.get(job_id).await? else {
            return Ok(false);
        };
        if job.state != JobState::DeadLetter {
            return Ok(false);
        }
        if reset_steps {
            return Err(crate::domain::errors::StasisError::PortFailure(
                "this store cannot reset step results with dead-letter replay".into(),
            ));
        }
        job.state = JobState::Enqueued;
        job.attempts = 0;
        job.last_error = None;
        job.scheduled_at = now;
        job.lease_owner = None;
        job.lease_expires_at = None;
        job.heartbeat_at = None;
        job.finished_at = None;
        self.save(job).await?;
        Ok(true)
    }
    async fn save(&self, job: Job) -> Result<()>;
    async fn get(&self, id: &str) -> Result<Option<Job>>;
    async fn lease_due(
        &self,
        queue: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        worker: &WorkerCapabilities,
    ) -> Result<Option<Job>>;
    async fn heartbeat(
        &self,
        job_id: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
    ) -> Result<()>;
    async fn list_by_state(&self, state: JobState) -> Result<Vec<Job>>;
    async fn list_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Job>>;
    async fn delete(&self, id: &str) -> Result<bool>;
    async fn prune_terminal_before(&self, cutoff: DateTime<Utc>) -> Result<usize>;
    /// Drop retained receipts and cleanup records at or before the cutoffs.
    /// Receipts inside the window keep duplicate-completion answers.
    async fn prune_retained_before(
        &self,
        receipt_cutoff: DateTime<Utc>,
        cleanup_cutoff: DateTime<Utc>,
    ) -> Result<(usize, usize)> {
        let _ = (receipt_cutoff, cleanup_cutoff);
        Ok((0, 0))
    }

    /// Job that already owns `key`. When several rows share it, the smallest id wins.
    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<Job>> {
        let mut found: Option<Job> = None;
        for state in [
            JobState::Enqueued,
            JobState::Leased,
            JobState::Running,
            JobState::Succeeded,
            JobState::Failed,
            JobState::DeadLetter,
            JobState::Canceled,
        ] {
            for job in self.list_by_state(state).await? {
                if job.idempotency_key != key {
                    continue;
                }
                let replace = found.as_ref().is_none_or(|existing| job.id < existing.id);
                if replace {
                    found = Some(job);
                }
            }
        }
        Ok(found)
    }

    /// Inserts `job` when `idempotency_key` is new. An equivalent repeat returns the existing id
    /// and does not change the stored row; a conflicting repeat returns
    /// [`crate::domain::errors::StasisError::JobConflict`].
    async fn insert_if_new_idempotency_key(&self, job: Job) -> Result<String> {
        self.submit_job(crate::domain::runtime::job::JobSubmission::new(
            job, false, true,
        ))
        .await
    }

    /// Atomically admits a job submission enforcing both job ID and idempotency-key uniqueness
    /// and logical submission equivalence.
    ///
    /// - When neither the job ID nor idempotency key exists, admits the job and returns its ID.
    /// - When an existing job matches and is logically equivalent, returns the canonical admitted
    ///   ID without modifying or resetting the existing job.
    /// - When the job ID and idempotency key resolve to incompatible jobs, or the existing job
    ///   conflicts with the incoming submission, returns
    ///   [`crate::domain::errors::StasisError::JobConflict`].
    async fn submit_job(
        &self,
        submission: crate::domain::runtime::job::JobSubmission,
    ) -> Result<String> {
        use crate::domain::errors::StasisError;
        use crate::domain::runtime::job::{check_submission_equivalence, validate_job_id};

        validate_job_id(&submission.job.id)?;
        let by_id = self.get(&submission.job.id).await?;
        let by_key = if submission.explicit_idempotency_key {
            self.find_by_idempotency_key(&submission.job.idempotency_key)
                .await?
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
                self.insert(submission.job).await?;
                Ok(id)
            }
        }
    }

    /// Commits the inbound receipt and the job in one store transaction.
    ///
    /// A duplicate idempotency key returns the original job id and does not insert
    /// another job. A crash rolls both writes back, so a retry cannot observe a
    /// receipt that has no job.
    async fn admit_inbound(
        &self,
        receipt: crate::domain::runtime::inbound_trigger::InboundTriggerReceipt,
        job: Job,
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        let _ = (receipt, job);
        Err(crate::domain::errors::StasisError::PortFailure(
            "atomic inbound admit is not implemented for this job store".into(),
        ))
    }

    /// Seed for full-jitter retry delays. The default seed is 0.
    fn set_backoff_seed(&self, _seed: u64) {}
}

}
