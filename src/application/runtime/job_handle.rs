//! Typed handles for interacting with submitted durable Stasis jobs (Workstream E).
//!
//! [`JobHandle<J>`] is a lightweight, backend-independent façade over Stasis's
//! existing durable job lifecycle operations (`get`, `list_by_job_id`, `cancel_execution`).
//!
//! # Lifecycle guarantees
//!
//! - Dropping a `JobHandle` never cancels the durable job.
//! - Exceeding a timeout in [`JobHandle::wait_timeout`] never silently cancels the durable job.
//! - Decoding results validates the stored job's contract identity (`J::NAME` and
//!   `J::VERSION`) before deserializing `J::Output`.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use crate::application::runtime::runtime_job_dx::{self, InFlightMap};
use crate::application::runtime::task_seam;
use crate::application::runtime::typed_job::decode_typed_output;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::{Job, JobState};
use crate::domain::runtime::job_attempt::{JobAttempt, JobAttemptOutcome};
use crate::domain::runtime::typed_contract::{StasisJob, extract_typed_envelope_version};
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use crate::ports::outbound::runtime::job_store::JobStore;

const DEFAULT_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Point-in-time typed outcome of a durable job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JobOutcome<O> {
    /// No job record exists for this ID (never admitted, deleted, or pruned).
    Missing,
    /// Job has not yet reached a terminal state (`Enqueued`, `Leased`, or `Running`).
    Pending(JobState),
    /// Job completed successfully and its typed output was decoded.
    Succeeded(O),
    /// Job ended in a failure state (`Failed` or `DeadLetter`).
    Failed {
        state: JobState,
        error: Option<String>,
    },
    /// Job was cancelled.
    Canceled { error: Option<String> },
}

impl<O> JobOutcome<O> {
    pub fn into_output(self) -> Option<O> {
        match self {
            Self::Succeeded(output) => Some(output),
            _ => None,
        }
    }
}

/// Outcome of a bounded wait on a durable job via [`JobHandle::wait_timeout`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JobWaitOutcome<O> {
    /// No job record exists for this ID.
    Missing,
    /// Job completed successfully before the wait deadline expired.
    Succeeded(O),
    /// Job terminated in `Failed` or `DeadLetter`.
    Failed {
        state: JobState,
        error: Option<String>,
    },
    /// Job was cancelled.
    Canceled { error: Option<String> },
    /// Wait deadline expired while the job remained non-terminal.
    ///
    /// The durable job is **not** cancelled by a wait timeout and may still complete later.
    TimedOut { state: JobState },
}

/// Validates that `job` matches the typed contract `(J::NAME, J::VERSION)`.
pub(crate) fn validate_job_contract<J: StasisJob>(job: &Job) -> Result<()> {
    if job.job_type != J::NAME {
        return Err(StasisError::ContractMismatch(format!(
            "job '{}' has contract '{}' but handle expects '{}'",
            job.id,
            job.job_type,
            J::NAME
        )));
    }
    if let Some(version) = extract_typed_envelope_version(&job.payload_ref)
        && version != J::VERSION
    {
        return Err(StasisError::ContractMismatch(format!(
            "job '{}' has contract '{}' version {} but handle expects version {}",
            job.id,
            job.job_type,
            version,
            J::VERSION
        )));
    }
    Ok(())
}

/// Backend-independent typed handle to a submitted durable Stasis job.
///
/// Cloning is cheap and shares the underlying store handles. Dropping a handle
/// does not cancel the durable job.
pub struct JobHandle<J: StasisJob> {
    job_id: String,
    job_store: Arc<dyn JobStore>,
    job_attempt_store: Arc<dyn JobAttemptStore>,
    clock: Arc<dyn Clock>,
    in_flight: InFlightMap,
    _marker: PhantomData<fn() -> J>,
}

impl<J: StasisJob> Clone for JobHandle<J> {
    fn clone(&self) -> Self {
        Self {
            job_id: self.job_id.clone(),
            job_store: self.job_store.clone(),
            job_attempt_store: self.job_attempt_store.clone(),
            clock: self.clock.clone(),
            in_flight: self.in_flight.clone(),
            _marker: PhantomData,
        }
    }
}

impl<J: StasisJob> std::fmt::Debug for JobHandle<J> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobHandle")
            .field("job_id", &self.job_id)
            .field("job_type", &J::NAME)
            .field("contract_version", &J::VERSION)
            .finish()
    }
}

impl<J: StasisJob> JobHandle<J> {
    pub(crate) fn new(
        job_id: String,
        job_store: Arc<dyn JobStore>,
        job_attempt_store: Arc<dyn JobAttemptStore>,
        clock: Arc<dyn Clock>,
        in_flight: InFlightMap,
    ) -> Self {
        Self {
            job_id,
            job_store,
            job_attempt_store,
            clock,
            in_flight,
            _marker: PhantomData,
        }
    }

    /// Returns the durable job's canonical ID.
    pub fn id(&self) -> &str {
        &self.job_id
    }

    /// Returns the full stored [`Job`] snapshot, if present.
    pub async fn job(&self) -> Result<Option<Job>> {
        self.job_store.get(&self.job_id).await
    }

    /// Returns the current lifecycle [`JobState`], or `Ok(None)` if the job does not exist.
    pub async fn status(&self) -> Result<Option<JobState>> {
        Ok(self.job_store.get(&self.job_id).await?.map(|job| job.state))
    }

    /// Lists recorded execution attempts for this job.
    pub async fn attempts(&self) -> Result<Vec<JobAttempt>> {
        self.job_attempt_store.list_by_job_id(&self.job_id).await
    }

    /// Requests cancellation using the runtime's atomic cancellation path and signals
    /// any local in-flight worker execution.
    pub async fn cancel(&self) -> Result<bool> {
        let Some(canceled) = self.job_store.cancel_execution(&self.job_id).await? else {
            return Ok(false);
        };
        runtime_job_dx::request_cancel(&self.in_flight, &self.job_id, canceled.execution_epoch);
        Ok(true)
    }

    /// Inspects the job's current outcome and decodes `J::Output` if it succeeded.
    ///
    /// Validates contract identity (`J::NAME` and `J::VERSION`) before decoding results
    /// so reconstructed handles cannot misinterpret another contract's output.
    pub async fn result(&self) -> Result<JobOutcome<J::Output>> {
        let Some(job) = self.job_store.get(&self.job_id).await? else {
            return Ok(JobOutcome::Missing);
        };
        validate_job_contract::<J>(&job)?;

        match job.state {
            JobState::Enqueued | JobState::Leased | JobState::Running => {
                Ok(JobOutcome::Pending(job.state))
            }
            JobState::Failed | JobState::DeadLetter => Ok(JobOutcome::Failed {
                state: job.state,
                error: job.last_error,
            }),
            JobState::Canceled => Ok(JobOutcome::Canceled {
                error: job.last_error,
            }),
            JobState::Succeeded => {
                let attempts = self.job_attempt_store.list_by_job_id(&self.job_id).await?;
                let diagnostics = attempts
                    .iter()
                    .rev()
                    .find(|attempt| attempt.outcome == JobAttemptOutcome::Succeeded)
                    .and_then(|attempt| attempt.diagnostics.as_deref())
                    .ok_or_else(|| {
                        StasisError::PortFailure(format!(
                            "job '{}' succeeded without persisted typed output diagnostics",
                            self.job_id
                        ))
                    })?;
                let output = decode_typed_output::<J::Output>(diagnostics)?;
                Ok(JobOutcome::Succeeded(output))
            }
        }
    }

    /// Waits up to `timeout` for the job to reach a terminal state, polling the durable
    /// store at the default interval (25ms).
    ///
    /// A timeout returns [`JobWaitOutcome::TimedOut`] without cancelling the durable job.
    pub async fn wait_timeout(&self, timeout: Duration) -> Result<JobWaitOutcome<J::Output>> {
        self.wait_timeout_with_poll(timeout, DEFAULT_WAIT_POLL_INTERVAL)
            .await
    }

    /// Waits up to `timeout` for the job to reach a terminal state with a custom poll interval.
    pub async fn wait_timeout_with_poll(
        &self,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<JobWaitOutcome<J::Output>> {
        self.wait_timeout_with_cancellation(timeout, poll_interval, None)
            .await
    }

    /// Bounded wait that also wakes up cleanly if an external cooperative cancellation
    /// receiver fires (returning [`JobWaitOutcome::TimedOut`] with the job's current state
    /// without cancelling the durable job).
    pub(crate) async fn wait_timeout_with_cancellation(
        &self,
        timeout: Duration,
        poll_interval: Duration,
        cancellation: Option<watch::Receiver<bool>>,
    ) -> Result<JobWaitOutcome<J::Output>> {
        let timeout_chrono = chrono::Duration::from_std(timeout)
            .map_err(|err| StasisError::PortFailure(format!("wait timeout is too large: {err}")))?;
        let deadline = self.clock.now() + timeout_chrono;
        let poll_step = poll_interval.max(Duration::from_millis(1));
        let mut cancel_rx = cancellation;

        loop {
            match self.result().await? {
                JobOutcome::Missing => return Ok(JobWaitOutcome::Missing),
                JobOutcome::Succeeded(output) => return Ok(JobWaitOutcome::Succeeded(output)),
                JobOutcome::Failed { state, error } => {
                    return Ok(JobWaitOutcome::Failed { state, error });
                }
                JobOutcome::Canceled { error } => return Ok(JobWaitOutcome::Canceled { error }),
                JobOutcome::Pending(state) => {
                    if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                        return Ok(JobWaitOutcome::TimedOut { state });
                    }
                    let now = self.clock.now();
                    if now >= deadline {
                        return Ok(JobWaitOutcome::TimedOut { state });
                    }
                    let remaining = (deadline - now).to_std().unwrap_or(Duration::ZERO);
                    let sleep_for = poll_step.min(remaining).max(Duration::from_millis(1));
                    if let Some(rx) = cancel_rx.as_mut() {
                        tokio::select! {
                            _ = task_seam::sleep(sleep_for) => {}
                            changed = rx.changed() => {
                                if changed.is_ok() && *rx.borrow() {
                                    return Ok(JobWaitOutcome::TimedOut { state });
                                }
                            }
                        }
                    } else {
                        task_seam::sleep(sleep_for).await;
                    }
                }
            }
        }
    }
}
