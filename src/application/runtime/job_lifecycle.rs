use chrono::{DateTime, Duration, Utc};

use crate::domain::runtime::job::Job;

pub const DEFAULT_JOB_LEASE_SECONDS: i64 = 30;

pub use crate::domain::runtime::execution::JobLifecycleEvent;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StaleRecoverReport {
    pub recovered: usize,
    pub dead_lettered: usize,
}

/// Applies retryable-failure accounting. Returns `true` when the job dead-lettered.
pub fn apply_retryable_failure(
    job: &mut Job,
    now: DateTime<Utc>,
    message: impl Into<String>,
) -> bool {
    apply_retryable_failure_at(job, now, message, None)
}

/// Same as [`apply_retryable_failure`]. `retry_after_ms` replaces the backoff delay
/// when the handler asked for a specific wait.
pub fn apply_retryable_failure_at(
    job: &mut Job,
    now: DateTime<Utc>,
    message: impl Into<String>,
    retry_after_ms: Option<u64>,
) -> bool {
    let message = message.into();
    job.attempts = job.attempts.saturating_add(1);
    job.last_error = Some(message);
    job.lease_owner = None;
    job.lease_expires_at = None;
    job.heartbeat_at = None;
    if job.attempts >= job.max_attempts {
        job.state = crate::domain::runtime::job::JobState::DeadLetter;
        job.finished_at = Some(now);
        true
    } else {
        job.state = crate::domain::runtime::job::JobState::Enqueued;
        job.finished_at = None;
        job.scheduled_at = match retry_after_ms {
            Some(ms) => now + Duration::milliseconds(i64::try_from(ms).unwrap_or(i64::MAX)),
            None => next_backoff_at(job, now),
        };
        false
    }
}

pub fn next_backoff_at(job: &Job, now: DateTime<Utc>) -> DateTime<Utc> {
    let exponent = job.attempts.saturating_sub(1);
    let mut delay = job
        .backoff_policy
        .base_delay_seconds
        .saturating_mul(2_i64.saturating_pow(exponent));
    delay = delay.min(job.backoff_policy.max_delay_seconds);
    now + Duration::seconds(delay.max(0))
}

pub const STALE_LEASE_MESSAGE: &str = "lease expired; recovered as retryable failure";
