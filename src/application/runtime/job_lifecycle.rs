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
    apply_retryable_failure_at(job, now, message, None, 0)
}

/// Same as [`apply_retryable_failure`]. `retry_after_ms` replaces the backoff delay
/// when the handler asked for a specific wait. `seed` drives full jitter when
/// the handler did not.
pub fn apply_retryable_failure_at(
    job: &mut Job,
    now: DateTime<Utc>,
    message: impl Into<String>,
    retry_after_ms: Option<u64>,
    seed: u64,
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
            None => next_backoff_at(job, now, seed),
        };
        false
    }
}

/// One draw of full jitter. `next_u64` is in `0..=u64::MAX`.
pub trait BackoffRng {
    fn next_u64(&mut self) -> u64;
}

/// Delay drawn from `(seed, job id, attempts)` so a replay stays on the same delay.
#[derive(Clone, Debug)]
pub struct KeyedBackoff {
    state: u64,
}

impl KeyedBackoff {
    pub fn for_attempt(seed: u64, job_id: &str, attempts: u32) -> Self {
        let mut state = seed ^ 0x9e3779b97f4a7c15;
        for byte in job_id.bytes() {
            state = mix(state ^ u64::from(byte));
        }
        Self {
            state: mix(state ^ u64::from(attempts)),
        }
    }
}

impl BackoffRng for KeyedBackoff {
    fn next_u64(&mut self) -> u64 {
        self.state = mix(self.state.wrapping_add(0x9e3779b97f4a7c15));
        self.state
    }
}

fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51afd7ed558ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ceb9fe1a85ec53);
    x ^ (x >> 33)
}

/// Exponential delay after the existing cap, before jitter.
pub fn capped_backoff_seconds(base: i64, max_delay: i64, attempts: u32) -> i64 {
    let exponent = attempts.saturating_sub(1);
    let delay = base.saturating_mul(2_i64.saturating_pow(exponent));
    delay.min(max_delay).max(0)
}

/// Uniform full jitter in `0..=cap`.
pub fn jitter_within(cap: i64, rng: &mut impl BackoffRng) -> i64 {
    if cap <= 0 {
        return 0;
    }
    i64::try_from(rng.next_u64() % (cap as u64 + 1)).unwrap_or(0)
}

/// Full jitter for one attempt. Same inputs always return the same delay.
pub fn full_jitter_seconds(
    seed: u64,
    job_id: &str,
    attempts: u32,
    base: i64,
    max_delay: i64,
) -> i64 {
    let cap = capped_backoff_seconds(base, max_delay, attempts);
    let mut rng = KeyedBackoff::for_attempt(seed, job_id, attempts);
    jitter_within(cap, &mut rng)
}

pub fn next_backoff_at(job: &Job, now: DateTime<Utc>, seed: u64) -> DateTime<Utc> {
    let mut rng = KeyedBackoff::for_attempt(seed, &job.id, job.attempts);
    next_backoff_at_with(job, now, &mut rng)
}

/// Full jitter from `rng`, still capped by the job's backoff policy.
pub fn next_backoff_at_with(
    job: &Job,
    now: DateTime<Utc>,
    rng: &mut impl BackoffRng,
) -> DateTime<Utc> {
    let cap = capped_backoff_seconds(
        job.backoff_policy.base_delay_seconds,
        job.backoff_policy.max_delay_seconds,
        job.attempts,
    );
    now + Duration::seconds(jitter_within(cap, rng))
}

pub const STALE_LEASE_MESSAGE: &str = "lease expired; recovered as retryable failure";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::runtime::job::{BackoffPolicy, Job, JobState};

    fn job(attempts: u32) -> Job {
        Job {
            id: "job-1".into(),
            queue: "default".into(),
            job_type: "work".into(),
            payload_ref: "{}".into(),
            state: JobState::Enqueued,
            priority: 0,
            attempts,
            max_attempts: 5,
            backoff_policy: BackoffPolicy {
                base_delay_seconds: 2,
                max_delay_seconds: 8,
            },
            idempotency_key: "job-1".into(),
            correlation_id: "c".into(),
            causation_id: "c".into(),
            trace_id: "t".into(),
            input_provenance: None,
            output_provenance: None,
            placement: Default::default(),
            execution_epoch: 0,
            incarnation: 1,
            terminal_cycle: 1,
            wakeup_pending: false,
            version: 0,
            lease_owner: None,
            lease_expires_at: None,
            heartbeat_at: None,
            scheduled_at: chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 1, 1, 0, 0, 0)
                .unwrap(),
            started_at: None,
            finished_at: None,
            last_error: None,
            progress_json: None,
        }
    }

    #[test]
    fn full_jitter_stays_inside_the_cap_and_replays() {
        let now = job(1).scheduled_at;
        let first = next_backoff_at(&job(1), now, 7);
        let again = next_backoff_at(&job(1), now, 7);
        assert_eq!(first, again);
        let cap = capped_backoff_seconds(2, 8, 1);
        assert!(first <= now + Duration::seconds(cap));
        assert!(first >= now);
        let other = next_backoff_at(&job(2), now, 7);
        let wider = capped_backoff_seconds(2, 8, 2);
        assert!(other <= now + Duration::seconds(wider));
    }
}
