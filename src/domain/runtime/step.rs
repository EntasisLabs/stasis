//! Memoized handler steps.
//!
//! A step's identity is the job id, a generation, and the step name. The
//! generation stays put across waits and retries. Dead-letter replay keeps it
//! unless the replay asks for a reset, which increments it and drops the rows.
//! The attempt counter is not part of the key: a retry must see the stored result.

use std::sync::atomic::{AtomicU32, Ordering};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Largest JSON result `step` will store. Larger results fail the job.
pub const MAX_STEP_RESULT_BYTES: usize = 256 * 1024;

/// Longest accepted step name.
pub const MAX_STEP_NAME_LEN: usize = 128;

/// One successful step execution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepRecord {
    pub job_id: String,
    pub generation: u64,
    pub name: String,
    pub result_json: String,
    pub idempotency_key: String,
    pub completed_at: DateTime<Utc>,
    pub attempt: u32,
    pub execution_epoch: u64,
}

/// Primary key for a step row. The job-id length prefix keeps the name unambiguous.
pub fn step_storage_id(job_id: &str, generation: u64, name: &str) -> String {
    format!("step:{}:{job_id}:{generation}:{name}", job_id.len())
}

/// Provider idempotency key for a step. Stable until an explicit reset bumps the generation.
pub fn step_provider_key(job_id: &str, generation: u64, name: &str) -> String {
    format!(
        "stasis-step:{}:{job_id}:{generation}:{name}",
        job_id.len()
    )
}

pub fn validate_step_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > MAX_STEP_NAME_LEN {
        return Err(format!(
            "step name must be 1..={MAX_STEP_NAME_LEN} characters"
        ));
    }
    if !name
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | ':' | '-'))
    {
        return Err(
            "step name may contain only ASCII letters, digits, and the characters _ . : -".into(),
        );
    }
    Ok(())
}

/// Test seam. Register one on the runtime and `step` runs the closure, then
/// returns a retry without writing the result, `times` times.
///
/// That is the crash window between the external call and the result commit.
/// Production runtimes do not register it.
#[derive(Debug)]
pub struct LoseStepCommit {
    remaining: AtomicU32,
}

impl LoseStepCommit {
    pub fn times(n: u32) -> Self {
        Self {
            remaining: AtomicU32::new(n),
        }
    }

    pub(crate) fn take(&self) -> bool {
        let mut current = self.remaining.load(Ordering::SeqCst);
        while current > 0 {
            match self.remaining.compare_exchange(
                current,
                current - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
        false
    }
}
