use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::placement::PlacementConstraints;
use crate::domain::runtime::provenance::{ProvenanceRef, SttpProvenanceAdapter};

/// Durable job identifier.
///
/// Job IDs are opaque strings validated by [`validate_job_id`]. Stasis never
/// derives job type or execution authority from a job ID.
pub type JobId = String;

/// Maximum allowed byte length for a durable job ID.
pub const MAX_JOB_ID_LEN: usize = 256;

const RESERVED_JOB_ID_FRAGMENTS: &[&str] = &[
    ":execution:",
    ":incarnation:",
    ":cancel:",
    ":operator-fail:",
];

/// Validates a caller-supplied or generated job ID against Stasis identity rules.
///
/// Job IDs must be non-empty, at most [`MAX_JOB_ID_LEN`] bytes, contain no
/// whitespace or control characters, and omit reserved internal composite key
/// delimiters (`:execution:`, `:incarnation:`, `:cancel:`, `:operator-fail:`).
pub fn validate_job_id(id: &str) -> Result<()> {
    if id.is_empty() {
        return Err(StasisError::InvalidJobId("job id must not be empty".into()));
    }
    if id.len() > MAX_JOB_ID_LEN {
        return Err(StasisError::InvalidJobId(format!(
            "job id exceeds maximum length of {MAX_JOB_ID_LEN} bytes"
        )));
    }
    if id.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(StasisError::InvalidJobId(
            "job id must not contain whitespace or control characters".into(),
        ));
    }
    for reserved in RESERVED_JOB_ID_FRAGMENTS {
        if id.contains(reserved) {
            return Err(StasisError::InvalidJobId(format!(
                "job id must not contain reserved delimiter '{reserved}'"
            )));
        }
    }
    Ok(())
}

/// Logical job submission passed to atomic store admission.
#[derive(Clone, Debug)]
pub struct JobSubmission {
    pub job: Job,
    /// True when the caller supplied an explicit job ID rather than allocating one automatically.
    pub explicit_id: bool,
    /// True when the caller supplied an explicit idempotency key rather than using the default `idem-{id}`.
    pub explicit_idempotency_key: bool,
}

impl JobSubmission {
    pub fn new(job: Job, explicit_id: bool, explicit_idempotency_key: bool) -> Self {
        Self {
            job,
            explicit_id,
            explicit_idempotency_key,
        }
    }
}

/// Verifies whether `incoming` is logically equivalent to an already-admitted `existing` job.
///
/// Equivalence compares stable contract identity (`job_type`), payload identity
/// (`payload_ref`, which embeds the typed contract version and payload), execution
/// configuration (`queue`, `priority`, `max_attempts`, `backoff_policy`, `placement`),
/// explicit `input_provenance`, and explicit `idempotency_key` binding.
///
/// Incidental or per-attempt metadata (`trace_id`, defaulted `correlation_id`,
/// `causation_id`, `scheduled_at`, and runtime lifecycle state) is excluded so
/// exact retries do not produce spurious conflicts.
pub fn check_submission_equivalence(
    existing: &Job,
    incoming: &Job,
    explicit_idempotency_key: bool,
) -> Result<()> {
    if existing.job_type != incoming.job_type {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with job_type '{}' (incoming '{}')",
            existing.id, existing.job_type, incoming.job_type
        )));
    }
    if existing.payload_ref != incoming.payload_ref {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with a different payload or contract version",
            existing.id
        )));
    }
    if existing.queue != incoming.queue {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists on queue '{}' (incoming '{}')",
            existing.id, existing.queue, incoming.queue
        )));
    }
    if existing.priority != incoming.priority {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with priority {} (incoming {})",
            existing.id, existing.priority, incoming.priority
        )));
    }
    if existing.max_attempts != incoming.max_attempts {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with max_attempts {} (incoming {})",
            existing.id, existing.max_attempts, incoming.max_attempts
        )));
    }
    if existing.backoff_policy != incoming.backoff_policy {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with a different backoff policy",
            existing.id
        )));
    }
    if existing.placement != incoming.placement {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with different placement constraints",
            existing.id
        )));
    }
    if existing.input_provenance != incoming.input_provenance {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with different input provenance",
            existing.id
        )));
    }
    if explicit_idempotency_key && existing.idempotency_key != incoming.idempotency_key {
        return Err(StasisError::JobConflict(format!(
            "job '{}' already exists with idempotency_key '{}' (incoming '{}')",
            existing.id, existing.idempotency_key, incoming.idempotency_key
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum JobState {
    Enqueued,
    Leased,
    Running,
    Succeeded,
    Failed,
    DeadLetter,
    Canceled,
}

/// Result of an incarnation-fenced, state-conditional cancellation.
#[derive(Clone, Debug)]
pub enum CancelOutcome {
    Missing,
    StaleIncarnation,
    DisallowedState(JobState),
    AlreadyCanceled,
    Committed(Box<Job>),
}

impl CancelOutcome {
    pub(crate) fn into_committed(self) -> Option<Job> {
        match self {
            Self::Committed(job) => Some(*job),
            _ => None,
        }
    }
}

/// Evaluate conditional authority against the same snapshot used for publication.
pub(crate) fn cancellation_denial(
    job: &Job,
    condition: Option<(u64, &[JobState])>,
) -> Option<CancelOutcome> {
    if let Some((incarnation, states)) = condition {
        if incarnation == 0 || job.incarnation != incarnation {
            return Some(CancelOutcome::StaleIncarnation);
        }
        if job.state == JobState::Canceled {
            return Some(CancelOutcome::AlreadyCanceled);
        }
        if !states.contains(&job.state) {
            return Some(CancelOutcome::DisallowedState(job.state));
        }
    }
    match job.state {
        JobState::Enqueued | JobState::Leased | JobState::Running => None,
        JobState::Canceled => Some(CancelOutcome::AlreadyCanceled),
        state => Some(CancelOutcome::DisallowedState(state)),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackoffPolicy {
    pub base_delay_seconds: i64,
    pub max_delay_seconds: i64,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            base_delay_seconds: 5,
            max_delay_seconds: 300,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub queue: String,
    pub job_type: String,
    pub payload_ref: String,
    pub state: JobState,
    pub priority: i32,
    pub attempts: u32,
    pub max_attempts: u32,
    pub backoff_policy: BackoffPolicy,
    pub idempotency_key: String,
    pub correlation_id: String,
    pub causation_id: String,
    pub trace_id: String,
    /// Optional runtime-neutral input lineage (STTP retained via [`SttpProvenanceAdapter`]).
    pub input_provenance: Option<ProvenanceRef>,
    /// Optional runtime-neutral output lineage.
    pub output_provenance: Option<ProvenanceRef>,
    pub placement: PlacementConstraints,
    /// Native-issued generation; never derived from attempt count or caller input.
    pub execution_epoch: u64,
    /// Native persistent identity issued before the first lease; immutable until deletion.
    #[serde(default)]
    pub incarnation: u64,
    /// Native terminal/replay cycle; retries and deferrals do not change it.
    /// Zero is ambiguous legacy identity, never adopted by a continuation.
    #[serde(default)]
    pub terminal_cycle: u64,
    /// A signal arrived during this grant; deferral must not overwrite its wakeup.
    #[serde(default)]
    pub wakeup_pending: bool,
    /// Optimistic version for control-plane transitions.
    pub version: u64,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub heartbeat_at: Option<DateTime<Utc>>,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub progress_json: Option<String>,
}

impl Job {
    /// Materialization accepts a new scheduling specification, never execution authority.
    pub fn normalize_new(&mut self) -> Result<()> {
        validate_job_id(&self.id)?;
        if self.state != JobState::Enqueued
            || self.output_provenance.is_some()
            || self.attempts != 0
            || self.started_at.is_some()
            || self.finished_at.is_some()
            || self.last_error.is_some()
            || self.progress_json.is_some()
        {
            return Err(StasisError::PortFailure(
                "materialization requires a new enqueued specification without execution output"
                    .into(),
            ));
        }
        self.execution_epoch = 0;
        self.version = 0;
        self.incarnation = 0;
        self.terminal_cycle = 0;
        self.lease_owner = None;
        self.lease_expires_at = None;
        self.heartbeat_at = None;
        self.wakeup_pending = false;
        Ok(())
    }
    /// Compatibility view of STTP input node id when input provenance uses the STTP scheme.
    pub fn sttp_input_node_id(&self) -> String {
        SttpProvenanceAdapter::to_compat_string(self.input_provenance.as_ref())
    }

    /// Compatibility view of STTP output node id when output provenance uses the STTP scheme.
    pub fn sttp_output_node_id(&self) -> Option<String> {
        SttpProvenanceAdapter::from_optional(self.output_provenance.as_ref())
    }

    pub fn set_sttp_output_node_id(&mut self, node_id: impl AsRef<str>) {
        self.output_provenance = Some(SttpProvenanceAdapter::to_provenance(node_id));
    }
}

#[derive(Clone, Debug)]
pub struct NewJob {
    pub id: String,
    pub queue: String,
    pub job_type: String,
    pub payload_ref: String,
    pub priority: i32,
    pub max_attempts: u32,
    pub idempotency_key: String,
    pub correlation_id: String,
    pub causation_id: String,
    pub trace_id: String,
    pub input_provenance: Option<ProvenanceRef>,
    pub placement: PlacementConstraints,
    pub scheduled_at: DateTime<Utc>,
    pub backoff_policy: BackoffPolicy,
}

impl NewJob {
    pub fn into_job(self) -> Job {
        Job {
            id: self.id,
            queue: self.queue,
            job_type: self.job_type,
            payload_ref: self.payload_ref,
            state: JobState::Enqueued,
            priority: self.priority,
            attempts: 0,
            max_attempts: self.max_attempts,
            backoff_policy: self.backoff_policy,
            idempotency_key: self.idempotency_key,
            correlation_id: self.correlation_id,
            causation_id: self.causation_id,
            trace_id: self.trace_id,
            input_provenance: self.input_provenance,
            output_provenance: None,
            placement: self.placement,
            execution_epoch: 0,
            incarnation: 0,
            terminal_cycle: 0,
            wakeup_pending: false,
            version: 0,
            lease_owner: None,
            lease_expires_at: None,
            heartbeat_at: None,
            scheduled_at: self.scheduled_at,
            started_at: None,
            finished_at: None,
            last_error: None,
            progress_json: None,
        }
    }

    /// Convenience for callers still constructing STTP lineage explicitly.
    pub fn with_sttp_input_node_id(mut self, node_id: impl AsRef<str>) -> Self {
        self.input_provenance = Some(SttpProvenanceAdapter::to_provenance(node_id));
        self
    }
}
