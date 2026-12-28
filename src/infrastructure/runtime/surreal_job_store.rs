//! Surreal job rows.
//!
//! Rust timestamps go through the injected [`Clock`](crate::ports::outbound::runtime::clock::Clock).
//! SQL in this module and in `execution_transactions.surql.rs` still uses Surreal's
//! `time::now()` as the trusted commit clock inside the database transaction.
//! That clock is not simulatable (the Surreal client also drives its own tasks).
//! Leave `time::now()` in place and cover Surreal with parity tests only.

use std::sync::Arc;

use crate::infrastructure::runtime::surreal_durable_wait_store::WaitRow;
use crate::infrastructure::runtime::surreal_job_continuation_store::ContinuationRow;
#[path = "execution_transactions.surql.rs"]
mod execution_transactions;
use crate::application::runtime::execution_commit::{
    CleanupRecord, CommitResult, ExecutionGrant, ExecutionReceipt, cancellation, outcome_digest,
    publication,
};
use crate::application::runtime::in_memory_runtime::JobExecutionOutcome;
use crate::domain::runtime::outbox::OutboxEvent;
use crate::infrastructure::runtime::surreal_job_attempt_store::JobAttemptRecord;
use crate::infrastructure::runtime::surreal_outbox_store::OutboxRecord;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use surrealdb::{Surreal, engine::any::Any};
use surrealdb_types::SurrealValue;

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::{
    BackoffPolicy, CancelOutcome, Job, JobState, cancellation_denial,
};
use crate::domain::runtime::placement::{PlacementConstraints, WorkerCapabilities};
use crate::domain::runtime::provenance::{ProvenanceRef, SttpProvenanceAdapter};
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::infrastructure::runtime::surreal_recurring_store::{
    RecurringRecord, SurrealRecurringStore,
};
use crate::infrastructure::runtime::system_clock::SystemClock;
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::{job_store::JobStore, recurring_store::RecurringStore};

const INSERT_JOB: &str = "LET $generation = UPSERT type::record($generation_table,$id) SET epoch = (epoch ?? 0) + 1 RETURN AFTER;
CREATE type::record($table, $id) CONTENT $data;
UPDATE type::record($table,$id) SET incarnation = $generation[0].epoch, terminal_cycle = 1, wakeup_pending = false;";

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct BackoffPolicyRecord {
    base_delay_seconds: i64,
    max_delay_seconds: i64,
}

impl From<BackoffPolicy> for BackoffPolicyRecord {
    fn from(value: BackoffPolicy) -> Self {
        Self {
            base_delay_seconds: value.base_delay_seconds,
            max_delay_seconds: value.max_delay_seconds,
        }
    }
}

impl From<BackoffPolicyRecord> for BackoffPolicy {
    fn from(value: BackoffPolicyRecord) -> Self {
        Self {
            base_delay_seconds: value.base_delay_seconds,
            max_delay_seconds: value.max_delay_seconds,
        }
    }
}

#[derive(Clone)]
pub struct SurrealJobStore {
    db: Surreal<Any>,
    table: String,
    clock: Arc<dyn Clock>,
    backoff_seed: Arc<std::sync::atomic::AtomicU64>,
    schema_init: Arc<tokio::sync::OnceCell<()>>,
    step_schema_init: Arc<tokio::sync::OnceCell<()>>,
    schema_init_runs: Arc<std::sync::atomic::AtomicU64>,
    query_count: Arc<std::sync::atomic::AtomicU64>,
}

impl SurrealJobStore {
    pub fn new(db: Surreal<Any>) -> Self {
        Self::with_table(db, "job")
    }

    pub fn with_table(db: Surreal<Any>, table: impl Into<String>) -> Self {
        Self {
            db,
            table: table.into(),
            clock: Arc::new(SystemClock),
            backoff_seed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            schema_init: Arc::new(tokio::sync::OnceCell::new()),
            step_schema_init: Arc::new(tokio::sync::OnceCell::new()),
            schema_init_runs: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            query_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Returns whether this store lifecycle has completed execution schema
    /// initialization at least once.
    pub fn is_execution_schema_initialized(&self) -> bool {
        self.schema_init.initialized()
    }

    /// Number of times schema definition, indexing, and legacy migration
    /// statements have been executed for this store lifecycle (shared across clones).
    pub fn schema_initialization_count(&self) -> u64 {
        self.schema_init_runs
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Number of SurrealDB queries issued through this store lifecycle (shared across clones).
    pub fn query_count(&self) -> u64 {
        self.query_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn record_query(&self) {
        self.query_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    fn is_valid_identifier(name: &str) -> bool {
        !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    }

    fn is_retryable_tx_conflict(message: &str) -> bool {
        let lower = message.to_ascii_lowercase();
        lower.contains("transaction can be retried")
            || lower.contains("read or write conflict")
            || lower.contains("transaction conflict")
            || lower.contains("failed transaction")
    }

    fn state_str(state: JobState) -> &'static str {
        match state {
            JobState::Enqueued => "enqueued",
            JobState::Leased => "leased",
            JobState::Running => "running",
            JobState::Succeeded => "succeeded",
            JobState::Failed => "failed",
            JobState::DeadLetter => "dead_letter",
            JobState::Canceled => "canceled",
        }
    }

    fn new_job_record(mut job: Job) -> Result<JobRecord> {
        if job.state != JobState::Enqueued || job.output_provenance.is_some() {
            return Err(Self::port_err(
                "insert",
                "requires a new enqueued job without terminal output",
            ));
        }
        job.normalize_new()?;
        Ok(job.into())
    }

    pub fn db(&self) -> Surreal<Any> {
        self.db.clone()
    }

    fn port_err(prefix: &str, err: impl std::fmt::Display) -> StasisError {
        StasisError::PortFailure(format!("{prefix}: {err}"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct JobRecord {
    job_id: String,
    queue: String,
    job_type: String,
    payload_ref: String,
    state: String,
    priority: i32,
    attempts: u32,
    max_attempts: u32,
    backoff_policy: BackoffPolicyRecord,
    idempotency_key: String,
    correlation_id: String,
    causation_id: String,
    trace_id: String,
    sttp_input_node_id: String,
    sttp_output_node_id: Option<String>,
    #[serde(default)]
    input_provenance_json: Option<String>,
    #[serde(default)]
    output_provenance_json: Option<String>,
    #[serde(default)]
    placement_json: Option<String>,
    #[serde(default)]
    execution_epoch: u64,
    #[serde(default)]
    version: u64,
    #[serde(default)]
    incarnation: u64,
    #[serde(default)]
    terminal_cycle: u64,
    #[serde(default)]
    wakeup_pending: bool,
    lease_owner: Option<String>,
    lease_expires_at: Option<DateTime<Utc>>,
    heartbeat_at: Option<DateTime<Utc>>,
    scheduled_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
    last_error: Option<String>,
    #[serde(default)]
    progress_json: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct LeaseCandidateRecord {
    job_id: String,
    scheduled_at: DateTime<Utc>,
    priority: i32,
}

fn encode_provenance(value: &Option<ProvenanceRef>) -> Option<String> {
    value
        .as_ref()
        .and_then(|prov| serde_json::to_string(prov).ok())
}

fn decode_provenance(raw: Option<&str>) -> Option<ProvenanceRef> {
    raw.and_then(|json| serde_json::from_str(json).ok())
}

fn encode_placement(placement: &PlacementConstraints) -> Option<String> {
    if placement.is_unrestricted() {
        None
    } else {
        serde_json::to_string(placement).ok()
    }
}

fn decode_placement(raw: Option<&str>) -> PlacementConstraints {
    raw.and_then(|json| serde_json::from_str(json).ok())
        .unwrap_or_default()
}

impl From<Job> for JobRecord {
    fn from(job: Job) -> Self {
        Self {
            job_id: job.id,
            queue: job.queue,
            job_type: job.job_type,
            payload_ref: job.payload_ref,
            state: match job.state {
                JobState::Enqueued => "enqueued".to_string(),
                JobState::Leased => "leased".to_string(),
                JobState::Running => "running".to_string(),
                JobState::Succeeded => "succeeded".to_string(),
                JobState::Failed => "failed".to_string(),
                JobState::DeadLetter => "dead_letter".to_string(),
                JobState::Canceled => "canceled".to_string(),
            },
            priority: job.priority,
            attempts: job.attempts,
            max_attempts: job.max_attempts,
            backoff_policy: job.backoff_policy.into(),
            idempotency_key: job.idempotency_key,
            correlation_id: job.correlation_id,
            causation_id: job.causation_id,
            trace_id: job.trace_id,
            sttp_input_node_id: SttpProvenanceAdapter::to_compat_string(
                job.input_provenance.as_ref(),
            ),
            sttp_output_node_id: SttpProvenanceAdapter::from_optional(
                job.output_provenance.as_ref(),
            ),
            input_provenance_json: encode_provenance(&job.input_provenance),
            output_provenance_json: encode_provenance(&job.output_provenance),
            placement_json: encode_placement(&job.placement),
            execution_epoch: job.execution_epoch,
            version: job.version,
            incarnation: job.incarnation,
            terminal_cycle: job.terminal_cycle,
            wakeup_pending: job.wakeup_pending,
            lease_owner: job.lease_owner,
            lease_expires_at: job.lease_expires_at,
            heartbeat_at: job.heartbeat_at,
            scheduled_at: job.scheduled_at,
            started_at: job.started_at,
            finished_at: job.finished_at,
            last_error: job.last_error,
            progress_json: job.progress_json,
        }
    }
}

impl TryFrom<JobRecord> for Job {
    type Error = StasisError;

    fn try_from(record: JobRecord) -> std::result::Result<Self, Self::Error> {
        let state = match record.state.as_str() {
            "enqueued" => JobState::Enqueued,
            "leased" => JobState::Leased,
            "running" => JobState::Running,
            "succeeded" => JobState::Succeeded,
            "failed" => JobState::Failed,
            "dead_letter" => JobState::DeadLetter,
            "canceled" => JobState::Canceled,
            other => {
                return Err(StasisError::PortFailure(format!(
                    "invalid persisted job state: {other}"
                )));
            }
        };

        let input_provenance = SttpProvenanceAdapter::merge_legacy(
            decode_provenance(record.input_provenance_json.as_deref()),
            &record.sttp_input_node_id,
        );
        let output_provenance = decode_provenance(record.output_provenance_json.as_deref())
            .or_else(|| {
                record
                    .sttp_output_node_id
                    .as_deref()
                    .and_then(SttpProvenanceAdapter::from_compat_string)
            });

        Ok(Self {
            id: record.job_id,
            queue: record.queue,
            job_type: record.job_type,
            payload_ref: record.payload_ref,
            state,
            priority: record.priority,
            attempts: record.attempts,
            max_attempts: record.max_attempts,
            backoff_policy: record.backoff_policy.into(),
            idempotency_key: record.idempotency_key,
            correlation_id: record.correlation_id,
            causation_id: record.causation_id,
            trace_id: record.trace_id,
            input_provenance,
            output_provenance,
            placement: decode_placement(record.placement_json.as_deref()),
            execution_epoch: record.execution_epoch,
            version: record.version,
            incarnation: record.incarnation,
            terminal_cycle: record.terminal_cycle,
            wakeup_pending: record.wakeup_pending,
            lease_owner: record.lease_owner,
            lease_expires_at: record.lease_expires_at,
            heartbeat_at: record.heartbeat_at,
            scheduled_at: record.scheduled_at,
            started_at: record.started_at,
            finished_at: record.finished_at,
            last_error: record.last_error,
            progress_json: record.progress_json,
        })
    }
}

crate::async_store! {
impl JobStore for SurrealJobStore {
    fn set_backoff_seed(&self, seed: u64) {
        self.backoff_seed
            .store(seed, std::sync::atomic::Ordering::Relaxed);
    }
    async fn pending_lifecycle(&self) -> Result<Vec<(String, ExecutionReceipt)>> {
        SurrealJobStore::pending_lifecycle(self).await
    }
    async fn mark_lifecycle_delivered(&self, key: &str, digest: &str) -> Result<()> {
        SurrealJobStore::mark_lifecycle_delivered(self, key, digest).await
    }
    async fn insert(&self, job: Job) -> Result<()> {
        let job_id = job.id.clone();
        let record = Self::new_job_record(job)?;
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        let response = self
            .db
            .query(format!("BEGIN TRANSACTION; {INSERT_JOB} COMMIT TRANSACTION;"))
            .bind(("generation_table", format!("{}_execution_generation", self.table)))
            .bind(("table", self.table.clone()))
            .bind(("id", record.job_id.clone()))
            .bind(("data", record))
            .await
            .map_err(|e| {
                if Self::already_exists_message(&e) {
                    StasisError::JobConflict(format!("job already exists: '{job_id}'"))
                } else {
                    Self::port_err("insert job", e)
                }
            })?;
        if let Some(err) = Self::collect_response_errors(response) {
            if Self::already_exists_message(&err) {
                return Err(StasisError::JobConflict(format!(
                    "job already exists: '{job_id}'"
                )));
            }
            return Err(Self::port_err("insert job", err));
        }

        Ok(())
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
            .downcast_ref::<SurrealRecurringStore>()
            .ok_or_else(|| Self::port_err("recurring commit", "incompatible recurring store"))?;
        if !expected.is_due(tick) || expected.lease_owner.is_some() || expected.lease_expires_at.is_some() {
            return Ok(false);
        }
        let fire_key = job.idempotency_key.clone();
        let record = Self::new_job_record(job)?;
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        // The stores in a runtime are paired on the same namespace/database.
        // Publish on the job store's session in one database transaction.
        // An existing fire key still advances cadence and does not insert again.
        let mut response = self.db.query(format!(r#"
BEGIN TRANSACTION;
LET $same = SELECT * FROM type::table($table) WHERE idempotency_key = $fire_key LIMIT 1;
LET $fresh = array::len($same) = 0;
LET $changed = UPDATE type::record($recurring_table, $recurring_id)
    SET last_run_at = $tick, next_run_at = $next
    WHERE enabled = true AND next_run_at = $expected.next_run_at AND next_run_at <= $tick
      AND queue = $expected.queue AND job_type = $expected.job_type
      AND payload_template_ref = $expected.payload_template_ref
      AND cron_expr = $expected.cron_expr AND timezone = $expected.timezone
      AND jitter_seconds = $expected.jitter_seconds AND max_attempts = $expected.max_attempts
      AND (last_run_at ?? NONE) = ($expected.last_run_at ?? NONE)
      AND (lease_owner ?? NONE) = NONE AND (lease_expires_at ?? NONE) = NONE
    RETURN AFTER;
LET $committed = array::len($changed) > 0;
IF $committed AND $fresh {{ {INSERT_JOB} }};
RETURN IF $committed AND $fresh {{ 'committed' }} ELSE IF $committed {{ 'collapsed' }} ELSE {{ 'stale' }};
COMMIT TRANSACTION;
"#))
            .bind(("table", self.table.clone()))
            .bind(("generation_table", format!("{}_execution_generation", self.table)))
            .bind(("id", record.job_id.clone()))
            .bind(("data", record))
            .bind(("fire_key", fire_key))
            .bind(("recurring_table", recurring.table.clone()))
            .bind(("recurring_id", expected.id.clone()))
            .bind(("expected", RecurringRecord::from(expected.clone())))
            .bind(("tick", tick)).bind(("next", next))
            .await.map_err(|e| Self::port_err("recurring commit", e))?
            .check().map_err(|e| Self::port_err("recurring commit", e))?;
        for index in 0..response.num_statements() {
            match response.take::<Option<String>>(index).ok().flatten().as_deref() {
                Some("committed") => return Ok(true),
                Some("collapsed") | Some("stale") => return Ok(false),
                _ => {}
            }
        }
        Err(Self::port_err("recurring commit", "missing decision"))
    }

    async fn save(&self, mut job: Job) -> Result<()> {
        let expected = job.version;
        job.version = expected
            .checked_add(1)
            .ok_or_else(|| Self::port_err("save", "version exhausted"))?;
        let record: JobRecord = job.into();
        self.record_query();
        let mut response = self.db.query("BEGIN TRANSACTION; LET $current = SELECT * FROM ONLY type::record($table,$id); LET $saved = UPDATE type::record($table, $id) CONTENT $data WHERE (version ?? 0) = $version AND (execution_epoch ?? 0) = $epoch AND (incarnation ?? 0) = $data.incarnation AND (terminal_cycle ?? 0) = $data.terminal_cycle AND (state != 'dead_letter' OR $data.state != 'enqueued' OR (terminal_cycle ?? 0) > 0) AND $data.state NOT IN ['succeeded','failed','dead_letter','canceled'] AND (state NOT IN ['succeeded','failed','dead_letter','canceled'] OR (state = 'dead_letter' AND $data.state = 'enqueued')) AND ($data.lease_owner = lease_owner OR ($data.lease_owner = NONE AND lease_owner = NONE)) AND (($data.lease_expires_at = lease_expires_at) OR ($data.lease_expires_at = NONE AND lease_expires_at = NONE)) AND (($data.heartbeat_at = heartbeat_at) OR ($data.heartbeat_at = NONE AND heartbeat_at = NONE)) AND (state NOT IN ['leased','running'] OR lease_expires_at > time::now()) AND ($data.state != 'running' OR state IN ['leased','running']) RETURN AFTER; IF array::len($saved) > 0 { UPDATE type::record($table,$id) SET terminal_cycle = IF $current.state = 'dead_letter' AND $data.state = 'enqueued' { $current.terminal_cycle + 1 } ELSE { $current.terminal_cycle ?? 0 }, wakeup_pending = $current.wakeup_pending ?? false, scheduled_at = IF ($current.wakeup_pending ?? false) { $current.scheduled_at } ELSE { $data.scheduled_at }; }; RETURN $saved; COMMIT TRANSACTION;")
            .bind(("table", self.table.clone())).bind(("id", record.job_id.clone()))
            .bind(("version", expected)).bind(("epoch", record.execution_epoch)).bind(("data", record))
            .await.map_err(|e| Self::port_err("conditional save", e))?.check().map_err(|e| Self::port_err("conditional save", e))?;
        let mut saved = false;
        for index in 0..response.num_statements() {
            if response
                .take::<Vec<JobRecord>>(index)
                .is_ok_and(|rows| !rows.is_empty())
            {
                saved = true;
                break;
            }
        }
        if !saved {
            return Err(Self::port_err("save", "stale job snapshot"));
        }
        Ok(())
    }
    async fn wake_incarnation(&self, job_id: &str, incarnation: u64) -> Result<()> {
        self.record_query();
        self.db.query("UPDATE type::record($table,$id) SET scheduled_at = time::now(), wakeup_pending = state IN ['leased','running'] WHERE state IN ['enqueued','leased','running'] AND incarnation = $incarnation AND $incarnation > 0")
            .bind(("table",self.table.clone())).bind(("id",job_id.to_string())).bind(("incarnation",incarnation))
            .await.map_err(|e|Self::port_err("incarnation wakeup",e))?.check().map_err(|e|Self::port_err("incarnation wakeup",e))?;
        Ok(())
    }
    async fn wake_execution(&self, job_id: &str) -> Result<()> {
        self.record_query();
        self.db.query("UPDATE type::record($table,$id) SET scheduled_at = time::now(), wakeup_pending = state IN ['leased','running'] WHERE state IN ['enqueued','leased','running']")
            .bind(("table",self.table.clone())).bind(("id",job_id.to_string())).await
            .map_err(|e|Self::port_err("atomic wakeup",e))?.check().map_err(|e|Self::port_err("atomic wakeup",e))?;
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
        self.ensure_execution_schema_initialized().await?;
        self.commit_native(
            snapshot,
            JobExecutionOutcome::RetryableFailure {
                message: crate::application::runtime::job_lifecycle::STALE_LEASE_MESSAGE.into(),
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
        let sql = if progress.is_some() {
            "UPDATE type::record($table, $id) SET progress_json = $progress WHERE lease_owner = $owner AND execution_epoch = $epoch AND version = $version AND state IN ['leased','running'] AND lease_expires_at > time::now() RETURN AFTER"
        } else {
            "LET $native_now = time::now(); UPDATE type::record($table, $id) SET heartbeat_at = $native_now, lease_expires_at = $native_now + $ttl WHERE lease_owner = $owner AND execution_epoch = $epoch AND version = $version AND state IN ['leased','running'] AND lease_expires_at > time::now() RETURN AFTER"
        };
        self.record_query();
        let mut response = self
            .db
            .query(sql)
            .bind(("table", self.table.clone()))
            .bind(("id", grant.job_id.clone()))
            .bind(("owner", grant.owner.clone()))
            .bind(("epoch", grant.epoch))
            .bind(("version", grant.version))
            .bind(("progress", progress))
            .bind((
                "ttl",
                std::time::Duration::from_secs(lease_seconds.max(0) as u64),
            ))
            .await
            .map_err(|e| Self::port_err("granted update", e))?
            .check()
            .map_err(|e| Self::port_err("granted update", e))?;
        let mut row = None;
        for index in (0..response.num_statements()).rev() {
            if let Ok(Some(record)) = response.take::<Option<JobRecord>>(index) {
                row = Some(record);
                break;
            }
        }
        if row.is_none() {
            return Err(Self::port_err("granted update", "stale execution grant"));
        }
        Ok(())
    }
    async fn cancel_execution(&self, job_id: &str) -> Result<Option<Job>> {
        self.cancel_execution_internal(job_id, None, None).await.map(CancelOutcome::into_committed)
    }
    async fn cancel_execution_fenced(
        &self,
        job_id: &str,
        expected_job_type: &str,
        expected_version: Option<u32>,
        expected_incarnation: Option<u64>,
    ) -> Result<Option<Job>> {
        self.cancel_execution_internal(
            job_id,
            Some((expected_job_type, expected_version, expected_incarnation)),
            None,
        )
        .await.map(CancelOutcome::into_committed)
    }
    async fn cancel_execution_if(&self, job_id: &str, incarnation: u64, allowed_states: &[JobState]) -> Result<CancelOutcome> {
        self.cancel_execution_internal(job_id, None, Some((incarnation, allowed_states))).await
    }
    async fn acknowledge_cleanup(
        &self,
        grant: &ExecutionGrant,
        evidence_json: String,
    ) -> Result<CommitResult> {
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $old = SELECT * FROM ONLY type::record($table, $id); LET $decision = IF $old = NONE OR $old.owner != $owner OR $old.epoch != $epoch OR $old.version != $version { 'stale' } ELSE IF $old.evidence_json != NONE { IF $old.evidence_json = $evidence { 'same' } ELSE { 'conflict' } } ELSE { 'committed' }; IF $decision = 'committed' { UPDATE type::record($table, $id) SET evidence_json = $evidence, acknowledged_at = time::now(); }; RETURN $decision; COMMIT TRANSACTION;")
            .bind(("table", self.cleanup_table())).bind(("id", format!("{}:execution:{}", grant.job_id, grant.epoch)))
            .bind(("owner", grant.owner.clone())).bind(("epoch", grant.epoch)).bind(("version", grant.version)).bind(("evidence", evidence_json))
            .await.map_err(|e| Self::port_err("cleanup acknowledgement", e))?;
        Self::decision(response)
    }
    async fn publish_granted(&self, grant: &ExecutionGrant, event: OutboxEvent) -> Result<()> {
        if event.event.job_id != grant.job_id {
            return Err(Self::port_err("stage event", "wrong parent"));
        }
        self.stage(
            grant,
            event.event_id.clone(),
            "event",
            None,
            None,
            Some(event.into()),
        )
        .await
    }
    async fn stage_child(&self, grant: &ExecutionGrant, mut child: Job) -> Result<()> {
        child.normalize_new()?;
        self.stage(
            grant,
            child.id.clone(),
            "child",
            Some(child.into()),
            None,
            None,
        )
        .await
    }
    async fn stage_continuation(
        &self,
        grant: &ExecutionGrant,
        continuation: crate::domain::runtime::job_continuation::JobContinuation,
    ) -> Result<()> {
        if continuation.parent_job_id != grant.job_id {
            return Err(Self::port_err("stage continuation", "wrong parent"));
        }
        let id = continuation.id.clone();
        self.stage(
            grant,
            id,
            "continuation",
            None,
            Some(continuation.try_into()?),
            None,
        )
        .await
    }
    async fn settle_continuation(
        &self,
        parent: &Job,
        record: crate::domain::runtime::job_continuation::JobContinuation,
        child: Option<Job>,
        detail: Option<String>,
    ) -> Result<bool> {
        let child = child
            .map(|mut j| {
                j.normalize_new()?;
                Ok::<_, StasisError>(j)
            })
            .transpose()?;
        let child_id = child.as_ref().map(|j| j.id.clone());
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $parent = SELECT * FROM ONLY type::record($table, $parent_id); LET $record = SELECT * FROM ONLY type::record('job_continuation', $id); LET $receipts = SELECT * FROM type::table($receipt_table) WHERE job_snapshot.job_id = $parent_id AND job_snapshot.version = $version AND job_snapshot.execution_epoch = $epoch AND job_snapshot.incarnation = $incarnation AND job_snapshot.terminal_cycle = $cycle AND job_snapshot.state = $parent_state AND job_snapshot.state IN ['succeeded','failed','dead_letter','canceled']; LET $valid = (($parent != NONE AND $parent.version = $version AND $parent.execution_epoch = $epoch AND $parent.state = $parent_state AND $parent.state IN ['succeeded','failed','dead_letter','canceled'] AND ($parent.incarnation ?? 0) = $incarnation AND ($parent.terminal_cycle ?? 0) = $cycle) OR array::len($receipts) > 0) AND $record != NONE AND $record.parent_job_id = $parent_id AND ($record.parent_incarnation ?? 0) = $incarnation AND $cycle > 0 AND ($record.parent_terminal_cycle ?? 0) = $cycle AND $record.parent_version_floor != NONE AND $record.parent_version_floor = $floor AND $version >= $record.parent_version_floor AND $record.status IN ['pending','settling'] AND (($child != NONE) = ($record.trigger = 'any_terminal' OR ($record.trigger = 'succeeded' AND $parent_state = 'succeeded') OR ($record.trigger = 'canceled' AND $parent_state = 'canceled') OR ($record.trigger = 'failed' AND $parent_state IN ['failed','dead_letter']))); IF $valid { IF $child != NONE { LET $generation = UPSERT type::record($generation_table,$child_id) SET epoch = (epoch ?? 0) + 1 RETURN AFTER; CREATE type::record($table, $child_id) CONTENT $child; UPDATE type::record($table,$child_id) SET incarnation = $generation[0].epoch, terminal_cycle = 1, wakeup_pending = false, execution_epoch = 0, version = 0, lease_owner = NONE, lease_expires_at = NONE, heartbeat_at = NONE; }; UPDATE type::record('job_continuation', $id) SET status = IF $child != NONE { 'materialized' } ELSE { 'discarded' }, child_job_id = $child_id, parent_output_json = $detail, claim_token = NONE; }; RETURN IF $valid { 'committed' } ELSE { 'stale' }; COMMIT TRANSACTION;")
            .bind(("table", self.table.clone())).bind(("receipt_table",self.receipt_table())).bind(("parent_state",JobRecord::from(parent.clone()).state)).bind(("parent_id", parent.id.clone())).bind(("id", record.id))
            .bind(("cycle", parent.terminal_cycle)).bind(("floor", record.parent_version_floor)).bind(("version", parent.version)).bind(("epoch", parent.execution_epoch)).bind(("incarnation",parent.incarnation)).bind(("generation_table",format!("{}_execution_generation",self.table))).bind(("child_id", child_id))
            .bind(("child", child.map(JobRecord::from))).bind(("detail", detail)).await.map_err(|e| Self::port_err("atomic continuation", e))?;
        Ok(Self::decision(response)? == CommitResult::Committed)
    }
    async fn poll_wait(
        &self,
        grant: &ExecutionGrant,
        wait: crate::domain::runtime::durable_wait::DurableWaitRecord,
    ) -> Result<crate::domain::runtime::durable_wait::DurableWaitRecord> {
        if wait.job_id != grant.job_id {
            return Err(Self::port_err("wait", "wrong job"));
        }
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $job = SELECT * FROM ONLY type::record($table, $id); IF $job = NONE OR $job.lease_owner != $owner OR $job.execution_epoch != $epoch OR $job.version != $version OR $job.state NOT IN ['leased','running'] OR $job.lease_expires_at <= time::now() OR $job.incarnation != $data.incarnation OR $data.incarnation = 0 { THROW 'stale execution wait'; }; LET $legacy = SELECT * FROM durable_wait WHERE job_id = $id AND (incarnation ?? 0) = 0; IF array::len($legacy) > 0 { THROW 'legacy wait identity requires reconciliation'; }; LET $old = SELECT * FROM ONLY type::record('durable_wait',$wait_id); IF $old = NONE { CREATE type::record('durable_wait',$wait_id) CONTENT $data; }; LET $wait = SELECT * FROM ONLY type::record('durable_wait',$wait_id); IF $wait.job_id != $id OR $wait.incarnation != $job.incarnation { THROW 'wait identity conflict'; }; IF $wait.status = 'pending' { IF $old != NONE AND $wait.deadline_at != NONE AND $wait.deadline_at <= time::now() { UPDATE type::record('durable_wait',$wait_id) SET status = 'timed_out', updated_at = time::now(); } ELSE { LET $retired = SELECT * FROM durable_wait WHERE job_id = $id AND incarnation != $wait.incarnation; LET $consumed = array::flatten($retired.consumed_signal_ids); LET $signal = SELECT * FROM durable_signal WHERE signal_type = $wait.signal_type AND correlation_key = $wait.correlation_key AND signal_id NOT IN $wait.consumed_signal_ids AND signal_id NOT IN $consumed AND (target_incarnations = NONE OR $target IN target_incarnations) ORDER BY created_at ASC LIMIT 1; IF array::len($signal) > 0 { UPDATE type::record('durable_wait',$wait_id) SET status = 'signaled', signal_payload = $signal[0].payload_json, consumed_signal_ids += $signal[0].signal_id, updated_at = time::now(); }; }; }; RETURN SELECT * FROM type::record('durable_wait',$wait_id); COMMIT TRANSACTION;")
            .bind(("table", self.table.clone())).bind(("id",grant.job_id.clone())).bind(("owner",grant.owner.clone()))
            .bind(("epoch",grant.epoch)).bind(("version",grant.version)).bind(("wait_id",wait.wait_id.clone())).bind(("target",wait.target_identity())).bind(("data",WaitRow::from(wait)))
            .await.map_err(|e| Self::port_err("atomic wait",e))?;
        let mut response = response
            .check()
            .map_err(|e| Self::port_err("atomic wait", e))?;
        for index in (0..response.num_statements()).rev() {
            if let Ok(Some(row)) = response.take::<Option<WaitRow>>(index) {
                return row.try_into();
            }
        }
        Err(Self::port_err("atomic wait", "missing wait response"))
    }
    async fn fail_execution(&self, job_id: &str) -> Result<Option<Job>> {
        self.ensure_execution_schema_initialized().await?;
        let Some(current) = self
            .get(job_id)
            .await?
            .filter(|j| !crate::application::runtime::runtime_job_dx::is_terminal(&j.state))
        else {
            return Ok(None);
        };
        let p =
            crate::application::runtime::execution_commit::operator_failure(&current, self.clock.now());
        let job = p.job.clone();
        let key = p.outbox.event_id.clone();
        let cleanup = ExecutionGrant::from_job(&current).map(|grant| CleanupDbRecord {
            owner: grant.owner,
            epoch: grant.epoch,
            version: grant.version,
            evidence_json: None,
            return_observations: Vec::new(),
            acknowledged_at: None,
            retained_at: Some(self.clock.now()),
        });
        self.record_query();
        let response = self
            .db
            .query(execution_transactions::CANCEL_EXECUTION)
            .bind(("expected_state", JobRecord::from(current.clone()).state))
            .bind(("table", self.table.clone()))
            .bind(("receipt_table", self.receipt_table()))
            .bind(("cleanup_table", self.cleanup_table()))
            .bind(("staged_table", format!("{}_execution_staged", self.table)))
            .bind(("job_id", job_id.to_string()))
            .bind(("epoch", current.execution_epoch))
            .bind(("version", current.version))
            .bind((
                "cleanup_key",
                format!("{}:execution:{}", job_id, current.execution_epoch),
            ))
            .bind(("cleanup_data", cleanup))
            .bind(("key", key.clone()))
            .bind(("job_data", JobRecord::from(p.job)))
            .bind(("outbox_data", OutboxRecord::from(p.outbox)))
            .bind(("attempt_data", Some(JobAttemptRecord::from(p.attempt))))
            .bind((
                "receipt_data",
                ReceiptRecord::from_receipt(&key, &p.receipt)?,
            ))
            .await
            .map_err(|e| Self::port_err("atomic operator failure", e))?;
        Ok(if Self::decision(response)? == CommitResult::Committed {
            Some(job)
        } else {
            None
        })
    }
    async fn execution_receipt(
        &self,
        job_id: &str,
        epoch: u64,
    ) -> Result<Option<ExecutionReceipt>> {
        self.record_query();
        let mut response = self
            .db
            .query("SELECT * FROM type::record($table,$id)")
            .bind(("table", self.receipt_table()))
            .bind(("id", format!("{}:execution:{}", job_id, epoch)))
            .await
            .map_err(|e| Self::port_err("receipt inspection", e))?
            .check()
            .map_err(|e| Self::port_err("receipt inspection", e))?;
        let row: Option<ReceiptRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("receipt decoding", e))?;
        row.map(|r| r.decode()).transpose()
    }
    async fn cleanup_receipt(&self, job_id: &str, epoch: u64) -> Result<Option<CleanupRecord>> {
        self.record_query();
        let mut response = self
            .db
            .query("SELECT * FROM type::record($table,$id)")
            .bind(("table", self.cleanup_table()))
            .bind(("id", format!("{}:execution:{}", job_id, epoch)))
            .await
            .map_err(|e| Self::port_err("cleanup inspection", e))?
            .check()
            .map_err(|e| Self::port_err("cleanup inspection", e))?;
        let row: Option<CleanupDbRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("cleanup decoding", e))?;
        Ok(row.map(|r| CleanupRecord {
            grant: ExecutionGrant {
                job_id: job_id.into(),
                owner: r.owner,
                epoch: r.epoch,
                version: r.version,
            },
            evidence_json: r.evidence_json,
            return_observations: r.return_observations,
            acknowledged_at: r.acknowledged_at,
            retained_at: r.retained_at,
        }))
    }
    async fn observe_cleanup(
        &self,
        grant: &ExecutionGrant,
        observation: String,
    ) -> Result<CommitResult> {
        if observation.len() > 65536 {
            return Ok(CommitResult::Conflict);
        }
        self.record_query();
        let response=self.db.query("BEGIN TRANSACTION; LET $old = SELECT * FROM ONLY type::record($table,$id); LET $observations = $old.return_observations ?? []; LET $decision = IF $old = NONE OR $old.owner != $owner OR $old.epoch != $epoch OR $old.version != $version { 'stale' } ELSE IF $observation IN $observations { 'same' } ELSE IF array::len($observations) >= 8 { 'conflict' } ELSE { 'committed' }; IF $decision = 'committed' { UPDATE type::record($table,$id) SET return_observations = array::append($observations,$observation); }; RETURN $decision; COMMIT TRANSACTION;")
            .bind(("table",self.cleanup_table())).bind(("id",format!("{}:execution:{}",grant.job_id,grant.epoch))).bind(("owner",grant.owner.clone())).bind(("epoch",grant.epoch)).bind(("version",grant.version)).bind(("observation",observation))
            .await.map_err(|e|Self::port_err("cleanup observation",e))?;
        Self::decision(response)
    }
    async fn get(&self, id: &str) -> Result<Option<Job>> {
        self.record_query();
        let mut response = match self
            .db
            .query("SELECT * FROM type::record($table, $id)")
            .bind(("table", self.table.clone()))
            .bind(("id", id.to_string()))
            .await
        {
            Ok(response) => response,
            Err(err) => {
                let message = err.to_string();
                if message.contains("does not exist") && message.contains(&self.table) {
                    return Ok(None);
                }
                return Err(Self::port_err("get job", err));
            }
        };

        let row: Option<JobRecord> = match response.take(0) {
            Ok(row) => row,
            Err(err) => {
                let message = err.to_string();
                if message.contains("does not exist") && message.contains(&self.table) {
                    return Ok(None);
                }
                return Err(Self::port_err("decode job", err));
            }
        };

        row.map(Job::try_from).transpose()
    }

    async fn lease_due(
        &self,
        queue: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        worker: &WorkerCapabilities,
    ) -> Result<Option<Job>> {
        // Retry candidate selection a few times in case another worker wins the CAS update.
        self.ensure_execution_schema_initialized().await?;
        for _ in 0..8 {
            self.record_query();
            let mut candidate_response = self
                .db
                .query(
                    "SELECT job_id, scheduled_at, priority FROM type::table($table) \
                     WHERE queue = $queue \
                       AND state = 'enqueued' \
                       AND scheduled_at <= $now \
                       AND (lease_expires_at = NONE OR lease_expires_at <= $now) \
                     ORDER BY scheduled_at ASC, priority ASC \
                     LIMIT 16",
                )
                .bind(("table", self.table.clone()))
                .bind(("queue", queue.to_string()))
                .bind(("now", now))
                .await
                .map_err(|e| Self::port_err("select lease candidate", e))?;

            let candidates: Vec<LeaseCandidateRecord> = candidate_response
                .take(0)
                .map_err(|e| Self::port_err("decode lease candidate", e))?;

            if candidates.is_empty() {
                return Ok(None);
            }

            for candidate in candidates {
                let Some(existing) = self.get(&candidate.job_id).await? else {
                    continue;
                };
                if !existing.placement.matches(worker) {
                    continue;
                }
                self.record_query();
                let response = match self
                    .db
                    .query(execution_transactions::ACQUIRE_EXECUTION)
                    .bind(("table", self.table.clone()))
                    .bind((
                        "generation_table",
                        format!("{}_execution_generation", self.table),
                    ))
                    .bind(("job_id", candidate.job_id))
                    .bind(("queue", queue.to_string()))
                    .bind(("owner", worker_id.to_string()))
                    .bind(("version", existing.version))
                    .bind(("now", now))
                    .bind((
                        "ttl",
                        std::time::Duration::from_secs(lease_seconds.max(0) as u64),
                    ))
                    .await
                {
                    Ok(response) => response,
                    Err(e) if Self::is_retryable_tx_conflict(&e.to_string()) => continue,
                    Err(e) => return Err(Self::port_err("acquire execution", e)),
                };
                let mut response = match response.check() {
                    Ok(response) => response,
                    Err(e) if Self::is_retryable_tx_conflict(&e.to_string()) => continue,
                    Err(e) => return Err(Self::port_err("acquire execution", e)),
                };
                let mut row = None;
                for index in 0..response.num_statements() {
                    if let Ok(records) = response.take::<Vec<JobRecord>>(index)
                        && let Some(record) = records.into_iter().next()
                    {
                        row = Some(record);
                    }
                }
                if let Some(record) = row {
                    let job = Job::try_from(record)?;
                    return Ok(Some(job));
                }
            }
        }

        Ok(None)
    }

    async fn heartbeat(
        &self,
        _job_id: &str,
        _worker_id: &str,
        _now: DateTime<Utc>,
        _lease_seconds: i64,
    ) -> Result<()> {
        Err(Self::port_err(
            "heartbeat",
            "owner-only heartbeat retired; use ExecutionGrant",
        ))
    }
    async fn find_by_idempotency_key(&self, key: &str) -> Result<Option<Job>> {
        self.record_query();
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table) WHERE idempotency_key = $key")
            .bind(("table", self.table.clone()))
            .bind(("key", key.to_string()))
            .await
            .map_err(|e| Self::port_err("find idempotency key", e))?;
        let rows: Vec<JobRecord> = match response.take(0) {
            Ok(rows) => rows,
            Err(e) if e.to_string().contains("does not exist") => return Ok(None),
            Err(e) => return Err(Self::port_err("decode idempotency key", e)),
        };
        let mut jobs = Vec::new();
        for row in rows {
            let job = Job::try_from(row)?;
            if job.idempotency_key == key {
                jobs.push(job);
            }
        }
        jobs.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(jobs.into_iter().next())
    }
    async fn insert_if_new_idempotency_key(&self, job: Job) -> Result<String> {
        self.submit_job(crate::domain::runtime::job::JobSubmission::new(
            job, false, true,
        ))
        .await
    }
    async fn submit_job(
        &self,
        submission: crate::domain::runtime::job::JobSubmission,
    ) -> Result<String> {
        SurrealJobStore::submit_job_atomic(self, submission).await
    }
    async fn list_by_state(&self, state: JobState) -> Result<Vec<Job>> {
        self.record_query();
        let mut response = match self
            .db
            .query("SELECT * FROM type::table($table) WHERE state = $state")
            .bind(("table", self.table.clone()))
            .bind(("state", Self::state_str(state)))
            .await
        {
            Ok(response) => response,
            Err(err) => {
                let message = err.to_string();
                if message.contains("does not exist") && message.contains(&self.table) {
                    return Ok(Vec::new());
                }
                return Err(Self::port_err("list jobs by state", err));
            }
        };

        let rows: Vec<JobRecord> = match response.take(0) {
            Ok(rows) => rows,
            Err(err) => {
                let message = err.to_string();
                if message.contains("does not exist") && message.contains(&self.table) {
                    return Ok(Vec::new());
                }
                return Err(Self::port_err("decode jobs by state", err));
            }
        };

        let mut jobs = Vec::with_capacity(rows.len());
        for row in rows {
            let job = Job::try_from(row)?;
            if job.state == state {
                jobs.push(job);
            }
        }
        jobs.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(jobs)
    }

    async fn list_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Job>> {
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        // Split by equality on `state` inside one round-trip so SurrealDB 4.1.0 uses
        // a bounded composite IndexScan on `(state, lease_expires_at)` for `<= $now`
        // while excluding missing, NONE, and NULL expiration values.
        let mut response = self
            .db
            .query(
                "SELECT * FROM type::table($table) \
                 WHERE state = 'leased' \
                   AND lease_expires_at IS NOT NONE \
                   AND lease_expires_at IS NOT NULL \
                   AND lease_expires_at <= $now; \
                 SELECT * FROM type::table($table) \
                 WHERE state = 'running' \
                   AND lease_expires_at IS NOT NONE \
                   AND lease_expires_at IS NOT NULL \
                   AND lease_expires_at <= $now;",
            )
            .bind(("table", self.table.clone()))
            .bind(("now", now))
            .await
            .map_err(|err| Self::port_err("list expired leases", err))?
            .check()
            .map_err(|err| Self::port_err("list expired leases", err))?;
        let leased_rows: Vec<JobRecord> = response
            .take(0)
            .map_err(|err| Self::port_err("decode expired leases", err))?;
        let running_rows: Vec<JobRecord> = response
            .take(1)
            .map_err(|err| Self::port_err("decode expired leases", err))?;
        let mut jobs = Vec::with_capacity(leased_rows.len() + running_rows.len());
        for row in leased_rows.into_iter().chain(running_rows) {
            let job = Job::try_from(row)?;
            if matches!(job.state, JobState::Leased | JobState::Running)
                && job
                    .lease_expires_at
                    .map(|expiry| expiry <= now)
                    .unwrap_or(false)
            {
                jobs.push(job);
            }
        }
        jobs.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(jobs)
    }

    async fn delete(&self, id: &str) -> Result<bool> {
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        let response=self.db.query("BEGIN TRANSACTION; LET $deleted = DELETE type::record($table,$id) WHERE state IN ['succeeded','failed','dead_letter','canceled'] RETURN BEFORE; IF array::len($deleted) > 0 { DELETE type::table($staged_table) WHERE parent_id = $id; DELETE type::table($idem_table) WHERE job_id = $id; DELETE type::table('job_step') WHERE job_id = $id; DELETE type::record('job_step_scope', $id); }; RETURN IF array::len($deleted) > 0 { 'committed' } ELSE { 'stale' }; COMMIT TRANSACTION;")
            .bind(("table",self.table.clone())).bind(("staged_table",format!("{}_execution_staged",self.table))).bind(("idem_table",self.idempotency_table())).bind(("id",id.to_string()))
            .await.map_err(|e|Self::port_err("atomic delete",e))?;
        Ok(Self::decision(response)? == CommitResult::Committed)
    }

    async fn prune_terminal_before(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        let mut response = self
            .db
            .query(
                "SELECT * FROM type::table($table) \
                 WHERE state IN ['succeeded', 'failed', 'dead_letter', 'canceled'] \
                   AND finished_at IS NOT NONE \
                   AND finished_at IS NOT NULL \
                   AND finished_at <= $cutoff",
            )
            .bind(("table", self.table.clone()))
            .bind(("cutoff", cutoff))
            .await
            .map_err(|e| Self::port_err("list jobs for prune", e))?;

        let rows: Vec<JobRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode jobs for prune", e))?;

        let mut removed = 0usize;
        for row in rows {
            let job = Job::try_from(row.clone())?;
            let terminal = matches!(
                job.state,
                JobState::Succeeded | JobState::Failed | JobState::DeadLetter | JobState::Canceled
            );
            let old_enough = job.finished_at.map(|t| t <= cutoff).unwrap_or(false);
            if terminal && old_enough {
                self.record_query();
                let response=self.db.query("BEGIN TRANSACTION; LET $deleted = DELETE type::record($table,$id) WHERE version = $version AND execution_epoch = $epoch AND (incarnation ?? 0) = $incarnation AND state IN ['succeeded','failed','dead_letter','canceled'] AND finished_at <= $cutoff RETURN BEFORE; IF array::len($deleted) > 0 { DELETE type::table($staged_table) WHERE parent_id = $id; DELETE type::table($idem_table) WHERE job_id = $id; DELETE type::table('job_step') WHERE job_id = $id; DELETE type::record('job_step_scope', $id); }; RETURN IF array::len($deleted) > 0 { 'committed' } ELSE { 'stale' }; COMMIT TRANSACTION;")
                    .bind(("table",self.table.clone())).bind(("staged_table",format!("{}_execution_staged",self.table))).bind(("idem_table",self.idempotency_table())).bind(("id",row.job_id)).bind(("version",job.version)).bind(("epoch",job.execution_epoch)).bind(("incarnation",job.incarnation)).bind(("cutoff",cutoff))
                    .await.map_err(|e|Self::port_err("atomic retention prune",e))?;
                if Self::decision(response)? != CommitResult::Committed {
                    continue;
                }
                removed += 1;
            }
        }

        Ok(removed)
    }

    async fn prune_retained_before(
        &self,
        receipt_cutoff: DateTime<Utc>,
        cleanup_cutoff: DateTime<Utc>,
    ) -> Result<(usize, usize)> {
        self.ensure_execution_schema_initialized().await?;
        let deleted_receipts = self
            .delete_retained(&self.receipt_table(), receipt_cutoff)
            .await?;
        let deleted_cleanups = self
            .delete_retained(&self.cleanup_table(), cleanup_cutoff)
            .await?;
        Ok((deleted_receipts, deleted_cleanups))
    }

    async fn admit_inbound(
        &self,
        receipt: crate::domain::runtime::inbound_trigger::InboundTriggerReceipt,
        job: Job,
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        SurrealJobStore::admit_inbound_job(self, receipt, job).await
    }

    async fn step_generation(&self, job_id: &str) -> Result<u64> {
        self.ensure_step_tables().await?;
        self.record_query();
        let mut response = self
            .db
            .query("SELECT generation FROM ONLY type::record('job_step_scope', $id)")
            .bind(("id", job_id.to_string()))
            .await
            .map_err(|err| Self::port_err("step generation", err))?;
        let generation = response
            .take::<Option<StepScopeRow>>(0)
            .map_err(|err| Self::port_err("step generation", err))?;
        Ok(generation.map(|row| row.generation).unwrap_or(0))
    }

    async fn read_step(
        &self,
        grant: &ExecutionGrant,
        name: &str,
    ) -> Result<Option<crate::domain::runtime::step::StepRecord>> {
        self.ensure_step_tables().await?;
        let generation = self.step_generation(&grant.job_id).await?;
        let step_id =
            crate::domain::runtime::step::step_storage_id(&grant.job_id, generation, name);
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $job = SELECT * FROM ONLY type::record($table, $id); IF $job = NONE OR $job.lease_owner != $owner OR $job.execution_epoch != $epoch OR $job.version != $version OR $job.state NOT IN ['leased','running'] OR $job.lease_expires_at <= time::now() { THROW 'stale execution step'; }; SELECT * FROM job_step WHERE step_id = $step_id; COMMIT TRANSACTION;")
            .bind(("table", self.table.clone()))
            .bind(("id", grant.job_id.clone()))
            .bind(("owner", grant.owner.clone()))
            .bind(("epoch", grant.epoch))
            .bind(("version", grant.version))
            .bind(("step_id", step_id))
            .await
            .map_err(|err| Self::port_err("read step", err))?;
        take_step(response)
    }

    async fn commit_step(
        &self,
        grant: &ExecutionGrant,
        name: &str,
        result_json: String,
    ) -> Result<crate::domain::runtime::step::StepRecord> {
        if result_json.len() > crate::domain::runtime::step::MAX_STEP_RESULT_BYTES {
            return Err(Self::port_err("commit step", "step result exceeds 256 KiB"));
        }
        self.ensure_step_tables().await?;
        let generation = self.step_generation(&grant.job_id).await?;
        let step_id =
            crate::domain::runtime::step::step_storage_id(&grant.job_id, generation, name);
        let now = self.clock.now();
        let attempt = self
            .get(&grant.job_id)
            .await?
            .map(|job| job.attempts.saturating_add(1))
            .unwrap_or(0);
        let data = StepRow::from(crate::domain::runtime::step::StepRecord {
            job_id: grant.job_id.clone(),
            generation,
            name: name.to_string(),
            result_json,
            idempotency_key: crate::domain::runtime::step::step_provider_key(
                &grant.job_id,
                generation,
                name,
            ),
            completed_at: now,
            attempt,
            execution_epoch: grant.epoch,
        });
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $job = SELECT * FROM ONLY type::record($table, $id); IF $job = NONE OR $job.lease_owner != $owner OR $job.execution_epoch != $epoch OR $job.version != $version OR $job.state NOT IN ['leased','running'] OR $job.lease_expires_at <= time::now() { THROW 'stale execution step'; }; LET $scope = SELECT * FROM ONLY type::record('job_step_scope', $id); LET $generation = $scope.generation ?? 0; IF $generation != $expected { THROW 'stale step generation'; }; LET $existing = (SELECT * FROM job_step WHERE step_id = $step_id)[0]; IF $existing = NONE { CREATE job_step CONTENT $data; }; SELECT * FROM job_step WHERE step_id = $step_id; COMMIT TRANSACTION;")
            .bind(("table", self.table.clone()))
            .bind(("id", grant.job_id.clone()))
            .bind(("owner", grant.owner.clone()))
            .bind(("epoch", grant.epoch))
            .bind(("version", grant.version))
            .bind(("expected", generation))
            .bind(("step_id", step_id))
            .bind(("data", data))
            .await
            .map_err(|err| Self::port_err("commit step", err))?;
        take_step(response)?.ok_or_else(|| Self::port_err("commit step", "missing step row"))
    }

    async fn list_steps(
        &self,
        job_id: &str,
    ) -> Result<Vec<crate::domain::runtime::step::StepRecord>> {
        self.ensure_step_tables().await?;
        self.record_query();
        let mut response = self
            .db
            .query("SELECT * FROM job_step WHERE job_id = $id")
            .bind(("id", job_id.to_string()))
            .await
            .map_err(|err| Self::port_err("list steps", err))?;
        let rows: Vec<StepRow> = response
            .take(0)
            .map_err(|err| Self::port_err("list steps", err))?;
        let mut steps: Vec<_> = rows
            .into_iter()
            .map(crate::domain::runtime::step::StepRecord::from)
            .collect();
        steps.sort_by(|left, right| {
            (&left.generation, left.name.as_str()).cmp(&(&right.generation, right.name.as_str()))
        });
        Ok(steps)
    }

    async fn delete_steps(&self, job_id: &str) -> Result<()> {
        self.ensure_step_tables().await?;
        self.record_query();
        self.db
            .query("DELETE type::table('job_step') WHERE job_id = $id; DELETE type::record('job_step_scope', $id);")
            .bind(("id", job_id.to_string()))
            .await
            .map_err(|err| Self::port_err("delete steps", err))?
            .check()
            .map_err(|err| Self::port_err("delete steps", err))?;
        Ok(())
    }

    async fn replay_dead_letter(
        &self,
        job_id: &str,
        now: DateTime<Utc>,
        reset_steps: bool,
    ) -> Result<bool> {
        self.ensure_step_tables().await?;
        let Some(current) = self.get(job_id).await? else {
            return Ok(false);
        };
        if current.state != JobState::DeadLetter {
            return Ok(false);
        }
        if current.terminal_cycle == 0 {
            return Err(Self::port_err(
                "replay",
                "legacy terminal cycle requires reconciliation",
            ));
        }
        let expected_version = current.version;
        let mut job = current;
        job.state = JobState::Enqueued;
        job.attempts = 0;
        job.last_error = None;
        job.scheduled_at = now;
        job.lease_owner = None;
        job.lease_expires_at = None;
        job.heartbeat_at = None;
        job.finished_at = None;
        job.terminal_cycle = job
            .terminal_cycle
            .checked_add(1)
            .ok_or_else(|| Self::port_err("replay", "terminal cycle exhausted"))?;
        job.version = job
            .version
            .checked_add(1)
            .ok_or_else(|| Self::port_err("replay", "version exhausted"))?;
        let record: JobRecord = job.into();
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $current = SELECT * FROM ONLY type::record($table, $id); IF $current = NONE OR $current.state != 'dead_letter' OR ($current.version ?? 0) != $version OR ($current.terminal_cycle ?? 0) = 0 { RETURN 'stale'; }; UPDATE type::record($table, $id) CONTENT $data; IF $reset { DELETE type::table('job_step') WHERE job_id = $id; LET $scope = SELECT * FROM ONLY type::record('job_step_scope', $id); UPSERT type::record('job_step_scope', $id) SET generation = ($scope.generation ?? 0) + 1; }; RETURN 'committed'; COMMIT TRANSACTION;")
            .bind(("table", self.table.clone()))
            .bind(("id", job_id.to_string()))
            .bind(("version", expected_version))
            .bind(("data", record))
            .bind(("reset", reset_steps))
            .await
            .map_err(|err| Self::port_err("replay", err))?;
        if Self::decision(response)? != CommitResult::Committed {
            return Err(Self::port_err("replay", "stale dead-letter snapshot"));
        }
        Ok(true)
    }
}
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct ReceiptRecord {
    receipt_id: String,
    job_id: String,
    owner: String,
    epoch: u64,
    version: u64,
    digest: String,
    receipt_json: String,
    #[serde(default)]
    job_snapshot: Option<JobRecord>,
    #[serde(default)]
    effective_scheduled_at: Option<DateTime<Utc>>,
    delivered: bool,
    #[serde(default)]
    retained_at: Option<DateTime<Utc>>,
}
impl ReceiptRecord {
    fn from_receipt(key: &str, receipt: &ExecutionReceipt) -> Result<Self> {
        Ok(Self {
            receipt_id: key.into(),
            job_id: receipt.grant.job_id.clone(),
            owner: receipt.grant.owner.clone(),
            epoch: receipt.grant.epoch,
            version: receipt.grant.version,
            digest: receipt.digest.clone(),
            receipt_json: serde_json::to_string(receipt)
                .map_err(|e| SurrealJobStore::port_err("encode receipt", e))?,
            job_snapshot: Some(JobRecord::from(
                serde_json::from_str::<Job>(&receipt.job_json)
                    .map_err(|e| SurrealJobStore::port_err("receipt snapshot", e))?,
            )),
            effective_scheduled_at: None,
            delivered: false,
            retained_at: receipt.retained_at,
        })
    }
    fn decode(&self) -> Result<ExecutionReceipt> {
        let mut receipt: ExecutionReceipt = serde_json::from_str(&self.receipt_json)
            .map_err(|e| SurrealJobStore::port_err("receipt json", e))?;
        receipt.delivered = self.delivered;
        if let Some(snapshot) = &self.job_snapshot {
            let job: Job = snapshot.clone().try_into()?;
            receipt.job_json = serde_json::to_string(&job)
                .map_err(|e| SurrealJobStore::port_err("effective receipt snapshot", e))?;
        }
        if let Some(scheduled_at) = self.effective_scheduled_at {
            let mut job: Job = serde_json::from_str(&receipt.job_json)
                .map_err(|e| SurrealJobStore::port_err("receipt job", e))?;
            job.scheduled_at = scheduled_at;
            job.wakeup_pending = false;
            receipt.job_json = serde_json::to_string(&job)
                .map_err(|e| SurrealJobStore::port_err("receipt job", e))?;
            if let crate::domain::runtime::execution::JobLifecycleEvent::Deferred {
                scheduled_at: ref mut actual,
                ..
            } = receipt.lifecycle
            {
                *actual = scheduled_at;
            }
        }
        Ok(receipt)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct StepScopeRow {
    generation: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct StepRow {
    step_id: String,
    job_id: String,
    generation: u64,
    name: String,
    result_json: String,
    idempotency_key: String,
    completed_at: DateTime<Utc>,
    attempt: u32,
    execution_epoch: u64,
}

impl From<crate::domain::runtime::step::StepRecord> for StepRow {
    fn from(value: crate::domain::runtime::step::StepRecord) -> Self {
        let step_id = crate::domain::runtime::step::step_storage_id(
            &value.job_id,
            value.generation,
            &value.name,
        );
        Self {
            step_id,
            job_id: value.job_id,
            generation: value.generation,
            name: value.name,
            result_json: value.result_json,
            idempotency_key: value.idempotency_key,
            completed_at: value.completed_at,
            attempt: value.attempt,
            execution_epoch: value.execution_epoch,
        }
    }
}

impl From<StepRow> for crate::domain::runtime::step::StepRecord {
    fn from(value: StepRow) -> Self {
        Self {
            job_id: value.job_id,
            generation: value.generation,
            name: value.name,
            result_json: value.result_json,
            idempotency_key: value.idempotency_key,
            completed_at: value.completed_at,
            attempt: value.attempt,
            execution_epoch: value.execution_epoch,
        }
    }
}

fn take_step(
    response: surrealdb::IndexedResults,
) -> Result<Option<crate::domain::runtime::step::StepRecord>> {
    let mut response = response
        .check()
        .map_err(|err| SurrealJobStore::port_err("step", err))?;
    for index in (0..response.num_statements()).rev() {
        if let Ok(rows) = response.take::<Vec<StepRow>>(index) {
            return Ok(rows
                .into_iter()
                .next()
                .map(crate::domain::runtime::step::StepRecord::from));
        }
    }
    Ok(None)
}
#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct CleanupDbRecord {
    owner: String,
    epoch: u64,
    version: u64,
    evidence_json: Option<String>,
    #[serde(default)]
    return_observations: Vec<String>,
    acknowledged_at: Option<DateTime<Utc>>,
    #[serde(default)]
    retained_at: Option<DateTime<Utc>>,
}
impl CleanupDbRecord {
    fn from_cleanup(record: CleanupRecord) -> Result<Self> {
        Ok(Self {
            owner: record.grant.owner,
            epoch: record.grant.epoch,
            version: record.grant.version,
            evidence_json: None,
            return_observations: Vec::new(),
            acknowledged_at: None,
            retained_at: record.retained_at,
        })
    }
}
impl SurrealJobStore {
    async fn ensure_step_tables(&self) -> Result<()> {
        self.step_schema_init
            .get_or_try_init(|| async {
                self.record_query();
                self.db
                    .query(
                        "DEFINE TABLE IF NOT EXISTS job_step SCHEMALESS; \
                         DEFINE TABLE IF NOT EXISTS job_step_scope SCHEMALESS;",
                    )
                    .await
                    .map_err(|e| Self::port_err("step schema", e))?
                    .check()
                    .map_err(|e| Self::port_err("step schema", e))?;
                Ok(())
            })
            .await
            .copied()
    }

    fn idempotency_table(&self) -> String {
        format!("{}_idempotency", self.table)
    }

    /// Ensures execution tables, indexes, incarnation migration, and legacy
    /// identity reconciliation have succeeded at least once for this store
    /// lifecycle.
    ///
    /// Initialization state is shared across cloned store handles and isolated
    /// per store instance (and therefore per independent database, namespace,
    /// and custom table). Concurrent callers coalesce onto one in-flight
    /// attempt; failed or cancelled attempts leave the store uninitialized so
    /// subsequent callers can retry.
    pub async fn ensure_execution_schema_initialized(&self) -> Result<()> {
        self.schema_init
            .get_or_try_init(|| async { self.run_initialize_execution_schema().await })
            .await
            .copied()
    }

    /// Explicitly runs execution schema definition, index creation, incarnation
    /// migration, and legacy identity reconciliation, then records this store
    /// lifecycle as initialized on success.
    pub async fn initialize_execution_schema(&self) -> Result<()> {
        self.run_initialize_execution_schema().await?;
        let _ = self.schema_init.set(());
        Ok(())
    }

    async fn run_initialize_execution_schema(&self) -> Result<()> {
        let table = self.table.clone();
        let receipt_table = self.receipt_table();
        let cleanup_table = self.cleanup_table();
        let idempotency_table = self.idempotency_table();
        let generation_table = format!("{table}_execution_generation");
        let staged_table = format!("{table}_execution_staged");
        let names = [
            table.clone(),
            receipt_table.clone(),
            cleanup_table,
            idempotency_table,
            generation_table.clone(),
            staged_table.clone(),
            "job_attempt".into(),
            "outbox_event".into(),
            "job_continuation".into(),
            "durable_wait".into(),
            "durable_signal".into(),
            "job_step".into(),
            "job_step_scope".into(),
            "inbound_trigger".into(),
        ];
        let mut sql = String::new();
        for name in &names {
            if !Self::is_valid_identifier(name) {
                return Err(Self::port_err("schema", "invalid native table identifier"));
            }
            sql.push_str(&format!("DEFINE TABLE IF NOT EXISTS {name} SCHEMALESS; "));
        }
        sql.push_str(&format!(
            "DEFINE INDEX IF NOT EXISTS idx_{table}_state_lease_expires ON TABLE {table} COLUMNS state, lease_expires_at; \
             DEFINE INDEX IF NOT EXISTS idx_{table}_queue_state_sched ON TABLE {table} COLUMNS queue, state, scheduled_at; \
             DEFINE INDEX IF NOT EXISTS idx_{table}_idempotency_key ON TABLE {table} COLUMNS idempotency_key; \
             DEFINE INDEX IF NOT EXISTS idx_{receipt_table}_delivered ON TABLE {receipt_table} COLUMNS delivered; \
             DEFINE INDEX IF NOT EXISTS idx_{staged_table}_parent_epoch ON TABLE {staged_table} COLUMNS parent_id, epoch; "
        ));
        self.schema_init_runs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.record_query();
        self.db
            .query(sql)
            .await
            .map_err(|e| Self::port_err("native schema", e))?
            .check()
            .map_err(|e| Self::port_err("native schema", e))?;
        let _ = self.step_schema_init.set(());
        // Upgrade pre-incarnation rows atomically, including never-leased jobs.
        // Retained generation counters and old receipts are never deleted or reused.
        self.record_query();
        self.db.query("BEGIN TRANSACTION; LET $legacy = SELECT * FROM type::table($table) WHERE (incarnation ?? 0) = 0; FOR $job IN $legacy { LET $generation = UPSERT type::record($generation_table,$job.job_id) SET epoch = math::max([epoch ?? 0,$job.execution_epoch ?? 0]) + 1 RETURN AFTER; UPDATE type::record($table,$job.job_id) SET incarnation = $generation[0].epoch, wakeup_pending = false WHERE (incarnation ?? 0) = 0; }; COMMIT TRANSACTION;")
            .bind(("table", table))
            .bind(("generation_table", generation_table))
            .await.map_err(|e|Self::port_err("native incarnation migration",e))?.check().map_err(|e|Self::port_err("native incarnation migration",e))?;
        self.reconcile_legacy_identity().await?;
        Ok(())
    }

    /// Quiescent upgrade for pre-incarnation Surreal rows.
    ///
    /// Epoch-zero leases are re-enqueued and are not trusted. A missing terminal
    /// cycle becomes 1 only when no execution receipt exists. Waits and
    /// continuations bind to that single job row. Signals stay unbound.
    /// Conflicting history is an error and is not rewritten.
    pub async fn reconcile_legacy_identity(&self) -> Result<()> {
        let sql = r#"
BEGIN TRANSACTION;
LET $bad = SELECT job_id FROM type::table($table) WHERE (terminal_cycle ?? 0) = 0 AND job_id IN (SELECT VALUE job_id FROM type::table($receipt) WHERE job_id != NONE);
IF array::len($bad) > 0 { THROW 'legacy job has execution receipts but terminal cycle 0; refusing to invent a cycle'; };
UPDATE type::table($table) SET state = 'enqueued', lease_owner = NONE, lease_expires_at = NONE, heartbeat_at = NONE WHERE (execution_epoch ?? 0) = 0 AND state IN ['leased', 'running'];
UPDATE type::table($table) SET terminal_cycle = 1 WHERE (terminal_cycle ?? 0) = 0;
LET $waits = SELECT * FROM durable_wait WHERE (incarnation ?? 0) = 0;
FOR $wait IN $waits {
    LET $job = SELECT * FROM ONLY type::record($table, $wait.job_id);
    IF $job = NONE OR ($job.incarnation ?? 0) = 0 { THROW 'legacy wait has no reconcilable job: ' + $wait.wait_id; };
    LET $foreign = SELECT job_id FROM type::table($receipt) WHERE job_id = $wait.job_id AND (job_snapshot.incarnation ?? 0) != 0 AND (job_snapshot.incarnation ?? 0) != $job.incarnation;
    IF array::len($foreign) > 0 { THROW 'legacy wait conflicts with another incarnation receipt: ' + $wait.wait_id; };
    UPDATE type::record('durable_wait', $wait.wait_id) SET incarnation = $job.incarnation WHERE (incarnation ?? 0) = 0;
};
LET $edges = SELECT * FROM job_continuation WHERE (parent_incarnation ?? 0) = 0 OR (parent_terminal_cycle ?? 0) = 0 OR parent_version_floor = NONE;
FOR $edge IN $edges {
    LET $job = SELECT * FROM ONLY type::record($table, $edge.parent_job_id);
    IF $job = NONE OR ($job.incarnation ?? 0) = 0 OR ($job.terminal_cycle ?? 0) = 0 { THROW 'legacy continuation has no reconcilable parent: ' + $edge.continuation_id; };
    IF ($edge.parent_incarnation ?? 0) != 0 AND $edge.parent_incarnation != $job.incarnation { THROW 'legacy continuation incarnation disagrees with parent: ' + $edge.continuation_id; };
    IF ($edge.parent_terminal_cycle ?? 0) != 0 AND $edge.parent_terminal_cycle != $job.terminal_cycle { THROW 'legacy continuation cycle disagrees with parent: ' + $edge.continuation_id; };
    UPDATE type::record('job_continuation', $edge.continuation_id) MERGE { parent_incarnation: $job.incarnation, parent_terminal_cycle: $job.terminal_cycle, parent_version_floor: $edge.parent_version_floor ?? $job.version };
};
COMMIT TRANSACTION;
"#;
        self.record_query();
        let mut response = self
            .db
            .query(sql)
            .bind(("table", self.table.clone()))
            .bind(("receipt", self.receipt_table()))
            .await
            .map_err(|e| Self::port_err("legacy identity reconcile", e))?;
        let errors = response.take_errors();
        if !errors.is_empty() {
            return Err(Self::port_err(
                "legacy identity reconcile",
                format!("{errors:?}"),
            ));
        }
        response
            .check()
            .map_err(|e| Self::port_err("legacy identity reconcile", e))?;
        Ok(())
    }
    async fn commit_once(
        &self,
        snapshot: &Job,
        outcome: JobExecutionOutcome,
        recovery: bool,
    ) -> Result<CommitResult> {
        let Some(grant) = ExecutionGrant::from_job(snapshot) else {
            return Ok(CommitResult::Stale);
        };
        // A local snapshot is only a grant carrier, not a publication specification.
        // The transaction revalidates this canonical base's version/epoch and owner.
        // Keep the receipt-first transaction even when the base is gone/stale so
        // genuine duplicate delivery remains idempotent after deletion or replay.
        let current = self.get(&grant.job_id).await?;
        let canonical_base_valid = current.as_ref().is_some_and(|job| grant.matches(job));
        let base = current
            .as_ref()
            .filter(|_| canonical_base_valid)
            .unwrap_or(snapshot);
        let p = publication(
            base,
            outcome.clone(),
            self.clock.now(),
            self.backoff_seed.load(std::sync::atomic::Ordering::Relaxed),
        );
        let key = format!("{}:execution:{}", snapshot.id, grant.epoch);
        let receipt = ReceiptRecord::from_receipt(&key, &p.receipt)?;
        self.record_query();
        let response = self
            .db
            .query(execution_transactions::COMMIT_EXECUTION)
            .bind(("table", self.table.clone()))
            .bind(("receipt_table", self.receipt_table()))
            .bind(("key", key))
            .bind(("job_id", grant.job_id))
            .bind(("owner", grant.owner))
            .bind(("epoch", grant.epoch))
            .bind(("version", grant.version))
            .bind(("recovery", recovery))
            .bind(("canonical_base_valid", canonical_base_valid))
            .bind((
                "deferred",
                matches!(outcome, JobExecutionOutcome::Deferred { .. }),
            ))
            .bind((
                "generation_table",
                format!("{}_execution_generation", self.table),
            ))
            .bind(("staged_table", format!("{}_execution_staged", self.table)))
            .bind(("digest", outcome_digest(&outcome)))
            .bind(("job_data", JobRecord::from(p.job)))
            .bind(("attempt_data", JobAttemptRecord::from(p.attempt)))
            .bind(("outbox_data", OutboxRecord::from(p.outbox)))
            .bind(("receipt_data", receipt))
            .await
            .map_err(|e| Self::port_err("atomic execution commit", e))?;
        Self::decision(response)
    }
    async fn commit_native(
        &self,
        snapshot: &Job,
        outcome: JobExecutionOutcome,
        recovery: bool,
    ) -> Result<CommitResult> {
        // Retry only explicit native transaction conflicts, with the identical outcome digest.
        // Transport/unknown errors are returned; an explicit replay remains idempotent.
        for retry in 0..4 {
            let result = self.commit_once(snapshot, outcome.clone(), recovery).await;
            if let Err(error) = &result {
                let message = error.to_string().to_lowercase();
                if retry < 3
                    && (message.contains("transaction can be retried")
                        || message.contains("read or write conflict")
                        || message.contains("transaction conflict"))
                {
                    continue;
                }
            }
            return result;
        }
        unreachable!()
    }
    fn receipt_table(&self) -> String {
        format!("{}_execution_receipt", self.table)
    }
    async fn delete_retained(&self, table: &str, cutoff: DateTime<Utc>) -> Result<usize> {
        self.record_query();
        let mut response = self
            .db
            .query("LET $rows = DELETE type::table($table) WHERE retained_at != NONE AND retained_at <= $cutoff RETURN BEFORE; RETURN array::len($rows);")
            .bind(("table", table.to_string()))
            .bind(("cutoff", cutoff))
            .await
            .map_err(|e| Self::port_err("prune retained rows", e))?
            .check()
            .map_err(|e| Self::port_err("prune retained rows", e))?;
        let mut count = 0usize;
        for index in 0..response.num_statements() {
            if let Ok(Some(value)) = response.take::<Option<i64>>(index) {
                count = usize::try_from(value).unwrap_or(0);
            }
        }
        Ok(count)
    }
    fn cleanup_table(&self) -> String {
        format!("{}_execution_cleanup", self.table)
    }
    fn decision(response: surrealdb::IndexedResults) -> Result<CommitResult> {
        let mut response = response;
        let errors = response.take_errors();
        if !errors.is_empty() {
            return Err(Self::port_err(
                "execution transaction",
                format!("{errors:?}"),
            ));
        }
        for index in 0..response.num_statements() {
            if let Ok(Some(decision)) = response.take::<Option<String>>(index) {
                return Ok(match decision.as_str() {
                    "committed" => CommitResult::Committed,
                    "same" => CommitResult::AlreadyCommittedSameDigest,
                    "conflict" => CommitResult::Conflict,
                    "stale" => CommitResult::Stale,
                    _ => continue,
                });
            }
        }
        Err(Self::port_err("execution transaction", "missing decision"))
    }
    pub async fn pending_lifecycle(&self) -> Result<Vec<(String, ExecutionReceipt)>> {
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table) WHERE delivered = false")
            .bind(("table", self.receipt_table()))
            .await
            .map_err(|e| Self::port_err("pending lifecycle", e))?
            .check()
            .map_err(|e| Self::port_err("pending lifecycle", e))?;
        let records: Vec<ReceiptRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode lifecycle", e))?;
        records
            .into_iter()
            .map(|r| {
                let receipt = r.decode()?;
                Ok((r.receipt_id, receipt))
            })
            .collect()
    }
    pub async fn mark_lifecycle_delivered(&self, key: &str, digest: &str) -> Result<()> {
        self.ensure_execution_schema_initialized().await?;
        self.record_query();
        self.db
            .query("UPDATE type::record($table, $id) SET delivered = true WHERE digest = $digest")
            .bind(("table", self.receipt_table()))
            .bind(("id", key.to_string()))
            .bind(("digest", digest.to_string()))
            .await
            .map_err(|e| Self::port_err("lifecycle delivered", e))?
            .check()
            .map_err(|e| Self::port_err("lifecycle delivered", e))?;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
struct StagedRecord {
    parent_id: String,
    epoch: u64,
    version: u64,
    kind: String,
    canonical_id: String,
    child_data: Option<JobRecord>,
    continuation_data: Option<ContinuationRow>,
    event_data: Option<OutboxRecord>,
}
impl SurrealJobStore {
    async fn stage(
        &self,
        grant: &ExecutionGrant,
        canonical_id: String,
        kind: &str,
        child_data: Option<JobRecord>,
        continuation_data: Option<ContinuationRow>,
        event_data: Option<OutboxRecord>,
    ) -> Result<()> {
        let staged_table = format!("{}_execution_staged", self.table);
        let data = StagedRecord {
            parent_id: grant.job_id.clone(),
            epoch: grant.epoch,
            version: grant.version,
            kind: kind.into(),
            canonical_id: canonical_id.clone(),
            child_data,
            continuation_data,
            event_data,
        };
        self.record_query();
        let response = self.db.query("BEGIN TRANSACTION; LET $job = SELECT * FROM ONLY type::record($table, $id); LET $pending = SELECT count() AS n FROM type::table($staged_table) WHERE parent_id = $id AND epoch = $epoch GROUP ALL; LET $valid = $job != NONE AND $job.lease_owner = $owner AND $job.execution_epoch = $epoch AND $job.version = $version AND $job.state IN ['leased','running'] AND $job.lease_expires_at > time::now() AND ($pending[0].n ?? 0) < 128 AND ($data.kind != 'continuation' OR ($data.continuation_data.parent_incarnation = $job.incarnation AND $data.continuation_data.parent_version_floor = $job.version AND $job.terminal_cycle > 0 AND $data.continuation_data.parent_terminal_cycle = $job.terminal_cycle)); IF $valid { CREATE type::record($staged_table, $key) CONTENT $data; }; RETURN IF $valid { 'committed' } ELSE { 'stale' }; COMMIT TRANSACTION;")
            .bind(("table", self.table.clone())).bind(("staged_table", staged_table)).bind(("id", grant.job_id.clone()))
            .bind(("owner", grant.owner.clone())).bind(("epoch", grant.epoch)).bind(("version", grant.version))
            .bind(("key", format!("{}:{}:{}", grant.job_id, grant.epoch, canonical_id))).bind(("data", data))
            .await.map_err(|e| Self::port_err("atomic stage", e))?;
        if Self::decision(response)? != CommitResult::Committed {
            return Err(Self::port_err(
                "atomic stage",
                "stale grant or staging limit",
            ));
        }
        Ok(())
    }

    pub async fn admit_inbound_job(
        &self,
        receipt: crate::domain::runtime::inbound_trigger::InboundTriggerReceipt,
        mut job: Job,
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundDisposition};
        use crate::infrastructure::runtime::surreal_inbound_trigger_store::receipt_record_id;

        job.normalize_new()?;
        self.ensure_execution_schema_initialized().await?;

        let offered_id = job.id.clone();
        let receipt_id = receipt_record_id(&receipt.idempotency_key);
        let record: JobRecord = job.clone().into();
        #[derive(Clone, Debug, Serialize, SurrealValue)]
        struct AdmitReceipt {
            idempotency_key: String,
            protocol: String,
            job_id: String,
            job_type: String,
            accepted_at: DateTime<Utc>,
        }
        let body = AdmitReceipt {
            idempotency_key: receipt.idempotency_key.clone(),
            protocol: receipt.protocol.clone(),
            job_id: receipt.job_id.clone(),
            job_type: receipt.job_type.clone(),
            accepted_at: receipt.accepted_at,
        };
        let sql = "BEGIN TRANSACTION; \
            LET $existing = SELECT * FROM ONLY type::record($receipt_table, $receipt_id); \
            IF $existing = NONE { \
                CREATE type::record($receipt_table, $receipt_id) CONTENT $receipt; \
                LET $generation = UPSERT type::record($generation_table,$id) SET epoch = (epoch ?? 0) + 1 RETURN AFTER; \
                CREATE type::record($table, $id) CONTENT $data; \
                UPDATE type::record($table,$id) SET incarnation = $generation[0].epoch, terminal_cycle = 1, wakeup_pending = false; \
            }; \
            COMMIT TRANSACTION;";
        for attempt in 0..8 {
            self.record_query();
            let written = self
                .db
                .query(sql)
                .bind(("receipt_table", "inbound_trigger".to_string()))
                .bind(("receipt_id", receipt_id.clone()))
                .bind(("receipt", body.clone()))
                .bind((
                    "generation_table",
                    format!("{}_execution_generation", self.table),
                ))
                .bind(("table", self.table.clone()))
                .bind(("id", record.job_id.clone()))
                .bind(("data", record.clone()))
                .await;
            match written {
                Err(err) if Self::already_exists_message(&err) => break,
                Err(err) if Self::is_retryable_tx_conflict(&err.to_string()) && attempt < 7 => {
                    continue;
                }
                Err(err) => return Err(Self::port_err("admit inbound", err)),
                Ok(response) => match Self::collect_response_errors(response) {
                    None => break,
                    Some(err) if Self::already_exists_message(&err) => break,
                    Some(err) if Self::is_retryable_tx_conflict(&err) && attempt < 7 => {
                        continue;
                    }
                    Some(err) => return Err(Self::port_err("admit inbound", err)),
                },
            }
        }

        let stored = self.read_inbound_receipt(&receipt_id).await?;
        let Some(stored) = stored else {
            if self.get(&offered_id).await?.is_some() {
                return Err(StasisError::JobConflict(format!(
                    "job already exists: '{offered_id}'"
                )));
            }
            return Err(Self::port_err(
                "admit inbound",
                "receipt was not readable after commit",
            ));
        };
        if self.get(&stored.job_id).await?.is_none() {
            let mut repair = job;
            repair.id = stored.job_id.clone();
            repair.idempotency_key = stored.idempotency_key.clone();
            if let Err(err) = self.insert(repair).await
                && self.get(&stored.job_id).await?.is_none()
            {
                return Err(err);
            }
            return Ok(InboundAccept {
                disposition: InboundDisposition::Accepted,
                job_id: stored.job_id,
            });
        }
        let disposition = if stored.job_id == offered_id {
            InboundDisposition::Accepted
        } else {
            InboundDisposition::Duplicate
        };
        Ok(InboundAccept {
            disposition,
            job_id: stored.job_id,
        })
    }

    pub async fn submit_job_atomic(
        &self,
        submission: crate::domain::runtime::job::JobSubmission,
    ) -> Result<String> {
        use crate::domain::runtime::job::{check_submission_equivalence, validate_job_id};
        use crate::infrastructure::runtime::surreal_inbound_trigger_store::receipt_record_id;

        validate_job_id(&submission.job.id)?;
        let record = Self::new_job_record(submission.job.clone())?;
        self.ensure_execution_schema_initialized().await?;

        let idem_record_id = receipt_record_id(&submission.job.idempotency_key);
        let idem_table = self.idempotency_table();
        let generation_table = format!("{}_execution_generation", self.table);

        #[derive(Clone, Debug, Serialize, SurrealValue)]
        struct IdempotencyClaim {
            idempotency_key: String,
            job_id: String,
        }

        for attempt in 0..8 {
            let claim = IdempotencyClaim {
                idempotency_key: submission.job.idempotency_key.clone(),
                job_id: submission.job.id.clone(),
            };
            self.record_query();
            let result = if submission.explicit_idempotency_key {
                let sql = format!(
                    "BEGIN TRANSACTION; \
                     LET $legacy = SELECT * FROM type::table($table) WHERE idempotency_key = $idem_key LIMIT 1; \
                     IF array::len($legacy) > 0 {{ THROW 'idempotency key already exists'; }}; \
                     CREATE type::record($idem_table, $idem_record_id) CONTENT $claim; \
                     {INSERT_JOB} \
                     COMMIT TRANSACTION;"
                );
                self.db
                    .query(sql)
                    .bind(("table", self.table.clone()))
                    .bind(("generation_table", generation_table.clone()))
                    .bind(("idem_table", idem_table.clone()))
                    .bind(("idem_record_id", idem_record_id.clone()))
                    .bind(("idem_key", submission.job.idempotency_key.clone()))
                    .bind(("claim", claim))
                    .bind(("id", record.job_id.clone()))
                    .bind(("data", record.clone()))
                    .await
            } else {
                let sql = format!("BEGIN TRANSACTION; {INSERT_JOB} COMMIT TRANSACTION;");
                self.db
                    .query(sql)
                    .bind(("table", self.table.clone()))
                    .bind(("generation_table", generation_table.clone()))
                    .bind(("id", record.job_id.clone()))
                    .bind(("data", record.clone()))
                    .await
            };

            let tx_error = match result {
                Ok(response) => match Self::collect_response_errors(response) {
                    None => return Ok(submission.job.id),
                    Some(err) => err,
                },
                Err(err) => err.to_string(),
            };

            let lower = tx_error.to_ascii_lowercase();
            let retryable = lower.contains("transaction can be retried")
                || lower.contains("read or write conflict")
                || lower.contains("transaction conflict");
            let collision = Self::already_exists_message(&tx_error)
                || lower.contains("idempotency key already exists");

            if retryable && attempt < 7 {
                continue;
            }
            if !collision {
                return Err(Self::port_err("submit job", tx_error));
            }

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
                    return Ok(existing_id.id);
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
                    return Ok(existing.id);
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
                    return Ok(existing.id);
                }
                (None, None) => {
                    // A concurrent delete may have removed the job row after our transaction
                    // collided, or an orphaned claim remained. Reap orphan claim if absent.
                    if submission.explicit_idempotency_key {
                        self.record_query();
                        let _ = self
                            .db
                            .query("DELETE type::record($idem_table, $idem_record_id);")
                            .bind(("idem_table", idem_table.clone()))
                            .bind(("idem_record_id", idem_record_id.clone()))
                            .await;
                    }
                    if attempt < 7 {
                        continue;
                    }
                    return Err(Self::port_err("submit job", tx_error));
                }
            }
        }

        Err(Self::port_err(
            "submit job",
            "atomic submission exhausted transaction conflict retries",
        ))
    }

    async fn cancel_execution_internal(
        &self,
        job_id: &str,
        fence: Option<(&str, Option<u32>, Option<u64>)>,
        condition: Option<(u64, &[JobState])>,
    ) -> Result<CancelOutcome> {
        self.ensure_execution_schema_initialized().await?;
        for _ in 0..6 {
            let Some(current) = self.get(job_id).await? else {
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
            let (job, event, receipt) = cancellation(&current, self.clock.now());
            let key = event.event_id.clone();
            let cleanup = ExecutionGrant::from_job(&current).map(|grant| CleanupRecord {
                grant,
                evidence_json: None,
                return_observations: Vec::new(),
                acknowledged_at: None,
                retained_at: Some(self.clock.now()),
            });
            let cleanup = cleanup.map(CleanupDbRecord::from_cleanup).transpose()?;
            self.record_query();
            let result = self
                .db
                .query(execution_transactions::CANCEL_EXECUTION)
                .bind(("table", self.table.clone()))
                .bind(("receipt_table", self.receipt_table()))
                .bind(("cleanup_table", self.cleanup_table()))
                .bind(("staged_table", format!("{}_execution_staged", self.table)))
                .bind(("job_id", job_id.to_string()))
                .bind(("epoch", current.execution_epoch))
                .bind(("version", current.version))
                .bind(("expected_state", JobRecord::from(current.clone()).state))
                .bind((
                    "cleanup_key",
                    format!("{}:execution:{}", job_id, current.execution_epoch),
                ))
                .bind(("cleanup_data", cleanup))
                .bind(("key", key.clone()))
                .bind(("job_data", JobRecord::from(job.clone())))
                .bind(("outbox_data", OutboxRecord::from(event)))
                .bind(("receipt_data", ReceiptRecord::from_receipt(&key, &receipt)?))
                .bind(("attempt_data", None::<JobAttemptRecord>))
                .await
                .map_err(|e| Self::port_err("atomic cancellation", e))?;
            match Self::decision(result) {
                Ok(CommitResult::Committed) => return Ok(CancelOutcome::Committed(Box::new(job))),
                Ok(_) => {}
                Err(error) => {
                    let message = error.to_string().to_lowercase();
                    if condition.is_none()
                        || !(message.contains("transaction can be retried")
                            || message.contains("read or write conflict")
                            || message.contains("transaction conflict"))
                    {
                        return Err(error);
                    }
                }
            }
            // Stale CAS: re-read on next iteration to detect replacement incarnation,
            // contract mismatch, terminal completion, or retry against concurrent lease.
        }
        let Some(current) = self.get(job_id).await? else {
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
        Err(Self::port_err(
            "atomic cancellation",
            "exhausted concurrent modification retries",
        ))
    }

    fn collect_response_errors(mut response: surrealdb::IndexedResults) -> Option<String> {
        let errors = response.take_errors();
        if errors.is_empty() {
            return None;
        }
        Some(
            errors
                .into_iter()
                .map(|(idx, err)| format!("[{idx}] {err}"))
                .collect::<Vec<_>>()
                .join("; "),
        )
    }

    fn already_exists_message(err: &impl std::fmt::Display) -> bool {
        let message = err.to_string().to_ascii_lowercase();
        message.contains("already") && message.contains("exist")
    }

    async fn read_inbound_receipt(
        &self,
        id: &str,
    ) -> Result<Option<crate::domain::runtime::inbound_trigger::InboundTriggerReceipt>> {
        let mut response = match self
            .db
            .query("SELECT * FROM type::record($table, $id)")
            .bind(("table", "inbound_trigger".to_string()))
            .bind(("id", id.to_string()))
            .await
        {
            Ok(response) => response,
            Err(err) if err.to_string().contains("does not exist") => return Ok(None),
            Err(err) => return Err(Self::port_err("read inbound receipt", err)),
        };
        #[derive(Deserialize, SurrealValue)]
        struct Row {
            idempotency_key: String,
            protocol: String,
            job_id: String,
            job_type: String,
            accepted_at: DateTime<Utc>,
        }
        let rows: Vec<Row> = match response.take(0) {
            Ok(rows) => rows,
            Err(err) if err.to_string().contains("does not exist") => return Ok(None),
            Err(err) => return Err(Self::port_err("decode inbound receipt", err)),
        };
        Ok(rows.into_iter().next().map(|row| {
            crate::domain::runtime::inbound_trigger::InboundTriggerReceipt {
                idempotency_key: row.idempotency_key,
                protocol: row.protocol,
                job_id: row.job_id,
                job_type: row.job_type,
                accepted_at: row.accepted_at,
            }
        }))
    }
}
