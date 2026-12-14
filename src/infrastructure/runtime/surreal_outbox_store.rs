use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use surrealdb::{Surreal, engine::any::Any};
use surrealdb_types::SurrealValue;

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::outbox::{
    OutboxClaim, OutboxEvent, OutboxStatus, RuntimeEvent, RuntimeEventType, outbox_claim_open,
};
use crate::domain::runtime::provenance::{ProvenanceRef, SttpProvenanceAdapter};
use crate::ports::outbound::runtime::outbox_store::OutboxStore;

#[derive(Clone)]
pub struct SurrealOutboxStore {
    db: Surreal<Any>,
    table: String,
}

impl SurrealOutboxStore {
    pub fn new(db: Surreal<Any>) -> Self {
        Self {
            db,
            table: "outbox_event".to_string(),
        }
    }

    fn port_err(prefix: &str, err: impl std::fmt::Display) -> StasisError {
        StasisError::PortFailure(format!("{prefix}: {err}"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, SurrealValue)]
pub(crate) struct OutboxRecord {
    event_id: String,
    status: String,
    publish_attempts: u32,
    published_at: Option<DateTime<Utc>>,
    next_attempt_at: Option<DateTime<Utc>>,
    last_publish_error: Option<String>,
    event_type: String,
    job_id: String,
    thread_id: Option<String>,
    correlation_id: String,
    causation_id: String,
    trace_id: String,
    sttp_input_node_id: String,
    sttp_output_node_id: Option<String>,
    #[serde(default)]
    input_provenance_json: Option<String>,
    #[serde(default)]
    output_provenance_json: Option<String>,
    execution_id: Option<String>,
    input_memory_query_id: Option<String>,
    input_memory_query_fingerprint: Option<String>,
    output_memory_node_id: Option<String>,
    retrieval_path: Option<String>,
    occurred_at: DateTime<Utc>,
    message: Option<String>,
    #[serde(default)]
    claimed_by: Option<String>,
    #[serde(default)]
    claim_expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    claim_token: u64,
}

impl From<OutboxEvent> for OutboxRecord {
    fn from(value: OutboxEvent) -> Self {
        let sttp_input_node_id =
            SttpProvenanceAdapter::to_compat_string(value.event.input_provenance.as_ref());
        let sttp_output_node_id =
            SttpProvenanceAdapter::from_optional(value.event.output_provenance.as_ref());
        let input_provenance_json = value
            .event
            .input_provenance
            .as_ref()
            .and_then(|provenance| serde_json::to_string(provenance).ok());
        let output_provenance_json = value
            .event
            .output_provenance
            .as_ref()
            .and_then(|provenance| serde_json::to_string(provenance).ok());
        Self {
            event_id: value.event_id,
            status: match value.status {
                OutboxStatus::Pending => "pending".to_string(),
                OutboxStatus::Published => "published".to_string(),
                OutboxStatus::Failed => "failed".to_string(),
            },
            publish_attempts: value.publish_attempts,
            published_at: value.published_at,
            next_attempt_at: value.next_attempt_at,
            last_publish_error: value.last_publish_error,
            event_type: match value.event.event_type {
                RuntimeEventType::JobSucceeded => "job_succeeded".to_string(),
                RuntimeEventType::JobRetryScheduled => "job_retry_scheduled".to_string(),
                RuntimeEventType::JobDeadLettered => "job_dead_lettered".to_string(),
                RuntimeEventType::JobPublished => "job_published".to_string(),
                RuntimeEventType::JobCanceled => "job_canceled".to_string(),
            },
            job_id: value.event.job_id,
            thread_id: value.event.thread_id,
            correlation_id: value.event.correlation_id,
            causation_id: value.event.causation_id,
            trace_id: value.event.trace_id,
            sttp_input_node_id,
            sttp_output_node_id,
            input_provenance_json,
            output_provenance_json,
            execution_id: value.event.execution_id,
            input_memory_query_id: value.event.input_memory_query_id,
            input_memory_query_fingerprint: value.event.input_memory_query_fingerprint,
            output_memory_node_id: value.event.output_memory_node_id,
            retrieval_path: value.event.retrieval_path,
            occurred_at: value.event.occurred_at,
            message: value.event.message,
            claimed_by: value.claimed_by,
            claim_expires_at: value.claim_expires_at,
            claim_token: value.claim_token,
        }
    }
}

impl TryFrom<OutboxRecord> for OutboxEvent {
    type Error = StasisError;

    fn try_from(value: OutboxRecord) -> std::result::Result<Self, Self::Error> {
        let status = match value.status.as_str() {
            "pending" => OutboxStatus::Pending,
            "published" => OutboxStatus::Published,
            "failed" => OutboxStatus::Failed,
            other => {
                return Err(StasisError::PortFailure(format!(
                    "invalid outbox status: {other}"
                )));
            }
        };

        let event_type = match value.event_type.as_str() {
            "job_succeeded" => RuntimeEventType::JobSucceeded,
            "job_retry_scheduled" => RuntimeEventType::JobRetryScheduled,
            "job_dead_lettered" => RuntimeEventType::JobDeadLettered,
            "job_published" => RuntimeEventType::JobPublished,
            "job_canceled" => RuntimeEventType::JobCanceled,
            other => {
                return Err(StasisError::PortFailure(format!(
                    "invalid runtime event type: {other}"
                )));
            }
        };

        Ok(Self {
            event_id: value.event_id,
            status,
            publish_attempts: value.publish_attempts,
            published_at: value.published_at,
            next_attempt_at: value.next_attempt_at,
            last_publish_error: value.last_publish_error,
            claimed_by: value.claimed_by,
            claim_expires_at: value.claim_expires_at,
            claim_token: value.claim_token,
            event: RuntimeEvent {
                event_type,
                job_id: value.job_id,
                thread_id: value.thread_id,
                correlation_id: value.correlation_id,
                causation_id: value.causation_id,
                trace_id: value.trace_id,
                input_provenance: value
                    .input_provenance_json
                    .as_deref()
                    .and_then(|json| serde_json::from_str::<ProvenanceRef>(json).ok())
                    .or_else(|| {
                        SttpProvenanceAdapter::from_compat_string(&value.sttp_input_node_id)
                    }),
                output_provenance: value
                    .output_provenance_json
                    .as_deref()
                    .and_then(|json| serde_json::from_str::<ProvenanceRef>(json).ok())
                    .or_else(|| {
                        value
                            .sttp_output_node_id
                            .as_deref()
                            .and_then(SttpProvenanceAdapter::from_compat_string)
                    }),
                execution_id: value.execution_id,
                input_memory_query_id: value.input_memory_query_id,
                input_memory_query_fingerprint: value.input_memory_query_fingerprint,
                output_memory_node_id: value.output_memory_node_id,
                retrieval_path: value.retrieval_path,
                occurred_at: value.occurred_at,
                message: value.message,
            },
        })
    }
}

crate::async_store! {
impl OutboxStore for SurrealOutboxStore {
    async fn insert(&self, event: OutboxEvent) -> Result<()> {
        self.save(event).await
    }

    async fn save(&self, event: OutboxEvent) -> Result<()> {
        let record: OutboxRecord = event.into();
        self.db
            .query("UPSERT type::record($table, $id) CONTENT $data")
            .bind(("table", self.table.clone()))
            .bind(("id", record.event_id.clone()))
            .bind(("data", record))
            .await
            .map_err(|e| Self::port_err("save outbox event", e))?;

        Ok(())
    }

    async fn get(&self, event_id: &str) -> Result<Option<OutboxEvent>> {
        let mut response = self
            .db
            .query("SELECT * FROM type::record($table, $id)")
            .bind(("table", self.table.clone()))
            .bind(("id", event_id.to_string()))
            .await
            .map_err(|e| Self::port_err("load outbox event", e))?;

        let row: Option<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox event", e))?;

        row.map(OutboxEvent::try_from).transpose()
    }

    async fn list_pending(&self, limit: usize) -> Result<Vec<OutboxEvent>> {
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table)")
            .bind(("table", self.table.clone()))
            .await
            .map_err(|e| Self::port_err("list outbox events", e))?;

        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox events", e))?;

        let mut events: Vec<OutboxEvent> = rows
            .into_iter()
            .filter_map(|row| OutboxEvent::try_from(row).ok())
            .filter(|evt| evt.status == OutboxStatus::Pending)
            .collect();

        events.sort_by_key(|evt| evt.next_attempt_at.unwrap_or(evt.event.occurred_at));
        events.truncate(limit);
        Ok(events)
    }

    async fn claim_pending(
        &self,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        limit: usize,
    ) -> Result<Vec<OutboxClaim>> {
        let pending = self.list_pending(limit).await?;
        let expiry = now + Duration::seconds(lease_seconds.max(0));
        let mut claims = Vec::new();
        for event in pending {
            if !outbox_claim_open(&event, now) {
                continue;
            }
            let seen = event.claim_token;
            let next = seen.saturating_add(1);
            let mut response = self
                .db
                .query("UPDATE type::record($table, $id) SET claimed_by = $worker, claim_expires_at = $expiry, claim_token = $next WHERE status = 'pending' AND (claim_token ?? 0) = $seen AND (claim_expires_at = NONE OR claim_expires_at <= $now OR claimed_by = NONE) RETURN AFTER")
                .bind(("table", self.table.clone()))
                .bind(("id", event.event_id.clone()))
                .bind(("worker", worker_id.to_string()))
                .bind(("expiry", expiry))
                .bind(("next", next))
                .bind(("seen", seen))
                .bind(("now", now))
                .await
                .map_err(|e| Self::port_err("claim outbox event", e))?;
            let rows: Vec<OutboxRecord> = response
                .take(0)
                .map_err(|e| Self::port_err("decode claimed outbox event", e))?;
            if let Some(row) = rows.into_iter().next() {
                let claimed = OutboxEvent::try_from(row)?;
                let token = claimed.claim_token;
                claims.push(OutboxClaim {
                    event: claimed,
                    claim_token: token,
                });
            }
        }
        Ok(claims)
    }

    async fn settle(&self, event: OutboxEvent, claim_token: u64) -> Result<bool> {
        let mut event = event;
        event.claim_token = claim_token;
        let record: OutboxRecord = event.into();
        let mut response = self
            .db
            .query("UPDATE type::record($table, $id) CONTENT $data WHERE (claim_token ?? 0) = $fence RETURN AFTER")
            .bind(("table", self.table.clone()))
            .bind(("id", record.event_id.clone()))
            .bind(("data", record))
            .bind(("fence", claim_token))
            .await
            .map_err(|e| Self::port_err("settle outbox event", e))?;
        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode settled outbox event", e))?;
        Ok(!rows.is_empty())
    }

    async fn list_by_job_id(&self, job_id: &str) -> Result<Vec<OutboxEvent>> {
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table) WHERE job_id = $job_id")
            .bind(("table", self.table.clone()))
            .bind(("job_id", job_id.to_string()))
            .await
            .map_err(|e| Self::port_err("list outbox events by job", e))?;

        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox events by job", e))?;

        let mut events: Vec<OutboxEvent> = rows
            .into_iter()
            .filter_map(|row| OutboxEvent::try_from(row).ok())
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn list_by_thread_id(&self, thread_id: &str) -> Result<Vec<OutboxEvent>> {
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table) WHERE thread_id = $thread_id")
            .bind(("table", self.table.clone()))
            .bind(("thread_id", thread_id.to_string()))
            .await
            .map_err(|e| Self::port_err("list outbox events by thread id", e))?;

        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox events by thread id", e))?;

        let mut events: Vec<OutboxEvent> = rows
            .into_iter()
            .filter_map(|row| OutboxEvent::try_from(row).ok())
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn list_by_thread_prefix(&self, thread_prefix: &str) -> Result<Vec<OutboxEvent>> {
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table)")
            .bind(("table", self.table.clone()))
            .await
            .map_err(|e| Self::port_err("list outbox events by thread prefix", e))?;

        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox events by thread prefix", e))?;

        let mut events: Vec<OutboxEvent> = rows
            .into_iter()
            .filter_map(|row| OutboxEvent::try_from(row).ok())
            .filter(|evt| {
                evt.event
                    .thread_id
                    .as_deref()
                    .map(|thread_id| thread_id.starts_with(thread_prefix))
                    .unwrap_or(false)
            })
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn list_by_execution_id(&self, execution_id: &str) -> Result<Vec<OutboxEvent>> {
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table) WHERE execution_id = $execution_id")
            .bind(("table", self.table.clone()))
            .bind(("execution_id", execution_id.to_string()))
            .await
            .map_err(|e| Self::port_err("list outbox events by execution id", e))?;

        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox events by execution id", e))?;

        let mut events: Vec<OutboxEvent> = rows
            .into_iter()
            .filter_map(|row| OutboxEvent::try_from(row).ok())
            .collect();

        events.sort_by_key(|evt| evt.event.occurred_at);
        Ok(events)
    }

    async fn prune_non_pending_before(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        let mut response = self
            .db
            .query("SELECT * FROM type::table($table)")
            .bind(("table", self.table.clone()))
            .await
            .map_err(|e| Self::port_err("list outbox events for prune", e))?;

        let rows: Vec<OutboxRecord> = response
            .take(0)
            .map_err(|e| Self::port_err("decode outbox events for prune", e))?;

        let mut removed = 0usize;
        for row in rows {
            let is_pending = row.status == "pending";
            if !is_pending && row.occurred_at <= cutoff {
                self.db
                    .query("DELETE type::record($table, $id)")
                    .bind(("table", self.table.clone()))
                    .bind(("id", row.event_id))
                    .await
                    .map_err(|e| Self::port_err("delete pruned outbox event", e))?;
                removed += 1;
            }
        }

        Ok(removed)
    }
}
}
