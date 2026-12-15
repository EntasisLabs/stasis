use chrono::{DateTime, Utc};

use crate::domain::runtime::provenance::{ProvenanceRef, SttpProvenanceAdapter};

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OutboxPublishPolicy {
    pub max_attempts: u32,
    pub base_delay_seconds: i64,
    pub max_delay_seconds: i64,
}

impl Default for OutboxPublishPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 8,
            base_delay_seconds: 2,
            max_delay_seconds: 300,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum RuntimeEventType {
    JobSucceeded,
    JobRetryScheduled,
    JobDeadLettered,
    JobPublished,
    JobCanceled,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RuntimeEvent {
    pub event_type: RuntimeEventType,
    pub job_id: String,
    pub thread_id: Option<String>,
    pub correlation_id: String,
    pub causation_id: String,
    pub trace_id: String,
    pub input_provenance: Option<ProvenanceRef>,
    pub output_provenance: Option<ProvenanceRef>,
    pub execution_id: Option<String>,
    pub input_memory_query_id: Option<String>,
    pub input_memory_query_fingerprint: Option<String>,
    pub output_memory_node_id: Option<String>,
    pub retrieval_path: Option<String>,
    pub occurred_at: DateTime<Utc>,
    pub message: Option<String>,
}

impl RuntimeEvent {
    pub fn sttp_input_node_id(&self) -> String {
        SttpProvenanceAdapter::to_compat_string(self.input_provenance.as_ref())
    }

    pub fn sttp_output_node_id(&self) -> Option<String> {
        SttpProvenanceAdapter::from_optional(self.output_provenance.as_ref())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum OutboxStatus {
    Pending,
    Published,
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OutboxEvent {
    pub event_id: String,
    pub status: OutboxStatus,
    pub publish_attempts: u32,
    pub published_at: Option<DateTime<Utc>>,
    pub next_attempt_at: Option<DateTime<Utc>>,
    pub last_publish_error: Option<String>,
    /// Publisher that holds the soft lease. Empty when the row is free.
    #[serde(default)]
    pub claimed_by: Option<String>,
    /// When the soft lease stops blocking another publisher.
    #[serde(default)]
    pub claim_expires_at: Option<DateTime<Utc>>,
    /// Fence for settlement. A publisher may mark the row only while this
    /// still matches the token it received from [`crate::ports::outbound::runtime::outbox_store::OutboxStore::claim_pending`].
    #[serde(default)]
    pub claim_token: u64,
    pub event: RuntimeEvent,
}

/// One pending row held by a publisher until [`OutboxEvent::claim_token`] is settled.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxClaim {
    pub event: OutboxEvent,
    pub claim_token: u64,
}

/// A pending row another publisher may take. A live lease blocks the claim.
pub fn outbox_claim_open(event: &OutboxEvent, now: DateTime<Utc>) -> bool {
    if event.status != OutboxStatus::Pending {
        return false;
    }
    if event.next_attempt_at.is_some_and(|next| next > now) {
        return false;
    }
    match (event.claimed_by.as_ref(), event.claim_expires_at) {
        (Some(_), Some(expiry)) if expiry > now => false,
        _ => true,
    }
}
