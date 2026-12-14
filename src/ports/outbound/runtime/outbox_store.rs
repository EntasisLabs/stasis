use chrono::{DateTime, Utc};

use crate::domain::errors::Result;
use crate::domain::runtime::outbox::{OutboxClaim, OutboxEvent};
use crate::ports::outbound::runtime::store_bounds::StoreBound;

crate::async_store! {
pub trait OutboxStore: StoreBound {
    async fn insert(&self, event: OutboxEvent) -> Result<()>;
    async fn save(&self, event: OutboxEvent) -> Result<()>;
    async fn get(&self, event_id: &str) -> Result<Option<OutboxEvent>>;
    async fn list_pending(&self, limit: usize) -> Result<Vec<OutboxEvent>>;
    /// Take up to `limit` pending rows whose lease is free. Each returned
    /// claim carries the token [`Self::settle`] requires.
    async fn claim_pending(
        &self,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        limit: usize,
    ) -> Result<Vec<OutboxClaim>>;
    /// Write `event` only when `claim_token` is still the row's fence.
    /// A stale publisher gets `false` and the stored row is left alone.
    async fn settle(&self, event: OutboxEvent, claim_token: u64) -> Result<bool>;
    async fn list_by_job_id(&self, job_id: &str) -> Result<Vec<OutboxEvent>>;
    async fn list_by_thread_id(&self, thread_id: &str) -> Result<Vec<OutboxEvent>>;
    async fn list_by_thread_prefix(&self, thread_prefix: &str) -> Result<Vec<OutboxEvent>>;
    async fn list_by_execution_id(&self, execution_id: &str) -> Result<Vec<OutboxEvent>>;
    async fn prune_non_pending_before(&self, cutoff: DateTime<Utc>) -> Result<usize>;
}
}
