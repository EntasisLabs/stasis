use chrono::{DateTime, Utc};

use crate::domain::errors::Result;
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::ports::outbound::runtime::store_bounds::StoreBound;

crate::async_store! {
pub trait RecurringStore: StoreBound + std::any::Any {
    async fn insert(&self, definition: RecurringDefinition) -> Result<()>;
    /// Upsert configuration without rewinding an already-committed `last_run_at`.
    async fn save(&self, definition: RecurringDefinition) -> Result<()>;
    async fn lease_due(
        &self,
        now: DateTime<Utc>,
        scheduler_id: &str,
        lease_seconds: i64,
    ) -> Result<Vec<RecurringDefinition>>;
    /// Read candidate slots. A snapshot is not authority to enqueue; the commit
    /// must compare it with the current definition in the publication transaction.
    async fn list_due(&self, now: DateTime<Utc>) -> Result<Vec<RecurringDefinition>> {
        Ok(self.list().await?.into_iter().filter(|d| d.is_due(now)).collect())
    }
    async fn list(&self) -> Result<Vec<RecurringDefinition>>;
}
}
