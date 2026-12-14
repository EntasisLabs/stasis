use crate::domain::errors::Result;
use crate::domain::runtime::poison::PoisonRecord;
use crate::ports::outbound::runtime::store_bounds::StoreBound;

crate::async_store! {
pub trait PoisonRecordStore: StoreBound {
    async fn insert(&self, record: PoisonRecord) -> Result<()>;
    async fn list_recent(&self, limit: u32) -> Result<Vec<PoisonRecord>>;
}
}
