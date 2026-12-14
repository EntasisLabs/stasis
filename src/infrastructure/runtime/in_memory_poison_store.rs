use std::collections::VecDeque;
use std::sync::Mutex;

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::poison::{POISON_RETENTION_CAP, PoisonRecord};
use crate::ports::outbound::runtime::poison_store::PoisonRecordStore;

#[derive(Default)]
pub struct InMemoryPoisonStore {
    records: Mutex<VecDeque<PoisonRecord>>,
}

impl InMemoryPoisonStore {
    pub fn new() -> Self {
        Self::default()
    }
}

crate::async_store! {
impl PoisonRecordStore for InMemoryPoisonStore {
    async fn insert(&self, record: PoisonRecord) -> Result<()> {
        let mut records = self
            .records
            .lock()
            .map_err(|_| StasisError::PortFailure("poison store lock poisoned".into()))?;
        records.push_front(record);
        while records.len() > POISON_RETENTION_CAP {
            records.pop_back();
        }
        Ok(())
    }

    async fn list_recent(&self, limit: u32) -> Result<Vec<PoisonRecord>> {
        let records = self
            .records
            .lock()
            .map_err(|_| StasisError::PortFailure("poison store lock poisoned".into()))?;
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        Ok(records.iter().take(limit).cloned().collect())
    }
}
}
