//! Poison rows for both the native session and the Durable Object executor.
//!
//! `recorded_at` is read with `CAST(... AS TEXT)` so a nanosecond timestamp
//! survives JavaScript's number type.

use std::sync::Arc;

use crate::domain::errors::Result;
use crate::domain::runtime::poison::{POISON_RETENTION_CAP, PoisonRecord};
use crate::infrastructure::sqlite::codec::{decode_time, encode_time};
use crate::infrastructure::sqlite::executor::{SqlExecutor, SqlValue, transaction_result};
use crate::ports::outbound::runtime::poison_store::PoisonRecordStore;

const INSERT_SQL: &str = "\
INSERT INTO poison_record (
    poison_id, source, endpoint, reason, idempotency_key, message_id,
    body_sha256, body_preview, recorded_at
) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)";

const LIST_SQL: &str = "\
SELECT poison_id, source, endpoint, reason, idempotency_key, message_id,
       body_sha256, body_preview, CAST(recorded_at AS TEXT)
FROM poison_record
ORDER BY recorded_at DESC, poison_id DESC
LIMIT ?1";

const PRUNE_SQL: &str = "\
DELETE FROM poison_record
WHERE poison_id IN (
    SELECT poison_id FROM poison_record
    ORDER BY recorded_at DESC, poison_id DESC
    LIMIT 1000000 OFFSET ?1
)";

#[derive(Clone)]
pub struct SqlPoisonStore {
    executor: Arc<dyn SqlExecutor>,
}

impl SqlPoisonStore {
    pub fn new(executor: Arc<dyn SqlExecutor>) -> Self {
        Self { executor }
    }
}

fn map_record(row: &crate::infrastructure::sqlite::executor::SqlRow) -> Result<PoisonRecord> {
    Ok(PoisonRecord {
        id: row.text(0)?,
        source: row.text(1)?,
        endpoint: row.text(2)?,
        reason: row.text(3)?,
        idempotency_key: row.text_opt(4)?,
        message_id: row.text_opt(5)?,
        body_sha256: row.text(6)?,
        body_preview: row.text(7)?,
        recorded_at: decode_time(row.i64(8)?)?,
    })
}

crate::async_store! {
impl PoisonRecordStore for SqlPoisonStore {
    async fn insert(&self, record: PoisonRecord) -> Result<()> {
        let cap = i64::try_from(POISON_RETENTION_CAP).unwrap_or(i64::MAX);
        transaction_result(self.executor.as_ref(), &mut || {
            self.executor.execute(
                INSERT_SQL,
                &[
                    SqlValue::text(&record.id),
                    SqlValue::text(&record.source),
                    SqlValue::text(&record.endpoint),
                    SqlValue::text(&record.reason),
                    record.idempotency_key.clone().into(),
                    record.message_id.clone().into(),
                    SqlValue::text(&record.body_sha256),
                    SqlValue::text(&record.body_preview),
                    SqlValue::Integer(encode_time(record.recorded_at)),
                ],
            )?;
            self.executor
                .execute(PRUNE_SQL, &[SqlValue::Integer(cap)])?;
            Ok(())
        })
    }

    async fn list_recent(&self, limit: u32) -> Result<Vec<PoisonRecord>> {
        let rows = self.executor.query(
            LIST_SQL,
            &[SqlValue::Integer(i64::from(limit.max(1)))],
        )?;
        rows.iter().map(map_record).collect()
    }
}
}
