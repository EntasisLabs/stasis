use chrono::{DateTime, Utc};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb_types::SurrealValue;

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::poison::{POISON_RETENTION_CAP, PoisonRecord};
use crate::ports::outbound::runtime::poison_store::PoisonRecordStore;

#[derive(Clone, serde::Serialize, serde::Deserialize, SurrealValue)]
struct PoisonRow {
    poison_id: String,
    source: String,
    endpoint: String,
    reason: String,
    idempotency_key: Option<String>,
    message_id: Option<String>,
    body_sha256: String,
    body_preview: String,
    recorded_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct SurrealPoisonStore {
    db: Surreal<Any>,
}

impl SurrealPoisonStore {
    pub fn new(db: Surreal<Any>) -> Self {
        Self { db }
    }

    fn port(prefix: &str, err: impl std::fmt::Display) -> StasisError {
        StasisError::PortFailure(format!("{prefix}: {err}"))
    }
}

crate::async_store! {
impl PoisonRecordStore for SurrealPoisonStore {
    async fn insert(&self, record: PoisonRecord) -> Result<()> {
        let row = PoisonRow {
            poison_id: record.id.clone(),
            source: record.source,
            endpoint: record.endpoint,
            reason: record.reason,
            idempotency_key: record.idempotency_key,
            message_id: record.message_id,
            body_sha256: record.body_sha256,
            body_preview: record.body_preview,
            recorded_at: record.recorded_at,
        };
        self.db
            .query("DEFINE TABLE IF NOT EXISTS poison_record SCHEMALESS; CREATE type::record('poison_record', $id) CONTENT $data")
            .bind(("id", record.id))
            .bind(("data", row))
            .await
            .map_err(|err| Self::port("insert poison", err))?
            .check()
            .map_err(|err| Self::port("insert poison", err))?;
        let mut listed = self.list_recent(u32::try_from(POISON_RETENTION_CAP).unwrap_or(u32::MAX) + 50).await?;
        if listed.len() > POISON_RETENTION_CAP {
            listed.sort_by(|left, right| right.recorded_at.cmp(&left.recorded_at).then_with(|| right.id.cmp(&left.id)));
            for stale in listed.into_iter().skip(POISON_RETENTION_CAP) {
                self.db
                    .query("DELETE type::record('poison_record', $id)")
                    .bind(("id", stale.id))
                    .await
                    .map_err(|err| Self::port("prune poison", err))?;
            }
        }
        Ok(())
    }

    async fn list_recent(&self, limit: u32) -> Result<Vec<PoisonRecord>> {
        let mut response = self
            .db
            .query("SELECT * FROM poison_record")
            .await
            .map_err(|err| Self::port("list poison", err))?;
        let rows: Vec<PoisonRow> = match response.take(0) {
            Ok(rows) => rows,
            Err(err) if err.to_string().contains("does not exist") => return Ok(Vec::new()),
            Err(err) => return Err(Self::port("decode poison", err)),
        };
        let mut records: Vec<PoisonRecord> = rows
            .into_iter()
            .map(|row| PoisonRecord {
                id: row.poison_id,
                source: row.source,
                endpoint: row.endpoint,
                reason: row.reason,
                idempotency_key: row.idempotency_key,
                message_id: row.message_id,
                body_sha256: row.body_sha256,
                body_preview: row.body_preview,
                recorded_at: row.recorded_at,
            })
            .collect();
        records.sort_by(|left, right| {
            right
                .recorded_at
                .cmp(&left.recorded_at)
                .then_with(|| right.id.cmp(&left.id))
        });
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        records.truncate(limit);
        Ok(records)
    }
}
}
