//! Persisted SurrealDB id counter. A fresh runtime on the same datastore must
//! not start again at `job-1`.
//!
//! Ids are reserved in a batch. The compare-and-set runs while this client
//! holds its allocation lock, so that query is not in flight beside another
//! task's job transaction on the same connection.
use std::sync::Arc;

use surrealdb::Surreal;
use surrealdb::engine::any::Any;

use crate::domain::errors::{Result, StasisError};
use crate::infrastructure::runtime::id_suffix::trailing_counter;
use crate::ports::outbound::runtime::id_generator::{AllocFuture, IdGenerator};

const BATCH: i64 = 64;

struct Reservation {
    next: i64,
    end: i64,
}

pub struct SurrealIds {
    db: Surreal<Any>,
    reserved: tokio::sync::Mutex<Option<Reservation>>,
}

impl SurrealIds {
    pub fn new(db: Surreal<Any>) -> Self {
        Self {
            db,
            reserved: tokio::sync::Mutex::new(None),
        }
    }
}

impl IdGenerator for SurrealIds {
    fn next_id(&self, prefix: &str) -> String {
        self.try_next_id(prefix)
            .expect("surreal ids are allocated asynchronously")
    }

    fn try_next_id(&self, prefix: &str) -> Result<String> {
        Err(StasisError::PortFailure(format!(
            "surreal id generator cannot allocate {prefix} synchronously; call allocate"
        )))
    }

    fn allocate<'a>(&'a self, prefix: &'a str) -> AllocFuture<'a> {
        let prefix = prefix.to_string();
        Box::pin(async move {
            let mut reserved = self.reserved.lock().await;
            let slot = match reserved.as_ref() {
                Some(slot) if slot.next <= slot.end => slot.next,
                _ => {
                    let slot = reserve(&self.db).await?;
                    let issued = slot.next;
                    *reserved = Some(Reservation {
                        next: issued.saturating_add(1),
                        end: slot.end,
                    });
                    return Ok(format!("{prefix}-{issued}"));
                }
            };
            reserved.as_mut().expect("reservation").next = slot.saturating_add(1);
            Ok(format!("{prefix}-{slot}"))
        })
    }
}

async fn reserve(db: &Surreal<Any>) -> Result<Reservation> {
    for _ in 0..32 {
        let current = read_next(db).await?;
        let floor = if current.is_none() {
            id_floor(db).await
        } else {
            0
        };
        let start = current.unwrap_or(0).max(floor).saturating_add(1);
        let end = start.saturating_add(BATCH - 1);
        if claim(db, current, end).await? {
            return Ok(Reservation { next: start, end });
        }
    }
    Err(StasisError::PortFailure(
        "surreal id allocation failed to claim a sequence".into(),
    ))
}

async fn id_floor(db: &Surreal<Any>) -> i64 {
    let mut floor = 0i64;
    for sql in [
        "SELECT VALUE job_id FROM job",
        "SELECT VALUE continuation_id FROM job_continuation",
        "SELECT VALUE child_job_id FROM job_continuation",
    ] {
        let Ok(mut response) = db.query(sql).await else {
            continue;
        };
        let Ok(ids) = response.take::<Vec<String>>(0) else {
            continue;
        };
        for id in ids {
            if let Some(suffix) = trailing_counter(&id) {
                floor = floor.max(i64::try_from(suffix).unwrap_or(i64::MAX));
            }
        }
    }
    floor
}

async fn read_next(db: &Surreal<Any>) -> Result<Option<i64>> {
    let mut response = match db
        .query("SELECT VALUE next FROM ONLY type::record('stasis_id_alloc', 'sequence')")
        .await
    {
        Ok(response) => response,
        Err(_) => return Ok(None),
    };
    match response.take::<Option<i64>>(0) {
        Ok(value) => Ok(value),
        Err(_) => Ok(None),
    }
}

async fn claim(db: &Surreal<Any>, current: Option<i64>, issued: i64) -> Result<bool> {
    match current {
        None => {
            let response = db
                .query("CREATE type::record('stasis_id_alloc', 'sequence') SET next = $next")
                .bind(("next", issued))
                .await
                .map_err(|err| {
                    StasisError::PortFailure(format!("surreal id sequence create: {err}"))
                })?;
            match response.check() {
                Ok(_) => Ok(true),
                Err(err) if lost_claim(&err) => Ok(false),
                Err(err) => Err(StasisError::PortFailure(format!(
                    "surreal id sequence create: {err}"
                ))),
            }
        }
        Some(current) => {
            let response = db
                .query(
                    "UPDATE type::record('stasis_id_alloc', 'sequence') SET next = $next WHERE next = $current RETURN AFTER",
                )
                .bind(("next", issued))
                .bind(("current", current))
                .await
                .map_err(|err| {
                    StasisError::PortFailure(format!("surreal id sequence update: {err}"))
                })?;
            let mut response = match response.check() {
                Ok(response) => response,
                Err(err) if lost_claim(&err) => return Ok(false),
                Err(err) => {
                    return Err(StasisError::PortFailure(format!(
                        "surreal id sequence update: {err}"
                    )));
                }
            };
            let updated = response.take::<Vec<SequenceRow>>(0).map_err(|err| {
                StasisError::PortFailure(format!("surreal id sequence decode: {err}"))
            })?;
            Ok(!updated.is_empty())
        }
    }
}

fn lost_claim(err: &impl std::fmt::Display) -> bool {
    let text = err.to_string().to_ascii_lowercase();
    text.contains("already") || text.contains("exist") || text.contains("failed transaction")
}

#[derive(Debug, serde::Deserialize, surrealdb_types::SurrealValue)]
struct SequenceRow {
    next: i64,
}

/// Keep the concrete generator constructible from the factory without exporting
/// the allocation loop.
pub fn arc(db: Surreal<Any>) -> Arc<dyn IdGenerator> {
    Arc::new(SurrealIds::new(db))
}
