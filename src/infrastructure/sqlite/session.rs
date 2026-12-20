use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::infrastructure::runtime::instance_seq::InstanceSeq;
use crate::infrastructure::runtime::system_clock::SystemClock;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior};

use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::Job;
use crate::domain::runtime::outbox::OutboxEvent;

use super::codec::{encode_time, sql_err};
use super::executor::{
    SIMULATED_ERROR_BEFORE_COMMIT, SIMULATED_LOST_ACK, SIMULATED_ROLLBACK, SIMULATED_TIMEOUT,
    SqlExecutor, SqlFault, SqlFaultHook, SqlRow, SqlValue, simulated_sql_error,
};
use super::row_engine::SqlIo;
use super::runtime_import;
use super::schema::MIGRATIONS;

/// Shared native SQLite connection.
///
/// Stores clone this handle. One mutex serializes statements on the connection.
/// Lease and claim updates still use `BEGIN IMMEDIATE` so a second process opening
/// the same file cannot observe a torn compare-and-swap.
#[derive(Clone)]
pub struct SqliteSession {
    conn: Arc<Mutex<Connection>>,
    /// Filesystem path, or a `file:…?mode=memory&cache=shared` URI.
    ///
    /// `:memory:` is rewritten to a named shared-cache URI so
    /// `locus-sqlite-adapter` can open a second connection to the same
    /// database. The adapter owns that connection; it cannot take this one.
    path: String,
    /// Simulation hook. `None` on every session the runtime opens itself.
    faults: Option<Arc<dyn SqlFaultHook>>,
    /// When set, `SQLITE_BUSY` is returned immediately as `sqlite busy`
    /// instead of sleeping in `busy_timeout`. Production leaves this false.
    busy_error: Arc<AtomicBool>,
}

fn process_memory_names() -> &'static InstanceSeq {
    // Shared-cache URIs must stay unique in the process. A second `:memory:`
    // open that reused id 1 would alias the first database. Inject a private
    // [`InstanceSeq`] through [`SqliteSession::open_with_names`] when a run
    // must not observe another run's counter.
    static NAMES: InstanceSeq = InstanceSeq::new(1);
    &NAMES
}

fn memory_uri(names: &InstanceSeq) -> String {
    let id = names.next();
    format!("file:stasis-mem-{id}?mode=memory&cache=shared")
}

fn open_path(requested: &str, names: &InstanceSeq) -> String {
    if requested == ":memory:" {
        memory_uri(names)
    } else {
        requested.to_string()
    }
}

fn is_memory_path(path: &str) -> bool {
    path == ":memory:" || path.contains("mode=memory")
}

impl SqliteSession {
    pub fn open(path: &str) -> Result<Self> {
        Self::open_with_names(path, process_memory_names())
    }

    /// `names` allocates the shared-cache URI when `path` is `:memory:`.
    pub fn open_with_names(path: &str, names: &InstanceSeq) -> Result<Self> {
        let path = open_path(path, names);
        let memory = is_memory_path(&path);
        if !memory
            && let Some(parent) = Path::new(&path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|err| sql_err("create sqlite directory", err))?;
        }

        let conn = Connection::open(&path).map_err(|err| sql_err("open sqlite", err))?;

        conn.busy_timeout(Duration::from_secs(5))
            .map_err(|err| sql_err("set sqlite busy timeout", err))?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")
            .map_err(|err| sql_err("enable sqlite foreign keys", err))?;
        if !memory {
            conn.execute_batch("PRAGMA journal_mode = WAL;")
                .map_err(|err| sql_err("enable sqlite wal", err))?;
        }

        let session = Self {
            conn: Arc::new(Mutex::new(conn)),
            path,
            faults: None,
            busy_error: Arc::new(AtomicBool::new(false)),
        };
        session.migrate()?;
        Ok(session)
    }

    pub fn migrate(&self) -> Result<()> {
        self.with_tx(|tx| {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS stasis_schema_migration (
                    version INTEGER PRIMARY KEY,
                    applied_at INTEGER NOT NULL
                );",
            )
            .map_err(|err| sql_err("create schema migration table", err))?;

            let current: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(version), 0) FROM stasis_schema_migration",
                    [],
                    |row| row.get(0),
                )
                .map_err(|err| sql_err("read schema version", err))?;

            for (version, sql) in MIGRATIONS {
                if *version <= current {
                    continue;
                }
                tx.execute_batch(sql).map_err(|err| {
                    sql_err(format!("apply sqlite migration {version}").as_str(), err)
                })?;
                if *version == 3 {
                    let mut io = TxIo { tx };
                    runtime_import::import_legacy_sources(&mut io)?;
                }
                if *version == 7 {
                    let mut io = TxIo { tx };
                    super::row_engine::backfill_job_idempotency_keys(&mut io)?;
                }
                tx.execute(
                    "INSERT INTO stasis_schema_migration (version, applied_at) VALUES (?1, ?2)",
                    rusqlite::params![version, encode_time(SystemClock.now())],
                )
                .map_err(|err| sql_err("record schema migration", err))?;
            }
            Ok(())
        })
    }

    pub fn execute(&self, sql: &str, params: impl rusqlite::Params) -> Result<usize> {
        let conn = self.lock()?;
        conn.execute(sql, params)
            .map_err(|err| self.fail("sqlite execute", err))
    }

    pub fn query_map<T, P, F>(&self, sql: &str, params: P, mut map: F) -> Result<Vec<T>>
    where
        P: rusqlite::Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let conn = self.lock()?;
        let mut stmt = conn
            .prepare(sql)
            .map_err(|err| self.fail("sqlite prepare", err))?;
        let rows = stmt
            .query_map(params, |row| map(row))
            .map_err(|err| self.fail("sqlite query", err))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|err| self.fail("sqlite read row", err))?);
        }
        Ok(out)
    }

    pub fn query_opt<T, P, F>(&self, sql: &str, params: P, map: F) -> Result<Option<T>>
    where
        P: rusqlite::Params,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let conn = self.lock()?;
        conn.query_row(sql, params, map)
            .optional()
            .map_err(|err| self.fail("sqlite query", err))
    }

    /// Install a simulation hook. Production callers leave this unset.
    pub fn with_fault_hook(mut self, hook: Arc<dyn SqlFaultHook>) -> Self {
        self.faults = Some(hook);
        self
    }

    /// `busy_timeout(0)` and map `SQLITE_BUSY` to [`StasisError`] text `sqlite busy`.
    ///
    /// A sim that shares one file across connections uses this so a lock conflict
    /// is an error the scheduler can record. The default session still waits five
    /// seconds, which is the production timeout.
    pub fn surface_busy(&self) -> Result<()> {
        self.busy_error.store(true, Ordering::SeqCst);
        let conn = self.lock()?;
        conn.busy_timeout(Duration::ZERO)
            .map_err(|err| self.fail("set sqlite busy timeout", err))?;
        Ok(())
    }

    fn fail(&self, prefix: &str, err: rusqlite::Error) -> StasisError {
        if self.busy_error.load(Ordering::SeqCst) && is_busy(&err) {
            return StasisError::PortFailure(format!("{prefix}: sqlite busy"));
        }
        sql_err(prefix, err)
    }

    pub fn with_tx<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let fault = self
            .faults
            .as_ref()
            .map(|hook| hook.next_fault())
            .unwrap_or_default();
        self.with_tx_fault(fault, f)
    }

    fn with_tx_fault<T>(
        &self,
        fault: SqlFault,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        match fault {
            SqlFault::None | SqlFault::Latency { .. } => self.with_tx_raw(f),
            SqlFault::Timeout { .. } => Err(simulated_sql_error(SIMULATED_TIMEOUT)),
            SqlFault::LostAck => {
                let _committed = self.with_tx_raw(f)?;
                Err(simulated_sql_error(SIMULATED_LOST_ACK))
            }
            SqlFault::ErrorBeforeCommit => {
                let mut business_error = None;
                let rolled: Result<()> = self.with_tx_raw(|tx| match f(tx) {
                    Ok(_value) => Err(simulated_sql_error(SIMULATED_ROLLBACK)),
                    Err(err) => {
                        business_error = Some(err);
                        Err(simulated_sql_error("aborted"))
                    }
                });
                let _ = rolled;
                if let Some(err) = business_error {
                    return Err(err);
                }
                Err(simulated_sql_error(SIMULATED_ERROR_BEFORE_COMMIT))
            }
        }
    }

    fn with_tx_raw<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.lock()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|err| self.fail("begin sqlite transaction", err))?;
        let value = f(&tx)?;
        tx.commit()
            .map_err(|err| self.fail("commit sqlite transaction", err))?;
        Ok(value)
    }

    /// Path passed to SQLite. In-memory sessions use a shared-cache URI.
    pub fn path(&self) -> &str {
        &self.path
    }

    pub(super) fn shares_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.conn, &other.conn)
    }

    /// Driver-free view of this connection for stores that also run on Durable Objects.
    pub fn executor(&self) -> Arc<dyn SqlExecutor> {
        Arc::new(super::rusqlite_executor::RusqliteExecutor::from_shared(
            self.conn.clone(),
        ))
    }

    /// Write `job` and `outbox` in the same transaction as `body`.
    ///
    /// `body` is the embedder's business write. An error from either side rolls
    /// the job, the outbox row, and those business rows back together.
    pub fn enqueue_with<T>(
        &self,
        job: Job,
        outbox: Option<OutboxEvent>,
        body: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        self.with_tx(|tx| {
            let value = body(tx)?;
            enqueue_on(tx, job, outbox)?;
            Ok(value)
        })
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| sql_err("sqlite connection", "lock poisoned"))
    }
}

/// Insert `job` and an optional outbox row on a transaction the caller already
/// opened. The schema must be this runtime's. Commit and rollback stay with
/// the caller, so their business rows and the enqueue share one outcome.
///
/// SurrealDB's Rust client does not hand back a transaction object a second
/// function can join, so this entry point is SQLite only.
pub fn enqueue_on(
    tx: &Transaction<'_>,
    job: Job,
    outbox: Option<OutboxEvent>,
) -> Result<()> {
    let mut io = TxIo { tx };
    super::row_engine::enqueue_in(&mut io, job, outbox)
}

/// Open an immediate transaction on `conn`, enqueue, and commit.
///
/// Use [`enqueue_on`] when the caller already holds the transaction.
pub fn enqueue_on_connection(
    conn: &mut Connection,
    job: Job,
    outbox: Option<OutboxEvent>,
) -> Result<()> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|err| sql_err("begin sqlite transaction", err))?;
    enqueue_on(&tx, job, outbox)?;
    tx.commit()
        .map_err(|err| sql_err("commit sqlite transaction", err))?;
    Ok(())
}

/// Statement IO on an open rusqlite transaction. `Transaction` is not `Sync`,
/// so this is not a [`super::executor::SqlExecutor`].
pub(crate) struct TxIo<'a, 'conn> {
    pub tx: &'a Transaction<'conn>,
}

impl SqlIo for TxIo<'_, '_> {
    fn exec(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        let bound = bind(params);
        let refs: Vec<&dyn rusqlite::types::ToSql> =
            bound.iter().map(|value| value.as_ref()).collect();
        let changed = self
            .tx
            .execute(sql, rusqlite::params_from_iter(refs))
            .map_err(|err| sql_err("sqlite execute", err))?;
        Ok(u64::try_from(changed).unwrap_or(0))
    }

    fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        let mut statement = self
            .tx
            .prepare(sql)
            .map_err(|err| sql_err("sqlite prepare", err))?;
        let bound = bind(params);
        let refs: Vec<&dyn rusqlite::types::ToSql> =
            bound.iter().map(|value| value.as_ref()).collect();
        let mut rows = statement
            .query(rusqlite::params_from_iter(refs))
            .map_err(|err| sql_err("sqlite query", err))?;
        let mut out = Vec::new();
        loop {
            match rows.next() {
                Ok(Some(row)) => out.push(read_row(row)?),
                Ok(None) => break,
                Err(err) => return Err(sql_err("sqlite read row", err)),
            }
        }
        Ok(out)
    }
}

fn is_busy(err: &rusqlite::Error) -> bool {
    match err {
        rusqlite::Error::SqliteFailure(code, _) => {
            code.code == rusqlite::ErrorCode::DatabaseBusy
                || code.code == rusqlite::ErrorCode::DatabaseLocked
        }
        other => {
            let text = other.to_string();
            text.contains("database is locked") || text.contains("SQLITE_BUSY")
        }
    }
}

fn bind(params: &[SqlValue]) -> Vec<Box<dyn rusqlite::types::ToSql>> {
    params
        .iter()
        .map(|value| -> Box<dyn rusqlite::types::ToSql> {
            match value {
                SqlValue::Null => Box::new(rusqlite::types::Null),
                SqlValue::Integer(value) => Box::new(*value),
                SqlValue::Text(value) => Box::new(value.clone()),
            }
        })
        .collect()
}

fn read_row(row: &rusqlite::Row<'_>) -> Result<SqlRow> {
    use rusqlite::types::ValueRef;
    let count = row.as_ref().column_count();
    let mut values = Vec::with_capacity(count);
    for index in 0..count {
        let value = row
            .get_ref(index)
            .map_err(|err| sql_err("sqlite column", err))?;
        values.push(match value {
            ValueRef::Null => SqlValue::Null,
            ValueRef::Integer(value) => SqlValue::Integer(value),
            ValueRef::Real(value) => SqlValue::Text(value.to_string()),
            ValueRef::Text(bytes) | ValueRef::Blob(bytes) => {
                SqlValue::Text(String::from_utf8_lossy(bytes).into_owned())
            }
        });
    }
    Ok(SqlRow { values })
}
