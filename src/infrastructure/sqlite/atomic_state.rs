//! Durable row store. The reviewed memory transitions run synchronously inside one
//! SQL transaction against the rows that operation needs. Nothing is visible
//! before that transaction commits.
use super::executor::{SqlExecutor, transaction_result};
use super::row_engine::{self, ExecIo, Scope};
use crate::application::runtime::in_memory_runtime::{
    InMemoryJobStore, InMemoryRecurringStore, NativeState,
};
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::infrastructure::runtime::system_clock::SystemClock;
use crate::ports::outbound::runtime::clock::Clock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll, Waker};

pub(crate) mod map_entries {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::{collections::HashMap, hash::Hash};
    pub fn serialize<K: Serialize, V: Serialize, S: Serializer>(
        m: &HashMap<K, V>,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::Error;
        let mut entries = m
            .iter()
            .map(|(k, v)| Ok((serde_json::to_string(k).map_err(S::Error::custom)?, k, v)))
            .collect::<std::result::Result<Vec<_>, S::Error>>()?;
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries
            .into_iter()
            .map(|(_, k, v)| (k, v))
            .collect::<Vec<_>>()
            .serialize(s)
    }
    pub fn deserialize<
        'de,
        K: Deserialize<'de> + Eq + Hash,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    >(
        d: D,
    ) -> std::result::Result<HashMap<K, V>, D::Error> {
        Ok(Vec::<(K, V)>::deserialize(d)?.into_iter().collect())
    }
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Ledger {
    pub(crate) state: NativeState,
    pub(crate) recurring: HashMap<String, RecurringDefinition>,
    pub(crate) sequence: u64,
}

#[derive(Clone)]
pub(crate) enum Backend {
    Executor(Arc<dyn SqlExecutor>),
    #[cfg(feature = "sqlite")]
    Native(super::session::SqliteSession),
}

#[derive(Clone)]
pub(crate) struct AtomicState {
    backend: Backend,
    clock: Arc<dyn Clock>,
    backoff_seed: Arc<std::sync::atomic::AtomicU64>,
}

pub(crate) struct Views {
    pub jobs: InMemoryJobStore,
    pub recurring: InMemoryRecurringStore,
}

fn err(e: impl std::fmt::Display) -> StasisError {
    StasisError::PortFailure(format!("sqlite row store: {e}"))
}

/// Async reference store operations must be immediately ready. Never block an
/// executor or suspend a SQL transaction around arbitrary user/handler futures.
pub(crate) fn ready<T>(f: impl Future<Output = Result<T>>) -> Result<T> {
    let mut f = Box::pin(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(err("reference transition suspended; unsupported")),
    }
}

impl AtomicState {
    pub fn executor(executor: Arc<dyn SqlExecutor>) -> Self {
        Self {
            backend: Backend::Executor(executor),
            clock: Arc::new(SystemClock),
            backoff_seed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }
    #[cfg(feature = "sqlite")]
    pub fn native(session: super::session::SqliteSession) -> Self {
        Self {
            backend: Backend::Native(session),
            clock: Arc::new(SystemClock),
            backoff_seed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }
    pub fn set_backoff_seed(&self, seed: u64) {
        self.backoff_seed
            .store(seed, std::sync::atomic::Ordering::Relaxed);
    }
    #[cfg(feature = "sqlite")]
    pub fn session(&self) -> &super::session::SqliteSession {
        match &self.backend {
            Backend::Native(s) => s,
            _ => panic!("not a native session"),
        }
    }

    fn apply<T>(
        &self,
        io: &mut dyn row_engine::SqlIo,
        scope: &Scope,
        operation: impl FnOnce(&Views) -> Result<T>,
    ) -> Result<T> {
        let loaded = row_engine::load(io, scope)?;
        let jobs = InMemoryJobStore {
            state: Arc::new(RwLock::new(loaded.state)),
            inbound: Default::default(),
            clock: self.clock.clone(),
            backoff_seed: self.backoff_seed.clone(),
        };
        let recurring = InMemoryRecurringStore {
            defs: Arc::new(RwLock::new(loaded.recurring)),
        };
        let views = Views {
            jobs: jobs.clone(),
            recurring: recurring.clone(),
        };
        let result = operation(&views)?;
        let state = jobs.state.read().map_err(err)?.clone();
        let recurring = recurring.defs.read().map_err(err)?.clone();
        row_engine::flush(
            io,
            &row_engine::WorkingSet {
                before: loaded.before,
                state,
                recurring,
            },
        )?;
        Ok(result)
    }

    pub fn run<T>(&self, scope: Scope, operation: impl FnOnce(&Views) -> Result<T>) -> Result<T> {
        self.run_checked(scope, operation, || Ok(()))
    }
    /// Recheck the canonical admission after the SQL write, immediately before
    /// committing. An expiry at that boundary rolls back the entire publication.
    pub fn run_completion(
        &self,
        snapshot: &crate::domain::runtime::job::Job,
        operation: impl FnOnce(&Views) -> Result<crate::domain::runtime::execution::CommitResult>,
    ) -> Result<crate::domain::runtime::execution::CommitResult> {
        use crate::domain::runtime::execution::{CommitResult, ExecutionGrant};
        use crate::ports::outbound::runtime::job_store::JobStore;
        let admission = std::cell::RefCell::new(None);
        self.run_checked(
            Scope::Commit {
                job_id: snapshot.id.clone(),
                epoch: snapshot.execution_epoch,
            },
            |v| {
                let canonical = ready(v.jobs.get(&snapshot.id))?;
                let result = operation(v)?;
                if result == CommitResult::Committed {
                    *admission.borrow_mut() = canonical;
                }
                Ok(result)
            },
            || {
                if let Some(job) = admission.borrow().as_ref() {
                    let grant = ExecutionGrant::from_job(snapshot)
                        .ok_or_else(|| err("missing completion grant"))?;
                    if !grant.permits(job, self.clock.now()) {
                        return Err(err(
                            "execution lease expired at commit; all effects rolled back",
                        ));
                    }
                }
                Ok(())
            },
        )
    }
    fn run_checked<T>(
        &self,
        scope: Scope,
        operation: impl FnOnce(&Views) -> Result<T>,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<T> {
        match &self.backend {
            Backend::Executor(executor) => {
                let mut operation = Some(operation);
                let mut check = Some(check);
                transaction_result(executor.as_ref(), &mut || {
                    let op = operation
                        .take()
                        .ok_or_else(|| err("transaction callback invoked twice"))?;
                    let mut io = ExecIo(executor.as_ref());
                    let result = self.apply(&mut io, &scope, op)?;
                    check
                        .take()
                        .ok_or_else(|| err("transaction callback invoked twice"))?(
                    )?;
                    Ok(result)
                })
            }
            #[cfg(feature = "sqlite")]
            Backend::Native(session) => session.with_tx(|tx| {
                let mut io = super::session::TxIo { tx };
                let result = self.apply(&mut io, &scope, operation)?;
                check()?;
                Ok(result)
            }),
        }
    }
    pub fn commit_recurring(
        &self,
        recurring: &Self,
        expected: &RecurringDefinition,
        job: crate::domain::runtime::job::Job,
        tick: chrono::DateTime<chrono::Utc>,
        next: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        let same_database = match (&self.backend, &recurring.backend) {
            (Backend::Executor(a), Backend::Executor(b)) => Arc::ptr_eq(a, b),
            #[cfg(feature = "sqlite")]
            (Backend::Native(a), Backend::Native(b)) => a.shares_connection(b),
            #[cfg(feature = "sqlite")]
            _ => false,
        };
        if !same_database {
            return Err(err(
                "atomic recurring commit requires paired stores on the same database",
            ));
        }
        self.run(
            Scope::RecurringCommit {
                recurring_id: expected.id.clone(),
                job_id: job.id.clone(),
                idempotency_key: job.idempotency_key.clone(),
            },
            |v| {
                let mut fresh = false;
                let advanced = v.recurring.commit_occurrence(expected, tick, next, || {
                    fresh = v.jobs.insert_absent_key(job)?;
                    Ok(())
                })?;
                Ok(advanced && fresh)
            },
        )
    }

    pub fn next_id(&self, prefix: &str) -> Result<String> {
        match &self.backend {
            Backend::Executor(executor) => {
                let prefix = prefix.to_string();
                transaction_result(executor.as_ref(), &mut || {
                    let mut io = ExecIo(executor.as_ref());
                    row_engine::allocate_id(&mut io, &prefix)
                })
            }
            #[cfg(feature = "sqlite")]
            Backend::Native(session) => session.with_tx(|tx| {
                let mut io = super::session::TxIo { tx };
                row_engine::allocate_id(&mut io, prefix)
            }),
        }
    }
    pub fn prune_retained(
        &self,
        receipt_cutoff: i64,
        cleanup_cutoff: i64,
    ) -> Result<(usize, usize)> {
        match &self.backend {
            Backend::Executor(executor) => transaction_result(executor.as_ref(), &mut || {
                let mut io = ExecIo(executor.as_ref());
                row_engine::prune_retained(&mut io, receipt_cutoff, cleanup_cutoff)
            }),
            #[cfg(feature = "sqlite")]
            Backend::Native(session) => session.with_tx(|tx| {
                let mut io = super::session::TxIo { tx };
                row_engine::prune_retained(&mut io, receipt_cutoff, cleanup_cutoff)
            }),
        }
    }

    /// Receipt and job commit together. `ON CONFLICT` on the receipt primary key
    /// is the race gate: the loser reads the winner's job id and does not insert.
    pub fn admit_inbound(
        &self,
        receipt: crate::domain::runtime::inbound_trigger::InboundTriggerReceipt,
        job: crate::domain::runtime::job::Job,
    ) -> Result<crate::domain::runtime::inbound_trigger::InboundAccept> {
        use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundDisposition};
        use crate::infrastructure::sqlite::codec::encode_time;
        use crate::infrastructure::sqlite::executor::SqlValue;
        use crate::ports::outbound::runtime::job_store::JobStore;

        let job_id = job.id.clone();
        // Load this job id so a reused id fails with the same "job already exists"
        // error the in-memory store returns, instead of a raw UNIQUE constraint.
        self.run_io(row_engine::Scope::Job(job_id.clone()), move |io, views| {
            let inserted = io.exec(
                "INSERT INTO inbound_trigger (idempotency_key, protocol, job_id, job_type, accepted_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(idempotency_key) DO NOTHING",
                &[
                    SqlValue::text(&receipt.idempotency_key),
                    SqlValue::text(&receipt.protocol),
                    SqlValue::text(&receipt.job_id),
                    SqlValue::text(&receipt.job_type),
                    SqlValue::Integer(encode_time(receipt.accepted_at)),
                ],
            )?;
            if inserted == 0 {
                let rows = io.query(
                    "SELECT idempotency_key, protocol, job_id, job_type, CAST(accepted_at AS TEXT)
                     FROM inbound_trigger WHERE idempotency_key = ?1",
                    &[SqlValue::text(&receipt.idempotency_key)],
                )?;
                let Some(row) = rows.into_iter().next() else {
                    return Err(err("inbound receipt conflict had no row"));
                };
                let existing_job_id = row.text(2)?;
                let present = !io
                    .query(
                        "SELECT job_id FROM runtime_job WHERE job_id = ?1",
                        &[SqlValue::text(&existing_job_id)],
                    )?
                    .is_empty();
                if present {
                    return Ok(InboundAccept {
                        disposition: InboundDisposition::Duplicate,
                        job_id: existing_job_id,
                    });
                }
                let mut repair = job;
                repair.id = existing_job_id.clone();
                repair.idempotency_key = row.text(0)?;
                ready(JobStore::insert(&views.jobs, repair))?;
                return Ok(InboundAccept {
                    disposition: InboundDisposition::Accepted,
                    job_id: existing_job_id,
                });
            }
            ready(JobStore::insert(&views.jobs, job))?;
            Ok(InboundAccept {
                disposition: InboundDisposition::Accepted,
                job_id,
            })
        })
    }

    fn run_io<T>(
        &self,
        scope: row_engine::Scope,
        operation: impl FnOnce(&mut dyn row_engine::SqlIo, &Views) -> Result<T>,
    ) -> Result<T> {
        match &self.backend {
            Backend::Executor(executor) => {
                let mut operation = Some(operation);
                transaction_result(executor.as_ref(), &mut || {
                    let op = operation
                        .take()
                        .ok_or_else(|| err("transaction callback invoked twice"))?;
                    let mut io = ExecIo(executor.as_ref());
                    self.apply_io(&mut io, &scope, op)
                })
            }
            #[cfg(feature = "sqlite")]
            Backend::Native(session) => session.with_tx(|tx| {
                let mut io = super::session::TxIo { tx };
                self.apply_io(&mut io, &scope, operation)
            }),
        }
    }

    fn apply_io<T>(
        &self,
        io: &mut dyn row_engine::SqlIo,
        scope: &row_engine::Scope,
        operation: impl FnOnce(&mut dyn row_engine::SqlIo, &Views) -> Result<T>,
    ) -> Result<T> {
        let loaded = row_engine::load(io, scope)?;
        let jobs = InMemoryJobStore {
            state: Arc::new(RwLock::new(loaded.state)),
            inbound: Default::default(),
            clock: self.clock.clone(),
            backoff_seed: self.backoff_seed.clone(),
        };
        let recurring = InMemoryRecurringStore {
            defs: Arc::new(RwLock::new(loaded.recurring)),
        };
        let views = Views {
            jobs: jobs.clone(),
            recurring: recurring.clone(),
        };
        let result = operation(io, &views)?;
        let state = jobs.state.read().map_err(err)?.clone();
        let recurring = recurring.defs.read().map_err(err)?.clone();
        row_engine::flush(
            io,
            &row_engine::WorkingSet {
                before: loaded.before,
                state,
                recurring,
            },
        )?;
        Ok(result)
    }
}
