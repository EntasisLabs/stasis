//! The inbound receipt and the job commit together.
//!
//! A crash after the receipt write and before the job write used to leave a
//! receipt with no job. The next delivery was reported as a duplicate and the
//! work was lost. These tests fail the transaction at that boundary.

#![cfg(feature = "sqlite")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use stasis::domain::errors::Result;
use stasis::domain::runtime::inbound_trigger::{InboundDisposition, InboundProtocol};
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::infrastructure::sqlite::executor::{
    SqlExecutor, SqlFault, SqlFaultHook, SqlRow, SqlValue,
};
use stasis::infrastructure::sqlite::{DurableSqliteKernel, RusqliteExecutor, SqliteSession};
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::sdk::runtime_sdk::RuntimeSdk;

#[derive(serde::Serialize, serde::Deserialize)]
struct Ping {
    n: u32,
}

impl StasisJob for Ping {
    const NAME: &'static str = "inbox.ping";
    const VERSION: u32 = 1;
    type Output = ();
}

struct CrashAfterReceipt {
    inner: RusqliteExecutor,
    armed: AtomicBool,
    job_inserts: Mutex<u32>,
}

impl SqlExecutor for CrashAfterReceipt {
    fn execute(&self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        self.crash_if_job_insert(sql)?;
        self.inner.execute(sql, params)
    }

    fn query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        self.crash_if_job_insert(sql)?;
        self.inner.query(sql, params)
    }

    fn transaction(&self, body: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        self.inner.transaction(body)
    }
}

impl CrashAfterReceipt {
    fn crash_if_job_insert(&self, sql: &str) -> Result<()> {
        if self.armed.load(Ordering::SeqCst) && sql.contains("INSERT INTO runtime_job") {
            *self.job_inserts.lock().expect("insert count") += 1;
            return Err(stasis::infrastructure::sqlite::simulated_sql_error(
                "crash after inbound receipt write",
            ));
        }
        Ok(())
    }
}

fn count(exec: &dyn SqlExecutor, table: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    exec.query(&sql, &[]).unwrap()[0].i64(0).unwrap()
}

#[test]
fn crash_between_receipt_and_job_rolls_both_back() {
    let exec = Arc::new(CrashAfterReceipt {
        inner: RusqliteExecutor::open_in_memory().unwrap(),
        armed: AtomicBool::new(false),
        job_inserts: Mutex::new(0),
    });
    let kernel = DurableSqliteKernel::open(exec.clone()).unwrap();
    exec.armed.store(true, Ordering::SeqCst);
    let failed = kernel.accept_job("crash-key", "{}");
    assert!(failed.is_err(), "the crash must fail the admit");
    assert_eq!(*exec.job_inserts.lock().unwrap(), 1);
    assert_eq!(count(exec.as_ref(), "inbound_trigger"), 0);
    assert_eq!(count(exec.as_ref(), "runtime_job"), 0);

    exec.armed.store(false, Ordering::SeqCst);
    let admitted = kernel.accept_job("crash-key", "{}").unwrap();
    assert_eq!(admitted.disposition, InboundDisposition::Accepted);
    let duplicate = kernel.accept_job("crash-key", "{}").unwrap();
    assert_eq!(duplicate.disposition, InboundDisposition::Duplicate);
    assert_eq!(duplicate.job_id, admitted.job_id);
    assert_eq!(count(exec.as_ref(), "inbound_trigger"), 1);
    assert_eq!(count(exec.as_ref(), "runtime_job"), 1);
}

#[test]
fn concurrent_admits_insert_one_job() {
    let exec = Arc::new(RusqliteExecutor::open_in_memory().unwrap());
    let kernel = Arc::new(DurableSqliteKernel::open(exec.clone()).unwrap());
    let left = kernel.clone();
    let right = kernel.clone();
    let first = std::thread::spawn(move || left.accept_job("same-key", "{}"));
    let second = std::thread::spawn(move || right.accept_job("same-key", "{}"));
    let first = first.join().unwrap().unwrap();
    let second = second.join().unwrap().unwrap();
    let mut dispositions = [first.disposition, second.disposition];
    dispositions.sort_by_key(|item| match item {
        InboundDisposition::Accepted => 0,
        InboundDisposition::Duplicate => 1,
    });
    assert_eq!(
        dispositions,
        [InboundDisposition::Accepted, InboundDisposition::Duplicate]
    );
    assert_eq!(first.job_id, second.job_id);
    assert_eq!(count(exec.as_ref(), "inbound_trigger"), 1);
    assert_eq!(count(exec.as_ref(), "runtime_job"), 1);
}

struct Arm {
    /// Index of the next `with_tx`. The id allocation is 0. Admit is 1.
    seen: std::sync::atomic::AtomicUsize,
    fault: SqlFault,
}

impl SqlFaultHook for Arm {
    fn next_fault(&self) -> SqlFault {
        let index = self.seen.fetch_add(1, Ordering::SeqCst);
        if index == 1 { self.fault } else { SqlFault::None }
    }
}

fn hooked_session(fault: SqlFault) -> (SqliteSession, Arc<Arm>) {
    let arm = Arc::new(Arm {
        seen: std::sync::atomic::AtomicUsize::new(0),
        fault,
    });
    let session = SqliteSession::open(":memory:")
        .unwrap()
        .with_fault_hook(arm.clone());
    (session, arm)
}

#[tokio::test]
async fn lost_ack_keeps_one_job_and_retry_is_a_duplicate() {
    let (session, arm) = hooked_session(SqlFault::LostAck);
    let runtime = stasis::application::runtime::sqlite_runtime::SqliteRuntime::new(session.clone());
    arm.seen.store(0, Ordering::SeqCst);
    let lost = runtime
        .accept_inbound_job(InboundProtocol::HttpWebhook, "lost-ack", Ping { n: 1 })
        .await;
    assert!(lost.is_err(), "the caller does not see the commit");
    let jobs = runtime
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1, "lost ack must not drop the committed job");
    let receipts = session
        .query_map(
            "SELECT COUNT(*) FROM inbound_trigger",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(receipts, vec![1]);
    let again = runtime
        .accept_inbound_job(InboundProtocol::HttpWebhook, "lost-ack", Ping { n: 2 })
        .await
        .unwrap();
    assert_eq!(again.disposition, InboundDisposition::Duplicate);
    assert_eq!(again.job_id, jobs[0].id);
    assert_eq!(
        runtime
            .job_store
            .list_by_state(JobState::Enqueued)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn error_before_commit_retries_as_a_fresh_admit() {
    let (session, arm) = hooked_session(SqlFault::ErrorBeforeCommit);
    let runtime = stasis::application::runtime::sqlite_runtime::SqliteRuntime::new(session.clone());
    arm.seen.store(0, Ordering::SeqCst);
    assert!(
        runtime
            .accept_inbound_job(InboundProtocol::Tcp, "rollback", Ping { n: 1 })
            .await
            .is_err()
    );
    let receipts = session
        .query_map(
            "SELECT COUNT(*) FROM inbound_trigger",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(receipts, vec![0]);
    assert!(
        runtime
            .job_store
            .list_by_state(JobState::Enqueued)
            .await
            .unwrap()
            .is_empty()
    );
    let admitted = runtime
        .accept_inbound_job(InboundProtocol::Tcp, "rollback", Ping { n: 1 })
        .await
        .unwrap();
    assert_eq!(admitted.disposition, InboundDisposition::Accepted);
    let duplicate = runtime
        .accept_inbound_job(InboundProtocol::Tcp, "rollback", Ping { n: 1 })
        .await
        .unwrap();
    assert_eq!(duplicate.disposition, InboundDisposition::Duplicate);
    assert_eq!(duplicate.job_id, admitted.job_id);
}

#[tokio::test]
async fn memory_and_surreal_races_admit_once() {
    let memory = RuntimeSdk::in_memory().await.unwrap();
    let left = memory.clone();
    let right = memory.clone();
    let (a, b) = tokio::join!(
        left.accept_inbound_job(InboundProtocol::InMemory, "mem-race", Ping { n: 1 }),
        right.accept_inbound_job(InboundProtocol::InMemory, "mem-race", Ping { n: 1 }),
    );
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a.job_id, b.job_id);
    assert_ne!(a.disposition, b.disposition);

    #[cfg(feature = "surreal-native")]
    {
        let surreal = RuntimeSdk::surreal_mem("stasis", "admit-race")
            .await
            .unwrap();
        let left = surreal.clone();
        let right = surreal.clone();
        let (a, b) = tokio::join!(
            left.accept_inbound_job(InboundProtocol::RabbitMq, "sur-race", Ping { n: 1 }),
            right.accept_inbound_job(InboundProtocol::RabbitMq, "sur-race", Ping { n: 1 }),
        );
        let a = a.unwrap();
        let b = b.unwrap();
        assert_eq!(a.job_id, b.job_id);
        assert_ne!(a.disposition, b.disposition);
    }
}
