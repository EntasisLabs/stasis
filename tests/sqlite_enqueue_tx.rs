//! A caller's SQLite transaction can enqueue a job and an outbox row with its
//! own business data.
#![cfg(feature = "sqlite")]
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use rusqlite::Connection;
use stasis::application::runtime::sqlite_runtime::SqliteRuntime;
use stasis::domain::errors::StasisError;
use stasis::domain::runtime::job::{Job, NewJob};
use stasis::domain::runtime::outbox::{
    OutboxEvent, OutboxStatus, RuntimeEvent, RuntimeEventType,
};
use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use stasis::infrastructure::runtime::system_clock::SystemClock;
use stasis::infrastructure::sqlite::session::SqliteSession;
use stasis::infrastructure::sqlite::{enqueue_on, enqueue_on_connection};
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::ports::outbound::runtime::outbox_store::OutboxStore;

fn job(id: &str) -> Job {
    NewJob {
        id: id.into(),
        queue: "default".into(),
        job_type: "work".into(),
        payload_ref: "{}".into(),
        priority: 0,
        max_attempts: 3,
        idempotency_key: format!("idem-{id}"),
        correlation_id: "c".into(),
        causation_id: "c".into(),
        trace_id: "t".into(),
        input_provenance: None,
        placement: Default::default(),
        scheduled_at: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
        backoff_policy: Default::default(),
    }
    .into_job()
}

fn event(id: &str, job_id: &str) -> OutboxEvent {
    OutboxEvent {
        event_id: id.into(),
        status: OutboxStatus::Pending,
        publish_attempts: 0,
        published_at: None,
        next_attempt_at: None,
        last_publish_error: None,
        claimed_by: None,
        claim_expires_at: None,
        claim_token: 0,
        event: RuntimeEvent {
            event_type: RuntimeEventType::JobPublished,
            job_id: job_id.into(),
            thread_id: None,
            correlation_id: "c".into(),
            causation_id: "c".into(),
            trace_id: "t".into(),
            input_provenance: None,
            output_provenance: None,
            execution_id: None,
            input_memory_query_id: None,
            input_memory_query_fingerprint: None,
            output_memory_node_id: None,
            retrieval_path: None,
            occurred_at: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            message: Some("paid".into()),
        },
    }
}

fn runtime(session: SqliteSession) -> SqliteRuntime {
    SqliteRuntime::with_dependencies(
        session,
        Arc::new(SystemClock),
        Arc::new(AtomicIdGenerator::new(1)),
    )
}

#[tokio::test]
async fn business_row_job_and_outbox_commit_together() {
    let session = SqliteSession::open(":memory:").unwrap();
    let rt = runtime(session.clone());
    session
        .enqueue_with(job("job-1"), Some(event("evt-1", "job-1")), |tx| {
            tx.execute_batch("CREATE TABLE business (id TEXT PRIMARY KEY, note TEXT)")
                .map_err(|err| StasisError::PortFailure(err.to_string()))?;
            tx.execute(
                "INSERT INTO business (id, note) VALUES ('order-1', 'paid')",
                [],
            )
            .map_err(|err| StasisError::PortFailure(err.to_string()))?;
            Ok(())
        })
        .unwrap();

    let stored = rt.job_store.get("job-1").await.unwrap().unwrap();
    assert_eq!(stored.idempotency_key, "idem-job-1");
    assert_eq!(stored.incarnation, 1);
    let events = rt.outbox_store.list_by_job_id("job-1").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_id, "evt-1");

    let note: String = session
        .with_tx(|tx| {
            tx.query_row("SELECT note FROM business WHERE id = 'order-1'", [], |row| {
                row.get(0)
            })
            .map_err(|err| StasisError::PortFailure(err.to_string()))
        })
        .unwrap();
    assert_eq!(note, "paid");
}

#[tokio::test]
async fn a_rejected_business_write_rolls_the_enqueue_back() {
    let session = SqliteSession::open(":memory:").unwrap();
    let rt = runtime(session.clone());
    let err = session
        .with_tx(|tx| {
            tx.execute_batch("CREATE TABLE business (id TEXT PRIMARY KEY)")
                .map_err(|err| StasisError::PortFailure(err.to_string()))?;
            enqueue_on(tx, job("job-2"), Some(event("evt-2", "job-2")))?;
            Err::<(), _>(StasisError::PortFailure("payment declined".into()))
        })
        .unwrap_err();
    assert!(err.to_string().contains("payment declined"), "{err}");
    assert!(rt.job_store.get("job-2").await.unwrap().is_none());
    assert!(rt.outbox_store.get("evt-2").await.unwrap().is_none());
}

#[tokio::test]
async fn a_caller_connection_enqueues_on_the_same_file() {
    let path = std::env::temp_dir().join(format!(
        "stasis-enqueue-tx-{}.sqlite",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    let session = SqliteSession::open(path.to_str().unwrap()).unwrap();
    let rt = runtime(session.clone());
    let mut conn = Connection::open(session.path()).unwrap();
    enqueue_on_connection(&mut conn, job("job-3"), None).unwrap();
    let stored = rt.job_store.get("job-3").await.unwrap().unwrap();
    assert_eq!(stored.id, "job-3");
    let _ = std::fs::remove_file(&path);
}
