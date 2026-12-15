#![cfg(feature = "sqlite")]

use chrono::{DateTime, Duration, TimeZone, Utc};
use stasis::application::runtime::sqlite_runtime::SqliteRuntime;
use stasis::domain::runtime::{job::JobState, recurring::RecurringDefinition};
use stasis::ports::outbound::runtime::{job_store::JobStore, recurring_store::RecurringStore};

fn at(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_704_067_200 + seconds, 0).unwrap()
}

fn schedule() -> RecurringDefinition {
    RecurringDefinition {
        id: "minute".into(),
        queue: "q".into(),
        job_type: "poll".into(),
        payload_template_ref: "sttp:in:poll".into(),
        cron_expr: "0 * * * * * *".into(),
        timezone: "UTC".into(),
        jitter_seconds: 5,
        enabled: true,
        max_attempts: 3,
        next_run_at: at(60),
        last_run_at: None,
        lease_owner: None,
        lease_expires_at: None,
    }
}

fn ledger(name: &str) -> (std::path::PathBuf, String) {
    let dir = std::env::temp_dir().join(format!("stasis-recurring-{}-{name}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("ledger.db").to_str().unwrap().to_owned();
    (dir, path)
}

#[tokio::test]
async fn cadence_failure_reopens_with_one_root_and_distinct_following_occurrences() {
    let (dir, path) = ledger("cadence");
    let rt = SqliteRuntime::open_path(&path).unwrap();
    rt.register_recurring(schedule()).await.unwrap();
    rt.job_store
        .session()
        .execute(
            "CREATE TRIGGER fail_cadence BEFORE UPDATE ON runtime_recurring
         WHEN new.next_run_at != old.next_run_at
         BEGIN SELECT RAISE(ABORT, 'injected cadence write failure'); END",
            [],
        )
        .unwrap();
    let err = rt.materialize_recurring(at(60), "a").await.unwrap_err();
    assert!(
        err.to_string().contains("injected cadence write failure"),
        "{err}"
    );
    let partial = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(
        rt.recurring_store.list().await.unwrap()[0].next_run_at,
        at(60)
    );
    drop(rt);

    let rt = SqliteRuntime::open_path(&path).unwrap();
    rt.job_store
        .session()
        .execute("DROP TRIGGER fail_cadence", [])
        .unwrap();
    assert_eq!(rt.materialize_recurring(at(91), "b").await.unwrap(), 1);
    let roots = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(
        roots.len(),
        1,
        "partial roots before reopen: {partial:?}; roots after retry: {roots:?}"
    );
    assert!(partial.is_empty());
    let first = &roots[0];
    assert_eq!(first.scheduled_at, at(91) + Duration::seconds(5));
    assert_eq!(
        first.idempotency_key,
        format!("recurring:minute:{}", at(91).timestamp())
    );
    assert_eq!(rt.materialize_recurring(at(119), "a").await.unwrap(), 0);
    assert_eq!(rt.materialize_recurring(at(120), "a").await.unwrap(), 1);
    let roots = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(roots.len(), 2);
    let second = roots.iter().find(|job| job.id != first.id).unwrap();
    assert_eq!(
        second.idempotency_key,
        format!("recurring:minute:{}", at(120).timestamp())
    );
    assert_eq!(second.scheduled_at, at(125));
    assert_eq!(
        rt.recurring_store.list().await.unwrap()[0].next_run_at,
        at(180)
    );
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn lost_commit_ack_reopens_with_committed_cadence() {
    use stasis::infrastructure::sqlite::{SqlFault, SqlFaultHook, SqliteSession};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct LoseAckOnThirdTransaction(AtomicUsize);
    impl SqlFaultHook for LoseAckOnThirdTransaction {
        fn next_fault(&self) -> SqlFault {
            // Read due definitions, allocate an ID, then commit the pair.
            if self.0.fetch_add(1, Ordering::SeqCst) == 2 {
                SqlFault::LostAck
            } else {
                SqlFault::None
            }
        }
    }

    let (dir, path) = ledger("lost-ack");
    let rt = SqliteRuntime::open_path(&path).unwrap();
    rt.register_recurring(schedule()).await.unwrap();
    drop(rt);
    let rt = SqliteRuntime::new(
        SqliteSession::open(&path)
            .unwrap()
            .with_fault_hook(Arc::new(LoseAckOnThirdTransaction(AtomicUsize::new(0)))),
    );
    let err = rt.materialize_recurring(at(60), "a").await.unwrap_err();
    assert!(err.to_string().contains("lost commit ack"), "{err}");
    drop(rt);

    let rt = SqliteRuntime::open_path(&path).unwrap();
    assert_eq!(rt.materialize_recurring(at(91), "b").await.unwrap(), 0);
    let rows = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "minute-1");
    assert_eq!(rows[0].scheduled_at, at(65));
    assert_eq!(
        rt.recurring_store.list().await.unwrap()[0].next_run_at,
        at(120)
    );
    assert_eq!(rt.materialize_recurring(at(181), "b").await.unwrap(), 1); // Missed :02 and :03 coalesce.
    assert_eq!(
        rt.recurring_store.list().await.unwrap()[0].next_run_at,
        at(240)
    );
    let rows = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.iter()
            .find(|j| j.id != "minute-1")
            .unwrap()
            .scheduled_at,
        at(186)
    );
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

fn root(id: &str, tick: DateTime<Utc>) -> stasis::domain::runtime::job::NewJob {
    let def = schedule();
    stasis::domain::runtime::job::NewJob {
        id: id.into(),
        queue: def.queue,
        job_type: def.job_type,
        payload_ref: def.payload_template_ref,
        priority: 100,
        max_attempts: def.max_attempts,
        idempotency_key: format!("recurring:minute:{}", tick.timestamp()),
        correlation_id: def.id.clone(),
        causation_id: def.id.clone(),
        trace_id: def.id,
        input_provenance: None,
        placement: Default::default(),
        scheduled_at: tick + Duration::seconds(def.jitter_seconds),
        backoff_policy: Default::default(),
    }
}

#[tokio::test]
async fn legacy_partial_slot_requires_reconciliation_without_rekeying_or_reenqueue() {
    let (dir, path) = ledger("legacy");
    let rt = SqliteRuntime::open_path(&path).unwrap();
    rt.register_recurring(schedule()).await.unwrap();
    // Exactly the durable rows left by v0.17.1: lease and root, no advance.
    rt.recurring_store
        .lease_due(at(60), "old", 30)
        .await
        .unwrap();
    rt.enqueue(root("minute-1", at(60))).await.unwrap();
    drop(rt);

    let rt = SqliteRuntime::open_path(&path).unwrap();
    assert_eq!(rt.materialize_recurring(at(89), "new").await.unwrap(), 0);
    let err = rt.materialize_recurring(at(91), "new").await.unwrap_err();
    assert!(err.to_string().contains("unresolved legacy lease"), "{err}");
    let mut def = rt.recurring_store.list().await.unwrap().pop().unwrap();
    assert_eq!(def.next_run_at, at(60));
    assert_eq!(def.lease_owner.as_deref(), Some("old"));
    assert_eq!(
        rt.job_store
            .list_by_state(JobState::Enqueued)
            .await
            .unwrap()
            .len(),
        1
    );
    // Operator has positively identified the old tick and root. Complete just the cadence write.
    def.last_run_at = Some(at(60));
    def.next_run_at = def.compute_next_run_at(at(60)).unwrap();
    def.lease_owner = None;
    def.lease_expires_at = None;
    rt.recurring_store.save(def).await.unwrap();
    assert_eq!(rt.materialize_recurring(at(91), "new").await.unwrap(), 0);
    assert_eq!(rt.materialize_recurring(at(120), "new").await.unwrap(), 1);
    let rows = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let original = rows.iter().find(|j| j.id == "minute-1").unwrap();
    assert_eq!(
        original.idempotency_key,
        format!("recurring:minute:{}", at(60).timestamp())
    );
    drop(rt);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn stale_sqlite_snapshot_cannot_enqueue_after_reconfiguration_or_another_tick() {
    let (dir, path) = ledger("fence");
    let a = SqliteRuntime::open_path(&path).unwrap();
    let b = SqliteRuntime::open_path(&path).unwrap();
    a.register_recurring(schedule()).await.unwrap();
    let read = a
        .recurring_store
        .list_due(at(60))
        .await
        .unwrap()
        .pop()
        .unwrap();

    let mut current = read.clone();
    current.enabled = false;
    b.recurring_store.save(current.clone()).await.unwrap();
    assert!(
        !a.job_store
            .commit_recurring(
                &a.recurring_store,
                &read,
                root("stale-disabled", at(60)).into_job(),
                at(60),
                at(120)
            )
            .await
            .unwrap()
    );
    assert_eq!(
        b.materialize_recurring(at(60), "same-name").await.unwrap(),
        0
    );
    current.enabled = true;
    current.payload_template_ref = "new-config".into();
    b.recurring_store.save(current.clone()).await.unwrap();
    assert!(
        !a.job_store
            .commit_recurring(
                &a.recurring_store,
                &read,
                root("stale-config", at(60)).into_job(),
                at(60),
                at(120)
            )
            .await
            .unwrap()
    );

    assert_eq!(
        b.materialize_recurring(at(61), "same-name").await.unwrap(),
        1
    );
    assert!(
        !a.job_store
            .commit_recurring(
                &a.recurring_store,
                &current,
                root("stale-tick", at(60)).into_job(),
                at(60),
                at(120)
            )
            .await
            .unwrap()
    );
    current.enabled = false;
    assert!(
        a.recurring_store
            .save(current)
            .await
            .unwrap_err()
            .to_string()
            .contains("stale recurring save")
    );
    let roots = a.job_store.list_by_state(JobState::Enqueued).await.unwrap();
    assert_eq!(roots.len(), 1);
    assert_eq!(roots[0].payload_ref, "new-config");
    assert_eq!(
        a.recurring_store.list().await.unwrap()[0].next_run_at,
        at(120)
    );
    drop((a, b));
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn executor_rolls_back_root_on_cadence_failure_and_coalesces_misfires() {
    use stasis::infrastructure::sqlite::{DurableSqliteKernel, RusqliteExecutor, SqlExecutor};
    use std::sync::Arc;
    let exec = Arc::new(RusqliteExecutor::open_in_memory().unwrap());
    let rt = DurableSqliteKernel::open(exec.clone())
        .unwrap()
        .into_runtime();
    rt.register_recurring(schedule()).await.unwrap();
    exec.execute(
        "CREATE TRIGGER fail_cadence BEFORE UPDATE ON runtime_recurring
        BEGIN SELECT RAISE(ABORT, 'injected executor cadence failure'); END",
        &[],
    )
    .unwrap();
    assert!(rt.materialize_recurring(at(60), "a").await.is_err());
    assert!(
        rt.job_store
            .list_by_state(JobState::Enqueued)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        rt.recurring_store.list().await.unwrap()[0].next_run_at,
        at(60)
    );
    exec.execute("DROP TRIGGER fail_cadence", &[]).unwrap();
    assert_eq!(rt.materialize_recurring(at(181), "b").await.unwrap(), 1);
    assert_eq!(rt.materialize_recurring(at(182), "a").await.unwrap(), 0);
    let rows = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].scheduled_at, at(186));
    assert_eq!(
        rt.recurring_store.list().await.unwrap()[0].next_run_at,
        at(240)
    );
}

#[cfg(feature = "surreal-native")]
#[tokio::test]
async fn surrealkv_rolls_back_cadence_on_insert_error_and_reopens() {
    use stasis::application::runtime::surreal_runtime::SurrealRuntime;
    use surrealdb::{Surreal, engine::any::Any};

    let (dir, path) = ledger("surreal");
    let endpoint = format!("surrealkv://{path}");
    let db = Surreal::<Any>::init();
    db.connect(&endpoint).await.unwrap();
    db.use_ns("stasis").use_db("recurring").await.unwrap();
    let rt = SurrealRuntime::new(db.clone());
    rt.register_recurring(schedule()).await.unwrap();
    // Force the transactional job insert to fail, after the cadence UPDATE.
    rt.enqueue(root("conflict", at(0))).await.unwrap();
    let snapshot = rt.recurring_store.list().await.unwrap().pop().unwrap();
    assert!(
        rt.job_store
            .commit_recurring(
                &rt.recurring_store,
                &snapshot,
                root("conflict", at(60)).into_job(),
                at(60),
                at(120)
            )
            .await
            .is_err()
    );
    assert_eq!(rt.recurring_store.list().await.unwrap()[0], snapshot);
    assert_eq!(rt.materialize_recurring(at(91), "retry").await.unwrap(), 1);
    assert!(
        !rt.job_store
            .commit_recurring(
                &rt.recurring_store,
                &snapshot,
                root("stale", at(60)).into_job(),
                at(60),
                at(120)
            )
            .await
            .unwrap()
    );
    assert!(rt.recurring_store.save(snapshot).await.is_err());
    drop(rt);
    db.shutdown().await.unwrap();

    let db = Surreal::<Any>::init();
    db.connect(&endpoint).await.unwrap();
    db.use_ns("stasis").use_db("recurring").await.unwrap();
    let rt = SurrealRuntime::new(db.clone());
    assert_eq!(
        rt.materialize_recurring(at(119), "reopened").await.unwrap(),
        0
    );
    assert_eq!(
        rt.materialize_recurring(at(120), "reopened").await.unwrap(),
        1
    );
    let roots = rt
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(roots.len(), 3);
    for tick in [91, 120] {
        assert_eq!(
            roots
                .iter()
                .filter(
                    |r| r.idempotency_key == format!("recurring:minute:{}", at(tick).timestamp())
                )
                .count(),
            1
        );
    }
    drop(rt);
    db.shutdown().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
