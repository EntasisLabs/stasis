//! Consumer-side tests: only the public dev crate API and runtime ports.
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use stasis::application::runtime::{sqlite_runtime::SqliteRuntime, task_seam};
use stasis::domain::runtime::job::{JobState, NewJob};
use stasis::infrastructure::sqlite::session::SqliteSession;
use stasis::ports::outbound::runtime::{
    clock::Clock, id_generator::IdGenerator, job_store::JobStore,
};
use stasis_sim::{
    AtomicIdGenerator, Exec, Mode, Rng, SimClock, SqlFault, SqlFaultControl, split, trace_hash,
};

fn execute(seed: u64, tape: Option<Vec<u64>>) -> (Vec<String>, Vec<u64>) {
    let epoch = Utc.with_ymd_and_hms(2026, 12, 19, 0, 0, 0).unwrap();
    let clock = SimClock::starting_at(epoch);
    let exec = match tape {
        Some(tape) => Exec::replay(seed, Mode::Uniform, clock.clone(), tape),
        None => Exec::new(seed, Mode::Uniform, clock.clone()),
    };
    let ids = Arc::new(AtomicIdGenerator::new(1));
    let observations = Arc::new(Mutex::new(Vec::new()));
    for name in ["a", "b"] {
        let ids = ids.clone();
        let observations = observations.clone();
        let clock = clock.clone();
        exec.spawn(name, async move {
            let mut rng = Rng(split(seed, name));
            let id = ids.next_id("task");
            task_seam::coop_yield().await;
            task_seam::sleep(Duration::from_secs(5)).await;
            observations.lock().unwrap().push(format!(
                "{name} {id} {} {}",
                rng.next(),
                clock.now()
            ));
        });
    }
    assert!(!task_seam::installed());
    exec.drive().unwrap();
    assert!(!task_seam::installed());
    assert_eq!(exec.pending_tasks(), 2);
    assert!(observations.lock().unwrap().is_empty());
    exec.advance(4);
    exec.drive().unwrap();
    assert_eq!(exec.pending_tasks(), 2);
    exec.advance(1);
    exec.drive().unwrap();
    assert_eq!(exec.pending_tasks(), 0);
    assert_eq!(clock.now(), epoch + chrono::Duration::seconds(5));
    let observations = observations.lock().unwrap();
    assert_eq!(observations.len(), 2);
    for event in observations.iter() {
        exec.log(event);
    }
    (exec.trace(), exec.choices())
}

#[test]
fn app_tasks_repeat_and_replay_with_virtual_time() {
    let first = execute(42, None);
    assert_eq!(execute(42, None), first);
    assert_eq!(execute(42, Some(first.1.clone())), first);
    assert_eq!(trace_hash(&first.0), trace_hash(&execute(42, None).0));
    assert_ne!(execute(43, None).0, first.0);
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_reconstruction_preserves_committed_job_after_lost_ack() {
    let clock = SimClock::new();
    let ids = Arc::new(AtomicIdGenerator::new(1));
    let faults = SqlFaultControl::new(clock.clone());
    let session = SqliteSession::open(":memory:")
        .unwrap()
        .with_fault_hook(faults.clone());
    let runtime = SqliteRuntime::with_dependencies(session.clone(), clock.clone(), ids.clone());
    let id = ids.next_id("job");
    let job = NewJob {
        id: id.clone(),
        queue: "app".into(),
        job_type: "probe".into(),
        payload_ref: "{}".into(),
        priority: 0,
        max_attempts: 3,
        idempotency_key: "request-1".into(),
        correlation_id: "c".into(),
        causation_id: "c".into(),
        trace_id: "t".into(),
        input_provenance: None,
        placement: Default::default(),
        scheduled_at: clock.now(),
        backoff_policy: Default::default(),
    };
    // The underlying store's enqueue transaction commits but loses its reply.
    faults.arm(SqlFault::LostAck);
    let error = runtime.enqueue(job).await.unwrap_err();
    assert!(error.to_string().contains("lost commit ack"), "{error}");
    drop(runtime);
    let recovered = SqliteRuntime::with_dependencies(session, clock.clone(), ids.clone());
    let jobs = recovered
        .job_store
        .list_by_state(JobState::Enqueued)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, id);
    assert_eq!(jobs[0].idempotency_key, "request-1");
    assert_ne!(ids.next_id("job"), id);
}
