//! A handler that outlives the 30 second job lease must stay leased until it
//! finishes, aborts, or is cancelled. Published 0.16.0 does not renew the lease,
//! so a 32 second success leaves the job Running under an expired lease and a
//! second poll can take it. The clock here is virtual. Cluster-node heartbeats
//! are a different store and must not move with the job lease.
#![allow(clippy::disallowed_methods)]
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use tokio::sync::Notify;

use stasis::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
use stasis::application::runtime::job_context::JobContext;
use stasis::application::runtime::runtime_factory::{RuntimeBackend, RuntimeComposition};
use stasis::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
use stasis::domain::errors::Result;
use stasis::domain::runtime::cluster_node::{ClusterNodeRole, NewClusterNode};
use stasis::domain::runtime::job::{BackoffPolicy, Job, JobState, NewJob};
use stasis::domain::runtime::job_attempt::JobAttemptOutcome;
use stasis::domain::runtime::placement::PlacementConstraints;
use stasis::infrastructure::runtime::in_memory_cluster_node_store::InMemoryClusterNodeStore;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::ports::outbound::runtime::cluster_node_store::ClusterNodeStore;
use stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use stasis::ports::outbound::runtime::job_store::JobStore;

struct TestClock(std::sync::Mutex<DateTime<Utc>>);

impl TestClock {
    fn new(now: DateTime<Utc>) -> Self {
        Self(std::sync::Mutex::new(now))
    }

    fn set(&self, now: DateTime<Utc>) {
        *self.0.lock().expect("clock") = now;
    }
}

impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().expect("clock")
    }
}

fn start() -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000, 0).expect("epoch")
}

struct HoldHandler {
    started: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl JobHandler for HoldHandler {
    fn job_type(&self) -> &'static str {
        "lease.hold"
    }

    async fn execute(&self, _job: &Job) -> Result<JobExecutionOutcome> {
        Ok(JobExecutionOutcome::FatalFailure {
            message: "lease.hold requires a job context".into(),
            execution_id: None,
            diagnostics: None,
        })
    }

    async fn execute_with_context(
        &self,
        _job: &Job,
        _ctx: JobContext,
    ) -> Result<JobExecutionOutcome> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let label = if call == 0 {
            self.started.notify_one();
            self.release.notified().await;
            "original"
        } else {
            "recovered"
        };
        Ok(JobExecutionOutcome::Success {
            output_provenance: None,
            execution_id: None,
            diagnostics: Some(label.to_string()),
        })
    }
}

struct Fixture {
    runtime: stasis::application::runtime::in_memory_runtime::InMemoryRuntime,
    clock: Arc<TestClock>,
    nodes: Arc<InMemoryClusterNodeStore>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
}

#[cfg_attr(
    not(any(feature = "sqlite", feature = "surreal")),
    allow(irrefutable_let_patterns)
)]
async fn fixture(now: DateTime<Utc>) -> Fixture {
    let clock = Arc::new(TestClock::new(now));
    let nodes = Arc::new(InMemoryClusterNodeStore::default());
    let node_at = now - ChronoDuration::seconds(3600);
    nodes
        .register(NewClusterNode {
            node_id: "node-a".into(),
            role: ClusterNodeRole::Worker,
            region: "local".into(),
            queue_ownership: vec!["default".into()],
            capability_tags: Vec::new(),
            heartbeat_at: node_at,
            lease_ttl_seconds: 30,
            metadata: None,
        })
        .await
        .expect("register node");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .with_clock(clock.clone())
        .with_cluster_node_store(nodes.clone() as Arc<dyn ClusterNodeStore>)
        .build()
        .await
        .expect("runtime");
    let RuntimeComposition::InMemory(runtime) = runtime else {
        panic!("expected in-memory runtime");
    };
    runtime
        .register_handler(HoldHandler {
            started: started.clone(),
            release: release.clone(),
            calls: calls.clone(),
        })
        .expect("handler");
    Fixture {
        runtime,
        clock,
        nodes,
        started,
        release,
        calls,
    }
}

fn hold_job(id: &str, when: DateTime<Utc>) -> NewJob {
    NewJob {
        id: id.into(),
        queue: "default".into(),
        job_type: "lease.hold".into(),
        payload_ref: "hold".into(),
        priority: 100,
        max_attempts: 3,
        idempotency_key: format!("idem-{id}"),
        correlation_id: id.into(),
        causation_id: "test".into(),
        trace_id: format!("trace-{id}"),
        input_provenance: None,
        placement: PlacementConstraints::default(),
        scheduled_at: when,
        backoff_policy: BackoffPolicy::default(),
    }
}

async fn advance(clock: &TestClock, when: DateTime<Utc>, seconds: u64) {
    clock.set(when);
    tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

fn diagnostics_of(job_attempts: &[stasis::domain::runtime::job_attempt::JobAttempt]) -> String {
    job_attempts
        .iter()
        .filter(|attempt| attempt.outcome == JobAttemptOutcome::Succeeded)
        .filter_map(|attempt| attempt.diagnostics.clone())
        .next()
        .unwrap_or_default()
}

#[tokio::test(start_paused = true)]
async fn long_model_call_keeps_its_lease_while_a_second_worker_polls() {
    let origin = start();
    let fix = fixture(origin).await;
    let node_before = fix.nodes.get("node-a").await.unwrap().unwrap().heartbeat_at;
    fix.runtime
        .enqueue(hold_job("job-renew", origin))
        .await
        .unwrap();
    let worker = fix.runtime.clone();
    let running = tokio::spawn(async move {
        worker
            .process_once("default", "worker-old", origin)
            .await
            .expect("old worker")
    });
    fix.started.notified().await;

    let renewed_at = origin + ChronoDuration::seconds(11);
    advance(&fix.clock, renewed_at, 11).await;
    let job = fix
        .runtime
        .job_store
        .get("job-renew")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Running);
    assert_eq!(job.lease_owner.as_deref(), Some("worker-old"));
    assert_eq!(job.heartbeat_at, Some(renewed_at));
    assert_eq!(
        job.lease_expires_at,
        Some(renewed_at + ChronoDuration::seconds(30))
    );
    let node_after = fix.nodes.get("node-a").await.unwrap().unwrap().heartbeat_at;
    assert_eq!(node_before, node_after);

    fix.clock.set(origin + ChronoDuration::seconds(31));
    let stolen = fix
        .runtime
        .process_once(
            "default",
            "worker-new",
            origin + ChronoDuration::seconds(31),
        )
        .await
        .unwrap();
    assert!(
        stolen.is_none(),
        "a second worker took the job during the call: {stolen:?}"
    );
    let job = fix
        .runtime
        .job_store
        .get("job-renew")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Running);
    assert_eq!(job.lease_owner.as_deref(), Some("worker-old"));

    fix.release.notify_one();
    let finished = running.await.unwrap().unwrap();
    assert_eq!(finished.as_str(), "job-renew");
    let job = fix
        .runtime
        .job_store
        .get("job-renew")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    let attempts = fix
        .runtime
        .job_attempt_store
        .list_by_job_id("job-renew")
        .await
        .unwrap();
    assert_eq!(diagnostics_of(&attempts), "original");
    assert_eq!(fix.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn aborted_worker_is_recovered_by_the_next_poll() {
    let origin = start();
    let fix = fixture(origin).await;
    fix.runtime
        .enqueue(hold_job("job-loss", origin))
        .await
        .unwrap();
    let worker = fix.runtime.clone();
    let running =
        tokio::spawn(async move { worker.process_once("default", "worker-old", origin).await });
    fix.started.notified().await;
    running.abort();
    let _ = running.await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    let later = origin + ChronoDuration::seconds(31);
    fix.clock.set(later);
    let recovered = fix
        .runtime
        .process_once("default", "worker-new", later)
        .await
        .unwrap();
    assert!(recovered.is_none());
    let job = fix
        .runtime
        .job_store
        .get("job-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Enqueued);
    assert!(
        job.last_error
            .as_deref()
            .unwrap_or("")
            .contains("lease expired")
    );
    let due = job.scheduled_at;
    fix.clock.set(due);
    let taken = fix
        .runtime
        .process_once("default", "worker-new", due)
        .await
        .unwrap();
    assert_eq!(taken.as_deref(), Some("job-loss"));
    let job = fix
        .runtime
        .job_store
        .get("job-loss")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(job.lease_owner, None);
    let attempts = fix
        .runtime
        .job_attempt_store
        .list_by_job_id("job-loss")
        .await
        .unwrap();
    assert_eq!(diagnostics_of(&attempts), "recovered");
}

#[tokio::test(start_paused = true)]
async fn late_commit_by_the_expired_owner_does_not_overwrite_recovery() {
    let origin = start();
    let fix = fixture(origin).await;
    fix.runtime
        .enqueue(hold_job("job-late", origin))
        .await
        .unwrap();
    let worker = fix.runtime.clone();
    let running = tokio::spawn(async move {
        worker
            .process_once("default", "worker-old", origin)
            .await
            .expect("old worker")
    });
    fix.started.notified().await;

    let later = origin + ChronoDuration::seconds(31);
    fix.clock.set(later);
    assert!(
        fix.runtime
            .process_once("default", "worker-new", later)
            .await
            .unwrap()
            .is_none()
    );
    let job = fix
        .runtime
        .job_store
        .get("job-late")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Enqueued);
    let due = job.scheduled_at;
    fix.clock.set(due);
    let taken = fix
        .runtime
        .process_once("default", "worker-new", due)
        .await
        .unwrap();
    assert_eq!(taken.as_deref(), Some("job-late"));
    let attempts = fix
        .runtime
        .job_attempt_store
        .list_by_job_id("job-late")
        .await
        .unwrap();
    assert_eq!(diagnostics_of(&attempts), "recovered");

    advance(&fix.clock, due + ChronoDuration::seconds(11), 11).await;
    let attempts = fix
        .runtime
        .job_attempt_store
        .list_by_job_id("job-late")
        .await
        .unwrap();
    assert_eq!(diagnostics_of(&attempts), "recovered");

    fix.release.notify_one();
    let old = running.await.unwrap().unwrap();
    assert_eq!(old.as_str(), "job-late");
    let job = fix
        .runtime
        .job_store
        .get("job-late")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(job.lease_owner, None);
    let attempts = fix
        .runtime
        .job_attempt_store
        .list_by_job_id("job-late")
        .await
        .unwrap();
    assert_eq!(diagnostics_of(&attempts), "recovered");
}

#[tokio::test(start_paused = true)]
async fn cancellation_does_not_extend_the_job_lease() {
    let origin = start();
    let fix = fixture(origin).await;
    fix.runtime
        .enqueue(hold_job("job-cancel", origin))
        .await
        .unwrap();
    let worker = fix.runtime.clone();
    let running = tokio::spawn(async move {
        worker
            .process_once("default", "worker-old", origin)
            .await
            .expect("old worker")
    });
    fix.started.notified().await;
    assert!(fix.runtime.cancel("job-cancel").await.unwrap());
    let canceled = fix
        .runtime
        .job_store
        .get("job-cancel")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(canceled.state, JobState::Canceled);
    assert_eq!(canceled.lease_expires_at, None);

    advance(&fix.clock, origin + ChronoDuration::seconds(11), 11).await;
    let canceled = fix
        .runtime
        .job_store
        .get("job-cancel")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(canceled.state, JobState::Canceled);
    assert_eq!(canceled.lease_owner, None);
    assert_eq!(canceled.lease_expires_at, None);

    fix.release.notify_one();
    let _ = running.await.unwrap().unwrap();
    let canceled = fix
        .runtime
        .job_store
        .get("job-cancel")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(canceled.state, JobState::Canceled);
    assert_eq!(canceled.lease_expires_at, None);
    let attempts = fix
        .runtime
        .job_attempt_store
        .list_by_job_id("job-cancel")
        .await
        .unwrap();
    assert!(diagnostics_of(&attempts).is_empty());
}
