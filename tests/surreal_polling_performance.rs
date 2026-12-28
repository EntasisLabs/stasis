#![cfg(feature = "surreal-native")]
#![allow(clippy::disallowed_methods)]

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde_json::Value;
use stasis::application::composition::runtime_composition::{
    RuntimeBackend, RuntimeComposition, RuntimeFactory,
};
use stasis::application::runtime::execution_commit::{
    CommitResult, ExecutionGrant, ExecutionReceipt,
};
use stasis::application::runtime::in_memory_runtime::{JobExecutionOutcome, JobHandler};
use stasis::application::runtime::job_lifecycle::JobLifecycleEvent;
use stasis::application::runtime::store_runtime::StoreRuntime;
use stasis::application::runtime::surreal_runtime::SurrealRuntime;
use stasis::domain::errors::{Result, StasisError};
use stasis::domain::runtime::job::{BackoffPolicy, Job, JobState, NewJob};
use stasis::domain::runtime::placement::WorkerCapabilities;
use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use stasis::infrastructure::runtime::noop_runtime_metrics::NoopRuntimeMetrics;
use stasis::infrastructure::runtime::surreal_durable_wait_store::SurrealDurableWaitStore;
use stasis::infrastructure::runtime::surreal_inbound_trigger_store::SurrealInboundTriggerStore;
use stasis::infrastructure::runtime::surreal_job_attempt_store::SurrealJobAttemptStore;
use stasis::infrastructure::runtime::surreal_job_continuation_store::SurrealJobContinuationStore;
use stasis::infrastructure::runtime::surreal_job_store::SurrealJobStore;
use stasis::infrastructure::runtime::surreal_outbox_store::SurrealOutboxStore;
use stasis::infrastructure::runtime::surreal_recurring_store::SurrealRecurringStore;
use stasis::infrastructure::runtime::surreal_resource_lease_store::SurrealResourceLeaseStore;
use stasis::infrastructure::runtime::system_clock::SystemClock;
use stasis::infrastructure::telemetry::NoopRuntimeTracing;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::ports::outbound::runtime::job_store::JobStore;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use tokio::sync::Notify;

async fn mem_db(ns: &str, name: &str) -> Surreal<Any> {
    let db = Surreal::<Any>::init();
    db.connect("mem://").await.expect("surreal mem");
    db.use_ns(ns).use_db(name).await.expect("use ns/db");
    db
}

fn sample_job(id: &str, queue: &str, scheduled_at: DateTime<Utc>) -> NewJob {
    NewJob {
        id: id.into(),
        queue: queue.into(),
        job_type: "perf.noop".into(),
        payload_ref: "{}".into(),
        priority: 0,
        max_attempts: 3,
        idempotency_key: format!("idem-{id}"),
        correlation_id: id.into(),
        causation_id: "test".into(),
        trace_id: id.into(),
        input_provenance: None,
        placement: Default::default(),
        scheduled_at,
        backoff_policy: BackoffPolicy {
            base_delay_seconds: 0,
            max_delay_seconds: 0,
        },
    }
}

struct TestClock(Mutex<DateTime<Utc>>);

impl TestClock {
    fn new(now: DateTime<Utc>) -> Self {
        Self(Mutex::new(now))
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

#[derive(Default)]
struct StoreCounters {
    lease_due: AtomicU64,
    list_expired_leases: AtomicU64,
    pending_lifecycle: AtomicU64,
    recover_execution: AtomicU64,
    commit_execution: AtomicU64,
}

#[derive(Clone)]
struct CountingJobStore {
    inner: SurrealJobStore,
    counters: Arc<StoreCounters>,
    block_first_expired_scan: Arc<AtomicBool>,
    expired_scan_started: Arc<Notify>,
    expired_scan_release: Arc<Notify>,
}

impl CountingJobStore {
    fn new(inner: SurrealJobStore) -> (Self, Arc<StoreCounters>) {
        let counters = Arc::new(StoreCounters::default());
        (
            Self {
                inner,
                counters: counters.clone(),
                block_first_expired_scan: Arc::new(AtomicBool::new(false)),
                expired_scan_started: Arc::new(Notify::new()),
                expired_scan_release: Arc::new(Notify::new()),
            },
            counters,
        )
    }
}

#[async_trait]
impl JobStore for CountingJobStore {
    fn set_backoff_seed(&self, seed: u64) {
        self.inner.set_backoff_seed(seed);
    }
    async fn pending_lifecycle(&self) -> Result<Vec<(String, ExecutionReceipt)>> {
        self.counters
            .pending_lifecycle
            .fetch_add(1, Ordering::Relaxed);
        self.inner.pending_lifecycle().await
    }
    async fn mark_lifecycle_delivered(&self, key: &str, digest: &str) -> Result<()> {
        self.inner.mark_lifecycle_delivered(key, digest).await
    }
    async fn insert(&self, job: Job) -> Result<()> {
        self.inner.insert(job).await
    }
    async fn commit_execution(
        &self,
        snapshot: &Job,
        outcome: JobExecutionOutcome,
    ) -> Result<CommitResult> {
        self.counters
            .commit_execution
            .fetch_add(1, Ordering::Relaxed);
        self.inner.commit_execution(snapshot, outcome).await
    }
    async fn recover_execution(&self, snapshot: &Job) -> Result<CommitResult> {
        self.counters
            .recover_execution
            .fetch_add(1, Ordering::Relaxed);
        self.inner.recover_execution(snapshot).await
    }
    async fn heartbeat_granted(
        &self,
        grant: &ExecutionGrant,
        now: DateTime<Utc>,
        lease_seconds: i64,
        progress: Option<String>,
    ) -> Result<()> {
        self.inner
            .heartbeat_granted(grant, now, lease_seconds, progress)
            .await
    }
    async fn cancel_execution(&self, job_id: &str) -> Result<Option<Job>> {
        self.inner.cancel_execution(job_id).await
    }
    async fn save(&self, job: Job) -> Result<()> {
        self.inner.save(job).await
    }
    async fn get(&self, id: &str) -> Result<Option<Job>> {
        self.inner.get(id).await
    }
    async fn lease_due(
        &self,
        queue: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
        worker: &WorkerCapabilities,
    ) -> Result<Option<Job>> {
        self.counters.lease_due.fetch_add(1, Ordering::Relaxed);
        self.inner
            .lease_due(queue, worker_id, now, lease_seconds, worker)
            .await
    }
    async fn heartbeat(
        &self,
        job_id: &str,
        worker_id: &str,
        now: DateTime<Utc>,
        lease_seconds: i64,
    ) -> Result<()> {
        self.inner
            .heartbeat(job_id, worker_id, now, lease_seconds)
            .await
    }
    async fn list_by_state(&self, state: JobState) -> Result<Vec<Job>> {
        self.inner.list_by_state(state).await
    }
    async fn list_expired_leases(&self, now: DateTime<Utc>) -> Result<Vec<Job>> {
        self.counters
            .list_expired_leases
            .fetch_add(1, Ordering::Relaxed);
        if self.block_first_expired_scan.swap(false, Ordering::SeqCst) {
            self.expired_scan_started.notify_one();
            self.expired_scan_release.notified().await;
        }
        self.inner.list_expired_leases(now).await
    }
    async fn delete(&self, id: &str) -> Result<bool> {
        self.inner.delete(id).await
    }
    async fn prune_terminal_before(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        self.inner.prune_terminal_before(cutoff).await
    }
    async fn delete_steps(&self, job_id: &str) -> Result<()> {
        self.inner.delete_steps(job_id).await
    }
    async fn observe_cleanup(
        &self,
        grant: &ExecutionGrant,
        observation: String,
    ) -> Result<CommitResult> {
        self.inner.observe_cleanup(grant, observation).await
    }
}

struct CountingHandler {
    executed: Arc<AtomicUsize>,
    lifecycle_events: Arc<AtomicUsize>,
    seen_jobs: Arc<Mutex<std::collections::HashSet<String>>>,
}

impl CountingHandler {
    fn new() -> Self {
        Self {
            executed: Arc::new(AtomicUsize::new(0)),
            lifecycle_events: Arc::new(AtomicUsize::new(0)),
            seen_jobs: Arc::new(Mutex::new(std::collections::HashSet::new())),
        }
    }
}

#[async_trait]
impl JobHandler for CountingHandler {
    fn job_type(&self) -> &'static str {
        "perf.noop"
    }

    async fn execute(&self, job: &Job) -> Result<JobExecutionOutcome> {
        self.executed.fetch_add(1, Ordering::SeqCst);
        let inserted = self.seen_jobs.lock().unwrap().insert(job.id.clone());
        if !inserted {
            return Err(StasisError::PortFailure(format!(
                "duplicate execution of job {}",
                job.id
            )));
        }
        Ok(JobExecutionOutcome::Success {
            output_provenance: None,
            execution_id: None,
            diagnostics: None,
        })
    }

    async fn on_lifecycle_committed(
        &self,
        _job: &Job,
        _event: &JobLifecycleEvent,
        _idempotency_key: &str,
    ) -> Result<()> {
        self.lifecycle_events.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn concurrent_cold_startup_initializes_once_per_store_lifecycle() {
    let db = mem_db("perf_init", "cold_concurrent").await;
    let store = SurrealJobStore::new(db);
    assert!(!store.is_execution_schema_initialized());
    assert_eq!(store.schema_initialization_count(), 0);

    let now = Utc::now();
    let mut handles = Vec::new();
    for idx in 0..70 {
        let cloned = store.clone();
        handles.push(tokio::spawn(async move {
            match idx % 3 {
                0 => {
                    let leased = cloned
                        .lease_due(
                            "q",
                            &format!("w-{idx}"),
                            now,
                            30,
                            &WorkerCapabilities::any(),
                        )
                        .await
                        .unwrap();
                    assert!(leased.is_none());
                }
                1 => {
                    let expired = cloned.list_expired_leases(now).await.unwrap();
                    assert!(expired.is_empty());
                }
                _ => {
                    let pending = cloned.pending_lifecycle().await.unwrap();
                    assert!(pending.is_empty());
                }
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert!(store.is_execution_schema_initialized());
    assert_eq!(
        store.schema_initialization_count(),
        1,
        "70 concurrent cold-start operations across cloned handles must run schema init exactly once"
    );
}

#[tokio::test]
async fn warm_worker_polling_runs_zero_schema_or_migration_statements() {
    let composition = RuntimeFactory::build(RuntimeBackend::surreal_mem("perf_init", "warm_poll"))
        .await
        .expect("factory build");
    let RuntimeComposition::Surreal(rt) = composition else {
        panic!("expected surreal runtime");
    };

    // Startup lifecycle already initialized the schema once.
    assert!(rt.job_store.is_execution_schema_initialized());
    assert_eq!(rt.job_store.schema_initialization_count(), 1);

    let queues = ["q-a", "q-b", "q-c"];
    let mut handles = Vec::new();
    for idx in 0..70 {
        let rt = rt.clone();
        handles.push(tokio::spawn(async move {
            let wid = format!("w-{idx}");
            for q in queues {
                assert!(rt.process_once_now(q, &wid).await.unwrap().is_none());
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(
        rt.job_store.schema_initialization_count(),
        1,
        "210 warm worker polls must execute zero additional schema-definition or migration statements"
    );
}

#[tokio::test]
async fn failed_and_cancelled_initialization_is_retryable() {
    let db = mem_db("perf_init", "retry_failed").await;
    // Inject conflicting legacy state so reconciliation fails.
    db.query(
        "CREATE job:conflict SET job_id = 'conflict', queue = 'default', job_type = 'work', \
         payload_ref = '{}', state = 'succeeded', priority = 0, attempts = 1, max_attempts = 3, \
         backoff_policy = { base_delay_seconds: 1, max_delay_seconds: 10 }, \
         idempotency_key = 'conflict', correlation_id = 'c', causation_id = 'c', trace_id = 't', \
         sttp_input_node_id = '', execution_epoch = 1, version = 1, incarnation = 0, \
         terminal_cycle = 0, scheduled_at = time::now(), finished_at = time::now(); \
         CREATE job_execution_receipt:r SET receipt_id = 'r', job_id = 'conflict', \
         owner = 'worker', epoch = 1, version = 1, digest = 'd', receipt_json = '{}', delivered = true;",
    )
    .await
    .unwrap()
    .check()
    .unwrap();

    let store = SurrealJobStore::new(db.clone());
    let err = store
        .lease_due("default", "w1", Utc::now(), 30, &WorkerCapabilities::any())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("terminal cycle 0"), "unexpected error: {err}");
    assert!(!store.is_execution_schema_initialized());
    assert_eq!(store.schema_initialization_count(), 1);

    // Resolve the conflict and verify lazy initialization retries and succeeds.
    db.query("UPDATE job:conflict SET terminal_cycle = 1;")
        .await
        .unwrap()
        .check()
        .unwrap();

    assert!(
        store
            .lease_due("default", "w1", Utc::now(), 30, &WorkerCapabilities::any())
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.is_execution_schema_initialized());
    assert_eq!(store.schema_initialization_count(), 2);

    // Subsequent calls do not re-run initialization.
    assert!(
        store
            .lease_due("default", "w1", Utc::now(), 30, &WorkerCapabilities::any())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(store.schema_initialization_count(), 2);

    // Cancelled initialization future (dropped after first poll) remains retryable.
    let db2 = mem_db("perf_init", "retry_cancelled").await;
    let store2 = SurrealJobStore::new(db2);
    {
        let mut fut = Box::pin(store2.ensure_execution_schema_initialized());
        let waker = futures_util::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let _ = fut.as_mut().poll(&mut cx);
        // Drop `fut` without completing.
    }
    store2.ensure_execution_schema_initialized().await.unwrap();
    assert!(store2.is_execution_schema_initialized());
}

#[tokio::test]
async fn independent_databases_namespaces_and_custom_tables_isolate_initialization() {
    let db_a = mem_db("ns_a", "db_a").await;
    let db_b = mem_db("ns_b", "db_b").await;
    let store_a = SurrealJobStore::new(db_a.clone());
    let store_b = SurrealJobStore::new(db_b.clone());

    store_a.ensure_execution_schema_initialized().await.unwrap();
    assert!(store_a.is_execution_schema_initialized());
    assert!(!store_b.is_execution_schema_initialized());
    assert_eq!(store_a.schema_initialization_count(), 1);
    assert_eq!(store_b.schema_initialization_count(), 0);

    store_b.ensure_execution_schema_initialized().await.unwrap();
    assert_eq!(store_b.schema_initialization_count(), 1);

    // Custom tables on the same database initialize independently.
    let custom_a = SurrealJobStore::with_table(db_a.clone(), "custom_jobs_a");
    let custom_b = SurrealJobStore::with_table(db_a.clone(), "custom_jobs_b");
    custom_a
        .insert(sample_job("ca-1", "q", Utc::now()).into_job())
        .await
        .unwrap();
    assert!(custom_a.is_execution_schema_initialized());
    assert!(!custom_b.is_execution_schema_initialized());
    custom_b
        .insert(sample_job("cb-1", "q", Utc::now()).into_job())
        .await
        .unwrap();
    assert_eq!(custom_a.schema_initialization_count(), 1);
    assert_eq!(custom_b.schema_initialization_count(), 1);
    assert!(custom_a.get("ca-1").await.unwrap().is_some());
    assert!(custom_a.get("cb-1").await.unwrap().is_none());
    assert!(custom_b.get("cb-1").await.unwrap().is_some());
}

#[tokio::test]
async fn explicit_migration_and_reconciliation_still_runs_after_lazy_init() {
    let db = mem_db("perf_init", "explicit_reconcile").await;
    let store = SurrealJobStore::new(db.clone());
    store
        .insert(sample_job("j1", "default", Utc::now()).into_job())
        .await
        .unwrap();
    assert_eq!(store.schema_initialization_count(), 1);

    // Simulate legacy row written out-of-band after lazy initialization already ran.
    db.query("UPDATE job:j1 SET incarnation = NONE;")
        .await
        .unwrap()
        .check()
        .unwrap();
    store.initialize_execution_schema().await.unwrap();
    assert_eq!(store.schema_initialization_count(), 2);

    let upgraded = store.get("j1").await.unwrap().unwrap();
    assert!(upgraded.incarnation > 0);
}

#[tokio::test]
async fn recovery_operations_initialize_schema_on_fresh_db() {
    // 1. Fresh DB calling recover_stale before any insert or explicit init.
    let db1 = mem_db("perf_recover", "fresh_rt").await;
    let rt1 = SurrealRuntime::new(db1);
    let report = rt1.recover_stale_now().await.unwrap();
    assert_eq!((report.recovered, report.dead_lettered), (0, 0));
    assert!(rt1.job_store.is_execution_schema_initialized());
    assert_eq!(rt1.job_store.schema_initialization_count(), 1);

    // 2. Fresh DB calling pending_lifecycle directly.
    let db2 = mem_db("perf_recover", "fresh_lc").await;
    let store2 = SurrealJobStore::new(db2);
    assert!(store2.pending_lifecycle().await.unwrap().is_empty());
    assert!(store2.is_execution_schema_initialized());
    assert_eq!(store2.schema_initialization_count(), 1);

    // 3. Fresh DB with legacy epoch-0 running row: recover_stale upgrades it cleanly.
    let db3 = mem_db("perf_recover", "legacy_recover").await;
    db3.query(
        "CREATE job:legacy SET job_id = 'legacy', queue = 'default', job_type = 'perf.noop', \
         payload_ref = '{}', state = 'running', priority = 0, attempts = 1, max_attempts = 3, \
         backoff_policy = { base_delay_seconds: 0, max_delay_seconds: 0 }, \
         idempotency_key = 'legacy', correlation_id = 'c', causation_id = 'c', trace_id = 't', \
         sttp_input_node_id = '', execution_epoch = 0, version = 0, incarnation = 0, \
         terminal_cycle = 0, wakeup_pending = false, lease_owner = 'old', \
         lease_expires_at = time::now() - 10s, heartbeat_at = time::now(), \
         scheduled_at = time::now(), started_at = time::now();",
    )
    .await
    .unwrap()
    .check()
    .unwrap();
    let rt3 = SurrealRuntime::new(db3);
    rt3.recover_stale_now().await.unwrap();
    let job = rt3.job_store.get("legacy").await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Enqueued);
    assert!(job.incarnation > 0);
}

#[tokio::test]
async fn expired_lease_filtering_preserves_semantics_and_uses_index_plans() {
    let db = mem_db("perf_idx", "expired_semantics").await;
    let store = SurrealJobStore::new(db.clone());
    store.ensure_execution_schema_initialized().await.unwrap();

    let now = Utc::now();
    let past = now - ChronoDuration::seconds(30);
    let future = now + ChronoDuration::seconds(30);

    // Seed rows across all states and lease_expires_at edge cases (past, ==now, future, NONE, NULL, missing).
    db.query(
        r#"
        LET $base = {
            queue: 'q1', job_type: 'perf.noop', payload_ref: '{}', priority: 0,
            attempts: 0, max_attempts: 3,
            backoff_policy: { base_delay_seconds: 0, max_delay_seconds: 0 },
            correlation_id: 'c', causation_id: 'c', trace_id: 't', sttp_input_node_id: '',
            execution_epoch: 1, version: 1, incarnation: 1, terminal_cycle: 1,
            wakeup_pending: false, scheduled_at: $past
        };
        CREATE job:a_leased_past CONTENT object::extend($base, { job_id: 'a_leased_past', idempotency_key: 'a_leased_past', state: 'leased', lease_owner: 'w', lease_expires_at: $past });
        CREATE job:b_leased_eq CONTENT object::extend($base, { job_id: 'b_leased_eq', idempotency_key: 'b_leased_eq', state: 'leased', lease_owner: 'w', lease_expires_at: $now });
        CREATE job:c_leased_future CONTENT object::extend($base, { job_id: 'c_leased_future', idempotency_key: 'c_leased_future', state: 'leased', lease_owner: 'w', lease_expires_at: $future });
        CREATE job:d_leased_none CONTENT object::extend($base, { job_id: 'd_leased_none', idempotency_key: 'd_leased_none', state: 'leased', lease_owner: 'w', lease_expires_at: NONE });
        CREATE job:e_leased_null CONTENT object::extend($base, { job_id: 'e_leased_null', idempotency_key: 'e_leased_null', state: 'leased', lease_owner: 'w', lease_expires_at: NULL });
        CREATE job:f_leased_missing CONTENT object::extend($base, { job_id: 'f_leased_missing', idempotency_key: 'f_leased_missing', state: 'leased', lease_owner: 'w' });
        CREATE job:g_running_past CONTENT object::extend($base, { job_id: 'g_running_past', idempotency_key: 'g_running_past', state: 'running', lease_owner: 'w', lease_expires_at: $past });
        CREATE job:h_running_eq CONTENT object::extend($base, { job_id: 'h_running_eq', idempotency_key: 'h_running_eq', state: 'running', lease_owner: 'w', lease_expires_at: $now });
        CREATE job:i_running_none CONTENT object::extend($base, { job_id: 'i_running_none', idempotency_key: 'i_running_none', state: 'running', lease_owner: 'w', lease_expires_at: NONE });
        CREATE job:j_enqueued_past CONTENT object::extend($base, { job_id: 'j_enqueued_past', idempotency_key: 'j_enqueued_past', state: 'enqueued', lease_expires_at: $past });
        CREATE job:k_succeeded_past CONTENT object::extend($base, { job_id: 'k_succeeded_past', idempotency_key: 'k_succeeded_past', state: 'succeeded', lease_expires_at: $past });
        CREATE job:l_failed_past CONTENT object::extend($base, { job_id: 'l_failed_past', idempotency_key: 'l_failed_past', state: 'failed', lease_expires_at: $past });
        CREATE job:m_dead_past CONTENT object::extend($base, { job_id: 'm_dead_past', idempotency_key: 'm_dead_past', state: 'dead_letter', lease_expires_at: $past });
        CREATE job:n_canceled_past CONTENT object::extend($base, { job_id: 'n_canceled_past', idempotency_key: 'n_canceled_past', state: 'canceled', lease_expires_at: $past });
        "#,
    )
    .bind(("past", past))
    .bind(("now", now))
    .bind(("future", future))
    .await
    .unwrap()
    .check()
    .unwrap();

    let expired = store.list_expired_leases(now).await.unwrap();
    let ids: Vec<String> = expired.into_iter().map(|j| j.id).collect();
    assert_eq!(
        ids,
        vec![
            "a_leased_past",
            "b_leased_eq",
            "g_running_past",
            "h_running_eq"
        ]
    );

    // Verify EXPLAIN FULL plans use IndexScan on all hot polling/recovery queries.
    let checks = [
        (
            "expired_leased",
            "SELECT * FROM type::table($table) WHERE state = 'leased' AND lease_expires_at IS NOT NONE AND lease_expires_at IS NOT NULL AND lease_expires_at <= $now EXPLAIN FULL",
            "idx_job_state_lease_expires",
        ),
        (
            "expired_running",
            "SELECT * FROM type::table($table) WHERE state = 'running' AND lease_expires_at IS NOT NONE AND lease_expires_at IS NOT NULL AND lease_expires_at <= $now EXPLAIN FULL",
            "idx_job_state_lease_expires",
        ),
        (
            "lease_due",
            "SELECT job_id, scheduled_at, priority FROM type::table($table) WHERE queue = $queue AND state = 'enqueued' AND scheduled_at <= $now AND (lease_expires_at = NONE OR lease_expires_at <= $now) ORDER BY scheduled_at ASC, priority ASC LIMIT 16 EXPLAIN FULL",
            "idx_job_queue_state_sched",
        ),
        (
            "pending_lifecycle",
            "SELECT * FROM type::table($receipt_table) WHERE delivered = false EXPLAIN FULL",
            "idx_job_execution_receipt_delivered",
        ),
    ];

    for (name, sql, expected_index) in checks {
        let mut resp = db
            .query(sql)
            .bind(("table", "job".to_string()))
            .bind(("receipt_table", "job_execution_receipt".to_string()))
            .bind(("queue", "q1".to_string()))
            .bind(("now", now))
            .await
            .unwrap()
            .check()
            .unwrap();
        let plan: Vec<Value> = resp.take(0).unwrap();
        let plan_json = serde_json::to_string(&plan).unwrap();
        assert!(
            plan_json.contains("IndexScan") && plan_json.contains(expected_index),
            "query {name} did not use expected index {expected_index}: {plan_json}"
        );
        assert!(
            !plan_json.contains("TableScan"),
            "query {name} unexpectedly fell back to TableScan: {plan_json}"
        );
    }
}

#[tokio::test]
async fn existing_persisted_surrealkv_database_upgrades_and_backfills_indexes() {
    let tmp = std::env::temp_dir().join(format!(
        "stasis-upgrade-test-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let endpoint = format!("surrealkv://{}", tmp.display());
    let now = Utc::now();
    let past = now - ChronoDuration::seconds(30);

    // Step 1: Populate a pre-upgrade persisted DB without indexes.
    {
        let db = Surreal::<Any>::init();
        db.connect(&endpoint).await.unwrap();
        db.use_ns("upgrade").use_db("persisted").await.unwrap();
        db.query(
            r#"
            DEFINE TABLE IF NOT EXISTS job SCHEMALESS;
            DEFINE TABLE IF NOT EXISTS job_execution_receipt SCHEMALESS;
            LET $base = {
                queue: 'default', job_type: 'perf.noop', payload_ref: '{}', priority: 0,
                attempts: 0, max_attempts: 3,
                backoff_policy: { base_delay_seconds: 0, max_delay_seconds: 0 },
                correlation_id: 'c', causation_id: 'c', trace_id: 't', sttp_input_node_id: '',
                execution_epoch: 1, version: 1, incarnation: 1, terminal_cycle: 1,
                wakeup_pending: false, scheduled_at: $past
            };
            CREATE job:done_hist CONTENT object::extend($base, { job_id: 'done_hist', idempotency_key: 'done_hist', state: 'succeeded', finished_at: $past });
            CREATE job:exp_run CONTENT object::extend($base, { job_id: 'exp_run', idempotency_key: 'exp_run', state: 'running', lease_owner: 'old', lease_expires_at: $past });
            CREATE job:run_missing CONTENT object::extend($base, { job_id: 'run_missing', idempotency_key: 'run_missing', state: 'running', lease_owner: 'old' });
            CREATE job:due_job CONTENT object::extend($base, { job_id: 'due_job', idempotency_key: 'due_job', state: 'enqueued', execution_epoch: 0, version: 0 });
            "#,
        )
        .bind(("past", past))
        .await
        .unwrap()
        .check()
        .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Step 2: Reopen via RuntimeFactory startup lifecycle (which creates indexes & upgrades).
    let composition = RuntimeFactory::build(RuntimeBackend::surreal_kv(
        tmp.to_string_lossy(),
        "upgrade",
        "persisted",
    ))
    .await
    .expect("upgrade open");
    let RuntimeComposition::Surreal(rt) = composition else {
        panic!("expected surreal runtime");
    };
    assert!(rt.job_store.is_execution_schema_initialized());
    assert_eq!(rt.job_store.schema_initialization_count(), 1);

    // Pre-existing expired job must be visible via the newly backfilled index, while missing-expiry is excluded.
    let expired = rt.job_store.list_expired_leases(now).await.unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].id, "exp_run");

    // Pre-existing enqueued job must be leasable via the newly backfilled index.
    let leased = rt
        .job_store
        .lease_due("default", "w1", now, 30, &WorkerCapabilities::any())
        .await
        .unwrap()
        .expect("due_job should be leased");
    assert_eq!(leased.id, "due_job");
    assert_eq!(rt.job_store.schema_initialization_count(), 1);

    drop(rt);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_workers_coalesce_automatic_recovery_preserving_guarantees() {
    let db = mem_db("perf_coalesce", "workers").await;
    let raw = SurrealJobStore::new(db.clone());
    raw.ensure_execution_schema_initialized().await.unwrap();

    let (counting_store, counters) = CountingJobStore::new(raw.clone());
    let clock = Arc::new(TestClock::new(
        DateTime::from_timestamp(1_750_000_000, 0).unwrap(),
    ));
    let rt = StoreRuntime::from_stores(
        counting_store.clone(),
        SurrealRecurringStore::new(db.clone()),
        SurrealOutboxStore::new(db.clone()),
        SurrealJobAttemptStore::new(db.clone()),
        SurrealDurableWaitStore::new(db.clone()),
        SurrealJobContinuationStore::new(db.clone()),
        SurrealInboundTriggerStore::new(db.clone()),
        SurrealResourceLeaseStore::new(db.clone()),
        clock.clone(),
        Arc::new(AtomicIdGenerator::new(1)),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    );
    let handler = Arc::new(CountingHandler::new());
    rt.register_handler(ArcHandler(handler.clone())).unwrap();

    // 1. 70 concurrent workers x 3 empty queues = 210 polls coalesce into 1 global recovery sweep.
    let queues = ["q1", "q2", "q3"];
    let mut handles = Vec::new();
    for i in 0..70 {
        let rt = rt.clone();
        handles.push(tokio::spawn(async move {
            let wid = format!("w-{i}");
            for q in queues {
                assert!(rt.process_once_now(q, &wid).await.unwrap().is_none());
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(counters.lease_due.load(Ordering::Relaxed), 210);
    assert_eq!(
        counters.list_expired_leases.load(Ordering::Relaxed),
        1,
        "210 concurrent idle polls at the same timestamp must coalesce into 1 expired-lease scan"
    );
    assert_eq!(
        counters.pending_lifecycle.load(Ordering::Relaxed),
        1,
        "210 concurrent idle polls must coalesce into 1 lifecycle replay check"
    );

    // 2. Explicit recover_stale ALWAYS runs immediately even within the auto-recovery interval.
    rt.recover_stale_now().await.unwrap();
    assert_eq!(counters.list_expired_leases.load(Ordering::Relaxed), 2);
    assert_eq!(counters.pending_lifecycle.load(Ordering::Relaxed), 2);

    // 3. Fake-clock advance triggers immediate recovery on the next process_once without wall-clock sleep.
    let next_tick = clock.now() + ChronoDuration::seconds(2);
    clock.set(next_tick);
    assert!(
        rt.process_once_now("q1", "w-clock")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(counters.list_expired_leases.load(Ordering::Relaxed), 3);

    // 4. Leader cancellation wakes waiting followers and allows a new leader to finish recovery cleanly.
    clock.set(clock.now() + ChronoDuration::seconds(2));
    counting_store
        .block_first_expired_scan
        .store(true, Ordering::SeqCst);
    let rt_leader = rt.clone();
    let leader = tokio::spawn(async move { rt_leader.process_once_now("q1", "w-leader").await });
    counting_store.expired_scan_started.notified().await;
    let rt_follower = rt.clone();
    let follower =
        tokio::spawn(async move { rt_follower.process_once_now("q1", "w-follower").await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    leader.abort();
    let _ = leader.await;
    let follower_res = tokio::time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("follower must not deadlock when leader is cancelled")
        .unwrap()
        .unwrap();
    assert!(follower_res.is_none());

    // 5. Active queues + expired leases + pending lifecycle with 70 concurrent workers (real clock for Surreal time::now()).
    let rt_live = StoreRuntime::from_stores(
        CountingJobStore::new(raw.clone()).0,
        SurrealRecurringStore::new(db.clone()),
        SurrealOutboxStore::new(db.clone()),
        SurrealJobAttemptStore::new(db.clone()),
        SurrealDurableWaitStore::new(db.clone()),
        SurrealJobContinuationStore::new(db.clone()),
        SurrealInboundTriggerStore::new(db.clone()),
        SurrealResourceLeaseStore::new(db.clone()),
        Arc::new(SystemClock),
        Arc::new(AtomicIdGenerator::new(1000)),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    );
    let live_handler = Arc::new(CountingHandler::new());
    rt_live
        .register_handler(ArcHandler(live_handler.clone()))
        .unwrap();

    for i in 0..12 {
        rt_live
            .enqueue(sample_job(
                &format!("act-{i}"),
                queues[i % 3],
                Utc::now() - ChronoDuration::seconds(1),
            ))
            .await
            .unwrap();
    }
    for i in 0..3 {
        let id = format!("exp-{i}");
        let q = queues[i % 3];
        rt_live
            .enqueue(sample_job(&id, q, Utc::now() - ChronoDuration::seconds(1)))
            .await
            .unwrap();
        let leased = raw
            .lease_due(q, "crashed", Utc::now(), 30, &WorkerCapabilities::any())
            .await
            .unwrap()
            .unwrap();
        let grant = ExecutionGrant::from_job(&leased).unwrap();
        raw.heartbeat_granted(&grant, Utc::now(), 0, None)
            .await
            .unwrap();
    }
    // Create 2 pending lifecycle receipts via direct commit without replay.
    for i in 0..2 {
        let id = format!("lc-{i}");
        rt_live
            .enqueue(sample_job(
                &id,
                "q3",
                Utc::now() - ChronoDuration::seconds(1),
            ))
            .await
            .unwrap();
        let leased = raw
            .lease_due(
                "q3",
                "crashed-lc",
                Utc::now(),
                30,
                &WorkerCapabilities::any(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            raw.commit_execution(
                &leased,
                JobExecutionOutcome::Success {
                    output_provenance: None,
                    execution_id: None,
                    diagnostics: None,
                },
            )
            .await
            .unwrap(),
            CommitResult::Committed
        );
    }

    let mut handles = Vec::new();
    for i in 0..70 {
        let rt = rt_live.clone();
        handles.push(tokio::spawn(async move {
            let wid = format!("w-{i}");
            for q in queues {
                let _ = rt.process_once_now(q, &wid).await.unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(
        live_handler.executed.load(Ordering::SeqCst),
        15,
        "all 12 active + 3 expired zero-delay-retry jobs must execute exactly once"
    );
    assert!(raw.pending_lifecycle().await.unwrap().is_empty());
    // 15 succeeded + 3 recovered-retry + 2 pre-existing pending receipts = 20 lifecycle deliveries.
    assert_eq!(live_handler.lifecycle_events.load(Ordering::SeqCst), 20);
}

struct ArcHandler(Arc<CountingHandler>);

#[async_trait]
impl JobHandler for ArcHandler {
    fn job_type(&self) -> &'static str {
        self.0.job_type()
    }
    async fn execute(&self, job: &Job) -> Result<JobExecutionOutcome> {
        self.0.execute(job).await
    }
    async fn on_lifecycle_committed(
        &self,
        job: &Job,
        event: &JobLifecycleEvent,
        idempotency_key: &str,
    ) -> Result<()> {
        self.0
            .on_lifecycle_committed(job, event, idempotency_key)
            .await
    }
}

fn read_process_cpu_seconds() -> f64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let Some(rparen) = stat.rfind(')') else {
        return 0.0;
    };
    let fields: Vec<&str> = stat[rparen + 2..].split_whitespace().collect();
    let utime: u64 = fields.get(11).and_then(|s| s.parse().ok()).unwrap_or(0);
    let stime: u64 = fields.get(12).and_then(|s| s.parse().ok()).unwrap_or(0);
    (utime + stime) as f64 / 100.0
}

fn percentile_ms(samples: &[f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn benchmark_70_workers_100k_history() {
    let tmp = std::env::temp_dir().join(format!(
        "stasis-bench-after-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let endpoint = format!("surrealkv://{}", tmp.display());
    println!("After SurrealKV endpoint: {endpoint}");

    let db = Surreal::<Any>::init();
    db.connect(&endpoint).await.unwrap();
    db.use_ns("bench").use_db("stasis").await.unwrap();

    // Seed 100,000 completed historical jobs BEFORE creating the runtime store so Phase 1
    // exercises concurrent cold startup over an existing 100k-job persisted database.
    let seed_start = Instant::now();
    let seed_store = SurrealJobStore::new(db.clone());
    seed_store.initialize_execution_schema().await.unwrap();

    let now = Utc::now();
    let finished_at = now - ChronoDuration::hours(1);
    let batch_size = 2000usize;
    let total_history = 100_000usize;

    #[derive(serde::Serialize, surrealdb_types::SurrealValue)]
    struct SeedBackoff {
        base_delay_seconds: i64,
        max_delay_seconds: i64,
    }
    #[derive(serde::Serialize, surrealdb_types::SurrealValue)]
    struct SeedJob {
        id: surrealdb_types::RecordId,
        job_id: String,
        queue: String,
        job_type: String,
        payload_ref: String,
        state: String,
        priority: i32,
        attempts: u32,
        max_attempts: u32,
        backoff_policy: SeedBackoff,
        idempotency_key: String,
        correlation_id: String,
        causation_id: String,
        trace_id: String,
        sttp_input_node_id: String,
        sttp_output_node_id: Option<String>,
        execution_epoch: u64,
        version: u64,
        incarnation: u64,
        terminal_cycle: u64,
        wakeup_pending: bool,
        lease_owner: Option<String>,
        lease_expires_at: Option<DateTime<Utc>>,
        heartbeat_at: Option<DateTime<Utc>>,
        scheduled_at: DateTime<Utc>,
        started_at: Option<DateTime<Utc>>,
        finished_at: Option<DateTime<Utc>>,
        last_error: Option<String>,
    }

    for chunk_start in (0..total_history).step_by(batch_size) {
        let mut batch = Vec::with_capacity(batch_size);
        for i in chunk_start..(chunk_start + batch_size).min(total_history) {
            let jid = format!("hist-{i:06}");
            let queue = match i % 3 {
                0 => "q-alpha",
                1 => "q-beta",
                _ => "q-gamma",
            };
            batch.push(SeedJob {
                id: surrealdb_types::RecordId::new("job", jid.clone()),
                job_id: jid.clone(),
                queue: queue.to_string(),
                job_type: "perf.noop".to_string(),
                payload_ref: "{}".to_string(),
                state: "succeeded".to_string(),
                priority: 0,
                attempts: 1,
                max_attempts: 3,
                backoff_policy: SeedBackoff {
                    base_delay_seconds: 0,
                    max_delay_seconds: 0,
                },
                idempotency_key: format!("idem-{jid}"),
                correlation_id: jid.clone(),
                causation_id: jid.clone(),
                trace_id: jid.clone(),
                sttp_input_node_id: String::new(),
                sttp_output_node_id: None,
                execution_epoch: 1,
                version: 2,
                incarnation: 1,
                terminal_cycle: 1,
                wakeup_pending: false,
                lease_owner: None,
                lease_expires_at: None,
                heartbeat_at: None,
                scheduled_at: finished_at,
                started_at: Some(finished_at),
                finished_at: Some(finished_at),
                last_error: None,
            });
        }
        db.query("INSERT INTO job $batch")
            .bind(("batch", batch))
            .await
            .unwrap()
            .check()
            .unwrap();
    }
    println!(
        "Seeded {total_history} historical jobs in {:.2}s",
        seed_start.elapsed().as_secs_f64()
    );

    let raw_store = SurrealJobStore::new(db.clone());
    let (counting_store, counters) = CountingJobStore::new(raw_store.clone());
    let rt = StoreRuntime::from_stores(
        counting_store,
        SurrealRecurringStore::new(db.clone()),
        SurrealOutboxStore::new(db.clone()),
        SurrealJobAttemptStore::new(db.clone()),
        SurrealDurableWaitStore::new(db.clone()),
        SurrealJobContinuationStore::new(db.clone()),
        SurrealInboundTriggerStore::new(db.clone()),
        SurrealResourceLeaseStore::new(db.clone()),
        Arc::new(SystemClock),
        Arc::new(AtomicIdGenerator::new(1_000_000)),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    );
    let handler = Arc::new(CountingHandler::new());
    rt.register_handler(ArcHandler(handler.clone())).unwrap();

    let queues = ["q-alpha", "q-beta", "q-gamma"];

    // Phase 1: Concurrent cold startup + 70 concurrent workers across 3 empty queues (apples-to-apples with baseline!)
    let q_before = raw_store.query_count();
    let init_before = raw_store.schema_initialization_count();
    let cpu_before = read_process_cpu_seconds();
    let wall_before = Instant::now();
    let latencies = Arc::new(Mutex::new(Vec::<f64>::new()));

    let mut handles = Vec::new();
    for worker_idx in 0..70 {
        let rt = rt.clone();
        let latencies = latencies.clone();
        let queue = queues[worker_idx % 3];
        handles.push(tokio::spawn(async move {
            let wid = format!("w-{worker_idx}");
            let t0 = Instant::now();
            let res = rt.process_once_now(queue, &wid).await.unwrap();
            assert!(res.is_none());
            latencies
                .lock()
                .unwrap()
                .push(t0.elapsed().as_secs_f64() * 1000.0);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let wall_secs = wall_before.elapsed().as_secs_f64();
    let cpu_secs = read_process_cpu_seconds() - cpu_before;
    let cpu_pct = if wall_secs > 0.0 {
        (cpu_secs / wall_secs) * 100.0
    } else {
        0.0
    };
    let lats = latencies.lock().unwrap().clone();
    let mean_ms = lats.iter().sum::<f64>() / lats.len().max(1) as f64;
    let inits = raw_store.schema_initialization_count() - init_before;
    let queries = raw_store.query_count() - q_before;
    assert_eq!(inits, 1, "concurrent cold start must initialize once");
    println!(
        "AFTER_COLD_IDLE_70_CONCURRENT: wall={wall_secs:.4}s cpu={cpu_secs:.4}s cpu_pct={cpu_pct:.1}% \
         polls={} lease_due={} list_expired={} pending_lifecycle={} schema_inits={inits} surreal_queries={queries} \
         poll_ms(mean={mean_ms:.3}, p50={:.3}, p95={:.3}, p99={:.3})",
        lats.len(),
        counters.lease_due.load(Ordering::Relaxed),
        counters.list_expired_leases.load(Ordering::Relaxed),
        counters.pending_lifecycle.load(Ordering::Relaxed),
        percentile_ms(&lats, 0.50),
        percentile_ms(&lats, 0.95),
        percentile_ms(&lats, 0.99),
    );

    // Phase 1b: Warm full pass (70 workers x 3 queues = 210 polls) repeated 10 times (2,100 polls)
    counters.lease_due.store(0, Ordering::Relaxed);
    counters.list_expired_leases.store(0, Ordering::Relaxed);
    counters.pending_lifecycle.store(0, Ordering::Relaxed);
    let q_before = raw_store.query_count();
    let init_before = raw_store.schema_initialization_count();
    let cpu_before = read_process_cpu_seconds();
    let wall_before = Instant::now();
    let warm_lats = Arc::new(Mutex::new(Vec::<f64>::new()));

    for _pass in 0..10 {
        let mut handles = Vec::new();
        for worker_idx in 0..70 {
            let rt = rt.clone();
            let warm_lats = warm_lats.clone();
            handles.push(tokio::spawn(async move {
                let wid = format!("w-{worker_idx}");
                for queue in queues {
                    let t0 = Instant::now();
                    let res = rt.process_once_now(queue, &wid).await.unwrap();
                    assert!(res.is_none());
                    warm_lats
                        .lock()
                        .unwrap()
                        .push(t0.elapsed().as_secs_f64() * 1000.0);
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
    }
    let wall_secs = wall_before.elapsed().as_secs_f64();
    let cpu_secs = read_process_cpu_seconds() - cpu_before;
    let cpu_pct = if wall_secs > 0.0 {
        (cpu_secs / wall_secs) * 100.0
    } else {
        0.0
    };
    let wl = warm_lats.lock().unwrap().clone();
    let w_mean = wl.iter().sum::<f64>() / wl.len().max(1) as f64;
    let inits = raw_store.schema_initialization_count() - init_before;
    let queries = raw_store.query_count() - q_before;
    assert_eq!(
        inits, 0,
        "warm polling must run zero schema initializations"
    );
    println!(
        "AFTER_WARM_IDLE_10x210_POLLS: wall={wall_secs:.4}s cpu={cpu_secs:.4}s cpu_pct={cpu_pct:.1}% \
         polls={} lease_due={} list_expired={} pending_lifecycle={} schema_inits={inits} surreal_queries={queries} \
         poll_ms(mean={w_mean:.3}, p50={:.3}, p95={:.3}, p99={:.3})",
        wl.len(),
        counters.lease_due.load(Ordering::Relaxed),
        counters.list_expired_leases.load(Ordering::Relaxed),
        counters.pending_lifecycle.load(Ordering::Relaxed),
        percentile_ms(&wl, 0.50),
        percentile_ms(&wl, 0.95),
        percentile_ms(&wl, 0.99),
    );

    // Phase 1c: Realistic daemon steady-state idle polling (70 workers x 3 empty queues, 250ms idle backoff, 3s window)
    counters.lease_due.store(0, Ordering::Relaxed);
    counters.list_expired_leases.store(0, Ordering::Relaxed);
    counters.pending_lifecycle.store(0, Ordering::Relaxed);
    let q_before = raw_store.query_count();
    let init_before = raw_store.schema_initialization_count();
    let cpu_before = read_process_cpu_seconds();
    let wall_before = Instant::now();
    let deadline = wall_before + Duration::from_secs(3);
    let paced_lats = Arc::new(Mutex::new(Vec::<f64>::new()));

    let mut handles = Vec::new();
    for worker_idx in 0..70 {
        let rt = rt.clone();
        let paced_lats = paced_lats.clone();
        handles.push(tokio::spawn(async move {
            let wid = format!("w-{worker_idx}");
            while Instant::now() < deadline {
                for queue in queues {
                    let t0 = Instant::now();
                    let res = rt.process_once_now(queue, &wid).await.unwrap();
                    assert!(res.is_none());
                    paced_lats
                        .lock()
                        .unwrap()
                        .push(t0.elapsed().as_secs_f64() * 1000.0);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let wall_secs = wall_before.elapsed().as_secs_f64();
    let cpu_secs = read_process_cpu_seconds() - cpu_before;
    let cpu_pct = if wall_secs > 0.0 {
        (cpu_secs / wall_secs) * 100.0
    } else {
        0.0
    };
    let pl = paced_lats.lock().unwrap().clone();
    let p_mean = pl.iter().sum::<f64>() / pl.len().max(1) as f64;
    let inits = raw_store.schema_initialization_count() - init_before;
    let queries = raw_store.query_count() - q_before;
    assert_eq!(
        inits, 0,
        "paced idle polling must run zero schema initializations"
    );
    println!(
        "AFTER_PACED_IDLE_3S_250MS: wall={wall_secs:.4}s cpu={cpu_secs:.4}s cpu_pct={cpu_pct:.1}% \
         polls={} lease_due={} list_expired={} pending_lifecycle={} schema_inits={inits} surreal_queries={queries} \
         poll_ms(mean={p_mean:.3}, p50={:.3}, p95={:.3}, p99={:.3})",
        pl.len(),
        counters.lease_due.load(Ordering::Relaxed),
        counters.list_expired_leases.load(Ordering::Relaxed),
        counters.pending_lifecycle.load(Ordering::Relaxed),
        percentile_ms(&pl, 0.50),
        percentile_ms(&pl, 0.95),
        percentile_ms(&pl, 0.99),
    );

    // Phase 2: Active queues + expired leases + pending lifecycle events amidst 100k history
    // Wait for the auto-recovery interval (or use a fresh StoreRuntime over the same warm store)
    // so the out-of-band injected expired leases & pending receipts are discovered on the first poll.
    let active_enq = Instant::now();
    for i in 0..12 {
        rt.enqueue(sample_job(
            &format!("active-{i}"),
            queues[i % 3],
            Utc::now() - ChronoDuration::seconds(1),
        ))
        .await
        .unwrap();
    }
    for i in 0..3 {
        let q = queues[i % 3];
        let id = format!("expired-{i}");
        rt.enqueue(sample_job(&id, q, Utc::now() - ChronoDuration::seconds(1)))
            .await
            .unwrap();
        let leased = raw_store
            .lease_due(
                q,
                "crashed-worker",
                Utc::now(),
                30,
                &WorkerCapabilities::any(),
            )
            .await
            .unwrap()
            .unwrap();
        let grant = ExecutionGrant::from_job(&leased).unwrap();
        raw_store
            .heartbeat_granted(&grant, Utc::now(), 0, None)
            .await
            .unwrap();
    }
    for i in 0..2 {
        let id = format!("pending-lc-{i}");
        rt.enqueue(sample_job(
            &id,
            "q-gamma",
            Utc::now() - ChronoDuration::seconds(1),
        ))
        .await
        .unwrap();
        let leased = raw_store
            .lease_due(
                "q-gamma",
                "crashed-lc",
                Utc::now(),
                30,
                &WorkerCapabilities::any(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            raw_store
                .commit_execution(
                    &leased,
                    JobExecutionOutcome::Success {
                        output_provenance: None,
                        execution_id: None,
                        diagnostics: None,
                    },
                )
                .await
                .unwrap(),
            CommitResult::Committed
        );
    }
    assert_eq!(raw_store.pending_lifecycle().await.unwrap().len(), 2);
    println!(
        "Enqueued 12 active + 3 expired + 2 pending-lifecycle in {:.4}s",
        active_enq.elapsed().as_secs_f64()
    );

    // Wait just past the 1s auto-recovery interval so automatic recovery fires immediately on poll.
    tokio::time::sleep(Duration::from_millis(1050)).await;

    counters.lease_due.store(0, Ordering::Relaxed);
    counters.list_expired_leases.store(0, Ordering::Relaxed);
    counters.pending_lifecycle.store(0, Ordering::Relaxed);
    counters.recover_execution.store(0, Ordering::Relaxed);
    counters.commit_execution.store(0, Ordering::Relaxed);
    let q_before = raw_store.query_count();
    let init_before = raw_store.schema_initialization_count();
    let cpu_before = read_process_cpu_seconds();
    let wall_before = Instant::now();
    let acq_lats = Arc::new(Mutex::new(Vec::<f64>::new()));

    let mut handles = Vec::new();
    for worker_idx in 0..70 {
        let rt = rt.clone();
        let acq_lats = acq_lats.clone();
        let queue = queues[worker_idx % 3];
        handles.push(tokio::spawn(async move {
            let wid = format!("w-{worker_idx}");
            let t0 = Instant::now();
            if let Some(_job_id) = rt.process_once_now(queue, &wid).await.unwrap() {
                acq_lats
                    .lock()
                    .unwrap()
                    .push(t0.elapsed().as_secs_f64() * 1000.0);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let wall_secs = wall_before.elapsed().as_secs_f64();
    let cpu_secs = read_process_cpu_seconds() - cpu_before;
    let cpu_pct = if wall_secs > 0.0 {
        (cpu_secs / wall_secs) * 100.0
    } else {
        0.0
    };
    let acqs = acq_lats.lock().unwrap().clone();
    let acq_mean = acqs.iter().sum::<f64>() / acqs.len().max(1) as f64;
    let inits = raw_store.schema_initialization_count() - init_before;
    let queries = raw_store.query_count() - q_before;
    assert_eq!(handler.executed.load(Ordering::SeqCst), 15);
    assert!(raw_store.pending_lifecycle().await.unwrap().is_empty());
    assert_eq!(inits, 0);
    println!(
        "AFTER_ACTIVE_70_CONCURRENT: wall={wall_secs:.4}s cpu={cpu_secs:.4}s cpu_pct={cpu_pct:.1}% \
         executed={} lease_due={} list_expired={} pending_lifecycle={} recover_exec={} \
         schema_inits={inits} surreal_queries={queries} \
         acq_ms(mean={acq_mean:.3}, p50={:.3}, p95={:.3}, p99={:.3})",
        handler.executed.load(Ordering::SeqCst),
        counters.lease_due.load(Ordering::Relaxed),
        counters.list_expired_leases.load(Ordering::Relaxed),
        counters.pending_lifecycle.load(Ordering::Relaxed),
        counters.recover_execution.load(Ordering::Relaxed),
        percentile_ms(&acqs, 0.50),
        percentile_ms(&acqs, 0.95),
        percentile_ms(&acqs, 0.99),
    );

    drop(rt);
    drop(raw_store);
    drop(seed_store);
    drop(db);
    let _ = std::fs::remove_dir_all(&tmp);
}
