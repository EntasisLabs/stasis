//! Steps survive a wait, and the provider key survives a lost result commit.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
#[cfg(feature = "surreal-native")]
use surrealdb::Surreal;
#[cfg(feature = "surreal-native")]
use surrealdb::engine::any::Any;

use stasis::application::runtime::in_memory_runtime::InMemoryRuntime;
use stasis::application::runtime::job_context::{JobContext, JobResult};
use stasis::application::runtime::service_map::ServiceMap;
#[cfg(feature = "sqlite")]
use stasis::application::runtime::sqlite_runtime::SqliteRuntime;
use stasis::application::runtime::store_runtime::StoreRuntime;
#[cfg(feature = "surreal-native")]
use stasis::application::runtime::surreal_runtime::SurrealRuntime;
use stasis::application::runtime::typed_job::JobConsumer;
use stasis::domain::runtime::job::{BackoffPolicy, JobState};
use stasis::domain::runtime::step::LoseStepCommit;
use stasis::domain::runtime::typed_contract::{RetryPolicy, StasisEvent, StasisJob};
use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use stasis::infrastructure::runtime::noop_runtime_metrics::NoopRuntimeMetrics;
use stasis::infrastructure::runtime::system_clock::SystemClock;
use stasis::infrastructure::telemetry::NoopRuntimeTracing;
use stasis::ports::outbound::runtime::job_store::JobStore;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Pay {
    order_id: String,
    cents: u64,
}

impl StasisJob for Pay {
    const NAME: &'static str = "steps.pay";
    const VERSION: u32 = 1;
    type Output = String;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Approved {
    approver: String,
}

impl StasisEvent for Approved {
    const NAME: &'static str = "steps.approved";
    const VERSION: u32 = 1;
}

struct Gate {
    runs: AtomicU32,
    charges: AtomicU32,
    keys: Mutex<Vec<String>>,
    announced: Mutex<Vec<String>>,
    receipt: Mutex<Option<String>>,
    seen: Mutex<HashMap<String, String>>,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            runs: AtomicU32::new(0),
            charges: AtomicU32::new(0),
            keys: Mutex::new(Vec::new()),
            announced: Mutex::new(Vec::new()),
            receipt: Mutex::new(None),
            seen: Mutex::new(HashMap::new()),
        })
    }

    fn charge(&self, key: &str) -> String {
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.keys.lock().expect("keys").push(key.to_string());
        let mut seen = self.seen.lock().expect("seen");
        if let Some(existing) = seen.get(key) {
            return existing.clone();
        }
        self.charges.fetch_add(1, Ordering::SeqCst);
        let receipt = format!("ch_{}", self.charges.load(Ordering::SeqCst));
        seen.insert(key.to_string(), receipt.clone());
        receipt
    }
}

struct ChargeThenWait {
    gate: Arc<Gate>,
}

#[async_trait]
impl JobConsumer<Pay> for ChargeThenWait {
    async fn consume(&self, job: Pay, ctx: JobContext) -> JobResult<String> {
        let announced = ctx.step_key("charge").await?;
        self.gate
            .announced
            .lock()
            .expect("announced")
            .push(announced.clone());
        let gate = self.gate.clone();
        let receipt = ctx
            .step("charge", move |step| {
                let gate = gate.clone();
                async move {
                    let key = step.key().to_string();
                    Ok(gate.charge(&key))
                }
            })
            .await?;
        let _approval = ctx
            .wait_for::<Approved>()
            .correlated_by(&job.order_id)
            .timeout(std::time::Duration::from_secs(3600))
            .await?;
        *self.gate.receipt.lock().expect("receipt") = Some(receipt.clone());
        Ok(receipt)
    }
}

struct ChargeThenStop {
    gate: Arc<Gate>,
}

#[async_trait]
impl JobConsumer<Pay> for ChargeThenStop {
    async fn consume(&self, _job: Pay, ctx: JobContext) -> JobResult<String> {
        let announced = ctx.step_key("charge").await?;
        self.gate
            .announced
            .lock()
            .expect("announced")
            .push(announced);
        let gate = self.gate.clone();
        let _receipt = ctx
            .step("charge", move |step| {
                let gate = gate.clone();
                async move { Ok(gate.charge(step.key())) }
            })
            .await?;
        Err(stasis::application::runtime::job_context::JobConsumeError::Fatal(
            "stop after charge".into(),
        ))
    }
}

fn retry_immediately() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 5,
        backoff: BackoffPolicy {
            base_delay_seconds: 0,
            max_delay_seconds: 0,
        },
    }
}

async fn enqueue<J, R, O, A, W, Cn, I, L>(rt: &StoreRuntime<J, R, O, A, W, Cn, I, L>) -> String
where
    J: JobStore + Clone + 'static,
    R: stasis::ports::outbound::runtime::recurring_store::RecurringStore + Clone + 'static,
    O: stasis::ports::outbound::runtime::outbox_store::OutboxStore + Clone + 'static,
    A: stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore + Clone + 'static,
    W: stasis::ports::outbound::runtime::durable_wait_store::DurableWaitStore + Clone + 'static,
    Cn: stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore
        + Clone
        + 'static,
    I: stasis::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore + Clone + 'static,
    L: stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore + Clone + 'static,
{
    rt.enqueue_job(Pay {
        order_id: "order-7".into(),
        cents: 4200,
    })
    .queue("payments")
    .retry(retry_immediately())
    .send()
    .await
    .expect("enqueue")
}

async fn once<J, R, O, A, W, Cn, I, L>(rt: &StoreRuntime<J, R, O, A, W, Cn, I, L>)
where
    J: JobStore + Clone + 'static,
    R: stasis::ports::outbound::runtime::recurring_store::RecurringStore + Clone + 'static,
    O: stasis::ports::outbound::runtime::outbox_store::OutboxStore + Clone + 'static,
    A: stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore + Clone + 'static,
    W: stasis::ports::outbound::runtime::durable_wait_store::DurableWaitStore + Clone + 'static,
    Cn: stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore
        + Clone
        + 'static,
    I: stasis::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore + Clone + 'static,
    L: stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore + Clone + 'static,
{
    rt.process_once("payments", "worker", Utc::now())
        .await
        .expect("process");
}

fn rebuild_memory(rt: InMemoryRuntime) -> InMemoryRuntime {
    StoreRuntime::from_stores(
        rt.job_store.clone(),
        rt.recurring_store.clone(),
        rt.outbox_store.clone(),
        rt.job_attempt_store.clone(),
        rt.wait_store.clone(),
        rt.continuation_store.clone(),
        rt.inbound_trigger_store.clone(),
        rt.lease_store.clone(),
        Arc::new(SystemClock),
        Arc::new(AtomicIdGenerator::new(1)),
        Arc::new(NoopRuntimeMetrics),
        Arc::new(NoopRuntimeTracing),
    )
}

fn assert_charged_once(gate: &Gate, runs: u32) {
    assert_eq!(gate.charges.load(Ordering::SeqCst), 1, "provider charges");
    assert_eq!(gate.runs.load(Ordering::SeqCst), runs, "closure runs");
    let keys = gate.keys.lock().expect("keys");
    assert!(!keys.is_empty());
    assert!(keys.iter().all(|key| key == &keys[0]), "step key changed: {keys:?}");
    let announced = gate.announced.lock().expect("announced");
    assert!(announced.iter().all(|key| key == &keys[0]));
}

async fn resume_on<J, R, O, A, W, Cn, I, L, F>(rt: StoreRuntime<J, R, O, A, W, Cn, I, L>, reopen: F)
where
    J: JobStore + Clone + 'static,
    R: stasis::ports::outbound::runtime::recurring_store::RecurringStore + Clone + 'static,
    O: stasis::ports::outbound::runtime::outbox_store::OutboxStore + Clone + 'static,
    A: stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore + Clone + 'static,
    W: stasis::ports::outbound::runtime::durable_wait_store::DurableWaitStore + Clone + 'static,
    Cn: stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore
        + Clone
        + 'static,
    I: stasis::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore + Clone + 'static,
    L: stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore + Clone + 'static,
    F: FnOnce(StoreRuntime<J, R, O, A, W, Cn, I, L>) -> StoreRuntime<J, R, O, A, W, Cn, I, L>,
{
    let gate = Gate::new();
    rt.register_consumer(ChargeThenWait { gate: gate.clone() })
        .unwrap();
    let id = enqueue(&rt).await;
    once(&rt).await;
    assert_charged_once(&gate, 1);
    let parked = rt.job_store.get(&id).await.unwrap().unwrap();
    assert_eq!(parked.state, JobState::Enqueued);

    let rt = reopen(rt);
    let stored = rt.job_store.list_steps(&id).await.unwrap();
    if stored.len() != 1 {
        panic!("steps after reopen: {stored:?}");
    }
    rt.register_consumer(ChargeThenWait { gate: gate.clone() })
        .unwrap();
    rt.signal(
        "order-7",
        Approved {
            approver: "dana".into(),
        },
    )
    .await
    .unwrap();
    once(&rt).await;
    assert_charged_once(&gate, 1);
    assert_eq!(
        gate.receipt.lock().expect("receipt").as_deref(),
        Some("ch_1")
    );
    let done = rt.job_store.get(&id).await.unwrap().unwrap();
    assert_eq!(done.state, JobState::Succeeded);
    let _ = done;
}

#[tokio::test]
async fn charge_in_a_step_survives_wait_and_reopen() {
    resume_on(InMemoryRuntime::new(), rebuild_memory).await;

    #[cfg(feature = "sqlite")]
    {
        let path = std::env::temp_dir().join(format!(
            "stasis-steps-{}-{}.sqlite",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let path = path.to_string_lossy().to_string();
        let rt = SqliteRuntime::open_path(&path).expect("sqlite");
        let path_for_reopen = path.clone();
        resume_on(rt, move |rt| {
            drop(rt);
            SqliteRuntime::open_path(&path_for_reopen).expect("reopen sqlite")
        })
        .await;
        let _ = std::fs::remove_file(path);
    }

    #[cfg(feature = "surreal-native")]
    {
        let db = surreal_db().await;
        let rt = SurrealRuntime::new(db.clone());
        resume_on(rt, move |rt| {
            let db = rt.job_store.db();
            drop(rt);
            SurrealRuntime::new(db)
        })
        .await;
    }
}

#[tokio::test]
async fn lost_step_commit_keeps_the_provider_key() {
    lost_commit(InMemoryRuntime::new()).await;
    #[cfg(feature = "sqlite")]
    lost_commit(SqliteRuntime::open_memory().expect("sqlite")).await;
    #[cfg(feature = "surreal-native")]
    lost_commit(SurrealRuntime::new(surreal_db().await)).await;
}

async fn lost_commit<J, R, O, A, W, Cn, I, L>(mut rt: StoreRuntime<J, R, O, A, W, Cn, I, L>)
where
    J: JobStore + Clone + 'static,
    R: stasis::ports::outbound::runtime::recurring_store::RecurringStore + Clone + 'static,
    O: stasis::ports::outbound::runtime::outbox_store::OutboxStore + Clone + 'static,
    A: stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore + Clone + 'static,
    W: stasis::ports::outbound::runtime::durable_wait_store::DurableWaitStore + Clone + 'static,
    Cn: stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore
        + Clone
        + 'static,
    I: stasis::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore + Clone + 'static,
    L: stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore + Clone + 'static,
{
    let gate = Gate::new();
    let mut services = ServiceMap::new();
    services
        .insert(LoseStepCommit::times(1))
        .expect("service");
    rt.set_app_services(Arc::new(services));
    rt.register_consumer(ChargeThenWait {
        gate: gate.clone(),
    })
    .unwrap();
    let id = enqueue(&rt).await;
    once(&rt).await;
    let parked = rt.job_store.get(&id).await.unwrap().unwrap();
    assert_eq!(parked.state, JobState::Enqueued, "lost commit retries");
    assert_eq!(gate.runs.load(Ordering::SeqCst), 1);
    once(&rt).await;
    // The second entry commits the step and parks on the approval.
    assert_charged_once(&gate, 2);
    let waiting = rt.job_store.get(&id).await.unwrap().unwrap();
    assert_eq!(waiting.state, JobState::Enqueued);
    assert!(
        waiting
            .last_error
            .as_deref()
            .unwrap_or("")
            .contains("waiting"),
        "expected a durable wait, got {:?}",
        waiting.last_error
    );
}

#[tokio::test]
async fn dead_letter_replay_keeps_steps_until_reset() {
    replay_steps(InMemoryRuntime::new()).await;
    #[cfg(feature = "sqlite")]
    replay_steps(SqliteRuntime::open_memory().expect("sqlite")).await;
    #[cfg(feature = "surreal-native")]
    replay_steps(SurrealRuntime::new(surreal_db().await)).await;
}

async fn replay_steps<J, R, O, A, W, Cn, I, L>(rt: StoreRuntime<J, R, O, A, W, Cn, I, L>)
where
    J: JobStore + Clone + 'static,
    R: stasis::ports::outbound::runtime::recurring_store::RecurringStore + Clone + 'static,
    O: stasis::ports::outbound::runtime::outbox_store::OutboxStore + Clone + 'static,
    A: stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore + Clone + 'static,
    W: stasis::ports::outbound::runtime::durable_wait_store::DurableWaitStore + Clone + 'static,
    Cn: stasis::ports::outbound::runtime::job_continuation_store::JobContinuationStore
        + Clone
        + 'static,
    I: stasis::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore + Clone + 'static,
    L: stasis::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore + Clone + 'static,
{
    let gate = Gate::new();
    rt.register_consumer(ChargeThenStop { gate: gate.clone() })
        .unwrap();
    let id = enqueue(&rt).await;
    once(&rt).await;
    assert_eq!(
        rt.job_store.get(&id).await.unwrap().unwrap().state,
        JobState::DeadLetter
    );
    assert_charged_once(&gate, 1);

    assert!(rt.replay_dead_letter_now(&id).await.unwrap());
    once(&rt).await;
    assert_charged_once(&gate, 1);

    assert!(
        rt.replay_dead_letter_resetting_steps_now(&id)
            .await
            .unwrap()
    );
    once(&rt).await;
    let after = rt.job_store.get(&id).await.unwrap().unwrap();
    assert_eq!(
        gate.runs.load(Ordering::SeqCst),
        2,
        "state={:?} attempts={} err={:?} steps={}",
        after.state,
        after.attempts,
        after.last_error,
        rt.job_store.list_steps(&id).await.unwrap().len()
    );
    assert_eq!(gate.charges.load(Ordering::SeqCst), 2);
    let keys = gate.keys.lock().expect("keys");
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1], "reset must change the provider key");
}

static NEXT: AtomicU64 = AtomicU64::new(1);

#[cfg(feature = "surreal-native")]
async fn surreal_db() -> Surreal<Any> {
    let db = Surreal::<Any>::init();
    db.connect("mem://").await.expect("surreal");
    let name = format!("steps{}", NEXT.fetch_add(1, Ordering::Relaxed));
    db.use_ns("stasis").use_db(&name).await.expect("ns");
    db
}
