//! Public job API: idempotency keys, delay, retries, typed cron, and the worker loop.
#[cfg(feature = "surreal-native")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use stasis::application::runtime::job_context::{JobConsumeError, JobContext, JobResult};
use stasis::application::runtime::typed_job::JobConsumer;
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::prelude::RuntimeSdk;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Welcome {
    user_id: u64,
}

impl StasisJob for Welcome {
    const NAME: &'static str = "ergonomics.welcome";
    const VERSION: u32 = 1;
    type Output = ();
}

struct Nop;

#[async_trait]
impl JobConsumer<Welcome> for Nop {
    async fn consume(&self, _job: Welcome, _ctx: JobContext) -> JobResult<()> {
        Ok(())
    }
}

struct Later;

#[async_trait]
impl JobConsumer<Welcome> for Later {
    async fn consume(&self, _job: Welcome, _ctx: JobContext) -> JobResult<()> {
        Err(JobConsumeError::retry_after(
            Duration::from_secs(45),
            "try again",
        ))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Report {
    team: String,
}

impl StasisJob for Report {
    const NAME: &'static str = "ergonomics.report";
    const VERSION: u32 = 1;
    type Output = ();
}

async fn runtimes() -> Vec<RuntimeSdk> {
    let mut out = vec![RuntimeSdk::in_memory().await.expect("memory")];
    #[cfg(feature = "sqlite")]
    out.push(RuntimeSdk::sqlite_memory().await.expect("sqlite"));
    #[cfg(feature = "surreal-native")]
    {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        out.push(
            RuntimeSdk::surreal_mem("stasis", format!("ergonomics{n}"))
                .await
                .expect("surreal"),
        );
    }
    out
}

#[tokio::test]
async fn idempotency_key_returns_the_existing_job_on_every_backend() {
    for stasis in runtimes().await {
        let first = stasis
            .enqueue_job(Welcome { user_id: 7 })
            .idempotency_key("welcome-7")
            .send()
            .await
            .expect("first enqueue");
        let second = stasis
            .enqueue_job(Welcome { user_id: 7 })
            .idempotency_key("welcome-7")
            .send()
            .await
            .expect("equivalent second enqueue");
        assert_eq!(first, second);
        let conflict = stasis
            .enqueue_job(Welcome { user_id: 8 })
            .idempotency_key("welcome-7")
            .send()
            .await
            .expect_err("conflicting payload for existing idempotency key must fail");
        assert!(
            matches!(conflict, stasis::domain::errors::StasisError::JobConflict(_)),
            "expected JobConflict, got {conflict:?}"
        );
        let stored = stasis
            .get_job(&first)
            .await
            .expect("get")
            .expect("job exists");
        assert!(stored.payload_ref.contains("\"user_id\":7"));
        assert_eq!(
            stasis
                .job_count_by_state(JobState::Enqueued)
                .await
                .expect("count"),
            1
        );
    }
}

#[tokio::test]
async fn delay_schedules_from_the_runtime_clock() {
    let stasis = RuntimeSdk::in_memory().await.expect("memory");
    let before = stasis.clock().now();
    let id = stasis
        .enqueue_job(Welcome { user_id: 1 })
        .delay(Duration::from_secs(30))
        .send()
        .await
        .expect("enqueue");
    let job = stasis.get_job(&id).await.expect("get").expect("job");
    let earliest = before + chrono::Duration::seconds(30);
    assert!(job.scheduled_at >= earliest);
    assert!(job.scheduled_at <= stasis.clock().now() + chrono::Duration::seconds(30));
}

#[tokio::test]
async fn retry_after_consumes_an_attempt_and_waits() {
    let stasis = RuntimeSdk::in_memory().await.expect("memory");
    stasis.register_consumer(Later).expect("register");
    let before = stasis.clock().now();
    let id = stasis
        .enqueue_job(Welcome { user_id: 3 })
        .send()
        .await
        .expect("enqueue");
    stasis
        .process_once("default", "worker-retry")
        .await
        .expect("process");
    let job = stasis.get_job(&id).await.expect("get").expect("job");
    assert_eq!(job.state, JobState::Enqueued);
    assert_eq!(job.attempts, 1);
    assert!(job.scheduled_at >= before + chrono::Duration::seconds(45));
}

#[tokio::test]
async fn typed_recurring_upserts_and_hides_the_lease() {
    let stasis = RuntimeSdk::in_memory().await.expect("memory");
    let now = stasis.clock().now();
    stasis
        .recurring(
            "daily-report",
            "0 0 9 * * Mon-Fri *",
            Report { team: "ops".into() },
        )
        .timezone("America/Phoenix")
        .await
        .expect("register");
    stasis
        .recurring(
            "daily-report",
            "0 30 9 * * Mon-Fri *",
            Report { team: "ops".into() },
        )
        .timezone("America/Phoenix")
        .await
        .expect("upsert");
    let defs = stasis.list_recurring().await.expect("list");
    assert_eq!(defs.len(), 1);
    assert_eq!(defs[0].cron_expr, "0 30 9 * * Mon-Fri *");
    assert_eq!(defs[0].timezone, "America/Phoenix");
    assert!(defs[0].next_run_at > now);
    assert!(defs[0].lease_owner.is_none());
    assert!(defs[0].payload_template_ref.contains("ops"));
}

#[tokio::test]
async fn worker_runs_until_shutdown() {
    let stasis = RuntimeSdk::in_memory().await.expect("memory");
    stasis.register_consumer(Nop).expect("register");
    let id = stasis
        .enqueue_job(Welcome { user_id: 9 })
        .send()
        .await
        .expect("enqueue");
    let worker = stasis
        .worker()
        .queues(["default"])
        .concurrency(2)
        .idle_backoff(Duration::from_millis(20))
        .worker_id("ergonomics");
    let handle = worker.handle();
    let run = tokio::spawn(async move { worker.run().await });
    let deadline = Duration::from_secs(5);
    let started = std::time::Duration::ZERO;
    let mut waited = started;
    loop {
        let job = stasis.get_job(&id).await.expect("get").expect("job");
        if job.state == JobState::Succeeded {
            break;
        }
        if waited >= deadline {
            panic!("worker did not finish {id}, state {:?}", job.state);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        waited += Duration::from_millis(20);
    }
    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .expect("worker timed out")
        .expect("join")
        .expect("worker");
}
