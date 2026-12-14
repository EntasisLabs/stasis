//! Surreal coverage for the recurring fire key. The sim already runs the same
//! crash on memory, SQLite, and the Durable Object executor.
#![cfg(feature = "surreal-native")]
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;

use chrono::{Duration, TimeZone};
use stasis::application::runtime::surreal_runtime::SurrealRuntime;
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::recurring::{RecurringDefinition, recurring_fire_key};
use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::ports::outbound::runtime::recurring_store::RecurringStore;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;

struct SetClock {
    now: std::sync::Mutex<chrono::DateTime<chrono::Utc>>,
}

impl Clock for SetClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        *self.now.lock().expect("clock")
    }
}

#[tokio::test]
async fn surreal_redelivery_after_a_crash_collapses_to_one_fire() {
    let db = Surreal::<Any>::init();
    db.connect("mem://").await.expect("surreal mem");
    db.use_ns("test")
        .use_db("recurring_redelivery")
        .await
        .expect("ns");
    let start = chrono::Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let clock = Arc::new(SetClock {
        now: std::sync::Mutex::new(start),
    });
    let runtime =
        SurrealRuntime::with_dependencies(db, clock.clone(), Arc::new(AtomicIdGenerator::new(1)));
    runtime
        .register_recurring(RecurringDefinition {
            id: "recur.crash".into(),
            queue: "default".into(),
            job_type: "test.success".into(),
            payload_template_ref: "sttp:in:recurring".into(),
            cron_expr: "0/1 * * * * * *".into(),
            timezone: "UTC".into(),
            jitter_seconds: 0,
            enabled: true,
            max_attempts: 4,
            next_run_at: start,
            last_run_at: None,
            lease_owner: None,
            lease_expires_at: None,
        })
        .await
        .expect("register");

    let first = runtime
        .enqueue_due_recurring_without_advancing(start, "scheduler-1")
        .await
        .expect("crash window");
    assert_eq!(first, 1);

    *clock.now.lock().expect("clock") = start + Duration::seconds(40);
    let later = clock.now();
    let second = runtime
        .materialize_recurring(later, "scheduler-1")
        .await
        .expect("redelivery");
    assert_eq!(second, 0);

    let mut jobs = Vec::new();
    for state in [
        JobState::Enqueued,
        JobState::Leased,
        JobState::Running,
        JobState::Succeeded,
        JobState::Failed,
        JobState::DeadLetter,
        JobState::Canceled,
    ] {
        jobs.extend(runtime.job_store.list_by_state(state).await.unwrap());
    }
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].idempotency_key,
        recurring_fire_key("recur.crash", start)
    );
    let defs = runtime.recurring_store.list().await.unwrap();
    assert!(defs[0].next_run_at > start);
    assert!(defs[0].lease_owner.is_none());
}
