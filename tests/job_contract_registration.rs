//! Cross-backend tests for Workstream B: typed job contract registration,
//! producer-only registration, versioned consumers, registry discovery,
//! and #[derive(StasisJob)].
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(
    name = "example.generate_report",
    version = 1,
    output = ReportOutputV1,
    description = "Generate a v1 financial report",
    queue = "reports",
    priority = 50,
    max_attempts = 4,
    timeout_secs = 120,
    schema = true
)]
struct GenerateReportV1 {
    account_id: String,
    report_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct ReportOutputV1 {
    report_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, StasisJob)]
#[stasis_job(
    name = "example.generate_report",
    version = 2,
    output = ReportOutputV2,
    description = "Generate a v2 financial report",
    queue = "reports"
)]
struct GenerateReportV2 {
    account_id: String,
    report_type: String,
    currency: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReportOutputV2 {
    report_id: String,
    currency: String,
}

/// Conflicting definition under the same (name, version) as GenerateReportV1.
#[derive(Clone, Debug, Serialize, Deserialize, StasisJob)]
#[stasis_job(
    name = "example.generate_report",
    version = 1,
    output = ReportOutputV1,
    description = "Conflicting description",
    queue = "wrong-queue"
)]
struct ConflictingReportV1 {
    account_id: String,
}

/// Legacy manual StasisJob implementation (no derive, no schema).
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ManualLegacyJob {
    value: u32,
}

impl StasisJob for ManualLegacyJob {
    const NAME: &'static str = "example.manual_legacy";
    const VERSION: u32 = 1;
    type Output = u32;
}

struct ReportV1Consumer(Arc<AtomicU32>);

#[async_trait]
impl JobConsumer<GenerateReportV1> for ReportV1Consumer {
    async fn consume(&self, job: GenerateReportV1, _ctx: JobContext) -> JobResult<ReportOutputV1> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ReportOutputV1 {
            report_id: format!("v1:{}:{}", job.account_id, job.report_type),
        })
    }
}

struct ReportV2Consumer(Arc<AtomicU32>);

#[async_trait]
impl JobConsumer<GenerateReportV2> for ReportV2Consumer {
    async fn consume(&self, job: GenerateReportV2, _ctx: JobContext) -> JobResult<ReportOutputV2> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ReportOutputV2 {
            report_id: format!("v2:{}:{}", job.account_id, job.report_type),
            currency: job.currency,
        })
    }
}

struct LegacyConsumer;

#[async_trait]
impl JobConsumer<ManualLegacyJob> for LegacyConsumer {
    async fn consume(&self, job: ManualLegacyJob, _ctx: JobContext) -> JobResult<u32> {
        Ok(job.value + 1)
    }
}

async fn all_runtimes(label: &str) -> Vec<(&'static str, RuntimeSdk)> {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let mut out = vec![("memory", RuntimeSdk::in_memory().await.expect("memory"))];
    #[cfg(feature = "sqlite")]
    {
        out.push((
            "sqlite-mem",
            RuntimeSdk::sqlite_memory().await.expect("sqlite-mem"),
        ));
    }
    #[cfg(feature = "surreal-native")]
    {
        out.push((
            "surreal-mem",
            RuntimeSdk::surreal_mem("stasis", format!("contracts_{label}_{n}"))
                .await
                .expect("surreal-mem"),
        ));
    }
    let _ = (label, n);
    out
}

#[tokio::test]
async fn producer_only_registration_discovers_contracts_without_local_consumer() {
    for (backend, runtime) in all_runtimes("producer-only").await {
        runtime
            .register_job::<GenerateReportV1>()
            .expect("register v1 contract");
        // Equivalent repeated registration is idempotent.
        runtime
            .register_job::<GenerateReportV1>()
            .expect("idempotent repeat registration");

        let contracts = runtime.jobs().list().expect("list");
        assert_eq!(contracts.len(), 1, "{backend}");

        let contract = runtime
            .jobs()
            .describe("example.generate_report", 1)
            .expect("describe")
            .expect("contract exists");
        assert_eq!(contract.name, "example.generate_report", "{backend}");
        assert_eq!(contract.version, 1, "{backend}");
        assert_eq!(
            contract.description.as_deref(),
            Some("Generate a v1 financial report"),
            "{backend}"
        );
        assert_eq!(contract.queue, "reports", "{backend}");
        assert_eq!(contract.priority, 50, "{backend}");
        assert_eq!(contract.retry.max_attempts, 4, "{backend}");
        assert_eq!(
            contract.timeout,
            Some(Duration::from_secs(120)),
            "{backend}"
        );
        assert!(contract.input_schema.is_some(), "{backend}: input schema");
        assert!(contract.output_schema.is_some(), "{backend}: output schema");

        // Local consumer availability is exposed separately and is false.
        assert!(
            !runtime
                .jobs()
                .has_local_consumer("example.generate_report", 1)
                .expect("has_local_consumer"),
            "{backend}: producer-only registration must not mark a local consumer"
        );
        let status = runtime
            .jobs()
            .describe_status("example.generate_report", 1)
            .expect("status")
            .expect("exists");
        assert!(!status.has_local_consumer, "{backend}");

        // Producer can still enqueue without hosting a consumer.
        let id = runtime
            .enqueue_job(GenerateReportV1 {
                account_id: "acct-1".into(),
                report_type: "monthly".into(),
            })
            .send()
            .await
            .expect("producer enqueue");
        let job = runtime.get_job(&id).await.expect("get").expect("stored");
        assert_eq!(job.queue, "reports", "{backend}");
    }
}

#[tokio::test]
async fn incompatible_contract_collision_fails_explicitly() {
    for (backend, runtime) in all_runtimes("collision").await {
        runtime
            .register_job::<GenerateReportV1>()
            .expect("register v1");
        let err = runtime
            .register_job::<ConflictingReportV1>()
            .expect_err("incompatible contract must fail");
        assert!(
            matches!(err, StasisError::ContractConflict(_)),
            "{backend}: expected ContractConflict, got {err:?}"
        );
    }
}

#[tokio::test]
async fn multiple_contract_versions_dispatch_distinctly_without_misrouting() {
    for (backend, runtime) in all_runtimes("versioned").await {
        let v1_hits = Arc::new(AtomicU32::new(0));
        let v2_hits = Arc::new(AtomicU32::new(0));

        // Register v1 consumer only first, plus v2 contract (producer-only).
        runtime
            .register_consumer::<GenerateReportV1, _>(ReportV1Consumer(v1_hits.clone()))
            .expect("register v1 consumer");
        runtime
            .register_job::<GenerateReportV2>()
            .expect("register v2 contract only");

        assert!(
            runtime
                .jobs()
                .has_local_consumer("example.generate_report", 1)
                .unwrap(),
            "{backend}"
        );
        assert!(
            !runtime
                .jobs()
                .has_local_consumer("example.generate_report", 2)
                .unwrap(),
            "{backend}"
        );
        let versions = runtime
            .jobs()
            .versions("example.generate_report")
            .expect("versions");
        assert_eq!(versions.len(), 2, "{backend}");
        assert_eq!(versions[0].version, 1);
        assert_eq!(versions[1].version, 2);

        // Enqueue a v2 job when ONLY v1 consumer is registered: must NOT route to v1!
        let v2_unhandled_id = runtime
            .enqueue_job(GenerateReportV2 {
                account_id: "acct-unhandled".into(),
                report_type: "q1".into(),
                currency: "USD".into(),
            })
            .send()
            .await
            .expect("enqueue v2");
        runtime
            .process_once("reports", "worker-1")
            .await
            .expect("process unhandled v2");
        assert_eq!(
            v1_hits.load(Ordering::SeqCst),
            0,
            "{backend}: v2 job must never be silently routed to v1 consumer"
        );
        let failed = runtime
            .get_job(&v2_unhandled_id)
            .await
            .expect("get")
            .expect("exists");
        assert_eq!(failed.state, JobState::DeadLetter, "{backend}");

        // Now register the v2 consumer too; both v1 and v2 execute cleanly on their own consumers.
        runtime
            .register_consumer::<GenerateReportV2, _>(ReportV2Consumer(v2_hits.clone()))
            .expect("register v2 consumer");
        assert!(
            runtime
                .jobs()
                .has_local_consumer("example.generate_report", 2)
                .unwrap()
        );

        let id1 = runtime
            .enqueue_job(GenerateReportV1 {
                account_id: "acct-1".into(),
                report_type: "monthly".into(),
            })
            .send()
            .await
            .expect("enqueue v1");
        let id2 = runtime
            .enqueue_job(GenerateReportV2 {
                account_id: "acct-2".into(),
                report_type: "monthly".into(),
                currency: "EUR".into(),
            })
            .send()
            .await
            .expect("enqueue v2");

        runtime.process_once("reports", "worker-1").await.unwrap();
        runtime.process_once("reports", "worker-1").await.unwrap();

        assert_eq!(v1_hits.load(Ordering::SeqCst), 1, "{backend}");
        assert_eq!(v2_hits.load(Ordering::SeqCst), 1, "{backend}");
        assert_eq!(
            runtime.get_job(&id1).await.unwrap().unwrap().state,
            JobState::Succeeded,
            "{backend}"
        );
        assert_eq!(
            runtime.get_job(&id2).await.unwrap().unwrap().state,
            JobState::Succeeded,
            "{backend}"
        );

        // Duplicate consumer registration fails unless explicitly replaced.
        assert!(
            runtime
                .register_consumer::<GenerateReportV1, _>(ReportV1Consumer(v1_hits.clone()))
                .is_err(),
            "{backend}: duplicate consumer registration must fail"
        );
        let replacement_hits = Arc::new(AtomicU32::new(0));
        runtime
            .replace_consumer::<GenerateReportV1, _>(ReportV1Consumer(replacement_hits.clone()))
            .expect("explicit replace_consumer succeeds");
        runtime
            .enqueue_job(GenerateReportV1 {
                account_id: "acct-3".into(),
                report_type: "daily".into(),
            })
            .send()
            .await
            .unwrap();
        runtime.process_once("reports", "worker-1").await.unwrap();
        assert_eq!(replacement_hits.load(Ordering::SeqCst), 1, "{backend}");
    }
}

#[tokio::test]
async fn existing_manual_stasis_job_without_schema_remains_compatible() {
    let runtime = RuntimeSdk::in_memory().await.unwrap();
    // Enqueue without prior register_job or register_consumer still works.
    let id = runtime
        .enqueue_job(ManualLegacyJob { value: 41 })
        .send()
        .await
        .unwrap();
    runtime.register_consumer(LegacyConsumer).unwrap();
    runtime.process_once("default", "w1").await.unwrap();

    let job = runtime.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    let contract = runtime
        .jobs()
        .describe("example.manual_legacy", 1)
        .unwrap()
        .expect("consumer registration recorded contract");
    assert!(contract.input_schema.is_none());
    assert!(contract.output_schema.is_none());
}
