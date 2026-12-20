//! Example 1 — Embedded execution with typed jobs, caller-assigned identity, and handles.
//!
//! Run with:
//! `cargo run -p stasis-rs --example embedded_typed_identity`

use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, StasisJob)]
#[stasis_job(
    name = "example.generate_report",
    version = 1,
    output = ReportResult,
    description = "Generate a periodic account report",
    queue = "reports"
)]
struct GenerateReport {
    account_id: String,
    report_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReportResult {
    location: String,
}

struct ReportConsumer;

#[async_trait]
impl JobConsumer<GenerateReport> for ReportConsumer {
    async fn consume(&self, job: GenerateReport, ctx: JobContext) -> JobResult<ReportResult> {
        Ok(ReportResult {
            location: format!(
                "reports/{}/{}/{}.pdf",
                job.account_id, job.report_type, ctx.job_id
            ),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let runtime = StasisRuntime::in_memory().await?;
    runtime.register_consumer(ReportConsumer)?;

    // Allocate a durable job ID before submitting so the application can link its own records.
    let job_id = runtime.allocate_job_id().await?;
    println!("Preallocated job ID: {job_id}");

    let handle = runtime
        .enqueue_job(GenerateReport {
            account_id: "account-123".into(),
            report_type: "monthly".into(),
        })
        .job_id(job_id.clone())
        .idempotency_key("monthly-report-account-123")
        .correlation_id("billing-run-2026-12")
        .causation_id("scheduler-tick-1")
        .trace_id("0123456789abcdef0123456789abcdef")
        .submit()
        .await?;

    // Retrying an equivalent submission returns the canonical admitted identity.
    let retry_id = runtime
        .enqueue_job(GenerateReport {
            account_id: "account-123".into(),
            report_type: "monthly".into(),
        })
        .job_id(job_id)
        .idempotency_key("monthly-report-account-123")
        .send()
        .await?;
    assert_eq!(retry_id, handle.id());

    // Process one job from the declared queue.
    runtime.process_once("reports", "worker-1").await?;

    match handle.result().await? {
        JobOutcome::Succeeded(report) => {
            println!("Job {} succeeded: {}", handle.id(), report.location);
        }
        other => println!("Job {} state: {other:?}", handle.id()),
    }

    Ok(())
}
