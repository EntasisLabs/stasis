//! Example 4 — Explicitly exposing a durable Stasis job as a tool via `JobTool<J>`.
//!
//! Demonstrates enqueue-mode receipts (the default), application admission policy
//! enforcement, context propagation, and bounded waiting.
//!
//! Run with:
//! `cargo run -p stasis-rs --example durable_job_tool`

use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(
    name = "example.generate_report",
    version = 1,
    output = ReportOutput,
    description = "Generate a durable financial report",
    queue = "reports",
    schema = true
)]
struct GenerateReport {
    account_id: String,
    report_type: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
struct ReportOutput {
    download_url: String,
}

struct ReportConsumer;

#[async_trait]
impl JobConsumer<GenerateReport> for ReportConsumer {
    async fn consume(&self, job: GenerateReport, ctx: JobContext) -> JobResult<ReportOutput> {
        Ok(ReportOutput {
            download_url: format!(
                "https://files.example.com/{}/{}/{}.pdf",
                job.account_id, job.report_type, ctx.job_id
            ),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let runtime = StasisRuntime::in_memory().await?;
    runtime.register_consumer(ReportConsumer)?;

    // Explicitly expose GenerateReport as an enqueue-mode tool with an admission policy.
    let report_tool = JobTool::<GenerateReport>::new(runtime.clone())
        .description("Enqueue a durable financial report job")
        .execution_mode(JobExecutionMode::Enqueue)
        .admission_policy(|input: &GenerateReport, _ctx: &ToolContext| {
            if input.account_id.starts_with("restricted-") {
                return Err(StasisError::PortFailure(
                    "policy violation: account is restricted".into(),
                ));
            }
            Ok(())
        });

    let tools = InMemoryToolRegistry::builder()
        .register(report_tool)?
        .build();

    let ctx = ToolContext::new("tool-call-001")
        .with_correlation_id("session-1")
        .with_trace_id("trace-tool-001");

    let receipt = tools
        .invoke_tool_with_context(
            "example.generate_report",
            json!({ "account_id": "acct-123", "report_type": "monthly" }),
            ctx,
        )
        .await?;
    println!("Durable job receipt (enqueue mode): {receipt}");

    // Process the queued job and inspect the typed result via a reconstructed JobHandle.
    let job_id = receipt["job_id"].as_str().expect("job_id in receipt");
    runtime.process_once("reports", "worker-1").await?;

    let handle = runtime.attach_job::<GenerateReport>(job_id).await?;
    let outcome = handle.wait_timeout(Duration::from_secs(5)).await?;
    println!("Typed outcome: {outcome:?}");

    Ok(())
}
