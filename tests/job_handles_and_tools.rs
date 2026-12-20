//! Cross-backend tests for Workstreams E & F: typed JobHandle<J>, handle reconstruction,
//! contract mismatch protection, bounded waiting, and JobTool<J> (enqueue & wait modes,
//! context propagation, admission policy, idempotency, and explicit-only exposure).
#![allow(clippy::disallowed_methods)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(
    name = "handles.generate_report",
    version = 1,
    output = ReportOutput,
    description = "Generate a durable report",
    queue = "reports",
    schema = true
)]
struct GenerateReport {
    account_id: String,
    fail: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct ReportOutput {
    url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, StasisJob)]
#[stasis_job(
    name = "handles.generate_report",
    version = 2,
    output = ReportOutput
)]
struct GenerateReportV2 {
    account_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, StasisJob)]
#[stasis_job(name = "handles.internal_secret_job", version = 1, output = ())]
struct InternalSecretJob {
    token: String,
}

struct ReportConsumer;

#[async_trait]
impl JobConsumer<GenerateReport> for ReportConsumer {
    async fn consume(&self, job: GenerateReport, ctx: JobContext) -> JobResult<ReportOutput> {
        if job.fail {
            return Err(JobConsumeError::Fatal("report generation failed".into()));
        }
        Ok(ReportOutput {
            url: format!("https://reports.local/{}/{}", job.account_id, ctx.job_id),
        })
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
            RuntimeSdk::surreal_mem("stasis", format!("handles_{label}_{n}"))
                .await
                .expect("surreal-mem"),
        ));
    }
    let _ = (label, n);
    out
}

#[tokio::test]
async fn job_handle_lifecycle_results_failure_cancel_and_reconstruction() {
    for (backend, runtime) in all_runtimes("lifecycle").await {
        runtime.register_consumer(ReportConsumer).unwrap();

        // 1. Submit -> pending -> process -> typed result + attempts.
        let handle = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-1".into(),
                fail: false,
            })
            .job_id("handle-ok-1")
            .submit()
            .await
            .expect("submit");
        assert_eq!(handle.id(), "handle-ok-1", "{backend}");
        assert_eq!(handle.status().await.unwrap(), Some(JobState::Enqueued));
        assert_eq!(
            handle.result().await.unwrap(),
            JobOutcome::Pending(JobState::Enqueued),
            "{backend}"
        );

        // Dropping a handle must NOT cancel the durable job.
        let id_copy = handle.id().to_string();
        drop(handle);
        assert_eq!(
            runtime.get_job(&id_copy).await.unwrap().unwrap().state,
            JobState::Enqueued,
            "{backend}: dropping handle must not cancel durable job"
        );

        // Process job, then reconstruct handle and decode typed result.
        runtime.process_once("reports", "w1").await.unwrap();
        let attached = runtime
            .attach_job::<GenerateReport>(&id_copy)
            .await
            .expect("attach_job");
        assert_eq!(attached.status().await.unwrap(), Some(JobState::Succeeded));
        assert_eq!(attached.attempts().await.unwrap().len(), 1);
        assert_eq!(
            attached.result().await.unwrap(),
            JobOutcome::Succeeded(ReportOutput {
                url: "https://reports.local/acct-1/handle-ok-1".into(),
            }),
            "{backend}"
        );

        // Wrong contract name and wrong contract version must both be rejected!
        let wrong_type = runtime
            .attach_job::<InternalSecretJob>(&id_copy)
            .await
            .expect_err("wrong job type must fail attach");
        assert!(
            matches!(wrong_type, StasisError::ContractMismatch(_)),
            "{backend}: got {wrong_type:?}"
        );

        let wrong_version_handle = runtime.job_handle::<GenerateReportV2>(&id_copy);
        let wrong_ver = wrong_version_handle
            .result()
            .await
            .expect_err("wrong contract version must fail result decode");
        assert!(
            matches!(wrong_ver, StasisError::ContractMismatch(_)),
            "{backend}: got {wrong_ver:?}"
        );

        // 2. Missing job outcome.
        let missing = runtime.job_handle::<GenerateReport>("does-not-exist");
        assert_eq!(missing.status().await.unwrap(), None);
        assert_eq!(missing.result().await.unwrap(), JobOutcome::Missing);

        // 3. Failure outcome.
        let failed = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-fail".into(),
                fail: true,
            })
            .submit()
            .await
            .unwrap();
        runtime.process_once("reports", "w1").await.unwrap();
        match failed.result().await.unwrap() {
            JobOutcome::Failed { state, error } => {
                assert_eq!(state, JobState::DeadLetter, "{backend}");
                assert!(
                    error
                        .unwrap_or_default()
                        .contains("report generation failed")
                );
            }
            other => panic!("{backend}: expected Failed, got {other:?}"),
        }

        // 4. Cancellation outcome.
        let to_cancel = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-cancel".into(),
                fail: false,
            })
            .submit()
            .await
            .unwrap();
        assert!(to_cancel.cancel().await.unwrap());
        assert!(matches!(
            to_cancel.result().await.unwrap(),
            JobOutcome::Canceled { .. }
        ));
    }
}

#[tokio::test]
async fn job_handle_wait_timeout_completes_and_never_cancels_on_timeout() {
    for (backend, runtime) in all_runtimes("wait").await {
        runtime.register_consumer(ReportConsumer).unwrap();

        // 1. Timeout expires while no worker is running -> TimedOut, durable job stays Enqueued!
        let slow = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-timeout".into(),
                fail: false,
            })
            .submit()
            .await
            .unwrap();
        let timed_out = slow
            .wait_timeout_with_poll(Duration::from_millis(30), Duration::from_millis(10))
            .await
            .unwrap();
        assert_eq!(
            timed_out,
            JobWaitOutcome::TimedOut {
                state: JobState::Enqueued
            },
            "{backend}"
        );
        assert_eq!(
            slow.status().await.unwrap(),
            Some(JobState::Enqueued),
            "{backend}: wait timeout must not cancel the durable job"
        );

        // 2. Completing in background resolves wait_timeout with typed output.
        let rt_bg = runtime.clone();
        let driver = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            rt_bg.process_once("reports", "w-bg").await.unwrap();
        });
        let completed = slow
            .wait_timeout_with_poll(Duration::from_secs(2), Duration::from_millis(10))
            .await
            .unwrap();
        driver.await.unwrap();
        assert!(
            matches!(completed, JobWaitOutcome::Succeeded(ref out) if out.url.contains("acct-timeout")),
            "{backend}: got {completed:?}"
        );
    }
}

#[tokio::test]
async fn job_tool_enqueue_wait_policy_context_idempotency_and_explicit_exposure() {
    for (backend, runtime) in all_runtimes("job-tool").await {
        // Register two contracts, but ONLY expose GenerateReport as a tool.
        runtime.register_consumer(ReportConsumer).unwrap();
        runtime.register_job::<InternalSecretJob>().unwrap();

        let enqueue_tool = JobTool::<GenerateReport>::new(runtime.clone())
            .description("Generate a financial report durably")
            .admission_policy(|input: &GenerateReport, _ctx: &ToolContext| {
                if input.account_id == "blocked" {
                    return Err(StasisError::PortFailure(
                        "policy violation: account blocked".into(),
                    ));
                }
                Ok(())
            });

        let wait_tool = JobTool::<GenerateReport>::new(runtime.clone())
            .name("generate_report_wait")
            .execution_mode(JobExecutionMode::Wait {
                timeout: Duration::from_millis(40),
            })
            .poll_interval(Duration::from_millis(10));

        let registry = InMemoryToolRegistry::builder()
            .register(enqueue_tool)
            .unwrap()
            .register(wait_tool)
            .unwrap()
            .build();

        // Only explicitly exposed jobs appear in the tool registry.
        assert!(registry.contains("handles.generate_report").unwrap());
        assert!(!registry.contains("handles.internal_secret_job").unwrap());

        // Policy rejection must NOT create a durable job.
        let rejected = registry
            .invoke_tool(
                "handles.generate_report",
                json!({ "account_id": "blocked", "fail": false }),
            )
            .await
            .expect_err("policy must reject blocked account");
        assert!(rejected.to_string().contains("account blocked"));
        assert_eq!(
            runtime
                .job_count_by_state(JobState::Enqueued)
                .await
                .unwrap(),
            0,
            "{backend}: policy rejection must not admit any durable job"
        );

        // Enqueue mode with ToolContext propagates correlation/causation/trace & idempotency.
        let ctx = ToolContext::new("inv-report-1")
            .with_job_id("parent-job-9")
            .with_correlation_id("wf-42")
            .with_trace_id("trace-abc");
        let receipt1 = registry
            .invoke_tool_with_context(
                "handles.generate_report",
                json!({ "account_id": "acct-9", "fail": false }),
                ctx.clone(),
            )
            .await
            .unwrap();
        let job_id = receipt1["job_id"].as_str().unwrap().to_string();
        assert_eq!(receipt1["job_type"], "handles.generate_report");
        assert_eq!(receipt1["contract_version"], 1);
        assert_eq!(receipt1["status"], "queued");

        let stored = runtime.get_job(&job_id).await.unwrap().unwrap();
        assert_eq!(stored.correlation_id, "wf-42", "{backend}");
        assert_eq!(stored.causation_id, "parent-job-9", "{backend}");
        assert_eq!(stored.trace_id, "trace-abc", "{backend}");

        // Repeated tool invocation with same stable invocation_id returns same durable job!
        let receipt2 = registry
            .invoke_tool_with_context(
                "handles.generate_report",
                json!({ "account_id": "acct-9", "fail": false }),
                ctx,
            )
            .await
            .unwrap();
        assert_eq!(receipt2["job_id"], receipt1["job_id"], "{backend}");
        assert_eq!(
            runtime
                .job_count_by_state(JobState::Enqueued)
                .await
                .unwrap(),
            1,
            "{backend}: repeated tool call must not duplicate job"
        );

        // Drain the first job.
        runtime.process_once("reports", "w1").await.unwrap();

        // Bounded wait mode: timeout returns explicit timed_out=true AND preserves job_id.
        let wait_timeout_receipt = registry
            .invoke_tool(
                "generate_report_wait",
                json!({ "account_id": "acct-wait-timeout", "fail": false }),
            )
            .await
            .unwrap();
        assert_eq!(wait_timeout_receipt["timed_out"], true, "{backend}");
        let waiting_id = wait_timeout_receipt["job_id"].as_str().unwrap();
        assert_eq!(
            runtime.get_job(waiting_id).await.unwrap().unwrap().state,
            JobState::Enqueued,
            "{backend}: timed-out wait tool must leave durable job inspectable and running"
        );
        // Drain that queued job before testing wait success.
        runtime.process_once("reports", "w1").await.unwrap();

        // Bounded wait mode: completing before timeout returns typed output!
        let rt_bg = runtime.clone();
        let driver = tokio::spawn(async move {
            for _ in 0..20 {
                if rt_bg
                    .process_once("reports", "w-wait")
                    .await
                    .unwrap()
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let wait_ok_tool = JobTool::<GenerateReport>::new(runtime.clone())
            .name("generate_report_wait_ok")
            .execution_mode(JobExecutionMode::Wait {
                timeout: Duration::from_secs(2),
            })
            .poll_interval(Duration::from_millis(10));
        registry.register_tool(wait_ok_tool).unwrap();

        let wait_ok_receipt = registry
            .invoke_tool(
                "generate_report_wait_ok",
                json!({ "account_id": "acct-wait-ok", "fail": false }),
            )
            .await
            .unwrap();
        driver.await.unwrap();
        assert_eq!(wait_ok_receipt["status"], "succeeded", "{backend}");
        assert!(
            wait_ok_receipt["output"]["url"]
                .as_str()
                .unwrap()
                .contains("acct-wait-ok"),
            "{backend}: got {wait_ok_receipt}"
        );
    }
}
