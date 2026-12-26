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

#[tokio::test]
async fn typed_handle_enforces_contract_name_version_malformed_and_legacy_across_all_methods() {
    for (backend, runtime) in all_runtimes("handle_contract_guard").await {
        runtime
            .register_consumer::<GenerateReport, _>(ReportConsumer)
            .unwrap();

        let real_handle = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-guard".into(),
                fail: false,
            })
            .submit()
            .await
            .unwrap();
        let job_id = real_handle.id().to_string();

        // 1. Wrong contract name handle -> rejected on EVERY observation & mutation method.
        let wrong_name = runtime.job_handle::<InternalSecretJob>(&job_id);
        assert!(
            matches!(
                wrong_name.job().await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: job() must reject wrong contract name"
        );
        assert!(
            matches!(
                wrong_name.status().await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: status() must reject wrong contract name"
        );
        assert!(
            matches!(
                wrong_name.attempts().await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: attempts() must reject wrong contract name"
        );
        assert!(
            matches!(
                wrong_name.result().await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: result() must reject wrong contract name"
        );
        assert!(
            matches!(
                wrong_name.wait_timeout(Duration::from_millis(20)).await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: wait_timeout() must reject wrong contract name"
        );
        assert!(
            matches!(
                wrong_name.cancel().await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: cancel() must reject wrong contract name"
        );

        // 2. Wrong contract version (same name, v2 vs v1) -> rejected on EVERY method.
        let wrong_ver = runtime.job_handle::<GenerateReportV2>(&job_id);
        assert!(matches!(
            runtime.attach_job::<GenerateReportV2>(&job_id).await,
            Err(StasisError::ContractMismatch(_))
        ));
        assert!(matches!(
            wrong_ver.job().await,
            Err(StasisError::ContractMismatch(_))
        ));
        assert!(matches!(
            wrong_ver.status().await,
            Err(StasisError::ContractMismatch(_))
        ));
        assert!(matches!(
            wrong_ver.attempts().await,
            Err(StasisError::ContractMismatch(_))
        ));
        assert!(matches!(
            wrong_ver.cancel().await,
            Err(StasisError::ContractMismatch(_))
        ));

        // Original job must still be Enqueued (neither wrong handle cancelled it!).
        assert_eq!(
            real_handle.status().await.unwrap(),
            Some(JobState::Enqueued),
            "{backend}: wrong-contract cancel must not mutate original job"
        );

        // 3. Malformed envelopes and invalid JSON must NOT silently bypass validation.
        let now = runtime.clock().now();
        for (idx, bad_payload) in [
            "not-json",
            r#"{"version":"one","payload":{"account_id":"x","fail":false}}"#,
            r#"{"version":1}"#,
            r#"{"payload":{"account_id":"x","fail":false}}"#,
            r#"{"unrelated_field":123}"#,
        ]
        .into_iter()
        .enumerate()
        {
            let bad_id = format!("bad-env-{idx}");
            runtime
                .enqueue(stasis::domain::runtime::job::NewJob {
                    id: bad_id.clone(),
                    queue: "reports".into(),
                    job_type: GenerateReport::NAME.into(),
                    payload_ref: bad_payload.into(),
                    priority: 100,
                    max_attempts: 1,
                    idempotency_key: format!("idem-bad-{idx}"),
                    correlation_id: "corr-bad".into(),
                    causation_id: "cause-bad".into(),
                    trace_id: "trace-bad".into(),
                    input_provenance: None,
                    placement: Default::default(),
                    scheduled_at: now,
                    backoff_policy: Default::default(),
                })
                .await
                .unwrap();

            assert!(
                matches!(
                    runtime.attach_job::<GenerateReport>(&bad_id).await,
                    Err(StasisError::ContractMismatch(_))
                ),
                "{backend}: attach_job must reject malformed payload '{bad_payload}'"
            );
            let h = runtime.job_handle::<GenerateReport>(&bad_id);
            assert!(
                matches!(h.status().await, Err(StasisError::ContractMismatch(_))),
                "{backend}: status() must reject malformed payload '{bad_payload}'"
            );
            assert!(
                matches!(h.cancel().await, Err(StasisError::ContractMismatch(_))),
                "{backend}: cancel() must reject malformed payload '{bad_payload}'"
            );
        }

        // 4. Legitimate legacy pre-versioned v1 raw JSON job: accepted by v1, rejected by v2.
        let legacy_id = "legacy-v1-raw".to_string();
        runtime
            .enqueue(stasis::domain::runtime::job::NewJob {
                id: legacy_id.clone(),
                queue: "reports".into(),
                job_type: GenerateReport::NAME.into(),
                payload_ref: json!({ "account_id": "legacy-acct", "fail": false }).to_string(),
                priority: 100,
                max_attempts: 1,
                idempotency_key: "legacy-1".into(),
                correlation_id: "corr-legacy".into(),
                causation_id: "cause-legacy".into(),
                trace_id: "trace-legacy".into(),
                input_provenance: None,
                placement: Default::default(),
                scheduled_at: now,
                backoff_policy: Default::default(),
            })
            .await
            .unwrap();

        let legacy_v1 = runtime
            .attach_job::<GenerateReport>(&legacy_id)
            .await
            .expect("legacy raw v1 job must be attachable by v1 handle");
        assert_eq!(
            legacy_v1.status().await.unwrap(),
            Some(JobState::Enqueued),
            "{backend}: legacy v1 status must work"
        );
        assert!(
            matches!(
                runtime.attach_job::<GenerateReportV2>(&legacy_id).await,
                Err(StasisError::ContractMismatch(_))
            ),
            "{backend}: legacy raw payload must be rejected by v2 handle"
        );
    }
}

#[tokio::test]
async fn stale_handle_cannot_observe_or_cancel_replacement_incarnation_on_reused_id() {
    for (backend, runtime) in all_runtimes("incarnation_fence").await {
        runtime
            .register_consumer::<GenerateReport, _>(ReportConsumer)
            .unwrap();

        let reused_id = "reused-report-id".to_string();
        let h1 = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-inc-1".into(),
                fail: false,
            })
            .job_id(reused_id.clone())
            .submit()
            .await
            .unwrap();
        let inc1 = h1
            .incarnation()
            .expect("submitted handle binds incarnation");
        assert!(inc1 >= 1, "{backend}: incarnation must be >= 1");

        // Complete the original job, delete it (terminal-only), and submit a replacement reusing the same ID.
        runtime.process_once("reports", "w1").await.unwrap();
        assert_eq!(h1.status().await.unwrap(), Some(JobState::Succeeded));
        assert!(runtime.delete(&reused_id).await.unwrap(), "{backend}");
        let h2 = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-inc-2".into(),
                fail: false,
            })
            .job_id(reused_id.clone())
            .submit()
            .await
            .unwrap();
        let inc2 = h2.incarnation().expect("replacement binds incarnation");
        assert!(
            inc2 > inc1,
            "{backend}: replacement incarnation ({inc2}) must exceed original ({inc1})"
        );

        // Stale handle h1 must be rejected on ALL operations and MUST NOT cancel h2!
        assert!(
            matches!(h1.job().await, Err(StasisError::ContractMismatch(_))),
            "{backend}: stale handle job() must detect incarnation mismatch"
        );
        assert!(
            matches!(h1.status().await, Err(StasisError::ContractMismatch(_))),
            "{backend}: stale handle status() must detect incarnation mismatch"
        );
        assert!(
            matches!(h1.attempts().await, Err(StasisError::ContractMismatch(_))),
            "{backend}: stale handle attempts() must detect incarnation mismatch"
        );
        assert!(
            matches!(h1.result().await, Err(StasisError::ContractMismatch(_))),
            "{backend}: stale handle result() must detect incarnation mismatch"
        );
        assert!(
            matches!(h1.cancel().await, Err(StasisError::ContractMismatch(_))),
            "{backend}: stale handle cancel() must reject replacement incarnation"
        );

        // Replacement job h2 must still be Enqueued and execute cleanly!
        assert_eq!(
            h2.status().await.unwrap(),
            Some(JobState::Enqueued),
            "{backend}: stale cancel must not mutate replacement job"
        );
        runtime.process_once("reports", "w1").await.unwrap();
        assert_eq!(
            h2.result().await.unwrap(),
            JobOutcome::Succeeded(ReportOutput {
                url: format!("https://reports.local/acct-inc-2/{reused_id}"),
            }),
            "{backend}: replacement job must complete normally"
        );
    }
}

#[tokio::test]
async fn concurrent_delete_recreate_and_stale_cancel_never_mutates_replacement() {
    for (backend, runtime) in all_runtimes("incarnation_race").await {
        runtime
            .register_consumer::<GenerateReport, _>(ReportConsumer)
            .unwrap();
        for round in 0..8 {
            let job_id = format!("race-id-{round}");
            let h1 = runtime
                .enqueue_job(GenerateReport {
                    account_id: format!("orig-{round}"),
                    fail: false,
                })
                .job_id(job_id.clone())
                .submit()
                .await
                .unwrap();

            // Finish incarnation 1 so it becomes eligible for deletion/pruning.
            runtime.process_once("reports", "w1").await.unwrap();

            let rt_replace = runtime.clone();
            let id_replace = job_id.clone();
            let h1_cancel = h1.clone();

            let (cancel_res, h2) =
                tokio::join!(async move { h1_cancel.cancel().await }, async move {
                    assert!(rt_replace.delete(&id_replace).await.unwrap());
                    rt_replace
                        .enqueue_job(GenerateReport {
                            account_id: format!("repl-{round}"),
                            fail: false,
                        })
                        .job_id(id_replace)
                        .submit()
                        .await
                        .unwrap()
                });

            // Either h1 saw terminal incarnation 1 (Ok(false)), saw missing between
            // delete and submit (Ok(false)), OR saw incarnation 2 and failed with ContractMismatch.
            match cancel_res {
                Ok(false) | Err(StasisError::ContractMismatch(_)) => {}
                other => panic!("{backend}: unexpected cancel result: {other:?}"),
            }

            // In ALL interleavings, replacement incarnation h2 MUST remain Enqueued (never canceled)!
            assert_eq!(
                h2.status().await.unwrap(),
                Some(JobState::Enqueued),
                "{backend}: round {round}: replacement incarnation must never be cancelled by stale handle"
            );
            // Clean up replacement job before next round.
            assert!(h2.cancel().await.unwrap());
        }
    }
}

#[tokio::test]
async fn default_cancel_execution_fenced_fails_closed_without_non_atomic_fallback() {
    use chrono::{DateTime, Utc};
    use stasis::application::runtime::in_memory_runtime::InMemoryJobStore;
    use stasis::domain::runtime::job::{Job, NewJob};
    use stasis::domain::runtime::placement::WorkerCapabilities;
    use stasis::ports::outbound::runtime::job_store::JobStore;

    /// Minimal custom `JobStore` delegating `get` and `cancel_execution` but
    /// deliberately NOT overriding `cancel_execution_fenced`.
    struct UnfencedCustomStore {
        inner: InMemoryJobStore,
    }

    #[async_trait]
    impl JobStore for UnfencedCustomStore {
        async fn insert(&self, job: Job) -> stasis::domain::errors::Result<()> {
            self.inner.insert(job).await
        }
        async fn save(&self, job: Job) -> stasis::domain::errors::Result<()> {
            self.inner.save(job).await
        }
        async fn get(&self, id: &str) -> stasis::domain::errors::Result<Option<Job>> {
            self.inner.get(id).await
        }
        async fn lease_due(
            &self,
            queue: &str,
            worker_id: &str,
            now: DateTime<Utc>,
            lease_seconds: i64,
            worker: &WorkerCapabilities,
        ) -> stasis::domain::errors::Result<Option<Job>> {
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
        ) -> stasis::domain::errors::Result<()> {
            self.inner
                .heartbeat(job_id, worker_id, now, lease_seconds)
                .await
        }
        async fn list_by_state(&self, state: JobState) -> stasis::domain::errors::Result<Vec<Job>> {
            self.inner.list_by_state(state).await
        }
        async fn list_expired_leases(
            &self,
            now: DateTime<Utc>,
        ) -> stasis::domain::errors::Result<Vec<Job>> {
            self.inner.list_expired_leases(now).await
        }
        async fn delete(&self, id: &str) -> stasis::domain::errors::Result<bool> {
            self.inner.delete(id).await
        }
        async fn prune_terminal_before(
            &self,
            cutoff: DateTime<Utc>,
        ) -> stasis::domain::errors::Result<usize> {
            self.inner.prune_terminal_before(cutoff).await
        }
        async fn cancel_execution(
            &self,
            job_id: &str,
        ) -> stasis::domain::errors::Result<Option<Job>> {
            self.inner.cancel_execution(job_id).await
        }
    }

    let store = UnfencedCustomStore {
        inner: InMemoryJobStore::default(),
    };
    let job = NewJob {
        id: "unfenced-1".into(),
        queue: "reports".into(),
        job_type: GenerateReport::NAME.into(),
        payload_ref: stasis::application::runtime::typed_job::encode_typed_payload(
            &GenerateReport {
                account_id: "acct-1".into(),
                fail: false,
            },
        )
        .unwrap(),
        priority: 100,
        max_attempts: 1,
        idempotency_key: "unfenced-1".into(),
        correlation_id: "corr-1".into(),
        causation_id: "cause-1".into(),
        trace_id: "trace-1".into(),
        input_provenance: None,
        placement: Default::default(),
        scheduled_at: Utc::now(),
        backoff_policy: Default::default(),
    }
    .into_job();
    store.insert(job).await.unwrap();

    let err = store
        .cancel_execution_fenced("unfenced-1", GenerateReport::NAME, Some(1), Some(1))
        .await
        .expect_err("default cancel_execution_fenced must fail closed");
    assert!(
        matches!(err, StasisError::PortFailure(_)),
        "expected PortFailure, got {err:?}"
    );

    let err = store
        .cancel_execution_if("unfenced-1", 1, &[JobState::Enqueued])
        .await
        .expect_err("conditional cancellation must fail closed");
    assert!(matches!(err, StasisError::PortFailure(_)));

    // Crucial: the stored job must NOT have been mutated by a non-atomic fallback.
    let stored = store.get("unfenced-1").await.unwrap().unwrap();
    assert_eq!(stored.state, JobState::Enqueued);
}
