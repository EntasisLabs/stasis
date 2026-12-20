//! Cross-backend tests for Workstream A: caller-assigned job IDs, ID preallocation,
//! identity/provenance metadata parity, and atomic idempotency/conflict semantics.
#![allow(clippy::disallowed_methods)]

#[cfg(any(feature = "sqlite", feature = "surreal-native"))]
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct GenerateReport {
    account_id: String,
    report_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReportResult {
    summary: String,
}

impl StasisJob for GenerateReport {
    const NAME: &'static str = "identity.generate_report";
    const VERSION: u32 = 1;
    type Output = ReportResult;
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct OtherJob {
    account_id: String,
}

impl StasisJob for OtherJob {
    const NAME: &'static str = "identity.other_job";
    const VERSION: u32 = 1;
    type Output = ();
}

struct FlakyReportConsumer {
    attempts: Arc<AtomicU32>,
    fail_first: bool,
}

#[async_trait]
impl JobConsumer<GenerateReport> for FlakyReportConsumer {
    async fn consume(&self, job: GenerateReport, ctx: JobContext) -> JobResult<ReportResult> {
        let count = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_first && count == 1 {
            return Err(JobConsumeError::Retry {
                after: Some(std::time::Duration::from_secs(0)),
                message: "transient failure".into(),
            });
        }
        Ok(ReportResult {
            summary: format!("{}:{}:{}", ctx.job_id, job.account_id, job.report_type),
        })
    }
}

#[cfg(any(feature = "sqlite", feature = "surreal-native"))]
fn temp_path(label: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("stasis-ident-{label}-{}-{n}", std::process::id()))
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
            RuntimeSdk::surreal_mem("stasis", format!("ident_{label}_{n}"))
                .await
                .expect("surreal-mem"),
        ));
    }
    let _ = (label, n);
    out
}

#[tokio::test]
async fn caller_assigned_and_preallocated_ids_preserve_identity_and_provenance() {
    for (backend, runtime) in all_runtimes("basic").await {
        let preallocated = runtime.allocate_job_id().await.expect("allocate_job_id");
        assert!(
            runtime
                .get_job(&preallocated)
                .await
                .expect("get before enqueue")
                .is_none(),
            "{backend}: allocate_job_id must not insert a placeholder job"
        );
        assert_eq!(
            runtime
                .job_count_by_state(JobState::Enqueued)
                .await
                .expect("count"),
            0,
            "{backend}: allocate_job_id must not enqueue anything"
        );

        let submitted = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-42".into(),
                report_type: "monthly".into(),
            })
            .job_id(preallocated.clone())
            .idempotency_key("report-req-1")
            .correlation_id("wf-99")
            .causation_id("parent-job-1")
            .trace_id("0123456789abcdef0123456789abcdef")
            .send()
            .await
            .expect("submit preallocated");
        assert_eq!(submitted, preallocated, "{backend}");

        let stored = runtime
            .get_job(&submitted)
            .await
            .expect("get")
            .expect("stored");
        assert_eq!(stored.id, preallocated, "{backend}");
        assert_eq!(stored.job_type, GenerateReport::NAME, "{backend}");
        assert_eq!(stored.idempotency_key, "report-req-1", "{backend}");
        assert_eq!(stored.correlation_id, "wf-99", "{backend}");
        assert_eq!(stored.causation_id, "parent-job-1", "{backend}");
        assert_eq!(
            stored.trace_id, "0123456789abcdef0123456789abcdef",
            "{backend}"
        );

        // Explicit custom caller-chosen ID (not from allocator)
        let custom_id = "report_custom_2026-12-20_acct-99";
        let returned = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-99".into(),
                report_type: "annual".into(),
            })
            .job_id(custom_id)
            .send()
            .await
            .expect("submit custom id");
        assert_eq!(returned, custom_id, "{backend}");
        assert!(runtime.get_job(custom_id).await.expect("get").is_some());
    }
}

#[tokio::test]
async fn invalid_job_ids_are_rejected_across_backends() {
    for (backend, runtime) in all_runtimes("invalid").await {
        let bad_ids = [
            "",
            "   ",
            "job with spaces",
            "job\nnewline",
            "job:execution:1",
            "job:incarnation:1",
            "job:cancel:1",
            "job:operator-fail:1",
        ];
        for bad in bad_ids {
            let err = runtime
                .enqueue_job(GenerateReport {
                    account_id: "a".into(),
                    report_type: "b".into(),
                })
                .job_id(bad)
                .send()
                .await
                .expect_err("invalid job id must fail");
            assert!(
                err.is_invalid_job_id(),
                "{backend}: expected InvalidJobId for {bad:?}, got {err:?}"
            );
        }

        let too_long = "x".repeat(300);
        let err = runtime
            .enqueue_job(GenerateReport {
                account_id: "a".into(),
                report_type: "b".into(),
            })
            .job_id(too_long)
            .send()
            .await
            .expect_err("overly long id must fail");
        assert!(err.is_invalid_job_id(), "{backend}: got {err:?}");
    }
}

#[tokio::test]
async fn duplicate_equivalent_and_conflicting_submissions_are_deterministic() {
    for (backend, runtime) in all_runtimes("dup-conflict").await {
        let payload = GenerateReport {
            account_id: "acct-1".into(),
            report_type: "daily".into(),
        };

        // 1. Submit with explicit job_id + explicit idempotency_key.
        let id = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-100")
            .idempotency_key("idem-rep-100")
            .trace_id("trace-first")
            .send()
            .await
            .expect("first submit");
        assert_eq!(id, "rep-100", "{backend}");

        // 2. Equivalent retry with different incidental trace_id succeeds and returns canonical ID.
        let retry_id = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-100")
            .idempotency_key("idem-rep-100")
            .trace_id("trace-second-retry")
            .send()
            .await
            .expect("equivalent retry");
        assert_eq!(retry_id, "rep-100", "{backend}");

        // 3. Existing ID, conflicting payload -> JobConflict.
        let err = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-2".into(),
                report_type: "daily".into(),
            })
            .job_id("rep-100")
            .idempotency_key("idem-rep-100")
            .send()
            .await
            .expect_err("conflicting payload must fail");
        assert!(err.is_conflict(), "{backend}: got {err:?}");

        // 4. Existing ID, conflicting job_type -> JobConflict.
        let err = runtime
            .enqueue_job(OtherJob {
                account_id: "acct-1".into(),
            })
            .job_id("rep-100")
            .send()
            .await
            .expect_err("conflicting job_type must fail");
        assert!(err.is_conflict(), "{backend}: got {err:?}");

        // 5. Existing ID, conflicting queue -> JobConflict.
        let err = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-100")
            .queue("other-queue")
            .send()
            .await
            .expect_err("conflicting queue must fail");
        assert!(err.is_conflict(), "{backend}: got {err:?}");

        // 6. Existing ID, conflicting idempotency_key -> JobConflict.
        let err = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-100")
            .idempotency_key("idem-other")
            .send()
            .await
            .expect_err("conflicting idempotency_key must fail");
        assert!(err.is_conflict(), "{backend}: got {err:?}");

        // 7. Existing idempotency_key, different explicit job_id -> JobConflict.
        let err = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-200")
            .idempotency_key("idem-rep-100")
            .send()
            .await
            .expect_err("mismatched explicit job_id for existing key must fail");
        assert!(err.is_conflict(), "{backend}: got {err:?}");

        // 8. Existing idempotency_key, NO explicit job_id (auto-allocated ID), equivalent payload -> canonical ID.
        let auto_retry = runtime
            .enqueue_job(payload.clone())
            .idempotency_key("idem-rep-100")
            .send()
            .await
            .expect("auto-id equivalent retry by idempotency_key");
        assert_eq!(auto_retry, "rep-100", "{backend}");

        // 9. Second distinct job; then submit combining ID of job 1 + key of job 2 -> JobConflict.
        let id2 = runtime
            .enqueue_job(GenerateReport {
                account_id: "acct-2".into(),
                report_type: "weekly".into(),
            })
            .job_id("rep-200")
            .idempotency_key("idem-rep-200")
            .send()
            .await
            .expect("second job");
        assert_eq!(id2, "rep-200", "{backend}");

        let err = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-100")
            .idempotency_key("idem-rep-200")
            .send()
            .await
            .expect_err("incompatible id + key pair must fail");
        assert!(err.is_conflict(), "{backend}: got {err:?}");

        assert_eq!(
            runtime
                .job_count_by_state(JobState::Enqueued)
                .await
                .expect("count"),
            2,
            "{backend}: exactly two durable jobs should exist"
        );
    }
}

#[tokio::test]
async fn retries_retain_identity_and_post_completion_retry_does_not_reset_job() {
    for (backend, runtime) in all_runtimes("retry-complete").await {
        let attempts = Arc::new(AtomicU32::new(0));
        runtime
            .register_consumer::<GenerateReport, _>(FlakyReportConsumer {
                attempts: attempts.clone(),
                fail_first: true,
            })
            .expect("register consumer");

        let payload = GenerateReport {
            account_id: "acct-77".into(),
            report_type: "quarterly".into(),
        };
        let id = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-durable-77")
            .idempotency_key("idem-durable-77")
            .send()
            .await
            .expect("enqueue");
        assert_eq!(id, "rep-durable-77");

        // Attempt 1 fails retryably; attempt 2 succeeds.
        let first_run = runtime.process_once("default", "w1").await.expect("run 1");
        assert_eq!(first_run.as_deref(), Some("rep-durable-77"), "{backend}");
        let second_run = runtime.process_once("default", "w1").await.expect("run 2");
        assert_eq!(second_run.as_deref(), Some("rep-durable-77"), "{backend}");

        let job = runtime.get_job(&id).await.expect("get").expect("exists");
        assert_eq!(job.state, JobState::Succeeded, "{backend}");
        let attempt_rows = runtime.list_job_attempts(&id).await.expect("attempts");
        assert_eq!(attempt_rows.len(), 2, "{backend}");
        assert!(attempt_rows.iter().all(|a| a.job_id == "rep-durable-77"));

        // Duplicate equivalent submission AFTER completion returns canonical ID and does NOT reset!
        let dup_after = runtime
            .enqueue_job(payload.clone())
            .job_id("rep-durable-77")
            .idempotency_key("idem-durable-77")
            .send()
            .await
            .expect("post-completion equivalent retry");
        assert_eq!(dup_after, "rep-durable-77", "{backend}");

        let job_after = runtime.get_job(&id).await.expect("get").expect("exists");
        assert_eq!(job_after.state, JobState::Succeeded, "{backend}");
        assert_eq!(
            runtime
                .list_job_attempts(&id)
                .await
                .expect("attempts")
                .len(),
            2,
            "{backend}: duplicate submission must not add attempts"
        );
        assert!(
            runtime
                .process_once("default", "w1")
                .await
                .expect("process")
                .is_none(),
            "{backend}: duplicate submission must not re-schedule completed job"
        );
    }
}

#[tokio::test]
async fn concurrent_equivalent_and_conflicting_submissions_are_atomic() {
    for (backend, runtime) in all_runtimes("concurrent").await {
        let payload = GenerateReport {
            account_id: "acct-race".into(),
            report_type: "monthly".into(),
        };

        // Concurrent equivalent submissions with explicit ID & key -> all succeed with one durable job.
        let mut equivalent_tasks = Vec::new();
        for _ in 0..8 {
            let rt = runtime.clone();
            let p = payload.clone();
            equivalent_tasks.push(tokio::spawn(async move {
                rt.enqueue_job(p)
                    .job_id("race-equiv-1")
                    .idempotency_key("idem-race-equiv-1")
                    .send()
                    .await
            }));
        }
        for task in equivalent_tasks {
            let id = task.await.expect("join").expect("equivalent race ok");
            assert_eq!(id, "race-equiv-1", "{backend}");
        }

        // Concurrent equivalent submissions by idempotency_key ONLY (auto-allocated IDs) -> all return same single ID.
        let mut key_only_tasks = Vec::new();
        for _ in 0..8 {
            let rt = runtime.clone();
            let p = payload.clone();
            key_only_tasks.push(tokio::spawn(async move {
                rt.enqueue_job(p)
                    .idempotency_key("idem-race-key-only")
                    .send()
                    .await
            }));
        }
        let mut key_ids = Vec::new();
        for task in key_only_tasks {
            key_ids.push(task.await.expect("join").expect("key-only race ok"));
        }
        let canonical = key_ids[0].clone();
        assert!(
            key_ids.iter().all(|id| id == &canonical),
            "{backend}: concurrent key-only submissions returned distinct ids: {key_ids:?}"
        );

        // Concurrent conflicting submissions under the same job_id -> exactly 1 admitted, rest rejected.
        let mut conflict_tasks = Vec::new();
        for i in 0..8u32 {
            let rt = runtime.clone();
            conflict_tasks.push(tokio::spawn(async move {
                rt.enqueue_job(GenerateReport {
                    account_id: format!("acct-conflict-{i}"),
                    report_type: "monthly".into(),
                })
                .job_id("race-conflict-1")
                .send()
                .await
            }));
        }
        let mut ok_count = 0usize;
        let mut conflict_count = 0usize;
        for task in conflict_tasks {
            match task.await.expect("join") {
                Ok(id) => {
                    assert_eq!(id, "race-conflict-1");
                    ok_count += 1;
                }
                Err(err) => {
                    assert!(
                        err.is_conflict(),
                        "{backend}: expected conflict, got {err:?}"
                    );
                    conflict_count += 1;
                }
            }
        }
        assert_eq!(
            ok_count, 1,
            "{backend}: exactly one conflicting submission must win"
        );
        assert_eq!(
            conflict_count, 7,
            "{backend}: remaining conflicting submissions must fail"
        );
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_file_restart_preserves_caller_assigned_identity_and_conflict_checks() {
    let path = temp_path("sqlite-restart");
    let path_str = path.to_string_lossy().into_owned();
    let payload = GenerateReport {
        account_id: "acct-persist".into(),
        report_type: "monthly".into(),
    };

    let rt1 = RuntimeSdk::sqlite_file(&path_str).await.expect("open 1");
    let pre = rt1.allocate_job_id().await.expect("alloc");
    let admitted = rt1
        .enqueue_job(payload.clone())
        .job_id(pre.clone())
        .idempotency_key("idem-persist-1")
        .send()
        .await
        .expect("submit 1");
    assert_eq!(admitted, pre);
    drop(rt1);

    let rt2 = RuntimeSdk::sqlite_file(&path_str).await.expect("open 2");
    let retry = rt2
        .enqueue_job(payload.clone())
        .job_id(pre.clone())
        .idempotency_key("idem-persist-1")
        .send()
        .await
        .expect("retry after restart");
    assert_eq!(retry, pre);

    let conflict = rt2
        .enqueue_job(GenerateReport {
            account_id: "acct-other".into(),
            report_type: "monthly".into(),
        })
        .job_id(pre.clone())
        .send()
        .await
        .expect_err("conflict after restart");
    assert!(conflict.is_conflict());

    drop(rt2);
    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "surreal-native")]
#[tokio::test]
async fn surreal_kv_restart_preserves_caller_assigned_identity_and_conflict_checks() {
    use stasis::application::runtime::runtime_factory::RuntimeComposition;

    let path = temp_path("surreal-restart");
    let path_str = path.to_string_lossy().into_owned();
    let payload = GenerateReport {
        account_id: "acct-surreal-persist".into(),
        report_type: "monthly".into(),
    };

    let rt1 = RuntimeSdk::surreal_kv(&path_str, "stasis", "runtime")
        .await
        .expect("open 1");
    let pre = rt1.allocate_job_id().await.expect("alloc");
    let admitted = rt1
        .enqueue_job(payload.clone())
        .job_id(pre.clone())
        .idempotency_key("idem-surreal-persist-1")
        .send()
        .await
        .expect("submit 1");
    assert_eq!(admitted, pre);
    if let RuntimeComposition::Surreal(rt) = rt1.runtime() {
        rt.job_store.db().shutdown().await.expect("shutdown 1");
    }
    drop(rt1);

    let rt2 = RuntimeSdk::surreal_kv(&path_str, "stasis", "runtime")
        .await
        .expect("open 2");
    let retry = rt2
        .enqueue_job(payload.clone())
        .job_id(pre.clone())
        .idempotency_key("idem-surreal-persist-1")
        .send()
        .await
        .expect("retry after restart");
    assert_eq!(retry, pre);

    let conflict = rt2
        .enqueue_job(GenerateReport {
            account_id: "acct-other".into(),
            report_type: "monthly".into(),
        })
        .job_id(pre.clone())
        .send()
        .await
        .expect_err("conflict after restart");
    assert!(conflict.is_conflict());

    if let RuntimeComposition::Surreal(rt) = rt2.runtime() {
        rt.job_store.db().shutdown().await.expect("shutdown 2");
    }
    drop(rt2);
    let _ = std::fs::remove_dir_all(&path);
}
