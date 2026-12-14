//! Read a job's state, attempts, and persisted output after one worker pass.
//!
//! ```sh
//! cargo run --example check_job_outcome
//! ```
//!
//! A failed attempt shows `JobAttemptOutcome::RetryableFailure` or `FatalFailure`
//! and `error_message`. A successful prompt attempt stores `output_text` in
//! `diagnostics`. This example uses a typed consumer so the output is the
//! `output` field of the attempt diagnostics.
use serde::{Deserialize, Serialize};
use stasis::async_trait;
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::job_attempt::JobAttemptOutcome;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::runtime_prelude::{JobConsumer, JobContext, JobResult};
use stasis::sdk_prelude::RuntimeSdk;

#[derive(Debug, Serialize, Deserialize)]
struct CheckPayload {
    note: String,
}

impl StasisJob for CheckPayload {
    const NAME: &'static str = "example.check";
    const VERSION: u32 = 1;
    type Output = String;
}

struct CheckConsumer;

#[async_trait]
impl JobConsumer<CheckPayload> for CheckConsumer {
    async fn consume(&self, job: CheckPayload, _ctx: JobContext) -> JobResult<String> {
        Ok(format!("checked {}", job.note))
    }
}

#[tokio::main]
async fn main() -> stasis::domain::errors::Result<()> {
    let path = std::env::temp_dir().join(format!("stasis-check-job-{}", std::process::id()));
    let sdk = RuntimeSdk::sqlite_file(path.to_string_lossy().as_ref()).await?;
    sdk.register_consumer(CheckConsumer)?;
    let id = sdk
        .enqueue_job(CheckPayload {
            note: "order-7".into(),
        })
        .send()
        .await?;
    let processed = sdk.process_once("default", "worker-check").await?;
    assert_eq!(processed.as_deref(), Some(id.as_str()));

    let job = sdk.get_job(&id).await?.expect("job was persisted");
    let attempts = sdk.list_job_attempts(&id).await?;
    println!("job {} state {:?}", job.id, job.state);
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, JobAttemptOutcome::Succeeded);
    let diagnostics = attempts[0].diagnostics.as_deref().unwrap_or("");
    println!(
        "attempt {} outcome {:?} diagnostics {diagnostics}",
        attempts[0].attempt_number, attempts[0].outcome
    );
    assert!(diagnostics.contains("checked order-7"), "{diagnostics}");
    if let Some(error) = job.last_error.as_deref() {
        println!("last_error {error}");
    }
    println!("output persisted");
    let _ = std::fs::remove_file(path);
    Ok(())
}
