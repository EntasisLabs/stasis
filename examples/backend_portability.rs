//! Example 5 — Backend portability across Memory, SQLite, and SurrealDB.
//!
//! Runs the exact same consumer, typed job submission, handle inspection, and
//! `JobTool` workflow unchanged against every backend compiled into the build.
//!
//! Run with:
//! `cargo run -p stasis-rs --example backend_portability`
//! `cargo run -p stasis-rs --features sqlite --example backend_portability`
//! `cargo run -p stasis-rs --features sqlite,surreal-native --example backend_portability`

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(
    name = "portable.echo_job",
    version = 1,
    output = EchoResult,
    queue = "portable",
    schema = true
)]
struct EchoJob {
    message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct EchoResult {
    echoed: String,
}

struct EchoConsumer;

#[async_trait]
impl JobConsumer<EchoJob> for EchoConsumer {
    async fn consume(&self, job: EchoJob, _ctx: JobContext) -> JobResult<EchoResult> {
        Ok(EchoResult {
            echoed: job.message,
        })
    }
}

/// Application code that never depends on a specific storage backend.
async fn run_application(label: &str, runtime: StasisRuntime) -> Result<()> {
    runtime.register_consumer(EchoConsumer)?;

    let job_id = runtime.allocate_job_id().await?;
    let handle = runtime
        .enqueue_job(EchoJob {
            message: format!("hello from {label}"),
        })
        .job_id(job_id)
        .idempotency_key(format!("portable-{label}"))
        .submit()
        .await?;

    let tools = InMemoryToolRegistry::builder()
        .register(JobTool::<EchoJob>::new(runtime.clone()))?
        .build();
    let receipt = tools
        .invoke_tool(
            "portable.echo_job",
            json!({ "message": format!("via tool on {label}") }),
        )
        .await?;

    runtime.process_once("portable", "worker-1").await?;
    runtime.process_once("portable", "worker-1").await?;

    let direct = handle.result().await?;
    let tool_handle = runtime
        .attach_job::<EchoJob>(receipt["job_id"].as_str().expect("job_id"))
        .await?;
    let via_tool = tool_handle.result().await?;

    println!("[{label}] direct={direct:?} | via_tool={via_tool:?}");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    run_application("in-memory", StasisRuntime::in_memory().await?).await?;

    #[cfg(feature = "sqlite")]
    {
        run_application("sqlite-memory", StasisRuntime::sqlite_memory().await?).await?;
    }

    #[cfg(feature = "surreal-native")]
    {
        run_application(
            "surreal-mem",
            StasisRuntime::surreal_mem("stasis", "portability_demo").await?,
        )
        .await?;
    }

    Ok(())
}
