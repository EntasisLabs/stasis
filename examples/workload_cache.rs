use std::time::Duration;

use serde::{Deserialize, Serialize};
use stasis::prelude::*;
use stasis::workload_cache::{WorkloadCache, WorkloadCacheConfig};

#[derive(Serialize, Deserialize)]
struct Lookup {
    product_id: u64,
}

impl StasisJob for Lookup {
    const NAME: &'static str = "example.product_lookup";
    const VERSION: u32 = 1;
    type Output = ();
}

struct Consumer;

#[stasis::async_trait]
impl JobConsumer<Lookup> for Consumer {
    async fn consume(&self, job: Lookup, ctx: JobContext) -> JobResult<()> {
        let key = format!("products:v1:{}", job.product_id);
        let bytes = ctx
            .load_cached(&key, || async {
                println!("Loading {key} from the source");
                Ok::<_, JobConsumeError>(b"Example product".to_vec())
            })
            .await?;
        println!("{}", String::from_utf8_lossy(&bytes));
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = WorkloadCacheConfig {
        l1_capacity: 128,
        l1_ttl: Duration::from_secs(15),
        ..Default::default()
    };
    let cache = WorkloadCache::new(config, None)?;
    let sdk = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .with_workload_cache(cache.clone())
        .build_stasis_runtime()
        .await?;
    sdk.register_consumer(Consumer)?;

    for _ in 0..2 {
        sdk.enqueue_job(Lookup { product_id: 42 }).send().await?;
        sdk.process_once("default", "example-worker").await?;
    }
    // After committing an update to the authoritative source:
    cache.invalidate("products:v1:42").await?;
    Ok(())
}
