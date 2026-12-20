#![cfg(not(target_arch = "wasm32"))]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

use serde::{Deserialize, Serialize};
use stasis::prelude::*;
use stasis::workload_cache::{WorkloadCache, WorkloadCacheConfig};

#[derive(Serialize, Deserialize)]
struct Lookup;

impl StasisJob for Lookup {
    const NAME: &'static str = "lookup";
    const VERSION: u32 = 1;
    type Output = ();
}

struct Consumer {
    cache_enabled: bool,
    loads: Arc<AtomicUsize>,
    executions: Arc<AtomicUsize>,
}

#[stasis::async_trait]
impl JobConsumer<Lookup> for Consumer {
    async fn consume(&self, _: Lookup, ctx: JobContext) -> JobResult<()> {
        assert_eq!(ctx.workload_cache().is_some(), self.cache_enabled);
        self.executions.fetch_add(1, Relaxed);
        let value = ctx
            .load_cached("test:v1:key", || async {
                self.loads.fetch_add(1, Relaxed);
                Ok::<_, JobConsumeError>(vec![42])
            })
            .await?;
        assert_eq!(&*value, &[42]);
        Ok(())
    }
}

async fn run_jobs(sdk: RuntimeSdk, expected_loads: usize) {
    let cache_enabled = expected_loads == 1;
    let loads = Arc::new(AtomicUsize::new(0));
    let executions = Arc::new(AtomicUsize::new(0));
    assert_eq!(sdk.workload_cache().is_some(), cache_enabled);
    sdk.register_consumer(Consumer {
        cache_enabled,
        loads: loads.clone(),
        executions: executions.clone(),
    })
    .unwrap();
    for _ in 0..2 {
        let job = sdk.enqueue_job(Lookup).send().await.unwrap();
        let worker_sdk = sdk.clone();
        assert!(
            worker_sdk
                .process_once("default", "test-worker")
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            sdk.get_job(&job).await.unwrap().unwrap().state,
            JobState::Succeeded
        );
    }
    assert_eq!(loads.load(Relaxed), expected_loads);
    assert_eq!(executions.load(Relaxed), 2);
    if let Some(cache) = sdk.workload_cache() {
        assert_eq!(&*cache.get("test:v1:key").await.unwrap(), &[42]);
    }
}

#[tokio::test]
async fn disabled_by_default_runs_both_loads_and_jobs() {
    run_jobs(RuntimeSdk::in_memory().await.unwrap(), 2).await;
}

#[tokio::test]
async fn builder_injects_one_cache_across_multiple_jobs_and_sdk_clones() {
    let cache = WorkloadCache::new(WorkloadCacheConfig::default(), None).unwrap();
    let sdk = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .with_workload_cache(cache.clone())
        .build_stasis_runtime()
        .await
        .unwrap();
    run_jobs(sdk, 1).await;
    assert_eq!(&*cache.get("test:v1:key").await.unwrap(), &[42]);
}

#[tokio::test]
async fn cache_can_be_attached_to_an_existing_sdk() {
    let cache = WorkloadCache::new(WorkloadCacheConfig::default(), None).unwrap();
    let sdk = RuntimeSdk::in_memory().await.unwrap();
    let cached_sdk = sdk.clone().with_workload_cache(cache);
    assert!(sdk.workload_cache().is_none());
    run_jobs(cached_sdk, 1).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_runtime_injects_the_same_workload_cache() {
    let cache = WorkloadCache::new(WorkloadCacheConfig::default(), None).unwrap();
    let sdk = RuntimeSdk::sqlite_memory()
        .await
        .unwrap()
        .with_workload_cache(cache);
    run_jobs(sdk, 1).await;
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires a disposable Redis server"]
async fn redis_l2_shares_binary_values_with_expiry_and_namespace_isolation() {
    use stasis::workload_cache::{RedisWorkloadCache, WorkloadCacheL2};
    use std::time::Duration;

    let url = std::env::var("STASIS_TEST_REDIS_URL").expect("provide a disposable Redis fixture");
    let namespace = format!("cache-test-{}", uuid::Uuid::new_v4());
    let first = Arc::new(RedisWorkloadCache::connect(&url, &namespace).await.unwrap());
    let second = Arc::new(RedisWorkloadCache::connect(&url, &namespace).await.unwrap());
    let other = RedisWorkloadCache::connect(&url, &format!("{namespace}-other"))
        .await
        .unwrap();
    let config = WorkloadCacheConfig {
        l2_ttl: Duration::from_secs(10),
        l2_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let writer = WorkloadCache::new(config.clone(), Some(first.clone())).unwrap();
    let reader = WorkloadCache::new(config.clone(), Some(second.clone())).unwrap();
    let cold = WorkloadCache::new(config, Some(second.clone())).unwrap();
    let payload = &[0x00, 0xff, 0x80, b'X'];
    assert!(reader.get("key").await.is_none());
    writer.insert("key", &payload[..]).await.unwrap();
    assert_eq!(&*reader.get("key").await.unwrap(), payload);
    assert!(other.get("key").await.unwrap().is_none());
    writer.invalidate("key").await.unwrap();
    assert!(writer.get("key").await.is_none());
    assert!(cold.get("key").await.is_none());
    // Invalidation is not broadcast to a different process's already warm L1.
    assert_eq!(&*reader.get("key").await.unwrap(), payload);
    first
        .insert("expires", b"x", Duration::from_secs(1))
        .await
        .unwrap();
    let entry = second.get("expires").await.unwrap().unwrap();
    assert_eq!(entry.value, b"x");
    assert!(entry.remaining_ttl <= Duration::from_secs(1));
    tokio::time::sleep(entry.remaining_ttl + Duration::from_millis(30)).await;
    assert!(second.get("expires").await.unwrap().is_none());
}
