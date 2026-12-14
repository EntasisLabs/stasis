//! Fresh jobs from `RuntimeSdk::sqlite_file` and Surreal must get new ids after
//! a process restart and across concurrent producers. Published 0.16.0 restarts
//! the builder's counter at 1, so the second enqueue returns "job already exists".
//! An explicit idempotency key, a caller-supplied generator, and the in-memory
//! counter that simulation uses stay as they are.
#![allow(clippy::disallowed_methods)]
#[cfg(any(feature = "sqlite", feature = "surreal-native"))]
use std::path::PathBuf;
#[cfg(any(feature = "sqlite", feature = "surreal-native"))]
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use stasis::application::runtime::runtime_factory::RuntimeBackend;
use stasis::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::infrastructure::runtime::atomic_id_generator::AtomicIdGenerator;
use stasis::sdk_prelude::RuntimeSdk;

#[derive(Debug, Serialize, Deserialize)]
struct Probe {
    n: u32,
}

impl StasisJob for Probe {
    const NAME: &'static str = "probe.job";
    const VERSION: u32 = 1;
    type Output = ();
}

#[cfg(any(feature = "sqlite", feature = "surreal-native"))]
fn scratch(label: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("stasis-{label}-{}-{n}", std::process::id()))
}

#[cfg(feature = "sqlite")]
fn suffix(id: &str) -> u64 {
    id.rsplit_once('-')
        .and_then(|(_, tail)| tail.parse().ok())
        .unwrap_or(0)
}

async fn submit(sdk: &RuntimeSdk, n: u32) -> String {
    sdk.enqueue_job(Probe { n })
        .send()
        .await
        .unwrap_or_else(|err| panic!("enqueue {n}: {err}"))
}

#[cfg(any(feature = "sqlite", feature = "surreal-native"))]
async fn submit_key(sdk: &RuntimeSdk, n: u32, key: &str) -> String {
    sdk.enqueue_job(Probe { n })
        .idempotency_key(key)
        .send()
        .await
        .unwrap_or_else(|err| panic!("enqueue {key}: {err}"))
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_empty_file_starts_at_job_1() {
    let path = scratch("empty");
    let sdk = RuntimeSdk::sqlite_file(path.to_string_lossy().as_ref())
        .await
        .expect("open");
    assert_eq!(submit(&sdk, 1).await, "job-1");
    assert_eq!(submit(&sdk, 2).await, "job-2");
    drop(sdk);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn in_memory_default_and_explicit_counter_start_at_job_1() {
    let sdk = RuntimeSdk::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::InMemory))
        .await
        .unwrap();
    assert_eq!(submit(&sdk, 1).await, "job-1");

    let explicit = RuntimeSdk::from_builder(
        StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .with_id_generator(std::sync::Arc::new(AtomicIdGenerator::new(1))),
    )
    .await
    .unwrap();
    assert_eq!(submit(&explicit, 1).await, "job-1");
    assert_eq!(submit(&explicit, 2).await, "job-2");
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_file_restart_allocates_a_new_job_id() {
    let path = scratch("restart");
    let path_str = path.to_string_lossy().into_owned();
    let first_runtime = RuntimeSdk::sqlite_file(&path_str)
        .await
        .expect("first open");
    let first = submit(&first_runtime, 1).await;
    assert_eq!(first, "job-1");
    drop(first_runtime);

    let second_runtime = RuntimeSdk::sqlite_file(&path_str)
        .await
        .expect("second open");
    let second = submit(&second_runtime, 2).await;
    assert_ne!(second, first);
    let original = second_runtime.get_job(&first).await.unwrap().unwrap();
    assert_eq!(original.id, first);
    let created = second_runtime.get_job(&second).await.unwrap().unwrap();
    assert_eq!(created.id, second);
    drop(second_runtime);
    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_file_repeated_idempotency_key_returns_the_original_job() {
    let path = scratch("idem");
    let path_str = path.to_string_lossy().into_owned();
    let first_runtime = RuntimeSdk::sqlite_file(&path_str).await.unwrap();
    let first = submit_key(&first_runtime, 1, "order-7").await;
    drop(first_runtime);

    let second_runtime = RuntimeSdk::sqlite_file(&path_str).await.unwrap();
    let second = submit_key(&second_runtime, 2, "order-7").await;
    assert_eq!(first, second);
    let job = second_runtime.get_job(&first).await.unwrap().unwrap();
    assert_eq!(job.idempotency_key, "order-7");
    let distinct = submit(&second_runtime, 3).await;
    assert_ne!(distinct, first);
    drop(second_runtime);
    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn custom_generator_is_honored_and_later_default_ids_do_not_collide() {
    let path = scratch("custom");
    let path_str = path.to_string_lossy().into_owned();
    let custom = RuntimeSdk::from_builder(
        StasisRuntimeBuilder::new(RuntimeBackend::sqlite_file(&path_str))
            .with_id_generator(std::sync::Arc::new(AtomicIdGenerator::new(50))),
    )
    .await
    .unwrap();
    let first = submit(&custom, 1).await;
    assert_eq!(first, "job-50");
    let second_custom = submit(&custom, 2).await;
    assert_eq!(second_custom, "job-51");
    drop(custom);

    let default_runtime = RuntimeSdk::sqlite_file(&path_str).await.unwrap();
    let next = submit(&default_runtime, 3).await;
    assert_ne!(next, "job-50");
    assert_ne!(next, "job-51");
    assert!(
        suffix(&next) > suffix("job-51"),
        "default generator reused a lower id {next}"
    );
    assert!(default_runtime.get_job("job-50").await.unwrap().is_some());
    assert!(default_runtime.get_job(&next).await.unwrap().is_some());
    drop(default_runtime);
    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn concurrent_sqlite_producers_get_distinct_ids() {
    let path = scratch("concurrent");
    let path_str = path.to_string_lossy().into_owned();
    let warmup = RuntimeSdk::sqlite_file(&path_str).await.unwrap();
    drop(warmup);

    let mut tasks = Vec::new();
    for n in 0..8 {
        let path_str = path_str.clone();
        tasks.push(tokio::spawn(async move {
            let sdk = RuntimeSdk::sqlite_file(&path_str).await.expect("open");
            submit(&sdk, n).await
        }));
    }
    let mut ids = Vec::new();
    for task in tasks {
        ids.push(task.await.expect("task"));
    }
    ids.sort();
    let before = ids.len();
    ids.dedup();
    assert_eq!(ids.len(), before, "duplicate ids: {ids:?}");
    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_second_process_allocates_a_new_id() {
    if let Ok(path) = std::env::var("STASIS_ID_PROBE") {
        let out = std::env::var("STASIS_ID_OUT").expect("out path");
        let sdk = RuntimeSdk::sqlite_file(path).await.expect("child open");
        let id = submit(&sdk, 2).await;
        std::fs::write(out, &id).expect("write id");
        return;
    }

    let path = scratch("process");
    let path_str = path.to_string_lossy().into_owned();
    let out = scratch("process-out");
    let parent = RuntimeSdk::sqlite_file(&path_str).await.unwrap();
    let first = submit(&parent, 1).await;
    drop(parent);

    let output = std::process::Command::new(std::env::current_exe().expect("exe"))
        .args(["sqlite_second_process_allocates_a_new_id", "--exact"])
        .env("STASIS_ID_PROBE", &path_str)
        .env("STASIS_ID_OUT", &out)
        .output()
        .expect("spawn");
    assert!(
        output.status.success(),
        "child failed\nstdout {}\nstderr {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let second = std::fs::read_to_string(&out).expect("child id");
    assert_ne!(second.trim(), first);
    let check = RuntimeSdk::sqlite_file(&path_str).await.unwrap();
    assert!(check.get_job(&first).await.unwrap().is_some());
    assert!(check.get_job(second.trim()).await.unwrap().is_some());
    drop(check);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&out);
}

#[cfg(feature = "surreal-native")]
async fn shutdown_surreal(sdk: &RuntimeSdk) {
    use stasis::application::runtime::runtime_factory::RuntimeComposition;
    if let RuntimeComposition::Surreal(runtime) = sdk.runtime() {
        runtime
            .job_store
            .db()
            .shutdown()
            .await
            .expect("surreal shutdown releases the datastore lock");
    }
}

#[cfg(feature = "surreal-native")]
async fn surreal_pair(label: &str) -> (PathBuf, RuntimeSdk) {
    let path = scratch(label);
    let sdk = RuntimeSdk::surreal_kv(path.to_string_lossy().as_ref(), "stasis", "runtime")
        .await
        .unwrap_or_else(|err| panic!("surreal open: {err}"));
    (path, sdk)
}

#[cfg(feature = "surreal-native")]
#[tokio::test]
async fn surreal_kv_restart_allocates_a_new_job_id() {
    let (path, first_runtime) = surreal_pair("surreal-restart").await;
    let first = submit(&first_runtime, 1).await;
    assert_eq!(first, "job-1");
    shutdown_surreal(&first_runtime).await;
    drop(first_runtime);

    let second_runtime =
        RuntimeSdk::surreal_kv(path.to_string_lossy().as_ref(), "stasis", "runtime")
            .await
            .unwrap_or_else(|err| panic!("reopen: {err}"));
    let second = submit(&second_runtime, 2).await;
    assert_ne!(second, first);
    assert!(second_runtime.get_job(&first).await.unwrap().is_some());
    assert!(second_runtime.get_job(&second).await.unwrap().is_some());
    shutdown_surreal(&second_runtime).await;
    drop(second_runtime);
    let _ = std::fs::remove_dir_all(&path);
}

#[cfg(feature = "surreal-native")]
#[tokio::test]
async fn surreal_kv_repeated_idempotency_key_returns_the_original_job() {
    let (path, first_runtime) = surreal_pair("surreal-idem").await;
    let first = submit_key(&first_runtime, 1, "order-7").await;
    shutdown_surreal(&first_runtime).await;
    drop(first_runtime);
    let second_runtime =
        RuntimeSdk::surreal_kv(path.to_string_lossy().as_ref(), "stasis", "runtime")
            .await
            .unwrap();
    let second = submit_key(&second_runtime, 2, "order-7").await;
    assert_eq!(first, second);
    let distinct = submit(&second_runtime, 3).await;
    assert_ne!(distinct, first);
    shutdown_surreal(&second_runtime).await;
    drop(second_runtime);
    let _ = std::fs::remove_dir_all(&path);
}
