use std::future::{pending, ready};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use super::*;

struct ManualClock(Mutex<Instant>);

impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(tokio_mono().now())))
    }

    fn advance(&self, duration: Duration) {
        *self.0.lock().unwrap() += duration;
    }
}

impl MonoTime for ManualClock {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn sleep(&self, _: Duration) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        unreachable!("L1 expiry only reads monotonic time")
    }
}

struct FakeL2 {
    clock: Arc<ManualClock>,
    data: Mutex<HashMap<String, (Vec<u8>, Instant)>>,
    reads: AtomicUsize,
}

impl FakeL2 {
    fn new(clock: Arc<ManualClock>) -> Arc<Self> {
        Arc::new(Self {
            clock,
            data: Mutex::default(),
            reads: AtomicUsize::new(0),
        })
    }
}

crate::async_store! {
    impl WorkloadCacheL2 for FakeL2 {
        async fn get(&self, key: &str) -> Result<Option<WorkloadCacheEntry>> {
            self.reads.fetch_add(1, Relaxed);
            let data = self.data.lock().unwrap();
            Ok(data.get(key).and_then(|(value, expires)| {
                let remaining_ttl = expires.checked_duration_since(self.clock.now())?;
                (!remaining_ttl.is_zero()).then(|| WorkloadCacheEntry { value: value.clone(), remaining_ttl })
            }))
        }
        async fn insert(&self, key: &str, value: &[u8], ttl: Duration) -> Result<()> {
            self.data.lock().unwrap().insert(key.to_owned(), (value.to_vec(), self.clock.now() + ttl));
            Ok(())
        }
        async fn invalidate(&self, key: &str) -> Result<()> {
            self.data.lock().unwrap().remove(key);
            Ok(())
        }
    }
}

#[tokio::test]
async fn local_hits_do_not_refresh_ttl_invalidations_remove_and_capacity_evicts() {
    let clock = ManualClock::new();
    let config = WorkloadCacheConfig {
        l1_capacity: 2,
        max_entry_bytes: 2,
        l1_ttl: Duration::from_secs(10),
        ..Default::default()
    };
    let cache = WorkloadCache::with_clock(config, None, clock.clone()).unwrap();
    assert!(cache.get("a").await.is_none());
    cache.insert("a", &b"A"[..]).await.unwrap();
    clock.advance(Duration::from_secs(1));
    cache.insert("b", &b"B"[..]).await.unwrap();
    clock.advance(Duration::from_secs(1));
    assert_eq!(&*cache.get("a").await.unwrap(), b"A");
    cache.insert("c", &b"C"[..]).await.unwrap();
    assert_eq!(cache.0.l1.lock().unwrap().len(), 2);
    assert!(cache.get("b").await.is_none());
    assert!(cache.insert("a", vec![0, 1]).await.is_err());
    assert!(cache.insert("", vec![]).await.is_err());
    assert_eq!(&*cache.get("a").await.unwrap(), b"A");
    clock.advance(Duration::from_secs(8));
    assert!(cache.get("a").await.is_none());
    assert!(cache.get("c").await.is_some());
    cache.invalidate("c").await.unwrap();
    cache.invalidate("c").await.unwrap();
    assert!(cache.get("c").await.is_none());
}

#[tokio::test]
async fn l2_promotion_respects_remaining_ttl_and_invalidation() {
    let clock = ManualClock::new();
    let l2 = FakeL2::new(clock.clone());
    let config = WorkloadCacheConfig {
        l1_ttl: Duration::from_secs(5),
        l2_ttl: Duration::from_secs(6),
        ..Default::default()
    };
    let a = WorkloadCache::with_clock(config.clone(), Some(l2.clone()), clock.clone()).unwrap();
    let b = WorkloadCache::with_clock(config, Some(l2.clone()), clock.clone()).unwrap();
    a.insert("key", &b"value"[..]).await.unwrap();
    assert_eq!(&*a.get("key").await.unwrap(), b"value");
    assert_eq!(l2.reads.load(Relaxed), 0);
    clock.advance(Duration::from_secs(5));
    assert_eq!(&*b.get("key").await.unwrap(), b"value");
    assert_eq!(&*b.get("key").await.unwrap(), b"value");
    assert_eq!(l2.reads.load(Relaxed), 1);
    clock.advance(Duration::from_secs(1));
    assert!(b.get("key").await.is_none());
    a.insert("key", &b"new"[..]).await.unwrap();
    a.invalidate("key").await.unwrap();
    assert!(a.get("key").await.is_none());
    assert!(b.get("key").await.is_none());
}

struct BrokenL2(bool);
impl BrokenL2 {
    async fn fail<T>(&self) -> Result<T> {
        if self.0 {
            pending().await
        } else {
            Err(error("backend unavailable"))
        }
    }
}

crate::async_store! {
    impl WorkloadCacheL2 for BrokenL2 {
        async fn get(&self, _: &str) -> Result<Option<WorkloadCacheEntry>> { self.fail().await }
        async fn insert(&self, _: &str, _: &[u8], _: Duration) -> Result<()> { self.fail().await }
        async fn invalidate(&self, _: &str) -> Result<()> { self.fail().await }
    }
}

async fn assert_failure_behavior(hang: bool) {
    let config = WorkloadCacheConfig {
        l2_timeout: Duration::from_millis(5),
        ..Default::default()
    };
    let cache = WorkloadCache::new(config, Some(Arc::new(BrokenL2(hang)))).unwrap();
    assert!(cache.get("key").await.is_none());
    assert_eq!(
        cache
            .get_or_try_insert_with("key", || ready(Err("loader failed")))
            .await,
        Err("loader failed")
    );
    let value = cache
        .get_or_try_insert_with("key", || ready(Ok::<_, ()>(vec![42])))
        .await
        .unwrap();
    assert_eq!(&*value, &[42]);
    let result = cache.insert("key", vec![43]).await.unwrap_err().to_string();
    assert!(result.contains(if hang { "timed out" } else { "unavailable" }));
    assert_eq!(&*cache.get("key").await.unwrap(), &[43]);
    assert!(cache.invalidate("key").await.is_err());
    assert!(cache.get("key").await.is_none());
}

#[tokio::test]
async fn backend_errors_fail_open_for_cache_aside() {
    assert_failure_behavior(false).await;
}

#[tokio::test]
async fn backend_timeouts_fail_open_for_cache_aside() {
    assert_failure_behavior(true).await;
}

#[test]
fn invalid_limits_are_rejected() {
    let defaults = WorkloadCacheConfig::default();
    for config in [
        WorkloadCacheConfig {
            l1_capacity: 0,
            ..defaults.clone()
        },
        WorkloadCacheConfig {
            max_entry_bytes: 0,
            ..defaults.clone()
        },
        WorkloadCacheConfig {
            l1_ttl: Duration::ZERO,
            ..defaults.clone()
        },
        WorkloadCacheConfig {
            l1_ttl: Duration::MAX,
            ..defaults
        },
    ] {
        assert!(WorkloadCache::new(config, None).is_err());
    }
}
