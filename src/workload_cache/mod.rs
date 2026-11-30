//! Opt-in cache-aside for workload data, independent of durable job state.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::domain::errors::{Result, StasisError};
use crate::infrastructure::runtime::monotonic_time::{MonoTime, tokio_mono};
use crate::infrastructure::runtime::portable_time::Instant;

#[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
mod redis;
#[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
pub use self::redis::RedisWorkloadCache;

/// Limits for an explicitly enabled cache. `Default` does not enable any runtime cache.
#[derive(Clone, Debug)]
pub struct WorkloadCacheConfig {
    /// Maximum resident L1 entries (including any expired entries not yet observed).
    pub l1_capacity: usize,
    /// Maximum combined UTF-8 key and binary value bytes per entry, for either tier.
    pub max_entry_bytes: usize,
    /// Maximum L1 lifetime. Hits do not refresh it.
    pub l1_ttl: Duration,
    /// L2 lifetime on write. Without L2 this is unused.
    pub l2_ttl: Duration,
    /// Maximum wait for each L2 operation.
    pub l2_timeout: Duration,
}

impl Default for WorkloadCacheConfig {
    fn default() -> Self {
        Self {
            l1_capacity: 256,
            max_entry_bytes: 64 * 1024,
            l1_ttl: Duration::from_secs(30),
            l2_ttl: Duration::from_secs(300),
            l2_timeout: Duration::from_millis(100),
        }
    }
}

/// An L2 hit and its remaining TTL at the time it was read from the backend.
pub struct WorkloadCacheEntry {
    pub value: Vec<u8>,
    pub remaining_ttl: Duration,
}

crate::async_store! {
    /// Optional shared tier. Implementations must enforce expiry, return remaining
    /// (not original) TTL, and treat removal of a missing key as success.
    /// Scope your adapter to a keyspace belonging to the workloads that share it.
    pub trait WorkloadCacheL2: Send + Sync {
        async fn get(&self, key: &str) -> Result<Option<WorkloadCacheEntry>>;
        async fn insert(&self, key: &str, value: &[u8], ttl: Duration) -> Result<()>;
        async fn invalidate(&self, key: &str) -> Result<()>;
    }
}

/// Cloneable cache handle; clones share L1 and L2. Construct once per worker
/// process (or per workload group), not once per job.
#[derive(Clone)]
pub struct WorkloadCache(Arc<Inner>);

struct Inner {
    config: WorkloadCacheConfig,
    l1: Mutex<HashMap<String, LocalEntry>>,
    l2: Option<Arc<dyn WorkloadCacheL2>>,
    clock: Arc<dyn MonoTime>,
}

struct LocalEntry {
    value: Arc<[u8]>,
    expires: Instant,
    last_used: Instant,
}

fn error(message: &str) -> StasisError {
    StasisError::PortFailure(format!("workload cache: {message}"))
}

impl WorkloadCache {
    /// Build an L1-only cache or supply a pluggable L2. This does not perform I/O.
    pub fn new(config: WorkloadCacheConfig, l2: Option<Arc<dyn WorkloadCacheL2>>) -> Result<Self> {
        Self::with_clock(config, l2, tokio_mono())
    }

    fn with_clock(
        config: WorkloadCacheConfig,
        l2: Option<Arc<dyn WorkloadCacheL2>>,
        clock: Arc<dyn MonoTime>,
    ) -> Result<Self> {
        if config.l1_capacity == 0 || config.max_entry_bytes == 0 {
            return Err(error("L1 capacity and entry byte limit must be positive"));
        }
        let now = clock.now();
        if config.l1_ttl.is_zero() || now.checked_add(config.l1_ttl).is_none() {
            return Err(error("L1 TTL must be positive and representable"));
        }
        if l2.is_some()
            && [config.l2_ttl, config.l2_timeout]
                .iter()
                .any(|d| d.is_zero() || now.checked_add(*d).is_none())
        {
            return Err(error(
                "L2 TTL and timeout must be positive and representable",
            ));
        }
        Ok(Self(Arc::new(Inner {
            config,
            l1: Mutex::new(HashMap::new()),
            l2,
            clock,
        })))
    }

    fn accepts(&self, key: &str, value_len: usize) -> bool {
        !key.is_empty() && key.len().saturating_add(value_len) <= self.0.config.max_entry_bytes
    }

    /// Return an L1 hit or consult L2. An L2 failure or timeout is a miss.
    /// L2 promotion never extends the entry's reported remaining lifetime.
    pub async fn get(&self, key: &str) -> Option<Arc<[u8]>> {
        if !self.accepts(key, 0) {
            return None;
        }
        {
            let mut l1 = self.0.l1.lock().unwrap();
            let now = self.0.clock.now();
            if let Some(entry) = l1.get_mut(key) {
                if entry.expires > now {
                    entry.last_used = now;
                    return Some(entry.value.clone());
                }
                l1.remove(key);
            }
        }
        let l2 = self.0.l2.as_ref()?;
        let started = self.0.clock.now();
        let hit = tokio::time::timeout(self.0.config.l2_timeout, l2.get(key))
            .await
            .ok()?
            .ok()??;
        if !self.accepts(key, hit.value.len()) {
            return None;
        }
        // Charge the full round trip against the server's remaining TTL.
        let remote_expiry = started.checked_add(hit.remaining_ttl)?;
        let now = self.0.clock.now();
        let expires = now.checked_add(self.0.config.l1_ttl)?.min(remote_expiry);
        let value = Arc::from(hit.value);
        self.put_local(key, &value, expires).then_some(value)
    }

    /// Replace this key in L1 and attempt to update L2. An L2 error is reported,
    /// but does not roll back L1. Invalid keys and oversized values are rejected
    /// without modifying either tier.
    pub async fn insert(&self, key: &str, value: impl Into<Arc<[u8]>>) -> Result<()> {
        let value = value.into();
        if !self.accepts(key, value.len()) {
            return Err(error(
                "empty key or entry exceeds the configured byte limit",
            ));
        }
        let config = &self.0.config;
        let ttl = if self.0.l2.is_some() {
            config.l1_ttl.min(config.l2_ttl)
        } else {
            config.l1_ttl
        };
        let expires = self
            .0
            .clock
            .now()
            .checked_add(ttl)
            .ok_or_else(|| error("L1 TTL overflow"))?;
        self.put_local(key, &value, expires);
        if let Some(l2) = &self.0.l2 {
            tokio::time::timeout(config.l2_timeout, l2.insert(key, &value, config.l2_ttl))
                .await
                .map_err(|_| error("L2 insert timed out"))??;
        }
        Ok(())
    }

    /// Best-effort cache-aside: load on a miss, cache only success, and preserve
    /// the loader's result even if writing the cache fails. Concurrent misses
    /// can run the loader more than once.
    pub async fn get_or_try_insert_with<E, F>(
        &self,
        key: &str,
        load: impl FnOnce() -> F,
    ) -> std::result::Result<Arc<[u8]>, E>
    where
        F: Future<Output = std::result::Result<Vec<u8>, E>>,
    {
        if let Some(value) = self.get(key).await {
            return Ok(value);
        }
        let value: Arc<[u8]> = load().await?.into();
        let _ = self.insert(key, value.clone()).await;
        Ok(value)
    }

    /// Delete from L2, if present, and evict from this process even on L2 error.
    /// Other processes' L1 entries remain until TTL (no distributed coherence).
    pub async fn invalidate(&self, key: &str) -> Result<()> {
        if !self.accepts(key, 0) {
            return Err(error("empty or oversized key"));
        }
        let result = if let Some(l2) = &self.0.l2 {
            tokio::time::timeout(self.0.config.l2_timeout, l2.invalidate(key))
                .await
                .unwrap_or_else(|_| Err(error("L2 invalidation timed out")))
        } else {
            Ok(())
        };
        self.0.l1.lock().unwrap().remove(key);
        result
    }

    fn put_local(&self, key: &str, value: &Arc<[u8]>, expires: Instant) -> bool {
        let mut l1 = self.0.l1.lock().unwrap();
        let now = self.0.clock.now();
        if expires <= now {
            return false;
        }
        if let Some(entry) = l1.get_mut(key) {
            *entry = LocalEntry {
                value: value.clone(),
                expires,
                last_used: now,
            };
            return true;
        }
        if l1.len() == self.0.config.l1_capacity
            && let Some(victim) = l1
                .iter()
                .min_by_key(|(_, entry)| (entry.expires > now, entry.last_used))
                .map(|(key, _)| key.clone())
        {
            l1.remove(&victim);
        }
        l1.insert(
            key.to_owned(),
            LocalEntry {
                value: value.clone(),
                expires,
                last_used: now,
            },
        );
        true
    }
}

#[cfg(test)]
mod tests;
