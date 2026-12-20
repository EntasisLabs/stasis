use std::time::Duration;

use redis::aio::{ConnectionManager, ConnectionManagerConfig};

use super::{WorkloadCacheEntry, WorkloadCacheL2, error};
use crate::domain::errors::Result;

/// Shared cache tier for native builds with the `redis` feature. Keys are
/// separate from Stasis's durable runtime state.
#[derive(Clone)]
pub struct RedisWorkloadCache {
    connection: ConnectionManager,
    prefix: String,
}

impl RedisWorkloadCache {
    /// Establish a Redis connection explicitly; configuration/connection errors
    /// are returned to the caller. The URL may contain credentials and is not logged.
    pub async fn connect(url: &str, namespace: &str) -> Result<Self> {
        if namespace.is_empty()
            || namespace.len() > 128
            || !namespace
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(error(
                "Redis namespace must be 1–128 ASCII letters, digits, hyphens, underscores or dots",
            ));
        }
        let client = redis::Client::open(url).map_err(|_| error("invalid Redis URL"))?;
        let config = ConnectionManagerConfig::new()
            .set_number_of_retries(0)
            .set_connection_timeout(Duration::from_secs(2))
            .set_response_timeout(Duration::from_secs(2));
        let connection = client
            .get_connection_manager_with_config(config)
            .await
            .map_err(|_| error("Redis connection failed"))?;
        Ok(Self {
            connection,
            prefix: format!("stasis:workload-cache:v1:{namespace}:"),
        })
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

// Read bytes and remaining TTL together; a concurrent SET cannot pair old bytes
// with a new TTL. Ignore missing, persistent, and about-to-expire entries.
const READ: &str = r#"
local ttl = redis.call('PTTL', KEYS[1])
if ttl <= 0 then return nil end
local value = redis.call('GET', KEYS[1])
if not value then return nil end
return {value, ttl}
"#;

crate::async_store! {
    impl WorkloadCacheL2 for RedisWorkloadCache {
        async fn get(&self, key: &str) -> Result<Option<WorkloadCacheEntry>> {
            let hit: Option<(Vec<u8>, u64)> = redis::cmd("EVAL")
                .arg(READ).arg(1).arg(self.key(key))
                .query_async(&mut self.connection.clone()).await
                .map_err(|_| error("Redis read failed"))?;
            Ok(hit.map(|(value, ms)| WorkloadCacheEntry { value, remaining_ttl: Duration::from_millis(ms) }))
        }

        async fn insert(&self, key: &str, value: &[u8], ttl: Duration) -> Result<()> {
            let ms = i64::try_from(ttl.as_millis()).ok().filter(|ms| *ms > 0)
                .ok_or_else(|| error("Redis TTL must be at least 1 ms and fit a signed 64-bit millisecond count"))?;
            redis::cmd("SET").arg(self.key(key)).arg(value).arg("PX").arg(ms)
                .query_async(&mut self.connection.clone()).await
                .map_err(|_| error("Redis write failed"))
        }

        async fn invalidate(&self, key: &str) -> Result<()> {
            let _: u64 = redis::cmd("DEL").arg(self.key(key))
                .query_async(&mut self.connection.clone()).await
                .map_err(|_| error("Redis invalidation failed"))?;
            Ok(())
        }
    }
}
