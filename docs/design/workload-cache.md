# Opt-in workload cache

The workload cache is for reusable **application data**, not job outputs, job
state, leases, scheduling, retries, or other durable runtime state. It is off by
default, does not read environment variables, and performs no work unless a
handler or application explicitly uses it. Jobs still execute on hits.

## Enable and use it

Create one `WorkloadCache` per worker process or workload group. Pass it to
`StasisRuntimeBuilder::with_workload_cache` or attach it to an existing SDK
with `RuntimeSdk::with_workload_cache` **before** cloning it for workers.
Clones made afterward and their `JobContext`s share the cache; separately
constructed caches have separate L1s. Application code can also inject the handle
into its own types directly or use `RuntimeSdk::workload_cache()`.

In a handler, call `ctx.load_cached(key, || async { … })` with a loader returning
`Result<Vec<u8>, E>`. The result is shared binary data (`Arc<[u8]>`). When caching
is disabled it always calls the loader. When enabled it tries L1, then L2 (if
configured), then the loader. Only successful loads are cached, and concurrent
misses can run the loader more than once. Use `ctx.workload_cache()` for explicit
`get`, `insert`, or `invalidate` calls. The [local example](../../examples/workload_cache.rs)
runs with `cargo run -p stasis-rs --no-default-features --example workload_cache`.

Include workload, tenant/authorization scope where relevant, and data-format
version in keys. Only cache data that may be shared by every reader of that key.
Use a different namespace for each environment or trust boundary. Use the source
of truth for correctness-sensitive reads.

## Limits, expiry, and invalidation

| Setting | Default | Effect |
| --- | --- | --- |
| `l1_capacity` | 256 entries | L1 evicts expired entries first, otherwise a least-recently-used entry (ties unspecified). |
| `max_entry_bytes` | 64 KiB | Maximum combined key and value size, applied to both tiers by the cache handle. Empty keys are rejected. |
| `l1_ttl` | 30 s | Maximum local lifetime. |
| `l2_ttl` | 300 s | Shared lifetime on insert. |
| `l2_timeout` | 100 ms | Maximum wait per shared operation. A full miss plus write can wait twice. |

The L1 resident entry count and key/value storage are bounded; allocator and
entry overhead, in-flight reads, and values still held by callers are not
included. Expiry is lazy and monotonic. Reads do not refresh expiry. Inserts
replace the value and start a fresh TTL; with L2, a local insert uses the shorter
TTL. Promotion from L2 is capped by both the local TTL and remaining shared TTL,
conservatively reduced by the round-trip duration. The L2 operator controls total
shared capacity and eviction separately.

After updating the source of truth, `invalidate(key)` removes the shared copy
and evicts the local copy, even if the shared delete fails. Missing keys are
fine. Other processes can serve warm copies until their local TTLs expire; no
broadcast invalidation, distributed locking, or ordering against concurrent
loads and writes is provided. A concurrent load may repopulate a key. Use
versioned keys or bypass the cache when stronger guarantees are required.

## Failures and L2 adapters

L2 errors and timeouts are treated as misses by reads. Direct `insert` and
`invalidate` return L2 failures to the caller; the local change still takes
effect. `load_cached` (or `WorkloadCache::get_or_try_insert_with`) preserves
loader errors and successful results, ignoring cache write failures, including
oversized entries. A timed-out operation may have reached the backend. Handle
shared invalidation errors explicitly if stale data matters. The cache does not
retry operations itself.

Implement `WorkloadCacheL2` for a custom adapter (use `stasis::async_trait` on
native Rust). Implement expiry in the backend, return the *remaining* TTL on a
hit, and make deletion of a missing key idempotent. Keep the adapter async and
nonblocking so the Tokio timeout can take effect. A shared backend should limit
responses and total storage independently of the L1 bounds.

On native builds with `--features redis`, use the optional Redis adapter with
any Stasis runtime backend, including InMemory or SQLite. It does not use or
modify durable job state (this feature does not add a Redis runtime backend):

```rust,ignore
use std::sync::Arc;
use stasis::prelude::*;
use stasis::workload_cache::{RedisWorkloadCache, WorkloadCache, WorkloadCacheConfig};

// `redis_url` comes from your own configuration/secrets provider.
let l2 = RedisWorkloadCache::connect(&redis_url, "catalog-prod").await?;
let cache = WorkloadCache::new(WorkloadCacheConfig::default(), Some(Arc::new(l2)))?;
let sdk = RuntimeSdk::in_memory().await?.with_workload_cache(cache);
```

Explicit connection errors are returned; choose at startup whether to use L1 only
or fail to start. Redis uses millisecond TTLs (`SET … PX`) and reads the value and
remaining TTL atomically using `EVAL` (`GET` and `PTTL`). The Redis identity must
be permitted to execute these commands and `DEL` on
`stasis:workload-cache:v1:<namespace>:*`. Use a disposable Redis instance for
integration tests; the Redis example test is ignored by default:

```sh
# STASIS_TEST_REDIS_URL must point to a disposable fixture.
cargo test -p stasis-rs --no-default-features --features redis \
  --test workload_cache redis_l2_shares_binary_values -- --ignored
```
