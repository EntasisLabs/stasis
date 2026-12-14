# Storage backends

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/composition/runtime_composition.rs
  - src/sdk/runtime_sdk.rs
  - Cargo.toml

Every backend runs the same job engine. Code written against one runs on the others. SurrealDB is one backend, not the default store.

| Backend | Constructor | Feature |
| --- | --- | --- |
| In memory | `RuntimeSdk::in_memory()` | default (always compiled) |
| SQLite file | `RuntimeSdk::sqlite_file(path)` | `sqlite` (included in `full`) |
| SQLite in memory | `RuntimeSdk::sqlite_memory()` | `sqlite` |
| SurrealDB embedded (SurrealKV) | `RuntimeSdk::surreal_kv(path, ns, db)` | `surreal-native` (included in `full`) |
| SurrealDB memory engine | `RuntimeBackend::surreal_mem(ns, db)` | `surreal-native` |
| SurrealDB WebSocket | `RuntimeSdk::surreal_ws(url, ns, db)` | `surreal-ws` on wasm; `surreal-native` also speaks WebSocket |
| Cloudflare Durable Objects | the Workers example | default features on `wasm32` |

```rust
use stasis::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let stasis = RuntimeSdk::in_memory().await?;
    let _ = stasis.stats_snapshot(100).await?;
    Ok(())
}
```

For a file that survives a restart, enable `sqlite` or `full` and call `RuntimeSdk::sqlite_file("./stasis.sqlite")`. The job is written before `send` returns.

`StasisRuntimeBuilder::new(RuntimeBackend::...)` is the same choice with room for services, receive endpoints, and `.with_ai()`. Schema details:

- [SQLite schema](./sqlite-schema.md)
- [SurrealDB schema](./surrealdb-schema.md)
- [Workers Durable Object SQLite](./workers-durable-sqlite.md)

Do not enable `native`, `full`, `surreal-native`, or `grapheme-host` on `wasm32`. The crate fails to compile if you do.
