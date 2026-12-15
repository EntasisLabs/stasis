# Deployment

## Document Metadata

- Document Type: Operational Runbook
- Audience: Engineer, SRE
- Stability: Evolving
- Last Verified: 2026-12-14
- Verified Against:
  - Cargo.toml
  - src/sdk/worker.rs
  - src/bin/stasis_dashboard.rs
  - stasisd/src/config.rs

Pick a feature set, a store, and a process that runs `worker()`.

## Features and store

The default build is the in-memory kernel. A single host that should look like the 0.16 stack uses `full`:

```toml
stasis-rs = { version = "0.18", features = ["full"] }
```

`native` is an alias of `full`. Add `transport-rabbitmq` when the host consumes from RabbitMQ. Do not enable `full` on `wasm32`. The flag table is [Feature flags](./feature-flags.md). The store table is [Storage backends](./storage-backends.md).

Open the runtime with `RuntimeSdk::sqlite_file`, `RuntimeSdk::surreal_kv`, or `RuntimeSdk::in_memory`, then call `worker().queues([...]).concurrency(n).run()`. One process can host the worker. Another can enqueue. They must share the same database file or Surreal namespace. The in-memory store does not cross a process boundary.

## Dashboard

The dashboard binary needs the `dashboard` feature, which `full` includes:

```bash
cargo run --features dashboard --bin stasis_dashboard
```

It binds `127.0.0.1:3007` unless configured otherwise. Routes, auth, and the poison page are in the [Dashboard operations guide](./dashboard-operations-guide.md).

## stasisd

`stasisd` reconciles YAML or TOML schedules into the runtime. It is a separate crate in this repository:

```bash
cargo run -p stasisd -- --config ./agents.d --once
```

The long-running mode watches the directory, ticks, and can serve `/healthz`. See [`stasisd`](./stasisd.md) and the [operator runbook](./stasisd-runbook.md).

## Configuration

Environment variables, the secrets directory, and `.env` loading are [Environment configuration](./environment-configuration.md). `.env` loading needs `env-fs`.

This repository does not deploy the book or the runstasis.io demo from CI. The demo process is `stasis-demo-host`, documented in that crate's README. Publishing `stasis-rs` or `stasis-wasm` is a release step, not a deploy step. See `RELEASE.md`.
