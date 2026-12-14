# stasisd

Declarative engine (ADR-0008). It reads `stasisd/v1` YAML or TOML, validates it, and reconciles durable recurring schedules.

What it does:

- Discovers `*.toml`, `*.yaml`, and `*.yml`
- Validates cron (6 or 7 fields, seconds first, same parser as `RecurringDefinition`), timezone, known job types, duplicates, and payload size
- Reconciles managed ids (`stasisd:<id>`)
- Watches the config directory, ticks the runtime, and can serve `/healthz` and `/readyz`
- Removal policies: `drain` (default), `orphan`, `cancel` (disables the schedule and records a skip)

The runtime backend comes from the environment. `--once` reconciles and ticks once, then exits. The default mode watches the directory.

```bash
cargo run -p stasisd -- --config ./agents.d --once
cargo run -p stasisd -- --config ./agents.d --healthz-addr 127.0.0.1:8081
cargo test -p stasisd
```

`stasisd` depends on `stasis-rs` with the `native` feature, which is an alias of `full`.

See [the book](../docs-book/src/stasisd.md) and [docs/design/stasisd-declarative-engine-plan.md](../docs/design/stasisd-declarative-engine-plan.md).
