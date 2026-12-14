# Testing with stasis-sim

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Evolving
- Last Verified: 2026-12-14
- Verified Against:
  - stasis-sim/Cargo.toml
  - stasis-sim/src/model.rs
  - README.md

`stasis-sim` is a dev-only crate in this repository. It is not published and it is not a dependency of `stasis-rs`.

A seed builds a script of enqueues, workers, retries, and clock jumps. The same seed can inject SQL faults, crashes, a lossy outbox, and a scripted LLM. The script runs on the in-memory, SQLite, and Durable Object stores with a simulated clock. The harness checks that all three end in the same state, and checks every step against an independent job-state spec in `stasis-sim/src/model.rs`. When a fault flag is on for that step, a lost commit or a crash is one of the states the spec allows.

Pull requests run a fixed seed set. A nightly job runs a wider set. A failure writes `dst-failure.txt` and replays from its seed:

```bash
DST_SEED=1234 cargo test -p stasis-sim
```

The release binary is what CI runs:

```bash
cargo test -p stasis-sim --release -- --test-threads=1
```

`DST_SEEDS` and `DST_STEPS` widen the nightly run. The crate depends on `stasis-rs` with `sqlite` and `llm-chat`, not on `full`.
