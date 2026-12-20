# Feature flags

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - Cargo.toml
  - README.md

Default features are empty. `cargo add stasis-rs` builds the in-memory kernel: typed jobs, workers, waits, steps, continuations, and the in-memory receive source.

```toml
stasis-rs = { version = "0.19", features = ["full"] }
```

`stasis-rs = { version = "0.19", features = ["full"] }` restores the 0.16 host graph. `--no-default-features` is the same as the default, including on `wasm32`. Do not enable `native`, `full`, `surreal-native`, or `grapheme-host` on `wasm32`.

| Feature | What it adds |
| --- | --- |
| `full` | The 0.16 host graph: `dashboard`, `surreal-native`, `sqlite`, `llm-genai`, `grapheme-host`, `env-fs`, `locus`, `locus-http`, `transport-http` |
| `native` | Alias of `full`. `stasisd` and existing manifests keep working |
| `ai` | Registers prompt, tool-loop, agent, memory, orchestration, and workflow handlers from `StasisRuntimeBuilder::new`. Does not link Locus; enable `locus` for those adapters. `.with_ai()` registers the same handlers without this feature |
| `sqlite` | SQLite job storage (rusqlite). Locus-on-SQLite is the `locus` feature |
| `surreal` / `surreal-native` / `surreal-ws` | SurrealDB adapters / embedded engines / remote WebSocket only |
| `dashboard` | Axum dashboard. In-memory backend unless you also enable `sqlite` or `surreal-native` |
| `dashboard-embedded` | `add_dashboard_with` for mounting the dashboard in your Axum router |
| `http-client` | `reqwest` for webhooks and the cluster forwarder (rustls on native, `fetch` on wasm32) |
| `http-wasm` | Alias of `http-client` |
| `transport-http` | Native HTTP receive listener (axum) plus `http-client` |
| `llm-genai` / `llm-openai-http` | LLM jobs through `genai` / any OpenAI-compatible HTTP API (wasm-safe). Both enable `http-client`. `llm-chat` is the shared handler switch they turn on |
| `locus` | Locus memory (`locus-core-rs`, `locus-sdk`, and on native the SQLite adapter) |
| `locus-http` | `system1_endpoint` via locus-sdk `HttpSystem1` (included in `full`) |
| `locus-persist` | Browser and remote Locus storage (`locus-surreal-adapter`) |
| `grapheme` / `grapheme-host` | Grapheme workflows in-process (wasm-safe) / with the native host SDK |
| `grapheme-full` | `grapheme-host` plus the extended Grapheme modules |
| `env-fs` | `.env` files via dotenvy |
| `transport-kafka`, `transport-rabbitmq` | Kafka publish, and RabbitMQ publish plus receive |
| `otel` | OpenTelemetry export |

## Version floors

These features do not add APIs. They pin transitive crates that the published graph can still resolve too low.

| Feature | What it pins |
| --- | --- |
| `portable-floors` | `crossbeam-epoch` and `chacha20`. Pure Rust. Pulled in by `surreal` and `grapheme` |
| `tls-floors` | `rustls`, webpki, and `h2`. Native only. Pulled in by `dashboard`, `transport-http`, `llm-genai`, `surreal-native`, and `grapheme-host` |
| `native-floors` | `portable-floors`, `tls-floors`, plus `ammonia`, `ctutils`, and `spin`. Used by the Surreal native engines and the Grapheme host |

You do not enable the floor features yourself unless you are building a custom combination that links those crates without going through `full`.
