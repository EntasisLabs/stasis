# Examples

Examples under this directory are `cargo run -p stasis-rs --example <name>` programs. The default feature set is empty, so an example that needs SQLite, SurrealDB, or an LLM client says so below.

| Example | Features | What it shows |
| --- | --- | --- |
| [`receive_steps`](receive_steps.rs) | default | `StasisJob`, a receive endpoint, `ctx.service`, and `ctx.step` |
| [`runtime_in_memory`](runtime_in_memory.rs) | default | Enqueue a raw `NewJob` and read a stats snapshot |
| [`simple_agent`](simple_agent.rs) | default | `StasisSdk` with the mock LLM gateway |
| [`runtime_backends_profiles`](runtime_backends_profiles.rs) | `surreal-native` or `full` | Surreal backend selection |
| [`simple_agent_production`](simple_agent_production.rs) | `llm-genai` (included in `full`) | `GenaiLlmGateway` |
| [`team_role_workflows`](team_role_workflows.rs) | `ai` or `.with_ai()`, plus an LLM feature to execute | Team-role orchestration payloads |
| [`agentic_workflows_production`](agentic_workflows_production.rs) | `full` | Production-style agentic jobs against Surreal |
| [`cloudflare-durable-object`](cloudflare-durable-object) | wasm32 default kernel | Durable Object SQLite host |

```bash
cargo run -p stasis-rs --example receive_steps
cargo run -p stasis-rs --example runtime_in_memory
cargo run -p stasis-rs --example simple_agent
```

The book quickstart is [docs-book/src/getting-started.md](../docs-book/src/getting-started.md). Feature flags are in the [README](../README.md#feature-flags) and in the book.
