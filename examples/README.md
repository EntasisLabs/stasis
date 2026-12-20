# Examples

Examples under this directory are `cargo run -p stasis-rs --example <name>` programs. The default feature set is empty, so an example that needs SQLite, SurrealDB, or an LLM client says so below.

| Example | Features | What it shows |
| --- | --- | --- |
| [`embedded_typed_identity`](embedded_typed_identity.rs) | default | `#[derive(StasisJob)]`, `allocate_job_id`, caller-assigned `.job_id(...)`, and typed `JobHandle` |
| [`producer_and_worker`](producer_and_worker.rs) | default | Separate producer (`register_job` + `runtime.jobs()` discovery) and worker (`register_consumer`) |
| [`application_tools`](application_tools.rs) | default | `FunctionTool`, `StatefulTool`, and `DynamicTool` with `ToolContext` without a durable runtime |
| [`durable_job_tool`](durable_job_tool.rs) | default | Explicitly exposing a typed job via `JobTool<J>` with an admission policy |
| [`backend_portability`](backend_portability.rs) | default (`sqlite`, `surreal-native` optional) | Same consumer, handles, and `JobTool` unchanged across backends |
| [`receive_steps`](receive_steps.rs) | default | `StasisJob`, a receive endpoint, `ctx.service`, and `ctx.step` |
| [`runtime_in_memory`](runtime_in_memory.rs) | default | Enqueue a raw `NewJob` and read a stats snapshot |
| [`simple_agent`](simple_agent.rs) | default | `StasisSdk` with the mock LLM gateway |
| [`runtime_backends_profiles`](runtime_backends_profiles.rs) | `surreal-native` or `full` | Surreal backend selection |
| [`simple_agent_production`](simple_agent_production.rs) | `llm-genai` (included in `full`) | `GenaiLlmGateway` |
| [`team_role_workflows`](team_role_workflows.rs) | `ai` or `.with_ai()`, plus an LLM feature to execute | Team-role orchestration payloads |
| [`agentic_workflows_production`](agentic_workflows_production.rs) | `full` | Production-style agentic jobs against Surreal |
| [`cloudflare-durable-object`](cloudflare-durable-object) | wasm32 default kernel | Durable Object SQLite host |

```bash
cargo run -p stasis-rs --example embedded_typed_identity
cargo run -p stasis-rs --example producer_and_worker
cargo run -p stasis-rs --example application_tools
cargo run -p stasis-rs --example durable_job_tool
cargo run -p stasis-rs --example backend_portability
cargo run -p stasis-rs --example receive_steps
```

The book quickstart is [docs-book/src/getting-started.md](../docs-book/src/getting-started.md). Feature flags are in the [README](../README.md#feature-flags) and in the book.
