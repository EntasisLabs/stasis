# Composable Tools and JobTool

Stasis provides concrete, model-independent tool wrappers that implement
`StasisTool` without requiring procedural macros, global state, or a durable
runtime:

- `FunctionTool`: wraps typed async (or sync) functions and closures with
  automatic JSON deserialization, serialization, and JSON Schema generation.
- `StatefulTool`: injects shared application services behind `Arc<S>` for
  concurrent invocation without cloning the underlying service.
- `DynamicTool`: owns runtime-generated names, descriptions, JSON schemas, and
  async callbacks (ideal for MCP, OpenAPI, plugins, and scripting) without
  leaking strings.
- `JobTool<J>`: explicitly exposes a selected durable `StasisJob` as a tool.

## Building standalone application tools

```rust
use std::sync::Arc;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::prelude::*;

#[derive(Deserialize, JsonSchema)]
struct LookupInput {
    key: String,
}

#[derive(Serialize, JsonSchema)]
struct LookupOutput {
    value: String,
}

struct Store {
    prefix: String,
}

impl Store {
    async fn get(&self, key: &str) -> Result<LookupOutput> {
        Ok(LookupOutput {
            value: format!("{}:{key}", self.prefix),
        })
    }
}

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let fn_tool = FunctionTool::sync(
    "upper",
    "Uppercase a key",
    |input: LookupInput| -> Result<LookupOutput> {
        Ok(LookupOutput { value: input.key.to_uppercase() })
    },
);

let store = Arc::new(Store { prefix: "prod".into() });
let stateful_tool = StatefulTool::from_arc(
    "store_get",
    "Look up a key from the store",
    store,
    |svc, input: LookupInput| async move { svc.get(&input.key).await },
);

let dynamic_tool = DynamicTool::new(
    format!("plugin.{}", "ping"),
    "Dynamic runtime ping tool",
    json!({ "type": "object" }),
    |_input| async { Ok::<_, StasisError>(json!({ "pong": true })) },
);

let registry = InMemoryToolRegistry::builder()
    .register(fn_tool)?
    .register(stateful_tool)?
    .register(dynamic_tool)?
    .build();

let out = registry
    .invoke_tool("store_get", json!({ "key": "alpha" }))
    .await?;
assert_eq!(out["value"], "prod:alpha");
# stasis::domain::errors::Result::Ok(())
# }).unwrap();
```

### Validation semantics

`InMemoryToolRegistry` performs lightweight structural pre-validation against
`input_schema` (top-level `type`, `required` keys, shallow property `type` and
`enum` checks, and `additionalProperties: false`). It does not implement a full
JSON Schema Draft-7 validator. `FunctionTool`, `StatefulTool`, `JobTool`, and
`#[stasis_tool]` additionally enforce full Serde deserialization into the Rust
input type.

Duplicate tool names fail deterministically with `StasisError::DuplicateTool`.
Use `replace_tool` when replacement is intentional.

## Tool invocation context

Use `ToolContext` with `invoke_tool_with_context` (or `ToolCancellation::new()`
for standalone cooperative cancellation, or `job_ctx.tool_context(...)` inside
a durable job):

- Carries `invocation_id`, optional `job_id`, `correlation_id`, `causation_id`,
  `trace_id`, `deadline`, and cooperative cancellation.
- **`ToolContext` is execution metadata, not authorization.** Applications and
  middleware remain responsible for authentication, permissions, and approval
  policy.
- Cancellation is cooperative and cannot undo external side effects that have
  already occurred.

## Exposing durable jobs as tools (`JobTool<J>`)

Jobs are never exposed as tools automatically. Construct `JobTool::<J>::new(runtime)`
for each job contract you want to expose:

```rust
use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, StasisJob)]
#[stasis_job(name = "docs.build_index", version = 1, output = (), queue = "indexing")]
struct BuildIndex {
    corpus: String,
}

# tokio::runtime::Runtime::new().unwrap().block_on(async {
let runtime = StasisRuntime::in_memory().await?;
let tool = JobTool::<BuildIndex>::new(runtime.clone())
    .description("Enqueue a durable index rebuild")
    .execution_mode(JobExecutionMode::Enqueue)
    .admission_policy(|input: &BuildIndex, _ctx: &ToolContext| {
        if input.corpus.is_empty() {
            return Err(StasisError::PortFailure("corpus must not be empty".into()));
        }
        Ok(())
    });

let tools = InMemoryToolRegistry::builder().register(tool)?.build();
let receipt = tools
    .invoke_tool_with_context(
        "docs.build_index",
        json!({ "corpus": "docs" }),
        ToolContext::new("inv-1").with_correlation_id("corr-1"),
    )
    .await?;
assert_eq!(receipt["job_type"], "docs.build_index");
assert_eq!(receipt["status"], "queued");
# stasis::domain::errors::Result::Ok(())
# }).unwrap();
```

Use `JobExecutionMode::Enqueue` (the default) whenever a job may run longer
than a tool call or when invoking tools from inside a constrained worker pool.
`JobExecutionMode::Wait { timeout }` is intended only for short-running jobs;
if `timeout` expires, `JobTool` returns `"timed_out": true` along with `job_id`
and leaves the durable job running.
