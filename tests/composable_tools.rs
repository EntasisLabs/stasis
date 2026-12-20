//! Comprehensive tests for Workstreams C & D: FunctionTool, StatefulTool, DynamicTool,
//! ToolRegistryBuilder, ToolBundle/ToolSet, ToolContext, cancellation, deadlines, and
//! interoperability with #[stasis_tool] macro tools.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::json;
use stasis::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
struct WeatherInput {
    city: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
struct WeatherOutput {
    temperature: f64,
    condition: String,
}

async fn get_weather(input: WeatherInput) -> Result<WeatherOutput> {
    Ok(WeatherOutput {
        temperature: 21.5,
        condition: format!("sunny in {}", input.city),
    })
}

#[derive(Debug, Deserialize, JsonSchema)]
struct MacroEchoInput {
    text: String,
}

#[derive(Debug, Serialize, JsonSchema)]
struct MacroEchoOutput {
    echoed: String,
}

#[stasis_tool(
    name = "macro_echo",
    description = "Macro-generated echo tool",
    output_schema = true
)]
async fn macro_echo(input: MacroEchoInput) -> Result<MacroEchoOutput> {
    Ok(MacroEchoOutput { echoed: input.text })
}

/// Non-Clone service to verify StatefulTool does not require Clone on application services.
struct DocumentService {
    docs: Vec<String>,
    calls: AtomicUsize,
}

impl DocumentService {
    async fn search(&self, query: &str) -> Result<SearchOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let hits: Vec<String> = self
            .docs
            .iter()
            .filter(|doc| doc.contains(query))
            .cloned()
            .collect();
        Ok(SearchOutput { hits })
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
struct SearchInput {
    query: String,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
struct SearchOutput {
    hits: Vec<String>,
}

/// Output type whose Serialize impl intentionally fails.
#[derive(Debug, JsonSchema)]
struct BrokenOutput;

impl Serialize for BrokenOutput {
    fn serialize<S: Serializer>(&self, _serializer: S) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("simulated serialization failure"))
    }
}

#[tokio::test]
async fn function_stateful_dynamic_and_macro_tools_compose_in_one_registry() {
    let weather_tool = FunctionTool::new("get_weather", "Retrieve current weather", get_weather);

    let add_closure = FunctionTool::sync(
        "add_numbers",
        "Add two integers synchronously",
        |input: serde_json::Value| -> Result<serde_json::Value> {
            let a = input["a"].as_i64().unwrap_or(0);
            let b = input["b"].as_i64().unwrap_or(0);
            Ok(json!({ "sum": a + b }))
        },
    );

    let service = Arc::new(DocumentService {
        docs: vec!["stasis durable jobs".into(), "typed tools guide".into()],
        calls: AtomicUsize::new(0),
    });
    let search_tool = StatefulTool::from_arc(
        "search_documents",
        "Search application documents",
        service.clone(),
        |svc, input: SearchInput| async move { svc.search(&input.query).await },
    );

    let runtime_name = format!("dynamic.plugin.{}", 42);
    let dynamic_tool = DynamicTool::new(
        runtime_name.clone(),
        "Runtime-defined plugin tool",
        json!({
            "type": "object",
            "properties": { "name": { "type": "string" } },
            "required": ["name"]
        }),
        |input| async move {
            Ok::<_, StasisError>(json!({
                "greeting": format!("hello {}", input["name"].as_str().unwrap_or("world"))
            }))
        },
    )
    .with_output_schema(json!({
        "type": "object",
        "properties": { "greeting": { "type": "string" } }
    }));

    // Build registry without starting any durable runtime.
    let tools = InMemoryToolRegistry::builder()
        .register(weather_tool)
        .unwrap()
        .register(add_closure)
        .unwrap()
        .register(search_tool)
        .unwrap()
        .register(dynamic_tool)
        .unwrap()
        .register(macro_echo_tool())
        .unwrap()
        .build();

    // Deterministic metadata discovery.
    let metadata = tools.list_metadata().unwrap();
    assert_eq!(metadata.len(), 5);
    assert_eq!(metadata[0].name, "add_numbers");
    assert_eq!(metadata[1].name, "dynamic.plugin.42");
    assert_eq!(metadata[1].advertised_name, "dynamic_plugin_42");
    assert!(metadata[1].output_schema.is_some());
    assert_eq!(metadata[2].name, "get_weather");
    assert!(metadata[2].input_schema.is_some());
    assert!(metadata[2].output_schema.is_some());
    assert_eq!(metadata[3].name, "macro_echo");
    assert_eq!(metadata[4].name, "search_documents");

    // Invoke each tool through the single ToolRegistry interface.
    let weather = tools
        .invoke_tool("get_weather", json!({ "city": "Portland" }))
        .await
        .unwrap();
    assert_eq!(weather["condition"], "sunny in Portland");

    let sum = tools
        .invoke_tool("add_numbers", json!({ "a": 19, "b": 23 }))
        .await
        .unwrap();
    assert_eq!(sum["sum"], 42);

    let search = tools
        .invoke_tool("search_documents", json!({ "query": "durable" }))
        .await
        .unwrap();
    assert_eq!(search["hits"], json!(["stasis durable jobs"]));
    assert_eq!(service.calls.load(Ordering::SeqCst), 1);

    let dynamic = tools
        .invoke_tool(&runtime_name, json!({ "name": "Stasis" }))
        .await
        .unwrap();
    assert_eq!(dynamic["greeting"], "hello Stasis");

    let macro_out = tools
        .invoke_tool("macro_echo", json!({ "text": "compat" }))
        .await
        .unwrap();
    assert_eq!(macro_out["echoed"], "compat");
}

#[tokio::test]
async fn stateful_tool_supports_concurrent_shared_state_invocation_without_cloning_service() {
    let service = DocumentService {
        docs: vec!["alpha".into(), "beta".into(), "alpha-two".into()],
        calls: AtomicUsize::new(0),
    };
    let tool = Arc::new(StatefulTool::new(
        "search_concurrent",
        "Concurrent document search",
        service,
        |svc, input: SearchInput| async move { svc.search(&input.query).await },
    ));

    let mut handles = Vec::new();
    for _ in 0..16 {
        let tool = tool.clone();
        handles.push(tokio::spawn(async move {
            tool.invoke(json!({ "query": "alpha" })).await
        }));
    }
    for handle in handles {
        let out = handle.await.unwrap().unwrap();
        assert_eq!(out["hits"].as_array().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn invalid_inputs_output_serialization_errors_handler_errors_and_duplicates() {
    let broken_output_tool = FunctionTool::new(
        "broken_output",
        "Fails on output serialization",
        |_input: WeatherInput| async move { Ok::<_, StasisError>(BrokenOutput) },
    );

    let failing_handler_tool = FunctionTool::new(
        "always_fails",
        "Returns an application error",
        |_input: WeatherInput| async move {
            Err::<WeatherOutput, anyhow::Error>(anyhow::anyhow!("upstream database offline"))
        },
    );

    let registry = InMemoryToolRegistry::builder()
        .register(broken_output_tool)
        .unwrap()
        .register(failing_handler_tool)
        .unwrap()
        .build();

    // Invalid input (missing required field).
    let invalid = registry
        .invoke_tool("always_fails", json!({ "wrong": 123 }))
        .await
        .expect_err("invalid input must fail");
    assert!(invalid.to_string().contains("city"));

    // Handler error propagation.
    let handler_err = registry
        .invoke_tool("always_fails", json!({ "city": "NYC" }))
        .await
        .expect_err("handler error must propagate");
    assert!(
        handler_err
            .to_string()
            .contains("upstream database offline")
    );

    // Output serialization failure.
    let ser_err = registry
        .invoke_tool("broken_output", json!({ "city": "NYC" }))
        .await
        .expect_err("serialization error must fail");
    assert!(
        ser_err
            .to_string()
            .contains("simulated serialization failure")
    );

    // Duplicate registration fails deterministically with DuplicateTool.
    let dup = registry
        .register_tool(FunctionTool::new("always_fails", "dup", get_weather))
        .expect_err("duplicate tool name must be rejected");
    assert!(matches!(dup, StasisError::DuplicateTool(ref n) if n == "always_fails"));
    assert!(dup.is_conflict());

    // Explicit replacement succeeds.
    registry
        .replace_tool(FunctionTool::new("always_fails", "replaced", get_weather))
        .expect("explicit replace_tool should succeed");
    let out = registry
        .invoke_tool("always_fails", json!({ "city": "Boston" }))
        .await
        .unwrap();
    assert_eq!(out["condition"], "sunny in Boston");
}

#[tokio::test]
async fn tool_context_propagates_metadata_cancellation_and_deadlines() {
    let ctx_inspector = FunctionTool::with_context(
        "inspect_ctx",
        "Returns received execution context metadata",
        |input: WeatherInput, ctx: ToolContext| async move {
            Ok::<_, StasisError>(json!({
                "city": input.city,
                "invocation_id": ctx.invocation_id,
                "job_id": ctx.job_id,
                "correlation_id": ctx.correlation_id,
                "causation_id": ctx.causation_id,
                "trace_id": ctx.trace_id,
                "has_deadline": ctx.deadline.is_some(),
            }))
        },
    );

    let cancellable_dynamic = DynamicTool::with_context(
        "wait_or_cancel",
        "Waits for cooperative cancellation",
        json!({ "type": "object" }),
        |_input, ctx| async move {
            ctx.cancelled().await;
            ctx.check_cancelled()?;
            Ok::<_, StasisError>(json!({ "done": true }))
        },
    );

    let registry = InMemoryToolRegistry::builder()
        .register(ctx_inspector)
        .unwrap()
        .register(cancellable_dynamic)
        .unwrap()
        .build();

    let now = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
    let deadline = now + chrono::Duration::seconds(30);
    let (cancel_handle, cancel_rx) = ToolCancellation::new();
    let ctx = ToolContext::new("inv-42")
        .with_job_id("job-99")
        .with_correlation_id("corr-1")
        .with_causation_id("cause-1")
        .with_trace_id("trace-1")
        .with_deadline(deadline)
        .with_cancellation(cancel_rx);

    assert!(!ctx.is_expired(now));
    assert_eq!(ctx.remaining_time(now), Some(Duration::from_secs(30)));
    assert!(ctx.is_expired(deadline));
    assert!(ctx.check_deadline(deadline).unwrap_err().is_cancelled());

    let inspected = registry
        .invoke_tool_with_context("inspect_ctx", json!({ "city": "Denver" }), ctx.clone())
        .await
        .unwrap();
    assert_eq!(inspected["invocation_id"], "inv-42");
    assert_eq!(inspected["job_id"], "job-99");
    assert_eq!(inspected["correlation_id"], "corr-1");
    assert_eq!(inspected["causation_id"], "cause-1");
    assert_eq!(inspected["trace_id"], "trace-1");
    assert_eq!(inspected["has_deadline"], true);

    // Mid-flight cooperative cancellation.
    let reg_clone = registry.clone();
    let ctx_clone = ctx.clone();
    let task = tokio::spawn(async move {
        reg_clone
            .invoke_tool_with_context("wait_or_cancel", json!({}), ctx_clone)
            .await
    });
    tokio::task::yield_now().await;
    cancel_handle.cancel();
    let cancelled_err = task
        .await
        .unwrap()
        .expect_err("cancellation must propagate");
    assert!(cancelled_err.is_cancelled());

    // Pre-cancelled context is rejected before running handler.
    let pre_cancelled = registry
        .invoke_tool_with_context("inspect_ctx", json!({ "city": "Denver" }), ctx)
        .await
        .expect_err("pre-cancelled invocation must fail");
    assert!(pre_cancelled.is_cancelled());
}

#[tokio::test]
async fn tool_bundle_and_tool_set_register_reusable_groups() {
    let bundle = ToolSet::new()
        .with(FunctionTool::new("bundle_weather", "Weather", get_weather))
        .with(DynamicTool::new(
            "bundle_ping",
            "Ping",
            json!({ "type": "object" }),
            |_| async { Ok::<_, StasisError>(json!({ "pong": true })) },
        ));
    assert_eq!(bundle.len(), 2);

    let registry = InMemoryToolRegistry::builder()
        .register_bundle(bundle)
        .unwrap()
        .build();
    assert_eq!(registry.len().unwrap(), 2);
    assert!(registry.contains("bundle_weather").unwrap());
    assert!(registry.contains("bundle_ping").unwrap());
}
