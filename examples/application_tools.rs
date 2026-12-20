//! Example 3 — Composable application tools without hosting a durable runtime.
//!
//! Combines `FunctionTool`, `StatefulTool`, and `DynamicTool` through a single
//! `InMemoryToolRegistry` with context-aware invocation and cooperative cancellation.
//!
//! Run with:
//! `cargo run -p stasis-rs --example application_tools`

use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::prelude::*;

#[derive(Deserialize, JsonSchema)]
struct WeatherInput {
    city: String,
}

#[derive(Serialize, JsonSchema)]
struct WeatherOutput {
    temperature_c: f64,
    condition: String,
}

async fn get_weather(input: WeatherInput) -> Result<WeatherOutput> {
    Ok(WeatherOutput {
        temperature_c: 19.5,
        condition: format!("clear skies in {}", input.city),
    })
}

struct DocumentService {
    documents: Vec<String>,
}

impl DocumentService {
    async fn search(&self, query: &str) -> Result<SearchOutput> {
        let matches = self
            .documents
            .iter()
            .filter(|doc| doc.to_lowercase().contains(&query.to_lowercase()))
            .cloned()
            .collect();
        Ok(SearchOutput { matches })
    }
}

#[derive(Deserialize, JsonSchema)]
struct SearchInput {
    query: String,
}

#[derive(Serialize, JsonSchema)]
struct SearchOutput {
    matches: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let docs = Arc::new(DocumentService {
        documents: vec![
            "Stasis typed job identity guide".into(),
            "Composable tools without procedural macros".into(),
        ],
    });

    // 1. Typed async function tool (no macro required).
    let weather_tool = FunctionTool::new("get_weather", "Retrieve current weather", get_weather);

    // 2. Stateful tool with dependency-injected shared service.
    let search_tool = StatefulTool::from_arc(
        "search_documents",
        "Search application documents",
        docs,
        |service, input: SearchInput| async move { service.search(&input.query).await },
    );

    // 3. Dynamically defined runtime tool (owned name, description, and JSON Schema).
    let plugin_name = format!("plugin.{}.echo", "v1");
    let dynamic_tool = DynamicTool::with_context(
        plugin_name.clone(),
        "Runtime-registered plugin tool that echoes trace metadata",
        json!({
            "type": "object",
            "properties": { "message": { "type": "string" } },
            "required": ["message"]
        }),
        |input, ctx| async move {
            Ok::<_, StasisError>(json!({
                "message": input["message"],
                "invocation_id": ctx.invocation_id,
                "trace_id": ctx.trace_id,
            }))
        },
    );

    // Register all heterogeneous tools in one registry without starting any durable runtime.
    let tools = InMemoryToolRegistry::builder()
        .register(weather_tool)?
        .register(search_tool)?
        .register(dynamic_tool)?
        .build();

    for meta in tools.list_metadata()? {
        println!(
            "Registered tool: {} (advertised: {})",
            meta.name, meta.advertised_name
        );
    }

    let weather = tools
        .invoke_tool("get_weather", json!({ "city": "Seattle" }))
        .await?;
    println!("Weather: {weather}");

    let search = tools
        .invoke_tool("search_documents", json!({ "query": "tools" }))
        .await?;
    println!("Search: {search}");

    let (_cancel, rx) = ToolCancellation::new();
    let ctx = ToolContext::new("inv-demo-1")
        .with_correlation_id("req-42")
        .with_trace_id("trace-demo-1")
        .with_cancellation(rx);
    let plugin_out = tools
        .invoke_tool_with_context(&plugin_name, json!({ "message": "hello" }), ctx)
        .await?;
    println!("Dynamic plugin: {plugin_out}");

    Ok(())
}
