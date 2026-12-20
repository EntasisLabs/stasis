//! Composable concrete tool wrappers implementing [`StasisTool`] without requiring
//! procedural macros or global state (Workstream C).
//!
//! - [`FunctionTool`]: typed async (or sync) functions and closures with automatic JSON
//!   deserialization, serialization, and JSON Schema generation.
//! - [`StatefulTool`]: typed tools with injected shared application services (`Arc<S>`),
//!   safe for concurrent invocation without forcing service cloning.
//! - [`DynamicTool`]: runtime-defined tools with owned names, descriptions, schemas, and
//!   async JSON callbacks (suitable for MCP, OpenAPI, plugins, and scripting).
//!
//! All three wrappers implement [`StasisTool`] and execute through the exact same
//! [`ToolRegistry`](crate::application::orchestration::tool_registry::ToolRegistry) path as
//! macro-generated tools.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::application::orchestration::tool_context::ToolContext;
use crate::application::orchestration::tool_registry::StasisTool;
use crate::domain::errors::{Result, StasisError};

#[cfg(not(target_arch = "wasm32"))]
type ToolFuture = Pin<Box<dyn Future<Output = Result<Value>> + Send>>;
#[cfg(target_arch = "wasm32")]
type ToolFuture = Pin<Box<dyn Future<Output = Result<Value>>>>;

/// Marker trait matching `Send + 'static` on native targets and `'static` on `wasm32`.
#[cfg(not(target_arch = "wasm32"))]
pub trait ToolFutureBound: Send + 'static {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + 'static> ToolFutureBound for T {}

#[cfg(target_arch = "wasm32")]
pub trait ToolFutureBound: 'static {}
#[cfg(target_arch = "wasm32")]
impl<T: 'static> ToolFutureBound for T {}

type BoxedToolHandler = Arc<dyn Fn(Value, ToolContext) -> ToolFuture + Send + Sync>;

/// Conversion trait allowing tool handlers to return [`crate::domain::errors::Result`],
/// [`anyhow::Result`], or string errors uniformly.
pub trait IntoToolError {
    fn into_tool_error(self, tool_name: &str) -> StasisError;
}

impl IntoToolError for StasisError {
    fn into_tool_error(self, _tool_name: &str) -> StasisError {
        self
    }
}

impl IntoToolError for anyhow::Error {
    fn into_tool_error(self, tool_name: &str) -> StasisError {
        match self.downcast::<StasisError>() {
            Ok(err) => err,
            Err(err) => StasisError::PortFailure(format!("tool '{tool_name}' failed: {err}")),
        }
    }
}

impl IntoToolError for String {
    fn into_tool_error(self, tool_name: &str) -> StasisError {
        StasisError::PortFailure(format!("tool '{tool_name}' failed: {self}"))
    }
}

impl IntoToolError for &'static str {
    fn into_tool_error(self, tool_name: &str) -> StasisError {
        StasisError::PortFailure(format!("tool '{tool_name}' failed: {self}"))
    }
}

/// Shared helper for typed tool input deserialization.
pub fn decode_tool_input<I: DeserializeOwned>(tool_name: &str, input: Value) -> Result<I> {
    serde_json::from_value(input).map_err(|err| {
        StasisError::PortFailure(format!("invalid input for tool '{tool_name}': {err}"))
    })
}

/// Shared helper for typed tool output serialization.
pub fn encode_tool_output<O: Serialize>(tool_name: &str, output: O) -> Result<Value> {
    serde_json::to_value(output).map_err(|err| {
        StasisError::PortFailure(format!(
            "failed to serialize output for tool '{tool_name}': {err}"
        ))
    })
}

/// Generates a complete root JSON Schema value (including `definitions` / `$defs`
/// for nested `$ref` types) for any [`JsonSchema`] type.
pub fn json_schema_for<T: JsonSchema>() -> Option<Value> {
    serde_json::to_value(schemars::schema_for!(T)).ok()
}

fn wrap_typed_async_handler<I, O, E, F, Fut>(tool_name: String, handler: F) -> BoxedToolHandler
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize + Send + 'static,
    E: IntoToolError + 'static,
    F: Fn(I, ToolContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
{
    let handler = Arc::new(handler);
    Arc::new(move |input: Value, context: ToolContext| {
        let handler = handler.clone();
        let name = tool_name.clone();
        Box::pin(async move {
            context.check_cancelled()?;
            let parsed: I = decode_tool_input(&name, input)?;
            let output = handler(parsed, context)
                .await
                .map_err(|err| err.into_tool_error(&name))?;
            encode_tool_output(&name, output)
        })
    })
}

/// Concrete [`StasisTool`] wrapper around a typed async or sync function or closure.
///
/// Automatically handles JSON input deserialization, JSON output serialization,
/// schema generation (via [`JsonSchema`]), cooperative cancellation checks, and
/// uniform error conversion without requiring procedural macros.
#[derive(Clone)]
pub struct FunctionTool {
    name: String,
    description: Option<String>,
    input_schema: Option<Value>,
    output_schema: Option<Value>,
    handler: BoxedToolHandler,
}

impl FunctionTool {
    /// Creates a typed async function or closure tool with auto-generated input and output schemas.
    pub fn new<I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Self
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        let name = name.into();
        let boxed = wrap_typed_async_handler(name.clone(), move |input: I, _ctx: ToolContext| {
            handler(input)
        });
        Self {
            name,
            description: Some(description.into()),
            input_schema: json_schema_for::<I>(),
            output_schema: json_schema_for::<O>(),
            handler: boxed,
        }
    }

    /// Creates a context-aware typed async function or closure tool with auto-generated schemas.
    pub fn with_context<I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Self
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(I, ToolContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        let name = name.into();
        let boxed = wrap_typed_async_handler(name.clone(), handler);
        Self {
            name,
            description: Some(description.into()),
            input_schema: json_schema_for::<I>(),
            output_schema: json_schema_for::<O>(),
            handler: boxed,
        }
    }

    /// Creates a typed async function tool without requiring [`JsonSchema`] on input or output.
    ///
    /// Schemas may still be attached explicitly via [`Self::with_input_schema`] and
    /// [`Self::with_output_schema`].
    pub fn new_without_schema<I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        let name = name.into();
        let boxed = wrap_typed_async_handler(name.clone(), move |input: I, _ctx: ToolContext| {
            handler(input)
        });
        Self {
            name,
            description: Some(description.into()),
            input_schema: None,
            output_schema: None,
            handler: boxed,
        }
    }

    /// Convenience constructor for synchronous typed functions or closures.
    pub fn sync<I, O, E, F>(
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Self
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + Send + 'static,
        F: Fn(I) -> std::result::Result<O, E> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        Self::new(name, description, move |input: I| {
            let handler = handler.clone();
            async move { handler(input) }
        })
    }

    /// Convenience constructor for synchronous context-aware typed functions or closures.
    pub fn sync_with_context<I, O, E, F>(
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Self
    where
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + Send + 'static,
        F: Fn(I, ToolContext) -> std::result::Result<O, E> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        Self::with_context(name, description, move |input: I, ctx: ToolContext| {
            let handler = handler.clone();
            async move { handler(input, ctx) }
        })
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn with_input_schema(mut self, schema: Value) -> Self {
        self.input_schema = Some(schema);
        self
    }

    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StasisTool for FunctionTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    fn input_schema(&self) -> Option<Value> {
        self.input_schema.clone()
    }

    fn output_schema(&self) -> Option<Value> {
        self.output_schema.clone()
    }

    async fn invoke(&self, input: Value) -> Result<Value> {
        (self.handler)(input, ToolContext::default()).await
    }

    async fn invoke_with_context(&self, input: Value, context: ToolContext) -> Result<Value> {
        (self.handler)(input, context).await
    }
}

/// Concrete [`StasisTool`] wrapper for dependency-injected tools holding shared
/// application services without global state or cloning the underlying service.
///
/// The provided state `S` is stored behind an [`Arc<S>`] and cloned as a cheap handle
/// into each concurrent invocation.
#[derive(Clone)]
pub struct StatefulTool {
    inner: FunctionTool,
}

impl StatefulTool {
    /// Creates a stateful async tool, wrapping `state` in an [`Arc`] and passing `Arc<S>`
    /// to `handler` on each invocation.
    pub fn new<S, I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        state: S,
        handler: F,
    ) -> Self
    where
        S: Send + Sync + 'static,
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(Arc<S>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        Self::from_arc(name, description, Arc::new(state), handler)
    }

    /// Creates a stateful async tool from an existing [`Arc<S>`].
    pub fn from_arc<S, I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        state: Arc<S>,
        handler: F,
    ) -> Self
    where
        S: Send + Sync + 'static,
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(Arc<S>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        let inner = FunctionTool::new(name, description, move |input: I| {
            handler(Arc::clone(&state), input)
        });
        Self { inner }
    }

    /// Creates a context-aware stateful async tool, wrapping `state` in an [`Arc`].
    pub fn with_context<S, I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        state: S,
        handler: F,
    ) -> Self
    where
        S: Send + Sync + 'static,
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(Arc<S>, I, ToolContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        Self::from_arc_with_context(name, description, Arc::new(state), handler)
    }

    /// Creates a context-aware stateful async tool from an existing [`Arc<S>`].
    pub fn from_arc_with_context<S, I, O, E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        state: Arc<S>,
        handler: F,
    ) -> Self
    where
        S: Send + Sync + 'static,
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + 'static,
        F: Fn(Arc<S>, I, ToolContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<O, E>> + ToolFutureBound,
    {
        let inner =
            FunctionTool::with_context(name, description, move |input: I, context: ToolContext| {
                handler(Arc::clone(&state), input, context)
            });
        Self { inner }
    }

    /// Creates a synchronous stateful tool.
    pub fn sync<S, I, O, E, F>(
        name: impl Into<String>,
        description: impl Into<String>,
        state: S,
        handler: F,
    ) -> Self
    where
        S: Send + Sync + 'static,
        I: DeserializeOwned + JsonSchema + Send + 'static,
        O: Serialize + JsonSchema + Send + 'static,
        E: IntoToolError + Send + 'static,
        F: Fn(Arc<S>, I) -> std::result::Result<O, E> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        Self::new(
            name,
            description,
            state,
            move |service: Arc<S>, input: I| {
                let handler = handler.clone();
                async move { handler(service, input) }
            },
        )
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.inner = self.inner.with_description(description);
        self
    }

    pub fn with_input_schema(mut self, schema: Value) -> Self {
        self.inner = self.inner.with_input_schema(schema);
        self
    }

    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.inner = self.inner.with_output_schema(schema);
        self
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StasisTool for StatefulTool {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn description(&self) -> Option<&str> {
        self.inner.description()
    }

    fn input_schema(&self) -> Option<Value> {
        self.inner.input_schema()
    }

    fn output_schema(&self) -> Option<Value> {
        self.inner.output_schema()
    }

    async fn invoke(&self, input: Value) -> Result<Value> {
        self.inner.invoke(input).await
    }

    async fn invoke_with_context(&self, input: Value, context: ToolContext) -> Result<Value> {
        self.inner.invoke_with_context(input, context).await
    }
}

/// Concrete [`StasisTool`] wrapper for tools whose name, description, schemas, and
/// implementation are constructed dynamically at runtime (e.g., MCP, OpenAPI, plugins).
///
/// Owns its metadata directly without leaking strings or relying on static lifetimes.
#[derive(Clone)]
pub struct DynamicTool {
    name: String,
    description: Option<String>,
    input_schema: Option<Value>,
    output_schema: Option<Value>,
    handler: BoxedToolHandler,
}

impl DynamicTool {
    /// Creates a dynamically defined async tool accepting JSON input and returning JSON output.
    pub fn new<E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
        handler: F,
    ) -> Self
    where
        E: IntoToolError + 'static,
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Value, E>> + ToolFutureBound,
    {
        Self::with_context(
            name,
            description,
            input_schema,
            move |input: Value, _ctx: ToolContext| handler(input),
        )
    }

    /// Creates a context-aware dynamically defined async tool.
    pub fn with_context<E, F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
        handler: F,
    ) -> Self
    where
        E: IntoToolError + 'static,
        F: Fn(Value, ToolContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Value, E>> + ToolFutureBound,
    {
        let name = name.into();
        let handler_name = name.clone();
        let handler = Arc::new(handler);
        let boxed: BoxedToolHandler = Arc::new(move |input: Value, context: ToolContext| {
            let handler = handler.clone();
            let tool_name = handler_name.clone();
            Box::pin(async move {
                context.check_cancelled()?;
                handler(input, context)
                    .await
                    .map_err(|err| err.into_tool_error(&tool_name))
            })
        });
        Self {
            name,
            description: Some(description.into()),
            input_schema: Some(input_schema),
            output_schema: None,
            handler: boxed,
        }
    }

    /// Creates a synchronous dynamically defined tool.
    pub fn sync<E, F>(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
        handler: F,
    ) -> Self
    where
        E: IntoToolError + Send + 'static,
        F: Fn(Value) -> std::result::Result<Value, E> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        Self::new(name, description, input_schema, move |input: Value| {
            let handler = handler.clone();
            async move { handler(input) }
        })
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn with_input_schema(mut self, schema: Value) -> Self {
        self.input_schema = Some(schema);
        self
    }

    pub fn without_input_schema(mut self) -> Self {
        self.input_schema = None;
        self
    }

    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StasisTool for DynamicTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    fn input_schema(&self) -> Option<Value> {
        self.input_schema.clone()
    }

    fn output_schema(&self) -> Option<Value> {
        self.output_schema.clone()
    }

    async fn invoke(&self, input: Value) -> Result<Value> {
        (self.handler)(input, ToolContext::default()).await
    }

    async fn invoke_with_context(&self, input: Value, context: ToolContext) -> Result<Value> {
        (self.handler)(input, context).await
    }
}
