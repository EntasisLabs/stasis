use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[cfg(feature = "llm-genai")]
pub use genai::chat::Tool;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::application::orchestration::tool_context::ToolContext;
use crate::domain::errors::{Result, StasisError};

#[cfg(not(feature = "llm-genai"))]
#[derive(Clone, Debug)]
pub struct Tool {
    pub name: String,
    pub description: Option<String>,
    pub schema: Option<Value>,
}

#[cfg(not(feature = "llm-genai"))]
impl Tool {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            schema: None,
        }
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn with_schema(mut self, schema: Value) -> Self {
        self.schema = Some(schema);
        self
    }
}

pub(crate) fn tool_advertised_name(tool: &Tool) -> &str {
    #[cfg(feature = "llm-genai")]
    {
        tool.name.as_ref()
    }
    #[cfg(not(feature = "llm-genai"))]
    {
        tool.name.as_str()
    }
}

pub(crate) fn tool_description(tool: &Tool) -> Option<&str> {
    #[cfg(feature = "llm-genai")]
    {
        tool.description.as_deref()
    }
    #[cfg(not(feature = "llm-genai"))]
    {
        tool.description.as_deref()
    }
}

/// Portable, model-independent metadata describing a registered tool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolMetadata {
    /// Logical tool name as registered.
    pub name: String,
    /// Sanitized provider-safe alias advertised in [`ToolRegistry::list_tools`].
    pub advertised_name: String,
    pub description: Option<String>,
    pub input_schema: Option<Value>,
    pub output_schema: Option<Value>,
}

/// Core executable tool contract implemented by macro-generated tools,
/// [`FunctionTool`](crate::application::orchestration::tools::FunctionTool),
/// [`StatefulTool`](crate::application::orchestration::tools::StatefulTool),
/// [`DynamicTool`](crate::application::orchestration::tools::DynamicTool), and
/// [`JobTool`](crate::sdk::job_tool::JobTool).
///
/// Metadata methods return borrowed `&str` rather than `&'static str` so both
/// statically defined and dynamically constructed tools work without leaking strings.
#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait StasisTool: crate::ports::outbound::runtime::store_bounds::StoreBound {
    fn name(&self) -> &str;
    fn description(&self) -> Option<&str> {
        None
    }
    fn input_schema(&self) -> Option<Value> {
        None
    }
    fn output_schema(&self) -> Option<Value> {
        None
    }
    fn metadata(&self) -> ToolMetadata {
        let name = self.name().to_string();
        let advertised_name = InMemoryToolRegistry::sanitize_tool_name(&name);
        ToolMetadata {
            name,
            advertised_name,
            description: self.description().map(str::to_string),
            input_schema: self.input_schema(),
            output_schema: self.output_schema(),
        }
    }
    async fn invoke(&self, input: Value) -> Result<Value>;
    async fn invoke_with_context(&self, input: Value, context: ToolContext) -> Result<Value> {
        context.check_cancelled()?;
        self.invoke(input).await
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
pub trait ToolRegistry: crate::ports::outbound::runtime::store_bounds::StoreBound {
    async fn list_tools(&self) -> Result<Vec<Tool>>;
    async fn invoke_tool(&self, tool_name: &str, input: Value) -> Result<Value>;
    async fn invoke_tool_with_context(
        &self,
        tool_name: &str,
        input: Value,
        context: ToolContext,
    ) -> Result<Value> {
        context.check_cancelled()?;
        self.invoke_tool(tool_name, input).await
    }
}

/// Reusable group of tools that can be registered together on an [`InMemoryToolRegistry`]
/// or [`ToolRegistryBuilder`].
pub trait ToolBundle {
    fn register_into(self, registry: &InMemoryToolRegistry) -> Result<()>;
}

/// Concrete collection of heterogeneous tools implementing [`ToolBundle`].
#[derive(Clone, Default)]
pub struct ToolSet {
    tools: Vec<Arc<dyn StasisTool>>,
}

impl ToolSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with<T: StasisTool + 'static>(mut self, tool: T) -> Self {
        self.tools.push(Arc::new(tool));
        self
    }

    pub fn with_arc(mut self, tool: Arc<dyn StasisTool>) -> Self {
        self.tools.push(tool);
        self
    }

    pub fn len(&self) -> usize {
        self.tools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }
}

impl ToolBundle for ToolSet {
    fn register_into(self, registry: &InMemoryToolRegistry) -> Result<()> {
        for tool in self.tools {
            registry.register_arc(tool)?;
        }
        Ok(())
    }
}

impl<T: StasisTool + 'static> ToolBundle for Vec<T> {
    fn register_into(self, registry: &InMemoryToolRegistry) -> Result<()> {
        for tool in self {
            registry.register_tool(tool)?;
        }
        Ok(())
    }
}

/// Fluent builder for constructing a populated [`InMemoryToolRegistry`].
#[derive(Default)]
pub struct ToolRegistryBuilder {
    registry: InMemoryToolRegistry,
}

impl ToolRegistryBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a concrete [`StasisTool`]. Rejects duplicate tool names with
    /// [`StasisError::DuplicateTool`].
    pub fn register<T: StasisTool + 'static>(self, tool: T) -> Result<Self> {
        self.registry.register_tool(tool)?;
        Ok(self)
    }

    /// Registers a shared [`Arc<dyn StasisTool>`].
    pub fn register_arc(self, tool: Arc<dyn StasisTool>) -> Result<Self> {
        self.registry.register_arc(tool)?;
        Ok(self)
    }

    /// Registers every tool in a [`ToolBundle`] (such as a [`ToolSet`] or `Vec<T>`).
    pub fn register_bundle<B: ToolBundle>(self, bundle: B) -> Result<Self> {
        self.registry.register_bundle(bundle)?;
        Ok(self)
    }

    /// Finalizes and returns the [`InMemoryToolRegistry`].
    pub fn build(self) -> InMemoryToolRegistry {
        self.registry
    }
}

#[derive(Clone)]
struct RegisteredTool {
    implementation: Arc<dyn StasisTool>,
    description: Option<String>,
    input_schema: Option<Value>,
    output_schema: Option<Value>,
    errors_as_results: bool,
}

#[derive(Clone, Default)]
pub struct InMemoryToolRegistry {
    tools: Arc<RwLock<HashMap<String, RegisteredTool>>>,
    alias_by_original: Arc<RwLock<HashMap<String, String>>>,
    original_by_alias: Arc<RwLock<HashMap<String, String>>>,
}

impl InMemoryToolRegistry {
    /// Starts a fluent [`ToolRegistryBuilder`].
    pub fn builder() -> ToolRegistryBuilder {
        ToolRegistryBuilder::new()
    }

    /// Registers a [`StasisTool`]. Rejects duplicate logical tool names with
    /// [`StasisError::DuplicateTool`].
    pub fn register_tool<T: StasisTool + 'static>(&self, tool: T) -> Result<()> {
        self.register_arc(Arc::new(tool))
    }

    /// Registers a pre-boxed [`Arc<dyn StasisTool>`].
    pub fn register_arc(&self, tool: Arc<dyn StasisTool>) -> Result<()> {
        let tool_name = tool.name().to_string();
        let description = tool.description().map(str::to_string);
        let input_schema = tool.input_schema();
        let output_schema = tool.output_schema();
        self.register_tool_entry(
            tool_name,
            description,
            input_schema,
            output_schema,
            false,
            false,
            tool,
        )
    }

    /// Explicitly replaces an existing registration under the same tool name (or inserts if absent).
    pub fn replace_tool<T: StasisTool + 'static>(&self, tool: T) -> Result<()> {
        let tool = Arc::new(tool);
        let tool_name = tool.name().to_string();
        let description = tool.description().map(str::to_string);
        let input_schema = tool.input_schema();
        let output_schema = tool.output_schema();
        self.register_tool_entry(
            tool_name,
            description,
            input_schema,
            output_schema,
            false,
            true,
            tool,
        )
    }

    /// Registers all tools from a [`ToolBundle`].
    pub fn register_bundle<B: ToolBundle>(&self, bundle: B) -> Result<()> {
        bundle.register_into(self)
    }

    /// Registers a tool with host-owned metadata and optional `errors_as_results` behavior.
    ///
    /// When `errors_as_results` is true, input-schema failures are returned as structured
    /// JSON tool output so callers can observe and correct malformed arguments.
    pub fn register_dynamic_tool<T: StasisTool + 'static>(
        &self,
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
        errors_as_results: bool,
        tool: T,
    ) -> Result<()> {
        let output_schema = tool.output_schema();
        self.register_tool_entry(
            name.into(),
            Some(description.into()),
            Some(input_schema),
            output_schema,
            errors_as_results,
            false,
            Arc::new(tool),
        )
    }

    pub fn contains(&self, name: &str) -> Result<bool> {
        self.tools
            .read()
            .map(|tools| tools.contains_key(name))
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))
    }

    pub fn len(&self) -> Result<usize> {
        self.tools
            .read()
            .map(|tools| tools.len())
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))
    }

    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Returns metadata for a registered tool by logical name or advertised alias.
    pub fn describe_tool(&self, name: &str) -> Result<Option<ToolMetadata>> {
        let resolved = self.resolve_name(name)?;
        let tools = self
            .tools
            .read()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;
        let alias_by_original = self
            .alias_by_original
            .read()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;

        let Some(entry) = tools.get(&resolved) else {
            return Ok(None);
        };
        let advertised_name = alias_by_original
            .get(&resolved)
            .cloned()
            .unwrap_or_else(|| resolved.clone());
        Ok(Some(ToolMetadata {
            name: resolved,
            advertised_name,
            description: entry.description.clone(),
            input_schema: entry.input_schema.clone(),
            output_schema: entry.output_schema.clone(),
        }))
    }

    /// Returns metadata for all registered tools in deterministic alphabetical order.
    pub fn list_metadata(&self) -> Result<Vec<ToolMetadata>> {
        let tools = self
            .tools
            .read()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;
        let alias_by_original = self
            .alias_by_original
            .read()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;

        let mut list: Vec<ToolMetadata> = tools
            .iter()
            .map(|(original_name, entry)| {
                let advertised_name = alias_by_original
                    .get(original_name)
                    .cloned()
                    .unwrap_or_else(|| original_name.clone());
                ToolMetadata {
                    name: original_name.clone(),
                    advertised_name,
                    description: entry.description.clone(),
                    input_schema: entry.input_schema.clone(),
                    output_schema: entry.output_schema.clone(),
                }
            })
            .collect();
        list.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(list)
    }

    fn resolve_name(&self, tool_name: &str) -> Result<String> {
        let original_by_alias = self
            .original_by_alias
            .read()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;
        Ok(original_by_alias
            .get(tool_name)
            .cloned()
            .unwrap_or_else(|| tool_name.to_string()))
    }

    #[allow(clippy::too_many_arguments)]
    fn register_tool_entry(
        &self,
        tool_name: String,
        description: Option<String>,
        input_schema: Option<Value>,
        output_schema: Option<Value>,
        errors_as_results: bool,
        replace: bool,
        implementation: Arc<dyn StasisTool>,
    ) -> Result<()> {
        if tool_name.trim().is_empty() {
            return Err(StasisError::PortFailure(
                "tool name must not be empty".to_string(),
            ));
        }

        let mut tools = self
            .tools
            .write()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;
        let mut alias_by_original = self
            .alias_by_original
            .write()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;
        let mut original_by_alias = self
            .original_by_alias
            .write()
            .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;

        if tools.contains_key(&tool_name) {
            if !replace {
                return Err(StasisError::DuplicateTool(tool_name));
            }
            // Keep the existing alias binding when explicitly replacing.
        } else {
            let alias = Self::allocate_alias(&tool_name, &original_by_alias);
            alias_by_original.insert(tool_name.clone(), alias.clone());
            original_by_alias.insert(alias, tool_name.clone());
        }

        tools.insert(
            tool_name,
            RegisteredTool {
                implementation,
                description,
                input_schema,
                output_schema,
                errors_as_results,
            },
        );
        Ok(())
    }

    fn allocate_alias(tool_name: &str, original_by_alias: &HashMap<String, String>) -> String {
        let base = Self::sanitize_tool_name(tool_name);
        if !original_by_alias.contains_key(&base) {
            return base;
        }

        let mut suffix = 2usize;
        loop {
            let candidate = format!("{base}_{suffix}");
            if !original_by_alias.contains_key(&candidate) {
                return candidate;
            }
            suffix += 1;
        }
    }

    pub(crate) fn sanitize_tool_name(name: &str) -> String {
        let mut out = String::with_capacity(name.len());
        for ch in name.chars() {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                out.push(ch);
            } else {
                out.push('_');
            }
        }

        let trimmed = out.trim_matches('_');
        if trimmed.is_empty() {
            "tool".to_string()
        } else {
            trimmed.to_string()
        }
    }

    /// Lightweight structural pre-validation performed by [`InMemoryToolRegistry`].
    ///
    /// Validates top-level `type`, `required` object keys, shallow property `type`
    /// and `enum` constraints, and `additionalProperties: false`. It does **not**
    /// implement a full JSON Schema Draft-7 validator (e.g. `$ref`, `oneOf`, nested
    /// constraints); typed wrappers additionally enforce full Serde deserialization.
    fn validate_input_against_schema(schema: &Value, input: &Value) -> Result<()> {
        let schema_obj = schema.as_object().ok_or_else(|| {
            StasisError::PortFailure(
                "policy violation: tool schema must be a JSON object".to_string(),
            )
        })?;

        let expected_type = schema_obj.get("type").and_then(|value| value.as_str());
        if let Some(expected) = expected_type {
            Self::assert_json_type("$", input, expected)?;
        }

        if let Some(required) = schema_obj
            .get("required")
            .and_then(|value| value.as_array())
        {
            let input_obj = input.as_object().ok_or_else(|| {
                StasisError::PortFailure(
                    "policy violation: tool input must be an object for required fields"
                        .to_string(),
                )
            })?;

            for key in required.iter().filter_map(|value| value.as_str()) {
                if !input_obj.contains_key(key) {
                    return Err(StasisError::PortFailure(format!(
                        "policy violation: tool input is missing required field '{}'",
                        key
                    )));
                }
            }
        }

        if let Some(properties) = schema_obj
            .get("properties")
            .and_then(|value| value.as_object())
        {
            let input_obj = input.as_object().ok_or_else(|| {
                StasisError::PortFailure(
                    "policy violation: tool input must be an object for property validation"
                        .to_string(),
                )
            })?;

            for (key, schema_entry) in properties {
                let Some(value) = input_obj.get(key) else {
                    continue;
                };

                if let Some(expected) = schema_entry.get("type").and_then(|v| v.as_str()) {
                    Self::assert_json_type(key, value, expected)?;
                }

                if let Some(choices) = schema_entry.get("enum").and_then(|v| v.as_array())
                    && !choices.iter().any(|choice| choice == value)
                {
                    return Err(StasisError::PortFailure(format!(
                        "policy violation: tool input field '{}' must match one of enum values",
                        key
                    )));
                }
            }

            let additional_allowed = schema_obj
                .get("additionalProperties")
                .and_then(|value| value.as_bool())
                .unwrap_or(true);

            if !additional_allowed {
                for key in input_obj.keys() {
                    if !properties.contains_key(key) {
                        return Err(StasisError::PortFailure(format!(
                            "policy violation: tool input field '{}' is not allowed by schema",
                            key
                        )));
                    }
                }
            }
        }

        Ok(())
    }

    fn assert_json_type(path: &str, value: &Value, expected: &str) -> Result<()> {
        let matches = match expected {
            "string" => value.is_string(),
            "number" => value.is_number(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "boolean" => value.is_boolean(),
            "object" => value.is_object(),
            "array" => value.is_array(),
            "null" => value.is_null(),
            _ => true,
        };

        if matches {
            return Ok(());
        }

        Err(StasisError::PortFailure(format!(
            "policy violation: tool input field '{}' expected type '{}', got {}",
            path,
            expected,
            Self::json_type_name(value)
        )))
    }

    fn json_type_name(value: &Value) -> &'static str {
        match value {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Number(number) if number.as_i64().is_some() || number.as_u64().is_some() => {
                "integer"
            }
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        }
    }

    async fn invoke_inner(
        &self,
        tool_name: &str,
        input: Value,
        context: Option<ToolContext>,
    ) -> Result<Value> {
        if let Some(ctx) = context.as_ref() {
            ctx.check_cancelled()?;
        }

        let resolved_name = self.resolve_name(tool_name)?;
        let tool = {
            let tools = self
                .tools
                .read()
                .map_err(|_| StasisError::PortFailure("tool registry lock poisoned".to_string()))?;

            tools.get(&resolved_name).cloned().ok_or_else(|| {
                StasisError::PortFailure(format!("tool not registered: {}", tool_name))
            })?
        };

        if let Some(schema) = tool.input_schema.as_ref()
            && let Err(error) = Self::validate_input_against_schema(schema, &input)
        {
            if tool.errors_as_results {
                return Ok(structured_tool_error(
                    tool_name,
                    "invalid_arguments",
                    error.to_string(),
                ));
            }
            return Err(error);
        }

        match context {
            Some(ctx) => tool.implementation.invoke_with_context(input, ctx).await,
            None => tool.implementation.invoke(input).await,
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl ToolRegistry for InMemoryToolRegistry {
    async fn list_tools(&self) -> Result<Vec<Tool>> {
        let mut entries = self.list_metadata()?;
        entries.sort_by(|left, right| left.name.cmp(&right.name));

        let mut definitions = Vec::with_capacity(entries.len());
        for entry in entries {
            let mut definition = Tool::new(entry.advertised_name);
            if let Some(description) = entry.description {
                definition = definition.with_description(description);
            }
            if let Some(schema) = entry.input_schema {
                definition = definition.with_schema(schema);
            }
            definitions.push(definition);
        }

        Ok(definitions)
    }

    async fn invoke_tool(&self, tool_name: &str, input: Value) -> Result<Value> {
        self.invoke_inner(tool_name, input, None).await
    }

    async fn invoke_tool_with_context(
        &self,
        tool_name: &str,
        input: Value,
        context: ToolContext,
    ) -> Result<Value> {
        self.invoke_inner(tool_name, input, Some(context)).await
    }
}

fn structured_tool_error(tool_name: &str, code: &str, message: String) -> Value {
    serde_json::json!({
        "ok": false,
        "error": {
            "tool": tool_name,
            "code": code,
            "message": message,
        }
    })
}

#[cfg(test)]
mod dynamic_tool_tests {
    use super::*;
    use serde_json::json;

    struct TestDynamicTool;

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl StasisTool for TestDynamicTool {
        fn name(&self) -> &str {
            "internal-placeholder"
        }

        async fn invoke(&self, input: Value) -> Result<Value> {
            Ok(json!({ "received": input }))
        }
    }

    #[tokio::test]
    async fn dynamic_metadata_is_advertised_and_shared_across_clones() {
        let registry = InMemoryToolRegistry::default();
        let runtime_handle = registry.clone();
        registry
            .register_dynamic_tool(
                "host.lookup",
                "Look up a value",
                json!({
                    "type": "object",
                    "properties": { "query": { "type": "string" } },
                    "required": ["query"]
                }),
                true,
                TestDynamicTool,
            )
            .unwrap();

        let tools = runtime_handle.list_tools().await.unwrap();
        let definition = tools
            .iter()
            .find(|tool| tool_advertised_name(tool) == "host_lookup")
            .unwrap();
        assert_eq!(tool_description(definition), Some("Look up a value"));

        let output = runtime_handle
            .invoke_tool("host.lookup", json!({ "query": "status" }))
            .await
            .unwrap();
        assert_eq!(output["received"]["query"], "status");
    }

    #[tokio::test]
    async fn dynamic_validation_errors_can_be_returned_to_the_tool_loop() {
        let registry = InMemoryToolRegistry::default();
        registry
            .register_dynamic_tool(
                "host.lookup",
                "Look up a value",
                json!({
                    "type": "object",
                    "properties": { "query": { "type": "string" } },
                    "required": ["query"],
                    "additionalProperties": false
                }),
                true,
                TestDynamicTool,
            )
            .unwrap();

        let output = registry
            .invoke_tool("host.lookup", json!({ "unexpected": true }))
            .await
            .unwrap();
        assert_eq!(output["ok"], false);
        assert_eq!(output["error"]["code"], "invalid_arguments");
        assert_eq!(output["error"]["tool"], "host.lookup");
    }
}
