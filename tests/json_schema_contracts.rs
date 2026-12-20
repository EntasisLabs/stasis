//! Regression tests for P2 schema contracts:
//! - Complete root JSON Schemas preserving `definitions` / `$defs` and resolving all `$ref`
//!   across `json_schema_for`, `FunctionTool`, `StatefulTool`, `#[stasis_tool]`,
//!   `#[derive(StasisJob)]`, and `register_job_with_schema`.
//! - Accurate mode-aware `JobTool<J>` receipt output schemas (`JobSubmissionReceipt` in
//!   Enqueue mode and `JobCompletionReceipt` with embedded job output + hoisted `$ref`
//!   definitions in Wait mode).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stasis::application::orchestration::tool_registry::{
    InMemoryToolRegistry, StasisTool, ToolRegistry,
};
use stasis::application::orchestration::tools::json_schema_for;
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
struct Metadata {
    author: String,
    labels: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
struct Document {
    metadata: Metadata,
    content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
enum ProcessingOption {
    Summarize,
    Extract { fields: Vec<String> },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
struct TreeNode {
    label: String,
    children: Vec<TreeNode>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema, StasisJob)]
#[stasis_job(
    name = "schema.process_document",
    version = 1,
    output = ProcessDocumentResult,
    description = "Process a rich nested document",
    schema = true
)]
struct ProcessDocumentRequest {
    document: Document,
    options: Vec<ProcessingOption>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    outline: Option<TreeNode>,
}

/// Intentionally reuses the name `JobReceiptStatus` to verify collision-free definition
/// hoisting when `JobTool` embeds this output schema inside `JobCompletionReceipt`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
enum JobReceiptStatus {
    CustomOk,
    CustomWarn,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
struct ProcessDocumentResult {
    metadata: Metadata,
    applied: Vec<ProcessingOption>,
    review_state: JobReceiptStatus,
}

struct ProcessDocumentConsumer;

#[async_trait::async_trait]
impl JobConsumer<ProcessDocumentRequest> for ProcessDocumentConsumer {
    async fn consume(
        &self,
        payload: ProcessDocumentRequest,
        _ctx: JobContext,
    ) -> JobResult<ProcessDocumentResult> {
        Ok(ProcessDocumentResult {
            metadata: payload.document.metadata,
            applied: payload.options,
            review_state: JobReceiptStatus::CustomOk,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NoSchemaJob {
    id: String,
}

impl StasisJob for NoSchemaJob {
    const NAME: &'static str = "schema.no_schema_job";
    const VERSION: u32 = 1;
    type Output = String;
}

#[stasis_tool(
    name = "macro_process_doc",
    description = "Macro tool with complex nested schemas",
    output_schema = true
)]
async fn macro_process_doc(
    input: ProcessDocumentRequest,
) -> stasis::domain::errors::Result<ProcessDocumentResult> {
    Ok(ProcessDocumentResult {
        metadata: input.document.metadata,
        applied: input.options,
        review_state: JobReceiptStatus::CustomOk,
    })
}

/// Walks `node` and collects every `"$ref"` string present anywhere in the JSON Schema.
fn collect_refs(node: &Value, out: &mut BTreeSet<String>) {
    match node {
        Value::Object(map) => {
            if let Some(Value::String(ref_str)) = map.get("$ref") {
                out.insert(ref_str.clone());
            }
            for child in map.values() {
                collect_refs(child, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_refs(item, out);
            }
        }
        _ => {}
    }
}

/// Resolves a local JSON Pointer (`#/a/b/c`) inside `root`.
fn resolve_pointer<'a>(root: &'a Value, pointer: &str) -> Option<&'a Value> {
    let stripped = pointer.strip_prefix("#/")?;
    let mut current = root;
    for segment in stripped.split('/') {
        let unescaped = segment.replace("~1", "/").replace("~0", "~");
        current = current.get(&unescaped)?;
    }
    Some(current)
}

/// Asserts that `schema` is a valid root schema object and EVERY `"$ref"` inside it
/// resolves cleanly within `schema`. Returns the set of resolved `$ref` strings.
fn assert_all_refs_resolve(label: &str, schema: &Value) -> BTreeSet<String> {
    assert!(schema.is_object(), "{label}: schema must be a JSON object");
    let mut refs = BTreeSet::new();
    collect_refs(schema, &mut refs);
    for r in &refs {
        let target = resolve_pointer(schema, r);
        assert!(
            target.is_some(),
            "{label}: unresolved $ref '{r}' in schema:\n{}",
            serde_json::to_string_pretty(schema).unwrap()
        );
    }
    refs
}

/// Validates a JSON value against a subset of Draft-07 object/enum/type/$ref/anyOf rules
/// sufficient to prove `JobTool` responses match their advertised schemas.
fn assert_matches_schema(label: &str, root: &Value, schema: &Value, value: &Value) {
    if let Some(Value::String(ref_ptr)) = schema.get("$ref") {
        let target = resolve_pointer(root, ref_ptr)
            .unwrap_or_else(|| panic!("{label}: unresolved $ref {ref_ptr}"));
        return assert_matches_schema(label, root, target, value);
    }
    if let Some(Value::Array(branches)) = schema.get("anyOf") {
        let matched = branches.iter().any(|branch| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                assert_matches_schema(label, root, branch, value);
            }))
            .is_ok()
        });
        assert!(
            matched,
            "{label}: value {value} did not match anyOf branches in {schema}"
        );
        return;
    }
    if let Some(Value::Array(enum_vals)) = schema.get("enum") {
        assert!(
            enum_vals.iter().any(|allowed| allowed == value),
            "{label}: value {value} not in enum {enum_vals:?}"
        );
    }
    if let Some(type_field) = schema.get("type") {
        let matches_type = |ty: &str| match ty {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "number" => value.is_number(),
            "null" => value.is_null(),
            _ => true,
        };
        match type_field {
            Value::String(ty) => assert!(
                matches_type(ty),
                "{label}: expected type '{ty}', got {value}"
            ),
            Value::Array(tys) => assert!(
                tys.iter().filter_map(Value::as_str).any(matches_type),
                "{label}: expected one of types {tys:?}, got {value}"
            ),
            _ => {}
        }
    }
    if let Some(obj) = value.as_object() {
        if let Some(Value::Array(required)) = schema.get("required") {
            for req in required.iter().filter_map(Value::as_str) {
                assert!(
                    obj.contains_key(req),
                    "{label}: missing required property '{req}' in {value}"
                );
            }
        }
        if let Some(Value::Object(props)) = schema.get("properties") {
            for (k, v) in obj {
                if let Some(prop_schema) = props.get(k) {
                    assert_matches_schema(&format!("{label}.{k}"), root, prop_schema, v);
                }
            }
        }
    }
    if let (Some(arr), Some(items_schema)) = (value.as_array(), schema.get("items")) {
        for (i, item) in arr.iter().enumerate() {
            assert_matches_schema(&format!("{label}[{i}]"), root, items_schema, item);
        }
    }
}

#[tokio::test]
async fn complete_root_schemas_preserve_definitions_and_resolve_all_refs_across_all_generators() {
    // 1. Shared helper json_schema_for::<T>()
    let req_schema = json_schema_for::<ProcessDocumentRequest>().expect("req schema");
    let refs = assert_all_refs_resolve("json_schema_for<ProcessDocumentRequest>", &req_schema);
    assert!(refs.contains("#/definitions/Document"));
    assert!(refs.contains("#/definitions/Metadata"));
    assert!(refs.contains("#/definitions/ProcessingOption"));
    assert!(refs.contains("#/definitions/TreeNode"));
    assert!(req_schema.get("$schema").is_some());

    // Required vs optional fields preserved.
    let required: BTreeSet<&str> = req_schema["required"]
        .as_array()
        .expect("required")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(required.contains("document"));
    assert!(required.contains("options"));
    assert!(!required.contains("note"));
    assert!(!required.contains("outline"));

    // 2. FunctionTool
    let fn_tool = FunctionTool::new(
        "fn_process_doc",
        "Function tool",
        |req: ProcessDocumentRequest| async move {
            Ok::<_, StasisError>(ProcessDocumentResult {
                metadata: req.document.metadata,
                applied: req.options,
                review_state: JobReceiptStatus::CustomOk,
            })
        },
    );
    assert_all_refs_resolve(
        "FunctionTool.input_schema",
        &fn_tool.input_schema().unwrap(),
    );
    assert_all_refs_resolve(
        "FunctionTool.output_schema",
        &fn_tool.output_schema().unwrap(),
    );

    // 3. StatefulTool
    let stateful_tool = StatefulTool::new(
        "stateful_process_doc",
        "Stateful tool",
        Arc::new("svc".to_string()),
        |_svc, req: ProcessDocumentRequest| async move {
            Ok::<_, StasisError>(ProcessDocumentResult {
                metadata: req.document.metadata,
                applied: req.options,
                review_state: JobReceiptStatus::CustomWarn,
            })
        },
    );
    assert_all_refs_resolve(
        "StatefulTool.input_schema",
        &stateful_tool.input_schema().unwrap(),
    );
    assert_all_refs_resolve(
        "StatefulTool.output_schema",
        &stateful_tool.output_schema().unwrap(),
    );

    // 4. #[stasis_tool] procedural macro
    let macro_tool = macro_process_doc_tool();
    assert_all_refs_resolve(
        "#[stasis_tool].input_schema",
        &macro_tool.input_schema().unwrap(),
    );
    assert_all_refs_resolve(
        "#[stasis_tool].output_schema",
        &macro_tool.output_schema().unwrap(),
    );

    // 5. #[derive(StasisJob)] + runtime.register_job_with_schema + discovery
    assert_all_refs_resolve(
        "#[derive(StasisJob)].input_schema",
        &ProcessDocumentRequest::input_schema().unwrap(),
    );
    assert_all_refs_resolve(
        "#[derive(StasisJob)].output_schema",
        &ProcessDocumentRequest::output_schema().unwrap(),
    );

    let runtime = RuntimeSdk::in_memory().await.unwrap();
    runtime
        .register_job_with_schema::<ProcessDocumentRequest>()
        .unwrap();
    let discovered = runtime
        .jobs()
        .describe("schema.process_document", 1)
        .unwrap()
        .expect("discovered");
    assert_all_refs_resolve(
        "JobRegistryView.input_schema",
        discovered.input_schema.as_ref().unwrap(),
    );
    assert_all_refs_resolve(
        "JobRegistryView.output_schema",
        discovered.output_schema.as_ref().unwrap(),
    );

    // 6. Registry invocation with complex nested input still succeeds cleanly.
    let registry = InMemoryToolRegistry::builder()
        .register(fn_tool)
        .unwrap()
        .register(macro_tool)
        .unwrap()
        .build();
    let sample_input = json!({
        "document": {
            "metadata": { "author": "ada", "labels": ["finance"] },
            "content": "hello"
        },
        "options": [
            "Summarize",
            { "Extract": { "fields": ["total"] } }
        ]
    });
    let out = registry
        .invoke_tool("fn_process_doc", sample_input.clone())
        .await
        .expect("registry must accept complex valid input");
    assert_eq!(out["metadata"]["author"], "ada");
    let macro_out = registry
        .invoke_tool("macro_process_doc", sample_input)
        .await
        .expect("macro tool must accept complex valid input");
    assert_eq!(macro_out["metadata"]["author"], "ada");
}

#[tokio::test]
async fn job_tool_output_schemas_accurately_describe_enqueue_and_wait_receipts_with_hoisted_refs() {
    let runtime = RuntimeSdk::in_memory().await.unwrap();
    runtime
        .register_consumer::<ProcessDocumentRequest, _>(ProcessDocumentConsumer)
        .unwrap();

    // 1. Default Enqueue mode advertises JobSubmissionReceipt schema (NOT raw ProcessDocumentResult).
    let enqueue_tool = JobTool::<ProcessDocumentRequest>::new(runtime.clone());
    let enqueue_schema =
        StasisTool::output_schema(&enqueue_tool).expect("enqueue mode output schema");
    let enqueue_refs = assert_all_refs_resolve("JobTool(Enqueue).output_schema", &enqueue_schema);
    assert!(enqueue_refs.contains("#/definitions/JobReceiptStatus"));
    let enqueue_props = enqueue_schema["properties"].as_object().unwrap();
    assert!(enqueue_props.contains_key("job_id"));
    assert!(enqueue_props.contains_key("job_type"));
    assert!(enqueue_props.contains_key("contract_version"));
    assert!(enqueue_props.contains_key("status"));
    assert!(!enqueue_props.contains_key("output"));

    // 2. Switching execution_mode to Wait dynamically updates output_schema (no stale schema!)
    //    AND hoists nested ProcessDocumentResult definitions without colliding with JobReceiptStatus!
    let wait_tool = enqueue_tool
        .clone()
        .name("schema.process_document_wait")
        .execution_mode(JobExecutionMode::Wait {
            timeout: Duration::from_secs(2),
        })
        .poll_interval(Duration::from_millis(5));
    let wait_schema = StasisTool::output_schema(&wait_tool).expect("wait mode output schema");
    let wait_refs = assert_all_refs_resolve("JobTool(Wait).output_schema", &wait_schema);
    assert!(wait_refs.contains("#/definitions/JobReceiptStatus"));
    assert!(wait_refs.contains("#/definitions/Metadata"));
    assert!(wait_refs.contains("#/definitions/ProcessingOption"));
    // The colliding job-output enum `JobReceiptStatus` must be remapped cleanly!
    let defs = wait_schema["definitions"].as_object().unwrap();
    assert!(
        defs.contains_key("JobOutput_JobReceiptStatus"),
        "colliding definition must be remapped cleanly; defs: {:?}",
        defs.keys().collect::<Vec<_>>()
    );
    assert!(wait_refs.contains("#/definitions/JobOutput_JobReceiptStatus"));

    // 3. Validate actual Enqueue receipt response against advertised Enqueue schema.
    let registry = InMemoryToolRegistry::builder()
        .register(enqueue_tool)
        .unwrap()
        .register(wait_tool)
        .unwrap()
        .build();
    let sample_input = json!({
        "document": {
            "metadata": { "author": "grace", "labels": ["spec"] },
            "content": "body"
        },
        "options": [
            "Summarize",
            { "Extract": { "fields": ["summary"] } }
        ]
    });

    let enqueue_resp = registry
        .invoke_tool("schema.process_document", sample_input.clone())
        .await
        .expect("enqueue invoke");
    assert_matches_schema(
        "enqueue_resp",
        &enqueue_schema,
        &enqueue_schema,
        &enqueue_resp,
    );
    let parsed_enqueue: JobSubmissionReceipt =
        serde_json::from_value(enqueue_resp).expect("deserializes as JobSubmissionReceipt");
    assert_eq!(
        parsed_enqueue.status,
        stasis::sdk::job_tool::JobReceiptStatus::Queued
    );

    // Verify ToolRegistry metadata discovery exposes the exact mode-accurate schema.
    let discovered_wait = registry
        .describe_tool("schema.process_document_wait")
        .unwrap()
        .expect("discovered wait tool");
    assert_eq!(discovered_wait.output_schema.as_ref(), Some(&wait_schema));

    // 4. Validate actual Wait (Succeeded) response against advertised Wait schema.
    let rt_bg = runtime.clone();
    let driver = tokio::spawn(async move {
        for _ in 0..40 {
            if rt_bg.process_once("default", "w1").await.unwrap().is_some() {
                // Drain both queued jobs (the enqueue one + the wait one).
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let wait_resp = registry
        .invoke_tool("schema.process_document_wait", sample_input.clone())
        .await
        .expect("wait invoke");
    driver.await.unwrap();
    assert_matches_schema("wait_resp_ok", &wait_schema, &wait_schema, &wait_resp);
    let parsed_wait: JobCompletionReceipt<ProcessDocumentResult> =
        serde_json::from_value(wait_resp).expect("deserializes as JobCompletionReceipt");
    assert_eq!(
        parsed_wait.status,
        stasis::sdk::job_tool::JobReceiptStatus::Succeeded
    );
    assert_eq!(parsed_wait.output.expect("output").metadata.author, "grace");

    // 5. Validate actual Wait (TimedOut) response against advertised Wait schema (output omitted!).
    let timeout_tool = JobTool::<ProcessDocumentRequest>::new(runtime.clone())
        .name("schema.process_document_timeout")
        .execution_mode(JobExecutionMode::Wait {
            timeout: Duration::from_millis(15),
        })
        .poll_interval(Duration::from_millis(5));
    let timeout_schema = StasisTool::output_schema(&timeout_tool).unwrap();
    let timeout_resp = timeout_tool
        .invoke(sample_input)
        .await
        .expect("timeout invoke");
    assert_matches_schema(
        "wait_resp_timeout",
        &timeout_schema,
        &timeout_schema,
        &timeout_resp,
    );
    assert_eq!(timeout_resp["timed_out"], true);
    assert!(timeout_resp.get("output").is_none());

    // 6. Jobs without explicit output schemas remain usable in both Enqueue and Wait modes.
    let no_schema_enqueue = JobTool::<NoSchemaJob>::new(runtime.clone());
    assert_all_refs_resolve(
        "NoSchemaJob(Enqueue)",
        &StasisTool::output_schema(&no_schema_enqueue).unwrap(),
    );
    let no_schema_wait = no_schema_enqueue.execution_mode(JobExecutionMode::Wait {
        timeout: Duration::from_millis(20),
    });
    assert_all_refs_resolve(
        "NoSchemaJob(Wait)",
        &StasisTool::output_schema(&no_schema_wait).unwrap(),
    );

    // 7. Custom output_schema override takes precedence.
    let custom = json!({ "type": "object", "properties": { "custom": { "type": "boolean" } } });
    let overridden = JobTool::<NoSchemaJob>::new(runtime).output_schema(custom.clone());
    assert_eq!(StasisTool::output_schema(&overridden), Some(custom));
}
