//! External-consumer SDK fixture (Section 4 of the Stasis 0.19.0 release-hardening spec).
//!
//! This integration test crate compiles against `stasis` strictly through its public
//! `stasis::prelude::*` surface — with zero access to `pub(crate)` APIs, internal backend
//! implementations, private test helpers, or internal runtime composition modules.
//!
//! It verifies:
//! 1. Complete typed job workflow (producer contract + schema registration, consumer
//!    registration, preallocated & explicit job IDs, typed handles, status/wait/output,
//!    handle reattachment, and submission conflict detection).
//! 2. Complete composable tool workflow (`FunctionTool`, `StatefulTool`, `DynamicTool`,
//!    `ToolBundle`/`ToolSet`, `JobTool` in Enqueue and Wait modes, `ToolContext`
//!    propagation, schema discovery with resolvable `$ref`s, and retry-safe invocation
//!    identity).
//! 3. Backend substitution across InMemory, SQLite, and SurrealDB without changing any
//!    job definition, consumer, or tool code.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use stasis::prelude::*;

// ============================================================================
// Domain contracts owned by the consuming application (backend-independent)
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
struct DocumentMetadata {
    author: String,
    tags: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
enum TransformMode {
    Summary,
    Extract { fields: Vec<String> },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema, StasisJob)]
#[stasis_job(
    name = "document.process",
    version = 1,
    output = ProcessDocumentResult,
    description = "Normalize and index an application document",
    queue = "documents"
)]
struct ProcessDocument {
    document_id: String,
    metadata: DocumentMetadata,
    mode: TransformMode,
    content: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
struct ProcessDocumentResult {
    document_id: String,
    word_count: usize,
    author: String,
}

struct DocumentProcessor;

#[stasis::async_trait]
impl JobConsumer<ProcessDocument> for DocumentProcessor {
    async fn consume(
        &self,
        payload: ProcessDocument,
        _ctx: JobContext,
    ) -> JobResult<ProcessDocumentResult> {
        Ok(ProcessDocumentResult {
            document_id: payload.document_id,
            word_count: payload.content.split_whitespace().count(),
            author: payload.metadata.author,
        })
    }
}

struct DocumentStoreService {
    docs: BTreeMap<String, String>,
}

impl DocumentStoreService {
    fn lookup(&self, id: &str) -> Option<String> {
        self.docs.get(id).cloned()
    }
}

#[derive(Deserialize, JsonSchema)]
struct WordCountInput {
    text: String,
}

#[derive(Serialize, JsonSchema)]
struct WordCountOutput {
    words: usize,
}

#[derive(Deserialize, JsonSchema)]
struct LookupInput {
    id: String,
}

#[derive(Serialize, JsonSchema)]
struct LookupOutput {
    found: bool,
    content: Option<String>,
}

fn assert_refs_resolve(schema: &Value) {
    fn walk(root: &Value, node: &Value) {
        match node {
            Value::Object(map) => {
                if let Some(Value::String(ptr)) = map.get("$ref") {
                    let stripped = ptr.strip_prefix("#/").expect("local JSON pointer");
                    let mut cur = root;
                    for seg in stripped.split('/') {
                        cur = cur
                            .get(seg)
                            .unwrap_or_else(|| panic!("unresolved $ref '{ptr}' in {root}"));
                    }
                }
                for child in map.values() {
                    walk(root, child);
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(root, item);
                }
            }
            _ => {}
        }
    }
    walk(schema, schema);
}

/// Runs the ENTIRE external application workflow against ANY [`StasisRuntime`] backend
/// with zero backend-specific code.
async fn run_external_application_workflow(backend_label: &str, runtime: StasisRuntime) {
    // ------------------------------------------------------------------------
    // 4.1 Typed job workflow
    // ------------------------------------------------------------------------

    // 1–3. Producer contract registration, schema enrichment, and consumer registration compose.
    runtime
        .register_job::<ProcessDocument>()
        .expect("producer contract registration");
    runtime
        .register_job_with_schema::<ProcessDocument>()
        .expect("schema metadata registration");
    runtime
        .register_consumer::<ProcessDocument, _>(DocumentProcessor)
        .expect("consumer registration after schema enrichment");

    let discovered = runtime
        .jobs()
        .describe_status("document.process", 1)
        .expect("discover")
        .expect("registered");
    assert!(discovered.has_local_consumer, "{backend_label}");
    let input_schema = discovered
        .contract
        .input_schema
        .as_ref()
        .expect("input schema preserved");
    assert_refs_resolve(input_schema);

    // 4–6. Allocate identity before submission, submit with explicit job ID, receive typed handle.
    let job_id = runtime.allocate_job_id().await.expect("allocate job id");
    let sample_doc = ProcessDocument {
        document_id: "doc-42".into(),
        metadata: DocumentMetadata {
            author: "ada".into(),
            tags: vec!["release".into()],
        },
        mode: TransformMode::Extract {
            fields: vec!["title".into()],
        },
        content: "stasis durable execution sdk".into(),
    };

    let handle = runtime
        .enqueue_job(sample_doc.clone())
        .job_id(job_id.clone())
        .idempotency_key("process-doc-42-v1")
        .correlation_id("wf-docs-1")
        .causation_id("api-req-1")
        .trace_id("trace-docs-1")
        .submit()
        .await
        .expect("submit typed job");
    assert_eq!(handle.id(), job_id, "{backend_label}");
    assert!(handle.incarnation().is_some(), "{backend_label}");

    // 7. Inspect status.
    assert_eq!(
        handle.status().await.expect("status"),
        Some(JobState::Enqueued),
        "{backend_label}"
    );

    // 11. Legitimate submission conflict on same explicit ID with different payload.
    let mut conflicting_doc = sample_doc.clone();
    conflicting_doc.content = "mutated content".into();
    let conflict = runtime
        .enqueue_job(conflicting_doc)
        .job_id(job_id.clone())
        .idempotency_key("process-doc-42-v1")
        .send()
        .await
        .expect_err("conflicting payload must fail");
    assert!(conflict.is_conflict(), "{backend_label}: got {conflict:?}");

    // 8–9. Drive worker in background, wait for completion via typed handle, decode typed output.
    let rt_worker = runtime.clone();
    let worker = tokio::spawn(async move {
        for _ in 0..40 {
            if rt_worker
                .process_once("documents", "ext-worker-1")
                .await
                .expect("process")
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    let wait_outcome = handle
        .wait_timeout(Duration::from_secs(2))
        .await
        .expect("wait_timeout");
    worker.await.expect("worker join");

    let expected_result = ProcessDocumentResult {
        document_id: "doc-42".into(),
        word_count: 4,
        author: "ada".into(),
    };
    assert_eq!(
        wait_outcome,
        JobWaitOutcome::Succeeded(expected_result.clone()),
        "{backend_label}"
    );

    // 10. Reattach to existing job from raw job ID and decode typed result.
    let reattached = runtime
        .attach_job::<ProcessDocument>(&job_id)
        .await
        .expect("attach existing job");
    assert_eq!(
        reattached.result().await.expect("reattached result"),
        JobOutcome::Succeeded(expected_result),
        "{backend_label}"
    );

    // ------------------------------------------------------------------------
    // 4.2 Composable tool workflow
    // ------------------------------------------------------------------------
    let count_words = FunctionTool::new(
        "count_words",
        "Count whitespace-delimited words",
        |input: WordCountInput| async move {
            Ok::<_, StasisError>(WordCountOutput {
                words: input.text.split_whitespace().count(),
            })
        },
    );

    let mut docs = BTreeMap::new();
    docs.insert("doc-42".to_string(), "hello from service".to_string());
    let doc_service = Arc::new(DocumentStoreService { docs });

    let lookup_doc = StatefulTool::from_arc(
        "lookup_doc",
        "Look up a document by ID",
        doc_service,
        |svc, input: LookupInput| async move {
            let content = svc.lookup(&input.id);
            Ok::<_, StasisError>(LookupOutput {
                found: content.is_some(),
                content,
            })
        },
    );

    let dynamic_ping = DynamicTool::with_context(
        "runtime_ping",
        "Echo caller context and payload",
        json!({
            "type": "object",
            "required": ["label"],
            "properties": { "label": { "type": "string" } }
        }),
        |input: Value, ctx: ToolContext| async move {
            Ok::<_, StasisError>(json!({
                "label": input["label"],
                "scope": ctx.execution_scope,
                "invocation_id": ctx.invocation_id,
                "trace_id": ctx.trace_id,
            }))
        },
    );

    let bundle = ToolSet::new()
        .with(count_words)
        .with(lookup_doc)
        .with(dynamic_ping);

    let enqueue_job_tool = JobTool::<ProcessDocument>::with_schemas(runtime.clone())
        .name("process_document_enqueue");
    let wait_job_tool = JobTool::<ProcessDocument>::with_schemas(runtime.clone())
        .name("process_document_wait")
        .execution_mode(JobExecutionMode::Wait {
            timeout: Duration::from_secs(2),
        })
        .poll_interval(Duration::from_millis(5));

    let tools = InMemoryToolRegistry::builder()
        .register_bundle(bundle)
        .expect("register bundle")
        .register(enqueue_job_tool)
        .expect("register enqueue JobTool")
        .register(wait_job_tool)
        .expect("register wait JobTool")
        .build();

    // Verify tool discovery and complete schemas with resolvable $refs.
    let all_meta = tools.list_metadata().expect("list_metadata");
    assert_eq!(all_meta.len(), 5, "{backend_label}");
    for meta in &all_meta {
        if let Some(schema) = meta.input_schema.as_ref() {
            assert_refs_resolve(schema);
        }
        if let Some(schema) = meta.output_schema.as_ref() {
            assert_refs_resolve(schema);
        }
    }

    // Invoke function, stateful, and dynamic tools with ToolContext propagation.
    let ctx = ToolContext::new("inv-ext-1")
        .with_execution_scope("ext-run-1")
        .with_attempt(1)
        .with_trace_id("trace-ext-1");
    let wc = tools
        .invoke_tool("count_words", json!({ "text": "one two three" }))
        .await
        .expect("count_words");
    assert_eq!(wc["words"], 3, "{backend_label}");

    let found = tools
        .invoke_tool("lookup_doc", json!({ "id": "doc-42" }))
        .await
        .expect("lookup_doc");
    assert_eq!(found["found"], true, "{backend_label}");

    let ping = tools
        .invoke_tool_with_context("runtime_ping", json!({ "label": "ok" }), ctx.clone())
        .await
        .expect("dynamic ping");
    assert_eq!(ping["scope"], "ext-run-1", "{backend_label}");
    assert_eq!(ping["trace_id"], "trace-ext-1", "{backend_label}");

    // Enqueue-mode JobTool + retry-safe scoped invocation identity.
    let job_input = json!({
        "document_id": "doc-99",
        "metadata": { "author": "grace", "tags": ["sdk"] },
        "mode": "Summary",
        "content": "durable tools work across every backend"
    });
    let enqueue_1: JobSubmissionReceipt = serde_json::from_value(
        tools
            .invoke_tool_with_context("process_document_enqueue", job_input.clone(), ctx.clone())
            .await
            .expect("enqueue 1"),
    )
    .expect("submission receipt");
    let enqueue_retry: JobSubmissionReceipt = serde_json::from_value(
        tools
            .invoke_tool_with_context(
                "process_document_enqueue",
                job_input.clone(),
                ctx.clone().with_attempt(2),
            )
            .await
            .expect("enqueue retry"),
    )
    .expect("retry receipt");
    assert_eq!(
        enqueue_1.job_id, enqueue_retry.job_id,
        "{backend_label}: retry of same scoped invocation must return canonical job"
    );

    // Independent execution scope with same invocation_id admits a distinct durable job.
    let enqueue_other_scope: JobSubmissionReceipt = serde_json::from_value(
        tools
            .invoke_tool_with_context(
                "process_document_enqueue",
                job_input.clone(),
                ToolContext::new("inv-ext-1").with_execution_scope("ext-run-2"),
            )
            .await
            .expect("enqueue other scope"),
    )
    .expect("other scope receipt");
    assert_ne!(
        enqueue_1.job_id, enqueue_other_scope.job_id,
        "{backend_label}: distinct execution scope must isolate invocations"
    );

    // Wait-mode JobTool returns typed JobCompletionReceipt<ProcessDocumentResult>.
    let rt_wait_worker = runtime.clone();
    let wait_worker = tokio::spawn(async move {
        for _ in 0..50 {
            let _ = rt_wait_worker
                .process_once("documents", "ext-worker-wait")
                .await
                .expect("process");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let wait_receipt: JobCompletionReceipt<ProcessDocumentResult> = serde_json::from_value(
        tools
            .invoke_tool_with_context(
                "process_document_wait",
                job_input,
                ToolContext::new("inv-wait-1").with_execution_scope("ext-run-wait"),
            )
            .await
            .expect("wait invoke"),
    )
    .expect("completion receipt");
    wait_worker.await.expect("wait worker join");
    assert_eq!(
        wait_receipt.status,
        JobReceiptStatus::Succeeded,
        "{backend_label}"
    );
    assert_eq!(
        wait_receipt.output.expect("typed output").word_count,
        6,
        "{backend_label}"
    );
}

// ============================================================================
// 4.3 Backend substitution — identical application code across all backends
// ============================================================================

#[tokio::test]
async fn external_sdk_workflow_runs_identically_on_in_memory() {
    let runtime = StasisRuntime::in_memory()
        .await
        .expect("in-memory runtime");
    run_external_application_workflow("in-memory", runtime).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn external_sdk_workflow_runs_identically_on_sqlite() {
    let runtime = StasisRuntime::sqlite_memory()
        .await
        .expect("sqlite runtime");
    run_external_application_workflow("sqlite", runtime).await;
}

#[cfg(feature = "surreal-native")]
#[tokio::test]
async fn external_sdk_workflow_runs_identically_on_surreal() {
    let runtime = StasisRuntime::surreal_mem("external_fixture", "sdk_workflow")
        .await
        .expect("surreal runtime");
    run_external_application_workflow("surreal", runtime).await;
}
