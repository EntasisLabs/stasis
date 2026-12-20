//! Regression tests for P1: reliable, scoped tool invocation identity across
//! direct `JobTool` calls, concurrent retries, `ToolLoopPipeline` model calls,
//! fallback invocations, and durable job retries.

use serde::{Deserialize, Serialize};
use serde_json::json;
use stasis::application::orchestration::tool_context::ToolContext;
use stasis::application::orchestration::tool_registry::{InMemoryToolRegistry, ToolRegistry};
use stasis::application::runtime::runtime_factory::RuntimeBackend;
use stasis::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
use stasis::domain::runtime::job::JobState;
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema, StasisJob)]
#[stasis_job(
    name = "hardening.invoice_job",
    version = 1,
    output = InvoiceReceipt,
    description = "Process an invoice",
    schema = true
)]
struct InvoiceJob {
    account_id: String,
    amount_cents: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
struct InvoiceReceipt {
    account_id: String,
    amount_cents: u64,
}

async fn make_runtimes(prefix: &str) -> Vec<(&'static str, RuntimeSdk)> {
    let mut runtimes = Vec::new();
    let mem = RuntimeSdk::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::InMemory))
        .await
        .expect("in-memory runtime");
    runtimes.push(("memory", mem));

    #[cfg(feature = "sqlite")]
    {
        let sqlite =
            RuntimeSdk::from_builder(StasisRuntimeBuilder::new(RuntimeBackend::sqlite_memory()))
                .await
                .expect("sqlite runtime");
        runtimes.push(("sqlite", sqlite));
    }

    #[cfg(feature = "surreal-native")]
    {
        let _ = prefix;
        let surreal = RuntimeSdk::from_builder(StasisRuntimeBuilder::new(
            RuntimeBackend::surreal_mem("test", format!("inv_id_{prefix}")),
        ))
        .await
        .expect("surreal memory runtime");
        runtimes.push(("surreal-mem", surreal));
    }

    let _ = prefix;
    runtimes
}

#[test]
fn idempotency_key_avoids_delimiter_ambiguity_and_isolates_scopes() {
    let k1 = ToolContext::new("c")
        .with_execution_scope("scope-a")
        .idempotency_key_for_tool("a:b")
        .expect("key");
    let k2 = ToolContext::new("b:c")
        .with_execution_scope("scope-a")
        .idempotency_key_for_tool("a")
        .expect("key");
    assert_ne!(k1, k2, "delimiter ambiguity must not collapse keys");

    let s1 = ToolContext::new("call_1")
        .with_execution_scope("exec-A")
        .with_attempt(1)
        .idempotency_key_for_tool("billing.charge")
        .expect("key");
    let s1_retry = ToolContext::new("call_1")
        .with_execution_scope("exec-A")
        .with_attempt(2)
        .with_trace_id("trace-retry-2")
        .idempotency_key_for_tool("billing.charge")
        .expect("key");
    let s2 = ToolContext::new("call_1")
        .with_execution_scope("exec-B")
        .with_attempt(1)
        .idempotency_key_for_tool("billing.charge")
        .expect("key");
    assert_eq!(s1, s1_retry, "retry attempt must keep identical key");
    assert_ne!(
        s1, s2,
        "different execution scopes must produce distinct keys"
    );

    assert!(
        ToolContext::default()
            .idempotency_key_for_tool("billing.charge")
            .is_none(),
        "empty invocation_id must not fabricate a shared key"
    );
}

#[tokio::test]
async fn scoped_invocations_isolate_executions_dedup_retries_and_reject_conflicts() {
    for (backend, runtime) in make_runtimes("scoped-inv").await {
        let tool = JobTool::<InvoiceJob>::new(runtime.clone());
        let registry = InMemoryToolRegistry::builder()
            .register(tool)
            .expect("register")
            .build();

        // 1. Direct unkeyed invocations (`invoke`, empty invocation_id) produce distinct jobs.
        let direct_1 = registry
            .invoke_tool(
                "hardening.invoice_job",
                json!({ "account_id": "acct-1", "amount_cents": 500 }),
            )
            .await
            .expect("direct 1");
        let direct_2 = registry
            .invoke_tool(
                "hardening.invoice_job",
                json!({ "account_id": "acct-1", "amount_cents": 500 }),
            )
            .await
            .expect("direct 2");
        assert_ne!(
            direct_1["job_id"], direct_2["job_id"],
            "{backend}: unkeyed direct calls must create distinct durable jobs"
        );

        // 2. Same provider call_id in independent execution scopes -> distinct durable jobs.
        let exec_a = ToolContext::new("call_1")
            .with_execution_scope("exec-A")
            .with_attempt(1);
        let exec_b = ToolContext::new("call_1")
            .with_execution_scope("exec-B")
            .with_attempt(1);
        let r_a1 = registry
            .invoke_tool_with_context(
                "hardening.invoice_job",
                json!({ "account_id": "acct-2", "amount_cents": 1000 }),
                exec_a.clone(),
            )
            .await
            .expect("exec A");
        let r_b1 = registry
            .invoke_tool_with_context(
                "hardening.invoice_job",
                json!({ "account_id": "acct-2", "amount_cents": 1000 }),
                exec_b,
            )
            .await
            .expect("exec B");
        assert_ne!(
            r_a1["job_id"], r_b1["job_id"],
            "{backend}: identical call_id in distinct scopes must create distinct jobs"
        );

        // 3. Retry of same logical invocation (new attempt & trace_id) -> same durable job.
        let exec_a_retry = exec_a
            .clone()
            .with_attempt(2)
            .with_trace_id("trace-retry-2");
        let r_a2 = registry
            .invoke_tool_with_context(
                "hardening.invoice_job",
                json!({ "account_id": "acct-2", "amount_cents": 1000 }),
                exec_a_retry,
            )
            .await
            .expect("exec A retry");
        assert_eq!(
            r_a1["job_id"], r_a2["job_id"],
            "{backend}: retry of same scoped invocation must return canonical job"
        );

        // 4. Reusing the same scoped invocation with incompatible arguments -> JobConflict.
        let conflict = registry
            .invoke_tool_with_context(
                "hardening.invoice_job",
                json!({ "account_id": "acct-2", "amount_cents": 9999 }),
                exec_a,
            )
            .await
            .expect_err("incompatible retry must conflict");
        assert!(
            conflict.is_conflict(),
            "{backend}: expected JobConflict, got {conflict:?}"
        );

        // 5. Concurrent retries of the same logical invocation admit exactly one job.
        let mut tasks = Vec::new();
        for attempt in 1..=8u32 {
            let reg = registry.clone();
            let ctx = ToolContext::new("concurrent-inv")
                .with_execution_scope("exec-concurrent")
                .with_attempt(attempt);
            tasks.push(tokio::spawn(async move {
                reg.invoke_tool_with_context(
                    "hardening.invoice_job",
                    json!({ "account_id": "acct-c", "amount_cents": 777 }),
                    ctx,
                )
                .await
            }));
        }
        let mut ids = Vec::new();
        for task in tasks {
            let receipt = task.await.expect("join").expect("admit");
            ids.push(receipt["job_id"].as_str().expect("job_id").to_string());
        }
        assert!(
            ids.iter().all(|id| id == &ids[0]),
            "{backend}: concurrent retries must converge on one durable job: {ids:?}"
        );

        // 6. Explicit caller idempotency_key_fn overrides default derivation.
        let explicit_tool = JobTool::<InvoiceJob>::new(runtime.clone())
            .name("hardening.invoice_explicit")
            .idempotency_key_fn(|input, _| Some(format!("custom-acct-{}", input.account_id)));
        registry
            .register_tool(explicit_tool)
            .expect("register explicit");
        let e1 = registry
            .invoke_tool_with_context(
                "hardening.invoice_explicit",
                json!({ "account_id": "acct-explicit", "amount_cents": 42 }),
                ToolContext::new("inv-1").with_execution_scope("scope-1"),
            )
            .await
            .expect("e1");
        let e2 = registry
            .invoke_tool_with_context(
                "hardening.invoice_explicit",
                json!({ "account_id": "acct-explicit", "amount_cents": 42 }),
                ToolContext::new("inv-2").with_execution_scope("scope-2"),
            )
            .await
            .expect("e2");
        assert_eq!(
            e1["job_id"], e2["job_id"],
            "{backend}: explicit idempotency_key_fn must remain authoritative"
        );
    }
}

#[cfg(all(feature = "llm-chat", not(feature = "llm-genai")))]
mod tool_loop_identity_tests {
    use super::*;
    use serde_json::Value;
    use stasis::application::orchestration::prompt_pipeline::{
        PromptExecutionContext, PromptExecutionPipeline,
    };
    use stasis::application::orchestration::tool_loop_pipeline::{
        ToolCallMode, ToolLoopExecutionRequest, ToolLoopExecutionScope, ToolLoopPipeline,
    };
    use stasis::ports::outbound::ai_chat_client::AiChatClient;
    use stasis::ports::outbound::portable_chat::{
        ChatOptions, ChatRequest, ChatResponse, ToolCall,
    };
    use std::sync::{Arc, Mutex};

    struct ScriptedChatClient {
        responses: Mutex<std::collections::VecDeque<ChatResponse>>,
    }

    impl ScriptedChatClient {
        fn new(responses: Vec<ChatResponse>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
            }
        }
    }

    fn text_response(text: &str) -> ChatResponse {
        ChatResponse {
            text: Some(text.into()),
            tool_calls: Vec::new(),
        }
    }

    fn tool_call_response(calls: Vec<ToolCall>) -> ChatResponse {
        ChatResponse {
            text: None,
            tool_calls: calls,
        }
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl AiChatClient for ScriptedChatClient {
        async fn complete(
            &self,
            _request: ChatRequest,
            _options: Option<&ChatOptions>,
        ) -> stasis::domain::errors::Result<ChatResponse> {
            self.responses
                .lock()
                .expect("lock")
                .pop_front()
                .ok_or_else(|| {
                    stasis::domain::errors::StasisError::PortFailure("empty script".into())
                })
        }
    }

    #[tokio::test]
    async fn independent_fallback_invocations_produce_distinct_durable_jobs() {
        for (backend, runtime) in make_runtimes("fallback").await {
            let registry = Arc::new(
                InMemoryToolRegistry::builder()
                    .register(JobTool::<InvoiceJob>::new(runtime.clone()))
                    .expect("register")
                    .build(),
            );
            // Model returns text (no tool calls) -> triggers legacy fallback path, then synthesis.
            let client = Arc::new(ScriptedChatClient::new(vec![
                text_response("draft 1"),
                text_response("final 1"),
                text_response("draft 2"),
                text_response("final 2"),
            ]));
            let pipeline = ToolLoopPipeline::new(PromptExecutionPipeline::new(client), registry);

            let req = ToolLoopExecutionRequest {
                user_prompt: "Charge acct-1".into(),
                system_prompt: None,
                context: PromptExecutionContext::default(),
                tool_name: "hardening.invoice_job".into(),
                tool_input: json!({ "account_id": "acct-1", "amount_cents": 250 }),
                tool_call_mode: ToolCallMode::Auto,
            };

            let first = pipeline.execute(req.clone()).await.expect("fallback 1");
            let second = pipeline.execute(req).await.expect("fallback 2");
            assert_eq!(
                first.termination_reason,
                "legacy_fallback_no_model_tool_call"
            );
            assert_eq!(
                second.termination_reason,
                "legacy_fallback_no_model_tool_call"
            );
            assert_ne!(
                first.tool_output["job_id"], second.tool_output["job_id"],
                "{backend}: independent fallback runs must admit distinct durable jobs"
            );
            assert_eq!(
                runtime
                    .job_count_by_state(JobState::Enqueued)
                    .await
                    .expect("count"),
                2,
                "{backend}: expected two distinct queued jobs from two fallback runs"
            );
        }
    }

    #[tokio::test]
    async fn reused_provider_call_ids_across_rounds_and_runs_are_isolated_while_scoped_retry_dedups()
     {
        for (backend, runtime) in make_runtimes("provider_reuse").await {
            let registry = Arc::new(
                InMemoryToolRegistry::builder()
                    .register(JobTool::<InvoiceJob>::new(runtime.clone()))
                    .expect("register")
                    .build(),
            );
            let tool_name = "hardening_invoice_job";
            let make_call = || {
                tool_call_response(vec![ToolCall {
                    call_id: "call_1".into(),
                    fn_name: tool_name.into(),
                    fn_arguments: json!({ "account_id": "acct-9", "amount_cents": 300 }),
                }])
            };

            // Run 1: two rounds reusing provider call_id "call_1" with identical arguments.
            let client_1 = Arc::new(ScriptedChatClient::new(vec![
                make_call(),
                make_call(),
                text_response("done 1"),
            ]));
            let pipeline_1 =
                ToolLoopPipeline::new(PromptExecutionPipeline::new(client_1), registry.clone());

            let req = ToolLoopExecutionRequest {
                user_prompt: "Run invoice twice".into(),
                system_prompt: None,
                context: PromptExecutionContext::default(),
                tool_name: String::new(),
                tool_input: Value::Null,
                tool_call_mode: ToolCallMode::Auto,
            };

            let scope_a = ToolLoopExecutionScope::new("job:parent-1:inc:1").with_attempt(1);
            let run_1 = pipeline_1
                .execute_scoped(req.clone(), scope_a.clone())
                .await
                .expect("run 1");
            assert_eq!(run_1.tool_invocations.len(), 2);
            let job_r1 = run_1.tool_invocations[0].tool_output["job_id"]
                .as_str()
                .expect("job id")
                .to_string();
            let job_r2 = run_1.tool_invocations[1].tool_output["job_id"]
                .as_str()
                .expect("job id")
                .to_string();
            assert_ne!(
                job_r1, job_r2,
                "{backend}: repeated invocations within one run must produce distinct durable jobs even when provider reuses call_id"
            );

            // Retry of scope_a (attempt 2): must resolve to the EXACT same two durable jobs!
            let client_retry = Arc::new(ScriptedChatClient::new(vec![
                make_call(),
                make_call(),
                text_response("done retry"),
            ]));
            let pipeline_retry =
                ToolLoopPipeline::new(PromptExecutionPipeline::new(client_retry), registry.clone());
            let retry_run = pipeline_retry
                .execute_scoped(req.clone(), scope_a.with_attempt(2))
                .await
                .expect("retry run");
            assert_eq!(
                retry_run.tool_invocations[0].tool_output["job_id"], job_r1,
                "{backend}: retry of scope_a invocation 1 must resolve to same job"
            );
            assert_eq!(
                retry_run.tool_invocations[1].tool_output["job_id"], job_r2,
                "{backend}: retry of scope_a invocation 2 must resolve to same job"
            );

            // Independent execution scope_b with the exact same provider call_id "call_1":
            // must produce distinct durable jobs!
            let client_b = Arc::new(ScriptedChatClient::new(vec![
                make_call(),
                text_response("done b"),
            ]));
            let pipeline_b =
                ToolLoopPipeline::new(PromptExecutionPipeline::new(client_b), registry);
            let run_b = pipeline_b
                .execute_scoped(req, ToolLoopExecutionScope::new("job:parent-2:inc:1"))
                .await
                .expect("run b");
            let job_b = run_b.tool_invocations[0].tool_output["job_id"]
                .as_str()
                .expect("job id")
                .to_string();
            assert_ne!(
                job_b, job_r1,
                "{backend}: independent execution with same call_id must produce distinct job"
            );
            assert_ne!(job_b, job_r2);
            assert_eq!(
                runtime
                    .job_count_by_state(JobState::Enqueued)
                    .await
                    .expect("count"),
                3,
                "{backend}: expected exactly 3 durable jobs total"
            );
        }
    }
}
