#![cfg(feature = "llm-chat")]

use async_trait::async_trait;
#[cfg(feature = "llm-genai")]
use genai::{
    ModelIden,
    adapter::AdapterKind,
    chat::{ChatMessage, ChatOptions, ChatRequest, ChatResponse, MessageContent, ToolCall},
};
use serde_json::{Value, json};
use stasis::application::orchestration::{
    prompt_pipeline::*,
    tool_context::ToolContext,
    tool_loop_pipeline::*,
    tool_registry::{Tool, ToolRegistry},
};
use stasis::domain::errors::{Result, StasisError};
use stasis::ports::outbound::ai_chat_client::{AiChatClient, StreamDelta};
#[cfg(not(feature = "llm-genai"))]
use stasis::ports::outbound::portable_chat::*;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

fn reply(script: &str) -> ChatResponse {
    let (text, calls) = match script.strip_prefix('@') {
        None => (Some(script.to_string()), vec![]),
        Some(ids) => (
            None,
            ids.split(',')
                .map(|id| ToolCall {
                    call_id: id.into(),
                    fn_name: match id {
                        "finish" | "pause" => id,
                        _ => "work",
                    }
                    .into(),
                    fn_arguments: json!({"id":id}),
                    #[cfg(feature = "llm-genai")]
                    thought_signatures: Some(vec!["signature".into()]),
                })
                .collect(),
        ),
    };
    #[cfg(not(feature = "llm-genai"))]
    return ChatResponse {
        text,
        tool_calls: calls,
    };
    #[cfg(feature = "llm-genai")]
    ChatResponse {
        content: match text {
            Some(s) => MessageContent::from_text(s),
            None => MessageContent::from_tool_calls(calls),
        },
        reasoning_content: Some("reasoning".into()),
        model_iden: ModelIden::new(AdapterKind::OpenAI, "script"),
        provider_model_iden: ModelIden::new(AdapterKind::OpenAI, "script"),
        stop_reason: None,
        usage: Default::default(),
        captured_raw_body: None,
        response_id: None,
    }
}

#[derive(Default)]
struct Script {
    replies: Mutex<VecDeque<&'static str>>,
    requests: Mutex<Vec<(String, usize)>>,
    effects: Mutex<Vec<String>>,
}

#[async_trait]
impl AiChatClient for Script {
    async fn complete(
        &self,
        request: ChatRequest,
        _: Option<&ChatOptions>,
    ) -> Result<ChatResponse> {
        #[cfg(feature = "llm-genai")]
        let entry = (
            request.messages[0].content.first_text().unwrap().to_owned(),
            request.tools.unwrap_or_default().len(),
        );
        #[cfg(not(feature = "llm-genai"))]
        let entry = (
            request.messages[0].content.clone().unwrap(),
            request.tools.len(),
        );
        self.requests.lock().unwrap().push(entry);
        Ok(reply(
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("extra inference"),
        ))
    }
}

#[async_trait]
impl ToolRegistry for Script {
    async fn list_tools(&self) -> Result<Vec<Tool>> {
        Ok(vec![Tool::new("work")])
    }
    async fn invoke_tool(&self, _: &str, _: Value) -> Result<Value> {
        panic!("missing scope")
    }
    async fn invoke_tool_with_context(
        &self,
        name: &str,
        input: Value,
        ctx: ToolContext,
    ) -> Result<Value> {
        let id = input["id"].as_str().unwrap();
        if name != "work" {
            return Ok(json!(name));
        }
        if id == "slow" {
            tokio::task::yield_now().await;
        }
        self.effects.lock().unwrap().push(ctx.invocation_id);
        assert_eq!(ctx.execution_scope.as_deref(), Some("scope"));
        match id {
            "bad" | "lost" => Err(StasisError::PortFailure(id.into())),
            "panic" => panic!("lost result"),
            _ => Ok(json!(id)),
        }
    }
}

#[derive(Default)]
struct Host {
    parallel: bool,
    revoke: bool,
    allowed: bool,
    visible: Vec<String>,
    receipts: Vec<(String, Value)>,
    boundaries: Vec<ToolLoopCounters>,
}

#[async_trait]
impl ToolLoopHost for Host {
    async fn request(
        &mut self,
        c: ToolLoopCounters,
    ) -> Result<(ChatRequest, PromptExecutionContext)> {
        self.allowed = !(self.revoke && c.rounds > 0);
        #[cfg(feature = "llm-genai")]
        let tool = |name: &'static str| Tool::new(name);
        #[cfg(not(feature = "llm-genai"))]
        let tool = |name: &str| ChatTool {
            name: name.into(),
            description: None,
            schema: None,
        };
        let prompt = self
            .receipts
            .last()
            .map(|(_, v)| v.to_string())
            .unwrap_or_else(|| "start".into());
        Ok((
            ChatRequest::new(vec![ChatMessage::user(prompt)]).with_tools(
                ["work", "finish", "pause"]
                    .into_iter()
                    .filter(|_| self.allowed)
                    .map(tool)
                    .collect::<Vec<_>>(),
            ),
            Default::default(),
        ))
    }
    async fn prepare(&mut self, calls: &[ToolCall]) -> Result<BatchPlan> {
        Ok(
            if !self.allowed || calls.iter().any(|c| c.call_id.is_empty()) {
                BatchPlan::Reject(json!("denied"))
            } else if self.parallel {
                BatchPlan::Parallel
            } else {
                BatchPlan::Serial
            },
        )
    }
    fn recover(&self, _: &ToolCall, error: &StasisError) -> Option<Value> {
        matches!(error, StasisError::PortFailure(s) if s == "bad")
            .then(|| json!("correct arguments"))
    }
    async fn after_round(
        &mut self,
        c: ToolLoopCounters,
        completion: PromptChatCompletion,
        outcomes: Vec<(ToolCall, ToolOutcome)>,
    ) -> RoundDecision {
        self.boundaries.push(c);
        #[cfg(feature = "llm-genai")]
        assert_eq!(
            completion.response.reasoning_content.as_deref(),
            Some("reasoning")
        );
        if let Some(text) = completion.response.first_text() {
            self.visible.push(text.into());
            return match text {
                "progress" => RoundDecision::Continue,
                "pause" => RoundDecision::Pause,
                _ => RoundDecision::Finish,
            };
        }
        for (call, result) in outcomes {
            let value = match result {
                ToolOutcome::Output(v) | ToolOutcome::Recoverable(v) => v,
                ToolOutcome::Uncertain(_) => json!("uncertain"),
                ToolOutcome::Skipped => json!("skipped"),
            };
            self.receipts.push((call.call_id, value));
        }
        match self.receipts.last().unwrap().0.as_str() {
            "pause" => RoundDecision::Pause,
            "finish" => RoundDecision::Finish,
            _ => RoundDecision::Continue,
        }
    }
}

fn setup(script: &[&'static str]) -> (ToolLoopPipeline, Arc<Script>) {
    let port = Arc::new(Script {
        replies: Mutex::new(script.iter().copied().collect()),
        ..Default::default()
    });
    (
        ToolLoopPipeline::new(PromptExecutionPipeline::new(port.clone()), port.clone()),
        port,
    )
}

#[tokio::test]
async fn direct_progress_and_terminal_decisions() {
    for stream in [false, true] {
        for (script, stop, visible, effects) in [
            (vec!["answer"], ToolLoopStop::Finished, vec!["answer"], 0),
            (
                vec!["@work", "progress", "@finish"],
                ToolLoopStop::Finished,
                vec!["progress"],
                1,
            ),
            (vec!["@finish"], ToolLoopStop::Finished, vec![], 0),
            (vec!["@pause"], ToolLoopStop::Paused, vec![], 0),
            (vec!["pause"], ToolLoopStop::Paused, vec!["pause"], 0),
        ] {
            let (pipeline, port) = setup(&script);
            let (tx, mut rx) = tokio::sync::mpsc::channel(8);
            let mut host = Host::default();
            let mut c = ToolLoopCounters::default();
            assert_eq!(
                pipeline
                    .execute_controlled(
                        &mut host,
                        &ToolLoopExecutionScope::new("scope"),
                        &mut c,
                        8,
                        8,
                        stream.then_some(&tx)
                    )
                    .await
                    .unwrap(),
                stop
            );
            assert_eq!(port.requests.lock().unwrap().len(), script.len());
            assert_eq!(port.effects.lock().unwrap().len(), effects);
            assert_eq!(host.visible, visible);
            assert_eq!(c.rounds, script.len());
            assert_eq!(
                c.batches,
                script.iter().filter(|r| r.starts_with('@')).count()
            );
            assert_eq!(host.boundaries.len(), script.len());
            if stream {
                for text in visible {
                    assert_eq!(rx.try_recv().unwrap(), StreamDelta::Content(text.into()));
                }
            }
            assert!(rx.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn correction_and_permission_refresh_before_effects() {
    let (pipeline, port) = setup(&["@bad", "@fixed", "answer"]);
    let mut host = Host::default();
    let scope = ToolLoopExecutionScope::new("scope");
    assert_eq!(
        pipeline
            .execute_controlled(&mut host, &scope, &mut Default::default(), 3, 2, None)
            .await
            .unwrap(),
        ToolLoopStop::Finished
    );
    assert_eq!(port.requests.lock().unwrap()[1].0, "\"correct arguments\"");
    assert_eq!(port.effects.lock().unwrap().len(), 2);
    let (pipeline, port) = setup(&["@first", "@second,third", "answer"]);
    let mut host = Host {
        revoke: true,
        ..Default::default()
    };
    assert_eq!(
        pipeline
            .execute_controlled(&mut host, &scope, &mut Default::default(), 3, 2, None)
            .await
            .unwrap(),
        ToolLoopStop::Finished
    );
    assert_eq!(port.requests.lock().unwrap()[1], ("\"first\"".into(), 0));
    assert_eq!(port.effects.lock().unwrap().len(), 1);
    assert_eq!(
        host.receipts[1..],
        [
            ("second".into(), json!("denied")),
            ("third".into(), json!("denied"))
        ]
    );
}

#[tokio::test]
async fn uncertainty_stops_serial_and_drains_parallel_in_call_order() {
    for (parallel, script, expected) in [
        (
            false,
            "@lost,next",
            vec![("lost", "uncertain"), ("next", "skipped")],
        ),
        (
            true,
            "@slow,fast,panic",
            vec![("slow", "slow"), ("fast", "fast"), ("panic", "uncertain")],
        ),
    ] {
        let (pipeline, port) = setup(&[script]);
        let mut host = Host {
            parallel,
            ..Default::default()
        };
        assert_eq!(
            pipeline
                .execute_controlled(
                    &mut host,
                    &ToolLoopExecutionScope::new("scope"),
                    &mut Default::default(),
                    5,
                    5,
                    None
                )
                .await
                .unwrap(),
            ToolLoopStop::Uncertain
        );
        assert_eq!(
            host.receipts,
            expected
                .into_iter()
                .map(|(k, v)| (k.to_string(), json!(v)))
                .collect::<Vec<_>>()
        );
        let effects = port.effects.lock().unwrap();
        if parallel {
            assert!(effects[0].ends_with(":fast"));
            assert_eq!(effects.len(), 3);
        } else {
            assert_eq!(effects.len(), 1);
        }
    }
}

#[tokio::test]
async fn resume_keeps_absolute_limits_and_scoped_sequence() {
    for (batches, stop) in [(1, ToolLoopStop::BatchLimit), (2, ToolLoopStop::RoundLimit)] {
        let (pipeline, port) = setup(&["@first,pause", "@next"]);
        let mut host = Host::default();
        let scope = ToolLoopExecutionScope::new("scope");
        let mut c = ToolLoopCounters::default();
        assert_eq!(
            pipeline
                .execute_controlled(&mut host, &scope, &mut c, 2, batches, None)
                .await
                .unwrap(),
            ToolLoopStop::Paused
        );
        let mut restored = serde_json::from_value(json!(host.boundaries[0])).unwrap();
        assert_eq!(
            pipeline
                .execute_controlled(&mut host, &scope, &mut restored, 2, batches, None)
                .await
                .unwrap(),
            stop
        );
        assert_eq!(restored.rounds, 2);
        assert_eq!(restored.batches, batches);
        let effects = port.effects.lock().unwrap();
        assert_eq!(effects.len(), batches);
        if batches == 2 {
            assert_eq!(effects[1], "round:2:seq:3:call:next");
        }
    }
}

#[tokio::test]
async fn default_strict_mode_still_refuses_missing_call() {
    let (pipeline, port) = setup(&["answer"]);
    let error = pipeline
        .execute(ToolLoopExecutionRequest {
            user_prompt: "start".into(),
            system_prompt: None,
            context: Default::default(),
            tool_name: "work".into(),
            tool_input: json!({}),
            tool_call_mode: ToolCallMode::Strict,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, StasisError::PortFailure(message) if message.contains("strict tool-call mode"))
    );
    assert!(port.effects.lock().unwrap().is_empty());
}
