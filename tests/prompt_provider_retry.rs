//! Prompt jobs must retry transient provider HTTP failures with the job's own
//! retry policy. Published 0.16.0 maps every provider error to a fatal failure,
//! so one HTTP 503 dead-letters a three-attempt job.
#![cfg(feature = "llm-genai")]
#![allow(clippy::disallowed_methods)]
use std::collections::VecDeque;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use genai::ModelIden;
use genai::adapter::AdapterKind;
use genai::chat::{ChatOptions, ChatRequest, ChatResponse, MessageContent, Usage};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use stasis::application::orchestration::runtime_job_payloads::PromptJobPayload;
use stasis::application::runtime::job_lifecycle::next_backoff_at;
use stasis::application::runtime::runtime_factory::RuntimeBackend;
use stasis::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
use stasis::domain::errors::{Result, StasisError};
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::job_attempt::JobAttemptOutcome;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::ports::outbound::ai_chat_client::AiChatClient;
use stasis::ports::outbound::runtime::clock::Clock;
use stasis::runtime_prelude::{JobConsumeError, JobConsumer, JobContext, JobResult};
use stasis::sdk_prelude::RuntimeSdk;

struct TestClock(Mutex<DateTime<Utc>>);

impl TestClock {
    fn new(now: DateTime<Utc>) -> Self {
        Self(Mutex::new(now))
    }

    fn set(&self, now: DateTime<Utc>) {
        *self.0.lock().expect("clock") = now;
    }
}

impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().expect("clock")
    }
}

struct HttpStep {
    status: u16,
    retry_after_secs: Option<u64>,
    body: &'static str,
}

fn epoch() -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000, 0).expect("epoch")
}

fn prompt(text: &str) -> PromptJobPayload {
    PromptJobPayload {
        user_prompt: text.to_string(),
        system_prompt: None,
        policy_profile: None,
        model_hint: None,
        reasoning_effort: None,
        memory_policy: None,
    }
}

fn chat_response(text: &str) -> ChatResponse {
    ChatResponse {
        content: MessageContent::from_text(text),
        reasoning_content: None,
        model_iden: ModelIden::new(AdapterKind::OpenAI, "local-model"),
        provider_model_iden: ModelIden::new(AdapterKind::OpenAI, "local-model"),
        stop_reason: None,
        usage: Usage::default(),
        captured_raw_body: None,
        response_id: None,
    }
}

/// Same tag the runtime classifier reads. A 5xx or 429 is retryable. Other 4xx
/// statuses are permanent. `after_ms` is the `Retry-After` delta in milliseconds.
fn tagged_provider_error(status: u16, after_ms: Option<u64>, detail: &str) -> StasisError {
    let class = if status == 429 || (500..600).contains(&status) {
        "retryable"
    } else {
        "permanent"
    };
    let after = after_ms
        .map(|ms| ms.to_string())
        .unwrap_or_else(|| "none".to_string());
    StasisError::PortFailure(format!(
        "stasis.provider {class} status={status} after_ms={after}: {detail}"
    ))
}

struct LoopbackChat {
    url: String,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl AiChatClient for LoopbackChat {
    async fn complete(
        &self,
        _request: ChatRequest,
        _options: Option<&ChatOptions>,
    ) -> Result<ChatResponse> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .expect("client")
            .post(&self.url)
            .json(&serde_json::json!({
                "model": "local-model",
                "messages": [{"role": "user", "content": "ping"}]
            }))
            .send()
            .await
            .map_err(|err| {
                StasisError::PortFailure(format!(
                    "stasis.provider retryable status=none after_ms=none: {err}"
                ))
            })?;
        let status = response.status().as_u16();
        let after_ms = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
            .map(|seconds| seconds.saturating_mul(1000));
        let body = response.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(tagged_provider_error(status, after_ms, &body));
        }
        let text = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|value| {
                value["choices"][0]["message"]["content"]
                    .as_str()
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "shipped".to_string());
        Ok(chat_response(&text))
    }
}

async fn read_headers(sock: &mut tokio::net::TcpStream) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    loop {
        let read = sock.read(&mut tmp).await.unwrap_or(0);
        if read == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..read]);
        if buf.windows(4).any(|window| window == b"\r\n\r\n") || buf.len() > 65_536 {
            break;
        }
    }
}

fn http_response(step: &HttpStep) -> String {
    let reason = match step.status {
        200 => "OK",
        401 => "Unauthorized",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let retry = step
        .retry_after_secs
        .map(|seconds| format!("Retry-After: {seconds}\r\n"))
        .unwrap_or_default();
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {len}\r\nConnection: close\r\n{retry}\r\n{body}",
        status = step.status,
        len = step.body.len(),
        body = step.body,
    )
}

async fn serve(steps: Vec<HttpStep>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut steps = VecDeque::from(steps);
    tokio::spawn(async move {
        while let Some(step) = steps.pop_front() {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            read_headers(&mut sock).await;
            let _ = sock.write_all(http_response(&step).as_bytes()).await;
        }
    });
    format!("http://{addr}/v1/chat/completions")
}

async fn open_runtime(
    steps: Vec<HttpStep>,
    clock: Arc<TestClock>,
) -> (RuntimeSdk, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let url = serve(steps).await;
    let sdk = RuntimeSdk::from_builder(
        StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .with_clock(clock)
            .with_ai()
            .with_chat_client(Arc::new(LoopbackChat {
                url,
                calls: calls.clone(),
            }))
            .without_grapheme_handlers()
            .without_tool_loop_handler()
            .without_agent_handlers()
            .without_memory_operation_handlers(),
    )
    .await
    .expect("runtime");
    (sdk, calls)
}

fn success_body() -> &'static str {
    "{\"choices\":[{\"message\":{\"content\":\"shipped\"}}]}"
}

#[derive(Debug, Serialize, Deserialize)]
struct ReviewOrder {
    order_id: String,
}

impl StasisJob for ReviewOrder {
    const NAME: &'static str = "reviews.order";
    const VERSION: u32 = 1;
    type Output = ();
}

struct ReviewConsumer {
    runs: Arc<AtomicUsize>,
    child: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl JobConsumer<ReviewOrder> for ReviewConsumer {
    async fn consume(&self, job: ReviewOrder, ctx: JobContext) -> JobResult<()> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let child = ctx
            .enqueue(prompt(&format!("review {}", job.order_id)))
            .await
            .map_err(JobConsumeError::from)?;
        *self.child.lock().expect("child") = Some(child);
        Ok(())
    }
}

#[tokio::test]
async fn prompt_503_retries_then_succeeds_without_rerunning_the_parent() {
    let start = epoch();
    let clock = Arc::new(TestClock::new(start));
    let (sdk, calls) = open_runtime(
        vec![
            HttpStep {
                status: 503,
                retry_after_secs: None,
                body: "{\"error\":{\"message\":\"upstream unavailable\"}}",
            },
            HttpStep {
                status: 200,
                retry_after_secs: None,
                body: success_body(),
            },
        ],
        clock.clone(),
    )
    .await;
    let runs = Arc::new(AtomicUsize::new(0));
    let child = Arc::new(Mutex::new(None));
    sdk.register_consumer(ReviewConsumer {
        runs: runs.clone(),
        child: child.clone(),
    })
    .expect("consumer");

    let parent = sdk
        .enqueue_job(ReviewOrder {
            order_id: "order-7".into(),
        })
        .queue("reviews")
        .send()
        .await
        .expect("parent");
    sdk.process_once("reviews", "worker-reviews")
        .await
        .expect("parent process");
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let prompt_id = child.lock().expect("child").clone().expect("prompt id");
    assert_ne!(prompt_id, parent);

    let job = sdk.get_job(&prompt_id).await.unwrap().unwrap();
    assert_eq!(job.max_attempts, 3);
    assert_eq!(job.queue, "default");

    sdk.process_once("default", "worker-prompt")
        .await
        .expect("first attempt");
    let job = sdk.get_job(&prompt_id).await.unwrap().unwrap();
    assert_eq!(job.id, prompt_id);
    assert_eq!(job.state, JobState::Enqueued);
    assert_eq!(job.attempts, 1);
    let retry_at = next_backoff_at(&job, start, 0);
    assert_eq!(job.scheduled_at, retry_at);
    assert!(retry_at >= start);
    assert!(retry_at <= start + Duration::seconds(5));
    assert!(
        job.last_error
            .as_deref()
            .unwrap_or("")
            .contains("status=503")
    );

    clock.set(retry_at);
    sdk.process_once("default", "worker-prompt")
        .await
        .expect("second attempt");
    let job = sdk.get_job(&prompt_id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(job.id, prompt_id);

    let mut attempts = sdk.list_job_attempts(&prompt_id).await.unwrap();
    attempts.sort_by_key(|attempt| attempt.attempt_number);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].outcome, JobAttemptOutcome::RetryableFailure);
    assert_eq!(attempts[0].attempt_number, 1);
    let first = attempts[0].diagnostics.as_deref().unwrap_or("");
    assert!(first.contains("status=503"), "{first}");
    assert!(first.contains("upstream unavailable"), "{first}");
    assert_eq!(attempts[1].outcome, JobAttemptOutcome::Succeeded);
    let second = attempts[1].diagnostics.as_deref().unwrap_or("");
    assert!(second.contains("shipped"), "{second}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    assert!(
        sdk.process_once("reviews", "worker-reviews")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    let parent_job = sdk.get_job(&parent).await.unwrap().unwrap();
    assert_eq!(parent_job.state, JobState::Succeeded);
}

#[tokio::test]
async fn prompt_429_uses_retry_after_then_succeeds() {
    let start = epoch();
    let clock = Arc::new(TestClock::new(start));
    let (sdk, calls) = open_runtime(
        vec![
            HttpStep {
                status: 429,
                retry_after_secs: Some(2),
                body: "{\"error\":{\"message\":\"slow down\"}}",
            },
            HttpStep {
                status: 200,
                retry_after_secs: None,
                body: success_body(),
            },
        ],
        clock.clone(),
    )
    .await;
    let id = sdk
        .enqueue_job(prompt("rate limited"))
        .queue("reviews")
        .send()
        .await
        .expect("enqueue");
    sdk.process_once("reviews", "worker-reviews")
        .await
        .expect("first");
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Enqueued);
    assert_eq!(job.attempts, 1);
    assert_eq!(job.scheduled_at, start + Duration::seconds(2));
    assert!(
        job.last_error
            .as_deref()
            .unwrap_or("")
            .contains("status=429")
    );

    clock.set(start + Duration::seconds(2));
    sdk.process_once("reviews", "worker-reviews")
        .await
        .expect("second");
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.id, id);
    assert_eq!(job.state, JobState::Succeeded);
    let mut attempts = sdk.list_job_attempts(&id).await.unwrap();
    attempts.sort_by_key(|attempt| attempt.attempt_number);
    assert_eq!(attempts[0].outcome, JobAttemptOutcome::RetryableFailure);
    assert_eq!(attempts[1].outcome, JobAttemptOutcome::Succeeded);
    assert!(
        attempts[1]
            .diagnostics
            .as_deref()
            .unwrap_or("")
            .contains("shipped")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn prompt_401_is_terminal() {
    let start = epoch();
    let clock = Arc::new(TestClock::new(start));
    let (sdk, calls) = open_runtime(
        vec![
            HttpStep {
                status: 401,
                retry_after_secs: None,
                body: "{\"error\":{\"message\":\"invalid api key\"}}",
            },
            HttpStep {
                status: 200,
                retry_after_secs: None,
                body: success_body(),
            },
        ],
        clock.clone(),
    )
    .await;
    let id = sdk
        .enqueue_job(prompt("rejected"))
        .queue("reviews")
        .send()
        .await
        .expect("enqueue");
    sdk.process_once("reviews", "worker-reviews")
        .await
        .expect("attempt");
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::DeadLetter);
    assert_eq!(job.attempts, 1);
    assert!(
        job.last_error
            .as_deref()
            .unwrap_or("")
            .contains("status=401")
    );
    let attempts = sdk.list_job_attempts(&id).await.unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].outcome, JobAttemptOutcome::FatalFailure);
    assert!(
        attempts[0]
            .diagnostics
            .as_deref()
            .unwrap_or("")
            .contains("invalid api key")
    );

    clock.set(start + Duration::seconds(60));
    assert!(
        sdk.process_once("reviews", "worker-reviews")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        sdk.get_job(&id).await.unwrap().unwrap().state,
        JobState::DeadLetter
    );
}

#[tokio::test]
async fn prompt_503_exhausts_three_attempts() {
    let start = epoch();
    let clock = Arc::new(TestClock::new(start));
    let (sdk, calls) = open_runtime(
        vec![
            HttpStep {
                status: 503,
                retry_after_secs: None,
                body: "{\"error\":{\"message\":\"upstream unavailable\"}}",
            },
            HttpStep {
                status: 503,
                retry_after_secs: None,
                body: "{\"error\":{\"message\":\"upstream unavailable\"}}",
            },
            HttpStep {
                status: 503,
                retry_after_secs: None,
                body: "{\"error\":{\"message\":\"upstream unavailable\"}}",
            },
        ],
        clock.clone(),
    )
    .await;
    let id = sdk
        .enqueue_job(prompt("still down"))
        .queue("reviews")
        .send()
        .await
        .expect("enqueue");

    sdk.process_once("reviews", "worker-reviews").await.unwrap();
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Enqueued);
    assert_eq!(job.attempts, 1);
    let first_retry = next_backoff_at(&job, start, 0);
    assert_eq!(job.scheduled_at, first_retry);
    assert!(first_retry <= start + Duration::seconds(5));

    clock.set(first_retry);
    sdk.process_once("reviews", "worker-reviews").await.unwrap();
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Enqueued);
    assert_eq!(job.attempts, 2);
    let second_retry = next_backoff_at(&job, first_retry, 0);
    assert_eq!(job.scheduled_at, second_retry);
    assert!(second_retry <= first_retry + Duration::seconds(10));

    clock.set(second_retry);
    sdk.process_once("reviews", "worker-reviews").await.unwrap();
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.id, id);
    assert_eq!(job.state, JobState::DeadLetter);
    assert_eq!(job.attempts, 3);
    let mut attempts = sdk.list_job_attempts(&id).await.unwrap();
    attempts.sort_by_key(|attempt| attempt.attempt_number);
    assert_eq!(attempts.len(), 3);
    assert!(
        attempts
            .iter()
            .all(|attempt| attempt.outcome == JobAttemptOutcome::RetryableFailure)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    clock.set(start + Duration::seconds(600));
    assert!(
        sdk.process_once("reviews", "worker-reviews")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
