//! HTTP receive source.
//!
//! The mounted router is the core. `serve_inbox` binds a listener only for
//! endpoints that set [`HttpBind::listen`](crate::application::runtime::receive::HttpBind::listen).
//! A request is answered with 202 only after the inbox commits the job.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::application::runtime::ingress::{self, MAX_INGRESS_BYTES};
use crate::application::runtime::receive::{CredentialStore, HttpSpec};
use crate::application::runtime::runtime_factory::RuntimeComposition;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundProtocol};

const MAX_IN_FLIGHT: u32 = 64;

#[derive(Clone)]
struct Gate {
    specs: Vec<HttpSpec>,
    credentials: CredentialStore,
    runtime: AdmitHandle,
    in_flight: Arc<AtomicU32>,
    rates: Arc<Mutex<HashMap<String, Bucket>>>,
}

struct Bucket {
    tokens: f64,
    at: DateTime<Utc>,
}

#[derive(Clone)]
enum AdmitHandle {
    Memory(crate::application::runtime::in_memory_runtime::InMemoryRuntime),
    #[cfg(feature = "sqlite")]
    Sqlite(crate::application::runtime::sqlite_runtime::SqliteRuntime),
    #[cfg(feature = "surreal")]
    Surreal(crate::application::runtime::surreal_runtime::SurrealRuntime),
}

impl AdmitHandle {
    fn from_composition(runtime: &RuntimeComposition) -> Self {
        match runtime {
            RuntimeComposition::InMemory(runtime) => Self::Memory(runtime.clone()),
            #[cfg(feature = "sqlite")]
            RuntimeComposition::Sqlite(runtime) => Self::Sqlite(runtime.clone()),
            #[cfg(feature = "surreal")]
            RuntimeComposition::Surreal(runtime) => Self::Surreal(runtime.clone()),
        }
    }

    fn now(&self) -> DateTime<Utc> {
        match self {
            Self::Memory(runtime) => runtime.clock().now(),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(runtime) => runtime.clock().now(),
            #[cfg(feature = "surreal")]
            Self::Surreal(runtime) => runtime.clock().now(),
        }
    }

    async fn admit(&self, spec: &HttpSpec, key: &str, envelope: &str) -> Result<InboundAccept> {
        match self {
            Self::Memory(runtime) => {
                runtime
                    .admit_received(InboundProtocol::HttpWebhook, &spec.meta, &spec.queue, key, envelope)
                    .await
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite(runtime) => {
                runtime
                    .admit_received(InboundProtocol::HttpWebhook, &spec.meta, &spec.queue, key, envelope)
                    .await
            }
            #[cfg(feature = "surreal")]
            Self::Surreal(runtime) => {
                runtime
                    .admit_received(InboundProtocol::HttpWebhook, &spec.meta, &spec.queue, key, envelope)
                    .await
            }
        }
    }

    async fn poison(
        &self,
        spec: &HttpSpec,
        reason: &str,
        key: Option<String>,
        body: &[u8],
    ) -> Result<()> {
        match self {
            Self::Memory(runtime) => {
                runtime
                    .record_poison_rejection("http", &spec.path, reason, key, None, body)
                    .await
            }
            #[cfg(feature = "sqlite")]
            Self::Sqlite(runtime) => {
                runtime
                    .record_poison_rejection("http", &spec.path, reason, key, None, body)
                    .await
            }
            #[cfg(feature = "surreal")]
            Self::Surreal(runtime) => {
                runtime
                    .record_poison_rejection("http", &spec.path, reason, key, None, body)
                    .await
            }
        }
    }
}

pub async fn router(runtime: &RuntimeComposition) -> Result<Router> {
    let handle = AdmitHandle::from_composition(runtime);
    let (specs, credentials) = specs_and_credentials(&handle).await?;
    Ok(build_router(handle, specs, credentials))
}

pub async fn serve(runtime: &RuntimeComposition, stop: watch::Receiver<bool>) -> Result<()> {
    let handle = AdmitHandle::from_composition(runtime);
    let (specs, credentials) = specs_and_credentials(&handle).await?;
    let mut groups: HashMap<String, Vec<HttpSpec>> = HashMap::new();
    for spec in specs {
        if let Some(address) = spec.listen.clone() {
            groups.entry(address).or_default().push(spec);
        }
    }
    if groups.is_empty() {
        return Ok(());
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (address, group) in groups {
        let handle = handle.clone();
        let credentials = credentials.clone();
        let stop = stop.clone();
        tasks.spawn(async move { listen(address, group, handle, credentials, stop).await });
    }
    while let Some(joined) = tasks.join_next().await {
        joined.map_err(|err| StasisError::PortFailure(format!("http receive task: {err}")))??;
    }
    Ok(())
}

async fn specs_and_credentials(handle: &AdmitHandle) -> Result<(Vec<HttpSpec>, CredentialStore)> {
    match handle {
        AdmitHandle::Memory(runtime) => Ok((
            runtime.inbox_sources().http_specs().await,
            runtime.inbox_sources().credentials().await,
        )),
        #[cfg(feature = "sqlite")]
        AdmitHandle::Sqlite(runtime) => Ok((
            runtime.inbox_sources().http_specs().await,
            runtime.inbox_sources().credentials().await,
        )),
        #[cfg(feature = "surreal")]
        AdmitHandle::Surreal(runtime) => Ok((
            runtime.inbox_sources().http_specs().await,
            runtime.inbox_sources().credentials().await,
        )),
    }
}

fn build_router(handle: AdmitHandle, specs: Vec<HttpSpec>, credentials: CredentialStore) -> Router {
    let gate = Arc::new(Gate {
        specs: specs.clone(),
        credentials,
        runtime: handle,
        in_flight: Arc::new(AtomicU32::new(0)),
        rates: Arc::new(Mutex::new(HashMap::new())),
    });
    let mut router = Router::new();
    for spec in specs {
        router = router.route(spec.path.as_str(), post(receive));
    }
    router.with_state(gate)
}

async fn listen(
    address: String,
    group: Vec<HttpSpec>,
    handle: AdmitHandle,
    credentials: CredentialStore,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let listener = TcpListener::bind(&address)
        .await
        .map_err(|err| StasisError::PortFailure(format!("bind http receive {address}: {err}")))?;
    let local = listener
        .local_addr()
        .map_err(|err| StasisError::PortFailure(format!("http receive local address: {err}")))?;
    for spec in &group {
        let _ = spec.bound.send(Some(local));
    }
    let router = build_router(handle, group, credentials);
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            if !*stop.borrow() {
                let _ = stop.changed().await;
            }
        })
        .await
        .map_err(|err| StasisError::PortFailure(format!("http receive serve: {err}")))?;
    Ok(())
}

async fn receive(State(gate): State<Arc<Gate>>, request: Request) -> Response {
    let path = request.uri().path().to_string();
    let Some(spec) = gate.specs.iter().find(|spec| spec.path == path).cloned() else {
        return reject(StatusCode::NOT_FOUND, "receiver not active");
    };
    if let Some(name) = &spec.credential_ref {
        let Some(secret) = gate.credentials.resolve(name).filter(|secret| usable_secret(secret))
        else {
            return reject(
                StatusCode::SERVICE_UNAVAILABLE,
                "receiver credential unavailable",
            );
        };
        if !api_key_matches(request.headers(), &spec.api_key_header, secret) {
            let _ = gate
                .runtime
                .poison(&spec, "authentication", None, b"")
                .await;
            let mut response = reject(StatusCode::UNAUTHORIZED, "receiver authentication required");
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                axum::http::HeaderValue::from_static("ApiKey"),
            );
            return response;
        }
    }
    let Some(event_key) = idempotency_key(request.headers()) else {
        let _ = gate
            .runtime
            .poison(&spec, "idempotency_key", None, b"")
            .await;
        return reject(StatusCode::BAD_REQUEST, "valid Idempotency-Key required");
    };
    let _slot = match take_slot(&gate, &spec) {
        Ok(slot) => slot,
        Err(SlotError::Rate { seconds }) => {
            return retry(StatusCode::TOO_MANY_REQUESTS, "rate limit exceeded", seconds);
        }
        Err(SlotError::Capacity) => {
            return retry(StatusCode::SERVICE_UNAVAILABLE, "receiver intake capacity exceeded", 1);
        }
    };
    let body = match to_bytes(request.into_body(), MAX_INGRESS_BYTES.saturating_add(1)).await {
        Ok(body) => body,
        Err(_) => {
            let _ = gate
                .runtime
                .poison(&spec, "body_limit", Some(event_key), b"")
                .await;
            return reject(StatusCode::PAYLOAD_TOO_LARGE, "request body is too large");
        }
    };
    if body.len() > MAX_INGRESS_BYTES {
        let _ = gate
            .runtime
            .poison(&spec, "body_limit", Some(event_key), &body[..MAX_INGRESS_BYTES])
            .await;
        return reject(StatusCode::PAYLOAD_TOO_LARGE, "request body is too large");
    }
    if serde_json::from_slice::<serde_json::Value>(&body).is_err() {
        let _ = gate
            .runtime
            .poison(&spec, "json", Some(event_key), &body)
            .await;
        return reject(StatusCode::BAD_REQUEST, "invalid json body");
    }
    let envelope = match ingress::typed_envelope(spec.meta.version, &body) {
        Ok(envelope) => envelope,
        Err(poison) => {
            let _ = gate
                .runtime
                .poison(&spec, ingress::poison_reason(poison), Some(event_key), &body)
                .await;
            let status = if matches!(poison, ingress::Poison::BodyLimit) {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return reject(status, "invalid webhook body");
        }
    };
    match gate.runtime.admit(&spec, &event_key, &envelope).await {
        Ok(accepted) => accepted_response(accepted),
        Err(_) => retry(
            StatusCode::SERVICE_UNAVAILABLE,
            "admission outcome unavailable; retry with the same Idempotency-Key",
            1,
        ),
    }
}

fn accepted_response(accepted: InboundAccept) -> Response {
    (
        StatusCode::ACCEPTED,
        axum::Json(serde_json::json!({"job_id": accepted.job_id})),
    )
        .into_response()
}

fn reject(status: StatusCode, message: &'static str) -> Response {
    (status, axum::Json(serde_json::json!({"error": message}))).into_response()
}

fn retry(status: StatusCode, message: &'static str, seconds: u64) -> Response {
    let mut response = reject(status, message);
    if let Ok(value) = seconds.to_string().parse() {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    let raw = unique_header(headers, "idempotency-key")?;
    if raw.is_empty()
        || raw.len() > 256
        || !raw.iter().all(|byte| byte.is_ascii_graphic() && *byte != b',')
    {
        return None;
    }
    std::str::from_utf8(raw).ok().map(str::to_owned)
}

fn unique_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a [u8]> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    values.next().is_none().then_some(value.as_bytes())
}

fn usable_secret(secret: &str) -> bool {
    (16..=256).contains(&secret.len())
        && secret
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b',')
}

fn api_key_matches(headers: &HeaderMap, header_name: &str, secret: &str) -> bool {
    let Some(presented) = unique_header(headers, header_name).filter(|value| value.len() <= 256)
    else {
        return false;
    };
    let expected = Sha256::digest(secret.as_bytes());
    let actual = Sha256::digest(presented);
    constant_time_eq(&expected, &actual)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left, right) in left.iter().zip(right.iter()) {
        diff |= left ^ right;
    }
    diff == 0
}

enum SlotError {
    Rate { seconds: u64 },
    Capacity,
}

struct Slot {
    in_flight: Arc<AtomicU32>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

fn take_slot(gate: &Gate, spec: &HttpSpec) -> std::result::Result<Slot, SlotError> {
    if let (Some(per_minute), Some(burst)) = (spec.rate_per_minute, spec.rate_burst) {
        let now = gate.runtime.now();
        let mut rates = gate.rates.lock().map_err(|_| SlotError::Capacity)?;
        let bucket = rates.entry(spec.path.clone()).or_insert(Bucket {
            tokens: f64::from(burst),
            at: now,
        });
        let elapsed_ms = (now - bucket.at).num_milliseconds().max(0) as f64;
        let per_ms = f64::from(per_minute) / 60_000.0;
        bucket.tokens = (bucket.tokens + elapsed_ms * per_ms).min(f64::from(burst));
        bucket.at = now;
        if bucket.tokens < 1.0 {
            let seconds = ((1.0 - bucket.tokens) / per_ms / 1000.0).ceil().max(1.0) as u64;
            return Err(SlotError::Rate { seconds });
        }
        bucket.tokens -= 1.0;
    }
    let current = gate.in_flight.load(Ordering::SeqCst);
    if current >= MAX_IN_FLIGHT {
        return Err(SlotError::Capacity);
    }
    gate.in_flight.fetch_add(1, Ordering::SeqCst);
    Ok(Slot {
        in_flight: gate.in_flight.clone(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use axum::Router;
    use tokio::net::TcpListener;

    use crate::application::runtime::job_context::{JobContext, JobResult};
    use crate::application::runtime::receive::{CredentialStore, EndpointBuilder, Transport};
    use crate::application::runtime::runtime_factory::{RuntimeBackend, RuntimeComposition};
    use crate::application::runtime::stasis_runtime_builder::StasisRuntimeBuilder;
    use crate::application::runtime::typed_job::JobConsumer;
    use crate::domain::runtime::job::JobState;
    use crate::domain::runtime::typed_contract::StasisJob;
    use crate::sdk::runtime_sdk::RuntimeSdk;

    #[derive(serde::Serialize, serde::Deserialize)]
    struct OrderPlaced {
        order_id: String,
    }

    impl StasisJob for OrderPlaced {
        const NAME: &'static str = "http.orders.placed";
        const VERSION: u32 = 1;
        type Output = ();
    }

    struct OrderHandler {
        hits: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl JobConsumer<OrderPlaced> for OrderHandler {
        async fn consume(&self, _job: OrderPlaced, _ctx: JobContext) -> JobResult<()> {
            self.hits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn handler() -> OrderHandler {
        OrderHandler {
            hits: Arc::new(AtomicUsize::new(0)),
        }
    }

    async fn serve(router: Router) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        address
    }

    async fn post(
        address: std::net::SocketAddr,
        key: Option<&str>,
        api_key: Option<&str>,
        body: &'static str,
    ) -> reqwest::Response {
        let client = reqwest::Client::new();
        let mut request = client
            .post(format!("http://{address}/orders"))
            .header("content-type", "application/json")
            .body(body);
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        if let Some(api_key) = api_key {
            request = request.header("x-api-key", api_key);
        }
        request.send().await.unwrap()
    }

    #[tokio::test]
    async fn accepts_after_commit_and_repeats_the_same_job_id() {
        let composition = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .consumer(handler())
            .from(Transport::http("/orders").queue("orders"))
            .build()
            .await
            .unwrap();
        let sdk = RuntimeSdk::new(composition);
        let address = serve(sdk.http_router().await.unwrap()).await;

        let accepted = post(address, Some("order-1"), None, r#"{"order_id":"o-1"}"#).await;
        assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
        let body: serde_json::Value = accepted.json().await.unwrap();
        let job_id = body["job_id"].as_str().unwrap().to_string();
        let job = sdk.get_job(&job_id).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::Enqueued);
        assert_eq!(job.queue, "orders");

        let duplicate = post(address, Some("order-1"), None, r#"{"order_id":"o-1"}"#).await;
        assert_eq!(duplicate.status(), reqwest::StatusCode::ACCEPTED);
        let again: serde_json::Value = duplicate.json().await.unwrap();
        assert_eq!(again["job_id"].as_str(), Some(job_id.as_str()));
        assert!(sdk.list_poison_records(10).await.unwrap().is_empty());

        let processed = sdk.process_once("orders", "worker").await.unwrap();
        assert_eq!(processed.as_deref(), Some(job_id.as_str()));
        assert!(sdk.process_once("orders", "worker").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn bad_request_and_auth_failure_are_poison() {
        let composition = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .credential("ingress", "0123456789abcdef")
            .consumer(handler())
            .from(
                Transport::http("/orders")
                    .queue("orders")
                    .credential_ref("ingress"),
            )
            .build()
            .await
            .unwrap();
        let sdk = RuntimeSdk::new(composition);
        let address = serve(sdk.http_router().await.unwrap()).await;

        let missing = post(address, None, Some("0123456789abcdef"), r#"{"order_id":"o-1"}"#).await;
        assert_eq!(missing.status(), reqwest::StatusCode::BAD_REQUEST);

        let bad_body = post(address, Some("bad-body"), Some("0123456789abcdef"), "not-json").await;
        assert_eq!(bad_body.status(), reqwest::StatusCode::BAD_REQUEST);

        let unauthorized = post(address, Some("auth"), Some("wrong-key-value!!"), r#"{"order_id":"o-1"}"#).await;
        assert_eq!(unauthorized.status(), reqwest::StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauthorized
                .headers()
                .get("www-authenticate")
                .and_then(|value| value.to_str().ok()),
            Some("ApiKey")
        );

        let rows = sdk.list_poison_records(10).await.unwrap();
        let reasons: Vec<&str> = rows.iter().map(|row| row.reason.as_str()).collect();
        assert!(reasons.contains(&"idempotency_key"), "{reasons:?}");
        assert!(reasons.contains(&"json"), "{reasons:?}");
        assert!(reasons.contains(&"authentication"), "{reasons:?}");
        assert!(rows.iter().all(|row| row.source == "http"));
        let auth = rows.iter().find(|row| row.reason == "authentication").unwrap();
        assert!(auth.body_preview.is_empty());
        assert!(auth.idempotency_key.is_none());
        assert!(sdk.process_once("orders", "worker").await.unwrap().is_none());
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn storage_failure_is_503_and_admits_nothing() {
        use crate::application::runtime::sqlite_runtime::SqliteRuntime;
        use crate::infrastructure::sqlite::executor::{SqlFault, SqlFaultHook};
        use crate::infrastructure::sqlite::SqliteSession;

        struct Arm {
            seen: AtomicUsize,
            fault: SqlFault,
        }

        impl SqlFaultHook for Arm {
            fn next_fault(&self) -> SqlFault {
                let index = self.seen.fetch_add(1, Ordering::SeqCst);
                if index == 1 { self.fault } else { SqlFault::None }
            }
        }

        let arm = Arc::new(Arm {
            seen: AtomicUsize::new(0),
            fault: SqlFault::ErrorBeforeCommit,
        });
        let session = SqliteSession::open(":memory:")
            .unwrap()
            .with_fault_hook(arm.clone());
        let runtime = SqliteRuntime::new(session.clone());
        arm.seen.store(0, Ordering::SeqCst);
        let mut endpoint = EndpointBuilder::new("orders");
        endpoint
            .consumer(handler())
            .from(Transport::http("/orders"));
        runtime
            .install_receive_endpoints(CredentialStore::default(), vec![endpoint.finish()])
            .await
            .unwrap();
        let sdk = RuntimeSdk::new(RuntimeComposition::Sqlite(runtime));
        let address = serve(sdk.http_router().await.unwrap()).await;
        let response = post(address, Some("order-1"), None, r#"{"order_id":"o-1"}"#).await;
        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().get("retry-after").is_some());
        let jobs = session
            .query_map("SELECT COUNT(*) FROM runtime_job", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(jobs, vec![0]);
        let poison = session
            .query_map("SELECT COUNT(*) FROM poison_record", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(poison, vec![0]);
    }

    #[tokio::test]
    async fn serve_inbox_shuts_down() {
        let bind = Transport::http("/orders").listen("127.0.0.1:0");
        let mut bound = bind.bound_addr();
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let composition = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .consumer(handler())
            .from(bind)
            .build()
            .await
            .unwrap();
        let sdk = RuntimeSdk::new(composition);
        let serve = tokio::spawn(async move { sdk.serve_inbox(stop_rx).await });
        tokio::time::timeout(Duration::from_secs(5), bound.wait_for(|addr| addr.is_some()))
            .await
            .unwrap()
            .unwrap();
        let address = bound.borrow().unwrap();
        let accepted = post(address, Some("order-1"), None, r#"{"order_id":"o-1"}"#).await;
        assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), serve)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
