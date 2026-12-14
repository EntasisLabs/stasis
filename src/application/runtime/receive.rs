//! Build-time receive endpoints.
//!
//! A consumer is registered while the runtime is built, and the endpoint names
//! the queue a listener admits onto. In-memory sources are for tests and
//! embedded hosts. RabbitMQ and HTTP are started from `serve_inbox`. Kafka
//! stays a named seam.

use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use crate::application::runtime::ingress::{self, Settlement};
use crate::application::runtime::job_context::{JobContext, JobResult};
use crate::application::runtime::service_map::ServiceMap;
use crate::application::runtime::typed_job::{JobConsumer, TypedJobHandler};
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::inbound_trigger::InboundProtocol;
use crate::domain::runtime::job::BackoffPolicy;
use crate::domain::runtime::placement::PlacementConstraints;
use crate::domain::runtime::typed_contract::StasisJob;

#[cfg(not(target_arch = "wasm32"))]
pub type AdmitFuture = Pin<
    Box<dyn Future<Output = Result<crate::domain::runtime::inbound_trigger::InboundAccept>> + Send>,
>;
#[cfg(target_arch = "wasm32")]
pub type AdmitFuture =
    Pin<Box<dyn Future<Output = Result<crate::domain::runtime::inbound_trigger::InboundAccept>>>>;

#[cfg(not(target_arch = "wasm32"))]
pub type NotifyFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
#[cfg(target_arch = "wasm32")]
pub type NotifyFuture = Pin<Box<dyn Future<Output = Result<()>>>>;

#[derive(Clone, Debug)]
pub struct RejectedDelivery {
    pub queue: String,
    pub reason: &'static str,
    pub idempotency_key: Option<String>,
    pub body: Vec<u8>,
}

/// Declaration data copied onto each admitted job. The endpoint queue wins over
/// [`StasisJob::declaration`]'s queue.
#[derive(Clone, Debug)]
pub struct ConsumerMeta {
    pub job_type: String,
    pub version: u32,
    pub priority: i32,
    pub max_attempts: u32,
    pub backoff: BackoffPolicy,
    pub placement: PlacementConstraints,
}

pub struct RegisteredConsumer {
    pub meta: ConsumerMeta,
    pub handler: Arc<dyn crate::application::runtime::job_handler::JobHandler>,
}

#[derive(Clone, Debug)]
pub struct RabbitSpec {
    pub address: String,
    pub queue: String,
    pub credential_ref: Option<String>,
    pub namespace: String,
    pub prefetch: u16,
    pub meta: ConsumerMeta,
}

/// One HTTP receive endpoint. `listen` is set only when `serve_inbox` should bind it.
/// The mounted router includes every HTTP endpoint, including those without a listen address.
#[derive(Clone)]
pub struct HttpSpec {
    pub listen: Option<String>,
    pub path: String,
    pub queue: String,
    pub credential_ref: Option<String>,
    pub api_key_header: String,
    pub rate_per_minute: Option<u32>,
    pub rate_burst: Option<u32>,
    pub meta: ConsumerMeta,
    pub bound: tokio::sync::watch::Sender<Option<std::net::SocketAddr>>,
}

impl std::fmt::Debug for HttpSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpSpec")
            .field("listen", &self.listen)
            .field("path", &self.path)
            .field("queue", &self.queue)
            .field("credential_ref", &self.credential_ref)
            .field("api_key_header", &self.api_key_header)
            .field("rate_per_minute", &self.rate_per_minute)
            .field("rate_burst", &self.rate_burst)
            .finish()
    }
}

/// A service an endpoint needs before `build` returns.
#[derive(Clone, Copy)]
pub struct ServiceNeed {
    pub type_name: &'static str,
    pub type_id: std::any::TypeId,
}

pub(crate) struct MemoryDelivery {
    idempotency_key: String,
    body: Vec<u8>,
    settle: oneshot::Sender<Settlement>,
}

pub struct MemorySource {
    pub queue: String,
    pub meta: ConsumerMeta,
    rx: mpsc::Receiver<MemoryDelivery>,
}

/// Credentials resolved by name when a RabbitMQ source connects.
///
/// The endpoint stores the name, not the connection string.
#[derive(Clone, Default)]
pub struct CredentialStore {
    values: HashMap<String, String>,
}

impl CredentialStore {
    pub fn insert(&mut self, name: impl Into<String>, connection: impl Into<String>) {
        self.values.insert(name.into(), connection.into());
    }

    pub fn resolve(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }
}

impl std::fmt::Debug for CredentialStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut names: Vec<&String> = self.values.keys().collect();
        names.sort();
        f.debug_struct("CredentialStore")
            .field("names", &names)
            .finish()
    }
}

#[derive(Default)]
pub struct InboxSources {
    credentials: tokio::sync::Mutex<CredentialStore>,
    memory: tokio::sync::Mutex<Vec<MemorySource>>,
    rabbit: tokio::sync::Mutex<Vec<RabbitSpec>>,
    http: tokio::sync::Mutex<Vec<HttpSpec>>,
}

impl InboxSources {
    pub async fn install_credentials(&self, credentials: CredentialStore) {
        *self.credentials.lock().await = credentials;
    }

    pub async fn push_memory(&self, source: MemorySource) {
        self.memory.lock().await.push(source);
    }

    pub async fn push_rabbit(&self, spec: RabbitSpec) {
        self.rabbit.lock().await.push(spec);
    }

    pub async fn push_http(&self, spec: HttpSpec) {
        self.http.lock().await.push(spec);
    }

    pub async fn rabbit_specs(&self) -> Vec<RabbitSpec> {
        self.rabbit.lock().await.clone()
    }

    pub async fn credentials(&self) -> CredentialStore {
        self.credentials.lock().await.clone()
    }

    pub async fn http_specs(&self) -> Vec<HttpSpec> {
        self.http.lock().await.clone()
    }

    pub async fn pump_memory(
        &self,
        mut admit: impl FnMut(&ConsumerMeta, &str, &str, &str) -> AdmitFuture,
        mut on_reject: impl FnMut(RejectedDelivery) -> NotifyFuture,
    ) -> Result<usize> {
        let mut sources = self.memory.lock().await;
        let mut settled = 0;
        for source in sources.iter_mut() {
            loop {
                let delivery = match source.rx.try_recv() {
                    Ok(delivery) => delivery,
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => break,
                };
                let (settlement, rejected) =
                    settle_memory(&source.meta, &source.queue, &delivery, &mut admit).await;
                if let Some(rejected) = rejected {
                    on_reject(rejected).await?;
                }
                let _ = delivery.settle.send(settlement);
                settled += 1;
            }
        }
        Ok(settled)
    }
}

async fn settle_memory(
    meta: &ConsumerMeta,
    queue: &str,
    delivery: &MemoryDelivery,
    admit: &mut impl FnMut(&ConsumerMeta, &str, &str, &str) -> AdmitFuture,
) -> (Settlement, Option<RejectedDelivery>) {
    let reject = |reason| {
        (
            Settlement::Reject,
            Some(RejectedDelivery {
                queue: queue.to_string(),
                reason,
                idempotency_key: Some(delivery.idempotency_key.clone())
                    .filter(|key| !key.trim().is_empty()),
                body: delivery.body.clone(),
            }),
        )
    };
    if delivery.idempotency_key.trim().is_empty() {
        return reject("idempotency_key");
    }
    let envelope = match ingress::typed_envelope(meta.version, &delivery.body) {
        Ok(envelope) => envelope,
        Err(poison) => return reject(ingress::poison_reason(poison)),
    };
    match admit(meta, queue, &delivery.idempotency_key, &envelope).await {
        Ok(_) => (Settlement::Ack, None),
        Err(_) => (Settlement::Release, None),
    }
}

/// Publisher for an in-memory receive source. `publish` waits until the inbox settles.
#[derive(Clone)]
pub struct InMemoryIngress {
    tx: mpsc::Sender<MemoryDelivery>,
}

impl InMemoryIngress {
    pub async fn publish(
        &self,
        idempotency_key: impl Into<String>,
        body: impl Into<Vec<u8>>,
    ) -> Result<Settlement> {
        let (settle, ack) = oneshot::channel();
        self.tx
            .send(MemoryDelivery {
                idempotency_key: idempotency_key.into(),
                body: body.into(),
                settle,
            })
            .await
            .map_err(|_| StasisError::PortFailure("in-memory receive source is closed".into()))?;
        ack.await
            .map_err(|_| StasisError::PortFailure("in-memory receive source dropped the delivery".into()))
    }
}

pub struct MemoryBind {
    tx: mpsc::Sender<MemoryDelivery>,
    rx: Option<mpsc::Receiver<MemoryDelivery>>,
    queue: Option<String>,
}

impl MemoryBind {
    pub fn ingress(&self) -> InMemoryIngress {
        InMemoryIngress { tx: self.tx.clone() }
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }
}

#[derive(Clone, Debug)]
pub struct RabbitBind {
    address: String,
    queue: Option<String>,
    credential_ref: Option<String>,
    namespace: String,
    prefetch: u16,
}

impl RabbitBind {
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn credential_ref(mut self, name: impl Into<String>) -> Self {
        self.credential_ref = Some(name.into());
        self
    }

    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    pub fn prefetch(mut self, prefetch: u16) -> Self {
        self.prefetch = prefetch;
        self
    }
}

pub struct HttpBind {
    path: String,
    listen: Option<String>,
    queue: Option<String>,
    credential_ref: Option<String>,
    api_key_header: String,
    rate_per_minute: Option<u32>,
    rate_burst: Option<u32>,
    bound: tokio::sync::watch::Sender<Option<std::net::SocketAddr>>,
}

impl HttpBind {
    pub fn listen(mut self, address: impl Into<String>) -> Self {
        self.listen = Some(address.into());
        self
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    /// Name of a credential whose value is the API key. The key is not stored on the endpoint.
    pub fn credential_ref(mut self, name: impl Into<String>) -> Self {
        self.credential_ref = Some(name.into());
        self
    }

    pub fn api_key_header(mut self, header: impl Into<String>) -> Self {
        self.api_key_header = header.into();
        self
    }

    /// Optional token bucket. `per_minute` and `burst` must both be at least 1.
    pub fn rate_limit(mut self, per_minute: u32, burst: u32) -> Self {
        self.rate_per_minute = Some(per_minute);
        self.rate_burst = Some(burst);
        self
    }

    /// Filled after `serve_inbox` binds `listen`, including when the port is `0`.
    pub fn bound_addr(&self) -> tokio::sync::watch::Receiver<Option<std::net::SocketAddr>> {
        self.bound.subscribe()
    }
}

pub struct ReceiveBind {
    pub(crate) queue: Option<String>,
    pub(crate) source: SourceSpec,
}

pub(crate) enum SourceSpec {
    Memory(mpsc::Receiver<MemoryDelivery>),
    Rabbit(RabbitBind),
    Http(HttpBind),
    Reserved { protocol: &'static str, target: String },
    Invalid(&'static str),
}

pub struct Transport;

impl Transport {
    pub fn in_memory() -> MemoryBind {
        let (tx, rx) = mpsc::channel(64);
        MemoryBind {
            tx,
            rx: Some(rx),
            queue: None,
        }
    }

    pub fn rabbitmq(address: impl Into<String>) -> RabbitBind {
        RabbitBind {
            address: address.into(),
            queue: None,
            credential_ref: None,
            namespace: "stasis".into(),
            prefetch: 16,
        }
    }

    /// HTTP receive path. Mount [`crate::sdk::runtime_sdk::RuntimeSdk::http_router`]
    /// or pass [`HttpBind::listen`] so `serve_inbox` binds it.
    ///
    /// `path` is the request path, such as `/orders`.
    pub fn http(path: impl Into<String>) -> HttpBind {
        let (bound, _) = tokio::sync::watch::channel(None);
        HttpBind {
            path: path.into(),
            listen: None,
            queue: None,
            credential_ref: None,
            api_key_header: "x-api-key".into(),
            rate_per_minute: None,
            rate_burst: None,
            bound,
        }
    }

    /// Seam for a later Kafka listener. Building a runtime with this source fails.
    pub fn kafka(topic: impl Into<String>) -> ReceiveBind {
        ReceiveBind {
            queue: None,
            source: SourceSpec::Reserved {
                protocol: "kafka",
                target: topic.into(),
            },
        }
    }
}

impl From<MemoryBind> for ReceiveBind {
    fn from(mut bind: MemoryBind) -> Self {
        let source = match bind.rx.take() {
            Some(rx) => SourceSpec::Memory(rx),
            None => SourceSpec::Invalid("in-memory source was moved twice"),
        };
        Self {
            queue: bind.queue,
            source,
        }
    }
}

impl From<HttpBind> for ReceiveBind {
    fn from(bind: HttpBind) -> Self {
        Self {
            queue: bind.queue.clone(),
            source: SourceSpec::Http(bind),
        }
    }
}

impl From<RabbitBind> for ReceiveBind {
    fn from(bind: RabbitBind) -> Self {
        Self {
            queue: bind.queue.clone(),
            source: SourceSpec::Rabbit(bind),
        }
    }
}

pub struct EndpointDraft {
    pub queue: String,
    pub(crate) source: Option<SourceSpec>,
    pub consumers: Vec<RegisteredConsumer>,
    pub needs: Vec<ServiceNeed>,
}

pub struct EndpointBuilder {
    queue: String,
    source: Option<SourceSpec>,
    consumers: Vec<RegisteredConsumer>,
    needs: Vec<ServiceNeed>,
}

impl EndpointBuilder {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            source: None,
            consumers: Vec::new(),
            needs: Vec::new(),
        }
    }

    /// Names a service that must already be on the builder when `build` runs.
    pub fn requires<T: Send + Sync + 'static>(&mut self) -> &mut Self {
        self.needs.push(ServiceNeed {
            type_name: std::any::type_name::<T>(),
            type_id: std::any::TypeId::of::<T>(),
        });
        self
    }

    pub fn from(&mut self, bind: impl Into<ReceiveBind>) -> &mut Self {
        let bind = bind.into();
        if let Some(queue) = bind.queue {
            self.queue = queue;
        }
        self.source = Some(bind.source);
        self
    }

    pub fn consumer<T>(&mut self, handler: impl RegisterConsumer<T>) -> &mut Self
    where
        T: StasisJob,
    {
        self.consumers.push(handler.into_registered());
        self
    }

    /// Builds a new consumer for each delivery. The factory reads [`ServiceMap`].
    pub fn consumer_factory<T, F, H>(&mut self, factory: F) -> &mut Self
    where
        T: StasisJob,
        F: Fn(&ServiceMap) -> H + Send + Sync + 'static,
        H: JobConsumer<T> + 'static,
    {
        self.consumers
            .push(registered::<T, _>(ServiceFactory::new(factory)));
        self
    }

    pub(crate) fn push_registered(&mut self, consumer: RegisteredConsumer) {
        self.consumers.push(consumer);
    }

    pub(crate) fn extend_needs(&mut self, needs: Vec<ServiceNeed>) {
        self.needs.extend(needs);
    }

    pub fn finish(self) -> EndpointDraft {
        EndpointDraft {
            queue: self.queue,
            source: self.source,
            consumers: self.consumers,
            needs: self.needs,
        }
    }
}

/// Implemented for every [`JobConsumer<T>`](JobConsumer). Lets
/// `consumer::<OrderPlaced>(handler)` name only the job type.
pub trait RegisterConsumer<T: StasisJob> {
    fn into_registered(self) -> RegisteredConsumer;
}

impl<T, H> RegisterConsumer<T> for H
where
    T: StasisJob,
    H: JobConsumer<T> + 'static,
{
    fn into_registered(self) -> RegisteredConsumer {
        registered::<T, H>(self)
    }
}

fn registered<T, H>(handler: H) -> RegisteredConsumer
where
    T: StasisJob,
    H: JobConsumer<T> + 'static,
{
    let declared = T::declaration();
    RegisteredConsumer {
        meta: ConsumerMeta {
            job_type: T::NAME.to_string(),
            version: T::VERSION,
            priority: declared.priority,
            max_attempts: declared.retry.max_attempts,
            backoff: declared.retry.backoff,
            placement: declared.placement,
        },
        handler: Arc::new(TypedJobHandler::<T, H>::new(handler)),
    }
}

struct ServiceFactory<T, F> {
    factory: F,
    _ty: PhantomData<fn() -> T>,
}

impl<T, F> ServiceFactory<T, F> {
    fn new(factory: F) -> Self {
        Self {
            factory,
            _ty: PhantomData,
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl<T, F, H> JobConsumer<T> for ServiceFactory<T, F>
where
    T: StasisJob,
    F: Fn(&ServiceMap) -> H + Send + Sync + 'static,
    H: JobConsumer<T>,
{
    async fn consume(&self, job: T, ctx: JobContext) -> JobResult<T::Output> {
        let handler = (self.factory)(ctx.services());
        handler.consume(job, ctx).await
    }
}

pub(crate) fn validate_source(
    queue: &str,
    source: SourceSpec,
    meta: &ConsumerMeta,
) -> Result<PreparedSource> {
    if queue.trim().is_empty() {
        return Err(StasisError::PortFailure(
            "receive endpoint queue must not be empty".into(),
        ));
    }
    match source {
        SourceSpec::Invalid(reason) => Err(StasisError::PortFailure(reason.into())),
        SourceSpec::Reserved { protocol, target } => Err(StasisError::PortFailure(format!(
            "{protocol} receive listeners are not in this release (target {target}); the source type is reserved"
        ))),
        SourceSpec::Memory(rx) => Ok(PreparedSource::Memory(MemorySource {
            queue: queue.to_string(),
            meta: meta.clone(),
            rx,
        })),
        SourceSpec::Rabbit(bind) => {
            validate_rabbit_address(&bind.address)?;
            if !(1..=ingress::MAX_PREFETCH).contains(&bind.prefetch) {
                return Err(StasisError::PortFailure(format!(
                    "rabbitmq prefetch must be 1..={}",
                    ingress::MAX_PREFETCH
                )));
            }
            if bind.namespace.trim().is_empty() || bind.namespace.contains('\0') {
                return Err(StasisError::PortFailure(
                    "rabbitmq namespace must be a non-empty string without NUL".into(),
                ));
            }
            #[cfg(not(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq")))]
            {
                let _ = bind;
                return Err(StasisError::PortFailure(
                    "rabbitmq receive requires the transport-rabbitmq feature and a native target"
                        .into(),
                ));
            }
            #[cfg(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq"))]
            {
                Ok(PreparedSource::Rabbit(RabbitSpec {
                    address: bind.address,
                    queue: queue.to_string(),
                    credential_ref: bind.credential_ref,
                    namespace: bind.namespace,
                    prefetch: bind.prefetch,
                    meta: meta.clone(),
                }))
            }
        }
        SourceSpec::Http(bind) => validate_http(queue, bind, meta),
    }
}

fn validate_http(queue: &str, bind: HttpBind, meta: &ConsumerMeta) -> Result<PreparedSource> {
    let path = bind.path.trim();
    if !path.starts_with('/') || path.contains(' ') || path.contains('?') {
        return Err(StasisError::PortFailure(
            "http receive path must start with '/' and contain no spaces or query".into(),
        ));
    }
    let header = bind.api_key_header.trim();
    if header.is_empty()
        || !header
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
    {
        return Err(StasisError::PortFailure(
            "http api key header must be an ascii token".into(),
        ));
    }
    if bind.rate_per_minute.is_some() != bind.rate_burst.is_some()
        || bind.rate_per_minute.is_some_and(|value| value == 0)
        || bind.rate_burst.is_some_and(|value| value == 0)
    {
        return Err(StasisError::PortFailure(
            "http rate limit needs per-minute and burst values of at least 1".into(),
        ));
    }
    #[cfg(not(all(not(target_arch = "wasm32"), feature = "transport-http")))]
    {
        let _ = (queue, bind, meta);
        return Err(StasisError::PortFailure(
            "http receive requires the transport-http feature and a native target".into(),
        ));
    }
    #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
    {
        Ok(PreparedSource::Http(HttpSpec {
            listen: bind.listen,
            path: path.to_string(),
            queue: queue.to_string(),
            credential_ref: bind.credential_ref,
            api_key_header: bind.api_key_header.trim().to_ascii_lowercase(),
            rate_per_minute: bind.rate_per_minute,
            rate_burst: bind.rate_burst,
            meta: meta.clone(),
            bound: bind.bound,
        }))
    }
}

fn validate_rabbit_address(address: &str) -> Result<()> {
    if !address.starts_with("amqp://") && !address.starts_with("amqps://") {
        return Err(StasisError::PortFailure(
            "rabbitmq address must start with amqp:// or amqps://".into(),
        ));
    }
    let rest = address
        .trim_start_matches("amqps://")
        .trim_start_matches("amqp://");
    let authority = rest.split('/').next().unwrap_or("");
    if authority.contains('@') {
        return Err(StasisError::PortFailure(
            "rabbitmq credentials belong in credential_ref, not the endpoint address".into(),
        ));
    }
    Ok(())
}

pub enum PreparedSource {
    Memory(MemorySource),
    #[cfg(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq"))]
    Rabbit(RabbitSpec),
    #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
    Http(HttpSpec),
}

pub fn protocol_for(prepared: &PreparedSource) -> InboundProtocol {
    match prepared {
        PreparedSource::Memory(_) => InboundProtocol::InMemory,
        #[cfg(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq"))]
        PreparedSource::Rabbit(_) => InboundProtocol::RabbitMq,
        #[cfg(all(not(target_arch = "wasm32"), feature = "transport-http"))]
        PreparedSource::Http(_) => InboundProtocol::HttpWebhook,
    }
}
