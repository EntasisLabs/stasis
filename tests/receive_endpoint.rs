//! Register a typed consumer on a receive endpoint, resolve a service, and
//! ignore a redelivery of the same idempotency key.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use stasis::application::runtime::job_context::{JobContext, JobResult};
use stasis::application::runtime::service_map::ServiceMap;
use stasis::application::runtime::typed_job::JobConsumer;
use stasis::domain::runtime::job::JobState;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::prelude::*;

#[derive(serde::Serialize, serde::Deserialize)]
struct OrderPlaced {
    order_id: String,
}

impl StasisJob for OrderPlaced {
    const NAME: &'static str = "orders.placed";
    const VERSION: u32 = 1;
    type Output = String;
}

struct Greeter {
    label: String,
}

struct OrderHandler {
    hits: Arc<AtomicUsize>,
    seen: Arc<Mutex<String>>,
}

#[async_trait]
impl JobConsumer<OrderPlaced> for OrderHandler {
    async fn consume(&self, job: OrderPlaced, ctx: JobContext) -> JobResult<String> {
        let greeter = ctx.service::<Greeter>()?;
        self.hits.fetch_add(1, Ordering::SeqCst);
        let line = format!("{} {}", greeter.label, job.order_id);
        *self.seen.lock().expect("seen") = line.clone();
        Ok(line)
    }
}

struct FactoryHandler {
    label: String,
    hits: Arc<AtomicUsize>,
}

#[async_trait]
impl JobConsumer<OrderPlaced> for FactoryHandler {
    async fn consume(&self, _job: OrderPlaced, _ctx: JobContext) -> JobResult<String> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        Ok(self.label.clone())
    }
}

async fn publish_and_pump(sdk: &RuntimeSdk, ingress: &InMemoryIngress, key: &str, body: &[u8]) -> Settlement {
    let ingress = ingress.clone();
    let key = key.to_string();
    let body = body.to_vec();
    let pending = tokio::spawn(async move { ingress.publish(key, body).await });
    let mut settlement = None;
    for _ in 0..30 {
        if sdk.pump_inbox().await.expect("pump") > 0 {
            settlement = Some(pending.await.expect("task").expect("publish"));
            break;
        }
        tokio::task::yield_now().await;
    }
    settlement.expect("delivery was not pumped")
}

#[tokio::test]
async fn memory_endpoint_uses_a_service_and_dedups_redelivery() {
    let hits = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(String::new()));
    let source = Transport::in_memory().queue("orders");
    let ingress = source.ingress();
    let composition = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .with_service(Greeter {
            label: "hello".into(),
        })
        .consumer(OrderHandler {
            hits: hits.clone(),
            seen: seen.clone(),
        })
        .from(source)
        .build()
        .await
        .expect("build");
    let sdk = RuntimeSdk::new(composition);
    let body = br#"{"order_id":"o-1"}"#;
    assert_eq!(
        publish_and_pump(&sdk, &ingress, "order-1", body).await,
        Settlement::Ack
    );
    let id = sdk
        .process_once("orders", "worker")
        .await
        .unwrap()
        .expect("admitted job");
    let job = sdk.get_job(&id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(seen.lock().unwrap().as_str(), "hello o-1");
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    assert_eq!(
        publish_and_pump(&sdk, &ingress, "order-1", body).await,
        Settlement::Ack
    );
    assert!(
        sdk.process_once("orders", "worker").await.unwrap().is_none(),
        "redelivery is a duplicate admit"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn factory_builds_a_consumer_per_delivery() {
    let hits = Arc::new(AtomicUsize::new(0));
    let recorded = hits.clone();
    let source = Transport::in_memory();
    let ingress = source.ingress();
    let composition = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .services(|services: &mut ServiceMap| {
            services.insert(Greeter {
                label: "factory".into(),
            })
        })
        .receive_endpoint("orders", |endpoint| {
            endpoint.from(source);
            endpoint.consumer_factory::<OrderPlaced, _, _>(move |services| FactoryHandler {
                label: services.get::<Greeter>().expect("greeter").label.clone(),
                hits: recorded.clone(),
            });
        })
        .build()
        .await
        .expect("build");
    let sdk = RuntimeSdk::new(composition);
    assert_eq!(
        publish_and_pump(&sdk, &ingress, "order-9", br#"{"order_id":"o-9"}"#).await,
        Settlement::Ack
    );
    sdk.process_once("orders", "worker")
        .await
        .unwrap()
        .expect("factory job");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn duplicate_consumer_registration_is_an_error() {
    let err = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .receive_endpoint("orders", |endpoint| {
            endpoint.consumer(OrderHandler {
                hits: Arc::new(AtomicUsize::new(0)),
                seen: Arc::new(Mutex::new(String::new())),
            });
            endpoint.consumer(OrderHandler {
                hits: Arc::new(AtomicUsize::new(0)),
                seen: Arc::new(Mutex::new(String::new())),
            });
        })
        .build()
        .await;
    assert!(err.is_err());

    let sdk = RuntimeSdk::in_memory().await.unwrap();
    sdk.register_consumer(OrderHandler {
        hits: Arc::new(AtomicUsize::new(0)),
        seen: Arc::new(Mutex::new(String::new())),
    })
    .unwrap();
    assert!(
        sdk.register_consumer(OrderHandler {
            hits: Arc::new(AtomicUsize::new(0)),
            seen: Arc::new(Mutex::new(String::new())),
        })
        .is_err()
    );
}

struct Billing;
struct AuditLog;

#[derive(serde::Serialize, serde::Deserialize)]
struct Tick;

impl StasisJob for Tick {
    const NAME: &'static str = "tick";
    const VERSION: u32 = 1;
    type Output = ();
}

struct TickHandler;

#[async_trait]
impl JobConsumer<Tick> for TickHandler {
    async fn consume(&self, _job: Tick, _ctx: JobContext) -> JobResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn build_lists_every_missing_service() {
    let err = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .with_service(Greeter {
            label: "hi".into(),
        })
        .receive_endpoint("billing", |endpoint| {
            endpoint.consumer(OrderHandler {
                hits: Arc::new(AtomicUsize::new(0)),
                seen: Arc::new(Mutex::new(String::new())),
            });
            endpoint.requires::<Billing>();
        })
        .consumer(TickHandler)
        .requires::<AuditLog>()
        .from(Transport::in_memory())
        .build()
        .await;
    let Err(err) = err else {
        panic!("missing services should fail build");
    };
    let message = err.to_string();
    assert!(message.contains("missing required services"), "{message}");
    assert!(message.contains("Billing"), "{message}");
    assert!(message.contains("AuditLog"), "{message}");
    assert!(!message.contains("Greeter"), "{message}");
}
