//! Opt-in broker test. `cargo test --features transport-rabbitmq -- --ignored rabbitmq_source_acks_after_durable_admit`
//!
//! Requires RabbitMQ at `amqp://guest:guest@127.0.0.1:5672/%2f`.

#![cfg(all(not(target_arch = "wasm32"), feature = "transport-rabbitmq"))]

use std::time::Duration;

use lapin::options::{BasicPublishOptions, QueueDeclareOptions};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Connection, ConnectionProperties};
use stasis::application::runtime::job_context::{JobContext, JobResult};
use stasis::application::runtime::typed_job::JobConsumer;
use stasis::domain::runtime::typed_contract::StasisJob;
use stasis::prelude::*;
use tokio::sync::watch;

#[derive(serde::Serialize, serde::Deserialize)]
struct OrderPlaced {
    order_id: String,
}

impl StasisJob for OrderPlaced {
    const NAME: &'static str = "rabbit.order";
    const VERSION: u32 = 1;
    type Output = ();
}

struct Handler;

#[async_trait]
impl JobConsumer<OrderPlaced> for Handler {
    async fn consume(&self, _job: OrderPlaced, _ctx: JobContext) -> JobResult<()> {
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires RabbitMQ at 127.0.0.1:5672"]
async fn rabbitmq_source_acks_after_durable_admit() {
    let queue = format!("stasis-receive-{}", std::process::id());
    let connection = Connection::connect(
        "amqp://guest:guest@127.0.0.1:5672/%2f",
        ConnectionProperties::default(),
    )
    .await
    .expect("broker");
    let channel = connection.create_channel().await.unwrap();
    channel
        .queue_declare(
            &queue,
            QueueDeclareOptions {
                auto_delete: true,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();

    let composition = StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
        .credential("guest", "amqp://guest:guest@127.0.0.1:5672/%2f")
        .consumer::<OrderPlaced>(Handler)
        .from(
            Transport::rabbitmq("amqp://127.0.0.1:5672/%2f")
                .queue(queue.clone())
                .credential_ref("guest")
                .namespace("orders")
                .prefetch(4),
        )
        .build()
        .await
        .unwrap();
    let sdk = RuntimeSdk::new(composition);
    let (stop_tx, stop_rx) = watch::channel(false);
    let listener = sdk.clone();
    let serve = tokio::spawn(async move { listener.serve_inbox(stop_rx).await });

    let body = br#"{"order_id":"o-1"}"#;
    channel
        .basic_publish(
            "",
            &queue,
            BasicPublishOptions::default(),
            body,
            BasicProperties::default().with_message_id("m-1".into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();

    let mut admitted = None;
    for _ in 0..50 {
        if let Some(id) = sdk.process_once(&queue, "worker").await.unwrap() {
            admitted = Some(id);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let id = admitted.expect("rabbit delivery was admitted");
    assert_eq!(
        sdk.get_job(&id).await.unwrap().unwrap().idempotency_key.len(),
        "rabbitmq-v1-".len() + 64
    );

    channel
        .basic_publish(
            "",
            &queue,
            BasicPublishOptions::default(),
            body,
            BasicProperties::default().with_message_id("m-1".into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        sdk.process_once(&queue, "worker").await.unwrap().is_none(),
        "redelivery of message_id m-1 is a duplicate"
    );

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), serve).await;
    let _ = connection.close(200, "done").await;
}
