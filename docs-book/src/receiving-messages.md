# Receiving messages

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - src/application/runtime/receive.rs
  - src/application/runtime/stasis_runtime_builder.rs
  - src/domain/runtime/poison.rs
  - docs/adr/ADR-0013-receive-endpoints.md
  - docs/adr/ADR-0014-http-receive-and-poison.md

`receive_endpoint` admits one message type onto a queue. The admit writes the inbound receipt and the job in one store transaction (`JobStore::admit_inbound`). A duplicate idempotency key returns the original job id and does not insert a second job. The endpoint name is the queue for those messages. It overrides `StasisJob::declaration().queue`. `enqueue_job` does not use that override.

A source admits one message type. Another type is another endpoint. `Transport::kafka` is reserved: building a runtime with it fails, so a host cannot think a Kafka listener is running.

## In-memory source

The in-memory source is always compiled. `publish` waits until the inbox settles, so pump it from another task. `Ack` means the job row committed, including a duplicate. `Reject` is poison. `Release` is a store error: nothing was admitted.

```rust
use std::sync::Arc;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct OrderPaid {
    order_id: String,
    cents: u64,
}

impl StasisJob for OrderPaid {
    const NAME: &'static str = "order_paid";
    const VERSION: u32 = 1;
    type Output = String;
}

struct Ledger {
    prefix: String,
}

struct OrderPaidHandler;

#[stasis::async_trait]
impl JobConsumer<OrderPaid> for OrderPaidHandler {
    async fn consume(&self, job: OrderPaid, ctx: JobContext) -> JobResult<String> {
        let ledger = ctx.service::<Ledger>()?;
        let prefix = ledger.prefix.clone();
        let cents = job.cents;
        ctx.step("charge", move |step| async move {
            Ok(format!("{prefix} {} cents={}", step.key(), cents))
        })
        .await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let source = Transport::in_memory().queue("orders");
    let ingress = source.ingress();
    let stasis = RuntimeSdk::from_builder(
        StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .with_service(Ledger {
                prefix: "paid".into(),
            })
            .receive_endpoint("orders", |endpoint| {
                endpoint.requires::<Ledger>();
                endpoint.from(source);
                endpoint.consumer(OrderPaidHandler);
            }),
    )
    .await?;

    let body = serde_json::to_vec(&OrderPaid {
        order_id: "o-1".into(),
        cents: 4200,
    })
    .map_err(|err| StasisError::PortFailure(err.to_string()))?;
    let pending = tokio::spawn(async move { ingress.publish("order-1", body).await });
    let mut settlement = None;
    for _ in 0..200 {
        if stasis.pump_inbox().await? > 0 {
            settlement = Some(
                pending
                    .await
                    .map_err(|err| StasisError::PortFailure(err.to_string()))??,
            );
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert_eq!(settlement, Some(Settlement::Ack));
    assert!(stasis.process_once("orders", "worker").await?.is_some());
    Ok(())
}
```

`requires::<Ledger>()` records a service `build` must already have. `build` fails before the runtime starts when any required type is missing, and the error lists every missing type. `ctx.service::<T>()` still fails the job as fatal if a handler asks for a service that was not declared and was not registered.

`consumer().from(source)` is sugar for one consumer. The queue then comes from `StasisJob::declaration` unless the bind sets one, as `Transport::in_memory().queue("orders")` does here.

`serve_inbox` runs the listener loops until a stop watch fires. `pump_inbox` drains in-memory sources. The runnable example is [`examples/receive_steps.rs`](../../examples/receive_steps.rs).

## HTTP

HTTP receive needs the `transport-http` feature and is not compiled for wasm32. Mount `RuntimeSdk::http_router` on a server you already have, or call `HttpBind::listen` so `serve_inbox` binds it.

```rust,no_run
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Serialize, Deserialize)]
struct OrderPaid {
    order_id: String,
}

impl StasisJob for OrderPaid {
    const NAME: &'static str = "order_paid";
    const VERSION: u32 = 1;
    type Output = ();
}

struct Handler;

#[stasis::async_trait]
impl JobConsumer<OrderPaid> for Handler {
    async fn consume(&self, _job: OrderPaid, _ctx: JobContext) -> JobResult<()> {
        Ok(())
    }
}

async fn wire() -> Result<()> {
    let _stasis = RuntimeSdk::from_builder(
        StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
            .credential("orders-key", "secret")
            .receive_endpoint("orders", |endpoint| {
                endpoint.from(
                    Transport::http("/orders")
                        .credential_ref("orders-key")
                        .listen("127.0.0.1:8080"),
                );
                endpoint.consumer(Handler);
            }),
    )
    .await?;
    Ok(())
}
```

A request is `202` with `{"job_id": ...}` only after `admit_inbound` commits. The `Idempotency-Key` header is required and is the inbox key. A duplicate returns the same job id. A bad body, a body over 256 KiB, or a missing or invalid key is 4xx and is poison. A store error or the in-flight cap is `503` with `Retry-After` and is not poison. An optional rate limit is `429` and is not poison. A wrong API key is `401`. The presented key is not written into the poison record.

Without `transport-http`, `build` fails when an HTTP source is configured. The snippet above compiles on the default features and is not run here, because `build` reserves the listener for that feature.

## RabbitMQ

RabbitMQ receive needs `transport-rabbitmq` and a native target. The address must not contain userinfo. `credential_ref` names a connection string stored with `credential` on the builder. Poison (missing or invalid `message_id`, bad JSON, body over 256 KiB) is `basic.reject` with `requeue = false`. A store error drops the channel without acking. The idempotency key is `rabbitmq-v1-` plus the hex sha256 of the namespace, a NUL byte, and `message_id`.

```rust,no_run
use stasis::prelude::*;

fn main() {
    let _bind = Transport::rabbitmq("amqp://127.0.0.1:5672/%2f")
        .queue("orders")
        .credential_ref("amqp")
        .namespace("prod")
        .prefetch(16);
}
```

## Poison records

When a source rejects a message as poison, it also inserts a poison record: source, endpoint, reason, idempotency key or message id when there is one, sha256 of the body, a preview of at most 256 bytes, and the clock time. The store keeps the newest 1000 rows. `RuntimeSdk::list_poison_records` reads them. The dashboard serves the same list at `GET /inspect/poison`. A failure to write the row does not turn the rejection into a redelivery. A store or capacity failure is not poison.

`401`, `400`, and `413` are poison. `429` and `503` are not.
