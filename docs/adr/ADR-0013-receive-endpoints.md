# ADR-0013 Receive Endpoints and a Durable Inbox

## Document Metadata

- Document Type: Architecture Standard
- Audience: Engineer, Architect
- Stability: Evolving
- Last Verified: 2026-12-13
- Verified Against:
  - src/application/runtime/inbound_trigger.rs
  - src/application/runtime/receive.rs
  - src/application/runtime/ingress.rs
  - src/ports/outbound/runtime/inbox.rs
  - src/ports/outbound/runtime/job_store.rs
  - docs/adr/ADR-0012-inbound-job-triggers.md

## Status

Accepted. [ADR-0014](ADR-0014-http-receive-and-poison.md) supersedes the HTTP listener non-goal.

## Date

2026-12-13

## Context

ADR-0012 gave every external source one inbound document and one idempotency key, and left the listener outside the kernel. Two gaps showed up as soon as a host tried to look like MassTransit.

The receipt insert and the job insert were separate commits. A crash between them left a receipt whose job id was never inserted. The next delivery was reported as a duplicate, and the message was lost. The Surreal receipt path also looked up the key and then inserted it, which races.

Callers also registered consumers after `build`, and a second registration of the same job type silently replaced the first. `JobContext` had stores and a clock, and no place for the application's own services. There was no in-memory source to test the path, and no RabbitMQ consumer.

## Decision

### 1) Admit is one store transaction

`JobStore::admit_inbound` writes the inbound receipt and the job together.

- SQLite, including the Durable Object executor, does both writes inside one `BEGIN IMMEDIATE`. The receipt primary key is the race gate (`ON CONFLICT DO NOTHING`). The loser reads the winner's job id.
- SurrealDB runs the receipt `CREATE` and the job `CREATE` in one query transaction. The receipt record id is the race gate. A unique conflict rolls that transaction back, and the caller reads the winner.
- The in-memory store holds the job map and the receipt map under one lock order.

A duplicate key returns the original job id and does not insert a second job. If the transaction rolls back, neither row is visible, so a retry can admit. If the commit succeeds and the ack to the caller is lost, the retry finds both rows and returns `Duplicate`.

An old receipt whose job row is missing is repaired by inserting that job id inside the same transaction on SQLite and in memory. Surreal repairs it with a follow-up insert of that same id. There is no Postgres job store in this repository; the two SQL paths are the rusqlite session and the shared `SqlExecutor`.

The canonical inbound document from ADR-0012 is unchanged. `accept_inbound_json` and `accept_inbound_job` now call `admit_inbound`.

### 2) Register consumers when the runtime is built

```text
StasisRuntimeBuilder::new(RuntimeBackend::InMemory)
    .with_service(Greeter { label: "hello".into() })
    .receive_endpoint("orders", |endpoint| {
        endpoint.from(source);
        endpoint.consumer::<OrderPlaced>(Handler);
    })
```

and

```text
builder.consumer::<OrderPlaced>(Handler).from(source)
```

`receive_endpoint` is the core API. `.consumer().from(...)` is sugar for one consumer. The endpoint name is the queue the listener admits onto. It overrides `StasisJob::declaration().queue` for messages that listener admits. In-process `enqueue_job` still uses the declaration.

A second handler for the same job type returns an error, including `RuntimeSdk::register_consumer` after build.

A source admits one message type. Another type is another endpoint. `consumer_factory` builds a consumer for each delivery from the service map.

`Transport::http` and `Transport::kafka` name the later listeners. Building a runtime with either source fails with a reserved-listener error, so a host cannot think those listeners are running.

### 3) Services on the context

`with_service` and `services` fill a type map. `ctx.service::<T>()` returns `Arc<T>`. A missing service fails the job as fatal. The map is `Send + Sync` on every target, including wasm32, because `JobContext` is shared with the handler. Async traits used by stores and by `Inbox` / `ReceiveTransport` stay `?Send` on wasm32.

### 4) Ack only after the commit

`Inbox` is the admit port. `ReceiveTransport` pulls deliveries into an inbox.

The in-memory source settles with `Ack` after a durable admit (including a duplicate) and `Reject` for a poison body. A store error is `Release`: the publisher is told the message was not accepted.

The RabbitMQ source, behind `transport-rabbitmq` and not on wasm32, follows the same settlement:

- prefetch, manual ack
- poison (missing or invalid `message_id`, bad JSON, body over 256 KiB) is `basic.reject` with `requeue = false`
- a store error or a failed ack drops the channel without acking, and the broker redelivers
- the idempotency key is `rabbitmq-v1-` plus the hex sha256 of `namespace`, a NUL byte, and `message_id`
- the endpoint address must not contain userinfo; `credential_ref` names a connection string stored on the builder
- reconnect backoff starts at 250ms and doubles to 8s

`serve_inbox` runs those loops. `pump_inbox` drains the in-memory sources. lapin stays on the 2.x line already used by the publisher.

## Non-Goals

1. No Kafka listener in this change. HTTP receive is specified by ADR-0014.
2. No convention that invents an endpoint name from the message type.
3. No middleware or policy pipeline.
4. No derive macros for consumers.
5. No change to the outbound publishers.

## Consequences

### Positive

1. A crash during admit cannot leave a receipt that hides a missing job, and a concurrent admit cannot insert two jobs for one key.
2. Hosts register a typed consumer and a source in one place, and handlers can take services from the context.
3. RabbitMQ acks only work that is durable. Poison does not spin on the queue.

### Tradeoffs

1. A receive source admits one message type. A queue with several message types needs several endpoints or a later type header.
2. The listener queue replaces the job declaration's queue for admitted messages. `enqueue_job` does not.
3. Kafka still has no listener. Configuring it fails the build on purpose. HTTP receive is ADR-0014.
4. Services are `Send + Sync` even on wasm32.

## Guardrails

1. Duplicate job-type registration is an error.
2. RabbitMQ addresses that embed userinfo are rejected.
3. Credential values are not part of the endpoint spec and are not included in its `Debug`.
4. Settlement tests cover ack, reject, and release without a broker.
