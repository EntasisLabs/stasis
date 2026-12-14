# ADR-0014 HTTP Receive, Poison Records, and Service Checks

## Document Metadata

- Document Type: Architecture Standard
- Audience: Engineer, Architect
- Stability: Evolving
- Last Verified: 2026-12-14
- Verified Against:
  - src/infrastructure/runtime/http_receive.rs
  - src/application/runtime/receive.rs
  - src/domain/runtime/poison.rs
  - src/ports/outbound/runtime/poison_store.rs
  - src/infrastructure/sqlite/schema.rs
  - src/sdk/runtime_sdk.rs
  - docs/adr/ADR-0013-receive-endpoints.md

## Status

Accepted

## Date

2026-12-14

## Context

ADR-0013 admitted a message and a job in one commit and ran in-memory and RabbitMQ listeners. `Transport::http` was a reserved name. A poison delivery was rejected at the source (`basic.reject` with `requeue = false`, or an HTTP 4xx) and then existed only in the broker or the client's logs.

`ctx.service::<T>()` failed the job as fatal the first time a handler ran. A missing service was not visible at `build`.

## Decision

### 1) Mount the HTTP receiver; bind it only when asked

The core is an axum router from `RuntimeSdk::http_router`. A host that already has a server mounts that router. `HttpBind::listen` is optional. `serve_inbox` binds those listeners, including port `0`, and shuts them down when the stop watch fires.

One router implementation answers both cases. Mounting stays usable when Stasis is not the process's HTTP server. The feature is `transport-http` and it is not compiled for wasm32.

A request is `202 Accepted` with `{"job_id": ...}` only after `admit_inbound` commits. The `Idempotency-Key` header is required and is the inbox key. A duplicate key returns that same response and the same job id. A bad body, a body over 256 KiB, or a missing or invalid key is 4xx and is not admitted. A store error, a missing credential, or the in-flight cap is `503` with `Retry-After` and is not admitted. An optional rate limit is `429` with `Retry-After` and is not poison.

Optional authentication reads an API key from `credential_ref`. The endpoint stores the name. A wrong key is `401`. The presented key is not written into the poison record.

### 2) Poison is a durable Stasis row

When a source rejects a message as poison, it also inserts a poison record: source, endpoint, reason, idempotency key or message id when there is one, sha256 of the body, a preview of at most 256 bytes, and the clock time. RabbitMQ does this before `basic.reject` with `requeue = false`. HTTP does this for 4xx. A store or capacity failure does not.

The store keeps the newest 1000 rows. `RuntimeSdk::list_poison_records` reads them. The dashboard serves the same list at `GET /inspect/poison`. A failure to write the row does not turn the rejection into a redelivery.

### 3) `build` names every missing service

`EndpointBuilder::requires::<T>()` and `ConsumerAttach::requires::<T>()` record a service the endpoint needs. `build` fails before the runtime starts when any of those types are absent, and the error lists every missing type. `ctx.service::<T>()` still fails the job as fatal when a handler asks for a service that was not declared and was not registered.

## Non-Goals

1. No Kafka listener.
2. No convention that invents an endpoint name from the message type.
3. No middleware or policy pipeline.
4. No derive macros for consumers.
5. No change to the endpoint queue overriding `declaration().queue` for listener-admitted messages.

## Consequences

### Positive

1. A webhook is durable before the caller is told it was accepted, and a retry of the same key does not insert a second job.
2. Poison is visible from the SDK and the dashboard without opening the broker.
3. A missing service fails configuration, with every missing type in one error.

### Tradeoffs

1. The HTTP idempotency key is the header value. The RabbitMQ key stays `rabbitmq-v1-` plus a hash of namespace and message id.
2. Credential names share one map. An HTTP name holds the API key. A RabbitMQ name holds the connection string.
3. `401`, `400`, and `413` are poison. `429` and `503` are not.
4. The dashboard poison page is a plain HTML table, not a full dashboard view.
5. Services stay `Send + Sync` on wasm32.

## Guardrails

1. `202` is returned only after the inbox commit.
2. Credential values stay off the endpoint spec and out of `Debug`.
3. Poison previews are capped at 256 bytes and the table at 1000 rows.
4. wasm32 builds do not include the HTTP listener.
