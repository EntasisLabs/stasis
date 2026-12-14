//! RabbitMQ receive source.
//!
//! Manual ack runs only after the inbox commits the job. Poison deliveries are
//! rejected with `requeue = false`. Storage and capacity failures drop the
//! channel without an ack so the broker redelivers. The loop reconnects with
//! backoff from 250ms to 8s.

use std::time::Duration;

use futures_util::StreamExt;
use lapin::options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions, BasicRejectOptions};
use lapin::types::FieldTable;
use lapin::{Connection, ConnectionProperties};
use tokio::sync::watch;
use tokio::time::timeout;

use crate::application::runtime::ingress::{self, AdmitError, rabbitmq_idempotency_key};
use crate::application::runtime::receive::RabbitSpec;
use crate::application::runtime::runtime_factory::RuntimeComposition;
use crate::application::runtime::store_runtime::StoreRuntime;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::inbound_trigger::InboundProtocol;
use crate::ports::outbound::runtime::durable_wait_store::DurableWaitStore;
use crate::ports::outbound::runtime::inbound_trigger_store::InboundTriggerStore;
use crate::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use crate::ports::outbound::runtime::job_continuation_store::JobContinuationStore;
use crate::ports::outbound::runtime::job_store::JobStore;
use crate::ports::outbound::runtime::outbox_store::OutboxStore;
use crate::ports::outbound::runtime::recurring_store::RecurringStore;
use crate::ports::outbound::runtime::resource_lease_store::ResourceLeaseStore;

const SETUP_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn serve(runtime: &RuntimeComposition, stop: watch::Receiver<bool>) -> Result<()> {
    match runtime {
        RuntimeComposition::InMemory(runtime) => supervise(runtime, stop).await,
        #[cfg(feature = "sqlite")]
        RuntimeComposition::Sqlite(runtime) => supervise(runtime, stop).await,
        #[cfg(feature = "surreal")]
        RuntimeComposition::Surreal(runtime) => supervise(runtime, stop).await,
    }
}

async fn supervise<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    stop: watch::Receiver<bool>,
) -> Result<()>
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    let specs = runtime.inbox_sources().rabbit_specs().await;
    if specs.is_empty() {
        return Ok(());
    }
    let credentials = runtime.inbox_sources().credentials().await;
    let mut tasks = tokio::task::JoinSet::new();
    for spec in specs {
        let connection = resolve_connection(&credentials, &spec)?;
        let runtime = runtime.clone();
        let stop = stop.clone();
        tasks.spawn(async move { run_consumer(runtime, spec, connection, stop).await });
    }
    while let Some(joined) = tasks.join_next().await {
        joined.map_err(|err| StasisError::PortFailure(format!("rabbitmq receive task: {err}")))??;
    }
    Ok(())
}

fn resolve_connection(
    credentials: &crate::application::runtime::receive::CredentialStore,
    spec: &RabbitSpec,
) -> Result<String> {
    match &spec.credential_ref {
        Some(name) => credentials.resolve(name).map(str::to_string).ok_or_else(|| {
            StasisError::PortFailure(format!(
                "rabbitmq credential '{name}' is not registered on the runtime builder"
            ))
        }),
        None => Ok(spec.address.clone()),
    }
}

async fn run_consumer<J, R, O, A, W, Cn, I, L>(
    runtime: StoreRuntime<J, R, O, A, W, Cn, I, L>,
    spec: RabbitSpec,
    connection: String,
    mut stop: watch::Receiver<bool>,
) -> Result<()>
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    let mut delay = ingress::BACKOFF_START;
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        match session(&runtime, &spec, &connection, &mut stop).await {
            SessionEnd::Stopped => return Ok(()),
            SessionEnd::Reconnect => {
                tokio::select! {
                    changed = stop.changed() => {
                        if changed.is_err() || *stop.borrow() {
                            return Ok(());
                        }
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
                delay = ingress::next_backoff(delay);
            }
        }
    }
}

enum SessionEnd {
    Stopped,
    Reconnect,
}

async fn session<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    spec: &RabbitSpec,
    connection: &str,
    stop: &mut watch::Receiver<bool>,
) -> SessionEnd
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    let connected = timeout(SETUP_TIMEOUT, async {
        let connection = Connection::connect(connection, ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        channel
            .basic_qos(spec.prefetch, BasicQosOptions { global: false })
            .await?;
        let consumer = channel
            .basic_consume(
                spec.queue.as_str(),
                "",
                BasicConsumeOptions {
                    no_ack: false,
                    ..BasicConsumeOptions::default()
                },
                FieldTable::default(),
            )
            .await?;
        Ok::<_, lapin::Error>(consumer)
    })
    .await;
    let mut consumer = match connected {
        Ok(Ok(consumer)) => consumer,
        _ => return SessionEnd::Reconnect,
    };

    loop {
        let delivery = tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    return SessionEnd::Stopped;
                }
                continue;
            }
            delivery = consumer.next() => delivery,
        };
        let Some(delivery) = delivery else {
            return SessionEnd::Reconnect;
        };
        let delivery = match delivery {
            Ok(delivery) => delivery,
            Err(_) => return SessionEnd::Reconnect,
        };
        match settle_one(runtime, spec, delivery).await {
            Settle::Continue => {}
            Settle::Reconnect => return SessionEnd::Reconnect,
        }
    }
}

enum Settle {
    Continue,
    Reconnect,
}

async fn settle_one<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    spec: &RabbitSpec,
    delivery: lapin::message::Delivery,
) -> Settle
where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    let message_id = delivery
        .properties
        .message_id()
        .as_ref()
        .map(|value| value.as_str().to_string());
    let raw = delivery.data.clone();
    let body = match ingress::classify_body(message_id.as_deref(), &raw) {
        Ok(body) => body,
        Err(poison) => {
            note_rabbit_poison(
                runtime,
                &spec.queue,
                ingress::poison_reason(poison),
                None,
                message_id,
                &raw,
            )
            .await;
            return if reject(delivery).await {
                Settle::Continue
            } else {
                Settle::Reconnect
            };
        }
    };
    let key = rabbitmq_idempotency_key(spec.namespace.as_str(), message_id.as_deref().unwrap_or(""));
    let admitted = {
        let envelope = match ingress::typed_envelope(spec.meta.version, &body) {
            Ok(envelope) => envelope,
            Err(poison) => {
                note_rabbit_poison(
                    runtime,
                    &spec.queue,
                    ingress::poison_reason(poison),
                    Some(key),
                    message_id,
                    &body,
                )
                .await;
                return if reject(delivery).await {
                    Settle::Continue
                } else {
                    Settle::Reconnect
                };
            }
        };
        runtime
            .admit_received(
                InboundProtocol::RabbitMq,
                &spec.meta,
                &spec.queue,
                &key,
                &envelope,
            )
            .await
    };
    match ingress::settlement_for_admit(admitted.map_err(AdmitError::Unavailable)) {
        ingress::Settlement::Ack => {
            if delivery.ack(BasicAckOptions { multiple: false }).await.is_ok() {
                Settle::Continue
            } else {
                Settle::Reconnect
            }
        }
        ingress::Settlement::Reject => {
            if reject(delivery).await {
                Settle::Continue
            } else {
                Settle::Reconnect
            }
        }
        ingress::Settlement::Release => Settle::Reconnect,
    }
}

pub(crate) async fn note_rabbit_poison<J, R, O, A, W, Cn, I, L>(
    runtime: &StoreRuntime<J, R, O, A, W, Cn, I, L>,
    queue: &str,
    reason: &str,
    idempotency_key: Option<String>,
    message_id: Option<String>,
    body: &[u8],
) where
    J: JobStore + Clone + 'static,
    R: RecurringStore + Clone + 'static,
    O: OutboxStore + Clone + 'static,
    A: JobAttemptStore + Clone + 'static,
    W: DurableWaitStore + Clone + 'static,
    Cn: JobContinuationStore + Clone + 'static,
    I: InboundTriggerStore + Clone + 'static,
    L: ResourceLeaseStore + Clone + 'static,
{
    let _ = runtime
        .record_poison_rejection(
            "rabbitmq",
            queue,
            reason,
            idempotency_key,
            message_id,
            body,
        )
        .await;
}

async fn reject(delivery: lapin::message::Delivery) -> bool {
    delivery
        .reject(BasicRejectOptions { requeue: false })
        .await
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::note_rabbit_poison;
    use crate::application::runtime::in_memory_runtime::InMemoryRuntime;
    use crate::application::runtime::ingress::{self, Poison};

    #[tokio::test]
    async fn rabbit_reject_path_writes_a_poison_record() {
        let runtime = InMemoryRuntime::new();
        let body = b"not-json";
        let poison = ingress::classify_body(Some("msg-1"), body).unwrap_err();
        assert_eq!(poison, Poison::Json);
        note_rabbit_poison(
            &runtime,
            "orders",
            ingress::poison_reason(poison),
            None,
            Some("msg-1".into()),
            body,
        )
        .await;
        let rows = runtime.list_poison_records(10).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].source, "rabbitmq");
        assert_eq!(rows[0].endpoint, "orders");
        assert_eq!(rows[0].reason, "json");
        assert_eq!(rows[0].message_id.as_deref(), Some("msg-1"));
        assert_eq!(rows[0].body_preview, "not-json");
    }
}
