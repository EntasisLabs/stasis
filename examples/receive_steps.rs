//! Admit an order on an in-memory receive endpoint and charge it once in a step.
//!
//! ```text
//! cargo run -p stasis-rs --example receive_steps
//! ```

use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Debug, Serialize, Deserialize)]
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
        let order_id = job.order_id.clone();
        ctx.step("charge", move |step| async move {
            Ok(format!(
                "{prefix} order={order_id} cents={cents} key={}",
                step.key()
            ))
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

    let pending = tokio::spawn({
        let ingress = ingress.clone();
        async move { ingress.publish("order-1", body).await }
    });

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
    let settlement =
        settlement.ok_or_else(|| StasisError::PortFailure("delivery was not pumped".into()))?;
    assert_eq!(settlement, Settlement::Ack);

    let job_id = stasis
        .process_once("orders", "worker")
        .await?
        .ok_or_else(|| StasisError::PortFailure("admitted job was not leased".into()))?;
    let job = stasis
        .get_job(&job_id)
        .await?
        .ok_or_else(|| StasisError::PortFailure("job row missing".into()))?;
    assert_eq!(job.state, JobState::Succeeded);

    let again = tokio::spawn(async move {
        ingress
            .publish("order-1", br#"{"order_id":"o-1","cents":1}"#.to_vec())
            .await
    });
    let mut duplicate = None;
    for _ in 0..200 {
        if stasis.pump_inbox().await? > 0 {
            duplicate = Some(
                again
                    .await
                    .map_err(|err| StasisError::PortFailure(err.to_string()))??,
            );
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert_eq!(duplicate, Some(Settlement::Ack));
    assert!(
        stasis.process_once("orders", "worker").await?.is_none(),
        "the same idempotency key does not insert a second job"
    );

    println!("charged {job_id}");
    Ok(())
}
