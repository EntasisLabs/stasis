//! Example 2 — Separate producer and worker sharing a typed contract.
//!
//! The producer registers only the portable job contract (`register_job::<T>()`)
//! and discovers contracts without hosting an executable consumer.
//!
//! Run with:
//! `cargo run -p stasis-rs --example producer_and_worker`
//! `cargo run -p stasis-rs --features sqlite --example producer_and_worker`

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use stasis::prelude::*;

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, StasisJob)]
#[stasis_job(
    name = "billing.issue_invoice",
    version = 1,
    output = InvoiceReceipt,
    description = "Issue a customer invoice",
    queue = "billing",
    schema = true
)]
struct IssueInvoice {
    customer_id: String,
    amount_cents: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
struct InvoiceReceipt {
    invoice_number: String,
}

struct BillingWorker;

#[async_trait]
impl JobConsumer<IssueInvoice> for BillingWorker {
    async fn consume(&self, job: IssueInvoice, ctx: JobContext) -> JobResult<InvoiceReceipt> {
        Ok(InvoiceReceipt {
            invoice_number: format!("INV-{}-{}", job.customer_id, ctx.job_id),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // Producer runtime: registers the contract only (no local consumer).
    let producer = StasisRuntime::in_memory().await?;
    producer.register_job::<IssueInvoice>()?;

    let contract = producer
        .jobs()
        .describe("billing.issue_invoice", 1)?
        .expect("contract registered");
    println!(
        "Producer discovered contract: {} v{} (queue={}, has_local_consumer={})",
        contract.name,
        contract.version,
        contract.queue,
        producer
            .jobs()
            .has_local_consumer("billing.issue_invoice", 1)?
    );

    // A producer can enqueue jobs without hosting any local consumer.
    let produced_id = producer
        .enqueue_job(IssueInvoice {
            customer_id: "cust-001".into(),
            amount_cents: 4_900,
        })
        .idempotency_key("invoice-cust-001-dec")
        .send()
        .await?;
    println!("Producer enqueued durable job: {produced_id}");

    // Worker runtime: shares the same durable backend in production (e.g. SQLite file or SurrealDB).
    // Here we demonstrate the worker role registering the consumer and executing an invoice job.
    let worker = StasisRuntime::in_memory().await?;
    worker.register_consumer(BillingWorker)?;
    println!(
        "Worker has_local_consumer: {}",
        worker
            .jobs()
            .has_local_consumer("billing.issue_invoice", 1)?
    );

    let handle = worker
        .enqueue_job(IssueInvoice {
            customer_id: "cust-001".into(),
            amount_cents: 4_900,
        })
        .job_id(produced_id)
        .submit()
        .await?;
    worker.process_once("billing", "billing-worker-1").await?;

    if let JobOutcome::Succeeded(receipt) = handle.result().await? {
        println!("Worker produced receipt: {}", receipt.invoice_number);
    }

    Ok(())
}
