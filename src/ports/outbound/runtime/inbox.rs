//! Inbound admission and the listener that feeds it.
//!
//! A [`ReceiveTransport`] delivers one message at a time. An [`Inbox`] commits
//! that message as a durable job, deduplicated by idempotency key, and only then
//! does the transport acknowledge the source.

use crate::domain::errors::Result;
use crate::domain::runtime::inbound_trigger::{InboundAccept, InboundProtocol};
use crate::ports::outbound::runtime::store_bounds::StoreBound;

crate::async_store! {
pub trait Inbox: StoreBound {
    async fn admit_json(&self, protocol: InboundProtocol, body: &[u8]) -> Result<InboundAccept>;
}

pub trait ReceiveTransport: StoreBound {
    /// Pull waiting deliveries into `inbox`. Returns how many were settled.
    async fn pump(&mut self, inbox: &dyn Inbox) -> Result<usize>;
}
}
