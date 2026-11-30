//! Vendor-neutral agent platform domain types (ADR-0007).

pub mod envelope;
pub mod mcp;
pub mod turn_wait;

pub use envelope::{
    AGENT_ENVELOPE_SCHEMA_VERSION_V1, AgentEnvelope, AgentEnvelopeKind, EncodedAgentMessage,
};
pub use mcp::{McpInvocationContext, McpToolDescriptor};
pub use turn_wait::{TurnWaitRecord, TurnWaitStatus};
