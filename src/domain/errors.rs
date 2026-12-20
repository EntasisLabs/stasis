use std::error::Error;
use std::fmt::{Display, Formatter};

pub type Result<T> = std::result::Result<T, StasisError>;

#[derive(Debug)]
pub enum StasisError {
    InvalidAgentId(String),
    InvalidName(String),
    InvalidSystemPrompt,
    AgentAlreadyExists(String),
    AgentNotFound(String),
    /// Caller supplied a job identity that violates Stasis identity rules.
    InvalidJobId(String),
    /// A job submission conflicted with an already-admitted job or idempotency key.
    JobConflict(String),
    /// A job contract registration conflicted with an incompatible contract under the same name and version.
    ContractConflict(String),
    /// A typed handle or decoder encountered a job with a different contract name or version.
    ContractMismatch(String),
    /// A tool with the same name is already registered.
    DuplicateTool(String),
    /// A tool invocation was cancelled cooperatively or exceeded its deadline.
    ToolCancelled(String),
    PortFailure(String),
    /// Bounded stream consumer closed (or dropped) before all deltas were delivered.
    StreamClosed,
}

impl StasisError {
    pub fn is_conflict(&self) -> bool {
        matches!(
            self,
            Self::JobConflict(_) | Self::ContractConflict(_) | Self::DuplicateTool(_)
        )
    }

    pub fn is_invalid_job_id(&self) -> bool {
        matches!(self, Self::InvalidJobId(_))
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::ToolCancelled(_))
    }
}

impl Display for StasisError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidAgentId(id) => write!(f, "invalid agent id: {id}"),
            Self::InvalidName(name) => write!(f, "invalid agent name: {name}"),
            Self::InvalidSystemPrompt => write!(f, "system prompt must not be empty"),
            Self::AgentAlreadyExists(id) => write!(f, "agent already exists: {id}"),
            Self::AgentNotFound(id) => write!(f, "agent not found: {id}"),
            Self::InvalidJobId(reason) => write!(f, "invalid job id: {reason}"),
            Self::JobConflict(reason) => write!(f, "job conflict: {reason}"),
            Self::ContractConflict(reason) => write!(f, "job contract conflict: {reason}"),
            Self::ContractMismatch(reason) => write!(f, "job contract mismatch: {reason}"),
            Self::DuplicateTool(name) => write!(f, "tool already registered: {name}"),
            Self::ToolCancelled(reason) => write!(f, "tool invocation cancelled: {reason}"),
            Self::PortFailure(message) => write!(f, "port failure: {message}"),
            Self::StreamClosed => write!(f, "provider stream closed before delivery completed"),
        }
    }
}

impl Error for StasisError {}
