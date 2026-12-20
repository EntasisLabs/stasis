//! Execution context for tool invocations (Workstream D).
//!
//! [`ToolContext`] carries tracing, correlation, parent job identity, optional
//! cooperative cancellation, and optional deadline metadata. It is usable both
//! inside durable job execution and in standalone applications without a durable
//! runtime or agent session.
//!
//! # Security boundary
//!
//! `ToolContext` is execution metadata, **not** execution authority. Authentication,
//! authorization, admission policy, and approval decisions remain the responsibility
//! of the consuming application or its middleware.
//!
//! Cancellation is cooperative: a cancelled tool should stop before performing new
//! side effects, but cancellation cannot undo external side effects that have
//! already occurred.

use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::watch;

use crate::application::runtime::job_context::JobContext;
use crate::domain::errors::{Result, StasisError};
use crate::domain::runtime::job::JobId;

/// Handle used by callers to signal cooperative cancellation to one or more
/// [`ToolContext`] instances.
#[derive(Clone, Debug)]
pub struct ToolCancellationHandle {
    tx: watch::Sender<bool>,
}

impl ToolCancellationHandle {
    /// Signals cooperative cancellation to all receivers attached to this handle.
    pub fn cancel(&self) {
        let _ = self.tx.send(true);
    }

    /// Returns true if cancellation has already been signaled.
    pub fn is_cancelled(&self) -> bool {
        *self.tx.borrow()
    }

    /// Creates another receiver subscribed to this cancellation signal.
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.tx.subscribe()
    }
}

/// Factory for standalone cooperative cancellation channels usable outside durable jobs.
pub struct ToolCancellation;

impl ToolCancellation {
    /// Creates a `(handle, receiver)` pair for cooperative tool cancellation.
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> (ToolCancellationHandle, watch::Receiver<bool>) {
        let (tx, rx) = watch::channel(false);
        (ToolCancellationHandle { tx }, rx)
    }
}

/// Execution context passed to [`crate::application::orchestration::tool_registry::StasisTool::invoke_with_context`].
#[derive(Clone, Debug, Default)]
pub struct ToolContext {
    /// Explicit identity for this tool invocation.
    pub invocation_id: String,
    /// Optional durable parent job ID when invoked inside a Stasis job.
    pub job_id: Option<JobId>,
    /// Optional correlation ID tying related operations together.
    pub correlation_id: Option<String>,
    /// Optional causation ID identifying the operation that triggered this invocation.
    pub causation_id: Option<String>,
    /// Optional distributed trace ID.
    pub trace_id: Option<String>,
    /// Optional absolute execution deadline.
    pub deadline: Option<DateTime<Utc>>,
    cancellation: Option<watch::Receiver<bool>>,
}

impl ToolContext {
    /// Creates a new tool invocation context with the given invocation identifier.
    pub fn new(invocation_id: impl Into<String>) -> Self {
        Self {
            invocation_id: invocation_id.into(),
            job_id: None,
            correlation_id: None,
            causation_id: None,
            trace_id: None,
            deadline: None,
            cancellation: None,
        }
    }

    /// Derives a tool invocation context from an active durable [`JobContext`],
    /// propagating job identity, correlation, causation, trace ID, deadline, and
    /// cooperative cancellation.
    pub fn from_job_context(invocation_id: impl Into<String>, ctx: &JobContext) -> Self {
        Self {
            invocation_id: invocation_id.into(),
            job_id: Some(ctx.job_id.clone()),
            correlation_id: Some(ctx.correlation_id.clone()),
            causation_id: ctx.causation_id.clone(),
            trace_id: Some(ctx.trace_id().to_string()),
            deadline: ctx.deadline,
            cancellation: Some(ctx.cancellation.clone()),
        }
    }

    pub fn with_job_id(mut self, job_id: impl Into<JobId>) -> Self {
        self.job_id = Some(job_id.into());
        self
    }

    pub fn with_correlation_id(mut self, correlation_id: impl Into<String>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    pub fn with_causation_id(mut self, causation_id: impl Into<String>) -> Self {
        self.causation_id = Some(causation_id.into());
        self
    }

    pub fn with_trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    pub fn with_deadline(mut self, deadline: DateTime<Utc>) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub fn with_cancellation(mut self, cancellation: watch::Receiver<bool>) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    /// Returns the underlying cancellation receiver if one is attached.
    pub fn cancellation_receiver(&self) -> Option<watch::Receiver<bool>> {
        self.cancellation.clone()
    }

    /// Returns true if cooperative cancellation has been signaled.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.as_ref().is_some_and(|rx| *rx.borrow())
    }

    /// Resolves once cooperative cancellation is signaled.
    ///
    /// If no cancellation channel is attached, this future remains pending forever
    /// so it can safely be used in `tokio::select!`.
    pub async fn cancelled(&self) {
        let Some(mut rx) = self.cancellation.clone() else {
            std::future::pending::<()>().await;
            return;
        };
        if *rx.borrow() {
            return;
        }
        while rx.changed().await.is_ok() {
            if *rx.borrow() {
                return;
            }
        }
    }

    /// Returns `Err(StasisError::ToolCancelled)` if cancellation has been signaled.
    pub fn check_cancelled(&self) -> Result<()> {
        if self.is_cancelled() {
            return Err(StasisError::ToolCancelled(format!(
                "invocation '{}' cancelled",
                self.invocation_id
            )));
        }
        Ok(())
    }

    /// Returns true if `deadline` is set and `now >= deadline`.
    pub fn is_expired(&self, now: DateTime<Utc>) -> bool {
        self.deadline.is_some_and(|deadline| now >= deadline)
    }

    /// Returns remaining duration until `deadline`, or `Some(Duration::ZERO)` if already expired.
    /// Returns `None` when no deadline is set.
    pub fn remaining_time(&self, now: DateTime<Utc>) -> Option<Duration> {
        let deadline = self.deadline?;
        let diff = deadline - now;
        Some(diff.to_std().unwrap_or(Duration::ZERO))
    }

    /// Returns `Err(StasisError::ToolCancelled)` if `deadline` has passed at `now`.
    pub fn check_deadline(&self, now: DateTime<Utc>) -> Result<()> {
        if self.is_expired(now) {
            return Err(StasisError::ToolCancelled(format!(
                "invocation '{}' exceeded deadline",
                self.invocation_id
            )));
        }
        Ok(())
    }
}
