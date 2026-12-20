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
///
/// Distinguishes three identity layers:
/// - `execution_scope`: the parent execution or orchestration run (e.g. a durable job
///   incarnation or one tool-loop run).
/// - `invocation_id`: a specific logical tool invocation within that scope.
/// - `attempt`: an individual attempt number to execute that logical invocation (omitted
///   from idempotency keys so retries of the same logical invocation map to the same durable job).
#[derive(Clone, Debug, Default)]
pub struct ToolContext {
    /// Explicit logical identity for this tool invocation within `execution_scope`.
    pub invocation_id: String,
    /// Optional execution scope (parent job incarnation or orchestration run) that
    /// isolates invocations across independent executions or processes.
    pub execution_scope: Option<String>,
    /// Optional 1-based attempt number for this invocation (informational; excluded
    /// from logical idempotency key derivation).
    pub attempt: Option<u32>,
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
            execution_scope: None,
            attempt: None,
            job_id: None,
            correlation_id: None,
            causation_id: None,
            trace_id: None,
            deadline: None,
            cancellation: None,
        }
    }

    /// Derives a tool invocation context from an active durable [`JobContext`],
    /// propagating job identity, per-incarnation execution scope, attempt number,
    /// correlation, causation, trace ID, deadline, and cooperative cancellation.
    pub fn from_job_context(invocation_id: impl Into<String>, ctx: &JobContext) -> Self {
        Self {
            invocation_id: invocation_id.into(),
            execution_scope: Some(ctx.execution_scope()),
            attempt: Some(ctx.attempt),
            job_id: Some(ctx.job_id.clone()),
            correlation_id: Some(ctx.correlation_id.clone()),
            causation_id: ctx.causation_id.clone(),
            trace_id: Some(ctx.trace_id().to_string()),
            deadline: ctx.deadline,
            cancellation: Some(ctx.cancellation.clone()),
        }
    }

    pub fn with_execution_scope(mut self, execution_scope: impl Into<String>) -> Self {
        self.execution_scope = Some(execution_scope.into());
        self
    }

    pub fn with_attempt(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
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

    /// Derives an unambiguous, fixed-length idempotency key for a tool invocation
    /// using length-prefixed SHA-256 framing over `(tool_name, scope, invocation_id)`.
    ///
    /// - Returns `None` when `invocation_id` is empty (unkeyed direct invocation; each
    ///   call submits a fresh durable job).
    /// - Excludes `attempt`, `trace_id`, `correlation_id`, `causation_id`, and `deadline`
    ///   so retries of the same logical invocation resolve to the same durable job.
    /// - Isolates identical `invocation_id` values across distinct `execution_scope`
    ///   (or `job_id`) values.
    pub fn idempotency_key_for_tool(&self, tool_name: &str) -> Option<String> {
        use sha2::{Digest, Sha256};

        if self.invocation_id.is_empty() {
            return None;
        }
        let (scope_kind, scope_value) = if let Some(scope) = self
            .execution_scope
            .as_deref()
            .filter(|scope| !scope.is_empty())
        {
            ("scope", scope)
        } else if let Some(job_id) = self.job_id.as_deref().filter(|id| !id.is_empty()) {
            ("job", job_id)
        } else {
            ("direct", "")
        };

        let mut hasher = Sha256::new();
        for field in [
            "stasis.tool.invocation.v1",
            tool_name,
            scope_kind,
            scope_value,
            &self.invocation_id,
        ] {
            let len = u64::try_from(field.len()).unwrap_or(u64::MAX);
            hasher.update(len.to_be_bytes());
            hasher.update(field.as_bytes());
        }
        Some(format!("tool-inv-v1-{}", hex::encode(hasher.finalize())))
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
