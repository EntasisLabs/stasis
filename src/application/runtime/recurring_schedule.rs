//! Typed recurring registration. Callers pass a [`StasisJob`] payload and a cron
//! expression. Lease columns stay inside the store.
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::Arc;

use crate::application::runtime::typed_job::encode_typed_payload;
use crate::domain::errors::Result;
use crate::domain::runtime::recurring::RecurringDefinition;
use crate::domain::runtime::typed_contract::StasisJob;
use crate::ports::outbound::runtime::clock::Clock;
use crate::ports::outbound::runtime::recurring_store::RecurringStore;

/// Builder returned by [`crate::sdk::runtime_sdk::RuntimeSdk::recurring`].
///
/// `.await` upserts the schedule. A second call with the same id replaces the
/// cron, payload, queue, and timezone, recomputes `next_run_at`, and keeps
/// `last_run_at`.
pub struct RecurringSchedule {
    id: String,
    cron_expr: String,
    queue: String,
    job_type: String,
    payload_template_ref: Result<String>,
    timezone: String,
    jitter_seconds: i64,
    enabled: bool,
    max_attempts: u32,
    clock: Arc<dyn Clock>,
    store: Arc<dyn RecurringStore>,
}

impl RecurringSchedule {
    pub fn new<T: StasisJob>(
        id: impl Into<String>,
        cron_expr: impl Into<String>,
        payload: &T,
        clock: Arc<dyn Clock>,
        store: Arc<dyn RecurringStore>,
    ) -> Self {
        let declared = T::declaration();
        Self {
            id: id.into(),
            cron_expr: cron_expr.into(),
            queue: declared.queue,
            job_type: T::NAME.to_string(),
            payload_template_ref: encode_typed_payload(payload),
            timezone: "UTC".to_string(),
            jitter_seconds: 0,
            enabled: true,
            max_attempts: declared.retry.max_attempts,
            clock,
            store,
        }
    }

    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = timezone.into();
        self
    }

    pub fn jitter_seconds(mut self, jitter_seconds: i64) -> Self {
        self.jitter_seconds = jitter_seconds;
        self
    }

    pub fn max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub async fn register(self) -> Result<()> {
        let payload_template_ref = self.payload_template_ref?;
        let now = self.clock.now();
        let existing = self
            .store
            .list()
            .await?
            .into_iter()
            .find(|definition| definition.id == self.id);
        let mut definition = RecurringDefinition {
            id: self.id,
            queue: self.queue,
            job_type: self.job_type,
            payload_template_ref,
            cron_expr: self.cron_expr,
            timezone: self.timezone,
            jitter_seconds: self.jitter_seconds,
            enabled: self.enabled,
            max_attempts: self.max_attempts,
            next_run_at: now,
            last_run_at: existing.and_then(|definition| definition.last_run_at),
            lease_owner: None,
            lease_expires_at: None,
        };
        definition.next_run_at = definition.compute_next_run_at(now)?;
        self.store.save(definition).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
type RecurringFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
#[cfg(target_arch = "wasm32")]
type RecurringFuture = Pin<Box<dyn Future<Output = Result<()>>>>;

impl IntoFuture for RecurringSchedule {
    type Output = Result<()>;
    type IntoFuture = RecurringFuture;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.register())
    }
}
