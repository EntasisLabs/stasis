//! Injectable monotonic time for behavioral delays.
//!
//! Metrics durations may still call [`std::time::Instant::now`] directly.
//! Health-cache expiry and retry backoff must go through [`MonoTime`] so a
//! simulation can own them.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use super::portable_time::Instant;

pub trait MonoTime: Send + Sync {
    fn now(&self) -> Instant;
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

#[derive(Clone, Copy, Default)]
pub struct TokioMonoTime;

impl MonoTime for TokioMonoTime {
    fn now(&self) -> Instant {
        #[allow(clippy::disallowed_methods)]
        Instant::now()
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            tokio::time::sleep(duration).await;
        })
    }
}

pub fn tokio_mono() -> Arc<dyn MonoTime> {
    Arc::new(TokioMonoTime)
}
