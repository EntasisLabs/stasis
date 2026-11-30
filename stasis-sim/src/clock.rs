use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::{DateTime, Duration, TimeZone, Utc};
use stasis::ports::outbound::runtime::clock::Clock;

/// Simulation clock. It moves only when the script advances it.
pub struct SimClock {
    base: DateTime<Utc>,
    secs: AtomicI64,
}

impl SimClock {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            base: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
            secs: AtomicI64::new(0),
        })
    }

    pub fn advance(&self, secs: i64) {
        self.secs.fetch_add(secs.max(0), Ordering::SeqCst);
    }
}

impl Clock for SimClock {
    fn now(&self) -> DateTime<Utc> {
        self.base + Duration::seconds(self.secs.load(Ordering::SeqCst))
    }
}
