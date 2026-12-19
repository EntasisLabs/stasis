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
        Self::starting_at(Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap())
    }

    /// Create a clock at an explicit scenario epoch.
    pub fn starting_at(base: DateTime<Utc>) -> Arc<Self> {
        Arc::new(Self {
            base,
            secs: AtomicI64::new(0),
        })
    }

    /// Move forward. A negative step does not move the clock.
    pub fn advance(&self, secs: i64) {
        self.secs.fetch_add(secs.max(0), Ordering::SeqCst);
    }

    /// Forward jump used by clock faults. A negative step does not move the clock.
    pub fn jump(&self, secs: i64) {
        self.advance(secs);
    }
}

#[cfg(test)]
mod tests {
    use stasis::ports::outbound::runtime::clock::Clock;

    use super::SimClock;

    #[test]
    fn advance_and_jump_never_move_backwards() {
        let clock = SimClock::new();
        let start = clock.now();
        clock.advance(-30);
        clock.jump(-1);
        assert_eq!(clock.now(), start);
        clock.advance(5);
        assert!(clock.now() > start);
        let jumped = clock.now();
        clock.jump(10);
        assert!(clock.now() > jumped);
    }
}

impl Clock for SimClock {
    fn now(&self) -> DateTime<Utc> {
        self.base + Duration::seconds(self.secs.load(Ordering::SeqCst))
    }
}
