use chrono::{DateTime, Utc};

use crate::ports::outbound::runtime::clock::Clock;

/// Wall clock. The only production `Utc::now` call site that is not an explicit allow.
#[derive(Clone, Copy, Default)]
pub struct SystemClock;

fn wall_now() -> DateTime<Utc> {
    #[allow(clippy::disallowed_methods)]
    Utc::now()
}

impl SystemClock {
    pub fn shared() -> &'static SystemClock {
        static CLOCK: SystemClock = SystemClock;
        &CLOCK
    }

    pub fn now(&self) -> DateTime<Utc> {
        wall_now()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        wall_now()
    }
}
