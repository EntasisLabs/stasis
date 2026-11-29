//! Per-instance monotonic counters.
//!
//! Process-global `static` counters make a second run in the same process see
//! a different sequence. Own one of these on the store or client instead.

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug)]
pub struct InstanceSeq {
    next: AtomicU64,
}

impl InstanceSeq {
    pub const fn new(start: u64) -> Self {
        Self {
            next: AtomicU64::new(start),
        }
    }

    pub fn next(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }
}

impl Default for InstanceSeq {
    fn default() -> Self {
        Self::new(1)
    }
}
