//! Seeded fault plan. Decisions are pure functions of the root seed, so a
//! `DST_SEED` replay takes the same faults on every backend.
//!
//! `config` / `script` / `handler` / `publisher` stay the original splits.
//! `sql`, `crash`, `lossy`, `clock`, and `llm` are further splits of that
//! same root.

use std::sync::{Arc, Mutex};

use stasis::infrastructure::sqlite::{SqlFault, SqlFaultHook};

use crate::clock::SimClock;
use crate::oracles::PlantedBug;
use crate::rng::{hash_key, split};
use crate::script::Op;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Host {
    Memory,
    Sql,
}

/// Which crash to apply on a process step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrashKind {
    /// Lease a due job, drop the runtime, rebuild on the same store.
    MidLease,
    /// Finish `process_once` (the commit is durable), then drop the runtime
    /// before the supervisor keeps the result.
    AfterCommit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockFault {
    None,
    /// The scripted advance does not move the clock.
    Stall,
    /// Extra forward jump, in seconds, added to the scripted advance.
    Jump(i64),
}

#[derive(Clone, Debug)]
pub struct FaultPlan {
    pub live: bool,
    pub sql_seed: u64,
    pub crash_seed: u64,
    pub lossy_seed: u64,
    pub clock_seed: u64,
    pub llm_seed: u64,
    pub explicit: u64,
    pub plant: PlantedBug,
}

impl Default for FaultPlan {
    fn default() -> Self {
        Self {
            live: false,
            sql_seed: 0,
            crash_seed: 0,
            lossy_seed: 0,
            clock_seed: 0,
            llm_seed: 0,
            explicit: 0,
            plant: PlantedBug::None,
        }
    }
}

impl FaultPlan {
    pub fn from_seed(seed: u64) -> Self {
        Self {
            live: true,
            sql_seed: split(seed, "sql"),
            crash_seed: split(seed, "crash"),
            lossy_seed: split(seed, "lossy"),
            clock_seed: split(seed, "clock"),
            llm_seed: split(seed, "llm"),
            explicit: split(seed, "fault"),
            plant: PlantedBug::None,
        }
    }

    pub fn with_plant(mut self, plant: PlantedBug) -> Self {
        self.plant = plant;
        self
    }

    pub fn sql_fault(&self, index: usize, op: &Op) -> SqlFault {
        if !self.live {
            return SqlFault::None;
        }
        let roll = hash_key(&format!("sql{index}"), self.sql_seed, 0) % 16;
        let fail = matches!(
            op,
            Op::Enqueue { .. }
                | Op::Process { .. }
                | Op::Publish
                | Op::Recover
                | Op::Materialize
                | Op::Lease { .. }
        );
        let lost = matches!(op, Op::Enqueue { .. } | Op::Lease { .. });
        let latency = matches!(
            op,
            Op::Enqueue { .. } | Op::Process { .. } | Op::Publish | Op::Recover | Op::Materialize
        );
        match roll {
            0 if fail => SqlFault::ErrorBeforeCommit,
            1 if lost => SqlFault::LostAck,
            2 if fail => SqlFault::Timeout { secs: 2 },
            3 if latency => SqlFault::Latency { secs: 5 },
            _ => SqlFault::None,
        }
    }

    pub fn crash(&self, index: usize, op: &Op) -> Option<CrashKind> {
        if !self.live || !matches!(op, Op::Process { .. }) {
            return None;
        }
        let roll = hash_key(&format!("crash{index}"), self.crash_seed, 0) % 7;
        match roll {
            0 => Some(CrashKind::MidLease),
            1 => Some(CrashKind::AfterCommit),
            _ => None,
        }
    }

    pub fn clock(&self, index: usize, op: &Op) -> ClockFault {
        if !self.live || !matches!(op, Op::Advance { .. }) {
            return ClockFault::None;
        }
        let roll = hash_key(&format!("clock{index}"), self.clock_seed, 0) % 3;
        match roll {
            0 => ClockFault::Stall,
            1 => {
                let secs = [15, 45, 90][(self.clock_seed % 3) as usize];
                ClockFault::Jump(secs)
            }
            _ => ClockFault::None,
        }
    }

    /// Explicit fault for [`Op::Fault`]. Rotates by seed so the fixed set
    /// covers every kind.
    pub fn explicit(&self) -> u64 {
        if self.live { self.explicit % 5 } else { 0 }
    }

    pub fn ai_enqueue(&self, index: usize) -> bool {
        self.live && hash_key(&format!("ai{index}"), self.llm_seed, 0).is_multiple_of(6)
    }
}

/// Armed SQL fault plus the sim clock it moves for latency and timeout.
pub struct SqlFaultControl {
    armed: Mutex<SqlFault>,
    clock: Arc<SimClock>,
}

impl SqlFaultControl {
    pub fn new(clock: Arc<SimClock>) -> Arc<Self> {
        Arc::new(Self {
            armed: Mutex::new(SqlFault::None),
            clock,
        })
    }

    pub fn arm(&self, fault: SqlFault) {
        *self.armed.lock().expect("sql fault lock") = fault;
    }
}

impl SqlFaultHook for SqlFaultControl {
    fn next_fault(&self) -> SqlFault {
        let fault = std::mem::take(&mut *self.armed.lock().expect("sql fault lock"));
        if let SqlFault::Timeout { secs } | SqlFault::Latency { secs } = fault {
            self.clock.advance(secs);
        }
        fault
    }
}
