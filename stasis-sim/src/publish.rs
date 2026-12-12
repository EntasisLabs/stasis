//! Lossy outbox publisher. Drop, delay, duplicate, and reorder are seeded.
//! Delivery effects are a set, so a duplicate publish is still one effect.
//! Held (reordered) ids are effected on flush, which the runner does before
//! the quiesce oracle.

use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use stasis::domain::errors::{Result, StasisError};
use stasis::domain::runtime::outbox::OutboxEvent;
use stasis::ports::outbound::runtime::event_publisher::EventPublisher;

use crate::rng::hash_key;

#[derive(Clone, Debug, Default)]
pub struct PublishLog {
    pub effects: BTreeSet<String>,
    pub held: BTreeSet<String>,
    pub deliveries: u64,
}

struct LossyState {
    log: PublishLog,
    held_order: VecDeque<String>,
}

#[derive(Clone)]
pub struct LossyPublisher {
    seed: u64,
    enabled: bool,
    heal: Arc<AtomicBool>,
    inner_seed: u64,
    state: Arc<Mutex<LossyState>>,
}

impl LossyPublisher {
    pub fn new(lossy_seed: u64, inner_seed: u64, enabled: bool, heal: Arc<AtomicBool>) -> Self {
        Self {
            seed: lossy_seed,
            enabled,
            heal,
            inner_seed,
            state: Arc::new(Mutex::new(LossyState {
                log: PublishLog::default(),
                held_order: VecDeque::new(),
            })),
        }
    }

    pub fn log(&self) -> PublishLog {
        self.state.lock().expect("publish log").log.clone()
    }

    /// Effect every id that was acknowledged and held for reorder.
    pub fn flush(&self) {
        let mut state = self.state.lock().expect("publish log");
        while let Some(id) = state.held_order.pop_front() {
            state.log.held.remove(&id);
            state.log.effects.insert(id);
            state.log.deliveries = state.log.deliveries.saturating_add(1);
        }
    }

    fn effect(state: &mut LossyState, id: &str) {
        state.log.held.remove(id);
        state.log.effects.insert(id.to_string());
        state.log.deliveries = state.log.deliveries.saturating_add(1);
    }

    fn inner_fails(&self, event: &OutboxEvent) -> bool {
        if self.heal.load(Ordering::SeqCst) {
            return false;
        }
        hash_key(
            &event.event_id,
            u64::from(event.publish_attempts),
            self.inner_seed,
        )
        .is_multiple_of(4)
    }
}

#[async_trait]
impl EventPublisher for LossyPublisher {
    async fn publish(&self, event: &OutboxEvent) -> Result<()> {
        if self.heal.load(Ordering::SeqCst) {
            self.flush();
            let mut state = self.state.lock().expect("publish log");
            Self::effect(&mut state, &event.event_id);
            return Ok(());
        }
        if !self.enabled {
            if self.inner_fails(event) {
                return Err(StasisError::PortFailure("net".into()));
            }
            let mut state = self.state.lock().expect("publish log");
            Self::effect(&mut state, &event.event_id);
            return Ok(());
        }
        let roll = hash_key(
            &event.event_id,
            u64::from(event.publish_attempts),
            self.seed,
        ) % 8;
        match roll {
            0 => Err(StasisError::PortFailure("drop".into())),
            1 => Err(StasisError::PortFailure("delay".into())),
            2 => {
                if self.inner_fails(event) {
                    return Err(StasisError::PortFailure("net".into()));
                }
                let mut state = self.state.lock().expect("publish log");
                // Two deliveries, one effect.
                Self::effect(&mut state, &event.event_id);
                state.log.deliveries = state.log.deliveries.saturating_add(1);
                Ok(())
            }
            3 => {
                let mut state = self.state.lock().expect("publish log");
                if state.held_order.len() >= 2 {
                    let first = state.held_order.pop_front();
                    let second = state.held_order.pop_front();
                    // Deliver the later id first.
                    if let Some(id) = second {
                        state.log.held.remove(&id);
                        Self::effect(&mut state, &id);
                    }
                    if let Some(id) = first {
                        state.log.held.remove(&id);
                        Self::effect(&mut state, &id);
                    }
                }
                state.held_order.push_back(event.event_id.clone());
                state.log.held.insert(event.event_id.clone());
                Ok(())
            }
            _ => {
                if self.inner_fails(event) {
                    return Err(StasisError::PortFailure("net".into()));
                }
                let mut state = self.state.lock().expect("publish log");
                Self::effect(&mut state, &event.event_id);
                Ok(())
            }
        }
    }
}
