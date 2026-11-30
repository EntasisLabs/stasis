use serde::{Deserialize, Serialize};

use crate::rng::{Rng, split};

/// Swarm knobs derived from the root seed. The script is a pure function of
/// `(seed, steps)`, so a failure is replayed by re-running that pair.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimConfig {
    pub queues: u8,
    pub workers: u8,
    pub max_attempts: u32,
    pub backoff_base_seconds: i64,
    pub backoff_max_seconds: i64,
    pub receipt_ttl_days: i64,
    pub publish_max_attempts: u32,
}

impl SimConfig {
    pub fn from_seed(seed: u64) -> Self {
        let mut rng = Rng(split(seed, "config"));
        let base = 1 + rng.below(4) as i64;
        Self {
            queues: 1 + rng.below(3) as u8,
            workers: 1 + rng.below(3) as u8,
            max_attempts: 2 + rng.below(2) as u32,
            backoff_base_seconds: base,
            backoff_max_seconds: base * 4,
            receipt_ttl_days: 7 + rng.below(20) as i64,
            publish_max_attempts: 3 + rng.below(3) as u32,
        }
    }
}

/// One scheduler decision. The runner executes this list; it does not draw
/// again while applying it. A later shrinker can delete elements.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    Enqueue {
        n: u64,
        queue: u8,
        priority: i32,
    },
    Process {
        queue: u8,
        worker: u8,
    },
    Recover,
    Materialize,
    Publish,
    Cancel {
        n: u64,
    },
    Fail {
        n: u64,
    },
    Replay {
        n: u64,
    },
    Delete {
        n: u64,
    },
    Signal {
        n: u64,
    },
    Trigger {
        n: u64,
    },
    Lease {
        resource: u8,
        owner: u8,
    },
    Advance {
        secs: i64,
    },
    /// Phase-2 slot. The runner records the op and does not inject a fault yet.
    Fault,
    /// Two inserts that share one idempotency key. The second must return the first id.
    EnqueueIdempotent,
}

pub fn script(seed: u64, steps: usize, config: &SimConfig) -> Vec<Op> {
    let mut rng = Rng(split(seed, "script"));
    let mut next = 0u64;
    let mut ops = Vec::with_capacity(steps);
    for _ in 0..steps {
        let op = match rng.below(12) {
            0 | 1 => {
                next += 1;
                Op::Enqueue {
                    n: next,
                    queue: rng.below(u64::from(config.queues)) as u8,
                    priority: rng.below(3) as i32,
                }
            }
            2 | 3 => Op::Process {
                queue: rng.below(u64::from(config.queues)) as u8,
                worker: rng.below(u64::from(config.workers)) as u8,
            },
            4 => Op::Recover,
            5 => Op::Materialize,
            6 => Op::Publish,
            7 => Op::Cancel {
                n: 1 + rng.below(next.max(1)),
            },
            8 => Op::Fail {
                n: 1 + rng.below(next.max(1)),
            },
            9 => Op::Signal {
                n: 1 + rng.below(next.max(1)),
            },
            10 => {
                let n = next + 1 + rng.below(2);
                next = n;
                Op::Trigger { n }
            }
            _ => Op::Advance {
                secs: [5, 30, 120, 600][rng.below(4) as usize],
            },
        };
        ops.push(op);
    }
    ops.extend([
        Op::Replay { n: 1 },
        Op::Delete { n: 1 },
        Op::Lease {
            resource: 0,
            owner: 0,
        },
        Op::Lease {
            resource: 0,
            owner: 1,
        },
        Op::Fault,
        Op::EnqueueIdempotent,
    ]);
    ops
}

/// After the script, heal the handler and publisher and drain.
pub fn quiesce(config: &SimConfig) -> Vec<Op> {
    let jump = config
        .backoff_max_seconds
        .saturating_mul(i64::from(config.max_attempts))
        + 60;
    let mut ops = vec![Op::Advance { secs: jump }, Op::Recover];
    for _ in 0..6 {
        for queue in 0..config.queues {
            for worker in 0..config.workers {
                ops.push(Op::Process { queue, worker });
            }
        }
        ops.push(Op::Publish);
        ops.push(Op::Advance { secs: jump });
        ops.push(Op::Recover);
    }
    ops
}
