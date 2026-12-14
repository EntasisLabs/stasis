//! Step and quiesce checks for the fault harness.
//!
//! This module is only the oracle. It does not model the job state machine.
//! A planted bug, off unless a test turns it on, proves each check can fail.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use stasis::domain::errors::Result;
use stasis::domain::runtime::job::{Job, JobState};
use stasis::domain::runtime::job_attempt::JobAttemptOutcome;
use stasis::domain::runtime::outbox::OutboxStatus;
use stasis::ports::outbound::runtime::job_attempt_store::JobAttemptStore;
use stasis::ports::outbound::runtime::job_store::JobStore;
use stasis::ports::outbound::runtime::outbox_store::OutboxStore;

use crate::publish::PublishLog;
use crate::script::Op;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PlantedBug {
    #[default]
    None,
    JobLost,
    DoubleSucceed,
    AttemptsDecrease,
    DuplicateLease,
    OutboxLost,
    IdempotencyClash,
    /// A second success that exists only when the scheduler preempted a yielded
    /// handler. Sequential runs never preempt, so this stays quiet there.
    OverlapSuccess,
    /// Two materializations of one fire, keyed on the wake-up time.
    RecurringDoubleEnqueue,
}

#[derive(Clone, Debug)]
pub struct JobView {
    pub id: String,
    pub state: String,
    pub attempts: u32,
    pub terminal_cycle: u64,
    pub idempotency_key: String,
    pub attempt_ids: Vec<String>,
    pub success_attempt_ids: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct LeaseView {
    pub resource: String,
    pub owner: String,
    pub token: u64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct EventView {
    pub event_id: String,
    pub status: String,
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub jobs: Vec<JobView>,
    pub leases: Vec<LeaseView>,
    pub events: Vec<EventView>,
    pub effects: BTreeSet<String>,
    pub held: BTreeSet<String>,
    pub deleted: BTreeSet<String>,
    pub now: DateTime<Utc>,
    /// `validate_fence` still accepts a token that a newer lease replaced.
    pub stale_fence_valid: bool,
}

impl Snapshot {
    #[cfg(test)]
    pub fn empty(now: DateTime<Utc>) -> Self {
        Self {
            jobs: Vec::new(),
            leases: Vec::new(),
            events: Vec::new(),
            effects: BTreeSet::new(),
            held: BTreeSet::new(),
            deleted: BTreeSet::new(),
            now,
            stale_fence_valid: false,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct OracleState {
    pub live: BTreeSet<String>,
    pub retired: BTreeSet<String>,
    pub attempts: BTreeMap<(String, u64), u32>,
    pub lease_token: BTreeMap<String, u64>,
    pub lease_owner: BTreeMap<String, String>,
}

pub fn deleted_ids(op: &Op, line: &str) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    if let Op::Delete { n } = op
        && line.starts_with("delete true")
    {
        ids.insert(format!("job-{n}"));
    }
    ids
}

#[allow(clippy::too_many_arguments)]
pub async fn snapshot<J, O, A>(
    jobs: &J,
    outbox: &O,
    attempts: &A,
    leases: Vec<LeaseView>,
    publish: &PublishLog,
    deleted: BTreeSet<String>,
    now: DateTime<Utc>,
    stale_fence_valid: bool,
) -> Result<Snapshot>
where
    J: JobStore,
    O: OutboxStore,
    A: JobAttemptStore,
{
    let mut views = Vec::new();
    let mut events = Vec::new();
    for state in ALL_STATES {
        for job in jobs.list_by_state(state).await? {
            let attempt_rows = attempts.list_by_job_id(&job.id).await?;
            views.push(job_view(&job, &attempt_rows));
            for event in outbox.list_by_job_id(&job.id).await? {
                events.push(EventView {
                    event_id: event.event_id,
                    status: match event.status {
                        OutboxStatus::Pending => "pending",
                        OutboxStatus::Published => "published",
                        OutboxStatus::Failed => "failed",
                    }
                    .to_string(),
                });
            }
        }
    }
    Ok(Snapshot {
        jobs: views,
        leases,
        events,
        effects: publish.effects.clone(),
        held: publish.held.clone(),
        deleted,
        now,
        stale_fence_valid,
    })
}

fn job_view(
    job: &Job,
    attempt_rows: &[stasis::domain::runtime::job_attempt::JobAttempt],
) -> JobView {
    let mut attempt_ids = Vec::new();
    let mut success_attempt_ids = Vec::new();
    for attempt in attempt_rows {
        attempt_ids.push(attempt.attempt_id.clone());
        if attempt.outcome == JobAttemptOutcome::Succeeded {
            success_attempt_ids.push(attempt.attempt_id.clone());
        }
    }
    JobView {
        id: job.id.clone(),
        state: format!("{:?}", job.state),
        attempts: job.attempts,
        terminal_cycle: job.terminal_cycle,
        idempotency_key: job.idempotency_key.clone(),
        attempt_ids,
        success_attempt_ids,
    }
}

/// Check `snap` against `state`, then advance `state` from the unplanted snap.
///
/// `quiesce` adds the "eventually published" half of the outbox oracle.
pub fn evaluate(
    state: &mut OracleState,
    snap: &Snapshot,
    plant: PlantedBug,
    quiesce: bool,
    overlap: bool,
) -> Vec<String> {
    let plant = match plant {
        PlantedBug::OverlapSuccess if !overlap => PlantedBug::None,
        other => other,
    };
    let mut prev = state.clone();
    let mut view = snap.clone();
    apply_plant(&mut prev, &mut view, plant);
    let violations = judge(&prev, &view, quiesce || plant == PlantedBug::OutboxLost);
    commit(state, snap);
    violations
}

fn apply_plant(state: &mut OracleState, snap: &mut Snapshot, plant: PlantedBug) {
    match plant {
        PlantedBug::None => {}
        PlantedBug::JobLost => {
            state.live.insert("plant-missing".into());
        }
        PlantedBug::DoubleSucceed => {
            snap.jobs.push(JobView {
                id: "plant-double".into(),
                state: "Succeeded".into(),
                attempts: 1,
                terminal_cycle: 0,
                idempotency_key: "plant-double".into(),
                attempt_ids: vec![
                    "plant-double:execution:1".into(),
                    "plant-double:execution:1".into(),
                ],
                success_attempt_ids: vec![
                    "plant-double:execution:1".into(),
                    "plant-double:execution:1".into(),
                ],
            });
        }
        PlantedBug::AttemptsDecrease => {
            state.attempts.insert(("plant-attempts".into(), 0), 4);
            snap.jobs.push(JobView {
                id: "plant-attempts".into(),
                state: "Enqueued".into(),
                attempts: 1,
                terminal_cycle: 0,
                idempotency_key: "plant-attempts".into(),
                attempt_ids: Vec::new(),
                success_attempt_ids: Vec::new(),
            });
        }
        PlantedBug::DuplicateLease => {
            let expiry = snap.now + chrono::Duration::seconds(60);
            snap.leases.push(LeaseView {
                resource: "plant-res".into(),
                owner: "owner-a".into(),
                token: 1,
                expires_at: expiry,
            });
            snap.leases.push(LeaseView {
                resource: "plant-res".into(),
                owner: "owner-b".into(),
                token: 1,
                expires_at: expiry,
            });
        }
        PlantedBug::OutboxLost => {
            snap.events.push(EventView {
                event_id: "plant-event".into(),
                status: "published".into(),
            });
            snap.events.push(EventView {
                event_id: "plant-pending".into(),
                status: "pending".into(),
            });
        }
        PlantedBug::OverlapSuccess => {
            snap.jobs.push(JobView {
                id: "plant-overlap".into(),
                state: "Succeeded".into(),
                attempts: 1,
                terminal_cycle: 0,
                idempotency_key: "plant-overlap".into(),
                attempt_ids: vec![
                    "plant-overlap:execution:1".into(),
                    "plant-overlap:execution:1".into(),
                ],
                success_attempt_ids: vec![
                    "plant-overlap:execution:1".into(),
                    "plant-overlap:execution:1".into(),
                ],
            });
        }
        PlantedBug::IdempotencyClash => {
            snap.jobs.push(JobView {
                id: "plant-a".into(),
                state: "Enqueued".into(),
                attempts: 0,
                terminal_cycle: 0,
                idempotency_key: "plant-key".into(),
                attempt_ids: Vec::new(),
                success_attempt_ids: Vec::new(),
            });
            snap.jobs.push(JobView {
                id: "plant-b".into(),
                state: "Enqueued".into(),
                attempts: 0,
                terminal_cycle: 0,
                idempotency_key: "plant-key".into(),
                attempt_ids: Vec::new(),
                success_attempt_ids: Vec::new(),
            });
        }
        PlantedBug::RecurringDoubleEnqueue => {
            let (left, right) = legacy_redelivery_keys(snap.now);
            snap.jobs.push(plant_job("plant-recur-1", &left));
            snap.jobs.push(plant_job("plant-recur-2", &right));
        }
    }
}

fn plant_job(id: &str, key: &str) -> JobView {
    JobView {
        id: id.into(),
        state: "Enqueued".into(),
        attempts: 0,
        terminal_cycle: 0,
        idempotency_key: key.into(),
        attempt_ids: Vec::new(),
        success_attempt_ids: Vec::new(),
    }
}

/// The pre-fix key stamps the wake-up time, so a later reclaim differs.
fn legacy_redelivery_keys(now: DateTime<Utc>) -> (String, String) {
    let fire = now - chrono::Duration::seconds(45);
    (
        format!("recurring:plant-schedule:{}", fire.timestamp()),
        format!("recurring:plant-schedule:{}", now.timestamp()),
    )
}

fn judge(prev: &OracleState, snap: &Snapshot, quiesce: bool) -> Vec<String> {
    let mut violations = Vec::new();
    let mut keys: BTreeMap<String, usize> = BTreeMap::new();
    let mut seen_attempt: BTreeSet<String> = BTreeSet::new();
    let current: BTreeSet<String> = snap.jobs.iter().map(|job| job.id.clone()).collect();

    for id in prev.live.difference(&current) {
        if !snap.deleted.contains(id) && !prev.retired.contains(id) {
            violations.push(format!(
                "invariant job-lost: {id} disappeared without delete"
            ));
        }
    }

    for job in &snap.jobs {
        *keys.entry(job.idempotency_key.clone()).or_default() += 1;
        if let Some(prev_attempts) = prev.attempts.get(&(job.id.clone(), job.terminal_cycle))
            && job.attempts < *prev_attempts
        {
            violations.push(format!(
                "invariant attempts-monotonic: {} ({}) attempts {} -> {} in cycle {}",
                job.id, job.state, prev_attempts, job.attempts, job.terminal_cycle
            ));
        }
        for attempt_id in &job.attempt_ids {
            if !seen_attempt.insert(attempt_id.clone()) {
                violations.push(format!(
                    "invariant double-succeed: {} attempt {attempt_id} repeated",
                    job.id
                ));
            }
        }
        let mut success_seen = BTreeSet::new();
        for attempt_id in &job.success_attempt_ids {
            if !success_seen.insert(attempt_id.clone()) {
                violations.push(format!(
                    "invariant double-succeed: {} succeeded twice on {attempt_id}",
                    job.id
                ));
            }
        }
    }

    for (key, count) in keys {
        if count > 1 {
            violations.push(format!(
                "invariant idempotency-key: {key} owned by {count} jobs under lost acks"
            ));
        }
    }

    let mut holders: BTreeMap<String, Vec<&LeaseView>> = BTreeMap::new();
    for lease in &snap.leases {
        if lease.expires_at > snap.now {
            holders
                .entry(lease.resource.clone())
                .or_default()
                .push(lease);
        }
        if let Some(prev_token) = prev.lease_token.get(&lease.resource)
            && lease.token < *prev_token
        {
            violations.push(format!(
                "invariant fence-unique: {} token decreased {prev_token} -> {}",
                lease.resource, lease.token
            ));
        }
        if let Some(prev_owner) = prev.lease_owner.get(&lease.resource)
            && prev_owner != &lease.owner
            && prev.lease_token.get(&lease.resource).copied() == Some(lease.token)
        {
            violations.push(format!(
                "invariant fence-unique: {} changed holder under token {}",
                lease.resource, lease.token
            ));
        }
    }
    for (resource, group) in holders {
        let owners: BTreeSet<&str> = group.iter().map(|lease| lease.owner.as_str()).collect();
        let same_token = group.len() > 1 && group.iter().any(|lease| lease.token == group[0].token);
        if owners.len() > 1 || same_token {
            violations.push(format!(
                "invariant fence-unique: {resource} has {} live holders",
                owners.len()
            ));
        }
    }
    if snap.stale_fence_valid {
        violations
            .push("invariant fence-unique: a replaced fencing token still validates".to_string());
    }

    let mut recurring_stamps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for job in &snap.jobs {
        let Some(rest) = job.idempotency_key.strip_prefix("recurring:") else {
            continue;
        };
        let Some((schedule, stamp)) = rest.rsplit_once(':') else {
            continue;
        };
        if schedule == "plant-schedule" {
            recurring_stamps
                .entry(schedule.to_string())
                .or_default()
                .insert(stamp.to_string());
        }
    }
    for (schedule, stamps) in recurring_stamps {
        if stamps.len() > 1 {
            violations.push(format!(
                "invariant recurring-double-enqueue: {schedule} redelivered under {} keys",
                stamps.len()
            ));
        }
    }

    for event in &snap.events {
        if event.status == "published"
            && !snap.effects.contains(&event.event_id)
            && !snap.held.contains(&event.event_id)
        {
            violations.push(format!(
                "invariant outbox-published: {} was published with no delivery",
                event.event_id
            ));
        }
        if quiesce && event.status == "pending" {
            violations.push(format!(
                "invariant outbox-eventual: {} was committed and is still unpublished",
                event.event_id
            ));
        }
    }
    violations
}

fn commit(state: &mut OracleState, snap: &Snapshot) {
    for id in &snap.deleted {
        state.retired.insert(id.clone());
    }
    state.live = snap.jobs.iter().map(|job| job.id.clone()).collect();
    for job in &snap.jobs {
        state
            .attempts
            .insert((job.id.clone(), job.terminal_cycle), job.attempts);
    }
    for lease in &snap.leases {
        state
            .lease_token
            .insert(lease.resource.clone(), lease.token);
        state
            .lease_owner
            .insert(lease.resource.clone(), lease.owner.clone());
    }
}

const ALL_STATES: [JobState; 7] = [
    JobState::Enqueued,
    JobState::Leased,
    JobState::Running,
    JobState::Succeeded,
    JobState::Failed,
    JobState::DeadLetter,
    JobState::Canceled,
];

#[cfg(test)]
pub fn epoch() -> DateTime<Utc> {
    use chrono::TimeZone;
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fired(plant: PlantedBug, quiesce: bool) -> Vec<String> {
        let mut state = OracleState::default();
        let snap = Snapshot::empty(epoch());
        evaluate(&mut state, &snap, plant, quiesce, true)
    }

    #[test]
    fn planted_bugs_are_off_on_an_empty_snapshot() {
        assert!(fired(PlantedBug::None, true).is_empty());
        let mut state = OracleState::default();
        let snap = Snapshot::empty(epoch());
        assert!(
            evaluate(&mut state, &snap, PlantedBug::OverlapSuccess, true, false).is_empty(),
            "overlap plant without a preemption must stay quiet"
        );
    }

    #[test]
    fn each_planted_bug_fails_its_oracle() {
        let cases = [
            (PlantedBug::JobLost, "invariant job-lost"),
            (PlantedBug::DoubleSucceed, "invariant double-succeed"),
            (PlantedBug::AttemptsDecrease, "invariant attempts-monotonic"),
            (PlantedBug::DuplicateLease, "invariant fence-unique"),
            (PlantedBug::OutboxLost, "invariant outbox-"),
            (PlantedBug::IdempotencyClash, "invariant idempotency-key"),
            (PlantedBug::OverlapSuccess, "invariant double-succeed"),
            (
                PlantedBug::RecurringDoubleEnqueue,
                "invariant recurring-double-enqueue",
            ),
        ];
        for (plant, needle) in cases {
            let violations = fired(plant, true);
            assert!(
                violations.iter().any(|line| line.contains(needle)),
                "{plant:?} produced {violations:?}"
            );
        }
    }

    #[test]
    fn legacy_recurring_key_duplicates_and_fire_time_key_does_not() {
        use stasis::domain::runtime::recurring::recurring_fire_key;

        let fire = epoch();
        let later = fire + chrono::Duration::seconds(45);
        let legacy = (
            format!("recurring:sched:{}", fire.timestamp()),
            format!("recurring:sched:{}", later.timestamp()),
        );
        assert_ne!(legacy.0, legacy.1, "wake-up stamp changes across a reclaim");
        let stable = recurring_fire_key("sched", fire);
        assert_eq!(stable, recurring_fire_key("sched", fire));
        assert_ne!(stable, legacy.1);

        let mut quiet = Snapshot::empty(later);
        quiet.jobs.push(plant_job(
            "kept",
            &recurring_fire_key("plant-schedule", fire),
        ));
        let mut state = OracleState::default();
        let violations = evaluate(&mut state, &quiet, PlantedBug::None, false, false);
        assert!(
            violations
                .iter()
                .all(|line| !line.contains("recurring-double-enqueue")),
            "{violations:?}"
        );

        let mut duplicated = Snapshot::empty(later);
        let (left, right) = legacy_redelivery_keys(later);
        duplicated.jobs.push(plant_job("plant-recur-1", &left));
        duplicated.jobs.push(plant_job("plant-recur-2", &right));
        let mut state = OracleState::default();
        let violations = evaluate(&mut state, &duplicated, PlantedBug::None, false, false);
        assert!(
            violations
                .iter()
                .any(|line| line.contains("invariant recurring-double-enqueue")),
            "{violations:?}"
        );
    }
}
