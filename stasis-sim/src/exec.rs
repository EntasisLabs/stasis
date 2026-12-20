//! Single-threaded scheduler. One seed picks which runnable task is polled.
//!
//! A task stays runnable across a [`task_seam::coop_yield`]: the yield returns `Pending`
//! and the next poll is whichever task the seed selects, so a handler can sit
//! mid-flight while another worker, a cancel, or a recover runs. Timers park
//! until the sim clock passes their deadline and something calls [`Exec::wake_timers`].

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use stasis::application::runtime::task_seam::{self, SeamHook};
use stasis::ports::outbound::runtime::clock::Clock;

use crate::clock::SimClock;
use crate::rng::{Rng, split};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Uniform among the runnable set.
    Uniform,
    /// Highest priority, with a random priority change at some steps.
    Pct,
    /// Prefer a task that is not waiting to resume, so a yield is preempted
    /// whenever another task is runnable. The planted-bug demo uses this.
    Switch,
}

pub fn mode_for(seed: u64) -> Mode {
    if split(seed, "sched").is_multiple_of(2) {
        Mode::Uniform
    } else {
        Mode::Pct
    }
}

struct Task {
    name: String,
    fut: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    resume_at: Option<u64>,
    poked: bool,
    priority: u64,
}

struct Inner {
    rng: Rng,
    mode: Mode,
    tape: Option<Vec<u64>>,
    tape_i: usize,
    choices: Vec<u64>,
    trace: Vec<String>,
    // Monotonic IDs preserve insertion order for equal names, even after removal.
    tasks: BTreeMap<u64, Task>,
    runnable: BTreeSet<(String, u64)>,
    next_id: u64,
    peak_tasks: usize,
    yielding: bool,
    preempted: bool,
    polls: u64,
    budget: NonZeroU64,
    timers: BTreeMap<u64, Waker>,
    next_timer: u64,
    peak_timers: usize,
    parked: Vec<Waker>,
}

/// Safe cumulative default, across all drives and clock advances.
pub const DEFAULT_POLL_BUDGET: NonZeroU64 = NonZeroU64::new(100_000).unwrap();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecStats {
    pub polls: u64,
    pub live_tasks: usize,
    pub peak_tasks: usize,
    pub timers: usize,
    pub peak_timers: usize,
}

#[derive(Clone)]
pub struct Exec {
    inner: Arc<Mutex<Inner>>,
    clock: Arc<SimClock>,
}

impl Exec {
    pub fn new(seed: u64, mode: Mode, clock: Arc<SimClock>) -> Self {
        Self::with_budget(seed, mode, clock, DEFAULT_POLL_BUDGET)
    }

    /// Replay recorded choices against the sorted runnable set. A short tape
    /// defaults to choice zero; out-of-range entries are reduced modulo the
    /// runnable count (intentional for shrinking). Compare choices and traces
    /// for exact replay; this is not strict validation of changed scenarios.
    pub fn replay(seed: u64, mode: Mode, clock: Arc<SimClock>, tape: Vec<u64>) -> Self {
        Self::replay_with_budget(seed, mode, clock, tape, DEFAULT_POLL_BUDGET)
    }

    /// Explicit finite total poll budget; reaching it with work remaining is an error.
    pub fn with_budget(seed: u64, mode: Mode, clock: Arc<SimClock>, budget: NonZeroU64) -> Self {
        Self::with_tape(seed, mode, clock, None, budget)
    }

    /// Replay with the same cumulative poll bound as a seeded run.
    pub fn replay_with_budget(
        seed: u64,
        mode: Mode,
        clock: Arc<SimClock>,
        tape: Vec<u64>,
        budget: NonZeroU64,
    ) -> Self {
        Self::with_tape(seed, mode, clock, Some(tape), budget)
    }

    fn with_tape(
        seed: u64,
        mode: Mode,
        clock: Arc<SimClock>,
        tape: Option<Vec<u64>>,
        budget: NonZeroU64,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                rng: Rng(split(seed, "sched")),
                mode,
                tape,
                tape_i: 0,
                choices: Vec::new(),
                trace: Vec::new(),
                tasks: BTreeMap::new(),
                runnable: BTreeSet::new(),
                next_id: 0,
                peak_tasks: 0,
                yielding: false,
                preempted: false,
                polls: 0,
                budget,
                timers: BTreeMap::new(),
                next_timer: 0,
                peak_timers: 0,
                parked: Vec::new(),
            })),
            clock,
        }
    }

    pub fn spawn<F>(&self, name: impl Into<String>, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.enqueue(name.into(), Box::pin(fut));
    }

    fn enqueue(&self, name: String, fut: Pin<Box<dyn Future<Output = ()> + Send>>) {
        let mut inner = self.inner.lock().expect("sched");
        let priority = if inner.tape.is_some() {
            0
        } else {
            inner.rng.next()
        };
        let task = Task {
            name,
            fut: Some(fut),
            resume_at: None,
            poked: false,
            priority,
        };
        let id = inner.next_id;
        inner.next_id = id.checked_add(1).expect("task ID overflow");
        inner.runnable.insert((task.name.clone(), id));
        inner.tasks.insert(id, task);
        inner.peak_tasks = inner.peak_tasks.max(inner.tasks.len());
    }

    pub fn log(&self, line: impl Into<String>) {
        self.inner.lock().expect("sched").trace.push(line.into());
    }

    pub fn trace(&self) -> Vec<String> {
        self.inner.lock().expect("sched").trace.clone()
    }

    pub fn choices(&self) -> Vec<u64> {
        self.inner.lock().expect("sched").choices.clone()
    }

    pub fn preempted(&self) -> bool {
        self.inner.lock().expect("sched").preempted
    }

    pub fn wake_timers(&self) {
        let timers = {
            let mut inner = self.inner.lock().expect("sched");
            let timers = std::mem::take(&mut inner.timers);
            let parked = std::mem::take(&mut inner.parked);
            timers.into_values().chain(parked)
        };
        for waker in timers {
            waker.wake();
        }
    }

    /// Drive runnable tasks with Stasis' cooperative hooks installed only for
    /// this synchronous call. Call from one thread, outside simulated tasks.
    /// Idle can mean parked, not completed; inspect [`Self::pending_tasks`].
    pub fn drive(&self) -> Result<(), String> {
        let _guard = task_seam::install(Arc::new(self.clone()));
        self.run_until_idle()
    }

    /// Advance the shared virtual clock and wake parked timers before driving.
    /// No real time elapses and no tasks are polled by this call.
    pub fn advance(&self, secs: i64) {
        self.clock.advance(secs);
        self.wake_timers();
    }

    /// Number of unfinished tasks, including tasks waiting on timers or other tasks.
    pub fn pending_tasks(&self) -> usize {
        self.stats().live_tasks
    }

    pub fn stats(&self) -> ExecStats {
        let inner = self.inner.lock().expect("sched");
        ExecStats {
            polls: inner.polls,
            live_tasks: inner.tasks.len(),
            peak_tasks: inner.peak_tasks,
            timers: inner.timers.len() + inner.parked.len(),
            peak_timers: inner.peak_timers,
        }
    }

    /// Poll runnable tasks. Low-level callers must install the seam themselves.
    pub fn run_until_idle(&self) -> Result<(), String> {
        loop {
            let Some(id) = self.pick()? else {
                return Ok(());
            };
            self.poll_one(id)?;
        }
    }

    fn pick(&self) -> Result<Option<u64>, String> {
        let mut inner = self.inner.lock().expect("sched");
        if inner.runnable.is_empty() {
            return Ok(None);
        }
        if inner.polls == inner.budget.get() {
            return Err(format!(
                "scheduler exceeded {} polls ({} live tasks)\n{}",
                inner.budget,
                inner.tasks.len(),
                inner.trace.join("\n")
            ));
        }
        let ids: Vec<u64> = inner.runnable.iter().map(|(_, id)| *id).collect();
        let choice = if let Some(tape) = &inner.tape {
            if let Some(&choice) = tape.get(inner.tape_i) {
                inner.tape_i += 1;
                choice
            } else {
                0
            }
        } else {
            match inner.mode {
                Mode::Uniform => inner.rng.below(ids.len() as u64),
                Mode::Pct => pct_index(&mut inner, &ids),
                Mode::Switch => switch_index(&inner.tasks, &ids),
            }
        };
        inner.choices.push(choice);
        Ok(Some(ids[(choice as usize) % ids.len()]))
    }

    fn poll_one(&self, id: u64) -> Result<(), String> {
        let (name, mut fut) = {
            let mut inner = self.inner.lock().expect("sched");
            let task = inner.tasks.get(&id).expect("scheduler task");
            let name = task.name.clone();
            if task.resume_at.is_some_and(|at| at != inner.polls) {
                inner.preempted = true;
            }
            inner.runnable.remove(&(name.clone(), id));
            let task = inner.tasks.get_mut(&id).expect("scheduler task");
            task.resume_at = None;
            task.poked = false;
            let fut = task.fut.take().expect("scheduler future");
            inner.yielding = false;
            inner.polls += 1;
            inner.trace.push(format!("poll {name}"));
            (name, fut)
        };
        let waker = Waker::from(Arc::new(TaskWake {
            inner: Arc::downgrade(&self.inner),
            id,
        }));
        let mut cx = Context::from_waker(&waker);
        let polled = fut.as_mut().poll(&mut cx);
        let mut fut = Some(fut);
        {
            let mut inner = self.inner.lock().expect("sched");
            let yielding = inner.yielding;
            let polls = inner.polls;
            let task = inner.tasks.get_mut(&id).expect("scheduler task");
            match polled {
                Poll::Ready(()) => {
                    inner.tasks.remove(&id);
                    inner.runnable.remove(&(name, id));
                }
                Poll::Pending => {
                    task.fut = fut.take();
                    if yielding {
                        task.resume_at = Some(polls);
                    }
                    if yielding || task.poked {
                        inner.runnable.insert((name, id));
                    }
                }
            }
        }
        // Future destructors may wake another task or unregister a timer.
        drop(fut);
        Ok(())
    }
}

fn switch_index(tasks: &BTreeMap<u64, Task>, ids: &[u64]) -> u64 {
    let waiting = ids.iter().any(|&index| tasks[&index].resume_at.is_some());
    if waiting
        && let Some(pos) = ids
            .iter()
            .position(|&index| tasks[&index].resume_at.is_none())
    {
        return pos as u64;
    }
    0
}

fn pct_index(inner: &mut Inner, ids: &[u64]) -> u64 {
    let width = (ids.len() as u64).max(1);
    if inner.rng.below(width) == 0 {
        let pos = inner.rng.below(width) as usize;
        let index = ids[pos];
        let next = inner.rng.next();
        inner.tasks.get_mut(&index).unwrap().priority = next;
    }
    let (best, _) = ids
        .iter()
        .enumerate()
        .max_by_key(|(pos, index)| (inner.tasks[*index].priority, std::cmp::Reverse(*pos)))
        .expect("runnable set");
    best as u64
}

struct TaskWake {
    inner: Weak<Mutex<Inner>>,
    id: u64,
}

impl Wake for TaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut inner = inner.lock().expect("sched");
        if let Some(task) = inner.tasks.get_mut(&self.id) {
            task.poked = true;
            let name = task.name.clone();
            inner.runnable.insert((name, self.id));
        }
    }
}

// Each sleep owns exactly one registration, removed on completion or cancellation.
// Waking still follows the existing clock-advance semantics (all parked timers).
struct Sleep {
    inner: Weak<Mutex<Inner>>,
    clock: Arc<SimClock>,
    deadline: chrono::DateTime<chrono::Utc>,
    id: Option<u64>,
}
impl Future for Sleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.clock.now() >= self.deadline {
            return Poll::Ready(());
        }
        let inner = self.inner.upgrade().expect("scheduler alive during poll");
        let mut inner = inner.lock().expect("sched");
        let id = *self.id.get_or_insert_with(|| {
            let id = inner.next_timer;
            inner.next_timer = id.checked_add(1).expect("timer ID overflow");
            id
        });
        inner.timers.insert(id, cx.waker().clone());
        inner.peak_timers = inner
            .peak_timers
            .max(inner.timers.len() + inner.parked.len());
        Poll::Pending
    }
}
impl Drop for Sleep {
    fn drop(&mut self) {
        if let (Some(inner), Some(id)) = (self.inner.upgrade(), self.id) {
            inner.lock().expect("sched").timers.remove(&id);
        }
    }
}

impl SeamHook for Exec {
    fn spawn_unit(&self, name: &str, fut: Pin<Box<dyn Future<Output = ()> + Send>>) {
        self.enqueue(name.to_string(), fut);
    }

    fn note_yield(&self) {
        self.inner.lock().expect("sched").yielding = true;
    }

    fn park_timer(&self, waker: Waker) {
        let mut inner = self.inner.lock().expect("sched");
        if !inner.parked.iter().any(|w| w.will_wake(&waker)) {
            inner.parked.push(waker);
        }
        inner.peak_timers = inner
            .peak_timers
            .max(inner.timers.len() + inner.parked.len());
    }

    fn wake(&self) {
        self.wake_timers();
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let deadline = self.clock.now() + chrono::Duration::seconds(duration_secs(duration));
        Box::pin(Sleep {
            inner: Arc::downgrade(&self.inner),
            clock: self.clock.clone(),
            deadline,
            id: None,
        })
    }

    fn race_blocking(
        &self,
        timeout: Duration,
        work: Box<dyn FnOnce() + Send>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> {
        let deadline = self.clock.now() + chrono::Duration::seconds(duration_secs(timeout));
        let clock = self.clock.clone();
        let exec = self.clone();
        Box::pin(async move {
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let gate: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
            let done_flag = done.clone();
            let started_flag = started.clone();
            let cancel_flag = cancel.clone();
            let gate_flag = gate.clone();
            exec.spawn_unit(
                "blocking",
                Box::pin(async move {
                    task_seam::coop_yield().await;
                    if cancel_flag.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    started_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    work();
                    done_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    if let Some(waker) = gate_flag.lock().expect("block gate").take() {
                        waker.wake();
                    }
                }),
            );
            std::future::poll_fn(|cx| {
                *gate.lock().expect("block gate") = Some(cx.waker().clone());
                if done.load(std::sync::atomic::Ordering::SeqCst) {
                    return Poll::Ready(Ok(()));
                }
                if clock.now() >= deadline && !started.load(std::sync::atomic::Ordering::SeqCst) {
                    cancel.store(true, std::sync::atomic::Ordering::SeqCst);
                    return Poll::Ready(Err("timeout".into()));
                }
                Poll::Pending
            })
            .await
        })
    }
}

fn duration_secs(duration: Duration) -> i64 {
    let millis = duration.as_millis();
    let secs = millis / 1000 + u128::from(!millis.is_multiple_of(1000));
    i64::try_from(secs).unwrap_or(i64::MAX).max(1)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    async fn yield_task(hits: Arc<AtomicUsize>) {
        task_seam::coop_yield().await;
        hits.fetch_add(1, Ordering::SeqCst);
    }

    #[test]
    fn cumulative_budget_is_exact_and_cannot_be_reset_by_driving() {
        let exec = Exec::with_budget(
            1,
            Mode::Uniform,
            SimClock::new(),
            NonZeroU64::new(2).unwrap(),
        );
        exec.spawn("one", async {});
        exec.drive().unwrap();
        exec.spawn("two", async {});
        exec.drive().unwrap();
        exec.spawn("three", async {});
        for _ in 0..2 {
            assert!(
                exec.drive()
                    .unwrap_err()
                    .starts_with("scheduler exceeded 2 polls")
            );
            assert_eq!(exec.stats().polls, 2);
            assert_eq!(exec.choices().len(), 2);
        }
        assert_eq!(exec.pending_tasks(), 1);
    }

    #[test]
    fn scale_reclaims_tasks_and_replays_over_default_budget() {
        const COUNT: usize = 50_001;
        let run = |tape: Option<Vec<u64>>| {
            let budget = NonZeroU64::new(2 * COUNT as u64).unwrap();
            let exec = match tape {
                Some(tape) => {
                    Exec::replay_with_budget(9, Mode::Uniform, SimClock::new(), tape, budget)
                }
                None => Exec::with_budget(9, Mode::Uniform, SimClock::new(), budget),
            };
            let hits = Arc::new(AtomicUsize::new(0));
            for _ in 0..COUNT {
                exec.spawn("same", yield_task(hits.clone()));
                exec.drive().unwrap();
                assert_eq!(exec.pending_tasks(), 0);
            }
            assert_eq!(hits.load(Ordering::SeqCst), COUNT);
            assert_eq!(exec.stats().polls, budget.get());
            assert_eq!(exec.stats().peak_tasks, 1);
            (exec.choices(), exec.trace())
        };
        let a = run(None);
        assert_eq!(a, run(Some(a.0.clone())));
        assert_eq!(DEFAULT_POLL_BUDGET.get(), 100_000);
    }

    #[test]
    fn stale_wake_cannot_wake_later_task_with_same_name() {
        let exec = Exec::new(1, Mode::Uniform, SimClock::new());
        let saved = Arc::new(Mutex::new(None::<Waker>));
        let capture = saved.clone();
        exec.spawn(
            "same",
            std::future::poll_fn(move |cx| {
                *capture.lock().unwrap() = Some(cx.waker().clone());
                Poll::Ready(())
            }),
        );
        exec.drive().unwrap();
        exec.spawn("same", std::future::pending());
        exec.drive().unwrap();
        saved.lock().unwrap().take().unwrap().wake();
        exec.drive().unwrap();
        assert_eq!(exec.stats().polls, 2);
        assert_eq!(exec.pending_tasks(), 1);
    }

    #[test]
    fn detached_timers_drain_and_cancel_without_stale_registrations() {
        let exec = Exec::new(5, Mode::Uniform, SimClock::new());
        for _ in 0..100 {
            exec.spawn("parent", async {
                assert!(task_seam::spawn_detached("timer", async {
                    task_seam::sleep(Duration::from_secs(10)).await;
                }));
            });
            exec.drive().unwrap();
        }
        assert_eq!(exec.stats().timers, 100);
        exec.advance(1);
        exec.drive().unwrap();
        assert_eq!(exec.stats().timers, 100);
        exec.advance(9);
        exec.drive().unwrap();
        assert_eq!(exec.stats().timers, 0);
        assert_eq!(exec.pending_tasks(), 0);
        exec.spawn("cancel", async {
            let mut sleep = Box::pin(task_seam::sleep(Duration::from_secs(100)));
            std::future::poll_fn(|cx| {
                assert!(sleep.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(sleep);
        });
        exec.drive().unwrap();
        assert_eq!(exec.stats().timers, 0);
        assert_eq!(exec.pending_tasks(), 0);
    }

    #[test]
    fn tokio_mutex_lock_is_ready_on_the_sim_waker() {
        let clock = SimClock::new();
        let exec = Exec::new(1, Mode::Uniform, clock);
        let mutex = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        let mutex2 = mutex.clone();
        let hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hit2 = hit.clone();
        exec.spawn("lock", async move {
            let _guard = mutex2.lock().await;
            hit2.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        exec.run_until_idle().unwrap();
        assert!(
            hit.load(std::sync::atomic::Ordering::SeqCst),
            "mutex lock never completed\n{}",
            exec.trace().join("\n")
        );
    }

    #[test]
    fn switch_preempts_a_yield_and_replay_matches() {
        let clock = SimClock::new();
        let exec = Exec::new(1, Mode::Switch, clock.clone());
        let _guard = task_seam::install(Arc::new(exec.clone()));
        let hits = Arc::new(AtomicUsize::new(0));
        exec.spawn("a", yield_task(hits.clone()));
        exec.spawn("b", yield_task(hits.clone()));
        exec.run_until_idle().unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert!(exec.preempted(), "trace:\n{}", exec.trace().join("\n"));
        let first = exec.trace();
        let tape = exec.choices();

        let clock = SimClock::new();
        let exec = Exec::replay(1, Mode::Switch, clock, tape);
        let _guard = task_seam::install(Arc::new(exec.clone()));
        let hits = Arc::new(AtomicUsize::new(0));
        exec.spawn("a", yield_task(hits.clone()));
        exec.spawn("b", yield_task(hits));
        exec.run_until_idle().unwrap();
        assert_eq!(exec.trace(), first);
        assert!(exec.preempted());
    }

    #[test]
    fn join_spawned_interleaves_on_this_executor() {
        let clock = SimClock::new();
        let exec = Exec::new(3, Mode::Switch, clock);
        let _guard = task_seam::install(Arc::new(exec.clone()));
        let gate = Arc::new(std::sync::Mutex::new(Vec::new()));
        let slot = gate.clone();
        async fn branch(n: i32) -> std::result::Result<i32, stasis::domain::errors::StasisError> {
            task_seam::coop_yield().await;
            Ok(n)
        }
        exec.spawn("parent", async move {
            let values = task_seam::join_spawned(vec![branch(1), branch(2)])
                .await
                .expect("join");
            *slot.lock().expect("gate") = values;
        });
        exec.run_until_idle().unwrap();
        let mut values = gate.lock().expect("gate").clone();
        values.sort();
        assert_eq!(values, vec![1, 2]);
        assert!(exec.preempted(), "{}", exec.trace().join("\n"));
    }

    #[test]
    fn one_seed_schedules_the_same_trace_twice() {
        let run = || {
            let clock = SimClock::new();
            let exec = Exec::new(7, mode_for(7), clock);
            let _guard = task_seam::install(Arc::new(exec.clone()));
            let hits = Arc::new(AtomicUsize::new(0));
            exec.spawn("a", yield_task(hits.clone()));
            exec.spawn("b", yield_task(hits.clone()));
            exec.spawn("c", yield_task(hits));
            exec.run_until_idle().unwrap();
            exec.trace()
        };
        assert_eq!(run(), run());
    }
}
