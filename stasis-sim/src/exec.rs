//! Single-threaded scheduler. One seed picks which runnable task is polled.
//!
//! A task stays runnable across a [`task_seam::coop_yield`]: the yield returns `Pending`
//! and the next poll is whichever task the seed selects, so a handler can sit
//! mid-flight while another worker, a cancel, or a recover runs. Timers park
//! until the sim clock passes their deadline and something calls [`Exec::wake_timers`].

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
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
    done: bool,
    runnable: bool,
    needs_resume: bool,
    saw_other: bool,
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
    tasks: Vec<Task>,
    inbox: Vec<Task>,
    polling: bool,
    yielding: bool,
    preempted: bool,
    polls: u32,
    timers: Vec<Waker>,
}

#[derive(Clone)]
pub struct Exec {
    inner: Arc<Mutex<Inner>>,
    clock: Arc<SimClock>,
}

impl Exec {
    pub fn new(seed: u64, mode: Mode, clock: Arc<SimClock>) -> Self {
        Self::with_tape(seed, mode, clock, None)
    }

    /// Replay recorded choices against the sorted runnable set. A short tape
    /// defaults to choice zero; out-of-range entries are reduced modulo the
    /// runnable count (intentional for shrinking). Compare choices and traces
    /// for exact replay; this is not strict validation of changed scenarios.
    pub fn replay(seed: u64, mode: Mode, clock: Arc<SimClock>, tape: Vec<u64>) -> Self {
        Self::with_tape(seed, mode, clock, Some(tape))
    }

    fn with_tape(seed: u64, mode: Mode, clock: Arc<SimClock>, tape: Option<Vec<u64>>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                rng: Rng(split(seed, "sched")),
                mode,
                tape,
                tape_i: 0,
                choices: Vec::new(),
                trace: Vec::new(),
                tasks: Vec::new(),
                inbox: Vec::new(),
                polling: false,
                yielding: false,
                preempted: false,
                polls: 0,
                timers: Vec::new(),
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
            done: false,
            runnable: true,
            needs_resume: false,
            saw_other: false,
            poked: false,
            priority,
        };
        if inner.polling {
            inner.inbox.push(task);
        } else {
            inner.tasks.push(task);
        }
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
            std::mem::take(&mut inner.timers)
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
        let inner = self.inner.lock().expect("sched");
        inner
            .tasks
            .iter()
            .chain(&inner.inbox)
            .filter(|task| !task.done)
            .count()
    }

    /// Poll runnable tasks. Low-level callers must install the seam themselves.
    pub fn run_until_idle(&self) -> Result<(), String> {
        const CAP: u32 = 100_000;
        loop {
            self.flush();
            let Some(id) = self.pick() else {
                return Ok(());
            };
            self.poll_one(id)?;
            let polls = self.inner.lock().expect("sched").polls;
            if polls > CAP {
                return Err(format!(
                    "scheduler exceeded {CAP} polls\n{}",
                    self.trace().join("\n")
                ));
            }
        }
    }

    fn flush(&self) {
        let mut inner = self.inner.lock().expect("sched");
        let inbox = std::mem::take(&mut inner.inbox);
        inner.tasks.extend(inbox);
    }

    fn pick(&self) -> Option<usize> {
        let mut inner = self.inner.lock().expect("sched");
        let mut ids: Vec<usize> = inner
            .tasks
            .iter()
            .enumerate()
            .filter(|(_, task)| task.runnable && !task.done && task.fut.is_some())
            .map(|(index, _)| index)
            .collect();
        if ids.is_empty() {
            return None;
        }
        ids.sort_by(|&left, &right| {
            inner.tasks[left]
                .name
                .cmp(&inner.tasks[right].name)
                .then(left.cmp(&right))
        });
        let choice = if let Some(tape) = inner.tape.clone() {
            if inner.tape_i < tape.len() {
                let choice = tape[inner.tape_i];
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
        Some(ids[(choice as usize) % ids.len()])
    }

    fn poll_one(&self, id: usize) -> Result<(), String> {
        let (name, mut fut) = {
            let mut inner = self.inner.lock().expect("sched");
            for (index, task) in inner.tasks.iter_mut().enumerate() {
                if index != id && task.needs_resume {
                    task.saw_other = true;
                }
            }
            let (resume, saw) = inner
                .tasks
                .get(id)
                .map(|task| (task.needs_resume, task.saw_other))
                .ok_or_else(|| format!("scheduler missing task {id}"))?;
            if resume && saw {
                inner.preempted = true;
            }
            {
                let task = inner
                    .tasks
                    .get_mut(id)
                    .ok_or_else(|| format!("scheduler missing task {id}"))?;
                task.needs_resume = false;
                task.saw_other = false;
                task.poked = false;
            }
            let name = inner.tasks[id].name.clone();
            let fut = inner.tasks[id]
                .fut
                .take()
                .ok_or_else(|| format!("scheduler polled finished task {name}"))?;
            inner.yielding = false;
            inner.polling = true;
            inner.polls = inner.polls.saturating_add(1);
            inner.trace.push(format!("poll {name}"));
            (name, fut)
        };
        let waker = Waker::from(Arc::new(TaskWake {
            inner: self.inner.clone(),
            id,
        }));
        let mut cx = Context::from_waker(&waker);
        let polled = fut.as_mut().poll(&mut cx);
        let mut fut = Some(fut);
        {
            let mut inner = self.inner.lock().expect("sched");
            inner.polling = false;
            let yielding = inner.yielding;
            let poked = inner.tasks[id].poked;
            let task = &mut inner.tasks[id];
            match polled {
                Poll::Ready(()) => {
                    task.done = true;
                    task.runnable = false;
                    task.needs_resume = false;
                }
                Poll::Pending if yielding => {
                    task.fut = fut.take();
                    task.runnable = true;
                    task.needs_resume = true;
                }
                Poll::Pending if poked => {
                    task.fut = fut.take();
                    task.runnable = true;
                    task.poked = false;
                }
                Poll::Pending => {
                    task.fut = fut.take();
                    task.runnable = false;
                }
            }
        }
        // Drop outside the scheduler lock. The drop can wake another task,
        // and that waker locks the scheduler.
        drop(fut);
        let mut inner = self.inner.lock().expect("sched");
        let _ = name;
        let inbox = std::mem::take(&mut inner.inbox);
        inner.tasks.extend(inbox);
        Ok(())
    }
}

fn switch_index(tasks: &[Task], ids: &[usize]) -> u64 {
    let waiting = ids.iter().any(|&index| tasks[index].needs_resume);
    if waiting && let Some(pos) = ids.iter().position(|&index| !tasks[index].needs_resume) {
        return pos as u64;
    }
    0
}

fn pct_index(inner: &mut Inner, ids: &[usize]) -> u64 {
    let width = (ids.len() as u64).max(1);
    if inner.rng.below(width) == 0 {
        let pos = inner.rng.below(width) as usize;
        let index = ids[pos];
        let next = inner.rng.next();
        inner.tasks[index].priority = next;
    }
    let (best, _) = ids
        .iter()
        .enumerate()
        .max_by_key(|(pos, index)| (inner.tasks[**index].priority, std::cmp::Reverse(*pos)))
        .expect("runnable set");
    best as u64
}

struct TaskWake {
    inner: Arc<Mutex<Inner>>,
    id: usize,
}

impl Wake for TaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut inner = self.inner.lock().expect("sched");
        if let Some(task) = inner.tasks.get_mut(self.id) {
            if task.done {
                return;
            }
            task.poked = true;
            task.runnable = true;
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
        self.inner.lock().expect("sched").timers.push(waker);
    }

    fn wake(&self) {
        self.wake_timers();
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let deadline = self.clock.now() + chrono::Duration::seconds(duration_secs(duration));
        let clock = self.clock.clone();
        let inner = self.inner.clone();
        Box::pin(async move {
            std::future::poll_fn(|cx| {
                if clock.now() >= deadline {
                    return Poll::Ready(());
                }
                inner.lock().expect("sched").timers.push(cx.waker().clone());
                Poll::Pending
            })
            .await;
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
