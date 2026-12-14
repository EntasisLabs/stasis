//! Spawn and timer seam.
//!
//! The runtime starts a few tasks itself: the concurrent-pattern `JoinSet`,
//! the grapheme `spawn_blocking` plus timeout, and the in-flight lease renew
//! loop. Production leaves this unset and those calls go to Tokio, which is
//! the previous behavior. A simulation installs a [`SeamHook`] so the same
//! calls are tasks on a single-threaded, seed-ordered scheduler.
//!
//! The public pipeline and engine APIs are unchanged. Nothing is installed
//! unless a test does it.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::domain::errors::{Result, StasisError};

thread_local! {
    static HOOK: RefCell<Option<Arc<dyn SeamHook>>> = const { RefCell::new(None) };
}

/// Installed by the sim for the duration of a run. Drop restores the previous hook.
pub struct SeamGuard {
    prev: Option<Arc<dyn SeamHook>>,
}

impl Drop for SeamGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        HOOK.with(|slot| *slot.borrow_mut() = prev);
    }
}

pub fn installed() -> bool {
    HOOK.with(|slot| slot.borrow().is_some())
}

pub fn install(hook: Arc<dyn SeamHook>) -> SeamGuard {
    let prev = HOOK.with(|slot| slot.borrow_mut().replace(hook));
    SeamGuard { prev }
}

fn current() -> Option<Arc<dyn SeamHook>> {
    HOOK.with(|slot| slot.borrow().clone())
}

/// Object-safe view of the sim scheduler. Tokio is the default when this is unset.
pub trait SeamHook: Send + Sync {
    fn spawn_unit(&self, name: &str, fut: Pin<Box<dyn Future<Output = ()> + Send>>);
    fn note_yield(&self);
    fn park_timer(&self, waker: std::task::Waker);
    fn wake(&self);
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>>;
    fn race_blocking(
        &self,
        timeout: Duration,
        work: Box<dyn FnOnce() + Send>,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<(), String>> + Send>>;
}

/// One cooperative suspension. With no hook installed this is ready immediately,
/// so production futures do not gain an extra poll.
pub struct CoopYield {
    passed: bool,
}

pub fn coop_yield() -> CoopYield {
    CoopYield { passed: false }
}

impl Future for CoopYield {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if self.passed {
            return Poll::Ready(());
        }
        self.passed = true;
        if let Some(hook) = current() {
            hook.note_yield();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}

/// `true` when a sim scheduler accepted `fut`. Otherwise the caller uses Tokio.
pub fn spawn_detached<F>(name: &str, fut: F) -> bool
where
    F: Future<Output = ()> + Send + 'static,
{
    let Some(hook) = current() else {
        return false;
    };
    hook.spawn_unit(name, Box::pin(fut));
    true
}

pub async fn sleep(duration: Duration) {
    if let Some(hook) = current() {
        hook.sleep(duration).await;
    } else {
        tokio::time::sleep(duration).await;
    }
}

/// Join every future. Unset, this is a Tokio `JoinSet` (completion order).
/// The concurrent-pattern caller sorts by branch id, so that order is not
/// part of the result. A sim hook polls the futures on its own scheduler.
pub async fn join_spawned<T, F>(futs: Vec<F>) -> Result<Vec<T>>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + Unpin + 'static,
{
    if let Some(hook) = current() {
        let mut slots = Vec::with_capacity(futs.len());
        for _ in 0..futs.len() {
            slots.push(None);
        }
        return JoinOn {
            hook,
            slots: Arc::new(Mutex::new(slots)),
            notify: Arc::new(Mutex::new(None)),
            futs: futs
                .into_iter()
                .map(|fut| Box::pin(fut) as Pin<Box<dyn Future<Output = Result<T>> + Send>>)
                .collect(),
            started: false,
        }
        .await;
    }
    join_tokio(futs).await
}

async fn join_tokio<T, F>(futs: Vec<F>) -> Result<Vec<T>>
where
    F: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let mut join_set = tokio::task::JoinSet::new();
    for fut in futs {
        join_set.spawn(fut);
    }
    let mut results = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        let value = joined.map_err(|err| {
            StasisError::PortFailure(format!("concurrent pattern join failure: {err}"))
        })??;
        results.push(value);
    }
    Ok(results)
}

struct JoinOn<T> {
    hook: Arc<dyn SeamHook>,
    slots: Arc<Mutex<Vec<Option<Result<T>>>>>,
    notify: Arc<Mutex<Option<std::task::Waker>>>,
    futs: Vec<Pin<Box<dyn Future<Output = Result<T>> + Send>>>,
    started: bool,
}

impl<T: Send + Unpin + 'static> Future for JoinOn<T> {
    type Output = Result<Vec<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        {
            let mut notify = this.notify.lock().expect("join notify");
            *notify = Some(cx.waker().clone());
        }
        if !this.started {
            this.started = true;
            let pending: Vec<_> = this.futs.drain(..).enumerate().collect();
            for (index, fut) in pending {
                let slots = this.slots.clone();
                let notify = this.notify.clone();
                this.hook.spawn_unit(
                    "join",
                    Box::pin(async move {
                        let value = fut.await;
                        slots.lock().expect("join slots")[index] = Some(value);
                        if let Some(waker) = notify.lock().expect("join notify").as_ref() {
                            waker.wake_by_ref();
                        }
                    }),
                );
            }
            if this.slots.lock().expect("join slots").is_empty() {
                return Poll::Ready(Ok(Vec::new()));
            }
            return Poll::Pending;
        }
        let mut guard = this.slots.lock().expect("join slots");
        if guard.iter().any(|slot| slot.is_none()) {
            return Poll::Pending;
        }
        let mut results = Vec::with_capacity(guard.len());
        for slot in guard.iter_mut() {
            match slot.take() {
                Some(Ok(value)) => results.push(value),
                Some(Err(err)) => return Poll::Ready(Err(err)),
                None => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(results))
    }
}

/// `spawn_blocking` raced with a timeout. Unset, this is Tokio. A sim hook
/// schedules the closure and the deadline on the sim clock.
#[cfg(not(target_arch = "wasm32"))]
pub async fn blocking_timeout<T, F>(limit: Duration, work: F) -> std::result::Result<T, BlockFail>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    if let Some(hook) = current() {
        let slot = Arc::new(Mutex::new(None));
        let capture = slot.clone();
        let boxed: Box<dyn FnOnce() + Send> = Box::new(move || {
            *capture.lock().expect("blocking slot") = Some(work());
        });
        return match hook.race_blocking(limit, boxed).await {
            Ok(()) => Ok(slot
                .lock()
                .expect("blocking slot")
                .take()
                .expect("blocking work finished")),
            Err(message) if message == "timeout" => Err(BlockFail::Timeout),
            Err(message) => Err(BlockFail::Join(message)),
        };
    }
    let handle = tokio::task::spawn_blocking(work);
    match tokio::time::timeout(limit, handle).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(err)) => Err(BlockFail::Join(err.to_string())),
        Err(_elapsed) => Err(BlockFail::Timeout),
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug)]
pub enum BlockFail {
    Timeout,
    Join(String),
}
