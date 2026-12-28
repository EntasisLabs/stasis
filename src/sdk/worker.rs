//! Background worker loop.
//!
//! Due times come from the runtime [`Clock`](crate::ports::outbound::runtime::clock::Clock).
//! The idle wait is a sleep of the configured [`std::time::Duration`]. It does not
//! read a wall clock.
use std::time::Duration;

use tokio::sync::watch;

use crate::domain::errors::Result;
use crate::sdk::runtime_sdk::RuntimeSdk;

/// Stops a [`Worker`] after the job it is currently running finishes.
#[derive(Clone)]
pub struct WorkerHandle {
    shutdown: watch::Sender<bool>,
}

impl WorkerHandle {
    /// Ask every worker task to stop leasing new jobs.
    pub fn shutdown(&self) {
        let _ = self.shutdown.send(true);
    }
}

/// `stasis.worker().queues(["default", "payments"]).concurrency(4).run().await`.
pub struct Worker {
    runtime: RuntimeSdk,
    queues: Vec<String>,
    concurrency: usize,
    idle: Duration,
    id_prefix: String,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
}

impl Worker {
    pub(crate) fn new(runtime: RuntimeSdk) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        Self {
            runtime,
            queues: vec!["default".to_string()],
            concurrency: 1,
            idle: Duration::from_secs(1),
            id_prefix: "stasis-worker".to_string(),
            shutdown_tx,
            shutdown_rx,
        }
    }

    pub fn queues<I, S>(mut self, queues: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let queues: Vec<String> = queues.into_iter().map(Into::into).collect();
        if !queues.is_empty() {
            self.queues = queues;
        }
        self
    }

    /// How many loops lease jobs at once. `0` is treated as one.
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    /// How long to wait after a pass that leased nothing.
    pub fn idle_backoff(mut self, idle: Duration) -> Self {
        self.idle = idle;
        self
    }

    /// Worker ids are `{prefix}-0`, `{prefix}-1`, and so on.
    pub fn worker_id(mut self, prefix: impl Into<String>) -> Self {
        self.id_prefix = prefix.into();
        self
    }

    /// Cloneable stop signal. Call it before or while [`Self::run`] is awaiting.
    pub fn handle(&self) -> WorkerHandle {
        WorkerHandle {
            shutdown: self.shutdown_tx.clone(),
        }
    }

    /// Recover stale leases, materialize due cron jobs, lease one job per queue,
    /// publish the outbox, then sleep when nothing was runnable.
    ///
    /// Returns when [`WorkerHandle::shutdown`] is called. The in-flight `process_once`
    /// finishes first.
    ///
    /// Native builds spawn one task per worker. `wasm32` keeps every worker in this
    /// task, because store futures there are not `Send`.
    pub async fn run(self) -> Result<()> {
        #[cfg(target_arch = "wasm32")]
        {
            self.run_here().await
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.run_spawned().await
        }
    }

    #[cfg(target_arch = "wasm32")]
    async fn run_here(mut self) -> Result<()> {
        let ids: Vec<String> = (0..self.concurrency)
            .map(|index| format!("{}-{index}", self.id_prefix))
            .collect();
        loop {
            if *self.shutdown_rx.borrow() {
                break;
            }
            self.runtime.recover_stale().await?;
            if let Some(scheduler) = ids.first() {
                self.runtime.materialize_recurring_now(scheduler).await?;
            }
            let mut worked = false;
            for worker_id in &ids {
                if *self.shutdown_rx.borrow() {
                    break;
                }
                for queue in &self.queues {
                    if self.runtime.process_once(queue, worker_id).await?.is_some() {
                        worked = true;
                    }
                }
            }
            self.runtime.publish_pending_events(100).await?;
            if *self.shutdown_rx.borrow() {
                break;
            }
            if !worked {
                tokio::select! {
                    changed = self.shutdown_rx.changed() => {
                        if changed.is_err() || *self.shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(self.idle) => {}
                }
            }
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn run_spawned(self) -> Result<()> {
        let mut tasks = tokio::task::JoinSet::new();
        // Run recurring materialization and outbox publishing in a single shared
        // housekeeping loop rather than multiplying global sweeps by worker concurrency.
        {
            let runtime = self.runtime.clone();
            let idle = self.idle;
            let scheduler_id = format!("{}-0", self.id_prefix);
            let mut shutdown = self.shutdown_rx.clone();
            tasks.spawn(async move {
                run_housekeeping_loop(runtime, scheduler_id, idle, &mut shutdown).await
            });
        }
        for index in 0..self.concurrency {
            let runtime = self.runtime.clone();
            let queues = self.queues.clone();
            let idle = self.idle;
            let worker_id = format!("{}-{index}", self.id_prefix);
            let mut shutdown = self.shutdown_rx.clone();
            tasks.spawn(
                async move { run_loop(runtime, queues, worker_id, idle, &mut shutdown).await },
            );
        }
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    tasks.abort_all();
                    while tasks.join_next().await.is_some() {}
                    return Err(err);
                }
                Err(err) => {
                    tasks.abort_all();
                    while tasks.join_next().await.is_some() {}
                    return Err(crate::domain::errors::StasisError::PortFailure(format!(
                        "worker stopped: {err}"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
async fn run_housekeeping_loop(
    runtime: RuntimeSdk,
    scheduler_id: String,
    idle: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    loop {
        if *shutdown.borrow() {
            break;
        }
        let materialized = runtime.materialize_recurring_now(&scheduler_id).await?;
        let published = runtime.publish_pending_events(100).await?;
        if *shutdown.borrow() {
            break;
        }
        if materialized == 0 && published == 0 {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(idle) => {}
            }
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
async fn run_loop(
    runtime: RuntimeSdk,
    queues: Vec<String>,
    worker_id: String,
    idle: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    loop {
        if *shutdown.borrow() {
            break;
        }
        let mut worked = false;
        for queue in &queues {
            if *shutdown.borrow() {
                break;
            }
            if runtime.process_once(queue, &worker_id).await?.is_some() {
                worked = true;
            }
        }
        if *shutdown.borrow() {
            break;
        }
        if !worked {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(idle) => {}
            }
        }
    }
    Ok(())
}
