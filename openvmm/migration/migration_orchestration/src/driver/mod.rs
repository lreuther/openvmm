// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the operations that the cores request.
//!
//! All operations are futures on one thread, and the cores handle one event at a
//! time. An action never waits, so a slow operation cannot delay a decision.

pub mod destination;
mod link;
pub mod source;

use crate::session::CONNECTION_STEP;
use crate::session::Session;
use futures::FutureExt;
use futures::future::BoxFuture;
use mesh::CancelContext;
use openvmm_defs::migration::MigrationError;
use parking_lot::Mutex;
use std::time::Duration;
use std::time::Instant;
use unicycle::FuturesUnordered;

/// The operations of a node that are running.
struct Operations<'a, E>(FuturesUnordered<BoxFuture<'a, Result<E, MigrationError>>>);

impl<'a, E> Operations<'a, E> {
    fn new() -> Self {
        Self(FuturesUnordered::new())
    }

    fn start(&mut self, operation: impl 'a + Future<Output = Result<E, MigrationError>> + Send) {
        self.0.push(Box::pin(operation));
    }

    /// Ends all operations. The effect of a request that another component
    /// already received remains.
    fn clear(&mut self) {
        self.0 = FuturesUnordered::new();
    }

    /// Returns the next result. Never returns if no operation is running.
    async fn next(&mut self) -> Result<E, MigrationError> {
        match self.0.next().await {
            Some(result) => result,
            None => std::future::pending().await,
        }
    }

    /// Runs the operations until `done` completes, one of them fails, or the
    /// limit is reached. Ignores their results.
    async fn run_until(&mut self, done: impl Future<Output = ()>, limit: Duration) {
        let operations = async { while self.next().await.is_ok() {} };
        let either = std::pin::pin!(async {
            futures::select_biased! {
                () = done.fuse() => {}
                () = operations.fuse() => {}
            }
        });
        let _ = CancelContext::new()
            .with_timeout(limit)
            .until_cancelled(either)
            .await;
    }
}

/// The tasks of the units. They end by themselves.
struct UnitTasks<'a>(FuturesUnordered<BoxFuture<'a, ()>>);

impl<'a> UnitTasks<'a> {
    fn new() -> Self {
        Self(FuturesUnordered::new())
    }

    fn start(&mut self, task: impl 'a + Future<Output = ()> + Send) {
        self.0.push(Box::pin(task));
    }

    /// Runs the tasks until all have ended.
    async fn ended(&mut self) {
        while self.0.next().await.is_some() {}
    }

    /// Runs the tasks. Never returns.
    async fn run(&mut self) -> std::convert::Infallible {
        self.ended().await;
        std::future::pending().await
    }
}

/// The first error of the attempt. Later ones are consequences of it.
#[derive(Default)]
struct FirstError(Mutex<Option<MigrationError>>);

impl FirstError {
    fn record(&self, error: MigrationError) {
        self.0.lock().get_or_insert(error);
    }

    fn get(&self) -> MigrationError {
        self.0.lock().clone().expect("only after a failure")
    }
}

/// The time limits for what the other node does.
struct Limits {
    /// The limit of the complete setup, until it is done.
    setup: Option<Instant>,
    /// What this node waits for, and since when.
    step: Option<&'static str>,
    start: Option<Instant>,
}

impl Limits {
    /// Starts the limit of the setup.
    fn new(session: &Session) -> Self {
        Self {
            setup: Some(Instant::now() + session.timeouts().setup),
            step: Some(CONNECTION_STEP),
            start: None,
        }
    }

    /// Sets what this node waits for. The limit starts if this is something new.
    fn wait_for(&mut self, step: Option<&'static str>) {
        if self.step != step {
            self.step = step;
            self.start = step.map(|_| Instant::now());
        }
    }

    fn setup_done(&mut self) {
        self.setup = None;
    }

    /// Returns an error when a limit is reached. The limit of a step starts again
    /// with each content of the VM.
    async fn expired(&self, session: &Session) -> MigrationError {
        loop {
            let step = self.start.map(|start| {
                let start = start.max(session.last_activity());
                start + session.timeouts().step
            });
            let Some(deadline) = [self.setup, step].into_iter().flatten().min() else {
                return std::future::pending().await;
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                CancelContext::new()
                    .with_timeout(remaining)
                    .cancelled()
                    .await;
                continue;
            }
            let name = self.step.unwrap_or("setup");
            return if self.setup == Some(deadline) {
                session.setup_timed_out(name)
            } else {
                session.step_timed_out(name)
            };
        }
    }
}
