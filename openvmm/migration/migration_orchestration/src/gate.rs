// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! One-time events that connect the parts of a migration.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::task::Poll;
use std::task::Waker;

/// An event that happens at most once. The gate never closes again.
///
/// Only the decisions open the gates that start a part of the blackout. The
/// tasks report what they did, and wait for a gate.
#[derive(Debug, Default)]
pub struct Gate(Mutex<Waiters>);

/// The state of a gate. The lock is released before any waker runs.
#[derive(Debug, Default)]
struct Waiters {
    open: bool,
    next: u64,
    wakers: BTreeMap<u64, Waker>,
}

impl Waiters {
    /// Returns the tasks to wake.
    fn open(&mut self) -> BTreeMap<u64, Waker> {
        self.open = true;
        std::mem::take(&mut self.wakers)
    }

    /// `id` identifies the waiting task, and is set by the first call.
    fn poll(&mut self, id: &mut Option<u64>, waker: &Waker) -> Poll<()> {
        if self.open {
            return Poll::Ready(());
        }
        let id = *id.get_or_insert_with(|| {
            self.next += 1;
            self.next
        });
        self.wakers.insert(id, waker.clone());
        Poll::Pending
    }
}

impl Gate {
    pub fn open(&self) {
        let wakers = self.0.lock().open();
        for waker in wakers.into_values() {
            waker.wake();
        }
    }

    pub fn is_open(&self) -> bool {
        self.0.lock().open
    }

    /// Waits until the gate is open.
    pub async fn wait(&self) {
        struct Waiter<'a>(&'a Gate, Option<u64>);
        impl Drop for Waiter<'_> {
            fn drop(&mut self) {
                if let Some(id) = self.1 {
                    self.0.0.lock().wakers.remove(&id);
                }
            }
        }
        let mut waiter = Waiter(self, None);
        poll_fn(|cx| self.0.lock().poll(&mut waiter.1, cx.waker())).await
    }
}

/// Returns `count` closed gates.
pub fn gates(count: usize) -> Vec<Gate> {
    std::iter::repeat_with(Gate::default).take(count).collect()
}

/// Waits until all gates are open.
pub async fn all_open(gates: &[Gate]) {
    for gate in gates {
        gate.wait().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use pal_async::async_test;
    use test_with_tracing::test;

    #[async_test]
    async fn an_open_gate_stays_open() {
        let gate = Gate::default();
        assert!(gate.wait().now_or_never().is_none());
        // A task that does not wait any more leaves nothing.
        assert!(gate.0.lock().wakers.is_empty());
        gate.open();
        gate.open();
        gate.wait().await;
        gate.wait().await;
    }
}

// `loom` does not work with `test_with_tracing`.
// xtask-fmt allow-target-arch dependency
#[cfg(all(test, target_arch = "x86_64"))]
mod model {
    use super::Waiters;
    use loom::sync::Arc;
    use loom::sync::Mutex;
    use std::future::poll_fn;
    use tracing::subscriber::NoSubscriber;

    /// `loom` runs the test with all interleavings of the threads that have few
    /// involuntary switches. If a wakeup is lost, it reports a deadlock.
    #[test]
    fn loom_no_wakeup_is_lost() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(3);
        let model = || {
            let gate = Arc::new(Mutex::new(Waiters::default()));
            let waiters = [(); 2].map(|()| {
                let gate = gate.clone();
                loom::thread::spawn(move || {
                    let mut id = None;
                    loom::future::block_on(poll_fn(|cx| {
                        gate.lock().unwrap().poll(&mut id, cx.waker())
                    }));
                })
            });
            let wakers = gate.lock().unwrap().open();
            for waker in wakers.into_values() {
                waker.wake();
            }
            for waiter in waiters {
                waiter.join().unwrap();
            }
        };
        // If all tests share a process, there can be a subscriber. It does not support
        // the threads of `loom`.
        tracing::subscriber::with_default(NoSubscriber::new(), || builder.check(model));
    }
}
