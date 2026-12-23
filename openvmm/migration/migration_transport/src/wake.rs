// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Deferred wakeups.

use smallvec::SmallVec;
use std::task::Waker;

/// Wakers that are called when the list is dropped.
///
/// Declare the list before a lock guard. The guard is then dropped first, so no
/// waker runs while the lock is held.
#[derive(Default)]
pub(crate) struct WakeList(SmallVec<[Waker; 4]>);

impl WakeList {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, waker: Waker) {
        self.0.push(waker);
    }
}

impl Extend<Waker> for WakeList {
    fn extend<T: IntoIterator<Item = Waker>>(&mut self, iter: T) {
        self.0.extend(iter);
    }
}

impl Drop for WakeList {
    fn drop(&mut self) {
        for waker in self.0.drain(..) {
            waker.wake();
        }
    }
}

/// Adds a waker to `wakers` unless it is already there.
pub(crate) fn register(wakers: &mut Vec<Waker>, waker: &Waker) {
    if !wakers.iter().any(|registered| registered.will_wake(waker)) {
        wakers.push(waker.clone());
    }
}
