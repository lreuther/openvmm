// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A limit for the requests of a device, so that the device can stop quickly.

use super::MigrationPhase;
use super::OnPhaseFailure;
use super::PhaseCompletionReport;
use super::PhaseContract;
use inspect::Inspect;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;
use std::time::Instant;

/// How many requests each queue can have in progress shortly before the blackout.
const BEFORE_BLACKOUT: usize = 4;
const NO_LIMIT: usize = usize::MAX;
/// How long the device can need until it is below the limit.
const PREPARATION: Duration = Duration::from_secs(5);
/// How long the I/O of the guest can be slower. If the blackout does not follow in this time,
/// the guest needs its full speed again. Other devices can also need [`PREPARATION`], and the
/// limit must not end directly before the VM stops.
const DURATION: Duration = Duration::from_secs(10);

/// Limits how many requests of a device are in progress.
///
/// The more requests are in progress, the longer the device, or its disk, needs to complete
/// them when the VM has stopped. In [`MigrationPhase::PrepareForBlackout`], each queue accepts
/// new requests only below the limit. The guest continues, but its I/O can be slower. The limit
/// ends after 10 seconds, even if the VM does not stop until then.
#[derive(Debug, Clone)]
pub struct RequestLimit(Arc<State>);

#[derive(Debug)]
struct State {
    limit: AtomicUsize,
    /// When the limit started.
    start: Mutex<Option<Instant>>,
    /// How many requests of each queue are in progress.
    in_progress: Vec<AtomicUsize>,
    /// Waits until all queues are below the limit.
    report: Mutex<Option<PhaseCompletionReport>>,
}

/// The part of a [`RequestLimit`] that belongs to a queue. If this is dropped, the queue has no
/// requests any more.
#[derive(Debug)]
pub struct QueueRequestLimit {
    state: Arc<State>,
    index: usize,
}

impl RequestLimit {
    /// Creates the limit for a number of queues.
    pub fn new(queues: usize) -> Self {
        Self(Arc::new(State {
            limit: NO_LIMIT.into(),
            start: Mutex::new(None),
            in_progress: (0..queues).map(|_| AtomicUsize::new(0)).collect(),
            report: Mutex::new(None),
        }))
    }

    /// Returns the part of a queue.
    pub fn queue(&self, index: usize) -> QueueRequestLimit {
        assert!(index < self.0.in_progress.len());
        QueueRequestLimit {
            state: self.0.clone(),
            index,
        }
    }

    /// The phases that the device has to pass to [`Self::enter_migration_phase`].
    pub fn phases() -> Vec<PhaseContract> {
        [
            MigrationPhase::PrepareForBlackout,
            MigrationPhase::MigrationEnded,
        ]
        .map(|phase| PhaseContract {
            phase,
            limit: PREPARATION,
            // The blackout is only longer without the limit.
            on_failure: OnPhaseFailure::Continue,
        })
        .into()
    }

    /// Changes the limit as the phase needs it. Reports when no queue exceeds it any more.
    pub fn enter_migration_phase(&self, phase: MigrationPhase, report: PhaseCompletionReport) {
        // The last phase ends without a result.
        let mut current = self.0.report.lock();
        *current = None;
        match phase {
            MigrationPhase::PrepareForBlackout => {
                *current = Some(report);
                *self.0.start.lock() = Some(Instant::now());
                self.0.limit.store(BEFORE_BLACKOUT, SeqCst);
                drop(current);
                self.0.report_if_below();
            }
            MigrationPhase::VmResumed { .. } => report.report_success(),
            MigrationPhase::MigrationEnded => {
                self.0.limit.store(NO_LIMIT, SeqCst);
                report.report_success();
            }
        }
    }
}

impl State {
    /// Returns the limit, if there is one now.
    ///
    /// The limit can end without a wakeup of the queues. A request that it has delayed waits for
    /// one that is in progress.
    fn limit(&self) -> Option<usize> {
        let limit = self.limit.load(SeqCst);
        // The common case.
        if limit == NO_LIMIT {
            return None;
        }
        let start = *self.start.lock();
        start
            .is_some_and(|start| start.elapsed() < DURATION)
            .then_some(limit)
    }

    fn report_if_below(&self) {
        let Some(limit) = self.limit() else {
            return;
        };
        let mut report = self.report.lock();
        let below = |queue: &AtomicUsize| queue.load(SeqCst) <= limit;
        if self.in_progress.iter().all(below)
            && let Some(report) = report.take()
        {
            report.report_success();
        }
    }
}

impl QueueRequestLimit {
    /// Returns how many requests can be in progress. `maximum` is the value without a limit.
    pub fn requests(&self, maximum: usize) -> usize {
        self.state
            .limit()
            .map_or(maximum, |limit| limit.min(maximum))
    }

    /// The queue calls this after each change of the number of its requests in progress.
    pub fn set_in_progress(&self, requests: usize) {
        self.state.in_progress[self.index].store(requests, SeqCst);
        self.state.report_if_below();
    }
}

impl Drop for QueueRequestLimit {
    fn drop(&mut self) {
        self.set_in_progress(0);
    }
}

impl Inspect for RequestLimit {
    fn inspect(&self, req: inspect::Request<'_>) {
        Inspect::inspect(&self.0.limit(), req);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migration::PhaseCompletion;
    use crate::migration::PhaseFailure;
    use futures::FutureExt;
    use test_with_tracing::test;

    fn enter(limit: &RequestLimit, phase: MigrationPhase) -> PhaseCompletion {
        let (report, completion) = PhaseCompletionReport::new();
        limit.enter_migration_phase(phase, report);
        completion
    }

    #[test]
    fn preparation_ends_when_no_queue_has_too_many_requests() {
        let limit = RequestLimit::new(3);
        let queues = [limit.queue(0), limit.queue(1)];
        queues[0].set_in_progress(10);
        queues[1].set_in_progress(5);
        assert_eq!(queues[0].requests(256), 256);

        let mut prepared = Box::pin(enter(&limit, MigrationPhase::PrepareForBlackout).wait());
        assert_eq!(queues[0].requests(256), 4);
        assert_eq!(queues[0].requests(2), 2);
        queues[0].set_in_progress(4);
        assert!((&mut prepared).now_or_never().is_none());
        // The guest closes the queue.
        let [first, second] = queues;
        drop(second);
        prepared.now_or_never().unwrap().unwrap();

        // The device undoes this for a VM that stays.
        let ended = enter(&limit, MigrationPhase::MigrationEnded);
        ended.wait().now_or_never().unwrap().unwrap();
        assert_eq!(first.requests(256), 256);
    }

    #[test]
    fn limit_ends_if_the_vm_does_not_stop() {
        let limit = RequestLimit::new(1);
        let queue = limit.queue(0);
        let _prepared = enter(&limit, MigrationPhase::PrepareForBlackout);
        *limit.0.start.lock() = Instant::now().checked_sub(DURATION / 2);
        assert_eq!(queue.requests(256), 4);
        *limit.0.start.lock() = Instant::now().checked_sub(DURATION);
        assert_eq!(queue.requests(256), 256);
        // The next attempt starts from the beginning.
        let _ = enter(&limit, MigrationPhase::MigrationEnded);
        assert_eq!(queue.requests(256), 256);
        let _prepared = enter(&limit, MigrationPhase::PrepareForBlackout);
        assert_eq!(queue.requests(256), 4);
    }

    #[test]
    fn next_phase_replaces_the_preparation() {
        let limit = RequestLimit::new(1);
        let queue = limit.queue(0);
        queue.set_in_progress(5);
        let prepared = enter(&limit, MigrationPhase::PrepareForBlackout);
        let _ = enter(&limit, MigrationPhase::MigrationEnded);
        let result = prepared.wait().now_or_never().unwrap();
        assert!(matches!(result, Err(PhaseFailure::Replaced)));
        // This does not count for a preparation that has ended.
        queue.set_in_progress(0);
    }
}
