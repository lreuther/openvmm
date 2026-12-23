// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Model checks of the wakeups between threads.
//!
//! `loom` runs each test with all relevant interleavings of the threads that
//! have at most [`PREEMPTIONS`] involuntary switches. If a wakeup is lost, a
//! thread waits forever, and `loom` reports a deadlock.

use super::send::GenerationRequest;
use super::send::SendState;
use super::send::Target;
use crate::ChannelId;
use crate::TransportError;
use crate::wake::WakeList;
use loom::future::block_on;
use loom::sync::Arc;
use loom::sync::Mutex;
use loom::thread;
use std::future::poll_fn;

/// More switches find few additional errors, but take much more time.
const PREEMPTIONS: usize = 3;

fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(PREEMPTIONS);
    builder.check(f);
}

/// The state of a channel, with the same locking as the real one: the lock is
/// released before any waker runs.
struct Shared(Mutex<SendState<()>>);

impl Shared {
    fn new(window: u32) -> Arc<Self> {
        Arc::new(Self(Mutex::new(SendState::new(window))))
    }

    fn with<T>(&self, f: impl FnOnce(&mut SendState<()>, &mut WakeList) -> T) -> T {
        let mut wakes = WakeList::new();
        let mut state = self.0.lock().unwrap();
        f(&mut state, &mut wakes)
    }

    /// Sends a message, which the peer processes immediately. Returns its
    /// generation.
    async fn send(&self) -> Result<u64, TransportError> {
        let commit = loop {
            let mut waiter = None;
            poll_fn(|cx| self.with(|s, wakes| s.poll_reserve(&mut waiter, cx.waker(), wakes)))
                .await?;
            if let Some(commit) = self.with(|s, wakes| s.commit(&mut None, wakes))? {
                break commit;
            }
        };
        self.with(|s, wakes| {
            s.on_wire(commit.sequence);
            s.on_ack(commit.sequence, wakes)
        })
        .unwrap();
        Ok(commit.generation)
    }
}

#[test]
fn loom_waiting_sends_get_released_credits() {
    model(|| {
        let shared = Shared::new(1);
        let senders: Vec<_> = (0..2)
            .map(|_| {
                let shared = shared.clone();
                thread::spawn(move || block_on(shared.send()).unwrap())
            })
            .collect();
        for sender in senders {
            sender.join().unwrap();
        }
        assert_eq!(shared.with(|s, _| s.committed()), 2);
    });
}

/// A send that is cancelled passes on a credit that it was woken for.
#[test]
fn loom_cancelled_send_does_not_keep_a_credit() {
    model(|| {
        let shared = Shared::new(1);
        // The only credit is in use.
        shared.with(|s, wakes| {
            let noop = std::task::Waker::noop();
            assert!(s.poll_reserve(&mut None, noop, wakes).is_ready());
            s.commit(&mut None, wakes).unwrap().unwrap();
            s.on_wire(1);
        });
        let mut waiter = None;
        let result =
            shared.with(|s, wakes| s.poll_reserve(&mut waiter, std::task::Waker::noop(), wakes));
        assert!(result.is_pending());
        let sender = thread::spawn({
            let shared = shared.clone();
            move || block_on(shared.send()).unwrap()
        });
        let peer = thread::spawn({
            let shared = shared.clone();
            move || shared.with(|s, wakes| s.on_ack(1, wakes)).unwrap()
        });
        shared.with(|s, wakes| s.cancel_wait(waiter.unwrap(), wakes));
        sender.join().unwrap();
        peer.join().unwrap();
        assert_eq!(shared.with(|s, _| s.committed()), 2);
    });
}

#[test]
fn loom_send_does_not_enter_an_ended_generation() {
    model(|| {
        let shared = Shared::new(1);
        let sender = thread::spawn({
            let shared = shared.clone();
            move || block_on(shared.send()).unwrap()
        });
        let last_of_old = shared.with(|s, wakes| {
            s.end_generation(0, wakes);
            s.committed()
        });
        shared.with(|s, wakes| s.start_barrier(1, wakes)).unwrap();
        shared.with(|s, wakes| s.open_generation(wakes));
        let generation = sender.join().unwrap();
        assert_eq!(generation, if last_of_old == 0 { 1 } else { 0 });
    });
}

#[test]
fn loom_barrier_notices_the_end_of_its_dependency() {
    model(|| {
        let (dependent, dependency) = (Shared::new(1), Shared::new(1));
        // The owner of the dependency reacts to the request.
        let owner = thread::spawn({
            let dependency = dependency.clone();
            move || {
                let request = block_on(poll_fn(|cx| {
                    dependency.with(|s, _| s.poll_generation_request(None, cx.waker()))
                }))
                .unwrap();
                dependency.with(|s, wakes| s.end_generation(request.end_through, wakes));
            }
        });
        // This message can belong to generation 0. The barrier waits for it
        // only in this case.
        let sender = thread::spawn({
            let dependency = dependency.clone();
            move || {
                let mut waiter = None;
                let result = dependency
                    .with(|s, wakes| s.poll_reserve(&mut waiter, std::task::Waker::noop(), wakes));
                if result.is_ready()
                    && let Some(commit) = dependency
                        .with(|s, wakes| s.commit(&mut None, wakes))
                        .unwrap()
                {
                    dependency
                        .with(|s, wakes| {
                            s.on_wire(commit.sequence);
                            s.on_ack(commit.sequence, wakes)
                        })
                        .unwrap();
                }
            }
        });

        dependent
            .with(|s, wakes| s.start_barrier(1, wakes))
            .unwrap();
        let request = GenerationRequest {
            end_through: 0,
            requested_by: ChannelId(1),
        };
        dependency.with(|s, wakes| s.request_generation_end(request, wakes));
        let mut waiter = None;
        block_on(poll_fn(|cx| {
            dependency.with(|s, _| s.poll_reached(Target::Generation(0), &mut waiter, cx.waker()))
        }))
        .unwrap();
        dependent.with(|s, wakes| s.open_generation(wakes));

        // All messages of generation 0 are processed.
        dependency.with(|s, _| {
            let cutoff = Target::Cutoff(s.cutoff());
            let result = s.poll_reached(cutoff, &mut None, std::task::Waker::noop());
            assert!(result.is_ready());
        });
        owner.join().unwrap();
        sender.join().unwrap();
    });
}
