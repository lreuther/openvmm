// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Asynchronous signals.

use crate::AbortReason;
use crate::ChannelId;
use crate::FatalError;
use crate::wake::WakeList;
use crate::wake::register;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;

/// The maximum number of queued signals that the peer can cause.
const MAX_QUEUED: usize = 256;

/// An event that is independent of send and receive operations.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Signal {
    /// The peer aborted the transfer.
    PeerAbort {
        /// The reason of the peer.
        reason: AbortReason,
    },
    /// The peer sent a signal.
    Peer {
        /// The code that the peer passed.
        code: u32,
        /// The payload that the peer passed.
        payload: Vec<u8>,
    },
    /// The peer could not process a message of this node.
    ChannelRejected {
        /// The channel.
        channel: ChannelId,
        /// The code that the peer passed.
        code: u32,
    },
    /// The instance failed.
    Failed {
        /// The error.
        error: Arc<FatalError>,
    },
}

/// Queues signals until a receiver takes them.
#[derive(Default)]
pub(crate) struct SignalQueue(Mutex<QueueState>);

#[derive(Default)]
struct QueueState {
    signals: VecDeque<Signal>,
    dropped: u64,
    closed: bool,
    wakers: Vec<Waker>,
}

impl SignalQueue {
    /// Queues a signal that must not be lost. The instance sends each kind at
    /// most once.
    pub fn send_critical(&self, signal: Signal) {
        self.push(signal, usize::MAX);
    }

    /// Queues a signal, or drops it if the queue is full.
    pub fn send(&self, signal: Signal) {
        self.push(signal, MAX_QUEUED);
    }

    fn push(&self, signal: Signal, limit: usize) {
        let mut wakes = WakeList::new();
        let mut state = self.0.lock();
        if state.signals.len() >= limit {
            state.dropped += 1;
            let dropped = state.dropped;
            drop(state);
            tracelimit::warn_ratelimited!(dropped, "signal queue is full, dropped a signal");
            return;
        }
        state.signals.push_back(signal);
        wakes.extend(state.wakers.drain(..));
    }

    /// Ends the queue after the signals that it contains.
    pub fn close(&self) {
        let mut wakes = WakeList::new();
        let mut state = self.0.lock();
        state.closed = true;
        wakes.extend(state.wakers.drain(..));
    }
}

/// Receives the signals of an instance.
///
/// Each signal is delivered once. If there are several receivers, one of them
/// gets it.
#[derive(Clone)]
pub struct SignalReceiver(pub(crate) Arc<SignalQueue>);

impl SignalReceiver {
    /// Waits for the next signal. Returns `None` after the instance ended and
    /// all signals were delivered.
    pub async fn recv(&mut self) -> Option<Signal> {
        poll_fn(|cx| {
            let mut state = self.0.0.lock();
            if let Some(signal) = state.signals.pop_front() {
                return Poll::Ready(Some(signal));
            }
            if state.closed {
                return Poll::Ready(None);
            }
            register(&mut state.wakers, cx.waker());
            Poll::Pending
        })
        .await
    }
}
