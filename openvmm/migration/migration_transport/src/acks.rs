// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Channels with processed messages that were not reported to the peer.

use crate::ChannelId;
use crate::channel::ChannelShared;
use crate::core::Core;
use crate::sync::receive::AckTime;
use crate::wake::WakeList;
use migration_transport_protocol::control::AckEntry;
use migration_transport_protocol::control::MAX_ACK_ENTRIES;
use pal_async::timer::Instant;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;
use zerocopy::IntoBytes;

/// Collects acknowledgements, so that one frame reports many channels.
#[derive(Default)]
pub(crate) struct AckList(Mutex<State>);

#[derive(Default)]
struct State {
    channels: HashMap<ChannelId, Arc<ChannelShared>>,
    /// A frame is queued. It reports all channels in the list.
    queued: bool,
    /// When to queue a frame.
    deadline: Option<Instant>,
    timer: Option<Waker>,
}

impl AckList {
    /// Adds a channel that has something to report at `time`.
    pub fn add(&self, core: &Core, channel: &Arc<ChannelShared>, time: AckTime) {
        let queue = {
            let mut wakes = WakeList::new();
            let mut state = self.0.lock();
            state
                .channels
                .entry(channel.id())
                .or_insert_with(|| channel.clone());
            match time {
                AckTime::Never => false,
                AckTime::Now => !std::mem::replace(&mut state.queued, true),
                AckTime::At(time) => {
                    if !state.queued && state.deadline.is_none_or(|deadline| time < deadline) {
                        state.deadline = Some(time);
                        wakes.extend(state.timer.take());
                    }
                    false
                }
            }
        };
        if queue {
            core.control.send_acks();
        }
    }

    /// Writes the payload of an `ACK` frame into `payload` and returns its
    /// length. The length is 0 if there is nothing to report.
    pub fn collect(&self, core: &Core, payload: &mut [u8]) -> usize {
        let (channels, queue_next) = {
            let mut state = self.0.lock();
            state.queued = false;
            state.deadline = None;
            let mut channels = std::mem::take(&mut state.channels);
            if channels.len() > MAX_ACK_ENTRIES {
                let rest = channels.keys().skip(MAX_ACK_ENTRIES).copied();
                for id in rest.collect::<Vec<_>>() {
                    let channel = channels.remove(&id).expect("key exists");
                    state.channels.insert(id, channel);
                }
                state.queued = true;
            }
            (channels, state.queued)
        };
        if queue_next {
            core.control.send_acks();
        }
        let mut len = 0;
        for channel in channels.into_values() {
            let Some((id, processed_through)) = channel.take_ack() else {
                continue;
            };
            let entry = AckEntry {
                channel: id.0.into(),
                reserved: 0.into(),
                processed_through: processed_through.into(),
            };
            payload[len..][..size_of::<AckEntry>()].copy_from_slice(entry.as_bytes());
            len += size_of::<AckEntry>();
        }
        len
    }

    /// Queues a frame whenever the deadline of a channel passes.
    pub async fn run_timer(&self, core: &Core) {
        let mut timer = PolledTimer::new(&*core.driver);
        loop {
            poll_fn(|cx| {
                let deadline = {
                    let mut state = self.0.lock();
                    state.timer = Some(cx.waker().clone());
                    state.deadline
                };
                match deadline {
                    Some(deadline) => timer.poll_until(cx, deadline).map(drop),
                    None => Poll::Pending,
                }
            })
            .await;
            let queue = {
                let mut state = self.0.lock();
                let is_due = state.deadline.take_if(|d| *d <= Instant::now()).is_some();
                is_due && !std::mem::replace(&mut state.queued, true)
            };
            if queue {
                core.control.send_acks();
            }
        }
    }

    pub fn clear(&self) {
        let channels = std::mem::take(&mut self.0.lock().channels);
        drop(channels);
    }
}
