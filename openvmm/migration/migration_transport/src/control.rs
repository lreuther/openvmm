// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Queue of the control frames to send.
//!
//! One task sends all control frames, so they have one order. The queue bounds
//! how many control frames can be ahead of another one:
//!
//! - `HELLO` and `CAPABILITIES` go before all other frames.
//! - `ABORT`, `PING` and `PONG` have their own buffers and go next.
//! - API calls wait for one of a limited number of slots. They are then served
//!   in FIFO order.
//! - `ACK` has one position in this FIFO order.
//! - All other frames share one position. It moves to the end each time it is
//!   served. These frames keep their own order.
//!
//! Frames that open and close channels must keep their order, so they are never
//! sent as frames of API calls. An API call can overtake a frame that is queued
//! earlier, for example a `CHANNEL_CLOSE` for the same key. `ABORT_CUT` has its
//! own buffer, but also keeps its order, because it refers to these channels.

use crate::backend::BackendError;
use crate::backend::BackendIo;
use crate::backend::ControlReservation;
use crate::buffer::BufferClass;
use crate::buffer::BufferMemory;
use crate::buffer::BufferPool;
use crate::buffer::BufferUsage;
use crate::buffer::HeapMemory;
use crate::buffer::PoolBuffer;
use crate::wake::WakeList;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::header::FrameType;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::OnceLock;
use std::task::Poll;
use std::task::Waker;

/// The number of control frames that have their own buffers.
pub(crate) const RESERVED_BUFFERS: u32 = 4;

/// The maximum number of frames up to and including a control frame, without
/// those that hold a shared buffer and those of API calls. Besides the frames
/// with their own buffers, these are one of the other frames and the frame
/// itself.
pub(crate) const MAX_FRAMES_AHEAD: u32 = RESERVED_BUFFERS + 2;

/// The right to queue one frame for an API call.
pub(crate) type CallPermit = PoolBuffer;

/// The priority of a control frame. Smaller values go first.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Priority {
    Setup,
    Abort,
    Ping,
    Pong,
    Normal,
}

/// The priorities of frames that have their own queue.
const QUEUES: [Priority; 4] = [
    Priority::Setup,
    Priority::Abort,
    Priority::Ping,
    Priority::Pong,
];

/// A control frame that waits for a buffer.
pub(crate) struct Entry {
    pub frame_type: FrameType,
    pub content: Content,
    pub reservation: Option<ControlReservation>,
    _permit: Option<CallPermit>,
}

/// The content of a control frame.
pub(crate) enum Content {
    Payload(Vec<u8>),
    /// The acknowledgements that are pending when the frame is sent.
    Acks,
}

enum Turn {
    Call(Entry),
    Acks(Entry),
    Internal,
}

#[derive(Default)]
struct State {
    urgent: [VecDeque<Entry>; QUEUES.len()],
    turns: VecDeque<Turn>,
    internal: VecDeque<Entry>,
    /// No frames are added. The queued ones are still sent.
    finishing: bool,
    closed: bool,
    waker: Option<Waker>,
}

impl State {
    /// Returns the type of the next frame with the priority `Normal`.
    fn next_normal(&self) -> Option<FrameType> {
        let entry = match self.turns.front()? {
            Turn::Call(entry) | Turn::Acks(entry) => entry,
            Turn::Internal => self.internal.front()?,
        };
        Some(entry.frame_type)
    }

    fn first(&self) -> Option<Priority> {
        QUEUES
            .into_iter()
            .find(|&priority| !self.urgent[priority as usize].is_empty())
            .or_else(|| (!self.turns.is_empty()).then_some(Priority::Normal))
    }
}

pub(crate) struct ControlQueue {
    // Only the slots of this pool are used. Its buffers are empty.
    calls: BufferPool,
    state: Mutex<State>,
    io: OnceLock<Arc<dyn BackendIo>>,
}

impl ControlQueue {
    pub fn new(max_calls: u32) -> Self {
        let region = HeapMemory
            .allocate(BufferClass {
                buffer_size: 0,
                count: max_calls,
                usage: BufferUsage::Control,
            })
            .expect("empty buffers need no memory");
        Self {
            calls: BufferPool::new(region, 0),
            state: Default::default(),
            io: OnceLock::new(),
        }
    }

    /// Returns the number of queued frames.
    pub fn len(&self) -> usize {
        let state = self.state.lock();
        let is_not_internal = |turn: &&Turn| !matches!(turn, Turn::Internal);
        state.urgent.iter().map(VecDeque::len).sum::<usize>()
            + state.turns.iter().filter(is_not_internal).count()
            + state.internal.len()
    }

    /// Sets the backend that new frames are announced to.
    pub fn set_io(&self, io: Arc<dyn BackendIo>) {
        let _ = self.io.set(io);
    }

    /// Waits for the right to queue a frame for an API call.
    ///
    /// A caller that changes state together with the frame gets the permit
    /// first, so that nothing can interrupt it afterwards.
    pub async fn admit(&self) -> Option<CallPermit> {
        self.calls.acquire().await.ok()
    }

    /// Like [`Self::admit`], but does not wait.
    pub fn try_admit(&self) -> Option<CallPermit> {
        self.calls.try_acquire()
    }

    fn entry(&self, message: &ControlMessage<'_>, permit: Option<CallPermit>) -> Entry {
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        let len = message
            .encode(&mut payload)
            .expect("the core creates only valid control messages");
        Entry {
            frame_type: message.frame_type(),
            content: Content::Payload(payload[..len].to_vec()),
            reservation: self.io.get().map(|io| io.reserve_control()),
            _permit: permit,
        }
    }

    fn update(&self, f: impl FnOnce(&mut State)) {
        let mut wakes = WakeList::new();
        let mut state = self.state.lock();
        if !state.closed && !state.finishing {
            f(&mut state);
            wakes.extend(state.waker.take());
        }
    }

    /// Queues a frame for an API call.
    pub fn send_call(&self, permit: CallPermit, message: &ControlMessage<'_>) {
        let entry = self.entry(message, Some(permit));
        self.update(|state| state.turns.push_back(Turn::Call(entry)));
    }

    /// Queues a frame for an API call that must keep its order relative to the
    /// frames of [`Self::send_internal`].
    pub fn send_ordered(&self, permit: CallPermit, message: &ControlMessage<'_>) {
        self.push_internal(self.entry(message, Some(permit)));
    }

    /// Queues a frame that is not the result of an API call.
    ///
    /// A frame that is queued after the frame of an API call is also sent after
    /// it.
    pub fn send_internal(&self, message: &ControlMessage<'_>) {
        self.push_internal(self.entry(message, None));
    }

    /// Queues an `ACK` frame. The caller must not queue another one before this
    /// one is taken.
    ///
    /// It does not wait for the frames that open and close channels, because
    /// there can be many of them.
    pub fn send_acks(&self) {
        let entry = Entry {
            frame_type: FrameType::ACK,
            content: Content::Acks,
            reservation: self.io.get().map(|io| io.reserve_control()),
            _permit: None,
        };
        self.update(|state| state.turns.push_back(Turn::Acks(entry)));
    }

    fn push_internal(&self, entry: Entry) {
        self.update(|state| {
            if state.internal.is_empty() {
                state.turns.push_back(Turn::Internal);
            }
            state.internal.push_back(entry);
        });
    }

    /// Queues a frame that the peer needs before all others.
    pub fn send_setup(&self, message: &ControlMessage<'_>) {
        let entry = self.entry(message, None);
        self.update(|state| state.urgent[Priority::Setup as usize].push_back(entry));
    }

    /// Queues a frame that overtakes all frames except those of the setup.
    pub fn send_urgent(&self, message: &ControlMessage<'_>) {
        let entry = self.entry(message, None);
        let priority = match entry.frame_type {
            FrameType::ABORT => Priority::Abort,
            FrameType::PING => Priority::Ping,
            FrameType::PONG => Priority::Pong,
            frame_type => unreachable!("frame type {frame_type:?} is not urgent"),
        };
        self.update(|state| {
            let queue = &mut state.urgent[priority as usize];
            if priority >= Priority::Ping {
                // Only the last probe matters. This also bounds the queue.
                queue.clear();
            }
            queue.push_back(entry);
        });
    }

    /// Waits until a frame is queued. Returns `None` when the queue is closed.
    async fn wait(&self) -> Option<Priority> {
        poll_fn(|cx| {
            let mut state = self.state.lock();
            if state.closed {
                return Poll::Ready(None);
            }
            if let Some(priority) = state.first() {
                return Poll::Ready(Some(priority));
            }
            if state.finishing {
                return Poll::Ready(None);
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Waits until a frame with a higher priority is queued, or the queue is
    /// closed.
    async fn preempted(&self, priority: Priority) {
        poll_fn(|cx| {
            let mut state = self.state.lock();
            if state.closed || state.first().is_none_or(|first| first < priority) {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    fn take(&self, priority: Priority) -> Option<Entry> {
        let mut state = self.state.lock();
        if priority != Priority::Normal {
            return state.urgent[priority as usize].pop_front();
        }
        match state.turns.pop_front()? {
            Turn::Call(entry) | Turn::Acks(entry) => Some(entry),
            Turn::Internal => {
                let entry = state.internal.pop_front();
                if !state.internal.is_empty() {
                    state.turns.push_back(Turn::Internal);
                }
                entry
            }
        }
    }

    /// Waits for the next frame and a buffer for it. Returns `None` when the
    /// queue is closed.
    pub async fn next(&self, pools: &ControlPools) -> Option<(Entry, PoolBuffer)> {
        loop {
            let priority = self.wait().await?;
            let is_cut = self.state.lock().next_normal() == Some(FrameType::ABORT_CUT);
            let pool = match priority {
                Priority::Abort => &pools.abort,
                Priority::Ping => &pools.ping,
                Priority::Pong => &pools.pong,
                Priority::Normal if is_cut => &pools.abort_cut,
                Priority::Setup | Priority::Normal => &pools.shared,
            };
            let acquire = std::pin::pin!(pool.acquire());
            let preempted = std::pin::pin!(self.preempted(priority));
            let buffer = match futures::future::select(acquire, preempted).await {
                futures::future::Either::Left((buffer, _)) => buffer.ok()?,
                futures::future::Either::Right(_) => continue,
            };
            if let Some(entry) = self.take(priority) {
                if entry.frame_type == FrameType::GOODBYE {
                    self.end();
                }
                return Some((entry, buffer));
            }
        }
    }

    /// Drops all frames and the later ones, because `GOODBYE` is the last frame
    /// of a node. Probes of the peer can still arrive after it.
    fn end(&self) {
        // The entries hold reservations, which must not be dropped under the
        // lock.
        let _dropped = std::mem::replace(
            &mut *self.state.lock(),
            State {
                finishing: true,
                ..Default::default()
            },
        );
    }

    /// Closes the queue after the frames that it contains.
    pub fn finish(&self) {
        let mut wakes = WakeList::new();
        let mut state = self.state.lock();
        state.finishing = true;
        wakes.extend(state.waker.take());
    }

    /// Drops all frames, and those that are queued later.
    pub fn close(&self) {
        self.calls.close();
        let mut wakes = WakeList::new();
        // The entries hold reservations, which must not be dropped under the
        // lock.
        let _state;
        let mut state = self.state.lock();
        wakes.extend(state.waker.take());
        _state = std::mem::replace(
            &mut *state,
            State {
                closed: true,
                ..Default::default()
            },
        );
    }
}

/// Buffers for control frames to send.
pub(crate) struct ControlPools {
    shared: BufferPool,
    abort: BufferPool,
    abort_cut: BufferPool,
    ping: BufferPool,
    pong: BufferPool,
}

impl ControlPools {
    pub fn new(io: &dyn BackendIo, count: u32) -> Result<Self, BackendError> {
        let pool = |count| {
            BufferPool::allocate(
                io.memory(),
                BufferClass {
                    buffer_size: MAX_CONTROL_PAYLOAD as u32,
                    count,
                    usage: BufferUsage::Control,
                },
            )
        };
        Ok(Self {
            shared: pool(count)?,
            abort: pool(1)?,
            abort_cut: pool(1)?,
            ping: pool(1)?,
            pong: pool(1)?,
        })
    }

    pub fn disable_release_hooks(&self) {
        for pool in [
            &self.shared,
            &self.abort,
            &self.abort_cut,
            &self.ping,
            &self.pong,
        ] {
            pool.disable_release_hook();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use migration_transport_protocol::Role;
    use test_with_tracing::test;

    fn pools(count: u32) -> ControlPools {
        let pool = |count| {
            let class = BufferClass {
                buffer_size: 4096,
                count,
                usage: BufferUsage::Control,
            };
            BufferPool::allocate(&HeapMemory, class).unwrap()
        };
        ControlPools {
            shared: pool(count),
            abort: pool(1),
            abort_cut: pool(1),
            ping: pool(1),
            pong: pool(1),
        }
    }

    fn signal(code: u32) -> ControlMessage<'static> {
        ControlMessage::Signal { code, payload: &[] }
    }

    /// Takes the next frame, if there is one, and returns its type and first
    /// byte.
    fn next(queue: &ControlQueue, pools: &ControlPools) -> Option<(FrameType, u8)> {
        let (entry, _buffer) = queue.next(pools).now_or_never()??;
        let Content::Payload(payload) = entry.content else {
            panic!("unexpected acknowledgement")
        };
        Some((entry.frame_type, payload.first().copied().unwrap_or(0)))
    }

    #[test]
    fn calls_alternate_with_internal_frames() {
        let (queue, pools) = (ControlQueue::new(8), pools(8));
        for code in 1..=3 {
            queue.send_internal(&signal(code));
        }
        for code in 11..=13 {
            queue.send_call(queue.try_admit().unwrap(), &signal(code));
        }
        // An internal frame is never sent before an earlier API call.
        queue.send_internal(&signal(4));
        let order: Vec<_> = std::iter::from_fn(|| next(&queue, &pools))
            .map(|(_, code)| code)
            .collect();
        assert_eq!(order, [1, 11, 12, 13, 2, 3, 4]);
    }

    #[test]
    fn nothing_follows_goodbye() {
        let (queue, pools) = (ControlQueue::new(1), pools(8));
        queue.send_internal(&ControlMessage::Goodbye);
        queue.send_acks();
        queue.send_urgent(&ControlMessage::Ping { nonce: 1 });
        assert_eq!(next(&queue, &pools), Some((FrameType::PING, 1)));
        assert_eq!(next(&queue, &pools), Some((FrameType::GOODBYE, 0)));
        queue.send_urgent(&ControlMessage::Pong {
            nonce: 2,
            received: &[],
        });
        queue.send_internal(&signal(3));
        assert!(matches!(queue.next(&pools).now_or_never(), Some(None)));
    }

    #[test]
    fn ordered_calls_do_not_overtake_internal_frames() {
        let (queue, pools) = (ControlQueue::new(1), pools(8));
        for code in 1..=3 {
            queue.send_internal(&signal(code));
        }
        queue.send_ordered(queue.try_admit().unwrap(), &signal(4));
        assert!(queue.try_admit().is_none());
        let order: Vec<_> = std::iter::from_fn(|| next(&queue, &pools))
            .map(|(_, code)| code)
            .collect();
        assert_eq!(order, [1, 2, 3, 4]);
        assert!(queue.try_admit().is_some());
    }

    #[test]
    fn acknowledgements_do_not_wait_for_other_internal_frames() {
        let (queue, pools) = (ControlQueue::new(1), pools(8));
        for code in 1..=100 {
            queue.send_internal(&signal(code));
        }
        queue.send_acks();
        let order: Vec<_> = (0..4)
            .map(|_| queue.next(&pools).now_or_never().unwrap().unwrap())
            .map(|(entry, _buffer)| entry.frame_type)
            .collect();
        assert_eq!(order[..2], [FrameType::SIGNAL, FrameType::ACK]);
        assert_eq!(order[2..], [FrameType::SIGNAL; 2]);
    }

    #[test]
    fn calls_are_limited() {
        let (queue, pools) = (ControlQueue::new(2), pools(8));
        for code in 1..=2 {
            queue.send_call(queue.try_admit().unwrap(), &signal(code));
        }
        assert!(queue.try_admit().is_none());
        let mut waiting = std::pin::pin!(queue.admit());
        assert!(waiting.as_mut().now_or_never().is_none());
        assert!(next(&queue, &pools).is_some());
        assert!(waiting.now_or_never().unwrap().is_some());
    }

    #[test]
    fn urgent_frames_do_not_wait_for_shared_buffers() {
        let (queue, pools) = (ControlQueue::new(8), pools(1));
        let _held = pools.shared.try_acquire().unwrap();
        queue.send_internal(&signal(1));
        let mut waiting = std::pin::pin!(queue.next(&pools));
        assert!(waiting.as_mut().now_or_never().is_none());

        queue.send_urgent(&ControlMessage::Pong {
            nonce: 1,
            received: &[],
        });
        queue.send_urgent(&ControlMessage::Pong {
            nonce: 2,
            received: &[],
        });
        queue.send_urgent(&ControlMessage::Abort { code: 3, text: "" });
        let (entry, _abort_buffer) = waiting.now_or_never().unwrap().unwrap();
        assert_eq!(entry.frame_type, FrameType::ABORT);
        // Only the last PONG is sent.
        assert_eq!(next(&queue, &pools), Some((FrameType::PONG, 2)));
        assert_eq!(next(&queue, &pools), None);
    }

    #[test]
    fn setup_goes_first_and_the_report_of_an_abort_keeps_its_order() {
        let (queue, pools) = (ControlQueue::new(8), pools(3));
        queue.send_internal(&signal(1));
        queue.send_internal(&ControlMessage::AbortCut {
            last: true,
            entries: &[],
        });
        queue.send_internal(&signal(2));
        queue.send_urgent(&ControlMessage::Abort { code: 3, text: "" });
        queue.send_setup(&ControlMessage::Hello {
            min_version: 1,
            max_version: 1,
            role: Role::Source,
            instance_id: "test",
        });
        let mut buffers = Vec::new();
        let mut order = Vec::new();
        while let Some(Some((entry, buffer))) = queue.next(&pools).now_or_never() {
            order.push(entry.frame_type);
            // The report needs none of the shared buffers.
            buffers.push(buffer);
        }
        assert_eq!(
            order,
            [
                FrameType::HELLO,
                FrameType::ABORT,
                FrameType::SIGNAL,
                FrameType::ABORT_CUT,
                FrameType::SIGNAL,
            ]
        );
    }

    #[test]
    fn close_ends_all_waits() {
        let (queue, pools) = (ControlQueue::new(1), pools(1));
        let permit = queue.try_admit().unwrap();
        let mut admit = std::pin::pin!(queue.admit());
        let mut waiting = std::pin::pin!(queue.next(&pools));
        assert!(admit.as_mut().now_or_never().is_none());
        assert!(waiting.as_mut().now_or_never().is_none());
        queue.close();
        assert!(admit.now_or_never().unwrap().is_none());
        assert!(waiting.now_or_never().unwrap().is_none());
        queue.send_call(permit, &signal(1));
        assert!(queue.next(&pools).now_or_never().unwrap().is_none());
    }

    #[test]
    fn finish_sends_the_queued_frames() {
        let (queue, pools) = (ControlQueue::new(1), pools(1));
        queue.send_internal(&signal(1));
        queue.finish();
        queue.send_internal(&signal(2));
        assert_eq!(next(&queue, &pools), Some((FrameType::SIGNAL, 1)));
        assert!(queue.next(&pools).now_or_never().unwrap().is_none());
    }
}
