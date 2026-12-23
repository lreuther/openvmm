// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Priority queue of frames to send.
//!
//! A backend can use [`SendQueue`] to decide which frames each of its
//! connections sends next. The queue implements the rules that bound the delay
//! of control frames:
//!
//! - A connection takes new frames only when it has written all earlier ones.
//! - Connection 0 sends transport control frames first. While a control frame
//!   is [announced](SendQueue::reserve_control) but not queued, connection 0
//!   starts no other frame.
//! - Frames of `Control`-class channels come next. Control frames cannot starve
//!   them: after a number of consecutive control frames, one of them is sent.
//! - Bulk channels share the connections by deficit round robin in bytes.

use crate::ChannelId;
use crate::ConnectionPolicy;
use crate::backend::BackendError;
use crate::backend::BackendSink;
use crate::backend::ChannelCut;
use crate::backend::CompletionKind;
use crate::backend::CompletionToken;
use crate::backend::ControlGate;
use crate::backend::ControlReservation;
use crate::backend::CutScope;
use crate::backend::FrameClass;
use crate::backend::OutboundFrame;
use crate::backend::SendPermit;
use crate::wake::WakeList;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::Weak;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

/// The number of bytes that a bulk channel may send per round.
const QUANTUM: u64 = 256 * 1024;

/// Configuration of a [`SendQueue`].
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct SendQueueConfig {
    /// The number of connections.
    pub connections: u32,
    /// Which frames can use connection 0.
    pub connection_policy: ConnectionPolicy,
    /// The maximum number of consecutive control frames while a frame of a
    /// `Control`-class channel waits.
    pub control_burst: u32,
    /// The maximum size of a group of small frames.
    pub coalescing_limit: u32,
}

impl SendQueueConfig {
    /// Returns whether connection 0 carries no bulk frames.
    fn is_dedicated(&self) -> bool {
        self.connection_policy == ConnectionPolicy::DedicatedControl && self.connections > 1
    }
}

/// Queues frames and assigns them to connections.
#[derive(Clone)]
pub struct SendQueue(Arc<Shared>);

struct Shared {
    config: SendQueueConfig,
    sink: Arc<dyn BackendSink>,
    gate: ControlGate,
    state: Mutex<State>,
}

struct State {
    control: VecDeque<OutboundFrame>,
    control_class: VecDeque<OutboundFrame>,
    channels: HashMap<ChannelId, ChannelQueue>,
    /// Channels with bulk frames, in the order of the round robin.
    active: VecDeque<ChannelId>,
    /// Consecutive control frames sent while a `Control`-class frame waited.
    burst: u32,
    /// The connections that wait for a frame.
    idle: Vec<Option<Waker>>,
    cut_waiters: Vec<Waker>,
    phase: Phase,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum Phase {
    Open,
    /// The queued frames are still sent.
    Flushing,
    Closed,
}

#[derive(Default)]
struct ChannelQueue {
    bulk: VecDeque<OutboundFrame>,
    deficit: u64,
    cut: Option<CutScope>,
    /// Data frames, request frames and placements.
    data: Progress,
    terminal: Progress,
}

#[derive(Default)]
struct Progress {
    in_progress: u32,
    /// Frames that are sent, but not reported to the sink yet.
    completing: u32,
    transmitted: u64,
}

fn channel_of(token: &CompletionToken) -> Option<ChannelId> {
    match *token {
        CompletionToken::Control => None,
        CompletionToken::Message { channel, .. }
        | CompletionToken::Terminal { channel }
        | CompletionToken::Placement { channel, .. } => Some(channel),
    }
}

fn in_scope(scope: CutScope, token: &CompletionToken) -> bool {
    scope == CutScope::All || !matches!(token, CompletionToken::Terminal { .. })
}

impl ChannelQueue {
    fn progress(&mut self, token: &CompletionToken) -> &mut Progress {
        match token {
            CompletionToken::Terminal { .. } => &mut self.terminal,
            _ => &mut self.data,
        }
    }

    /// Returns whether the sink knows about all frames in `scope`.
    fn is_reported(&self, scope: CutScope) -> bool {
        self.is_idle(scope)
            && self.data.completing == 0
            && (scope == CutScope::DataAndRequests || self.terminal.completing == 0)
    }

    fn is_idle(&self, scope: CutScope) -> bool {
        self.data.in_progress == 0
            && (scope == CutScope::DataAndRequests || self.terminal.in_progress == 0)
    }
}

impl State {
    /// Returns the channel of a frame, if it is bound.
    fn channel_mut(&mut self, token: &CompletionToken) -> Option<&mut ChannelQueue> {
        self.channels.get_mut(&channel_of(token)?)
    }

    fn accepts(&self, token: &CompletionToken) -> bool {
        let is_cut = channel_of(token).is_some_and(|id| {
            let channel = self.channels.get(&id).expect("channel is bound");
            channel.cut.is_some_and(|scope| in_scope(scope, token))
        });
        self.phase == Phase::Open && !is_cut
    }

    fn push(&mut self, config: &SendQueueConfig, frame: OutboundFrame, wakes: &mut WakeList) {
        // Wake one connection per frame. A connection that is not idle looks
        // for new frames on its own.
        let connections = self.idle.len();
        let mut eligible = match frame.class {
            FrameClass::TransportControl => 0..1,
            FrameClass::ControlChannel if config.is_dedicated() => 0..1,
            FrameClass::ControlChannel => 0..connections,
            FrameClass::Bulk if config.is_dedicated() => 1..connections,
            FrameClass::Bulk => 0..connections,
        };
        // Prefer other connections for bulk frames, to keep connection 0 free.
        wakes.extend(if frame.class == FrameClass::Bulk {
            eligible.rev().find_map(|i| self.idle[i].take())
        } else {
            eligible.find_map(|i| self.idle[i].take())
        });

        match frame.class {
            FrameClass::TransportControl => self.control.push_back(frame),
            FrameClass::ControlChannel => self.control_class.push_back(frame),
            FrameClass::Bulk => {
                let id = channel_of(&frame.token).expect("bulk frame has a channel");
                let channel = self.channels.get_mut(&id).expect("channel is bound");
                if channel.bulk.is_empty() {
                    self.active.push_back(id);
                }
                channel.bulk.push_back(frame);
            }
        }
    }

    /// Takes the next frame for a connection. `max_len` limits the size of a
    /// frame that joins a group.
    fn take(
        &mut self,
        config: &SendQueueConfig,
        connection: u32,
        reserved: bool,
        max_len: u64,
    ) -> Option<OutboundFrame> {
        let fits = |frame: &mut OutboundFrame| frame.transfer_len() <= max_len;
        let dedicated = config.is_dedicated();

        if connection == 0 && (reserved || !self.control.is_empty()) {
            let class_waits = !self.control_class.is_empty();
            if !class_waits || self.burst < config.control_burst {
                let frame = self.control.pop_front_if(fits)?;
                self.burst = if class_waits { self.burst + 1 } else { 0 };
                return Some(frame);
            }
        }
        if (connection == 0 || !dedicated) && !self.control_class.is_empty() {
            let frame = self.control_class.pop_front_if(fits)?;
            if connection == 0 {
                self.burst = 0;
            }
            return Some(frame);
        }
        if connection != 0 || !dedicated {
            return self.take_bulk(max_len);
        }
        None
    }

    fn take_bulk(&mut self, max_len: u64) -> Option<OutboundFrame> {
        loop {
            let id = *self.active.front()?;
            let channel = self.channels.get_mut(&id).expect("channel is bound");
            let len = channel.bulk.front()?.transfer_len();
            if channel.deficit < len {
                channel.deficit += QUANTUM;
                self.active.rotate_left(1);
                continue;
            }
            if len > max_len {
                return None;
            }
            channel.deficit -= len;
            let frame = channel.bulk.pop_front();
            if channel.bulk.is_empty() {
                channel.deficit = 0;
                self.active.pop_front();
            }
            return frame;
        }
    }

    /// Removes the queued frames whose token matches.
    fn remove(&mut self, matches: impl Fn(&CompletionToken) -> bool) -> Vec<OutboundFrame> {
        let mut removed = Vec::new();
        let queues = [&mut self.control, &mut self.control_class]
            .into_iter()
            .chain(self.channels.values_mut().map(|channel| &mut channel.bulk));
        for queue in queues {
            let (remove, keep) = queue.drain(..).partition(|frame| matches(&frame.token));
            *queue = keep;
            removed.push(remove);
        }
        self.active.retain(|id| !self.channels[id].bulk.is_empty());
        removed.into_iter().flatten().collect()
    }
}

impl Shared {
    /// Completes frames. Their buffers return to the pools first.
    fn complete(&self, frames: impl IntoIterator<Item = OutboundFrame>, transmitted: bool) {
        for mut frame in frames {
            let token = frame.token;
            let kind = if frame.placement {
                CompletionKind::Placed
            } else {
                CompletionKind::Transmitted
            };
            if transmitted && let Some(permit) = frame.permit.take() {
                SendPermit::consume(permit);
            }
            drop(frame);
            let result = if transmitted {
                Ok(())
            } else {
                Err(BackendError::Aborted)
            };
            self.sink.completed(token, kind, result);
        }
    }
}

impl SendQueue {
    /// Creates a queue that reports to `sink`.
    pub fn new(config: SendQueueConfig, sink: Arc<dyn BackendSink>) -> Self {
        Self(Arc::new_cyclic(|weak: &Weak<Shared>| {
            let weak = weak.clone();
            let gate = ControlGate::new(move || {
                if let Some(shared) = weak.upgrade() {
                    let mut wakes = WakeList::new();
                    wakes.extend(shared.state.lock().idle[0].take());
                }
            });
            Shared {
                config,
                sink,
                gate,
                state: Mutex::new(State {
                    control: VecDeque::new(),
                    control_class: VecDeque::new(),
                    channels: HashMap::new(),
                    active: VecDeque::new(),
                    burst: 0,
                    idle: (0..config.connections).map(|_| None).collect(),
                    cut_waiters: Vec::new(),
                    phase: Phase::Open,
                }),
            }
        }))
    }

    /// Creates the state for a channel.
    pub fn bind(&self, channel: ChannelId) {
        let mut state = self.0.state.lock();
        let previous = state.channels.insert(channel, ChannelQueue::default());
        assert!(previous.is_none(), "channel {channel} is bound twice");
    }

    /// Removes the state of a channel. All its frames must be completed.
    pub fn unbind(&self, channel: ChannelId) {
        let queue = self.0.state.lock().channels.remove(&channel);
        assert!(
            queue.is_none_or(|queue| queue.bulk.is_empty() && queue.is_idle(CutScope::All)),
            "channel {channel} has frames"
        );
    }

    /// Announces a control frame. See
    /// [`BackendIo::reserve_control`](crate::backend::BackendIo::reserve_control).
    pub fn reserve_control(&self) -> ControlReservation {
        self.0.gate.reserve()
    }

    /// Queues a frame. Its channel must be bound.
    pub fn submit(&self, mut frame: OutboundFrame) {
        // Dropped last: it can take the lock.
        let _reservation = frame.reservation.take();
        let mut wakes = WakeList::new();
        let mut state = self.0.state.lock();
        if state.accepts(&frame.token) {
            state.push(&self.0.config, frame, &mut wakes);
        } else {
            drop(state);
            self.0.complete([frame], false);
        }
    }

    /// Waits for the next frames that a connection sends as one unit.
    ///
    /// The connection must have completed its previous unit. Returns `None`
    /// when the queue is closed.
    pub fn poll_next(&self, cx: &mut Context<'_>, connection: u32) -> Poll<Option<SendUnit>> {
        let config = &self.0.config;
        let limit = u64::from(config.coalescing_limit);
        let mut frames = SmallVec::<[OutboundFrame; 4]>::new();
        {
            let mut state = self.0.state.lock();
            let state = &mut *state;
            let reserved = self.0.gate.is_reserved();
            let mut len = 0;
            while len < limit {
                let max_len = if frames.is_empty() {
                    u64::MAX
                } else {
                    limit - len
                };
                let Some(frame) = state.take(config, connection, reserved, max_len) else {
                    break;
                };
                len += frame.transfer_len();
                if let Some(channel) =
                    channel_of(&frame.token).and_then(|id| state.channels.get_mut(&id))
                {
                    channel.progress(&frame.token).in_progress += 1;
                }
                frames.push(frame);
            }
            if frames.is_empty() {
                let done = match state.phase {
                    Phase::Open => false,
                    Phase::Flushing => connection != 0 || !reserved,
                    Phase::Closed => true,
                };
                if done {
                    return Poll::Ready(None);
                }
                state.idle[connection as usize] = Some(cx.waker().clone());
                return Poll::Pending;
            }
        }
        for frame in &frames {
            if let CompletionToken::Message { .. } = frame.token {
                self.0.sink.on_wire(frame.token);
            }
        }
        Poll::Ready(Some(SendUnit {
            queue: self.0.clone(),
            frames,
        }))
    }

    /// Like [`poll_next`](Self::poll_next).
    pub async fn next(&self, connection: u32) -> Option<SendUnit> {
        poll_fn(|cx| self.poll_next(cx, connection)).await
    }

    /// Implements [`BackendIo::cut`](crate::backend::BackendIo::cut).
    ///
    /// A channel can be unbound before this function returns, because an abort
    /// ends channels that are being reset. It then counts as drained.
    pub async fn cut(&self, channels: &[ChannelId], scope: CutScope) -> Vec<ChannelCut> {
        let removed = {
            let mut state = self.0.state.lock();
            for id in channels {
                if let Some(channel) = state.channels.get_mut(id) {
                    channel.cut = channel.cut.max(Some(scope));
                }
            }
            state.remove(|token| {
                in_scope(scope, token) && channel_of(token).is_some_and(|id| channels.contains(&id))
            })
        };
        self.0.complete(removed, false);

        poll_fn(|cx| {
            let mut state = self.0.state.lock();
            let is_done = state.phase == Phase::Closed
                || channels
                    .iter()
                    .filter_map(|id| state.channels.get(id))
                    .all(|channel| channel.is_reported(scope));
            if !is_done {
                state.cut_waiters.push(cx.waker().clone());
                return Poll::Pending;
            }
            Poll::Ready(
                channels
                    .iter()
                    .map(|id| {
                        let channel = state.channels.get(id);
                        ChannelCut {
                            channel: *id,
                            data_frames: channel.map_or(0, |channel| channel.data.transmitted),
                            terminal_frames: channel
                                .map_or(0, |channel| channel.terminal.transmitted),
                        }
                    })
                    .collect(),
            )
        })
        .await
    }

    /// Closes the queue. Frames that are submitted later are dropped.
    ///
    /// With `flush`, the connections still send the queued frames. Otherwise,
    /// these are dropped, too.
    pub fn close(&self, flush: bool) {
        let removed = {
            let mut wakes = WakeList::new();
            let mut state = self.0.state.lock();
            if state.phase == Phase::Closed {
                return;
            }
            state.phase = if flush {
                Phase::Flushing
            } else {
                Phase::Closed
            };
            wakes.extend(state.idle.iter_mut().filter_map(Option::take));
            wakes.extend(state.cut_waiters.drain(..));
            if flush {
                Vec::new()
            } else {
                state.remove(|_| true)
            }
        };
        self.0.complete(removed, false);
    }
}

/// Frames that a connection sends as one unit.
///
/// Dropping it without a call of [`complete`](Self::complete) reports the
/// frames as aborted.
pub struct SendUnit {
    queue: Arc<Shared>,
    frames: SmallVec<[OutboundFrame; 4]>,
}

impl SendUnit {
    /// Returns the frames in the order in which they must be sent.
    pub fn frames(&self) -> &[OutboundFrame] {
        &self.frames
    }

    /// Reports that all frames are transmitted.
    pub fn complete(mut self) {
        self.finish(true);
    }

    fn finish(&mut self, transmitted: bool) {
        let frames = std::mem::take(&mut self.frames);
        let tokens: SmallVec<[_; 4]> = frames.iter().map(|frame| frame.token).collect();
        {
            let mut state = self.queue.state.lock();
            for frame in &frames {
                if let Some(channel) = state.channel_mut(&frame.token) {
                    let progress = channel.progress(&frame.token);
                    progress.in_progress -= 1;
                    progress.completing += 1;
                    progress.transmitted += u64::from(transmitted && frame.has_frame());
                }
            }
        }
        self.queue.complete(frames, transmitted);
        // The sink can have unbound the channel when it got the last frame.
        let mut wakes = WakeList::new();
        let mut state = self.queue.state.lock();
        for token in &tokens {
            if let Some(channel) = state.channel_mut(token) {
                channel.progress(token).completing -= 1;
                if channel.cut.is_some() {
                    wakes.extend(state.cut_waiters.drain(..));
                }
            }
        }
    }
}

impl Drop for SendUnit {
    fn drop(&mut self) {
        self.finish(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProtocolError;
    use crate::backend::InboundFrame;
    use crate::backend::InboundTarget;
    use crate::backend::Piece;
    use futures::FutureExt;
    use migration_transport_protocol::extension::ExtensionBytes;
    use migration_transport_protocol::header::FrameHeader;
    use test_with_tracing::test;
    use zerocopy::FromZeros;

    const A: ChannelId = ChannelId(1);
    const B: ChannelId = ChannelId(2);

    #[derive(Default)]
    struct Sink(Mutex<Vec<(CompletionToken, bool)>>);

    impl Sink {
        fn take(&self) -> Vec<(CompletionToken, bool)> {
            std::mem::take(&mut self.0.lock())
        }
    }

    impl BackendSink for Sink {
        fn inbound_target(
            &self,
            _: u32,
            _: &FrameHeader,
            _: &ExtensionBytes,
        ) -> Result<InboundTarget, ProtocolError> {
            unreachable!()
        }
        fn inbound(&self, _: u32, _: InboundFrame) -> Result<(), ProtocolError> {
            unreachable!()
        }
        fn on_wire(&self, _: CompletionToken) {}
        fn completed(
            &self,
            token: CompletionToken,
            _: CompletionKind,
            result: Result<(), BackendError>,
        ) {
            self.0.lock().push((token, result.is_ok()));
        }
        fn closed(&self, _connection: u32) {
            unreachable!()
        }

        fn failed(&self, _: BackendError) {
            unreachable!()
        }
    }

    fn queue(connections: u32, connection_policy: ConnectionPolicy) -> (SendQueue, Arc<Sink>) {
        let sink = Arc::new(Sink::default());
        let config = SendQueueConfig {
            connections,
            connection_policy,
            control_burst: 2,
            coalescing_limit: 1000,
        };
        let queue = SendQueue::new(config, sink.clone());
        queue.bind(A);
        queue.bind(B);
        (queue, sink)
    }

    fn frame(class: FrameClass, token: CompletionToken, payload_len: u32) -> OutboundFrame {
        OutboundFrame {
            header: FrameHeader {
                payload_len: payload_len.into(),
                ..FrameHeader::new_zeroed()
            },
            extensions: ExtensionBytes::new(),
            buffers: SmallVec::new(),
            pieces: SmallVec::new(),
            class,
            placement: false,
            permit: None,
            reservation: None,
            token,
            backend_data: 0,
        }
    }

    fn control() -> OutboundFrame {
        frame(FrameClass::TransportControl, CompletionToken::Control, 2000)
    }

    fn message(channel: ChannelId, sequence: u64) -> CompletionToken {
        CompletionToken::Message { channel, sequence }
    }

    fn class_frame(sequence: u64) -> OutboundFrame {
        frame(FrameClass::ControlChannel, message(A, sequence), 2000)
    }

    fn bulk(channel: ChannelId, sequence: u64, payload_len: u32) -> OutboundFrame {
        frame(FrameClass::Bulk, message(channel, sequence), payload_len)
    }

    /// Returns the tokens of the next unit and completes it.
    fn send(queue: &SendQueue, connection: u32) -> Option<Vec<CompletionToken>> {
        let unit = queue.next(connection).now_or_never()??;
        let tokens = unit.frames().iter().map(|frame| frame.token).collect();
        unit.complete();
        Some(tokens)
    }

    #[test]
    fn control_frames_are_first_and_do_not_starve_control_class() {
        let (queue, _) = queue(1, ConnectionPolicy::Shared);
        queue.submit(bulk(B, 1, 2000));
        queue.submit(class_frame(1));
        queue.submit(class_frame(2));
        for _ in 0..5 {
            queue.submit(control());
        }
        let sent: Vec<_> = std::iter::from_fn(|| send(&queue, 0)).flatten().collect();
        let c = CompletionToken::Control;
        assert_eq!(
            sent,
            [c, c, message(A, 1), c, c, message(A, 2), c, message(B, 1)]
        );
    }

    #[test]
    fn announced_control_frame_stops_connection_0_only() {
        let (queue, _) = queue(2, ConnectionPolicy::Shared);
        let reservation = queue.reserve_control();
        queue.submit(bulk(A, 1, 2000));
        queue.submit(bulk(A, 2, 2000));
        assert_eq!(send(&queue, 0), None);
        assert_eq!(send(&queue, 1), Some(vec![message(A, 1)]));

        // Submitting the frame releases the reservation and wakes connection 0.
        let mut next = std::pin::pin!(queue.next(0));
        assert!(next.as_mut().now_or_never().is_none());
        queue.submit(OutboundFrame {
            reservation: Some(reservation),
            ..control()
        });
        let unit = next.now_or_never().unwrap().unwrap();
        assert_eq!(unit.frames()[0].token, CompletionToken::Control);
        unit.complete();
        assert_eq!(send(&queue, 0), Some(vec![message(A, 2)]));

        // A dropped reservation has no effect.
        drop(queue.reserve_control());
        queue.submit(bulk(A, 3, 2000));
        assert_eq!(send(&queue, 0), Some(vec![message(A, 3)]));
    }

    #[test]
    fn dedicated_connection_carries_no_bulk_frames() {
        let (queue, _) = queue(2, ConnectionPolicy::DedicatedControl);
        queue.submit(bulk(B, 1, 2000));
        queue.submit(class_frame(1));
        assert_eq!(send(&queue, 1), Some(vec![message(B, 1)]));
        assert_eq!(send(&queue, 1), None);
        assert_eq!(send(&queue, 0), Some(vec![message(A, 1)]));
        assert_eq!(send(&queue, 0), None);
    }

    #[test]
    fn bulk_channels_share_by_bytes() {
        let (queue, _) = queue(1, ConnectionPolicy::Shared);
        // A sends frames that are four times as large as those of B.
        for sequence in 1..=100 {
            queue.submit(bulk(A, sequence, 1024 * 1024));
        }
        for sequence in 1..=400 {
            queue.submit(bulk(B, sequence, 256 * 1024));
        }
        let mut sent = [0u64; 2];
        for _ in 0..200 {
            for token in send(&queue, 0).unwrap() {
                let (i, len) = if channel_of(&token) == Some(A) {
                    (0, 1024 * 1024)
                } else {
                    (1, 256 * 1024)
                };
                sent[i] += len;
            }
        }
        assert!(sent[0].abs_diff(sent[1]) <= 2 * 1024 * 1024, "{sent:?}");
    }

    #[test]
    fn small_frames_are_grouped_up_to_the_limit() {
        let (queue, _) = queue(1, ConnectionPolicy::Shared);
        // Each frame has 400 bytes on the wire.
        for sequence in 1..=3 {
            queue.submit(bulk(A, sequence, 336));
        }
        queue.submit(bulk(A, 4, 5000));
        assert_eq!(send(&queue, 0), Some(vec![message(A, 1), message(A, 2)]));
        assert_eq!(send(&queue, 0), Some(vec![message(A, 3)]));
        assert_eq!(send(&queue, 0), Some(vec![message(A, 4)]));
    }

    #[test]
    fn placed_guest_memory_counts_for_the_share_but_not_as_frame() {
        let (queue, sink) = queue(1, ConnectionPolicy::Shared);
        let token = CompletionToken::Placement { channel: A, id: 7 };
        let placement = OutboundFrame {
            placement: true,
            pieces: [Piece::Guest(crate::GuestRange { gpa: 0, len: 5000 })]
                .into_iter()
                .collect(),
            ..frame(FrameClass::Bulk, token, 0)
        };
        assert_eq!(placement.wire_len(), 0);
        assert_eq!(placement.transfer_len(), 5000);
        queue.submit(placement);
        assert_eq!(send(&queue, 0), Some(vec![token]));
        assert_eq!(sink.take(), [(token, true)]);
        let cut = queue.cut(&[A], CutScope::All).now_or_never().unwrap();
        assert_eq!(cut[0].data_frames, 0);
    }

    #[test]
    fn cut_drops_queued_and_later_frames_and_waits_for_started_ones() {
        let (queue, sink) = queue(1, ConnectionPolicy::Shared);
        let terminal = CompletionToken::Terminal { channel: A };
        queue.submit(bulk(A, 1, 2000));
        queue.submit(bulk(A, 2, 2000));
        assert_eq!(send(&queue, 0), Some(vec![message(A, 1)]));
        let started = queue.next(0).now_or_never().unwrap().unwrap();
        queue.submit(bulk(A, 3, 2000));
        queue.submit(frame(FrameClass::Bulk, terminal, 2000));
        queue.submit(bulk(B, 1, 2000));
        sink.take();

        let mut cut = std::pin::pin!(queue.cut(&[A], CutScope::DataAndRequests));
        assert!(cut.as_mut().now_or_never().is_none());
        assert_eq!(sink.take(), [(message(A, 3), false)]);
        queue.submit(bulk(A, 4, 2000));
        assert_eq!(sink.take(), [(message(A, 4), false)]);

        started.complete();
        assert_eq!(
            cut.now_or_never().unwrap(),
            [ChannelCut {
                channel: A,
                data_frames: 2,
                terminal_frames: 0,
            }]
        );
        // Terminal frames and other channels are not affected.
        let sent: Vec<_> = std::iter::from_fn(|| send(&queue, 0)).flatten().collect();
        assert_eq!(sent.len(), 2);
        assert!(sent.contains(&terminal) && sent.contains(&message(B, 1)));

        // A larger scope adds the terminal frames.
        queue.submit(frame(FrameClass::Bulk, terminal, 2000));
        sink.take();
        let cut = queue.cut(&[A], CutScope::All).now_or_never().unwrap();
        assert_eq!((cut[0].data_frames, cut[0].terminal_frames), (2, 1));
        assert_eq!(sink.take(), [(terminal, false)]);
        queue.unbind(A);
    }

    /// An abort can end a channel while it is being reset.
    #[test]
    fn cut_ends_if_the_channel_is_unbound() {
        let (queue, _) = queue(1, ConnectionPolicy::Shared);
        queue.submit(bulk(A, 1, 2000));
        let unit = queue.next(0).now_or_never().unwrap().unwrap();
        let mut reset = std::pin::pin!(queue.cut(&[A], CutScope::DataAndRequests));
        assert!(reset.as_mut().now_or_never().is_none());
        unit.complete();
        let cut = queue.cut(&[A], CutScope::All).now_or_never().unwrap();
        assert_eq!(cut[0].data_frames, 1);
        queue.unbind(A);
        assert!(reset.now_or_never().is_some());
        // It can also start afterwards.
        let cut = queue.cut(&[A], CutScope::DataAndRequests).now_or_never();
        assert!(cut.is_some());
    }

    #[test]
    fn close_completes_all_frames() {
        for flush in [false, true] {
            let (queue, sink) = queue(1, ConnectionPolicy::Shared);
            queue.submit(bulk(A, 1, 2000));
            queue.submit(bulk(A, 2, 2000));
            let started = queue.next(0).now_or_never().unwrap().unwrap();
            queue.close(flush);
            queue.submit(bulk(A, 3, 2000));
            // An interrupted unit is not transmitted.
            drop(started);
            while send(&queue, 0).is_some() {}
            assert!(queue.next(0).now_or_never().unwrap().is_none());

            let mut completed = sink.take();
            completed.sort_by_key(|(token, _)| match token {
                CompletionToken::Message { sequence, .. } => *sequence,
                _ => unreachable!(),
            });
            assert_eq!(
                completed,
                [
                    (message(A, 1), false),
                    (message(A, 2), flush),
                    (message(A, 3), false)
                ]
            );
        }
    }
}
