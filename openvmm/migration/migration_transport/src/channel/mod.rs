// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Channels.

pub(crate) mod abort;
mod api;
mod frames;
pub(crate) mod generation;
pub(crate) mod table;

pub use api::ABANDONED;
pub use api::Channel;
pub use api::ChannelReceiver;
pub use api::ChannelSender;
pub use api::ReceivedMessage;
pub use api::SendTicket;
pub use generation::DependencyError;
pub use generation::GenerationRequests;

use crate::ChannelConfig;
use crate::ChannelId;
use crate::ChannelKey;
use crate::ChannelStats;
use crate::ChannelViolation;
use crate::Signal;
use crate::TrafficClass;
use crate::TransportError;
use crate::backend::BackendIo;
use crate::backend::CompletionKind;
use crate::backend::CompletionToken;
use crate::backend::CutScope;
use crate::backend::FrameClass;
use crate::backend::PeerReceive;
use crate::buffer::BufferPool;
use crate::buffer::PoolBuffer;
use crate::core::Core;
use crate::metrics;
use crate::stats::ChannelCounters;
use crate::sync::receive::AckRule;
use crate::sync::receive::AckTime;
use crate::sync::receive::Arrival;
use crate::sync::receive::ReceiveRule;
use crate::sync::receive::ReceiveState;
use crate::sync::send::Outcome;
use crate::sync::send::SendState;
use crate::wake::WakeList;
use abort::ChannelAbort;
use inspect::Inspect;
use migration_transport_protocol::control::CloseMode;
use migration_transport_protocol::control::ControlMessage;
use pal_async::timer::Instant;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::OnceLock;
use std::task::Waker;
use tracing::Span;

/// The state of a channel that its users and the backend share.
///
/// Lock order: the lock of the channel table, then the lock of a channel, then
/// the locks of the control queue and the buffer pools. The locks of two
/// channels are never held at the same time. No code of the user runs under a
/// lock.
pub(crate) struct ChannelShared {
    core: Arc<Core>,
    id: ChannelId,
    key: ChannelKey,
    /// Exists as long as the channel.
    span: Span,
    config: ChannelConfig,
    receive_pool: Option<BufferPool>,
    response_pool: Option<BufferPool>,
    /// Set when the peer reports its receive side.
    peer: OnceLock<PeerSide>,
    counters: ChannelCounters,
    state: Mutex<ChannelState>,
}

/// What a channel needs to send.
struct PeerSide {
    receive: PeerReceive,
    /// Buffers for messages. `None` if the peer accepts no messages.
    send_pool: Option<BufferPool>,
    /// Buffers for responses. `None` if the peer sends no requests.
    terminal_pool: Option<BufferPool>,
}

struct ChannelState {
    send: SendState<PoolBuffer>,
    receive: ReceiveState<PoolBuffer>,
    /// The channels whose generations must end before one of this channel
    /// starts. They never form a cycle.
    dependencies: Vec<Arc<ChannelShared>>,
    /// How this node closes its direction.
    send_close: SendClose,
    /// A node closed its direction with a reset.
    is_reset: bool,
    /// The number of frames that the backend has not completed.
    tokens: u64,
    /// The number of requests of the peer without a terminal frame.
    peer_requests: u64,
    /// The number of terminal frames that arrived.
    received_terminals: u64,
    /// Set when the channel is aborted. Nothing is sent any more.
    abort: Option<ChannelAbort>,
    /// The instance failed. Nothing is sent any more.
    failed: bool,
    /// The channel is removed from the table.
    retired: bool,
    unbound: bool,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Inspect)]
enum SendClose {
    Open,
    /// The user closed the direction, and messages are still in flight.
    Finishing,
    /// The backend is removing queued frames.
    Resetting,
    /// `CHANNEL_CLOSE` is queued.
    Closed,
}

impl ChannelState {
    /// Returns whether the channel sends no more frames.
    fn is_silent(&self) -> bool {
        self.failed || self.abort.is_some()
    }

    /// Returns whether no more frames can arrive or be sent.
    fn is_done(&self) -> bool {
        let is_closed = self.send_close == SendClose::Closed && self.receive.is_drained();
        is_closed
            && self.tokens == 0
            && match &self.abort {
                None => !self.send.has_requests() && self.peer_requests == 0,
                // Requests end without an answer, but the answers that the peer
                // sent must have arrived. If the peer does not report the
                // channel, it has answered all requests.
                Some(abort) => {
                    abort.reported
                        && (!self.send.has_requests()
                            || abort.peer_terminals == Some(self.received_terminals))
                }
            }
    }
}

impl Inspect for ChannelShared {
    fn inspect(&self, req: inspect::Request<'_>) {
        let pending = self.pending_generation();
        let peer = self.peer.get();
        let available = |pool: Option<&BufferPool>| pool.map(BufferPool::available);
        let mut resp = req.respond();
        resp.field("key", self.key.as_str())
            .field("class", inspect::AsDebug(self.config.class))
            .field("abort_scope", inspect::AsDebug(self.config.abort_scope))
            .field("counters", &self.counters)
            .field("pending_generation", pending)
            .field(
                "available_buffers",
                inspect::adhoc(|req| {
                    req.respond()
                        .field(
                            "send",
                            available(peer.and_then(|peer| peer.send_pool.as_ref())),
                        )
                        .field("receive", available(self.receive_pool.as_ref()))
                        .field("response", available(self.response_pool.as_ref()));
                }),
            );
        let state = self.state.lock();
        resp.field("send", &state.send)
            .field("receive", &state.receive)
            .field("send_close", state.send_close)
            .field("is_reset", state.is_reset)
            .field("is_aborted", state.abort.is_some())
            .field("frames_in_backend", state.tokens)
            .field("unanswered_requests", state.peer_requests);
    }
}

impl ChannelShared {
    fn new(
        core: Arc<Core>,
        id: ChannelId,
        key: ChannelKey,
        config: ChannelConfig,
        receive_pool: Option<BufferPool>,
        response_pool: Option<BufferPool>,
    ) -> Arc<Self> {
        let window = config.receive.buffer_count;
        let ack = config.receive.ack;
        let span = tracing::info_span!(parent: &core.span, "migration_channel", %key, %id);
        Arc::new(Self {
            span,
            state: Mutex::new(ChannelState {
                send: SendState::new(0),
                receive: ReceiveState::new(ReceiveRule {
                    window,
                    in_order: config.receive.in_order,
                    ack: AckRule {
                        max_pending: ack.max_pending.unwrap_or(window / 4).max(1).into(),
                        max_delay: ack.max_delay,
                    },
                }),
                dependencies: Vec::new(),
                send_close: SendClose::Open,
                is_reset: false,
                tokens: 0,
                peer_requests: 0,
                received_terminals: 0,
                abort: None,
                failed: false,
                retired: false,
                unbound: false,
            }),
            core,
            id,
            key,
            config,
            receive_pool,
            response_pool,
            peer: OnceLock::new(),
            counters: ChannelCounters::default(),
        })
    }

    pub fn id(&self) -> ChannelId {
        self.id
    }

    pub fn counters(&self) -> &ChannelCounters {
        &self.counters
    }

    fn stats(&self) -> ChannelStats {
        let state = self.state.lock();
        ChannelStats {
            outstanding: state.send.outstanding(),
            window: state.send.window(),
            received_out_of_order: state.receive.out_of_order(),
            ..self.counters.stats()
        }
    }

    /// Emits what happened since the last call.
    pub fn emit_metrics(&self) {
        let _entered = self.span.enter();
        metrics::emit_channel(
            self.core.config.role,
            &self.key,
            self.config.class,
            &self.counters.reported,
            || {
                let mut stats = self.stats();
                let state = self.state.lock();
                if state.retired || state.failed {
                    // The last value of a gauge remains.
                    stats.outstanding = 0;
                }
                stats
            },
        );
    }

    fn io(&self) -> &Arc<dyn BackendIo> {
        self.core.io()
    }

    fn peer(&self) -> &PeerSide {
        self.peer.get().expect("the peer accepted the channel")
    }

    fn frame_class(&self) -> FrameClass {
        match self.config.class {
            TrafficClass::Control => FrameClass::ControlChannel,
            TrafficClass::Bulk => FrameClass::Bulk,
        }
    }

    /// Returns the error of the sending direction, for an operation that failed
    /// because the direction ended.
    fn send_error(&self) -> TransportError {
        let error = self.state.lock().send.closed().cloned();
        // The channel can learn of a failure later than the caller.
        error
            .or_else(|| self.core.failure())
            .unwrap_or(TransportError::ChannelClosed)
    }

    /// Fails sends that wait for a buffer. Responses still get one.
    fn close_send_pool(&self) {
        if let Some(pool) = self.peer.get().and_then(|peer| peer.send_pool.as_ref()) {
            pool.close();
        }
    }

    // --- Events of the backend ---

    pub fn on_wire(&self, sequence: u64) {
        let mut state = self.state.lock();
        if !state.failed {
            state.send.on_wire(sequence);
        }
    }

    /// Records the end of a frame. `kind` is `None` if it was dropped.
    pub fn on_completed(self: &Arc<Self>, token: CompletionToken, kind: Option<CompletionKind>) {
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.tokens -= 1;
            match (token, kind) {
                (CompletionToken::Message { sequence, .. }, None) => {
                    // The peer will not answer a request that it did not get.
                    // If the direction has not failed, another thread is about to
                    // report a failure of the instance, which ends all requests.
                    if let Some(error) = state.send.failure().cloned() {
                        state
                            .send
                            .end_request(sequence, Outcome::Failed(error), &mut wakes);
                    }
                }
                (CompletionToken::Message { sequence, .. }, Some(CompletionKind::Placed)) => {
                    state.send.on_message_placed(sequence, &mut wakes);
                }
                (CompletionToken::Placement { id, .. }, Some(_)) => {
                    state.send.on_placed(id, &mut wakes);
                }
                _ => {}
            }
        }
        self.check_retired();
    }

    // --- Control frames of the peer ---

    pub fn on_ack(&self, processed_through: u64) -> Result<(), ChannelViolation> {
        self.counters.acks_received.increment();
        let mut wakes = WakeList::new();
        self.state.lock().send.on_ack(processed_through, &mut wakes)
    }

    pub fn on_error(&self, sequence: u64, code: u32) -> Result<(), ChannelViolation> {
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.send.on_error(sequence, code, &mut wakes)?;
            if state.abort.is_some() {
                return Ok(());
            }
        }
        self.close_send_pool();
        self.core.signals.send(Signal::ChannelRejected {
            channel: self.id,
            code,
        });
        Ok(())
    }

    pub fn on_close(
        self: &Arc<Self>,
        mode: CloseMode,
        transmitted: u64,
    ) -> Result<(), ChannelViolation> {
        let undelivered = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.receive.close(mode, transmitted, &mut wakes)?;
            match mode {
                CloseMode::Graceful => Vec::new(),
                CloseMode::Reset => {
                    state.is_reset = true;
                    state.receive.end(TransportError::ChannelReset, &mut wakes)
                }
            }
        };
        self.discard(undelivered);
        if mode == CloseMode::Reset {
            // Both directions end, so that the channel always drains.
            self.reset_send(TransportError::ChannelReset);
        }
        self.after_close();
        Ok(())
    }

    // --- Closing ---

    /// Ends the sending direction without waiting for messages in flight.
    fn reset_send(self: &Arc<Self>, error: TransportError) {
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.send.fail(error, &mut wakes);
            if state.is_silent()
                || !matches!(state.send_close, SendClose::Open | SendClose::Finishing)
            {
                return;
            }
            state.send_close = SendClose::Resetting;
        }
        self.close_send_pool();
        let this = self.clone();
        self.core.spawn("migration-reset", async move {
            let cut = this.io().cut(&[this.id], CutScope::DataAndRequests).await;
            let transmitted = cut.first().map_or(0, |cut| cut.data_frames);
            this.send_close_frame(CloseMode::Reset, transmitted);
        });
    }

    /// Queues `CHANNEL_CLOSE` for the sending direction.
    fn send_close_frame(self: &Arc<Self>, mode: CloseMode, frames_transmitted: u64) {
        {
            let mut state = self.state.lock();
            // The report of an abort replaces the close.
            if state.is_silent() {
                return;
            }
            state.send_close = SendClose::Closed;
            state.is_reset |= mode == CloseMode::Reset;
            self.core
                .control
                .send_internal(&ControlMessage::ChannelClose {
                    channel: self.id.0,
                    mode,
                    frames_transmitted,
                });
        }
        self.after_close();
    }

    /// Stops the delivery of messages because the user dropped the receiver.
    fn abandon_receive(self: &Arc<Self>) {
        let undelivered = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.receive.end(TransportError::ChannelReset, &mut wakes)
        };
        for arrival in undelivered {
            self.settle_undelivered(arrival);
        }
    }

    /// Releases the key when both directions are closed, or when one of them is
    /// reset.
    ///
    /// The peer releases it at the same points. `CHANNEL_CLOSE` is then queued
    /// before a new proposal for the key, so the peer releases the key first.
    fn after_close(self: &Arc<Self>) {
        let is_released = {
            let state = self.state.lock();
            state.is_reset || (state.send_close == SendClose::Closed && state.receive.is_closed())
        };
        if is_released {
            self.core.table.lock().release_key(&self.key, self.id);
        }
        self.check_retired();
    }

    /// Removes the channel when no more frames can arrive or be sent.
    fn check_retired(self: &Arc<Self>) {
        let _dependencies;
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            if !state.is_done() || state.retired || state.failed {
                drop(state);
                return self.check_unbound();
            }
            state.retired = true;
            _dependencies = std::mem::take(&mut state.dependencies);
            // Returns the buffers for answers that the peer did not send.
            let error = TransportError::ChannelReset;
            state.send.fail_requests(&error, &mut wakes);
        }
        let wakers = self.core.table.lock().remove(self.id);
        wakers.into_iter().for_each(Waker::wake);
        self.emit_metrics();
        tracing::debug!(parent: &self.span, "channel is closed");
        self.core.try_goodbye();
        self.check_unbound();
    }

    /// Releases the backend state and the memory when the user has returned all
    /// buffers.
    fn check_unbound(&self) {
        let pools = [&self.receive_pool, &self.response_pool];
        {
            let mut state = self.state.lock();
            let all_returned = pools
                .into_iter()
                .flatten()
                .all(|pool| pool.available() == pool.count());
            if !state.retired || state.unbound || !all_returned {
                return;
            }
            state.unbound = true;
        }
        self.io().unbind_channel(self.id);
        self.core.table.lock().release_memory(self.memory());
    }

    /// Returns the size of all buffers of the channel.
    fn memory(&self) -> u64 {
        let peer = self.peer.get();
        [
            self.receive_pool.as_ref(),
            self.response_pool.as_ref(),
            peer.and_then(|peer| peer.send_pool.as_ref()),
            peer.and_then(|peer| peer.terminal_pool.as_ref()),
        ]
        .into_iter()
        .flatten()
        .map(BufferPool::total_bytes)
        .sum()
    }

    /// Ends all operations because the instance ended.
    pub fn fail(self: &Arc<Self>, error: &TransportError) {
        let undelivered = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.failed = true;
            state.send.fail(error.clone(), &mut wakes);
            state.send.fail_requests(error, &mut wakes);
            state.receive.end(error.clone(), &mut wakes)
        };
        drop(undelivered);
        self.close_pools();
    }

    /// Fails all operations that wait for a buffer.
    fn close_pools(&self) {
        self.close_send_pool();
        let terminal_pool = self.peer.get().and_then(|peer| peer.terminal_pool.as_ref());
        for pool in terminal_pool.into_iter().chain(&self.response_pool) {
            pool.close();
        }
    }

    // --- Processed messages ---

    /// Records that the user processed a message, whose buffer is returned.
    fn processed(self: &Arc<Self>, sequence: u64, force_ack: bool) {
        let time = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            if state.is_silent() || state.retired {
                return;
            }
            state
                .receive
                .processed(sequence, force_ack, Instant::now(), &mut wakes)
        };
        if time != AckTime::Never {
            self.core.acks.add(&self.core, self, time);
        }
    }

    /// Reports a data message that was not processed. Its direction fails.
    fn reject_data(self: &Arc<Self>, sequence: u64, code: u32) {
        let undelivered = {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            if state.is_silent() || state.receive.is_closed() || state.receive.mark_rejected() {
                return;
            }
            self.core
                .control
                .send_internal(&ControlMessage::ChannelError {
                    channel: self.id.0,
                    sequence,
                    code,
                });
            state.receive.end(TransportError::ChannelReset, &mut wakes)
        };
        self.discard(undelivered);
    }

    /// Returns the buffers of messages that are not delivered. Requests still
    /// get an answer.
    fn discard(self: &Arc<Self>, undelivered: Vec<Arrival<PoolBuffer>>) {
        for arrival in undelivered {
            let (sequence, is_request) = (arrival.sequence, arrival.is_request);
            drop(arrival);
            if is_request {
                self.send_status(sequence, ABANDONED);
            }
        }
    }

    fn settle_undelivered(self: &Arc<Self>, arrival: Arrival<PoolBuffer>) {
        let (sequence, is_request) = (arrival.sequence, arrival.is_request);
        drop(arrival);
        if is_request {
            self.send_status(sequence, ABANDONED);
        } else {
            self.reject_data(sequence, ABANDONED);
        }
    }

    /// Returns the watermark to report to the peer.
    pub fn take_ack(&self) -> Option<(ChannelId, u64)> {
        let mut state = self.state.lock();
        if state.is_silent() || state.retired {
            return None;
        }
        let processed_through = state.receive.take_ack()?;
        self.counters.acks_sent.increment();
        Some((self.id, processed_through))
    }
}
