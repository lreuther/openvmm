// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Channel table and rendezvous.
//!
//! A channel opens when both nodes open the same key. Each node chooses the IDs
//! of the channels that it proposes from its own range. If both nodes propose
//! the same key, the proposal of the source wins.

use super::Channel;
use super::ChannelShared;
use super::PeerSide;
use super::SendClose;
use super::abort::AbortState;
use super::frames::allows_compression;
use crate::ChannelConfig;
use crate::ChannelId;
use crate::ChannelKey;
use crate::ChannelOpenError;
use crate::ChannelViolation;
use crate::ControlDelayBound;
use crate::ControlDelayBounds;
use crate::GuestMemoryMode;
use crate::NegotiatedConfig;
use crate::ProtocolError;
use crate::Role;
use crate::TrafficClass;
use crate::TransportError;
use crate::backend::BackendError;
use crate::backend::ChannelBinding;
use crate::backend::PeerReceive;
use crate::buffer::BufferClass;
use crate::buffer::BufferPool;
use crate::buffer::BufferUsage;
use crate::buffer::PoolBuffer;
use crate::config::InstanceLimits;
use crate::config::MAX_CONTROL_CLASS_MESSAGE;
use crate::core::Core;
use crate::delay;
use crate::delay::ChannelTerms;
use crate::sync::receive::Arrival;
use crate::wake::WakeList;
use crate::wake::register;
use inspect::Inspect;
use migration_transport_protocol::DESTINATION_CHANNEL_BIT;
use migration_transport_protocol::control::AbortScope;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::CloseMode;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::control::RejectReason;
use migration_transport_protocol::header::REQUEST_STATUS_LEN;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;

/// The channels of an instance.
pub(crate) struct ChannelTable {
    pub(super) channels: HashMap<ChannelId, Arc<ChannelShared>>,
    /// The keys that this node has open.
    pub(super) keys: HashMap<ChannelKey, KeyState>,
    /// The proposals of this node that the peer has not answered.
    pub(super) proposals: HashMap<ChannelId, Proposal>,
    /// The proposals of the peer whose keys this node has not opened.
    pub(super) pending: HashMap<ChannelKey, PeerProposal>,
    /// The bit that is set in the IDs of this node.
    local_bit: u32,
    last_local: u32,
    last_peer: u32,
    memory: u64,
    /// The error for new channels.
    closed: Option<TransportError>,
    empty_waiters: Vec<Waker>,
    /// Set when the transfer is aborted.
    pub(super) abort: Option<AbortState>,
    pub(super) quiesced_waiters: Vec<Waker>,
    /// `GOODBYE` is queued. No other control frame can follow.
    pub(super) goodbye: bool,
    /// The backend is shut down.
    pub(super) ended: bool,
}

pub(super) enum KeyState {
    Opening(Arc<OpenRequest>),
    Open(ChannelId),
}

pub(super) enum Proposal {
    Waiting(Arc<OpenRequest>),
    /// The user cancelled the open. The peer can still answer.
    Withdrawn,
    /// The transfer was aborted. The peer can still answer.
    Aborted,
    /// The proposal of the peer for the same key won. The peer rejects this
    /// one.
    Crossed,
}

#[derive(Copy, Clone)]
pub(super) struct PeerProposal {
    pub id: ChannelId,
    receive: ReceiveParameters,
    pub agreement: ChannelAgreement,
}

/// A call of `open_channel` that waits for the peer.
pub(super) struct OpenRequest {
    key: ChannelKey,
    pub config: ChannelConfig,
    pools: LocalPools,
    result: Mutex<OpenResult>,
}

#[derive(Default)]
struct OpenResult {
    result: Option<Result<Channel, ChannelOpenError>>,
    waker: Option<Waker>,
}

impl OpenRequest {
    pub fn complete(&self, result: Result<Channel, ChannelOpenError>) {
        let mut wakes = WakeList::new();
        let mut state = self.result.lock();
        state.result = Some(result);
        wakes.extend(state.waker.take());
    }
}

/// The buffers of the receive side of this node.
#[derive(Clone)]
struct LocalPools {
    receive: Option<BufferPool>,
    responses: Option<BufferPool>,
}

impl Inspect for ChannelTable {
    fn inspect(&self, req: inspect::Request<'_>) {
        let opening = self.keys.iter().filter_map(|(key, state)| match state {
            KeyState::Opening(_) => Some(key.as_str()),
            KeyState::Open(_) => None,
        });
        let pending = self.pending.keys().map(ChannelKey::as_str);
        req.respond()
            .field("buffer_memory", self.memory)
            // The peer has not opened these keys.
            .field("opening", inspect::iter_by_index(opening))
            // This node has not opened these keys.
            .field("opened_by_peer", inspect::iter_by_index(pending))
            .field("closed", self.closed.as_ref().map(inspect::AsDisplay))
            .field("abort", &self.abort);
    }
}

impl ChannelTable {
    pub fn new(role: Role) -> Self {
        Self {
            channels: HashMap::new(),
            keys: HashMap::new(),
            proposals: HashMap::new(),
            pending: HashMap::new(),
            local_bit: match role {
                Role::Source => 0,
                Role::Destination => DESTINATION_CHANNEL_BIT,
            },
            last_local: 0,
            last_peer: 0,
            memory: 0,
            closed: None,
            empty_waiters: Vec::new(),
            abort: None,
            quiesced_waiters: Vec::new(),
            goodbye: false,
            ended: false,
        }
    }

    /// Returns whether the instance failed.
    pub(super) fn is_failed(&self) -> bool {
        matches!(self.closed, Some(TransportError::Failed(_)))
    }

    /// Returns whether `GOODBYE` can follow, and records that it does.
    pub fn begin_goodbye(&mut self) -> bool {
        let is_reporting = self.abort.as_ref().is_some_and(AbortState::is_reporting);
        self.goodbye = self.is_empty() && !is_reporting;
        self.goodbye
    }

    /// Returns a channel, or `None` if it does not exist any more.
    pub fn lookup(&self, id: ChannelId) -> Result<Option<Arc<ChannelShared>>, ChannelViolation> {
        if let Some(channel) = self.channels.get(&id) {
            return Ok(Some(channel.clone()));
        }
        let index = id.0 & !DESTINATION_CHANNEL_BIT;
        let last = if id.0 & DESTINATION_CHANNEL_BIT == self.local_bit {
            self.last_local
        } else {
            self.last_peer
        };
        if (1..=last).contains(&index) {
            Ok(None)
        } else {
            Err(ChannelViolation::Unknown)
        }
    }

    /// Returns a channel for a data frame, which must exist.
    pub fn get(&self, id: ChannelId) -> Result<Arc<ChannelShared>, ChannelViolation> {
        self.lookup(id)?.ok_or(ChannelViolation::Unknown)
    }

    pub fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    pub(super) fn release_key(&mut self, key: &ChannelKey, id: ChannelId) {
        if matches!(self.keys.get(key), Some(KeyState::Open(open)) if *open == id) {
            self.keys.remove(key);
        }
    }

    /// Removes a channel. Returns the wakers to call after the lock is
    /// released.
    pub(super) fn remove(&mut self, id: ChannelId) -> Vec<Waker> {
        self.channels.remove(&id);
        self.proposals.remove(&id);
        let mut wakers = self.abort_retired(id);
        if self.channels.is_empty() {
            wakers.append(&mut self.empty_waiters);
        }
        wakers
    }

    fn reserve_memory(
        &mut self,
        limits: &InstanceLimits,
        size: u64,
    ) -> Result<(), ChannelOpenError> {
        let memory = self.memory + size;
        if memory > limits.memory_budget {
            return Err(ChannelOpenError::ResourceExhausted);
        }
        self.memory = memory;
        Ok(())
    }

    pub(super) fn release_memory(&mut self, size: u64) {
        self.memory -= size;
    }

    /// Rejects new channels with `error`.
    pub fn close(&mut self, error: TransportError) {
        self.closed.get_or_insert(error);
    }

    /// Returns all channels.
    pub fn channels(&self) -> Vec<Arc<ChannelShared>> {
        self.channels.values().cloned().collect()
    }

    /// Waits until all channels are gone.
    pub fn poll_empty(&mut self, waker: &Waker) -> Poll<()> {
        if self.is_empty() {
            return Poll::Ready(());
        }
        register(&mut self.empty_waiters, waker);
        Poll::Pending
    }
}

/// Returns what a channel contributes to the bound for the direction into the
/// node with the receive side `receive`.
fn delay_terms(
    id: Option<ChannelId>,
    class: TrafficClass,
    receive: &PeerReceive,
) -> Option<ChannelTerms> {
    // Without buffers, the other node sends nothing.
    (receive.buffer_count != 0 || receive.response_buffers != 0).then_some(ChannelTerms {
        id,
        class,
        buffer_size: receive.buffer_size,
    })
}

impl ChannelTable {
    fn outbound_terms(&self) -> impl Iterator<Item = ChannelTerms> {
        self.channels.values().filter_map(|channel| {
            let peer = channel.peer.get()?;
            delay_terms(Some(channel.id), channel.config.class, &peer.receive)
        })
    }

    fn inbound_terms(&self) -> impl Iterator<Item = ChannelTerms> {
        self.channels.values().filter_map(|channel| {
            let receive = receive_parameters(&channel.config).into();
            delay_terms(Some(channel.id), channel.config.class, &receive)
        })
    }
}

/// Returns the number of channels and the size of their buffers.
pub(crate) fn usage(core: &Core) -> (usize, u64) {
    let table = core.table.lock();
    (table.channels.len(), table.memory)
}

/// Returns the bounds with the current channels.
pub(crate) fn delay_bounds(core: &Core) -> ControlDelayBounds {
    let table = core.table.lock();
    let negotiated = core.negotiated();
    ControlDelayBounds {
        outbound: negotiated.outbound_delay(table.outbound_terms()),
        inbound: negotiated.inbound_delay(table.inbound_terms()),
    }
}

/// Checks that a bound does not exceed the limit of the nodes.
fn check_delay(
    core: &Core,
    bound: impl FnOnce(&NegotiatedConfig) -> ControlDelayBound,
) -> Result<(), ChannelOpenError> {
    let negotiated = core.negotiated();
    match negotiated.delay_limit() {
        None => Ok(()),
        Some(limit) => delay::check(&bound(negotiated), limit)
            .map_err(|bound| ChannelOpenError::ControlDelayLimit { bound, limit }),
    }
}

impl From<ReceiveParameters> for PeerReceive {
    fn from(receive: ReceiveParameters) -> Self {
        Self {
            buffer_size: receive.buffer_size,
            buffer_count: receive.buffer_count,
            response_buffers: receive.response_buffers,
        }
    }
}

fn agreement(config: &ChannelConfig) -> ChannelAgreement {
    ChannelAgreement {
        guest_memory: config.guest_memory,
        protection: config.protection,
        class: config.class,
        abort_scope: config.abort_scope,
    }
}

fn receive_parameters(config: &ChannelConfig) -> ReceiveParameters {
    ReceiveParameters {
        buffer_size: config.receive.buffer_size,
        buffer_count: config.receive.buffer_count,
        response_buffers: config.receive.response_buffer_count(config.class),
        in_order: config.receive.in_order,
    }
}

fn check_receive(
    limits: &InstanceLimits,
    class: TrafficClass,
    receive: &ReceiveParameters,
) -> Result<(), &'static str> {
    if receive.buffer_size > limits.max_message_size {
        return Err("receive buffers exceed the maximum message size");
    }
    if class == TrafficClass::Control && receive.buffer_size > MAX_CONTROL_CLASS_MESSAGE {
        return Err("messages of Control-class channels have at most 16 KiB");
    }
    if receive.buffer_size == 0 && (receive.buffer_count != 0 || receive.response_buffers != 0) {
        return Err("receive buffers must not be empty");
    }
    Ok(())
}

fn total_bytes(buffer_size: u32, count: u32) -> u64 {
    BufferClass {
        buffer_size,
        count,
        usage: BufferUsage::Receive,
    }
    .total_bytes()
}

fn allocate(
    core: &Core,
    buffer_size: u32,
    count: u32,
    usage: BufferUsage,
) -> Result<Option<BufferPool>, ChannelOpenError> {
    if count == 0 {
        return Ok(None);
    }
    let class = BufferClass {
        buffer_size,
        count,
        usage,
    };
    BufferPool::allocate(core.io().memory(), class)
        .map(Some)
        .map_err(open_error)
}

fn open_error(error: BackendError) -> ChannelOpenError {
    tracing::warn!(
        error = &error as &dyn std::error::Error,
        "backend could not prepare a channel"
    );
    ChannelOpenError::ResourceExhausted
}

/// Opens a channel and waits until the peer opens it, too.
pub(crate) async fn open(
    core: &Arc<Core>,
    key: &ChannelKey,
    config: ChannelConfig,
) -> Result<Channel, ChannelOpenError> {
    let limits = &core.config.limits;
    let parameters = receive_parameters(&config);
    check_receive(limits, config.class, &parameters).map_err(ChannelOpenError::InvalidConfig)?;
    if config.guest_memory == GuestMemoryMode::DirectPlacement {
        if core.negotiated().direct_placement.is_none() {
            return Err(ChannelOpenError::InvalidConfig(
                "the backend does not support direct placement",
            ));
        }
        if core.config.guest_memory.is_none() {
            return Err(ChannelOpenError::InvalidConfig(
                "the instance has no guest memory",
            ));
        }
    }
    core.check_active()?;

    let Some(permit) = core.control.admit().await else {
        core.check_active()?;
        return Err(TransportError::ChannelClosed.into());
    };
    if let Some(codec) = core.codec.get()
        && allows_compression(&config)
        && (parameters.buffer_count != 0 || parameters.response_buffers != 0)
    {
        codec
            .prepare_receive(core.io().memory())
            .map_err(open_error)?;
    }
    let memory = total_bytes(parameters.buffer_size, parameters.buffer_count)
        + total_bytes(parameters.buffer_size, parameters.response_buffers);
    core.table.lock().reserve_memory(limits, memory)?;
    let mut memory = MemoryGuard { core, size: memory };
    let pools = LocalPools {
        receive: allocate(
            core,
            parameters.buffer_size,
            parameters.buffer_count,
            BufferUsage::Receive,
        )?,
        responses: allocate(
            core,
            // A request status also needs a buffer.
            parameters.buffer_size.max(REQUEST_STATUS_LEN),
            parameters.response_buffers,
            BufferUsage::Response,
        )?,
    };

    let request = {
        let mut table = core.table.lock();
        if let Some(error) = &table.closed {
            return Err(error.clone().into());
        }
        if config.abort_scope == AbortScope::Affected
            && let Some(error) = table.abort_error()
        {
            return Err(error.clone().into());
        }
        if table.keys.contains_key(key) {
            return Err(ChannelOpenError::KeyInUse);
        }
        // The peer sends frames of this size when it knows the channel.
        check_delay(core, |negotiated| {
            let new = delay_terms(None, config.class, &parameters.into());
            negotiated.inbound_delay(table.inbound_terms().chain(new))
        })?;
        let is_full = table.channels.len() >= limits.max_channels as usize;
        if let Some(proposal) = table.pending.remove(key) {
            let result = if is_full {
                Err(ChannelOpenError::ResourceExhausted)
            } else {
                accept(core, &mut table, &proposal, key, &config, &pools)
            };
            let message = answer(&proposal, &config, result.as_ref().err());
            core.control.send_ordered(permit, &message);
            drop(table);
            let channel = result?;
            memory.size = 0;
            return Ok(Channel::new(channel));
        }
        if is_full {
            return Err(ChannelOpenError::ResourceExhausted);
        }

        table.last_local += 1;
        let id = ChannelId(table.last_local | table.local_bit);
        let channel = create(core, id, key, &config, &pools).map_err(open_error)?;
        table.channels.insert(id, channel);
        let request = Arc::new(OpenRequest {
            key: key.clone(),
            config,
            pools,
            result: Default::default(),
        });
        table
            .keys
            .insert(key.clone(), KeyState::Opening(request.clone()));
        table
            .proposals
            .insert(id, Proposal::Waiting(request.clone()));
        core.control.send_ordered(
            permit,
            &ControlMessage::ChannelOpen {
                channel: id.0,
                key: key.as_str(),
                receive: parameters,
                agreement: agreement(&config),
            },
        );
        request
    };
    // The channel now owns the memory.
    memory.size = 0;

    let waiting = Waiting { core, request };
    poll_fn(|cx| {
        let mut state = waiting.request.result.lock();
        if let Some(result) = state.result.take() {
            return Poll::Ready(result);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    })
    .await
}

/// Returns reserved memory if the open fails before a channel exists.
struct MemoryGuard<'a> {
    core: &'a Core,
    size: u64,
}

impl Drop for MemoryGuard<'_> {
    fn drop(&mut self) {
        if self.size != 0 {
            self.core.table.lock().release_memory(self.size);
        }
    }
}

/// Withdraws a proposal if the caller stops waiting.
struct Waiting<'a> {
    core: &'a Arc<Core>,
    request: Arc<OpenRequest>,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let withdrawn = {
            let mut table = self.core.table.lock();
            let table = &mut *table;
            let is_waiting = matches!(
                table.keys.get(&self.request.key),
                Some(KeyState::Opening(request)) if Arc::ptr_eq(request, &self.request)
            );
            let id = is_waiting.then(|| {
                table.keys.remove(&self.request.key);
                let (id, proposal) = table
                    .proposals
                    .iter_mut()
                    .find(|(_, proposal)| {
                        matches!(proposal, Proposal::Waiting(request)
                            if Arc::ptr_eq(request, &self.request))
                    })
                    .expect("an opening key has a proposal");
                *proposal = Proposal::Withdrawn;
                *id
            });
            let channel = id.and_then(|id| table.channels.get(&id).cloned());
            // The key is free as soon as the lock is released, so the close is
            // queued before that.
            channel.map(|channel| (channel.withdraw(), channel))
        };
        if let Some((undelivered, channel)) = withdrawn {
            channel.discard(undelivered);
            channel.after_close();
        }
        // If the channel opened at the same time, dropping it resets it.
        let _unused = self.request.result.lock().result.take();
    }
}

/// Creates the local side of a channel. Frames can arrive afterwards.
fn create(
    core: &Arc<Core>,
    id: ChannelId,
    key: &ChannelKey,
    config: &ChannelConfig,
    pools: &LocalPools,
) -> Result<Arc<ChannelShared>, BackendError> {
    let channel = ChannelShared::new(
        core.clone(),
        id,
        key.clone(),
        *config,
        pools.receive.clone(),
        pools.responses.clone(),
    );
    core.io().bind_channel(ChannelBinding {
        channel: id,
        class: config.class,
        guest_memory: config.guest_memory,
        receive: pools.receive.clone(),
        responses: pools.responses.clone(),
    })?;
    Ok(channel)
}

/// Opens a channel that the peer proposed.
fn accept(
    core: &Arc<Core>,
    table: &mut ChannelTable,
    proposal: &PeerProposal,
    key: &ChannelKey,
    config: &ChannelConfig,
    pools: &LocalPools,
) -> Result<Arc<ChannelShared>, ChannelOpenError> {
    if proposal.agreement != agreement(config) {
        return Err(ChannelOpenError::Mismatch);
    }
    let channel = create(core, proposal.id, key, config, pools).map_err(open_error)?;
    if let Err(error) = channel.connect(table, &proposal.receive) {
        core.io().unbind_channel(proposal.id);
        return Err(error);
    }
    table.channels.insert(proposal.id, channel.clone());
    table.keys.insert(key.clone(), KeyState::Open(proposal.id));
    Ok(channel)
}

/// Returns the answer to a proposal of the peer.
fn answer(
    proposal: &PeerProposal,
    config: &ChannelConfig,
    error: Option<&ChannelOpenError>,
) -> ControlMessage<'static> {
    let channel = proposal.id.0;
    match error {
        None => ControlMessage::ChannelAccept {
            channel,
            receive: receive_parameters(config),
            agreement: agreement(config),
        },
        Some(error) => ControlMessage::ChannelReject {
            channel,
            reason: match error {
                ChannelOpenError::Mismatch => RejectReason::Mismatch,
                ChannelOpenError::ControlDelayLimit { .. } => RejectReason::DelayLimit,
                _ => RejectReason::Limit,
            },
        },
    }
}

impl ChannelShared {
    /// Prepares the channel for sending when the receive side of the peer is
    /// known.
    fn connect(
        &self,
        table: &mut ChannelTable,
        receive: &ReceiveParameters,
    ) -> Result<(), ChannelOpenError> {
        let core = &self.core;
        // The peer checks this, too, so it is only a precaution.
        check_delay(core, |negotiated| {
            let new = delay_terms(Some(self.id), self.config.class, &(*receive).into());
            negotiated.outbound_delay(table.outbound_terms().chain(new))
        })?;
        let send = &self.config.send;
        let buffer_size = send
            .buffer_size
            .unwrap_or(receive.buffer_size)
            .min(receive.buffer_size);
        let send_count = if receive.buffer_count == 0 {
            0
        } else {
            send.buffer_count
        };
        let memory = total_bytes(buffer_size, send_count)
            + total_bytes(receive.buffer_size, receive.response_buffers);
        table.reserve_memory(&core.config.limits, memory)?;
        let connect = || {
            let peer = PeerReceive::from(*receive);
            core.io()
                .bind_channel_peer(self.id, &peer)
                .map_err(open_error)?;
            Ok(PeerSide {
                receive: peer,
                send_pool: allocate(core, buffer_size, send_count, BufferUsage::Send)?,
                terminal_pool: allocate(
                    core,
                    receive.buffer_size,
                    receive.response_buffers,
                    BufferUsage::Terminal,
                )?,
            })
        };
        match connect() {
            Ok(peer) => {
                self.state.lock().send.set_window(receive.buffer_count);
                assert!(self.peer.set(peer).is_ok(), "channel is connected once");
                Ok(())
            }
            Err(error) => {
                table.release_memory(memory);
                Err(error)
            }
        }
    }

    /// Closes a proposal that the user withdrew, or a channel that could not be
    /// connected. The peer then closes its direction.
    ///
    /// The peer can already have sent messages. The caller must call
    /// [`Self::discard`] with them, and then [`Self::after_close`], both without
    /// the lock of the table.
    #[must_use]
    fn withdraw(&self) -> Vec<Arrival<PoolBuffer>> {
        let mut wakes = WakeList::new();
        let mut state = self.state.lock();
        if state.is_silent() {
            return Vec::new();
        }
        state.send.fail(TransportError::ChannelReset, &mut wakes);
        state.send_close = SendClose::Closed;
        state.is_reset = true;
        self.core
            .control
            .send_internal(&ControlMessage::ChannelClose {
                channel: self.id.0,
                mode: CloseMode::Reset,
                frames_transmitted: 0,
            });
        state.receive.end(TransportError::ChannelReset, &mut wakes)
    }

    /// Closes a proposal that the peer rejected. No frames were sent.
    fn terminate(self: &Arc<Self>) {
        {
            let mut wakes = WakeList::new();
            let mut state = self.state.lock();
            state.send.fail(TransportError::ChannelReset, &mut wakes);
            if state.abort.is_none() {
                state.send_close = SendClose::Closed;
            }
            if !state.receive.is_closed() {
                let _ = state.receive.close(CloseMode::Reset, 0, &mut wakes);
            }
        }
        self.after_close();
    }
}

// --- Control frames of the peer ---

/// Processes `CHANNEL_OPEN`.
pub(crate) fn on_open(
    core: &Arc<Core>,
    id: ChannelId,
    key: &str,
    receive: ReceiveParameters,
    agreement: ChannelAgreement,
) -> Result<(), ProtocolError> {
    let invalid = || ChannelViolation::InvalidProposal.on(id);
    let key = ChannelKey::new(key).map_err(|_| invalid())?;
    check_receive(&core.config.limits, agreement.class, &receive).map_err(|_| invalid())?;
    let proposal = PeerProposal {
        id,
        receive,
        agreement,
    };

    let mut table = core.table.lock();
    let index = id.0 & !DESTINATION_CHANNEL_BIT;
    if id.0 & DESTINATION_CHANNEL_BIT == table.local_bit || index <= table.last_peer {
        return Err(invalid());
    }
    table.last_peer = index;
    let limit = core.config.limits.max_pending_opens;
    if table.abort_proposal(id, agreement.abort_scope, limit)? {
        // This node sends nothing after `GOODBYE`. The peer ends then, too.
        if !table.goodbye {
            core.control.send_internal(&ControlMessage::ChannelClose {
                channel: id.0,
                mode: CloseMode::Reset,
                frames_transmitted: 0,
            });
        }
        return Ok(());
    }
    let request = match table.keys.get(&key) {
        Some(KeyState::Open(_)) => return Err(invalid()),
        Some(KeyState::Opening(request)) => request.clone(),
        None => {
            if table.pending.contains_key(&key) {
                return Err(invalid());
            }
            if table.pending.len() >= limit as usize {
                return Err(ProtocolError::LimitExceeded("channel proposals"));
            }
            table.pending.insert(key, proposal);
            return Ok(());
        }
    };

    if core.config.role == Role::Source {
        core.control.send_internal(&ControlMessage::ChannelReject {
            channel: id.0,
            reason: RejectReason::Crossed,
        });
        return Ok(());
    }

    // The proposal of the source replaces the one of this node. The source
    // never sends anything for the latter.
    let (local_id, state) = table
        .proposals
        .iter_mut()
        .find(|(_, proposal)| {
            matches!(proposal, Proposal::Waiting(waiting) if Arc::ptr_eq(waiting, &request))
        })
        .expect("an opening key has a proposal");
    let local_id = *local_id;
    *state = Proposal::Crossed;
    let replaced = table.channels.remove(&local_id);
    core.io().unbind_channel(local_id);
    table.keys.remove(&key);
    let result = accept(
        core,
        &mut table,
        &proposal,
        &key,
        &request.config,
        &request.pools,
    );
    core.control
        .send_internal(&answer(&proposal, &request.config, result.as_ref().err()));
    if result.is_err() {
        // The new channel would have owned the memory.
        let memory = replaced.map_or(0, |channel| channel.memory());
        table.release_memory(memory);
    }
    drop(table);
    request.complete(result.map(Channel::new));
    Ok(())
}

/// Processes `CHANNEL_ACCEPT`.
pub(crate) fn on_accept(
    core: &Arc<Core>,
    id: ChannelId,
    receive: ReceiveParameters,
    peer_agreement: ChannelAgreement,
) -> Result<(), ProtocolError> {
    let invalid = || ChannelViolation::InvalidProposal.on(id);
    check_receive(&core.config.limits, peer_agreement.class, &receive).map_err(|_| invalid())?;
    let mut table = core.table.lock();
    let request = match table.proposals.get(&id) {
        Some(Proposal::Waiting(request)) => request.clone(),
        // The peer answers the withdrawal or the abort, too.
        Some(Proposal::Withdrawn | Proposal::Aborted) => return Ok(()),
        _ => return Err(invalid()),
    };
    if peer_agreement != agreement(&request.config) {
        return Err(invalid());
    }
    let channel = table.get(id).map_err(|violation| violation.on(id))?;
    table.proposals.remove(&id);
    table.keys.insert(request.key.clone(), KeyState::Open(id));
    let result = channel.connect(&mut table, &receive);
    drop(table);
    if result.is_err() {
        let undelivered = channel.withdraw();
        channel.discard(undelivered);
        channel.after_close();
    }
    request.complete(result.map(|()| Channel::new(channel)));
    Ok(())
}

/// Processes `CHANNEL_REJECT`.
pub(crate) fn on_reject(
    core: &Arc<Core>,
    id: ChannelId,
    reason: RejectReason,
) -> Result<(), ProtocolError> {
    let invalid = || Err(ChannelViolation::InvalidProposal.on(id));
    let mut table = core.table.lock();
    let is_crossed = reason == RejectReason::Crossed;
    let request = match table.proposals.get(&id) {
        Some(Proposal::Crossed) if is_crossed => {
            table.proposals.remove(&id);
            return Ok(());
        }
        Some(Proposal::Waiting(request)) if !is_crossed => Some(request.clone()),
        Some(Proposal::Withdrawn | Proposal::Aborted) => None,
        _ => return invalid(),
    };
    let channel = table.get(id).map_err(|violation| violation.on(id))?;
    table.proposals.remove(&id);
    if let Some(request) = &request {
        table.keys.remove(&request.key);
    }
    drop(table);
    channel.terminate();
    if let Some(request) = request {
        request.complete(Err(match reason {
            RejectReason::Mismatch => ChannelOpenError::Mismatch,
            reason => ChannelOpenError::Rejected(reason),
        }));
    }
    Ok(())
}

/// Processes `CHANNEL_CLOSE`.
pub(crate) fn on_close(
    core: &Arc<Core>,
    id: ChannelId,
    mode: CloseMode,
    transmitted: u64,
) -> Result<(), ProtocolError> {
    let violation = |violation: ChannelViolation| violation.on(id);
    let channel = {
        let mut table = core.table.lock();
        // The peer withdraws a proposal that this node did not accept.
        let pending = table
            .pending
            .iter()
            .find_map(|(key, proposal)| (proposal.id == id).then(|| key.clone()));
        if let Some(key) = pending {
            if mode != CloseMode::Reset || transmitted != 0 {
                return Err(violation(ChannelViolation::InvalidState));
            }
            table.pending.remove(&key);
            // `GOODBYE` has already answered all proposals.
            if !table.goodbye {
                core.control.send_internal(&ControlMessage::ChannelClose {
                    channel: id.0,
                    mode: CloseMode::Reset,
                    frames_transmitted: 0,
                });
            }
            return Ok(());
        }
        // The peer withdrew a proposal, which this node then aborted.
        if let Some(wakers) = table.abort_unopened_closed(id) {
            drop(table);
            wakers.into_iter().for_each(Waker::wake);
            return if (mode, transmitted) == (CloseMode::Reset, 0) {
                Ok(())
            } else {
                Err(violation(ChannelViolation::InvalidState))
            };
        }
        match table.proposals.get(&id) {
            Some(Proposal::Waiting(_)) => {
                return Err(violation(ChannelViolation::InvalidState));
            }
            // The peer has aborted, so it does not reject the proposal.
            Some(Proposal::Crossed) => {
                table.proposals.remove(&id);
                return Ok(());
            }
            _ => {}
        }
        table.lookup(id).map_err(violation)?
    };
    match channel {
        Some(channel) => channel.on_close(mode, transmitted).map_err(violation),
        None => Ok(()),
    }
}

/// Processes `GOODBYE`. The peer has no channels, and answers no proposals.
pub(crate) fn on_goodbye(core: &Core) {
    let mut channels = Vec::new();
    let mut requests = Vec::new();
    {
        let mut table = core.table.lock();
        let table = &mut *table;
        table.close(TransportError::ChannelClosed);
        for (id, proposal) in table.proposals.drain() {
            if let Proposal::Waiting(request) = proposal {
                table.keys.remove(&request.key);
                requests.push(request);
            }
            channels.extend(table.channels.get(&id).cloned());
        }
    }
    for channel in channels {
        channel.terminate();
    }
    for request in requests {
        request.complete(Err(TransportError::ChannelClosed.into()));
    }
}

/// Fails all channels because the instance ended.
pub(crate) fn fail(core: &Core, error: &TransportError) {
    let (channels, requests) = {
        let mut table = core.table.lock();
        // A graceful close can already have set another error.
        table.closed = Some(error.clone());
        table.pending.clear();
        table.proposals.clear();
        let requests: Vec<_> = table
            .keys
            .drain()
            .filter_map(|(_, state)| match state {
                KeyState::Opening(request) => Some(request),
                KeyState::Open(_) => None,
            })
            .collect();
        (table.channels(), requests)
    };
    for channel in channels {
        channel.fail(error);
    }
    for request in requests {
        request.complete(Err(error.clone().into()));
    }
}

/// Returns the first missing message of each channel that has received later
/// ones.
pub(crate) fn gaps(core: &Core) -> Vec<(ChannelId, u64)> {
    let channels = core.table.lock().channels();
    channels
        .iter()
        .filter_map(|channel| {
            let state = channel.state.lock();
            // The abort has its own timeout.
            let sequence = state.receive.gap().filter(|_| state.abort.is_none())?;
            Some((channel.id, sequence))
        })
        .collect()
}

/// Stops calls of the backend when buffers are returned.
pub(crate) fn disable_release_hooks(core: &Core) {
    let channels = core.table.lock().channels();
    for channel in channels {
        let peer = channel.peer.get();
        [
            channel.receive_pool.as_ref(),
            channel.response_pool.as_ref(),
            peer.and_then(|peer| peer.send_pool.as_ref()),
            peer.and_then(|peer| peer.terminal_pool.as_ref()),
        ]
        .into_iter()
        .flatten()
        .for_each(BufferPool::disable_release_hook);
    }
}

/// Releases all channels after the backend is shut down.
pub(crate) fn clear(core: &Core) {
    let (channels, wakers, quiesced) = {
        let mut table = core.table.lock();
        table.ended = true;
        (
            std::mem::take(&mut table.channels),
            std::mem::take(&mut table.empty_waiters),
            std::mem::take(&mut table.quiesced_waiters),
        )
    };
    drop(channels);
    wakers.into_iter().chain(quiesced).for_each(Waker::wake);
}

/// Closes all channels gracefully, and waits until the peer did the same.
pub(crate) async fn finish_all(core: &Core) {
    let channels = {
        let mut table = core.table.lock();
        table.close(TransportError::ChannelClosed);
        table.channels()
    };
    // A channel that was reset ends without this.
    let _results = futures::future::join_all(channels.iter().map(|channel| channel.finish())).await;
    drop(channels);
    poll_fn(|cx| core.table.lock().poll_empty(cx.waker())).await;
}
