// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Contract between the transport core and a backend.
//!
//! A backend moves frames between the nodes over one or more connections. It
//! decides which connection carries a frame. The core decides what a frame
//! means.
//!
//! # Delivery
//!
//! - Frames of class [`FrameClass::TransportControl`] are delivered reliably,
//!   and in the order in which they were submitted.
//! - All other frames are delivered reliably and exactly once, in any order.
//! - Frames of the classes [`FrameClass::TransportControl`] and
//!   [`FrameClass::ControlChannel`] are sent ahead of [`FrameClass::Bulk`]
//!   frames whenever the backend has a choice.
//!
//! # Failure
//!
//! A backend does not reconnect and does not retransmit. It reports the first
//! error with [`BackendSink::failed`].

use crate::ChannelId;
use crate::GuestMemoryMode;
use crate::GuestRange;
use crate::ProtocolError;
use crate::ThreadPlacement;
use crate::Threading;
use crate::TrafficClass;
use crate::buffer::BufferClass;
use crate::buffer::BufferMemory;
use crate::buffer::BufferPool;
use crate::buffer::PoolBuffer;
pub use crate::codec::StagedPayload;
pub use crate::codec::StagingTarget;
use crate::threads;
use async_trait::async_trait;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use inspect::Inspect;
use inspect_counters::SharedCounter;
use migration_transport_protocol::capability::ConnectionPolicy;
use migration_transport_protocol::capability::LinkCoverage;
use migration_transport_protocol::capability::PlacementOrdering;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FRAME_HEADER_SIZE;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::REQUEST_STATUS_LEN;
use pal_async::driver::SpawnDriver;
use smallvec::SmallVec;
use std::fmt;
use std::fmt::Debug;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use thiserror::Error;

/// An error of a backend.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BackendError {
    /// An I/O operation failed.
    #[error("I/O error on connection {connection}")]
    Io {
        /// The index of the connection.
        connection: u32,
        /// The error.
        #[source]
        error: io::Error,
    },
    /// The peer closed a connection.
    #[error("peer closed connection {0}")]
    ConnectionClosed(u32),
    /// A connection has data to send but makes no progress.
    #[error("no progress on connection {connection} for {timeout:?}")]
    ProgressTimeout {
        /// The index of the connection.
        connection: u32,
        /// The timeout.
        timeout: Duration,
    },
    /// The peer sent an invalid frame.
    #[error("peer sent an invalid frame")]
    Protocol(#[from] ProtocolError),
    /// Guest memory could not be accessed.
    #[error("guest memory access failed")]
    GuestMemory(#[from] GuestMemoryError),
    /// There is not enough buffer memory.
    #[error("not enough buffer memory")]
    ResourceExhausted,
    /// The frame was not sent, because its channel was cut or the backend shut
    /// down.
    #[error("frame was dropped")]
    Aborted,
    /// The backend does not support the operation.
    #[error("not supported: {0}")]
    Unsupported(&'static str),
    /// Another error.
    #[error("backend error")]
    Other(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Who limits the number of messages in flight on a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum CreditOwner {
    /// The receive windows of the transport.
    Transport,
    /// The backend, with [`BackendIo::acquire_send_permit`]. The receive
    /// windows still bound how far messages can be out of order.
    Backend,
}

/// When a backend allocates buffer memory.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum BufferMemoryKind {
    /// Whenever a channel opens.
    Dynamic,
    /// Only at setup, from [`BackendContext::buffer_reservations`].
    FixedAtSetup,
}

/// Encryption by the backend.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LinkEncryption {
    /// Identifies the mechanism. Both nodes must use the same one.
    pub mechanism: u32,
    /// What the mechanism covers.
    pub coverage: LinkCoverage,
}

/// The data that a backend can hold ahead of a control frame.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ControlPathTerms {
    /// The maximum number of unsent bytes below the backend, or `None` if there
    /// is no configured maximum.
    pub send_backlog: Option<u64>,
    /// The maximum number of bytes in flight to this node and unread, or `None`
    /// if there is no configured maximum.
    pub receive_backlog: Option<u64>,
    /// The number of bytes that a control frame cannot interrupt, or `None` if
    /// this is a whole frame.
    pub uninterrupted_unit: Option<u64>,
    /// The maximum number of bytes that a reader holds unparsed.
    pub read_ahead: u32,
}

/// The capabilities of a backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendDescription {
    /// The number of connections.
    pub connections: u32,
    /// Which frames can use connection 0.
    pub connection_policy: ConnectionPolicy,
    /// Whether the backend can send guest memory as the payload of a frame.
    pub buffered_guest_memory: bool,
    /// The order of directly placed guest memory, or `None` if the backend
    /// cannot place it.
    pub direct_placement: Option<PlacementOrdering>,
    /// Who limits the number of messages in flight.
    pub credit_owner: CreditOwner,
    /// The encryption of the connections, if any.
    pub link_encryption: Option<LinkEncryption>,
    /// When the backend allocates buffer memory.
    pub buffer_memory: BufferMemoryKind,
    /// The largest payload of a frame, in bytes.
    pub max_frame_payload: u32,
    /// The data that can be ahead of a control frame.
    pub control_path: ControlPathTerms,
}

/// Limits that a backend applies to its I/O.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct IoLimits {
    /// The maximum number of bytes per system call.
    pub io_chunk: u32,
    /// The maximum size of a group of small frames that is sent as one unit.
    pub coalescing_limit: u32,
    /// The maximum number of consecutive transport control frames while a frame
    /// of a `Control`-class channel waits.
    pub control_burst: u32,
}

/// What a backend needs to start.
pub struct BackendContext {
    /// Receives frames, completions and failures.
    pub sink: Arc<dyn BackendSink>,
    /// The driver of the control task of the core. The backend runs connection 0
    /// on it.
    pub control_driver: Arc<dyn SpawnDriver>,
    /// Where other tasks run.
    pub threading: Threading,
    /// The processors of the threads for the connections.
    pub thread_placement: ThreadPlacement,
    /// The guest memory of the VM.
    pub guest_memory: Option<GuestMemory>,
    /// The buffers to allocate with [`BufferMemoryKind::FixedAtSetup`].
    pub buffer_reservations: Vec<BufferClass>,
    /// Limits for the I/O.
    pub limits: IoLimits,
}

impl BackendContext {
    /// Returns the driver for the tasks of a connection.
    ///
    /// Connection 0 shares the driver of the control task. With
    /// [`Threading::Dedicated`], each call for another connection starts a
    /// thread. It ends when its driver and tasks are gone.
    pub fn connection_driver(&self, connection: u32) -> Arc<dyn SpawnDriver> {
        match &self.threading {
            _ if connection == 0 => self.control_driver.clone(),
            Threading::OnDriver(driver) => driver.clone(),
            Threading::Dedicated => {
                // Linux shows only the first 15 characters.
                threads::spawn_driver(
                    format!("migration-net-{connection}"),
                    self.thread_placement.connection(connection),
                )
            }
        }
    }
}

/// A backend with established connections that is not started yet.
#[async_trait]
pub trait Backend: Send + 'static {
    /// Returns the capabilities.
    fn description(&self) -> &BackendDescription;

    /// Starts the backend. Frames can arrive before this method returns.
    async fn start(
        self: Box<Self>,
        context: BackendContext,
    ) -> Result<Arc<dyn BackendIo>, BackendError>;
}

/// A running backend.
///
/// The core serializes the calls that bind and unbind one channel. All other
/// methods can be called concurrently.
#[async_trait]
pub trait BackendIo: Inspect + Send + Sync {
    /// Returns the memory for buffers.
    fn memory(&self) -> &dyn BufferMemory;

    /// Prepares for a channel. Frames of the channel can arrive from now on.
    ///
    /// If both nodes propose the same channel, the core binds the same buffers
    /// twice, with different IDs. Only the channel of the last call is then used.
    fn bind_channel(&self, binding: ChannelBinding) -> Result<(), BackendError>;

    /// Reports the receive side of the peer. The core sends messages on the
    /// channel only after this call.
    fn bind_channel_peer(&self, channel: ChannelId, peer: &PeerReceive)
    -> Result<(), BackendError>;

    /// Releases what [`bind_channel`](Self::bind_channel) prepared.
    ///
    /// The core calls it when no frame of the channel is queued or in flight in
    /// either direction and all buffers of the channel are returned.
    fn unbind_channel(&self, channel: ChannelId);

    /// Announces a control frame that is not submitted yet, e.g. because the
    /// core waits for a buffer.
    ///
    /// While a reservation exists, the backend starts no other frame on the
    /// connection that carries control frames. The reservation bounds how much
    /// data can be ahead of the control frame.
    fn reserve_control(&self) -> ControlReservation;

    /// Queues a frame. Never blocks. The result is reported to the sink.
    ///
    /// The backend drops the buffers of the frame when it no longer needs them.
    fn submit(&self, frame: OutboundFrame);

    /// Waits for a free receive buffer of `channel` on the peer. Only used with
    /// [`CreditOwner::Backend`].
    async fn acquire_send_permit(&self, channel: ChannelId) -> Result<SendPermit, BackendError> {
        let _ = channel;
        Err(BackendError::Unsupported("send permits"))
    }

    /// Waits until another placement of `channel` can start. Only used with
    /// direct placement.
    async fn acquire_placement_permit(
        &self,
        channel: ChannelId,
    ) -> Result<SendPermit, BackendError> {
        let _ = channel;
        Err(BackendError::Unsupported("direct placement"))
    }

    /// Stops sending frames of `channels` that are in `scope`.
    ///
    /// The backend drops the frames that it has not started, and all frames in
    /// scope that the core submits later. It completes their tokens with
    /// [`BackendError::Aborted`]. It finishes the frames that it has started and
    /// waits for placements in progress.
    ///
    /// Returns, for each channel, the number of frames that it transmitted
    /// since the channel was bound. All frames in scope are then completed.
    async fn cut(&self, channels: &[ChannelId], scope: CutScope) -> Vec<ChannelCut>;

    /// Returns the statistics of each connection.
    fn connection_stats(&self) -> Vec<ConnectionStats>;

    /// Allows the peer to close its connections from now on.
    ///
    /// The core calls it when it has queued its last frame. Before, a closed
    /// connection is an error.
    fn expect_close(&self);

    /// Stops all transfers and closes the connections.
    ///
    /// With `flush`, the backend first sends the frames that are queued. When
    /// the method returns, all tokens are completed, and the backend makes no
    /// more calls to the sink. A backend with registered buffers releases them
    /// after its connections are gone.
    async fn shutdown(&self, flush: bool);
}

/// Receives events from a backend.
///
/// The methods do not block and can be called from any thread.
pub trait BackendSink: Send + Sync {
    /// Validates a header and returns the target for the payload.
    ///
    /// The backend must fail with the returned error. It must not read or
    /// allocate `payload_len` bytes before this call succeeds.
    fn inbound_target(
        &self,
        connection: u32,
        header: &FrameHeader,
        extensions: &ExtensionBytes,
    ) -> Result<InboundTarget, ProtocolError>;

    /// Delivers a frame after its payload was read into the target.
    fn inbound(&self, connection: u32, frame: InboundFrame) -> Result<(), ProtocolError>;

    /// Reports that the backend starts to send a data or request frame.
    ///
    /// The backend calls it before the peer can receive any part of the frame.
    /// An acknowledgement can arrive before the frame is
    /// [completed](Self::completed).
    fn on_wire(&self, token: CompletionToken);

    /// Reports the end of a frame. Called once for each frame.
    fn completed(
        &self,
        token: CompletionToken,
        kind: CompletionKind,
        result: Result<(), BackendError>,
    );

    /// Reports that the peer closed a connection after
    /// [`BackendIo::expect_close`].
    fn closed(&self, connection: u32);

    /// Reports an error that ends the instance.
    fn failed(&self, error: BackendError);
}

/// The local side of a channel.
#[derive(Debug, Clone)]
pub struct ChannelBinding {
    /// The channel.
    pub channel: ChannelId,
    /// The priority of the channel.
    pub class: TrafficClass,
    /// How the channel transfers guest memory.
    pub guest_memory: GuestMemoryMode,
    /// The receive buffers, or `None` if the peer cannot send messages.
    pub receive: Option<BufferPool>,
    /// The response buffers, or `None` if there are none.
    pub responses: Option<BufferPool>,
}

/// The receive side of the peer for a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct PeerReceive {
    /// The size of each buffer, in bytes.
    pub buffer_size: u32,
    /// The number of receive buffers.
    pub buffer_count: u32,
    /// The number of response buffers.
    pub response_buffers: u32,
}

/// The priority of a frame.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FrameClass {
    /// A control frame of the transport. Sent in order.
    TransportControl,
    /// A frame of a `Control`-class channel.
    ControlChannel,
    /// Any other frame.
    Bulk,
}

/// A part of the payload of a frame to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece {
    /// A part of one of the [`OutboundFrame::buffers`].
    Buffer {
        /// The index of the buffer.
        buffer: usize,
        /// The part of the buffer.
        range: Range<usize>,
    },
    /// Guest memory. With direct placement, the backend writes it to the same
    /// address on the peer, and it does not belong to the payload.
    Guest(GuestRange),
    /// A status code. It needs no buffer, so the core can always send it.
    Status([u8; REQUEST_STATUS_LEN as usize]),
}

/// A frame to send.
#[derive(Debug)]
pub struct OutboundFrame {
    /// The header. For a message that consists only of directly placed guest
    /// memory, no frame is sent, and only the channel is valid.
    pub header: FrameHeader,
    /// The extensions of the header.
    pub extensions: ExtensionBytes,
    /// The buffers that the pieces refer to.
    pub buffers: SmallVec<[PoolBuffer; 2]>,
    /// The payload, in order.
    pub pieces: SmallVec<[Piece; 4]>,
    /// The priority.
    pub class: FrameClass,
    /// Whether the guest memory in `pieces` is placed directly.
    pub placement: bool,
    /// The permit for this frame, if the channel needs one.
    pub permit: Option<SendPermit>,
    /// The reservation for this frame, if it is a control frame. The backend
    /// drops it when the frame is queued.
    pub reservation: Option<ControlReservation>,
    /// Identifies the frame in calls to the sink.
    pub token: CompletionToken,
    /// Not used by the core. A backend can store a value here until it sends the
    /// frame.
    pub backend_data: u64,
}

impl OutboundFrame {
    /// Returns whether a frame is sent to the peer, i.e. whether the message
    /// contains more than directly placed guest memory.
    pub fn has_frame(&self) -> bool {
        !self.placement || self.header.sequence.get() != 0
    }

    /// Returns the size of the frame on the wire, in bytes. Directly placed
    /// guest memory does not count.
    pub fn wire_len(&self) -> u64 {
        if self.has_frame() {
            FRAME_HEADER_SIZE as u64
                + self.extensions.as_bytes().len() as u64
                + u64::from(self.header.payload_len.get())
        } else {
            0
        }
    }

    /// Returns the number of bytes that the backend transfers for the frame,
    /// including directly placed guest memory.
    pub fn transfer_len(&self) -> u64 {
        let placed = self.pieces.iter().map(|piece| match piece {
            Piece::Guest(range) if self.placement => range.len,
            _ => 0,
        });
        self.wire_len() + placed.sum::<u64>()
    }
}

/// Where a backend writes the payload of a received frame.
#[derive(Debug)]
#[non_exhaustive]
pub enum InboundTarget {
    /// The first `payload_len` bytes of a buffer.
    Buffer(PoolBuffer),
    /// The backend skips the payload.
    Discard,
    /// The memory for a compressed payload.
    Staged(StagingTarget),
}

/// The payload of a received frame.
#[derive(Debug)]
#[non_exhaustive]
pub enum InboundPayload {
    /// The first `payload_len` bytes of a buffer.
    Buffer(PoolBuffer),
    /// The payload was skipped.
    Discarded,
    /// A compressed payload.
    Staged(StagedPayload),
}

/// A received frame.
#[derive(Debug)]
pub struct InboundFrame {
    /// The header.
    pub header: FrameHeader,
    /// The extensions of the header.
    pub extensions: ExtensionBytes,
    /// The payload.
    pub payload: InboundPayload,
}

/// Identifies a frame that the core submitted.
///
/// The content is for the core. A backend only returns the token.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum CompletionToken {
    /// A control frame.
    Control,
    /// A data or request frame.
    Message {
        /// The channel.
        channel: ChannelId,
        /// The sequence number.
        sequence: u64,
    },
    /// A response or a request status.
    Terminal {
        /// The channel.
        channel: ChannelId,
    },
    /// Directly placed guest memory without a frame.
    Placement {
        /// The channel.
        channel: ChannelId,
        /// Identifies the placement.
        id: u64,
    },
}

/// What a completion means.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum CompletionKind {
    /// The backend no longer needs the data. The peer may not have it yet.
    Transmitted,
    /// The directly placed guest memory is visible on the peer, and the frame,
    /// if there is one, is transmitted.
    Placed,
}

/// Which frames a [cut](BackendIo::cut) removes.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum CutScope {
    /// Data frames, request frames and placements.
    DataAndRequests,
    /// All frames and placements.
    All,
}

/// The number of frames that a backend transmitted on a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ChannelCut {
    /// The channel.
    pub channel: ChannelId,
    /// The number of data and request frames.
    pub data_frames: u64,
    /// The number of terminal frames.
    pub terminal_frames: u64,
}

/// Statistics of a connection.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct ConnectionStats {
    /// The number of bytes sent, including headers.
    pub bytes_sent: u64,
    /// The number of bytes received, including headers.
    pub bytes_received: u64,
    /// The number of frames sent.
    pub frames_sent: u64,
    /// The number of frames received.
    pub frames_received: u64,
    /// The number of system calls to send data.
    pub send_calls: u64,
    /// The number of system calls to receive data.
    pub receive_calls: u64,
    /// The size of the guest memory that the backend had to copy, because the
    /// kernel could not access it directly.
    pub guest_bytes_copied: u64,
    /// The time during which the backend had data to send, but the connection
    /// accepted none.
    pub write_blocked: Duration,
    /// Whether the connection currently accepts no data, although the backend
    /// has data to send. The core fails the instance if this lasts too long and
    /// `bytes_sent` does not change.
    pub is_blocked: bool,
}

/// Counts what [`ConnectionStats`] reports.
#[derive(Debug, Default, Inspect)]
pub struct ConnectionCounters {
    /// The number of bytes sent.
    pub bytes_sent: SharedCounter,
    /// The number of bytes received.
    pub bytes_received: SharedCounter,
    /// The number of frames sent.
    pub frames_sent: SharedCounter,
    /// The number of frames received.
    pub frames_received: SharedCounter,
    /// The number of system calls to send data.
    pub send_calls: SharedCounter,
    /// The number of system calls to receive data.
    pub receive_calls: SharedCounter,
    /// The size of the guest memory that the backend had to copy.
    pub guest_bytes_copied: SharedCounter,
    /// The time during which the connection accepted no data, in nanoseconds.
    pub write_blocked_ns: SharedCounter,
    /// Whether the connection currently accepts no data.
    pub is_blocked: AtomicBool,
}

impl ConnectionCounters {
    /// Returns the current values.
    pub fn stats(&self) -> ConnectionStats {
        ConnectionStats {
            bytes_sent: self.bytes_sent.get(),
            bytes_received: self.bytes_received.get(),
            frames_sent: self.frames_sent.get(),
            frames_received: self.frames_received.get(),
            send_calls: self.send_calls.get(),
            receive_calls: self.receive_calls.get(),
            guest_bytes_copied: self.guest_bytes_copied.get(),
            write_blocked: Duration::from_nanos(self.write_blocked_ns.get()),
            is_blocked: self.is_blocked.load(Ordering::Relaxed),
        }
    }
}

/// The right to send one message or placement.
///
/// The backend consumes it when it sends the frame. Dropping an unused permit
/// returns the resource behind it.
pub struct SendPermit(Option<Box<dyn FnOnce() + Send + Sync>>);

impl SendPermit {
    /// Returns a permit that calls `release` if it is dropped unused.
    pub fn new(release: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self(Some(Box::new(release)))
    }

    /// Uses the permit.
    pub fn consume(mut self) {
        self.0 = None;
    }
}

impl Drop for SendPermit {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            release();
        }
    }
}

impl Debug for SendPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SendPermit").finish_non_exhaustive()
    }
}

/// Counts the [`ControlReservation`]s of a backend.
#[derive(Clone)]
pub struct ControlGate(Arc<GateInner>);

struct GateInner {
    reservations: AtomicUsize,
    released: Box<dyn Fn() + Send + Sync>,
}

impl ControlGate {
    /// Returns a gate that calls `released` when the last reservation is
    /// dropped.
    pub fn new(released: impl Fn() + Send + Sync + 'static) -> Self {
        Self(Arc::new(GateInner {
            reservations: AtomicUsize::new(0),
            released: Box::new(released),
        }))
    }

    /// Creates a reservation.
    pub fn reserve(&self) -> ControlReservation {
        self.0.reservations.fetch_add(1, Ordering::SeqCst);
        ControlReservation(self.0.clone())
    }

    /// Returns whether a control frame is announced.
    pub fn is_reserved(&self) -> bool {
        self.0.reservations.load(Ordering::SeqCst) != 0
    }
}

/// Announces a control frame. See [`BackendIo::reserve_control`].
pub struct ControlReservation(Arc<GateInner>);

impl Drop for ControlReservation {
    fn drop(&mut self) {
        if self.0.reservations.fetch_sub(1, Ordering::SeqCst) == 1 {
            (self.0.released)();
        }
    }
}

impl Debug for ControlReservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ControlReservation").finish_non_exhaustive()
    }
}
