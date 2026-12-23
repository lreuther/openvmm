// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Errors of the transport.

use crate::ChannelId;
use crate::backend::BackendError;
use guestmem::GuestMemoryError;
use migration_transport_protocol::block::BlockError;
use migration_transport_protocol::capability::CapabilityId;
use migration_transport_protocol::control::ControlError;
use migration_transport_protocol::control::RejectReason;
use migration_transport_protocol::extension::ExtensionError;
use migration_transport_protocol::header::FrameType;
use migration_transport_protocol::header::HeaderError;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

/// Why a node aborted the transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortReason {
    /// A code that the application defines.
    pub code: u32,
    /// A description for diagnosis. The transport shortens long texts.
    pub text: String,
}

impl std::fmt::Display for AbortReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (code {})", self.text, self.code)
    }
}

/// An error of an operation on a channel or an instance.
#[derive(Debug, Clone, Error)]
#[non_exhaustive]
pub enum TransportError {
    /// The transfer was aborted.
    #[error("transfer was aborted{}: {reason}", if *.by_peer { " by the peer" } else { "" })]
    Aborted {
        /// Whether the peer aborted it.
        by_peer: bool,
        /// The reason.
        reason: AbortReason,
    },
    /// The instance failed.
    #[error("transport instance failed")]
    Failed(#[source] Arc<FatalError>),
    /// This node closed the direction of the channel, or the instance.
    #[error("channel is closed")]
    ChannelClosed,
    /// A node reset the channel. Messages may be lost.
    #[error("channel was reset")]
    ChannelReset,
    /// The peer could not process a message or request.
    #[error("peer rejected message {sequence} with code {code}")]
    PeerRejected {
        /// The code that the peer passed.
        code: u32,
        /// The sequence number of the message.
        sequence: u64,
    },
    /// The message does not fit into a buffer.
    #[error("message of {size} bytes exceeds the limit of {limit} bytes")]
    MessageTooLarge {
        /// The size.
        size: u64,
        /// The limit.
        limit: u64,
    },
    /// The peer processed the request but sent no response.
    #[error("request has no response")]
    NoResponse,
    /// The operation that this one waited for was cancelled.
    #[error("operation was cancelled")]
    Cancelled,
    /// The call is not valid for the channel or its state.
    #[error("invalid argument: {0}")]
    InvalidArgument(&'static str),
    /// A limit of the instance is reached.
    #[error("resource limit reached: {0}")]
    ResourceExhausted(&'static str),
}

/// An error that ends an instance.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum FatalError {
    /// The backend failed, e.g. because a connection was lost.
    #[error("backend failed")]
    Backend(#[source] BackendError),
    /// The peer violated the protocol.
    #[error("peer violated the protocol")]
    Protocol(#[source] ProtocolError),
    /// Guest memory could not be accessed.
    #[error("guest memory access failed")]
    GuestMemory(#[source] GuestMemoryError),
    /// The peer sent nothing for too long.
    #[error("no data from the peer for {0:?}")]
    LivenessTimeout(Duration),
    /// A message is missing although later ones arrived.
    #[error("message on channel {channel} is missing for {timeout:?}")]
    GapTimeout {
        /// The channel.
        channel: ChannelId,
        /// The timeout.
        timeout: Duration,
    },
    /// The abort procedure did not complete.
    #[error("abort did not complete within {0:?}")]
    AbortTimeout(Duration),
    /// The graceful shutdown did not complete.
    #[error("shutdown did not complete within {0:?}")]
    ShutdownTimeout(Duration),
    /// The instance was dropped without a shutdown.
    #[error("transport instance was dropped")]
    Dropped,
}

impl From<BackendError> for FatalError {
    fn from(error: BackendError) -> Self {
        match error {
            BackendError::Protocol(error) => Self::Protocol(error),
            BackendError::GuestMemory(error) => Self::GuestMemory(error),
            error => Self::Backend(error),
        }
    }
}

impl From<ProtocolError> for FatalError {
    fn from(error: ProtocolError) -> Self {
        Self::Protocol(error)
    }
}

/// A violation of the protocol by the peer.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProtocolError {
    /// A frame header is invalid.
    #[error("invalid frame header")]
    Header(#[from] HeaderError),
    /// The extensions of a frame are invalid.
    #[error("invalid header extensions")]
    Extension(#[from] ExtensionError),
    /// A control payload is invalid.
    #[error("invalid control payload")]
    Control(#[from] ControlError),
    /// A compressed payload is invalid.
    #[error("invalid compressed payload")]
    Block(#[from] BlockError),
    /// A compressed block cannot be decoded.
    #[error("invalid compressed block")]
    Decompression,
    /// A frame type is not allowed in the current state of the instance.
    #[error("unexpected frame of type {0:?}")]
    UnexpectedFrame(FrameType),
    /// Control frames were lost, repeated or reordered.
    #[error("control frame has sequence number {actual} instead of {expected}")]
    ControlSequence {
        /// The expected sequence number.
        expected: u64,
        /// The sequence number of the frame.
        actual: u64,
    },
    /// A frame violates a rule of its channel.
    #[error("violation on channel {channel}")]
    Channel {
        /// The channel ID that the frame names.
        channel: ChannelId,
        /// The violated rule.
        #[source]
        violation: ChannelViolation,
    },
    /// The peer exceeds a limit.
    #[error("peer exceeds the limit for {0}")]
    LimitExceeded(&'static str),
}

/// A rule of a channel that the peer violated.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChannelViolation {
    /// The channel does not exist.
    #[error("channel does not exist")]
    Unknown,
    /// The proposal uses an invalid or used ID, or a key that is open.
    #[error("invalid channel proposal")]
    InvalidProposal,
    /// The frame is not allowed in the state of the channel.
    #[error("frame is not allowed in the state of the channel")]
    InvalidState,
    /// A message arrived twice.
    #[error("message {0} is a duplicate")]
    Duplicate(u64),
    /// A message is outside the receive window.
    #[error("message {0} is outside the receive window")]
    OutsideWindow(u64),
    /// The generations of the messages decrease.
    #[error("message {0} has an inconsistent generation")]
    InvalidGeneration(u64),
    /// The content does not fit into a buffer.
    #[error("content of {0} bytes does not fit into a buffer")]
    TooLong(u32),
    /// The channel does not allow compressed frames.
    #[error("channel does not allow compressed frames")]
    CompressionNotAllowed,
    /// The channel does not use direct placement.
    #[error("channel does not allow placed guest memory")]
    PlacementNotAllowed,
    /// A terminal frame does not name an outstanding request.
    #[error("no outstanding request {0}")]
    UnknownRequest(u64),
    /// An acknowledgement goes backwards or covers messages that were not sent.
    #[error("invalid acknowledgement through message {0}")]
    InvalidAck(u64),
    /// The peer reports a number of frames that does not match the received
    /// frames.
    #[error("invalid count of {0} transmitted frames")]
    InvalidCount(u64),
}

impl ChannelViolation {
    pub(crate) fn on(self, channel: ChannelId) -> ProtocolError {
        ProtocolError::Channel {
            channel,
            violation: self,
        }
    }
}

/// An error during the setup of an instance.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SetupError {
    /// The configuration is invalid.
    #[error("invalid configuration: {0}")]
    InvalidConfig(&'static str),
    /// The backend could not be started.
    #[error("failed to start the backend")]
    Backend(#[source] BackendError),
    /// The nodes have no protocol version in common.
    #[error("no common protocol version: local {local:?}, peer {peer:?}")]
    VersionMismatch {
        /// The oldest and newest version of this node.
        local: (u32, u32),
        /// The oldest and newest version of the peer.
        peer: (u32, u32),
    },
    /// The nodes have the same role or different instance IDs.
    #[error("peer belongs to a different migration attempt or has the same role")]
    InstanceMismatch,
    /// A required capability is missing or has incompatible parameters.
    #[error("required capability {0:?} is missing or incompatible")]
    CapabilityMissing(CapabilityId),
    /// The nodes do not agree on a protection.
    #[error("nodes require different protection")]
    ProtectionMismatch,
    /// Software encryption is required, but not available.
    #[error("software encryption is not available")]
    SoftwareEncryptionUnavailable,
    /// The control delay bound exceeds the limit or is unknown.
    #[error("control delay bound {bound:?} exceeds the limit of {limit} bytes")]
    ControlDelayLimit {
        /// The bound in bytes, or `None` if it is unknown.
        bound: Option<u64>,
        /// The limit in bytes.
        limit: u64,
    },
    /// The peer did not answer in time.
    #[error("negotiation did not complete within {0:?}")]
    Timeout(Duration),
    /// The instance failed during setup.
    #[error("transport instance failed during setup")]
    Failed(#[source] Arc<FatalError>),
}

/// An error while a channel is opened.
#[derive(Debug, Clone, Error)]
#[non_exhaustive]
pub enum ChannelOpenError {
    /// The configuration is invalid.
    #[error("invalid channel configuration: {0}")]
    InvalidConfig(&'static str),
    /// The key is already open on this node.
    #[error("channel key is already open")]
    KeyInUse,
    /// The nodes disagree on a property that must be equal.
    #[error("nodes opened the channel with different properties")]
    Mismatch,
    /// The peer rejected the channel.
    #[error("peer rejected the channel: {0:?}")]
    Rejected(RejectReason),
    /// The buffers do not fit into the memory of the instance.
    #[error("not enough memory for the buffers of the channel")]
    ResourceExhausted,
    /// The channel would raise the control delay bound above the limit.
    #[error("control delay bound {bound:?} exceeds the limit of {limit} bytes")]
    ControlDelayLimit {
        /// The bound in bytes, or `None` if it is unknown.
        bound: Option<u64>,
        /// The limit in bytes.
        limit: u64,
    },
    /// The instance is not usable.
    #[error(transparent)]
    Transport(#[from] TransportError),
}
