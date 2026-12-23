// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Payloads of control frames.

use crate::CONTROL_CHANNEL;
use crate::MAX_CHANNEL_KEY_LEN;
use crate::MAX_CONTROL_PAYLOAD;
use crate::MAX_INSTANCE_ID_LEN;
use crate::Role;
use crate::capability::Capabilities;
use crate::cursor::Reader;
use crate::cursor::Writer;
use crate::cursor::require_zero;
use crate::header::FrameType;
use thiserror::Error;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::Unaligned;
use zerocopy::little_endian::U16;
use zerocopy::little_endian::U32;
use zerocopy::little_endian::U64;

/// The maximum number of entries in an `ACK` frame.
pub const MAX_ACK_ENTRIES: usize = MAX_CONTROL_PAYLOAD / size_of::<AckEntry>();

/// The maximum number of entries in an `ABORT_CUT` frame.
pub const MAX_ABORT_CUT_ENTRIES: usize =
    (MAX_CONTROL_PAYLOAD - size_of::<AbortCutWire>()) / size_of::<AbortCutEntry>();

/// The maximum number of connections, which is also the maximum number of entries
/// in a `PONG` frame.
pub const MAX_CONNECTIONS: usize =
    (MAX_CONTROL_PAYLOAD - size_of::<U64>()) / size_of::<ReceiveProgress>();

/// The maximum length of the payload of a signal, in bytes.
pub const MAX_SIGNAL_PAYLOAD: usize = MAX_CONTROL_PAYLOAD - size_of::<CodeWire>();

/// The maximum length of the text of an abort reason, in bytes.
pub const MAX_ABORT_TEXT: usize = MAX_CONTROL_PAYLOAD - size_of::<CodeWire>();

/// A rule that a control payload violates.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ControlError {
    /// The frame type has no control payload.
    #[error("frame type {0:?} is not a control frame")]
    NotControl(FrameType),
    /// The payload ends within a field.
    #[error("payload is truncated")]
    Truncated,
    /// The payload has bytes after the last field.
    #[error("payload has trailing bytes")]
    TrailingBytes,
    /// A reserved field or padding is not zero.
    #[error("reserved field is not zero")]
    ReservedNotZero,
    /// A field has a value that is not allowed.
    #[error("invalid {field} {value}")]
    InvalidValue {
        /// The name of the field.
        field: &'static str,
        /// The value.
        value: u64,
    },
    /// A text is not valid UTF-8.
    #[error("{0} is not valid UTF-8")]
    InvalidUtf8(&'static str),
    /// The capabilities are not in strictly ascending order.
    #[error("capabilities are not in ascending order")]
    CapabilityOrder,
    /// The payload does not fit into a control frame or into the buffer.
    #[error("payload is too long")]
    TooLong,
}

wire_enum! {
    /// How a channel transfers guest memory.
    pub enum GuestMemoryMode {
        /// Not at all.
        None = 1,
        /// Through the receive buffers of the channel.
        Buffered = 2,
        /// Directly into the guest memory of the destination.
        DirectPlacement = 3,
    }
}

wire_enum! {
    /// Whether a channel uses software encryption when it is active.
    pub enum ChannelProtection {
        /// The channel is protected like the instance.
        Default = 1,
        /// The payload is neither encrypted nor compressed.
        OptOut = 2,
    }
}

wire_enum! {
    /// The priority of a channel.
    pub enum TrafficClass {
        /// Small, latency-sensitive messages.
        Control = 1,
        /// All other messages.
        Bulk = 2,
    }
}

wire_enum! {
    /// Whether an abort affects a channel.
    pub enum AbortScope {
        /// An abort fails the channel.
        Affected = 1,
        /// The channel stays usable after an abort.
        Exempt = 2,
    }
}

wire_enum! {
    /// Why a node rejected a proposed channel.
    pub enum RejectReason {
        /// The agreement fields differ.
        Mismatch = 1,
        /// Both nodes proposed the channel, and the other proposal won.
        Crossed = 2,
        /// The channel exceeds a limit of the node.
        Limit = 3,
        /// The channel would exceed the control delay limit.
        DelayLimit = 4,
    }
}

wire_enum! {
    /// How a direction of a channel ends.
    pub enum CloseMode {
        /// All messages were processed.
        Graceful = 1,
        /// The receiver discards the messages it did not deliver.
        Reset = 2,
    }
}

/// The receive side of a node for one channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ReceiveParameters {
    /// The size of each receive and response buffer, in bytes.
    pub buffer_size: u32,
    /// The receive window. Zero if the peer cannot send messages.
    pub buffer_count: u32,
    /// The number of response buffers.
    pub response_buffers: u32,
    /// Whether the node delivers messages in order.
    pub in_order: bool,
}

/// The properties of a channel that must be equal on both nodes.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ChannelAgreement {
    /// How the channel transfers guest memory.
    pub guest_memory: GuestMemoryMode,
    /// The protection of the channel.
    pub protection: ChannelProtection,
    /// The priority of the channel.
    pub class: TrafficClass,
    /// Whether an abort affects the channel.
    pub abort_scope: AbortScope,
}

/// An entry of an `ACK` frame.
#[repr(C)]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct AckEntry {
    /// The channel.
    pub channel: U32,
    /// Reserved, zero.
    pub reserved: U32,
    /// All messages up to this sequence number are processed.
    pub processed_through: U64,
}

/// An entry of an `ABORT_CUT` frame.
#[repr(C)]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct AbortCutEntry {
    /// The channel.
    pub channel: U32,
    /// Reserved, zero.
    pub reserved: U32,
    /// The number of data and request frames sent on the channel.
    pub data_frames: U64,
    /// The number of terminal frames sent on the channel.
    pub terminal_frames: U64,
}

/// What a node has received on a connection. An entry of a `PONG` frame.
#[repr(C)]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct ReceiveProgress {
    /// The number of complete frames.
    pub frames: U64,
    /// A value that changes when any data arrives, for example a part of a large
    /// frame.
    pub activity: U64,
}

/// A control message.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum ControlMessage<'a> {
    /// See [`FrameType::HELLO`]. All protocol versions use the same layout.
    Hello {
        /// The oldest version that the node supports.
        min_version: u32,
        /// The newest version that the node supports.
        max_version: u32,
        /// The role of the node.
        role: Role,
        /// The instance ID.
        instance_id: &'a str,
    },
    /// See [`FrameType::CAPABILITIES`]. Use
    /// [`encode_capabilities`](crate::capability::encode_capabilities) to
    /// create the payload.
    Capabilities(Capabilities<'a>),
    /// See [`FrameType::ACK`].
    Ack(&'a [AckEntry]),
    /// See [`FrameType::CHANNEL_OPEN`].
    ChannelOpen {
        /// The proposed channel ID.
        channel: u32,
        /// The channel key.
        key: &'a str,
        /// The receive side of the sending node.
        receive: ReceiveParameters,
        /// The properties that both nodes must agree on.
        agreement: ChannelAgreement,
    },
    /// See [`FrameType::CHANNEL_ACCEPT`].
    ChannelAccept {
        /// The channel ID.
        channel: u32,
        /// The receive side of the sending node.
        receive: ReceiveParameters,
        /// The properties that both nodes must agree on.
        agreement: ChannelAgreement,
    },
    /// See [`FrameType::CHANNEL_REJECT`].
    ChannelReject {
        /// The channel ID.
        channel: u32,
        /// The reason.
        reason: RejectReason,
    },
    /// See [`FrameType::CHANNEL_CLOSE`].
    ChannelClose {
        /// The channel ID.
        channel: u32,
        /// How the direction ends.
        mode: CloseMode,
        /// The number of data and request frames sent on the channel.
        frames_transmitted: u64,
    },
    /// See [`FrameType::CHANNEL_ERROR`].
    ChannelError {
        /// The channel ID.
        channel: u32,
        /// The sequence number of the rejected message.
        sequence: u64,
        /// The code of the application.
        code: u32,
    },
    /// See [`FrameType::SIGNAL`].
    Signal {
        /// The code of the application.
        code: u32,
        /// The payload of the application.
        payload: &'a [u8],
    },
    /// See [`FrameType::ABORT`].
    Abort {
        /// The code of the application.
        code: u32,
        /// A description for diagnosis.
        text: &'a str,
    },
    /// See [`FrameType::ABORT_CUT`].
    AbortCut {
        /// Whether this is the last frame of the report.
        last: bool,
        /// The counts. Only the last frame can be empty.
        entries: &'a [AbortCutEntry],
    },
    /// See [`FrameType::PING`].
    Ping {
        /// A value that the peer returns.
        nonce: u64,
    },
    /// See [`FrameType::PONG`].
    Pong {
        /// The value of the `PING`.
        nonce: u64,
        /// What the node has received on each connection, in the order of their
        /// index.
        received: &'a [ReceiveProgress],
    },
    /// See [`FrameType::GOODBYE`].
    Goodbye,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct HelloWire {
    min_version: U32,
    max_version: U32,
    role: u8,
    reserved: [u8; 5],
    instance_id_len: U16,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ReceiveWire {
    buffer_size: U32,
    buffer_count: U32,
    response_buffers: U32,
    in_order: u8,
    reserved: [u8; 3],
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct AgreementWire {
    guest_memory: u8,
    protection: u8,
    class: u8,
    abort_scope: u8,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ChannelOpenWire {
    channel: U32,
    agreement: AgreementWire,
    receive: ReceiveWire,
    reserved: [u8; 6],
    key_len: U16,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ChannelAcceptWire {
    channel: U32,
    agreement: AgreementWire,
    receive: ReceiveWire,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ChannelRejectWire {
    channel: U32,
    reason: u8,
    reserved: [u8; 3],
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ChannelCloseWire {
    channel: U32,
    mode: u8,
    reserved: [u8; 3],
    frames_transmitted: U64,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ChannelErrorWire {
    channel: U32,
    code: U32,
    sequence: U64,
}

/// The fixed part of `SIGNAL` and `ABORT` payloads.
#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct CodeWire {
    code: U32,
    reserved: U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct AbortCutWire {
    last: u8,
    reserved: [u8; 7],
}

fn invalid(field: &'static str, value: impl Into<u64>) -> ControlError {
    ControlError::InvalidValue {
        field,
        value: value.into(),
    }
}

fn parse_bool(field: &'static str, value: u8) -> Result<bool, ControlError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid(field, value)),
    }
}

fn parse_text<'a>(field: &'static str, bytes: &'a [u8]) -> Result<&'a str, ControlError> {
    str::from_utf8(bytes).map_err(|_| ControlError::InvalidUtf8(field))
}

fn check_channel(channel: u32) -> Result<(), ControlError> {
    if channel == CONTROL_CHANNEL {
        return Err(invalid("channel", channel));
    }
    Ok(())
}

fn check_len(field: &'static str, len: usize, max: usize) -> Result<(), ControlError> {
    if len == 0 || len > max {
        return Err(invalid(field, len as u64));
    }
    Ok(())
}

impl ReceiveParameters {
    fn from_wire(wire: &ReceiveWire) -> Result<Self, ControlError> {
        require_zero(&wire.reserved)?;
        Ok(Self {
            buffer_size: wire.buffer_size.get(),
            buffer_count: wire.buffer_count.get(),
            response_buffers: wire.response_buffers.get(),
            in_order: parse_bool("in-order flag", wire.in_order)?,
        })
    }

    fn to_wire(self) -> ReceiveWire {
        ReceiveWire {
            buffer_size: self.buffer_size.into(),
            buffer_count: self.buffer_count.into(),
            response_buffers: self.response_buffers.into(),
            in_order: self.in_order.into(),
            reserved: [0; 3],
        }
    }

    fn check(&self) -> Result<(), ControlError> {
        if self.buffer_size == 0 && (self.buffer_count != 0 || self.response_buffers != 0) {
            return Err(invalid("buffer size", 0u32));
        }
        Ok(())
    }
}

impl ChannelAgreement {
    fn from_wire(wire: &AgreementWire) -> Result<Self, ControlError> {
        Ok(Self {
            guest_memory: GuestMemoryMode::from_wire(wire.guest_memory)
                .ok_or(invalid("guest memory mode", wire.guest_memory))?,
            protection: ChannelProtection::from_wire(wire.protection)
                .ok_or(invalid("channel protection", wire.protection))?,
            class: TrafficClass::from_wire(wire.class)
                .ok_or(invalid("traffic class", wire.class))?,
            abort_scope: AbortScope::from_wire(wire.abort_scope)
                .ok_or(invalid("abort scope", wire.abort_scope))?,
        })
    }

    fn to_wire(self) -> AgreementWire {
        AgreementWire {
            guest_memory: self.guest_memory.to_wire(),
            protection: self.protection.to_wire(),
            class: self.class.to_wire(),
            abort_scope: self.abort_scope.to_wire(),
        }
    }
}

impl<'a> ControlMessage<'a> {
    /// Returns the frame type of the message.
    pub fn frame_type(&self) -> FrameType {
        match self {
            Self::Hello { .. } => FrameType::HELLO,
            Self::Capabilities(_) => FrameType::CAPABILITIES,
            Self::Ack(_) => FrameType::ACK,
            Self::ChannelOpen { .. } => FrameType::CHANNEL_OPEN,
            Self::ChannelAccept { .. } => FrameType::CHANNEL_ACCEPT,
            Self::ChannelReject { .. } => FrameType::CHANNEL_REJECT,
            Self::ChannelClose { .. } => FrameType::CHANNEL_CLOSE,
            Self::ChannelError { .. } => FrameType::CHANNEL_ERROR,
            Self::Signal { .. } => FrameType::SIGNAL,
            Self::Abort { .. } => FrameType::ABORT,
            Self::AbortCut { .. } => FrameType::ABORT_CUT,
            Self::Ping { .. } => FrameType::PING,
            Self::Pong { .. } => FrameType::PONG,
            Self::Goodbye => FrameType::GOODBYE,
        }
    }

    /// Parses and validates the payload of a control frame.
    pub fn parse(frame_type: FrameType, payload: &'a [u8]) -> Result<Self, ControlError> {
        if payload.len() > MAX_CONTROL_PAYLOAD {
            return Err(ControlError::TooLong);
        }
        let mut reader = Reader::new(payload);
        let message = match frame_type {
            FrameType::HELLO => {
                let wire: HelloWire = reader.read()?;
                require_zero(&wire.reserved)?;
                let instance_id = reader.padded_bytes(wire.instance_id_len.get().into())?;
                reader.finish()?;
                Self::Hello {
                    min_version: wire.min_version.get(),
                    max_version: wire.max_version.get(),
                    role: Role::from_wire(wire.role).ok_or(invalid("role", wire.role))?,
                    instance_id: parse_text("instance ID", instance_id)?,
                }
            }
            FrameType::CAPABILITIES => Self::Capabilities(Capabilities::parse(reader.rest())?),
            FrameType::ACK => Self::Ack(reader.entries()?),
            FrameType::CHANNEL_OPEN => {
                let wire: ChannelOpenWire = reader.read()?;
                require_zero(&wire.reserved)?;
                let key = reader.padded_bytes(wire.key_len.get().into())?;
                reader.finish()?;
                Self::ChannelOpen {
                    channel: wire.channel.get(),
                    key: parse_text("channel key", key)?,
                    receive: ReceiveParameters::from_wire(&wire.receive)?,
                    agreement: ChannelAgreement::from_wire(&wire.agreement)?,
                }
            }
            FrameType::CHANNEL_ACCEPT => {
                let wire: ChannelAcceptWire = reader.read()?;
                reader.finish()?;
                Self::ChannelAccept {
                    channel: wire.channel.get(),
                    receive: ReceiveParameters::from_wire(&wire.receive)?,
                    agreement: ChannelAgreement::from_wire(&wire.agreement)?,
                }
            }
            FrameType::CHANNEL_REJECT => {
                let wire: ChannelRejectWire = reader.read()?;
                require_zero(&wire.reserved)?;
                reader.finish()?;
                Self::ChannelReject {
                    channel: wire.channel.get(),
                    reason: RejectReason::from_wire(wire.reason)
                        .ok_or(invalid("reject reason", wire.reason))?,
                }
            }
            FrameType::CHANNEL_CLOSE => {
                let wire: ChannelCloseWire = reader.read()?;
                require_zero(&wire.reserved)?;
                reader.finish()?;
                Self::ChannelClose {
                    channel: wire.channel.get(),
                    mode: CloseMode::from_wire(wire.mode)
                        .ok_or(invalid("close mode", wire.mode))?,
                    frames_transmitted: wire.frames_transmitted.get(),
                }
            }
            FrameType::CHANNEL_ERROR => {
                let wire: ChannelErrorWire = reader.read()?;
                reader.finish()?;
                Self::ChannelError {
                    channel: wire.channel.get(),
                    sequence: wire.sequence.get(),
                    code: wire.code.get(),
                }
            }
            FrameType::SIGNAL | FrameType::ABORT => {
                let wire: CodeWire = reader.read()?;
                require_zero(wire.reserved.as_bytes())?;
                let code = wire.code.get();
                if frame_type == FrameType::SIGNAL {
                    Self::Signal {
                        code,
                        payload: reader.rest(),
                    }
                } else {
                    Self::Abort {
                        code,
                        text: parse_text("abort text", reader.rest())?,
                    }
                }
            }
            FrameType::ABORT_CUT => {
                let wire: AbortCutWire = reader.read()?;
                require_zero(&wire.reserved)?;
                Self::AbortCut {
                    last: parse_bool("last flag", wire.last)?,
                    entries: reader.entries()?,
                }
            }
            FrameType::PING => {
                let nonce = reader.read::<U64>()?.get();
                reader.finish()?;
                Self::Ping { nonce }
            }
            FrameType::PONG => Self::Pong {
                nonce: reader.read::<U64>()?.get(),
                received: reader.entries()?,
            },
            FrameType::GOODBYE => {
                reader.finish()?;
                Self::Goodbye
            }
            _ => return Err(ControlError::NotControl(frame_type)),
        };
        message.check()?;
        Ok(message)
    }

    /// Encodes the payload into `buffer` and returns its length.
    ///
    /// Fails if a peer would reject the payload, or if it does not fit into
    /// `buffer`.
    pub fn encode(&self, buffer: &mut [u8]) -> Result<usize, ControlError> {
        self.check()?;
        let max_len = buffer.len().min(MAX_CONTROL_PAYLOAD);
        let mut writer = Writer::new(&mut buffer[..max_len]);
        match *self {
            Self::Hello {
                min_version,
                max_version,
                role,
                instance_id,
            } => {
                writer.write(&HelloWire {
                    min_version: min_version.into(),
                    max_version: max_version.into(),
                    role: role.to_wire(),
                    reserved: [0; 5],
                    // `check` limits the length.
                    instance_id_len: (instance_id.len() as u16).into(),
                })?;
                writer.write_padded(instance_id.as_bytes())?;
            }
            Self::Capabilities(capabilities) => writer.write(capabilities.as_bytes())?,
            Self::Ack(entries) => writer.write(entries)?,
            Self::ChannelOpen {
                channel,
                key,
                receive,
                agreement,
            } => {
                writer.write(&ChannelOpenWire {
                    channel: channel.into(),
                    agreement: agreement.to_wire(),
                    receive: receive.to_wire(),
                    reserved: [0; 6],
                    // `check` limits the length.
                    key_len: (key.len() as u16).into(),
                })?;
                writer.write_padded(key.as_bytes())?;
            }
            Self::ChannelAccept {
                channel,
                receive,
                agreement,
            } => writer.write(&ChannelAcceptWire {
                channel: channel.into(),
                agreement: agreement.to_wire(),
                receive: receive.to_wire(),
            })?,
            Self::ChannelReject { channel, reason } => writer.write(&ChannelRejectWire {
                channel: channel.into(),
                reason: reason.to_wire(),
                reserved: [0; 3],
            })?,
            Self::ChannelClose {
                channel,
                mode,
                frames_transmitted,
            } => writer.write(&ChannelCloseWire {
                channel: channel.into(),
                mode: mode.to_wire(),
                reserved: [0; 3],
                frames_transmitted: frames_transmitted.into(),
            })?,
            Self::ChannelError {
                channel,
                sequence,
                code,
            } => writer.write(&ChannelErrorWire {
                channel: channel.into(),
                code: code.into(),
                sequence: sequence.into(),
            })?,
            Self::Signal { code, payload } => {
                writer.write(&CodeWire {
                    code: code.into(),
                    reserved: 0.into(),
                })?;
                writer.write(payload)?;
            }
            Self::Abort { code, text } => {
                writer.write(&CodeWire {
                    code: code.into(),
                    reserved: 0.into(),
                })?;
                writer.write(text.as_bytes())?;
            }
            Self::AbortCut { last, entries } => {
                writer.write(&AbortCutWire {
                    last: last.into(),
                    reserved: [0; 7],
                })?;
                writer.write(entries)?;
            }
            Self::Ping { nonce } => writer.write(&U64::from(nonce))?,
            Self::Pong { nonce, received } => {
                writer.write(&U64::from(nonce))?;
                writer.write(received)?;
            }
            Self::Goodbye => {}
        }
        Ok(writer.len())
    }

    /// Checks the rules for field values. Parsing and encoding share them, so a
    /// node never sends a payload that it would reject.
    fn check(&self) -> Result<(), ControlError> {
        match *self {
            Self::Hello {
                min_version,
                max_version,
                role: _,
                instance_id,
            } => {
                if min_version == 0 {
                    return Err(invalid("minimum version", min_version));
                }
                if max_version < min_version {
                    return Err(invalid("maximum version", max_version));
                }
                check_len("instance ID length", instance_id.len(), MAX_INSTANCE_ID_LEN)
            }
            Self::Ack(entries) => {
                check_len("entry count", entries.len(), MAX_ACK_ENTRIES)?;
                for entry in entries {
                    check_channel(entry.channel.get())?;
                    require_zero(entry.reserved.as_bytes())?;
                }
                Ok(())
            }
            Self::ChannelOpen {
                channel,
                key,
                receive,
                agreement: _,
            } => {
                check_channel(channel)?;
                check_len("channel key length", key.len(), MAX_CHANNEL_KEY_LEN)?;
                receive.check()
            }
            Self::ChannelAccept {
                channel,
                receive,
                agreement: _,
            } => {
                check_channel(channel)?;
                receive.check()
            }
            Self::ChannelReject { channel, .. } | Self::ChannelClose { channel, .. } => {
                check_channel(channel)
            }
            Self::ChannelError {
                channel, sequence, ..
            } => {
                check_channel(channel)?;
                if sequence == 0 {
                    return Err(invalid("sequence number", sequence));
                }
                Ok(())
            }
            Self::AbortCut { last, entries } => {
                if entries.is_empty() && !last {
                    return Err(invalid("entry count", 0u32));
                }
                for entry in entries {
                    check_channel(entry.channel.get())?;
                    require_zero(entry.reserved.as_bytes())?;
                }
                Ok(())
            }
            // The buffer limits the length of the variable parts.
            Self::Capabilities(_)
            | Self::Signal { .. }
            | Self::Abort { .. }
            | Self::Ping { .. }
            | Self::Pong { .. }
            | Self::Goodbye => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    const RECEIVE: ReceiveParameters = ReceiveParameters {
        buffer_size: 0x0040_0000,
        buffer_count: 8,
        response_buffers: 2,
        in_order: true,
    };

    const AGREEMENT: ChannelAgreement = ChannelAgreement {
        guest_memory: GuestMemoryMode::Buffered,
        protection: ChannelProtection::Default,
        class: TrafficClass::Bulk,
        abort_scope: AbortScope::Exempt,
    };

    fn hello(instance_id: &str) -> ControlMessage<'_> {
        ControlMessage::Hello {
            min_version: 1,
            max_version: 2,
            role: Role::Destination,
            instance_id,
        }
    }

    fn open(key: &str) -> ControlMessage<'_> {
        ControlMessage::ChannelOpen {
            channel: 0x8000_0001,
            key,
            receive: RECEIVE,
            agreement: AGREEMENT,
        }
    }

    fn encode(message: &ControlMessage<'_>) -> Vec<u8> {
        let mut buffer = vec![0xcc; MAX_CONTROL_PAYLOAD];
        let len = message.encode(&mut buffer).unwrap();
        buffer.truncate(len);
        buffer
    }

    #[test]
    fn layouts_are_fixed() {
        let ack = [AckEntry {
            channel: 1.into(),
            reserved: 0.into(),
            processed_through: 0x0102_0304_0506_0708.into(),
        }];
        let cut = [AbortCutEntry {
            channel: 1.into(),
            reserved: 0.into(),
            data_frames: 2.into(),
            terminal_frames: 3.into(),
        }];
        let cases: [(ControlMessage<'_>, &[u8]); 13] = [
            (
                hello("abc"),
                b"\x01\0\0\0\x02\0\0\0\x02\0\0\0\0\0\x03\0abc\0\0\0\0\0",
            ),
            (
                ControlMessage::Ack(&ack),
                b"\x01\0\0\0\0\0\0\0\x08\x07\x06\x05\x04\x03\x02\x01",
            ),
            (
                open("mem/0"),
                b"\x01\0\0\x80\x02\x01\x02\x02\
                  \0\0\x40\0\x08\0\0\0\x02\0\0\0\x01\0\0\0\
                  \0\0\0\0\0\0\x05\0mem/0\0\0\0",
            ),
            (
                ControlMessage::ChannelAccept {
                    channel: 5,
                    receive: RECEIVE,
                    agreement: AGREEMENT,
                },
                b"\x05\0\0\0\x02\x01\x02\x02\
                  \0\0\x40\0\x08\0\0\0\x02\0\0\0\x01\0\0\0",
            ),
            (
                ControlMessage::ChannelReject {
                    channel: 5,
                    reason: RejectReason::DelayLimit,
                },
                b"\x05\0\0\0\x04\0\0\0",
            ),
            (
                ControlMessage::ChannelClose {
                    channel: 5,
                    mode: CloseMode::Reset,
                    frames_transmitted: 6,
                },
                b"\x05\0\0\0\x02\0\0\0\x06\0\0\0\0\0\0\0",
            ),
            (
                ControlMessage::ChannelError {
                    channel: 5,
                    sequence: 6,
                    code: 7,
                },
                b"\x05\0\0\0\x07\0\0\0\x06\0\0\0\0\0\0\0",
            ),
            (
                ControlMessage::Signal {
                    code: 9,
                    payload: b"xyz",
                },
                b"\x09\0\0\0\0\0\0\0xyz",
            ),
            (
                ControlMessage::Abort {
                    code: 9,
                    text: "why",
                },
                b"\x09\0\0\0\0\0\0\0why",
            ),
            (
                ControlMessage::AbortCut {
                    last: true,
                    entries: &cut,
                },
                b"\x01\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\
                  \x02\0\0\0\0\0\0\0\x03\0\0\0\0\0\0\0",
            ),
            (ControlMessage::Ping { nonce: 1 }, b"\x01\0\0\0\0\0\0\0"),
            (
                ControlMessage::Pong {
                    nonce: 1,
                    received: &[ReceiveProgress {
                        frames: 2.into(),
                        activity: 3.into(),
                    }],
                },
                b"\x01\0\0\0\0\0\0\0\x02\0\0\0\0\0\0\0\x03\0\0\0\0\0\0\0",
            ),
            (ControlMessage::Goodbye, b""),
        ];
        for (message, bytes) in cases {
            assert_eq!(encode(&message), bytes, "{message:?}");
            assert_eq!(
                ControlMessage::parse(message.frame_type(), bytes),
                Ok(message)
            );
        }
    }

    #[test]
    fn accepts_largest_payloads() {
        let ack = [AckEntry {
            channel: 1.into(),
            reserved: 0.into(),
            processed_through: 1.into(),
        }; MAX_ACK_ENTRIES + 1];
        let cut = [AbortCutEntry {
            channel: 1.into(),
            reserved: 0.into(),
            data_frames: 1.into(),
            terminal_frames: 1.into(),
        }; MAX_ABORT_CUT_ENTRIES + 1];
        let received = [ReceiveProgress {
            frames: 1.into(),
            activity: 1.into(),
        }; MAX_CONNECTIONS + 1];
        let text = "x".repeat(MAX_ABORT_TEXT + 1);
        let messages = |extra: usize| {
            [
                hello(&text[..MAX_INSTANCE_ID_LEN + extra]),
                open(&text[..MAX_CHANNEL_KEY_LEN + extra]),
                ControlMessage::Ack(&ack[..MAX_ACK_ENTRIES + extra]),
                ControlMessage::AbortCut {
                    last: false,
                    entries: &cut[..MAX_ABORT_CUT_ENTRIES + extra],
                },
                ControlMessage::Pong {
                    nonce: 1,
                    received: &received[..MAX_CONNECTIONS + extra],
                },
                ControlMessage::Signal {
                    code: 0,
                    payload: &text.as_bytes()[..MAX_SIGNAL_PAYLOAD + extra],
                },
                ControlMessage::Abort {
                    code: 0,
                    text: &text[..MAX_ABORT_TEXT + extra],
                },
            ]
        };
        for message in messages(0) {
            let bytes = encode(&message);
            assert_eq!(
                ControlMessage::parse(message.frame_type(), &bytes),
                Ok(message)
            );
        }
        for message in messages(1) {
            let mut buffer = [0; 2 * MAX_CONTROL_PAYLOAD];
            assert!(
                message.encode(&mut buffer).is_err(),
                "{:?}",
                message.frame_type()
            );
        }
        assert_eq!(
            ControlMessage::parse(FrameType::SIGNAL, &[0; MAX_CONTROL_PAYLOAD + 1]),
            Err(ControlError::TooLong)
        );
    }

    #[test]
    fn rejects_every_truncation_and_extension() {
        for message in [
            hello("abc"),
            open("mem/0"),
            ControlMessage::ChannelAccept {
                channel: 5,
                receive: RECEIVE,
                agreement: AGREEMENT,
            },
            ControlMessage::ChannelReject {
                channel: 5,
                reason: RejectReason::Mismatch,
            },
            ControlMessage::ChannelClose {
                channel: 5,
                mode: CloseMode::Graceful,
                frames_transmitted: 6,
            },
            ControlMessage::ChannelError {
                channel: 5,
                sequence: 6,
                code: 7,
            },
            ControlMessage::Ping { nonce: 1 },
        ] {
            let mut bytes = encode(&message);
            for len in 0..bytes.len() {
                assert_eq!(
                    ControlMessage::parse(message.frame_type(), &bytes[..len]),
                    Err(ControlError::Truncated),
                    "{message:?} {len}"
                );
            }
            bytes.push(0);
            assert_eq!(
                ControlMessage::parse(message.frame_type(), &bytes),
                Err(ControlError::TrailingBytes),
                "{message:?}"
            );
        }
        // A partial entry.
        assert_eq!(
            ControlMessage::parse(FrameType::ACK, &[1; 17]),
            Err(ControlError::Truncated)
        );
    }

    /// Changes one byte of a valid payload and expects an error.
    #[test]
    fn rejects_invalid_fields() {
        let reserved = ControlError::ReservedNotZero;
        let ack = [AckEntry {
            channel: 1.into(),
            reserved: 0.into(),
            processed_through: 1.into(),
        }];
        let accept = ControlMessage::ChannelAccept {
            channel: 5,
            receive: RECEIVE,
            agreement: AGREEMENT,
        };
        let reject = ControlMessage::ChannelReject {
            channel: 5,
            reason: RejectReason::Limit,
        };
        let close = ControlMessage::ChannelClose {
            channel: 5,
            mode: CloseMode::Graceful,
            frames_transmitted: 0,
        };
        let error = ControlMessage::ChannelError {
            channel: 5,
            sequence: 6,
            code: 7,
        };
        let signal = ControlMessage::Signal {
            code: 1,
            payload: &[],
        };
        let cut = ControlMessage::AbortCut {
            last: true,
            entries: &[],
        };
        let cases = [
            (hello("abc"), 0, 0, invalid("minimum version", 0u32)),
            (hello("abc"), 0, 3, invalid("maximum version", 2u32)),
            (hello("abc"), 8, 3, invalid("role", 3u32)),
            (hello("abc"), 9, 1, reserved),
            (
                hello("abc"),
                16,
                0xff,
                ControlError::InvalidUtf8("instance ID"),
            ),
            (hello("abc"), 23, 1, ControlError::ReservedNotZero),
            (ControlMessage::Ack(&ack), 0, 0, invalid("channel", 0u32)),
            (
                ControlMessage::Ack(&ack),
                4,
                1,
                ControlError::ReservedNotZero,
            ),
            (accept, 0, 0, invalid("channel", 0u32)),
            (accept, 4, 0, invalid("guest memory mode", 0u32)),
            (accept, 5, 3, invalid("channel protection", 3u32)),
            (accept, 6, 0, invalid("traffic class", 0u32)),
            (accept, 7, 3, invalid("abort scope", 3u32)),
            (accept, 10, 0, invalid("buffer size", 0u32)),
            (accept, 20, 2, invalid("in-order flag", 2u32)),
            (accept, 21, 1, ControlError::ReservedNotZero),
            (open("mem/0"), 24, 1, ControlError::ReservedNotZero),
            (
                open("mem/0"),
                32,
                0xff,
                ControlError::InvalidUtf8("channel key"),
            ),
            (reject, 0, 0, invalid("channel", 0u32)),
            (reject, 4, 5, invalid("reject reason", 5u32)),
            (reject, 5, 1, ControlError::ReservedNotZero),
            (close, 0, 0, invalid("channel", 0u32)),
            (close, 4, 0, invalid("close mode", 0u32)),
            (close, 7, 1, ControlError::ReservedNotZero),
            (error, 0, 0, invalid("channel", 0u32)),
            (error, 8, 0, invalid("sequence number", 0u32)),
            (signal, 4, 1, ControlError::ReservedNotZero),
            (cut, 0, 2, invalid("last flag", 2u32)),
            (cut, 0, 0, invalid("entry count", 0u32)),
            (cut, 1, 1, ControlError::ReservedNotZero),
        ];
        for (message, offset, value, error) in cases {
            let mut bytes = encode(&message);
            bytes[offset] = value;
            assert_eq!(
                ControlMessage::parse(message.frame_type(), &bytes),
                Err(error),
                "{message:?} {offset}"
            );
        }
        assert_eq!(
            ControlMessage::parse(FrameType::ABORT, b"\0\0\0\0\0\0\0\0\xff"),
            Err(ControlError::InvalidUtf8("abort text"))
        );
        assert_eq!(
            ControlMessage::parse(FrameType::ACK, &[]),
            Err(invalid("entry count", 0u32))
        );
    }

    #[test]
    fn accepts_channel_without_receive_side() {
        let message = ControlMessage::ChannelAccept {
            channel: 5,
            receive: ReceiveParameters {
                buffer_size: 0,
                buffer_count: 0,
                response_buffers: 0,
                in_order: false,
            },
            agreement: AGREEMENT,
        };
        let bytes = encode(&message);
        assert_eq!(
            ControlMessage::parse(FrameType::CHANNEL_ACCEPT, &bytes),
            Ok(message)
        );
    }

    #[test]
    fn rejects_frames_without_control_payload() {
        for frame_type in [
            FrameType::DATA,
            FrameType::REQUEST_STATUS,
            FrameType::KEY_CONFIRM,
            FrameType(0xff),
        ] {
            assert_eq!(
                ControlMessage::parse(frame_type, &[]),
                Err(ControlError::NotControl(frame_type))
            );
        }
    }

    #[test]
    fn encode_reports_small_buffers() {
        assert_eq!(
            hello("abc").encode(&mut [0; 23]),
            Err(ControlError::TooLong)
        );
    }
}
