// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Frame header.

use crate::CONTROL_CHANNEL;
use crate::MAX_CONTROL_PAYLOAD;
use crate::block::BlockSize;
use crate::extension::MAX_EXTENSION_WORDS;
use bitfield_struct::bitfield;
use open_enum::open_enum;
use thiserror::Error;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::Unaligned;
use zerocopy::little_endian::U16;
use zerocopy::little_endian::U32;
use zerocopy::little_endian::U64;

/// The size of [`FrameHeader`], in bytes.
pub const FRAME_HEADER_SIZE: usize = 64;

const _: () = assert!(size_of::<FrameHeader>() == FRAME_HEADER_SIZE);

/// The payload length of a [`FrameType::REQUEST_STATUS`] frame: a `u32` status
/// code.
pub const REQUEST_STATUS_LEN: u32 = 4;

open_enum! {
    /// The type of a frame.
    #[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
    pub enum FrameType: u8 {
        /// Starts the negotiation of the protocol version.
        HELLO = 0x01,
        /// Offers capabilities.
        CAPABILITIES = 0x02,
        /// Reserved for software encryption. Not accepted.
        KEY_CONFIRM = 0x03,
        /// A message.
        DATA = 0x10,
        /// A message that the receiver answers with one terminal frame.
        REQUEST = 0x11,
        /// Terminal frame of a request, with a message.
        RESPONSE = 0x12,
        /// Terminal frame of a request, with a status code only.
        REQUEST_STATUS = 0x13,
        /// Reports processed messages.
        ACK = 0x20,
        /// Proposes a channel.
        CHANNEL_OPEN = 0x21,
        /// Accepts a proposed channel.
        CHANNEL_ACCEPT = 0x22,
        /// Rejects a proposed channel.
        CHANNEL_REJECT = 0x23,
        /// Closes one direction of a channel.
        CHANNEL_CLOSE = 0x24,
        /// Reports that the receiver could not process a message.
        CHANNEL_ERROR = 0x25,
        /// Carries an application signal.
        SIGNAL = 0x30,
        /// Aborts the affected channels.
        ABORT = 0x31,
        /// Reports how many frames were sent on aborted channels.
        ABORT_CUT = 0x32,
        /// Asks for a [`PONG`](Self::PONG).
        PING = 0x40,
        /// Answers a [`PING`](Self::PING), and reports what arrived on each
        /// connection.
        PONG = 0x41,
        /// Ends the instance.
        GOODBYE = 0x4f,
    }
}

/// Groups frame types that share the same header rules.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FrameKind {
    /// A control frame. It uses the control channel on connection 0.
    Control,
    /// A `DATA` or `REQUEST` frame. It has a sequence number of its channel.
    Message,
    /// A `RESPONSE` or `REQUEST_STATUS` frame. It names the request it ends.
    Terminal,
}

impl FrameType {
    /// Returns the kind of the frame type, or `None` if a receiver does not
    /// accept the type.
    pub fn kind(self) -> Option<FrameKind> {
        match self {
            Self::DATA | Self::REQUEST => Some(FrameKind::Message),
            Self::RESPONSE | Self::REQUEST_STATUS => Some(FrameKind::Terminal),
            Self::HELLO
            | Self::CAPABILITIES
            | Self::ACK
            | Self::CHANNEL_OPEN
            | Self::CHANNEL_ACCEPT
            | Self::CHANNEL_REJECT
            | Self::CHANNEL_CLOSE
            | Self::CHANNEL_ERROR
            | Self::SIGNAL
            | Self::ABORT
            | Self::ABORT_CUT
            | Self::PING
            | Self::PONG
            | Self::GOODBYE => Some(FrameKind::Control),
            _ => None,
        }
    }

    fn allowed_flags(self) -> FrameFlags {
        match self {
            Self::DATA | Self::REQUEST => FrameFlags::new()
                .with_compressed(true)
                .with_force_ack(true)
                .with_credit_exhausted(true)
                .with_placed(true),
            Self::RESPONSE => FrameFlags::new().with_compressed(true).with_placed(true),
            _ => FrameFlags::new(),
        }
    }
}

/// Flags of a frame.
#[bitfield(u16)]
#[derive(PartialEq, Eq)]
pub struct FrameFlags {
    /// The payload has the compressed block layout.
    pub compressed: bool,
    /// Reserved for software encryption. Not accepted.
    pub encrypted: bool,
    /// Reserved for software encryption. Not accepted.
    pub auth_only: bool,
    /// The receiver acknowledges the message as soon as it is processed.
    pub force_ack: bool,
    /// The sender used its last credit.
    pub credit_exhausted: bool,
    /// The guest memory of this message was placed directly.
    pub placed: bool,
    #[bits(10)]
    _reserved: u16,
}

/// The header of every frame.
#[repr(C)]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct FrameHeader {
    /// The type of the frame.
    pub frame_type: FrameType,
    /// Reserved, zero.
    pub reserved0: u8,
    /// The [`FrameFlags`].
    pub flags: U16,
    /// The length of the extensions, in 8-byte words.
    pub ext_words: u8,
    /// Reserved, zero.
    pub reserved1: [u8; 3],
    /// The channel, or [`CONTROL_CHANNEL`].
    pub channel_id: U32,
    /// The number of bytes that follow the header and the extensions.
    pub payload_len: U32,
    /// The generation of a message. Zero for other frames.
    pub generation: U64,
    /// The sequence number of a message or control frame, starting at 1. Zero
    /// for terminal frames.
    pub sequence: U64,
    /// The sequence number of the request that a terminal frame ends. Zero for
    /// other frames.
    pub reply_to: U64,
    /// The length of the content after decompression.
    pub content_len: U32,
    /// Reserved, zero.
    pub reserved2: [u8; 20],
}

/// What a receiver knows about a frame besides its header.
#[derive(Debug, Copy, Clone)]
pub struct HeaderContext {
    /// The index of the connection that the frame arrived on.
    pub connection: u32,
    /// The negotiated block size, or `None` without compression.
    pub compression: Option<BlockSize>,
}

/// A rule that a frame header violates.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum HeaderError {
    /// The frame type is unknown or reserved.
    #[error("unknown frame type {0:?}")]
    UnknownType(FrameType),
    /// A flag is unknown, or not allowed for the frame type.
    #[error("invalid flags {flags:#x} for frame type {frame_type:?}")]
    InvalidFlags {
        /// The type of the frame.
        frame_type: FrameType,
        /// The flags of the frame.
        flags: u16,
    },
    /// The frame is compressed, but compression was not negotiated.
    #[error("compressed frame without negotiated compression")]
    CompressionNotNegotiated,
    /// A reserved field is not zero.
    #[error("reserved header field is not zero")]
    ReservedNotZero,
    /// The extensions are too long.
    #[error("extension length of {0} words exceeds the limit")]
    ExtensionsTooLong(u8),
    /// A control frame arrived on a connection other than connection 0.
    #[error("control frame on connection {0}")]
    ControlConnection(u32),
    /// The channel ID does not match the frame type.
    #[error("invalid channel {channel} for frame type {frame_type:?}")]
    InvalidChannel {
        /// The type of the frame.
        frame_type: FrameType,
        /// The channel of the frame.
        channel: u32,
    },
    /// The generation is set on a frame without one.
    #[error("invalid generation {0}")]
    InvalidGeneration(u64),
    /// The sequence number does not match the frame type.
    #[error("invalid sequence number {0}")]
    InvalidSequence(u64),
    /// The request reference does not match the frame type.
    #[error("invalid request reference {0}")]
    InvalidReplyTo(u64),
    /// The payload length does not match the frame type or the content length.
    #[error("invalid payload length {payload_len} for content length {content_len}")]
    InvalidLength {
        /// The payload length of the frame.
        payload_len: u32,
        /// The content length of the frame.
        content_len: u32,
    },
}

impl FrameHeader {
    /// Returns the flags.
    pub fn flags(&self) -> FrameFlags {
        FrameFlags::from_bits(self.flags.get())
    }

    /// Checks all rules that do not depend on the state of a channel.
    ///
    /// The caller must still check the extensions, the receive window, the
    /// buffer size and the other rules of the channel.
    pub fn validate(&self, context: &HeaderContext) -> Result<FrameKind, HeaderError> {
        let frame_type = self.frame_type;
        let kind = frame_type
            .kind()
            .ok_or(HeaderError::UnknownType(frame_type))?;

        let flags = self.flags.get();
        if flags & !frame_type.allowed_flags().into_bits() != 0 {
            return Err(HeaderError::InvalidFlags { frame_type, flags });
        }
        if self.reserved0 != 0 || self.reserved1 != [0; 3] || self.reserved2 != [0; 20] {
            return Err(HeaderError::ReservedNotZero);
        }
        if self.ext_words > MAX_EXTENSION_WORDS {
            return Err(HeaderError::ExtensionsTooLong(self.ext_words));
        }
        if kind == FrameKind::Control && context.connection != 0 {
            return Err(HeaderError::ControlConnection(context.connection));
        }

        let channel = self.channel_id.get();
        if (channel == CONTROL_CHANNEL) != (kind == FrameKind::Control) {
            return Err(HeaderError::InvalidChannel {
                frame_type,
                channel,
            });
        }
        let generation = self.generation.get();
        if generation != 0 && kind != FrameKind::Message {
            return Err(HeaderError::InvalidGeneration(generation));
        }
        let sequence = self.sequence.get();
        if (sequence == 0) != (kind == FrameKind::Terminal) {
            return Err(HeaderError::InvalidSequence(sequence));
        }
        let reply_to = self.reply_to.get();
        if (reply_to != 0) != (kind == FrameKind::Terminal) {
            return Err(HeaderError::InvalidReplyTo(reply_to));
        }

        self.validate_length(kind, context)?;
        Ok(kind)
    }

    fn validate_length(&self, kind: FrameKind, context: &HeaderContext) -> Result<(), HeaderError> {
        let payload_len = self.payload_len.get();
        let content_len = self.content_len.get();
        let valid = if self.flags().compressed() {
            let block_size = context
                .compression
                .ok_or(HeaderError::CompressionNotNegotiated)?;
            // No encoded block is larger than its content.
            let prefix_len = block_size.prefix_len(content_len);
            content_len != 0
                && (prefix_len..=prefix_len + u64::from(content_len))
                    .contains(&u64::from(payload_len))
        } else {
            payload_len == content_len
                && match kind {
                    FrameKind::Control => payload_len as usize <= MAX_CONTROL_PAYLOAD,
                    _ if self.frame_type == FrameType::REQUEST_STATUS => {
                        payload_len == REQUEST_STATUS_LEN
                    }
                    _ => true,
                }
        };
        if valid {
            Ok(())
        } else {
            Err(HeaderError::InvalidLength {
                payload_len,
                content_len,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;
    use zerocopy::FromZeros;

    const CONTEXT: HeaderContext = HeaderContext {
        connection: 0,
        compression: Some(BlockSize::DEFAULT),
    };

    fn data() -> FrameHeader {
        FrameHeader {
            frame_type: FrameType::DATA,
            channel_id: 7.into(),
            payload_len: 100.into(),
            generation: 3.into(),
            sequence: 1.into(),
            content_len: 100.into(),
            ..FrameHeader::new_zeroed()
        }
    }

    fn response() -> FrameHeader {
        FrameHeader {
            frame_type: FrameType::RESPONSE,
            generation: 0.into(),
            sequence: 0.into(),
            reply_to: 9.into(),
            ..data()
        }
    }

    fn control() -> FrameHeader {
        FrameHeader {
            frame_type: FrameType::PING,
            channel_id: 0.into(),
            payload_len: 8.into(),
            sequence: 1.into(),
            content_len: 8.into(),
            ..FrameHeader::new_zeroed()
        }
    }

    fn compressed(content_len: u32, payload_len: u32) -> FrameHeader {
        FrameHeader {
            flags: FrameFlags::new().with_compressed(true).into_bits().into(),
            content_len: content_len.into(),
            payload_len: payload_len.into(),
            ..data()
        }
    }

    #[test]
    fn layout_is_fixed() {
        let header = FrameHeader {
            frame_type: FrameType::RESPONSE,
            reserved0: 0xa0,
            flags: 0x0201.into(),
            ext_words: 0x03,
            reserved1: [0xa1; 3],
            channel_id: 0x0706_0504.into(),
            payload_len: 0x0b0a_0908.into(),
            generation: 0x1716_1514_1312_1110.into(),
            sequence: 0x1f1e_1d1c_1b1a_1918.into(),
            reply_to: 0x2726_2524_2322_2120.into(),
            content_len: 0x2b2a_2928.into(),
            reserved2: [0xa2; 20],
        };
        let mut expected = vec![0x12, 0xa0, 0x01, 0x02, 0x03, 0xa1, 0xa1, 0xa1];
        expected.extend(0x04..=0x0b);
        expected.extend(0x10..=0x2b);
        expected.extend([0xa2; 20]);
        assert_eq!(header.as_bytes(), expected);
    }

    #[test]
    fn accepts_valid_headers() {
        let all_message_flags = FrameHeader {
            flags: 0b111000.into(),
            ..data()
        };
        for (header, kind) in [
            (data(), FrameKind::Message),
            (all_message_flags, FrameKind::Message),
            (response(), FrameKind::Terminal),
            (control(), FrameKind::Control),
        ] {
            assert_eq!(header.validate(&CONTEXT), Ok(kind), "{header:?}");
        }
        // Data frames can use any connection.
        let context = HeaderContext {
            connection: 5,
            ..CONTEXT
        };
        assert_eq!(data().validate(&context), Ok(FrameKind::Message));
    }

    #[test]
    fn rejects_unknown_types() {
        for frame_type in [FrameType(0), FrameType::KEY_CONFIRM, FrameType(0xff)] {
            let header = FrameHeader {
                frame_type,
                ..control()
            };
            assert_eq!(
                header.validate(&CONTEXT),
                Err(HeaderError::UnknownType(frame_type))
            );
        }
    }

    #[test]
    fn rejects_flags_that_do_not_fit_the_type() {
        let cases = [
            (data(), 0b111001),
            (response(), 0b100001),
            (control(), 0),
            (
                FrameHeader {
                    frame_type: FrameType::REQUEST_STATUS,
                    ..response()
                },
                0,
            ),
        ];
        for (header, allowed) in cases {
            for bit in (0..16).map(|n| 1u16 << n).filter(|bit| bit & allowed == 0) {
                let header = FrameHeader {
                    flags: bit.into(),
                    ..header
                };
                assert_eq!(
                    header.validate(&CONTEXT),
                    Err(HeaderError::InvalidFlags {
                        frame_type: header.frame_type,
                        flags: bit
                    })
                );
            }
        }
    }

    #[test]
    fn rejects_invalid_fields() {
        let mut last_reserved = [0; 20];
        last_reserved[19] = 1;
        let cases = [
            (
                FrameHeader {
                    reserved0: 1,
                    ..data()
                },
                HeaderError::ReservedNotZero,
            ),
            (
                FrameHeader {
                    reserved1: [0, 0, 1],
                    ..data()
                },
                HeaderError::ReservedNotZero,
            ),
            (
                FrameHeader {
                    reserved2: last_reserved,
                    ..data()
                },
                HeaderError::ReservedNotZero,
            ),
            (
                FrameHeader {
                    ext_words: 33,
                    ..data()
                },
                HeaderError::ExtensionsTooLong(33),
            ),
            (
                FrameHeader {
                    channel_id: 0.into(),
                    ..data()
                },
                HeaderError::InvalidChannel {
                    frame_type: FrameType::DATA,
                    channel: 0,
                },
            ),
            (
                FrameHeader {
                    channel_id: 1.into(),
                    ..control()
                },
                HeaderError::InvalidChannel {
                    frame_type: FrameType::PING,
                    channel: 1,
                },
            ),
            (
                FrameHeader {
                    generation: 1.into(),
                    ..control()
                },
                HeaderError::InvalidGeneration(1),
            ),
            (
                FrameHeader {
                    generation: 1.into(),
                    ..response()
                },
                HeaderError::InvalidGeneration(1),
            ),
            (
                FrameHeader {
                    sequence: 0.into(),
                    ..data()
                },
                HeaderError::InvalidSequence(0),
            ),
            (
                FrameHeader {
                    sequence: 0.into(),
                    ..control()
                },
                HeaderError::InvalidSequence(0),
            ),
            (
                FrameHeader {
                    sequence: 4.into(),
                    ..response()
                },
                HeaderError::InvalidSequence(4),
            ),
            (
                FrameHeader {
                    reply_to: 2.into(),
                    ..data()
                },
                HeaderError::InvalidReplyTo(2),
            ),
            (
                FrameHeader {
                    reply_to: 0.into(),
                    ..response()
                },
                HeaderError::InvalidReplyTo(0),
            ),
        ];
        for (header, error) in cases {
            assert_eq!(header.validate(&CONTEXT), Err(error), "{header:?}");
        }
    }

    #[test]
    fn rejects_control_frames_on_other_connections() {
        let context = HeaderContext {
            connection: 1,
            ..CONTEXT
        };
        assert_eq!(
            control().validate(&context),
            Err(HeaderError::ControlConnection(1))
        );
    }

    #[test]
    fn checks_uncompressed_lengths() {
        let with_len = |header: FrameHeader, payload_len: u32, content_len: u32| {
            FrameHeader {
                payload_len: payload_len.into(),
                content_len: content_len.into(),
                ..header
            }
            .validate(&CONTEXT)
            .is_ok()
        };
        let status = FrameHeader {
            frame_type: FrameType::REQUEST_STATUS,
            ..response()
        };
        assert!(with_len(data(), 0, 0));
        assert!(!with_len(data(), 100, 101));
        assert!(with_len(control(), 4096, 4096));
        assert!(!with_len(control(), 4097, 4097));
        assert!(with_len(status, 4, 4));
        assert!(!with_len(status, 0, 0));
        assert!(!with_len(status, 8, 8));
    }

    #[test]
    fn checks_compressed_lengths() {
        // Two blocks: 16 bytes of header and two table entries of 8 bytes.
        let content_len = 65536 + 1;
        for (payload_len, valid) in [
            (31, false),
            (32, true),
            (32 + content_len, true),
            (33 + content_len, false),
        ] {
            let result = compressed(content_len, payload_len).validate(&CONTEXT);
            assert_eq!(result.is_ok(), valid, "{payload_len}");
        }
        assert!(compressed(0, 16).validate(&CONTEXT).is_err());
        assert!(compressed(u32::MAX, u32::MAX).validate(&CONTEXT).is_ok());

        let context = HeaderContext {
            compression: None,
            ..CONTEXT
        };
        assert_eq!(
            compressed(100, 24).validate(&context),
            Err(HeaderError::CompressionNotNegotiated)
        );
    }
}
