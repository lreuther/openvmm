// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The envelope of the messages, and their types.

use super::CONTROL_CHANNEL;
use super::Comparison;
use super::ProtocolOffer;
use super::ProtocolReply;
use super::SETUP_CHANNEL;
use super::Selection;
use super::VmDescription;
use crate::clock::HostTime;
use mesh::payload::Protobuf;
use open_enum::open_enum;
use openvmm_defs::migration::BlackoutTime;
use thiserror::Error;

open_enum! {
    /// The type of a message. A number is never used again for another type.
    pub enum MessageType: u32 {
        PROTOCOL_OFFER = 1,
        PROTOCOL_REPLY = 2,
        VM_AND_FEATURE_DESCRIPTION = 16,
        VM_AND_FEATURE_COMPARISON = 17,
        FEATURE_AND_CHANNEL_SELECTION = 18,
        CLOCK_COMPARISON_REQUEST = 19,
        CLOCK_COMPARISON_REPLY = 20,
        OWNERSHIP_TRANSFER_READY = 21,
        VM_RESTORE_COMPLETE = 22,
        DESTINATION_BLACKOUT_ENDED = 23,
        ALL_PAGES_PRESENT = 24,
        CANCELLATION_REQUEST = 25,
        PAGE_REQUEST = 26,
        GUEST_MEMORY_PAGES = 32,
        STATE_UNIT_DATA = 33,
        GUEST_MEMORY_CHECKSUMS = 35,
        RESIDENCY_MAP_BLOCK = 36,
        RESIDENCY_MAP_COMPLETE = 37,
    }
}

/// A message without raw content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlMessage {
    /// The first message of the source.
    Offer(ProtocolOffer),
    /// The first message of the destination.
    Reply(ProtocolReply),
    Description(Box<VmDescription>),
    Comparison(Comparison),
    Selection(Selection),
    /// The destination asks for the time of the source.
    ClockRequest(ClockRequest),
    ClockReply(ClockReply),
    /// The source has released the VM. With this message, it gives up the right
    /// to continue the VM without its client.
    OwnershipTransferReady(OwnershipTransferReady),
    /// All units are restored. The memory is complete, unless the source has sent a list
    /// of missing pages.
    RestoreComplete,
    /// The VM runs on the destination.
    BlackoutEnded(DestinationBlackoutEnded),
    /// All units are restored, and no page is missing any more.
    AllPagesPresent,
    /// The client cancelled on the source after the ownership transfer. The destination
    /// ignores this if the VM can already run there.
    CancellationRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct ClockRequest {
    #[mesh(1)]
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct ClockReply {
    /// The number of the request.
    #[mesh(1)]
    pub number: u32,
    #[mesh(2)]
    pub time: HostTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct DestinationBlackoutEnded {
    #[mesh(1)]
    pub time: Option<BlackoutTime>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct OwnershipTransferReady {
    /// Whether to run the VM when the client resumes it.
    #[mesh(1)]
    pub running: bool,
    /// The time of the source directly before the first virtual processor
    /// stopped. Not set if the VM was paused.
    #[mesh(2)]
    pub stopped: Option<HostTime>,
    /// The destination writes a warning if the blackout takes longer than this. The
    /// client sets it on the source.
    #[mesh(3)]
    pub blackout_warning_ms: u64,
    /// What the source has left in each external resource, in the order of the description.
    #[mesh(4)]
    pub fingerprints: Vec<Vec<u8>>,
}

/// Why a message cannot be decoded.
#[derive(Debug, Error)]
pub enum InvalidMessage {
    #[error("a message has only {0} bytes")]
    TooShort(usize),
    #[error("unknown message type {0}")]
    UnknownType(u32),
    #[error("invalid content of {0:?}")]
    Content(MessageType, #[source] mesh::payload::Error),
}

impl ControlMessage {
    pub fn message_type(&self) -> MessageType {
        match self {
            Self::Offer(_) => MessageType::PROTOCOL_OFFER,
            Self::Reply(_) => MessageType::PROTOCOL_REPLY,
            Self::Description(_) => MessageType::VM_AND_FEATURE_DESCRIPTION,
            Self::Comparison(_) => MessageType::VM_AND_FEATURE_COMPARISON,
            Self::Selection(_) => MessageType::FEATURE_AND_CHANNEL_SELECTION,
            Self::ClockRequest(_) => MessageType::CLOCK_COMPARISON_REQUEST,
            Self::ClockReply(_) => MessageType::CLOCK_COMPARISON_REPLY,
            Self::OwnershipTransferReady(_) => MessageType::OWNERSHIP_TRANSFER_READY,
            Self::RestoreComplete => MessageType::VM_RESTORE_COMPLETE,
            Self::BlackoutEnded(_) => MessageType::DESTINATION_BLACKOUT_ENDED,
            Self::AllPagesPresent => MessageType::ALL_PAGES_PRESENT,
            Self::CancellationRequest => MessageType::CANCELLATION_REQUEST,
        }
    }

    /// The channel of the message.
    pub fn channel(&self) -> &'static str {
        match self {
            Self::Description(_) | Self::Comparison(_) | Self::Selection(_) => SETUP_CHANNEL,
            _ => CONTROL_CHANNEL,
        }
    }

    pub fn encode(self) -> Vec<u8> {
        let mut data = self.message_type().0.to_le_bytes().to_vec();
        data.extend(match self {
            Self::Offer(content) => mesh::payload::encode(content),
            Self::Reply(content) => mesh::payload::encode(content),
            Self::Description(content) => mesh::payload::encode(*content),
            Self::Comparison(content) => mesh::payload::encode(content),
            Self::Selection(content) => mesh::payload::encode(content),
            Self::ClockRequest(content) => mesh::payload::encode(content),
            Self::ClockReply(content) => mesh::payload::encode(content),
            Self::OwnershipTransferReady(content) => mesh::payload::encode(content),
            Self::RestoreComplete | Self::AllPagesPresent | Self::CancellationRequest => Vec::new(),
            Self::BlackoutEnded(content) => mesh::payload::encode(content),
        });
        data
    }

    pub fn decode(data: &[u8]) -> Result<Self, InvalidMessage> {
        fn content<T: Protobuf>(kind: MessageType, data: &[u8]) -> Result<T, InvalidMessage> {
            mesh::payload::decode(data).map_err(|error| InvalidMessage::Content(kind, error))
        }
        let (kind, data) = data
            .split_first_chunk()
            .ok_or(InvalidMessage::TooShort(data.len()))?;
        let kind = MessageType(u32::from_le_bytes(*kind));
        Ok(match kind {
            MessageType::PROTOCOL_OFFER => Self::Offer(content(kind, data)?),
            MessageType::PROTOCOL_REPLY => Self::Reply(content(kind, data)?),
            MessageType::VM_AND_FEATURE_DESCRIPTION => {
                Self::Description(Box::new(content(kind, data)?))
            }
            MessageType::VM_AND_FEATURE_COMPARISON => Self::Comparison(content(kind, data)?),
            MessageType::FEATURE_AND_CHANNEL_SELECTION => Self::Selection(content(kind, data)?),
            MessageType::CLOCK_COMPARISON_REQUEST => Self::ClockRequest(content(kind, data)?),
            MessageType::CLOCK_COMPARISON_REPLY => Self::ClockReply(content(kind, data)?),
            MessageType::OWNERSHIP_TRANSFER_READY => {
                Self::OwnershipTransferReady(content(kind, data)?)
            }
            MessageType::VM_RESTORE_COMPLETE => Self::RestoreComplete,
            MessageType::DESTINATION_BLACKOUT_ENDED => Self::BlackoutEnded(content(kind, data)?),
            MessageType::ALL_PAGES_PRESENT => Self::AllPagesPresent,
            MessageType::CANCELLATION_REQUEST => Self::CancellationRequest,
            MessageType(unknown) => return Err(InvalidMessage::UnknownType(unknown)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn invalid_messages_are_rejected() {
        for (data, error) in [
            (&[][..], "a message has only 0 bytes"),
            (&[1, 0, 0], "a message has only 3 bytes"),
            (&[0xff, 0xff, 0, 0, 1], "unknown message type 65535"),
            (
                &[16, 0, 0, 0, 0xff],
                "invalid content of VM_AND_FEATURE_DESCRIPTION",
            ),
        ] {
            let result = ControlMessage::decode(data);
            assert_eq!(result.unwrap_err().to_string(), error);
        }
    }
}
