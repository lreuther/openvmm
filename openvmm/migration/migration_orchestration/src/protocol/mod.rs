// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The messages between the nodes.
//!
//! The transport does not transmit the boundaries of the parts of a message, so
//! each message starts with a fixed prefix. This is the one of the messages
//! without raw content:
//!
//! ```text
//! u32 LE  message type
//! bytes   protobuf payload, up to the end of the message
//! ```

mod content;
mod description;
mod error;
mod message;
mod negotiation;

pub use content::Checksum;
pub use content::GuestMemoryChecksums;
pub use content::GuestMemoryPages;
pub use content::IgnoredBytes;
pub use content::InvalidContent;
pub use content::MAX_CHECKSUMS;
pub use content::MAX_CONTENT_HEADER;
pub use content::MAX_MAP_BLOCK;
pub use content::MAX_REQUEST_RANGES;
pub use content::MEMORY_CHUNK;
pub use content::MemoryChecksum;
pub use content::MemoryContent;
#[cfg(any(test, feature = "fuzzing"))]
pub use content::PageRange;
pub use content::ResidencyMapComplete;
pub use content::StateUnitData;
pub use content::decode_memory;
pub use content::decode_request;
pub use content::decode_state;
pub use content::encode_header;
pub use content::encode_map_block;
#[cfg(feature = "fuzzing")]
pub use content::encode_map_header;
pub use content::encode_request;
pub use description::Comparison;
pub use description::EXTERNAL_RESOURCES;
pub use description::MAX_RESOURCES;
pub use description::POST_COPY;
pub use description::PostCopySupport;
pub use description::ResourceDescription;
pub use description::Selection;
pub use description::VmDescription;
pub use error::ErrorDetails;
pub use error::SIGNAL_ERROR;
pub use error::limit_items;
pub use message::ClockReply;
pub use message::ClockRequest;
pub use message::ControlMessage;
pub use message::DestinationBlackoutEnded;
pub use message::MessageType;
pub use message::OwnershipTransferReady;
pub use negotiation::MessageSet;
pub use negotiation::PROTOCOL;
pub use negotiation::ProtocolOffer;
pub use negotiation::ProtocolReply;
pub use negotiation::ReplyError;
pub use negotiation::missing_items;

pub const CONTROL_CHANNEL: &str = "vm/control";
/// Its messages can be larger than the ones of the control channel.
pub const SETUP_CHANNEL: &str = "vm/setup";
pub const MEMORY_CHANNEL: &str = "mem/0";
/// The requests of the destination for missing pages.
pub const REQUEST_CHANNEL: &str = "mem/request";
/// The pages that the destination has requested.
pub const URGENT_CHANNEL: &str = "mem/urgent";

/// Returns the channel for the state of a unit. The number is the position of the
/// unit in the description of the source.
pub fn unit_channel(unit: usize) -> String {
    format!("unit/{unit}")
}

pub const MEMORY_WINDOW: u32 = 16;
/// The messages of [`REQUEST_CHANNEL`] and [`URGENT_CHANNEL`] in transfer.
pub const REQUEST_WINDOW: u32 = 8;
/// The pages in a message of [`URGENT_CHANNEL`], which has the limit [`MAX_CONTROL`].
pub const URGENT_PAGES: usize = 3;
/// The part of the state in one message.
pub const STATE_CHUNK: usize = 64 * 1024;
pub const STATE_WINDOW: u32 = 4;
/// The destination rejects a larger state of all units together.
pub const MAX_STATE: u64 = 256 * 1024 * 1024;
pub const MAX_CONTROL: u32 = 16 * 1024;
pub const MAX_SETUP: u32 = 1024 * 1024;
