// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Wire format of the live migration data transport.
//!
//! The transport exchanges frames. A frame is a [`header::FrameHeader`],
//! optional [extensions](extension) and a payload. The payload is a
//! [control message](control), opaque message content, or message content in
//! the [compressed block layout](block).
//!
//! This crate contains no I/O and keeps no state. It checks every rule that
//! depends only on the frame itself and on the negotiated configuration. The
//! transport checks the rules that depend on the state of a channel, such as
//! the receive window.
//!
//! # Conventions
//!
//! - Integers are little-endian and have a fixed width.
//! - Reserved fields and padding are zero. A receiver rejects other values, so
//!   each accepted frame has exactly one encoding.
//! - Zero is not a valid value of any enumeration.
//! - All input is untrusted. Parsing never panics and never allocates memory.

#![forbid(unsafe_code)]

/// Defines an enumeration whose values are validated when they are parsed.
macro_rules! wire_enum {
    (
        $(#[$attr:meta])*
        pub enum $name:ident {
            $( $(#[$vattr:meta])* $variant:ident = $value:literal, )*
        }
    ) => {
        $(#[$attr])*
        #[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
        #[repr(u8)]
        pub enum $name {
            $( $(#[$vattr])* $variant = $value, )*
        }

        impl $name {
            /// Returns the variant with the wire value `value`, or `None` if
            /// there is none.
            pub const fn from_wire(value: u8) -> Option<Self> {
                match value {
                    $( $value => Some(Self::$variant), )*
                    _ => None,
                }
            }

            /// Returns the wire value.
            pub const fn to_wire(self) -> u8 {
                self as u8
            }
        }
    };
}

pub mod block;
pub mod capability;
pub mod control;
mod cursor;
pub mod extension;
pub mod header;

/// The newest protocol version that this crate implements.
pub const PROTOCOL_VERSION: u32 = 1;

/// The channel ID of control frames.
pub const CONTROL_CHANNEL: u32 = 0;

/// Set in the IDs of channels that the destination proposed, and clear in the
/// IDs of channels that the source proposed.
pub const DESTINATION_CHANNEL_BIT: u32 = 1 << 31;

/// The maximum payload length of a control frame, in bytes.
pub const MAX_CONTROL_PAYLOAD: usize = 4096;

/// The maximum length of a channel key, in bytes.
pub const MAX_CHANNEL_KEY_LEN: usize = 64;

/// The maximum length of an instance ID, in bytes.
pub const MAX_INSTANCE_ID_LEN: usize = 128;

wire_enum! {
    /// The role of a node in a migration.
    pub enum Role {
        /// The node that the VM leaves.
        Source = 1,
        /// The node that the VM moves to.
        Destination = 2,
    }
}
