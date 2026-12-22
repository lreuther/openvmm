// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Capabilities that the nodes exchange during negotiation.

use crate::block::BlockSize;
use crate::control::ControlError;
use crate::cursor::Reader;
use crate::cursor::Writer;
use crate::cursor::require_zero;
use bitfield_struct::bitfield;
use open_enum::open_enum;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::little_endian::U16;
use zerocopy::little_endian::U32;
use zerocopy::little_endian::U64;

open_enum! {
    /// Identifies a capability.
    pub enum CapabilityId: u16 {
        /// LZ4 compression.
        COMPRESSION_LZ4 = 1,
        /// Reserved for software encryption.
        SOFTWARE_ENCRYPTION = 2,
        /// Reserved for software encryption.
        HEADER_AUTH_ONLY = 3,
        /// Generation barriers.
        GENERATIONS = 4,
        /// Direct placement of guest memory.
        DIRECT_PLACEMENT = 5,
        /// Receive windows that the backend owns.
        BACKEND_CREDITS = 6,
        /// Encryption by the backend.
        LINK_ENCRYPTION = 7,
        /// The number of connections.
        CONNECTIONS = 8,
        /// Trace context in `HELLO` frames.
        TRACE_CONTEXT = 9,
        /// The protection that the node requires.
        PROTECTION_POLICY = 10,
        /// Terms of the control delay bound.
        CONTROL_PATH = 11,
    }
}

wire_enum! {
    /// Order of placed guest memory relative to later frames of a channel.
    pub enum PlacementOrdering {
        /// Placed data is visible before any later frame is delivered.
        OrderedWithFrames = 1,
        /// There is no order.
        Unordered = 2,
    }
}

wire_enum! {
    /// The protection that a node requires.
    pub enum ProtectionPolicy {
        /// No protection.
        None = 1,
        /// Software encryption.
        Software = 2,
        /// Software encryption, or link protection that covers all data.
        SoftwareOrLink = 3,
    }
}

wire_enum! {
    /// Which frames can use connection 0.
    pub enum ConnectionPolicy {
        /// All frames.
        Shared = 1,
        /// Control frames and frames of `Control`-class channels.
        DedicatedControl = 2,
    }
}

/// What link encryption covers.
#[bitfield(u32)]
#[derive(PartialEq, Eq)]
pub struct LinkCoverage {
    /// Headers and payloads of frames.
    pub frames: bool,
    /// Directly placed guest memory.
    pub placed_data: bool,
    /// Connection establishment and negotiation.
    pub negotiation: bool,
    #[bits(29)]
    reserved: u32,
}

/// The terms of one node for the control delay bound.
///
/// All sizes are in bytes. On the wire, `None` is `u64::MAX`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ControlPath {
    /// The maximum of unsent bytes below the transport, or `None` if there is
    /// no configured maximum.
    pub send_backlog: Option<u64>,
    /// The maximum of bytes in flight and unread, or `None` if there is no
    /// configured maximum.
    pub receive_backlog: Option<u64>,
    /// The number of bytes that a control frame cannot interrupt, or `None` if
    /// this is a whole frame.
    pub uninterrupted_unit: Option<u64>,
    /// The largest control delay bound that the node accepts.
    pub control_delay_limit: Option<u64>,
    /// The size of the read-ahead buffer.
    pub read_ahead: u32,
    /// The number of shared control buffers.
    pub control_buffers: u32,
    /// The maximum number of concurrent API calls that send control frames.
    pub max_control_calls: u32,
    /// The maximum size of a group of small frames that is sent as one unit.
    pub coalescing_limit: u32,
    /// Which frames can use connection 0.
    pub connection_policy: ConnectionPolicy,
}

/// A capability with its parameters.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Capability {
    /// See [`CapabilityId::COMPRESSION_LZ4`].
    CompressionLz4 {
        /// The block size.
        block_size: BlockSize,
    },
    /// See [`CapabilityId::GENERATIONS`].
    Generations,
    /// See [`CapabilityId::DIRECT_PLACEMENT`].
    DirectPlacement {
        /// The order that the backend guarantees.
        ordering: PlacementOrdering,
    },
    /// See [`CapabilityId::BACKEND_CREDITS`].
    BackendCredits,
    /// See [`CapabilityId::LINK_ENCRYPTION`].
    LinkEncryption {
        /// Identifies the mechanism. The backends define the values.
        mechanism: u32,
        /// What the mechanism covers.
        coverage: LinkCoverage,
    },
    /// See [`CapabilityId::CONNECTIONS`].
    Connections {
        /// The number of connections, at least 1.
        count: u32,
    },
    /// See [`CapabilityId::TRACE_CONTEXT`].
    TraceContext,
    /// See [`CapabilityId::PROTECTION_POLICY`].
    ProtectionPolicy(ProtectionPolicy),
    /// See [`CapabilityId::CONTROL_PATH`].
    ControlPath(ControlPath),
}

/// A capability that a node offers.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct OfferedCapability {
    /// The capability.
    pub capability: Capability,
    /// Whether setup fails if the peer does not have the capability.
    pub required: bool,
}

/// An entry of a `CAPABILITIES` frame.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct CapabilityEntry {
    /// The ID.
    pub id: CapabilityId,
    /// Whether the sender requires the capability.
    pub required: bool,
    /// The capability, or `None` if this version does not implement it.
    pub capability: Option<Capability>,
}

/// The validated payload of a `CAPABILITIES` frame.
///
/// The entries are in strictly ascending order of their IDs.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Capabilities<'a>(&'a [u8]);

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct EntryHeader {
    id: U16,
    flags: U16,
    parameter_len: U16,
    reserved: U16,
}

#[bitfield(u16)]
struct EntryFlags {
    required: bool,
    #[bits(15)]
    reserved: u16,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct LinkEncryptionParameters {
    mechanism: U32,
    coverage: U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout)]
struct ControlPathParameters {
    send_backlog: U64,
    receive_backlog: U64,
    uninterrupted_unit: U64,
    control_delay_limit: U64,
    read_ahead: U32,
    control_buffers: U32,
    max_control_calls: U32,
    coalescing_limit: U32,
    connection_policy: u8,
    reserved: [u8; 7],
}

const NONE: u64 = u64::MAX;

fn optional(value: U64) -> Option<u64> {
    Some(value.get()).filter(|&v| v != NONE)
}

impl<'a> Capabilities<'a> {
    pub(crate) fn parse(payload: &'a [u8]) -> Result<Self, ControlError> {
        let mut reader = Reader::new(payload);
        let mut previous = None;
        while !reader.is_empty() {
            let entry = read_entry(&mut reader)?;
            if previous.is_some_and(|previous| entry.id <= previous) {
                return Err(ControlError::CapabilityOrder);
            }
            previous = Some(entry.id);
        }
        Ok(Self(payload))
    }

    pub(crate) fn as_bytes(&self) -> &'a [u8] {
        self.0
    }

    /// Returns the entries, including those that this version does not
    /// implement.
    pub fn iter(&self) -> impl Iterator<Item = CapabilityEntry> + use<'a> {
        let mut reader = Reader::new(self.0);
        std::iter::from_fn(move || {
            if reader.is_empty() {
                return None;
            }
            read_entry(&mut reader).ok()
        })
    }
}

/// Encodes the payload of a `CAPABILITIES` frame into `buffer` and returns its
/// length.
///
/// `capabilities` must be in strictly ascending order of the capability IDs.
pub fn encode_capabilities(
    capabilities: &[OfferedCapability],
    buffer: &mut [u8],
) -> Result<usize, ControlError> {
    if !capabilities.is_sorted_by(|a, b| a.capability.id() < b.capability.id()) {
        return Err(ControlError::CapabilityOrder);
    }
    let mut writer = Writer::new(buffer);
    for offered in capabilities {
        offered.capability.write(offered.required, &mut writer)?;
    }
    Ok(writer.len())
}

fn read_entry(reader: &mut Reader<'_>) -> Result<CapabilityEntry, ControlError> {
    let header: EntryHeader = reader.read()?;
    let flags = EntryFlags::from_bits(header.flags.get());
    if header.reserved.get() != 0 || flags.reserved() != 0 {
        return Err(ControlError::ReservedNotZero);
    }
    let id = CapabilityId(header.id.get());
    let parameters = reader.padded_bytes(header.parameter_len.get().into())?;
    Ok(CapabilityEntry {
        id,
        required: flags.required(),
        capability: Capability::parse(id, parameters)?,
    })
}

impl Capability {
    /// Returns the ID.
    pub fn id(&self) -> CapabilityId {
        match self {
            Self::CompressionLz4 { .. } => CapabilityId::COMPRESSION_LZ4,
            Self::Generations => CapabilityId::GENERATIONS,
            Self::DirectPlacement { .. } => CapabilityId::DIRECT_PLACEMENT,
            Self::BackendCredits => CapabilityId::BACKEND_CREDITS,
            Self::LinkEncryption { .. } => CapabilityId::LINK_ENCRYPTION,
            Self::Connections { .. } => CapabilityId::CONNECTIONS,
            Self::TraceContext => CapabilityId::TRACE_CONTEXT,
            Self::ProtectionPolicy(_) => CapabilityId::PROTECTION_POLICY,
            Self::ControlPath(_) => CapabilityId::CONTROL_PATH,
        }
    }

    fn parse(id: CapabilityId, parameters: &[u8]) -> Result<Option<Self>, ControlError> {
        let invalid = |field, value: u64| ControlError::InvalidValue { field, value };
        let mut reader = Reader::new(parameters);
        let capability = match id {
            CapabilityId::COMPRESSION_LZ4 => {
                let block_size = reader.read::<U32>()?.get();
                Self::CompressionLz4 {
                    block_size: BlockSize::new(block_size)
                        .ok_or(invalid("block size", block_size.into()))?,
                }
            }
            CapabilityId::GENERATIONS => Self::Generations,
            CapabilityId::DIRECT_PLACEMENT => {
                let ordering = reader.read::<u8>()?;
                Self::DirectPlacement {
                    ordering: PlacementOrdering::from_wire(ordering)
                        .ok_or(invalid("placement ordering", ordering.into()))?,
                }
            }
            CapabilityId::BACKEND_CREDITS => Self::BackendCredits,
            CapabilityId::LINK_ENCRYPTION => {
                let parameters: LinkEncryptionParameters = reader.read()?;
                let coverage = LinkCoverage::from_bits(parameters.coverage.get());
                if coverage.reserved() != 0 {
                    return Err(ControlError::ReservedNotZero);
                }
                Self::LinkEncryption {
                    mechanism: parameters.mechanism.get(),
                    coverage,
                }
            }
            CapabilityId::CONNECTIONS => {
                let count = reader.read::<U32>()?.get();
                if count == 0 {
                    return Err(invalid("connection count", 0));
                }
                Self::Connections { count }
            }
            CapabilityId::TRACE_CONTEXT => Self::TraceContext,
            CapabilityId::PROTECTION_POLICY => {
                let policy = reader.read::<u8>()?;
                Self::ProtectionPolicy(
                    ProtectionPolicy::from_wire(policy)
                        .ok_or(invalid("protection policy", policy.into()))?,
                )
            }
            CapabilityId::CONTROL_PATH => {
                let parameters: ControlPathParameters = reader.read()?;
                require_zero(&parameters.reserved)?;
                let policy = parameters.connection_policy;
                Self::ControlPath(ControlPath {
                    send_backlog: optional(parameters.send_backlog),
                    receive_backlog: optional(parameters.receive_backlog),
                    uninterrupted_unit: optional(parameters.uninterrupted_unit),
                    control_delay_limit: optional(parameters.control_delay_limit),
                    read_ahead: parameters.read_ahead.get(),
                    control_buffers: parameters.control_buffers.get(),
                    max_control_calls: parameters.max_control_calls.get(),
                    coalescing_limit: parameters.coalescing_limit.get(),
                    connection_policy: ConnectionPolicy::from_wire(policy)
                        .ok_or(invalid("connection policy", policy.into()))?,
                })
            }
            // The sender can require the capability, so the caller decides.
            _ => return Ok(None),
        };
        reader.finish()?;
        Ok(Some(capability))
    }

    fn write(&self, required: bool, writer: &mut Writer<'_>) -> Result<(), ControlError> {
        let mut write = |parameters: &[u8]| {
            writer.write(&EntryHeader {
                id: self.id().0.into(),
                flags: EntryFlags::new().with_required(required).into_bits().into(),
                // All parameters have a small fixed size.
                parameter_len: (parameters.len() as u16).into(),
                reserved: 0.into(),
            })?;
            writer.write_padded(parameters)
        };
        match *self {
            Self::Generations | Self::BackendCredits | Self::TraceContext => write(&[]),
            Self::CompressionLz4 { block_size } => write(U32::from(block_size.get()).as_bytes()),
            Self::DirectPlacement { ordering } => write(&[ordering.to_wire()]),
            Self::LinkEncryption {
                mechanism,
                coverage,
            } => write(
                LinkEncryptionParameters {
                    mechanism: mechanism.into(),
                    coverage: coverage.into_bits().into(),
                }
                .as_bytes(),
            ),
            Self::Connections { count } => write(U32::from(count).as_bytes()),
            Self::ProtectionPolicy(policy) => write(&[policy.to_wire()]),
            Self::ControlPath(path) => write(
                ControlPathParameters {
                    send_backlog: path.send_backlog.unwrap_or(NONE).into(),
                    receive_backlog: path.receive_backlog.unwrap_or(NONE).into(),
                    uninterrupted_unit: path.uninterrupted_unit.unwrap_or(NONE).into(),
                    control_delay_limit: path.control_delay_limit.unwrap_or(NONE).into(),
                    read_ahead: path.read_ahead.into(),
                    control_buffers: path.control_buffers.into(),
                    max_control_calls: path.max_control_calls.into(),
                    coalescing_limit: path.coalescing_limit.into(),
                    connection_policy: path.connection_policy.to_wire(),
                    reserved: [0; 7],
                }
                .as_bytes(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::ControlMessage;
    use crate::header::FrameType;
    use test_with_tracing::test;

    fn all() -> Vec<OfferedCapability> {
        [
            Capability::CompressionLz4 {
                block_size: BlockSize::DEFAULT,
            },
            Capability::Generations,
            Capability::DirectPlacement {
                ordering: PlacementOrdering::Unordered,
            },
            Capability::BackendCredits,
            Capability::LinkEncryption {
                mechanism: 0x1234,
                coverage: LinkCoverage::new().with_frames(true).with_negotiation(true),
            },
            Capability::Connections { count: 2 },
            Capability::TraceContext,
            Capability::ProtectionPolicy(ProtectionPolicy::SoftwareOrLink),
            Capability::ControlPath(ControlPath {
                send_backlog: Some(655_360),
                receive_backlog: None,
                uninterrupted_unit: None,
                control_delay_limit: Some(10_000_000),
                read_ahead: 65_536,
                control_buffers: 32,
                max_control_calls: 31,
                coalescing_limit: 65_535,
                connection_policy: ConnectionPolicy::DedicatedControl,
            }),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, capability)| OfferedCapability {
            capability,
            required: i % 2 == 0,
        })
        .collect()
    }

    #[test]
    fn round_trips_every_capability() {
        let mut buffer = [0; 256];
        let len = encode_capabilities(&all(), &mut buffer).unwrap();
        let message = ControlMessage::parse(FrameType::CAPABILITIES, &buffer[..len]).unwrap();
        let ControlMessage::Capabilities(capabilities) = message else {
            panic!("unexpected message {message:?}");
        };
        let parsed: Vec<_> = capabilities
            .iter()
            .map(|entry| OfferedCapability {
                capability: entry.capability.unwrap(),
                required: entry.required,
            })
            .collect();
        assert_eq!(parsed, all());

        let mut copy = [0; 256];
        assert_eq!(message.encode(&mut copy), Ok(len));
        assert_eq!(copy, buffer);
    }

    #[test]
    fn rejects_reserved_bits_in_entries() {
        // Offsets of the flags and of the reserved field.
        for (offset, value) in [(2, 2), (3, 0x80), (6, 1), (7, 1)] {
            let mut payload = [4, 0, 0, 0, 0, 0, 0, 0];
            payload[offset] = value;
            assert_eq!(
                Capabilities::parse(&payload),
                Err(ControlError::ReservedNotZero),
                "{offset}"
            );
        }
    }

    #[test]
    fn reports_unknown_capabilities() {
        let payload = [
            // Reserved in this version, required, with 3 bytes of parameters.
            2, 0, 1, 0, 3, 0, 0, 0, 7, 8, 9, 0, 0, 0, 0, 0, //
            0xff, 0xff, 0, 0, 0, 0, 0, 0,
        ];
        let entries: Vec<_> = Capabilities::parse(&payload).unwrap().iter().collect();
        assert_eq!(
            entries,
            [
                CapabilityEntry {
                    id: CapabilityId::SOFTWARE_ENCRYPTION,
                    required: true,
                    capability: None,
                },
                CapabilityEntry {
                    id: CapabilityId(0xffff),
                    required: false,
                    capability: None,
                },
            ]
        );
    }

    #[test]
    fn rejects_unordered_entries() {
        let generations = [4, 0, 0, 0, 0, 0, 0, 0];
        let credits = [6, 0, 0, 0, 0, 0, 0, 0];
        for payload in [[credits, generations], [credits, credits]] {
            assert_eq!(
                Capabilities::parse(payload.as_flattened()),
                Err(ControlError::CapabilityOrder)
            );
        }
        let mut reversed = all();
        reversed.reverse();
        assert_eq!(
            encode_capabilities(&reversed, &mut [0; 256]),
            Err(ControlError::CapabilityOrder)
        );
    }

    #[test]
    fn rejects_invalid_parameters() {
        let invalid = |field, value| ControlError::InvalidValue { field, value };
        let cases: [(u8, &[u8], ControlError); 9] = [
            (1, &[0, 0, 0], ControlError::Truncated),
            (1, &[1, 0, 1, 0], invalid("block size", 0x10001)),
            (4, &[0], ControlError::TrailingBytes),
            (5, &[0], invalid("placement ordering", 0)),
            (7, &[0, 0, 0, 0, 8, 0, 0, 0], ControlError::ReservedNotZero),
            (8, &[0; 4], invalid("connection count", 0)),
            (10, &[4], invalid("protection policy", 4)),
            (11, &[0; 56], invalid("connection policy", 0)),
            (11, &[1; 56], ControlError::ReservedNotZero),
        ];
        for (id, parameters, error) in cases {
            let mut payload = vec![id, 0, 0, 0, parameters.len() as u8, 0, 0, 0];
            payload.extend(parameters);
            payload.resize(payload.len().next_multiple_of(8), 0);
            assert_eq!(Capabilities::parse(&payload), Err(error), "{payload:?}");
        }
    }
}
