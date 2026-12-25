// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Messages between the nodes.

use memory_range::MemoryRange;
use mesh::payload::Protobuf;
use migration_transport_defs::Role;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::VmMemory;
use openvmm_defs::migration::VmSettings;

/// The version of the protocol. There is no compatibility between versions.
pub const VERSION: u32 = 1;

pub const CONTROL_CHANNEL: &str = "vm/control";
pub const MEMORY_CHANNEL: &str = "vm/memory";
pub const STATE_CHANNEL: &str = "vm/state";

/// The guest memory in one message.
pub const MEMORY_CHUNK: u64 = 1024 * 1024;
/// The guest physical address in front of the content.
pub const MEMORY_HEADER: usize = size_of::<u64>();
pub const MEMORY_WINDOW: u32 = 16;
pub const STATE_CHUNK: u32 = 64 * 1024;
/// The destination rejects a larger state.
pub const MAX_STATE: u64 = 256 * 1024 * 1024;
pub const MAX_CONTROL: u32 = 16 * 1024;

/// The code of the signal with [`ErrorDetails`].
pub const SIGNAL_ERROR: u32 = 1;
/// The maximum size of [`ErrorDetails`]. The transport allows 4092 bytes.
const MAX_ERROR_DETAILS: usize = 4000;
/// The maximum size of one text in [`ErrorDetails`].
const MAX_ERROR_TEXT: usize = 1000;

/// A request of the source. The destination answers each one with a [`Reply`].
#[derive(Debug, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub enum Request {
    /// The first message.
    #[mesh(1)]
    Hello(Hello),
    /// The source sent all memory and state.
    #[mesh(2)]
    Prepare(Prepare),
    /// The source is ready for the ownership transfer.
    #[mesh(3)]
    Ready,
}

#[derive(Debug, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Reply {}

/// Describes the VM. The destination compares it with its own VM.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Hello {
    #[mesh(1)]
    pub version: u32,
    #[mesh(2)]
    pub architecture: String,
    #[mesh(3)]
    pub page_size: u64,
    #[mesh(4)]
    pub processors: u32,
    #[mesh(5)]
    pub ram: Vec<Range>,
    #[mesh(6)]
    pub settings: VmSettings,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Range {
    #[mesh(1)]
    pub start: u64,
    #[mesh(2)]
    pub end: u64,
}

#[derive(Debug, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Prepare {
    #[mesh(1)]
    pub state_size: u64,
    /// Whether to run the VM when the client resumes it.
    #[mesh(2)]
    pub running: bool,
}

/// Why a node ends the transfer. It precedes the abort, which has only a code
/// and a text.
#[derive(Debug, Clone, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct ErrorDetails {
    #[mesh(1)]
    reason: u32,
    /// 0 is unknown, 1 the source, and 2 the destination.
    #[mesh(2)]
    node: u32,
    #[mesh(3)]
    message: String,
    #[mesh(4)]
    items: Vec<MigrationErrorItem>,
    #[mesh(5)]
    omitted_items: u32,
    #[mesh(6)]
    guest_event: u32,
}

impl ErrorDetails {
    /// Encodes `error`. Shortens long texts, and omits items that do not fit.
    pub fn encode(error: &MigrationError) -> Vec<u8> {
        let mut details = Self {
            reason: error.reason as u32,
            node: match error.node {
                None => 0,
                Some(Role::Source) => 1,
                Some(Role::Destination) => 2,
            },
            message: shorten(&error.message),
            items: error
                .items
                .iter()
                .map(|item| MigrationErrorItem {
                    name: shorten(&item.name),
                    error: shorten(&item.error),
                    expected: item.expected.as_deref().map(shorten),
                    actual: item.actual.as_deref().map(shorten),
                    os_error: item.os_error,
                })
                .collect(),
            omitted_items: error.omitted_items,
            guest_event: error.guest_event.map_or(0, |event| event as u32),
        };
        loop {
            let data = mesh::payload::encode(details.clone());
            if data.len() <= MAX_ERROR_DETAILS || details.items.pop().is_none() {
                return data;
            }
            // The error can come from the other node, with any number.
            details.omitted_items = details.omitted_items.saturating_add(1);
        }
    }

    pub fn into_error(self) -> MigrationError {
        MigrationError {
            reason: self.reason.into(),
            node: match self.node {
                1 => Some(Role::Source),
                2 => Some(Role::Destination),
                _ => None,
            },
            message: self.message,
            items: self.items,
            omitted_items: self.omitted_items,
            guest_event: (self.guest_event != 0).then(|| self.guest_event.into()),
        }
    }
}

fn shorten(text: &str) -> String {
    match text.floor_char_boundary(MAX_ERROR_TEXT) {
        len if len < text.len() => format!("{}...", &text[..len]),
        _ => text.into(),
    }
}

impl Hello {
    pub fn new(vm: &VmMemory, settings: VmSettings) -> Self {
        Self {
            version: VERSION,
            architecture: std::env::consts::ARCH.into(),
            page_size: guestmem::PAGE_SIZE as u64,
            processors: vm.processors,
            ram: vm.ram.iter().map(range).collect(),
            settings,
        }
    }

    /// Returns all differences between the VM of the source and the one of the
    /// destination.
    pub fn differences(&self, destination: &Self) -> Vec<MigrationErrorItem> {
        let mut items = Vec::new();
        let mut compare = |name: &str, source: String, destination: String| {
            if source != destination {
                let error = format!("{source} on the source, {destination} on the destination");
                items.push(MigrationErrorItem::new(name, error).values(source, destination));
            }
        };
        macro_rules! compare {
            ($($name:literal: $($field:ident).*,)*) => {
                $(compare(
                    $name,
                    self.$($field).*.to_string(),
                    destination.$($field).*.to_string(),
                );)*
            };
        }
        compare! {
            "protocol version": version,
            "architecture": architecture,
            "page size": page_size,
            "processors": processors,
            "hypervisor": settings.hypervisor,
            "Hyper-V enlightenments": settings.hyperv_enlightenments,
            "VMBus": settings.vmbus,
        }
        let ram = |hello: &Self| {
            let ranges = hello.ram.iter();
            ranges
                .map(|range| format!("{:#x}-{:#x}", range.start, range.end))
                .collect::<Vec<_>>()
                .join(", ")
        };
        compare("guest memory", ram(self), ram(destination));
        let ports = |hello: &Self| format!("{:?}", hello.settings.serial_ports);
        compare("serial ports", ports(self), ports(destination));
        items
    }
}

fn range(range: &MemoryRange) -> Range {
    Range {
        start: range.start(),
        end: range.end(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openvmm_defs::migration::MigrationErrorReason;
    use test_with_tracing::test;

    /// A node passes on errors of the other node, which can contain anything.
    #[test]
    fn received_error_can_be_sent_again() {
        let mut error = MigrationError::new(MigrationErrorReason::SaveFailed, None, "x");
        error.omitted_items = u32::MAX - 1;
        for _ in 0..1000 {
            error = error.with(MigrationErrorItem::new("unit", "failed"));
        }
        let data = ErrorDetails::encode(&error);
        assert!(data.len() <= MAX_ERROR_DETAILS);
        let details: ErrorDetails = mesh::payload::decode(&data).unwrap();
        assert_eq!(details.into_error().omitted_items, u32::MAX);
    }
}
