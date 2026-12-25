// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The details of an error that the other node learns.

use mesh::payload::Protobuf;
use migration_transport_defs::Role;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;

/// The code of the signal with [`ErrorDetails`].
pub const SIGNAL_ERROR: u32 = 1;
/// The maximum size of [`ErrorDetails`]. The transport allows 4092 bytes.
const MAX_ERROR_DETAILS: usize = 4000;
/// The maximum size of one text in [`ErrorDetails`].
const MAX_ERROR_TEXT: usize = 1000;
/// The maximum number of items that this node takes from a message.
const MAX_ITEMS: usize = 1000;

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
            items: Vec::new(),
            omitted_items: 0,
            guest_event: error.guest_event.map_or(0, |event| event as u32),
        };
        // Each item needs at least two bytes.
        let items = error.items.iter().take(MAX_ERROR_DETAILS / 2);
        let items = items.map(shorten_item).collect::<Vec<_>>();
        let mut encode = |count: usize| {
            details.items = items[..count].to_vec();
            let omitted = (error.items.len() - count).try_into().unwrap_or(u32::MAX);
            // The error can come from the other node, with any number.
            details.omitted_items = error.omitted_items.saturating_add(omitted);
            mesh::payload::encode(details.clone())
        };
        let (mut fitting, mut too_many) = (0, items.len() + 1);
        while fitting + 1 < too_many {
            let count = (fitting + too_many) / 2;
            match encode(count).len() <= MAX_ERROR_DETAILS {
                true => fitting = count,
                false => too_many = count,
            }
        }
        encode(fitting)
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

/// Limits the size of an error from the other node. Each event and each status
/// contains a copy.
pub fn limit_items(mut error: MigrationError) -> MigrationError {
    let omitted = error.items.len().saturating_sub(MAX_ITEMS);
    error.items.truncate(MAX_ITEMS);
    let omitted = omitted.try_into().unwrap_or(u32::MAX);
    error.omitted_items = error.omitted_items.saturating_add(omitted);
    for item in &mut error.items {
        *item = shorten_item(item);
    }
    error
}

/// Limits the size of an item. Its texts can contain data of the other node.
pub fn shorten_item(item: &MigrationErrorItem) -> MigrationErrorItem {
    MigrationErrorItem {
        name: shorten(&item.name),
        error: shorten(&item.error),
        expected: item.expected.as_deref().map(shorten),
        actual: item.actual.as_deref().map(shorten),
        os_error: item.os_error,
    }
}

fn shorten(text: &str) -> String {
    match text.floor_char_boundary(MAX_ERROR_TEXT) {
        len if len < text.len() => format!("{}...", &text[..len]),
        _ => text.into(),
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
