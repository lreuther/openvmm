// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Receives the guest memory.

use super::checksums::calculate;
use super::received_pages::ReceivedPages;
use crate::clock::HostTime;
use crate::protocol::MEMORY_CHANNEL;
use crate::protocol::MEMORY_CHUNK;
use crate::protocol::MemoryChecksum;
use crate::protocol::MemoryContent;
use crate::protocol::decode_memory;
use crate::session::Session;
use crate::session::violation;
use crate::timeline::Timeline;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use memory_range::MemoryRange;
use migration_transport::Channel;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;

/// The name of the transfer in errors.
pub const STEP: &str = "transfer of the memory";

/// What the destination needs to receive the memory.
pub struct MemoryDestination<'a> {
    pub session: &'a Session,
    pub timeline: &'a Timeline,
    pub ram: &'a [MemoryRange],
    pub guest_memory: &'a GuestMemory,
}

impl MemoryDestination<'_> {
    /// Receives the complete memory. If `verify` is set, checks that each page
    /// arrived. If the source sends checksums, compares them.
    pub async fn receive(&self, channel: Channel, verify: bool) -> Result<(), MigrationError> {
        let Self { session, .. } = self;
        // The source can send one range for two adjacent ones.
        let ram = memory_range::flatten_ranges(self.ram.iter().copied()).collect::<Vec<_>>();
        let (_sender, mut receiver) = channel.split();
        let start = HostTime::now();
        let mut received = verify.then(|| ReceivedPages::new(&ram));
        let mut differences = Vec::new();
        let mut omitted = 0_u32;
        while let Some(message) = session.receive(STEP, &mut receiver).await? {
            let content = decode_memory(message.data())
                .map_err(|error| session.invalid_data(MEMORY_CHANNEL, &error))?;
            let check = |range: &MemoryRange| {
                if ram.iter().any(|ram| ram.contains(range)) {
                    return Ok(());
                }
                let error = format!("the range {range} is not a part of the guest memory");
                Err(violation(session, MEMORY_CHANNEL, error))
            };
            match content {
                MemoryContent::MissingPages(..) | MemoryContent::MapComplete(_) => {
                    let error = "the nodes have not agreed on missing pages";
                    return Err(violation(session, MEMORY_CHANNEL, error));
                }
                MemoryContent::Pages(parts) => {
                    for (range, content) in parts {
                        check(&range)?;
                        self.guest_memory
                            .write_at(range.start(), content)
                            .map_err(|error| {
                                let message = "the guest memory cannot be written";
                                memory_error(session, message, range, &error)
                            })?;
                        if let Some(received) = &mut received {
                            received.insert(range);
                        }
                    }
                }
                MemoryContent::Checksums(checksums) => {
                    for checksum in checksums {
                        let MemoryChecksum {
                            range,
                            checksum: source,
                            ignored,
                        } = checksum;
                        check(&range)?;
                        let destination = calculate(self.guest_memory, range, &ignored).await;
                        let destination = destination.map_err(|error| {
                            let message = "the guest memory cannot be read";
                            memory_error(session, message, range, &error)
                        })?;
                        if source == destination {
                            continue;
                        }
                        if differences.len() == MAX_DIFFERENCES {
                            omitted = omitted.saturating_add(1);
                            continue;
                        }
                        // Either node can have the cause.
                        let text = "changed after it was sent, or before it was complete";
                        differences.push(
                            MigrationErrorItem::new(range.to_string(), text)
                                .values(format!("{source:#x}"), format!("{destination:#x}")),
                        );
                    }
                }
            }
            message.ack();
            session.progress();
        }
        self.timeline.record("receive the memory", start);
        if let Some(range) = received.and_then(|received| received.missing()) {
            let error = format!("the range {range} is missing");
            return Err(violation(session, MEMORY_CHANNEL, error));
        }
        if differences.is_empty() {
            return Ok(());
        }
        let mut error = MigrationError::new(
            MigrationErrorReason::Internal,
            None,
            "the guest memory of the nodes is different",
        );
        error.items = differences;
        error.omitted_items = omitted;
        Err(error)
    }
}

pub fn memory_error(
    session: &Session,
    message: &str,
    range: MemoryRange,
    error: &GuestMemoryError,
) -> MigrationError {
    session
        .local(MigrationErrorReason::GuestMemoryAccess, message)
        .with(MigrationErrorItem::from_error(range.to_string(), error))
}

/// The ranges in the error if the memory of the nodes is different.
const MAX_DIFFERENCES: usize = 16;

/// Splits a range at multiples of the size of a large page.
pub fn chunks(range: MemoryRange) -> impl Iterator<Item = MemoryRange> {
    let mut start = range.start();
    std::iter::from_fn(move || {
        let end = range.end().min((start / MEMORY_CHUNK + 1) * MEMORY_CHUNK);
        let chunk = (start < end).then(|| MemoryRange::new(start..end));
        start = end;
        chunk
    })
}
