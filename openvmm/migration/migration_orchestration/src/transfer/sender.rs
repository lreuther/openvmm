// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends the guest memory, after the VM has stopped.

use super::checksums::checksum;
use super::memory::STEP;
use super::memory::chunks;
use super::memory::memory_error;
use crate::gate::Gate;
use crate::protocol::Checksum;
use crate::protocol::GuestMemoryChecksums;
use crate::protocol::GuestMemoryPages;
use crate::protocol::MAX_CHECKSUMS;
use crate::protocol::MessageType;
use crate::protocol::encode_header;
use crate::session::Session;
use crate::timeline::Timeline;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use migration_transport::Channel;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::SendOptions;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationEventKind;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

/// The memory of the source.
pub struct MemorySource<'a> {
    session: &'a Session,
    timeline: &'a Timeline,
    ram: &'a [MemoryRange],
    guest_memory: &'a GuestMemory,
    channel: OnceLock<(ChannelSender, ChannelReceiver)>,
    is_sent: AtomicBool,
}

impl<'a> MemorySource<'a> {
    pub fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        ram: &'a [MemoryRange],
        guest_memory: &'a GuestMemory,
    ) -> Self {
        Self {
            session,
            timeline,
            ram,
            guest_memory,
            channel: OnceLock::new(),
            is_sent: AtomicBool::new(false),
        }
    }

    /// Sets the channel, as soon as it is open.
    pub fn open(&self, channel: Channel) {
        let result = self.channel.set(channel.split());
        assert!(result.is_ok(), "the channel opens once");
    }

    fn sender(&self) -> &ChannelSender {
        &self.channel.get().expect("the channel is open").0
    }

    /// Sends the complete memory. Completes when the destination has written it.
    ///
    /// If `state_saved` is set, checksums of the memory follow after it has
    /// opened. Nothing may change the memory from then on.
    pub async fn send(&self, state_saved: Option<&Gate>) -> Result<(), MigrationError> {
        let session = self.session;
        session.event(MigrationEventKind::MemoryTransferStarted);
        self.timeline
            .time("send the memory", self.send_pages())
            .await?;
        session.event(MigrationEventKind::FirstMemoryPassDone);
        if let Some(state_saved) = state_saved {
            state_saved.wait().await;
            self.timeline
                .time("send the checksums", self.send_checksums())
                .await?;
        }
        self.is_sent.store(true, Ordering::Relaxed);
        session.step(STEP, self.sender().finish()).await
    }

    /// Whether the destination can have received everything.
    pub fn is_sent(&self) -> bool {
        self.is_sent.load(Ordering::Relaxed)
    }

    async fn send_pages(&self) -> Result<(), MigrationError> {
        for range in self.ram.iter().copied().flat_map(chunks) {
            let header = GuestMemoryPages {
                ranges: vec![range.into()],
            };
            let header = encode_header(MessageType::GUEST_MEMORY_PAGES, header);
            let message = Message::new().copy(&header).guest_range(GuestRange {
                gpa: range.start(),
                len: range.len(),
            });
            self.send_message(message).await?;
        }
        self.session.step(STEP, self.sender().flush()).await
    }

    async fn send_checksums(&self) -> Result<(), MigrationError> {
        let ranges = self.ram.iter().copied().flat_map(chunks);
        let ranges = ranges.collect::<Vec<_>>();
        for ranges in ranges.chunks(MAX_CHECKSUMS) {
            let mut checksums = Vec::new();
            for &range in ranges {
                let checksum = checksum(self.guest_memory, range).await;
                checksums.push(Checksum {
                    range: range.into(),
                    checksum: checksum.map_err(|error| {
                        let message = "the guest memory cannot be read";
                        memory_error(self.session, message, range, &error)
                    })?,
                });
            }
            let header = GuestMemoryChecksums { checksums };
            let header = encode_header(MessageType::GUEST_MEMORY_CHECKSUMS, header);
            self.send_message(Message::new().copy(&header)).await?;
        }
        Ok(())
    }

    async fn send_message(&self, message: Message<'_>) -> Result<(), MigrationError> {
        let options = SendOptions::default();
        let send = self.sender().send(message, &options);
        let _ticket = self.session.step(STEP, send).await?;
        self.session.progress();
        Ok(())
    }
}
