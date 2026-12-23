// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Transfers guest memory.
//!
//! A message contains a [`Head`], a list of [`Range`]s, and the content of the
//! ranges.

use super::WorkloadOptions;
use crate::Fill;
use crate::NodeReport;
use crate::measure::Measurement;
use crate::memory;
use crate::memory::PAGE_SIZE;
use anyhow::Context;
use guestmem::GuestMemory;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::GuestMemoryMode;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::ReceivedMessage;
use migration_transport::SendConfig;
use migration_transport::SendOptions;
use migration_transport::TransportInstance;
use pal_async::DefaultPool;
use pal_async::task::Spawn;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::Unaligned;
use zerocopy::little_endian::U64;

const WORD: u64 = size_of::<U64>() as u64;

#[repr(C)]
#[derive(Copy, Clone, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct Head {
    range_count: U64,
}

#[repr(C)]
#[derive(Copy, Clone, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub struct Range {
    gpa: U64,
    len: U64,
}

impl Range {
    pub fn get(&self) -> GuestRange {
        GuestRange {
            gpa: self.gpa.get(),
            len: self.len.get(),
        }
    }
}

impl From<GuestRange> for Range {
    fn from(range: GuestRange) -> Self {
        Self {
            gpa: range.gpa.into(),
            len: range.len.into(),
        }
    }
}

/// How the memory is divided into messages.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
struct Layout {
    /// The size of the memory.
    size: u64,
    /// The size of a range. The last one can be smaller.
    range_size: u64,
    /// The number of ranges in the memory.
    ranges: u64,
    /// The number of ranges in a message.
    ranges_per_message: u64,
    /// The distance of consecutive ranges of a message, in ranges.
    stride: u64,
}

impl Layout {
    fn new(options: &WorkloadOptions) -> anyhow::Result<Self> {
        let page_size = PAGE_SIZE as u64;
        let size = options.size.0;
        anyhow::ensure!(
            size != 0 && size.is_multiple_of(page_size),
            "the size of the memory must be a multiple of {page_size}"
        );
        let head = WORD;
        let range_head = size_of::<Range>() as u64;
        let largest =
            options.message_size.0.saturating_sub(head + range_head) / page_size * page_size;
        let range_size = options.range_size.map_or(largest, |size| size.0);
        anyhow::ensure!(
            range_size != 0 && range_size.is_multiple_of(page_size) && range_size <= largest,
            "a message must be able to contain a range of a multiple of {page_size} bytes"
        );
        let ranges = size.div_ceil(range_size);
        let ranges_per_message = (options.message_size.0 - head) / (range_head + range_size);
        // A large prime visits all ranges, unless the number of ranges is a
        // multiple of it.
        let stride = match options.range_size {
            Some(_) if !ranges.is_multiple_of(104_729) => 104_729,
            _ => 1,
        };
        Ok(Self {
            size,
            range_size,
            ranges,
            ranges_per_message,
            stride,
        })
    }

    fn messages(&self) -> u64 {
        self.ranges.div_ceil(self.ranges_per_message)
    }

    fn message(&self, index: u64) -> impl Iterator<Item = GuestRange> + Clone + use<> {
        let layout = *self;
        let start = index * self.ranges_per_message;
        (start..self.ranges.min(start + self.ranges_per_message)).map(move |i| {
            let gpa = (i * layout.stride % layout.ranges) * layout.range_size;
            GuestRange {
                gpa,
                len: layout.range_size.min(layout.size - gpa),
            }
        })
    }

    /// The size of the head of the largest message.
    fn head_size(&self) -> u32 {
        (WORD + self.ranges_per_message * size_of::<Range>() as u64) as u32
    }
}

async fn open(
    instance: &TransportInstance,
    index: u32,
    config: ChannelConfig,
) -> anyhow::Result<Channel> {
    let key = ChannelKey::new(&format!("memory/{index}"))?;
    instance
        .open_channel(&key, config)
        .await
        .context("failed to open a memory channel")
}

/// The source of the memory.
pub struct Source {
    pub options: WorkloadOptions,
    /// The memory that the transport must use.
    pub memory: GuestMemory,
    pub checksum: Option<u64>,
    layout: Layout,
}

impl Source {
    /// Prepares the memory.
    pub fn new(options: &WorkloadOptions) -> anyhow::Result<Self> {
        let layout = Layout::new(options)?;
        anyhow::ensure!(
            options.channels != 0 && options.writers != 0,
            "the number of channels and writers must not be zero"
        );
        let size = options.size.0 as usize;
        let memory = memory::allocate(size, &options.fill)?;
        let checksum = (!options.discard)
            .then(|| memory::checksum(&memory, size))
            .transpose()?;
        Ok(Self {
            options: options.clone(),
            memory,
            checksum,
            layout,
        })
    }

    pub async fn open_channel(
        &self,
        instance: &TransportInstance,
        index: u32,
    ) -> anyhow::Result<Channel> {
        let config = ChannelConfig {
            receive: ReceiveConfig::none(),
            send: SendConfig {
                buffer_size: Some(self.layout.head_size()),
                ..SendConfig::buffers(self.options.window * 2)
            },
            guest_memory: GuestMemoryMode::Buffered,
            ..Default::default()
        };
        open(instance, index, config).await
    }

    /// Returns the number of messages that contain the whole memory.
    pub fn messages(&self) -> u64 {
        self.layout.messages()
    }

    /// Returns the size of the memory in a message.
    pub fn message_bytes(&self, message: u64) -> u64 {
        self.layout.message(message).map(|range| range.len).sum()
    }

    /// Sends the memory.
    pub async fn run(&self, instance: &TransportInstance) -> anyhow::Result<NodeReport> {
        let channels = (0..self.options.channels).map(|index| self.open_channel(instance, index));
        let channels = futures::future::try_join_all(channels).await?;
        let measurement = Measurement::start(instance);
        let send = async |(index, channel): (u64, Channel)| {
            let (sender, mut receiver) = channel.split();
            let step = self.options.channels as usize;
            for _ in 0..self.options.passes {
                for message in (index..self.messages()).step_by(step) {
                    self.send(&sender, message).await?;
                }
            }
            sender.finish().await?;
            let seconds = measurement.seconds();
            anyhow::ensure!(receiver.recv().await?.is_none(), "unexpected message");
            Ok(seconds)
        };
        let seconds = futures::future::try_join_all((0..).zip(channels).map(send)).await?;
        let passes = u64::from(self.options.passes);
        Ok(measurement.finish(
            instance,
            seconds.into_iter().fold(0.0, f64::max),
            passes * self.layout.messages(),
            passes * self.layout.size,
        ))
    }

    /// Returns the size of the list of ranges in the largest message.
    pub fn head_size(&self) -> u32 {
        self.layout.head_size()
    }

    /// Sends a message.
    pub async fn send(&self, sender: &ChannelSender, message: u64) -> anyhow::Result<()> {
        self.send_ranges(sender, self.layout.message(message)).await
    }

    /// Sends ranges of the memory in one message.
    pub async fn send_ranges(
        &self,
        sender: &ChannelSender,
        ranges: impl Iterator<Item = GuestRange> + Clone,
    ) -> anyhow::Result<()> {
        let mut head = Vec::with_capacity(self.layout.head_size() as usize);
        let range_count = ranges.clone().count() as u64;
        head.extend_from_slice(
            Head {
                range_count: range_count.into(),
            }
            .as_bytes(),
        );
        for range in ranges.clone() {
            head.extend_from_slice(Range::from(range).as_bytes());
        }
        let message = Message::new().copy(&head).guest_ranges(ranges);
        let _ticket = sender.send(message, &SendOptions::default()).await?;
        Ok(())
    }
}

/// The destination of the memory.
#[derive(Clone)]
pub struct Destination {
    pub options: WorkloadOptions,
    memory: GuestMemory,
}

impl Destination {
    /// Prepares the memory.
    pub fn new(options: WorkloadOptions) -> anyhow::Result<Self> {
        let size = if options.discard {
            0
        } else {
            options.size.0 as usize
        };
        Ok(Self {
            memory: memory::allocate(size, &Fill::Zero)?,
            options,
        })
    }

    pub async fn open_channel(
        &self,
        instance: &TransportInstance,
        index: u32,
        in_order: bool,
    ) -> anyhow::Result<Channel> {
        let message_size =
            u32::try_from(self.options.message_size.0).context("message size is too large")?;
        let mut receive = ReceiveConfig::window(self.options.window, message_size);
        receive.in_order = in_order;
        let config = ChannelConfig {
            receive,
            send: SendConfig::buffers(0),
            guest_memory: GuestMemoryMode::Buffered,
            ..Default::default()
        };
        open(instance, index, config).await
    }

    /// Receives the memory.
    pub async fn run(&self, instance: &TransportInstance) -> anyhow::Result<NodeReport> {
        let open = |index| self.open_channel(instance, index, false);
        let channels = (0..self.options.channels).map(open);
        let channels = futures::future::try_join_all(channels).await?;
        let measurement = Measurement::start(instance);
        let counts =
            futures::future::try_join_all(channels.into_iter().map(|c| self.receive(c))).await?;
        let seconds = measurement.seconds();
        Ok(measurement.finish(
            instance,
            seconds,
            counts.iter().map(|(messages, _)| messages).sum(),
            counts.iter().map(|(_, bytes)| bytes).sum(),
        ))
    }

    async fn receive(&self, channel: Channel) -> anyhow::Result<(u64, u64)> {
        let (sender, mut receiver) = channel.split();
        let counts = if self.options.writers <= 1 {
            self.write_all(&mut receiver).await?
        } else {
            self.write_all_on_threads(&mut receiver).await?
        };
        sender.finish().await?;
        Ok(counts)
    }

    async fn write_all(&self, receiver: &mut ChannelReceiver) -> anyhow::Result<(u64, u64)> {
        let (mut messages, mut bytes) = (0, 0);
        while let Some(message) = receiver.recv().await? {
            messages += 1;
            bytes += self.process(message)?;
        }
        Ok((messages, bytes))
    }

    async fn write_all_on_threads(
        &self,
        receiver: &mut ChannelReceiver,
    ) -> anyhow::Result<(u64, u64)> {
        let (mut senders, mut workers) = (Vec::new(), Vec::new());
        for _ in 0..self.options.writers {
            let (_thread, driver) = DefaultPool::spawn_on_thread("harness-writer");
            let (send, mut recv) = mesh::channel();
            let this = self.clone();
            senders.push(send);
            workers.push(driver.spawn("writer", async move {
                let mut bytes = 0;
                while let Ok(message) = recv.recv().await {
                    bytes += this.process(message)?;
                }
                anyhow::Ok(bytes)
            }));
        }
        let mut messages = 0;
        while let Some(message) = receiver.recv().await? {
            senders[messages as usize % senders.len()].send(message);
            messages += 1;
        }
        drop(senders);
        let bytes = futures::future::try_join_all(workers).await?;
        Ok((messages, bytes.into_iter().sum()))
    }

    fn process(&self, message: ReceivedMessage) -> anyhow::Result<u64> {
        let bytes = self.write(message.data())?;
        message.ack();
        Ok(bytes)
    }

    /// Returns the ranges of all messages that contain the whole memory.
    pub fn messages(
        &self,
    ) -> anyhow::Result<impl Iterator<Item = impl Iterator<Item = GuestRange> + use<>> + use<>>
    {
        let layout = Layout::new(&self.options)?;
        Ok((0..layout.messages()).map(move |message| layout.message(message)))
    }

    /// Writes the content of a message to the memory. Returns its size.
    pub fn write(&self, data: &[u8]) -> anyhow::Result<u64> {
        Ok(self.write_ranges(data)?.1)
    }

    /// Writes the content of a message to the memory. Returns the address of its
    /// first range and its size.
    pub fn write_ranges(&self, data: &[u8]) -> anyhow::Result<(u64, u64)> {
        let invalid = || anyhow::anyhow!("invalid message");
        let (head, data) = Head::read_from_prefix(data).map_err(|_| invalid())?;
        let count = usize::try_from(head.range_count.get())?;
        let (ranges, mut data) =
            <[Range]>::ref_from_prefix_with_elems(data, count).map_err(|_| invalid())?;
        let bytes = data.len() as u64;
        let first = ranges.first().ok_or_else(invalid)?.gpa.get();
        for range in ranges {
            let len = usize::try_from(range.len.get())?;
            let (content, rest) = data.split_at_checked(len).ok_or_else(invalid)?;
            if !self.options.discard {
                self.memory.write_at(range.gpa.get(), content)?;
            }
            data = rest;
        }
        anyhow::ensure!(data.is_empty(), "invalid message");
        Ok((first, bytes))
    }

    /// Compares the memory with the checksum of the source.
    pub fn verify(&self, checksum: Option<u64>) -> anyhow::Result<()> {
        if let Some(expected) = checksum {
            let actual = memory::checksum(&self.memory, self.options.size.0 as usize)?;
            anyhow::ensure!(actual == expected, "the received memory is different");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ByteSize;
    use test_with_tracing::test;

    fn options(size: u64, message_size: u64, range_size: Option<u64>) -> WorkloadOptions {
        WorkloadOptions {
            size: ByteSize(size),
            message_size: ByteSize(message_size),
            range_size: range_size.map(ByteSize),
            ..Default::default()
        }
    }

    /// The messages contain each page once, and fit the receive buffers.
    #[test]
    fn messages_cover_the_memory() {
        for (size, message_size, range_size) in [
            (4096, 8192, None),
            (1 << 20, 4096 + 24, None),
            (10 << 20, 1 << 20, None),
            (10 << 20, 1 << 20, Some(4096)),
            ((10 << 20) + 4096, 65536, Some(8192)),
            (104_729 * 4096, 4 << 20, Some(4096)),
        ] {
            let layout = Layout::new(&options(size, message_size, range_size)).unwrap();
            let mut pages = vec![false; (size / 4096) as usize];
            for message in 0..layout.messages() {
                let ranges = layout.message(message);
                let len = WORD
                    + ranges
                        .map(|range| {
                            for gpa in (range.gpa..range.gpa + range.len).step_by(4096) {
                                let page = &mut pages[(gpa / 4096) as usize];
                                assert!(!std::mem::replace(page, true));
                            }
                            size_of::<Range>() as u64 + range.len
                        })
                        .sum::<u64>();
                assert!(len <= message_size);
            }
            assert!(pages.iter().all(|present| *present));
        }
    }

    #[test]
    fn invalid_options_are_errors() {
        for (size, message_size, range_size) in [
            (0, 8192, None),
            (4097, 8192, None),
            (4096, 0, None),
            (4096, 4096 + 23, None),
            (4096, 8192, Some(0)),
            (4096, 8192, Some(100)),
            (16384, 8192, Some(8192)),
        ] {
            assert!(Layout::new(&options(size, message_size, range_size)).is_err());
        }
    }
}
