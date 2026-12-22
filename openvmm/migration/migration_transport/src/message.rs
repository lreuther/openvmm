// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Messages.

use crate::CompressionOverride;
use crate::buffer::PoolBuffer;
use smallvec::SmallVec;
use std::ops::Deref;
use std::ops::DerefMut;

/// A range of guest physical addresses in the guest memory of the instance.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct GuestRange {
    /// The start of the range.
    pub gpa: u64,
    /// The length in bytes.
    pub len: u64,
}

/// A send buffer of a channel.
///
/// Its content is sent without a copy. A new buffer has its full capacity and
/// unspecified content; use [`truncate`](Self::truncate) to send less.
#[derive(Debug)]
pub struct SendBuffer {
    pub(crate) buffer: PoolBuffer,
    len: usize,
}

impl SendBuffer {
    pub(crate) fn new(buffer: PoolBuffer) -> Self {
        Self {
            len: buffer.len(),
            buffer,
        }
    }

    /// Shortens the content to `len` bytes. Does nothing if it is not longer.
    pub fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }
}

impl Deref for SendBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buffer[..self.len]
    }
}

impl DerefMut for SendBuffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.buffer[..self.len]
    }
}

/// A part of a message.
#[derive(Debug)]
pub enum Segment<'a> {
    /// Bytes that the transport copies into a send buffer of the channel.
    Copy(&'a [u8]),
    /// A send buffer of the channel.
    Buffer(SendBuffer),
    /// Guest memory.
    Guest(GuestRange),
}

/// A message to send.
///
/// The receiver sees the concatenated content of the segments. The boundaries
/// between them are not transmitted.
#[derive(Debug, Default)]
pub struct Message<'a> {
    pub(crate) segments: SmallVec<[Segment<'a>; 4]>,
}

impl<'a> Message<'a> {
    /// Returns an empty message.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a segment.
    pub fn segment(mut self, segment: Segment<'a>) -> Self {
        self.segments.push(segment);
        self
    }

    /// Appends bytes that the transport copies.
    pub fn copy(self, bytes: &'a [u8]) -> Self {
        self.segment(Segment::Copy(bytes))
    }

    /// Appends a send buffer.
    pub fn buffer(self, buffer: SendBuffer) -> Self {
        self.segment(Segment::Buffer(buffer))
    }

    /// Appends guest memory.
    pub fn guest_range(self, range: GuestRange) -> Self {
        self.segment(Segment::Guest(range))
    }

    /// Appends several ranges of guest memory.
    pub fn guest_ranges(mut self, ranges: impl IntoIterator<Item = GuestRange>) -> Self {
        self.segments.extend(ranges.into_iter().map(Segment::Guest));
        self
    }
}

/// Options for sending a message.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct SendOptions {
    /// Changes the compression of the message.
    pub compression: CompressionOverride,
    /// The NUMA node of the guest memory in the message. A hint only.
    pub numa_node: Option<u32>,
    /// Asks the peer to acknowledge the message as soon as it is processed.
    pub force_ack: bool,
}

impl SendOptions {
    /// Returns options with a compression override.
    pub fn with_compression(mut self, compression: CompressionOverride) -> Self {
        self.compression = compression;
        self
    }

    /// Returns options that ask for an immediate acknowledgement.
    pub fn with_force_ack(mut self) -> Self {
        self.force_ack = true;
        self
    }
}
