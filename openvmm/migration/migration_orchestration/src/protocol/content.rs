// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The messages with raw content, i.e. guest memory and the states of the units.
//!
//! ```text
//! u32 LE  message type
//! u32 LE  size of the header
//! bytes   protobuf header
//! bytes   raw content
//! ```

use super::MessageType;
use guestmem::PAGE_SIZE;
use memory_range::MemoryRange;
use mesh::payload::Protobuf;
use thiserror::Error;

/// The bytes in front of the header.
const PREFIX: usize = 8;
/// The limit for [`PREFIX`] and the header. The header of [`MAX_RANGES`] ranges
/// needs less.
pub const MAX_CONTENT_HEADER: usize = 8 * 1024;
/// The guest memory in one message. The size of a large page.
pub const MEMORY_CHUNK: u64 = 2 * 1024 * 1024;
/// The ranges in one message. This number of single pages fills the message.
pub const MAX_RANGES: usize = MEMORY_CHUNK as usize / PAGE_SIZE;

/// The header of [`MessageType::GUEST_MEMORY_PAGES`]. The raw content consists of
/// the pages of all ranges, in this order.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct GuestMemoryPages {
    #[mesh(1)]
    pub ranges: Vec<PageRange>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct PageRange {
    /// The number of the first guest page.
    #[mesh(1)]
    pub first: u64,
    #[mesh(2)]
    pub count: u64,
}

impl From<MemoryRange> for PageRange {
    fn from(range: MemoryRange) -> Self {
        Self {
            first: range.start() / PAGE_SIZE as u64,
            count: range.len() / PAGE_SIZE as u64,
        }
    }
}

impl PageRange {
    /// Fails if the range is empty, or does not exist in any address space.
    fn memory(&self) -> Result<MemoryRange, InvalidContent> {
        let &Self { first, count } = self;
        let range = || {
            let start = first.checked_mul(PAGE_SIZE as u64)?;
            let len = count.checked_mul(PAGE_SIZE as u64)?;
            MemoryRange::try_new(start..start.checked_add(len)?).ok()
        };
        range()
            .filter(|range| !range.is_empty())
            .ok_or(InvalidContent::Range { first, count })
    }
}

/// The checksums in one message.
pub const MAX_CHECKSUMS: usize = 256;

/// The header of [`MessageType::GUEST_MEMORY_CHECKSUMS`], which has no raw
/// content. The source sends it after the last page, for all of its memory.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct GuestMemoryChecksums {
    #[mesh(1)]
    pub checksums: Vec<Checksum>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Checksum {
    #[mesh(1)]
    pub range: PageRange,
    #[mesh(2)]
    pub checksum: u64,
}

/// A message of the memory channel.
#[derive(Debug, PartialEq, Eq)]
pub enum MemoryContent<'a> {
    Pages(Vec<(MemoryRange, &'a [u8])>),
    Checksums(Vec<(MemoryRange, u64)>),
}

/// The header of [`MessageType::STATE_UNIT_DATA`]. The raw content is a part of
/// the state of the unit that the channel belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct StateUnitData {}

/// Why a message cannot be decoded.
#[derive(Debug, Error)]
pub enum InvalidContent {
    #[error("a message has only {0} bytes")]
    TooShort(usize),
    #[error("unexpected message type {0}")]
    UnexpectedType(u32),
    #[error("the header has {0} bytes")]
    HeaderSize(u32),
    #[error("invalid header")]
    Header(#[source] mesh::payload::Error),
    #[error("a message has {0} ranges")]
    RangeCount(usize),
    #[error("{count} pages at page {first:#x} do not exist")]
    Range { first: u64, count: u64 },
    #[error("the range {0} is too large for one checksum")]
    ChecksumRange(MemoryRange),
    #[error("a message has {actual} bytes of guest memory instead of {expected}")]
    ContentSize { expected: u64, actual: usize },
}

/// Returns everything in front of the raw content.
pub fn encode_header(message_type: MessageType, header: impl Protobuf) -> Vec<u8> {
    let header = mesh::payload::encode(header);
    let mut data = message_type.0.to_le_bytes().to_vec();
    data.extend((header.len() as u32).to_le_bytes());
    data.extend(header);
    assert!(data.len() <= MAX_CONTENT_HEADER);
    data
}

fn decode_header<T: Protobuf>(
    message_type: MessageType,
    data: &[u8],
) -> Result<(T, &[u8]), InvalidContent> {
    let too_short = InvalidContent::TooShort(data.len());
    let Some((kind, rest)) = data.split_first_chunk() else {
        return Err(too_short);
    };
    let kind = u32::from_le_bytes(*kind);
    if kind != message_type.0 {
        return Err(InvalidContent::UnexpectedType(kind));
    }
    let Some((size, rest)) = rest.split_first_chunk() else {
        return Err(too_short);
    };
    let size = u32::from_le_bytes(*size);
    if size as usize > MAX_CONTENT_HEADER - PREFIX {
        return Err(InvalidContent::HeaderSize(size));
    }
    let Some((header, content)) = rest.split_at_checked(size as usize) else {
        return Err(too_short);
    };
    let header = mesh::payload::decode(header).map_err(InvalidContent::Header)?;
    Ok((header, content))
}

pub fn decode_memory(data: &[u8]) -> Result<MemoryContent<'_>, InvalidContent> {
    let checksums = MessageType::GUEST_MEMORY_CHECKSUMS;
    if data.starts_with(&checksums.0.to_le_bytes()) {
        let (header, _) = decode_header::<GuestMemoryChecksums>(checksums, data)?;
        let ranges = header.checksums.iter().map(|checksum| {
            let range = checksum.range.memory()?;
            match range.len() > MEMORY_CHUNK {
                true => Err(InvalidContent::ChecksumRange(range)),
                false => Ok((range, checksum.checksum)),
            }
        });
        return Ok(MemoryContent::Checksums(ranges.collect::<Result<_, _>>()?));
    }
    decode_pages(data).map(MemoryContent::Pages)
}

/// Returns the ranges of a message with their content.
fn decode_pages(data: &[u8]) -> Result<Vec<(MemoryRange, &[u8])>, InvalidContent> {
    let (header, mut content) =
        decode_header::<GuestMemoryPages>(MessageType::GUEST_MEMORY_PAGES, data)?;
    if header.ranges.is_empty() || header.ranges.len() > MAX_RANGES {
        return Err(InvalidContent::RangeCount(header.ranges.len()));
    }
    let size = content.len();
    let mut expected = 0_u64;
    let mut ranges = Vec::with_capacity(header.ranges.len());
    for range in &header.ranges {
        let memory = range.memory()?;
        expected = expected.saturating_add(memory.len());
        let part = usize::try_from(memory.len()).ok();
        let Some((part, rest)) = part.and_then(|len| content.split_at_checked(len)) else {
            break;
        };
        ranges.push((memory, part));
        content = rest;
    }
    if expected != size as u64 {
        return Err(InvalidContent::ContentSize {
            expected,
            actual: size,
        });
    }
    Ok(ranges)
}

/// Returns a part of the state of a unit.
pub fn decode_state(data: &[u8]) -> Result<&[u8], InvalidContent> {
    let (StateUnitData {}, content) = decode_header(MessageType::STATE_UNIT_DATA, data)?;
    Ok(content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    fn memory(ranges: &[(u64, u64)], pages: usize) -> Vec<u8> {
        let ranges = ranges
            .iter()
            .map(|&(first, count)| PageRange { first, count });
        let header = GuestMemoryPages {
            ranges: ranges.collect(),
        };
        let mut data = encode_header(MessageType::GUEST_MEMORY_PAGES, header);
        data.resize(data.len() + pages * PAGE_SIZE, 0);
        data
    }

    #[test]
    fn largest_header_fits() {
        // The page numbers of the largest guest.
        let page = (1 << 52) / PAGE_SIZE as u64 - 1;
        let data = memory(&vec![(page, 1); MAX_RANGES], MAX_RANGES);
        assert!(data.len() <= MAX_CONTENT_HEADER + MEMORY_CHUNK as usize);
        assert_eq!(decode_pages(&data).unwrap().len(), MAX_RANGES);
        let checksum = Checksum {
            range: PageRange {
                first: page,
                count: 1,
            },
            checksum: u64::MAX,
        };
        let checksums = vec![checksum; MAX_CHECKSUMS];
        let header = GuestMemoryChecksums { checksums };
        let data = encode_header(MessageType::GUEST_MEMORY_CHECKSUMS, header);
        let MemoryContent::Checksums(checksums) = decode_memory(&data).unwrap() else {
            panic!("unexpected content");
        };
        assert_eq!(checksums.len(), MAX_CHECKSUMS);
    }

    #[test]
    fn invalid_content_is_rejected() {
        let mut large_header = MessageType::GUEST_MEMORY_PAGES.0.to_le_bytes().to_vec();
        large_header.extend(u32::MAX.to_le_bytes());
        let mut truncated = memory(&[(1, 1)], 0);
        truncated.pop();
        let state = encode_header(MessageType::STATE_UNIT_DATA, StateUnitData {});
        let checksums = |first, count| {
            let range = PageRange { first, count };
            let checksums = vec![Checksum { range, checksum: 0 }];
            let header = GuestMemoryChecksums { checksums };
            encode_header(MessageType::GUEST_MEMORY_CHECKSUMS, header)
        };
        for (data, error) in [
            (vec![32, 0, 0], "a message has only 3 bytes"),
            (vec![32, 0, 0, 0, 1], "a message has only 5 bytes"),
            (state.clone(), "unexpected message type 33"),
            (large_header, "the header has 4294967295 bytes"),
            (truncated, "a message has only 13 bytes"),
            (vec![32, 0, 0, 0, 1, 0, 0, 0, 0xff], "invalid header"),
            (memory(&[], 0), "a message has 0 ranges"),
            (
                memory(&vec![(0, 1); MAX_RANGES + 1], 0),
                "a message has 513 ranges",
            ),
            (memory(&[(5, 0)], 0), "0 pages at page 0x5 do not exist"),
            (
                memory(&[(u64::MAX, 1)], 1),
                "1 pages at page 0xffffffffffffffff do not exist",
            ),
            (
                memory(&[(1 << 51, 1 << 51)], 1),
                "2251799813685248 pages at page 0x8000000000000 do not exist",
            ),
            (checksums(3, 0), "0 pages at page 0x3 do not exist"),
            (
                checksums(1, 513),
                "the range 0x1000-0x202000 is too large for one checksum",
            ),
            (
                memory(&[(0, 1), (4, 2)], 2),
                "a message has 8192 bytes of guest memory instead of 12288",
            ),
            (
                memory(&[(0, 1)], 2),
                "a message has 8192 bytes of guest memory instead of 4096",
            ),
        ] {
            let result = decode_memory(&data).unwrap_err();
            assert_eq!(result.to_string(), error);
        }
        assert_eq!(decode_state(&state).unwrap(), []);
        assert!(decode_state(&memory(&[(0, 1)], 1)).is_err());
    }
}
