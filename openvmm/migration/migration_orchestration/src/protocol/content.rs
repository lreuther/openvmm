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
use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use memory_range::MemoryRange;
use mesh::payload::Protobuf;
use std::ops::Range;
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

/// The checksums in one message, together with their [`IgnoredBytes`].
pub const MAX_CHECKSUMS: usize = 256;

/// The header of [`MessageType::GUEST_MEMORY_CHECKSUMS`], which has no raw
/// content. The source sends it after the last page, for all of its memory.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct GuestMemoryChecksums {
    #[mesh(1)]
    pub checksums: Vec<Checksum>,
}

#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Checksum {
    #[mesh(1)]
    pub range: PageRange,
    #[mesh(2)]
    pub checksum: u64,
    /// The checksum does not contain these bytes.
    #[mesh(3)]
    pub ignored: Vec<IgnoredBytes>,
}

/// Bytes that can be different, because an I/O that the destination will repeat has them as its
/// buffer.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct IgnoredBytes {
    /// Relative to the range of the checksum.
    #[mesh(1)]
    pub start: u32,
    #[mesh(2)]
    pub len: u32,
}

/// A decoded [`Checksum`].
#[derive(Debug)]
pub struct MemoryChecksum {
    pub range: MemoryRange,
    pub checksum: u64,
    /// Addresses in this range.
    pub ignored: Vec<Range<u64>>,
}

/// The header of [`MessageType::RESIDENCY_MAP_BLOCK`]. It lists the missing pages of a
/// block of 1 GiB, whose content follows later. A block without missing pages has no
/// message.
///
/// The raw content is the smaller one of these lists. All numbers are little-endian, and
/// relative to the block:
///
/// - A bitmap with one bit for each page, in words of 64 bits.
/// - Ranges in ascending order. Each one consists of the first page and the number of
///   pages, with 32 bits each.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
struct ResidencyMapBlock {
    /// The address of the block in GiB.
    #[mesh(1)]
    block: u64,
    /// The number of missing pages.
    #[mesh(2)]
    pages: u32,
    /// The number of ranges, or 0 if the content is a bitmap.
    #[mesh(3)]
    ranges: u32,
}

/// The size of a bitmap for a block.
const BITMAP: usize = BLOCK_PAGES / 8;
/// The size of a range in a [`ResidencyMapBlock`].
const RANGE: usize = 8;
/// The size of the largest message with the missing pages of a block.
pub const MAX_MAP_BLOCK: usize = MAX_CONTENT_HEADER + BITMAP;

/// The header of [`MessageType::RESIDENCY_MAP_COMPLETE`], which has no raw content. The
/// source sends it after everything that the destination needs before it can restore the
/// VM.
///
/// The messages of the channel arrive in any order. The list is complete when the
/// destination has received everything that this describes.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct ResidencyMapComplete {
    /// The pages that the source has sent on the channel since its start.
    #[mesh(1)]
    pub sent_pages: u64,
    /// The messages [`MessageType::RESIDENCY_MAP_BLOCK`].
    #[mesh(2)]
    pub blocks: u32,
    #[mesh(3)]
    pub missing_pages: u64,
}

/// The header of [`MessageType::PAGE_REQUEST`], which has no raw content. Somebody waits
/// for these missing pages.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
struct PageRequest {
    #[mesh(1)]
    ranges: Vec<PageRange>,
}

/// The ranges in one request.
pub const MAX_REQUEST_RANGES: usize = MAX_RANGES;

/// A message of the memory channel.
#[derive(Debug)]
pub enum MemoryContent<'a> {
    Pages(Vec<(MemoryRange, &'a [u8])>),
    Checksums(Vec<MemoryChecksum>),
    /// The missing pages of a block. At least one.
    MissingPages(Block, PageBitmap),
    MapComplete(ResidencyMapComplete),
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
    #[error("a checksum ignores bytes outside of its range {0}")]
    IgnoredBytes(MemoryRange),
    #[error("a message has {actual} bytes of guest memory instead of {expected}")]
    ContentSize { expected: u64, actual: usize },
    #[error("the block at {0} GiB does not exist")]
    Block(u64),
    #[error("the list of the missing pages at {0} GiB is not valid")]
    PageList(u64),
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
            if range.len() > MEMORY_CHUNK {
                return Err(InvalidContent::ChecksumRange(range));
            }
            let ignored = checksum.ignored.iter().map(|&IgnoredBytes { start, len }| {
                // Neither of them can overflow 64 bits.
                let [start, len] = [start, len].map(u64::from);
                let inside = start + len <= range.len();
                inside.then(|| range.start() + start..range.start() + start + len)
            });
            let ignored = ignored.collect::<Option<Vec<_>>>();
            Ok(MemoryChecksum {
                range,
                checksum: checksum.checksum,
                ignored: ignored.ok_or(InvalidContent::IgnoredBytes(range))?,
            })
        });
        return Ok(MemoryContent::Checksums(ranges.collect::<Result<_, _>>()?));
    }
    if data.starts_with(&MessageType::RESIDENCY_MAP_BLOCK.0.to_le_bytes()) {
        let (block, pages) = decode_map_block(data)?;
        return Ok(MemoryContent::MissingPages(block, pages));
    }
    let complete = MessageType::RESIDENCY_MAP_COMPLETE;
    if data.starts_with(&complete.0.to_le_bytes()) {
        let (header, _) = decode_header(complete, data)?;
        return Ok(MemoryContent::MapComplete(header));
    }
    decode_pages(data).map(MemoryContent::Pages)
}

/// Returns a complete message with the missing pages of a block.
pub fn encode_map_block(block: Block, pages: &PageBitmap) -> Vec<u8> {
    let mut content = Vec::new();
    for run in pages.runs() {
        if content.len() == BITMAP {
            content.clear();
            break;
        }
        content.extend((run.start as u32).to_le_bytes());
        content.extend((run.len() as u32).to_le_bytes());
    }
    let ranges = content.len() / RANGE;
    if ranges == 0 {
        content.resize(BITMAP, 0);
        for (word, bits) in pages.words() {
            content[word * 8..][..8].copy_from_slice(&bits.to_le_bytes());
        }
    }
    let index = block.index() as u64;
    let mut data = encode_map_header(index, pages.count() as u32, ranges as u32);
    data.extend(content);
    data
}

/// Returns the part of a list of missing pages in front of the raw content.
pub fn encode_map_header(block: u64, pages: u32, ranges: u32) -> Vec<u8> {
    let header = ResidencyMapBlock {
        block,
        pages,
        ranges,
    };
    encode_header(MessageType::RESIDENCY_MAP_BLOCK, header)
}

fn decode_map_block(data: &[u8]) -> Result<(Block, PageBitmap), InvalidContent> {
    let (header, content) = decode_header(MessageType::RESIDENCY_MAP_BLOCK, data)?;
    let ResidencyMapBlock {
        block: number,
        pages: count,
        ranges,
    } = header;
    let block = || {
        let size = (BLOCK_PAGES * PAGE_SIZE) as u64;
        let start = number.checked_mul(size)?;
        start.checked_add(size)?;
        Some(Block::containing(start))
    };
    let block = block().ok_or(InvalidContent::Block(number))?;
    let mut pages = PageBitmap::default();
    let is_valid = if ranges == 0 {
        let (words, rest) = content.as_chunks();
        for (index, word) in words.iter().take(BLOCK_PAGES / 64).enumerate() {
            pages.insert_word(index, u64::from_le_bytes(*word));
        }
        content.len() == BITMAP && rest.is_empty()
    } else {
        let (words, rest) = content.as_chunks();
        let (ranges_read, _) = words.as_chunks::<2>();
        let mut end = 0;
        let mut ascending = true;
        for range in ranges_read {
            let [first, count] = range.map(|word| u32::from_le_bytes(word) as usize);
            // Neither of them can overflow 64 bits.
            ascending &= first >= end && count != 0 && first + count <= BLOCK_PAGES;
            if !ascending {
                break;
            }
            end = first + count;
            pages.insert(first..end);
        }
        ascending && rest.is_empty() && content.len() as u64 == u64::from(ranges) * RANGE as u64
    };
    if !is_valid || count == 0 || pages.count() != count as usize {
        return Err(InvalidContent::PageList(number));
    }
    Ok((block, pages))
}

/// Returns a complete message that requests missing pages.
pub fn encode_request(ranges: &[MemoryRange]) -> Vec<u8> {
    let ranges = ranges.iter().copied().map(PageRange::from);
    let request = PageRequest {
        ranges: ranges.collect(),
    };
    encode_header(MessageType::PAGE_REQUEST, request)
}

pub fn decode_request(data: &[u8]) -> Result<Vec<MemoryRange>, InvalidContent> {
    let (PageRequest { ranges }, _) = decode_header(MessageType::PAGE_REQUEST, data)?;
    if ranges.is_empty() || ranges.len() > MAX_REQUEST_RANGES {
        return Err(InvalidContent::RangeCount(ranges.len()));
    }
    ranges.iter().map(PageRange::memory).collect()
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
            ignored: Vec::new(),
        };
        let ignored = Checksum {
            range: PageRange {
                first: 0,
                count: 512,
            },
            checksum: u64::MAX,
            ignored: vec![
                IgnoredBytes {
                    start: 0,
                    len: MEMORY_CHUNK as u32,
                };
                MAX_CHECKSUMS - 1
            ],
        };
        for (checksums, ignored) in [
            (vec![checksum; MAX_CHECKSUMS], 0),
            (vec![ignored], MAX_CHECKSUMS - 1),
        ] {
            let count = checksums.len();
            let header = GuestMemoryChecksums { checksums };
            let data = encode_header(MessageType::GUEST_MEMORY_CHECKSUMS, header);
            let MemoryContent::Checksums(checksums) = decode_memory(&data).unwrap() else {
                panic!("unexpected content");
            };
            assert_eq!(checksums.len(), count);
            assert_eq!(checksums[0].ignored.len(), ignored);
        }
        let range = MemoryRange::from_4k_gpn_range(page..page + 1);
        let data = encode_request(&[range; MAX_REQUEST_RANGES]);
        assert_eq!(decode_request(&data).unwrap(), [range; MAX_REQUEST_RANGES]);
    }

    fn map_block(block: u64, pages: u32, ranges: u32, content: &[u8]) -> Vec<u8> {
        let header = ResidencyMapBlock {
            block,
            pages,
            ranges,
        };
        let mut data = encode_header(MessageType::RESIDENCY_MAP_BLOCK, header);
        data.extend(content);
        data
    }

    #[test]
    fn missing_pages_use_the_smaller_list() {
        let every_other = |count: usize| (0..count).map(|index| index * 2..index * 2 + 1);
        for (runs, content) in [
            (vec![7..8], RANGE),
            (vec![0..BLOCK_PAGES], RANGE),
            (vec![0..1, 63..65, BLOCK_PAGES - 1..BLOCK_PAGES], 3 * RANGE),
            (every_other(4096).collect(), BITMAP),
            (every_other(4097).collect(), BITMAP),
            (every_other(BLOCK_PAGES / 2).collect(), BITMAP),
        ] {
            let mut pages = PageBitmap::default();
            runs.iter().cloned().for_each(|run| pages.insert(run));
            let block = Block::containing(3 << 30);
            let data = encode_map_block(block, &pages);
            assert!(data.len() < content + 32, "{} for {content}", data.len());
            assert!(data.len() <= MAX_MAP_BLOCK);
            let MemoryContent::MissingPages(actual, pages) = decode_memory(&data).unwrap() else {
                panic!("unexpected content");
            };
            assert_eq!(actual, block);
            assert_eq!(pages.runs().collect::<Vec<_>>(), runs);
        }
    }

    #[test]
    fn invalid_lists_of_missing_pages_are_rejected() {
        let ranges = |ranges: &[[u32; 2]]| {
            let words = ranges.iter().flatten();
            words
                .flat_map(|word| word.to_le_bytes())
                .collect::<Vec<_>>()
        };
        let one = ranges(&[[5, 1]]);
        let mut bitmap = vec![0; BITMAP];
        assert!(decode_memory(&map_block(0, 1, 1, &one)).is_ok());
        for data in [
            map_block(u64::MAX, 1, 1, &one),
            // The end of this block is not a valid address.
            map_block((1 << 34) - 1, 1, 1, &one),
            map_block(0, 2, 1, &one),
            map_block(0, 0, 1, &one),
            map_block(0, 1, 2, &one),
            map_block(0, 1, u32::MAX, &one),
            map_block(0, 1, 1, &one[1..]),
            map_block(0, 1, 1, &[&one[..], &[0]].concat()),
            map_block(0, 0, 1, &ranges(&[[5, 0]])),
            map_block(0, 2, 2, &ranges(&[[5, 1], [4, 1]])),
            map_block(0, 3, 2, &ranges(&[[5, 2], [6, 1]])),
            map_block(0, 1, 1, &ranges(&[[BLOCK_PAGES as u32, 1]])),
            map_block(0, u32::MAX, 1, &ranges(&[[u32::MAX, u32::MAX]])),
            // An empty list, and lists of the wrong size.
            map_block(0, 0, 0, &bitmap),
            map_block(0, 0, 0, &[]),
            map_block(0, 1, 0, &one),
        ] {
            assert!(decode_memory(&data).is_err(), "{data:?}");
        }
        bitmap[0] = 1;
        assert!(decode_memory(&map_block(0, 1, 0, &bitmap)).is_ok());
        bitmap.push(1);
        assert!(decode_memory(&map_block(0, 1, 0, &bitmap)).is_err());
        for count in [0, MAX_REQUEST_RANGES + 1] {
            let data = encode_request(&vec![MemoryRange::new(0..4096); count]);
            assert!(decode_request(&data).is_err());
        }
    }

    #[test]
    fn invalid_content_is_rejected() {
        let mut large_header = MessageType::GUEST_MEMORY_PAGES.0.to_le_bytes().to_vec();
        large_header.extend(u32::MAX.to_le_bytes());
        let mut truncated = memory(&[(1, 1)], 0);
        truncated.pop();
        let state = encode_header(MessageType::STATE_UNIT_DATA, StateUnitData {});
        let checksums = |first, count, start, len| {
            let checksums = vec![Checksum {
                range: PageRange { first, count },
                checksum: 0,
                ignored: vec![IgnoredBytes { start, len }],
            }];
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
            (checksums(3, 0, 0, 0), "0 pages at page 0x3 do not exist"),
            (
                checksums(1, 513, 0, 0),
                "the range 0x1000-0x202000 is too large for one checksum",
            ),
            (
                checksums(1, 1, 4095, 2),
                "a checksum ignores bytes outside of its range 0x1000-0x2000",
            ),
            (
                checksums(1, 1, u32::MAX, u32::MAX),
                "a checksum ignores bytes outside of its range 0x1000-0x2000",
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
