// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Compressed block layout.
//!
//! The payload of a compressed frame is a [`CompressionHeader`], one
//! [`BlockEntry`] per block, and the encoded blocks in order. Each block covers
//! one block size of content; the last block covers the rest.

use std::ops::Range;
use thiserror::Error;
use zerocopy::FromBytes;
use zerocopy::Immutable;
use zerocopy::IntoBytes;
use zerocopy::KnownLayout;
use zerocopy::Unaligned;
use zerocopy::little_endian::U32;

/// The size of the content that a block covers.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct BlockSize(u32);

impl BlockSize {
    /// The smallest block size.
    pub const MIN: Self = Self(16 * 1024);
    /// The default block size.
    pub const DEFAULT: Self = Self(64 * 1024);
    /// The largest block size.
    pub const MAX: Self = Self(4 * 1024 * 1024);

    /// Returns `None` unless `bytes` is a power of two in the allowed range.
    pub const fn new(bytes: u32) -> Option<Self> {
        if bytes.is_power_of_two() && bytes >= Self::MIN.0 && bytes <= Self::MAX.0 {
            Some(Self(bytes))
        } else {
            None
        }
    }

    /// Returns the size in bytes.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Returns the number of blocks for `content_len` bytes.
    pub const fn block_count(self, content_len: u32) -> u32 {
        content_len.div_ceil(self.0)
    }

    /// Returns the length of the compression header and the block table for
    /// `content_len` bytes.
    pub const fn prefix_len(self, content_len: u32) -> u64 {
        size_of::<CompressionHeader>() as u64
            + self.block_count(content_len) as u64 * size_of::<BlockEntry>() as u64
    }
}

wire_enum! {
    /// How a block is encoded.
    pub enum BlockKind {
        /// The block is stored as it is.
        Raw = 1,
        /// LZ4 block format. The encoded block is smaller than its content.
        Lz4 = 2,
        /// All bytes of the content are zero. The encoded block is empty.
        Zero = 3,
    }
}

/// The start of a compressed payload.
#[repr(C)]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct CompressionHeader {
    /// The length of the content after decompression.
    pub content_len: U32,
    /// The block size.
    pub block_size: U32,
    /// The number of blocks.
    pub block_count: U32,
    /// Reserved, zero.
    pub reserved: U32,
}

impl CompressionHeader {
    /// Returns the header for `content_len` bytes of content.
    pub fn new(content_len: u32, block_size: BlockSize) -> Self {
        Self {
            content_len: content_len.into(),
            block_size: block_size.get().into(),
            block_count: block_size.block_count(content_len).into(),
            reserved: 0.into(),
        }
    }
}

/// An entry of the block table.
#[repr(C)]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct BlockEntry {
    /// The [`BlockKind`].
    pub kind: u8,
    /// Reserved, zero.
    pub reserved: [u8; 3],
    /// The length of the encoded block.
    pub encoded_len: U32,
}

impl BlockEntry {
    /// Returns an entry.
    pub fn new(kind: BlockKind, encoded_len: u32) -> Self {
        Self {
            kind: kind.to_wire(),
            reserved: [0; 3],
            encoded_len: encoded_len.into(),
        }
    }
}

/// A rule that the compressed layout of a frame violates.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BlockError {
    /// The compression header and the block table have the wrong length.
    #[error("wrong length of the block table")]
    PrefixLength,
    /// The compression header does not match the frame or the negotiated block
    /// size, or a reserved field is not zero.
    #[error("compression header does not match the frame")]
    HeaderMismatch,
    /// A table entry is invalid.
    #[error("invalid entry for block {0}")]
    InvalidEntry(usize),
    /// The encoded blocks do not fill the payload exactly.
    #[error("encoded blocks have {actual} bytes instead of {expected}")]
    EncodedLength {
        /// The length according to the payload length.
        expected: u64,
        /// The sum of the encoded lengths.
        actual: u64,
    },
}

/// A block of a compressed payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    /// How the block is encoded.
    pub kind: BlockKind,
    /// The position in the content.
    pub content: Range<usize>,
    /// The position in the encoded blocks, i.e. after the block table.
    pub encoded: Range<usize>,
}

/// A validated block table.
#[derive(Debug, Copy, Clone)]
pub struct BlockTable<'a> {
    entries: &'a [BlockEntry],
    content_len: u32,
    block_size: BlockSize,
}

impl<'a> BlockTable<'a> {
    /// Validates the compression header and the block table.
    ///
    /// `prefix` contains exactly these two parts, i.e.
    /// [`BlockSize::prefix_len`] bytes. `content_len` and `payload_len` come
    /// from the validated frame header.
    pub fn parse(
        prefix: &'a [u8],
        content_len: u32,
        payload_len: u32,
        block_size: BlockSize,
    ) -> Result<Self, BlockError> {
        let prefix_len = prefix.len() as u64;
        if prefix_len != block_size.prefix_len(content_len) {
            return Err(BlockError::PrefixLength);
        }
        let (header, entries) =
            CompressionHeader::ref_from_prefix(prefix).map_err(|_| BlockError::PrefixLength)?;
        if *header != CompressionHeader::new(content_len, block_size) {
            return Err(BlockError::HeaderMismatch);
        }
        let entries =
            <[BlockEntry]>::ref_from_bytes(entries).map_err(|_| BlockError::PrefixLength)?;

        let table = Self {
            entries,
            content_len,
            block_size,
        };
        let mut encoded_len = 0;
        for (index, entry) in entries.iter().enumerate() {
            let block_content = table.content(index).len();
            let block_encoded = entry.encoded_len.get() as usize;
            let valid = entry.reserved == [0; 3]
                && match BlockKind::from_wire(entry.kind) {
                    Some(BlockKind::Raw) => block_encoded == block_content,
                    Some(BlockKind::Lz4) => (1..block_content).contains(&block_encoded),
                    Some(BlockKind::Zero) => block_encoded == 0,
                    None => false,
                };
            if !valid {
                return Err(BlockError::InvalidEntry(index));
            }
            encoded_len += block_encoded as u64;
        }
        let expected = u64::from(payload_len).saturating_sub(prefix_len);
        if encoded_len != expected {
            return Err(BlockError::EncodedLength {
                expected,
                actual: encoded_len,
            });
        }
        Ok(table)
    }

    fn content(&self, index: usize) -> Range<usize> {
        let block_size = self.block_size.get() as usize;
        let start = index * block_size;
        start..(start + block_size).min(self.content_len as usize)
    }

    /// Returns the blocks in order.
    pub fn blocks(&self) -> impl Iterator<Item = Block> + use<'a> {
        let table = *self;
        let mut offset = 0;
        self.entries
            .iter()
            .enumerate()
            .filter_map(move |(index, entry)| {
                let start = offset;
                offset += entry.encoded_len.get() as usize;
                Some(Block {
                    // `parse` accepts only known kinds.
                    kind: BlockKind::from_wire(entry.kind)?,
                    content: table.content(index),
                    encoded: start..offset,
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    const BLOCK: u32 = 64 * 1024;
    const CONTENT: u32 = 2 * BLOCK + 100;

    fn entries() -> [BlockEntry; 3] {
        [
            BlockEntry::new(BlockKind::Lz4, 1000),
            BlockEntry::new(BlockKind::Zero, 0),
            BlockEntry::new(BlockKind::Raw, 100),
        ]
    }

    fn prefix(header: CompressionHeader, entries: &[BlockEntry]) -> Vec<u8> {
        [header.as_bytes(), entries.as_bytes()].concat()
    }

    fn parse(prefix: &[u8], payload_len: u32) -> Result<BlockTable<'_>, BlockError> {
        BlockTable::parse(prefix, CONTENT, payload_len, BlockSize::DEFAULT)
    }

    #[test]
    fn block_size_is_limited() {
        for (bytes, valid) in [
            (0, false),
            (8 * 1024, false),
            (16 * 1024, true),
            (48 * 1024, false),
            (4 * 1024 * 1024, true),
            (8 * 1024 * 1024, false),
        ] {
            assert_eq!(BlockSize::new(bytes).is_some(), valid, "{bytes}");
        }
    }

    #[test]
    fn returns_blocks() {
        let prefix = prefix(
            CompressionHeader::new(CONTENT, BlockSize::DEFAULT),
            &entries(),
        );
        assert_eq!(prefix.len(), 40);
        assert_eq!(prefix[..16], *b"\x64\0\x02\0\0\0\x01\0\x03\0\0\0\0\0\0\0");
        assert_eq!(prefix[16..24], *b"\x02\0\0\0\xe8\x03\0\0");

        let blocks: Vec<_> = parse(&prefix, 40 + 1100).unwrap().blocks().collect();
        assert_eq!(
            blocks,
            [
                Block {
                    kind: BlockKind::Lz4,
                    content: 0..0x10000,
                    encoded: 0..1000,
                },
                Block {
                    kind: BlockKind::Zero,
                    content: 0x10000..0x20000,
                    encoded: 1000..1000,
                },
                Block {
                    kind: BlockKind::Raw,
                    content: 0x20000..0x20064,
                    encoded: 1000..1100,
                },
            ]
        );
    }

    #[test]
    fn rejects_mismatched_headers() {
        let valid = CompressionHeader::new(CONTENT, BlockSize::DEFAULT);
        for header in [
            CompressionHeader {
                content_len: (CONTENT + 1).into(),
                ..valid
            },
            CompressionHeader {
                block_size: (2 * BLOCK).into(),
                ..valid
            },
            CompressionHeader {
                block_count: 2.into(),
                ..valid
            },
            CompressionHeader {
                reserved: 1.into(),
                ..valid
            },
        ] {
            assert_eq!(
                parse(&prefix(header, &entries()), 1140).unwrap_err(),
                BlockError::HeaderMismatch
            );
        }
        let prefix = prefix(valid, &entries());
        for len in [0, 15, 39] {
            assert_eq!(
                parse(&prefix[..len], 1140).unwrap_err(),
                BlockError::PrefixLength
            );
        }
    }

    #[test]
    fn rejects_invalid_entries() {
        let header = CompressionHeader::new(CONTENT, BlockSize::DEFAULT);
        let reserved = BlockEntry {
            reserved: [0, 0, 1],
            ..BlockEntry::new(BlockKind::Zero, 0)
        };
        let unknown = BlockEntry {
            kind: 0,
            ..BlockEntry::new(BlockKind::Zero, 0)
        };
        for (index, entry) in [
            (0, BlockEntry::new(BlockKind::Raw, BLOCK - 1)),
            (0, BlockEntry::new(BlockKind::Raw, BLOCK + 1)),
            (0, BlockEntry::new(BlockKind::Lz4, 0)),
            // An LZ4 block must be smaller than its content.
            (0, BlockEntry::new(BlockKind::Lz4, BLOCK)),
            (0, BlockEntry::new(BlockKind::Lz4, u32::MAX)),
            (1, BlockEntry::new(BlockKind::Zero, 1)),
            (1, reserved),
            (1, unknown),
            // The last block is shorter.
            (2, BlockEntry::new(BlockKind::Raw, BLOCK)),
            (2, BlockEntry::new(BlockKind::Lz4, 100)),
        ] {
            let mut entries = entries();
            entries[index] = entry;
            assert_eq!(
                parse(&prefix(header, &entries), 1140).unwrap_err(),
                BlockError::InvalidEntry(index),
                "{entry:?}"
            );
        }
    }

    #[test]
    fn rejects_wrong_payload_length() {
        let prefix = prefix(
            CompressionHeader::new(CONTENT, BlockSize::DEFAULT),
            &entries(),
        );
        for payload_len in [0, 1139, 1141] {
            assert!(matches!(
                parse(&prefix, payload_len),
                Err(BlockError::EncodedLength { actual: 1100, .. })
            ));
        }
    }
}
