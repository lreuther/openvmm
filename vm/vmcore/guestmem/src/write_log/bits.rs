// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The bits of the log.
//!
//! `tests/write_log_model.rs` includes this file, and checks it with `loom`.

use crate::page_bitmap::BLOCK_PAGES;
use crate::page_bitmap::Block;
use crate::page_bitmap::PageBitmap;
use crate::page_bitmap::RANGE_PAGES;
use crate::page_bitmap::RANGE_WORDS;
use crate::page_bitmap::masks;
use crate::page_bitmap::ones;
use std::ops::Range;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// The words that describe the ranges of 2 MiB in a block.
const BLOCK_WORDS: usize = BLOCK_PAGES / RANGE_PAGES / 64;

/// The atomic operations of the log. A test replaces them with the ones of
/// `loom`.
pub(crate) trait Word {
    fn load(&self) -> u64;
    /// Returns the old value. The caller of `take` sees all writes before this.
    fn set(&self, bits: u64) -> u64;
    /// Returns the bits that were set. The caller sees all writes before the
    /// calls of `set`.
    fn take(&self, bits: u64) -> u64;
}

macro_rules! impl_word {
    ($word:ty) => {
        impl Word for $word {
            fn load(&self) -> u64 {
                self.load(Ordering::Relaxed)
            }

            fn set(&self, bits: u64) -> u64 {
                self.fetch_or(bits, Ordering::Release)
            }

            fn take(&self, bits: u64) -> u64 {
                self.fetch_and(!bits, Ordering::AcqRel) & bits
            }
        }
    };
}

impl_word!(AtomicU64);

/// The bits of the log on three levels, so that the reader finds a few pages in a
/// large memory without a search.
#[derive(Debug)]
pub(crate) struct LogBits<W = AtomicU64> {
    pages: Box<[W]>,
    /// One bit for each 2 MiB.
    ranges: Box<[W]>,
    /// One bit for each [`Block`].
    blocks: Box<[W]>,
}

impl<W: Word> LogBits<W> {
    /// `allocate` returns words without a bit.
    pub fn with(pages: usize, allocate: impl Fn(usize) -> Box<[W]>) -> Self {
        // The reader always takes complete ranges and blocks.
        let blocks = pages.div_ceil(BLOCK_PAGES);
        Self {
            pages: allocate(pages.div_ceil(RANGE_PAGES) * RANGE_WORDS),
            ranges: allocate(blocks * BLOCK_WORDS),
            blocks: allocate(blocks.div_ceil(64)),
        }
    }

    pub fn mark(&self, pages: Range<usize>) {
        for (word, bits) in masks(pages) {
            self.mark_word(word, bits);
        }
    }

    pub fn mark_word(&self, word: usize, bits: u64) {
        if self.pages[word].set(bits) & bits == bits {
            // Whoever set these bits first also sets the levels above. This
            // avoids that all threads write to the same words.
            return;
        }
        let range = word / RANGE_WORDS;
        self.ranges[range / 64].set(1 << (range % 64));
        let block = range / (BLOCK_WORDS * 64);
        self.blocks[block / 64].set(1 << (block % 64));
    }

    pub fn take(&self, block: Block, pages: &mut PageBitmap) {
        let block = block.index();
        let Some(blocks) = self.blocks.get(block / 64) else {
            return;
        };
        if blocks.take(1 << (block % 64)) == 0 {
            return;
        }
        let first_word = block * (BLOCK_PAGES / 64);
        for index in block * BLOCK_WORDS..(block + 1) * BLOCK_WORDS {
            for range in ones(self.ranges[index].take(!0)) {
                let first = (index * 64 + range) * RANGE_WORDS;
                for word in first..first + RANGE_WORDS {
                    pages.insert_word(word - first_word, self.pages[word].take(!0));
                }
            }
        }
    }

    pub fn count(&self) -> u64 {
        let mut count = 0;
        for (index, blocks) in self.blocks.iter().enumerate() {
            for block in ones(blocks.load()).map(|bit| index * 64 + bit) {
                for index in block * BLOCK_WORDS..(block + 1) * BLOCK_WORDS {
                    for range in ones(self.ranges[index].load()) {
                        let first = (index * 64 + range) * RANGE_WORDS;
                        let words = &self.pages[first..first + RANGE_WORDS];
                        let ones = words.iter().map(|word| u64::from(word.load().count_ones()));
                        count += ones.sum::<u64>();
                    }
                }
            }
        }
        count
    }
}
