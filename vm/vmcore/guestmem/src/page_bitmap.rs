// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sets of guest pages, to find out which ones changed.

use crate::PAGE_SIZE64;
use memory_range::MemoryRange;
use std::ops::Range;

/// The pages in a [`Block`].
pub const BLOCK_PAGES: usize = 512 * RANGE_PAGES;
/// The pages in an aligned range of 2 MiB.
pub const RANGE_PAGES: usize = 512;

const BLOCK_SIZE: u64 = BLOCK_PAGES as u64 * PAGE_SIZE64;
const WORDS: usize = BLOCK_PAGES / 64;
/// The words that describe 2 MiB.
pub(crate) const RANGE_WORDS: usize = RANGE_PAGES / 64;

/// An aligned 1 GiB of the guest physical address space. This is the unit for
/// the search for changed pages.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Block(u64);

impl Block {
    /// Returns the block that contains `gpa`.
    pub fn containing(gpa: u64) -> Self {
        Self(gpa / BLOCK_SIZE)
    }

    /// Returns all blocks that contain a part of `range`.
    pub fn covering(range: MemoryRange) -> impl DoubleEndedIterator<Item = Self> {
        (range.start() / BLOCK_SIZE..range.end().div_ceil(BLOCK_SIZE)).map(Self)
    }

    /// Returns the number of blocks before this one.
    pub fn index(self) -> usize {
        self.0 as usize
    }

    pub fn range(self) -> MemoryRange {
        let start = self.0 * BLOCK_SIZE;
        MemoryRange::new(start..start + BLOCK_SIZE)
    }

    /// Returns the part of `range` in this block as pages relative to the block.
    pub fn pages(self, range: MemoryRange) -> Range<usize> {
        let part = self.range().intersection(&range);
        if part.is_empty() {
            return 0..0;
        }
        let page = |gpa| ((gpa - self.range().start()) / PAGE_SIZE64) as usize;
        page(part.start())..page(part.end())
    }
}

/// A set of pages in a [`Block`]. Page 0 is the first one of the block.
#[derive(Clone)]
pub struct PageBitmap {
    words: Box<[u64; WORDS]>,
    /// One bit for each 2 MiB that contains a page. This makes small sets fast.
    ranges: [u64; BLOCK_PAGES / RANGE_PAGES / 64],
}

impl Default for PageBitmap {
    fn default() -> Self {
        Self {
            words: vec![0; WORDS].try_into().unwrap(),
            ranges: Default::default(),
        }
    }
}

impl std::fmt::Debug for PageBitmap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.runs()).finish()
    }
}

/// Returns the mask of the bits in `range`, for each word that contains one.
pub fn masks(range: Range<usize>) -> impl Iterator<Item = (usize, u64)> {
    let Range { start, end } = range;
    let words = if start < end {
        start / 64..end.div_ceil(64)
    } else {
        0..0
    };
    words.map(move |word| {
        let first = start.max(word * 64) % 64;
        let last = (end - 1).min(word * 64 + 63) % 64;
        (word, (!0 << first) & (!0 >> (63 - last)))
    })
}

/// Returns the positions of all bits that are set.
pub fn ones(mut bits: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        let bit = (bits != 0).then(|| bits.trailing_zeros() as usize);
        bits &= bits.wrapping_sub(1);
        bit
    })
}

impl PageBitmap {
    pub fn is_empty(&self) -> bool {
        self.ranges.iter().all(|&ranges| ranges == 0)
    }

    pub fn contains(&self, page: usize) -> bool {
        self.words[page / 64] & (1 << (page % 64)) != 0
    }

    /// Returns the number of pages.
    pub fn count(&self) -> usize {
        let words = self.ranges().flat_map(|range| &self.words[range]);
        words.map(|word| word.count_ones() as usize).sum()
    }

    pub fn insert(&mut self, pages: Range<usize>) {
        for (word, bits) in masks(pages) {
            self.insert_word(word, bits);
        }
    }

    /// Adds pages. `bits` contains the pages from `word * 64` on.
    pub fn insert_word(&mut self, word: usize, bits: u64) {
        if bits != 0 {
            self.words[word] |= bits;
            let range = word / RANGE_WORDS;
            self.ranges[range / 64] |= 1 << (range % 64);
        }
    }

    /// Adds pages. Bit 0 is the page `first`, which can be before the block or not
    /// aligned. No bit may be set for a page outside of the block.
    pub fn insert_bits(&mut self, first: isize, bits: u64) {
        let (word, shift) = (first.div_euclid(64), first.rem_euclid(64));
        let parts = [
            bits << shift,
            if shift == 0 { 0 } else { bits >> (64 - shift) },
        ];
        for (word, bits) in (word..).zip(parts).filter(|&(_, bits)| bits != 0) {
            self.insert_word(word as usize, bits);
        }
    }

    pub fn remove(&mut self, pages: Range<usize>) {
        for (word, bits) in masks(pages) {
            self.words[word] &= !bits;
            let range = word / RANGE_WORDS;
            let words = range * RANGE_WORDS..(range + 1) * RANGE_WORDS;
            if self.words[words].iter().all(|&word| word == 0) {
                self.ranges[range / 64] &= !(1 << (range % 64));
            }
        }
    }

    /// Adds all pages of another set.
    pub fn union(&mut self, other: &Self) {
        for (word, bits) in other.words() {
            self.insert_word(word, bits);
        }
    }

    pub fn clear(&mut self) {
        for range in self.ranges().collect::<Vec<_>>() {
            self.words[range].fill(0);
        }
        self.ranges = Default::default();
    }

    /// Returns all words that contain a page, in ascending order. The word `i`
    /// contains the pages from `i * 64` on.
    pub fn words(&self) -> impl Iterator<Item = (usize, u64)> {
        let words = self.ranges().flatten();
        words
            .map(|word| (word, self.words[word]))
            .filter(|&(_, bits)| bits != 0)
    }

    /// Returns the words of all ranges of 2 MiB that contain a page.
    fn ranges(&self) -> impl Iterator<Item = Range<usize>> {
        let ranges = self.ranges.into_iter().enumerate();
        ranges
            .flat_map(|(word, bits)| ones(bits).map(move |bit| word * 64 + bit))
            .map(|range| range * RANGE_WORDS..(range + 1) * RANGE_WORDS)
    }

    /// Returns the consecutive pages of the set, in ascending order.
    pub fn runs(&self) -> impl Iterator<Item = Range<usize>> {
        let mut next = 0;
        std::iter::from_fn(move || {
            let run = self.next_run(next, BLOCK_PAGES)?;
            next = run.end;
            Some(run)
        })
    }

    /// Returns the first consecutive pages of the set that are not before
    /// `start`, but at most `max` pages.
    pub fn next_run(&self, start: usize, max: usize) -> Option<Range<usize>> {
        let first = self.find(start..BLOCK_PAGES, false)?;
        let end = BLOCK_PAGES.min(first + max);
        Some(first..self.find(first..end, true).unwrap_or(end))
    }

    /// Returns the first page of a range that is in the set, or that is `missing`.
    fn find(&self, pages: Range<usize>, missing: bool) -> Option<usize> {
        let mut page = pages.start;
        while page < pages.end {
            let range = page / RANGE_PAGES;
            if !missing && self.ranges[range / 64] & (1 << (range % 64)) == 0 {
                page = (range + 1) * RANGE_PAGES;
                continue;
            }
            let word = self.words[page / 64] ^ if missing { !0 } else { 0 };
            let word = word & (!0 << (page % 64));
            if word != 0 {
                let found = page / 64 * 64 + word.trailing_zeros() as usize;
                return (found < pages.end).then_some(found);
            }
            page = (page / 64 + 1) * 64;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use test_with_tracing::test;

    #[test]
    fn blocks_cover_their_ranges() {
        const GIB: u64 = 1 << 30;
        let range = MemoryRange::new(GIB - 4096..2 * GIB + 8192);
        let blocks = Block::covering(range).collect::<Vec<_>>();
        assert_eq!(blocks, [0, 1, 2].map(Block));
        assert_eq!(blocks[0].pages(range), BLOCK_PAGES - 1..BLOCK_PAGES);
        assert_eq!(blocks[1].pages(range), 0..BLOCK_PAGES);
        assert_eq!(blocks[2].pages(range), 0..2);
        assert_eq!(Block(3).pages(range), 0..0);
        assert_eq!(Block::containing(2 * GIB), blocks[2]);
        assert_eq!(Block::covering(MemoryRange::EMPTY).count(), 0);
    }

    #[test]
    fn bits_of_any_page_are_added() {
        let last = BLOCK_PAGES as isize - 1;
        for (first, bits) in [
            (0, 0b101),
            (64, !0),
            (100, !0),
            (-3, 0b1101_1000),
            (last - 63, !0),
            (last - 1, 0b11),
        ] {
            let mut bitmap = PageBitmap::default();
            bitmap.insert_bits(first, bits);
            let expected = ones(bits).map(|bit| (first + bit as isize) as usize);
            assert!(bitmap.runs().flatten().eq(expected), "{first} {bits:#x}");
        }
    }

    /// Compares the set with a simple one, also at the ends of words and ranges.
    #[test]
    fn bitmap_is_a_set() {
        let points = [
            0, 1, 63, 64, 511, 512, 513, 32_767, 32_768, 262_143, 262_144,
        ];
        let mut bitmap = PageBitmap::default();
        let mut set = BTreeSet::new();
        assert!(bitmap.is_empty());
        for (step, stride) in [(0, 3), (1, 4), (2, 5)] {
            for (index, &start) in points.iter().enumerate() {
                for &end in points[index..].iter().step_by(stride) {
                    if (start + end + step) % 3 == 0 {
                        bitmap.remove(start..end);
                        set.retain(|page| !(start..end).contains(page));
                    } else if end - start < 40_000 {
                        bitmap.insert(start..end);
                        set.extend(start..end);
                    }
                    assert_eq!(bitmap.count(), set.len());
                    assert_eq!(bitmap.is_empty(), set.is_empty());
                }
            }
            assert!(!set.is_empty());
            assert!(bitmap.runs().flatten().eq(set.iter().copied()));
            let words = bitmap.words();
            let words = words.flat_map(|(word, bits)| ones(bits).map(move |bit| word * 64 + bit));
            assert!(words.eq(set.iter().copied()));
            // Consecutive pages are one run.
            let ends = bitmap.runs().map(|run| run.end);
            assert!(ends.into_iter().all(|end| !set.contains(&end)));
            let mut copy = PageBitmap::default();
            copy.insert(5..6);
            copy.union(&bitmap);
            assert_eq!(copy.count(), set.len() + !set.contains(&5) as usize);
            copy.clear();
            assert!(copy.is_empty() && copy.count() == 0);
        }
    }
}
