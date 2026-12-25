// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The record of the received guest memory.

use guestmem::PAGE_SIZE;
use memory_range::MemoryRange;
use std::collections::BTreeMap;

const PAGE: u64 = PAGE_SIZE as u64;
/// The size of a block, and the number of its pages.
const BLOCK: u64 = 2 * 1024 * 1024;
const PAGES: usize = (BLOCK / PAGE) as usize;

/// The pages that have arrived at least once.
///
/// A complete block needs one bit. Only a block that is partly received needs
/// one bit for each page. The memory is therefore limited, whatever the other
/// node sends, and small if it sends complete blocks.
pub struct ReceivedPages {
    ram: Vec<MemoryRange>,
    complete: Vec<u64>,
    partial: BTreeMap<u64, Box<[u64; PAGES / 64]>>,
}

impl ReceivedPages {
    pub fn new(ram: &[MemoryRange]) -> Self {
        let end = ram.iter().map(|ram| ram.end()).max().unwrap_or(0);
        let blocks = end.div_ceil(BLOCK);
        Self {
            ram: ram.to_vec(),
            complete: vec![0; blocks.div_ceil(64) as usize],
            partial: BTreeMap::new(),
        }
    }

    fn is_complete(&self, block: u64) -> bool {
        self.complete[(block / 64) as usize] & (1 << (block % 64)) != 0
    }

    /// Records a range, which must be a part of the RAM.
    pub fn insert(&mut self, range: MemoryRange) {
        for (block, part) in blocks(range) {
            if !self.is_complete(block) && self.insert_part(block, part) {
                self.complete[(block / 64) as usize] |= 1 << (block % 64);
                self.partial.remove(&block);
            }
        }
    }

    /// Returns whether the block is complete.
    fn insert_part(&mut self, block: u64, part: MemoryRange) -> bool {
        if part.len() == BLOCK {
            return true;
        }
        let pages = self.partial.entry(block).or_default();
        for gpa in page_addresses(part) {
            let page = (gpa % BLOCK / PAGE) as usize;
            pages[page / 64] |= 1 << (page % 64);
        }
        pages.iter().all(|&pages| pages == u64::MAX)
    }

    /// Returns the first range that did not arrive.
    pub fn missing(&self) -> Option<MemoryRange> {
        let parts = self.ram.iter().copied().flat_map(blocks);
        let missing = parts.flat_map(|(block, part)| self.missing_in(block, part));
        memory_range::flatten_ranges(missing).next()
    }

    /// Returns the missing pages of a part of a block.
    fn missing_in(&self, block: u64, part: MemoryRange) -> impl Iterator<Item = MemoryRange> {
        let pages = self.partial.get(&block);
        let whole = (pages.is_none() && !self.is_complete(block)).then_some(part);
        let single = pages.into_iter().flat_map(move |pages| {
            page_addresses(part).filter_map(move |gpa| {
                let page = (gpa % BLOCK / PAGE) as usize;
                let received = pages[page / 64] & (1 << (page % 64)) != 0;
                (!received).then(|| MemoryRange::new(gpa..gpa + PAGE))
            })
        });
        whole.into_iter().chain(single)
    }
}

/// Splits a range into its blocks.
fn blocks(range: MemoryRange) -> impl Iterator<Item = (u64, MemoryRange)> {
    (range.start() / BLOCK..range.end().div_ceil(BLOCK)).map(move |block| {
        let start = range.start().max(block * BLOCK);
        let end = range.end().min((block + 1) * BLOCK);
        (block, MemoryRange::new(start..end))
    })
}

fn page_addresses(range: MemoryRange) -> impl Iterator<Item = u64> {
    (range.start()..range.end()).step_by(PAGE_SIZE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    fn pages(first: u64, count: u64) -> MemoryRange {
        MemoryRange::new(first * PAGE..(first + count) * PAGE)
    }

    /// The second range is not aligned to a block.
    fn received(ranges: &[(u64, u64)]) -> Option<MemoryRange> {
        let mut received = ReceivedPages::new(&[pages(0, 1024), pages(1100, 1000)]);
        for &(first, count) in ranges {
            received.insert(pages(first, count));
        }
        received.missing()
    }

    #[test]
    fn missing_pages_are_found() {
        assert_eq!(received(&[]), Some(pages(0, 1024)));
        assert_eq!(received(&[(0, 1024), (1100, 1000)]), None);
        // Any order, and some pages several times.
        assert_eq!(
            received(&[(1500, 600), (100, 924), (1100, 500), (0, 512), (0, 1)]),
            None
        );
        assert_eq!(received(&[(0, 1024)]), Some(pages(1100, 1000)));
        assert_eq!(received(&[(0, 700), (701, 323)]), Some(pages(700, 1)));
        assert_eq!(received(&[(0, 500), (520, 504)]), Some(pages(500, 20)));
        assert_eq!(
            received(&[(0, 1024), (1100, 999)]),
            Some(pages(1100 + 999, 1))
        );
        // Only the first range is reported.
        assert_eq!(received(&[(1, 1), (3, 1021)]), Some(pages(0, 1)));
        let single = (0..1024).chain(1100..2100).map(|page| (page, 1));
        assert_eq!(received(&single.collect::<Vec<_>>()), None);
    }

    /// The other node decides how it sends the memory.
    #[test]
    fn memory_is_limited() {
        let mut received = ReceivedPages::new(&[pages(0, 512 * 64)]);
        for block in 0..64 {
            received.insert(pages(block * 512 + 7, 1));
        }
        assert_eq!(received.partial.len(), 64);
        for block in 0..64 {
            received.insert(pages(block * 512, 512));
        }
        assert!(received.partial.is_empty());
        assert_eq!(received.missing(), None);
    }
}
