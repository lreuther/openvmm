// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Answers the requests of the destination for missing pages.
//!
//! The VM can run on the destination while the source still sends a part of its memory.
//! The walkers send these pages in the background. If the VM accesses one of them, the
//! destination requests it, and the page service sends it on its own channel, so that it
//! does not wait behind the others.
//!
//! The memory of the source does not change any more, so a page can be sent twice. The
//! destination drops the second copy.

use super::walkers::PassError;
use super::walkers::send_pages;
use crate::gate::Gate;
use crate::protocol::URGENT_PAGES;
use crate::protocol::decode_request;
use crate::session::PageChannels;
use futures::FutureExt;
use futures::executor::block_on;
use guestmem::PAGE_SIZE;
use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::masks;
use memory_range::MemoryRange;
use migration_transport::Channel;
use openvmm_defs::migration::MissingPages;
use std::io;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;

const WORDS: usize = BLOCK_PAGES / 64;

/// The pages that the destination did not have when its VM could start.
pub struct MissingList {
    /// In ascending order.
    blocks: Vec<MissingBlock>,
    /// The pages that nobody has sent yet.
    unsent: AtomicU64,
    /// Where the next walker continues, or [`NO_POSITION`].
    preferred: AtomicU64,
    /// The next block that a walker looks at.
    next: AtomicUsize,
    /// The pages that the destination has requested.
    requested: AtomicU64,
    /// The walkers send each page twice, for tests.
    pub repeats: bool,
}

struct MissingBlock {
    block: Block,
    listed: PageBitmap,
    /// The part of `listed` that nobody has sent yet.
    unsent: Box<[AtomicU64]>,
    count: AtomicU64,
}

/// A word in one of the blocks.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Position {
    block: usize,
    word: usize,
}

const NO_POSITION: u64 = u64::MAX;

impl MissingList {
    pub fn new(mut blocks: Vec<(Block, PageBitmap)>) -> Self {
        blocks.sort_by_key(|&(block, _)| block);
        let blocks = blocks.into_iter().map(|(block, listed)| {
            let mut unsent = vec![0; WORDS];
            for (word, bits) in listed.words() {
                unsent[word] = bits;
            }
            MissingBlock {
                block,
                count: AtomicU64::new(listed.count() as u64),
                listed,
                unsent: unsent.into_iter().map(AtomicU64::new).collect(),
            }
        });
        let blocks = blocks.collect::<Vec<_>>();
        let count = blocks
            .iter()
            .map(|block| block.count.load(Ordering::Relaxed));
        Self {
            unsent: AtomicU64::new(count.sum()),
            blocks,
            preferred: AtomicU64::new(NO_POSITION),
            next: AtomicUsize::new(0),
            requested: AtomicU64::new(0),
            repeats: false,
        }
    }

    /// Returns the number of pages that nobody has sent yet.
    pub fn unsent(&self) -> u64 {
        self.unsent.load(Ordering::Relaxed)
    }

    /// Returns the number of pages that the destination has requested.
    pub fn requested(&self) -> u64 {
        self.requested.load(Ordering::Relaxed)
    }

    /// Returns both numbers.
    pub fn progress(&self) -> MissingPages {
        MissingPages {
            pages: self.unsent(),
            requested: self.requested(),
            requested_in_blackout: 0,
        }
    }

    /// Returns at most `max` pages that nobody has sent, which the caller has to send.
    /// `position` is the state of the caller. Usually, returns `None` when everything is
    /// sent, but another thread can still have pages at this time.
    ///
    /// `max` is a multiple of 64.
    pub fn next_group(
        &self,
        position: &mut Option<Position>,
        max: usize,
    ) -> Option<Vec<MemoryRange>> {
        loop {
            // The VM often accesses the following pages next.
            let preferred = self.preferred.swap(NO_POSITION, Ordering::Relaxed);
            if preferred != NO_POSITION {
                *position = Some(Position {
                    block: preferred as usize / WORDS,
                    word: preferred as usize % WORDS,
                });
            }
            let Position { block, word } = match position.take() {
                Some(position) => position,
                None => self.next_block()?,
            };
            let (group, next) = self.take(&self.blocks[block], word, max);
            if !group.is_empty() {
                *position = (next < WORDS).then_some(Position { block, word: next });
                return Some(group);
            }
        }
    }

    /// Returns the start of a block that is not completely sent.
    fn next_block(&self) -> Option<Position> {
        (0..self.blocks.len()).find_map(|_| {
            let block = self.next.fetch_add(1, Ordering::Relaxed) % self.blocks.len();
            let unsent = self.blocks[block].count.load(Ordering::Relaxed) != 0;
            unsent.then_some(Position { block, word: 0 })
        })
    }

    /// Takes the next pages of a block. Also returns the word that follows them.
    fn take(&self, block: &MissingBlock, first: usize, max: usize) -> (Vec<MemoryRange>, usize) {
        let mut runs = Vec::<Range<usize>>::new();
        let mut count = 0;
        let mut next = first;
        while next < WORDS && count + 64 <= max {
            let word = &block.unsent[next];
            if word.load(Ordering::Relaxed) != 0 {
                let bits = word.swap(0, Ordering::Relaxed);
                count += bits.count_ones() as usize;
                for bit in guestmem::page_bitmap::ones(bits) {
                    let page = next * 64 + bit;
                    match runs.last_mut() {
                        Some(last) if last.end == page => last.end += 1,
                        _ => runs.push(page..page + 1),
                    }
                }
            }
            next += 1;
        }
        self.sent(block, count as u64);
        let start = block.block.range().start();
        let gpa = |page| start + (page * PAGE_SIZE) as u64;
        let ranges = runs.into_iter();
        let ranges = ranges.map(|run| MemoryRange::new(gpa(run.start)..gpa(run.end)));
        (ranges.collect(), next)
    }

    fn sent(&self, block: &MissingBlock, count: u64) {
        block.count.fetch_sub(count, Ordering::Relaxed);
        self.unsent.fetch_sub(count, Ordering::Relaxed);
    }

    /// The destination waits for a range, which the caller has to send. Returns `false`
    /// if a page of the range was never missing.
    ///
    /// The caller also has to send a page that a walker has already sent. The copy of the
    /// walker can wait behind other data.
    pub fn request(&self, range: MemoryRange) -> bool {
        let parts = Block::covering(range).map(|block| {
            let index = self
                .blocks
                .binary_search_by_key(&block, |listed| listed.block);
            let pages = block.pages(range);
            let listed = |index: &usize| {
                let listed = &self.blocks[*index].listed;
                pages.clone().all(|page| listed.contains(page))
            };
            index.ok().filter(listed).map(|index| (index, pages))
        });
        // This ends at the first block without missing pages, whatever the range is.
        let Some(parts) = parts.collect::<Option<Vec<_>>>() else {
            return false;
        };
        for (index, pages) in parts {
            let block = &self.blocks[index];
            let mut count = 0;
            for (word, mask) in masks(pages.clone()) {
                let unsent = block.unsent[word].fetch_and(!mask, Ordering::Relaxed);
                count += u64::from((unsent & mask).count_ones());
            }
            self.sent(block, count);
            self.requested
                .fetch_add(pages.len() as u64, Ordering::Relaxed);
            let position = index * WORDS + (pages.end / 64).min(WORDS - 1);
            self.preferred.store(position as u64, Ordering::Relaxed);
        }
        true
    }
}

/// The thread that answers the requests. Dropping this ends it.
pub struct PageService {
    stop: Arc<Gate>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for PageService {
    fn drop(&mut self) {
        self.stop.open();
        // The thread has already reported a panic.
        let _ = self.thread.take().expect("only dropped once").join();
    }
}

impl PageService {
    /// Starts the service. `result` gets its error if there is one.
    pub fn start(
        list: Arc<MissingList>,
        channels: PageChannels,
        result: mesh::OneshotSender<PassError>,
    ) -> io::Result<Self> {
        let stop = Arc::new(Gate::default());
        let thread = std::thread::Builder::new()
            .name("migration-pages".into())
            .spawn({
                let stop = stop.clone();
                move || {
                    let PageChannels { request, urgent } = channels;
                    let served = block_on(async {
                        futures::select_biased! {
                            () = pin!(stop.wait().fuse()) => Ok(()),
                            result = pin!(serve(&list, request, urgent).fuse()) => result,
                        }
                    });
                    if let Err(error) = served {
                        result.send(error);
                    }
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

/// Runs until the destination closes its channel.
async fn serve(list: &MissingList, requests: Channel, urgent: Channel) -> Result<(), PassError> {
    // Dropping one direction would reset the channel.
    let (_sender, mut requests) = requests.split();
    let (sender, _receiver) = urgent.split();
    while let Some(message) = requests.recv().await.map_err(PassError::Transport)? {
        let ranges = decode_request(message.data()).map_err(PassError::InvalidRequest)?;
        if let Some(&range) = ranges.iter().find(|&&range| !list.request(range)) {
            return Err(PassError::NeverMissing(range));
        }
        message.ack();
        for group in groups(&ranges, URGENT_PAGES) {
            // No time limit, because the VM can already run on the destination.
            let _ticket = send_pages(&sender, &group).await?;
        }
    }
    Ok(())
}

/// Splits ranges into groups of at most `max` pages.
fn groups(ranges: &[MemoryRange], max: usize) -> impl Iterator<Item = Vec<MemoryRange>> {
    let mut rest = ranges.to_vec();
    rest.reverse();
    std::iter::from_fn(move || {
        let mut group = Vec::new();
        let mut left = (max * PAGE_SIZE) as u64;
        while left != 0
            && let Some(range) = rest.pop()
        {
            let (part, behind) = range.split_at_offset(left.min(range.len()));
            left -= part.len();
            group.push(part);
            if !behind.is_empty() {
                rest.push(behind);
            }
        }
        (!group.is_empty()).then_some(group)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use test_with_tracing::test;

    fn pages(range: Range<u64>) -> MemoryRange {
        MemoryRange::from_4k_gpn_range(range)
    }

    fn list(ranges: &[Range<u64>]) -> MissingList {
        let mut blocks = Vec::<(Block, PageBitmap)>::new();
        // The walkers find the blocks in any order.
        for range in ranges.iter().rev().cloned().map(pages) {
            for block in Block::covering(range) {
                let index = blocks.iter().position(|&(other, _)| other == block);
                let index = index.unwrap_or_else(|| {
                    blocks.push((block, PageBitmap::default()));
                    blocks.len() - 1
                });
                blocks[index].1.insert(block.pages(range));
            }
        }
        MissingList::new(blocks)
    }

    fn numbers(ranges: &[MemoryRange]) -> impl Iterator<Item = u64> {
        let ranges = ranges.iter();
        ranges.flat_map(|range| range.start_4k_gpn()..range.end_4k_gpn())
    }

    const BLOCK: u64 = BLOCK_PAGES as u64;

    #[test]
    fn each_page_is_sent_once() {
        let ranges = [
            3..5,
            60..700,
            BLOCK - 1..BLOCK + 1,
            5 * BLOCK + 7..5 * BLOCK + 8,
        ];
        let expected = ranges.iter().cloned().flatten().collect::<Vec<_>>();
        let list = list(&ranges);
        assert_eq!(list.unsent(), expected.len() as u64);
        let mut sent = Vec::new();
        let mut position = None;
        while let Some(group) = list.next_group(&mut position, 128) {
            let count = numbers(&group).count();
            assert!((1..=128).contains(&count), "{group:?}");
            sent.extend(numbers(&group));
        }
        assert_eq!(sent, expected);
        assert_eq!(list.unsent(), 0);
    }

    #[test]
    fn request_moves_the_background_transfer() {
        let list = list(&[0..BLOCK, 3 * BLOCK..4 * BLOCK]);
        let mut position = None;
        let mut next = || numbers(&list.next_group(&mut position, 64).unwrap()).next();
        assert_eq!(next(), Some(0));
        assert_eq!(next(), Some(64));
        assert!(list.request(pages(3 * BLOCK + 5000..3 * BLOCK + 5001)));
        // The rest of the word of the requested page.
        assert_eq!(next(), Some(3 * BLOCK + 4992));
        assert_eq!(next(), Some(3 * BLOCK + 5056));
        // The end of a block.
        assert!(list.request(pages(BLOCK - 1..BLOCK)));
        assert_eq!(next(), Some(BLOCK - 64));
        let mut sent = 3 * 64 + 2 * 63;
        while let Some(group) = list.next_group(&mut position, 512) {
            sent += numbers(&group).count() as u64;
        }
        assert_eq!((sent, list.unsent()), (2 * BLOCK - 2, 0));
        // The first copy can still wait behind others.
        assert!(list.request(pages(0..1)));
        assert_eq!(list.requested(), 3);
    }

    #[test]
    fn only_missing_pages_can_be_requested() {
        let list = list(&[10..20, BLOCK..BLOCK + 10]);
        for range in [9..11, 19..21, 30..31, 0..1 << 40, 2 * BLOCK..2 * BLOCK + 1] {
            assert!(!list.request(pages(range.clone())), "{range:?}");
        }
        assert_eq!(list.unsent(), 20);
        assert!(list.request(pages(10..20)));
        assert_eq!(list.unsent(), 10);
    }

    /// Several walkers and the page service share the list.
    #[test]
    fn threads_do_not_lose_pages() {
        let list = list(&[0..3 * BLOCK]);
        let sent = std::thread::scope(|scope| {
            let walkers = (0..4).map(|_| {
                scope.spawn(|| {
                    let mut sent = Vec::new();
                    let mut position = None;
                    while let Some(group) = list.next_group(&mut position, 256) {
                        sent.extend(numbers(&group));
                    }
                    sent
                })
            });
            let walkers = walkers.collect::<Vec<_>>();
            let requested = (0..3 * BLOCK).step_by(1009);
            for page in requested.clone() {
                assert!(list.request(pages(page..page + 1)));
            }
            let sent = walkers.into_iter().flat_map(|w| w.join().unwrap());
            sent.chain(requested).collect::<BTreeSet<_>>()
        });
        assert_eq!(list.unsent(), 0);
        assert_eq!(sent.len() as u64, 3 * BLOCK);
    }

    #[test]
    fn requests_are_split_into_messages() {
        let ranges = [pages(1..2), pages(5..12), pages(20..21)];
        let groups = groups(&ranges, 3).collect::<Vec<_>>();
        let expected = [
            vec![pages(1..2), pages(5..7)],
            vec![pages(7..10)],
            vec![pages(10..12), pages(20..21)],
        ];
        assert_eq!(groups, expected);
    }
}
