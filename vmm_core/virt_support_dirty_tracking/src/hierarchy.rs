// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A search for changed pages that starts at large ranges.
//!
//! The processor sets bits in the second-level page table: a D bit for each
//! 4 KiB that it writes, and the A bits of the 2 MiB and the 1 GiB that contain
//! the page. The search only looks below a range whose A bit is set, so its cost
//! depends on the accessed memory, and not on the size of the VM.
//!
//! One query returns the state of many ranges, and resets it. The result is
//! therefore cached: a range is *open* if its bit was set, and nobody has looked
//! below it yet. These rules make sure that no change is lost:
//!
//! 1. A refresh only adds open ranges. It never overwrites the cache.
//! 2. A range is closed before the query of the level below. A refresh that opens
//!    it again meanwhile has seen a new access.
//! 3. If the query fails, the range is opened again.
//! 4. The final query uses the cache and the page table. Some changes are known in
//!    only one of them.
//! 5. A refresh must have ended before the final query.
//! 6. A query with a reset flushes the cached translations of the processors
//!    before it returns. Otherwise, they would write without setting the bits.

use crate::AtomicBitmap;
use crate::SingleUser;
use crate::Usage;
use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::RANGE_PAGES;
use guestmem::page_bitmap::ones;
use memory_range::MemoryRange;
use std::ops::Range;
use std::sync::Arc;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::Estimate;
use virt::dirty_tracking::RefreshDetail;

/// The ranges of 2 MiB in a block.
const BLOCK_RANGES: usize = BLOCK_PAGES / RANGE_PAGES;
const BLOCK_WORDS: usize = BLOCK_RANGES / 64;

/// The largest number of ranges in one query. A source can support less.
pub const MAX_RANGES: usize = 4096;

/// The size of the ranges in a query.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum RangeSize {
    /// The query returns which pages were written.
    Page4K,
    /// The query returns which ranges were accessed.
    Page2M,
    /// The query returns which ranges were accessed.
    Page1G,
}

/// What happens with the state of the ranges.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum QueryMode {
    /// It stays as it is.
    Keep,
    /// Reset it, and flush the cached translations before the query returns.
    Reset,
}

/// A query of consecutive ranges.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Query {
    /// The size of each range.
    pub size: RangeSize,
    /// What happens with the state.
    pub mode: QueryMode,
    /// The index of the first range: its address divided by the size.
    pub first: usize,
    /// The number of ranges.
    pub count: usize,
}

/// The result of a query.
#[derive(Debug)]
pub struct QueryResult {
    /// The number of ranges, from the first one on, whose state was returned, and
    /// reset if this was requested. The others have not changed. `None` if this
    /// is not known, e.g. because the result was lost.
    pub processed: Option<usize>,
    /// Why the query failed. A query can also end early without an error.
    pub error: Option<DirtyTrackingError>,
}

/// Queries the bits in the page table of a partition.
pub trait AccessStateSource: Send + Sync {
    /// Returns how many ranges a query supports, at most [`MAX_RANGES`].
    fn max_ranges(&self) -> usize;

    /// Lets the processors set the bits. The VM can run.
    ///
    /// The bits can be off, on, or only partly disabled, because
    /// [`disable`](Self::disable) can fail at any point. This must succeed in each of these
    /// states, so nobody has to remember that a `disable` failed. After it returns, each
    /// write sets the bits, also if a processor has cached the translation before. Whether
    /// the bits of earlier writes are set is not defined: the caller treats all memory as
    /// changed.
    ///
    /// After an error, nobody can track the changes, but the VM is not affected. The caller
    /// can try again later.
    fn enable(&self) -> Result<(), DirtyTrackingError>;

    /// Undoes [`enable`](Self::enable). If this fails, the VM can still run, but may be
    /// slower. The next `enable` starts from this state.
    fn disable(&self);

    /// Sets the bit `i` in `result`, which is empty before, if the range
    /// `query.first + i` was accessed or written. Several threads can call this.
    fn query(&self, query: Query, result: &mut [u64]) -> QueryResult;
}

/// Finds changed memory with an [`AccessStateSource`].
pub struct HierarchicalTracking<S> {
    source: Arc<S>,
    capabilities: DirtyTrackingCapabilities,
    user: SingleUser,
}

impl<S: 'static + AccessStateSource> HierarchicalTracking<S> {
    /// `capabilities` are the ones of the source. All objects for the same partition
    /// must get the same `user`.
    pub fn new(source: Arc<S>, capabilities: DirtyTrackingCapabilities, user: SingleUser) -> Self {
        Self {
            source,
            capabilities,
            user,
        }
    }
}

impl<S: 'static + AccessStateSource> DirtyTracking for HierarchicalTracking<S> {
    fn capabilities(&self) -> DirtyTrackingCapabilities {
        self.capabilities
    }

    fn start(&self, ram: &[MemoryRange]) -> Result<Box<dyn DirtyTracker>, DirtyTrackingError> {
        let usage = self.user.acquire()?;
        self.source.enable()?;
        Ok(Box::new(Hierarchy::new(self.source.clone(), ram, usage)))
    }

    fn vm_ends(&self) {
        self.user.vm_ends();
    }
}

struct Hierarchy<S: AccessStateSource> {
    source: Arc<S>,
    ram: Vec<MemoryRange>,
    /// The consecutive blocks that contain RAM.
    blocks: Vec<Range<usize>>,
    /// The blocks whose ranges of 2 MiB must be queried.
    open_blocks: AtomicBitmap,
    /// The ranges of 2 MiB whose pages must be queried.
    open_ranges: AtomicBitmap,
    /// The blocks with changes for the final query.
    final_blocks: AtomicBitmap,
    usage: Usage,
}

/// A query of several ranges that ended early.
struct Interrupted {
    /// The first range whose state was not returned.
    next: usize,
    /// The ranges whose state may be lost.
    unknown: Range<usize>,
    error: DirtyTrackingError,
}

impl<S: AccessStateSource> Drop for Hierarchy<S> {
    fn drop(&mut self) {
        if self.usage.check_vm().is_ok() {
            self.source.disable();
        }
    }
}

impl<S: AccessStateSource> Hierarchy<S> {
    fn new(source: Arc<S>, ram: &[MemoryRange], usage: Usage) -> Self {
        let mut blocks = Vec::<Range<usize>>::new();
        for block in ram.iter().flat_map(|&range| Block::covering(range)) {
            let block = block.index();
            match blocks.last_mut() {
                // Two ranges of RAM can be in one block.
                Some(last) if last.end >= block => last.end = last.end.max(block + 1),
                _ => blocks.push(block..block + 1),
            }
        }
        let count = blocks.last().map_or(0, |last| last.end);
        Self {
            source,
            ram: ram.to_vec(),
            blocks,
            open_blocks: AtomicBitmap::new(count),
            open_ranges: AtomicBitmap::new(count * BLOCK_RANGES),
            final_blocks: AtomicBitmap::new(count),
            usage,
        }
    }

    /// Returns how many groups of 512 ranges fit into one query: the ranges of a
    /// block, or the pages of a range.
    fn groups_per_query(&self) -> usize {
        const { assert!(BLOCK_RANGES == RANGE_PAGES) };
        (self.source.max_ranges() / BLOCK_RANGES).max(1)
    }

    /// Queries ranges with as many calls as necessary. `found` gets the bits of
    /// the ranges from an index on.
    fn query(
        &self,
        size: RangeSize,
        mode: QueryMode,
        ranges: Range<usize>,
        mut found: impl FnMut(usize, u64),
    ) -> Result<(), Interrupted> {
        let max_ranges = self.source.max_ranges().min(MAX_RANGES);
        let mut result = [0; MAX_RANGES / 64];
        let mut first = ranges.start;
        while first < ranges.end {
            let query = Query {
                size,
                mode,
                first,
                count: (ranges.end - first).min(max_ranges),
            };
            let result = &mut result[..query.count.div_ceil(64)];
            result.fill(0);
            let QueryResult { processed, error } = self.source.query(query, result);
            let count = processed.unwrap_or(0).min(query.count);
            for (word, &bits) in result.iter().enumerate().take(count.div_ceil(64)) {
                let valid = !0 >> (64 - (count - word * 64).min(64));
                if bits & valid != 0 {
                    found(first + word * 64, bits & valid);
                }
            }
            first += count;
            let unknown = match processed {
                Some(_) => first..first,
                None => first..first + query.count,
            };
            if processed != Some(count) || count == 0 || error.is_some() {
                return Err(Interrupted {
                    next: first,
                    unknown,
                    error: error.unwrap_or(DirtyTrackingError::NoProgress),
                });
            }
        }
        Ok(())
    }

    /// Opens the blocks that were accessed.
    fn query_blocks(&self, blocks: Range<usize>) -> Result<(), DirtyTrackingError> {
        let result = self.query(
            RangeSize::Page1G,
            QueryMode::Reset,
            blocks,
            |first, bits| ones(bits).for_each(|bit| self.open_blocks.set(first + bit)),
        );
        result.map_err(|interrupted| {
            interrupted.unknown.for_each(|b| self.open_blocks.set(b));
            interrupted.error
        })
    }

    /// Opens the ranges that were accessed. The caller has closed the blocks.
    fn query_ranges(&self, blocks: Range<usize>) -> Result<(), DirtyTrackingError> {
        let ranges = blocks.start * BLOCK_RANGES..blocks.end * BLOCK_RANGES;
        let result = self.query(
            RangeSize::Page2M,
            QueryMode::Reset,
            ranges,
            |first, bits| ones(bits).for_each(|bit| self.open_range(first + bit)),
        );
        result.map_err(|interrupted| {
            interrupted.unknown.for_each(|r| self.open_range(r));
            (interrupted.next / BLOCK_RANGES..blocks.end).for_each(|b| self.open_blocks.set(b));
            interrupted.error
        })
    }

    /// The first and the last block of the RAM can contain other memory, which
    /// nobody collects.
    fn open_range(&self, range: usize) {
        let size = (RANGE_PAGES * 4096) as u64;
        let memory = MemoryRange::new(range as u64 * size..(range as u64 + 1) * size);
        if self.ram.iter().any(|ram| ram.overlaps(&memory)) {
            self.open_ranges.set(range);
        }
    }

    /// Queries the pages of adjacent ranges. If this fails, it returns the ranges
    /// that must be queried again.
    fn query_pages(
        &self,
        mode: QueryMode,
        ranges: Range<usize>,
        block: Block,
        pages: &mut PageBitmap,
    ) -> Result<(), (Range<usize>, DirtyTrackingError)> {
        let first_page = block.index() * BLOCK_PAGES;
        let queried = ranges.start * RANGE_PAGES..ranges.end * RANGE_PAGES;
        let result = self.query(RangeSize::Page4K, mode, queried, |first, bits| {
            let first = first - first_page;
            if first.is_multiple_of(64) {
                pages.insert_word(first / 64, bits);
            } else {
                ones(bits).for_each(|bit| pages.insert(first + bit..first + bit + 1));
            }
        });
        result.map_err(|interrupted| {
            let Range { start, end } = interrupted.unknown;
            if start < end {
                pages.insert(start - first_page..end - first_page);
            }
            (
                interrupted.next / RANGE_PAGES..ranges.end,
                interrupted.error,
            )
        })
    }

    /// Removes pages that are not RAM.
    fn remove_other_memory(&self, block: Block, pages: &mut PageBitmap) {
        let mut next = 0;
        for &ram in &self.ram {
            let ram = block.pages(ram);
            if !ram.is_empty() {
                pages.remove(next..ram.start);
                next = ram.end;
            }
        }
        pages.remove(next..BLOCK_PAGES);
    }

    fn estimate(&self, blocks: &AtomicBitmap) -> Estimate {
        Estimate {
            pages: None,
            blocks: blocks.count(),
            ranges: self.open_ranges.count(),
        }
    }
}

/// Splits words with bits into groups of adjacent bits. `first` is the index of
/// the first bit.
fn runs(
    first: usize,
    words: [u64; BLOCK_WORDS],
    max_len: usize,
) -> impl Iterator<Item = Range<usize>> {
    let bits = words.into_iter().enumerate();
    let mut bits = bits
        .flat_map(|(word, bits)| ones(bits).map(move |bit| word * 64 + bit))
        .peekable();
    std::iter::from_fn(move || {
        let start = bits.next()?;
        let mut end = start + 1;
        while end - start < max_len && bits.next_if_eq(&end).is_some() {
            end += 1;
        }
        Some(first + start..first + end)
    })
}

impl<S: AccessStateSource> DirtyTracker for Hierarchy<S> {
    fn refresh(&self, detail: RefreshDetail) -> Result<Estimate, DirtyTrackingError> {
        for blocks in &self.blocks {
            self.query_blocks(blocks.clone())?;
        }
        if detail == RefreshDetail::Ranges {
            for blocks in &self.blocks {
                let mut next = blocks.start;
                while next < blocks.end {
                    // Several blocks fit into one query.
                    let start = next;
                    let max_end = blocks.end.min(start + self.groups_per_query());
                    while next < max_end && self.open_blocks.take(next) {
                        next += 1;
                    }
                    if start < next {
                        self.query_ranges(start..next)?;
                    } else {
                        next += 1;
                    }
                }
            }
        }
        Ok(self.estimate(&self.open_blocks))
    }

    fn collect(&self, block: Block, pages: &mut PageBitmap) -> Result<(), DirtyTrackingError> {
        let index = block.index();
        if self.open_blocks.take(index) {
            self.query_ranges(index..index + 1)?;
        }
        let first_word = index * BLOCK_WORDS;
        let open = std::array::from_fn(|word| self.open_ranges.take_word(first_word + word));
        let mut result = Ok(());
        // Several ranges fit into one query.
        for ranges in runs(index * BLOCK_RANGES, open, self.groups_per_query()) {
            let remaining = if result.is_ok() {
                match self.query_pages(QueryMode::Reset, ranges, block, pages) {
                    Ok(()) => continue,
                    Err((remaining, error)) => {
                        result = Err(error);
                        remaining
                    }
                }
            } else {
                ranges
            };
            remaining.for_each(|range| self.open_ranges.set(range));
        }
        self.remove_other_memory(block, pages);
        result
    }

    fn begin_final(&self) -> Result<Estimate, DirtyTrackingError> {
        for blocks in &self.blocks {
            let mode = QueryMode::Keep;
            self.query(RangeSize::Page1G, mode, blocks.clone(), |first, bits| {
                ones(bits).for_each(|bit| self.final_blocks.set(first + bit));
            })
            .map_err(|interrupted| interrupted.error)?;
            for block in blocks.clone() {
                if self.open_blocks.contains(block) {
                    self.final_blocks.set(block);
                }
            }
        }
        Ok(self.estimate(&self.final_blocks))
    }

    fn collect_final(
        &self,
        block: Block,
        pages: &mut PageBitmap,
    ) -> Result<(), DirtyTrackingError> {
        let index = block.index();
        let first_word = index * BLOCK_WORDS;
        let mut open = std::array::from_fn(|word| self.open_ranges.word(first_word + word));
        if !self.final_blocks.contains(index) && open == [0; BLOCK_WORDS] {
            return Ok(());
        }
        let first = index * BLOCK_RANGES;
        let mode = QueryMode::Keep;
        self.query(
            RangeSize::Page2M,
            mode,
            first..first + BLOCK_RANGES,
            |start, bits| {
                for range in ones(bits).map(|bit| start - first + bit) {
                    open[range / 64] |= 1 << (range % 64);
                }
            },
        )
        .map_err(|interrupted| interrupted.error)?;
        for ranges in runs(first, open, self.groups_per_query()) {
            self.query_pages(mode, ranges, block, pages)
                .map_err(|(_, error)| error)?;
        }
        self.remove_other_memory(block, pages);
        Ok(())
    }
}
