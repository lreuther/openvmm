// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Finds changed guest memory with the dirty bitmap of WHP.
//!
//! WHP only tracks memory that is mapped with a flag. So the RAM is mapped again
//! when the tracking starts and ends, while the VM runs. A query returns one bit
//! for each page, and always resets the record of the hypervisor. It has to read
//! the state of each page, so its cost depends on the size of the RAM.
//!
//! The rules that keep this correct:
//!
//! - All mappings of RAM have the flag, also overlay pages. Otherwise, each query
//!   of a range with such a page fails.
//! - A mapping is replaced with one call. Otherwise, the VPs see memory without a
//!   mapping for a moment.
//! - A mapping that is replaced loses its record. So its pages count as changed,
//!   but only after the change. Before it, somebody could read a page too early.
//! - The result of a query is the only record of a change, so it is kept until the
//!   caller receives it. If a query fails, all of its pages count as changed.

use crate::WhpPartitionInner;
use crate::memory::MappingList;
use crate::memory::SimpleMemoryMap;
use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::masks;
use memory_range::MemoryRange;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::Estimate;
use virt::dirty_tracking::FinalQuery;
use virt::dirty_tracking::RefreshDetail;
use virt_support_dirty_tracking::AtomicBitmap;
use virt_support_dirty_tracking::SingleUser;
use virt_support_dirty_tracking::Usage;

/// The RAM that somebody tracks.
#[derive(Debug)]
pub(crate) struct TrackedRam {
    ram: Vec<MemoryRange>,
    /// The changes that no caller has received yet, by page number.
    changed: AtomicBitmap,
}

/// A partition whose memory can be tracked.
trait TrackablePartition: Send + Sync {
    fn hypervisor(&self) -> &dyn SimpleMemoryMap;
    fn mappings(&self) -> &Mutex<MappingList>;
}

impl TrackablePartition for WhpPartitionInner {
    fn hypervisor(&self) -> &dyn SimpleMemoryMap {
        &self.vtl0.whp
    }

    fn mappings(&self) -> &Mutex<MappingList> {
        self.vtl0.mapper.mappings().unwrap()
    }
}

/// Tracks the changed memory of a partition.
pub(crate) struct WhpDirtyTracking {
    partition: Arc<dyn TrackablePartition>,
    user: SingleUser,
}

struct WhpDirtyTracker {
    partition: Arc<dyn TrackablePartition>,
    tracked: Arc<TrackedRam>,
    usage: Usage,
}

fn page_numbers(range: MemoryRange) -> Range<usize> {
    range.start_4k_gpn() as usize..range.end_4k_gpn() as usize
}

impl TrackedRam {
    fn new(ram: &[MemoryRange]) -> Self {
        let end = ram.last().map_or(0, |ram| ram.end_4k_gpn());
        Self {
            ram: ram.to_vec(),
            changed: AtomicBitmap::new(end as usize),
        }
    }

    pub fn is_ram(&self, range: MemoryRange) -> bool {
        self.ram.iter().any(|ram| ram.overlaps(&range))
    }

    /// Adds changed pages. They can be other memory than RAM, too.
    pub fn add_changed(&self, range: MemoryRange) {
        for ram in &self.ram {
            for (word, bits) in masks(page_numbers(ram.intersection(&range))) {
                self.changed.set_word(word, bits);
            }
        }
    }

    /// Adds the result of a query. Bit 0 is `first_page`.
    fn add_bitmap(&self, first_page: usize, bitmap: &[u64]) {
        let (first_word, shift) = (first_page / 64, first_page % 64);
        for (word, &bits) in (first_word..).zip(bitmap).filter(|&(_, &bits)| bits != 0) {
            self.changed.set_word(word, bits << shift);
            if shift != 0 && bits >> (64 - shift) != 0 {
                self.changed.set_word(word + 1, bits >> (64 - shift));
            }
        }
    }

    /// Returns the parts of the RAM in a block.
    fn parts(&self, block: Block) -> impl Iterator<Item = MemoryRange> {
        let parts = self
            .ram
            .iter()
            .map(move |ram| ram.intersection(&block.range()));
        parts.filter(|part| !part.is_empty())
    }

    fn blocks(&self) -> impl Iterator<Item = Block> {
        let mut blocks = self
            .ram
            .iter()
            .copied()
            .flat_map(Block::covering)
            .collect::<Vec<_>>();
        blocks.dedup();
        blocks.into_iter()
    }
}

impl WhpDirtyTracking {
    /// Returns `None` if WHP does not support this for the partition.
    pub fn new(partition: Arc<WhpPartitionInner>) -> Option<Self> {
        let supported = crate::is_dirty_tracking_available();
        (supported && partition.vtl0.mapper.mappings().is_some()).then(|| Self {
            user: partition.dirty_tracking_user.clone(),
            partition,
        })
    }
}

impl DirtyTracking for WhpDirtyTracking {
    fn capabilities(&self) -> DirtyTrackingCapabilities {
        DirtyTrackingCapabilities {
            processors: true,
            devices: false,
            parallel_queries: true,
            final_query: FinalQuery::AllMemory,
        }
    }

    fn start(&self, ram: &[MemoryRange]) -> Result<Box<dyn DirtyTracker>, DirtyTrackingError> {
        let usage = self.user.acquire()?;
        let tracked = Arc::new(TrackedRam::new(ram));
        // From now on, all new mappings are tracked.
        self.partition
            .mappings()
            .lock()
            .track(Some(tracked.clone()));
        // The drop ends the tracking again after a failure.
        let tracker = WhpDirtyTracker {
            partition: self.partition.clone(),
            tracked,
            usage,
        };
        tracker.map_again().map_err(|error| {
            DirtyTrackingError::hypervisor("map the memory with the tracking of changes", error)
        })?;
        Ok(Box::new(tracker))
    }

    fn vm_ends(&self) {
        self.user.vm_ends();
    }
}

impl WhpDirtyTracker {
    /// Maps all RAM again, with or without the tracking.
    fn map_again(&self) -> anyhow::Result<()> {
        let hypervisor = self.partition.hypervisor();
        for block in self.tracked.blocks() {
            self.usage.check_vm()?;
            for part in self.tracked.parts(block) {
                // The VPs need this lock to change overlay pages. So it is not held
                // for all blocks.
                self.partition
                    .mappings()
                    .lock()
                    .map_again(hypervisor, part)?;
                if let Err(error) = hypervisor.populate_range(part) {
                    // The exits of the VPs do this, too.
                    tracing::debug!(
                        error = error.as_ref() as &dyn std::error::Error,
                        "failed to populate the memory"
                    );
                }
            }
        }
        Ok(())
    }

    /// Returns the changed pages of a part of a block, and resets the record.
    /// Returns all of its pages if this fails.
    fn query(&self, part: MemoryRange) -> (Vec<u64>, Result<(), DirtyTrackingError>) {
        let mut bitmap = vec![0; part.page_count_4k().div_ceil(64) as usize];
        let result = self
            .partition
            .hypervisor()
            .query_changed_pages(part, &mut bitmap)
            .map_err(|error| DirtyTrackingError::hypervisor("query the changed pages", error));
        if result.is_err() {
            for (word, bits) in masks(0..part.page_count_4k() as usize) {
                bitmap[word] = bits;
            }
        }
        (bitmap, result)
    }

    fn estimate(&self) -> Estimate {
        Estimate {
            pages: Some(self.tracked.changed.count()),
            blocks: 0,
            ranges: 0,
        }
    }

    fn collect(
        &self,
        block: Block,
        pages: &mut PageBitmap,
        is_final: bool,
    ) -> Result<(), DirtyTrackingError> {
        let first_word = block.index() * BLOCK_PAGES / 64;
        for part in self.tracked.parts(block) {
            let mut known = false;
            for (word, _) in masks(page_numbers(part)) {
                let bits = self.tracked.changed.take_word(word);
                pages.insert_word(word - first_word, bits);
                known |= bits != 0;
            }
            // The last refresh has queried all pages.
            if !known && !is_final {
                continue;
            }
            let (bitmap, result) = self.query(part);
            let first_page = block.pages(part).start;
            for (word, bits) in bitmap.into_iter().enumerate() {
                pages.insert_bits((first_page + word * 64) as isize, bits);
            }
            result?;
        }
        Ok(())
    }
}

impl DirtyTracker for WhpDirtyTracker {
    fn refresh(&self, _detail: RefreshDetail) -> Result<Estimate, DirtyTrackingError> {
        for block in self.tracked.blocks() {
            self.usage.check_vm()?;
            for part in self.tracked.parts(block) {
                let (bitmap, result) = self.query(part);
                let first_page = part.start_4k_gpn() as usize;
                self.tracked.add_bitmap(first_page, &bitmap);
                result?;
            }
        }
        Ok(self.estimate())
    }

    fn collect(&self, block: Block, pages: &mut PageBitmap) -> Result<(), DirtyTrackingError> {
        self.collect(block, pages, false)
    }

    fn begin_final(&self) -> Result<Estimate, DirtyTrackingError> {
        Ok(self.estimate())
    }

    fn collect_final(
        &self,
        block: Block,
        pages: &mut PageBitmap,
    ) -> Result<(), DirtyTrackingError> {
        self.collect(block, pages, true)
    }
}

impl Drop for WhpDirtyTracker {
    fn drop(&mut self) {
        self.partition.mappings().lock().track(None);
        if let Err(error) = self.map_again()
            && self.usage.check_vm().is_ok()
        {
            // The VM is only slower.
            tracing::warn!(
                error = error.as_ref() as &dyn std::error::Error,
                "failed to map the memory without the tracking of changes"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MapFlags;
    use crate::memory::MemoryMapper;
    use crate::memory::WhpMemoryMapper;
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::os::windows::io::BorrowedHandle;
    use test_with_tracing::test;

    /// A hypervisor that has one entry for each page.
    #[derive(Default)]
    struct TestHypervisor {
        /// Whether the changes of a mapped page are tracked, and whether it changed.
        pages: Mutex<BTreeMap<usize, (bool, bool)>>,
        failing_page: Mutex<Option<usize>>,
    }

    impl TestHypervisor {
        fn write(&self, page: usize) {
            self.pages.lock().get_mut(&page).unwrap().1 = true;
        }

        fn check(&self, range: MemoryRange) -> anyhow::Result<()> {
            let failing = self.failing_page.lock();
            anyhow::ensure!(!failing.is_some_and(|page| page_numbers(range).contains(&page)));
            Ok(())
        }

        fn is_tracked(&self, range: MemoryRange) -> bool {
            let pages = self.pages.lock();
            pages.range(page_numbers(range)).all(|(_, page)| page.0)
        }
    }

    impl SimpleMemoryMap for TestHypervisor {
        unsafe fn map_range(
            &self,
            _process: Option<BorrowedHandle<'_>>,
            _data: *mut u8,
            size: usize,
            addr: u64,
            flags: MapFlags,
        ) -> anyhow::Result<()> {
            let range = MemoryRange::new(addr..addr + size as u64);
            self.check(range)?;
            let entries = page_numbers(range).map(|page| (page, (flags.track_changes, false)));
            self.pages.lock().extend(entries);
            Ok(())
        }

        fn unmap_range(&self, addr: u64, size: u64) -> anyhow::Result<()> {
            let range = page_numbers(MemoryRange::new(addr..addr + size));
            self.pages.lock().retain(|page, _| !range.contains(page));
            Ok(())
        }

        fn populate_range(&self, _range: MemoryRange) -> anyhow::Result<()> {
            Ok(())
        }

        fn query_changed_pages(
            &self,
            range: MemoryRange,
            bitmap: &mut [u64],
        ) -> anyhow::Result<()> {
            self.check(range)?;
            let mut pages = self.pages.lock();
            for (index, page) in page_numbers(range).enumerate() {
                let page = pages.get_mut(&page).filter(|page| page.0);
                let page = page.ok_or_else(|| anyhow::anyhow!("a page is not tracked"))?;
                bitmap[index / 64] |= u64::from(std::mem::take(&mut page.1)) << (index % 64);
            }
            Ok(())
        }
    }

    struct TestPartition {
        hypervisor: TestHypervisor,
        mapper: WhpMemoryMapper,
    }

    impl TrackablePartition for TestPartition {
        fn hypervisor(&self) -> &dyn SimpleMemoryMap {
            &self.hypervisor
        }

        fn mappings(&self) -> &Mutex<MappingList> {
            self.mapper.mappings().unwrap()
        }
    }

    impl TestPartition {
        fn map(&self, range: MemoryRange) {
            // SAFETY: the test never accesses the memory.
            let mapped = unsafe {
                self.mapper.map_range(
                    &self.hypervisor,
                    None,
                    std::ptr::null_mut(),
                    range.len() as usize,
                    range.start(),
                    true,
                    true,
                )
            };
            mapped.unwrap();
        }

        fn tracking(self: &Arc<Self>) -> WhpDirtyTracking {
            WhpDirtyTracking {
                partition: self.clone(),
                user: SingleUser::default(),
            }
        }
    }

    fn pages(pages: Range<usize>) -> MemoryRange {
        MemoryRange::from_4k_gpn_range(pages.start as u64..pages.end as u64)
    }

    /// Two ranges with a gap, whose ends are not a multiple of 64 pages.
    fn ram() -> [MemoryRange; 2] {
        [pages(0..100), pages(BLOCK_PAGES - 70..BLOCK_PAGES + 200)]
    }

    fn partition() -> Arc<TestPartition> {
        let partition = Arc::new(TestPartition {
            hypervisor: Default::default(),
            mapper: WhpMemoryMapper::new(true),
        });
        partition.map(ram()[0]);
        partition.map(ram()[1]);
        partition.map(pages(500..510));
        partition
    }

    /// Returns the changed pages of the first two blocks, and the last error.
    fn collect(tracker: &dyn DirtyTracker) -> (BTreeSet<usize>, Result<(), DirtyTrackingError>) {
        let mut changed = BTreeSet::new();
        let mut result = Ok(());
        for block in Block::covering(pages(0..2 * BLOCK_PAGES)) {
            let mut pages = PageBitmap::default();
            result = result.and(tracker.collect(block, &mut pages));
            let pages = pages.runs().flatten();
            changed.extend(pages.map(|page| block.index() * BLOCK_PAGES + page));
        }
        (changed, result)
    }

    #[test]
    fn all_pages_are_changed_after_a_failed_query() {
        let partition = partition();
        let tracker = partition.tracking().start(&ram()).unwrap();
        let written = [0, 63, 64, 99, BLOCK_PAGES - 1, BLOCK_PAGES + 199];
        written
            .iter()
            .for_each(|&page| partition.hypervisor.write(page));
        let estimate = tracker.refresh(RefreshDetail::Ranges).unwrap();
        assert_eq!(estimate.pages, Some(6));
        let (changed, result) = collect(&*tracker);
        result.unwrap();
        assert_eq!(changed, BTreeSet::from(written));

        // The refresh fails after some queries.
        written
            .iter()
            .for_each(|&page| partition.hypervisor.write(page));
        *partition.hypervisor.failing_page.lock() = Some(BLOCK_PAGES + 7);
        tracker.refresh(RefreshDetail::Ranges).unwrap_err();
        // The collect fails, too.
        let (changed, result) = collect(&*tracker);
        result.unwrap_err();
        let all = [0, 63, 64, 99, BLOCK_PAGES - 1].into_iter();
        let all = all
            .chain(BLOCK_PAGES..BLOCK_PAGES + 200)
            .collect::<BTreeSet<_>>();
        assert_eq!(changed, all);
        *partition.hypervisor.failing_page.lock() = None;

        // The final query does not depend on a refresh.
        partition.hypervisor.write(5);
        tracker.begin_final().unwrap();
        let mut last = PageBitmap::default();
        tracker
            .collect_final(Block::containing(0), &mut last)
            .unwrap();
        assert!(last.runs().eq([5..6]));
    }

    #[test]
    fn mapping_changes_keep_the_tracking() {
        let partition = partition();
        let tracker = partition.tracking().start(&ram()).unwrap();
        assert!(
            ram()
                .iter()
                .all(|&ram| partition.hypervisor.is_tracked(ram))
        );
        assert!(!partition.hypervisor.is_tracked(pages(500..510)));

        // A page that has changed gets another mapping.
        partition.hypervisor.write(10);
        let page = 10 * 4096;
        let mem = Arc::new(sparse_mmap::alloc::SharedMem::new(
            sparse_mmap::alloc::Allocation::new(4096).unwrap(),
        ));
        let mapper = &partition.mapper;
        assert!(mapper.add_overlay_page(&partition.hypervisor, page, mem, false, false));
        let changes = || {
            tracker.refresh(RefreshDetail::Ranges).unwrap();
            let (changed, result) = collect(&*tracker);
            result.unwrap();
            changed
        };
        assert_eq!(changes(), BTreeSet::from([10]));
        partition.hypervisor.write(10);
        mapper.remove_overlay_page(&partition.hypervisor, page);
        assert_eq!(changes(), BTreeSet::from([10]));

        // RAM is replaced.
        let range = ram()[0];
        mapper
            .unmap_range(&partition.hypervisor, range.start(), range.len())
            .unwrap();
        partition.map(range);
        assert_eq!(changes(), (0..100).collect());

        drop(tracker);
        assert!(!partition.hypervisor.is_tracked(pages(0..1)));
        let page = BLOCK_PAGES + 199;
        assert!(!partition.hypervisor.is_tracked(pages(page..page + 1)));
    }

    /// To map the memory again can take seconds, for which the removal of the VM would
    /// have to wait.
    #[test]
    fn memory_is_not_mapped_again_if_the_vm_ends() {
        let partition = partition();
        let tracking = partition.tracking();
        let tracker = tracking.start(&ram()).unwrap();
        tracking.vm_ends();
        assert!(matches!(
            tracker.refresh(RefreshDetail::Ranges),
            Err(DirtyTrackingError::VmEnds)
        ));
        drop(tracker);
        assert!(partition.hypervisor.is_tracked(ram()[0]));

        let partition = self::partition();
        let tracking = partition.tracking();
        tracking.vm_ends();
        assert!(tracking.start(&ram()).is_err());
        assert!(!partition.hypervisor.is_tracked(pages(0..1)));
    }

    #[test]
    fn failed_start_ends_the_tracking() {
        let partition = partition();
        let tracking = partition.tracking();
        *partition.hypervisor.failing_page.lock() = Some(BLOCK_PAGES + 7);
        assert!(tracking.start(&ram()).is_err());
        *partition.hypervisor.failing_page.lock() = None;
        assert!(!partition.hypervisor.is_tracked(pages(0..1)));
        partition.map(pages(600..610));
        assert!(!partition.hypervisor.is_tracked(pages(600..610)));
        tracking.start(&ram()).unwrap();
    }
}
