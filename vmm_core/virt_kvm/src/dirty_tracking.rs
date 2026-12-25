// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Finds changed guest memory with the logs of KVM.
//!
//! KVM has a log for each memory slot. A query of the log copies it, and does not
//! reset it. A separate call resets the log for a set of pages. So the copy says
//! where to look, and only the pages that a caller receives are reset.
//!
//! The rules that keep this correct:
//!
//! - A reset contains exactly the pages that the caller receives. KVM can have
//!   logged more of them since the last copy.
//! - The caller reads a page only after its reset. Otherwise, a write between both
//!   is lost.
//! - A page stays in the copy if its reset fails. KVM still has it in this case.
//! - The processors have buffers for the log, which are complete only after the
//!   processors have stopped. So the last copy is made after that.
//! - A new slot has a log, too. The pages of a slot that is removed or moved count
//!   as changed.

use crate::KvmPartitionInner;
use crate::memory::KvmMemoryRange;
use crate::memory::KvmMemoryRangeState;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::masks;
use memory_range::MemoryRange;
use memory_range::overlapping_ranges;
use memory_range::subtract_ranges;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::Estimate;
use virt::dirty_tracking::FinalQuery;
use virt::dirty_tracking::RefreshDetail;

/// Tracks the changed memory of a partition.
pub(crate) struct KvmDirtyTracking {
    partition: Arc<KvmPartitionInner>,
}

struct KvmDirtyTracker {
    partition: Arc<KvmPartitionInner>,
}

/// The RAM that somebody tracks.
#[derive(Debug)]
pub(crate) struct TrackedRam {
    ram: Vec<MemoryRange>,
    /// Changed memory that no log contains.
    changed: Vec<MemoryRange>,
}

/// A copy of the log of a slot.
#[derive(Debug)]
pub(crate) struct DirtyLog {
    /// The number of pages in the slot.
    pages: usize,
    /// One bit for each page, relative to the slot.
    words: Vec<u64>,
}

impl TrackedRam {
    pub fn is_ram(&self, range: MemoryRange) -> bool {
        self.ram.iter().any(|ram| ram.overlaps(&range))
    }

    /// Adds changed pages. They can be other memory than RAM, too.
    pub fn add_changed(&mut self, range: MemoryRange) {
        let ram = self.ram.iter().copied();
        self.changed.extend(overlapping_ranges([range], ram));
    }

    /// Removes the changed pages in a range, because a log or the caller has them.
    pub fn remove_changed(&mut self, removed: MemoryRange) {
        let changed = std::mem::take(&mut self.changed).into_iter();
        let rest = changed.flat_map(|range| subtract_ranges([range], [removed]));
        self.changed = rest.collect();
    }
}

impl DirtyLog {
    /// Returns the log of a new slot. All of its pages are changed.
    pub fn new(range: MemoryRange) -> Self {
        let pages = range.page_count_4k() as usize;
        let mut words = vec![0; pages.div_ceil(64)];
        for (word, bits) in masks(0..pages) {
            words[word] = bits;
        }
        Self { pages, words }
    }

    fn count(&self) -> u64 {
        let words = self.words.iter();
        words.map(|word| u64::from(word.count_ones())).sum()
    }

    /// Returns the bits of all words that contain one of `pages`. They only
    /// contain these pages.
    fn select(&self, pages: Range<usize>) -> Vec<u64> {
        masks(pages)
            .map(|(word, mask)| self.words[word] & mask)
            .collect()
    }
}

impl KvmMemoryRange {
    /// Changes whether KVM logs the changes of this slot.
    fn set_log(
        &mut self,
        kvm: &kvm::Partition,
        slot: usize,
        enable: bool,
    ) -> Result<(), kvm::Error> {
        let options = kvm::SlotOptions {
            readonly: self.readonly,
            log_dirty_pages: enable,
        };
        // SAFETY: the slot already refers to this memory. Only the option changes.
        unsafe {
            kvm.set_user_memory_region(
                slot as u32,
                self.host_addr,
                self.range.len() as usize,
                self.range.start(),
                options,
            )?;
        }
        self.log = enable.then(|| DirtyLog::new(self.range));
        Ok(())
    }

    /// Adds the changed pages of a block to `pages`. Also resets them if `reset` is
    /// set.
    fn collect(
        &mut self,
        kvm: &kvm::Partition,
        slot: usize,
        block: Block,
        pages: &mut PageBitmap,
        reset: bool,
    ) -> Result<(), kvm::Error> {
        let Some(log) = &mut self.log else {
            return Ok(());
        };
        let in_slot = |gpa: u64| ((gpa - self.range.start()) / 4096) as usize;
        let part = self.range.intersection(&block.range());
        if part.is_empty() {
            return Ok(());
        }
        let selected = in_slot(part.start())..in_slot(part.end());
        let first_word = selected.start / 64;
        let bits = log.select(selected);
        // The block does not have to start at a multiple of 64 pages of the slot.
        let first_page = self.range.start_4k_gpn() as isize - block.range().start_4k_gpn() as isize;
        let Some(first) = bits.iter().position(|&bits| bits != 0) else {
            return Ok(());
        };
        if reset {
            let last = bits.iter().rposition(|&bits| bits != 0).unwrap();
            let page = (first_word + first) * 64;
            // Only the last part of the slot can have another number of pages.
            let count = ((last + 1 - first) * 64).min(log.pages - page);
            kvm.clear_dirty_log(slot as u32, page as u64, count as u32, &bits[first..=last])?;
        }
        for (word, bits) in (first_word..).zip(bits) {
            if reset {
                log.words[word] &= !bits;
            }
            pages.insert_bits(first_page + word as isize * 64, bits);
        }
        Ok(())
    }
}

impl KvmMemoryRangeState {
    fn stop_logs(&mut self, kvm: &kvm::Partition) {
        for (slot, range) in self.ranges.iter_mut().enumerate() {
            let Some(range) = range.as_mut().filter(|range| range.log.is_some()) else {
                continue;
            };
            if let Err(error) = range.set_log(kvm, slot, false) {
                // The VM is only slower.
                tracing::warn!(
                    slot,
                    error = &error as &dyn std::error::Error,
                    "failed to disable the log of changed pages"
                );
            }
        }
        self.tracked = None;
    }

    /// Copies all logs from KVM.
    fn copy_logs(&mut self, kvm: &kvm::Partition) -> Result<Estimate, kvm::Error> {
        let changed = self.tracked.iter().flat_map(|tracked| &tracked.changed);
        let mut count = changed.map(MemoryRange::page_count_4k).sum();
        for (slot, range) in self.ranges.iter_mut().enumerate() {
            let Some(log) = range.as_mut().and_then(|range| range.log.as_mut()) else {
                continue;
            };
            // SAFETY: the copy has a bit for each page of the slot. KVM still has all
            // pages that are only in the old copy.
            unsafe { kvm.get_dirty_log(slot as u32, &mut log.words)? };
            count += log.count();
        }
        Ok(Estimate {
            pages: Some(count),
            blocks: 0,
            ranges: 0,
        })
    }

    fn collect(
        &mut self,
        kvm: &kvm::Partition,
        block: Block,
        pages: &mut PageBitmap,
        reset: bool,
    ) -> Result<(), kvm::Error> {
        if let Some(tracked) = &mut self.tracked {
            for &range in &tracked.changed {
                pages.insert(block.pages(range));
            }
            tracked.remove_changed(block.range());
        }
        for (slot, range) in self.ranges.iter_mut().enumerate() {
            if let Some(range) = range {
                range.collect(kvm, slot, block, pages, reset)?;
            }
        }
        Ok(())
    }
}

impl KvmDirtyTracking {
    /// Returns `None` if KVM does not support this for the partition.
    pub fn new(partition: Arc<KvmPartitionInner>) -> Option<Self> {
        partition.supports_dirty_log.then_some(Self { partition })
    }
}

impl DirtyTracking for KvmDirtyTracking {
    fn capabilities(&self) -> DirtyTrackingCapabilities {
        DirtyTrackingCapabilities {
            processors: true,
            devices: false,
            // KVM has a lock for the slots.
            parallel_queries: false,
            final_query: FinalQuery::Ranges,
        }
    }

    fn start(&self, ram: &[MemoryRange]) -> Result<Box<dyn DirtyTracker>, DirtyTrackingError> {
        let kvm = &self.partition.kvm;
        let mut state = self.partition.memory.lock();
        if state.tracked.is_some() {
            return Err(DirtyTrackingError::InUse);
        }
        let tracked = TrackedRam {
            ram: ram.to_vec(),
            changed: Vec::new(),
        };
        let mut slots = state.ranges.iter_mut().enumerate();
        let started = slots.try_for_each(|(slot, range)| match range {
            Some(range) if tracked.is_ram(range.range) => range.set_log(kvm, slot, true),
            _ => Ok(()),
        });
        if let Err(error) = started {
            state.stop_logs(kvm);
            return Err(DirtyTrackingError::hypervisor(
                "enable the log of changed pages",
                error,
            ));
        }
        state.tracked = Some(tracked);
        Ok(Box::new(KvmDirtyTracker {
            partition: self.partition.clone(),
        }))
    }

    fn vm_ends(&self) {
        self.partition.vm_ends.store(true, Ordering::Relaxed);
    }
}

impl DirtyTracker for KvmDirtyTracker {
    fn refresh(&self, _detail: RefreshDetail) -> Result<Estimate, DirtyTrackingError> {
        let mut state = self.partition.memory.lock();
        state
            .copy_logs(&self.partition.kvm)
            .map_err(|error| DirtyTrackingError::hypervisor("copy the log of changed pages", error))
    }

    fn collect(&self, block: Block, pages: &mut PageBitmap) -> Result<(), DirtyTrackingError> {
        let mut state = self.partition.memory.lock();
        state
            .collect(&self.partition.kvm, block, pages, true)
            .map_err(|error| {
                DirtyTrackingError::hypervisor("reset the log of changed pages", error)
            })
    }

    fn begin_final(&self) -> Result<Estimate, DirtyTrackingError> {
        self.refresh(RefreshDetail::Ranges)
    }

    fn collect_final(
        &self,
        block: Block,
        pages: &mut PageBitmap,
    ) -> Result<(), DirtyTrackingError> {
        let mut state = self.partition.memory.lock();
        state
            .collect(&self.partition.kvm, block, pages, false)
            .expect("only a reset can fail");
        Ok(())
    }
}

impl Drop for KvmDirtyTracker {
    fn drop(&mut self) {
        // KVM would map large pages again, which takes time.
        if self.partition.vm_ends.load(Ordering::Relaxed) {
            return;
        }
        let mut state = self.partition.memory.lock();
        state.stop_logs(&self.partition.kvm);
    }
}

#[cfg(all(test, guest_arch = "x86_64"))]
mod tests {
    use crate::Kvm;
    use crate::KvmPartition;
    use guestmem::GuestMemory;
    use guestmem::page_bitmap::BLOCK_PAGES;
    use guestmem::page_bitmap::Block;
    use guestmem::page_bitmap::PageBitmap;
    use hvdef::Vtl;
    use memory_range::MemoryRange;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use std::ops::Range;
    use virt::Hypervisor;
    use virt::PartitionMemoryMapper;
    use virt::ProtoPartition;
    use virt::dirty_tracking::DirtyTracker;
    use virt::dirty_tracking::RefreshDetail;
    use vm_topology::memory::MemoryLayout;
    use vm_topology::processor::TopologyBuilder;
    use vmcore::vmtime::VmTime;
    use vmcore::vmtime::VmTimeKeeper;

    async fn new_partition(driver: &DefaultDriver, layout: &MemoryLayout) -> KvmPartition {
        let keeper = VmTimeKeeper::new(driver, VmTime::from_100ns(0));
        let time = keeper.builder().build(driver).await.unwrap();
        let topology = TopologyBuilder::new_x86().build(1).unwrap();
        let mut kvm = Kvm::new().unwrap();
        let partition = kvm.new_partition(virt::ProtoPartitionConfig {
            processor_topology: &topology,
            hv_config: None,
            vmtime: &time,
            isolation: virt::ProtoPartitionIsolation::None,
            nested_virt: false,
        });
        let partition = partition.unwrap().build(virt::PartitionConfig {
            mem_layout: layout,
            guest_memory: &GuestMemory::empty(),
            cpuid: &[],
            vtl0_alias_map: None,
            fault_resolver: None,
        });
        partition.unwrap().0
    }

    /// Returns the changed pages of the first two blocks.
    fn collect(tracker: &dyn DirtyTracker) -> Vec<Range<usize>> {
        let mut all = Vec::<Range<usize>>::new();
        for block in Block::covering(MemoryRange::new(0..2 << 30)) {
            let mut pages = PageBitmap::default();
            tracker.collect(block, &mut pages).unwrap();
            let first = block.index() * BLOCK_PAGES;
            all.extend(pages.runs().map(|run| first + run.start..first + run.end));
        }
        all
    }

    /// The slots change while the memory is tracked. The start of one of them is not
    /// a multiple of 64 pages, and it has pages in two blocks.
    #[async_test]
    #[ignore = "requires access to /dev/kvm"]
    async fn pages_of_new_slots_are_changed(driver: DefaultDriver) {
        const PAGES: usize = 1000;
        let layout = MemoryLayout::new(2 << 30, &[], &[], &[], None).unwrap();
        let partition = new_partition(&driver, &layout).await;
        let mapper = partition.memory_mapper(Vtl::Vtl0);
        let memory = GuestMemory::allocate(2 * PAGES * 4096);
        let data = memory.inner_buf().unwrap();
        let map = |part: usize, page: usize| {
            let data = &data[part * PAGES * 4096..][..PAGES * 4096];
            // SAFETY: the memory exists until the end of the test, and no VP runs.
            unsafe {
                mapper
                    .map_range(
                        data.as_ptr().cast_mut().cast(),
                        PAGES * 4096,
                        page as u64 * 4096,
                        true,
                        true,
                    )
                    .unwrap();
            }
        };
        let unmap = |page: usize| {
            mapper
                .unmap_range(page as u64 * 4096, PAGES as u64 * 4096)
                .unwrap()
        };
        let slot = |page: usize| page..page + PAGES;
        let (first, second) = (100, BLOCK_PAGES - 35);
        map(0, first);
        map(1, second);

        let tracking = partition.dirty_tracking().unwrap();
        let ram = layout.ram().iter().map(|ram| ram.range);
        let ram = ram.collect::<Vec<_>>();
        for _ in 0..2 {
            let tracker = tracking.start(&ram).unwrap();
            let changed = || {
                let estimate = tracker.refresh(RefreshDetail::Blocks).unwrap();
                let pages = collect(&*tracker);
                let count = pages.iter().map(|pages| pages.len() as u64).sum();
                assert_eq!(estimate.pages, Some(count));
                pages
            };
            let two_parts = [second..BLOCK_PAGES, BLOCK_PAGES..second + PAGES];
            let [end, start] = two_parts;
            assert_eq!(changed(), [slot(first), end.clone(), start.clone()]);
            assert!(changed().is_empty());

            // Nothing changes.
            map(0, first);
            assert!(changed().is_empty());

            // KVM has no log for the pages without a slot.
            unmap(first);
            assert_eq!(changed(), [slot(first)]);
            map(0, first);
            assert_eq!(changed(), [slot(first)]);
            unmap(first);
            map(0, first);
            assert_eq!(changed(), [slot(first)]);

            // The slot moves. A query between both reports only the old pages.
            map(1, 5000);
            assert_eq!(changed(), [slot(5000), end.clone(), start.clone()]);
            map(1, second);
            tracker.begin_final().unwrap();
            for _ in 0..2 {
                let mut pages = PageBitmap::default();
                tracker
                    .collect_final(Block::containing(0), &mut pages)
                    .unwrap();
                assert!(pages.contains(second));
                assert!(!pages.contains(first));
            }
        }
    }
}
