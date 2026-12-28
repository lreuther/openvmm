// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Finds all changes of the RAM while a VM runs.
//!
//! The hypervisor knows the writes of the guest, and the write log the ones of
//! this process. A live migration needs both, so this combines them:
//!
//! - The tracking starts with all RAM as changed. The caller only starts to read
//!   the RAM when each writer is tracked.
//! - Whoever collects a page has to send its content afterwards. If the caller
//!   drops a page instead, it counts as changed again.
//! - After the last writer has stopped, a final query finds the rest.
//!
//! Without the hypervisor, the only possible pass is the final one, which
//! contains the complete RAM.

use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::RANGE_PAGES;
use guestmem::write_log::UntrackedAccess;
use guestmem::write_log::WriteLog;
use guestmem::write_log::WriteLogSession;
use memory_range::MemoryRange;
use memory_range::subtract_ranges;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::atomic::fence;
use thiserror::Error;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::Estimate;
use virt::dirty_tracking::RefreshDetail;
use vmcore::migration::PendingIoAfterStop;

/// The largest number of ranges in a group.
const MAX_GROUP_RANGES: usize = 512;

const PAGE_SIZE: u64 = guestmem::PAGE_SIZE as u64;

/// Tracks the changes of the RAM of a VM on request. This has no cost until then.
#[derive(Clone)]
pub struct ChangeTracking {
    ram: Arc<[MemoryRange]>,
    write_log: Arc<WriteLog>,
    hypervisor: Option<Arc<dyn DirtyTracking>>,
}

/// Why the changes are not known.
#[derive(Debug, Error)]
pub enum ChangeTrackingError {
    /// Somebody writes the memory, and nobody sees this.
    #[error("nobody sees the changes of the guest memory by: {}", .0.join(", "))]
    Untracked(Vec<String>),
    /// Somebody else already uses the write log.
    #[error("another user tracks the changes of the guest memory")]
    InUse,
    /// The host has no support for this.
    #[error("the hypervisor cannot track the changes of the guest memory")]
    NotSupported,
    /// The hypervisor returned an error.
    #[error(transparent)]
    Hypervisor(#[from] DirtyTrackingError),
    /// The VM has not stopped completely.
    #[error("{0} I/O requests can still change the guest memory")]
    ActiveIo(usize),
    /// Somebody still has to send pages, or to drop them.
    #[error("the previous pass has not ended")]
    ActivePass,
    /// No other pass is possible any more.
    #[error("the final pass has already started")]
    FinalPass,
}

/// What the next pass has to do.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct PassEstimate {
    /// The changes by the VM.
    pub hypervisor: Estimate,
    /// The pages that changed for another reason, or that were never sent.
    pub marked_pages: u64,
    /// The pages that are locked for writing, which only the final pass returns. A page
    /// with several locks counts several times.
    pub held_pages: u64,
}

/// Tracks all changes of the RAM. Dropping this ends the tracking, which blocks.
/// The VM can run.
///
/// All functions block. Different threads can process different blocks.
pub struct ChangeTracker {
    ram: Arc<[MemoryRange]>,
    // The order of these fields matters: the hypervisor ends first.
    hypervisor: Option<Box<dyn DirtyTracker>>,
    write_log: WriteLogSession,
    untracked: UntrackedAccess,
    /// The number of [`CollectedPages`] that exist.
    collected: AtomicUsize,
    /// The final pass has started.
    is_final: AtomicBool,
}

impl ChangeTracking {
    pub(crate) fn new(
        ram: Vec<MemoryRange>,
        write_log: Arc<WriteLog>,
        hypervisor: Option<Arc<dyn DirtyTracking>>,
    ) -> Self {
        Self {
            ram: ram.into(),
            write_log,
            hypervisor,
        }
    }

    /// Describes how the hypervisor finds the changes by the VM. Without this,
    /// [`Self::start`] is not possible.
    pub fn hypervisor(&self) -> Option<DirtyTrackingCapabilities> {
        let hypervisor = self.hypervisor.as_ref();
        hypervisor.map(|hypervisor| hypervisor.capabilities())
    }

    /// Starts to track all changes. After a failure, everything is as before.
    ///
    /// This blocks, and can take long. The VM can run.
    pub fn start(&self) -> Result<ChangeTracker, ChangeTrackingError> {
        let hypervisor = self.hypervisor.as_deref();
        self.start_with(Some(hypervisor.ok_or(ChangeTrackingError::NotSupported)?))
    }

    /// As [`Self::start`], but without the changes by the VM. The VM must have
    /// stopped before the final pass, which then contains the complete RAM. No
    /// other pass is possible.
    pub fn start_without_vm(&self) -> Result<ChangeTracker, ChangeTrackingError> {
        self.start_with(None)
    }

    /// The VM will be removed. The tracking then ends faster. This does not block.
    pub fn vm_ends(&self) {
        if let Some(hypervisor) = &self.hypervisor {
            hypervisor.vm_ends();
        }
    }

    fn start_with(
        &self,
        hypervisor: Option<&dyn DirtyTracking>,
    ) -> Result<ChangeTracker, ChangeTrackingError> {
        let untracked = self.write_log.untracked();
        check_untracked(untracked)?;
        // All changes are known when both have started. The RAM is marked after
        // that, and only then read.
        let write_log = self.write_log.start().ok_or(ChangeTrackingError::InUse)?;
        let hypervisor = hypervisor.map(|tracking| tracking.start(&self.ram));
        let hypervisor = hypervisor.transpose()?;
        for &range in &*self.ram {
            write_log.mark_range(range);
        }
        Ok(ChangeTracker {
            ram: self.ram.clone(),
            hypervisor,
            write_log,
            untracked: untracked.clone(),
            collected: AtomicUsize::new(0),
            is_final: AtomicBool::new(false),
        })
    }
}

fn check_untracked(untracked: &UntrackedAccess) -> Result<(), ChangeTrackingError> {
    let users = untracked.users();
    if users.is_empty() {
        return Ok(());
    }
    Err(ChangeTrackingError::Untracked(users))
}

impl ChangeTracker {
    /// Finds out what the next pass has to do. The passes find changes that this
    /// has not seen, too, but not all of them.
    pub fn refresh(&self, detail: RefreshDetail) -> Result<PassEstimate, ChangeTrackingError> {
        let hypervisor = self.hypervisor.as_ref();
        let hypervisor = hypervisor.map(|tracker| tracker.refresh(detail));
        Ok(self.estimate(hypervisor.transpose()?))
    }

    fn estimate(&self, hypervisor: Option<Estimate>) -> PassEstimate {
        PassEstimate {
            hypervisor: hypervisor.unwrap_or_default(),
            marked_pages: self.write_log.count(),
            held_pages: self.write_log.held_pages(),
        }
    }

    /// Returns the changed pages of a block, which are not changed any more. The
    /// caller has to send their content. Only one thread may process a block.
    pub fn collect(&self, block: Block) -> Result<CollectedPages<'_>, ChangeTrackingError> {
        if self.hypervisor.is_none() {
            return Err(ChangeTrackingError::NotSupported);
        }
        if self.is_final.load(Ordering::Relaxed) {
            return Err(ChangeTrackingError::FinalPass);
        }
        self.collect_with(block, |pages| {
            self.write_log.take(block, pages);
            let hypervisor = self.hypervisor.as_ref();
            hypervisor.map_or(Ok(()), |tracker| tracker.collect(block, pages))
        })
    }

    /// Prepares the final pass. Nobody writes the RAM any more: all VPs and devices
    /// have stopped, and all other passes have ended.
    ///
    /// The only exception is the I/O that `pending_io` allows. It can change its buffers
    /// during and after the pass, and the destination repeats it.
    pub fn begin_final(
        &self,
        pending_io: PendingIoAfterStop,
    ) -> Result<PassEstimate, ChangeTrackingError> {
        if self.collected.load(Ordering::Acquire) != 0 {
            return Err(ChangeTrackingError::ActivePass);
        }
        let mut active_io = self.write_log.active_io();
        if pending_io == PendingIoAfterStop::None {
            active_io += self.write_log.repeatable_io();
        }
        if active_io != 0 {
            return Err(ChangeTrackingError::ActiveIo(active_io));
        }
        check_untracked(&self.untracked)?;
        if self.is_final.swap(true, Ordering::Relaxed) {
            return Err(ChangeTrackingError::FinalPass);
        }
        let hypervisor = self.hypervisor.as_ref();
        let hypervisor = hypervisor.map(|tracker| tracker.begin_final());
        Ok(self.estimate(hypervisor.transpose()?))
    }

    /// As [`Self::collect`], for the final pass. This also returns all pages that
    /// are still locked for writing, because nobody sees whether they changed.
    pub fn collect_final(&self, block: Block) -> Result<CollectedPages<'_>, ChangeTrackingError> {
        assert!(self.is_final.load(Ordering::Relaxed), "not the final pass");
        self.collect_with(block, |pages| {
            self.write_log.take_final(block, pages);
            let hypervisor = self.hypervisor.as_ref();
            hypervisor.map_or(Ok(()), |tracker| tracker.collect_final(block, pages))
        })
    }

    /// Returns the RAM that a new VM accesses when it gets the state of this one, in
    /// ascending order. The VM must have stopped.
    ///
    /// This is the memory that is locked for a long time, because the same devices lock
    /// it again. `others` are the numbers of more pages, which can be anything.
    pub fn restore_pages(&self, others: impl IntoIterator<Item = u64>) -> Vec<MemoryRange> {
        let others = others.into_iter().filter_map(|page| {
            let start = page.checked_mul(PAGE_SIZE)?;
            let is_ram = self.ram.iter().any(|ram| ram.contains_addr(start));
            is_ram.then(|| MemoryRange::new(start..start + PAGE_SIZE))
        });
        let mut ranges = self.write_log.held_ranges();
        ranges.extend(others);
        ranges.sort_by_key(MemoryRange::start);
        let mut merged = Vec::<MemoryRange>::new();
        for range in ranges {
            match merged.last_mut() {
                Some(last) if range.start() <= last.end() => {
                    *last = MemoryRange::new(last.start()..last.end().max(range.end()));
                }
                _ => merged.push(range),
            }
        }
        memory_range::overlapping_ranges(merged, self.ram.iter().copied()).collect()
    }

    /// Returns some of the memory that this process has changed since the final
    /// pass, at most `max` ranges. A VM that has stopped completely changes nothing.
    pub fn late_changes(&self, max: usize) -> Vec<MemoryRange> {
        let blocks = self.ram.iter().copied().flat_map(Block::covering);
        let changes = blocks.flat_map(|block| {
            let pages = self.collect_with(block, |pages| {
                self.write_log.take(block, pages);
                Ok(())
            });
            pages
                .expect("this cannot fail")
                .next_group()
                .into_iter()
                .flatten()
        });
        let mut changes = changes.take(max).collect::<Vec<_>>();
        // Two ranges of RAM can be in the same block.
        changes.dedup();
        changes
    }

    /// `collect` adds the pages whose record is reset, also if it fails.
    fn collect_with(
        &self,
        block: Block,
        collect: impl FnOnce(&mut PageBitmap) -> Result<(), DirtyTrackingError>,
    ) -> Result<CollectedPages<'_>, ChangeTrackingError> {
        self.collected.fetch_add(1, Ordering::Relaxed);
        // After a failure, the drop marks the pages again.
        let mut collected = CollectedPages {
            tracker: self,
            block,
            pages: PageBitmap::default(),
            next: 0,
        };
        let result = collect(&mut collected.pages);
        // The records of all writes before this point are reset. The caller must
        // not read an older content.
        fence(Ordering::SeqCst);
        for other in subtract_ranges([block.range()], self.ram.iter().copied()) {
            collected.pages.remove(block.pages(other));
        }
        result?;
        Ok(collected)
    }
}

impl Debug for ChangeTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangeTracker")
            .field("ram", &self.ram)
            .field("vm", &self.hypervisor.is_some())
            .field("is_final", &self.is_final)
            .finish_non_exhaustive()
    }
}

/// The pages of a block that somebody has to send. Dropping this marks the rest as
/// changed again.
#[must_use]
#[derive(Debug)]
pub struct CollectedPages<'a> {
    tracker: &'a ChangeTracker,
    block: Block,
    pages: PageBitmap,
    /// No page before this one is left.
    next: usize,
}

impl CollectedPages<'_> {
    /// Returns the number of pages.
    pub fn count(&self) -> usize {
        self.pages.count()
    }

    /// Returns the next pages for one message: at most 2 MiB, in at most
    /// 512 ranges. An aligned range of 2 MiB that changed
    /// completely is a group of its own, so that the destination can write it as a
    /// large page.
    ///
    /// The pages stay a part of this object until [`Self::accepted`].
    pub fn next_group(&self) -> Option<Vec<MemoryRange>> {
        let mut runs = Vec::<Range<usize>>::new();
        let mut count = 0;
        let mut next = self.next;
        while count < RANGE_PAGES && runs.len() < MAX_GROUP_RANGES {
            // This contains the next large page, if there is one.
            let Some(mut run) = self.pages.next_run(next, 2 * RANGE_PAGES) else {
                break;
            };
            let large = run.start.next_multiple_of(RANGE_PAGES);
            if large + RANGE_PAGES <= run.end {
                if run.start == large {
                    if runs.is_empty() {
                        runs.push(large..large + RANGE_PAGES);
                    }
                    break;
                }
                run.end = large;
            }
            run.end = run.end.min(run.start + RANGE_PAGES - count);
            count += run.len();
            next = run.end;
            runs.push(run);
        }
        let start = self.block.range().start();
        let ranges = runs.into_iter().map(|run| {
            let gpa = |page| start + page as u64 * PAGE_SIZE;
            MemoryRange::new(gpa(run.start)..gpa(run.end))
        });
        Some(ranges.collect::<Vec<_>>()).filter(|ranges| !ranges.is_empty())
    }

    /// Removes the pages of the next group, because their content will certainly
    /// arrive, or the attempt will end.
    pub fn accepted(&mut self, group: &[MemoryRange]) {
        for &range in group {
            let pages = self.block.pages(range);
            self.next = pages.end;
            self.pages.remove(pages);
        }
    }
}

impl Drop for CollectedPages<'_> {
    fn drop(&mut self) {
        self.tracker.write_log.mark_pages(self.block, &self.pages);
        self.tracker.collected.fetch_sub(1, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GuestMemoryBuilder;
    use crate::GuestMemoryManager;
    use crate::RamBackingRequest;
    use guestmem::AccessType;
    use guestmem::GuestMemory;
    use guestmem::page_bitmap::BLOCK_PAGES;
    use guestmem::ranges::PagedRange;
    use pal_async::async_test;
    use std::collections::BTreeSet;
    use test_with_tracing::test;
    use virt_support_dirty_tracking::testing::Failure;
    use virt_support_dirty_tracking::testing::SimulatedMemory;

    /// The second range has pages in two blocks.
    const RAM: [Range<usize>; 2] = [0..2000, BLOCK_PAGES - 700..BLOCK_PAGES + 700];

    fn pages(ranges: &[Range<usize>]) -> BTreeSet<usize> {
        ranges.iter().cloned().flatten().collect()
    }

    /// The hypervisor is simulated, and the memory of this process is real.
    struct Test {
        hypervisor: Arc<SimulatedMemory>,
        tracking: ChangeTracking,
        memory: GuestMemory,
        manager: GuestMemoryManager,
    }

    impl Test {
        async fn new() -> Self {
            let ram =
                RAM.map(|ram| MemoryRange::from_4k_gpn_range(ram.start as u64..ram.end as u64));
            let backing = RamBackingRequest::new(ram.to_vec());
            let builder = GuestMemoryBuilder::new().add_backing(backing);
            let manager = builder.build(ram[1].end()).await.unwrap();
            let hypervisor = SimulatedMemory::new(2 * BLOCK_PAGES, 1, 512);
            let tracking = Arc::new(hypervisor.tracking());
            Self {
                tracking: manager.change_tracking(ram.to_vec(), Some(tracking)),
                memory: manager.client().guest_memory().await.unwrap(),
                hypervisor,
                manager,
            }
        }

        /// The guest writes a page.
        fn guest(&self, page: usize) {
            self.hypervisor.write(0, page);
        }

        /// This process writes a page.
        fn process(&self, page: usize) {
            let gpa = page as u64 * PAGE_SIZE;
            self.memory.write_plain(gpa, &1_u8).unwrap();
        }
    }

    struct AnyRange;

    // SAFETY: this does not keep any range.
    unsafe impl<'a> guestmem::LockedRange<'a> for AnyRange {
        fn push_sub_range(&mut self, _sub_range: &'a [std::sync::atomic::AtomicU8]) {}
    }

    type Collect =
        for<'a> fn(&'a ChangeTracker, Block) -> Result<CollectedPages<'a>, ChangeTrackingError>;

    /// Processes all blocks, and accepts at most `max` groups of each one. Returns
    /// the pages of these groups.
    fn send(tracker: &ChangeTracker, collect: Collect, max: usize) -> BTreeSet<usize> {
        let mut sent = BTreeSet::new();
        for index in 0..2 {
            let block = Block::containing((index * BLOCK_PAGES) as u64 * PAGE_SIZE);
            let mut collected = collect(tracker, block).unwrap();
            for _ in 0..max {
                let Some(group) = collected.next_group() else {
                    break;
                };
                // Nothing changes until the group is accepted.
                assert_eq!(collected.next_group().as_ref(), Some(&group));
                assert!(group.len() <= MAX_GROUP_RANGES);
                let ranges = group.iter();
                let numbers = ranges.flat_map(|range| range.start_4k_gpn()..range.end_4k_gpn());
                let numbers = numbers.map(|page| page as usize).collect::<Vec<_>>();
                assert!(numbers.len() <= RANGE_PAGES);
                let before = sent.len();
                sent.extend(&numbers);
                assert_eq!(sent.len(), before + numbers.len(), "no page is sent twice");
                collected.accepted(&group);
            }
        }
        sent
    }

    fn pass(tracker: &ChangeTracker) -> BTreeSet<usize> {
        tracker.refresh(RefreshDetail::Ranges).unwrap();
        send(tracker, ChangeTracker::collect, usize::MAX)
    }

    fn final_pass(tracker: &ChangeTracker) -> BTreeSet<usize> {
        tracker.begin_final(PendingIoAfterStop::None).unwrap();
        send(tracker, ChangeTracker::collect_final, usize::MAX)
    }

    #[async_test]
    async fn changes_of_all_writers_are_found() {
        let test = Test::new().await;
        let tracker = test.tracking.start().unwrap();
        let ram = pages(&RAM);
        let estimate = tracker.refresh(RefreshDetail::Ranges).unwrap();
        assert_eq!(estimate.marked_pages, ram.len() as u64);
        assert_eq!(pass(&tracker), ram);
        assert_eq!(pass(&tracker), BTreeSet::new());

        let written = [5, 1999, BLOCK_PAGES - 700, BLOCK_PAGES + 699];
        test.guest(written[0]);
        test.process(written[1]);
        test.guest(written[2]);
        test.process(written[3]);
        // Both write this page.
        test.guest(written[3]);
        // This is not RAM.
        test.guest(2000);
        assert_eq!(pass(&tracker), BTreeSet::from(written));

        test.guest(7);
        test.process(8);
        let sent = final_pass(&tracker);
        assert_eq!(sent, BTreeSet::from([7, 8]));
        assert!(tracker.late_changes(4).is_empty());
        test.process(BLOCK_PAGES + 1);
        let late = MemoryRange::from_4k_gpn_range(262_145..262_146);
        assert_eq!(tracker.late_changes(4), [late]);
        assert!(matches!(
            tracker.collect(Block::containing(0)),
            Err(ChangeTrackingError::FinalPass)
        ));
        assert!(matches!(
            tracker.begin_final(PendingIoAfterStop::None),
            Err(ChangeTrackingError::FinalPass)
        ));
    }

    /// The next pass, or the final one, contains the pages that are not sent.
    #[async_test]
    async fn rest_of_a_pass_is_not_lost() {
        let test = Test::new().await;
        let ram = pages(&RAM);
        for is_final in [false, true] {
            let tracker = test.tracking.start().unwrap();
            let mut sent = send(&tracker, ChangeTracker::collect, 1);
            assert_eq!(sent, pages(&[0..512, BLOCK_PAGES..BLOCK_PAGES + 512]));
            // This page is sent, but changes again.
            test.guest(3);
            assert!(sent.remove(&3));
            let rest = if is_final { final_pass } else { pass }(&tracker);
            assert!(rest.is_disjoint(&sent));
            sent.extend(rest);
            assert_eq!(sent, ram);
        }
    }

    #[async_test]
    async fn failed_query_loses_no_page() {
        let test = Test::new().await;
        let block = Block::containing(0);
        for after in 0..3 {
            let tracker = test.tracking.start().unwrap();
            pass(&tracker);
            test.guest(9);
            test.process(10);
            test.hypervisor.fail(Failure {
                after,
                processed: 1,
                result_is_lost: true,
            });
            let refreshed = tracker.refresh(RefreshDetail::Blocks).is_err();
            assert!(refreshed || tracker.collect(block).is_err());
            let sent = final_pass(&tracker);
            assert!(sent.is_superset(&BTreeSet::from([9, 10])), "{after}");
        }
    }

    #[async_test]
    async fn final_pass_needs_a_stopped_vm() {
        let test = Test::new().await;
        let tracker = test.tracking.start().unwrap();
        pass(&tracker);
        let block = Block::containing(0);
        let collected = tracker.collect(block).unwrap();
        assert!(matches!(
            tracker.begin_final(PendingIoAfterStop::None),
            Err(ChangeTrackingError::ActivePass)
        ));
        drop(collected);

        let gpns = [20];
        let range = PagedRange::new(0, 4096, &gpns).unwrap();
        let lock = |memory: &GuestMemory| {
            let locked = memory.lock_range(AccessType::Write, range, AnyRange);
            drop(locked.unwrap());
        };
        lock(&test.memory);
        let repeatable = test.memory.for_repeatable_io();
        lock(&repeatable);
        // Whether an I/O can be repeated depends on its device.
        for (memory, pending_io) in [
            (&test.memory, PendingIoAfterStop::None),
            (&test.memory, PendingIoAfterStop::RepeatedAfterRestore),
            (&repeatable, PendingIoAfterStop::None),
        ] {
            let io = memory.lock_range(AccessType::Write, range, AnyRange);
            let _io = io.unwrap();
            assert!(matches!(
                tracker.begin_final(pending_io),
                Err(ChangeTrackingError::ActiveIo(1))
            ));
        }

        // Nobody knows whether a page changed that is locked for a long time.
        let locked = test.memory.lock_kernel_gpns(AccessType::Write, &[21]);
        let _locked = locked.unwrap();
        test.manager.untracked_access().record("test");
        assert!(matches!(
            tracker.begin_final(PendingIoAfterStop::None),
            Err(ChangeTrackingError::Untracked(users)) if users == ["test"]
        ));
        assert!(matches!(
            test.tracking.start(),
            Err(ChangeTrackingError::Untracked(_))
        ));
    }

    /// The destination repeats this I/O, so its result does not matter.
    #[async_test]
    async fn final_pass_does_not_wait_for_repeatable_io() {
        let test = Test::new().await;
        let tracker = test.tracking.start().unwrap();
        pass(&tracker);
        let memory = test.memory.for_repeatable_io();
        let gpns = [20];
        let range = PagedRange::new(0, 4096, &gpns).unwrap();
        let io = memory.lock_range(AccessType::Write, range, AnyRange);
        let pending_io = PendingIoAfterStop::RepeatedAfterRestore;
        tracker.begin_final(pending_io).unwrap();
        drop(io);
        // It still counts as a change of the memory.
        let changed = MemoryRange::from_4k_gpn_range(20..21);
        assert_eq!(tracker.late_changes(16), [changed]);
    }

    #[async_test]
    async fn locked_pages_are_in_the_final_pass() {
        let test = Test::new().await;
        let locked = test.memory.lock_kernel_gpns(AccessType::Write, &[21]);
        let locked = locked.unwrap();
        let tracker = test.tracking.start().unwrap();
        assert_eq!(pass(&tracker), pages(&RAM));
        assert_eq!(pass(&tracker), BTreeSet::new());
        assert_eq!(final_pass(&tracker), BTreeSet::from([21]));
        // A second lock contains the first one, and the guest chose the others.
        let range = MemoryRange::from_4k_gpn_range;
        assert_eq!(tracker.restore_pages([]), [range(21..22)]);
        let gpns = [23, 20, 21, 22];
        let second = test.memory.lock_kernel_gpns(AccessType::Write, &gpns);
        let others = [30, 24, 21, 30, 5000, u64::MAX, u64::MAX / PAGE_SIZE];
        assert_eq!(
            tracker.restore_pages(others),
            [range(20..25), range(30..31)]
        );
        drop((tracker, locked, second.unwrap()));

        // Without the VM, the final pass contains everything.
        let tracker = test.tracking.start_without_vm().unwrap();
        assert!(!test.hypervisor.is_enabled());
        assert!(matches!(
            tracker.collect(Block::containing(0)),
            Err(ChangeTrackingError::NotSupported)
        ));
        assert_eq!(final_pass(&tracker), pages(&RAM));
    }

    #[async_test]
    async fn failed_start_leaves_nothing_behind() {
        let test = Test::new().await;
        let user = test.hypervisor.tracking();
        let other = ChangeTracking {
            hypervisor: Some(Arc::new(user)),
            ..test.tracking.clone()
        };
        let tracker = other.start().unwrap();
        assert!(matches!(
            test.tracking.start(),
            Err(ChangeTrackingError::InUse)
        ));
        drop(tracker);
        assert!(!test.hypervisor.is_enabled());
        let without = ChangeTracking {
            hypervisor: None,
            ..other.clone()
        };
        assert!(without.hypervisor().is_none());
        assert!(matches!(
            without.start(),
            Err(ChangeTrackingError::NotSupported)
        ));

        // The write log does not stay on if the hypervisor fails.
        let ram = [MemoryRange::new(0..PAGE_SIZE)];
        let hypervisor = other.hypervisor.as_ref().unwrap().start(&ram).unwrap();
        assert!(matches!(
            other.start(),
            Err(ChangeTrackingError::Hypervisor(DirtyTrackingError::InUse))
        ));
        drop(hypervisor);
        other.start().unwrap();
    }
}
