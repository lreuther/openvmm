// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A test that copies memory while others write it.

use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use memory_range::MemoryRange;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::atomic::fence;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::RefreshDetail;

/// Copies the memory as a migration does, and finds each change that the tracker
/// did not report.
///
/// The check at the end is not sufficient, because a later write to a page hides a
/// lost one. This test therefore reads all pages before each pass. A page that the
/// pass does not return must have the content of the copy: each write before was
/// copied, or is reported now.
///
/// To test a backend, let some processors write to all pages in a loop, and the
/// hypervisor, too, if it writes memory for the guest. Run some passes, stop all
/// writers, and call [`finish`](Self::finish).
pub struct RaceTest<'a, T> {
    tracker: &'a dyn DirtyTracker,
    read: &'a (dyn Fn(u64) -> T + Sync),
    blocks: Vec<Block>,
    walkers: usize,
    error: Option<DeliberateError>,
    /// Pages whose writes can be reported one pass later.
    late: MemoryRange,
    pages: Pages,
    /// The copy of all pages, in the order of their addresses.
    copy: Vec<T>,
}

/// The first page of each range of RAM, and the number of the pages before it.
struct Pages(Vec<(Range<u64>, usize)>);

impl Pages {
    fn iter(&self) -> impl Iterator<Item = u64> {
        self.0.iter().flat_map(|(range, _)| range.clone())
    }

    /// Returns the position of a page, or `None` if it is not RAM.
    fn position(&self, page: u64) -> Option<usize> {
        let (range, before) = self.0.iter().find(|(range, _)| range.contains(&page))?;
        Some(before + (page - range.start) as usize)
    }
}

/// An error that the test must find. Otherwise, it proves nothing.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DeliberateError {
    /// The walkers read a page before its record is reset.
    ReadBeforeReset,
    /// The walkers do not copy one of the returned pages.
    DropPage,
}

/// The wrong results of a pass.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct Violations {
    /// The pages with a change that was not reported.
    pub lost: usize,
    /// The number of pages that were returned.
    pub returned: usize,
}

impl<'a, T: PartialEq + Send + Sync> RaceTest<'a, T> {
    /// Copies all RAM once. `read` returns the content of a page.
    pub fn new(
        tracker: &'a dyn DirtyTracker,
        ram: &[MemoryRange],
        read: &'a (dyn Fn(u64) -> T + Sync),
        walkers: usize,
    ) -> Self {
        let mut blocks = ram
            .iter()
            .flat_map(|&range| Block::covering(range))
            .collect::<Vec<_>>();
        blocks.dedup();
        let mut count = 0;
        let pages = ram.iter().map(|range| {
            let before = count;
            count += range.page_count_4k() as usize;
            (range.start_4k_gpn()..range.end_4k_gpn(), before)
        });
        let pages = Pages(pages.collect());
        Self {
            tracker,
            read,
            blocks,
            walkers,
            error: None,
            late: MemoryRange::EMPTY,
            copy: pages.iter().map(|page| read(page * 4096)).collect(),
            pages,
        }
    }

    /// Makes an error in each pass.
    pub fn with_error(mut self, error: DeliberateError) -> Self {
        self.error = Some(error);
        self
    }

    /// The passes do not check these pages, but the end of the test does. Some
    /// hypervisors record their own writes after the write, so a pass can miss a
    /// write that has just ended.
    pub fn with_late_pages(mut self, range: MemoryRange) -> Self {
        self.late = range;
        self
    }

    /// Runs a pass while the memory changes.
    pub fn pass(&mut self, detail: RefreshDetail) -> Violations {
        let before = self.read_all();
        self.tracker.refresh(detail).unwrap();
        self.check(before, |block, pages| {
            self.tracker.collect(block, pages).unwrap();
        })
    }

    /// Runs the last pass after all writers have stopped. Then, the copy must be
    /// equal to the memory.
    pub fn finish(mut self) -> Violations {
        self.late = MemoryRange::EMPTY;
        let before = self.read_all();
        self.tracker.begin_final().unwrap();
        let mut violations = self.check(before, |block, pages| {
            self.tracker.collect_final(block, pages).unwrap();
        });
        let differences = self.read_all().into_iter().zip(&self.copy);
        let differences = differences.filter(|(memory, copy)| memory != *copy);
        violations.lost = violations.lost.max(differences.count());
        violations
    }

    fn read_all(&self) -> Vec<T> {
        let pages = self.pages.iter();
        pages.map(|page| (self.read)(page * 4096)).collect()
    }

    fn check(
        &mut self,
        before: Vec<T>,
        collect: impl Fn(Block, &mut PageBitmap) + Sync,
    ) -> Violations {
        let next = AtomicUsize::new(0);
        let copied = Mutex::new(Vec::new());
        let walk = || {
            let mut pages = PageBitmap::default();
            while let Some(&block) = self.blocks.get(next.fetch_add(1, Ordering::Relaxed)) {
                let first = block.range().start() / 4096;
                let mut early = HashMap::new();
                if self.error == Some(DeliberateError::ReadBeforeReset) {
                    let in_block = first..first + BLOCK_PAGES as u64;
                    let pages = self.pages.iter().filter(|page| in_block.contains(page));
                    early.extend(pages.map(|page| (page, (self.read)(page * 4096))));
                }
                collect(block, &mut pages);
                fence(Ordering::SeqCst);
                let dropped = (self.error == Some(DeliberateError::DropPage)) as usize;
                let returned = pages.runs().flatten().skip(dropped);
                let copies = returned.map(|index| {
                    let page = first + index as u64;
                    let Some(position) = self.pages.position(page) else {
                        panic!("page {page:#x} is not RAM");
                    };
                    let content = early.remove(&page);
                    let content = content.unwrap_or_else(|| (self.read)(page * 4096));
                    (position, content)
                });
                let copies = copies.collect::<Vec<_>>();
                copied.lock().extend(copies);
                pages.clear();
            }
        };
        std::thread::scope(|scope| {
            for _ in 0..self.walkers {
                scope.spawn(walk);
            }
        });
        let mut unchanged = before.into_iter().map(Some).collect::<Vec<_>>();
        let copied = copied.into_inner();
        let returned = copied.len();
        for &(position, _) in &copied {
            unchanged[position] = None;
        }
        let pages = self.pages.iter().zip(unchanged).zip(&self.copy);
        let lost = pages.filter(|((page, content), copy)| {
            !self.late.contains_addr(page * 4096)
                && content.as_ref().is_some_and(|content| content != *copy)
        });
        let lost = lost.count();
        for (position, content) in copied {
            self.copy[position] = content;
        }
        Violations { lost, returned }
    }
}
