// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A log of the pages that this process writes.
//!
//! The hypervisor knows which pages the guest writes. It does not see the writes
//! of this process, because they use another mapping. A live migration needs
//! both.
//!
//! All writes of [`GuestMemory`](crate::GuestMemory) mark their pages, if the log
//! is on. These rules make sure that no write is missed:
//!
//! 1. A page is marked after the write, also if the write failed. If it was
//!    marked first, the reader could take the mark, read the old content, and miss
//!    the write.
//! 2. The bits are set from the bottom to the top, and taken from the top to the
//!    bottom. Otherwise, a bit could be set below one that the reader has already
//!    cleared, and never be found.
//! 3. The bit of the page is always set with an atomic operation, also if it is
//!    already set. A plain read could happen before the write is visible to the
//!    reader.
//! 4. A writer checks after the write whether the log is on, with a fence in
//!    between. [`WriteLog::start`] first switches the log on, and then calls the
//!    other half of this fence. So it sees each write that does not see the log. If
//!    the writer checked first, a write could end long after the start, without a
//!    mark.
//! 5. The mark is in an RCU critical section, because the bits only exist while
//!    the log is on.
//!
//! While no log is on, a write therefore only reads one value. It needs no critical
//! section, and on Windows and Linux, the fence only affects the compiler.
//!
//! A lock for writing gives out pointers, so nobody sees the writes. Its pages
//! count as written when it ends. Until then:
//!
//! - Pages that are locked for a long time, e.g. the ring of a VMBus channel, are
//!   in a list. [`WriteLogSession::take_final`] returns all of them. A lock marks
//!   its pages first, and then leaves the list. The reader uses the opposite
//!   order, and thus finds the pages in at least one place.
//! - A lock for an I/O must have ended before the final query. See
//!   [`WriteLogSession::active_io`]. The only exception is an I/O that is repeated after a
//!   migration, see [`GuestMemory::for_repeatable_io`](crate::GuestMemory::for_repeatable_io).

mod bits;

use crate::PAGE_SIZE;
use crate::PAGE_SIZE64;
use crate::cached::AccessScope;
use crate::cached::with_access;
use crate::page_bitmap::BLOCK_PAGES;
use crate::page_bitmap::Block;
use crate::page_bitmap::PageBitmap;
use bits::LogBits;
use memory_range::MemoryRange;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ops::Range;
use std::ptr::NonNull;
use std::ptr::null_mut;
use std::sync::Arc;
use std::sync::atomic::AtomicPtr;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use zerocopy::FromZeros;

/// The number of logs in this process that are on. All writers share it, because
/// they only read it.
static ACTIVE_LOGS: AtomicUsize = AtomicUsize::new(0);

/// Returns whether a write must be marked, because some log is on. The write must
/// have ended.
#[inline]
pub(crate) fn is_any_on() -> bool {
    minircu::asymmetric_fence_light();
    ACTIVE_LOGS.load(Ordering::Relaxed) != 0
}

/// The users of the guest memory whose writes nobody sees: drivers, assigned
/// devices, and other processes. A user stays in this record forever, because
/// nobody knows when it stops.
#[derive(Debug, Clone, Default)]
pub struct UntrackedAccess(Arc<Mutex<BTreeSet<String>>>);

impl UntrackedAccess {
    /// Records a user, before it can write.
    pub fn record(&self, user: impl Into<String>) {
        self.0.lock().insert(user.into());
    }

    /// Returns the names of all users.
    pub fn users(&self) -> Vec<String> {
        self.0.lock().iter().cloned().collect()
    }
}

/// Records which pages this process writes. There is one for the mapping of the
/// guest memory. It has almost no cost while it is off.
#[derive(Debug)]
pub struct WriteLog {
    /// The host address of the first page.
    base: usize,
    pages: usize,
    /// Null if the log is off. Only valid in an RCU critical section. The
    /// session owns the object.
    bits: AtomicPtr<LogBits>,
    /// The locks for writing that can exist for a long time. This does not depend
    /// on whether the log is on.
    held: Mutex<HeldPages>,
    active_io: IoCounters,
    repeatable_io: IoCounters,
    untracked: UntrackedAccess,
}

/// What happens to an I/O that is in progress when a VM moves to another host.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum IoKind {
    /// Its result would be lost, so it must end before.
    Once,
    /// The other host repeats it.
    Repeatable,
}

/// The pages of each lock.
#[derive(Debug, Default)]
struct HeldPages {
    next: u64,
    locks: BTreeMap<u64, Box<[Range<usize>]>>,
}

/// The numbers of locks for an I/O that writes. Each I/O changes a counter, also while
/// the log is off. So the threads use different ones.
#[derive(Debug, Default)]
struct IoCounters([IoCounter; IO_COUNTERS]);

const IO_COUNTERS: usize = 32;

/// Two cache lines, because some processors always load both.
#[derive(Debug, Default)]
#[repr(align(128))]
struct IoCounter(AtomicUsize);

impl IoCounters {
    /// Returns the index of the counter of this thread, which is the same in each log.
    fn of_this_thread() -> usize {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local! {
            static INDEX: usize = NEXT.fetch_add(1, Ordering::Relaxed) % IO_COUNTERS;
        }
        INDEX.with(|&index| index)
    }

    fn sum(&self) -> usize {
        let counters = self.0.iter();
        counters
            .map(|counter| counter.0.load(Ordering::Acquire))
            .sum()
    }
}

impl WriteLog {
    /// Creates a log for `len` bytes at the host address `mapping`, which is the
    /// first guest page. The log adds each user of the mapping that it does not
    /// cover to `untracked`.
    pub fn new(mapping: NonNull<u8>, len: u64, untracked: UntrackedAccess) -> Self {
        Self {
            base: mapping.as_ptr().addr(),
            pages: len.div_ceil(PAGE_SIZE64) as usize,
            bits: AtomicPtr::new(null_mut()),
            held: Default::default(),
            active_io: Default::default(),
            repeatable_io: Default::default(),
            untracked,
        }
    }

    fn io_counters(&self, kind: IoKind) -> &IoCounters {
        match kind {
            IoKind::Once => &self.active_io,
            IoKind::Repeatable => &self.repeatable_io,
        }
    }

    pub fn untracked(&self) -> &UntrackedAccess {
        &self.untracked
    }

    /// Switches the log on. Returns `None` if it is already on.
    ///
    /// The caller sees all writes in the memory that are not marked.
    pub fn start(self: &Arc<Self>) -> Option<WriteLogSession> {
        let bits = Arc::new(LogBits::new(self.pages));
        let pointer = Arc::as_ptr(&bits).cast_mut();
        self.bits
            .compare_exchange(null_mut(), pointer, Ordering::AcqRel, Ordering::Relaxed)
            .ok()?;
        ACTIVE_LOGS.fetch_add(1, Ordering::Relaxed);
        minircu::asymmetric_fence_heavy();
        Some(WriteLogSession {
            log: self.clone(),
            bits,
        })
    }

    /// Marks the pages of a write that has ended, if this log is on.
    #[inline]
    pub(crate) fn mark(&self, scope: &AccessScope, address: *const u8, len: usize) {
        if let Some(bits) = self.bits(scope) {
            self.mark_bits(bits, address, len);
        }
    }

    /// Returns the bits if the log is on, after a write has ended.
    #[inline]
    fn bits<'a>(&self, _scope: &'a AccessScope) -> Option<&'a LogBits> {
        minircu::asymmetric_fence_light();
        let bits = self.bits.load(Ordering::Acquire);
        // SAFETY: the pointer is null or valid. The caller is in an RCU critical
        // section, which the reference cannot leave. The session that owns the
        // object clears the pointer, and then waits for the end of all critical
        // sections before it frees the object.
        unsafe { bits.as_ref() }
    }

    #[cold]
    fn mark_bits(&self, bits: &LogBits, address: *const u8, len: usize) {
        if len != 0 {
            bits.mark(self.pages_at(address, len));
        }
    }

    /// Marks the pages of a lock after all of its writes have ended.
    #[cold]
    fn mark_locked(&self, pages: impl Iterator<Item = Range<usize>>) {
        with_access(|scope| {
            if let Some(bits) = self.bits(scope) {
                pages.for_each(|pages| bits.mark(pages));
            }
        });
    }

    /// Returns the pages of a lock that belong to this log.
    fn locked_pages(&self, memory: &LockedMemory) -> impl Iterator<Item = Range<usize>> {
        let mapping = self.base..self.base + self.pages * PAGE_SIZE;
        let ranges = memory.ranges().filter(move |range| {
            // A range can combine the memory of two adjacent mappings.
            !range.is_empty() && range.start < mapping.end && range.end > mapping.start
        });
        ranges.map(|range| {
            let start = range.start.max(self.base) - self.base;
            let end = range.end - self.base;
            start / PAGE_SIZE..end.div_ceil(PAGE_SIZE).min(self.pages)
        })
    }

    /// Returns the pages of a range that is not empty.
    fn pages_at(&self, address: *const u8, len: usize) -> Range<usize> {
        let start = address.addr() - self.base;
        start / PAGE_SIZE..(start + len).div_ceil(PAGE_SIZE)
    }
}

/// The host addresses that a lock gives out for writing. Many locks for an I/O have
/// one range, and need no allocation.
#[derive(Debug, Default)]
pub(crate) struct LockedMemory {
    first: Range<usize>,
    others: Vec<Range<usize>>,
}

impl LockedMemory {
    /// Combines adjacent ranges.
    #[inline]
    pub fn add(&mut self, address: *const u8, len: usize) {
        let next = address.addr()..address.addr() + len;
        let last = self.others.last_mut().unwrap_or(&mut self.first);
        if last.end == next.start {
            last.end = next.end;
        } else if last.start == last.end {
            *last = next;
        } else {
            self.others.push(next);
        }
    }

    fn ranges(&self) -> impl Iterator<Item = &Range<usize>> {
        std::iter::once(&self.first).chain(&self.others)
    }
}

/// An I/O that can write to locked memory. The lock must create this before anybody
/// can write, and drop it when all writes have ended.
#[derive(Debug)]
pub(crate) struct IoWrites<'a> {
    /// All logs of the memory. This can include some that the I/O does not need.
    logs: &'a [Arc<WriteLog>],
    kind: IoKind,
    /// The counter in each log. The I/O can end on another thread.
    counter: usize,
    pub memory: LockedMemory,
}

impl<'a> IoWrites<'a> {
    #[inline]
    pub fn new(logs: &'a [Arc<WriteLog>], kind: IoKind) -> Self {
        let counter = IoCounters::of_this_thread();
        for log in logs {
            let counters = log.io_counters(kind);
            counters.0[counter].0.fetch_add(1, Ordering::Relaxed);
        }
        Self {
            logs,
            kind,
            counter,
            memory: Default::default(),
        }
    }
}

impl Drop for IoWrites<'_> {
    #[inline]
    fn drop(&mut self) {
        // The order matters, see the module documentation.
        if is_any_on() {
            for log in self.logs {
                log.mark_locked(log.locked_pages(&self.memory));
            }
        }
        for log in self.logs {
            let counter = &log.io_counters(self.kind).0[self.counter].0;
            counter.fetch_sub(1, Ordering::Release);
        }
    }
}

/// As [`IoWrites`], for memory that is locked for a long time.
#[derive(Debug)]
pub(crate) struct HeldWrites {
    log: Arc<WriteLog>,
    /// The key in the list of held pages.
    id: u64,
}

impl HeldWrites {
    pub fn new(log: &Arc<WriteLog>, memory: &LockedMemory) -> Self {
        let pages = log.locked_pages(memory).collect();
        let mut held = log.held.lock();
        held.next += 1;
        let id = held.next;
        held.locks.insert(id, pages);
        Self {
            log: log.clone(),
            id,
        }
    }
}

impl Drop for HeldWrites {
    fn drop(&mut self) {
        // The order matters, see the module documentation.
        let mut held = self.log.held.lock();
        if is_any_on() {
            let pages = &held.locks[&self.id];
            self.log.mark_locked(pages.iter().cloned());
        }
        held.locks.remove(&self.id);
    }
}

impl LogBits {
    fn new(pages: usize) -> Self {
        // The operating system provides the memory when it is first used.
        Self::with(pages, |count| {
            <[AtomicU64]>::new_box_zeroed_with_elems(count).expect("out of memory")
        })
    }
}

/// A [`WriteLog`] that is on. Dropping this switches it off, and blocks until the
/// current critical sections of all threads have ended.
#[derive(Debug)]
pub struct WriteLogSession {
    log: Arc<WriteLog>,
    bits: Arc<LogBits>,
}

impl Drop for WriteLogSession {
    fn drop(&mut self) {
        self.log.bits.store(null_mut(), Ordering::Release);
        ACTIVE_LOGS.fetch_sub(1, Ordering::Relaxed);
        crate::rcu().synchronize_blocking();
    }
}

impl WriteLogSession {
    /// Marks a range as if it was written.
    pub fn mark_range(&self, range: MemoryRange) {
        self.bits
            .mark(range.start_4k_gpn() as usize..range.end_4k_gpn() as usize);
    }

    /// Marks pages of a block as if they were written.
    pub fn mark_pages(&self, block: Block, pages: &PageBitmap) {
        for (word, bits) in pages.words() {
            self.bits
                .mark_word(block.index() * (BLOCK_PAGES / 64) + word, bits);
        }
    }

    /// Adds the marked pages of a block to `pages`, and removes the marks.
    ///
    /// The caller then sees all writes that were marked. A write that is still in
    /// progress marks its page again.
    pub fn take(&self, block: Block, pages: &mut PageBitmap) {
        self.bits.take(block, pages);
    }

    /// As [`take`](Self::take), but also adds the pages that are still locked for
    /// writing. They must not be written any more.
    pub fn take_final(&self, block: Block, pages: &mut PageBitmap) {
        let start = block.index() * BLOCK_PAGES;
        for held in self.log.held.lock().locks.values().flatten() {
            let held = held.start.max(start)..held.end.min(start + BLOCK_PAGES);
            if held.start < held.end {
                pages.insert(held.start - start..held.end - start);
            }
        }
        self.take(block, pages);
    }

    /// Returns the number of marked pages.
    pub fn count(&self) -> u64 {
        self.bits.count()
    }

    /// Returns the number of pages that are locked for writing for a long time. A
    /// page counts for each of its locks.
    pub fn held_pages(&self) -> u64 {
        let held = self.log.held.lock();
        held.locks.values().flatten().map(|p| p.len() as u64).sum()
    }

    /// Returns the memory that is locked for writing for a long time, once for each
    /// lock.
    pub fn held_ranges(&self) -> Vec<MemoryRange> {
        let held = self.log.held.lock();
        let pages = held.locks.values().flatten();
        let range = |pages: &Range<usize>| {
            MemoryRange::from_4k_gpn_range(pages.start as u64..pages.end as u64)
        };
        pages.map(range).collect()
    }

    /// Returns the number of locks for an I/O that writes. If this is 0, all their
    /// pages are marked. This does not include [`Self::repeatable_io`].
    pub fn active_io(&self) -> usize {
        self.log.active_io.sum()
    }

    /// As [`Self::active_io`], for the I/O that is repeated after a migration.
    pub fn repeatable_io(&self) -> usize {
        self.log.repeatable_io.sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use test_with_tracing::test;

    const GIB: u64 = 1 << 30;

    /// The log only uses the addresses, so the memory does not have to exist.
    fn log(len: u64) -> Arc<WriteLog> {
        Arc::new(WriteLog::new(NonNull::dangling(), len, Default::default()))
    }

    fn taken(session: &WriteLogSession, block: u64) -> Vec<Range<usize>> {
        let mut pages = PageBitmap::default();
        session.take(Block::containing(block * GIB), &mut pages);
        pages.runs().collect()
    }

    #[test]
    fn pages_are_taken_once() {
        // The last block is not complete.
        let log = log(3 * GIB + 3 * 4096);
        let mark = |offset: u64, len| {
            let address = std::ptr::without_provenance(log.base + offset as usize);
            with_access(|scope| log.mark(scope, address, len));
        };
        mark(0, 1);
        let session = log.start().unwrap();
        assert!(log.start().is_none());
        assert_eq!(session.count(), 0);
        // One byte, a part of two pages, nothing, and the end of a block.
        mark(5 * 4096 + 7, 1);
        mark(511 * 4096 + 4095, 2);
        mark(9 * 4096, 0);
        mark(GIB - 1, 2);
        mark(3 * GIB + 2 * 4096, 4096);
        assert_eq!(session.count(), 6);
        assert_eq!(taken(&session, 0), [5..6, 511..513, 262_143..262_144]);
        assert!(taken(&session, 0).is_empty());
        assert_eq!(taken(&session, 1), [0..1]);
        assert!(taken(&session, 2).is_empty());
        assert_eq!(session.count(), 1);
        assert_eq!(taken(&session, 3), [2..3]);
        // Blocks behind the memory have no pages.
        assert!(taken(&session, 4).is_empty());
        assert!(taken(&session, 1000).is_empty());

        session.mark_range(MemoryRange::new(GIB - 8192..2 * GIB));
        assert_eq!(session.count(), 2 + 262_144);
        assert_eq!(taken(&session, 0), [262_142..262_144]);
        let mut pages = PageBitmap::default();
        session.take(Block::containing(GIB), &mut pages);
        pages.remove(10..262_143);
        session.mark_pages(Block::containing(GIB), &pages);
        assert_eq!(taken(&session, 1), [0..10, 262_143..262_144]);

        // The next session starts without marks.
        mark(0, 1);
        drop(session);
        mark(4096, 1);
        let session = log.start().unwrap();
        assert_eq!(session.count(), 0);
    }

    /// Threads write while the log is switched on, off, and read. The copy of the
    /// reader must contain each write.
    #[test]
    fn no_write_is_missed() {
        const PAGES: usize = 2000;
        const THREADS: usize = 4;
        let memory = (0..PAGES * THREADS)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let log = log((PAGES * 4096) as u64);
        let read = |page: usize| {
            let words = &memory[page * THREADS..(page + 1) * THREADS];
            words.iter().map(|word| word.load(Ordering::Relaxed))
        };
        for round in 1..if cfg!(miri) { 2 } else { 50 } {
            let stop = AtomicBool::new(false);
            let mut pages = PageBitmap::default();
            let (session, copy) = std::thread::scope(|scope| {
                for thread in 0..THREADS {
                    let (memory, log, stop) = (&memory, &log, &stop);
                    scope.spawn(move || {
                        let mut page = thread;
                        let mut value = round << 32;
                        while !stop.load(Ordering::Relaxed) {
                            page = (page * 7 + 13) % PAGES;
                            value += 1;
                            memory[page * THREADS + thread].store(value, Ordering::Relaxed);
                            if is_any_on() {
                                let address = std::ptr::without_provenance(log.base + page * 4096);
                                with_access(|scope| log.mark(scope, address, 8));
                            }
                        }
                    });
                }
                let session = log.start().unwrap();
                let mut copy = (0..PAGES).flat_map(read).collect::<Vec<_>>();
                for _ in 0..20 {
                    session.take(Block::containing(0), &mut pages);
                    for page in pages.runs().flatten() {
                        for (copy, value) in copy[page * THREADS..].iter_mut().zip(read(page)) {
                            *copy = value;
                        }
                    }
                    pages.clear();
                }
                stop.store(true, Ordering::Relaxed);
                (session, copy)
            });
            // Each page that is not marked now has the content of the copy.
            session.take(Block::containing(0), &mut pages);
            for page in (0..PAGES).filter(|&page| !pages.contains(page)) {
                let words = page * THREADS..(page + 1) * THREADS;
                assert!(read(page).eq(copy[words].iter().copied()), "page {page}");
            }
        }
    }
}

/// Checks that [`GuestMemory`](crate::GuestMemory) uses the log.
#[cfg(all(test, feature = "write_log"))]
mod access_tests {
    use super::*;
    use crate::AccessType;
    use crate::GuestMemory;
    use crate::GuestMemoryAccess;
    use crate::GuestMemoryBackingError;
    use crate::LockedRange;
    use crate::NonLockable;
    use crate::PageFaultAction;
    use crate::PageFaultError;
    use crate::cached::CacheBacking;
    use crate::cached::CacheInvalidation;
    use crate::cached::CacheMapping;
    use crate::cached::CachePermissions;
    use guestmem_core::ranges::PagedRange;
    use sparse_mmap::SparseMapping;
    use std::any::Any;
    use std::sync::atomic::AtomicU8;
    use std::time::Duration;
    use std::time::Instant;
    use test_with_tracing::test;
    use thiserror::Error;

    const PAGES: usize = 16;
    /// Writes to these pages cause a fault.
    const FAILS: u64 = 13;
    const FALLS_BACK: u64 = 14;
    const RETRIES: u64 = 15;

    struct LoggedMemory {
        mapping: SparseMapping,
        log: Arc<WriteLog>,
    }

    impl LoggedMemory {
        fn new() -> Arc<Self> {
            let mapping = SparseMapping::new(PAGES * PAGE_SIZE).unwrap();
            mapping.alloc(0, FAILS as usize * PAGE_SIZE).unwrap();
            let address = NonNull::new(mapping.as_ptr().cast()).unwrap();
            let log = Arc::new(WriteLog::new(
                address,
                mapping.len() as u64,
                Default::default(),
            ));
            Arc::new(Self { mapping, log })
        }
    }

    #[derive(Debug, Error)]
    #[error("the page does not exist")]
    struct Missing;

    /// Panics if the caller is in the critical section of the log. The
    /// one of the feature `bitmap` includes everything.
    fn check_no_critical_section() {
        if cfg!(not(feature = "bitmap")) {
            crate::rcu().synchronize_blocking();
        }
    }

    // SAFETY: the mapping reserves the complete range as long as the object
    // exists. The cached mapping does not change.
    unsafe impl GuestMemoryAccess for LoggedMemory {
        fn mapping(&self) -> Option<NonNull<u8>> {
            NonNull::new(self.mapping.as_ptr().cast())
        }

        fn max_address(&self) -> u64 {
            self.mapping.len() as u64
        }

        fn write_log(&self) -> Option<Arc<WriteLog>> {
            Some(self.log.clone())
        }

        fn cache_backing(&self) -> Option<CacheBacking> {
            let mapping = CacheMapping {
                pointer: self.mapping()?,
                permissions: CachePermissions::READ_WRITE,
            };
            Some(CacheBacking::mapped(
                Arc::new(CacheInvalidation::default()),
                mapping,
            ))
        }

        fn page_fault(&self, address: u64, _: usize, _: bool, _: bool) -> PageFaultAction {
            check_no_critical_section();
            match address / PAGE_SIZE64 {
                FALLS_BACK => PageFaultAction::Fallback,
                RETRIES => {
                    let page = RETRIES as usize * PAGE_SIZE;
                    self.mapping.alloc(page, PAGE_SIZE).unwrap();
                    PageFaultAction::Retry
                }
                _ => PageFaultAction::Fail(PageFaultError::other(Missing)),
            }
        }

        unsafe fn write_fallback(
            &self,
            _: u64,
            _: *const u8,
            _: usize,
        ) -> Result<(), GuestMemoryBackingError> {
            check_no_critical_section();
            Ok(())
        }
    }

    const PAGE: u64 = PAGE_SIZE64;

    /// Runs an operation, and compares the marked pages.
    fn check(name: &str, expected: &[usize], operation: impl FnOnce(&GuestMemory)) {
        let backing = LoggedMemory::new();
        let memory = GuestMemory::new("test", backing.clone());
        let session = backing.log.start().unwrap();
        operation(&memory);
        let mut pages = PageBitmap::default();
        session.take(Block::containing(0), &mut pages);
        let pages = pages.runs().flatten().collect::<Vec<_>>();
        assert_eq!(pages, expected, "{name}");
    }

    #[test]
    fn each_write_marks_its_pages() {
        let atomic = [0; 8192].map(AtomicU8::new);
        let paged = PagedRange::new(100, 8192, &[7, 2, 5]).unwrap();
        check("write_at", &[1, 2], |memory| {
            memory.write_at(2 * PAGE - 1, &[1, 2]).unwrap();
        });
        check("write_from_atomic", &[1], |memory| {
            memory.write_from_atomic(PAGE, &atomic[..9]).unwrap();
        });
        check("fill_at", &[2, 3, 4], |memory| {
            memory.fill_at(2 * PAGE + 5, 1, 8192).unwrap();
        });
        check("write_plain", &[3], |memory| {
            memory.write_plain(3 * PAGE + 8, &1_u64).unwrap();
        });
        // A write with the same value counts, too.
        check("compare_exchange", &[1, 2], |memory| {
            memory.compare_exchange(PAGE, 0_u32, 0).unwrap().unwrap();
            memory
                .compare_exchange(2 * PAGE, 1_u32, 2)
                .unwrap()
                .unwrap_err();
        });
        check("write_range", &[2, 5, 7], |memory| {
            memory.write_range(&paged, &[1; 8192]).unwrap();
        });
        check("write_range_from_atomic", &[2, 5, 7], |memory| {
            memory.write_range_from_atomic(&paged, &atomic).unwrap();
        });
        check("fill_range", &[2, 5, 7], |memory| {
            memory.fill_range(&paged, 1).unwrap();
        });
        check("zero_range", &[2, 5, 7], |memory| {
            memory.zero_range(&paged).unwrap();
        });
    }

    /// The pages do not depend on the object that performs the write.
    #[test]
    fn writes_through_other_objects_mark_the_same_pages() {
        check("view", &[3, 5], |memory| {
            let view = memory.subrange(3 * PAGE + 16, 4 * PAGE, false).unwrap();
            view.write_plain(0, &1_u8).unwrap();
            let view = view.subrange(PAGE, 2 * PAGE, false).unwrap();
            view.write_at(PAGE, &[1]).unwrap();
        });
        let cached = |memory: &GuestMemory| {
            let mut range = memory.cache_range(2 * PAGE, 3 * PAGE_SIZE);
            with_access(|scope| {
                let range = range.access(scope);
                range.write_plain(0, &1_u8).unwrap();
                range.write_at(2 * PAGE - 1, &[1, 2]).unwrap();
            });
        };
        check("cached range", &[2, 3, 4], cached);
        check("cached range of a view", &[3, 4, 5], |memory| {
            cached(&memory.subrange(PAGE, 8 * PAGE, false).unwrap());
        });
        let backing = LoggedMemory::new();
        let session = backing.log.start().unwrap();
        let adapter = GuestMemory::new("adapter", NonLockable(backing.clone()));
        adapter.write_plain(PAGE, &1_u8).unwrap();
        assert_eq!(session.count(), 1);
    }

    #[test]
    fn failed_writes_count() {
        const PART: u64 = FAILS * PAGE - 1;
        let pages = [FAILS as usize - 1, FAILS as usize];
        check("a part is written", &pages, |memory| {
            memory.write_at(PART, &[1, 2]).unwrap_err();
        });
        check("a part of a cached range is written", &pages, |memory| {
            let mut range = memory.cache_range(PART, 2);
            with_access(|scope| range.access(scope).write_at(0, &[1, 2]).unwrap_err());
        });
        check("retry", &[RETRIES as usize], |memory| {
            memory.write_plain(RETRIES * PAGE, &1_u8).unwrap();
        });
        check("fallback", &[FALLS_BACK as usize], |memory| {
            memory.write_plain(FALLS_BACK * PAGE, &1_u8).unwrap();
        });
        check("outside of the memory", &[], |memory| {
            memory.write_plain(PAGES as u64 * PAGE, &1_u8).unwrap_err();
            memory.write_at(0, &[]).unwrap();
        });
    }

    /// A range that a lock gives out.
    struct Locked<'a>(Vec<&'a [AtomicU8]>);

    // SAFETY: the references do not leave the lock.
    unsafe impl<'a> LockedRange<'a> for Locked<'a> {
        fn push_sub_range(&mut self, range: &'a [AtomicU8]) {
            self.0.push(range);
        }
    }

    #[test]
    fn pages_are_marked_at_the_end_of_a_lock() {
        let gpns = [2, 3, 5];
        let view = |memory: &GuestMemory| memory.subrange(PAGE, 10 * PAGE, false).unwrap();
        for access in [AccessType::Read, AccessType::Write] {
            let writes = access == AccessType::Write;
            let expected: &[usize] = if writes { &[3, 4, 6] } else { &[] };
            let lock = |memory: &GuestMemory, kernel: bool| -> Box<dyn Any> {
                match kernel {
                    true => Box::new(memory.lock_kernel_gpns(access, &gpns).unwrap()),
                    false => Box::new(memory.lock_user_gpns(access, &gpns).unwrap()),
                }
            };
            for kernel in [true, false] {
                let backing = LoggedMemory::new();
                let memory = view(&GuestMemory::new("test", backing.clone()));
                // The first lock exists before the log is on.
                let first = lock(&memory, kernel);
                let session = backing.log.start().unwrap();
                let taken = |last| {
                    let mut pages = PageBitmap::default();
                    match last {
                        true => session.take_final(Block::containing(0), &mut pages),
                        false => session.take(Block::containing(0), &mut pages),
                    }
                    pages.runs().flatten().collect::<Vec<_>>()
                };
                assert!(taken(false).is_empty());
                assert_eq!(session.held_pages(), expected.len() as u64);
                assert_eq!(taken(true), expected);
                let second = lock(&memory, kernel);
                drop(first);
                assert_eq!(taken(false), expected);
                assert_eq!(taken(true), expected);
                drop(second);
                assert_eq!(taken(true), expected);
                assert!(taken(true).is_empty());
                assert_eq!(session.held_pages(), 0);
            }

            // Only the pages of the I/O.
            let range = PagedRange::new(4000, 200, &gpns).unwrap();
            let expected: &[usize] = if writes { &[3, 4] } else { &[] };
            let backing = LoggedMemory::new();
            let memory = view(&GuestMemory::new("test", backing.clone()));
            let session = backing.log.start().unwrap();
            let io = memory
                .lock_range(access, range, Locked(Vec::new()))
                .unwrap();
            assert_eq!(io.get().0.iter().map(|part| part.len()).sum::<usize>(), 200);
            assert_eq!(session.active_io(), writes as usize);
            assert_eq!(session.count(), 0);
            drop(io);
            assert_eq!(session.active_io(), 0);
            let mut pages = PageBitmap::default();
            session.take(Block::containing(0), &mut pages);
            assert!(pages.runs().flatten().eq(expected.iter().copied()));
        }
        // A lock that fails leaves nothing.
        let backing = LoggedMemory::new();
        let memory = GuestMemory::new("test", backing.clone());
        let session = backing.log.start().unwrap();
        let range = PagedRange::new(0, 8192, &[1, FAILS]).unwrap();
        assert!(
            memory
                .lock_range(AccessType::Write, range, Locked(Vec::new()))
                .is_err()
        );
        memory
            .lock_user_gpns(AccessType::Write, &[1, FAILS])
            .unwrap_err();
        assert_eq!(
            [
                session.active_io() as u64,
                session.held_pages(),
                session.count()
            ],
            [0; 3]
        );
    }

    #[test]
    fn locks_inform_each_log() {
        const REGION: u64 = 2 * PAGES as u64;
        let backings = [LoggedMemory::new(), LoggedMemory::new()];
        let regions = backings.iter().cloned().map(Some).collect();
        let memory = GuestMemory::new_multi_region("test", REGION * PAGE, regions).unwrap();
        let sessions = backings.each_ref().map(|b| b.log.start().unwrap());
        let marked = || {
            sessions.each_ref().map(|session| {
                let mut pages = PageBitmap::default();
                session.take(Block::containing(0), &mut pages);
                pages.runs().collect::<Vec<_>>()
            })
        };
        let gpns = [1, 2, REGION + 3, 5];
        let range = PagedRange::new(0, 4 * PAGE_SIZE, &gpns).unwrap();
        let locked = Locked(Vec::new());
        let io = memory.lock_range(AccessType::Write, range, locked).unwrap();
        assert_eq!(
            sessions.each_ref().map(|session| session.active_io()),
            [1; 2]
        );
        drop(io);
        assert_eq!(
            sessions.each_ref().map(|session| session.active_io()),
            [0; 2]
        );
        assert_eq!(marked(), [vec![1..3, 5..6], vec![3..4]]);
        let held = memory.lock_user_gpns(AccessType::Write, &gpns).unwrap();
        assert_eq!(
            sessions.each_ref().map(|session| session.held_pages()),
            [3, 1]
        );
        let range = MemoryRange::from_4k_gpn_range;
        assert_eq!(
            sessions.each_ref().map(|session| session.held_ranges()),
            [vec![range(1..3), range(5..6)], vec![range(3..4)]]
        );
        drop(held);
        assert_eq!(marked(), [vec![1..3, 5..6], vec![3..4]]);
    }

    /// The final query must find each I/O, also if it ends on another thread.
    #[test]
    fn io_is_counted_until_it_ends() {
        let backing = LoggedMemory::new();
        let memory = GuestMemory::new("test", backing.clone());
        let session = backing.log.start().unwrap();
        let lock = |gpn| {
            let gpns = [gpn];
            let range = PagedRange::new(0, PAGE_SIZE, &gpns).unwrap();
            let locked = Locked(Vec::new());
            memory.lock_range(AccessType::Write, range, locked).unwrap()
        };
        let mut locks = std::thread::scope(|scope| {
            let threads = [1, 2, 3].map(|gpn| scope.spawn(move || lock(gpn)));
            Vec::from(threads.map(|thread| thread.join().unwrap()))
        });
        while !locks.is_empty() {
            assert_eq!(session.active_io(), locks.len());
            locks.pop();
        }
        assert_eq!(session.active_io(), 0);
        assert_eq!(session.count(), 3);
    }

    /// Threads write while the log starts. The caller of `start` must see each write
    /// that has no mark.
    ///
    /// Only an optimized build is fast enough to find a missing fence. The model in
    /// `tests/write_log_model.rs` always finds it.
    #[test]
    fn start_sees_each_write_without_a_mark() {
        const WRITERS: u64 = 4;
        const END: u64 = u64::MAX;
        fn wait_until(mut done: impl FnMut() -> bool) {
            for attempt in 1_u32.. {
                if done() {
                    return;
                }
                match attempt % 1000 {
                    0 => std::thread::yield_now(),
                    _ => std::hint::spin_loop(),
                }
            }
        }

        let backing = LoggedMemory::new();
        let memory = GuestMemory::new("test", backing.clone());
        let round = AtomicU64::new(0);
        let written = AtomicU64::new(0);
        let mut missed = 0;
        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                let (memory, round, written) = (&memory, &round, &written);
                scope.spawn(move || {
                    let mut value = 0;
                    loop {
                        wait_until(|| round.load(Ordering::Acquire) != value);
                        value = round.load(Ordering::Acquire);
                        if value == END {
                            return;
                        }
                        memory.write_plain(writer * PAGE, &value).unwrap();
                        written.fetch_add(1, Ordering::Release);
                    }
                });
            }
            let start = Instant::now();
            let mut value = 0;
            while start.elapsed() < Duration::from_millis(500) {
                value += 1;
                written.store(0, Ordering::Relaxed);
                round.store(value, Ordering::Release);
                // The writes happen before, during, or after the start.
                for _ in 0..value % 64 {
                    std::hint::spin_loop();
                }
                let session = backing.log.start().unwrap();
                let seen = [0, 1, 2, 3].map(|page| memory.read_plain::<u64>(page * PAGE).unwrap());
                wait_until(|| written.load(Ordering::Acquire) == WRITERS);
                let mut pages = PageBitmap::default();
                session.take(Block::containing(0), &mut pages);
                let writes = seen.into_iter().enumerate();
                missed += writes
                    .filter(|&(page, seen)| seen != value && !pages.contains(page))
                    .count();
            }
            // A failure must not leave the threads behind.
            round.store(END, Ordering::Release);
        });
        assert_eq!(missed, 0);
    }

    #[test]
    fn untracked_users_are_recorded() {
        let backing = LoggedMemory::new();
        let memory = GuestMemory::new("test", backing.clone());
        assert!(backing.log.untracked().users().is_empty());
        // Nobody got access.
        assert!(memory.sharing("no user").is_none());
        let view = memory.subrange(PAGE, PAGE, false).unwrap();
        for user in ["b", "a", "b"] {
            view.full_mapping(user).unwrap();
        }
        assert_eq!(backing.log.untracked().users(), ["a", "b"]);
    }

    #[test]
    fn nothing_else_marks_a_page() {
        check("reads", &[], |memory| {
            memory.read_plain::<u64>(0).unwrap();
            memory.read_at(PAGE, &mut [0; 10]).unwrap();
            memory.probe_gpns(&[2, 3]).unwrap();
            // The start of a lock only makes the page writable.
            let locked = memory.lock_user_gpns(AccessType::Write, &[RETRIES]);
            std::mem::forget(locked.unwrap());
        });
        let backing = LoggedMemory::new();
        let memory = GuestMemory::new("test", backing.clone());
        memory.write_plain(0, &1_u8).unwrap();
        let session = backing.log.start().unwrap();
        assert_eq!(session.count(), 0, "a write before the start");
    }
}
