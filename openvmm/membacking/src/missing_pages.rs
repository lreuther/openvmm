// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! RAM whose content arrives while the VM already uses it.
//!
//! The memory has two mappings in this process:
//!
//! - The *guest view* is the normal mapping. The VM, its devices, and the operating
//!   system use it. It is closed at first, so each access faults.
//! - The *install view* is always accessible. Only the owner of [`MissingPages`]
//!   writes through it.
//!
//! The guest view opens in windows of 2 MiB, at the first access or in the
//! background. An open window can still contain missing pages. An access to one of
//! them requests the page, and waits until its content is installed.
//!
//! These rules prevent wrong content and deadlocks:
//!
//! - Only a page that is not missing is ever opened. From [`MissingPages::activate`]
//!   on, no page is closed again, so pointers of locks stay valid.
//! - A page is claimed before it is written, so a second copy is dropped.
//! - Whoever installs, opens, or requests pages never uses the guest view, and holds
//!   no lock that an accessor can hold while it waits.
//! - If the content will never arrive, the missing pages become errors. They never
//!   show what the memory contained before.

#[cfg(target_os = "linux")]
mod linux;
#[macro_use]
mod states;
#[cfg(windows)]
mod windows;

#[cfg(any(windows, target_os = "linux"))]
use crate::mapping_manager::VaMapper;
use futures::executor::block_on;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::RANGE_PAGES;
use guestmem::page_bitmap::RANGE_WORDS;
use guestmem::page_bitmap::masks;
use guestmem::page_bitmap::ones;
use inspect::Inspect;
use memory_range::MemoryRange;
use parking_lot::Mutex;
use states::PageStates;
use states::Word;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::io;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::atomic::fence;
use std::task::Poll;
use std::task::Waker;
use thiserror::Error;

impl_word!(AtomicU64, fence);

const PAGE_SIZE: u64 = guestmem::PAGE_SIZE as u64;
/// The windows in a block.
const BLOCK_WINDOWS: usize = BLOCK_PAGES / RANGE_PAGES;
/// The threads that open present memory in the background. On Windows, the changes of
/// a mapping exclude each other.
const OPENERS: usize = if cfg!(windows) { 1 } else { 4 };

/// The operations of the operating system on the guest view.
pub(crate) trait GuestView: Send + Sync {
    /// Accesses are possible from now on.
    fn activated(&self, ram: &[MemoryRange]) -> io::Result<()> {
        let _ = ram;
        Ok(())
    }
    /// Lets accesses succeed, and wakes the threads that the operating system lets
    /// wait for the range. Pages of the range can be open already. No page of the
    /// range may be missing, also after a loss: this can open a poisoned page.
    fn open(&self, range: MemoryRange) -> io::Result<()>;
    /// All pages of the range are present, and nothing in it has to fault any more.
    fn release(&self, range: MemoryRange) -> io::Result<()>;
    /// Lets each access to a page fail that is not open, and wakes its waiters.
    fn poison(&self, range: MemoryRange) -> io::Result<()>;
    /// All memory is released, so nobody needs this object any more.
    fn all_released(&self) {}
    /// Nobody handles faults any more. All missing pages are poisoned, and stay so. The
    /// others must be accessible without help from now on.
    fn abandoned(&self, ram: &[MemoryRange]) -> io::Result<()> {
        let _ = ram;
        Ok(())
    }
}

/// Why an operation on missing pages failed.
#[derive(Debug, Error)]
pub enum MissingPagesError {
    /// The range is not a part of the RAM.
    #[error("the range {0} is not a part of the guest memory")]
    NotRam(MemoryRange),
    /// Two records describe the same block.
    #[error("the block at {0:#x} already has a list of missing pages")]
    AlreadyListed(u64),
    /// The content of a page arrived that is present without it.
    #[error("the page at {0:#x} was never missing")]
    NeverMissing(u64),
    /// The function is not possible in this phase.
    #[error("not possible after or before the activation")]
    WrongPhase,
    /// The content was given up.
    #[error("the missing pages are lost")]
    Lost,
    /// The install view cannot be written.
    #[error("the content cannot be written")]
    Write(#[source] GuestMemoryError),
    /// The operating system did not change the mapping.
    #[error("the mapping of {0} cannot be changed")]
    View(MemoryRange, #[source] io::Error),
}

/// What an installation did.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct Installed {
    /// The pages that were missing.
    pub installed: u64,
    /// The pages that were present already.
    pub ignored: u64,
    /// No page is missing any more. Only one caller gets this.
    pub complete: bool,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Inspect)]
enum Phase {
    /// Nobody uses the guest view.
    Closed,
    /// Accesses open pages, or wait.
    Active,
    /// The missing pages will never arrive.
    Lost,
}

/// What an access to the guest view has to do.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum Access {
    /// The page is open now, so repeat the access.
    Retry,
    /// Wait until the page is present.
    Wait,
    /// The page will never arrive, or the access came too early.
    Fail,
}

#[derive(Debug, Default)]
struct Waiters {
    next: u64,
    /// The key is the number of the page, and of the waiter.
    wakers: BTreeMap<(u64, u64), Waker>,
}

/// The counters only grow.
#[derive(Debug, Default, Inspect)]
struct Counters {
    requested: AtomicU64,
    installed: AtomicU64,
    ignored: AtomicU64,
    /// Accesses to missing pages, also repeated ones.
    waits: AtomicU64,
}

/// The missing pages of a VM.
pub(crate) struct Core {
    ram: Vec<MemoryRange>,
    states: PageStates<AtomicU64>,
    /// The missing pages of each block.
    left: Box<[AtomicU64]>,
    total: AtomicU64,
    /// The blocks that somebody opens completely, or has opened.
    releasing: Box<[AtomicBool]>,
    /// The blocks that are completely open.
    released: Box<[AtomicBool]>,
    /// The blocks with RAM that are not completely open.
    closed: AtomicUsize,
    view: Box<dyn GuestView>,
    phase: Mutex<Phase>,
    /// After a loss: no processor accesses the guest view any more.
    poisoning: AtomicBool,
    /// After a loss: all missing pages are poisoned.
    poisoned: AtomicBool,
    waiters: Mutex<Waiters>,
    requests: Mutex<Option<mesh::Sender<MemoryRange>>>,
    counters: Counters,
}

fn page_range(block: Block, pages: Range<usize>) -> MemoryRange {
    let start = block.range().start();
    MemoryRange::new(start + pages.start as u64 * PAGE_SIZE..start + pages.end as u64 * PAGE_SIZE)
}

/// Returns the consecutive bits of a window, relative to the block.
fn runs(window: usize, words: [u64; RANGE_WORDS]) -> impl Iterator<Item = Range<usize>> {
    let mut pages = PageBitmap::default();
    for (index, bits) in words.into_iter().enumerate() {
        pages.insert_word(window * RANGE_WORDS + index, bits);
    }
    pages.runs().collect::<Vec<_>>().into_iter()
}

impl Core {
    /// `ram` is sorted, and `view` is closed for all of it.
    pub fn new(
        ram: Vec<MemoryRange>,
        view: Box<dyn GuestView>,
        requests: mesh::Sender<MemoryRange>,
    ) -> Self {
        let pages = ram.last().map_or(0, |last| last.end() / PAGE_SIZE) as usize;
        let blocks = pages.div_ceil(BLOCK_PAGES);
        let ram = memory_range::flatten_ranges(ram).collect::<Vec<_>>();
        let closed = blocks_of(&ram).count();
        Self {
            ram,
            states: PageStates::new(pages),
            left: (0..blocks).map(|_| AtomicU64::new(0)).collect(),
            total: AtomicU64::new(0),
            releasing: (0..blocks).map(|_| AtomicBool::new(false)).collect(),
            released: (0..blocks).map(|_| AtomicBool::new(false)).collect(),
            closed: AtomicUsize::new(closed),
            view,
            phase: Mutex::new(Phase::Closed),
            poisoning: AtomicBool::new(false),
            poisoned: AtomicBool::new(false),
            waiters: Default::default(),
            requests: Mutex::new(Some(requests)),
            counters: Default::default(),
        }
    }

    fn phase(&self) -> Phase {
        *self.phase.lock()
    }

    fn check_ram(&self, range: MemoryRange) -> Result<(), MissingPagesError> {
        match self.ram.iter().any(|ram| ram.contains(&range)) {
            true => Ok(()),
            false => Err(MissingPagesError::NotRam(range)),
        }
    }

    /// Returns the number of pages that are missing.
    pub fn missing(&self) -> u64 {
        self.total.load(Ordering::Acquire)
    }

    /// Returns whether everything is open, so no access needs this object any more.
    pub fn is_open(&self) -> bool {
        self.closed.load(Ordering::Acquire) == 0
    }

    /// Adds the missing pages of a block. The content can come from another node, so
    /// this checks it.
    pub fn list(&self, block: Block, pages: &PageBitmap) -> Result<(), MissingPagesError> {
        if self.phase() != Phase::Closed {
            return Err(MissingPagesError::WrongPhase);
        }
        for run in pages.runs() {
            self.check_ram(page_range(block, run))?;
        }
        if pages.is_empty() {
            return Ok(());
        }
        self.states
            .list(block, pages)
            .map_err(|_| MissingPagesError::AlreadyListed(block.range().start()))?;
        let count = pages.count() as u64;
        self.left[block.index()].store(count, Ordering::Relaxed);
        self.total.fetch_add(count, Ordering::Release);
        Ok(())
    }

    /// The list is complete. From now on, accesses open pages, or wait.
    pub fn activate(&self) -> Result<(), MissingPagesError> {
        let mut phase = self.phase.lock();
        match *phase {
            Phase::Closed => *phase = Phase::Active,
            Phase::Active => return Err(MissingPagesError::WrongPhase),
            Phase::Lost => return Err(MissingPagesError::Lost),
        }
        drop(phase);
        let all = MemoryRange::new(0..self.ram.last().map_or(0, MemoryRange::end));
        self.view
            .activated(&self.ram)
            .map_err(|error| MissingPagesError::View(all, error))
    }

    /// Opens everything that is present, so that the VM does not have to wait for it.
    /// Several threads can share `next`, the number of the next step.
    ///
    /// This leaves windows with missing pages closed, because an installation is
    /// cheaper there. The installation of the last page opens the block.
    fn open_present_memory(&self, next: &AtomicUsize) -> Result<(), MissingPagesError> {
        let blocks = self.blocks().collect::<Vec<_>>();
        loop {
            let step = next.fetch_add(1, Ordering::Relaxed);
            if self.phase() != Phase::Active {
                break;
            }
            if let Some(&block) = blocks.get(step) {
                self.release(block)?;
                continue;
            }
            let step = step - blocks.len();
            let Some(&block) = blocks.get(step / BLOCK_WINDOWS) else {
                break;
            };
            let window = step % BLOCK_WINDOWS;
            if self.released[block.index()].load(Ordering::Acquire) {
                continue;
            }
            let mut words = window * RANGE_WORDS..(window + 1) * RANGE_WORDS;
            if words.all(|word| self.states.missing(block, word) == 0) {
                self.open_window(block, window)?;
            }
        }
        Ok(())
    }

    /// Writes the content of all pages that are still missing with `write`, which
    /// gets the range, and the offset of its content.
    pub fn install(
        &self,
        range: MemoryRange,
        mut write: impl FnMut(MemoryRange, usize) -> Result<(), GuestMemoryError>,
    ) -> Result<Installed, MissingPagesError> {
        self.check_ram(range)?;
        match self.phase() {
            Phase::Closed => return Err(MissingPagesError::WrongPhase),
            Phase::Active => {}
            Phase::Lost => return Err(MissingPagesError::Lost),
        }
        let mut result = Installed::default();
        for block in Block::covering(range) {
            for (word, bits) in masks(block.pages(range)) {
                let claim = self.states.claim(block, word, bits);
                if claim.unlisted != 0 {
                    let page = word * 64 + claim.unlisted.trailing_zeros() as usize;
                    let page = page_range(block, page..page + 1);
                    return Err(MissingPagesError::NeverMissing(page.start()));
                }
                result.ignored += u64::from((bits & !claim.claimed).count_ones());
                if claim.claimed == 0 {
                    continue;
                }
                let runs = word_runs(word, claim.claimed).map(|run| page_range(block, run));
                let runs = runs.collect::<Vec<_>>();
                for &run in &runs {
                    let offset = (run.start() - range.start()) as usize;
                    write(run, offset).map_err(MissingPagesError::Write)?;
                }
                if self.states.installed(block, word, claim.claimed) {
                    for &run in &runs {
                        self.open(run)?;
                    }
                }
                for &run in &runs {
                    self.wake(run);
                }
                let count = u64::from(claim.claimed.count_ones());
                result.installed += count;
                // The block ends before the VM, so its release is a part of the end.
                if self.left[block.index()].fetch_sub(count, Ordering::AcqRel) == count {
                    self.release(block)?;
                }
                result.complete |= self.total.fetch_sub(count, Ordering::AcqRel) == count;
            }
        }
        let Counters {
            installed, ignored, ..
        } = &self.counters;
        installed.fetch_add(result.installed, Ordering::Relaxed);
        ignored.fetch_add(result.ignored, Ordering::Relaxed);
        Ok(result)
    }

    /// `range` is a part of a block.
    fn open(&self, range: MemoryRange) -> Result<(), MissingPagesError> {
        let block = Block::containing(range.start()).index();
        match self.view.open(range) {
            Ok(()) => Ok(()),
            // Somebody else opens the complete block at the same time.
            Err(_) if self.releasing[block].load(Ordering::Acquire) => Ok(()),
            Err(error) => Err(MissingPagesError::View(range, error)),
        }
    }

    /// Opens a block that has no missing pages, unless this has happened already.
    /// Returns whether it is open now.
    pub fn release(&self, block: Block) -> Result<bool, MissingPagesError> {
        if self.phase() != Phase::Active || self.left[block.index()].load(Ordering::Acquire) != 0 {
            return Ok(false);
        }
        self.releasing[block.index()].store(true, Ordering::Release);
        for &ram in &self.ram {
            let part = ram.intersection(&block.range());
            if !part.is_empty() {
                self.view
                    .release(part)
                    .map_err(|error| MissingPagesError::View(part, error))?;
            }
        }
        // Several threads can release a block, which has no effect.
        if !self.released[block.index()].swap(true, Ordering::AcqRel)
            && self.closed.fetch_sub(1, Ordering::AcqRel) == 1
        {
            self.view.all_released();
        }
        Ok(true)
    }

    /// Opens all present pages of a window, unless somebody else does.
    pub fn open_window(&self, block: Block, window: usize) -> Result<(), MissingPagesError> {
        if self.phase() == Phase::Active && self.states.touch(block, window) {
            self.open_present(block, window)?;
        }
        Ok(())
    }

    /// The caller must have touched the window.
    fn open_present(&self, block: Block, window: usize) -> Result<(), MissingPagesError> {
        let present =
            std::array::from_fn(|index| !self.states.missing(block, window * RANGE_WORDS + index));
        for run in runs(window, present) {
            let run = page_range(block, run);
            for &ram in &self.ram {
                let part = ram.intersection(&run);
                if !part.is_empty() {
                    self.open(part)?;
                }
            }
        }
        Ok(())
    }

    /// Handles an access to the page at `gpa` that faulted.
    ///
    /// Returns `None` if the page is not RAM.
    pub fn access(&self, gpa: u64) -> Option<Result<Access, MissingPagesError>> {
        let page = MemoryRange::new(gpa / PAGE_SIZE * PAGE_SIZE..(gpa / PAGE_SIZE + 1) * PAGE_SIZE);
        self.check_ram(page).ok()?;
        Some(self.access_page(page))
    }

    fn access_page(&self, range: MemoryRange) -> Result<Access, MissingPagesError> {
        let block = Block::containing(range.start());
        let page = block.pages(range).start;
        let is_missing = || self.states.missing(block, page / 64) & (1 << (page % 64)) != 0;
        let phase = self.phase();
        if phase == Phase::Closed {
            return Ok(Access::Fail);
        }
        // The window comes first. Otherwise, an installer could see it closed, and
        // leave the page to somebody who has already looked. This also matters after a
        // loss, because an installation can complete at the same time.
        let first = self.states.touch(block, page / RANGE_PAGES);
        let access = if is_missing() && phase == Phase::Lost {
            Access::Fail
        } else if is_missing() {
            self.counters.waits.fetch_add(1, Ordering::Relaxed);
            if self.states.request(block, page) {
                self.counters.requested.fetch_add(1, Ordering::Relaxed);
                if let Some(requests) = &*self.requests.lock() {
                    requests.send(range);
                }
            }
            Access::Wait
        } else {
            // The others of the window need longer.
            self.open(range)?;
            Access::Retry
        };
        if first {
            self.open_present(block, page / RANGE_PAGES)?;
        }
        Ok(access)
    }

    /// Handles an access of this process that faulted at `address`, or somewhere in
    /// the following `len` bytes. Blocks until it can be repeated. Returns `false` if
    /// a page is lost, and `None` if the address is not RAM.
    pub fn host_fault(&self, address: u64, len: usize) -> Option<Result<bool, MissingPagesError>> {
        let end = address.saturating_add(len.max(1) as u64);
        for page in address / PAGE_SIZE..end.div_ceil(PAGE_SIZE) {
            let gpa = page * PAGE_SIZE;
            match self.access(gpa) {
                Some(Ok(Access::Retry)) => {}
                Some(Ok(Access::Wait)) if block_on(self.wait(gpa)) => {}
                Some(Ok(_)) => return Some(Ok(false)),
                Some(Err(error)) => return Some(Err(error)),
                None if gpa <= address => return None,
                // The repeated access faults there again.
                None => break,
            }
        }
        Some(Ok(true))
    }

    /// Completes when the page at `gpa` is not missing. Returns `false` if it is
    /// lost.
    ///
    /// Only for accesses that the operating system does not let wait.
    pub async fn wait(&self, gpa: u64) -> bool {
        struct Waiter<'a>(&'a Core, u64, Option<u64>);
        impl Drop for Waiter<'_> {
            fn drop(&mut self) {
                if let Some(id) = self.2 {
                    self.0.waiters.lock().wakers.remove(&(self.1, id));
                }
            }
        }
        let number = gpa / PAGE_SIZE;
        let block = Block::containing(gpa);
        let page = (number as usize) % BLOCK_PAGES;
        let mut waiter = Waiter(self, number, None);
        poll_fn(|cx| {
            // Whoever changes the state takes the lock afterwards to wake. So this
            // sees the change, or is in the list before.
            {
                let mut waiters = self.waiters.lock();
                let id = *waiter.2.get_or_insert_with(|| {
                    waiters.next += 1;
                    waiters.next
                });
                waiters.wakers.insert((number, id), cx.waker().clone());
            }
            if self.states.missing(block, page / 64) & (1 << (page % 64)) == 0 {
                return Poll::Ready(true);
            }
            match self.phase() {
                Phase::Lost => Poll::Ready(false),
                _ => Poll::Pending,
            }
        })
        .await
    }

    fn wake(&self, range: MemoryRange) {
        let pages = (range.start() / PAGE_SIZE, 0)..(range.end() / PAGE_SIZE, 0);
        let wakers = {
            let waiters = self.waiters.lock();
            let wakers = waiters.wakers.range(pages);
            wakers.map(|(_, waker)| waker.clone()).collect::<Vec<_>>()
        };
        wakers.into_iter().for_each(Waker::wake);
    }

    /// The missing pages will never arrive. `stop_processors` must make sure that no
    /// processor accesses the guest view any more, without waiting for an accessor.
    ///
    /// Afterwards, nobody waits for a page any more.
    pub fn give_up(&self, stop_processors: impl FnOnce()) -> Result<(), MissingPagesError> {
        let first = {
            let mut phase = self.phase.lock();
            std::mem::replace(&mut *phase, Phase::Lost) != Phase::Lost
        };
        if first {
            *self.requests.lock() = None;
            stop_processors();
            self.poisoning.store(true, Ordering::SeqCst);
        } else if self.poisoned.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut result = Ok(());
        for block in self.blocks() {
            for word in 0..BLOCK_PAGES / 64 {
                for run in word_runs(word, self.states.missing(block, word)) {
                    let range = page_range(block, run);
                    // One failure must not leave the waiters of the other pages.
                    if let Err(error) = self.view.poison(range) {
                        result = Err(MissingPagesError::View(range, error));
                    }
                }
            }
        }
        self.wake(MemoryRange::new(0..u64::MAX / PAGE_SIZE * PAGE_SIZE));
        self.poisoned.store(result.is_ok(), Ordering::Release);
        result
    }

    /// An access waits for a page that is lost. It can have found the page missing before
    /// the poison, and started to wait after it. Then nobody else would end the wait.
    ///
    /// Has no effect before the processors have stopped. The poison follows then.
    #[cfg(target_os = "linux")]
    fn end_wait_for_lost_page(&self, gpa: u64) -> io::Result<()> {
        if !self.poisoning.load(Ordering::SeqCst) {
            return Ok(());
        }
        let page = gpa / PAGE_SIZE * PAGE_SIZE;
        self.view.poison(MemoryRange::new(page..page + PAGE_SIZE))
    }

    /// After a loss, opens all pages that were missing, and have arrived. An installation
    /// at the same time as the poison can leave such a page poisoned.
    fn open_arrived_pages(&self) -> Result<(), MissingPagesError> {
        for block in self.blocks() {
            for word in 0..BLOCK_PAGES / 64 {
                for run in word_runs(word, self.states.arrived(block, word)) {
                    self.open(page_range(block, run))?;
                }
            }
        }
        Ok(())
    }

    /// Returns all blocks with RAM.
    pub fn blocks(&self) -> impl Iterator<Item = Block> {
        blocks_of(&self.ram)
    }
}

/// Returns the blocks that contain a part of the sorted ranges.
fn blocks_of(ram: &[MemoryRange]) -> impl Iterator<Item = Block> + use<> {
    let mut blocks = ram
        .iter()
        .copied()
        .flat_map(Block::covering)
        .collect::<Vec<_>>();
    blocks.dedup();
    blocks.into_iter()
}

/// Returns the consecutive pages of a word, relative to the block.
fn word_runs(word: usize, bits: u64) -> impl Iterator<Item = Range<usize>> {
    let mut rest = bits;
    std::iter::from_fn(move || {
        let start = ones(rest).next()?;
        let len = (!(rest >> start)).trailing_zeros() as usize;
        rest &= !masks(start..start + len).next().map_or(0, |(_, mask)| mask);
        Some(word * 64 + start..word * 64 + start + len)
    })
}

impl Inspect for Core {
    /// Reads only atomic values and short locks, because this must answer while other
    /// requests wait for a page.
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .field("phase", self.phase())
            .field("missing_pages", self.missing())
            .field("waiting_accesses", self.waiters.lock().wakers.len())
            .field("counters", &self.counters);
    }
}

/// How this process handles the faults in its own memory.
pub struct FaultHandling {
    #[cfg(target_os = "linux")]
    uffd: userfaultfd::Userfaultfd,
}

#[cfg(target_os = "linux")]
impl From<userfaultfd::Userfaultfd> for FaultHandling {
    fn from(uffd: userfaultfd::Userfaultfd) -> Self {
        Self { uffd }
    }
}

#[cfg(windows)]
impl FaultHandling {
    /// This needs no permission.
    pub fn new() -> Self {
        Self {}
    }
}

/// The missing pages of the RAM, for the owner of the installation.
///
/// If this is dropped while pages are missing, they are lost. Otherwise, the rest of the
/// memory still opens in the background.
pub struct MissingPages {
    core: Arc<Core>,
    resources: Arc<Resources>,
    /// The next step of the threads that open present memory.
    next: Arc<AtomicUsize>,
}

/// What accesses need until all memory is open.
struct Resources {
    install_view: GuestMemory,
    #[cfg(target_os = "linux")]
    _reader: linux::FaultReader,
}

impl Drop for MissingPages {
    fn drop(&mut self) {
        if self.core.missing() != 0 || self.core.phase() != Phase::Active {
            // The process must not continue with memory whose content is not known.
            let poisoned = self.core.give_up(|| ());
            let opened = poisoned.and_then(|()| {
                self.core.open_arrived_pages()?;
                let ram = &self.core.ram;
                // While the devices end, they can still use other memory.
                self.core.view.abandoned(ram).map_err(|error| {
                    let all = MemoryRange::new(0..ram.last().map_or(0, MemoryRange::end));
                    MissingPagesError::View(all, error)
                })
            });
            if let Err(error) = opened {
                tracing::error!(
                    error = &error as &dyn std::error::Error,
                    "the memory of a lost VM stays closed"
                );
                // Otherwise, old content would be visible, or nobody would handle the
                // accesses.
                std::mem::forget(self.resources.clone());
            }
        } else if let Err(error) = self.core.open_present_memory(&self.next) {
            // Usually, the threads have already done everything.
            tracing::error!(
                error = &error as &dyn std::error::Error,
                "present memory cannot be opened"
            );
        }
    }
}

impl MissingPages {
    /// Closes `ram`, which nobody may have used.
    #[cfg(windows)]
    pub(crate) fn close(
        ram: Vec<MemoryRange>,
        _transparent_hugepages: Vec<MemoryRange>,
        FaultHandling {}: FaultHandling,
        guest: Arc<VaMapper>,
        install: Arc<VaMapper>,
        requests: mesh::Sender<MemoryRange>,
    ) -> io::Result<Self> {
        let view = windows::View::close(Arc::downgrade(&guest), &ram)?;
        let core = Arc::new(Core::new(ram, Box::new(view), requests));
        guest.set_missing_pages(core.clone());
        Ok(Self {
            core,
            resources: Arc::new(Resources {
                install_view: GuestMemory::new("install", install),
            }),
            next: Default::default(),
        })
    }

    /// Closes `ram`, which nobody may have used. The kernel can use huge pages for
    /// `transparent_hugepages` again as soon as nothing is missing there.
    #[cfg(target_os = "linux")]
    pub(crate) fn close(
        ram: Vec<MemoryRange>,
        transparent_hugepages: Vec<MemoryRange>,
        handling: FaultHandling,
        guest: Arc<VaMapper>,
        install: Arc<VaMapper>,
        requests: mesh::Sender<MemoryRange>,
    ) -> io::Result<Self> {
        let install_view = GuestMemory::new("install", install.clone());
        let view =
            linux::View::close(handling.uffd, &guest, &install, &ram, transparent_hugepages)?;
        let start_reader = view.reader();
        let core = Arc::new(Core::new(ram, Box::new(view), requests));
        guest.set_missing_pages(core.clone());
        Ok(Self {
            resources: Arc::new(Resources {
                _reader: start_reader(core.clone())?,
                install_view,
            }),
            core,
            next: Default::default(),
        })
    }

    /// The mapping for everything that arrives before the activation.
    pub fn install_view(&self) -> &GuestMemory {
        &self.resources.install_view
    }

    /// Adds the missing pages of a block. Only before [`Self::activate`].
    pub fn set_missing(&self, block: Block, pages: &PageBitmap) -> Result<(), MissingPagesError> {
        self.core.list(block, pages)
    }

    /// The list is complete. From now on, accesses open pages, or wait.
    pub fn activate(&self) -> Result<(), MissingPagesError> {
        self.core.activate()?;
        for index in 0..OPENERS {
            let (core, next) = (self.core.clone(), self.next.clone());
            let resources = self.resources.clone();
            let thread = std::thread::Builder::new().name(format!("open-memory-{index}"));
            let opener = thread.spawn(move || {
                let _resources = resources;
                if let Err(error) = core.open_present_memory(&next) {
                    tracing::error!(
                        error = &error as &dyn std::error::Error,
                        "present memory cannot be opened"
                    );
                }
            });
            // The first access opens the memory, too.
            if let Err(error) = opener {
                tracing::warn!(
                    error = &error as &dyn std::error::Error,
                    "no thread opens the memory in the background"
                );
            }
        }
        Ok(())
    }

    /// The missing pages will never arrive. `stop_processors` must make sure that no
    /// processor accesses the guest memory any more, without waiting for an accessor.
    ///
    /// Afterwards, nobody waits for a page any more, and accesses to them fail.
    pub fn give_up(&self, stop_processors: impl FnOnce()) -> Result<(), MissingPagesError> {
        self.core.give_up(stop_processors)
    }

    /// Installs pages that are still missing, and drops the others.
    pub fn install(
        &self,
        range: MemoryRange,
        content: &[u8],
    ) -> Result<Installed, MissingPagesError> {
        assert_eq!(range.len(), content.len() as u64);
        self.core.install(range, |part, offset| {
            let content = &content[offset..offset + part.len() as usize];
            self.install_view().write_at(part.start(), content)
        })
    }

    /// Returns the number of missing pages.
    pub fn missing(&self) -> u64 {
        self.core.missing()
    }

    /// Returns whether everything is open, so that no access faults any more.
    pub fn is_open(&self) -> bool {
        self.core.is_open()
    }
}

impl Inspect for MissingPages {
    fn inspect(&self, req: inspect::Request<'_>) {
        self.core.inspect(req);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use test_with_tracing::test;

    const OLD: u64 = 0;
    const NEW: u64 = 1;
    const POISON: u64 = u64::MAX;

    /// The guest view as bits, and the content as one number for each page.
    struct Memory {
        open: Vec<AtomicBool>,
        content: Vec<AtomicU64>,
        released: AtomicUsize,
    }

    impl Memory {
        fn new(pages: usize) -> Arc<Self> {
            Arc::new(Self {
                open: (0..pages).map(|_| AtomicBool::new(false)).collect(),
                content: (0..pages).map(|_| AtomicU64::new(OLD)).collect(),
                released: AtomicUsize::new(0),
            })
        }

        fn write(&self, range: MemoryRange, value: u64) {
            for page in range.start_4k_gpn()..range.end_4k_gpn() {
                self.content[page as usize].store(value, Ordering::Relaxed);
            }
        }
    }

    struct View(Arc<Memory>);

    impl GuestView for View {
        fn open(&self, range: MemoryRange) -> io::Result<()> {
            for page in range.start_4k_gpn()..range.end_4k_gpn() {
                let page = page as usize;
                if self.0.content[page].load(Ordering::Acquire) != POISON {
                    self.0.open[page].store(true, Ordering::Release);
                }
            }
            Ok(())
        }

        fn release(&self, range: MemoryRange) -> io::Result<()> {
            self.0.released.fetch_add(1, Ordering::Relaxed);
            self.open(range)
        }

        fn poison(&self, range: MemoryRange) -> io::Result<()> {
            self.0.write(range, POISON);
            Ok(())
        }
    }

    fn pages(range: Range<usize>) -> MemoryRange {
        MemoryRange::from_4k_gpn_range(range.start as u64..range.end as u64)
    }

    fn bitmap(pages: impl IntoIterator<Item = usize>) -> PageBitmap {
        let mut bitmap = PageBitmap::default();
        pages
            .into_iter()
            .for_each(|page| bitmap.insert(page..page + 1));
        bitmap
    }

    fn block() -> Block {
        Block::containing(0)
    }

    fn core(ram: &[Range<usize>]) -> (Core, Arc<Memory>, mesh::Receiver<MemoryRange>) {
        let memory = Memory::new(ram.last().unwrap().end);
        let (send, requests) = mesh::channel();
        let ram = ram.iter().cloned().map(pages).collect();
        (
            Core::new(ram, Box::new(View(memory.clone())), send),
            memory,
            requests,
        )
    }

    fn install(core: &Core, memory: &Memory, range: Range<usize>) -> Installed {
        let result = core.install(pages(range), |range, _| {
            memory.write(range, NEW);
            Ok(())
        });
        result.unwrap()
    }

    #[test]
    fn runs_of_a_word() {
        for (bits, expected) in [
            (0, vec![]),
            (!0, vec![64..128]),
            (1, vec![64..65]),
            (1 << 63, vec![127..128]),
            (0b1101 | 0b11 << 62, vec![64..65, 66..68, 126..128]),
        ] {
            assert_eq!(word_runs(1, bits).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn access_opens_the_window_except_for_missing_pages() {
        // The RAM ends in the second window.
        let (core, memory, mut requests) = core(&[0..700]);
        core.list(block(), &bitmap([3, 600])).unwrap();
        // Nobody may use the memory yet.
        assert_eq!(core.access(0).unwrap().unwrap(), Access::Fail);
        core.activate().unwrap();
        assert_eq!(core.access(5 * PAGE_SIZE).unwrap().unwrap(), Access::Retry);
        let open = || {
            let open = memory.open.iter().enumerate();
            open.filter(|(_, open)| open.load(Ordering::Relaxed))
                .map(|(page, _)| page)
                .collect::<Vec<_>>()
        };
        let expected = (0..512).filter(|&page| page != 3).collect::<Vec<_>>();
        assert_eq!(open(), expected);
        assert!(requests.try_recv().is_err());
        // Each page is requested once.
        for _ in 0..2 {
            assert_eq!(core.access(3 * PAGE_SIZE).unwrap().unwrap(), Access::Wait);
        }
        assert_eq!(requests.try_recv().unwrap(), pages(3..4));
        assert!(requests.try_recv().is_err());
        let mut wait = Box::pin(core.wait(3 * PAGE_SIZE));
        assert!(wait.as_mut().now_or_never().is_none());

        let expected = Installed {
            installed: 1,
            ignored: 0,
            complete: false,
        };
        assert_eq!(install(&core, &memory, 3..4), expected);
        assert!(memory.open[3].load(Ordering::Relaxed));
        assert_eq!(wait.now_or_never(), Some(true));
        assert!(core.waiters.lock().wakers.is_empty());
        // The other missing page is in a closed window.
        assert!(!core.release(block()).unwrap());
        assert!(!core.is_open());
        assert!(install(&core, &memory, 600..601).complete);
        assert_eq!(open().len(), 700);
        assert!(core.is_open());
        assert_eq!(memory.released.load(Ordering::Relaxed), 1);
        // MMIO is not handled here.
        assert!(core.access(700 * PAGE_SIZE).is_none());
    }

    #[test]
    fn late_copy_does_not_replace_a_write() {
        let (core, memory, _requests) = core(&[0..512]);
        core.list(block(), &bitmap(10..20)).unwrap();
        core.activate().unwrap();
        assert_eq!(install(&core, &memory, 12..15).installed, 3);
        memory.write(pages(13..14), 7);
        let expected = Installed {
            installed: 7,
            ignored: 3,
            complete: true,
        };
        assert_eq!(install(&core, &memory, 10..20), expected);
        assert_eq!(memory.content[13].load(Ordering::Relaxed), 7);
    }

    #[test]
    fn invalid_data_of_the_other_node_is_rejected() {
        let (core, memory, _requests) = core(&[0..100, 200..512]);
        let error = core.list(block(), &bitmap([99, 100])).unwrap_err();
        assert!(matches!(error, MissingPagesError::NotRam(_)), "{error}");
        core.list(block(), &bitmap([1])).unwrap();
        let error = core.list(block(), &bitmap([2])).unwrap_err();
        assert!(
            matches!(error, MissingPagesError::AlreadyListed(0)),
            "{error}"
        );
        let write = |_: MemoryRange, _: usize| panic!("nothing may be written");
        let error = core.install(pages(1..2), write).unwrap_err();
        assert!(matches!(error, MissingPagesError::WrongPhase), "{error}");
        core.activate().unwrap();
        for range in [90..110, 511..513] {
            let error = core.install(pages(range), write).unwrap_err();
            assert!(matches!(error, MissingPagesError::NotRam(_)), "{error}");
        }
        let error = core.install(pages(1..3), write).unwrap_err();
        assert!(
            matches!(error, MissingPagesError::NeverMissing(0x2000)),
            "{error}"
        );
        assert_eq!(memory.content[1].load(Ordering::Relaxed), OLD);
    }

    #[test]
    fn loss_never_shows_old_content() {
        let (core, memory, _requests) = core(&[0..1024]);
        core.list(block(), &bitmap([1, 2, 600])).unwrap();
        core.activate().unwrap();
        assert_eq!(core.access(PAGE_SIZE).unwrap().unwrap(), Access::Wait);
        install(&core, &memory, 2..3);
        let mut wait = Box::pin(core.wait(PAGE_SIZE));
        assert!(wait.as_mut().now_or_never().is_none());
        let stopped = AtomicBool::new(false);
        core.give_up(|| {
            // A processor that continues would see the poisoned page.
            assert_eq!(memory.content[1].load(Ordering::Relaxed), OLD);
            stopped.store(true, Ordering::Relaxed);
        })
        .unwrap();
        assert!(stopped.into_inner());
        assert_eq!(wait.now_or_never(), Some(false));
        for page in [1, 600] {
            let access = core.access(page * PAGE_SIZE).unwrap().unwrap();
            assert_eq!(access, Access::Fail);
            assert!(!memory.open[page as usize].load(Ordering::Relaxed));
        }
        // The other pages stay usable, so that the units can end.
        assert_eq!(
            core.access(700 * PAGE_SIZE).unwrap().unwrap(),
            Access::Retry
        );
        assert!(core.install(pages(1..2), |_, _| Ok(())).is_err());
    }

    /// Several threads install, open, and access all pages in different orders. Each
    /// access checks the content.
    #[test]
    fn races_never_show_old_content() {
        const PAGES: usize = 4 * RANGE_PAGES;
        const ACCESSORS: usize = 4;
        for round in 0..20_usize {
            let (core, memory, _requests) = core(&[0..PAGES]);
            let is_missing = |page: usize| !(page * 7 + round).is_multiple_of(3);
            for page in (0..PAGES).filter(|&page| !is_missing(page)) {
                memory.write(pages(page..page + 1), NEW);
            }
            core.list(
                block(),
                &bitmap((0..PAGES).filter(|&page| is_missing(page))),
            )
            .unwrap();
            core.activate().unwrap();
            let complete = AtomicUsize::new(0);
            // Visits each page once, because the step has no common factor with 2.
            let order = |seed: usize| (0..PAGES).map(move |i| (i * (2 * seed + 1) + seed) % PAGES);
            std::thread::scope(|scope| {
                for accessor in 0..ACCESSORS {
                    let (core, memory) = (&core, &memory);
                    scope.spawn(move || {
                        for page in order(round * 31 + accessor * 100) {
                            while !memory.open[page].load(Ordering::Acquire) {
                                let gpa = page as u64 * PAGE_SIZE;
                                match core.access(gpa).unwrap().unwrap() {
                                    Access::Retry => {
                                        assert!(memory.open[page].load(Ordering::Acquire));
                                    }
                                    Access::Wait => assert!(block_on(core.wait(gpa))),
                                    Access::Fail => panic!("nothing is lost"),
                                }
                            }
                            // Each access increments the number, so a late copy is visible.
                            let content = memory.content[page].fetch_add(1, Ordering::Relaxed);
                            assert_ne!(content, OLD, "page {page}");
                        }
                    });
                }
                // Each installer sends each page, as a request and the background can.
                for installer in 0..2 {
                    let (core, memory, complete) = (&core, &memory, &complete);
                    scope.spawn(move || {
                        for page in order(round * 17 + installer * 1000) {
                            if is_missing(page) && install(core, memory, page..page + 1).complete {
                                complete.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    });
                }
                let core = &core;
                scope.spawn(move || {
                    (0..4).for_each(|window| core.open_window(block(), window).unwrap());
                });
            });
            assert_eq!(complete.into_inner(), 1);
            assert_eq!(core.missing(), 0);
            for (page, content) in memory.content.iter().enumerate() {
                let content = content.load(Ordering::Relaxed);
                assert_eq!(content, NEW + ACCESSORS as u64, "page {page}");
            }
        }
    }
}

/// The guest view of the operating system. The accesses by the kernel and by a VM need
/// a permission on Linux, so other tests cover them.
#[cfg(all(test, any(windows, target_os = "linux")))]
mod view_tests {
    use super::*;
    use crate::GuestMemoryBuilder;
    use crate::GuestMemoryManager;
    use crate::RamBackingRequest;
    use pal_async::async_test;
    use std::sync::Barrier;
    use std::time::Duration;
    use std::time::Instant;
    use test_with_tracing::test;

    fn handling() -> FaultHandling {
        cfg_select! {
            windows => FaultHandling::new(),
            _ => userfaultfd::Userfaultfd::new_for_user_mode().unwrap().into(),
        }
    }

    const PAGES: u64 = 3 * RANGE_PAGES as u64;

    struct Test {
        guest: GuestMemory,
        missing: MissingPages,
        requests: Mutex<mesh::Receiver<MemoryRange>>,
        _manager: GuestMemoryManager,
    }

    fn page(page: u64) -> MemoryRange {
        MemoryRange::from_4k_gpn_range(page..page + 1)
    }

    fn block(page: u64) -> Block {
        Block::containing(page * PAGE_SIZE)
    }

    impl Test {
        /// All pages contain an old number, except for the last one, which nobody has
        /// written.
        async fn new() -> Self {
            let ram = vec![MemoryRange::from_4k_gpn_range(0..PAGES)];
            // With this, the memory starts as soft large pages on Windows.
            let builder = GuestMemoryBuilder::new()
                .supports_memory_fault_resolution(cfg!(windows))
                .add_backing(RamBackingRequest::new(ram.clone()).transparent_hugepages(true));
            let manager = builder.build(PAGES * PAGE_SIZE).await.unwrap();
            let closable = manager.closable_ram().unwrap();
            let (missing, requests) = closable.close(ram, handling()).await.unwrap();
            // The next migration of the VM must know who can change its memory.
            assert_eq!(manager.untracked_access().users(), [""; 0]);
            for page in 0..PAGES - 1 {
                missing
                    .install_view()
                    .write_plain(page * PAGE_SIZE, &1_u64)
                    .unwrap();
            }
            Self {
                guest: manager.client().guest_memory().await.unwrap(),
                missing,
                requests: Mutex::new(requests),
                _manager: manager,
            }
        }

        fn list(&self, pages: impl IntoIterator<Item = usize>) {
            let mut bitmap = PageBitmap::default();
            pages
                .into_iter()
                .for_each(|page| bitmap.insert(page..page + 1));
            self.missing
                .set_missing(Block::containing(0), &bitmap)
                .unwrap();
        }

        fn read(&self, page: u64) -> Result<u64, GuestMemoryError> {
            self.guest.read_plain::<u64>(page * PAGE_SIZE)
        }

        /// Waits until somebody waits for `count` pages.
        fn requested(&self, count: usize) -> Vec<MemoryRange> {
            let start = Instant::now();
            let mut requested = Vec::new();
            while requested.len() < count {
                assert!(start.elapsed() < Duration::from_secs(5), "{requested:?}");
                requested.extend(self.requests.lock().try_recv().ok());
                std::thread::yield_now();
            }
            requested.sort();
            requested
        }

        fn install(&self, number: u64) -> Installed {
            let mut content = vec![0; PAGE_SIZE as usize];
            content[0] = 2;
            self.missing.install(page(number), &content).unwrap()
        }
    }

    #[async_test]
    async fn accesses_wait_for_missing_pages_only() {
        let test = Test::new().await;
        test.list([5, 700]);
        test.missing.activate().unwrap();
        assert_eq!(test.read(4).unwrap(), 1);
        // The memory object does not contain this page.
        assert_eq!(test.read(PAGES - 1).unwrap(), 0);
        std::thread::scope(|scope| {
            let read = scope.spawn(|| test.read(5));
            // A lock touches its pages, too.
            let lock = scope.spawn(|| {
                test.guest
                    .lock_user_gpns(guestmem::AccessType::Write, &[700])
                    .map(drop)
            });
            assert_eq!(test.requested(2), [page(5), page(700)]);
            assert!(!read.is_finished() && !lock.is_finished());
            assert!(!test.install(5).complete);
            assert_eq!(read.join().unwrap().unwrap(), 2);
            assert!(!lock.is_finished() && !test.missing.is_open());
            assert!(test.install(700).complete);
            lock.join().unwrap().unwrap();
        });
        assert!(test.missing.is_open());
        assert_eq!(test.read(700).unwrap(), 2);
    }

    #[async_test]
    async fn everything_opens_without_missing_pages() {
        let test = Test::new().await;
        test.missing.activate().unwrap();
        let start = Instant::now();
        while !test.missing.is_open() {
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::yield_now();
        }
        let pages = (0..PAGES).map(|page| test.read(page).unwrap());
        assert!(pages.eq((0..PAGES).map(|page| u64::from(page != PAGES - 1))));
    }

    /// The owner does not wait until everything is open.
    #[async_test]
    async fn memory_stays_usable_after_the_last_installation() {
        let Test {
            guest,
            missing,
            requests: _requests,
            _manager,
        } = Test::new().await;
        let mut bitmap = PageBitmap::default();
        bitmap.insert(5..6);
        missing.set_missing(Block::containing(0), &bitmap).unwrap();
        missing.activate().unwrap();
        assert!(
            missing
                .install(page(5), &[2; PAGE_SIZE as usize])
                .unwrap()
                .complete
        );
        let resources = Arc::downgrade(&missing.resources);
        drop(missing);
        let content = |page| match page {
            5 => 0x0202_0202_0202_0202,
            page => u64::from(page != PAGES - 1),
        };
        for page in 0..PAGES {
            let number = guest.read_plain::<u64>(page * PAGE_SIZE).unwrap();
            assert_eq!(number, content(page));
        }
        let start = Instant::now();
        while resources.strong_count() != 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::yield_now();
        }
    }

    #[async_test]
    async fn loss_ends_all_waits_without_old_content() {
        let test = Test::new().await;
        test.list([5, 6, 700]);
        test.missing.activate().unwrap();
        std::thread::scope(|scope| {
            let read = scope.spawn(|| test.read(5));
            assert_eq!(test.requested(1), [page(5)]);
            test.missing
                .give_up(|| assert!(!read.is_finished()))
                .unwrap();
            read.join().unwrap().unwrap_err();
        });
        for page in [5, 6, 700] {
            test.read(page).unwrap_err();
        }
        // The devices can still use the other pages while they end, also in a window that
        // nobody has used.
        for page in [0, 7] {
            assert_eq!(test.read(page).unwrap(), 1);
        }
        let Test {
            guest,
            missing,
            requests: _requests,
            _manager,
        } = test;
        drop(missing);
        let read = |page| guest.read_plain::<u64>(page * PAGE_SIZE);
        for page in [5, 6, 700] {
            read(page).unwrap_err();
        }
        for page in [4, 699, 1000, 1500] {
            assert_eq!(read(page).unwrap(), 1);
        }
    }

    /// Each access ends, whenever it starts, and also if the page arrives at this time.
    #[async_test]
    async fn accesses_end_during_a_loss() {
        const COUNT: u64 = 64;
        for round in 0..150 {
            let test = Test::new().await;
            test.list(0..COUNT as usize);
            test.missing.activate().unwrap();
            let start = Barrier::new(6);
            // The page that each reader accesses now, or `COUNT`.
            let current = [const { AtomicU64::new(0) }; 4];
            let missing = Mutex::new(Some(test.missing));
            let guest = &test.guest;
            let read = |page| guest.read_plain::<u64>(page * PAGE_SIZE);
            let stranded = std::thread::scope(|scope| {
                for (reader, current) in (0..).zip(&current) {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        for page in (reader..COUNT).step_by(3) {
                            current.store(page, Ordering::Relaxed);
                            assert_ne!(read(page).ok(), Some(OLD_CONTENT));
                        }
                        current.store(COUNT, Ordering::Relaxed);
                    });
                }
                let missing_pages = missing.lock().take().unwrap();
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        start.wait();
                        for page in 0..COUNT {
                            let content = [2; PAGE_SIZE as usize];
                            if missing_pages.install(self::page(page), &content).is_err() {
                                break;
                            }
                        }
                    });
                    start.wait();
                    // In the last rounds, the memory is often complete at this time.
                    std::thread::sleep(Duration::from_micros(round * 7));
                    missing_pages.give_up(|| ()).unwrap();
                });
                // Each access must end before the drop, which would end the waits that nobody else
                // has ended.
                let time = Instant::now();
                let stranded = || {
                    let pages = current.iter().map(|page| page.load(Ordering::Relaxed));
                    pages.filter(|&page| page != COUNT).collect::<Vec<_>>()
                };
                while !stranded().is_empty() && time.elapsed() < LIMIT {
                    std::thread::yield_now();
                }
                let states = stranded().into_iter().map(|page| {
                    let word = missing_pages.core.states.missing(self::block(page), 0);
                    (page, word & (1 << page) != 0)
                });
                let states = states.collect::<Vec<_>>();
                drop(missing_pages);
                states
            });
            let text = "accesses to these pages, which are missing or not, did not end";
            assert_eq!(stranded, [], "round {round}: {text}");
            // Afterwards, nobody handles the faults any more.
            let (send, recv) = std::sync::mpsc::channel();
            let guest = test.guest.clone();
            std::thread::spawn(move || {
                let read = |page| guest.read_plain::<u64>(page * PAGE_SIZE);
                let old = (0..COUNT).any(|page| read(page).ok() == Some(OLD_CONTENT));
                let _ = send.send(old);
            });
            assert_eq!(recv.recv_timeout(LIMIT), Ok(false), "round {round}");
        }
    }

    /// Reads the number of a page on another thread. Fails if this does not end.
    fn read_in_time(guest: &GuestMemory, page: u64) -> Option<u64> {
        let (send, recv) = std::sync::mpsc::channel();
        let guest = guest.clone();
        std::thread::spawn(move || {
            let _ = send.send(guest.read_plain::<u64>(page * PAGE_SIZE).ok());
        });
        recv.recv_timeout(LIMIT).expect("the access does not end")
    }

    /// The page is poisoned while its content arrives, and nobody opens its window.
    #[async_test]
    async fn page_that_arrives_during_the_poison_is_usable() {
        let test = Test::new().await;
        test.list([5, 700]);
        test.missing.activate().unwrap();
        let missing = &test.missing;
        let installed = missing.core.install(page(5), |part, _| {
            missing.give_up(|| ()).unwrap();
            missing.install_view().write_plain(part.start(), &2_u64)
        });
        assert_eq!(installed.unwrap().installed, 1);
        // Afterwards, nobody handles the faults any more.
        drop(test.missing);
        assert_eq!(read_in_time(&test.guest, 5), Some(2));
        assert_eq!(read_in_time(&test.guest, 700), None);
    }

    /// The page arrives after an access learned that it is lost, and before the poison.
    #[async_test]
    async fn access_to_a_page_that_arrives_during_a_loss_ends() {
        let test = Test::new().await;
        test.list([5, 700]);
        test.missing.activate().unwrap();
        let (missing, guest) = (&test.missing, &test.guest);
        let (claimed, is_claimed) = std::sync::mpsc::channel();
        let (proceed, can_proceed) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let install = scope.spawn(move || {
                missing.core.install(page(5), |part, _| {
                    claimed.send(()).unwrap();
                    can_proceed.recv().unwrap();
                    missing.install_view().write_plain(part.start(), &2_u64)
                })
            });
            is_claimed.recv().unwrap();
            let mut access = None;
            missing
                .give_up(|| {
                    access = Some(std::thread::spawn({
                        let guest = guest.clone();
                        move || read_in_time(&guest, 5)
                    }));
                    // Until the access waits.
                    std::thread::sleep(Duration::from_millis(100));
                    proceed.send(()).unwrap();
                    install.join().unwrap().unwrap();
                })
                .unwrap();
            let number = access.unwrap().join().unwrap();
            // On Windows, the access has already failed.
            assert_eq!(number, (!cfg!(windows)).then_some(2));
        });
    }

    /// An access that takes longer than this never ends by itself.
    ///
    /// Linux writes a message for each access to a lost page. On a slow console, one of the
    /// threads writes the messages of all processes, which can take seconds.
    const LIMIT: Duration = Duration::from_secs(30);
    /// What [`Test`] writes before the activation.
    const OLD_CONTENT: u64 = 1;

    /// The kernel removes the page tables of a mapping when it uses a huge page for its
    /// memory.
    #[cfg(target_os = "linux")]
    #[async_test]
    async fn huge_pages_do_not_show_lost_pages() {
        let test = Test::new().await;
        test.list([5, 700]);
        test.missing.activate().unwrap();
        // Everything else is present, so the kernel could use huge pages.
        for page in (0..1024).filter(|page| ![5, 700].contains(page)) {
            assert_eq!(test.read(page).unwrap(), OLD_CONTENT);
        }
        test.missing.give_up(|| ()).unwrap();
        for memory in [test.missing.install_view(), &test.guest] {
            let (address, _) = memory.full_mapping("test").unwrap();
            let len = 2 * RANGE_PAGES * PAGE_SIZE as usize;
            // SAFETY: this does not change the content of the memory.
            let result = unsafe { libc::madvise(address.cast(), len, libc::MADV_COLLAPSE) };
            tracing::info!(result, error = ?io::Error::last_os_error(), "collapse");
        }
        for page in [5, 700] {
            test.read(page).unwrap_err();
        }
        drop(test.missing);
        for page in [5, 700] {
            let content = test.guest.read_plain::<u64>(page * PAGE_SIZE);
            content.unwrap_err();
        }
    }

    #[async_test]
    async fn private_memory_is_rejected() {
        let ram = vec![MemoryRange::from_4k_gpn_range(0..PAGES)];
        let backing = RamBackingRequest::new(ram.clone()).private_memory(true);
        let builder = GuestMemoryBuilder::new().add_backing(backing);
        let manager = builder.build(PAGES * PAGE_SIZE).await.unwrap();
        assert!(manager.closable_ram().is_err());
    }
}
