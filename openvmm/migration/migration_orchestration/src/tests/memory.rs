// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Guest memory that knows which pages changed.

use crate::ClosableMemory;
use crate::CollectedPages;
use crate::MemoryChanges;
use crate::MemoryTracking;
use crate::PassEstimate;
use crate::TrackingError;
use crate::gate::Gate;
use futures::executor::block_on;
use guestmem::AlignedHeapMemory;
use guestmem::GuestMemory;
use guestmem::page_bitmap::Block;
use memory_range::MemoryRange;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorReason;
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::ThreadId;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::Estimate;
use virt::dirty_tracking::FinalQuery;
use vmcore::migration::PendingIoAfterStop;

/// The largest number of pages in a message.
const GROUP: usize = 512;

/// All writes to this memory are known. A migration sends only changed pages, so a
/// lost one is missing at the destination.
pub struct TestMemory {
    ram: Vec<MemoryRange>,
    memory: GuestMemory,
    state: Mutex<State>,
    /// Only for [`TestMemory::closable`], and until somebody takes it.
    closable: Mutex<Option<Box<dyn ClosableMemory>>>,
    /// The installation of missing pages waits while this is set.
    pub installs_wait: Arc<AtomicBool>,
    /// The owner of the memory.
    _manager: Option<Box<dyn Send + Sync>>,
}

/// What happens to the tracking.
#[derive(Default)]
pub struct State {
    /// The changed pages. `None` if nobody tracks them.
    pub changed: Option<BTreeSet<u64>>,
    /// How often the tracking started.
    pub starts: usize,
    /// The start waits for this gate, or for the end of the VM.
    pub start: Option<Arc<Gate>>,
    pub is_starting: bool,
    /// A query fails after this number of queries.
    pub fails_after: Option<usize>,
    /// The threads of each pass. The last one is the final pass.
    pub threads: Vec<HashSet<ThreadId>>,
    /// The estimates only contain the number of ranges with changes.
    pub only_ranges: bool,
    /// The changed pages at the start of each pass.
    pub rest: Vec<usize>,
    /// The guest changes these pages again directly after somebody has collected
    /// them, i.e. as fast as possible.
    pub rewritten: BTreeSet<u64>,
    /// The restore of the VM accesses these pages.
    pub restored: BTreeSet<u64>,
}

impl TestMemory {
    pub fn new(ram: &[MemoryRange]) -> Arc<Self> {
        // Each block has its own allocation, because the RAM can have large gaps.
        let last = ram.last().unwrap().end() - 1;
        let blocks = Block::covering(MemoryRange::new(0..(last + 1).next_multiple_of(4096)));
        let blocks = blocks.map(|block| {
            let pages = ram.iter().map(|&ram| block.pages(ram).end);
            let size = pages.max().unwrap() * 4096;
            (size != 0).then(|| AlignedHeapMemory::new(size))
        });
        let blocks = blocks.collect::<Vec<_>>();
        Arc::new(Self {
            ram: ram.to_vec(),
            memory: GuestMemory::new_multi_region("test", 1 << 30, blocks).unwrap(),
            state: Default::default(),
            closable: Default::default(),
            installs_wait: Default::default(),
            _manager: None,
        })
    }

    /// Returns the memory of a real VM. An access to a page waits until its content has
    /// arrived.
    #[cfg(any(windows, target_os = "linux"))]
    pub fn closable(ram: &[MemoryRange]) -> Arc<Self> {
        let backing = membacking::RamBackingRequest::new(ram.to_vec());
        let builder = membacking::GuestMemoryBuilder::new().add_backing(backing);
        let end = ram.last().unwrap().end();
        let (manager, memory) = block_on(async {
            let manager = builder.build(end).await.unwrap();
            let memory = manager.client().guest_memory().await.unwrap();
            (manager, memory)
        });
        let installs_wait = Arc::new(AtomicBool::new(false));
        let closable = real::Closable {
            memory: manager.closable_ram().unwrap(),
            ram: ram.to_vec(),
            installs_wait: installs_wait.clone(),
        };
        Arc::new(Self {
            ram: ram.to_vec(),
            memory,
            state: Default::default(),
            closable: Mutex::new(Some(Box::new(closable))),
            installs_wait,
            _manager: Some(Box::new(Mutex::new(manager))),
        })
    }

    pub fn take_closable(&self) -> Option<Box<dyn ClosableMemory>> {
        self.closable.lock().take()
    }

    pub fn guest_memory(&self) -> &GuestMemory {
        &self.memory
    }

    pub fn state(&self) -> parking_lot::MutexGuard<'_, State> {
        self.state.lock()
    }

    /// Changes a page. The mark follows the write.
    pub fn write(&self, gpa: u64, value: u64) {
        self.memory.write_plain(gpa, &value).unwrap();
        if let Some(changed) = &mut self.state.lock().changed {
            changed.insert(gpa / 4096);
        }
    }

    pub fn pages(&self) -> impl Iterator<Item = u64> {
        let pages = self.ram.iter();
        pages.flat_map(|ram| ram.start_4k_gpn()..ram.end_4k_gpn())
    }

    /// Returns the first word of each page.
    pub fn content(&self) -> Vec<u64> {
        let read = |page| self.memory.read_plain(page * 4096).unwrap();
        self.pages().map(read).collect()
    }
}

impl MemoryTracking for Arc<TestMemory> {
    fn capabilities(&self) -> Option<DirtyTrackingCapabilities> {
        Some(DirtyTrackingCapabilities {
            processors: true,
            devices: true,
            parallel_queries: true,
            final_query: FinalQuery::Ranges,
        })
    }

    fn start(&self, _vm_runs: bool) -> Result<Box<dyn MemoryChanges>, MigrationError> {
        let gate = {
            let mut state = self.state();
            state.is_starting = true;
            state.start.clone()
        };
        if let Some(gate) = gate {
            block_on(gate.wait());
        }
        let mut state = self.state();
        state.starts += 1;
        state.threads.clear();
        state.rest.clear();
        if state.fails_after == Some(0) {
            let reason = MigrationErrorReason::UnsupportedVm;
            return Err(MigrationError::new(reason, None, "no tracking"));
        }
        assert!(state.changed.is_none(), "only one user");
        state.changed = Some(self.pages().collect());
        Ok(Box::new(Changes(self.clone())))
    }

    fn vm_ends(&self) {
        if let Some(gate) = &self.state().start {
            gate.open();
        }
    }
}

/// The missing pages of a real VM.
#[cfg(any(windows, target_os = "linux"))]
mod real {
    use crate::ClosableMemory;
    use crate::ClosedMemory;
    use crate::InstalledPages;
    use crate::MissingPages;
    use crate::MissingPagesError;
    use futures::future::BoxFuture;
    use guestmem::GuestMemory;
    use guestmem::page_bitmap::Block;
    use guestmem::page_bitmap::PageBitmap;
    use memory_range::MemoryRange;
    use openvmm_defs::migration::MigrationError;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    pub struct Closable {
        pub memory: membacking::ClosableRam,
        pub ram: Vec<MemoryRange>,
        pub installs_wait: Arc<AtomicBool>,
    }

    impl ClosableMemory for Closable {
        fn installation_rate(&self) -> u64 {
            0
        }

        fn close(self: Box<Self>) -> BoxFuture<'static, Result<ClosedMemory, MigrationError>> {
            let handling = cfg_select! {
                windows => membacking::FaultHandling::new(),
                _ => userfaultfd::Userfaultfd::new_for_user_mode().unwrap().into(),
            };
            Box::pin(async move {
                let (pages, requests) = self.memory.close(self.ram, handling).await.unwrap();
                Ok(ClosedMemory {
                    pages: Arc::new(Real(pages, self.installs_wait)),
                    requests,
                })
            })
        }
    }

    struct Real(membacking::MissingPages, Arc<AtomicBool>);

    fn failed(error: membacking::MissingPagesError) -> MissingPagesError {
        MissingPagesError::Invalid(error.into())
    }

    impl MissingPages for Real {
        fn install_view(&self) -> &GuestMemory {
            self.0.install_view()
        }

        fn set_missing(&self, block: Block, pages: &PageBitmap) -> Result<(), MissingPagesError> {
            self.0.set_missing(block, pages).map_err(failed)
        }

        fn activate(&self) -> Result<(), MissingPagesError> {
            self.0.activate().map_err(failed)
        }

        fn install(
            &self,
            range: MemoryRange,
            content: &[u8],
        ) -> Result<InstalledPages, MissingPagesError> {
            while self.1.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            let installed = self.0.install(range, content).map_err(failed)?;
            Ok(InstalledPages {
                installed: installed.installed,
                complete: installed.complete,
            })
        }

        fn give_up(&self) -> Result<(), MissingPagesError> {
            self.0.give_up(|| ()).unwrap();
            Ok(())
        }
    }
}

struct Changes(Arc<TestMemory>);

impl Drop for Changes {
    fn drop(&mut self) {
        self.0.state().changed = None;
    }
}

impl Changes {
    fn pages(
        &self,
        block: Block,
        is_final: bool,
    ) -> Result<Box<dyn CollectedPages + '_>, TrackingError> {
        let mut state = self.0.state();
        if let Some(queries) = &mut state.fails_after {
            *queries -= 1;
            if *queries == 0 {
                state.fails_after = None;
                return Err("the query failed".into());
            }
        }
        let thread = std::thread::current().id();
        state.threads.last_mut().unwrap().insert(thread);
        let range = block.range();
        let changed = state.changed.as_mut().unwrap();
        let after = changed.split_off(&range.start_4k_gpn());
        let (pages, after) = after
            .into_iter()
            .partition::<BTreeSet<_>, _>(|&page| page < range.end_4k_gpn());
        changed.extend(after);
        if !is_final {
            let State {
                changed, rewritten, ..
            } = &mut *state;
            let again = rewritten.intersection(&pages);
            changed.as_mut().unwrap().extend(again);
        }
        Ok(Box::new(Pages(&self.0, pages)))
    }

    fn new_pass(&self) -> usize {
        let mut state = self.0.state();
        let rest = state.changed.as_ref().unwrap().len();
        state.threads.push(HashSet::new());
        state.rest.push(rest);
        rest
    }
}

impl MemoryChanges for Changes {
    fn refresh(&self) -> Result<PassEstimate, TrackingError> {
        let pages = self.new_pass() as u64;
        let state = self.0.state();
        let hypervisor = match state.only_ranges {
            false => Estimate {
                pages: Some(pages),
                ..Default::default()
            },
            true => {
                let changed = state.changed.iter().flatten();
                let ranges = changed.map(|page| page / 512).collect::<BTreeSet<_>>();
                Estimate {
                    ranges: ranges.len() as u64,
                    ..Default::default()
                }
            }
        };
        Ok(PassEstimate {
            hypervisor,
            ..Default::default()
        })
    }

    fn collect(&self, block: Block) -> Result<Box<dyn CollectedPages + '_>, TrackingError> {
        self.pages(block, false)
    }

    fn begin_final(&self, _: PendingIoAfterStop) -> Result<(), TrackingError> {
        // The last refresh did not lead to a pass.
        let mut state = self.0.state();
        state.threads.pop();
        state.rest.pop();
        drop(state);
        self.new_pass();
        Ok(())
    }

    fn collect_final(&self, block: Block) -> Result<Box<dyn CollectedPages + '_>, TrackingError> {
        self.pages(block, true)
    }

    fn restore_pages(&self) -> Result<Vec<MemoryRange>, TrackingError> {
        let state = self.0.state();
        let pages = state.restored.iter();
        let pages = pages.map(|&page| MemoryRange::from_4k_gpn_range(page..page + 1));
        Ok(memory_range::flatten_ranges(pages).collect())
    }

    fn late_changes(&self) -> Vec<MemoryRange> {
        let state = self.0.state();
        let changed = state.changed.as_ref().unwrap().iter();
        changed
            .map(|&page| MemoryRange::from_4k_gpn_range(page..page + 1))
            .collect()
    }
}

struct Pages<'a>(&'a TestMemory, BTreeSet<u64>);

impl CollectedPages for Pages<'_> {
    fn next_group(&self) -> Option<Vec<MemoryRange>> {
        let pages = self.1.iter().take(GROUP);
        let pages = pages.map(|&page| MemoryRange::from_4k_gpn_range(page..page + 1));
        let ranges = memory_range::flatten_ranges(pages).collect::<Vec<_>>();
        (!ranges.is_empty()).then_some(ranges)
    }

    fn accepted(&mut self, group: &[MemoryRange]) {
        for range in group {
            for page in range.start_4k_gpn()..range.end_4k_gpn() {
                self.1.remove(&page);
            }
        }
    }
}

impl Drop for Pages<'_> {
    fn drop(&mut self) {
        let changed = &mut self.0.state().changed;
        changed.as_mut().unwrap().append(&mut self.1);
    }
}
