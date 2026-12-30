// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A partition with memory and a page table.

use crate::AccessStateSource;
use crate::AtomicBitmap;
use crate::HierarchicalTracking;
use crate::Query;
use crate::QueryMode;
use crate::QueryResult;
use crate::RangeSize;
use crate::SingleUser;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::FinalQuery;

const RANGE: usize = 512;
const BLOCK: usize = 512 * RANGE;

/// Memory whose page table has A and D bits as the one of a hypervisor.
///
/// Each processor caches its translations. It writes a page with a cached
/// translation without setting the bits again, until a query flushes the cache.
pub struct SimulatedMemory {
    /// One word for each page.
    content: Box<[AtomicU64]>,
    written: AtomicBitmap,
    accessed_ranges: AtomicBitmap,
    accessed_blocks: AtomicBitmap,
    /// The pages with a cached translation, for each processor.
    caches: Vec<Mutex<HashSet<usize>>>,
    /// Writes of the pages from this one on set the bits.
    first_tracked: AtomicUsize,
    /// The next call of `disable` ends before this page.
    disable_ends_at: Mutex<Option<usize>>,
    /// The next call of `enable` fails.
    enable_fails: AtomicBool,
    max_ranges: usize,
    /// How many ranges a query processes before it ends early.
    time_limit: AtomicUsize,
    /// Whether a query flushes the cached translations.
    pub flush: AtomicBool,
    failure: Mutex<Option<Failure>>,
    queries: Mutex<Vec<Query>>,
    user: SingleUser,
}

/// A query that fails.
#[derive(Debug, Copy, Clone)]
pub struct Failure {
    /// The number of queries that succeed before.
    pub after: usize,
    /// The number of ranges that the failed query still processes.
    pub processed: usize,
    /// Whether the result with the number of ranges is lost.
    pub result_is_lost: bool,
}

impl SimulatedMemory {
    /// Creates memory with a number of pages. A query supports `max_ranges`.
    pub fn new(pages: usize, processors: usize, max_ranges: usize) -> Arc<Self> {
        Arc::new(Self {
            content: (0..pages).map(|_| AtomicU64::new(0)).collect(),
            written: AtomicBitmap::new(pages),
            accessed_ranges: AtomicBitmap::new(pages.div_ceil(RANGE)),
            accessed_blocks: AtomicBitmap::new(pages.div_ceil(BLOCK)),
            caches: (0..processors).map(|_| Default::default()).collect(),
            first_tracked: AtomicUsize::new(pages),
            disable_ends_at: Mutex::new(None),
            enable_fails: AtomicBool::new(false),
            max_ranges,
            time_limit: AtomicUsize::new(usize::MAX),
            flush: AtomicBool::new(true),
            failure: Mutex::new(None),
            queries: Mutex::new(Vec::new()),
            user: SingleUser::default(),
        })
    }

    /// Returns the tracking of changes in this memory.
    pub fn tracking(self: &Arc<Self>) -> HierarchicalTracking<Self> {
        let capabilities = DirtyTrackingCapabilities {
            processors: true,
            devices: true,
            parallel_queries: true,
            final_query: FinalQuery::Ranges,
        };
        HierarchicalTracking::new(self.clone(), capabilities, self.user.clone())
    }

    /// Whether each write sets the bits.
    pub fn is_enabled(&self) -> bool {
        self.first_tracked.load(Ordering::Relaxed) == 0
    }

    /// Lets the next `disable` fail when it reaches this page. The pages after it are still
    /// tracked, and all bits keep their value.
    pub fn end_disable_at(&self, page: usize) {
        *self.disable_ends_at.lock() = Some(page);
    }

    /// Lets the next `enable` fail.
    pub fn fail_enable(&self) {
        self.enable_fails.store(true, Ordering::Relaxed);
    }

    /// Reads a page without setting any bit, as this process does.
    pub fn read(&self, page: usize) -> u64 {
        self.content[page].load(Ordering::Relaxed)
    }

    /// Adds 1 to a page with a processor.
    pub fn write(&self, processor: usize, page: usize) {
        // The instruction has ended when a flush returns.
        let mut cache = self.caches[processor].lock();
        if cache.insert(page) && page >= self.first_tracked.load(Ordering::Relaxed) {
            self.accessed_blocks.set(page / BLOCK);
            self.accessed_ranges.set(page / RANGE);
            self.written.set(page);
        }
        self.content[page].fetch_add(1, Ordering::Relaxed);
    }

    /// Reads a page with a processor, which sets the A bits.
    pub fn access(&self, page: usize) {
        self.accessed_blocks.set(page / BLOCK);
        self.accessed_ranges.set(page / RANGE);
    }

    /// Lets each query process at most this number of ranges.
    pub fn set_time_limit(&self, ranges: usize) {
        self.time_limit.store(ranges, Ordering::Relaxed);
    }

    /// Lets one of the next queries fail.
    pub fn fail(&self, failure: Failure) {
        *self.failure.lock() = Some(failure);
    }

    /// Removes the failure. Returns whether it has not happened yet.
    pub fn clear_failure(&self) -> bool {
        self.failure.lock().take().is_some()
    }

    /// Returns the queries since the last call of this function.
    pub fn take_queries(&self) -> Vec<Query> {
        std::mem::take(&mut self.queries.lock())
    }

    fn next_failure(&self) -> Option<Failure> {
        let mut next = self.failure.lock();
        match &mut *next {
            Some(failure) if failure.after > 0 => {
                failure.after -= 1;
                None
            }
            _ => next.take(),
        }
    }

    fn flush_translations(&self) {
        if self.flush.load(Ordering::Relaxed) {
            for cache in &self.caches {
                cache.lock().clear();
            }
        }
    }
}

impl AccessStateSource for SimulatedMemory {
    fn max_ranges(&self) -> usize {
        self.max_ranges
    }

    fn enable(&self) -> Result<(), DirtyTrackingError> {
        if self.enable_fails.swap(false, Ordering::Relaxed) {
            return Err(DirtyTrackingError::hypervisor(
                "enable the bits",
                "the test wants this",
            ));
        }
        self.first_tracked.store(0, Ordering::Relaxed);
        self.flush_translations();
        Ok(())
    }

    fn disable(&self) {
        assert!(self.is_enabled());
        let end = self.disable_ends_at.lock().take();
        let end = end.unwrap_or(self.content.len());
        self.first_tracked.store(end, Ordering::Relaxed);
    }

    fn query(&self, query: Query, result: &mut [u64]) -> QueryResult {
        assert!(self.is_enabled());
        assert!((1..=self.max_ranges).contains(&query.count), "{query:?}");
        self.queries.lock().push(query);
        let bits = match query.size {
            RangeSize::Page4K => &self.written,
            RangeSize::Page2M => &self.accessed_ranges,
            RangeSize::Page1G => &self.accessed_blocks,
        };
        let failure = self.next_failure();
        let limit = self.time_limit.load(Ordering::Relaxed);
        let count = failure.map_or(limit, |failure| failure.processed);
        let count = count.min(query.count);
        for index in 0..count {
            let bit = query.first + index;
            let set = match query.mode {
                QueryMode::Keep => bits.contains(bit),
                QueryMode::Reset => bits.take(bit),
            };
            if set {
                result[index / 64] |= 1 << (index % 64);
            }
        }
        // Between the reset and this point, a processor writes without a trace.
        if query.mode == QueryMode::Reset {
            self.flush_translations();
        }
        let Some(failure) = failure else {
            return QueryResult {
                processed: Some(count),
                error: None,
            };
        };
        if failure.result_is_lost {
            result.fill(0);
        }
        QueryResult {
            processed: (!failure.result_is_lost).then_some(count),
            error: Some(DirtyTrackingError::hypervisor(
                "query the memory",
                "the test wants this",
            )),
        }
    }
}
