// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The interface to find the guest memory that changed while the VM runs.
//!
//! A live migration copies the memory in several passes, and then only copies
//! what changed since the last one. A backend reports the writes of the guest and
//! of the hypervisor. It does not report the writes of this process.

use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use memory_range::MemoryRange;
use thiserror::Error;

/// Finds changed memory in a partition.
pub trait DirtyTracking: Send + Sync {
    fn capabilities(&self) -> DirtyTrackingCapabilities;

    /// Starts to track `ram`, whose ranges are sorted. The VM can run.
    ///
    /// There is only one user at a time, because the user resets the records of
    /// the changes. This fails if another one exists. This blocks, and can take
    /// long. After a failure, everything is as before.
    ///
    /// The tracker does not promise to return memory that nobody has written yet.
    /// The caller has to copy all RAM once.
    fn start(&self, ram: &[MemoryRange]) -> Result<Box<dyn DirtyTracker>, DirtyTrackingError>;

    /// The VM will be removed, so nobody needs the tracking any more. From now on,
    /// functions that take long can fail, and the drop of the tracker does not have to
    /// restore anything. This does not block, also while another function runs.
    ///
    /// The tracker keeps the partition alive, so the removal waits for its drop.
    fn vm_ends(&self);
}

/// What a backend reports.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct DirtyTrackingCapabilities {
    /// The writes of the virtual processors, and the ones of the hypervisor on
    /// behalf of the guest.
    pub processors: bool,
    /// The writes of assigned devices.
    pub devices: bool,
    /// Several threads can query different blocks faster than one.
    pub parallel_queries: bool,
    pub final_query: FinalQuery,
}

/// What the final query costs. The VM waits for it.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FinalQuery {
    /// [`DirtyTracker::begin_final`] takes about as long as a refresh. Then, only the
    /// ranges of the estimate have to be queried.
    Ranges,
    /// All calls of [`DirtyTracker::collect_final`] together take about as long as a
    /// refresh. They always query all memory.
    AllMemory,
}

/// The records of the changed memory. Dropping this ends the tracking. The VM can
/// run, but no other function may be in progress.
///
/// All functions block. The implementation must follow these rules:
///
/// - Each page that was written after the start is returned by a later call of
///   [`collect`](Self::collect), or by [`collect_final`](Self::collect_final).
/// - When `collect` returns, all writes to the returned pages that are not
///   reported again have ended. After a full memory barrier, the caller can read
///   the pages. If it reads a page earlier, it can miss a write.
/// - `collect` can miss a recent write, which a later call then returns.
///   `collect_final` misses nothing.
/// - Pages that were not written can be returned, too.
/// - Whatever is unknown, e.g. after an error, counts as changed.
pub trait DirtyTracker: Send + Sync {
    /// Finds out where the memory changed, but not exactly. The next calls of
    /// `collect` only look there.
    ///
    /// Other threads can call `collect` meanwhile. It can then miss each change that
    /// this has just found, and a later call returns it.
    fn refresh(&self, detail: RefreshDetail) -> Result<Estimate, DirtyTrackingError>;

    /// Adds the changed pages of a block to `pages`, and resets their records.
    ///
    /// Different threads can collect different blocks, but not the same one. If
    /// this fails, `pages` contains all pages whose record is already reset.
    fn collect(&self, block: Block, pages: &mut PageBitmap) -> Result<(), DirtyTrackingError>;

    /// Prepares the final query. Must be called once, after all processors and
    /// devices have stopped, and all other calls have ended.
    fn begin_final(&self) -> Result<Estimate, DirtyTrackingError>;

    /// Adds all pages of a block that changed since the last `collect`. Only
    /// allowed after `begin_final`, and once for each block.
    fn collect_final(&self, block: Block, pages: &mut PageBitmap)
    -> Result<(), DirtyTrackingError>;
}

/// How exactly [`DirtyTracker::refresh`] searches.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum RefreshDetail {
    /// The blocks of 1 GiB that changed.
    Blocks,
    /// The ranges of 2 MiB that changed. This improves the estimate, but needs
    /// longer.
    Ranges,
}

/// What the next pass has to do.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct Estimate {
    /// The exact number of changed pages, if the backend knows it.
    pub pages: Option<u64>,
    /// The number of blocks with changes that are not known in more detail.
    pub blocks: u64,
    /// The number of ranges of 2 MiB whose pages have to be queried.
    pub ranges: u64,
}

/// An error of the dirty tracking.
#[derive(Debug, Error)]
pub enum DirtyTrackingError {
    #[error("another user tracks the changed memory")]
    InUse,
    #[error("the VM ends")]
    VmEnds,
    #[error("a query of the changed memory made no progress")]
    NoProgress,
    #[error("failed to {operation}")]
    Hypervisor {
        operation: &'static str,
        #[source]
        error: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl DirtyTrackingError {
    /// `operation` completes the sentence "failed to ...".
    pub fn hypervisor(
        operation: &'static str,
        error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self::Hypervisor {
            operation,
            error: error.into(),
        }
    }
}
