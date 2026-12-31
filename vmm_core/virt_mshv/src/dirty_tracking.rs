// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Finds the memory that the VM changes.
//!
//! The processors set accessed and dirty bits in the page table of the partition.
//! The kernel returns them for consecutive ranges of 4 KiB, 2 MiB, or 1 GiB, and can
//! reset them. [`virt_support_dirty_tracking`] uses this to search only where the VM
//! accessed its memory.
//!
//! The hypervisor resets the bits of the ranges that it processed, also if the call
//! ends early or fails. It flushes the cached translations of the processors before
//! the call returns, and then waits for its own accesses to the guest memory.

use crate::KernelError;
use crate::MshvPartitionInner;
use hvdef::HV_PAGE_SHIFT;
use hvdef::HvPartitionPropertyCode;
use hvdef::hypercall::HypercallOutput;
use memory_range::MemoryRange;
use mshv_ioctls::Mshv;
use mshv_ioctls::VmFd;
use std::io;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::FinalQuery;
use virt_support_dirty_tracking::AccessStateSource;
use virt_support_dirty_tracking::HierarchicalTracking;
use virt_support_dirty_tracking::Query;
use virt_support_dirty_tracking::QueryMode;
use virt_support_dirty_tracking::QueryResult;
use virt_support_dirty_tracking::RangeSize;

/// The arguments of [`MSHV_GET_GPAP_RANGE_ACCESS`].
// TODO: Use mshv-bindings and mshv-ioctls once they contain this ioctl.
#[repr(C)]
#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
struct RangeAccessStates {
    /// What to do with the bits after they were read.
    flags: u8,
    range_size: u8,
    reserved: [u8; 6],
    range_count: u64,
    /// The first page, which must be aligned to the range size.
    gpap_base: u64,
    /// The address of one byte for each range.
    output_buffer: u64,
    /// The result of the hypercall.
    hvcall_status: u64,
}

const MSHV_GET_GPAP_RANGE_ACCESS: libc::Ioctl = libc::_IOWR::<RangeAccessStates>(0xb8, 0x0b);
// The code contains the size of the arguments.
const _: () = assert!(MSHV_GET_GPAP_RANGE_ACCESS as u32 == 0xc028b80b);

const CLEAR_ACCESSED: u8 = 1 << 0;
const CLEAR_DIRTY: u8 = 1 << 2;
const SET_DIRTY: u8 = 1 << 3;

const RANGE_4K: u8 = 0;
const RANGE_2M: u8 = 1;
const RANGE_1G: u8 = 2;

/// The bits in the result.
const ACCESSED: u8 = 1 << 0;
const DIRTY: u8 = 1 << 1;

/// The largest number of ranges in a call. The kernel ignores the others.
const MAX_CALL_RANGES: usize = 4095;

/// The kernel did not return the result of the hypercall. This is not a valid result.
const NO_STATUS: u64 = !0;

/// Values of the partition property: The processors set the bits for each 4 KiB, and
/// the hypervisor also returns them for larger ranges.
const TRACKING_OFF: u64 = 0;
const TRACKING_ON: u64 = 1 << 0 | 1 << 3;

/// Calls `MSHV_GET_GPAP_RANGE_ACCESS`. `states` gets the result.
fn get_range_access(
    vmfd: &VmFd,
    args: &mut RangeAccessStates,
    states: &mut [u8],
) -> io::Result<()> {
    assert_eq!(args.range_count, states.len() as u64);
    args.output_buffer = states.as_mut_ptr() as u64;
    // SAFETY: the partition is valid, `args` has the type that the ioctl expects, and
    // the output buffer has one byte for each range.
    let ret = unsafe { libc::ioctl(vmfd.as_raw_fd(), MSHV_GET_GPAP_RANGE_ACCESS, args) };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// What the tracking needs from the kernel. The tests simulate this.
trait Kernel: Send + Sync {
    /// See [`get_range_access`].
    fn get_range_access(&self, args: &mut RangeAccessStates, states: &mut [u8]) -> io::Result<()>;

    /// Sets the partition property that controls the tracking.
    fn set_tracking(&self, value: u64) -> Result<(), KernelError>;

    /// Returns all memory that is mapped into the partition.
    fn mapped_memory(&self) -> Vec<MemoryRange>;

    /// Returns a number that is different after each change of the mapped RAM.
    fn mapping_version(&self) -> u64;
}

impl Kernel for MshvPartitionInner {
    fn get_range_access(&self, args: &mut RangeAccessStates, states: &mut [u8]) -> io::Result<()> {
        get_range_access(&self.vmfd, args, states)
    }

    fn set_tracking(&self, value: u64) -> Result<(), KernelError> {
        let code = HvPartitionPropertyCode::GpaPageAccessTracking.0;
        Ok(self.vmfd.set_partition_property(code, value)?)
    }

    fn mapped_memory(&self) -> Vec<MemoryRange> {
        let memory = self.memory.lock();
        let regions = memory.ranges.iter().flatten().map(|range| {
            let start = range.region.guest_pfn << HV_PAGE_SHIFT;
            MemoryRange::new(start..start + range.region.size)
        });
        regions.collect()
    }

    fn mapping_version(&self) -> u64 {
        self.ram_mapping_version.load(Ordering::Acquire)
    }
}

/// Returns whether the kernel has the ioctl.
fn is_ioctl_available(call: impl FnOnce(&mut RangeAccessStates) -> io::Result<()>) -> bool {
    // The kernel rejects a call without ranges, and changes nothing.
    let result = call(&mut RangeAccessStates::default());
    let available = matches!(&result, Err(error) if error.raw_os_error() == Some(libc::EINVAL));
    tracing::debug!(available, ?result, "probed the access state of memory");
    available
}

/// What the processors and the IOMMUs of the host report.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum HostSupport {
    Known {
        processors: bool,
        devices: bool,
    },
    /// Only the root partition sees this. Other partitions can also create VMs.
    Unknown,
}

impl HostSupport {
    fn query(cpuid: impl Fn(u32) -> [u32; 4]) -> Self {
        let features = cpuid(hvdef::HV_CPUID_FUNCTION_MS_HV_FEATURES);
        let privileges = hvdef::HvFeatures::from_cpuid(features).privileges();
        if !privileges.create_partitions() || !privileges.cpu_management() {
            return Self::Unknown;
        }
        let [eax, ..] = cpuid(hvdef::HV_CPUID_FUNCTION_MS_HV_HARDWARE_FEATURES);
        let hardware = hvdef::HvHardwareFeatures::from(u128::from(eax));
        Self::Known {
            processors: hardware.hardware_gpa_access_tracking_supported(),
            devices: hardware.device_access_tracking_supported(),
        }
    }

    fn of_this_host() -> Self {
        Self::query(|function| {
            let result = safe_intrinsics::cpuid(function, 0);
            [result.eax, result.ebx, result.ecx, result.edx]
        })
    }

    /// If this is not known, `enable` fails without the support.
    fn has_processors(self) -> bool {
        match self {
            Self::Known { processors, .. } => processors,
            Self::Unknown => true,
        }
    }

    fn has_devices(self) -> bool {
        matches!(self, Self::Known { devices: true, .. })
    }
}

/// See [`is_dirty_tracking_available`](crate::is_dirty_tracking_available).
pub fn is_available() -> bool {
    if !HostSupport::of_this_host().has_processors() {
        return false;
    }
    // Only a partition has the ioctl.
    let vmfd = match Mshv::new().and_then(|mshv| mshv.create_vm()) {
        Ok(vmfd) => vmfd,
        Err(error) => {
            tracing::debug!(
                error = &error as &dyn std::error::Error,
                "failed to create a partition"
            );
            return false;
        }
    };
    is_ioctl_available(|args| get_range_access(&vmfd, args, &mut []))
}

/// Returns the tracking for a partition, if the host supports it.
pub fn new(partition: &Arc<MshvPartitionInner>) -> Option<Arc<dyn DirtyTracking>> {
    let support = HostSupport::of_this_host();
    if partition.isolation.snp().is_some()
        || !support.has_processors()
        || !is_ioctl_available(|args| partition.get_range_access(args, &mut []))
    {
        return None;
    }
    let source = AccessBits {
        kernel: partition.clone(),
        support,
        mapping_version: AtomicU64::new(0),
    };
    let user = partition.dirty_tracking_user.clone();
    let capabilities = source.capabilities();
    let tracking = HierarchicalTracking::new(Arc::new(source), capabilities, user);
    Some(Arc::new(tracking))
}

/// The accessed and dirty bits of a partition.
struct AccessBits<K> {
    kernel: Arc<K>,
    support: HostSupport,
    /// The mapping of the RAM at the start. The bits of another mapping say nothing about
    /// the changes before it.
    mapping_version: AtomicU64,
}

impl<K: Kernel> AccessBits<K> {
    fn capabilities(&self) -> DirtyTrackingCapabilities {
        DirtyTrackingCapabilities {
            processors: self.support.has_processors(),
            devices: self.support.has_devices(),
            // The kernel holds a lock of the partition during each ioctl.
            parallel_queries: false,
            final_query: FinalQuery::Ranges,
        }
    }

    /// Sets the dirty bits of all pages.
    fn set_all_dirty(&self) {
        for memory in self.kernel.mapped_memory() {
            let (mut page, end) = (memory.start_4k_gpn(), memory.end_4k_gpn());
            while page < end {
                let count = (end - page).min(MAX_CALL_RANGES as u64);
                let mut args = RangeAccessStates {
                    flags: SET_DIRTY,
                    range_size: RANGE_4K,
                    range_count: count,
                    gpap_base: page,
                    ..Default::default()
                };
                let mut states = [0; MAX_CALL_RANGES];
                let states = &mut states[..count as usize];
                let result = self.kernel.get_range_access(&mut args, states);
                let status = HypercallOutput::from(args.hvcall_status);
                if status.elements_processed() == 0 {
                    tracing::debug!(%memory, page, ?result, "failed to set the dirty bits");
                    break;
                }
                page += status.elements_processed() as u64;
            }
        }
    }
}

impl<K: Kernel> AccessStateSource for AccessBits<K> {
    fn max_ranges(&self) -> usize {
        MAX_CALL_RANGES
    }

    /// Always sets the property. Its value does not show whether the hypervisor has completed
    /// an earlier change: it can be off as soon as the hypervisor starts to disable the bits.
    /// The next change first completes the earlier one.
    fn enable(&self) -> Result<(), DirtyTrackingError> {
        // TODO: Remove this after the race test has passed on hosts that are not nested.
        tracing::warn!(
            host_support = ?self.support,
            "the search for changed memory was only tested on nested MSHV hosts"
        );
        let version = self.kernel.mapping_version();
        self.mapping_version.store(version, Ordering::Relaxed);
        self.kernel
            .set_tracking(TRACKING_ON)
            .map_err(|error| DirtyTrackingError::hypervisor("enable the dirty bits", error))
    }

    fn disable(&self) {
        let result = self.kernel.set_tracking(TRACKING_OFF).or_else(|error| {
            // Some versions of the hypervisor want to have all dirty bits set, because
            // they are not used any more.
            tracing::debug!(
                error = &error as &dyn std::error::Error,
                "sets the dirty bits before it disables them"
            );
            self.set_all_dirty();
            self.kernel.set_tracking(TRACKING_OFF)
        });
        if let Err(error) = result {
            // The VM can run, but slower. The next `enable` starts from this state.
            tracing::warn!(
                error = &error as &dyn std::error::Error,
                "failed to disable the dirty bits, so the VM may be slower"
            );
        }
    }

    fn query(&self, query: Query, result: &mut [u64]) -> QueryResult {
        // The kernel only resets both bits of a large range together. This keeps the
        // dirty bits of its pages. Each of the bits shows that a page may have changed.
        const CLEAR_BOTH: u8 = CLEAR_ACCESSED | CLEAR_DIRTY;
        const BOTH: u8 = ACCESSED | DIRTY;
        let (range_size, range_pages, reset, bits) = match query.size {
            RangeSize::Page4K => (RANGE_4K, 1, CLEAR_DIRTY, DIRTY),
            RangeSize::Page2M => (RANGE_2M, 512, CLEAR_BOTH, BOTH),
            RangeSize::Page1G => (RANGE_1G, 512 * 512, CLEAR_BOTH, BOTH),
        };
        let mut args = RangeAccessStates {
            flags: match query.mode {
                QueryMode::Keep => 0,
                QueryMode::Reset => reset,
            },
            range_size,
            range_count: query.count as u64,
            gpap_base: (query.first * range_pages) as u64,
            hvcall_status: NO_STATUS,
            ..Default::default()
        };
        // If the kernel does not return the state of a range, it counts as changed.
        let mut states = [!0; MAX_CALL_RANGES];
        let states = &mut states[..query.count];
        let called = self.kernel.get_range_access(&mut args, states);
        let failed = |error| DirtyTrackingError::hypervisor("query the changed memory", error);
        if args.hvcall_status == NO_STATUS {
            // The hypervisor may have reset the bits before this error.
            let error = called.err().unwrap_or_else(|| io::ErrorKind::Other.into());
            return QueryResult {
                processed: None,
                error: Some(failed(error)),
            };
        }
        if self.kernel.mapping_version() != self.mapping_version.load(Ordering::Relaxed) {
            return QueryResult {
                processed: None,
                error: Some(failed(io::Error::other("the RAM was mapped again"))),
            };
        }
        let processed = HypercallOutput::from(args.hvcall_status).elements_processed();
        for (index, state) in states.iter().enumerate().take(processed) {
            if state & bits != 0 {
                result[index / 64] |= 1 << (index % 64);
            }
        }
        QueryResult {
            processed: Some(processed),
            // The next query continues after a partial result, e.g. because of the time
            // limit of the hypervisor. It returns an error that still exists.
            error: called.err().filter(|_| processed == 0).map(failed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use guestmem::page_bitmap::BLOCK_PAGES;
    use guestmem::page_bitmap::Block;
    use guestmem::page_bitmap::PageBitmap;
    use hvdef::HvError;
    use parking_lot::Mutex;
    use std::collections::BTreeSet;
    use std::ops::Range;
    use test_with_tracing::test;
    use virt::dirty_tracking::DirtyTracker;
    use virt::dirty_tracking::RefreshDetail;
    use virt_support_dirty_tracking::SingleUser;
    use virt_support_dirty_tracking::testing::Failure;
    use virt_support_dirty_tracking::testing::SimulatedMemory;

    /// The kernel and the hypervisor. The checks are the ones of the kernel.
    struct SimulatedKernel {
        memory: Arc<SimulatedMemory>,
        state: Mutex<State>,
    }

    #[derive(Default)]
    struct State {
        tracking: u64,
        /// The next calls to change the property fail.
        property_failures: usize,
        /// A failed call has already changed the value, and the bits of the first pages.
        changes_partly: Option<usize>,
        /// The pages whose dirty bits were set.
        set_dirty: Vec<Range<u64>>,
        mapping_version: u64,
    }

    impl SimulatedKernel {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                memory: SimulatedMemory::new(3 * BLOCK_PAGES, 1, MAX_CALL_RANGES),
                state: Default::default(),
            })
        }

        fn tracking(self: &Arc<Self>) -> Arc<dyn DirtyTracking> {
            let source = AccessBits {
                kernel: self.clone(),
                support: HostSupport::Unknown,
                mapping_version: AtomicU64::new(0),
            };
            let capabilities = source.capabilities();
            let user = SingleUser::default();
            Arc::new(HierarchicalTracking::new(
                Arc::new(source),
                capabilities,
                user,
            ))
        }
    }

    fn errno(error: i32) -> io::Error {
        io::Error::from_raw_os_error(error)
    }

    impl Kernel for SimulatedKernel {
        fn get_range_access(
            &self,
            args: &mut RangeAccessStates,
            states: &mut [u8],
        ) -> io::Result<()> {
            let RangeAccessStates {
                flags,
                range_size,
                reserved,
                range_count,
                gpap_base,
                output_buffer: _,
                hvcall_status: _,
            } = *args;
            let (size, range_pages) = match range_size {
                RANGE_4K => (RangeSize::Page4K, 1),
                RANGE_2M => (RangeSize::Page2M, 512),
                RANGE_1G => (RangeSize::Page1G, 512 * 512),
                _ => return Err(errno(libc::EINVAL)),
            };
            let valid_flags: &[u8] = match range_size {
                RANGE_4K => &[0, CLEAR_DIRTY, SET_DIRTY],
                _ => &[0, CLEAR_ACCESSED | CLEAR_DIRTY],
            };
            if range_count == 0
                || reserved != [0; 6]
                || !valid_flags.contains(&flags)
                || !gpap_base.is_multiple_of(range_pages)
            {
                return Err(errno(libc::EINVAL));
            }
            if self.state.lock().tracking != TRACKING_ON {
                assert_eq!(flags, SET_DIRTY, "only the end of the tracking does this");
                return Err(errno(libc::EIO));
            }
            assert_eq!(states.len() as u64, range_count);
            let count = range_count.min(MAX_CALL_RANGES as u64) as usize;
            if flags == SET_DIRTY {
                // Also this can end early.
                let count = count.min(3000);
                let pages = gpap_base..gpap_base + count as u64;
                self.state.lock().set_dirty.push(pages);
                args.hvcall_status = HypercallOutput::new().with_elements_processed(count).into();
                return Ok(());
            }
            let query = Query {
                size,
                mode: match flags {
                    0 => QueryMode::Keep,
                    _ => QueryMode::Reset,
                },
                first: (gpap_base / range_pages) as usize,
                count,
            };
            let mut bits = vec![0; count.div_ceil(64)];
            let result = self.memory.query(query, &mut bits);
            let Some(processed) = result.processed else {
                // The kernel cannot write the result to this process.
                return Err(errno(libc::EFAULT));
            };
            for (index, state) in states.iter_mut().enumerate().take(processed) {
                let is_set = bits[index / 64] & (1 << (index % 64)) != 0;
                *state = match (size, is_set) {
                    // Somebody has read the other pages.
                    (RangeSize::Page4K, is_set) => ACCESSED | if is_set { DIRTY } else { 0 },
                    (_, true) => ACCESSED | DIRTY,
                    (_, false) => 0,
                };
            }
            let status = match result.error {
                Some(_) => Err(HvError::OperationDenied),
                None if processed < count => Err(HvError::Timeout),
                None => Ok(()),
            };
            args.hvcall_status = HypercallOutput::new()
                .with_call_status(status.into())
                .with_elements_processed(processed)
                .into();
            status.map_err(|_| errno(libc::EIO))
        }

        fn set_tracking(&self, value: u64) -> Result<(), KernelError> {
            let mut state = self.state.lock();
            if state.property_failures > 0 {
                state.property_failures -= 1;
                if let Some(pages) = state.changes_partly
                    && (value, state.tracking) == (TRACKING_OFF, TRACKING_ON)
                {
                    self.memory.end_disable_at(pages);
                    self.memory.disable();
                    state.tracking = TRACKING_OFF;
                }
                return Err(KernelError::Kernel(errno(libc::EIO)));
            }
            match value {
                TRACKING_ON => self.memory.enable().unwrap(),
                // Completes an earlier call.
                TRACKING_OFF if !self.memory.is_enabled() => {
                    self.memory.enable().unwrap();
                    self.memory.disable();
                }
                TRACKING_OFF => self.memory.disable(),
                _ => panic!("invalid value {value:#x}"),
            }
            state.tracking = value;
            Ok(())
        }

        fn mapped_memory(&self) -> Vec<MemoryRange> {
            ram()
        }

        fn mapping_version(&self) -> u64 {
            self.state.lock().mapping_version
        }
    }

    const PAGES: usize = 2 * BLOCK_PAGES + 5000;

    fn ram() -> Vec<MemoryRange> {
        let ram = |pages: Range<usize>| {
            MemoryRange::from_4k_gpn_range(pages.start as u64..pages.end as u64)
        };
        vec![ram(0..10_000), ram(BLOCK_PAGES + 512..PAGES)]
    }

    /// The first and the last page of each range, and adjacent ranges of 2 MiB. Their
    /// queries need more than one call.
    fn some_pages() -> BTreeSet<usize> {
        let first = BLOCK_PAGES + 512;
        [
            0,
            9999,
            first,
            2 * BLOCK_PAGES - 1,
            2 * BLOCK_PAGES,
            PAGES - 1,
        ]
        .into_iter()
        .chain((first..first + 9000).step_by(7))
        .collect()
    }

    /// Returns the changed pages, and the first error.
    fn collect(
        tracker: &dyn DirtyTracker,
        is_final: bool,
    ) -> (BTreeSet<usize>, Result<(), DirtyTrackingError>) {
        let mut all = BTreeSet::new();
        let mut result = Ok(());
        for index in 0..3 {
            let block = Block::containing(((index * BLOCK_PAGES) as u64) << 12);
            let mut pages = PageBitmap::default();
            result = result.and(match is_final {
                false => tracker.collect(block, &mut pages),
                true => tracker.collect_final(block, &mut pages),
            });
            let first = index * BLOCK_PAGES;
            all.extend(pages.runs().flatten().map(|page| first + page));
        }
        (all, result)
    }

    /// Exactly the written pages are returned, also if each call only processes a part
    /// of its ranges.
    #[test]
    fn written_pages_are_returned() {
        let kernel = SimulatedKernel::new();
        let tracker = kernel.tracking().start(&ram()).unwrap();
        let write = |pages: &BTreeSet<usize>| {
            for &page in pages {
                kernel.memory.write(0, page);
            }
        };
        for (limit, detail) in [
            (usize::MAX, RefreshDetail::Blocks),
            (usize::MAX, RefreshDetail::Ranges),
            (100, RefreshDetail::Ranges),
        ] {
            kernel.memory.set_time_limit(limit);
            write(&some_pages());
            tracker.refresh(detail).unwrap();
            let (pages, result) = collect(&*tracker, false);
            result.unwrap();
            assert_eq!(pages, some_pages());
            let (pages, result) = collect(&*tracker, false);
            result.unwrap();
            assert!(pages.is_empty());
        }
        write(&some_pages());
        tracker.begin_final().unwrap();
        let (pages, result) = collect(&*tracker, true);
        result.unwrap();
        assert_eq!(pages, some_pages());
    }

    /// Each call fails once: with a part of the result, or after the reset of the bits
    /// without any result. The written pages are returned in any case.
    #[test]
    fn errors_lose_no_page() {
        for (processed, result_is_lost) in [(0, false), (70, false), (4095, true)] {
            let kernel = SimulatedKernel::new();
            let tracker = kernel.tracking().start(&ram()).unwrap();
            for after in 0.. {
                for page in some_pages() {
                    kernel.memory.write(0, page);
                }
                kernel.memory.fail(Failure {
                    after,
                    processed,
                    result_is_lost,
                });
                let refreshed = tracker.refresh(RefreshDetail::Ranges);
                let (mut pages, collected) = collect(&*tracker, false);
                let failed = refreshed.is_err() || collected.is_err();
                if kernel.memory.clear_failure() {
                    assert!(!failed);
                    assert!(after > 5);
                    break;
                }
                // The next call continues after a partial result.
                assert_eq!(failed, processed == 0 || result_is_lost);
                tracker.refresh(RefreshDetail::Ranges).unwrap();
                let (more, result) = collect(&*tracker, false);
                result.unwrap();
                pages.extend(more);
                assert!(pages.is_superset(&some_pages()), "call {after}");
            }
        }
    }

    #[test]
    fn dirty_bits_are_set_if_the_tracking_does_not_end() {
        let kernel = SimulatedKernel::new();
        let tracker = kernel.tracking().start(&ram()).unwrap();
        kernel.state.lock().property_failures = 1;
        drop(tracker);
        let state = kernel.state.lock();
        assert_eq!(state.tracking, TRACKING_OFF);
        let pages = state.set_dirty.iter().cloned().flatten();
        let expected = ram();
        let expected = expected
            .iter()
            .flat_map(|ram| ram.start_4k_gpn()..ram.end_4k_gpn());
        assert!(pages.eq(expected));
    }

    /// Both calls that disable the bits fail. The value of the property is still on, or it is
    /// already off, although the hypervisor has only disabled a part of the bits.
    #[test]
    fn next_attempt_repairs_a_failed_end() {
        for changes_partly in [None, Some(BLOCK_PAGES + 700)] {
            let kernel = SimulatedKernel::new();
            let tracking = kernel.tracking();
            let tracker = tracking.start(&ram()).unwrap();
            {
                let mut state = kernel.state.lock();
                state.property_failures = 2;
                state.changes_partly = changes_partly;
            }
            drop(tracker);
            let is_off = kernel.state.lock().tracking == TRACKING_OFF;
            assert_eq!(is_off, changes_partly.is_some());
            assert_eq!(kernel.memory.is_enabled(), !is_off);
            // The VM runs, and its processor caches translations.
            let write = || {
                for page in some_pages() {
                    kernel.memory.write(0, page);
                }
            };
            write();

            // This attempt fails, and the VM is not affected.
            kernel.state.lock().property_failures = 1;
            assert!(tracking.start(&ram()).is_err());

            let tracker = tracking.start(&ram()).unwrap();
            // The caller sends all memory in the first pass.
            tracker.refresh(RefreshDetail::Ranges).unwrap();
            collect(&*tracker, false).1.unwrap();
            write();
            tracker.refresh(RefreshDetail::Ranges).unwrap();
            let (pages, result) = collect(&*tracker, false);
            result.unwrap();
            assert_eq!(pages, some_pages());
            drop(tracker);
            assert_eq!(kernel.state.lock().tracking, TRACKING_OFF);
        }
    }

    /// The bits of the old mapping are lost.
    #[test]
    fn attempt_ends_if_the_ram_is_mapped_again() {
        let kernel = SimulatedKernel::new();
        let tracking = kernel.tracking();
        let tracker = tracking.start(&ram()).unwrap();
        kernel.state.lock().mapping_version += 1;
        assert!(tracker.refresh(RefreshDetail::Blocks).is_err());
        assert!(tracker.begin_final().is_err());
        drop(tracker);
        let tracker = tracking.start(&ram()).unwrap();
        tracker.refresh(RefreshDetail::Blocks).unwrap();
    }

    #[test]
    fn next_start_succeeds_after_a_failure() {
        let kernel = SimulatedKernel::new();
        let tracking = kernel.tracking();
        kernel.state.lock().property_failures = 1;
        assert!(tracking.start(&ram()).is_err());
        assert_eq!(kernel.state.lock().tracking, TRACKING_OFF);
        drop(tracking.start(&ram()).unwrap());
        assert_eq!(kernel.state.lock().tracking, TRACKING_OFF);
    }

    #[test]
    fn ioctl_is_detected() {
        let kernel = SimulatedKernel::new();
        assert!(is_ioctl_available(
            |args| kernel.get_range_access(args, &mut [])
        ));
        assert!(!is_ioctl_available(|_| Err(errno(libc::ENOTTY))));
    }

    #[test]
    fn host_support_is_known_in_the_root_partition() {
        let query = |root: bool, hardware: u32| {
            HostSupport::query(|function| match function {
                0x40000003 => [0, 1 | (root as u32) << 12, 0, 0],
                0x40000006 => [hardware, 0, 0, 0],
                _ => panic!("unexpected function {function:#x}"),
            })
        };
        let known = |processors, devices| HostSupport::Known {
            processors,
            devices,
        };
        assert_eq!(query(true, 0), known(false, false));
        assert_eq!(query(true, 1 << 27), known(true, false));
        assert_eq!(query(true, 3 << 26), known(true, true));
        // The value is not valid there.
        assert_eq!(query(false, 0), HostSupport::Unknown);
    }
}
