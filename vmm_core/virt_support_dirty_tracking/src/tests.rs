// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests the hierarchical query with a simulated page table.

use crate::RangeSize;
use crate::testing::DeliberateError;
use crate::testing::Failure;
use crate::testing::RaceTest;
use crate::testing::SimulatedMemory;
use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use memory_range::MemoryRange;
use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use test_with_tracing::test;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::RefreshDetail;

fn ram(pages: Range<usize>) -> MemoryRange {
    MemoryRange::from_4k_gpn_range(pages.start as u64..pages.end as u64)
}

/// Two ranges in the first block, an address space without RAM, and a range that
/// ends inside of a block.
fn layout() -> Vec<MemoryRange> {
    vec![
        ram(0..1000),
        ram(2000..BLOCK_PAGES + 700),
        ram(3 * BLOCK_PAGES..4 * BLOCK_PAGES + 5),
    ]
}

const PAGES: usize = 5 * BLOCK_PAGES;

/// Pages at the ends of all ranges, and a complete range of 2 MiB.
fn some_pages() -> BTreeSet<usize> {
    let ends = layout();
    let ends = ends
        .iter()
        .flat_map(|ram| [ram.start_4k_gpn(), ram.end_4k_gpn() - 1]);
    let pages = ends.map(|page| page as usize);
    pages
        .chain(BLOCK_PAGES - 1..BLOCK_PAGES + 1)
        .chain(5 * 512..6 * 512)
        .chain([10_000, 200_000, 3 * BLOCK_PAGES + 777])
        .collect()
}

type Collect = fn(&dyn DirtyTracker, Block, &mut PageBitmap) -> Result<(), DirtyTrackingError>;

/// Queries all blocks. Returns the pages, and the first error.
fn query_all(
    tracker: &dyn DirtyTracker,
    collect: Collect,
) -> (BTreeSet<usize>, Result<(), DirtyTrackingError>) {
    let mut result = Ok(());
    let mut all = BTreeSet::new();
    for index in [0, 1, 3, 4] {
        let mut pages = PageBitmap::default();
        let block = Block::containing(((index * BLOCK_PAGES) as u64) << 12);
        let collected = collect(tracker, block, &mut pages);
        let first = index * BLOCK_PAGES;
        all.extend(pages.runs().flatten().map(|page| first + page));
        result = result.and(collected);
    }
    (all, result)
}

fn collect(tracker: &dyn DirtyTracker) -> BTreeSet<usize> {
    let (pages, result) = query_all(tracker, |tracker, block, pages| {
        tracker.collect(block, pages)
    });
    result.unwrap();
    pages
}

fn collect_final(tracker: &dyn DirtyTracker) -> BTreeSet<usize> {
    tracker.begin_final().unwrap();
    let (pages, result) = query_all(tracker, |tracker, block, pages| {
        tracker.collect_final(block, pages)
    });
    result.unwrap();
    pages
}

#[test]
fn only_changed_pages_are_returned() {
    for max_ranges in [4095, 512, 100, 1] {
        for detail in [RefreshDetail::Blocks, RefreshDetail::Ranges] {
            for time_limit in [usize::MAX, 65] {
                let memory = SimulatedMemory::new(PAGES, 1, max_ranges);
                memory.set_time_limit(time_limit);
                let tracker = memory.tracking().start(&layout()).unwrap();
                let pages = some_pages();
                pages.iter().for_each(|&page| memory.write(0, page));
                // Other memory in a block with RAM, and in another block.
                memory.write(0, 1500);
                memory.write(0, 2 * BLOCK_PAGES + 1);
                memory.write(0, 4 * BLOCK_PAGES + 6);
                let estimate = tracker.refresh(detail).unwrap();
                assert_eq!(estimate.pages, None);
                match detail {
                    RefreshDetail::Blocks => assert_eq!((estimate.blocks, estimate.ranges), (4, 0)),
                    RefreshDetail::Ranges => {
                        assert_eq!((estimate.blocks, estimate.ranges), (0, 12))
                    }
                }
                assert_eq!(collect(&*tracker), pages);
                // Each record is reset.
                let estimate = tracker.refresh(detail).unwrap();
                assert_eq!((estimate.blocks, estimate.ranges), (0, 0));
                assert_eq!(collect(&*tracker), BTreeSet::new());
                // The final query does not need a refresh.
                memory.write(0, 7);
                assert_eq!(collect_final(&*tracker), BTreeSet::from([7]));
            }
        }
    }
}

#[test]
fn unused_memory_needs_one_query() {
    let memory = SimulatedMemory::new(PAGES, 1, 4095);
    let tracker = memory.tracking().start(&layout()).unwrap();
    tracker.refresh(RefreshDetail::Ranges).unwrap();
    assert!(collect(&*tracker).is_empty());
    let sizes = |memory: &SimulatedMemory| {
        let queries = memory.take_queries();
        queries.iter().map(|query| query.size).collect::<Vec<_>>()
    };
    // One for each part of the memory without a gap.
    assert_eq!(sizes(&memory), [RangeSize::Page1G; 2]);
    assert!(collect_final(&*tracker).is_empty());
    assert_eq!(sizes(&memory), [RangeSize::Page1G; 2]);
    // Reads cause queries, but no pages.
    memory.access(BLOCK_PAGES);
    tracker.refresh(RefreshDetail::Blocks).unwrap();
    assert!(collect(&*tracker).is_empty());
    assert_eq!(sizes(&memory)[2..], [RangeSize::Page2M, RangeSize::Page4K]);
}

/// A change can be known only in the cache, or only in the page table.
#[test]
fn final_query_uses_the_cache_and_the_page_table() {
    for detail in [RefreshDetail::Blocks, RefreshDetail::Ranges] {
        let memory = SimulatedMemory::new(PAGES, 1, 4095);
        let tracker = memory.tracking().start(&layout()).unwrap();
        memory.write(0, 1);
        memory.write(0, 3 * BLOCK_PAGES);
        tracker.refresh(detail).unwrap();
        // The bits of the upper levels are reset now.
        memory.write(0, 600);
        memory.write(0, BLOCK_PAGES + 1);
        let expected = BTreeSet::from([1, 600, BLOCK_PAGES + 1, 3 * BLOCK_PAGES]);
        assert_eq!(collect_final(&*tracker), expected);
    }
}

/// Lets each query of a pass fail once, after some of its ranges.
#[test]
fn no_change_is_lost_after_a_failure() {
    let memory = SimulatedMemory::new(PAGES, 1, 1536);
    let pages = some_pages();
    let mut failures = 0;
    for detail in [RefreshDetail::Blocks, RefreshDetail::Ranges] {
        for processed in [0, 1, 511, 513, 5000] {
            for result_is_lost in [false, true] {
                for after in 0.. {
                    let tracker = memory.tracking().start(&layout()).unwrap();
                    pages.iter().for_each(|&page| memory.write(0, page));
                    memory.fail(Failure {
                        after,
                        processed,
                        result_is_lost,
                    });
                    let refreshed = tracker.refresh(detail);
                    let (mut found, collected) = query_all(&*tracker, |tracker, block, pages| {
                        tracker.collect(block, pages)
                    });
                    let failed = !memory.clear_failure();
                    assert_eq!(refreshed.is_err() || collected.is_err(), failed);
                    // Only this query finds what is left.
                    found.extend(collect_final(&*tracker));
                    let missing = pages.difference(&found).collect::<Vec<_>>();
                    assert!(
                        missing.is_empty(),
                        "{detail:?} {after} {processed}: {missing:?}"
                    );
                    if !failed {
                        // This pass needs fewer queries.
                        break;
                    }
                    failures += 1;
                }
            }
        }
    }
    assert!(failures > 100, "{failures}");
}

#[test]
fn tracking_has_one_user() {
    let memory = SimulatedMemory::new(PAGES, 1, 4095);
    let tracking = memory.tracking();
    let tracker = tracking.start(&layout()).unwrap();
    let second = tracking.start(&layout());
    assert!(matches!(second, Err(DirtyTrackingError::InUse)));
    assert!(memory.is_enabled());
    drop(tracker);
    assert!(!memory.is_enabled());
    tracking.start(&layout()).unwrap();
}

/// The state of the bits after an earlier attempt does not matter, also after a second
/// failure.
#[test]
fn start_repairs_an_incomplete_end() {
    // The last attempt disabled the bits of no page, of some pages, or of all pages.
    for disabled in [0, BLOCK_PAGES + 1, PAGES] {
        let memory = SimulatedMemory::new(PAGES, 1, 4095);
        let tracking = memory.tracking();
        let tracker = tracking.start(&layout()).unwrap();
        memory.end_disable_at(disabled);
        drop(tracker);
        assert_eq!(memory.is_enabled(), disabled == 0);

        // The processor caches the translations, and does not set all of the bits.
        for page in some_pages() {
            memory.write(0, page);
        }
        memory.fail_enable();
        assert!(tracking.start(&layout()).is_err());
        let tracker = tracking.start(&layout()).unwrap();
        // This write uses a cached translation.
        for page in some_pages() {
            memory.write(0, page);
        }
        tracker.refresh(RefreshDetail::Ranges).unwrap();
        assert!(collect(&*tracker).is_superset(&some_pages()));

        for page in some_pages() {
            memory.write(0, page);
        }
        assert_eq!(collect_final(&*tracker), some_pages(), "{disabled}");
    }
}

#[test]
fn removal_of_the_vm_does_not_wait_for_the_hypervisor() {
    let memory = SimulatedMemory::new(PAGES, 1, 4095);
    let tracking = memory.tracking();
    let tracker = tracking.start(&layout()).unwrap();
    tracking.vm_ends();
    drop(tracker);
    assert!(memory.is_enabled());
}

/// Processors write all the time, while walkers copy the memory.
struct Race {
    walkers: usize,
    /// Whether a query flushes the cached translations.
    flush: bool,
    error: Option<DeliberateError>,
    /// Another thread refreshes all the time, so a pass can find a change too late.
    other_refresh: bool,
}

impl Race {
    fn new(walkers: usize) -> Self {
        Self {
            walkers,
            flush: true,
            error: None,
            other_refresh: false,
        }
    }
}

/// Returns the pages with lost changes in all passes, and at the end.
///
/// If an error is expected, this stops at the first lost change, because an error does
/// not lose one in each pass.
fn race(race: Race) -> [usize; 2] {
    let Race {
        walkers,
        flush,
        error,
        other_refresh,
    } = race;
    const WRITERS: usize = 3;
    let ram = [
        ram(BLOCK_PAGES - 900..BLOCK_PAGES + 900),
        ram(2 * BLOCK_PAGES..2 * BLOCK_PAGES + 600),
    ];
    let pages = ram
        .iter()
        .flat_map(|ram| ram.start_4k_gpn() as usize..ram.end_4k_gpn() as usize)
        .collect::<Arc<[_]>>();
    assert_eq!(pages.len(), 2400);
    let memory = SimulatedMemory::new(PAGES, WRITERS, 4095);
    memory.flush.store(flush, Ordering::Relaxed);
    let tracker = memory.tracking().start(&ram).unwrap();
    let stop = AtomicBool::new(false);
    let read = |gpa: u64| memory.read((gpa / 4096) as usize);
    let mut test = RaceTest::new(&*tracker, &ram, &read, walkers);
    if let Some(error) = error {
        test = test.with_error(error);
    }
    let mut lost = 0;
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (memory, pages, stop) = (&memory, &pages, &stop);
            scope.spawn(move || {
                let mut index = writer;
                while !stop.load(Ordering::Relaxed) {
                    // This sequence contains each page.
                    index = (index * 61 + 7) % pages.len();
                    memory.write(writer, pages[index]);
                    // Otherwise, a later write hides each lost one.
                    for _ in 0..1000 {
                        std::hint::spin_loop();
                    }
                }
            });
        }
        if other_refresh {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    tracker.refresh(RefreshDetail::Ranges).unwrap();
                    std::thread::yield_now();
                }
            });
        }
        let expects_error = error.is_some() || !flush;
        for pass in 0..if expects_error { 5000 } else { 50 } {
            let detail = [RefreshDetail::Blocks, RefreshDetail::Ranges][pass % 2];
            lost += test.pass(detail).lost;
            if expects_error && lost > 0 {
                break;
            }
        }
        stop.store(true, Ordering::Relaxed);
    });
    [lost, test.finish().lost]
}

#[test]
fn no_change_is_lost_while_the_vm_runs() {
    for walkers in [1, 2, 4] {
        assert_eq!(race(Race::new(walkers)), [0, 0], "{walkers} walkers");
        let [_, lost] = race(Race {
            other_refresh: true,
            ..Race::new(walkers)
        });
        assert_eq!(lost, 0, "{walkers} walkers with another refresh");
    }
}

#[test]
fn race_test_finds_errors() {
    for error in [DeliberateError::ReadBeforeReset, DeliberateError::DropPage] {
        let [lost, _] = race(Race {
            error: Some(error),
            ..Race::new(2)
        });
        assert!(lost > 0, "{error:?} was not found");
    }
    let [lost, _] = race(Race {
        flush: false,
        ..Race::new(2)
    });
    assert!(lost > 0, "the missing flush was not found");
}
