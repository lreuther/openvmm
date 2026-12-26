// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Statistics about the accesses that wait for missing pages.
//!
//! An access before the VM runs extends the blackout. It means that a unit needs a page
//! for its restore that the source did not know of. The result is still correct.

use inspect::Inspect;
use memory_range::MemoryRange;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::time::Duration;
use std::time::Instant;

/// The accesses before the start that the log contains.
const MAX_EARLY_RANGES: usize = 16;

#[derive(Default)]
pub struct PageWaits(Mutex<State>);

#[derive(Default)]
struct State {
    /// The pages that somebody waits for, and the time of the request.
    waiting: BTreeMap<u64, Instant>,
    processors_run: bool,
    early: EarlyRequests,
    times: WaitTimes,
}

/// The requests before a processor runs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EarlyRequests {
    pub pages: u64,
    /// The first ones.
    pub ranges: Vec<MemoryRange>,
}

/// How long the content of a page needs after its request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Inspect)]
pub struct WaitTimes {
    pub below_1_ms: u64,
    pub below_10_ms: u64,
    pub below_100_ms: u64,
    pub below_1_s: u64,
    pub longer: u64,
    #[inspect(debug)]
    pub longest: Duration,
}

impl WaitTimes {
    fn add(&mut self, time: Duration) {
        let count = match time.as_millis() {
            0 => &mut self.below_1_ms,
            1..10 => &mut self.below_10_ms,
            10..100 => &mut self.below_100_ms,
            100..1000 => &mut self.below_1_s,
            _ => &mut self.longer,
        };
        *count += 1;
        self.longest = self.longest.max(time);
    }
}

/// The access that waits longer than all others.
#[derive(Debug, PartialEq, Eq)]
pub struct LongestWait {
    pub gpa: u64,
    pub time: Duration,
    /// The pages that somebody waits for.
    pub pages: usize,
}

fn pages(range: &MemoryRange) -> std::ops::Range<u64> {
    range.start_4k_gpn()..range.end_4k_gpn()
}

impl PageWaits {
    /// Must precede the request, because the page can arrive directly after it.
    pub fn requested(&self, ranges: &[MemoryRange], now: Instant) {
        let mut state = self.0.lock();
        let requested = ranges.iter().flat_map(pages).map(|page| (page, now));
        state.waiting.extend(requested);
        if !state.processors_run {
            let count = ranges.iter().map(MemoryRange::page_count_4k);
            state.early.pages += count.sum::<u64>();
            let left = MAX_EARLY_RANGES - state.early.ranges.len();
            state.early.ranges.extend(ranges.iter().take(left));
        }
    }

    /// Pages arrived, also if they were present already. The source answers each request,
    /// so no page stays here forever.
    pub fn arrived(&self, range: &MemoryRange, now: Instant) {
        let mut state = self.0.lock();
        while let Some((&page, &since)) = state.waiting.range(pages(range)).next() {
            state.waiting.remove(&page);
            state.times.add(now.saturating_duration_since(since));
        }
    }

    /// From now on, an access does not extend the blackout. Returns the ones before.
    pub fn processors_run(&self) -> EarlyRequests {
        let mut state = self.0.lock();
        state.processors_run = true;
        state.early.clone()
    }

    /// Returns the number of pages that were requested before a processor ran.
    pub fn early_pages(&self) -> u64 {
        self.0.lock().early.pages
    }

    pub fn times(&self) -> WaitTimes {
        self.0.lock().times.clone()
    }

    pub fn longest(&self, now: Instant) -> Option<LongestWait> {
        let state = self.0.lock();
        let (&page, &since) = state.waiting.iter().min_by_key(|(_, since)| **since)?;
        Some(LongestWait {
            gpa: MemoryRange::from_4k_gpn_range(page..page + 1).start(),
            time: now.saturating_duration_since(since),
            pages: state.waiting.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    fn range(pages: std::ops::Range<u64>) -> MemoryRange {
        MemoryRange::from_4k_gpn_range(pages)
    }

    #[test]
    fn waits_end_when_the_page_arrives() {
        let waits = PageWaits::default();
        let start = Instant::now();
        let after = |ms| start + Duration::from_millis(ms);
        waits.requested(&[range(5..7)], start);
        waits.requested(&[range(9..10)], after(100));
        let longest = LongestWait {
            gpa: 5 * 4096,
            time: Duration::from_millis(1500),
            pages: 3,
        };
        assert_eq!(waits.longest(after(1500)), Some(longest));
        // Nobody waits for most of these pages.
        waits.arrived(&range(0..6), after(5));
        waits.arrived(&range(6..100), after(2100));
        assert_eq!(waits.longest(after(3000)), None);
        let times = WaitTimes {
            below_10_ms: 1,
            longer: 2,
            longest: Duration::from_millis(2100),
            ..Default::default()
        };
        assert_eq!(waits.times(), times);
    }

    #[test]
    fn requests_before_the_start_are_listed() {
        let waits = PageWaits::default();
        let now = Instant::now();
        for page in 0..20 {
            waits.requested(&[range(page * 10..page * 10 + 2)], now);
        }
        let early = waits.processors_run();
        assert_eq!((early.pages, early.ranges.len()), (40, 16));
        assert_eq!(early.ranges[1], range(10..12));
        waits.requested(&[range(1000..1001)], now);
        assert_eq!(waits.early_pages(), 40);
    }
}
