// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Estimates how long the VM would have to stop for the rest of its memory.
//!
//! The estimate uses what the last pass measured. The blackout must find the
//! changed pages and send them, and both happen in parallel. The larger part
//! counts:
//!
//! ```text
//! time = max(pages / throughput, search / walkers) + preparation of the search
//! ```

use super::source::Estimate;
use crate::vm::PassEstimate;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::NotReadyAction;
use openvmm_defs::migration::ReadinessPolicy;
use std::collections::BTreeSet;
use std::time::Duration;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::FinalQuery;

const PAGE_SIZE: u64 = guestmem::PAGE_SIZE as u64;
/// The pages in 2 MiB, and the ranges of this size in a block.
const RANGE_PAGES: u64 = guestmem::page_bitmap::RANGE_PAGES as u64;
const BLOCK_RANGES: u64 = guestmem::page_bitmap::BLOCK_PAGES as u64 / RANGE_PAGES;

/// How long it takes until all processors and devices have stopped. The VM
/// continues to change memory until then.
const STOP_TIME: Duration = Duration::from_millis(10);
/// The time to query the pages of 2 MiB, until a pass has measured it.
const QUERY_TIME: Duration = Duration::from_micros(12);
/// A pass makes progress if it reduces the rest at least by this factor.
const PROGRESS: f64 = 0.9;
/// So many passes in a row without progress reach the limit.
const MAX_WITHOUT_PROGRESS: u32 = 3;

/// What a pass did.
#[derive(Debug, Copy, Clone)]
pub struct PassReport {
    /// The pages that were sent.
    pub pages: u64,
    /// Until the destination had written everything.
    pub duration: Duration,
    /// The time that all walkers together needed to find the pages.
    pub query: Duration,
    /// What was known when the pass started.
    pub expected: PassEstimate,
    /// How long it took to create `next`.
    pub refresh: Duration,
    /// What is left.
    pub next: PassEstimate,
    /// The pass did not have to reach the target.
    pub paced: bool,
    /// The pass ended early, so it only processed a part of `expected`.
    pub interrupted: bool,
}

/// The result for a pass.
#[derive(Debug, Copy, Clone, PartialEq)]
pub struct Assessment {
    pub estimate: Estimate,
    /// More passes would not help, or there were too many.
    pub limit: bool,
    /// The memory that is left, in bytes.
    pub rest: u64,
    /// Whether `rest` is exact.
    pub exact: bool,
    /// How long the transfer would take. Unknown if no pass sent anything.
    pub time: Option<Duration>,
    /// Bytes per second.
    pub throughput: Option<f64>,
}

/// What a pass measured.
#[derive(Debug, Copy, Clone)]
struct Rates {
    bytes_per_second: f64,
    /// The time to query the pages of 2 MiB, in seconds.
    query: f64,
    /// The changed pages in 2 MiB that have to be queried.
    density: f64,
}

/// Decides after each pass whether the VM can stop.
#[derive(Debug, Clone)]
pub struct Readiness {
    policy: ReadinessPolicy,
    tracking: DirtyTrackingCapabilities,
    walkers: u32,
    /// The size of the RAM.
    pages: u64,
    /// The passes that counted.
    passes: u32,
    without_progress: u32,
    /// The pages that were left after the pass before.
    rest: u64,
    rates: Option<Rates>,
    limits: BTreeSet<&'static str>,
}

impl Readiness {
    /// `ram` is the size of the RAM in bytes.
    pub fn new(
        policy: ReadinessPolicy,
        tracking: DirtyTrackingCapabilities,
        walkers: u32,
        ram: u64,
    ) -> Self {
        let pages = ram / PAGE_SIZE;
        Self {
            policy,
            tracking,
            walkers,
            pages,
            passes: 0,
            without_progress: 0,
            rest: pages,
            rates: None,
            limits: BTreeSet::new(),
        }
    }

    /// The time for the passes is over.
    pub fn time_expired(&mut self) {
        self.limits.insert("the time limit is reached");
    }

    pub fn pass_done(&mut self, report: &PassReport) -> Assessment {
        self.measure(report);
        let hypervisor = report.next.hypervisor;
        let ranges = hypervisor.ranges + hypervisor.blocks * BLOCK_RANGES;
        let density = self.rates.map_or(RANGE_PAGES as f64, |rates| rates.density);
        let changed = hypervisor
            .pages
            .unwrap_or((ranges as f64 * density).ceil() as u64);
        let other = report.next.marked_pages + report.next.held_pages;
        let rest = self.pages.min(changed + other);

        if !report.paced {
            self.passes += 1;
            if self.passes >= self.policy.max_passes {
                self.limits
                    .insert("the largest number of passes is reached");
            }
            if rest as f64 > self.rest as f64 * PROGRESS {
                self.without_progress += 1;
            } else {
                self.without_progress = 0;
            }
            if self.without_progress >= MAX_WITHOUT_PROGRESS {
                self.limits
                    .insert("the VM changes its memory as fast as it can be sent");
            }
        }
        self.rest = rest;

        // A pass that sent nothing says nothing.
        let time = self.rates.map(|rates| {
            // The changes since the last visit of a page, i.e. on average for half
            // of the pass. They continue until the VM has stopped.
            let growth = 1.0 + STOP_TIME.div_duration_f64(report.duration.max(MIN_PASS) / 2);
            let pages = self.pages.min((rest as f64 * growth) as u64);
            let transfer = (pages * PAGE_SIZE) as f64 / rates.bytes_per_second;
            let refresh = report.refresh.as_secs_f64();
            let (search, preparation) = match self.tracking.final_query {
                FinalQuery::Ranges => (ranges as f64 * growth * rates.query, refresh),
                FinalQuery::AllMemory => (refresh, 0.0),
            };
            let walkers = match self.tracking.parallel_queries {
                true => self.walkers,
                false => 1,
            };
            let time = transfer.max(search / f64::from(walkers)) + preparation;
            Duration::try_from_secs_f64(time).unwrap_or(Duration::MAX)
        });
        let above = |limit| time.is_none_or(|time| time > limit);
        let gives_up = match self.policy.not_ready_action {
            NotReadyAction::Abort => true,
            NotReadyAction::StartBlackout => self.policy.max_transfer.is_some_and(above),
        };
        Assessment {
            estimate: match above(self.policy.target_transfer) {
                false => Estimate::Fits,
                true if gives_up => Estimate::TooLong,
                true => Estimate::Above,
            },
            limit: !self.limits.is_empty(),
            rest: rest * PAGE_SIZE,
            exact: hypervisor.pages.is_some(),
            time,
            throughput: self.rates.map(|rates| rates.bytes_per_second),
        }
    }

    fn measure(&mut self, report: &PassReport) {
        if report.pages == 0 {
            return;
        }
        let PassEstimate {
            hypervisor,
            marked_pages,
            // Only the final pass sends these.
            held_pages: _,
        } = report.expected;
        let ranges = (hypervisor.ranges + hypervisor.blocks * BLOCK_RANGES) as f64;
        // Nobody knows how many ranges an interrupted pass has queried.
        let known = ranges != 0.0 && !report.interrupted;
        let query = match known {
            false => self.rates.map(|rates| rates.query),
            true => Some(report.query.as_secs_f64() / ranges),
        };
        // The first pass sends everything, so it does not show what changed.
        let density = match known && self.passes != 0 {
            false => self.rates.map(|rates| rates.density),
            true => Some(report.pages.saturating_sub(marked_pages) as f64 / ranges),
        };
        // The end of a pass takes some time, which matters more for a short one.
        let last = self.rates.filter(|_| report.interrupted);
        let measured = (report.pages * PAGE_SIZE) as f64;
        let measured = measured / report.duration.max(MIN_PASS).as_secs_f64();
        self.rates = Some(Rates {
            bytes_per_second: last.map_or(measured, |rates| rates.bytes_per_second),
            query: query.unwrap_or(QUERY_TIME.as_secs_f64()),
            density: density
                .unwrap_or(RANGE_PAGES as f64)
                .min(RANGE_PAGES as f64),
        });
    }

    /// Describes why the target was not reached.
    pub fn describe(&self, assessment: &Assessment) -> Vec<MigrationErrorItem> {
        let time = match assessment.time {
            Some(time) => format!("{} ms", time.as_millis()),
            None => "not known".into(),
        };
        let target = self.policy.target_transfer.as_millis();
        let rest = assessment.rest.div_ceil(1 << 20);
        let about = if assessment.exact { "" } else { "about " };
        let limits = self.limits.iter().copied().collect::<Vec<_>>();
        [
            ("limit", limits.join(", ")),
            ("passes", self.passes.to_string()),
            ("remaining memory", format!("{about}{rest} MiB")),
            (
                "estimated transfer time",
                format!("{time}, the target is {target} ms"),
            ),
        ]
        .map(|(name, text)| MigrationErrorItem::new(name, text))
        .into()
    }
}

/// Protects the divisions.
const MIN_PASS: Duration = Duration::from_micros(1);

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;
    use virt::dirty_tracking::Estimate as Changes;

    const GIB: u64 = 1 << 30;

    fn policy() -> ReadinessPolicy {
        ReadinessPolicy {
            target_transfer: ms(200),
            max_passes: 10,
            max_brownout: None,
            not_ready_action: NotReadyAction::StartBlackout,
            max_transfer: None,
            blackout_warning: ms(8000),
        }
    }

    fn ms(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    fn tracking(final_query: FinalQuery, parallel_queries: bool) -> DirtyTrackingCapabilities {
        DirtyTrackingCapabilities {
            processors: true,
            devices: true,
            parallel_queries,
            final_query,
        }
    }

    fn exact(pages: u64) -> PassEstimate {
        PassEstimate {
            hypervisor: Changes {
                pages: Some(pages),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn ranges(ranges: u64, marked_pages: u64) -> PassEstimate {
        PassEstimate {
            hypervisor: Changes {
                ranges,
                ..Default::default()
            },
            marked_pages,
            held_pages: 0,
        }
    }

    /// A pass that sends 4 GiB per second.
    fn pass(pages: u64, next: PassEstimate) -> PassReport {
        PassReport {
            pages,
            duration: Duration::from_secs_f64((pages * 4096) as f64 / (4 * GIB) as f64),
            query: Duration::ZERO,
            expected: exact(pages),
            refresh: ms(3),
            next,
            paced: false,
            interrupted: false,
        }
    }

    #[track_caller]
    fn check_time(assessment: Assessment, ms: Duration) {
        let time = assessment.time.unwrap();
        let difference = time.abs_diff(ms).as_secs_f64();
        assert!(
            difference <= ms.as_secs_f64() * 0.02,
            "{time:?} is not {ms:?}"
        );
    }

    #[test]
    fn time_consists_of_the_transfer_and_the_refresh() {
        let log = tracking(FinalQuery::Ranges, false);
        let mut readiness = Readiness::new(policy(), log, 4, 4 * GIB);
        // The first pass takes 1 s. The changes grow by 2% until the VM stops.
        let first = readiness.pass_done(&pass(4 * GIB / 4096, exact(256 * 1024)));
        check_time(first, ms(250 * 102 / 100 + 3));
        assert_eq!((first.estimate, first.rest), (Estimate::Above, GIB));
        assert!(first.exact && !first.limit);
        // The target is 200 ms.
        let mut report = pass(256 * 1024, exact(32 * 1024));
        let second = readiness.pass_done(&report);
        check_time(second, Duration::from_micros(31_250 * 108 / 100 + 3000));
        assert_eq!(second.estimate, Estimate::Fits);
        // Changes for another reason count, too.
        report.next.marked_pages = 256 * 1024;
        assert_eq!(readiness.pass_done(&report).estimate, Estimate::Above);
        // The changes cannot be larger than the RAM.
        report.next.marked_pages = 100 * GIB;
        assert_eq!(readiness.pass_done(&report).rest, 4 * GIB);
    }

    #[test]
    fn number_of_pages_depends_on_the_last_pass() {
        let bits = tracking(FinalQuery::Ranges, false);
        for (walkers, parallel, expected) in [(4, false, 1000), (4, true, 250), (1, true, 1000)] {
            let bits = DirtyTrackingCapabilities {
                parallel_queries: parallel,
                ..bits
            };
            let mut readiness = Readiness::new(policy(), bits, walkers, 64 * GIB);
            let mut report = pass(16 * GIB / 1024, ranges(10_000, 0));
            // The first pass does not show how many pages changed.
            report.expected = ranges(100, 16 * GIB / 1024);
            assert_eq!(readiness.pass_done(&report).rest, 10_000 << 21);
            // In the second one, 8 pages of each range had changed, and 100 for
            // another reason. A query took 10 us.
            // Locked pages are not a part of the pass, but of the rest.
            report.expected = ranges(20_000, 100);
            report.expected.held_pages = 5000;
            report.pages = 160_100;
            report.query = ms(200);
            report.duration = Duration::from_secs(10);
            report.next = ranges(100_000, 7);
            report.next.held_pages = 3;
            let next = readiness.pass_done(&report);
            assert_eq!(next.rest / 4096, 800_010);
            assert!(!next.exact);
            // Sending the pages would take 50 s.
            check_time(next, ms(50_000 * 1002 / 1000));
            // An interrupted pass does not show how many pages changed.
            let mut interrupted = readiness.clone();
            let after = interrupted.pass_done(&PassReport {
                pages: 101,
                query: Duration::ZERO,
                interrupted: true,
                ..report
            });
            assert_eq!(after.rest / 4096, 800_010);
            assert_eq!(after.throughput, next.throughput);
            // With a fast transfer, the queries define the time.
            report.duration = ms(20);
            report.next = ranges(50_000, 0);
            check_time(readiness.pass_done(&report), ms(expected + 3));
        }
    }

    #[test]
    fn query_of_all_memory_takes_as_long_as_a_refresh() {
        let all = tracking(FinalQuery::AllMemory, true);
        let mut readiness = Readiness::new(policy(), all, 4, 64 * GIB);
        let mut report = pass(1000, exact(0));
        report.refresh = ms(600);
        let idle = readiness.pass_done(&report);
        check_time(idle, ms(150));
        assert_eq!(idle.estimate, Estimate::Fits);
        report.refresh = ms(1200);
        assert_eq!(readiness.pass_done(&report).estimate, Estimate::Above);
    }

    #[test]
    fn empty_pass_does_not_change_the_rates() {
        let log = tracking(FinalQuery::Ranges, false);
        let mut readiness = Readiness::new(policy(), log, 4, 4 * GIB);
        let mut empty = pass(0, exact(1024));
        empty.duration = ms(5);
        let unknown = readiness.pass_done(&empty);
        assert_eq!((unknown.time, unknown.estimate), (None, Estimate::Above));
        readiness.pass_done(&pass(GIB / 4096, exact(1024)));
        assert_eq!(readiness.pass_done(&empty).estimate, Estimate::Fits);
        // A policy with a limit does not accept an unknown time.
        let policy = ReadinessPolicy {
            max_transfer: Some(ms(100_000)),
            ..policy()
        };
        let mut readiness = Readiness::new(policy, log, 4, 4 * GIB);
        assert_eq!(readiness.pass_done(&empty).estimate, Estimate::TooLong);
    }

    #[test]
    fn policy_decides_what_is_too_long() {
        let log = tracking(FinalQuery::Ranges, false);
        // The transfer takes about 1 s.
        let report = pass(2 * GIB / 4096, exact(GIB / 1024));
        for (action, max_transfer, expected) in [
            (NotReadyAction::StartBlackout, None, Estimate::Above),
            (NotReadyAction::StartBlackout, Some(1500), Estimate::Above),
            (NotReadyAction::StartBlackout, Some(500), Estimate::TooLong),
            (NotReadyAction::Abort, None, Estimate::TooLong),
            (NotReadyAction::Abort, Some(1500), Estimate::TooLong),
        ] {
            let policy = ReadinessPolicy {
                not_ready_action: action,
                max_transfer: max_transfer.map(ms),
                ..policy()
            };
            let mut readiness = Readiness::new(policy, log, 4, 16 * GIB);
            assert_eq!(readiness.pass_done(&report).estimate, expected);
        }
    }

    #[test]
    fn limits_stay_reached() {
        let log = tracking(FinalQuery::Ranges, false);
        let large = pass(4 * GIB / 4096, exact(GIB / 1024));
        // Each pass leaves the same.
        let mut readiness = Readiness::new(policy(), log, 4, 16 * GIB);
        let limits = [(); 4].map(|()| readiness.pass_done(&large).limit);
        assert_eq!(limits, [false, false, false, true]);
        let result = readiness.pass_done(&large);
        let items = readiness.describe(&result);
        assert!(items[0].error.contains("as fast as"), "{items:?}");
        let small = pass(1000, exact(10));
        assert!(readiness.pass_done(&small).limit);

        // One with progress starts the count again.
        let mut readiness = Readiness::new(policy(), log, 4, 16 * GIB);
        for pages in [262_144, 262_000, 261_000, 200_000, 199_999, 199_998] {
            assert!(!readiness.pass_done(&pass(262_144, exact(pages))).limit);
        }

        let short = ReadinessPolicy {
            max_passes: 2,
            ..policy()
        };
        let mut readiness = Readiness::new(short, log, 4, 16 * GIB);
        let mut paced = large;
        paced.paced = true;
        let reports = [large, paced, paced, large];
        let limits = reports.map(|report| readiness.pass_done(&report).limit);
        assert_eq!(limits, [false, false, false, true]);

        let mut readiness = Readiness::new(policy(), log, 4, 16 * GIB);
        readiness.time_expired();
        assert!(readiness.pass_done(&large).limit);
    }
}
