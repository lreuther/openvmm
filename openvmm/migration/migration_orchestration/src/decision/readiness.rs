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
//!
//! If the policy allows this, the VM can also run on the destination before all of its
//! memory has arrived. The blackout then only sends the pages that the restore needs, and
//! a list of the missing ones. The search does not become shorter:
//!
//! ```text
//! time = search / walkers + (restore pages + list) / throughput + preparation
//! ```

use super::source::Estimate;
use crate::vm::PassEstimate;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::NotReadyAction;
use openvmm_defs::migration::ReadinessPolicy;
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
/// A pass makes progress if it reduces the rest at least by this factor. This is only
/// information, because the client decides how many passes it wants.
const PROGRESS: f64 = 0.9;

/// What a complete pass did.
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
}

/// The result for a pass.
#[derive(Debug, Copy, Clone, PartialEq)]
pub struct Assessment {
    pub estimate: Estimate,
    /// The policy does not allow another pass.
    pub limit: bool,
    /// The memory that is left, in bytes.
    pub rest: u64,
    /// Whether `rest` is exact.
    pub exact: bool,
    /// How long the transfer would take. Unknown if no pass sent anything.
    pub time: Option<Duration>,
    /// The same if the VM runs before all memory has arrived.
    pub post_copy: Option<PostCopyTimes>,
    /// Bytes per second.
    pub throughput: Option<f64>,
}

/// The expected times if the VM runs before all of its memory has arrived.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct PostCopyTimes {
    /// How long the transfer would take that the restore has to wait for.
    pub blackout: Duration,
    /// How long pages would be missing afterwards.
    pub missing: Duration,
}

/// The size of a range in the list of missing pages, and of the list for a block that
/// has many ranges.
const LIST_RANGE: u64 = 8;
const LIST_BLOCK: u64 = guestmem::page_bitmap::BLOCK_PAGES as u64 / 8;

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
    /// The complete passes.
    passes: u32,
    /// The last ones of them that did not make the rest smaller.
    without_progress: u32,
    /// The pages that were left after the pass before.
    rest: u64,
    /// How long the last pass took.
    duration: Duration,
    rates: Option<Rates>,
    /// How many bytes per second the destination can add to the memory of a running VM,
    /// if this is limited.
    installation_rate: Option<f64>,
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
            duration: Duration::ZERO,
            rates: None,
            installation_rate: None,
        }
    }

    /// Sets a limit of the destination for missing pages, in bytes per second. 0 is no
    /// limit.
    pub fn set_installation_rate(&mut self, rate: u64) {
        self.installation_rate = (rate != 0).then_some(rate as f64);
    }

    /// Returns how many of the last passes did not make the rest smaller.
    pub fn without_progress(&self) -> u32 {
        self.without_progress
    }

    /// Returns how many pages of a pass would be sent.
    fn pages(&self, next: &PassEstimate) -> u64 {
        let ranges = next.hypervisor.ranges + next.hypervisor.blocks * BLOCK_RANGES;
        let density = self.rates.map_or(RANGE_PAGES as f64, |rates| rates.density);
        let changed = next.hypervisor.pages;
        let changed = changed.unwrap_or((ranges as f64 * density).ceil() as u64);
        self.pages
            .min(changed + next.marked_pages + next.held_pages)
    }

    /// Whether a pass that only has to keep the rest small is useful now.
    pub fn is_paced_pass_useful(&self, next: &PassEstimate) -> bool {
        self.rates.is_some_and(|rates| {
            let time = (self.pages(next) * PAGE_SIZE) as f64 / rates.bytes_per_second;
            time >= self.policy.target_transfer.as_secs_f64() / 2.0
        })
    }

    /// Evaluates what a complete pass has left.
    pub fn pass_done(&mut self, report: &PassReport) -> Assessment {
        self.measure(report);
        self.passes += 1;
        let rest = self.pages(&report.next);
        match rest as f64 > self.rest as f64 * PROGRESS {
            true => self.without_progress += 1,
            false => self.without_progress = 0,
        }
        self.rest = rest;
        self.duration = report.duration;
        self.assess(&report.next, report.refresh, Duration::ZERO)
    }

    /// Evaluates what is left. `refresh` is the time that it took to create `next`, and
    /// `waited` the time since the last pass.
    pub fn assess(&self, next: &PassEstimate, refresh: Duration, waited: Duration) -> Assessment {
        let hypervisor = next.hypervisor;
        let ranges = hypervisor.ranges + hypervisor.blocks * BLOCK_RANGES;
        let rest = self.pages(next);

        // A pass that sent nothing says nothing.
        let times = self.rates.map(|rates| {
            // The changes since the last visit of a page, i.e. on average for half
            // of the pass. They continue until the VM has stopped.
            let age = self.duration.max(MIN_PASS) / 2 + waited;
            let growth = 1.0 + STOP_TIME.div_duration_f64(age);
            let pages = self.pages.min((rest as f64 * growth) as u64);
            let transfer = (pages * PAGE_SIZE) as f64 / rates.bytes_per_second;
            let refresh = refresh.as_secs_f64();
            let (search, preparation) = match self.tracking.final_query {
                FinalQuery::Ranges => (ranges as f64 * growth * rates.query, refresh),
                FinalQuery::AllMemory => (refresh, 0.0),
            };
            let walkers = match self.tracking.parallel_queries {
                true => self.walkers,
                false => 1,
            };
            let search = search / f64::from(walkers);
            let duration = |seconds| Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX);
            // The source sends these before the restore starts.
            let needed = next.held_pages.min(pages);
            let missing = pages - needed;
            let blocks = self
                .pages
                .div_ceil(guestmem::page_bitmap::BLOCK_PAGES as u64);
            let list = (missing * LIST_RANGE).min(blocks * LIST_BLOCK);
            let needed = (needed * PAGE_SIZE + list) as f64 / rates.bytes_per_second;
            let rate = self.installation_rate.unwrap_or(f64::INFINITY);
            let rate = rate.min(rates.bytes_per_second);
            let post_copy = PostCopyTimes {
                blackout: duration(search + needed + preparation),
                missing: duration((missing * PAGE_SIZE) as f64 / rate),
            };
            (duration(transfer.max(search) + preparation), post_copy)
        });
        let time = times.map(|(time, _)| time);
        let post_copy = times
            .map(|(_, times)| times)
            .filter(|_| self.policy.not_ready_action == NotReadyAction::PostCopy);
        let above = |time: Option<Duration>, limit| time.is_none_or(|time| time > limit);
        let above_max = |time, limit: Option<Duration>| limit.is_some_and(|max| above(time, max));
        // The search for the changes is a part of both blackouts. If it needs longer than the
        // transfer, or if nobody knows the times, missing pages would only be a risk.
        let is_shorter = times.is_some_and(|(time, post_copy)| post_copy.blackout < time);
        let action = self.policy.not_ready_action;
        let force = self.policy.force_post_copy && action == NotReadyAction::PostCopy;
        let action = match action {
            NotReadyAction::PostCopy if !is_shorter && !force => NotReadyAction::StartBlackout,
            action => action,
        };
        let otherwise = match action {
            NotReadyAction::Abort => Estimate::TooLong,
            NotReadyAction::StartBlackout if above_max(time, self.policy.max_transfer) => {
                Estimate::TooLong
            }
            NotReadyAction::StartBlackout => Estimate::Above,
            NotReadyAction::PostCopy
                if above_max(post_copy.map(|t| t.blackout), self.policy.max_transfer)
                    || above_max(post_copy.map(|t| t.missing), self.policy.max_post_copy) =>
            {
                Estimate::TooLong
            }
            NotReadyAction::PostCopy => Estimate::PostCopy,
        };
        Assessment {
            estimate: match (above(time, self.policy.target_transfer), otherwise) {
                (false, Estimate::PostCopy) if force => Estimate::FitsPostCopy,
                // The other limits of the policy apply in any case.
                (false, _) if !force => Estimate::Fits,
                (_, otherwise) => otherwise,
            },
            limit: self.passes >= self.policy.max_passes,
            rest: rest * PAGE_SIZE,
            exact: hypervisor.pages.is_some(),
            time,
            post_copy,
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
        let known = ranges != 0.0;
        let query = match known {
            false => self.rates.map(|rates| rates.query),
            true => Some(report.query.as_secs_f64() / ranges),
        };
        // The first pass sends everything, so it does not show what changed.
        let density = match known && self.passes != 0 {
            false => self.rates.map(|rates| rates.density),
            true => Some(report.pages.saturating_sub(marked_pages) as f64 / ranges),
        };
        let sent = (report.pages * PAGE_SIZE) as f64;
        self.rates = Some(Rates {
            bytes_per_second: sent / report.duration.max(MIN_PASS).as_secs_f64(),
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
        let passes = match self.without_progress {
            0 => self.passes.to_string(),
            last => format!("{}, the last {last} without progress", self.passes),
        };
        let mut items = vec![
            ("limit", "the largest number of passes is reached".into()),
            ("passes", passes),
            ("remaining memory", format!("{about}{rest} MiB")),
            (
                "estimated transfer time",
                format!("{time}, the target is {target} ms"),
            ),
        ];
        if let Some(PostCopyTimes { blackout, missing }) = assessment.post_copy {
            let time = |time: Duration, max: Option<Duration>| match max {
                Some(max) => format!("{} ms of at most {} ms", time.as_millis(), max.as_millis()),
                None => format!("{} ms", time.as_millis()),
            };
            items.extend([
                (
                    "estimated transfer time with missing pages",
                    time(blackout, self.policy.max_transfer),
                ),
                (
                    "estimated time until no page is missing",
                    time(missing, self.policy.max_post_copy),
                ),
            ]);
        }
        let items = items.into_iter();
        items
            .map(|(name, text)| MigrationErrorItem::new(name, text))
            .collect()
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
            not_ready_action: NotReadyAction::StartBlackout,
            max_transfer: None,
            max_post_copy: None,
            force_post_copy: false,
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

    /// The rest must stay small until all units are prepared.
    #[test]
    fn paced_pass_starts_at_half_of_the_target() {
        let log = tracking(FinalQuery::Ranges, false);
        let mut readiness = Readiness::new(policy(), log, 4, 4 * GIB);
        // Nobody knows the throughput yet.
        assert!(!readiness.is_paced_pass_useful(&exact(4 * GIB / 4096)));
        readiness.pass_done(&pass(4 * GIB / 4096, exact(1000)));
        // 100 ms are 4/10 GiB.
        let half = 4 * GIB / 10 / 4096;
        assert!(!readiness.is_paced_pass_useful(&exact(half - 1000)));
        assert!(readiness.is_paced_pass_useful(&exact(half + 1000)));
        let mut marked = exact(0);
        marked.marked_pages = half + 1000;
        assert!(readiness.is_paced_pass_useful(&marked));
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
    fn missing_pages_shorten_the_blackout() {
        let log = tracking(FinalQuery::Ranges, false);
        // 1 GiB is left. The restore needs 16 MiB of it.
        let mut report = pass(2 * GIB / 4096, exact(GIB / 4096 - 4096));
        report.next.held_pages = 4096;
        // 4 ms for these pages, 0.1 ms for the list, and 3 ms for the refresh.
        for (max_transfer, max_post_copy, rate, expected) in [
            (None, None, 0, Estimate::PostCopy),
            (Some(8), Some(270), 0, Estimate::PostCopy),
            (Some(6), None, 0, Estimate::TooLong),
            (None, Some(240), 0, Estimate::TooLong),
            // The destination needs 1 s for them.
            (None, Some(1100), GIB, Estimate::PostCopy),
            (None, Some(900), GIB, Estimate::TooLong),
            // This is faster than the connection.
            (None, Some(270), 100 * GIB, Estimate::PostCopy),
        ] {
            let policy = ReadinessPolicy {
                not_ready_action: NotReadyAction::PostCopy,
                max_transfer: max_transfer.map(ms),
                max_post_copy: max_post_copy.map(ms),
                ..policy()
            };
            let mut readiness = Readiness::new(policy, log, 4, 16 * GIB);
            readiness.set_installation_rate(rate);
            let result = readiness.pass_done(&report);
            // The changes grow by 4% until the VM stops.
            check_time(result, ms(250 * 104 / 100 + 3));
            assert_eq!(result.estimate, expected, "{result:?}");
            assert_eq!(readiness.describe(&result).len(), 6);
            // Nothing is missing if the target can be reached without this.
            report.next = exact(1000);
            assert_eq!(readiness.pass_done(&report).estimate, Estimate::Fits);
            report.next = exact(GIB / 4096 - 4096);
            report.next.held_pages = 4096;
        }
    }

    /// The search for the changes defines both blackouts.
    #[test]
    fn missing_pages_need_an_advantage() {
        let log = tracking(FinalQuery::AllMemory, true);
        let mut report = pass(2 * GIB / 4096, exact(1000));
        report.refresh = ms(1200);
        for (max_transfer, expected) in [
            (None, Estimate::Above),
            (Some(1000), Estimate::Above),
            (Some(200), Estimate::TooLong),
        ] {
            let policy = ReadinessPolicy {
                not_ready_action: NotReadyAction::PostCopy,
                max_transfer: max_transfer.map(ms),
                ..policy()
            };
            let mut readiness = Readiness::new(policy, log, 4, 16 * GIB);
            let result = readiness.pass_done(&report);
            check_time(result, ms(300));
            assert_eq!(result.estimate, expected, "{result:?}");
        }
        // The transfer needs longer than the search.
        report.next = exact(GIB / 1024);
        let policy = ReadinessPolicy {
            not_ready_action: NotReadyAction::PostCopy,
            ..policy()
        };
        let mut readiness = Readiness::new(policy, log, 4, 16 * GIB);
        assert_eq!(readiness.pass_done(&report).estimate, Estimate::PostCopy);
    }

    /// Without the option, none of these has missing pages.
    #[test]
    fn policy_can_force_missing_pages() {
        let log = tracking(FinalQuery::AllMemory, true);
        // The search defines both blackouts, and the target is reached or not.
        for (refresh, max_transfer, max_post_copy, normal, forced) in [
            (400, None, None, Estimate::Fits, Estimate::FitsPostCopy),
            (1200, None, None, Estimate::Above, Estimate::PostCopy),
            // The other limits still apply.
            (400, None, Some(1), Estimate::Fits, Estimate::TooLong),
            (1200, Some(1000), None, Estimate::Above, Estimate::PostCopy),
            (1200, Some(200), None, Estimate::TooLong, Estimate::TooLong),
            (1200, None, Some(1), Estimate::Above, Estimate::TooLong),
        ] {
            for (force_post_copy, expected) in [(false, normal), (true, forced)] {
                let policy = ReadinessPolicy {
                    not_ready_action: NotReadyAction::PostCopy,
                    max_transfer: max_transfer.map(ms),
                    max_post_copy: max_post_copy.map(ms),
                    force_post_copy,
                    ..policy()
                };
                let mut report = pass(2 * GIB / 4096, exact(10_000));
                report.refresh = ms(refresh);
                let mut readiness = Readiness::new(policy, log, 4, 16 * GIB);
                let result = readiness.pass_done(&report);
                assert_eq!(result.estimate, expected, "{policy:?} {result:?}");
                assert!(!result.limit);
            }
        }
    }

    /// Only the number of passes is a limit. The client learns that more of them would not help.
    #[test]
    fn passes_without_progress_are_no_limit() {
        let log = tracking(FinalQuery::Ranges, false);
        let large = pass(4 * GIB / 4096, exact(GIB / 1024));
        // Each pass after the first one leaves the same.
        let mut readiness = Readiness::new(policy(), log, 4, 16 * GIB);
        let limits = [(); 10].map(|()| readiness.pass_done(&large).limit);
        let mut expected = [false; 10];
        expected[9] = true;
        assert_eq!(limits, expected);
        let result = readiness.pass_done(&large);
        let items = readiness.describe(&result);
        assert_eq!(items[1].error, "11, the last 10 without progress");
        // One with progress starts the count again.
        let result = readiness.pass_done(&pass(1000, exact(10)));
        assert!(result.limit);
        assert_eq!(readiness.describe(&result)[1].error, "12");
    }

    /// The VM continues to run while the units prepare after the last pass.
    #[test]
    fn estimate_can_follow_the_last_pass() {
        let log = tracking(FinalQuery::Ranges, false);
        let mut readiness = Readiness::new(policy(), log, 4, 4 * GIB);
        let last = readiness.pass_done(&pass(GIB / 4096, exact(1000)));
        assert_eq!(last.estimate, Estimate::Fits);
        let later = readiness.assess(&exact(256 * 1024), ms(3), ms(2000));
        assert_eq!((later.estimate, later.rest), (Estimate::Above, GIB));
        // The changes of 10 ms are small after 2 s.
        check_time(later, ms(251 + 3));
    }

    /// Without the times, nobody knows whether missing pages have an advantage.
    #[test]
    fn unknown_time_is_no_reason_for_missing_pages() {
        let log = tracking(FinalQuery::Ranges, false);
        for (force_post_copy, expected) in [(false, Estimate::Above), (true, Estimate::PostCopy)] {
            let policy = ReadinessPolicy {
                not_ready_action: NotReadyAction::PostCopy,
                force_post_copy,
                ..policy()
            };
            let mut readiness = Readiness::new(policy, log, 4, 4 * GIB);
            assert_eq!(
                readiness.pass_done(&pass(0, exact(1024))).estimate,
                expected
            );
        }
    }
}
