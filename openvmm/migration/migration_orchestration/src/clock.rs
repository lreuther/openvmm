// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The clocks of both nodes, and the blackout time.
//!
//! The nodes compare their clocks once, during the setup. The clocks can drift
//! apart afterwards. No decision depends on the result.

use mesh::payload::Protobuf;
use openvmm_defs::migration::BlackoutTime;
use std::sync::LazyLock;
use std::time::Duration;
use std::time::Instant;

/// How often the destination asks for the time of the source.
pub const CLOCK_REQUESTS: u32 = 8;

/// A monotonic time of one node: the nanoseconds since a fixed point in its
/// process.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct HostTime(#[mesh(1)] u64);

impl std::fmt::Debug for HostTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Duration::from_nanos(self.0).fmt(f)
    }
}

impl HostTime {
    pub fn now() -> Self {
        static START: LazyLock<Instant> = LazyLock::new(Instant::now);
        // The first call can be the one that defines the start.
        let start = *START;
        Self(start.elapsed().as_nanos() as u64)
    }

    pub fn since(self, start: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(start.0))
    }

    pub fn microseconds_before(self, microseconds: u64) -> Self {
        Self(self.0.saturating_sub(microseconds.saturating_mul(1000)))
    }
}

/// The comparison of the clocks on the destination.
#[derive(Debug, Default)]
pub struct ClockComparison {
    /// The number of the last request, and when it was sent.
    request: Option<(u32, HostTime)>,
    /// The difference to the clock of the source in nanoseconds, and its largest
    /// possible error.
    best: Option<(i128, Duration)>,
}

impl ClockComparison {
    /// Returns the number of the next request, or `None` after the last one.
    pub fn next_request(&mut self) -> Option<u32> {
        let number = self.request.map_or(0, |(number, _)| number + 1);
        (number < CLOCK_REQUESTS).then(|| {
            self.request = Some((number, HostTime::now()));
            number
        })
    }

    /// Processes a reply. Returns whether it was expected.
    pub fn reply(&mut self, number: u32, source: HostTime) -> bool {
        let received = HostTime::now();
        let Some((_, sent)) = self.request.filter(|&(request, _)| request == number) else {
            return false;
        };
        self.compare(sent, source, received);
        true
    }

    /// The source had the time `source` between two points on this node.
    fn compare(&mut self, sent: HostTime, source: HostTime, received: HostTime) {
        let middle = (i128::from(sent.0) + i128::from(received.0)) / 2;
        let offset = i128::from(source.0) - middle;
        let uncertainty = received.since(sent) / 2;
        if self.best.is_none_or(|(_, best)| uncertainty < best) {
            self.best = Some((offset, uncertainty));
        }
    }

    /// Returns the time from a point on the source to one on this node.
    pub fn blackout(&self, stopped: HostTime, running: HostTime) -> Option<BlackoutTime> {
        let (offset, uncertainty) = self.best?;
        let duration = i128::from(running.0) + offset - i128::from(stopped.0);
        // The other node defines some of the values.
        let duration = u64::try_from(duration.max(0)).unwrap_or(u64::MAX);
        Some(BlackoutTime {
            duration_us: duration / 1000,
            uncertainty_us: uncertainty.as_micros() as u64 + 1,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn shortest_round_trip_is_used() {
        let mut clocks = ClockComparison::default();
        let time = |us: u64| HostTime(us * 1000);
        assert_eq!(clocks.blackout(time(1), time(2)), None);
        // The clock of the source is 1000 s ahead. The replies need longer than
        // the requests.
        let source = |us: u64| time(1_000_000_000 + us);
        clocks.compare(time(100), source(200), time(500));
        clocks.compare(time(1000), source(1010), time(1040));
        clocks.compare(time(2000), source(2010), time(2100));
        let blackout = clocks.blackout(source(5000), time(9000)).unwrap();
        // The error is half of the difference of 20 us.
        assert_eq!(blackout.duration_us, 4000 - 10);
        assert_eq!(blackout.uncertainty_us, 20 + 1);
        // Invalid values have no other effect than a wrong result.
        let max = HostTime(u64::MAX);
        assert_eq!(clocks.blackout(max, time(0)).unwrap().duration_us, 0);
        assert!(clocks.blackout(time(0), max).is_some());
    }

    #[test]
    fn only_the_expected_reply_is_used() {
        let mut clocks = ClockComparison::default();
        assert!(!clocks.reply(0, HostTime(0)));
        let number = clocks.next_request().unwrap();
        assert!(!clocks.reply(number + 1, HostTime(0)));
        assert!(clocks.reply(number, HostTime(0)));
        assert!(clocks.best.is_some());
    }

    #[test]
    fn number_of_requests_is_limited() {
        let mut clocks = ClockComparison::default();
        let numbers = std::iter::from_fn(|| clocks.next_request());
        assert!(numbers.eq(0..CLOCK_REQUESTS));
    }
}
