// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Statistics of instances and channels.

use crate::ControlDelayBounds;
use crate::backend::ConnectionStats;
use inspect::Inspect;
use inspect_counters::SharedCounter;
use pal_async::timer::Instant;
use parking_lot::Mutex;
use std::time::Duration;

/// Statistics of a channel.
///
/// Except for the rates, all values only increase or describe the current
/// state. A user that needs rates for another interval can compare two
/// snapshots.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ChannelStats {
    /// The number of messages and requests sent.
    pub messages_sent: u64,
    /// The size of their content, in bytes.
    pub content_bytes_sent: u64,
    /// The size of all frames sent, in bytes. This includes headers and
    /// responses, and is measured after the compression.
    pub wire_bytes_sent: u64,
    /// The number of messages and requests received.
    pub messages_received: u64,
    /// The size of their content, in bytes.
    pub content_bytes_received: u64,
    /// The size of all frames received, in bytes.
    pub wire_bytes_received: u64,
    /// The rate of the content sent during the last metrics interval, in bytes
    /// per second.
    pub send_rate: u64,
    /// The rate of the content received during the last metrics interval, in
    /// bytes per second.
    pub receive_rate: u64,
    /// The total time for which sends waited for a free receive buffer of the
    /// peer.
    pub credit_wait: Duration,
    /// The total time for which sends waited for the start of a generation.
    pub generation_wait: Duration,
    /// The number of messages that the peer has not processed.
    pub outstanding: u64,
    /// The number of receive buffers of the peer.
    pub window: u64,
    /// The number of acknowledgements sent.
    pub acks_sent: u64,
    /// The number of acknowledgements received.
    pub acks_received: u64,
    /// The number of messages that arrived after a later one.
    pub received_out_of_order: u64,
}

/// Statistics of an instance.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InstanceStats {
    /// The connections, in the order of their index.
    pub connections: Vec<ConnectionRates>,
    /// The number of open channels.
    pub channels: usize,
    /// The size of all channel buffers, in bytes.
    pub buffer_memory: u64,
    /// How much data can be ahead of a control frame.
    pub control_delay_bounds: ControlDelayBounds,
    /// The measured round trips of control frames.
    pub control_round_trips: RoundTrips,
    /// The number of round trips that took longer than the bounds allow with
    /// the configured service guarantees.
    pub control_delay_exceeded: u64,
    /// The compression of messages that this node sent, or `None` if the nodes
    /// did not negotiate it.
    pub compression: Option<CompressionStats>,
}

/// Statistics of the compression.
///
/// Messages that were not compressed do not count.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CompressionStats {
    /// The size of the messages, in bytes.
    pub content_bytes: u64,
    /// The size of their encoded blocks, in bytes.
    pub encoded_bytes: u64,
    /// The number of compressed blocks.
    pub lz4_blocks: u64,
    /// The number of blocks that did not shrink enough.
    pub raw_blocks: u64,
    /// The number of blocks that contained only zeros.
    pub zero_blocks: u64,
}

/// Statistics of a connection with its rates.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionRates {
    /// The counters.
    pub counters: ConnectionStats,
    /// The rate of the bytes sent during the last metrics interval, in bytes
    /// per second.
    pub send_rate: u64,
    /// The rate of the bytes received during the last metrics interval, in bytes
    /// per second.
    pub receive_rate: u64,
}

/// The number of buckets per power of two.
const STEPS: usize = 4;

/// A distribution of round trip times. Its values have an error of at most 25%.
#[derive(Clone, PartialEq, Eq)]
pub struct RoundTrips {
    /// The number of round trips per range. The ranges of a power of two have
    /// the same size.
    buckets: Vec<u32>,
    count: u64,
    /// The last round trip.
    pub last: Duration,
    /// The longest round trip.
    pub longest: Duration,
}

impl Inspect for RoundTrips {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .field("count", self.count)
            .field("last", self.last)
            .field("median", self.percentile(50.0))
            .field("percentile_99", self.percentile(99.0))
            .field("longest", self.longest);
    }
}

impl std::fmt::Debug for RoundTrips {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoundTrips")
            .field("count", &self.count)
            .field("median", &self.percentile(50.0))
            .field("longest", &self.longest)
            .finish()
    }
}

impl Default for RoundTrips {
    fn default() -> Self {
        Self {
            // Enough for 2^40 ns, i.e. 18 minutes.
            buckets: vec![0; 40 * STEPS],
            count: 0,
            last: Duration::ZERO,
            longest: Duration::ZERO,
        }
    }
}

impl RoundTrips {
    /// Returns the number of round trips.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Returns a time that `percent` of the round trips did not exceed.
    pub fn percentile(&self, percent: f64) -> Duration {
        let rank = (self.count as f64 * percent / 100.0).ceil() as u64;
        let mut sum = 0;
        for (i, count) in self.buckets.iter().enumerate() {
            sum += u64::from(*count);
            if sum >= rank.max(1) {
                return Duration::from_nanos(Self::end_of_bucket(i)).min(self.longest);
            }
        }
        self.longest
    }

    pub(crate) fn add(&mut self, time: Duration) {
        let bucket = Self::bucket(time.as_nanos().try_into().unwrap_or(u64::MAX));
        let last = self.buckets.len() - 1;
        self.buckets[bucket.min(last)] += 1;
        self.count += 1;
        self.last = time;
        self.longest = self.longest.max(time);
    }

    /// Returns the bucket of a time. A power of two consists of [`STEPS`]
    /// buckets.
    fn bucket(nanos: u64) -> usize {
        let nanos = nanos.max(STEPS as u64);
        let power = nanos.ilog2() as usize;
        let step = (nanos >> (power - STEPS.ilog2() as usize)) as usize - STEPS;
        power * STEPS + step
    }

    /// Returns the largest time in a bucket.
    fn end_of_bucket(bucket: usize) -> u64 {
        let (power, step) = (bucket / STEPS, bucket % STEPS);
        (((STEPS + step + 1) as u64) << power) / STEPS as u64
    }
}

/// Measures the rate of a counter between two calls.
#[derive(Debug, Default)]
struct Rate {
    last: u64,
    rate: u64,
}

impl Rate {
    fn update(&mut self, value: u64, elapsed: Duration) {
        let nanos = elapsed.as_nanos().max(1);
        let bytes = value.wrapping_sub(self.last);
        self.rate = (u128::from(bytes) * 1_000_000_000 / nanos) as u64;
        self.last = value;
    }
}

/// The rates of the two directions of a channel or a connection.
#[derive(Debug, Default)]
pub(crate) struct Rates(Mutex<RateState>);

#[derive(Debug, Default)]
struct RateState {
    updated: Option<Instant>,
    sent: Rate,
    received: Rate,
}

impl Rates {
    /// Computes the rates since the last call.
    pub fn update(&self, sent: u64, received: u64, now: Instant) {
        let mut state = self.0.lock();
        // The first interval starts with the channel.
        if let Some(last) = state.updated.replace(now) {
            let elapsed = now.saturating_sub(last);
            state.sent.update(sent, elapsed);
            state.received.update(received, elapsed);
        } else {
            state.sent.last = sent;
            state.received.last = received;
        }
    }

    /// Returns the rates of the bytes sent and received per second.
    pub fn get(&self) -> (u64, u64) {
        let state = self.0.lock();
        (state.sent.rate, state.received.rate)
    }
}

impl Inspect for Rates {
    fn inspect(&self, req: inspect::Request<'_>) {
        let (sent, received) = self.get();
        req.respond()
            .field("send_rate", sent)
            .field("receive_rate", received);
    }
}

/// Counts what [`ChannelStats`] reports.
#[derive(Debug, Default, Inspect)]
pub(crate) struct ChannelCounters {
    pub messages_sent: SharedCounter,
    pub content_bytes_sent: SharedCounter,
    pub wire_bytes_sent: SharedCounter,
    pub messages_received: SharedCounter,
    pub content_bytes_received: SharedCounter,
    pub wire_bytes_received: SharedCounter,
    pub credit_wait_ns: SharedCounter,
    pub generation_wait_ns: SharedCounter,
    pub acks_sent: SharedCounter,
    pub acks_received: SharedCounter,
    #[inspect(flatten)]
    pub rates: Rates,
    /// The values in the last metrics event.
    #[inspect(skip)]
    pub reported: Mutex<ChannelStats>,
}

impl ChannelCounters {
    pub fn update_rates(&self, now: Instant) {
        self.rates.update(
            self.content_bytes_sent.get(),
            self.content_bytes_received.get(),
            now,
        );
    }

    /// Returns the statistics without those that describe the current state.
    pub fn stats(&self) -> ChannelStats {
        let (send_rate, receive_rate) = self.rates.get();
        ChannelStats {
            messages_sent: self.messages_sent.get(),
            content_bytes_sent: self.content_bytes_sent.get(),
            wire_bytes_sent: self.wire_bytes_sent.get(),
            messages_received: self.messages_received.get(),
            content_bytes_received: self.content_bytes_received.get(),
            wire_bytes_received: self.wire_bytes_received.get(),
            send_rate,
            receive_rate,
            credit_wait: Duration::from_nanos(self.credit_wait_ns.get()),
            generation_wait: Duration::from_nanos(self.generation_wait_ns.get()),
            acks_sent: self.acks_sent.get(),
            acks_received: self.acks_received.get(),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn percentiles_are_close_to_the_real_values() {
        let mut trips = RoundTrips::default();
        assert_eq!(trips.percentile(50.0), Duration::ZERO);
        for micros in 1..=1000 {
            trips.add(Duration::from_micros(micros));
        }
        assert_eq!(trips.count(), 1000);
        assert_eq!(trips.longest, Duration::from_micros(1000));
        assert_eq!(trips.percentile(100.0), Duration::from_micros(1000));
        for percent in [1.0, 10.0, 50.0, 90.0, 99.0] {
            let expected = Duration::from_micros((percent * 10.0) as u64);
            let actual = trips.percentile(percent);
            assert!(
                (expected..=expected * 5 / 4).contains(&actual),
                "{percent}: {actual:?}"
            );
        }
        // Extreme values have a bucket.
        for time in [Duration::ZERO, Duration::MAX] {
            trips.add(time);
        }
    }

    #[test]
    fn rates_describe_the_last_interval() {
        let rates = Rates::default();
        let start = Instant::now();
        rates.update(500, 0, start);
        assert_eq!(rates.get(), (0, 0));
        rates.update(1500, 300, start + Duration::from_millis(500));
        assert_eq!(rates.get(), (2000, 600));
        rates.update(1500, 400, start + Duration::from_millis(1500));
        assert_eq!(rates.get(), (0, 100));
    }
}
