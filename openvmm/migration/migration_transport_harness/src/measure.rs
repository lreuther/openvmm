// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Measures a node during a workload.

use crate::Usage;
use migration_transport::RoundTrips;
use migration_transport::TransportInstance;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::time::Duration;
use std::time::Instant;

/// The measurement of one node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeReport {
    /// The duration of the transfer, in seconds. The source counts until the
    /// destination has processed everything.
    pub seconds: f64,
    /// The number of messages with data.
    pub messages: u64,
    /// The number of bytes of guest memory.
    pub data_bytes: u64,
    /// What the process of the node used during the transfer. `None` if the
    /// platform is not supported.
    pub usage: Option<Usage>,
    /// The statistics of the transport.
    pub transport: TransportReport,
    /// The duration of the operations that the workload measures, by their name.
    pub times: BTreeMap<String, Distribution>,
}

impl NodeReport {
    /// Returns the rate of the data, in Gb/s.
    pub fn goodput(&self) -> f64 {
        self.data_bytes as f64 * 8.0 / 1e9 / self.seconds
    }

    pub(crate) fn with_times(mut self, name: &str, times: Vec<Duration>) -> Self {
        self.times.insert(name.into(), times.into());
        self
    }

    /// Returns the CPU time per 10^9 bytes of data, in seconds.
    pub fn cpu_per_gb(&self) -> Option<f64> {
        Some(self.usage.as_ref()?.process.total() / (self.data_bytes as f64 / 1e9))
    }
}

/// The statistics of a transport instance at the end of a transfer.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TransportReport {
    /// The connections, in the order of their index.
    pub connections: Vec<ConnectionReport>,
    /// The size of all channel buffers, in bytes.
    pub buffer_memory: u64,
    /// The largest number of bytes that can be ahead of a control frame to the
    /// other node, or `None` if it is not known.
    pub outbound_delay_bound: Option<u64>,
    /// The same for control frames from the other node.
    pub inbound_delay_bound: Option<u64>,
    /// The round trips of control frames during the transfer.
    pub control_round_trips: Distribution,
    /// The number of round trips that exceeded the bounds, given the configured
    /// service of the network.
    pub control_delay_exceeded: u64,
    /// The compression of the messages that the node sent.
    pub compression: Option<CompressionReport>,
}

/// The effect of the compression.
#[derive(Debug, Copy, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CompressionReport {
    /// The size of the messages, in bytes.
    pub content_bytes: u64,
    /// The size of the encoded blocks, in bytes.
    pub encoded_bytes: u64,
    /// The number of compressed blocks.
    pub lz4_blocks: u64,
    /// The number of blocks that did not shrink enough.
    pub raw_blocks: u64,
    /// The number of blocks that contained only zeros.
    pub zero_blocks: u64,
}

/// The use of a connection.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConnectionReport {
    /// The number of bytes sent, including headers.
    pub bytes_sent: u64,
    /// The number of bytes received, including headers.
    pub bytes_received: u64,
    /// The number of system calls to send data.
    pub send_calls: u64,
    /// The number of system calls to receive data.
    pub receive_calls: u64,
    /// The size of the guest memory that had to be copied before it was sent.
    pub guest_bytes_copied: u64,
    /// The time during which the connection had data to send, but accepted
    /// none, in seconds.
    pub blocked_seconds: f64,
}

/// A distribution of times, in microseconds.
#[derive(Debug, Copy, Clone, Default, PartialEq, Serialize, Deserialize)]
#[expect(missing_docs, reason = "the names describe the percentiles")]
pub struct Distribution {
    pub count: u64,
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub p99_9: f64,
    pub max: f64,
}

fn micros(time: Duration) -> f64 {
    time.as_nanos() as f64 / 1e3
}

impl From<&RoundTrips> for Distribution {
    fn from(trips: &RoundTrips) -> Self {
        let percentile = |percent| micros(trips.percentile(percent));
        Self {
            count: trips.count(),
            p50: percentile(50.0),
            p90: percentile(90.0),
            p99: percentile(99.0),
            p99_9: percentile(99.9),
            max: micros(trips.longest),
        }
    }
}

impl From<Vec<Duration>> for Distribution {
    fn from(mut times: Vec<Duration>) -> Self {
        times.sort_unstable();
        let percentile = |percent: f64| {
            let rank = (times.len() as f64 * percent / 100.0).ceil() as usize;
            let time = times.get(rank.saturating_sub(1));
            time.map_or(0.0, |time| micros(*time))
        };
        Self {
            count: times.len() as u64,
            p50: percentile(50.0),
            p90: percentile(90.0),
            p99: percentile(99.0),
            p99_9: percentile(99.9),
            max: percentile(100.0),
        }
    }
}

/// A measurement that has started.
pub struct Measurement {
    usage: Option<Usage>,
    start: Instant,
    report: TransportReport,
}

impl Measurement {
    /// Starts the measurement. All channels must be open, because they determine
    /// the bounds.
    pub fn start(instance: &TransportInstance) -> Self {
        let stats = instance.stats();
        let bounds = stats.control_delay_bounds;
        Self {
            report: TransportReport {
                buffer_memory: stats.buffer_memory,
                outbound_delay_bound: bounds.outbound.total_bytes(),
                inbound_delay_bound: bounds.inbound.total_bytes(),
                ..Default::default()
            },
            usage: Usage::now(),
            start: Instant::now(),
        }
    }

    /// Returns the time since the start, in seconds.
    pub fn seconds(&self) -> f64 {
        self.start.elapsed().as_secs_f64()
    }

    /// Ends the measurement.
    pub fn finish(
        self,
        instance: &TransportInstance,
        seconds: f64,
        messages: u64,
        data_bytes: u64,
    ) -> NodeReport {
        let usage = self
            .usage
            .and_then(|start| Some(Usage::now()?.since(&start)));
        let stats = instance.stats();
        let connections = stats.connections.iter().map(|connection| {
            let counters = &connection.counters;
            ConnectionReport {
                bytes_sent: counters.bytes_sent,
                bytes_received: counters.bytes_received,
                send_calls: counters.send_calls,
                receive_calls: counters.receive_calls,
                guest_bytes_copied: counters.guest_bytes_copied,
                blocked_seconds: counters.write_blocked.as_secs_f64(),
            }
        });
        NodeReport {
            seconds,
            messages,
            data_bytes,
            usage,
            times: BTreeMap::new(),
            transport: TransportReport {
                connections: connections.collect(),
                control_round_trips: (&stats.control_round_trips).into(),
                control_delay_exceeded: stats.control_delay_exceeded,
                compression: stats.compression.map(|stats| CompressionReport {
                    content_bytes: stats.content_bytes,
                    encoded_bytes: stats.encoded_bytes,
                    lz4_blocks: stats.lz4_blocks,
                    raw_blocks: stats.raw_blocks,
                    zero_blocks: stats.zero_blocks,
                }),
                ..self.report
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn percentiles_of_a_list() {
        let times = (1..=1000)
            .rev()
            .map(Duration::from_micros)
            .collect::<Vec<_>>();
        let expected = Distribution {
            count: 1000,
            p50: 500.0,
            p90: 900.0,
            p99: 990.0,
            p99_9: 999.0,
            max: 1000.0,
        };
        assert_eq!(Distribution::from(times), expected);
        assert_eq!(Distribution::from(Vec::new()), Distribution::default());
    }
}
