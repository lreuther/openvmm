// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Results of a run.

use crate::Distribution;
use crate::LatencyReport;
use crate::NodeReport;
use crate::TransportOptions;
use crate::WorkloadOptions;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Display;

/// The result of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunReport {
    /// How the nodes were connected.
    pub topology: String,
    /// Whether both nodes ran in one process. Then the usage of each node
    /// contains both.
    pub shared_process: bool,
    /// The options of the transport.
    pub transport: TransportOptions,
    /// The options of the workload.
    pub workload: WorkloadOptions,
    /// The data that arrived per second, in Gb/s.
    pub goodput_gbps: f64,
    /// The latency of requests, if the workload measures it.
    pub latency: Option<LatencyReport>,
    /// The duration of the operations that the workload measures, by their name.
    pub times: BTreeMap<String, Distribution>,
    /// Whether the destination compared the data.
    pub verified: bool,
    /// The measurement of the source.
    pub source: NodeReport,
    /// The measurement of the destination.
    pub destination: NodeReport,
}

fn write_times(f: &mut fmt::Formatter<'_>, name: &str, times: &Distribution) -> fmt::Result {
    if times.count == 0 {
        return Ok(());
    }
    writeln!(
        f,
        "{name}: median {:.0} us, 99% {:.0} us, 99.9% {:.0} us, \
         maximum {:.0} us ({} samples)",
        times.p50, times.p99, times.p99_9, times.max, times.count,
    )
}

impl Display for RunReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{:.2} Gb/s: {} messages with {:.3} GB in {:.3} s{}",
            self.goodput_gbps,
            self.source.messages,
            self.source.data_bytes as f64 / 1e9,
            self.source.seconds,
            if self.verified { ", verified" } else { "" },
        )?;
        write_times(
            f,
            "round trips of control frames",
            &self.source.transport.control_round_trips,
        )?;
        if let Some(latency) = &self.latency {
            write_times(f, "round trips of requests, idle", &latency.idle)?;
            write_times(f, "round trips of requests, loaded", &latency.loaded)?;
        }
        for (name, times) in &self.times {
            write_times(f, name, times)?;
        }
        let transport = &self.source.transport;
        if let Some((outbound, inbound)) = transport
            .outbound_delay_bound
            .zip(transport.inbound_delay_bound)
        {
            writeln!(
                f,
                "bound for control frames: {outbound} bytes to the destination, \
                 {inbound} bytes to the source"
            )?;
        }
        if let Some(compression) = &transport.compression {
            let ratio = compression.content_bytes as f64 / compression.encoded_bytes.max(1) as f64;
            writeln!(
                f,
                "compression ratio {ratio:.2}: {} compressed blocks, {} uncompressed, {} zero",
                compression.lz4_blocks, compression.raw_blocks, compression.zero_blocks,
            )?;
        }
        if transport.connections.len() > 1 {
            let sent = transport.connections.iter().map(|c| c.bytes_sent);
            let total = sent.clone().sum::<u64>() as f64;
            let shares = sent.map(|sent| format!("{:.1}%", sent as f64 / total * 100.0));
            writeln!(
                f,
                "share of each connection: {}",
                shares.collect::<Vec<_>>().join(", ")
            )?;
        }
        let nodes = if self.shared_process {
            vec![("both nodes", &self.source)]
        } else {
            vec![("source", &self.source), ("destination", &self.destination)]
        };
        for (name, node) in nodes {
            let (Some(usage), Some(per_gb)) = (&node.usage, node.cpu_per_gb()) else {
                continue;
            };
            writeln!(
                f,
                "{name}: {per_gb:.3} CPU s/GB ({:.2} s user, {:.2} s kernel), peak memory {:.0} MB",
                usage.process.user,
                usage.process.kernel,
                usage.peak_memory as f64 / 1e6,
            )?;
            for (thread, usage) in &usage.threads {
                if usage.total() >= 0.01 {
                    writeln!(
                        f,
                        "  {thread:<16} {:>5.1}% ({:.2} s user, {:.2} s kernel)",
                        usage.total() / node.seconds * 100.0,
                        usage.user,
                        usage.kernel,
                    )?;
                }
            }
        }
        Ok(())
    }
}
