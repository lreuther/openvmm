// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Results of a run.

use crate::TransportOptions;
use crate::Usage;
use crate::WorkloadOptions;
use serde::Deserialize;
use serde::Serialize;
use std::fmt;
use std::fmt::Display;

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
}

impl NodeReport {
    /// Returns the rate of the data, in Gb/s.
    pub fn goodput(&self) -> f64 {
        self.data_bytes as f64 * 8.0 / 1e9 / self.seconds
    }

    /// Returns the CPU time per 10^9 bytes of data, in seconds.
    pub fn cpu_per_gb(&self) -> Option<f64> {
        Some(self.usage.as_ref()?.process.total() / (self.data_bytes as f64 / 1e9))
    }
}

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
    /// Whether the destination compared the data.
    pub verified: bool,
    /// The measurement of the source.
    pub source: NodeReport,
    /// The measurement of the destination.
    pub destination: NodeReport,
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
