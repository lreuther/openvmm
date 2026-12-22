// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the live migration data transport as a component, outside of a VM.
//!
//! The source runs a [workload](WorkloadOptions) and the destination verifies
//! it. Both nodes measure their CPU time. The nodes can be
//!
//! - in one process, see [`run_loopback`],
//! - in two processes on one computer, see [`run_local`], or
//! - on two hosts, see [`run_listener`] and [`run_connector`].

mod faults;
mod measure;
mod memory;
mod report;
mod size;
mod topology;
mod usage;
mod workload;

pub use faults::FaultKind;
pub use faults::FaultOptions;
pub use faults::FaultReport;
pub use faults::Resources;
pub use faults::run_local_faults;
pub use faults::run_loopback_faults;
pub use measure::CompressionReport;
pub use measure::ConnectionReport;
pub use measure::Distribution;
pub use measure::NodeReport;
pub use measure::TransportReport;
pub use memory::Fill;
pub use report::RunReport;
pub use size::ByteSize;
pub use topology::BackendKind;
pub use topology::TransportOptions;
pub use topology::run_connector;
pub use topology::run_listener;
pub use topology::run_local;
pub use topology::run_local_destination;
pub use topology::run_loopback;
pub use usage::ThreadUsage;
pub use usage::Usage;
pub use workload::LatencyReport;
pub use workload::WorkloadKind;
pub use workload::WorkloadOptions;
