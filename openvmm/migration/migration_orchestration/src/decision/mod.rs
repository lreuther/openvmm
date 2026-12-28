// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The decisions of both nodes.
//!
//! Handling an event has no other effect than the returned actions. These rules
//! keep the cores small enough to explore all orders of events:
//!
//! - Events carry no errors. The driver keeps the first one of the attempt.
//! - Events carry no points in time.
//! - An event that the driver can never create in a state is a bug, and causes a
//!   panic. Data of the other node must never cause such an event.

pub mod destination;
pub mod readiness;
#[cfg(test)]
mod search;
pub mod source;

/// How many tasks take part in the migration.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub struct Participants {
    /// The state units of the VM.
    pub units: usize,
    /// The external resources, for example its disks.
    pub resources: usize,
}

impl Participants {
    fn count(self) -> usize {
        self.units + self.resources
    }
}

/// How the transfer ended.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Outcome {
    Succeeded,
    /// The driver knows the error.
    Failed,
    /// As `Failed`, but the VM already ran on the destination, so it cannot continue on
    /// the source. Only the source uses this.
    Lost,
}
