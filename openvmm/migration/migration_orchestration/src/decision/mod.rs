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

#![expect(dead_code, reason = "nobody uses missing pages yet")]

pub mod destination;
pub mod readiness;
#[cfg(test)]
mod search;
pub mod source;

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
