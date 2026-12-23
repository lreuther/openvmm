// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Orchestrates a live migration on both nodes.
//!
//! This version stops the VM first, and then transfers the memory and the state
//! once. The source continues the VM after each failure until the destination
//! has everything. Only then it declares that it is ready for the ownership
//! transfer.

#![forbid(unsafe_code)]

mod destination;
mod protocol;
mod session;
mod source;
#[cfg(test)]
mod tests;

pub use destination::MigratedVm;
pub use destination::run_destination;
pub use source::run_source;
