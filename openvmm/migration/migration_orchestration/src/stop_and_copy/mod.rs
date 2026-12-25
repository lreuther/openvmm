// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The orchestration that moves the VM as a whole.
//!
//! It stops the VM first, and then transfers the memory and the state once. The
//! orchestration that uses the decisions and the tasks of the units replaces it.

mod destination;
mod protocol;
mod session;
mod source;
#[cfg(test)]
mod tests;

pub use destination::MigratedVm;
pub use destination::run_destination;
pub use source::run_source;
