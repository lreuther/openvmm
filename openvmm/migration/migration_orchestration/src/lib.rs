// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Orchestrates a live migration on both nodes.
//!
//! This version stops the VM first, and then transfers the memory and the state
//! once. The source continues the VM after each failure until the destination
//! has everything. Only then it declares that it is ready for the ownership
//! transfer.

#![forbid(unsafe_code)]

#[expect(dead_code, reason = "the orchestration does not use the decisions yet")]
mod decision;
mod stop_and_copy;
#[cfg_attr(not(test), expect(dead_code, reason = "only the decisions use it yet"))]
mod transfer;
mod vm;

pub use stop_and_copy::MigratedVm;
pub use stop_and_copy::run_destination;
pub use stop_and_copy::run_source;
