// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Orchestrates a live migration on both nodes.
//!
//! This version stops the VM first, and then transfers the memory and the state
//! once. The source continues the VM after each failure until the destination
//! has everything. Only then it declares that it is ready for the ownership
//! transfer.

#![forbid(unsafe_code)]
#![expect(dead_code, reason = "the driver that uses the new modules is missing")]

mod allow_list;
mod clock;
mod decision;
mod gate;
#[expect(
    unused_imports,
    reason = "the driver that uses the messages is missing"
)]
mod protocol;
mod session;
mod stop_and_copy;
mod timeline;
mod transfer;
mod vm;

pub use allow_list::Inventory;
pub use allow_list::is_classified;
pub use stop_and_copy::MigratedVm;
pub use stop_and_copy::run_destination;
pub use stop_and_copy::run_source;
