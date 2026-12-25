// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Orchestrates a live migration on both nodes.
//!
//! This version stops the VM first, and then transfers the memory and the state
//! once.
//!
//! The source continues the VM after each failure until it has saved and released
//! the complete state. Then it declares that it is ready for the ownership transfer,
//! also if the content is still on its way. From this time on, only the client
//! decides where the VM runs.
//!
//! Each node consists of three parts:
//!
//! - The decision core is a state machine. It receives events, and returns
//!   what to do. It has no I/O and no clock, so a test can explore all orders of
//!   events.
//! - The driver runs the operations, and turns their results into events.
//! - The transfer moves the content of the VM. Each state unit has its own task
//!   and its own channel, so the units and the memory do not wait for each
//!   other. The tasks report what they did, and the core opens the gates
//!   between them.

#![forbid(unsafe_code)]

mod allow_list;
mod clock;
#[cfg_attr(not(test), expect(dead_code, reason = "the memory passes are missing"))]
mod decision;
mod driver;
mod gate;
mod protocol;
mod session;
#[cfg(test)]
mod tests;
mod timeline;
mod transfer;
mod vm;

pub use allow_list::Inventory;
pub use allow_list::is_classified;
pub use driver::destination::run_destination;
pub use driver::source::run_source;
pub use vm::Owner;
pub use vm::OwnerEvent;
pub use vm::OwnerRequest;
pub use vm::Unit;
pub use vm::UnitControl;
pub use vm::UnitError;
pub use vm::Vm;
