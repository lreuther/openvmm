// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What the orchestration needs from the VM, and from its owner.

use futures::future::BoxFuture;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use thiserror::Error;
use virt::dirty_tracking::Estimate;

/// A VM that takes part in a migration.
pub struct Vm {
    /// The ranges of the guest memory that contain RAM, in ascending order.
    pub ram: Vec<MemoryRange>,
    /// The guest memory.
    pub guest_memory: GuestMemory,
    /// The number of virtual processors.
    pub processors: u32,
    /// All state units. Nobody else controls them during the attempt.
    pub units: Vec<Unit>,
    /// Whether the VM runs, and not only waits. Ignored on the destination.
    pub running: bool,
}

/// What a pass has to do.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct PassEstimate {
    /// The changes by the VM.
    pub hypervisor: Estimate,
    /// The pages that changed for another reason, or that were never sent.
    pub marked_pages: u64,
    /// The pages that are locked for writing, which only the final pass sends.
    pub held_pages: u64,
}

/// A part of the VM with its own state.
pub struct Unit {
    /// Identifies the unit on both nodes.
    pub name: String,
    /// The indices of the units that must be restored and started before.
    pub dependencies: Vec<usize>,
    /// The indices of the units that must be stopped before.
    pub dependents: Vec<usize>,
    /// Whether this unit contains the virtual processors.
    pub processors: bool,
    /// The operations of the unit.
    pub control: Box<dyn UnitControl>,
}

/// The operations of a unit.
///
/// The orchestration drives each operation to its end, also if it is no longer
/// interested in the result.
pub trait UnitControl: Send {
    /// Stops the unit. Has no effect if it is stopped already.
    fn stop(&mut self) -> BoxFuture<'_, Result<(), UnitError>>;
    /// Returns the encoded state of the stopped unit, or `None` if it has none.
    /// Must not change guest memory.
    fn save(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, UnitError>>;
    /// Restores the state of the stopped unit.
    fn restore(&mut self, state: Vec<u8>) -> BoxFuture<'_, Result<(), UnitError>>;
    /// Starts the unit. Has no effect if it runs already.
    fn start(&mut self) -> BoxFuture<'_, Result<(), UnitError>>;
}

/// Why an operation of a unit failed.
#[derive(Debug, Error)]
pub enum UnitError {
    /// The state cannot be decoded.
    #[error(transparent)]
    InvalidState(Box<dyn std::error::Error + Send + Sync>),
    /// The unit failed, or it is gone.
    #[error(transparent)]
    Failed(Box<dyn std::error::Error + Send + Sync>),
}
