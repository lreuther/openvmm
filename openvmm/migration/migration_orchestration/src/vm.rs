// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What the orchestration needs from the VM, and from its owner.

use futures::future::BoxFuture;
use guestmem::GuestMemory;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use memory_range::MemoryRange;
use mesh::rpc::Rpc;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::PrepareTeardownRpc;
use openvmm_defs::migration::ResumeMigratedVmRpc;
use std::sync::Arc;
use thiserror::Error;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::Estimate;
use vmcore::migration::ExternalResource;
use vmcore::migration::MigrationContract;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PendingIoAfterStop;
use vmcore::migration::PhaseCompletionReport;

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
    /// Everything outside of the VM that only one node can use at a time. All of them are open
    /// on the source, and closed on the destination.
    ///
    /// The orchestration drops them before it returns the units.
    pub resources: Vec<Box<dyn ExternalResource>>,
    /// Whether the VM runs, and not only waits. Ignored on the destination.
    pub running: bool,
    /// Finds the changes of the guest memory. Only used on the source.
    pub memory_tracking: Arc<dyn MemoryTracking>,
    /// Lets the VM run before all of its memory has arrived. Otherwise, the reasons why
    /// this is not possible. Only used on the destination.
    pub closable_memory: Result<Box<dyn ClosableMemory>, Vec<MigrationErrorItem>>,
}

/// Guest memory that nobody has used yet. Accesses to it can wait for its content.
pub trait ClosableMemory: Send {
    /// How many bytes per second can arrive if the VM uses all of the memory. 0 if this
    /// is not known, or not a limit.
    fn installation_rate(&self) -> u64;
    /// Closes the memory. Nobody can use it until [`MissingPages::activate`].
    fn close(self: Box<Self>) -> BoxFuture<'static, Result<ClosedMemory, MigrationError>>;
}

/// The guest memory of the destination, before it is complete.
pub struct ClosedMemory {
    /// The content that is still missing.
    pub pages: Arc<dyn MissingPages>,
    /// The missing pages that somebody waits for. Each page is requested once.
    pub requests: mesh::Receiver<MemoryRange>,
}

/// Guest memory whose content still arrives. Different threads can use this, and none of
/// them may use the guest memory in the normal way.
///
/// If this is dropped while pages are missing, all accesses to them fail.
pub trait MissingPages: Send + Sync {
    /// The memory for everything that arrives before the activation.
    fn install_view(&self) -> &GuestMemory;
    /// Adds the missing pages of a block. Only before the activation.
    fn set_missing(&self, block: Block, pages: &PageBitmap) -> Result<(), MissingPagesError>;
    /// The list of the missing pages is complete, and all other content has arrived. An
    /// access to a missing page now waits for it.
    fn activate(&self) -> Result<(), MissingPagesError>;
    /// Writes the content of all pages in `range` that are still missing.
    fn install(
        &self,
        range: MemoryRange,
        content: &[u8],
    ) -> Result<InstalledPages, MissingPagesError>;
    /// The missing pages will never arrive. From now on, all accesses to them fail. This
    /// blocks until nobody waits for them any more. After an error, somebody can still wait.
    fn give_up(&self) -> Result<(), MissingPagesError>;
}

/// What an installation did.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct InstalledPages {
    /// The pages that were missing. The others have the current content already.
    pub installed: u64,
    /// No page is missing any more. Only one thread gets this.
    pub complete: bool,
}

/// Why an operation on missing pages failed.
#[derive(Debug, Error)]
pub enum MissingPagesError {
    /// The other node sent something that is not possible.
    #[error(transparent)]
    Invalid(Box<dyn std::error::Error + Send + Sync>),
    /// This node cannot continue.
    #[error(transparent)]
    Failed(Box<dyn std::error::Error + Send + Sync>),
}

/// Finds the changes of the guest memory on request.
pub trait MemoryTracking: Send + Sync {
    /// Describes how the host finds the changes by the running VM. Returns `None`
    /// if it cannot do this.
    fn capabilities(&self) -> Option<DirtyTrackingCapabilities>;
    /// Starts to track the changes. All RAM counts as changed. After a failure,
    /// everything is as before.
    ///
    /// Without `vm_runs`, the only possible pass is the final one.
    ///
    /// This blocks, and can take long.
    fn start(&self, vm_runs: bool) -> Result<Box<dyn MemoryChanges>, MigrationError>;
    /// The VM will be removed, and waits for the drop of the changes. This lets
    /// functions that take long fail, and does not block.
    fn vm_ends(&self);
}

/// The changes of the guest memory. Dropping this ends the tracking, while the VM
/// can run.
///
/// All functions block, and also the drop. Different threads can process different
/// blocks.
pub trait MemoryChanges: Send + Sync {
    /// Finds out what the next pass has to do.
    fn refresh(&self) -> Result<PassEstimate, TrackingError>;
    /// Returns the changed pages of a block, which do not count as changed any
    /// more. The caller must read their content only after this.
    fn collect(&self, block: Block) -> Result<Box<dyn CollectedPages + '_>, TrackingError>;
    /// Prepares the final pass. The VM has stopped, and no other pass is active. The I/O
    /// that `pending_io` allows can still change its buffers.
    fn begin_final(&self, pending_io: PendingIoAfterStop) -> Result<(), TrackingError>;
    /// Returns the pages of a block that nobody has collected yet. Only for the
    /// final pass.
    fn collect_final(&self, block: Block) -> Result<Box<dyn CollectedPages + '_>, TrackingError>;
    /// Returns the memory that the VM accesses when its state is restored, in ascending
    /// order. Only after [`Self::begin_final`].
    ///
    /// If this is not complete, a restore has to wait for the rest.
    fn restore_pages(&self) -> Result<Vec<MemoryRange>, TrackingError>;
    /// Returns some of the memory that has changed since the final pass. This only
    /// contains the changes by this process.
    fn late_changes(&self) -> Vec<MemoryRange>;
}

/// Pages that somebody has to send. Dropping this puts the rest back.
pub trait CollectedPages {
    /// Returns the next pages for one message, which stay a part of this object.
    fn next_group(&self) -> Option<Vec<MemoryRange>>;
    /// Removes pages, because their content will certainly arrive, or the attempt
    /// will end.
    fn accepted(&mut self, group: &[MemoryRange]);
}

/// The changes of the guest memory are not known.
pub type TrackingError = Box<dyn std::error::Error + Send + Sync>;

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
    /// How the unit behaves.
    pub contract: MigrationContract,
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
    /// Enters a phase of the migration, which the contract contains. Ends at once. The unit
    /// uses the report when it has reached the goal of the phase.
    fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) -> BoxFuture<'_, Result<(), UnitError>>;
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

/// The connection to the owner of the VM.
///
/// If the owner drops its side, the VM stops. The attempt then ends, and leaves
/// all units stopped.
pub struct Owner {
    /// The requests of the attempt.
    pub requests: mesh::Sender<OwnerRequest>,
    /// The events that the owner forwards. The owner keeps its side as long as the VM
    /// exists, also after the units have returned.
    pub events: mesh::Receiver<OwnerEvent>,
}

/// A request to the owner of the VM.
///
/// The orchestration sends a request before it reports the result to the
/// controller. The owner must therefore process all requests before the next
/// message of the controller.
#[derive(Debug)]
pub enum OwnerRequest {
    /// Returns an error if the guest changed its power state. The VM is stopped,
    /// so the answer is final. It includes the events that the owner has already
    /// sent. Only used on the source.
    CheckGuest(Rpc<(), Result<(), MigrationError>>),
    /// The VM stays on this node, and the attempt does not control its units any
    /// more. All units run or all are stopped, unless one of them failed.
    UnitsReturned,
    /// The VM cannot run on this node, so its owner must end.
    Unusable(MigrationError),
}

/// An event of the owner of the VM.
#[derive(Debug)]
pub enum OwnerEvent {
    /// The guest changed its power state. Only used on the source.
    Halted(MigrationError),
    /// The client wants to run the VM on this node.
    Resume(ResumeMigratedVmRpc),
    /// The client wants to remove the VM. If this is accepted, the owner stops.
    PrepareTeardown(PrepareTeardownRpc),
    /// Shows the state of the attempt.
    Inspect(inspect::Deferred),
}
