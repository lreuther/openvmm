// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What a live migration must know about the parts of a VM.
//!
//! Each state unit has a [`MigrationContract`], which describes how it behaves. It is data,
//! so that a migration can check all units before it affects the VM.
//!
//! Everything outside of the VM that only one node can use at a time is an
//! [`ExternalResource`], for example a disk. The migration closes it on one node and opens it
//! on the other one, without help of the device that uses it.

#![forbid(unsafe_code)]

mod limit;
mod resource;

pub use limit::QueueRequestLimit;
pub use limit::RequestLimit;
pub use resource::BorrowedResource;
pub use resource::ExpectedContent;
pub use resource::ExternalResource;
pub use resource::ExternalResources;
pub use resource::FingerprintTooLong;
pub use resource::MAX_FINGERPRINT;
pub use resource::ResourceFingerprint;
pub use resource::ResourceProperties;
pub use resource::ResourceRegistration;

use inspect::Inspect;
use mesh::MeshPayload;
use mesh::error::RemoteError;
use std::time::Duration;
use thiserror::Error;

/// A point in time of a migration that a device or an external resource can react to.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, MeshPayload)]
pub enum MigrationPhase {
    /// Only on the source. The VM runs, but stops soon. Reduce the work that is left when
    /// it stops. The guest continues, possibly slower.
    PrepareForBlackout,
    /// The virtual processors run on this node, after the migration has stopped the VM.
    VmResumed {
        /// Where the VM runs.
        node: MigrationNode,
    },
    /// The attempt is over, and the VM stays on this node. Undo all other phases.
    MigrationEnded,
}

/// A node of a migration.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, MeshPayload)]
pub enum MigrationNode {
    /// The VM ran here before the migration.
    Source,
    /// The VM moves to this node.
    Destination,
}

/// Reports once whether a device or an external resource has reached the goal of a
/// [`MigrationPhase`].
///
/// A new phase replaces the old one. The device then drops the old report.
#[derive(Debug, MeshPayload)]
pub struct PhaseCompletionReport(mesh::OneshotSender<Result<(), RemoteError>>);

/// The other side of a [`PhaseCompletionReport`].
#[derive(Debug)]
pub struct PhaseCompletion(mesh::OneshotReceiver<Result<(), RemoteError>>);

/// Why the goal of a [`MigrationPhase`] was not reached.
#[derive(Debug, Error)]
pub enum PhaseFailure {
    /// The device or the resource reported an error.
    #[error(transparent)]
    Failed(RemoteError),
    /// A new phase has replaced this one, or the device is gone.
    #[error("the phase has ended without a result")]
    Replaced,
}

impl PhaseCompletionReport {
    /// Returns both sides of a report for a single phase.
    pub fn new() -> (Self, PhaseCompletion) {
        let (send, recv) = mesh::oneshot();
        (Self(send), PhaseCompletion(recv))
    }

    /// The goal of the phase is reached.
    pub fn report_success(self) {
        self.0.send(Ok(()));
    }

    /// The goal of the phase will not be reached.
    pub fn report_failure(self, error: impl Into<Box<dyn std::error::Error + Send + Sync>>) {
        self.0.send(Err(RemoteError::new(error)));
    }
}

impl PhaseCompletion {
    /// Waits for the report.
    pub async fn wait(self) -> Result<(), PhaseFailure> {
        match self.0.await {
            Ok(result) => result.map_err(PhaseFailure::Failed),
            Err(_) => Err(PhaseFailure::Replaced),
        }
    }
}

/// How a state unit behaves in a migration.
///
/// The defaults are the safe values. In particular, a unit without a contract blocks the
/// migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationContract {
    /// Whether the unit can be saved.
    pub save: SaveSupport,
    /// Whether I/O of the unit can still change the guest memory after it has stopped.
    pub pending_io: PendingIoAfterStop,
    /// The restore reads or writes guest memory, so it has to wait for it.
    pub restore_uses_memory: bool,
    /// The largest saved state. A destination accepts no more than this.
    pub max_state_size: u64,
    /// Each access of the unit to the guest memory can wait until the content has arrived.
    /// The VM can then run before its memory is complete.
    pub accepts_missing_pages: bool,
    /// The phases that the unit handles.
    pub phases: Vec<PhaseContract>,
}

/// The default of [`MigrationContract::max_state_size`]. Most units need only a few KiB.
pub const DEFAULT_MAX_STATE_SIZE: u64 = 16 * 1024 * 1024;

impl Default for MigrationContract {
    fn default() -> Self {
        Self {
            save: SaveSupport::Unknown,
            pending_io: PendingIoAfterStop::None,
            restore_uses_memory: true,
            max_state_size: DEFAULT_MAX_STATE_SIZE,
            accepts_missing_pages: false,
            phases: Vec::new(),
        }
    }
}

impl MigrationContract {
    /// The unit has a saved state in its first version, and accesses the guest memory only
    /// in ways that can wait for missing content.
    pub fn saved() -> Self {
        Self {
            save: SaveSupport::Yes {
                version: 1,
                oldest_supported: 1,
            },
            accepts_missing_pages: true,
            ..Self::default()
        }
    }

    /// As [`Self::saved`], for a unit that never accesses the guest memory.
    pub fn saved_without_memory() -> Self {
        Self {
            restore_uses_memory: false,
            ..Self::saved()
        }
    }

    /// The unit has nothing that the other node needs, and never accesses the guest memory.
    pub fn stateless() -> Self {
        Self {
            save: SaveSupport::Stateless,
            ..Self::saved_without_memory()
        }
    }

    /// The unit cannot migrate.
    pub fn not_supported(reason: impl Into<String>) -> Self {
        Self {
            save: SaveSupport::No(reason.into()),
            ..Self::default()
        }
    }

    /// Returns why the unit prevents a migration.
    pub fn blocks_migration(&self) -> Option<&str> {
        match &self.save {
            SaveSupport::Unknown => Some("does not describe whether it can be saved"),
            SaveSupport::No(reason) => Some(reason),
            SaveSupport::Stateless | SaveSupport::Yes { .. } => None,
        }
    }

    /// Returns what the unit promises about a phase, if it handles this phase.
    pub fn phase(&self, phase: MigrationPhase) -> Option<&PhaseContract> {
        self.phases.iter().find(|contract| contract.phase == phase)
    }
}

impl Inspect for MigrationContract {
    fn inspect(&self, req: inspect::Request<'_>) {
        let Self {
            save,
            pending_io,
            restore_uses_memory,
            max_state_size,
            accepts_missing_pages,
            phases,
        } = self;
        req.respond()
            .display_debug("save", save)
            .display_debug("pending_io", pending_io)
            .field("restore_uses_memory", restore_uses_memory)
            .field("max_state_size", max_state_size)
            .field("accepts_missing_pages", accepts_missing_pages)
            .display_debug("phases", phases);
    }
}

/// Whether a unit can be saved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveSupport {
    /// Nobody has decided about this unit. It blocks the migration.
    Unknown,
    /// The unit blocks the migration. Contains the reason.
    No(String),
    /// The unit has no state that the other node needs.
    Stateless,
    /// The unit has a saved state.
    Yes {
        /// The version that this build writes.
        version: u32,
        /// The oldest version that this build can restore.
        oldest_supported: u32,
    },
}

/// Which I/O can change the guest memory after a unit has stopped.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum PendingIoAfterStop {
    /// None. The unit completes all I/O when it stops.
    None,
    /// The unit stops while requests are in progress. It guarantees that:
    ///
    /// - The requests change only their own data buffers.
    /// - The guest does not get a completion for them after the stop, so it must not use
    ///   these buffers yet.
    /// - The saved state contains the requests, and the node that continues the VM executes
    ///   each of them again. This has the same result.
    ///
    /// The unit marks this I/O with `GuestMemory::for_repeatable_io`.
    RepeatedAfterRestore,
}

/// How a unit handles a [`MigrationPhase`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhaseContract {
    /// The phase.
    pub phase: MigrationPhase,
    /// How long the unit can need until it has reached the goal of the phase.
    pub limit: Duration,
    /// What happens if the unit needs longer, or reports an error.
    pub on_failure: OnPhaseFailure,
}

/// What happens if a unit does not reach the goal of a [`MigrationPhase`].
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum OnPhaseFailure {
    /// Go on without it. For work that only makes the time shorter in which the VM is
    /// stopped.
    Continue,
    /// End the attempt, so that the VM continues on the source. For work without which the
    /// unit cannot stop.
    Abort,
}
