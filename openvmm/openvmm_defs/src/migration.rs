// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Types for live migration that the VM controller, the VM worker, and the
//! orchestration share.

use mesh::CancelContext;
use mesh::MeshPayload;
use mesh::payload::Protobuf;
use mesh::payload::Timestamp;
use mesh::rpc::Rpc;
use migration_transport_defs::BackendHandle;
use migration_transport_defs::Role;
use std::fs::File;
use std::time::Duration;
use std::time::SystemTime;

/// A valid request to start an attempt.
#[derive(Debug, MeshPayload)]
pub struct StartMigration {
    /// Identifies the attempt on both nodes. 1 to 128 bytes.
    pub migration_id: String,
    pub role: Role,
    /// The transport of the request, with its connections.
    pub backend: BackendHandle,
    /// How this node uses the first connection.
    pub control_connection: ControlConnection,
    /// How this node compresses what it sends and receives.
    pub compression: Compression,
    /// How long to wait until both nodes are ready.
    pub setup_timeout: Option<Duration>,
    /// How long the other node can be silent.
    pub peer_timeout: Option<Duration>,
    /// How long the other node can take for one step. Local operations of the blackout have no
    /// limit.
    pub step_timeout: Option<Duration>,
    /// The settings of the VM that must be equal on both nodes.
    pub settings: VmSettings,
    /// Source: compare the complete memory of both nodes before the VM runs on
    /// the destination.
    pub verify_memory_checksums: bool,
    /// Destination: check that each page arrived.
    pub verify_received_pages: bool,
    /// Destination: the VM may run before all of its memory has arrived. The source
    /// decides whether this happens.
    pub allow_post_copy: bool,
    /// Source: when the VM stops.
    pub readiness: ReadinessPolicy,
    /// Source: the number of threads that find and send changed memory.
    pub memory_walkers: u32,
}

/// How a node uses the first connection for what it sends. Has no effect if there is only one
/// connection.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, MeshPayload)]
pub enum ControlConnection {
    /// It only carries control messages, so that the content of the VM does not delay them.
    #[default]
    Dedicated,
    /// It also carries the content of the VM.
    Shared,
}

/// Whether a node compresses what it sends. Both nodes must use the same algorithm.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, MeshPayload)]
pub enum Compression {
    /// No compression.
    #[default]
    None,
    /// LZ4.
    Lz4 {
        /// The threads of this node that compress and decompress. 1 or more. The other node
        /// can use another number.
        threads: u32,
    },
}

/// When the source stops the VM for the rest of the transfer.
#[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
pub struct ReadinessPolicy {
    /// The VM stops as soon as the rest needs at most this time.
    pub target_transfer: Duration,
    /// How often the source sends the changed memory while the VM runs. 0: the VM stops
    /// before its memory is sent.
    pub max_passes: u32,
    /// What happens if the target is not reached after all passes.
    pub not_ready_action: NotReadyAction,
    /// The attempt ends if the rest needs longer after all passes.
    pub max_transfer: Option<Duration>,
    /// As `max_transfer`, for the expected time in which pages are still missing on the
    /// destination. Only for [`NotReadyAction::PostCopy`].
    pub max_post_copy: Option<Duration>,
    /// Pages are always missing when the VM runs on the destination, also if the target is
    /// reached, or if this has no advantage. Only for [`NotReadyAction::PostCopy`].
    pub force_post_copy: bool,
    /// Both nodes write a warning to the log if the VM did not run for longer than
    /// this. This has no other effect.
    pub blackout_warning: Duration,
}

impl Default for ReadinessPolicy {
    fn default() -> Self {
        Self {
            target_transfer: Duration::from_millis(200),
            max_passes: 10,
            not_ready_action: NotReadyAction::StartBlackout,
            max_transfer: None,
            max_post_copy: None,
            force_post_copy: false,
            // The TCP connections of the guest can break after about this time.
            blackout_warning: Duration::from_secs(8),
        }
    }
}

/// The number of threads that send the memory, if the client does not set it.
pub const DEFAULT_MEMORY_WALKERS: u32 = 4;

/// The number of threads that compress and decompress, if the client does not set it.
pub const DEFAULT_COMPRESSION_THREADS: u32 = 2;

/// What happens if a VM changes its memory so fast that the target is not reached.
#[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
pub enum NotReadyAction {
    /// The VM stops anyway.
    StartBlackout,
    /// The attempt ends, and the VM continues.
    Abort,
    /// The VM stops, and runs on the destination before all of its memory has arrived. If
    /// the transfer fails after this, the VM is lost.
    PostCopy,
}

/// Starts one migration attempt in the VM worker.
#[derive(Debug, MeshPayload)]
pub struct StartMigrationParams {
    pub request: StartMigration,
    /// Cancelled by the controller, also if the controller terminates.
    pub cancel: CancelContext,
    /// The worker drops the sender at the end of the attempt.
    pub reports: mesh::Sender<MigrationReport>,
    /// Linux: `/dev/userfaultfd`, or why it cannot be used. Only if the request allows
    /// post-copy. The controller opens it, because the worker may not have access to it.
    pub userfaultfd: Option<Result<File, MigrationErrorItem>>,
}

/// Settings of the VM that the main process knows. The worker adds what it
/// knows itself.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct VmSettings {
    /// The ID of the hypervisor backend.
    #[mesh(1)]
    pub hypervisor: String,
    #[mesh(2)]
    pub hyperv_enlightenments: bool,
    #[mesh(3)]
    pub vmbus: bool,
    /// The COM ports that are connected.
    #[mesh(4)]
    pub serial_ports: Vec<u32>,
    /// The names and the values of what else the guest sees of its hardware, for example
    /// where a device is. The worker adds the addresses.
    #[mesh(5)]
    pub hardware: Vec<(String, String)>,
}

/// Starts an attempt. The box keeps other messages to the worker small.
pub type StartMigrationRpc = Rpc<Box<StartMigrationParams>, Result<(), MigrationError>>;

/// Runs the VM on this node after the transfer.
///
/// On the destination, the reply contains the result. On the source, it only says whether the
/// worker accepts the request, and the result follows as [`MigrationEventKind::ReturnEnded`].
pub type ResumeMigratedVmRpc = Rpc<(), Result<(), MigrationError>>;

/// Ends the attempt, because the client removes the VM. The worker still has to stop afterwards.
///
/// Fails on the source if the destination can run the VM, and still needs the memory of this
/// node. If this succeeds before the ownership transfer, the destination never runs the VM.
pub type PrepareTeardownRpc = Rpc<(), Result<(), MigrationError>>;

/// What the VM worker reports about an attempt, in the order in which it
/// happens.
#[derive(Debug, MeshPayload)]
pub enum MigrationReport {
    Event(MigrationEvent),
    /// The virtual processors of the destination can start. The worker starts
    /// them only after the controller has acknowledged this: if the worker
    /// terminates later, the controller must assume that the VM ran on this node.
    ProcessorsCanStart(Rpc<(), ()>),
}

/// An event of the VM worker.
#[derive(Debug, Clone, PartialEq, Eq, MeshPayload)]
pub struct MigrationEvent {
    pub time: Timestamp,
    pub kind: MigrationEventKind,
}

impl MigrationEvent {
    /// Returns an event that happens now.
    pub fn now(kind: MigrationEventKind) -> Self {
        Self {
            time: SystemTime::now().into(),
            kind,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, MeshPayload)]
pub enum MigrationEventKind {
    SetupDone,
    MemoryTransferStarted,
    FirstMemoryPassDone,
    /// The transfer makes progress. Sent at most once per second.
    Progress,
    BlackoutStarted,
    /// The VM can run on the destination, although these pages are missing there.
    PostCopyStarted {
        missing_pages: u64,
    },
    /// The progress after [`Self::PostCopyStarted`].
    MissingPages(MissingPages),
    OwnershipTransferReady,
    /// Only on the source: a try to continue the VM on this node has ended. Nothing else says
    /// whether the VM continues.
    ///
    /// If the source tries this by itself, this precedes [`Self::TransferEnded`].
    ReturnEnded(ReturnResult),
    TransferEnded(TransferResult),
    /// Only on the destination, after a failure, and before the result: these parts of the VM
    /// did not end in time. Only the end of the process of the worker ends them.
    NotClosed(Vec<UnresolvedResource>),
    /// The VM is in the state from before the migration, on this node.
    BlackoutEnded {
        running: bool,
        /// Not set if the VM was paused.
        time: Option<BlackoutTime>,
    },
    /// The VM runs on the other node.
    PeerBlackoutEnded {
        time: Option<BlackoutTime>,
    },
    /// The attempt has ended, and the VM stays on this node. The last event.
    AttemptEnded,
    /// The VM cannot run on this node, and the worker ends. The last event.
    WorkerEnds {
        /// Whether a virtual processor can have run on this node.
        processors_ran: bool,
    },
}

/// The memory that the destination does not have yet.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, MeshPayload)]
pub struct MissingPages {
    pub pages: u64,
    /// The pages that somebody on the destination had to wait for, since the start.
    pub requested: u64,
    /// The ones of these that somebody requested before the VM ran. Only known on the
    /// destination.
    pub requested_in_blackout: u64,
}

/// The time from the stop of the first virtual processor on the source to the
/// start of the first one on the node that continues the VM.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct BlackoutTime {
    #[mesh(1)]
    pub duration_us: u64,
    /// The largest possible error of the comparison of both clocks.
    #[mesh(2)]
    pub uncertainty_us: u64,
}

/// An external resource that a VM can still use although it must not, or another part of the VM
/// that still exists.
#[derive(Debug, Clone, PartialEq, Eq, MeshPayload)]
pub struct UnresolvedResource {
    pub name: String,
    pub state: ResourceState,
}

/// What happens to an [`UnresolvedResource`].
#[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
pub enum ResourceState {
    /// The resource is being opened.
    Acquiring,
    InUse,
    /// The resource is being closed, for example because a write has not ended.
    Closing,
    Unknown,
}

/// The result of a try to continue the VM on the source.
#[derive(Debug, Clone, PartialEq, Eq, MeshPayload)]
pub enum ReturnResult {
    /// The VM is in the state from before the migration.
    Complete { running: bool },
    /// An external resource cannot be opened again. The VM is stopped, all resources are closed,
    /// and the client can try this again.
    Retryable(MigrationError),
    /// A state unit did not start again. The VM is stopped and not usable any more, so the
    /// worker ends.
    Unusable(MigrationError),
}

#[derive(Debug, Clone, PartialEq, Eq, MeshPayload)]
pub enum TransferResult {
    Succeeded,
    /// The transfer ended without success, for the given reason. This includes a
    /// cancellation and a guest that changed its power state.
    Ended(MigrationError),
}

/// Why a request was rejected, or why an attempt or an action failed.
///
/// Each error names its exact cause:
///
/// - The reason is specific. A new kind of failure gets a new reason.
/// - `items` names each part that failed, with its own error. If several parts
///   failed, all of them are listed.
/// - Texts contain all causes of an error, also the ones of the operating
///   system.
#[derive(Debug, Clone, PartialEq, Eq, MeshPayload)]
pub struct MigrationError {
    pub reason: MigrationErrorReason,
    /// The node on which the error occurred, if it is known.
    pub node: Option<Role>,
    /// What failed, in one sentence.
    pub message: String,
    pub items: Vec<MigrationErrorItem>,
    /// The number of items that the other node did not send, because they
    /// exceed the size limit.
    pub omitted_items: u32,
    /// What the guest did, for [`MigrationErrorReason::GuestInitiated`].
    pub guest_event: Option<GuestEvent>,
}

/// A part that failed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct MigrationErrorItem {
    /// For example the name of a state unit, a setting, or a socket.
    #[mesh(1)]
    pub name: String,
    /// The error, with all of its causes.
    #[mesh(2)]
    pub error: String,
    /// The value that is required. For different VMs, the one of the source.
    #[mesh(3)]
    pub expected: Option<String>,
    /// The value that was found. For different VMs, the one of the destination.
    #[mesh(4)]
    pub actual: Option<String>,
    /// The error code of the operating system.
    #[mesh(5)]
    pub os_error: Option<i32>,
}

impl MigrationErrorItem {
    pub fn new(name: impl Into<String>, error: impl std::fmt::Display) -> Self {
        Self {
            name: name.into(),
            error: format!("{error:#}"),
            ..Default::default()
        }
    }

    /// Returns an item with the text of `error` and all of its sources.
    pub fn from_error(name: impl Into<String>, error: &(dyn std::error::Error + 'static)) -> Self {
        let mut item = Self {
            name: name.into(),
            error: error.to_string(),
            ..Default::default()
        };
        let mut next = Some(error);
        while let Some(error) = next {
            item.os_error = item.os_error.or_else(|| {
                let error = error.downcast_ref::<std::io::Error>()?;
                error.raw_os_error()
            });
            next = error.source();
            if let Some(source) = next {
                item.error += &format!(": {source}");
            }
        }
        item
    }

    pub fn values(mut self, expected: impl ToString, actual: impl ToString) -> Self {
        self.expected = Some(expected.to_string());
        self.actual = Some(actual.to_string());
        self
    }
}

impl MigrationError {
    pub fn new(
        reason: MigrationErrorReason,
        node: Option<Role>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            reason,
            node,
            message: message.into(),
            items: Vec::new(),
            omitted_items: 0,
            guest_event: None,
        }
    }

    pub fn with(mut self, item: MigrationErrorItem) -> Self {
        self.items.push(item);
        self
    }
}

impl std::error::Error for MigrationError {}

impl std::fmt::Display for MigrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)?;
        for (index, item) in self.items.iter().enumerate() {
            let separator = if index == 0 { ": " } else { "; " };
            write!(f, "{separator}{}: {}", item.name, item.error)?;
        }
        if self.omitted_items != 0 {
            write!(f, "; and {} more", self.omitted_items)?;
        }
        Ok(())
    }
}

macro_rules! numbered_enum {
    ($(#[$meta:meta])* $type:ident { $($name:ident = $value:literal,)* }) => {
        $(#[$meta])*
        #[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
        #[repr(u32)]
        pub enum $type { $($name = $value,)* }

        impl From<u32> for $type {
            /// Returns `Unspecified` for unknown values.
            fn from(value: u32) -> Self {
                match value {
                    $($value => Self::$name,)*
                    _ => Self::Unspecified,
                }
            }
        }
    };
}

numbered_enum! {
    /// The values are part of the protocol between the nodes, and equal to the
    /// ones of `MigrationErrorReason` in `vmservice.proto`, which describes them.
    MigrationErrorReason {
        Unspecified = 0,
        Incompatible = 1,
        SetupTimeout = 2,
        ConnectionLost = 3,
        ProtocolViolation = 4,
        SaveFailed = 5,
        ReleaseFailed = 6,
        ResourceUnavailable = 7,
        RestoreFailed = 8,
        WorkerTerminated = 9,
        StateInvalid = 10,
        PeerTimeout = 11,
        GuestInitiated = 12,
        Cancelled = 13,
        WorkerNotStopped = 14,
        GuestMemoryAccess = 15,
        DeviceSetupFailed = 16,
        Internal = 17,
        NotConverged = 18,
        PreparationTimeout = 19,
        PagesLost = 20,
        NotSupported = 100,
        MissingField = 101,
        InvalidValue = 102,
        SocketNotUsable = 103,
        MigrationIdInUse = 104,
        MigrationIdUnknown = 105,
        NoVm = 106,
        InvalidVmState = 107,
        UnsupportedVm = 108,
        ChangePending = 109,
        RoleMismatch = 110,
        MigrationActive = 111,
        WaitingForMigration = 112,
        ActionNotAccepted = 113,
        TransferCompleted = 114,
        TooManyWaiters = 115,
        StopPending = 116,
    }
}

numbered_enum! {
    /// How the guest changed its power state. The values are part of the
    /// protocol between the nodes, and equal to the ones of
    /// `MigrationGuestEvent` in `vmservice.proto`.
    GuestEvent {
        Unspecified = 0,
        Shutdown = 1,
        Reset = 2,
        Hibernate = 3,
        Crash = 4,
        WatchdogTimeout = 5,
        DebugStop = 6,
    }
}
