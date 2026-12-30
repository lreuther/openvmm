// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Mesh worker definitions for the VM worker.

use crate::config::Config;
use crate::rpc::VmRpc;
use hypervisor_resources::HypervisorKind;
use mesh::MeshPayload;
use mesh::payload::message::ProtobufMessage;
use mesh::rpc::FailableRpc;
use mesh_worker::WorkerId;
use vm_resource::Resource;
use vm_resource::kind::DiskHandleKind;
use vm_resource::kind::NetEndpointHandleKind;
use vm_resource::kind::SerialBackendHandle;
use vmgs_resources::VmgsLocation;
use vmm_core_defs::HaltReason;

/// File descriptor (Unix) or section handle (Windows) for file-backed guest RAM.
pub type SharedMemoryFd = sparse_mmap::Mappable;

pub const VM_WORKER: WorkerId<VmWorkerParameters> = WorkerId::new("VmWorker");

/// Whether a VM restored from saved state is the VM that was saved, or a
/// clone of it.
#[derive(MeshPayload, Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreKind {
    /// The same VM that was saved, continuing where it left off.
    SameVm,
    /// A new copy of the saved VM.
    Clone,
}

/// Parameters for restoring the VM from saved state.
#[derive(MeshPayload)]
pub struct RestoreParameters {
    /// The saved state to restore.
    pub saved_state: ProtobufMessage,
    /// Whether the restored VM is the saved VM or a clone of it.
    pub kind: RestoreKind,
}

/// How the VM worker sources guest RAM.
#[derive(MeshPayload)]
pub enum GuestRamSource {
    /// Map this file-backed object as guest RAM. Used for CreateVM with a
    /// backing file, and for restoring a snapshot in place.
    MapShared(SharedMemoryFd),
    /// Map this file-backed object as guest RAM privately copy-on-write, so
    /// the guest's writes stay in the VM worker's process and never reach the
    /// file. Used for restoring a snapshot without modifying it.
    ///
    /// Pages that the guest hasn't written are read from the file, so the
    /// file must not change while the VM runs.
    MapPrivate(SharedMemoryFd),
}

/// How the VM worker starts the VM.
#[derive(MeshPayload)]
pub enum VmStartMode {
    /// Boot the VM.
    Boot,
    /// Restore the VM from saved state.
    Restore(RestoreParameters),
    /// Allocate memory and the partition, and wait for a live migration.
    MigrationDestination,
}

/// A request of the VM worker to the process that created it.
///
/// During a live migration, the worker closes the external resources of the VM on
/// one node, and opens them on the other one. The worker cannot open a file itself,
/// because its sandbox denies this.
#[derive(MeshPayload)]
pub enum HostResourceRequest {
    /// Open the external resource with this name, with the settings of the VM.
    ///
    /// The resource must exist. The request never creates, empties, or formats a file.
    /// The other process does not keep a copy of the handle, because a file lock would
    /// not end otherwise.
    OpenResource(FailableRpc<String, Opened<HostResource>>),
    /// Create the VMGS file of a migration destination with this size in bytes, if each node
    /// has its own one. It contains only zeros.
    CreateVmgs(FailableRpc<u64, Opened<Resource<DiskHandleKind>>>),
}

/// An external resource that another process has opened for the VM worker.
///
/// The worker can be gone, or not wait any more. The other process must know whether somebody
/// still uses the resource, so the worker confirms that it has it.
#[derive(Debug, MeshPayload)]
#[mesh(bound = "T: 'static + MeshPayload + Send")]
pub struct Opened<T> {
    // This precedes the end of the channel if nobody uses the resource.
    resource: T,
    adopted: mesh::OneshotSender<()>,
}

impl<T> Opened<T> {
    /// The receiver completes when the worker is responsible for the resource, or when the
    /// resource is closed again.
    pub fn new(resource: T) -> (Self, mesh::OneshotReceiver<()>) {
        let (adopted, receiver) = mesh::oneshot();
        (Self { resource, adopted }, receiver)
    }

    /// The worker is responsible for the resource from now on.
    pub fn adopt(self) -> T {
        self.adopted.send(());
        self.resource
    }
}

/// An external resource that was opened for the VM worker.
#[derive(MeshPayload)]
pub enum HostResource {
    /// The backend of a disk.
    Disk(Resource<DiskHandleKind>),
    /// The backend of a network adapter.
    NetworkEndpoint(Resource<NetEndpointHandleKind>),
    /// The backend of a serial port.
    Serial(Resource<SerialBackendHandle>),
}

/// Launch parameters for the VM worker.
#[derive(MeshPayload)]
pub struct VmWorkerParameters {
    /// The hypervisor to use.
    pub hypervisor: Resource<HypervisorKind>,
    /// The initial configuration.
    pub cfg: Config,
    /// How the VM starts.
    pub start: VmStartMode,
    /// How guest RAM is sourced. When `None`, fresh memory is allocated
    /// according to `cfg`.
    pub guest_ram: Option<GuestRamSource>,
    /// The VM RPC channel.
    pub rpc: mesh::Receiver<VmRpc>,
    /// The notification channel.
    pub notify: mesh::Sender<HaltReason>,
    /// Opens the external resources of the VM again. `None` if the VM cannot migrate.
    pub host_resources: Option<mesh::Sender<HostResourceRequest>>,
    /// Whether a migration has to copy the VMGS file.
    pub vmgs_location: VmgsLocation,
}
