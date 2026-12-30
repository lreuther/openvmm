// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! RPC types for communicating with the VM worker.

use crate::config::DeviceVtl;
use disk_backend_resources::DiskProperties;
use guid::Guid;
use mesh::CancelContext;
use mesh::MeshPayload;
use mesh::error::RemoteError;
use mesh::payload::message::ProtobufMessage;
use mesh::rpc::FailableRpc;
use mesh::rpc::Rpc;
use std::fs::File;
use vm_resource::Resource;
use vm_resource::kind::PciDeviceHandleKind;
use vm_resource::kind::VmbusDeviceHandleKind;

#[derive(MeshPayload)]
pub enum VmRpc {
    Save(FailableRpc<(), ProtobufMessage>),
    Resume(Rpc<(), bool>),
    Pause(Rpc<(), bool>),
    ClearHalt(Rpc<(), bool>),
    Reset(FailableRpc<(), ()>),
    /// Sets a NUMA node's total RAM target in bytes, including startup RAM.
    /// Success acknowledges acceptance, not guest convergence.
    ResizeRam(FailableRpc<(u32, u64), ()>),
    /// Queries per-node configured, requested and actually plugged RAM.
    QueryMemory(FailableRpc<(), Vec<NodeMemoryState>>),
    /// Queries the names of the disks that a migration can move, and what the guest sees
    /// of them.
    QueryDisks(Rpc<(), Vec<(String, DiskProperties)>>),
    Nmi(Rpc<u32, ()>),
    AddVmbusDevice(FailableRpc<(DeviceVtl, Resource<VmbusDeviceHandleKind>), ()>),
    ConnectHvsock(FailableRpc<(CancelContext, Guid, DeviceVtl), unix_socket::UnixStream>),
    AddHvsockListener(FailableRpc<(DeviceVtl, Guid, unix_socket::UnixListener), ()>),
    RemoveHvsockListener(FailableRpc<(DeviceVtl, Guid), ()>),
    PulseSaveRestore(Rpc<(), Result<(), PulseSaveRestoreError>>),
    StartReloadIgvm(FailableRpc<File, ()>),
    CompleteReloadIgvm(FailableRpc<bool, ()>),
    ReadMemory(FailableRpc<(u64, usize), Vec<u8>>),
    WriteMemory(FailableRpc<(u64, Vec<u8>), ()>),
    /// Updates the command line parameters that will be passed to the boot shim
    /// on the *next* VM load. This will replace the existing command line parameters.
    UpdateCliParams(FailableRpc<String, ()>),
    /// Hot-add a PCIe device to a named port at runtime.
    /// Tuple is (port_name, device_resource).
    AddPcieDevice(FailableRpc<(String, Resource<PciDeviceHandleKind>), ()>),
    /// Hot-remove a PCIe device from a named port at runtime.
    RemovePcieDevice(FailableRpc<(String, PcieRemovalMode), ()>),
    /// Hot-add a VPCI device to VTL0 at runtime with the supplied instance ID.
    AddVpciDevice(FailableRpc<(Guid, Resource<PciDeviceHandleKind>), ()>),
    /// Hot-remove a dynamically added VPCI device by instance ID.
    RemoveVpciDevice(FailableRpc<Guid, ()>),
    /// Dump VM state (VP registers + memory) to a `.vmrs` file.
    ///
    /// The worker pauses the VM internally, collects state, and restores
    /// the prior running state afterward. The caller provides an open file
    /// handle to write to (typically a temporary file that gets renamed
    /// into place on success).
    DumpState(FailableRpc<File, ()>),
    /// Starts a migration attempt. Completes when the worker accepted it.
    StartMigration(crate::migration::StartMigrationRpc),
    /// Runs the VM on this node after the transfer has ended.
    ResumeMigratedVm(crate::migration::ResumeMigratedVmRpc),
    /// See [`PrepareTeardownRpc`](crate::migration::PrepareTeardownRpc).
    PrepareTeardown(crate::migration::PrepareTeardownRpc),
}

#[derive(Debug, MeshPayload)]
pub struct NodeMemoryState {
    pub node: u32,
    pub startup_bytes: u64,
    pub maximum_bytes: u64,
    pub requested_bytes: u64,
    pub plugged_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, MeshPayload)]
pub enum PcieRemovalMode {
    /// Preserve the original native-only removal behavior.
    Legacy,
    /// Wait for ACPI guest acknowledgment and host cleanup.
    Orderly,
    /// Remove without guest acknowledgment and wait for host cleanup.
    Surprise,
}

#[derive(Debug, MeshPayload, thiserror::Error)]
pub enum PulseSaveRestoreError {
    #[error("reset not supported")]
    ResetNotSupported,
    #[error("pulse save+restore failed")]
    Other(#[source] RemoteError),
}

impl From<anyhow::Error> for PulseSaveRestoreError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(RemoteError::new(err))
    }
}
