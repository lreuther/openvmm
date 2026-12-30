// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use crate::OpenHclServicingFlags;
use anyhow::Context;
use disk_backend_resources::MovableDiskHandle;
use disk_backend_resources::MovableDiskState;
use get_resources::ged::GuestServicingFlags;
use mesh::rpc::RpcError;
use mesh::rpc::RpcSend;
use mesh_worker::WorkerHandle;
use mesh_worker::WorkerHost;
use openvmm_defs::config::Config;
use openvmm_defs::rpc::PcieRemovalMode;
use openvmm_defs::rpc::PulseSaveRestoreError;
use openvmm_defs::rpc::VmRpc;
use openvmm_defs::worker::GuestRamSource;
use openvmm_defs::worker::HostResource;
use openvmm_defs::worker::HostResourceRequest;
use openvmm_defs::worker::Opened;
use openvmm_defs::worker::RestoreParameters;
use openvmm_defs::worker::VM_WORKER;
use openvmm_defs::worker::VmStartMode;
use openvmm_defs::worker::VmWorkerParameters;
use openvmm_helpers::disk::OpenDiskOptions;
use openvmm_helpers::disk::open_disk_type;
use std::path::Path;
use std::path::PathBuf;
use vm_resource::IntoResource;
use vm_resource::Resource;
use vm_resource::kind::DiskHandleKind;
use vmm_core_defs::HaltReason;

const FILE: &str = "file:";

/// Returns a disk that [`VmRpc::PulseSaveRestore`] closes and opens again, as a live migration
/// does.
pub(crate) fn detachable_file(
    path: &Path,
    disk: Resource<DiskHandleKind>,
) -> anyhow::Result<Resource<DiskHandleKind>> {
    let path = path.to_str().context("the path is not valid Unicode")?;
    Ok(MovableDiskHandle {
        name: format!("{FILE}{path}"),
        state: MovableDiskState::Open {
            disk,
            fallback_id: None,
        },
    }
    .into_resource())
}

/// Opens the VMGS file and the files of [`detachable_file`] again until the worker ends.
fn serve_files(vmgs_path: Option<PathBuf>) -> mesh::Sender<HostResourceRequest> {
    let (send, mut recv) = mesh::channel();
    let serve = async move {
        while let Ok(request) = recv.recv().await {
            let rpc = match request {
                HostResourceRequest::OpenResource(rpc) => rpc,
                HostResourceRequest::CreateVmgs(rpc) => {
                    rpc.fail(anyhow::anyhow!("the VM is not a migration destination"));
                    continue;
                }
            };
            rpc.handle_failable(async |name| {
                let path = match name.strip_prefix(FILE) {
                    Some(path) => Some(path.into()),
                    None => vmgs_path.clone().filter(|_| name == "vmgs"),
                };
                let path = path.with_context(|| format!("{name} is not a file"))?;
                let disk = open_disk_type(&path, OpenDiskOptions::default());
                // Nothing here depends on whether the worker still uses the file.
                anyhow::Ok(Opened::new(HostResource::Disk(disk.await?)).0)
            })
            .await;
        }
    };
    std::thread::spawn(|| pal_async::local::block_on(serve));
    send
}

pub(crate) struct Worker {
    handle: WorkerHandle,
    rpc: mesh::Sender<VmRpc>,
}

impl Worker {
    pub(crate) async fn launch(
        host: &WorkerHost,
        cfg: Config,
        shared_memory: Option<openvmm_defs::worker::SharedMemoryFd>,
        restore: Option<RestoreParameters>,
        vmgs_path: Option<PathBuf>,
    ) -> anyhow::Result<(Self, mesh::Receiver<HaltReason>)> {
        let (vm_rpc, rpc_recv) = mesh::channel();
        let (notify_send, notify_recv) = mesh::channel();

        let params = VmWorkerParameters {
            hypervisor: openvmm_helpers::hypervisor::choose_hypervisor()?,
            cfg,
            start: restore.map_or(VmStartMode::Boot, VmStartMode::Restore),
            guest_ram: shared_memory.map(GuestRamSource::MapShared),
            rpc: rpc_recv,
            notify: notify_send,
            host_resources: Some(serve_files(vmgs_path)),
            vmgs_location: Default::default(),
        };
        let vm_worker = host.launch_worker(VM_WORKER, params).await?;

        Ok((
            Self {
                handle: vm_worker,
                rpc: vm_rpc,
            },
            notify_recv,
        ))
    }

    pub(crate) async fn pause(&self) -> Result<bool, RpcError> {
        self.rpc.call(VmRpc::Pause, ()).await
    }

    pub(crate) async fn resume(&self) -> Result<bool, RpcError> {
        self.rpc.call(VmRpc::Resume, ()).await
    }

    pub(crate) async fn save(&self) -> anyhow::Result<mesh::payload::message::ProtobufMessage> {
        let msg = self.rpc.call_failable(VmRpc::Save, ()).await?;
        Ok(msg)
    }

    pub(crate) async fn reset(&self) -> anyhow::Result<()> {
        self.rpc.call(VmRpc::Reset, ()).await??;
        Ok(())
    }

    pub(crate) async fn resize_ram(&self, node: u32, memory_bytes: u64) -> anyhow::Result<()> {
        self.rpc
            .call_failable(VmRpc::ResizeRam, (node, memory_bytes))
            .await?;
        Ok(())
    }

    pub(crate) async fn query_memory(
        &self,
    ) -> anyhow::Result<Vec<openvmm_defs::rpc::NodeMemoryState>> {
        Ok(self.rpc.call_failable(VmRpc::QueryMemory, ()).await?)
    }

    pub(crate) async fn dump_state(&self, path: &Path) -> anyhow::Result<()> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let tmp_file = tempfile::NamedTempFile::new_in(parent)
            .context("failed to create temp file for dump")?;
        self.rpc
            .call_failable(VmRpc::DumpState, tmp_file.as_file().try_clone()?)
            .await
            .context("failed to dump state")?;
        tmp_file.persist(path).map_err(|e| {
            anyhow::anyhow!(
                "failed to rename temp file to {}: {}",
                path.display(),
                e.error
            )
        })?;
        Ok(())
    }

    pub(crate) async fn pulse_save_restore(&self) -> Result<(), RpcError<PulseSaveRestoreError>> {
        self.rpc.call_failable(VmRpc::PulseSaveRestore, ()).await
    }

    pub(crate) async fn save_openhcl(
        &self,
        send: &mesh::Sender<get_resources::ged::GuestEmulationRequest>,
        flags: OpenHclServicingFlags,
        file: std::fs::File,
    ) -> anyhow::Result<()> {
        openvmm_helpers::underhill::save_underhill(
            &self.rpc,
            send,
            GuestServicingFlags {
                nvme_keepalive: flags.enable_nvme_keepalive,
                mana_keepalive: flags.enable_mana_keepalive,
            },
            file,
        )
        .await
    }

    pub(crate) async fn restore_openhcl(
        &self,
        send: &mesh::Sender<get_resources::ged::GuestEmulationRequest>,
    ) -> anyhow::Result<()> {
        openvmm_helpers::underhill::restore_underhill(&self.rpc, send).await
    }

    pub(crate) async fn update_command_line(&self, command_line: &str) -> anyhow::Result<()> {
        self.rpc
            .call_failable(VmRpc::UpdateCliParams, command_line.to_string())
            .await?;
        Ok(())
    }

    pub(crate) async fn add_pcie_device(
        &self,
        port_name: String,
        resource: Resource<vm_resource::kind::PciDeviceHandleKind>,
    ) -> anyhow::Result<()> {
        self.rpc
            .call_failable(VmRpc::AddPcieDevice, (port_name, resource))
            .await?;
        Ok(())
    }

    pub(crate) async fn remove_pcie_device(&self, port_name: String) -> anyhow::Result<()> {
        self.rpc
            .call_failable(
                VmRpc::RemovePcieDevice,
                (port_name, PcieRemovalMode::Legacy),
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn eject_pcie_device(
        &self,
        port_name: String,
        timeout: std::time::Duration,
    ) -> anyhow::Result<()> {
        let response = self.rpc.call_failable(
            VmRpc::RemovePcieDevice,
            (port_name, PcieRemovalMode::Orderly),
        );
        mesh::CancelContext::new()
            .with_timeout(timeout)
            .until_cancelled(response)
            .await??;
        Ok(())
    }

    pub(crate) async fn force_remove_pcie_device(&self, port_name: String) -> anyhow::Result<()> {
        self.rpc
            .call_failable(
                VmRpc::RemovePcieDevice,
                (port_name, PcieRemovalMode::Surprise),
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn add_vpci_device(
        &self,
        instance_id: guid::Guid,
        resource: Resource<vm_resource::kind::PciDeviceHandleKind>,
    ) -> anyhow::Result<()> {
        self.rpc
            .call_failable(VmRpc::AddVpciDevice, (instance_id, resource))
            .await?;
        Ok(())
    }

    pub(crate) async fn remove_vpci_device(&self, instance_id: guid::Guid) -> anyhow::Result<()> {
        self.rpc
            .call_failable(VmRpc::RemoveVpciDevice, instance_id)
            .await?;
        Ok(())
    }

    pub(crate) async fn inspect(&self, path: &str) -> inspect::Node {
        let mut inspection = inspect::inspect(path, &self.handle);
        inspection.resolve().await;
        inspection.results()
    }

    pub(crate) async fn inspect_update(
        &self,
        path: &str,
        value: &str,
    ) -> anyhow::Result<inspect::Value> {
        Ok(inspect::update(path, value, &self.handle).await?)
    }

    pub(crate) async fn shutdown(mut self) -> anyhow::Result<()> {
        self.handle.stop();
        self.handle.join().await?;
        Ok(())
    }
}
