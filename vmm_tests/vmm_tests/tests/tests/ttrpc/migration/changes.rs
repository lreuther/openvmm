// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with a VM whose devices change before, during, and after an attempt.

use super::*;
use migration_client::CallError;

/// This port is empty when the guest boots.
const FREE_PORT: &str = "free";
/// The first number of a disk that a test adds.
const ADDED: u32 = 5;

fn disks_and_port(folder: &Path) -> anyhow::Result<Devices> {
    Ok(Devices {
        hotplug_ports: &[FREE_PORT],
        ..disks::disks(folder)?
    })
}

async fn modify(
    node: &Node,
    kind: vmservice::ModifyType,
    resource: vmservice::modify_resource_request::Resource,
) -> Result<(), CallError> {
    let request = vmservice::ModifyResourceRequest {
        r#type: kind as i32,
        resource: Some(resource),
    };
    let call = node.vmm.client().call();
    call.start(vmservice::Vm::ModifyResource, request).await?;
    Ok(())
}

async fn add_pcie_device(
    node: &Node,
    port: &str,
    device: vmservice::PcieDeviceKind,
) -> Result<(), CallError> {
    let request = vmservice::AddPcieDeviceRequest {
        port_name: port.into(),
        device: Some(device),
    };
    let call = node.vmm.client().call();
    Ok(call.start(vmservice::Vm::AddPcieDevice, request).await?)
}

async fn remove_pcie_device(node: &Node, port: &str) -> Result<(), CallError> {
    let request = vmservice::RemovePcieDeviceRequest {
        port_name: port.into(),
        ..Default::default()
    };
    let call = node.vmm.client().call();
    Ok(call.start(vmservice::Vm::RemovePcieDevice, request).await?)
}

impl Lab {
    /// Waits until the guest has learned of a change of its disks.
    async fn wait_for_disks(&self) -> anyhow::Result<()> {
        let count = self.devices.scsi_disks.len() + self.devices.pcie.len();
        let start = Instant::now();
        loop {
            let disks = self.disk_info(&self.source).await?;
            if disks.len() == count {
                return Ok(());
            }
            let text = "the guest does not see the change";
            anyhow::ensure!(start.elapsed() < STEP_TIMEOUT, "{text}: {disks:?}");
        }
    }

    /// Changes a SCSI disk of the running guest. The next destination gets the disk, too.
    async fn change_disk(
        &mut self,
        kind: vmservice::ModifyType,
        disk: &vmservice::ScsiDisk,
    ) -> anyhow::Result<()> {
        let resource = vmservice::modify_resource_request::Resource::ScsiDisk(disk.clone());
        modify(&self.source, kind, resource).await?;
        let disks = &mut self.devices.scsi_disks;
        match kind {
            vmservice::ModifyType::Add => disks.push(disk.clone()),
            _ => disks.retain(|other| other.lun != disk.lun),
        }
        self.wait_for_disks().await
    }

    /// Adds a `virtio-blk` disk to the empty port of the running guest.
    async fn add_virtio_disk(&mut self, path: &Path) -> anyhow::Result<()> {
        let disk = disks::virtio_disk(path, false);
        let device = super::super::virtio_device(disk.clone());
        add_pcie_device(&self.source, FREE_PORT, device).await?;
        self.devices.pcie.push((FREE_PORT, disk));
        self.wait_for_disks().await
    }

    async fn remove_virtio_disk(&mut self) -> anyhow::Result<()> {
        self.source.console.command("release-disk")?;
        self.devices.pcie.retain(|(port, _)| *port != FREE_PORT);
        self.wait_for_disks().await?;
        self.clear_port().await
    }

    /// Removes the device from the port that was empty at the start.
    async fn clear_port(&self) -> anyhow::Result<()> {
        remove_pcie_device(&self.source, FREE_PORT).await?;
        // Linux ignores new devices until one second after it has switched the slot off.
        PolledTimer::new(&self.driver)
            .sleep(Duration::from_secs(3))
            .await;
        Ok(())
    }

    /// Checks that no attempt can start, because of one part of the VM.
    async fn check_cannot_start(&self, reason: Reason, item: &str) -> anyhow::Result<()> {
        let connections = self.connect(false).await?;
        let start = self.start(&self.source, connections.source, Timeouts::default());
        check_start_rejected(start.await, reason, &[item])
    }
}

lab_test!(
    migration_of_changed_vm,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    disks_and_port
);
/// Only the devices that the VM has now matter.
async fn migration_of_changed_vm(mut lab: Lab) -> anyhow::Result<()> {
    use vmservice::ModifyType::Add;
    use vmservice::ModifyType::Remove;
    use vmservice::modify_resource_request::Resource;
    let new_file = |name: &str| -> anyhow::Result<_> {
        let path = lab.dir.path().join(name);
        std::fs::File::create(&path)?.set_len(4 << 20)?;
        Ok(path)
    };
    let second_path = new_file("second.img")?;
    let third_path = new_file("third.img")?;
    let first = disks::scsi_disk(ADDED, &new_file("first.img")?, false);
    let second = disks::scsi_disk(ADDED + 1, &second_path, false);

    // These calls change nothing.
    let missing = lab.dir.path().join("missing.img");
    let missing = Resource::ScsiDisk(disks::scsi_disk(ADDED, &missing, false));
    modify(&lab.source, Add, missing.clone()).await.unwrap_err();
    modify(&lab.source, Remove, missing).await.unwrap_err();

    // The source must be able to open the new disk again, also if another one had its place.
    lab.change_disk(Add, &second).await?;
    lab.change_disk(Remove, &second).await?;
    lab.change_disk(Add, &first).await?;

    // OpenVMM cannot move this device, but only as long as it exists.
    let other = vmservice::pcie_device_kind::Kind::Nvme(vmservice::NvmeConfig {
        controller_id: "other".into(),
        namespaces: Vec::new(),
    });
    let other = vmservice::PcieDeviceKind { kind: Some(other) };
    add_pcie_device(&lab.source, FREE_PORT, other).await?;
    lab.check_cannot_start(Reason::UnsupportedVm, "pcie/free")
        .await?;
    lab.clear_port().await?;

    // The same applies to a disk on this port as to the SCSI disks.
    lab.add_virtio_disk(&second_path).await?;
    lab.remove_virtio_disk().await?;
    lab.add_virtio_disk(&third_path).await?;

    let info = lab.disk_info(&lab.source).await?;
    lab.start_disk_load().await?;
    let relay = lab.start_stalled(Timeouts::default()).await?;
    let change = modify(&lab.source, Remove, Resource::ScsiDisk(first.clone()));
    check_rejected(change.await, Reason::MigrationActive, &["migration_id"])?;
    lab.destination.terminate_worker()?;
    relay.proceed();
    lab.return_to_source().await?;
    lab.source.vmm.events_until(ID, Event::Ended).await?;
    lab.check_stayed().await?;
    assert_eq!(lab.disk_info(&lab.source).await?, info);
    lab.destination.vmm.finalize(ID, Action::Stop).await?;

    // The VM can change after an attempt, and then move.
    lab.change_disk(Add, &second).await?;
    let info = lab.disk_info(&lab.source).await?;
    lab.move_as("there").await?;
    lab.check_disk_load(&lab.destination).await?;
    assert_eq!(lab.disk_info(&lab.destination).await?, info);

    // The same applies to the other node. The guest does not write to this disk.
    lab.swap();
    lab.change_disk(Remove, &second).await?;
    let info = lab.disk_info(&lab.source).await?;
    lab.move_as("back").await?;
    lab.check_disk_load(&lab.destination).await?;
    assert_eq!(lab.disk_info(&lab.destination).await?, info);
    lab.quit().await
}

#[cfg(target_os = "linux")]
fn network_with_free_port(folder: &Path) -> anyhow::Result<Devices> {
    Ok(Devices {
        hotplug_ports: &["net0"],
        ..network::network(folder)?
    })
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_of_added_adapters,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network_with_free_port
);
/// The guest gets a VMBus adapter and a virtio adapter with a PCIe port while it runs, and then
/// moves to the other node and back.
#[cfg(target_os = "linux")]
async fn migration_of_added_adapters(lab: Lab) -> anyhow::Result<()> {
    let source = &lab.source.vmm;
    source.teardown_vm().await?;
    let mut config = lab.vm_config(&lab.source);
    let devices = config.devices_config.as_mut().context("no devices")?;
    let vmbus = devices.nic_config.remove(0);
    let complex = &mut config.pcie.as_mut().context("no ports")?.root_complexes[0];
    let attached = complex.root_ports[0].attached.take();
    let Some(vmservice::pcie_attachment::Kind::Device(virtio)) = attached.and_then(|a| a.kind)
    else {
        anyhow::bail!("no device");
    };
    lab.open_console(&lab.source)?;
    source.create_vm(config).await?;
    source.resume_vm().await?;
    lab.wait_for_ticks(&lab.source, 5).await?;

    let resource = vmservice::modify_resource_request::Resource::NicConfig(vmbus);
    modify(&lab.source, vmservice::ModifyType::Add, resource).await?;
    let request = vmservice::AddPcieDeviceRequest {
        port_name: "net0".into(),
        device: Some(virtio),
    };
    let call = source.client().call();
    let add = call.start(vmservice::Vm::AddPcieDevice, request);
    add.await.map_err(CallError::from)?;
    // The guest finds the adapters later.
    PolledTimer::new(&lab.driver)
        .sleep(Duration::from_secs(3))
        .await;
    lab.move_with_network().await
}

lab_test!(
    migration_post_copy_lost_vm_closes_its_disks,
    Protocol::Grpc,
    MULTI_PROCESS,
    post_copy::ALL_PAGES,
    disks::disks
);
/// A new VM can use the disks of a lost one. They are locked as long as another VM uses them.
async fn migration_post_copy_lost_vm_closes_its_disks(lab: Lab) -> anyhow::Result<()> {
    let lab = lab.with_post_copy().await?;
    lab.start_disk_load().await?;
    let resumed = lab.run_with_missing_pages(async |relay| {
        relay.disconnect();
        Ok(())
    });
    lab.check_lost(ID, resumed.await?).await?;
    let status = lab.destination.vmm.status(ID).await?;
    anyhow::ensure!(status.unresolved_resources.is_empty(), "{status:?}");
    lab.boot().await?;
    lab.start_disk_load().await?;
    lab.quit().await
}
