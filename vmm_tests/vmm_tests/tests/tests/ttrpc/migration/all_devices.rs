// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with one VM that has each device that can migrate.
//!
//! The guest uses its disks and its network all the time, on both nodes.

use super::*;

/// Each disk needs some time for a request, so that requests are in progress when the VM stops.
const SWITCHES: &str = "slow_disks";

fn all_devices(folder: &Path) -> anyhow::Result<Devices> {
    Ok(Devices {
        vmgs: uefi::vmgs(folder)?.vmgs,
        // The networks of other systems need privileges.
        network: match cfg!(target_os = "linux") {
            true => network::network(folder)?.network,
            false => None,
        },
        second_port: true,
        ..disks::disks(folder)?
    })
}

impl Lab {
    /// Moves the guest to the other node and back.
    async fn move_with_all_devices(mut self) -> anyhow::Result<()> {
        self.start_disk_load().await?;
        let load = match self.devices.network {
            Some(_) => {
                self.start_network().await?;
                Some(self.start_network_load()?)
            }
            None => None,
        };
        self.source.console.command("second-port")?;
        self.read_second_port(&self.source).await?;
        let mut history = String::new();
        for id in ["there", "back"] {
            self.move_as(id).await?;
            self.check_disk_load(&self.destination).await?;
            if let Some(load) = &load {
                self.check_network_load(load).await?;
            }
            self.read_second_port(&self.destination).await?;
            history += &self.source.console.text();
            self.swap();
        }
        check_counter(&(history + &self.source.console.text()))?;
        self.quit().await
    }
}

macro_rules! all_devices_test {
    ($name:ident, $protocol:expr, $arguments:expr) => {
        lab_test!($name, $protocol, $arguments, SWITCHES, all_devices);
    };
}

all_devices_test!(migration_all_devices, Protocol::Grpc, MULTI_PROCESS);
async fn migration_all_devices(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_all_devices().await
}

all_devices_test!(migration_all_devices_single_process, Protocol::Ttrpc, &[]);
async fn migration_all_devices_single_process(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_all_devices().await
}

#[cfg(target_os = "linux")]
all_devices_test!(
    migration_all_devices_sandbox,
    Protocol::Grpc,
    &["--multi-process", "--sandbox"]
);
#[cfg(target_os = "linux")]
async fn migration_all_devices_sandbox(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_all_devices().await
}

all_devices_test!(migration_all_devices_passes, Protocol::Grpc, MULTI_PROCESS);
/// Both nodes compare their complete memory.
async fn migration_all_devices_passes(lab: Lab) -> anyhow::Result<()> {
    lab.with_passes().await?.move_with_all_devices().await
}

all_devices_test!(
    migration_post_copy_all_devices,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_post_copy_all_devices(lab: Lab) -> anyhow::Result<()> {
    lab.with_post_copy().await?.move_with_all_devices().await
}

all_devices_test!(migration_all_devices_return, Protocol::Grpc, MULTI_PROCESS);
/// The destination cannot open one of the resources, and closes the others. The source opens all
/// of them again.
async fn migration_all_devices_return(lab: Lab) -> anyhow::Result<()> {
    lab.start_disk_load().await?;
    let hidden = lab.dir.path().join("hidden");
    let disk = lab.dir.path().join(disks::RAW);
    let relay = lab.start_stalled(Timeouts::default()).await?;
    std::fs::rename(&disk, &hidden)?;
    relay.proceed();
    let destination = &lab.destination.vmm;
    let error = destination.finalize(ID, Action::Resume).await;
    check_rejected(error, Reason::ResourceUnavailable, &["scsi0/0"])?;
    // Without the disk, the VM cannot return either.
    let source = &lab.source.vmm;
    source.events_until(ID, Event::TransferEnded).await?;
    let error = source.finalize(ID, Action::Resume).await;
    check_rejected(error, Reason::ResourceUnavailable, &["scsi0/0"])?;
    std::fs::rename(&hidden, &disk)?;
    source.finalize(ID, Action::Resume).await?;
    lab.check_stayed().await?;
    lab.check_disk_load(&lab.source).await?;
    destination.finalize(ID, Action::Stop).await?;
    lab.quit().await
}

lab_test!(
    migration_of_different_devices,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    all_devices
);
/// The guest would not find its devices any more.
async fn migration_of_different_devices(lab: Lab) -> anyhow::Result<()> {
    let mut config = lab.vm_config(&lab.destination);
    let ports = &mut config.pcie.as_mut().context("no PCIe")?.root_complexes[0].root_ports;
    ports[0].devfn = Some(5 << 3);
    let disks = lab.source.vmm.disks().await?;
    lab.destination
        .vmm
        .create_destination(config, disks)
        .await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    lab.source
        .check_failed(
            Outcome::Failed,
            Reason::Incompatible,
            MigrationNode::Destination,
            &["pcie/port0"],
        )
        .await?;
    lab.check_stayed().await?;
    lab.quit().await
}
