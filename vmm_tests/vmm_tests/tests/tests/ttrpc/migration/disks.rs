// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with disks, which both nodes share.
//!
//! The guest writes to its disks all the time, and checks its data without a cache. If a
//! node uses a disk too long or too early, or if a request is lost, the guest finds a
//! difference, or hangs. In most tests, each request takes so long that some are always in
//! progress when the guest stops.

use super::*;
use openvmm_helpers::disk::OpenDiskOptions;
use openvmm_helpers::disk::create_disk_type;

const DISK_SIZE: u64 = 8 << 20;
const SWITCHES: &str = "slow_disks";
/// The disk that some tests change.
pub(super) const RAW: &str = "scsi.img";

pub(super) fn scsi_disk(lun: u32, path: &Path, read_only: bool) -> vmservice::ScsiDisk {
    vmservice::ScsiDisk {
        lun,
        host_path: path.display().to_string(),
        read_only,
        exclusive_lock: !read_only,
        ..Default::default()
    }
}

pub(super) fn virtio_disk(path: &Path, read_only: bool) -> vmservice::virtio_device::Kind {
    let file = vmservice::FileDisk {
        source: Some(vmservice::file_disk::Source::Path(
            path.display().to_string(),
        )),
        exclusive_lock: !read_only,
        ..Default::default()
    };
    vmservice::virtio_device::Kind::Blk(vmservice::VirtioBlk {
        backend: Some(vmservice::DiskBackend {
            kind: Some(vmservice::disk_backend::Kind::File(file)),
        }),
        read_only,
        serial: Some(if read_only { "last" } else { "first" }.into()),
    })
}

/// A disk of each type.
pub(super) fn disks(folder: &Path) -> anyhow::Result<Devices> {
    let create = |name: &str| {
        let path = folder.join(name);
        create_disk_type(&path, DISK_SIZE, OpenDiskOptions::default())?;
        anyhow::Ok(path)
    };
    let data = folder.join("data.img");
    std::fs::write(&data, vec![7; DISK_SIZE as usize / 2])?;
    Ok(Devices {
        scsi_disks: vec![
            scsi_disk(0, &create(RAW)?, false),
            scsi_disk(1, &create("scsi.vhd")?, false),
            scsi_disk(2, &data, true),
        ],
        pcie: vec![
            ("port0", virtio_disk(&create("virtio.img")?, false)),
            ("port1", virtio_disk(&data, true)),
        ],
        ..Default::default()
    })
}

impl Lab {
    /// Returns what the guest sees of its disks.
    pub(super) async fn disk_info(&self, node: &Node) -> anyhow::Result<Vec<String>> {
        let start = node.console.text().len();
        node.console.command("disk-info")?;
        let text = self
            .poll("description of the disks", || {
                let text = node.console.text();
                Ok(text[start..]
                    .contains("disk end")
                    .then(|| text[start..].to_owned()))
            })
            .await?;
        let lines = text.lines().filter(|line| {
            let mut words = line.split(' ');
            words.next() == Some("disk")
                && words
                    .next()
                    .is_some_and(|name| ["sd", "vd"].iter().any(|kind| name.starts_with(kind)))
        });
        Ok(lines.map(|line| line.trim().to_owned()).collect())
    }

    /// Starts to write to all disks.
    pub(super) async fn start_disk_load(&self) -> anyhow::Result<()> {
        self.source.console.command("disk-load")?;
        self.check_disk_load(&self.source).await
    }

    /// Waits until the guest has checked each part of each disk again.
    pub(super) async fn check_disk_load(&self, node: &Node) -> anyhow::Result<()> {
        // There are 12 parts, and one can be faster than another one.
        const CHECKS: usize = 50;
        let count = |text: &str| text.matches("disk done").count();
        let before = count(&node.console.text());
        self.poll(&format!("the disks work on the {}", node.name), || {
            Ok((count(&node.console.text()) >= before + CHECKS).then_some(()))
        })
        .await?;
        let text = node.console.text();
        let error = text.lines().find(|line| line.contains("disk error"));
        anyhow::ensure!(error.is_none(), "{error:?}");
        Ok(())
    }

    /// Moves the guest.
    pub(super) async fn move_as(&self, id: &str) -> anyhow::Result<()> {
        self.create_destination().await?;
        let connections = self.connect(false).await?;
        let timeouts = Timeouts::default();
        let (source, destination) = (&self.source, &self.destination);
        self.start_as(id, destination, connections.destination, timeouts)
            .await?;
        self.start_as(id, source, connections.source, timeouts)
            .await?;
        destination.vmm.finalize(id, Action::Resume).await?;
        source.vmm.events_until(id, Event::TransferEnded).await?;
        source.vmm.finalize(id, Action::Stop).await?;
        destination.vmm.events_until(id, Event::Ended).await?;
        Ok(())
    }

    /// Moves the guest to the other node and back, while it uses its disks.
    async fn move_with_disks(mut self) -> anyhow::Result<()> {
        let info = self.disk_info(&self.source).await?;
        tracing::info!(?info, "disks");
        assert_eq!(info.len(), 5);
        self.start_disk_load().await?;
        let mut history = String::new();
        for id in ["there", "back"] {
            self.move_as(id).await?;
            self.check_disk_load(&self.destination).await?;
            assert_eq!(self.disk_info(&self.destination).await?, info);
            history += &self.source.console.text();
            self.swap();
        }
        check_counter(&(history + &self.source.console.text()))?;
        self.quit().await
    }
}

lab_test!(migration_disks, Protocol::Grpc, MULTI_PROCESS, "", disks);
async fn migration_disks(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_disks().await
}

lab_test!(migration_slow_disks, Protocol::Ttrpc, &[], SWITCHES, disks);
async fn migration_slow_disks(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_disks().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_slow_disks_sandbox,
    Protocol::Grpc,
    &["--multi-process", "--sandbox"],
    SWITCHES,
    disks
);
/// The VM worker cannot open the files itself.
#[cfg(target_os = "linux")]
async fn migration_slow_disks_sandbox(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_disks().await
}

lab_test!(
    migration_slow_disks_passes,
    Protocol::Grpc,
    MULTI_PROCESS,
    SWITCHES,
    disks
);
/// The guest runs during the transfer, and both nodes compare their complete memory.
async fn migration_slow_disks_passes(lab: Lab) -> anyhow::Result<()> {
    lab.with_passes().await?.move_with_disks().await
}

lab_test!(
    migration_post_copy_slow_disks,
    Protocol::Grpc,
    MULTI_PROCESS,
    SWITCHES,
    disks
);
/// The guest uses its disks on the destination before all of its memory has arrived.
async fn migration_post_copy_slow_disks(lab: Lab) -> anyhow::Result<()> {
    lab.with_post_copy().await?.move_with_disks().await
}

lab_test!(
    migration_paused_slow_disks,
    Protocol::Grpc,
    MULTI_PROCESS,
    SWITCHES,
    disks
);
/// The VM was paused while its disks executed requests, and the guest gets the results on the
/// destination.
async fn migration_paused_slow_disks(lab: Lab) -> anyhow::Result<()> {
    lab.start_disk_load().await?;
    let pause = lab.source.vmm.client().call();
    let pause = pause.start(vmservice::Vm::PauseVm, ());
    pause.await.map_err(migration_client::CallError::from)?;
    lab.move_as(ID).await?;
    let resume = lab.destination.vmm.client().call();
    let resume = resume.start(vmservice::Vm::ResumeVm, ());
    resume.await.map_err(migration_client::CallError::from)?;
    lab.check_disk_load(&lab.destination).await?;
    lab.quit().await
}

lab_test!(
    migration_slow_disks_return,
    Protocol::Grpc,
    MULTI_PROCESS,
    SWITCHES,
    disks
);
/// The source closes its disks, opens them again, and gives the results of the requests that
/// were in progress to the guest.
async fn migration_slow_disks_return(lab: Lab) -> anyhow::Result<()> {
    let info = lab.disk_info(&lab.source).await?;
    lab.start_disk_load().await?;
    let relay = lab.start_stalled(Timeouts::default()).await?;
    lab.destination.terminate_worker()?;
    relay.proceed();
    lab.return_to_source().await?;
    lab.check_stayed().await?;
    lab.check_disk_load(&lab.source).await?;
    assert_eq!(lab.disk_info(&lab.source).await?, info);
    // It can still migrate.
    lab.destination.vmm.finalize(ID, Action::Stop).await?;
    lab.move_as("again").await?;
    lab.check_disk_load(&lab.destination).await?;
    lab.quit().await
}

lab_test!(
    migration_disk_changes_size,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    disks
);
/// Something else changes the size of a disk. The guest never notices this.
async fn migration_disk_changes_size(lab: Lab) -> anyhow::Result<()> {
    let info = lab.disk_info(&lab.source).await?;
    let resize = |size| -> anyhow::Result<()> {
        // The VM has locked the file against writes with this handle.
        let result = std::fs::File::options()
            .write(true)
            .open(lab.dir.path().join(RAW))?;
        Ok(result.set_len(size)?)
    };
    if cfg!(windows) {
        // The lock of the VM prevents a change.
        assert!(resize(DISK_SIZE * 2).is_err());
        lab.move_as("there").await?;
        return lab.quit().await;
    }

    // Before the attempt, this is allowed.
    resize(DISK_SIZE * 2)?;
    // During the attempt, the nodes would have different disks.
    let relay = lab.start_stalled(Timeouts::default()).await?;
    resize(DISK_SIZE * 3)?;
    relay.proceed();
    let destination = &lab.destination.vmm;
    let error = destination.finalize(ID, Action::Resume).await;
    check_rejected(error, Reason::ResourceUnavailable, &["scsi0/0"])?;
    let source = &lab.source.vmm;
    source.events_until(ID, Event::TransferEnded).await?;
    for _ in 0..2 {
        let error = source.finalize(ID, Action::Resume).await;
        check_rejected(error, Reason::ResourceUnavailable, &["scsi0/0"])?;
    }
    // The client can repair this.
    resize(DISK_SIZE * 2)?;
    source.finalize(ID, Action::Resume).await?;
    lab.check_stayed().await?;
    destination.finalize(ID, Action::Stop).await?;

    lab.start_disk_load().await?;
    lab.move_as("there").await?;
    lab.check_disk_load(&lab.destination).await?;
    assert_eq!(lab.disk_info(&lab.destination).await?, info);
    lab.quit().await
}

fn client_disk(folder: &Path) -> anyhow::Result<Devices> {
    let path = folder.join(RAW);
    create_disk_type(&path, DISK_SIZE, OpenDiskOptions::default())?;
    Ok(Devices {
        client_disks: vec![path],
        ..Default::default()
    })
}

lab_test!(
    migration_client_moves_disk,
    Protocol::Grpc,
    MULTI_PROCESS,
    SWITCHES,
    client_disk
);
/// The sample client of the source describes the disk to the other one.
async fn migration_client_moves_disk(mut lab: Lab) -> anyhow::Result<()> {
    lab.start_disk_load().await?;
    for _ in 0..2 {
        let verdicts = lab.run_clients(async |relay| {
            relay.proceed();
            Ok(())
        });
        assert_eq!(verdicts.await?, [Verdict::Done; 2]);
        lab.check_disk_load(&lab.destination).await?;
        lab.swap();
    }
    lab.quit().await
}

lab_test!(
    migration_disk_requirements,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    disks
);
/// The destination cannot find out by itself what the guest sees.
async fn migration_disk_requirements(lab: Lab) -> anyhow::Result<()> {
    let destination = &lab.destination.vmm;
    let config = lab.vm_config(&lab.destination);
    let disks = lab.source.vmm.disks().await?;
    assert_eq!(disks.len(), 5);
    let create = async |config: &vmservice::VmConfig, disks: Vec<vmservice::DiskProperties>| {
        destination.create_destination(config.clone(), disks).await
    };

    let item = "migration_destination.disks[pcie/port0]";
    let some = disks.iter().filter(|disk| disk.disk_name != "pcie/port0");
    let error = create(&config, some.cloned().collect()).await;
    check_rejected(error, Reason::MissingField, &[item])?;

    let mut more = disks.clone();
    more.push(vmservice::DiskProperties {
        disk_name: "scsi0/9".into(),
        ..disks[0].clone()
    });
    let item = "migration_destination.disks[scsi0/9]";
    let error = create(&config, more).await;
    check_rejected(error, Reason::InvalidValue, &[item])?;

    // This would delete the disk of the running guest.
    let mut creates = lab.devices.clone();
    if let vmservice::virtio_device::Kind::Blk(disk) = &mut creates.pcie[0].1
        && let Some(vmservice::DiskBackend {
            kind: Some(vmservice::disk_backend::Kind::File(file)),
        }) = &mut disk.backend
    {
        file.create_size_bytes = Some(DISK_SIZE);
    }
    let mut config_creates = config.clone();
    creates.add_to(&mut config_creates, &lab.destination);
    let error = create(&config_creates, disks.clone()).await;
    check_rejected(error, Reason::UnsupportedVm, &["pcie/port0"])?;

    // Somebody else uses the disks.
    assert!(destination.create_vm(config.clone()).await.is_err());

    // The nodes compare the properties before the guest stops.
    let mut different = disks.clone();
    different[0].sector_count += 1;
    let name = different[0].disk_name.clone();
    create(&config, different).await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    lab.source.vmm.events_until(ID, Event::Ended).await?;
    let status = lab.source.vmm.status(ID).await?;
    let error = status.error.context("no error")?;
    assert_eq!(error.reason(), Reason::Incompatible, "{error:?}");
    let [item] = error.items.as_slice() else {
        panic!("{error:?}");
    };
    assert!(item.name.contains(&name), "{item:?}");
    lab.check_stayed().await?;
    lab.quit().await
}
