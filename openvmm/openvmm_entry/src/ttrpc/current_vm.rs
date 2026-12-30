// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The VM as its client has changed it until now.
//!
//! A migration compares the current configuration of both nodes, and the source must be able to
//! open the current resources again. The history of the VM does not matter: a change that failed,
//! or that another one has reverted, has no effect.

use super::host_resources::HostSettings;
use super::host_resources::pcie_name;
use super::host_resources::scsi_name;
use super::migration;
use guid::Guid;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use openvmm_defs::migration::VmSettings;
use openvmm_ttrpc_vmservice as vmservice;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The configuration of a VM, and its changes that have not ended.
#[derive(Clone, Default)]
pub struct CurrentVm(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    /// Contains all changes that have succeeded.
    config: vmservice::VmConfig,
    /// The ID of the hypervisor backend, or why there is none.
    hypervisor: Option<Result<String, Item>>,
    /// How this process opens the resources of the VM again.
    settings: HostSettings,
    /// The parts that cannot move, by the names of their resources. The configuration does not
    /// show this.
    blockers: BTreeMap<String, Item>,
    next_change: u64,
    /// The calls whose changes have not ended.
    changes: BTreeMap<u64, &'static str>,
}

/// How a request changes the VM if it succeeds.
#[derive(Debug)]
pub enum Change {
    /// Nothing that matters for a migration.
    Nothing,
    AddScsiDisk(vmservice::ScsiDisk),
    RemoveScsiDisk {
        lun: u32,
    },
    AddNic(vmservice::NicConfig),
    AddPcieDevice {
        port: String,
        device: vmservice::PcieDeviceKind,
    },
    RemovePcieDevice {
        port: String,
    },
    AddVpciDevice {
        id: Guid,
    },
    RemoveVpciDevice {
        id: Guid,
    },
}

/// A change that has not ended. The VM cannot migrate as long as this exists. If this is dropped
/// without a success, the change has no effect.
pub struct PendingChange {
    vm: CurrentVm,
    id: u64,
    change: Change,
    blockers: Vec<Item>,
}

impl CurrentVm {
    /// `settings` must be the ones of `config`.
    pub fn new(
        config: vmservice::VmConfig,
        hypervisor: Result<String, Item>,
        settings: HostSettings,
    ) -> Self {
        Self(Arc::new(Mutex::new(State {
            config,
            hypervisor: Some(hypervisor),
            settings,
            ..Default::default()
        })))
    }

    /// Adds parts that cannot move. The names of the items are the ones of the resources.
    pub fn add_blockers(&self, blockers: Vec<Item>) {
        self.0.lock().add_blockers(blockers);
    }

    /// Starts a change on behalf of `call`.
    pub fn begin(&self, call: &'static str, change: Change) -> PendingChange {
        let mut state = self.0.lock();
        let id = state.next_change;
        state.next_change += 1;
        state.changes.insert(id, call);
        PendingChange {
            vm: self.clone(),
            id,
            change,
            blockers: Vec::new(),
        }
    }

    /// Returns the settings that both nodes compare, or why the VM cannot migrate now.
    pub fn migration_settings(&self) -> Result<VmSettings, MigrationError> {
        let state = self.0.lock();
        if !state.changes.is_empty() {
            let message = "a change of the VM is in progress";
            let mut error = migration::rejected(Reason::ChangePending, message);
            let calls = state.changes.values();
            error.items = calls.map(|&call| Item::new(call, "not complete")).collect();
            return Err(error);
        }
        let hypervisor = state.hypervisor.clone();
        let hypervisor = hypervisor.ok_or_else(migration::no_vm)?;
        let settings = migration::vm_settings(&state.config, hypervisor);
        migration::with_blockers(settings, state.blockers.values().cloned().collect())
    }
}

impl PendingChange {
    /// Adds what cannot move after the change.
    pub fn add_blockers(&mut self, blockers: Vec<Item>) {
        self.blockers.extend(blockers);
    }

    /// Waits for the end of the change, and records it.
    pub async fn run<T>(
        self,
        change: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        let result = change.await;
        if result.is_ok() {
            self.succeed();
        }
        result
    }

    /// The VM has changed.
    pub fn succeed(mut self) {
        let change = std::mem::replace(&mut self.change, Change::Nothing);
        let blockers = std::mem::take(&mut self.blockers);
        let mut state = self.vm.0.lock();
        tracing::debug!(?change, "the VM has changed");
        state.apply(change);
        state.add_blockers(blockers);
    }
}

impl Drop for PendingChange {
    fn drop(&mut self) {
        self.vm.0.lock().changes.remove(&self.id);
    }
}

impl State {
    fn add_blockers(&mut self, blockers: Vec<Item>) {
        let blockers = blockers.into_iter();
        self.blockers
            .extend(blockers.map(|item| (item.name.clone(), item)));
    }

    fn apply(&mut self, change: Change) {
        match change {
            Change::Nothing => return,
            Change::AddScsiDisk(disk) => {
                let devices = self.config.devices_config.get_or_insert_default();
                devices.scsi_disks.push(disk);
            }
            Change::RemoveScsiDisk { lun } => {
                let devices = self.config.devices_config.get_or_insert_default();
                devices.scsi_disks.retain(|disk| disk.lun != lun);
                self.blockers.remove(&scsi_name(lun));
            }
            Change::AddNic(nic) => {
                let devices = self.config.devices_config.get_or_insert_default();
                devices.nic_config.push(nic);
            }
            Change::AddPcieDevice { port, device } => {
                let device = vmservice::pcie_attachment::Kind::Device(device);
                self.attach(&port, Some(device));
            }
            Change::RemovePcieDevice { port } => {
                self.attach(&port, None);
                self.blockers.remove(&pcie_name(&port));
            }
            Change::AddVpciDevice { id } => {
                // The configuration does not contain these devices.
                let text = "not supported: a device on the virtual PCI bus";
                self.add_blockers(vec![Item::new(vpci_name(id), text)]);
            }
            Change::RemoveVpciDevice { id } => {
                self.blockers.remove(&vpci_name(id));
            }
        }
        self.settings.update(&self.config);
    }

    /// Sets what is on a port.
    fn attach(&mut self, name: &str, kind: Option<vmservice::pcie_attachment::Kind>) {
        fn find<'a>(
            ports: impl Iterator<Item = &'a mut vmservice::PciePort>,
            name: &str,
        ) -> Option<&'a mut vmservice::PciePort> {
            use vmservice::pcie_attachment::Kind;
            let mut ports = ports.collect::<Vec<_>>();
            while let Some(port) = ports.pop() {
                if port.name == name {
                    return Some(port);
                }
                if let Some(Kind::Switch(switch)) =
                    port.attached.as_mut().and_then(|a| a.kind.as_mut())
                {
                    ports.extend(&mut switch.downstream_ports);
                }
            }
            None
        }
        let complexes = self.config.pcie.iter_mut();
        let complexes = complexes.flat_map(|pcie| &mut pcie.root_complexes);
        match find(complexes.flat_map(|complex| &mut complex.root_ports), name) {
            Some(port) => {
                port.attached = kind.map(|kind| vmservice::PcieAttachment { kind: Some(kind) });
            }
            // The worker knows only the ports of the configuration.
            None => tracing::error!(name, "a PCIe port is unknown"),
        }
    }
}

fn vpci_name(id: Guid) -> String {
    format!("vpci/{id}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ttrpc::migration::tests::supported_config;
    use test_with_tracing::test;

    fn vm() -> (CurrentVm, HostSettings) {
        use vmservice::pcie_attachment::Kind;
        let port = |name: &str, kind| vmservice::PciePort {
            name: name.into(),
            attached: Some(vmservice::PcieAttachment { kind }),
            ..Default::default()
        };
        let switch = Kind::Switch(vmservice::PcieSwitch {
            name: "switch".into(),
            downstream_ports: vec![vmservice::PciePort {
                name: "inner".into(),
                ..Default::default()
            }],
        });
        let config = vmservice::VmConfig {
            pcie: Some(vmservice::PcieTopologyConfig {
                root_complexes: vec![vmservice::PcieRootComplex {
                    name: "rc".into(),
                    root_ports: vec![port("outer", Some(switch))],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            serial_config: None,
            ..supported_config()
        };
        let settings = HostSettings::default();
        settings.update(&config);
        let vm = CurrentVm::new(config, Ok("test".into()), settings.clone());
        (vm, settings)
    }

    fn disk(lun: u32) -> vmservice::ScsiDisk {
        vmservice::ScsiDisk {
            lun,
            host_path: format!("disk{lun}"),
            ..Default::default()
        }
    }

    fn virtio(kind: vmservice::virtio_device::Kind) -> vmservice::PcieDeviceKind {
        let device = vmservice::VirtioDevice { kind: Some(kind) };
        vmservice::PcieDeviceKind {
            kind: Some(vmservice::pcie_device_kind::Kind::Virtio(device)),
        }
    }

    fn items(vm: &CurrentVm) -> Vec<String> {
        let error = vm.migration_settings().unwrap_err();
        assert_eq!(error.reason, Reason::UnsupportedVm);
        error.items.into_iter().map(|item| item.name).collect()
    }

    /// Only what the VM has now matters.
    #[test]
    fn history_does_not_matter() {
        let (vm, settings) = vm();
        let original = vm.migration_settings().unwrap();
        assert!(settings.names().is_empty());
        vm.begin("a", Change::AddScsiDisk(disk(3))).succeed();
        assert_eq!(settings.names(), ["scsi0/3"]);
        vm.migration_settings().unwrap();
        // A failure changes nothing.
        drop(vm.begin("a", Change::RemoveScsiDisk { lun: 3 }));
        drop(vm.begin("a", Change::AddScsiDisk(disk(4))));
        assert_eq!(settings.names(), ["scsi0/3"]);
        vm.begin("a", Change::RemoveScsiDisk { lun: 3 }).succeed();
        assert!(settings.names().is_empty());

        // The other node sees what is on a port.
        use vmservice::virtio_device::Kind;
        let nic = vmservice::VirtioNet {
            backend: Some(vmservice::NicBackend {
                kind: Some(vmservice::nic_backend::Kind::Dio(Default::default())),
            }),
            ..Default::default()
        };
        let port = || "inner".to_owned();
        let add = |kind| Change::AddPcieDevice {
            port: port(),
            device: virtio(kind),
        };
        vm.begin("a", add(Kind::Net(nic))).succeed();
        let changed = vm.migration_settings().unwrap();
        let mut differences = changed.hardware.iter().zip(&original.hardware);
        let (new, old) = differences.find(|(new, old)| new != old).unwrap();
        assert_eq!(old.0, "pcie/inner");
        assert!(new.1.starts_with("virtio-net"), "{new:?}");
        let remove = || Change::RemovePcieDevice { port: port() };
        vm.begin("a", remove()).succeed();
        assert_eq!(vm.migration_settings().unwrap(), original);

        // The source can open this disk again, as long as it exists.
        use vmservice::file_disk::Source;
        let file_disk = |source| {
            let file = vmservice::FileDisk {
                source: Some(source),
                ..Default::default()
            };
            Kind::Blk(vmservice::VirtioBlk {
                backend: Some(vmservice::DiskBackend {
                    kind: Some(vmservice::disk_backend::Kind::File(file)),
                }),
                ..Default::default()
            })
        };
        let path = Source::Path("disk".into());
        vm.begin("a", add(file_disk(path))).succeed();
        assert_eq!(settings.names(), ["pcie/inner"]);
        let changed = vm.migration_settings().unwrap();
        let new = changed
            .hardware
            .iter()
            .find(|(name, _)| name == "pcie/inner");
        assert!(new.unwrap().1.starts_with("virtio-blk"), "{new:?}");
        vm.begin("a", remove()).succeed();
        assert!(settings.names().is_empty());
        assert_eq!(vm.migration_settings().unwrap(), original);

        // These cannot move, but only as long as they exist.
        let opened_by_client = file_disk(Source::ResourceName("disk".into()));
        for kind in [opened_by_client, Kind::Rng(Default::default())] {
            vm.begin("a", add(kind)).succeed();
            assert_eq!(items(&vm), ["pcie/inner"]);
            vm.begin("a", remove()).succeed();
        }
        vm.begin("a", add(Kind::Rng(Default::default()))).succeed();
        let id = guid::guid!("00000001-0000-0000-0000-00000000000a");
        vm.begin("a", Change::AddVpciDevice { id }).succeed();
        assert_eq!(items(&vm), ["pcie/inner", &vpci_name(id)]);
        vm.begin("a", remove()).succeed();
        vm.begin("a", Change::RemoveVpciDevice { id }).succeed();
        assert_eq!(vm.migration_settings().unwrap(), original);

        let mut change = vm.begin("a", Change::AddScsiDisk(disk(5)));
        change.add_blockers(vec![Item::new("scsi0/5", "not possible")]);
        change.succeed();
        assert_eq!(items(&vm), ["scsi0/5"]);
        vm.begin("a", Change::RemoveScsiDisk { lun: 5 }).succeed();
        assert_eq!(vm.migration_settings().unwrap(), original);
    }

    #[test]
    fn migration_waits_for_each_change() {
        let (vm, _) = vm();
        let first = vm.begin("ModifyResource", Change::Nothing);
        let second = vm.begin("ResizeRAM", Change::Nothing);
        let error = vm.migration_settings().unwrap_err();
        assert_eq!(error.reason, Reason::ChangePending);
        let names = error.items.iter().map(|item| item.name.as_str());
        assert!(names.eq(["ModifyResource", "ResizeRAM"]));
        first.succeed();
        vm.migration_settings().unwrap_err();
        drop(second);
        vm.migration_settings().unwrap();
    }
}
