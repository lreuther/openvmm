// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Describes what the guest sees of its boot, its PCIe topology, and its network adapters.
//!
//! Both nodes of a migration compare this while the VM still runs. The state units and the
//! external resources describe the rest, but not where a device is and how the guest finds it.
//! The VM worker adds the addresses, which depend on more than these settings.
//!
//! The patterns name all fields, so that a new one does not compile until somebody decides about
//! it.

use super::host_resources::net_name;
use super::host_resources::pcie_name;
use openvmm_ttrpc_vmservice as vmservice;

/// Returns the names and the values of everything that must be equal on both nodes.
pub fn describe(config: &vmservice::VmConfig) -> Vec<(String, String)> {
    use vmservice::vm_config::BootConfig;
    let boot = match &config.boot_config {
        Some(BootConfig::DirectBoot(_)) => "Linux direct boot",
        Some(BootConfig::Uefi(uefi)) if uefi.secure_boot_enabled => "UEFI with Secure Boot",
        Some(BootConfig::Uefi(_)) => "UEFI",
        _ => "not supported",
    };
    let mut items = vec![("boot".into(), boot.into())];
    describe_smbios(&mut items, config.smbios_config.clone().unwrap_or_default());
    let adapters = config.devices_config.iter().flat_map(|c| &c.nic_config);
    // The guest finds them by their order, if they are not on VMBus. An adapter on VMBus can be
    // added later, and does not change the number of the others.
    let mut number = 0;
    items.extend(adapters.map(|nic| {
        let vmservice::NicConfig {
            nic_id,
            // The external resource contains it.
            mac_address: _,
            legacy_switch_id: _,
            nic_name: _,
            backend: _,
            frontend,
        } = nic;
        let frontend = match vmservice::NicFrontend::from_i32(*frontend) {
            Some(vmservice::NicFrontend::Vmbus) => "VMBus".into(),
            Some(vmservice::NicFrontend::Virtio) => {
                number += 1;
                format!("virtio, number {}", number - 1)
            }
            None => "unknown".into(),
        };
        (net_name(nic_id), frontend)
    }));
    let complexes = config.pcie.iter().flat_map(|pcie| &pcie.root_complexes);
    for (index, complex) in complexes.enumerate() {
        let vmservice::PcieRootComplex {
            name,
            segment,
            start_bus,
            end_bus,
            // The worker compares the result.
            low_mmio: _,
            high_mmio: _,
            low_mmio_base: _,
            high_mmio_base: _,
            preserve_bars,
            // Not supported.
            node: _,
            iommu: _,
            root_ports,
        } = complex;
        let value = format!(
            "number {index}, segment {segment}, buses {start_bus}-{end_bus}, \
             preserve BARs: {preserve_bars}"
        );
        items.push((format!("root complex {name}"), value));
        describe_ports(&mut items, name, root_ports);
    }
    items
}

/// The guest sees this again after its next reset.
fn describe_smbios(items: &mut Vec<(String, String)>, smbios: vmservice::SmbiosConfig) {
    let vmservice::SmbiosConfig { bios, system } = smbios;
    let vmservice::smbios_config::Bios {
        vendor,
        version,
        release_date,
        release,
    } = bios.unwrap_or_default();
    let release = release.map(|release| format!("{}.{}", release.major, release.minor));
    let vmservice::smbios_config::System {
        manufacturer,
        product_name,
        version: system_version,
        serial_number,
        sku_number,
        family,
        uuid,
    } = system.unwrap_or_default();
    let values = [
        ("BIOS vendor", vendor),
        ("BIOS version", version),
        ("BIOS release date", release_date),
        ("BIOS release", release),
        ("system manufacturer", manufacturer),
        ("system product name", product_name),
        ("system version", system_version),
        ("system serial number", serial_number),
        ("system SKU number", sku_number),
        ("system family", family),
        ("system UUID", uuid),
    ];
    let values = values
        .into_iter()
        .filter_map(|(name, value)| Some((name, value?)));
    items.extend(values.map(|(name, value)| (format!("SMBIOS {name}"), value)));
}

fn describe_ports(items: &mut Vec<(String, String)>, parent: &str, ports: &[vmservice::PciePort]) {
    use vmservice::pcie_attachment::Kind;
    for (index, port) in ports.iter().enumerate() {
        let vmservice::PciePort {
            name,
            hotplug,
            attached,
            devfn,
            acs_capabilities_supported,
            pasid,
            hotplug_mode,
        } = port;
        let device = match attached.as_ref().and_then(|a| a.kind.as_ref()) {
            None => "nothing".into(),
            Some(Kind::Device(device)) => describe_device(device),
            Some(Kind::Switch(switch)) => {
                describe_ports(items, &switch.name, &switch.downstream_ports);
                format!("switch {}", switch.name)
            }
        };
        let value = format!(
            "{device}, port {index} of {parent}, devfn {devfn:x?}, \
             ACS {acs_capabilities_supported:x?}, PASID: {pasid}, \
             hotplug: {hotplug}, mode {hotplug_mode}"
        );
        items.push((pcie_name(name), value));
    }
}

fn describe_device(device: &vmservice::PcieDeviceKind) -> String {
    use vmservice::pcie_device_kind::Kind;
    use vmservice::virtio_device::Kind as Virtio;
    match &device.kind {
        Some(Kind::Virtio(vmservice::VirtioDevice {
            kind: Some(Virtio::Blk(disk)),
        })) => {
            let vmservice::VirtioBlk {
                backend: _,
                read_only,
                serial,
            } = disk;
            format!("virtio-blk, read-only: {read_only}, serial number {serial:?}")
        }
        Some(Kind::Virtio(vmservice::VirtioDevice {
            kind: Some(Virtio::Net(nic)),
        })) => {
            let vmservice::VirtioNet {
                max_queues,
                backend: _,
                // The external resource contains it.
                mac_address: _,
                enable_rx_gso,
            } = nic;
            format!("virtio-net, queues {max_queues:?}, receive GSO: {enable_rx_gso}")
        }
        // The VM cannot migrate.
        _ => "not supported".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use test_with_tracing::test;
    use vmservice::pcie_device_kind::Kind as Pcie;
    use vmservice::virtio_device::Kind as Virtio;

    fn port(name: &str, kind: vmservice::pcie_attachment::Kind) -> vmservice::PciePort {
        vmservice::PciePort {
            name: name.into(),
            attached: Some(vmservice::PcieAttachment { kind: Some(kind) }),
            ..Default::default()
        }
    }

    fn device(kind: Virtio) -> vmservice::pcie_attachment::Kind {
        vmservice::pcie_attachment::Kind::Device(vmservice::PcieDeviceKind {
            kind: Some(Pcie::Virtio(vmservice::VirtioDevice { kind: Some(kind) })),
        })
    }

    fn file(path: &str) -> Option<vmservice::DiskBackend> {
        let file = vmservice::FileDisk {
            source: Some(vmservice::file_disk::Source::Path(path.into())),
            ..Default::default()
        };
        Some(vmservice::DiskBackend {
            kind: Some(vmservice::disk_backend::Kind::File(file)),
        })
    }

    fn vm() -> vmservice::VmConfig {
        let disk = device(Virtio::Blk(vmservice::VirtioBlk {
            backend: file("source"),
            ..Default::default()
        }));
        let switch = vmservice::pcie_attachment::Kind::Switch(vmservice::PcieSwitch {
            name: "switch".into(),
            downstream_ports: vec![port("inner", device(Virtio::Net(Default::default())))],
        });
        vmservice::VmConfig {
            boot_config: Some(vmservice::vm_config::BootConfig::Uefi(Default::default())),
            smbios_config: Some(vmservice::SmbiosConfig {
                system: Some(vmservice::smbios_config::System {
                    uuid: Some("00000001-0000-0000-0000-00000000000f".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            devices_config: Some(vmservice::DevicesConfig {
                nic_config: vec![vmservice::NicConfig {
                    nic_id: "00000001-0000-0000-0000-00000000000a".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            pcie: Some(vmservice::PcieTopologyConfig {
                root_complexes: vec![vmservice::PcieRootComplex {
                    name: "rc0".into(),
                    root_ports: vec![port("disk", disk), port("outer", switch)],
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn ports(vm: &mut vmservice::VmConfig) -> &mut Vec<vmservice::PciePort> {
        &mut vm.pcie.as_mut().unwrap().root_complexes[0].root_ports
    }

    fn virtio(port: &mut vmservice::PciePort) -> &mut Virtio {
        use vmservice::pcie_attachment::Kind;
        let port = match port.attached.as_mut().unwrap().kind.as_mut().unwrap() {
            Kind::Switch(switch) => return virtio(&mut switch.downstream_ports[0]),
            Kind::Device(device) => device,
        };
        match port.kind.as_mut().unwrap() {
            Pcie::Virtio(device) => device.kind.as_mut().unwrap(),
            _ => unreachable!(),
        }
    }

    /// Each of these would confuse the guest after a migration.
    #[test]
    fn each_difference_has_a_name() {
        type Change = fn(&mut vmservice::VmConfig);
        let changes: &[(&str, Change)] = &[
            ("boot", |vm| {
                let direct = vmservice::vm_config::BootConfig::DirectBoot(Default::default());
                vm.boot_config = Some(direct);
            }),
            ("net/00000001-0000-0000-0000-00000000000a", |vm| {
                let nic = &mut vm.devices_config.as_mut().unwrap().nic_config[0];
                nic.frontend = vmservice::NicFrontend::Virtio as i32;
            }),
            ("boot", |vm| match vm.boot_config.as_mut().unwrap() {
                vmservice::vm_config::BootConfig::Uefi(uefi) => uefi.secure_boot_enabled = true,
                _ => unreachable!(),
            }),
            ("SMBIOS system UUID", |vm| {
                let system = vm.smbios_config.as_mut().unwrap().system.as_mut().unwrap();
                system.uuid = Some("00000001-0000-0000-0000-000000000000".into());
            }),
            ("root complex rc0", |vm| {
                vm.pcie.as_mut().unwrap().root_complexes[0].segment = 1;
            }),
            ("pcie/disk", |vm| ports(vm)[0].devfn = Some(8)),
            ("pcie/disk", |vm| match virtio(&mut ports(vm)[0]) {
                Virtio::Blk(disk) => disk.serial = Some("other".into()),
                _ => unreachable!(),
            }),
            ("pcie/disk", |vm| ports(vm)[0].attached = None),
            ("pcie/inner", |vm| match virtio(&mut ports(vm)[1]) {
                Virtio::Net(nic) => nic.max_queues = Some(2),
                _ => unreachable!(),
            }),
        ];
        let expected = describe(&vm());
        for (name, change) in changes {
            let mut vm = vm();
            change(&mut vm);
            let actual = describe(&vm);
            let differences = expected.iter().filter(|item| !actual.contains(item));
            let names = differences.map(|(name, _)| name).collect::<Vec<_>>();
            assert_eq!(names, [name]);
        }

        // The guest would find another network behind each of its adapters.
        let mut one = vm();
        let adapters = &mut one.devices_config.as_mut().unwrap().nic_config;
        adapters[0].frontend = vmservice::NicFrontend::Virtio as i32;
        adapters.push(vmservice::NicConfig {
            nic_id: "00000001-0000-0000-0000-00000000000b".into(),
            ..adapters[0].clone()
        });
        let mut other = one.clone();
        let adapters = &mut other.devices_config.as_mut().unwrap().nic_config;
        adapters.reverse();
        assert_ne!(describe(&one), describe(&other));

        // An adapter on VMBus is at another place if it was added later.
        let with_vmbus = |index| {
            let mut vm = one.clone();
            let adapters = &mut vm.devices_config.as_mut().unwrap().nic_config;
            adapters.insert(index, Default::default());
            describe(&vm).into_iter().collect::<BTreeSet<_>>()
        };
        assert_eq!(with_vmbus(0), with_vmbus(2));

        // The backends are different on each node.
        let mut other = vm();
        match virtio(&mut ports(&mut other)[0]) {
            Virtio::Blk(disk) => disk.backend = file("destination"),
            _ => unreachable!(),
        }
        assert_eq!(describe(&other), expected);
    }
}
