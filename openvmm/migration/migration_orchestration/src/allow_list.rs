// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The VMs that can migrate.
//!
//! The migration transfers the RAM, and has to know who changes it. A VM can
//! migrate only if this module lists each of its components. An unknown component
//! is rejected, because its access to the guest memory is not known.
//!
//! This is independent of the support for save and restore. Some devices support
//! that, although others write the guest memory for them.
//!
//! To add a component, find out how it writes the guest memory, including each of
//! its backends, and test each of these paths.

use migration_transport_defs::Role;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use vm_resource::ResourceName;

/// How a component writes the guest memory.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum MemoryAccess {
    /// Not at all.
    NoAccess,
    /// With the functions of `GuestMemory`, which has a write log.
    Logged,
    /// With locks that end together with an I/O.
    LockedForIo,
    /// With locks that exist as long as a channel or a device. The hypervisor
    /// interface has pages with such a lock, too.
    LockedPermanently,
}

use MemoryAccess::*;

/// The components that can migrate: the resource kind, the ID, and the access to
/// the guest memory.
const ALLOWED: &[(&str, &str, MemoryAccess)] = &[
    ("chipset_device_handle", "acpi_power_button", NoAccess),
    ("chipset_device_handle", "batteryX64", NoAccess),
    ("chipset_device_handle", "debugcon", NoAccess),
    ("chipset_device_handle", "generic-ioapic", NoAccess),
    ("chipset_device_handle", "hyperv_firmware_uefi", Logged),
    ("chipset_device_handle", "hyperv_guest_watchdog", NoAccess),
    ("chipset_device_handle", "hyperv_power_management", NoAccess),
    ("chipset_device_handle", "i8042", NoAccess),
    ("chipset_device_handle", "missing-dev", NoAccess),
    ("chipset_device_handle", "pic", NoAccess),
    ("chipset_device_handle", "pit", NoAccess),
    ("chipset_device_handle", "serial_16550", NoAccess),
    ("chipset_device_handle", "tpm", Logged),
    ("cmos_rtc_time_source", "system_time_clock", NoAccess),
    ("disk_handle", "blob", Logged),
    ("disk_handle", "block", LockedForIo),
    ("disk_handle", "crypt", Logged),
    ("disk_handle", "delay", Logged),
    ("disk_handle", "file", Logged),
    ("disk_handle", "fixed_vhd1", Logged),
    ("disk_handle", "layered", Logged),
    ("disk_handle", "physical_disk", Logged),
    ("disk_handle", "prwrap", Logged),
    ("disk_handle", "vhdmp", Logged),
    ("disk_handle", "vmdk_flat", LockedForIo),
    ("disk_layer_handle", "disk", Logged),
    ("disk_layer_handle", "ram", Logged),
    ("disk_layer_handle", "sqlite", Logged),
    ("disk_layer_handle", "sqlite-autocache", Logged),
    ("disk_layer_handle", "vhdx", Logged),
    ("hypervisor", "kvm", LockedPermanently),
    ("hypervisor", "mshv", LockedPermanently),
    ("hypervisor", "whp", LockedPermanently),
    ("ioapic_routing", "platform", NoAccess),
    ("keyboard_input_handle", "keyboard", NoAccess),
    ("mouse_input_handle", "mouse", NoAccess),
    ("net_endpoint_handle", "consomme", Logged),
    ("net_endpoint_handle", "dio", Logged),
    ("net_endpoint_handle", "null", Logged),
    ("net_endpoint_handle", "tap", Logged),
    ("nvstore", "ephemeral", NoAccess),
    ("nvstore", "vmgs", NoAccess),
    ("pci_device_handle", "gdma", Logged),
    ("pci_device_handle", "nvme", Logged),
    ("pci_device_handle", "virtio", Logged),
    ("pm_timer_assist", "platform", NoAccess),
    ("power_request", "platform", NoAccess),
    ("ref_time", "platform", NoAccess),
    ("scsi_device", "emulated_disk", Logged),
    ("scsi_device", "emulated_dvd", Logged),
    ("serial_handle", "disconnected", NoAccess),
    ("serial_handle", "file", NoAccess),
    ("serial_handle", "null", NoAccess),
    ("serial_handle", "socket", NoAccess),
    ("serial_handle", "windows_named_pipe", NoAccess),
    ("uefi_logger", "platform", NoAccess),
    ("uefi_watchdog_platform", "platform", NoAccess),
    ("virtio", "virtio-9p", Logged),
    ("virtio", "virtio-blk", Logged),
    ("virtio", "virtio-console", Logged),
    ("virtio", "virtio-net", Logged),
    ("virtio", "virtio-rng", Logged),
    ("virtio", "virtio-rtc", Logged),
    ("virtio", "virtio-vsock", LockedForIo),
    // The untracked access finds the option to map files into the guest.
    ("virtio", "virtiofs", Logged),
    ("vmbus_device_handle", "keyboard", LockedPermanently),
    ("vmbus_device_handle", "kvp_ic", LockedPermanently),
    ("vmbus_device_handle", "mouse", LockedPermanently),
    ("vmbus_device_handle", "netvsp", LockedPermanently),
    ("vmbus_device_handle", "scsi", LockedPermanently),
    ("vmbus_device_handle", "shutdown_ic", LockedPermanently),
    ("vmbus_device_handle", "timesync_ic", LockedPermanently),
    ("vmbus_device_handle", "vmbfs-imc", LockedPermanently),
    ("vmbus_device_handle", "vmbus_serial", LockedPermanently),
    ("vmgs_client", "platform", NoAccess),
    ("watchdog_platform", "platform", NoAccess),
];

const GENERATION_1: &str = "a part of a VM of generation 1, whose video memory would be lost";
const OTHER_PROCESS: &str = "another process writes the guest memory";
const ASSIGNED: &str = "an assigned device writes the guest memory";
const NOT_RAM: &str = "the guest writes memory of the device, which is not transferred";
const RAM_CHANGES: &str = "the RAM of the VM can change its size";
const VTL2: &str = "a part of a VM with VTL2, which has its own page table";
const NOT_TESTED: &str = "not tested";
const FOR_TESTS: &str = "only for tests";

/// The components that cannot migrate, and the reason.
const REJECTED: &[(&str, &str, &str)] = &[
    ("chipset_device_handle", "batteryAArch64", NOT_TESTED),
    (
        "chipset_device_handle",
        "chipset_device_worker_handle",
        "a device in another process, which can contain unknown components",
    ),
    (
        "chipset_device_handle",
        "i440bx-host-pci-bridge",
        GENERATION_1,
    ),
    ("chipset_device_handle", "piix4PciIsaBridge", GENERATION_1),
    ("chipset_device_handle", "piix4PciUsbUhciStub", GENERATION_1),
    (
        "chipset_device_handle",
        "piix4_power_management",
        GENERATION_1,
    ),
    ("chipset_device_handle", "serial_pl011", NOT_TESTED),
    ("framebuffer", "platform", NOT_RAM),
    ("framebuffer", "shared", NOT_RAM),
    ("hypervisor", "hvf", "it cannot report changed memory"),
    ("i440bx_adjust_gpa_range", "platform", GENERATION_1),
    ("isa_dma_controller_handle", "genericIsaDma", GENERATION_1),
    ("pci_device_handle", "cxl_test", FOR_TESTS),
    ("pci_device_handle", "nvme_fault", FOR_TESTS),
    ("pci_device_handle", "vfio", ASSIGNED),
    ("pci_device_handle", "vfio-cdev", ASSIGNED),
    ("ram_control", "platform", RAM_CHANGES),
    ("virtio", "vhost-user-blk", OTHER_PROCESS),
    ("virtio", "vhost-user-fs", OTHER_PROCESS),
    ("virtio", "vhost-user-generic", OTHER_PROCESS),
    ("virtio", "virtio-mem", RAM_CHANGES),
    ("virtio", "virtio-pmem", NOT_RAM),
    (
        "virtio",
        "virtio-vsock-vhost",
        "a driver writes the guest memory",
    ),
    ("vmbus_device_handle", "ged", VTL2),
    ("vmbus_device_handle", "gel", VTL2),
    ("vmbus_device_handle", "guest_crash_device", VTL2),
    ("vmbus_device_handle", "storvsp-ide", GENERATION_1),
    ("vmbus_device_handle", "video", NOT_RAM),
];

/// Returns whether somebody has decided if a component can migrate.
pub fn is_classified(component: &ResourceName) -> bool {
    let name = (component.kind, &*component.id);
    let allowed = ALLOWED.iter().map(|&(kind, id, _)| (kind, id));
    let rejected = REJECTED.iter().map(|&(kind, id, _)| (kind, id));
    allowed.chain(rejected).any(|entry| entry == name)
}

/// What a VM consists of. This does not depend on how it was created.
#[derive(Debug, Default)]
pub struct Inventory {
    /// All devices and backends that were created from a resource.
    pub components: Vec<ResourceName>,
    /// The parts without a resource that cannot migrate.
    pub unsupported: Vec<MigrationErrorItem>,
    /// The users of the guest memory whose writes nobody sees.
    pub untracked: Vec<String>,
}

impl Inventory {
    /// Fails if a part of the VM is not on the list. The error names all of them.
    pub fn check(self, node: Role) -> Result<(), MigrationError> {
        let components = self.components.iter().filter_map(|component| {
            let name = (component.kind, &*component.id);
            if ALLOWED.iter().any(|&(kind, id, _)| (kind, id) == name) {
                return None;
            }
            let rejected = REJECTED.iter().find(|&&(kind, id, _)| (kind, id) == name);
            let reason = rejected.map_or("not known to the migration", |&(_, _, reason)| reason);
            Some(MigrationErrorItem::new(component.to_string(), reason))
        });
        let untracked = self.untracked.iter().map(|user| {
            MigrationErrorItem::new(user, "writes the guest memory, and nobody sees when")
        });
        let items = components.chain(untracked).collect::<Vec<_>>();
        let mut error = MigrationError::new(
            MigrationErrorReason::UnsupportedVm,
            Some(node),
            "the VM cannot migrate",
        );
        error.items = self.unsupported;
        error.items.extend(items);
        match error.items.is_empty() {
            true => Ok(()),
            false => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn each_component_is_on_one_list() {
        let allowed = ALLOWED.iter().map(|&(kind, id, _)| (kind, id));
        let rejected = REJECTED.iter().map(|&(kind, id, _)| (kind, id));
        let mut names = allowed.chain(rejected).collect::<Vec<_>>();
        let count = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), count);
    }

    #[test]
    fn error_contains_all_parts_that_cannot_migrate() {
        let name = |kind, id| ResourceName {
            kind,
            id: std::borrow::Cow::Borrowed(id),
        };
        let allowed = vec![
            name("virtio", "virtio-blk"),
            name("disk_handle", "file"),
            name("hypervisor", "kvm"),
        ];
        let inventory = Inventory {
            components: allowed.clone(),
            ..Default::default()
        };
        inventory.check(Role::Source).unwrap();

        let mut components = allowed;
        components.push(name("virtio", "virtio-pmem"));
        // The same ID with another kind is another component.
        components.push(name("disk_handle", "virtio-blk"));
        let inventory = Inventory {
            components,
            unsupported: vec![MigrationErrorItem::new("RAM", "in a file")],
            untracked: vec!["driver".into()],
        };
        let error = inventory.check(Role::Destination).unwrap_err();
        assert_eq!(error.reason, MigrationErrorReason::UnsupportedVm);
        assert_eq!(error.node, Some(Role::Destination));
        assert_eq!(
            error.items,
            [
                MigrationErrorItem::new("RAM", "in a file"),
                MigrationErrorItem::new("virtio:virtio-pmem", NOT_RAM),
                MigrationErrorItem::new("disk_handle:virtio-blk", "not known to the migration"),
                MigrationErrorItem::new("driver", "writes the guest memory, and nobody sees when"),
            ]
        );
    }
}
