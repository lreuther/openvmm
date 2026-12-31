// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The VMs that can migrate.
//!
//! The migration transfers the RAM, and has to know who changes it. A VM can
//! migrate only if this module lists each of its components. An unknown component
//! is rejected, because its access to the guest memory is not known.
//!
//! This is independent of the support for save and restore. Some devices support
//! that, although others write the guest memory for them. Each state unit describes in its
//! contract whether it can be saved, and a VM needs both.
//!
//! To add a component, find out how it writes the guest memory, including each of
//! its backends, and test each of these paths. Also find out whether each access can wait
//! until the memory has arrived. A device declares this in its contract.

use migration_transport_defs::Role;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use vm_resource::ResourceName;
use vmcore::migration::MigrationContract;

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

/// Whether a component can use the guest memory before all of it has arrived. An access to
/// a missing page then waits.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum MissingPages {
    /// All accesses use `GuestMemory`, also for a lock, or the operating system waits for
    /// the page.
    CanWait,
    /// Contains the reason.
    #[expect(dead_code, reason = "a private build lets MSHV wait")]
    CannotWait(&'static str),
}

use MissingPages::*;

/// The devices that can migrate: the resource kind, the ID, and the access to the guest
/// memory. A device also needs a contract, see [`Inventory::units`].
const DEVICES: &[(&str, &str, MemoryAccess)] = &[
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
    ("pci_device_handle", "gdma", Logged),
    ("pci_device_handle", "nvme", Logged),
    ("pci_device_handle", "virtio", Logged),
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
];

/// The other components that can migrate: the resource kind, the ID, the access to the guest
/// memory, and whether this access can wait.
const BACKENDS: &[(&str, &str, MemoryAccess, MissingPages)] = &[
    (
        "cmos_rtc_time_source",
        "system_time_clock",
        NoAccess,
        CanWait,
    ),
    ("disk_handle", "block", LockedForIo, CanWait),
    ("disk_handle", "file", Logged, CanWait),
    ("disk_handle", "fixed_vhd1", Logged, CanWait),
    ("disk_handle", "movable", LockedForIo, CanWait),
    ("disk_handle", "physical_disk", Logged, CanWait),
    ("hypervisor", "kvm", LockedPermanently, CanWait),
    // TODO: hard-coded for a private build. This needs movable memory, and a driver that
    // waits for missing pages. The driver has no capability that reports this.
    ("hypervisor", "mshv", LockedPermanently, CanWait),
    ("hypervisor", "whp", LockedPermanently, CanWait),
    ("ioapic_routing", "platform", NoAccess, CanWait),
    ("keyboard_input_handle", "keyboard", NoAccess, CanWait),
    ("mouse_input_handle", "mouse", NoAccess, CanWait),
    ("net_endpoint_handle", "dio", Logged, CanWait),
    ("net_endpoint_handle", "dio-disconnected", NoAccess, CanWait),
    ("net_endpoint_handle", "movable", Logged, CanWait),
    ("net_endpoint_handle", "null", Logged, CanWait),
    ("net_endpoint_handle", "tap", Logged, CanWait),
    ("nvstore", "ephemeral", NoAccess, CanWait),
    ("nvstore", "vmgs", NoAccess, CanWait),
    ("pm_timer_assist", "platform", NoAccess, CanWait),
    ("power_request", "platform", NoAccess, CanWait),
    ("ref_time", "platform", NoAccess, CanWait),
    ("scsi_device", "emulated_disk", Logged, CanWait),
    ("scsi_device", "emulated_dvd", Logged, CanWait),
    ("serial_handle", "disconnected", NoAccess, CanWait),
    ("serial_handle", "file", NoAccess, CanWait),
    ("serial_handle", "movable", NoAccess, CanWait),
    ("serial_handle", "null", NoAccess, CanWait),
    ("serial_handle", "socket", NoAccess, CanWait),
    ("serial_handle", "windows_named_pipe", NoAccess, CanWait),
    ("uefi_logger", "platform", NoAccess, CanWait),
    ("uefi_watchdog_platform", "platform", NoAccess, CanWait),
    ("vmgs_client", "platform", NoAccess, CanWait),
    ("watchdog_platform", "platform", NoAccess, CanWait),
];

const GENERATION_1: &str = "a part of a VM of generation 1, whose video memory would be lost";
const OTHER_PROCESS: &str = "another process writes the guest memory";
const ASSIGNED: &str = "an assigned device writes the guest memory";
const NOT_RAM: &str = "the guest writes memory of the device, which is not transferred";
const NOT_OPENED_AGAIN: &str = "a migration cannot open a disk of this type again";
const CONNECTIONS: &str = "the connections of a user-mode network belong to this node";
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
    ("disk_handle", "blob", NOT_OPENED_AGAIN),
    ("disk_handle", "crypt", NOT_OPENED_AGAIN),
    ("disk_handle", "delay", NOT_OPENED_AGAIN),
    ("disk_handle", "layered", NOT_OPENED_AGAIN),
    ("disk_handle", "prwrap", NOT_OPENED_AGAIN),
    ("disk_handle", "vhdmp", NOT_OPENED_AGAIN),
    ("disk_handle", "vmdk_flat", NOT_OPENED_AGAIN),
    ("disk_layer_handle", "disk", NOT_OPENED_AGAIN),
    ("disk_layer_handle", "ram", NOT_OPENED_AGAIN),
    ("disk_layer_handle", "sqlite", NOT_OPENED_AGAIN),
    ("disk_layer_handle", "sqlite-autocache", NOT_OPENED_AGAIN),
    ("disk_layer_handle", "vhdx", NOT_OPENED_AGAIN),
    ("framebuffer", "platform", NOT_RAM),
    ("framebuffer", "shared", NOT_RAM),
    ("hypervisor", "hvf", "it cannot report changed memory"),
    ("i440bx_adjust_gpa_range", "platform", GENERATION_1),
    ("isa_dma_controller_handle", "genericIsaDma", GENERATION_1),
    ("net_endpoint_handle", "consomme", CONNECTIONS),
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

/// Returns the names of all components that can migrate.
fn allowed() -> impl Iterator<Item = (&'static str, &'static str)> {
    let devices = DEVICES.iter().map(|&(kind, id, _)| (kind, id));
    devices.chain(BACKENDS.iter().map(|&(kind, id, ..)| (kind, id)))
}

fn is_allowed(component: &ResourceName) -> bool {
    allowed().any(|entry| entry == (component.kind, &*component.id))
}

/// Returns whether somebody has decided if a component can migrate.
pub fn is_classified(component: &ResourceName) -> bool {
    let name = (component.kind, &*component.id);
    let rejected = REJECTED.iter().map(|&(kind, id, _)| (kind, id));
    is_allowed(component) || rejected.into_iter().any(|entry| entry == name)
}

/// What a VM consists of. This does not depend on how it was created.
#[derive(Debug, Default)]
pub struct Inventory {
    /// All devices and backends that were created from a resource.
    pub components: Vec<ResourceName>,
    /// The names and the contracts of all state units.
    pub units: Vec<(String, MigrationContract)>,
    /// The parts without a resource that cannot migrate.
    pub unsupported: Vec<MigrationErrorItem>,
    /// The users of the guest memory whose writes nobody sees.
    pub untracked: Vec<String>,
}

impl Inventory {
    /// Returns the parts that cannot use the guest memory before all of it has arrived.
    /// The parts that cannot migrate at all are not included.
    pub fn cannot_wait(&self) -> Vec<MigrationErrorItem> {
        let components = self.components.iter();
        let components = components.filter_map(|component| {
            let name = (component.kind, &*component.id);
            let entry = BACKENDS.iter().find(|entry| (entry.0, entry.1) == name)?;
            match entry.3 {
                CanWait => None,
                CannotWait(reason) => Some(MigrationErrorItem::new(component.to_string(), reason)),
            }
        });
        let units = self.units.iter().filter(|(_, contract)| {
            contract.blocks_migration().is_none() && !contract.accepts_missing_pages
        });
        let units = units.map(|(name, _)| {
            MigrationErrorItem::new(name, "cannot wait for missing content of the guest memory")
        });
        components.chain(units).collect()
    }

    /// Fails if a part of the VM is not on the list. The error names all of them.
    pub fn check(self, node: Role) -> Result<(), MigrationError> {
        let components = self.components.iter().filter_map(|component| {
            if is_allowed(component) {
                return None;
            }
            let name = (component.kind, &*component.id);
            let rejected = REJECTED.iter().find(|&&(kind, id, _)| (kind, id) == name);
            let reason = rejected.map_or("not known to the migration", |&(_, _, reason)| reason);
            Some(MigrationErrorItem::new(component.to_string(), reason))
        });
        let untracked = self.untracked.iter().map(|user| {
            MigrationErrorItem::new(user, "writes the guest memory, and nobody sees when")
        });
        let units = self.units.iter().filter_map(|(name, contract)| {
            let reason = contract.blocks_migration()?;
            Some(MigrationErrorItem::new(name, reason))
        });
        let items = components.chain(units).chain(untracked).collect::<Vec<_>>();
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
        let rejected = REJECTED.iter().map(|&(kind, id, _)| (kind, id));
        let mut names = allowed().chain(rejected).collect::<Vec<_>>();
        let count = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), count);
    }

    fn name(kind: &'static str, id: &'static str) -> ResourceName {
        ResourceName {
            kind,
            id: std::borrow::Cow::Borrowed(id),
        }
    }

    #[test]
    fn error_contains_all_parts_that_cannot_migrate() {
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
            units: vec![
                ("partition".into(), MigrationContract::saved()),
                ("chipset".into(), MigrationContract::stateless()),
                ("disk".into(), MigrationContract::not_supported("no state")),
                ("other".into(), MigrationContract::default()),
            ],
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
                MigrationErrorItem::new("disk", "no state"),
                MigrationErrorItem::new("other", "does not describe whether it can be saved"),
                MigrationErrorItem::new("driver", "writes the guest memory, and nobody sees when"),
            ]
        );
    }

    #[test]
    fn some_parts_need_all_memory() {
        let components = vec![
            name("hypervisor", "kvm"),
            name("hypervisor", "mshv"),
            name("virtio", "virtio-blk"),
            // This one cannot migrate at all.
            name("virtio", "virtio-pmem"),
        ];
        let cannot_wait = MigrationContract {
            accepts_missing_pages: false,
            ..MigrationContract::saved()
        };
        let units = vec![
            ("disk".into(), MigrationContract::saved()),
            ("network".into(), cannot_wait),
            ("other".into(), MigrationContract::default()),
        ];
        let inventory = Inventory {
            components,
            units,
            ..Default::default()
        };
        let expected = [MigrationErrorItem::new(
            "network",
            "cannot wait for missing content of the guest memory",
        )];
        assert_eq!(inventory.cannot_wait(), expected);
    }
}
