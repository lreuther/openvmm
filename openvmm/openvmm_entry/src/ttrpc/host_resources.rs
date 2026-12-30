// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Opens the external resources of a VM again, for its worker.
//!
//! A live migration closes them on one node, and opens them on the other one. If it
//! fails, the first node opens them again.

use super::migration::CallError;
use super::migration::missing;
use super::migration::rejected;
use anyhow::Context;
use disk_backend_resources::DiskProperties;
use disk_backend_resources::MovableDiskHandle;
use disk_backend_resources::MovableDiskState;
use futures::executor::block_on;
use guid::Guid;
use mesh::rpc::FailableRpc;
use net_backend_resources::migration::MovableEndpointHandle;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use openvmm_defs::worker::HostResource;
use openvmm_defs::worker::HostResourceRequest;
use openvmm_defs::worker::Opened;
use openvmm_helpers::disk::OpenDiskOptions;
use openvmm_helpers::disk::create_disk_type;
use openvmm_helpers::disk::open_disk_type;
use openvmm_helpers::file_lock::FileLock;
use openvmm_ttrpc_vmservice as vmservice;
use parking_lot::Mutex;
use serial_core::resources::MovableSerialHandle;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use vm_resource::IntoResource;
use vm_resource::Resource;
use vm_resource::kind::DiskHandleKind;
use vm_resource::kind::NetEndpointHandleKind;
use vm_resource::kind::SerialBackendHandle;
use vmgs_resources::VmgsLocation;
use vmservice::nic_backend::Kind as Nic;

/// How to open the external resources of a VM, by their names. A name is equal on both
/// nodes.
#[derive(Debug, Default)]
pub struct HostResources {
    settings: HostSettings,
    /// The VMGS file, if it belongs to this node only. The migration sets its size.
    new_vmgs: Option<Arc<UnusedVmgs>>,
    openings: Openings,
}

/// How to open the external resources that the VM has now, by their names.
#[derive(Debug, Clone, Default)]
pub struct HostSettings(Arc<Mutex<BTreeMap<String, Settings>>>);

impl HostSettings {
    /// The VM has another configuration. Contains only resources that this process can open by
    /// their name. The VM cannot migrate with others.
    pub fn update(&self, config: &vmservice::VmConfig) {
        *self.0.lock() = settings(config);
    }

    fn get(&self, name: &str) -> Option<Settings> {
        self.0.lock().get(name).cloned()
    }

    #[cfg(test)]
    pub fn names(&self) -> Vec<String> {
        self.0.lock().keys().cloned().collect()
    }
}

/// How to open an external resource that exists.
#[derive(Debug, Clone)]
enum Settings {
    Disk {
        path: PathBuf,
        options: OpenDiskOptions,
    },
    /// The socket or the named pipe of a serial port.
    Serial { path: PathBuf, connect: bool },
    #[cfg(target_os = "linux")]
    Tap { name: String },
    #[cfg(windows)]
    SwitchPort(net_backend_resources::dio::SwitchPortId),
}

impl Settings {
    /// Can block for a long time, for example on a network file system.
    fn open(self) -> anyhow::Result<HostResource> {
        match self {
            Self::Disk { path, options } => {
                let disk = open_disk_type(&path, options);
                Ok(HostResource::Disk(block_on(disk)?))
            }
            Self::Serial { path, connect } => {
                Ok(HostResource::Serial(super::open_serial(&path, connect)?))
            }
            #[cfg(target_os = "linux")]
            Self::Tap { name } => {
                let fd = net_tap::tap::open_persistent_tap(&name)
                    .with_context(|| format!("cannot open the TAP device '{name}'"))?;
                let tap = net_backend_resources::tap::TapHandle { fd };
                Ok(HostResource::NetworkEndpoint(tap.into_resource()))
            }
            #[cfg(windows)]
            Self::SwitchPort(switch_port_id) => {
                let port = net_backend_resources::dio::WindowsDirectIoHandle { switch_port_id };
                Ok(HostResource::NetworkEndpoint(port.into_resource()))
            }
        }
    }
}

/// The VMGS file of a migration destination that does not share it with the source. It is
/// deleted when this is dropped, because the VM has not arrived.
pub struct NewVmgs(Arc<UnusedVmgs>);

/// The path of the file, as long as the VM has not used it. A request of the VM worker can be late,
/// so it needs the lock to change the file.
type UnusedVmgs = Mutex<Option<PathBuf>>;

impl NewVmgs {
    /// Creates an empty file. `options` must be suitable for the real one, too.
    fn create(path: PathBuf, options: OpenDiskOptions) -> anyhow::Result<Self> {
        // The file can contain the variables of another VM. If the nodes share it, it is the
        // one of the source.
        std::fs::File::create_new(&path)?;
        let new = Self(Arc::new(Mutex::new(Some(path))));
        // Not each type of image can be created. The client learns this now.
        create_vmgs(&new.0, 0, options, |file| file.map(drop))?;
        Ok(new)
    }

    /// The VM has arrived, and needs the file from now on.
    pub fn keep(self) {
        self.0.lock().take();
    }
}

impl Drop for NewVmgs {
    fn drop(&mut self) {
        let mut path = self.0.lock();
        if let Some(path) = path.take()
            && let Err(error) = std::fs::remove_file(&path)
        {
            tracing::warn!(
                error = &error as &dyn std::error::Error,
                path = %path.display(),
                "cannot delete the VMGS file of a VM that has not arrived"
            );
        }
    }
}

/// Gives the file of [`NewVmgs`] a size, and passes it to `receive`. It contains only zeros then.
///
/// The receiver can be gone. Windows cannot delete the file before the last handle is closed, so
/// the lock ends only afterwards.
fn create_vmgs<T>(
    file: &UnusedVmgs,
    size: u64,
    options: OpenDiskOptions,
    receive: impl FnOnce(anyhow::Result<Resource<DiskHandleKind>>) -> T,
) -> T {
    let path = file.lock();
    let path = path.as_ref().context("the VM does not need the file");
    receive(path.and_then(|path| create_disk_type(path, size, options)))
}

/// The name of the VMGS file.
pub const VMGS_NAME: &str = "vmgs";

/// The name of a disk of the SCSI controller. There is only one controller.
pub fn scsi_name(lun: u32) -> String {
    format!("scsi0/{lun}")
}

/// The name of the backend of a network adapter without a PCIe port.
pub fn net_name(nic_id: &str) -> String {
    // A client can write the same GUID in several ways.
    match nic_id.parse::<Guid>() {
        Ok(id) => format!("net/{id}"),
        // The VM cannot be created.
        Err(_) => format!("net/{nic_id}"),
    }
}

/// The name of the backend of a serial port.
pub fn serial_name(port: u32) -> String {
    format!("serial/{port}")
}

/// The name of the resource of a PCIe device.
pub fn pcie_name(port: &str) -> String {
    format!("pcie/{port}")
}

fn file_lock(exclusive_lock: bool) -> FileLock {
    match exclusive_lock {
        true => FileLock::Required,
        false => FileLock::None,
    }
}

/// Creates the external resources of a new VM, so that a migration can close them.
#[derive(Default)]
pub struct NewResources {
    /// Only on a destination: what the guest sees of the disks that the source still uses.
    closed_disks: Option<BTreeMap<String, DiskProperties>>,
    /// The resources that the VM can use, but that a migration cannot open again.
    blockers: Vec<MigrationErrorItem>,
}

impl NewResources {
    /// The VM uses its resources only after the migration.
    pub fn destination(
        destination: vmservice::MigrationDestinationConfig,
        config: &vmservice::VmConfig,
    ) -> Result<Self, CallError> {
        let vmservice::MigrationDestinationConfig { disks } = destination;
        let created = HostResources::created_files(config);
        if !created.is_empty() {
            let mut error = rejected(
                Reason::UnsupportedVm,
                "the source still uses the files of the VM",
            );
            error.items = (created.into_iter())
                .map(|name| MigrationErrorItem::new(name, "not supported: create_size_bytes"))
                .collect();
            return Err(error.into());
        }
        let mut closed_disks = BTreeMap::new();
        for disk in disks {
            let (name, properties) = parse_disk_properties(disk)?;
            if closed_disks.insert(name.clone(), properties).is_some() {
                return Err(invalid_disk(&name, "more than one entry"));
            }
        }
        Ok(Self {
            closed_disks: Some(closed_disks),
            blockers: Vec::new(),
        })
    }

    /// Creates a disk. `open` runs only if this node uses the disk already. `fallback_id` is
    /// the ID that the guest sees if the disk has none.
    pub async fn disk(
        &mut self,
        name: String,
        fallback_id: Option<[u8; 16]>,
        open: impl Future<Output = anyhow::Result<Resource<DiskHandleKind>>>,
    ) -> anyhow::Result<Resource<DiskHandleKind>> {
        let state = match &mut self.closed_disks {
            None => MovableDiskState::Open {
                disk: open.await?,
                fallback_id,
            },
            Some(disks) => MovableDiskState::Closed(
                (disks.remove(&name))
                    .ok_or_else(|| missing(&format!("migration_destination.disks[{name}]")))?,
            ),
        };
        Ok(MovableDiskHandle { name, state }.into_resource())
    }

    /// Creates the backend of a serial port. `open` runs only if this node uses the port already.
    pub fn serial(
        &mut self,
        name: String,
        open: impl FnOnce() -> anyhow::Result<Resource<SerialBackendHandle>>,
    ) -> anyhow::Result<Resource<SerialBackendHandle>> {
        let backend = match self.closed_disks {
            None => Some(open()?),
            Some(_) => None,
        };
        Ok(MovableSerialHandle { name, backend }.into_resource())
    }

    /// Creates the backend of a network adapter. A destination closes it again, after it has
    /// read the properties. This has no effect on the source, which uses another port.
    pub fn endpoint(
        &mut self,
        name: String,
        backend: Resource<NetEndpointHandleKind>,
    ) -> Resource<NetEndpointHandleKind> {
        let used_by_migration_source = self.closed_disks.is_some();
        MovableEndpointHandle {
            name,
            backend,
            used_by_migration_source,
        }
        .into_resource()
    }

    /// Creates the backend of a network adapter that uses the port of a switch.
    #[cfg(windows)]
    pub fn switch_port(
        &mut self,
        name: String,
        port: net_backend_resources::dio::WindowsDirectIoHandle,
    ) -> Resource<NetEndpointHandleKind> {
        let backend = match self.closed_disks {
            None => port.into_resource(),
            // All ports have the same properties. If the source is on this host, it still uses
            // the MAC address of the adapter, and the switch does not accept an address twice.
            Some(_) => net_backend_resources::dio::DisconnectedDirectIoHandle.into_resource(),
        };
        self.endpoint(name, backend)
    }

    /// Creates the backend of a network adapter that uses a TAP device.
    #[cfg(target_os = "linux")]
    pub fn tap(
        &mut self,
        name: String,
        tap: net_backend_resources::tap::TapHandle,
    ) -> anyhow::Result<Resource<NetEndpointHandleKind>> {
        // This cannot change, because nobody else can use the device now.
        if net_tap::tap::is_persistent(&tap.fd)? {
            return Ok(self.endpoint(name, tap.into_resource()));
        }
        let text = "not supported: a TAP device that disappears when it is closed. It must be \
                    persistent";
        let item = MigrationErrorItem::new(name, text);
        if self.closed_disks.is_some() {
            let error = rejected(Reason::UnsupportedVm, "the VM cannot migrate");
            return Err(CallError::from(error.with(item)).into());
        }
        self.blockers.push(item);
        Ok(tap.into_resource())
    }

    /// Returns why the new VM cannot migrate. Fails if the client described a disk that the VM
    /// does not have.
    pub fn complete(self) -> Result<Vec<MigrationErrorItem>, CallError> {
        let mut disks = self.closed_disks.unwrap_or_default().into_keys();
        match disks.next() {
            Some(name) => Err(invalid_disk(&name, "the VM has no such disk")),
            None => Ok(self.blockers),
        }
    }
}

fn invalid_disk(name: &str, text: &str) -> CallError {
    let field = format!("migration_destination.disks[{name}]");
    rejected(
        Reason::InvalidValue,
        "the properties of a disk are not valid",
    )
    .with(MigrationErrorItem::new(field, text))
    .into()
}

fn parse_disk_properties(
    disk: vmservice::DiskProperties,
) -> Result<(String, DiskProperties), CallError> {
    let vmservice::DiskProperties {
        disk_name,
        sector_count,
        sector_size,
        physical_sector_size,
        disk_id,
        read_only,
        force_unit_access,
        supports_unmap,
        optimal_unmap_sectors,
    } = disk;
    let disk_id = disk_id.map(<[u8; 16]>::try_from).transpose();
    let properties = DiskProperties {
        sector_count,
        sector_size,
        physical_sector_size,
        disk_id: disk_id.map_err(|_| invalid_disk(&disk_name, "disk_id needs 16 bytes"))?,
        read_only,
        force_unit_access,
        supports_unmap,
        optimal_unmap_sectors,
    };
    Ok((disk_name, properties))
}

/// The other direction of [`parse_disk_properties`].
pub fn disk_properties((disk_name, disk): (String, DiskProperties)) -> vmservice::DiskProperties {
    let DiskProperties {
        sector_count,
        sector_size,
        physical_sector_size,
        disk_id,
        read_only,
        force_unit_access,
        supports_unmap,
        optimal_unmap_sectors,
    } = disk;
    vmservice::DiskProperties {
        disk_name,
        sector_count,
        sector_size,
        physical_sector_size,
        disk_id: disk_id.map(Vec::from),
        read_only,
        force_unit_access,
        supports_unmap,
        optimal_unmap_sectors,
    }
}

/// The resources that this process opens for the VM worker, until the worker has them, or until
/// they are closed again. This can take longer than the worker exists.
#[derive(Debug, Clone, Default)]
pub struct Openings(Arc<Mutex<Vec<Opening>>>);

#[derive(Debug)]
struct Opening {
    id: u64,
    name: String,
    /// The operation has ended, and the worker gets the resource.
    is_open: bool,
}

/// Belongs to one opening. Dropping this ends the opening.
struct OpeningGuard {
    id: u64,
    all: Openings,
}

impl Openings {
    /// Returns `None` if the last operation for this resource has not ended.
    fn start(&self, name: &str) -> Option<OpeningGuard> {
        let mut openings = self.0.lock();
        if openings.iter().any(|o| o.name == name && !o.is_open) {
            return None;
        }
        let id = openings.last().map_or(0, |last| last.id + 1);
        openings.push(Opening {
            id,
            name: name.into(),
            is_open: false,
        });
        Some(OpeningGuard {
            id,
            all: self.clone(),
        })
    }

    /// Returns the names of the resources that this process can still open or hold.
    pub fn names(&self) -> BTreeSet<String> {
        self.0.lock().iter().map(|o| o.name.clone()).collect()
    }

    /// Adds an opening for a test, which ends it.
    #[cfg(test)]
    pub fn start_for_test(&self, name: &str) -> impl Drop + use<> {
        self.start(name).unwrap()
    }
}

impl OpeningGuard {
    fn is_open(&self) {
        let mut openings = self.all.0.lock();
        let mut own = openings.iter_mut().filter(|o| o.id == self.id);
        own.next().expect("the guard exists").is_open = true;
    }
}

impl Drop for OpeningGuard {
    fn drop(&mut self) {
        self.all.0.lock().retain(|o| o.id != self.id);
    }
}

fn settings(config: &vmservice::VmConfig) -> BTreeMap<String, Settings> {
    let mut all = BTreeMap::new();
    for disk in (config.devices_config.iter()).flat_map(|config| &config.scsi_disks) {
        let settings = Settings::Disk {
            path: disk.host_path.clone().into(),
            options: OpenDiskOptions {
                read_only: disk.read_only,
                direct: false,
                lock: file_lock(disk.exclusive_lock),
            },
        };
        all.insert(scsi_name(disk.lun), settings);
    }
    if let Some((path, file)) = vmgs_file(config) {
        let settings = Settings::Disk {
            path: path.into(),
            options: OpenDiskOptions {
                read_only: false,
                direct: file.direct,
                lock: FileLock::IfSupported,
            },
        };
        all.insert(VMGS_NAME.into(), settings);
    }
    for (port, device) in pcie_devices(config) {
        let settings = device_settings(device);
        all.extend(settings.map(|s| (pcie_name(port), s)));
    }
    for port in config.serial_config.iter().flat_map(|config| &config.ports) {
        let settings = Settings::Serial {
            path: port.socket_path.clone().into(),
            connect: port.connect,
        };
        all.insert(serial_name(port.port), settings);
    }
    for (name, backend) in network_adapters(config) {
        let settings = backend.as_ref().and_then(endpoint_settings);
        all.extend(settings.map(|settings| (name, settings)));
    }
    all
}

impl HostResources {
    pub fn new(config: &vmservice::VmConfig) -> Self {
        let this = Self::default();
        this.settings.update(config);
        this
    }

    /// Returns the settings, which can change while the VM exists.
    pub fn settings(&self) -> &HostSettings {
        &self.settings
    }

    /// Creates the VMGS file of a migration destination, which gets its content later. Returns
    /// `None` if the VM has no such file.
    pub fn new_vmgs(&mut self) -> Result<Option<NewVmgs>, CallError> {
        let Some(Settings::Disk { path, options }) = self.settings.get(VMGS_NAME) else {
            return Ok(None);
        };
        let new = NewVmgs::create(path, options).map_err(|error| {
            let message = "the VMGS file of the destination cannot be created";
            let item = MigrationErrorItem::from_error("vmgs.backend", error.as_ref());
            rejected(Reason::InvalidValue, message).with(item)
        })?;
        self.new_vmgs = Some(new.0.clone());
        Ok(Some(new))
    }

    /// Returns what this process opens for the worker.
    pub fn openings(&self) -> &Openings {
        &self.openings
    }

    /// Returns the names of the resources whose files are created or emptied together with
    /// the VM.
    fn created_files(config: &vmservice::VmConfig) -> Vec<String> {
        let disks = pcie_devices(config).into_iter();
        let disks =
            disks.filter_map(|(port, device)| Some((pcie_name(port), file_disk(device)?.1)));
        let vmgs = vmgs_file(config).map(|(_, file)| (VMGS_NAME.into(), file));
        disks
            .chain(vmgs)
            .filter(|(_, file)| file.create_size_bytes.is_some())
            .map(|(name, _)| name)
            .collect()
    }

    /// Serves the requests of the VM worker until it ends.
    ///
    /// Each request has its own thread, because it can block. The worker waits for the
    /// answer, and this process can wait for the worker at the same time.
    pub async fn serve(self, mut requests: mesh::Receiver<HostResourceRequest>) {
        let all = &self.openings;
        while let Ok(request) = requests.recv().await {
            match request {
                HostResourceRequest::OpenResource(rpc) => {
                    let (name, rpc) = rpc.split();
                    match self.settings.get(&name) {
                        Some(settings) => {
                            start(all, &name, rpc, |complete| complete(settings.open()))
                        }
                        None => rpc.fail(anyhow::anyhow!("the VM has no resource {name}")),
                    }
                }
                HostResourceRequest::CreateVmgs(rpc) => {
                    let (size, rpc) = rpc.split();
                    match (self.settings.get(VMGS_NAME), self.new_vmgs.clone()) {
                        (Some(Settings::Disk { options, .. }), Some(file)) => {
                            start(all, VMGS_NAME, rpc, move |complete| {
                                create_vmgs(&file, size, options, complete)
                            });
                        }
                        _ => rpc.fail(anyhow::anyhow!("the VM has no new VMGS file")),
                    }
                }
            }
        }
    }
}

/// Sends the result of an operation to the VM worker. The receiver completes when this process is
/// not responsible for the resource any more.
type Complete<T> = Box<dyn FnOnce(anyhow::Result<T>) -> Option<mesh::OneshotReceiver<()>>>;

/// Runs an operation for the VM worker in a new thread.
fn start<T: 'static + Send>(
    all: &Openings,
    name: &str,
    rpc: FailableRpc<(), Opened<T>>,
    run: impl 'static + FnOnce(Complete<T>) -> Option<mesh::OneshotReceiver<()>> + Send,
) {
    // The worker does not always wait for the end, but a blocked thread cannot be ended.
    let Some(opening) = all.start(name) else {
        rpc.fail(anyhow::anyhow!(
            "the last request to open {name} is not complete"
        ));
        return;
    };
    let thread = std::thread::Builder::new().name("open-resource".into());
    let result = thread.spawn(move || {
        let opening = Arc::new(opening);
        let adopted = run(Box::new({
            let opening = opening.clone();
            move |result| {
                let (result, adopted) = match result.map(Opened::new) {
                    Ok((opened, adopted)) => (Ok(opened), Some(adopted)),
                    Err(error) => (Err(error), None),
                };
                // The worker can repeat its request as soon as it has the answer.
                opening.is_open();
                rpc.handle_failable_sync(|()| result);
                adopted
            }
        }));
        if let Some(adopted) = adopted {
            // An error means that nobody received the resource, so it is closed.
            let _ = block_on(adopted);
        }
        drop(opening);
    });
    if let Err(error) = result.context("cannot create a thread") {
        tracing::error!(
            error = error.as_ref() as &dyn std::error::Error,
            name,
            "cannot open an external resource"
        );
    }
}

/// Returns all PCIe devices together with the names of their ports.
pub fn pcie_devices(config: &vmservice::VmConfig) -> Vec<(&str, &vmservice::PcieDeviceKind)> {
    use vmservice::pcie_attachment::Kind;
    let complexes = config.pcie.iter().flat_map(|pcie| &pcie.root_complexes);
    let mut ports = complexes
        .flat_map(|complex| &complex.root_ports)
        .collect::<Vec<_>>();
    let mut devices = Vec::new();
    while let Some(port) = ports.pop() {
        match port.attached.as_ref().and_then(|a| a.kind.as_ref()) {
            Some(Kind::Device(device)) => devices.push((port.name.as_str(), device)),
            Some(Kind::Switch(switch)) => ports.extend(&switch.downstream_ports),
            None => {}
        }
    }
    devices
}

/// Returns the names of all network adapters, together with their backends.
pub fn network_adapters(config: &vmservice::VmConfig) -> Vec<(String, Option<Nic>)> {
    use vmservice::pcie_device_kind::Kind as Pcie;
    use vmservice::virtio_device::Kind as Virtio;
    let adapters = config.devices_config.iter().flat_map(|c| &c.nic_config);
    let adapters = adapters.map(|nic| (net_name(&nic.nic_id), nic_backend(nic)));
    let devices = pcie_devices(config).into_iter();
    let on_ports = devices.filter_map(|(port, device)| match &device.kind {
        Some(Pcie::Virtio(vmservice::VirtioDevice {
            kind: Some(Virtio::Net(nic)),
        })) => Some((pcie_name(port), nic.backend.clone().and_then(|b| b.kind))),
        _ => None,
    });
    adapters.chain(on_ports).collect()
}

/// Returns the backend of an adapter in the form that is common to all types of adapters.
pub fn nic_backend(nic: &vmservice::NicConfig) -> Option<Nic> {
    use vmservice::nic_config::Backend;
    Some(match nic.backend.clone()? {
        Backend::LegacyPortId(port_id) => Nic::Dio(vmservice::DioBackend {
            switch_id: nic.legacy_switch_id.clone(),
            port_id,
        }),
        Backend::Dio(port) => Nic::Dio(port),
        Backend::Tap(tap) => Nic::Tap(tap),
        Backend::Consomme(consomme) => Nic::Consomme(consomme),
    })
}

/// Returns how to open the backend of a network adapter, unless only the client can open it.
fn endpoint_settings(backend: &Nic) -> Option<Settings> {
    match backend {
        #[cfg(target_os = "linux")]
        Nic::Tap(vmservice::TapBackend {
            source: Some(vmservice::tap_backend::Source::Name(name)),
        }) => Some(Settings::Tap { name: name.clone() }),
        #[cfg(windows)]
        Nic::Dio(port) => Some(Settings::SwitchPort(switch_port(port).ok()?)),
        _ => None,
    }
}

#[cfg(windows)]
pub fn switch_port(
    port: &vmservice::DioBackend,
) -> anyhow::Result<net_backend_resources::dio::SwitchPortId> {
    let vmservice::DioBackend { switch_id, port_id } = port;
    Ok(net_backend_resources::dio::SwitchPortId {
        switch: switch_id.parse().context("invalid switch ID")?,
        port: port_id.parse().context("invalid port ID")?,
    })
}

/// Returns the path and the settings of the VMGS file, unless only the client can open it, or it
/// is in memory.
pub fn vmgs_file(config: &vmservice::VmConfig) -> Option<(&str, &vmservice::FileDisk)> {
    let backend = config.vmgs.as_ref()?.backend.as_ref()?;
    let vmservice::disk_backend::Kind::File(file) = backend.kind.as_ref()? else {
        return None;
    };
    match file.source.as_ref()? {
        vmservice::file_disk::Source::Path(path) => Some((path, file)),
        vmservice::file_disk::Source::ResourceName(_) => None,
    }
}

/// Returns whether a migration has to copy the VMGS file.
pub fn vmgs_location(config: &vmservice::VmConfig) -> Result<VmgsLocation, CallError> {
    use vmservice::vmgs_config::Storage;
    let storage = config.vmgs.as_ref().map_or(0, |vmgs| vmgs.storage);
    match Storage::from_i32(storage) {
        Some(Storage::Unspecified | Storage::Shared) => Ok(VmgsLocation::Shared),
        Some(Storage::Local) => Ok(VmgsLocation::Local),
        None => {
            let error = rejected(Reason::InvalidValue, "the VMGS configuration is not valid");
            let item = MigrationErrorItem::new("vmgs.storage", "an unknown value");
            Err(error.with(item).into())
        }
    }
}

/// Returns the file of a `virtio-blk` device.
pub fn file_disk(
    device: &vmservice::PcieDeviceKind,
) -> Option<(&vmservice::VirtioBlk, &vmservice::FileDisk)> {
    use vmservice::disk_backend::Kind as Backend;
    use vmservice::pcie_device_kind::Kind as Pcie;
    use vmservice::virtio_device::Kind as Virtio;
    let Some(Pcie::Virtio(vmservice::VirtioDevice {
        kind: Some(Virtio::Blk(disk)),
    })) = &device.kind
    else {
        return None;
    };
    match disk.backend.as_ref()?.kind.as_ref()? {
        Backend::File(file) => Some((disk, file)),
        _ => None,
    }
}

fn device_settings(device: &vmservice::PcieDeviceKind) -> Option<Settings> {
    let (disk, file) = file_disk(device)?;
    // `create_size_bytes` is not a part of the settings. The VM would lose the content of its
    // own disk otherwise.
    let vmservice::FileDisk {
        source: Some(vmservice::file_disk::Source::Path(path)),
        direct,
        create_size_bytes: _,
        exclusive_lock,
    } = file
    else {
        return None;
    };
    Some(Settings::Disk {
        path: path.into(),
        options: OpenDiskOptions {
            read_only: disk.read_only,
            direct: *direct,
            lock: file_lock(*exclusive_lock),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh::rpc::RpcSend;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::task::Spawn;
    use std::path::Path;
    use test_with_tracing::test;

    fn virtio_disk(port: &str, source: vmservice::file_disk::Source) -> vmservice::PciePort {
        let backend = vmservice::disk_backend::Kind::File(vmservice::FileDisk {
            source: Some(source),
            direct: false,
            create_size_bytes: Some(0x1000),
            exclusive_lock: false,
        });
        let device = vmservice::virtio_device::Kind::Blk(vmservice::VirtioBlk {
            backend: Some(vmservice::DiskBackend {
                kind: Some(backend),
            }),
            read_only: false,
            serial: None,
        });
        let device = vmservice::pcie_device_kind::Kind::Virtio(vmservice::VirtioDevice {
            kind: Some(device),
        });
        attach(
            port,
            vmservice::pcie_attachment::Kind::Device(vmservice::PcieDeviceKind {
                kind: Some(device),
            }),
        )
    }

    fn attach(port: &str, kind: vmservice::pcie_attachment::Kind) -> vmservice::PciePort {
        vmservice::PciePort {
            name: port.into(),
            attached: Some(vmservice::PcieAttachment { kind: Some(kind) }),
            ..Default::default()
        }
    }

    fn vm(scsi: &Path, ports: Vec<vmservice::PciePort>) -> vmservice::VmConfig {
        vmservice::VmConfig {
            devices_config: Some(vmservice::DevicesConfig {
                scsi_disks: vec![vmservice::ScsiDisk {
                    lun: 3,
                    host_path: scsi.to_str().unwrap().into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            pcie: Some(vmservice::PcieTopologyConfig {
                root_complexes: vec![vmservice::PcieRootComplex {
                    root_ports: ports,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn serve(
        driver: &DefaultDriver,
        vm: &vmservice::VmConfig,
    ) -> mesh::Sender<HostResourceRequest> {
        let (send, recv) = mesh::channel();
        driver
            .spawn("test", HostResources::new(vm).serve(recv))
            .detach();
        send
    }

    async fn open(
        requests: &mesh::Sender<HostResourceRequest>,
        name: &str,
    ) -> anyhow::Result<HostResource> {
        let result = requests.call_failable(HostResourceRequest::OpenResource, name.into());
        Ok(result.await?.adopt())
    }

    #[async_test]
    async fn opens_only_what_exists(driver: DefaultDriver) {
        use vmservice::file_disk::Source;
        let folder = tempfile::tempdir().unwrap();
        let [scsi, virtio, missing] = ["scsi", "virtio", "missing"].map(|f| folder.path().join(f));
        for file in [&scsi, &virtio] {
            std::fs::write(file, [7; 512]).unwrap();
        }
        let path = |path: &Path| Source::Path(path.to_str().unwrap().into());
        let switch = vmservice::PcieSwitch {
            name: "switch".into(),
            downstream_ports: vec![virtio_disk("inner", path(&virtio))],
        };
        let vm = vm(
            &scsi,
            vec![
                virtio_disk("missing", path(&missing)),
                virtio_disk("registered", Source::ResourceName("disk".into())),
                attach("outer", vmservice::pcie_attachment::Kind::Switch(switch)),
            ],
        );
        let requests = serve(&driver, &vm);
        // Several times, because an attempt can fail.
        for _ in 0..2 {
            for name in ["scsi0/3", "pcie/inner"] {
                open(&requests, name).await.unwrap();
            }
            // The client opened the disk of `registered`, so nobody can open it again.
            for name in ["pcie/missing", "pcie/registered", "scsi0/0"] {
                assert!(open(&requests, name).await.is_err(), "{name}");
            }
        }
        // The VM was created with this size. This must not happen again.
        for file in [&scsi, &virtio] {
            assert_eq!(std::fs::read(file).unwrap(), [7; 512]);
        }
        assert!(!missing.exists());
    }

    fn vm_with_vmgs(path: &Path) -> vmservice::VmConfig {
        let path = vmservice::file_disk::Source::Path(path.to_str().unwrap().into());
        let file = vmservice::disk_backend::Kind::File(vmservice::FileDisk {
            source: Some(path),
            ..Default::default()
        });
        vmservice::VmConfig {
            vmgs: Some(vmservice::VmgsConfig {
                backend: Some(vmservice::DiskBackend { kind: Some(file) }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[async_test]
    async fn vmgs_file_exists_as_long_as_the_vm_needs_it(driver: DefaultDriver) {
        const SIZE: u64 = 64 * 1024;
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("guest.vmgs");
        let vm = vm_with_vmgs(&path);
        for arrives in [false, true] {
            let mut resources = HostResources::new(&vm);
            let new = resources.new_vmgs().unwrap().unwrap();
            // Another VM cannot get the same file.
            assert!(HostResources::new(&vm).new_vmgs().is_err());
            assert!(path.exists());

            let (requests, recv) = mesh::channel();
            driver.spawn("test", resources.serve(recv)).detach();
            let created = requests.call_failable(HostResourceRequest::CreateVmgs, SIZE);
            drop(created.await.unwrap().adopt());
            assert_eq!(path.metadata().unwrap().len(), SIZE + 512);
            std::fs::write(&path, [7; 1024]).unwrap();
            open(&requests, VMGS_NAME).await.unwrap();
            match arrives {
                true => new.keep(),
                false => drop(new),
            }
            // The worker sent this before it ended.
            let late = requests.call_failable(HostResourceRequest::CreateVmgs, SIZE);
            assert!(late.await.is_err());
            assert_eq!(path.exists(), arrives);
        }
        // It can contain the variables of another VM.
        assert!(HostResources::new(&vm).new_vmgs().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), [7; 1024]);
        let requests = serve(&driver, &vm);
        let created = requests.call_failable(HostResourceRequest::CreateVmgs, SIZE);
        created.await.unwrap_err();
        assert_eq!(std::fs::read(&path).unwrap(), [7; 1024]);

        // This type of image cannot be created.
        let path = folder.path().join("guest.vhdx");
        let mut resources = HostResources::new(&vm_with_vmgs(&path));
        assert!(resources.new_vmgs().is_err());
        assert!(!path.exists());
    }

    /// Returns how many handles of this process refer to a file.
    #[cfg(target_os = "linux")]
    fn handles(file: &Path) -> usize {
        let handles = std::fs::read_dir("/proc/self/fd").unwrap();
        handles
            .filter(|handle| {
                let target = std::fs::read_link(handle.as_ref().unwrap().path());
                target.is_ok_and(|target| target == file)
            })
            .count()
    }

    #[cfg(target_os = "linux")]
    #[async_test]
    async fn keeps_no_handle(driver: DefaultDriver) {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("disk");
        std::fs::write(&file, [0; 512]).unwrap();
        let requests = serve(&driver, &vm(&file, Vec::new()));
        let disk = open(&requests, "scsi0/3").await.unwrap();
        assert_eq!(handles(&file), 1);
        drop(disk);
        assert_eq!(handles(&file), 0);
    }

    /// Opening a file can take long. All other resources must not wait for it.
    #[cfg(target_os = "linux")]
    #[async_test]
    async fn blocks_only_one_resource(driver: DefaultDriver) {
        let folder = tempfile::tempdir().unwrap();
        let [blocks, disk] = ["pipe", "disk"].map(|file| folder.path().join(file));
        std::fs::write(&disk, [0; 512]).unwrap();
        let status = std::process::Command::new("mkfifo").arg(&blocks).status();
        assert!(status.unwrap().success());
        let path = vmservice::file_disk::Source::Path(disk.to_str().unwrap().into());
        let mut vm = vm(&blocks, vec![virtio_disk("p0", path)]);
        // The open for reading blocks until somebody opens the other side.
        vm.devices_config.as_mut().unwrap().scsi_disks[0].read_only = true;
        let resources = HostResources::new(&vm);
        let openings = resources.openings().clone();
        let (requests, recv) = mesh::channel();
        driver.spawn("test", resources.serve(recv)).detach();
        let blocked = requests.call_failable(HostResourceRequest::OpenResource, "scsi0/3".into());
        open(&requests, "pcie/p0").await.unwrap();
        // Threads that nobody can end must not become more and more.
        assert!(open(&requests, "scsi0/3").await.is_err());

        // The worker does not wait any more. The resource can still be opened.
        drop(blocked);
        let mut timer = pal_async::timer::PolledTimer::new(&driver);
        while openings.names().len() != 1 {
            timer.sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(openings.names().contains("scsi0/3"));
        let writer = std::fs::File::options().write(true).open(&blocks).unwrap();
        while !openings.names().is_empty() {
            timer.sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(handles(&blocks), 1, "only the writer");
        open(&requests, "scsi0/3").await.unwrap();
        drop(writer);
    }

    /// The answer can reach the worker late, or never.
    #[cfg(target_os = "linux")]
    #[async_test]
    async fn knows_whether_the_worker_has_the_resource(driver: DefaultDriver) {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("disk");
        std::fs::write(&file, [0; 512]).unwrap();
        for adopts in [false, true] {
            let resources = HostResources::new(&vm(&file, Vec::new()));
            let openings = resources.openings().clone();
            let (requests, recv) = mesh::channel();
            driver.spawn("test", resources.serve(recv)).detach();
            let name = "scsi0/3".into();
            let opened = requests.call_failable(HostResourceRequest::OpenResource, name);
            let opened = opened.await.unwrap();
            assert!(openings.names().contains("scsi0/3"));
            assert_eq!(handles(&file), 1);
            let resource = if adopts {
                Some(opened.adopt())
            } else {
                drop(opened);
                None
            };
            let mut timer = pal_async::timer::PolledTimer::new(&driver);
            while !openings.names().is_empty() {
                timer.sleep(std::time::Duration::from_millis(1)).await;
            }
            assert_eq!(handles(&file), usize::from(resource.is_some()));
        }
    }
}
