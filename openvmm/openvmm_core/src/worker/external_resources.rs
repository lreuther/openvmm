// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Creates the external resources of a VM, so that a live migration can close them on one
//! node, and open them on the other one.

use super::vmgs_content::VmgsContentUnit;
use anyhow::Context;
use async_trait::async_trait;
use disk_backend::Disk;
use disk_backend::resolve::ResolveDiskParameters;
use disk_backend::resolve::ResolvedDisk;
use disk_backend_resources::MovableDiskHandle;
use disk_backend_resources::MovableDiskState;
use disk_detachable::DetachableDisk;
use disk_detachable::DetachableDisks;
use disk_detachable::DiskParameters;
use disk_detachable::OpenDisk;
use futures::FutureExt;
use mesh::rpc::RpcSend;
use migration_orchestration::TestSwitches;
use net_backend::DisconnectableEndpoint;
use net_backend::Endpoint;
use net_backend::EndpointProperties;
use net_backend::migration::EndpointMigration;
use net_backend::migration::OpenEndpoint;
use net_backend::resolve::ResolveEndpointParams;
use net_backend::resolve::ResolvedEndpoint;
use net_backend_resources::mac_address::MacAddress;
use net_backend_resources::migration::MovableEndpointHandle;
use openvmm_defs::worker::HostResource;
use openvmm_defs::worker::HostResourceRequest;
use pal_async::task::Task;
use serial_core::migration::MovableSerial;
use serial_core::migration::OpenSerial;
use serial_core::resources::MovableSerialHandle;
use serial_core::resources::ResolveSerialBackendParams;
use serial_core::resources::ResolvedSerialBackend;
use serial_core::resources::SerialBackend;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use vm_resource::AsyncResolveResource;
use vm_resource::CanResolveTo;
use vm_resource::Resource;
use vm_resource::ResourceResolver;
use vm_resource::kind::DiskHandleKind;
use vm_resource::kind::NetEndpointHandleKind;
use vm_resource::kind::SerialBackendHandle;
use vmcore::migration::ExternalResources;
use vmcore::migration::ResourceRegistration;
use vmcore::vm_task::VmTaskDriver;
use vmcore::vm_task::VmTaskDriverSource;
use vmgs::Vmgs;
use vmgs_broker::VmgsClient;
use vmgs_broker::content::VmgsContent;
use vmgs_broker::content::check_disk;
use vmgs_resources::VmgsLocation;
use vmgs_resources::VmgsResource;

/// How the VM gets its resources from the host.
#[derive(Clone, Default)]
pub struct HostResources {
    /// Requests to the process that can open them. `None` if the VM cannot migrate.
    pub requests: Option<mesh::Sender<HostResourceRequest>>,
    /// Whether a migration has to copy the VMGS file.
    pub vmgs_location: VmgsLocation,
}

impl HostResources {
    fn requests(&self) -> anyhow::Result<&mesh::Sender<HostResourceRequest>> {
        let requests = self.requests.as_ref();
        requests.context("the VM was not created for this")
    }

    async fn open(&self, name: &str) -> anyhow::Result<HostResource> {
        let requests = self.requests()?;
        let result = requests.call_failable(HostResourceRequest::OpenResource, name.into());
        Ok(result.await?.adopt())
    }

    async fn create_vmgs(&self, size: u64) -> anyhow::Result<Resource<DiskHandleKind>> {
        let requests = self.requests()?;
        let result = requests.call_failable(HostResourceRequest::CreateVmgs, size);
        Ok(result.await?.adopt())
    }
}

/// The broker of the VMGS file, and what must exist as long as the VM.
pub struct VmgsBroker {
    pub client: VmgsClient,
    pub task: Task<()>,
    pub registration: Option<ResourceRegistration>,
    /// Only if a migration has to copy the file.
    pub content: Option<VmgsContentUnit>,
}

/// Starts the broker of the VMGS file, unless the VM has none.
pub async fn start_vmgs_broker(
    vmgs: Option<VmgsResource>,
    resolver: &ResourceResolver,
    driver_source: &VmTaskDriverSource,
    resources: &ExternalResources,
    host_resources: HostResources,
    migrates: &Arc<AtomicBool>,
) -> anyhow::Result<Option<VmgsBroker>> {
    const NAME: &str = "vmgs";
    let open = async |disk| {
        let parameters = ResolveDiskParameters {
            read_only: false,
            driver_source,
        };
        let disk: ResolvedDisk = resolver.resolve(disk, parameters).await?;
        anyhow::Ok(disk.0)
    };
    let (disk, vmgs) = match vmgs {
        // TODO: make sure we don't need a VMGS
        None | Some(VmgsResource::Ephemeral) => return Ok(None),
        Some(VmgsResource::UsedByMigrationSource) => (None, None),
        Some(VmgsResource::Disk(disk)) => {
            let disk = open(disk.disk).await?;
            let vmgs = Vmgs::try_open(disk.clone(), None, true, false).await;
            (Some(disk), Some(vmgs.context("failed to open vmgs file")?))
        }
        Some(VmgsResource::ReprovisionOnFailure(disk)) => {
            let disk = open(disk.disk).await?;
            let vmgs = Vmgs::try_open(disk.clone(), None, true, true).await;
            (Some(disk), Some(vmgs.context("failed to open vmgs file")?))
        }
        Some(VmgsResource::ReprovisionSingle(disk)) => {
            let disk = open(disk.disk).await?;
            let vmgs = Vmgs::request_format(disk.clone(), None).await;
            (
                Some(disk),
                Some(vmgs.context("failed to format vmgs file")?),
            )
        }
    };
    let location = host_resources.vmgs_location;
    let blocker = match &disk {
        Some(disk) => blocks_migration(disk).await.or_else(|| match location {
            VmgsLocation::Local => check_disk(disk).err().map(|error| error.to_string()),
            VmgsLocation::Shared => None,
        }),
        None => None,
    };
    drop(disk);
    let driver = driver_source.builder().build("vmgs_broker");
    if let Some(reason) = &blocker {
        resources.reject(NAME, reason);
    }
    Ok(Some(match vmgs {
        Some(vmgs) if blocker.is_some() || host_resources.requests.is_none() => {
            let (client, task) = vmgs_broker::spawn_vmgs_broker(driver, vmgs);
            VmgsBroker {
                client,
                task,
                registration: None,
                content: None,
            }
        }
        vmgs => {
            let opener = Arc::new(Opener {
                name: NAME.into(),
                read_only: false,
                host_resources,
                resolver: resolver.clone(),
                driver_source: driver_source.clone(),
            });
            let creator = opener.clone();
            // The source can close its file, and the client can want to run the VM, before this
            // node has written its own one.
            let (written, is_written) = match (location, &vmgs) {
                (VmgsLocation::Local, None) => {
                    let (send, recv) = mesh::oneshot();
                    let recv = recv.map(|result: Result<(), _>| result.is_ok());
                    (Some(send), Some(recv.shared()))
                }
                _ => (None, None),
            };
            let open = Box::new(move || {
                let opener = opener.clone();
                let is_written = is_written.clone();
                async move {
                    if let Some(is_written) = is_written {
                        anyhow::ensure!(is_written.await, "the file has no content");
                    }
                    opener.open().await
                }
                .boxed()
            });
            let (client, task, vmgs) =
                vmgs_broker::spawn_movable_vmgs_broker(driver, vmgs, open, location);
            let content = (location == VmgsLocation::Local).then(|| VmgsContentUnit {
                reader: vmgs.content_reader(),
                create: Box::new(move |content| {
                    let opener = creator.clone();
                    async move { opener.create_vmgs(content).await }.boxed()
                }),
                written,
                migrates: migrates.clone(),
            });
            VmgsBroker {
                client,
                task,
                registration: Some(resources.register(Box::new(vmgs))),
                content,
            }
        }
    }))
}

/// Creates the disks that a migration can close.
pub struct DetachableDiskResolver {
    pub resources: ExternalResources,
    pub disks: DetachableDisks,
    pub host_resources: HostResources,
}

/// Opens a disk with the help of the other process.
struct Opener {
    name: String,
    read_only: bool,
    host_resources: HostResources,
    resolver: ResourceResolver,
    driver_source: VmTaskDriverSource,
}

#[async_trait]
impl OpenDisk for Opener {
    async fn open(&self) -> anyhow::Result<Disk> {
        let HostResource::Disk(disk) = self.host_resources.open(&self.name).await? else {
            anyhow::bail!("{} is not a disk", self.name);
        };
        self.resolve(disk).await
    }
}

impl Opener {
    async fn resolve(&self, disk: Resource<DiskHandleKind>) -> anyhow::Result<Disk> {
        let parameters = ResolveDiskParameters {
            read_only: self.read_only,
            driver_source: &self.driver_source,
        };
        Ok(self.resolver.resolve(disk, parameters).await?.0)
    }

    /// Creates the VMGS file of this node, and closes it.
    async fn create_vmgs(&self, content: VmgsContent) -> anyhow::Result<()> {
        let disk = self.host_resources.create_vmgs(content.size()?).await?;
        let disk = self.resolve(disk).await?;
        let written = content.write(&disk).await;
        // The file has a lock, so it must be closed before the migration opens it.
        blocking::unblock(move || drop(disk)).await;
        Ok(written?)
    }
}

/// Returns why a migration cannot close a disk and open it again.
async fn blocks_migration(disk: &Disk) -> Option<String> {
    if disk.pr().is_some() {
        return Some("supports persistent reservations, which belong to this node".into());
    }
    match disk.read_storage_size().await {
        Ok(Some(_)) => None,
        Ok(None) => Some("a migration cannot open a disk of this type again".into()),
        Err(error) => Some(format!("cannot read the size of the storage: {error}")),
    }
}

#[async_trait]
impl AsyncResolveResource<DiskHandleKind, MovableDiskHandle> for DetachableDiskResolver {
    type Output = ResolvedDisk;
    type Error = anyhow::Error;

    async fn resolve(
        &self,
        resolver: &ResourceResolver,
        handle: MovableDiskHandle,
        input: ResolveDiskParameters<'_>,
    ) -> anyhow::Result<ResolvedDisk> {
        let MovableDiskHandle { name, state } = handle;
        let parameters = DiskParameters {
            name: name.clone(),
            opener: Box::new(Opener {
                name: name.clone(),
                read_only: input.read_only,
                host_resources: self.host_resources.clone(),
                resolver: resolver.clone(),
                driver_source: input.driver_source.clone(),
            }),
            driver: input.driver_source.simple(),
            resources: &self.resources,
            disks: &self.disks,
            delay: match TestSwitches::from_environment().slow_disks {
                true => Duration::from_millis(50),
                false => Duration::ZERO,
            },
        };
        let disk = match state {
            MovableDiskState::Closed(properties) => {
                DetachableDisk::new_closed(parameters, properties)
            }
            MovableDiskState::Open { disk, fallback_id } => {
                let disk = resolver.resolve(disk, input).await?.0;
                if let Some(reason) = blocks_migration(&disk).await {
                    // The VM works without a restriction, but it cannot migrate.
                    let weak = disk.downgrade();
                    let exists = move || weak.is_in_use();
                    self.resources.reject_while(name, reason, exists);
                    return Ok(ResolvedDisk(disk));
                }
                DetachableDisk::new_open(parameters, disk, fallback_id)
            }
        };
        Ok(ResolvedDisk::new(disk)?)
    }
}

/// Creates the network endpoints that a migration can close.
pub struct MovableEndpointResolver {
    pub resources: ExternalResources,
    pub host_resources: HostResources,
    pub driver_source: VmTaskDriverSource,
}

/// Opens the backend of a network adapter with the help of the other process.
struct EndpointOpener {
    name: String,
    mac_address: MacAddress,
    host_resources: HostResources,
    resolver: ResourceResolver,
}

#[async_trait]
impl OpenEndpoint for EndpointOpener {
    async fn open(&self) -> anyhow::Result<Box<dyn Endpoint>> {
        let resource = self.host_resources.open(&self.name).await?;
        let HostResource::NetworkEndpoint(endpoint) = resource else {
            anyhow::bail!("{} is not the backend of a network adapter", self.name);
        };
        let parameters = ResolveEndpointParams {
            mac_address: self.mac_address,
        };
        Ok(self.resolver.resolve(endpoint, parameters).await?.0)
    }
}

#[async_trait]
impl AsyncResolveResource<NetEndpointHandleKind, MovableEndpointHandle>
    for MovableEndpointResolver
{
    type Output = ResolvedEndpoint;
    type Error = anyhow::Error;

    async fn resolve(
        &self,
        resolver: &ResourceResolver,
        handle: MovableEndpointHandle,
        input: <NetEndpointHandleKind as CanResolveTo<ResolvedEndpoint>>::Input<'_>,
    ) -> anyhow::Result<ResolvedEndpoint> {
        let MovableEndpointHandle {
            name,
            backend,
            used_by_migration_source,
        } = handle;
        let mac_address = input.mac_address;
        let ResolvedEndpoint(mut backend) = resolver.resolve(backend, input).await?;
        let migration = EndpointMigration {
            name: name.clone(),
            mac_address,
            opener: Box::new(EndpointOpener {
                name,
                mac_address,
                host_resources: self.host_resources.clone(),
                resolver: resolver.clone(),
            }),
            driver: self.driver_source.simple(),
            resources: &self.resources,
        };
        let endpoint = match used_by_migration_source {
            true => {
                let properties = EndpointProperties::new(&*backend);
                backend.stop().await;
                drop(backend);
                DisconnectableEndpoint::new_moving(migration, properties)
            }
            false => DisconnectableEndpoint::new_movable(migration, backend),
        };
        Ok(endpoint.into())
    }
}

/// Creates the backends of serial ports that a migration can close.
pub struct MovableSerialResolver {
    pub resources: ExternalResources,
    pub host_resources: HostResources,
    pub driver_source: VmTaskDriverSource,
}

/// Opens the backend of a serial port with the help of the other process.
struct SerialOpener {
    name: String,
    host_resources: HostResources,
    resolver: ResourceResolver,
    driver: VmTaskDriver,
}

#[async_trait]
impl OpenSerial for SerialOpener {
    async fn open(&self) -> anyhow::Result<Box<dyn SerialBackend>> {
        let HostResource::Serial(serial) = self.host_resources.open(&self.name).await? else {
            anyhow::bail!("{} is not a serial port", self.name);
        };
        let parameters = ResolveSerialBackendParams {
            driver: Box::new(self.driver.clone()),
            _async_trait_workaround: &(),
        };
        Ok(self.resolver.resolve(serial, parameters).await?.0)
    }
}

#[async_trait]
impl AsyncResolveResource<SerialBackendHandle, MovableSerialHandle> for MovableSerialResolver {
    type Output = ResolvedSerialBackend;
    type Error = anyhow::Error;

    async fn resolve(
        &self,
        resolver: &ResourceResolver,
        handle: MovableSerialHandle,
        input: ResolveSerialBackendParams<'_>,
    ) -> anyhow::Result<ResolvedSerialBackend> {
        let MovableSerialHandle { name, backend } = handle;
        let backend = match backend {
            Some(backend) => Some(resolver.resolve(backend, input).await?.0),
            None => None,
        };
        let opener = SerialOpener {
            name: name.clone(),
            host_resources: self.host_resources.clone(),
            resolver: resolver.clone(),
            driver: self.driver_source.simple(),
        };
        Ok(MovableSerial::new(name, backend, Box::new(opener), &self.resources).into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh::MeshPayload;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use test_with_tracing::test;
    use vm_resource::IntoResource;
    use vm_resource::ResolveResource;
    use vm_resource::ResourceId;
    use vmcore::vm_task::SingleDriverBackend;

    /// A disk in the memory of this process.
    #[derive(MeshPayload)]
    struct TestDiskHandle {
        reservations: bool,
    }

    impl ResourceId<DiskHandleKind> for TestDiskHandle {
        const ID: &'static str = "test";
    }

    struct TestResolver;

    impl ResolveResource<DiskHandleKind, TestDiskHandle> for TestResolver {
        type Output = ResolvedDisk;
        type Error = anyhow::Error;

        fn resolve(
            &self,
            handle: TestDiskHandle,
            input: ResolveDiskParameters<'_>,
        ) -> anyhow::Result<ResolvedDisk> {
            let disk = disklayer_ram::ram_disk(0x10000, input.read_only)?;
            Ok(match handle.reservations {
                true => ResolvedDisk::new(disk_prwrap::DiskWithReservations::new(disk))?,
                false => ResolvedDisk(disk),
            })
        }
    }

    /// The VM can use such a disk, but it would lose its content or its state in a migration.
    #[async_test]
    async fn disks_that_cannot_move_are_rejected(driver: DefaultDriver) {
        let resources = ExternalResources::default();
        let disks = DetachableDisks::default();
        let mut resolver = ResourceResolver::new();
        resolver.add_resolver(TestResolver);
        resolver.add_async_resolver(DetachableDiskResolver {
            resources: resources.clone(),
            disks: disks.clone(),
            host_resources: HostResources::default(),
        });
        let driver_source = VmTaskDriverSource::new(SingleDriverBackend::new(driver));
        let mut all = Vec::new();
        for reservations in [false, true] {
            let handle = MovableDiskHandle {
                name: format!("scsi0/{}", reservations as u8),
                state: MovableDiskState::Open {
                    disk: TestDiskHandle { reservations }.into_resource(),
                    fallback_id: None,
                },
            };
            let parameters = ResolveDiskParameters {
                read_only: false,
                driver_source: &driver_source,
            };
            let disk = resolver.resolve(handle.into_resource(), parameters).await;
            all.push(disk.unwrap().0);
        }
        assert!(all[1].pr().is_some());
        let rejected = resources.rejected();
        let [(memory, _), (reservations, reason)] = rejected.as_slice() else {
            panic!("{rejected:?}");
        };
        assert_eq!(
            (memory.as_str(), reservations.as_str()),
            ("scsi0/0", "scsi0/1")
        );
        assert!(reason.contains("reservations"), "{reason}");
        assert!(resources.names().is_empty() && disks.properties().is_empty());
    }
}
