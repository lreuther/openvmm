// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The side of the broker that belongs to a live migration.
//!
//! Only one node can use a VMGS file. The broker keeps its metadata in memory, so it must
//! forget them when another node uses the file. Otherwise, an early read would show old
//! variables to the guest, and the next write would destroy the newer ones.
//!
//! If the nodes do not share the file, each of them has its own one, and [`VmgsContentReader`]
//! reads what the destination needs. The fingerprint shows whether the copy is complete.

use crate::VmgsClient;
use crate::broker::VmgsBrokerError;
use crate::broker::VmgsBrokerRpc;
use crate::broker::VmgsBrokerTask;
use crate::content::ContentError;
use crate::content::VmgsContent;
use anyhow::Context;
use async_trait::async_trait;
use disk_backend::Disk;
use futures::FutureExt;
use futures::future::BoxFuture;
use mesh::error::RemoteError;
use mesh::rpc::Rpc;
use mesh::rpc::RpcSend;
use pal_async::task::Spawn;
use pal_async::task::Task;
use std::sync::Arc;
use thiserror::Error;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::ResourceFingerprint;
use vmcore::migration::ResourceProperties;
use vmgs::Vmgs;
use vmgs::VmgsRevision;
use vmgs_resources::VmgsLocation;

/// Opens the VMGS file again, which must exist.
pub type OpenVmgsDisk = Box<dyn Fn() -> BoxFuture<'static, anyhow::Result<Disk>> + Send + Sync>;

/// The file of a broker that a migration can close, and open on another node.
pub struct MovableVmgs {
    control: Arc<mesh::Sender<OwnershipRequest>>,
    open: OpenVmgsDisk,
    location: VmgsLocation,
    /// What the file contained when its data was written the last time.
    revision: Option<VmgsRevision>,
}

/// A request to the broker. It does not leave this process.
enum OwnershipRequest {
    /// Write all cached data. Returns what the file contains then, unless another node uses it.
    Flush(Rpc<(), Result<Option<VmgsRevision>, VmgsBrokerError>>),
    /// Read all of the file, after all requests of the clients that were sent before.
    Read(Rpc<(), Result<VmgsContent, ReadError>>),
    /// Give the file up, after all requests of the clients that were sent before.
    Take(Rpc<(), Option<Vmgs>>),
    /// The clients can use the file from now on.
    Put(Box<Vmgs>),
}

/// The content of the file cannot be read.
#[derive(Debug, Error)]
pub enum ReadError {
    /// The migration has not opened the file, or has closed it.
    #[error("another node uses the VMGS file")]
    Closed,
    /// The broker has ended.
    #[error("the VMGS broker has ended")]
    BrokerGone,
    /// The file cannot be read.
    #[error(transparent)]
    Content(#[from] ContentError),
}

/// Reads the content of the file for a copy on another node.
pub struct VmgsContentReader(Arc<mesh::Sender<OwnershipRequest>>);

impl VmgsContentReader {
    /// Reads all that the devices of the VM have written. They must be stopped.
    pub async fn read(&self) -> Result<VmgsContent, ReadError> {
        let content = self.0.call(OwnershipRequest::Read, ()).await;
        content.map_err(|_| ReadError::BrokerGone)?
    }
}

/// As [`spawn_vmgs_broker`](crate::spawn_vmgs_broker), for a VM that can migrate.
///
/// Without `vmgs`, another node still uses the file. All requests fail until the migration
/// has opened it.
pub fn spawn_movable_vmgs_broker(
    spawner: impl Spawn,
    vmgs: Option<Vmgs>,
    open: OpenVmgsDisk,
    location: VmgsLocation,
) -> (VmgsClient, Task<()>, MovableVmgs) {
    let (client, requests) = mesh::mpsc_channel();
    let (control, control_recv) = mesh::channel();
    let task = spawner.spawn("vmgs-broker", async move {
        let mut broker = MovableBroker {
            broker: vmgs.map(VmgsBrokerTask::new),
        };
        broker.run(requests, control_recv).await
    });
    let client = VmgsClient { control: client };
    let vmgs = MovableVmgs {
        control: Arc::new(control),
        open,
        location,
        revision: None,
    };
    (client, task, vmgs)
}

/// A broker that can give its file up.
struct MovableBroker {
    /// `None` while another node uses the file.
    broker: Option<VmgsBrokerTask>,
}

impl MovableBroker {
    async fn run(
        &mut self,
        mut requests: mesh::Receiver<VmgsBrokerRpc>,
        mut control: mesh::Receiver<OwnershipRequest>,
    ) {
        loop {
            // A device can use the file as soon as the migration has opened it, so the end of
            // this must be seen first.
            futures::select_biased! {
                request = control.recv().fuse() => match request {
                    Ok(OwnershipRequest::Flush(rpc)) => {
                        let flush = async |()| match &mut self.broker {
                            Some(broker) => {
                                broker.vmgs.flush().await?;
                                Ok(Some(broker.vmgs.revision().await?))
                            }
                            None => Ok(None),
                        };
                        rpc.handle(flush).await
                    }
                    Ok(OwnershipRequest::Read(rpc)) => {
                        self.process_all(&mut requests).await;
                        let read = async |()| match &self.broker {
                            Some(broker) => Ok(VmgsContent::read(broker.vmgs.disk()).await?),
                            None => Err(ReadError::Closed),
                        };
                        rpc.handle(read).await
                    }
                    Ok(OwnershipRequest::Take(rpc)) => {
                        self.process_all(&mut requests).await;
                        rpc.handle_sync(|()| self.broker.take().map(|broker| broker.vmgs))
                    }
                    Ok(OwnershipRequest::Put(vmgs)) => {
                        self.broker = Some(VmgsBrokerTask::new(*vmgs));
                    }
                    // Nobody can migrate the VM any more.
                    Err(_) => break,
                },
                request = requests.recv().fuse() => match request {
                    Ok(request) => self.process(request).await,
                    Err(_) => return,
                },
            }
        }
        while let Ok(request) = requests.recv().await {
            self.process(request).await;
        }
    }

    /// Handles what the clients have sent before. A device can stop before the broker has
    /// handled its last request.
    async fn process_all(&mut self, requests: &mut mesh::Receiver<VmgsBrokerRpc>) {
        while let Ok(request) = requests.try_recv() {
            self.process(request).await;
        }
    }

    async fn process(&mut self, request: VmgsBrokerRpc) {
        match &mut self.broker {
            Some(broker) => broker.process_message(request).await,
            None => reject(request),
        }
    }
}

/// Answers a request while the file is closed.
fn reject(request: VmgsBrokerRpc) {
    #[derive(Debug, Error)]
    #[error("another node uses the VMGS file")]
    struct Closed;
    let error = VmgsBrokerError::Other(RemoteError::new(Closed));
    match request {
        VmgsBrokerRpc::Inspect(request) => request.respond(|_| {}),
        VmgsBrokerRpc::GetFileInfo(rpc) => rpc.complete(Err(error)),
        VmgsBrokerRpc::ReadFile(rpc) => rpc.complete(Err(error)),
        VmgsBrokerRpc::WriteFile(rpc) => rpc.complete(Err(error)),
        #[cfg(feature = "encryption")]
        VmgsBrokerRpc::WriteFileEncrypted(rpc) => rpc.complete(Err(error)),
        // This has no error, but the caller notices that there is no answer.
        VmgsBrokerRpc::Save(rpc) => drop(rpc),
        VmgsBrokerRpc::DeleteFile(rpc) => rpc.complete(Err(error)),
        #[cfg(feature = "encryption")]
        VmgsBrokerRpc::ActiveEncryptionKey(rpc) => rpc.complete(Err(error)),
        #[cfg(feature = "encryption")]
        VmgsBrokerRpc::WriteFileIfActiveKeyMatches(rpc) => rpc.complete(Err(error)),
    }
}

/// The file does not contain what the last node has left.
#[derive(Debug, Error)]
enum DifferentFile {
    #[error("the fingerprint of the other node is not valid")]
    Fingerprint,
    #[error("it is another file, or an old copy: {expected:?} expected, {actual:?} found")]
    Revision {
        expected: VmgsRevision,
        actual: VmgsRevision,
    },
}

fn encode(revision: VmgsRevision) -> ResourceFingerprint {
    let VmgsRevision { sequence, checksum } = revision;
    let bytes = [sequence.to_le_bytes(), checksum.to_le_bytes()].concat();
    ResourceFingerprint::new(bytes).expect("8 bytes")
}

fn decode(fingerprint: &ResourceFingerprint) -> Result<VmgsRevision, DifferentFile> {
    let bytes = fingerprint.as_bytes().try_into();
    let bytes = u64::from_le_bytes(bytes.map_err(|_| DifferentFile::Fingerprint)?);
    Ok(VmgsRevision {
        sequence: bytes as u32,
        checksum: (bytes >> 32) as u32,
    })
}

fn check(actual: VmgsRevision, content: &ExpectedContent) -> Result<(), DifferentFile> {
    let (expected, can_be_newer) = match content {
        ExpectedContent::Exactly(fingerprint) => (decode(fingerprint)?, false),
        ExpectedContent::AtLeast(fingerprint) => (decode(fingerprint)?, true),
    };
    // The number can wrap.
    let writes = actual.sequence.wrapping_sub(expected.sequence);
    let is_newer = (1..1 << 31).contains(&writes);
    if actual == expected || (can_be_newer && is_newer) {
        return Ok(());
    }
    Err(DifferentFile::Revision { expected, actual })
}

impl MovableVmgs {
    /// Returns what reads the content of the file for another node.
    pub fn content_reader(&self) -> VmgsContentReader {
        VmgsContentReader(self.control.clone())
    }
}

#[async_trait]
impl ExternalResource for MovableVmgs {
    fn resource_name(&self) -> &str {
        "vmgs"
    }

    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
        // The guest does not see the file.
        let location = match self.location {
            VmgsLocation::Shared => "shared",
            VmgsLocation::Local => "local",
        };
        Ok(ResourceProperties {
            fixed: vec![("location".into(), location.into())],
            storage_size: None,
        })
    }

    fn caches_writes(&self) -> bool {
        true
    }

    async fn flush_cached_writes(&mut self) -> anyhow::Result<()> {
        let flushed = self.control.call_failable(OwnershipRequest::Flush, ());
        self.revision = flushed.await.context("cannot write the VMGS file")?;
        Ok(())
    }

    async fn release_ownership(&mut self) -> ResourceFingerprint {
        let vmgs = self.control.call(OwnershipRequest::Take, ()).await;
        let Some(mut vmgs) = vmgs.ok().flatten() else {
            // The next owner fails to open the file with this.
            return ResourceFingerprint::default();
        };
        // The next owner notices if this lost something.
        if let Err(error) = vmgs.flush().await {
            tracing::error!(
                error = &error as &dyn std::error::Error,
                "cannot flush the VMGS file"
            );
        }
        // If the file cannot be read now, this node must still be able to use it again.
        let revision = match vmgs.revision().await {
            Ok(revision) => Some(revision),
            Err(error) => {
                tracing::error!(
                    error = &error as &dyn std::error::Error,
                    "cannot read the VMGS file"
                );
                self.revision
            }
        };
        let fingerprint = revision.map(encode).unwrap_or_default();
        // The end of the last handle can block, for example on a network file system.
        blocking::unblock(move || drop(vmgs)).await;
        fingerprint
    }

    async fn acquire_ownership(&mut self, expected: &ExpectedContent) -> anyhow::Result<()> {
        // The file is closed again if this ends early.
        let disk = (self.open)().await?;
        let vmgs = Vmgs::open_moved(disk, None).await;
        let mut vmgs = vmgs.context("the VMGS file is not usable")?;
        let revision = vmgs.revision().await;
        check(revision.context("cannot read the VMGS file")?, expected)?;
        self.control.send(OwnershipRequest::Put(Box::new(vmgs)));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spawn_vmgs_broker;
    use disk_backend::DiskError;
    use disk_hook::DiskOperation;
    use disk_hook::HookDisk;
    use futures::FutureExt;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use test_with_tracing::test;
    use vmgs_format::FileId;

    const FILE: FileId = FileId::BIOS_NVRAM;

    fn new_disk() -> Disk {
        HookDisk::new(4 * 1024 * 1024, 512).into_disk()
    }

    struct Node {
        client: VmgsClient,
        vmgs: MovableVmgs,
        _task: Task<()>,
    }

    impl Node {
        async fn new(driver: &DefaultDriver, disk: &Disk, owns_file: bool) -> Self {
            let vmgs = match owns_file {
                true => Some(Vmgs::request_format(disk.clone(), None).await.unwrap()),
                false => None,
            };
            let disk = disk.clone();
            let open = Box::new(move || {
                let disk = disk.clone();
                async { Ok(disk) }.boxed()
            });
            let (client, task, vmgs) =
                spawn_movable_vmgs_broker(driver, vmgs, open, VmgsLocation::Shared);
            Self {
                client,
                vmgs,
                _task: task,
            }
        }

        async fn write(&self, data: &[u8]) {
            self.client.write_file(FILE, data.into()).await.unwrap();
        }

        async fn read(&self) -> Vec<u8> {
            self.client.read_file(FILE).await.unwrap()
        }

        async fn acquire(&mut self, expected: ExpectedContent) -> anyhow::Result<()> {
            self.vmgs.acquire_ownership(&expected).await
        }
    }

    #[async_test]
    async fn file_moves_between_two_nodes(driver: DefaultDriver) {
        let disk = new_disk();
        let mut source = Node::new(&driver, &disk, true).await;
        let mut destination = Node::new(&driver, &disk, false).await;
        source.write(b"a").await;
        source.vmgs.flush_cached_writes().await.unwrap();
        // The other node has not finished.
        destination.client.read_file(FILE).await.unwrap_err();
        let write = destination.client.write_file(FILE, b"x".into()).await;
        write.unwrap_err();

        // A device has sent this before it stopped, and got no answer yet.
        let client = source.client.clone();
        let mut write = Box::pin(client.write_file(FILE, b"b".into()));
        assert!((&mut write).now_or_never().is_none());
        let fingerprint = source.vmgs.release_ownership().await;
        write.await.unwrap();
        source.client.read_file(FILE).await.unwrap_err();

        let expected = ExpectedContent::Exactly(fingerprint.clone());
        destination.acquire(expected.clone()).await.unwrap();
        assert_eq!(destination.read().await, b"b");
        destination.write(b"c").await;
        destination.vmgs.release_ownership().await;

        // The VM returns to the source, which has to notice the changes.
        source.acquire(expected).await.unwrap_err();
        source.client.read_file(FILE).await.unwrap_err();
        let expected = ExpectedContent::AtLeast(fingerprint);
        source.acquire(expected).await.unwrap();
        assert_eq!(source.read().await, b"c");
        source.write(b"d").await;
        assert_eq!(source.read().await, b"d");
    }

    /// A node can use its file again, even if it could not read it when it gave it up.
    #[async_test]
    async fn file_returns_after_a_read_error(driver: DefaultDriver) {
        let broken = Arc::new(AtomicBool::new(false));
        let is_broken = broken.clone();
        let disk = HookDisk::new(4 * 1024 * 1024, 512);
        let disk = disk.with_sync_hook(move |operation| match operation {
            DiskOperation::Read { .. } if is_broken.load(Ordering::Relaxed) => {
                Err(DiskError::Io(std::io::ErrorKind::TimedOut.into()))
            }
            _ => Ok(()),
        });
        let mut node = Node::new(&driver, &disk.into_disk(), true).await;
        node.write(b"a").await;
        node.vmgs.flush_cached_writes().await.unwrap();
        broken.store(true, Ordering::Relaxed);
        let fingerprint = node.vmgs.release_ownership().await;
        let expected = ExpectedContent::AtLeast(fingerprint);
        node.acquire(expected.clone()).await.unwrap_err();

        broken.store(false, Ordering::Relaxed);
        node.acquire(expected).await.unwrap();
        assert_eq!(node.read().await, b"a");
    }

    /// The destination has its own file, and must get the last write of a device.
    #[async_test]
    async fn file_is_copied_to_another_node(driver: DefaultDriver) {
        let disk = new_disk();
        let mut source = Node::new(&driver, &disk, true).await;
        source.write(b"a").await;
        let client = source.client.clone();
        let mut write = Box::pin(client.write_file(FILE, b"b".into()));
        assert!((&mut write).now_or_never().is_none());
        let content = source.vmgs.content_reader().read().await.unwrap();
        write.await.unwrap();

        let copy = new_disk();
        content.write(&copy).await.unwrap();
        let mut destination = Node::new(&driver, &copy, false).await;
        let reader = destination.vmgs.content_reader();
        assert!(matches!(reader.read().await, Err(ReadError::Closed)));
        let fingerprint = source.vmgs.release_ownership().await;
        let expected = ExpectedContent::Exactly(fingerprint);
        destination.acquire(expected).await.unwrap();
        assert_eq!(destination.read().await, b"b");

        // The devices of the source must not write after this.
        destination.write(b"c").await;
        let content = reader.read().await.unwrap();
        destination.write(b"d").await;
        let fingerprint = destination.vmgs.release_ownership().await;
        let copy = new_disk();
        content.write(&copy).await.unwrap();
        let mut next = Node::new(&driver, &copy, false).await;
        let expected = ExpectedContent::Exactly(fingerprint);
        next.acquire(expected).await.unwrap_err();
    }

    /// Nothing changes a file that does not belong to the VM.
    #[async_test]
    async fn wrong_file_is_rejected(driver: DefaultDriver) {
        let mut source = Node::new(&driver, &new_disk(), true).await;
        source.write(b"source").await;
        let fingerprint = source.vmgs.release_ownership().await;
        let exactly = ExpectedContent::Exactly(fingerprint.clone());
        let at_least = ExpectedContent::AtLeast(fingerprint);

        let other = new_disk();
        let vmgs = Vmgs::request_format(other.clone(), None).await.unwrap();
        let (client, task) = spawn_vmgs_broker(&driver, vmgs);
        client.write_file(FILE, b"other!".into()).await.unwrap();
        drop(client);
        task.await;
        for (disk, name) in [(new_disk(), "empty"), (other.clone(), "other")] {
            let mut node = Node::new(&driver, &disk, false).await;
            for expected in [&exactly, &at_least] {
                let result = node.acquire(expected.clone()).await;
                assert!(result.is_err(), "{name}");
            }
            let invalid = ExpectedContent::Exactly(ResourceFingerprint::default());
            node.acquire(invalid).await.unwrap_err();
            node.client.read_file(FILE).await.unwrap_err();
        }
        let mut vmgs = Vmgs::open_moved(other, None).await.unwrap();
        assert_eq!(vmgs.read_file(FILE).await.unwrap(), b"other!");
    }

    #[test]
    fn sequence_can_wrap() {
        let revision = |sequence, checksum| VmgsRevision { sequence, checksum };
        let at_least = |sequence| ExpectedContent::AtLeast(encode(revision(sequence, 1)));
        check(revision(5, 2), &at_least(u32::MAX - 5)).unwrap();
        check(revision(u32::MAX, 2), &at_least(0)).unwrap_err();
        // Two different files.
        check(revision(5, 2), &at_least(5)).unwrap_err();
        check(revision(5, 1), &at_least(5)).unwrap();
    }
}
