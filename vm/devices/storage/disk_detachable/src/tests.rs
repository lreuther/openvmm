// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::*;
use disk_backend::Disk;
use futures::future::BoxFuture;
use pal_async::DefaultDriver;
use pal_async::async_test;
use scsi_buffers::OwnedRequestBuffers;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use test_with_tracing::test;
use vmcore::migration::BorrowedResource;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletionReport;
use vmcore::vm_task::SingleDriverBackend;
use vmcore::vm_task::VmTaskDriverSource;

const SECTORS: u64 = 64;
const SECTOR: usize = 512;

/// What both nodes can open.
struct Storage {
    content: Mutex<Vec<u8>>,
    /// How many disks use it.
    open: AtomicUsize,
    /// The requests that the backend has started, but not completed.
    active: AtomicUsize,
    /// The requests wait until this is set.
    proceeds: Mutex<bool>,
    event: Event,
    sector_size: Mutex<u32>,
    read_only: Mutex<bool>,
}

impl Storage {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            content: Mutex::new(vec![0; SECTORS as usize * SECTOR]),
            open: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            proceeds: Mutex::new(true),
            event: Event::new(),
            sector_size: Mutex::new(SECTOR as u32),
            read_only: Mutex::new(false),
        })
    }

    fn set_proceeds(&self, proceeds: bool) {
        *self.proceeds.lock() = proceeds;
        self.event.notify(usize::MAX);
    }

    fn resize(&self, sectors: u64) {
        self.content.lock().resize(sectors as usize * SECTOR, 0);
        self.event.notify(usize::MAX);
    }

    async fn proceed(&self) {
        self.active.fetch_add(1, Ordering::Relaxed);
        loop {
            let changed = self.event.listen();
            if *self.proceeds.lock() {
                break;
            }
            changed.await;
        }
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A disk that behaves like the ones of the operating system: it does not check who else uses
/// the storage.
#[derive(Inspect)]
#[inspect(skip)]
struct TestDisk(Arc<Storage>);

impl TestDisk {
    fn open(storage: &Arc<Storage>) -> Disk {
        storage.open.fetch_add(1, Ordering::Relaxed);
        Disk::new(Self(storage.clone())).unwrap()
    }
}

impl Drop for TestDisk {
    fn drop(&mut self) {
        assert_eq!(
            self.0.active.load(Ordering::Relaxed),
            0,
            "a request is lost"
        );
        self.0.open.fetch_sub(1, Ordering::Relaxed);
    }
}

impl DiskIo for TestDisk {
    fn disk_type(&self) -> &str {
        "test"
    }

    fn sector_count(&self) -> u64 {
        (self.0.content.lock().len() / SECTOR) as u64
    }

    fn sector_size(&self) -> u32 {
        *self.0.sector_size.lock()
    }

    fn disk_id(&self) -> Option<[u8; 16]> {
        // Some images contain no ID.
        Some([0; 16])
    }

    fn physical_sector_size(&self) -> u32 {
        4096
    }

    fn is_fua_respected(&self) -> bool {
        true
    }

    fn is_read_only(&self) -> bool {
        *self.0.read_only.lock()
    }

    fn unmap_behavior(&self) -> UnmapBehavior {
        UnmapBehavior::Zeroes
    }

    async fn unmap(&self, sector: u64, count: u64, _: bool) -> Result<(), DiskError> {
        if sector + count > self.sector_count() {
            return Err(DiskError::IllegalBlock);
        }
        self.0.proceed().await;
        Ok(())
    }

    async fn read_vectored(
        &self,
        buffers: &RequestBuffers<'_>,
        sector: u64,
    ) -> Result<(), DiskError> {
        self.0.proceed().await;
        let start = sector as usize * SECTOR;
        let content = self.0.content.lock();
        let content = content.get(start..start + buffers.len());
        let content = content.ok_or(DiskError::IllegalBlock)?;
        guestmem::MemoryWrite::write(&mut buffers.writer(), content)?;
        Ok(())
    }

    async fn write_vectored(
        &self,
        buffers: &RequestBuffers<'_>,
        sector: u64,
        _fua: bool,
    ) -> Result<(), DiskError> {
        self.0.proceed().await;
        let start = sector as usize * SECTOR;
        let mut content = self.0.content.lock();
        let content = content.get_mut(start..start + buffers.len());
        let content = content.ok_or(DiskError::IllegalBlock)?;
        guestmem::MemoryRead::read(&mut buffers.reader(), content)?;
        Ok(())
    }

    async fn sync_cache(&self) -> Result<(), DiskError> {
        self.0.proceed().await;
        Ok(())
    }

    async fn wait_resize(&self, sector_count: u64) -> u64 {
        loop {
            let changed = self.0.event.listen();
            if self.sector_count() != sector_count {
                return self.sector_count();
            }
            changed.await;
        }
    }

    async fn read_storage_size(&self) -> Result<Option<u64>, DiskError> {
        Ok(Some(self.0.content.lock().len() as u64))
    }
}

struct Opener(Arc<Storage>);

#[async_trait]
impl OpenDisk for Opener {
    async fn open(&self) -> anyhow::Result<Disk> {
        Ok(TestDisk::open(&self.0))
    }
}

/// A disk on one node, and the side of it that belongs to the migration.
struct Node {
    disk: Disk,
    resource: BorrowedResource,
    disks: DetachableDisks,
    _resources: ExternalResources,
}

impl Node {
    fn new(
        driver: &DefaultDriver,
        storage: &Arc<Storage>,
        properties: Option<DiskProperties>,
    ) -> Self {
        let source = VmTaskDriverSource::new(SingleDriverBackend::new(driver.clone()));
        let resources = ExternalResources::default();
        let disks = DetachableDisks::default();
        let parameters = DiskParameters {
            name: "scsi0/0".into(),
            opener: Box::new(Opener(storage.clone())),
            driver: source.simple(),
            resources: &resources,
            disks: &disks,
            delay: Duration::ZERO,
        };
        let disk = match properties {
            Some(properties) => DetachableDisk::new_closed(parameters, properties),
            None => DetachableDisk::new_open(parameters, TestDisk::open(storage), Some([7; 16])),
        };
        Self {
            disk: Disk::new(disk).unwrap(),
            resource: resources.borrow_all().pop().unwrap(),
            disks,
            _resources: resources,
        }
    }

    fn properties(&self) -> DiskProperties {
        self.disks.properties().pop().unwrap().1
    }

    /// As at the start of a migration.
    async fn track(&mut self) {
        self.resource.set_io_tracking(true).await.unwrap();
    }

    /// Closes the disk, and returns what the other node must find.
    async fn release(&mut self) -> ExpectedContent {
        self.track().await;
        self.resource.read_properties().await.unwrap();
        self.resource.complete_pending_io().await;
        ExpectedContent::Exactly(self.resource.release_ownership().await)
    }

    async fn migration_ended(&mut self) {
        let phase = MigrationPhase::MigrationEnded;
        let (report, _) = PhaseCompletionReport::new();
        self.resource.enter_migration_phase(phase, report).await;
    }
}

/// Lets the other tasks run.
async fn pause(driver: &DefaultDriver) {
    let mut timer = PolledTimer::new(driver);
    timer.sleep(Duration::from_millis(1)).await;
}

fn sector(memory: &GuestMemory, address: u64) -> Vec<u8> {
    let mut content = vec![0; SECTOR];
    memory.read_at(address, &mut content).unwrap();
    content
}

/// Reads or writes a sector as a device. The address in the memory is not aligned.
fn access(
    disk: &Disk,
    memory: &GuestMemory,
    number: u64,
    address: u64,
    writes: bool,
) -> BoxFuture<'static, Result<(), DiskError>> {
    let (disk, memory) = (disk.clone(), memory.clone());
    async move {
        let gpns = [address / 4096, address / 4096 + 1];
        let offset = (address % 4096) as usize;
        let buffers = OwnedRequestBuffers::new_unaligned(&gpns, offset, SECTOR);
        let buffers = buffers.buffer(&memory);
        match writes {
            true => disk.write_vectored(&buffers, number, false).await,
            false => disk.read_vectored(&buffers, number).await,
        }
    }
    .boxed()
}

/// An attempt can end while it waits for a request. The guest still needs the result.
#[async_test]
async fn a_request_outlives_the_attempt(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    node.track().await;
    let memory = GuestMemory::allocate(8192);
    storage.set_proceeds(false);
    let request = driver.spawn("device", access(&node.disk, &memory, 3, 100, false));
    while storage.active.load(Ordering::Relaxed) == 0 {
        pause(&driver).await;
    }
    assert!(node.resource.complete_pending_io().now_or_never().is_none());

    storage.set_proceeds(true);
    let mut timer = PolledTimer::new(&driver);
    let limit = std::pin::pin!(timer.sleep(Duration::from_secs(5)));
    match futures::future::select(request, limit).await {
        futures::future::Either::Left((result, _)) => result.unwrap(),
        futures::future::Either::Right(_) => panic!("nobody wakes the device"),
    }
}

#[async_test]
async fn disk_checks_all_requests(driver: DefaultDriver) {
    let mut node = Node::new(&driver, &Storage::new(), None);
    storage_tests::sector_range::test_disk_sector_range_conformance(&node.disk).await;
    node.track().await;
    storage_tests::sector_range::test_disk_sector_range_conformance(&node.disk).await;
}

#[async_test]
async fn disk_moves_between_two_nodes(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut source = Node::new(&driver, &storage, None);
    let memory = GuestMemory::allocate(8192);
    memory.write_at(100, &[1; SECTOR]).unwrap();
    access(&source.disk, &memory, 3, 100, true).await.unwrap();

    let properties = source.properties();
    let mut destination = Node::new(&driver, &storage, Some(properties));
    assert_eq!(
        storage.open.load(Ordering::Relaxed),
        1,
        "it is not opened yet"
    );
    // The guest sees the same disk.
    for disk in [&source.disk, &destination.disk] {
        assert_eq!(disk.disk_id(), Some([7; 16]));
        assert_eq!(disk.sector_count(), SECTORS);
        assert_eq!(disk.physical_sector_size(), 4096);
        assert!(disk.is_fua_respected() && !disk.is_read_only());
        assert_ne!(disk.unmap_behavior(), UnmapBehavior::Ignored);
    }
    let compared = destination.resource.read_properties().await.unwrap();
    let expected = source.resource.read_properties().await.unwrap();
    assert_eq!(compared.fixed, expected.fixed);

    let content = source.release().await;
    assert_eq!(storage.open.load(Ordering::Relaxed), 0);
    // This never happens, but must not end the process.
    let result = access(&source.disk, &memory, 3, 100, true).await;
    assert!(matches!(result, Err(DiskError::Io(_))));

    let acquired = destination.resource.acquire_ownership(&content);
    acquired.await.unwrap();
    access(&destination.disk, &memory, 3, 5000, false)
        .await
        .unwrap();
    assert_eq!(sector(&memory, 5000), [1; SECTOR]);
}

/// The device stops while the backend executes its requests, and gets the results later.
#[async_test]
async fn stopped_device_gets_its_results(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    node.track().await;
    let memory = GuestMemory::allocate(3 * 4096);
    memory.write_at(100, &[1; SECTOR]).unwrap();
    storage.set_proceeds(false);
    // Another task waits for one of the results, so only a waker lets it continue.
    let write = driver.spawn("write", access(&node.disk, &memory, 3, 100, true));
    let mut read = access(&node.disk, &memory, 5, 4000, false);
    let mut fails = access(&node.disk, &memory, SECTORS, 100, false);
    assert!((&mut read).now_or_never().is_none());
    assert!((&mut fails).now_or_never().is_none());
    while storage.active.load(Ordering::Relaxed) != 3 {
        pause(&driver).await;
    }

    let mut complete = node.resource.complete_pending_io();
    assert!((&mut complete).now_or_never().is_none());
    storage.set_proceeds(true);
    let mut changed = complete.await;
    // Only the reads change the memory, also the one that fails.
    changed.sort_by_key(|range| range.start);
    assert_eq!(changed, [100..612, 4000..4512]);
    assert_eq!(storage.active.load(Ordering::Relaxed), 0);
    let content = node.release().await;
    assert_eq!(storage.open.load(Ordering::Relaxed), 0);

    write.await.unwrap();
    read.await.unwrap();
    assert!(matches!(fails.await, Err(DiskError::IllegalBlock)));
    assert_eq!(storage.content.lock()[3 * SECTOR], 1);
    // The device can use the disk again.
    node.resource.acquire_ownership(&content).await.unwrap();
    access(&node.disk, &memory, 3, 100, false).await.unwrap();
}

/// A device that does not stop sees the end of its request, and the migration must learn of it.
#[async_test]
async fn migration_waits_together_with_the_device(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    node.track().await;
    let Node {
        disk,
        mut resource,
        _resources,
        ..
    } = node;
    let memory = GuestMemory::allocate(4096);
    storage.set_proceeds(false);
    let mut read = access(&disk, &memory, 3, 0, false);
    assert!((&mut read).now_or_never().is_none());
    let mut complete = driver.spawn("complete", async move {
        resource.complete_pending_io().await;
    });
    for _ in 0..10 {
        pause(&driver).await;
        assert!((&mut complete).now_or_never().is_none());
    }
    // From now on, the backend only wakes the device.
    assert!((&mut read).now_or_never().is_none());
    storage.set_proceeds(true);
    read.await.unwrap();
    complete.await;
}

/// The disk only knows the requests that start after the tracking, so it waits for the others.
/// The VM still runs, and can start new ones.
#[async_test]
async fn tracking_waits_for_the_other_requests(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    let memory = GuestMemory::allocate(3 * 4096);
    storage.set_proceeds(false);
    let mut before = access(&node.disk, &memory, 3, 100, false);
    assert!((&mut before).now_or_never().is_none());
    let mut track = node.resource.set_io_tracking(true);
    assert!((&mut track).now_or_never().is_none());
    let mut after = access(&node.disk, &memory, 5, 4100, false);
    assert!((&mut after).now_or_never().is_none());
    assert!((&mut track).now_or_never().is_none());
    // Only the first one ends, because nobody polls the other one.
    storage.set_proceeds(true);
    before.await.unwrap();
    let mut timer = PolledTimer::new(&driver);
    let limit = std::pin::pin!(timer.sleep(Duration::from_secs(5)));
    match futures::future::select(track, limit).await {
        futures::future::Either::Left((result, _)) => result.unwrap(),
        futures::future::Either::Right(_) => panic!("nobody wakes the migration"),
    }
    let changed = node.resource.complete_pending_io().await;
    assert_eq!(changed, [4100..4612]);
    after.await.unwrap();

    node.resource.set_io_tracking(false).await.unwrap();
    storage.set_proceeds(false);
    let mut direct = access(&node.disk, &memory, 3, 100, false);
    assert!((&mut direct).now_or_never().is_none());
    assert!(node.resource.set_io_tracking(true).now_or_never().is_none());
    storage.set_proceeds(true);
    direct.await.unwrap();
}

/// The backend can still execute a request that the device has cancelled. Nobody would notice
/// its end, so another node could get the disk too early.
#[async_test]
async fn cancelled_request_prevents_a_migration(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    let memory = GuestMemory::allocate(4096);
    storage.set_proceeds(false);
    let mut write = access(&node.disk, &memory, 3, 0, true);
    assert!((&mut write).now_or_never().is_none());
    let mut track = node.resource.set_io_tracking(true);
    assert!((&mut track).now_or_never().is_none());
    drop(write);
    let error = track.await.unwrap_err();
    assert!(error.to_string().contains("cancelled"), "{error}");
    storage.active.store(0, Ordering::Relaxed);
}

/// The backend cannot stop a request, so the disk must not be closed before its end.
#[async_test]
async fn abandoned_request_ends_before_the_disk_is_closed(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    node.track().await;
    let memory = GuestMemory::allocate(4096);
    storage.set_proceeds(false);
    let mut write = access(&node.disk, &memory, 3, 0, true);
    assert!((&mut write).now_or_never().is_none());
    drop(write);
    // As if the limit of the migration was reached.
    assert!(node.resource.flush_cached_writes().now_or_never().is_none());
    node.resource.read_properties().await.unwrap();
    let mut release = node.resource.release_ownership();
    assert!((&mut release).now_or_never().is_none());
    assert_eq!(storage.active.load(Ordering::Relaxed), 2);
    storage.set_proceeds(true);
    release.await;
    assert_eq!(storage.open.load(Ordering::Relaxed), 0);
}

/// The guest would see another disk, or its data would be lost.
#[async_test]
async fn different_disk_is_not_opened(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    let content = node.release().await;
    let mut fails = async |text: &str| {
        let result = node.resource.acquire_ownership(&content).await;
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains(text), "{error}");
        assert_eq!(storage.open.load(Ordering::Relaxed), 0);
    };
    *storage.sector_size.lock() = 4096;
    fails("the sector size is 4096 bytes instead of 512").await;
    *storage.sector_size.lock() = 512;
    *storage.read_only.lock() = true;
    fails("the disk is read-only").await;
    *storage.read_only.lock() = false;
    storage.resize(SECTORS + 1);
    fails("the size of the storage is 33280 bytes instead of 32768").await;
    storage.resize(SECTORS);
    let ExpectedContent::Exactly(fingerprint) = content.clone() else {
        unreachable!()
    };
    let content = ExpectedContent::AtLeast(fingerprint);
    node.resource.acquire_ownership(&content).await.unwrap();
}

/// Something outside of the VM changes the size of the storage.
#[async_test]
async fn size_is_fixed_during_a_migration(driver: DefaultDriver) {
    let storage = Storage::new();
    let mut node = Node::new(&driver, &storage, None);
    let mut resized = node.disk.wait_resize(SECTORS).boxed();
    assert!((&mut resized).now_or_never().is_none());
    storage.resize(100);
    assert_eq!(resized.await, 100);

    let before = node.resource.read_properties().await.unwrap();
    storage.resize(200);
    let disk = node.disk.clone();
    let mut resized = disk.wait_resize(100).boxed();
    let after = node.resource.read_properties().await.unwrap();
    // The migration notices this, and the guest does not.
    assert_eq!(before.fixed, after.fixed);
    assert_ne!(before.storage_size, after.storage_size);
    for _ in 0..10 {
        pause(&driver).await;
        assert!((&mut resized).now_or_never().is_none());
    }
    node.migration_ended().await;
    assert_eq!(resized.await, 200);

    // After the VM has moved, the guest still knows the old size.
    let properties = node.properties();
    let content = node.release().await;
    let mut destination = Node::new(
        &driver,
        &storage,
        Some(DiskProperties {
            sector_count: 150,
            ..properties
        }),
    );
    let acquired = destination.resource.acquire_ownership(&content);
    acquired.await.unwrap();
    destination.migration_ended().await;
    assert_eq!(destination.disk.sector_count(), 150);
}
