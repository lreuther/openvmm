// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A disk whose backend can be closed and opened again while a device uses it.
//!
//! Only one node can use a disk at a time, so a live migration closes it on the source, and
//! opens it on the destination. The device does not notice this: [`DetachableDisk`] always has
//! the same properties, and keeps the results of the requests that were in progress when the
//! device stopped.
//!
//! # Requests in progress
//!
//! A device can stop while the backend executes its requests. During a migration, this crate
//! tracks them: it executes them on its own copy of the request, so they can end while nobody
//! waits for them. A write must end before the disk is closed. Otherwise, it could overwrite
//! newer data of the other node.
//!
//! The copy costs time for each request, so a VM that does not migrate does not pay for it. Its
//! requests go directly to the backend, and the disk only counts them. The tracking starts
//! before the units stop, and waits until none of the other requests is in progress.
//!
//! # Size
//!
//! The guest and the storage can have a different size, because something outside of the VM can
//! change the storage. A change that the backend reports reaches the guest, but not during a
//! migration: both nodes must provide the same disk.

#![forbid(unsafe_code)]

mod io;
mod resource;

use async_trait::async_trait;
use disk_backend::Disk;
use disk_backend::DiskError;
use disk_backend::DiskIo;
use disk_backend::UnmapBehavior;
use disk_backend_resources::DiskProperties;
use event_listener::Event;
use futures::FutureExt;
use guestmem::GuestMemory;
use inspect::Inspect;
use io::Buffer;
use io::Io;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use resource::DiskResource;
use scsi_buffers::RequestBuffers;
use slab::Slab;
use std::future::Future;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use vmcore::migration::ExternalResources;
use vmcore::migration::ResourceRegistration;
use vmcore::vm_task::VmTaskDriver;

/// Opens the backend of a disk again.
#[async_trait]
pub trait OpenDisk: Send + Sync {
    /// Opens the disk, which must exist. This never creates or formats one. If it is dropped, the
    /// disk is closed.
    async fn open(&self) -> anyhow::Result<Disk>;
}

/// The disks of a VM that can be closed. All clones refer to the same list.
#[derive(Clone, Default)]
pub struct DetachableDisks(Arc<Mutex<Vec<Weak<Shared>>>>);

impl DetachableDisks {
    /// Returns the names and the properties of all disks. A destination needs them before it
    /// can open the disks.
    pub fn properties(&self) -> Vec<(String, DiskProperties)> {
        let disks = self.0.lock();
        let disks = disks.iter().filter_map(Weak::upgrade);
        let mut properties = disks
            .map(|disk| (disk.name.clone(), disk.properties()))
            .collect::<Vec<_>>();
        properties.sort_by(|(a, _), (b, _)| a.cmp(b));
        properties
    }

    fn add(&self, disk: &Arc<Shared>) {
        let mut disks = self.0.lock();
        disks.retain(|disk| disk.strong_count() != 0);
        disks.push(Arc::downgrade(disk));
    }
}

/// Everything that a [`DetachableDisk`] needs, except for its backend.
pub struct DiskParameters<'a> {
    /// Identifies the disk on both nodes.
    pub name: String,
    /// Opens the backend again.
    pub opener: Box<dyn OpenDisk>,
    /// Runs what no device waits for.
    pub driver: VmTaskDriver,
    /// The migration finds the disk here.
    pub resources: &'a ExternalResources,
    /// A client finds the properties of the disk here.
    pub disks: &'a DetachableDisks,
    /// How long each request waits before the backend gets it. Only a test needs this, so that
    /// requests are in progress when the device stops.
    pub delay: Duration,
}

/// A disk whose backend can be closed.
pub struct DetachableDisk {
    shared: Arc<Shared>,
    _registration: ResourceRegistration,
}

struct Shared {
    name: String,
    opener: Box<dyn OpenDisk>,
    driver: VmTaskDriver,
    /// What the guest knows, except for the size.
    properties: DiskProperties,
    /// The size that the guest knows.
    sector_count: AtomicU64,
    state: Mutex<State>,
    /// The size, whether it can change, or the end of the last untracked request.
    changed: Event,
    delay: Duration,
}

struct State {
    /// `None` if the disk is closed.
    disk: Option<OpenedDisk>,
    /// The size cannot change now.
    in_migration: bool,
    /// The disk tracks each request that starts now.
    tracks_requests: bool,
    /// All tracked requests that are not complete, or whose result nobody has seen.
    requests: Slab<Arc<Io>>,
    /// The number of the other requests that are in progress.
    untracked: usize,
    /// A device has dropped an untracked request before its end. Nobody knows whether the
    /// backend still executes it.
    lost_request: bool,
}

struct OpenedDisk {
    disk: Disk,
    /// Waits for a change of the size.
    watcher: Task<()>,
}

/// A request that goes directly to the backend.
struct UntrackedRequest<'a> {
    shared: &'a Shared,
    disk: Disk,
    is_complete: bool,
}

impl UntrackedRequest<'_> {
    /// Waits for the result.
    async fn run(mut self, request: impl AsyncFnOnce(&Disk) -> io::Result) -> io::Result {
        if self.shared.delay != Duration::ZERO {
            // On the heap, so that the future of each request stays small.
            self.shared.wait_for_delay().boxed().await;
        }
        let result = request(&self.disk).await;
        self.is_complete = true;
        result
    }
}

impl Drop for UntrackedRequest<'_> {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock();
        state.untracked -= 1;
        state.lost_request |= !self.is_complete;
        if state.tracks_requests && state.untracked == 0 {
            self.shared.changed.notify(usize::MAX);
        }
    }
}

/// A device waits for this tracked request.
struct Request {
    shared: Arc<Shared>,
    io: Arc<Io>,
    key: usize,
}

impl Drop for Request {
    fn drop(&mut self) {
        if self.io.is_complete() {
            self.shared.state.lock().requests.remove(self.key);
            return;
        }
        // The device does not wait any more, but the backend still executes the request. Some
        // backends cannot stop this at all.
        let (shared, io, key) = (self.shared.clone(), self.io.clone(), self.key);
        let end = async move {
            let _ = poll_fn(|cx| io.poll_result(cx)).await;
            shared.state.lock().requests.remove(key);
        };
        self.shared
            .driver
            .spawn("abandoned-disk-request", end)
            .detach();
    }
}

impl Shared {
    fn properties(&self) -> DiskProperties {
        DiskProperties {
            sector_count: self.sector_count.load(Ordering::Relaxed),
            ..self.properties.clone()
        }
    }

    /// Lets the devices use a disk. The guest learns of the next change of `size`, which is the
    /// current size of the disk.
    fn set_disk(self: &Arc<Self>, disk: Disk, size: u64) {
        let watch = watch_size(Arc::downgrade(self), disk.clone(), size);
        let watcher = self.driver.spawn("disk-size", watch);
        let previous = (self.state.lock().disk).replace(OpenedDisk { disk, watcher });
        assert!(previous.is_none(), "the disk is open");
    }

    async fn wait_for_delay(&self) {
        PolledTimer::new(&self.driver).sleep(self.delay).await;
    }

    /// Returns the backend for a request, or `None` if the disk must track it.
    fn untracked(&self) -> Result<Option<UntrackedRequest<'_>>, DiskError> {
        let mut state = self.state.lock();
        if state.tracks_requests {
            return Ok(None);
        }
        let disk = state.disk.as_ref().ok_or_else(closed)?.disk.clone();
        state.untracked += 1;
        Ok(Some(UntrackedRequest {
            shared: self,
            disk,
            is_complete: false,
        }))
    }

    /// Runs a tracked request to its end, also if the result is dropped before.
    async fn run<F: 'static + Future<Output = io::Result> + Send>(
        self: &Arc<Self>,
        destination: Option<Arc<Buffer>>,
        request: impl FnOnce(Disk) -> F,
    ) -> io::Result {
        let request = {
            let mut state = self.state.lock();
            let disk = &state.disk.as_ref().ok_or_else(closed)?.disk;
            let request = request(disk.clone());
            let request = match self.delay {
                Duration::ZERO => request.boxed(),
                delay => {
                    let mut timer = PolledTimer::new(&self.driver);
                    async move {
                        timer.sleep(delay).await;
                        request.await
                    }
                    .boxed()
                }
            };
            let io = Arc::new(Io::new(request, destination));
            Request {
                key: state.requests.insert(io.clone()),
                shared: self.clone(),
                io,
            }
        };
        poll_fn(|cx| request.io.poll_result(cx)).await
    }

    async fn flush(self: &Arc<Self>) -> io::Result {
        if let Some(request) = self.untracked()? {
            return request.run(async |disk| disk.sync_cache().await).await;
        }
        self.run(None, async |disk: Disk| disk.sync_cache().await)
            .await
    }
}

/// No device runs while its disk is closed, so this is an internal error. The guest gets an
/// error instead of old data.
fn closed() -> DiskError {
    DiskError::Io(std::io::Error::other("the disk is closed"))
}

/// Tells the guest about a new size, which only some backends report.
async fn watch_size(shared: Weak<Shared>, disk: Disk, mut size: u64) {
    loop {
        let _ = disk.wait_resize(size).await;
        loop {
            let Some(shared) = shared.upgrade() else {
                return;
            };
            let changed = shared.changed.listen();
            if !shared.state.lock().in_migration {
                size = disk.sector_count();
                shared.sector_count.store(size, Ordering::Relaxed);
                shared.changed.notify(usize::MAX);
                break;
            }
            drop(shared);
            changed.await;
        }
    }
}

impl DetachableDisk {
    /// Returns a disk that is open. `fallback_id` is the ID of the disk if its backend has none.
    pub fn new_open(
        parameters: DiskParameters<'_>,
        disk: Disk,
        fallback_id: Option<[u8; 16]>,
    ) -> Self {
        let properties = DiskProperties {
            sector_count: disk.sector_count(),
            sector_size: disk.sector_size(),
            physical_sector_size: disk.physical_sector_size(),
            // A device treats an ID without content as a missing one, too.
            disk_id: disk.disk_id().filter(|id| *id != [0; 16]).or(fallback_id),
            read_only: disk.is_read_only(),
            force_unit_access: disk.is_fua_respected(),
            supports_unmap: disk.unmap_behavior() != UnmapBehavior::Ignored,
            optimal_unmap_sectors: disk.optimal_unmap_sectors(),
        };
        let size = properties.sector_count;
        let this = Self::new(parameters, properties, false);
        this.shared.set_disk(disk, size);
        this
    }

    /// Returns a disk that another node still uses. The migration opens it later.
    pub fn new_closed(parameters: DiskParameters<'_>, properties: DiskProperties) -> Self {
        Self::new(parameters, properties, true)
    }

    fn new(parameters: DiskParameters<'_>, properties: DiskProperties, in_migration: bool) -> Self {
        let DiskParameters {
            name,
            opener,
            driver,
            resources,
            disks,
            delay,
        } = parameters;
        let shared = Arc::new(Shared {
            name,
            opener,
            driver,
            sector_count: properties.sector_count.into(),
            properties,
            state: Mutex::new(State {
                disk: None,
                in_migration,
                tracks_requests: in_migration,
                requests: Slab::new(),
                untracked: 0,
                lost_request: false,
            }),
            changed: Event::new(),
            delay,
        });
        disks.add(&shared);
        let resource = DiskResource::new(shared.clone());
        Self {
            shared,
            _registration: resources.register(Box::new(resource)),
        }
    }
}

impl Inspect for DetachableDisk {
    fn inspect(&self, req: inspect::Request<'_>) {
        let state = self.shared.state.lock();
        req.respond()
            .field("name", &self.shared.name)
            .field("in_migration", state.in_migration)
            .field("tracks_requests", state.tracks_requests)
            .field("requests", state.requests.len() + state.untracked)
            .field("backend", state.disk.as_ref().map(|opened| &opened.disk));
    }
}

/// The guest memory of a request, for a copy of it.
fn copy(buffers: &RequestBuffers<'_>) -> (GuestMemory, Arc<Buffer>) {
    let buffer = Arc::new(Buffer::new(buffers.range()));
    (buffers.guest_memory().clone(), buffer)
}

impl DiskIo for DetachableDisk {
    fn disk_type(&self) -> &str {
        "detachable"
    }

    fn sector_count(&self) -> u64 {
        self.shared.sector_count.load(Ordering::Relaxed)
    }

    fn sector_size(&self) -> u32 {
        self.shared.properties.sector_size
    }

    fn disk_id(&self) -> Option<[u8; 16]> {
        self.shared.properties.disk_id
    }

    fn physical_sector_size(&self) -> u32 {
        self.shared.properties.physical_sector_size
    }

    fn is_fua_respected(&self) -> bool {
        self.shared.properties.force_unit_access
    }

    fn is_read_only(&self) -> bool {
        self.shared.properties.read_only
    }

    fn unmap_behavior(&self) -> UnmapBehavior {
        // No device distinguishes the other values.
        match self.shared.properties.supports_unmap {
            true => UnmapBehavior::Unspecified,
            false => UnmapBehavior::Ignored,
        }
    }

    fn optimal_unmap_sectors(&self) -> u32 {
        self.shared.properties.optimal_unmap_sectors
    }

    async fn unmap(
        &self,
        sector: u64,
        count: u64,
        block_level_only: bool,
    ) -> Result<(), DiskError> {
        if let Some(request) = self.shared.untracked()? {
            let unmap = async |disk: &Disk| disk.unmap(sector, count, block_level_only).await;
            return request.run(unmap).await;
        }
        let unmap = async move |disk: Disk| disk.unmap(sector, count, block_level_only).await;
        self.shared.run(None, unmap).await
    }

    async fn read_vectored(
        &self,
        buffers: &RequestBuffers<'_>,
        sector: u64,
    ) -> Result<(), DiskError> {
        if let Some(request) = self.shared.untracked()? {
            let read = async |disk: &Disk| disk.read_vectored(buffers, sector).await;
            return request.run(read).await;
        }
        let (memory, buffer) = copy(buffers);
        let destination = buffer.clone();
        let read = async move |disk: Disk| {
            let buffers = RequestBuffers::new(&memory, buffer.range(), true);
            disk.read_vectored(&buffers, sector).await
        };
        self.shared.run(Some(destination), read).await
    }

    async fn write_vectored(
        &self,
        buffers: &RequestBuffers<'_>,
        sector: u64,
        fua: bool,
    ) -> Result<(), DiskError> {
        if let Some(request) = self.shared.untracked()? {
            let write = async |disk: &Disk| disk.write_vectored(buffers, sector, fua).await;
            return request.run(write).await;
        }
        let (memory, buffer) = copy(buffers);
        let write = async move |disk: Disk| {
            let buffers = RequestBuffers::new(&memory, buffer.range(), false);
            disk.write_vectored(&buffers, sector, fua).await
        };
        self.shared.run(None, write).await
    }

    async fn sync_cache(&self) -> Result<(), DiskError> {
        self.shared.flush().await
    }

    async fn wait_resize(&self, sector_count: u64) -> u64 {
        loop {
            let changed = self.shared.changed.listen();
            let current = self.sector_count();
            if current != sector_count {
                return current;
            }
            changed.await;
        }
    }
}

#[cfg(test)]
mod tests;
