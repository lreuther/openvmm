// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Network backend traits and infrastructure.
//!
//! This crate defines the abstraction boundary between network
//! **frontends** (guest-facing devices) and network **backends**
//! (host-side packet I/O). The key types are:
//!
//! * [`Endpoint`] — a backend factory. One per NIC, responsible for
//!   creating [`Queue`] objects when the frontend activates the device.
//!
//! * [`Queue`] — a single TX/RX data path. Backends implement this to
//!   send and receive packets. A device may have multiple queues (RSS).
//!
//! * [`BufferAccess`] — owned by the frontend, provides access to
//!   guest memory receive buffers. Passed by `&mut` reference to every
//!   [`Queue`] method that needs it, so the frontend retains exclusive
//!   ownership and no internal locking is required.
//!
//! ## Lifecycle
//!
//! 1. The frontend creates a [`BufferAccess`] implementation and one
//!    [`QueueConfig`] per desired queue, containing a driver and the enabled
//!    receive-offload policy.
//! 2. It calls [`Endpoint::get_queues`], which returns boxed [`Queue`]
//!    objects.
//! 3. The frontend posts initial receive buffers by calling
//!    [`Queue::rx_avail`] with its [`BufferAccess`].
//! 4. The main loop polls [`Queue::poll_ready`] for backend events,
//!    then calls [`Queue::rx_poll`] / [`Queue::tx_avail`] /
//!    [`Queue::tx_poll`] to exchange packets—always passing
//!    `&mut dyn BufferAccess`.
//! 5. On shutdown, queues are dropped and [`Endpoint::stop`] is called.

#![expect(missing_docs)]
#![forbid(unsafe_code)]

pub mod loopback;
pub mod migration;
pub mod null;
pub mod quiesce;
pub mod resolve;
pub mod tests;

use async_trait::async_trait;
use event_listener::Event;
use futures::FutureExt;
use futures::StreamExt;
use futures::TryFutureExt;
use futures::lock::Mutex;
use futures_concurrency::future::Race;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use inspect::InspectMut;
use inspect_counters::Counter;
use mesh::rpc::Rpc;
use mesh::rpc::RpcSend;
use null::NullEndpoint;
use pal_async::driver::Driver;
use std::future::pending;
use std::sync::Arc;
use std::sync::Weak;
use std::task::Context;
use std::task::Poll;
use thiserror::Error;
use vmcore::migration::ResourceRegistration;

pub use net_backend_core::*;

/// Per-queue configuration passed to [`Endpoint::get_queues`].
///
/// The enabled receive-offload policy is device-wide and must be identical for
/// every queue in the same queue set. Receive buffers are posted separately via
/// [`Queue::rx_avail`] after queue creation.
pub struct QueueConfig {
    pub driver: Box<dyn Driver>,
    /// Receive offloads enabled by the frontend after capability negotiation.
    pub enabled_rx_offloads: RxOffloadSupport,
}

/// A network endpoint — the backend side of a NIC.
///
/// An endpoint is a factory for [`Queue`] objects. It represents a
/// connection to some packet transport (TAP device, hardware NIC,
/// user-space network stack, etc.) and can create one or more queues
/// for parallel TX/RX processing.
///
/// Frontends (e.g. `virtio_net`, `netvsp`, `gdma`) own the endpoint
/// and call [`get_queues`](Endpoint::get_queues) when the guest
/// activates the NIC.
#[async_trait]
pub trait Endpoint: Send + Sync + InspectMut {
    /// Returns an informational endpoint type.
    fn endpoint_type(&self) -> &'static str;

    /// Initializes the queues associated with the endpoint.
    async fn get_queues(
        &mut self,
        config: Vec<QueueConfig>,
        rss: Option<&RssConfig<'_>>,
        queues: &mut Vec<Box<dyn Queue>>,
    ) -> anyhow::Result<()>;

    /// Stops the endpoint.
    ///
    /// All queues returned via `get_queues` must have been dropped.
    async fn stop(&mut self);

    /// Whether the endpoint completes buffers in the order they were made
    /// available (RX buffers returned from `rx_poll`, and TX packets completed,
    /// in available-ring order).
    fn is_ordered(&self) -> bool;

    /// Specifies the supported set of transmit offloads.
    fn tx_offload_support(&self) -> TxOffloadSupport {
        TxOffloadSupport::default()
    }

    /// Specifies parameters related to supporting multiple queues.
    fn multiqueue_support(&self) -> MultiQueueSupport {
        MultiQueueSupport {
            max_queues: 1,
            indirection_table_size: 0,
        }
    }

    /// If true, transmits are guaranteed to complete quickly. This is used to
    /// allow eliding tx notifications from the guest when there are already
    /// some tx packets in flight.
    fn tx_fast_completions(&self) -> bool {
        false
    }

    /// If true, every queue created by this endpoint supports quiesce, so
    /// [`Queue::supports_quiesce`] returns `Some`. Frontends can check this
    /// before they stop any queue. The value must not change for the lifetime
    /// of the endpoint.
    fn supports_queue_quiesce(&self) -> bool {
        false
    }

    /// Sets the current data path for packet flow (e.g. via vmbus synthnic or through virtual function).
    /// This is only supported for endpoints that pair with an accelerated device.
    async fn set_data_path_to_guest_vf(&self, _use_vf: bool) -> anyhow::Result<()> {
        Err(anyhow::Error::msg("Unsupported in current endpoint"))
    }

    async fn get_data_path_to_guest_vf(&self) -> anyhow::Result<bool> {
        Err(anyhow::Error::msg("Unsupported in current endpoint"))
    }

    /// On completion, the return value indicates the specific endpoint action to take.
    async fn wait_for_endpoint_action(&mut self) -> EndpointAction {
        pending().await
    }

    /// Link speed in bps.
    fn link_speed(&self) -> u64 {
        // Reporting a reasonable default value (10Gbps) here that the individual endpoints
        // can overwrite.
        10 * 1000 * 1000 * 1000
    }
}

#[derive(Error, Debug)]
pub enum TxError {
    #[error("error requiring queue restart. {0}")]
    TryRestart(#[source] anyhow::Error),
    #[error("unrecoverable error. {0}")]
    Fatal(#[source] anyhow::Error),
}
pub trait BackendQueueStats {
    fn rx_errors(&self) -> Counter;
    fn tx_errors(&self) -> Counter;
    fn rx_packets(&self) -> Counter;
    fn tx_packets(&self) -> Counter;
    fn tx_vlan_packets(&self) -> Counter {
        Counter::new()
    }
    fn rx_vlan_packets(&self) -> Counter {
        Counter::new()
    }
}

/// A single TX/RX data path for sending and receiving network packets.
///
/// Created by [`Endpoint::get_queues`] and driven by the frontend in
/// a poll loop. Every method that touches receive buffers takes
/// `pool: &mut dyn BufferAccess` so the frontend retains ownership
/// of guest memory state.
///
/// Typical poll loop:
/// ```text
/// loop {
///     poll_ready(cx, pool)  // wait for backend events
///     rx_poll(pool, ..)     // drain completed receives
///     tx_avail(pool, ..)    // post guest TX packets
///     tx_poll(pool, ..)     // drain TX completions
/// }
/// ```
#[async_trait]
pub trait Queue: Send + InspectMut {
    /// Updates the queue's target VP.
    async fn update_target_vp(&mut self, target_vp: u32) {
        let _ = target_vp;
    }

    /// Polls the queue for readiness.
    fn poll_ready(&mut self, cx: &mut Context<'_>, pool: &mut dyn BufferAccess) -> Poll<()>;

    /// Makes receive buffers available for use by the device.
    fn rx_avail(&mut self, pool: &mut dyn BufferAccess, done: &[RxId]);

    /// Polls the device for receives.
    fn rx_poll(
        &mut self,
        pool: &mut dyn BufferAccess,
        packets: &mut [RxId],
    ) -> anyhow::Result<usize>;

    /// Posts transmits to the device.
    ///
    /// Returns `Ok(false)` if the segments will complete asynchronously.
    fn tx_avail(
        &mut self,
        pool: &mut dyn BufferAccess,
        segments: &[TxSegment],
    ) -> anyhow::Result<(bool, usize)>;

    /// Polls the device for transmit completions.
    fn tx_poll(&mut self, pool: &mut dyn BufferAccess, done: &mut [TxId])
    -> Result<usize, TxError>;

    /// Sends a complete Ethernet frame of the host to the network, as if the guest had sent
    /// it. The frontend and the guest do not learn of it.
    ///
    /// The frame can get lost, for example because the network is busy.
    fn send_host_frame(&mut self, frame: &[u8]) -> anyhow::Result<()> {
        let _ = frame;
        anyhow::bail!("the network backend cannot send frames of the host")
    }

    /// Returns the queue's quiesce support, if any.
    ///
    /// Must return `Some` if the endpoint that created this queue returns
    /// `true` from [`Endpoint::supports_queue_quiesce`]. Frontends quiesce a
    /// queue through [`quiesce::QuiescedQueue`].
    fn supports_quiesce(&mut self) -> Option<&mut dyn quiesce::QueueQuiesce> {
        None
    }

    /// Get queue statistics
    fn queue_stats(&self) -> Option<&dyn BackendQueueStats> {
        None // Default implementation - not all queues implement stats
    }
}

/// Frontend-owned access to guest receive buffers.
///
/// Each frontend implements this trait to map [`RxId`] values to
/// guest memory regions. The backend writes received packet data
/// and metadata through these methods.
///
/// The frontend owns the `BufferAccess` and passes `&mut` references
/// to [`Queue`] methods. This means no `Arc`/`Mutex` is needed
/// between the frontend and backend for buffer access—the borrow
/// checker enforces exclusive access statically.
pub trait BufferAccess: Send {
    /// The associated guest memory accessor.
    fn guest_memory(&self) -> &GuestMemory;

    /// Writes data to the specified buffer.
    fn write_data(&mut self, id: RxId, data: &[u8]);

    /// Appends the guest address segments for the specified buffer to `buf`.
    ///
    /// Callers must clear `buf` before calling if they do not want segments
    /// from a previous call to be retained.
    fn push_guest_addresses(&self, id: RxId, buf: &mut Vec<RxBufferSegment>);

    /// The capacity of the specified buffer in bytes.
    fn capacity(&self, id: RxId) -> u32;

    /// Sets the packet metadata for the receive.
    fn write_header(&mut self, id: RxId, metadata: &RxMetadata);

    /// Writes the packet header and data in a single call.
    fn write_packet(&mut self, id: RxId, metadata: &RxMetadata, data: &[u8]) {
        self.write_data(id, data);
        self.write_header(id, metadata);
    }

    /// Writes the packet header and a payload composed of multiple
    /// discontiguous segments, in order, as a single logical packet.
    ///
    /// This allows callers to hand off a frame whose bytes are not contiguous
    /// in memory (for example, an Ethernet/IP/TCP header followed by payload
    /// that wraps a ring buffer) without first linearizing it into a scratch
    /// buffer.
    ///
    /// The default implementation copies the segments into a temporary
    /// contiguous buffer and forwards to [`BufferAccess::write_packet`].
    /// Backends that write directly into guest memory should override this to
    /// write each segment at its running offset and avoid the copy.
    fn write_packet_segments(&mut self, id: RxId, metadata: &RxMetadata, segments: &[&[u8]]) {
        if let [segment] = segments {
            self.write_packet(id, metadata, segment);
            return;
        }
        let total = segments.iter().map(|s| s.len()).sum();
        let mut data = Vec::with_capacity(total);
        for segment in segments {
            data.extend_from_slice(segment);
        }
        self.write_packet(id, metadata, &data);
    }
}

/// Linearizes the next packet in a list of segments, returning the buffer data
/// and advancing the segment list.
pub fn linearize(
    pool: &dyn BufferAccess,
    segments: &mut &[TxSegment],
) -> Result<Vec<u8>, GuestMemoryError> {
    let (head, this, rest) = next_packet(segments);
    let mut v = vec![0; head.len as usize];
    let mut offset = 0;
    let mem = pool.guest_memory();
    for segment in this {
        let dest = &mut v[offset..offset + segment.len as usize];
        mem.read_at(segment.gpa, dest)?;
        offset += segment.len as usize;
    }
    assert_eq!(v.len(), offset);
    *segments = rest;
    Ok(v)
}

enum DisconnectableEndpointUpdate {
    EndpointConnected(Box<dyn Endpoint>),
    EndpointDisconnected(Rpc<(), Option<Box<dyn Endpoint>>>),
}

/// What a [`DisconnectableEndpoint`] and its control share.
struct DisconnectableBackend {
    endpoint: Option<Box<dyn Endpoint>>,
    null_endpoint: Box<dyn Endpoint>,
    receive_update: mesh::Receiver<DisconnectableEndpointUpdate>,
}

impl DisconnectableBackend {
    fn current(&self) -> &dyn Endpoint {
        self.endpoint
            .as_ref()
            .unwrap_or(&self.null_endpoint)
            .as_ref()
    }

    fn current_mut(&mut self) -> &mut dyn Endpoint {
        self.endpoint
            .as_mut()
            .unwrap_or(&mut self.null_endpoint)
            .as_mut()
    }
}

pub struct DisconnectableEndpointControl {
    send_update: mesh::Sender<DisconnectableEndpointUpdate>,
    is_ordered: Option<bool>,
    /// A device that runs holds the lock while it waits for an action of the endpoint.
    backend: Weak<Mutex<DisconnectableBackend>>,
    /// Only for [`DisconnectableEndpoint::with_properties`].
    queues: Option<Arc<DisconnectableQueues>>,
}

impl DisconnectableEndpointControl {
    pub fn connect(&mut self, endpoint: Box<dyn Endpoint>) -> anyhow::Result<()> {
        let new_is_ordered = endpoint.is_ordered();
        if let Some(is_ordered) = self.is_ordered {
            anyhow::ensure!(
                !is_ordered || new_is_ordered,
                "network endpoint cannot be reattached as unordered after being ordered"
            );
        } else {
            self.is_ordered = Some(new_is_ordered);
        }
        self.send_update
            .send(DisconnectableEndpointUpdate::EndpointConnected(endpoint));
        Ok(())
    }

    pub async fn disconnect(&mut self) -> anyhow::Result<Option<Box<dyn Endpoint>>> {
        self.send_update
            .call(DisconnectableEndpointUpdate::EndpointDisconnected, ())
            .map_err(anyhow::Error::from)
            .await
    }

    /// Disconnects and stops the endpoint of a device that is stopped. In contrast to
    /// [`Self::disconnect`], the device does not take part in this. It keeps its queues, which
    /// lose all packets until the next [`Self::connect`].
    ///
    /// Panics unless [`DisconnectableEndpoint::with_properties`] has created the endpoint.
    pub async fn disconnect_stopped(&mut self) {
        let queues = self.queues();
        let Some(backend) = self.backend.upgrade() else {
            // The device is gone, together with its endpoint.
            return;
        };
        let mut backend = backend.lock().await;
        // The device might not know the latest endpoint yet.
        while let Ok(update) = backend.receive_update.try_recv() {
            match update {
                DisconnectableEndpointUpdate::EndpointConnected(endpoint) => {
                    backend.endpoint = Some(endpoint);
                }
                DisconnectableEndpointUpdate::EndpointDisconnected(rpc) => {
                    rpc.complete(backend.endpoint.take());
                }
            }
        }
        for slot in queues.current() {
            let queue = slot.lock().take();
            drop(queue);
        }
        if let Some(mut endpoint) = backend.endpoint.take() {
            endpoint.stop().await;
        }
    }

    fn queues(&self) -> &Arc<DisconnectableQueues> {
        let queues = self.queues.as_ref();
        queues.expect("the queues cannot be disconnected from their device")
    }
}

/// What a device can ask an endpoint for at any time.
#[derive(Clone)]
pub struct EndpointProperties {
    is_ordered: bool,
    tx_offload_support: TxOffloadSupport,
    multiqueue_support: MultiQueueSupport,
    tx_fast_completions: bool,
    link_speed: u64,
}

impl EndpointProperties {
    pub fn new(endpoint: &dyn Endpoint) -> Self {
        Self {
            is_ordered: endpoint.is_ordered(),
            tx_offload_support: endpoint.tx_offload_support(),
            multiqueue_support: endpoint.multiqueue_support(),
            tx_fast_completions: endpoint.tx_fast_completions(),
            link_speed: endpoint.link_speed(),
        }
    }
}

pub struct DisconnectableEndpoint {
    backend: Arc<Mutex<DisconnectableBackend>>,
    cached_state: Option<EndpointProperties>,
    notify_disconnect_complete: Option<(
        Rpc<(), Option<Box<dyn Endpoint>>>,
        Option<Box<dyn Endpoint>>,
    )>,
    /// Only if the control can disconnect the queues from a stopped device.
    queues: Option<Arc<DisconnectableQueues>>,
    /// Only if a migration can move the endpoint.
    _registration: Option<ResourceRegistration>,
}

impl InspectMut for DisconnectableEndpoint {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        // The control only holds the lock while the device is stopped.
        if let Some(mut backend) = self.backend.try_lock() {
            backend.current_mut().inspect_mut(req)
        }
    }
}

impl DisconnectableEndpoint {
    pub fn new() -> (Self, DisconnectableEndpointControl) {
        Self::create(None, None)
    }

    /// Returns an endpoint that a device can use before the first
    /// [`DisconnectableEndpointControl::connect`]. The control can also disconnect it while the
    /// device is stopped, so each queue has a lock.
    pub fn with_properties(
        properties: EndpointProperties,
    ) -> (Self, DisconnectableEndpointControl) {
        Self::create(Some(properties), Some(Arc::default()))
    }

    fn create(
        cached_state: Option<EndpointProperties>,
        queues: Option<Arc<DisconnectableQueues>>,
    ) -> (Self, DisconnectableEndpointControl) {
        let (send_update, receive_update) = mesh::channel();
        let backend = Arc::new(Mutex::new(DisconnectableBackend {
            endpoint: None,
            null_endpoint: Box::new(NullEndpoint::new()),
            receive_update,
        }));
        let control = DisconnectableEndpointControl {
            send_update,
            is_ordered: cached_state.as_ref().map(|state| state.is_ordered),
            backend: Arc::downgrade(&backend),
            queues: queues.clone(),
        };
        let endpoint = Self {
            backend,
            cached_state,
            notify_disconnect_complete: None,
            queues,
            _registration: None,
        };
        (endpoint, control)
    }

    fn update(
        &mut self,
        backend: &mut DisconnectableBackend,
        update: DisconnectableEndpointUpdate,
    ) {
        match update {
            DisconnectableEndpointUpdate::EndpointConnected(endpoint) => {
                let mut state = EndpointProperties::new(&*endpoint);
                let old_endpoint = backend.endpoint.replace(endpoint);
                assert!(old_endpoint.is_none());
                if let Some(prev) = &self.cached_state {
                    assert!(
                        !prev.is_ordered || state.is_ordered,
                        "network endpoint reattached as unordered after being ordered"
                    );
                    state.is_ordered = prev.is_ordered;
                }
                self.cached_state = Some(state);
            }
            DisconnectableEndpointUpdate::EndpointDisconnected(rpc) => {
                let old_endpoint = backend.endpoint.take();
                // Wait until the next call into this function to notify the
                // caller that the operation has completed. This makes it more
                // likely that the endpoint is no longer referenced (old queues
                // have been disposed, etc.).
                self.notify_disconnect_complete = Some((rpc, old_endpoint));
            }
        }
    }

    fn properties(&self) -> &EndpointProperties {
        self.cached_state
            .as_ref()
            .expect("Endpoint needs connected at least once before use")
    }
}

#[async_trait]
impl Endpoint for DisconnectableEndpoint {
    fn endpoint_type(&self) -> &'static str {
        let backend = self.backend.try_lock();
        backend.map_or("disconnected", |backend| backend.current().endpoint_type())
    }

    async fn get_queues(
        &mut self,
        config: Vec<QueueConfig>,
        rss: Option<&RssConfig<'_>>,
        queues: &mut Vec<Box<dyn Queue>>,
    ) -> anyhow::Result<()> {
        let backend = self.backend.clone();
        let mut backend = backend.lock().await;
        let Some(shared) = self.queues.clone() else {
            return backend.current_mut().get_queues(config, rss, queues).await;
        };
        // The device gets the queues of the latest endpoint now, so it needs no restart for it.
        while let Ok(update) = backend.receive_update.try_recv() {
            self.update(&mut backend, update);
        }
        let mut slots = Vec::new();
        slots.resize_with(config.len(), Arc::<QueueSlot>::default);
        if let Some(endpoint) = &mut backend.endpoint {
            let mut connected = Vec::new();
            endpoint.get_queues(config, rss, &mut connected).await?;
            assert_eq!(connected.len(), slots.len());
            for (slot, queue) in slots.iter().zip(connected) {
                *slot.lock() = Some(queue);
            }
        }
        *shared.slots.lock() = slots.iter().map(Arc::downgrade).collect();
        shared.changed.notify(usize::MAX);
        let slots = slots.into_iter();
        queues.extend(slots.map(|slot| Box::new(DisconnectableQueue { slot }) as Box<dyn Queue>));
        Ok(())
    }

    async fn stop(&mut self) {
        self.backend.lock().await.current_mut().stop().await
    }

    fn is_ordered(&self) -> bool {
        self.properties().is_ordered
    }

    fn tx_offload_support(&self) -> TxOffloadSupport {
        self.properties().tx_offload_support
    }

    fn multiqueue_support(&self) -> MultiQueueSupport {
        self.properties().multiqueue_support
    }

    fn tx_fast_completions(&self) -> bool {
        self.properties().tx_fast_completions
    }

    fn supports_queue_quiesce(&self) -> bool {
        // The connected endpoint can be replaced at any time, including by the
        // null endpoint, so quiesce support can't be promised for future queues.
        false
    }

    async fn set_data_path_to_guest_vf(&self, use_vf: bool) -> anyhow::Result<()> {
        let backend = self.backend.lock().await;
        backend.current().set_data_path_to_guest_vf(use_vf).await
    }

    async fn get_data_path_to_guest_vf(&self) -> anyhow::Result<bool> {
        let backend = self.backend.lock().await;
        backend.current().get_data_path_to_guest_vf().await
    }

    async fn wait_for_endpoint_action(&mut self) -> EndpointAction {
        // If the previous message disconnected the endpoint, notify the caller
        // that the operation has completed, returning the old endpoint.
        if let Some((rpc, old_endpoint)) = self.notify_disconnect_complete.take() {
            rpc.handle(async |_| old_endpoint).await;
        }

        enum Message {
            DisconnectableEndpointUpdate(DisconnectableEndpointUpdate),
            UpdateFromEndpoint(EndpointAction),
        }
        let backend = self.backend.clone();
        let mut backend = backend.lock().await;
        loop {
            let DisconnectableBackend {
                endpoint,
                null_endpoint,
                receive_update,
            } = &mut *backend;
            let update = async {
                match receive_update.next().await {
                    Some(m) => Message::DisconnectableEndpointUpdate(m),
                    None => {
                        pending::<()>().await;
                        unreachable!()
                    }
                }
            };
            let ep_update = endpoint
                .as_mut()
                .unwrap_or(null_endpoint)
                .wait_for_endpoint_action()
                .map(Message::UpdateFromEndpoint);
            let m = (update, ep_update).race().await;
            match m {
                Message::DisconnectableEndpointUpdate(update) => {
                    self.update(&mut backend, update);
                    // A device without queues asks for them when it needs them.
                    if (self.queues.as_ref()).is_none_or(|queues| !queues.current().is_empty()) {
                        return EndpointAction::RestartRequired;
                    }
                }
                Message::UpdateFromEndpoint(update) => return update,
            }
        }
    }

    fn link_speed(&self) -> u64 {
        self.properties().link_speed
    }
}

/// The queues of a device whose endpoint can be disconnected while it is stopped.
#[derive(Default)]
struct DisconnectableQueues {
    /// The current ones. The device drops them before it gets new ones.
    slots: parking_lot::Mutex<Vec<Weak<QueueSlot>>>,
    /// The device has new queues.
    changed: Event,
}

/// The queue of the connected endpoint.
type QueueSlot = parking_lot::Mutex<Option<Box<dyn Queue>>>;

impl DisconnectableQueues {
    fn current(&self) -> Vec<Arc<QueueSlot>> {
        self.slots.lock().iter().filter_map(Weak::upgrade).collect()
    }

    /// Sends a frame of the host as soon as the device uses a connected endpoint.
    async fn send_host_frame(&self, frame: &[u8]) -> anyhow::Result<()> {
        loop {
            let changed = self.changed.listen();
            for slot in self.current() {
                if let Some(queue) = slot.lock().as_mut() {
                    return queue.send_host_frame(frame);
                }
            }
            changed.await;
        }
    }
}

/// A queue that receives nothing and drops what the guest sends while it is disconnected.
///
/// It does not forward the statistics of the queue, its support for quiesce, or its target
/// processor. The endpoints that a migration can move do not use them.
struct DisconnectableQueue {
    slot: Arc<QueueSlot>,
}

impl Drop for DisconnectableQueue {
    fn drop(&mut self) {
        // Somebody else can still refer to the slot. An endpoint must not stop before its queue
        // is gone.
        let queue = self.slot.lock().take();
        drop(queue);
    }
}

impl InspectMut for DisconnectableQueue {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        match self.slot.lock().as_mut() {
            Some(queue) => queue.inspect_mut(req),
            None => req.value("disconnected"),
        }
    }
}

impl Queue for DisconnectableQueue {
    fn poll_ready(&mut self, cx: &mut Context<'_>, pool: &mut dyn BufferAccess) -> Poll<()> {
        match self.slot.lock().as_mut() {
            Some(queue) => queue.poll_ready(cx, pool),
            None => Poll::Pending,
        }
    }

    fn rx_avail(&mut self, pool: &mut dyn BufferAccess, done: &[RxId]) {
        // The next queues get all free buffers again.
        if let Some(queue) = self.slot.lock().as_mut() {
            queue.rx_avail(pool, done);
        }
    }

    fn rx_poll(
        &mut self,
        pool: &mut dyn BufferAccess,
        packets: &mut [RxId],
    ) -> anyhow::Result<usize> {
        match self.slot.lock().as_mut() {
            Some(queue) => queue.rx_poll(pool, packets),
            None => Ok(0),
        }
    }

    fn tx_avail(
        &mut self,
        pool: &mut dyn BufferAccess,
        segments: &[TxSegment],
    ) -> anyhow::Result<(bool, usize)> {
        match self.slot.lock().as_mut() {
            Some(queue) => queue.tx_avail(pool, segments),
            None => Ok((true, segments.len())),
        }
    }

    fn tx_poll(
        &mut self,
        pool: &mut dyn BufferAccess,
        done: &mut [TxId],
    ) -> Result<usize, TxError> {
        match self.slot.lock().as_mut() {
            Some(queue) => queue.tx_poll(pool, done),
            None => Ok(0),
        }
    }

    fn send_host_frame(&mut self, frame: &[u8]) -> anyhow::Result<()> {
        match self.slot.lock().as_mut() {
            Some(queue) => queue.send_host_frame(frame),
            None => anyhow::bail!("the network endpoint is disconnected"),
        }
    }
}

#[cfg(test)]
mod disconnectable_endpoint_tests {
    use super::*;
    use pal_async::async_test;
    use test_with_tracing::test;

    #[derive(InspectMut)]
    struct TestEndpoint {
        is_ordered: bool,
    }

    #[async_trait]
    impl Endpoint for TestEndpoint {
        fn endpoint_type(&self) -> &'static str {
            "test"
        }

        async fn get_queues(
            &mut self,
            _config: Vec<QueueConfig>,
            _rss: Option<&RssConfig<'_>>,
            _queues: &mut Vec<Box<dyn Queue>>,
        ) -> anyhow::Result<()> {
            unreachable!()
        }

        async fn stop(&mut self) {
            unreachable!()
        }

        fn is_ordered(&self) -> bool {
            self.is_ordered
        }
    }

    #[test]
    fn connect_pins_endpoint_ordering() {
        let (_endpoint, mut control) = DisconnectableEndpoint::new();
        control
            .connect(Box::new(TestEndpoint { is_ordered: true }))
            .unwrap();

        let err = control
            .connect(Box::new(TestEndpoint { is_ordered: false }))
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "network endpoint cannot be reattached as unordered after being ordered"
        );

        let (_endpoint, mut control) = DisconnectableEndpoint::new();
        control
            .connect(Box::new(TestEndpoint { is_ordered: false }))
            .unwrap();
        control
            .connect(Box::new(TestEndpoint { is_ordered: true }))
            .unwrap();
    }

    /// Whoever waits for the end of an endpoint must not wait forever.
    #[async_test]
    async fn control_notices_that_the_endpoint_is_gone() {
        let (endpoint, mut control) = DisconnectableEndpoint::new();
        drop(endpoint);
        assert!(control.disconnect().await.is_err());
    }
}
