// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The running backend.

use crate::Endpoint;
use crate::LoopbackConfig;
use crate::PlacementEndpoint;
use crate::link::Link;
use crate::link::WireFrame;
use crate::placement::HeldFrame;
use crate::placement::PendingUnit;
use crate::placement::Permits;
use crate::placement::Placement;
use crate::placement::PlacementLink;
use async_trait::async_trait;
use guestmem::GuestMemory;
use inspect::Inspect;
use migration_transport::ChannelId;
use migration_transport::GuestRange;
use migration_transport::ProtocolError;
use migration_transport::backend::BackendContext;
use migration_transport::backend::BackendError;
use migration_transport::backend::BackendIo;
use migration_transport::backend::BackendSink;
use migration_transport::backend::ChannelBinding;
use migration_transport::backend::ChannelCut;
use migration_transport::backend::CompletionKind;
use migration_transport::backend::CompletionToken;
use migration_transport::backend::ConnectionCounters;
use migration_transport::backend::ConnectionStats;
use migration_transport::backend::ControlReservation;
use migration_transport::backend::CutScope;
use migration_transport::backend::InboundFrame;
use migration_transport::backend::InboundPayload;
use migration_transport::backend::InboundTarget;
use migration_transport::backend::OutboundFrame;
use migration_transport::backend::PeerReceive;
use migration_transport::backend::Piece;
use migration_transport::backend::SendPermit;
use migration_transport::buffer::BufferMemory;
use migration_transport::buffer::FixedMemory;
use migration_transport::buffer::FixedRegion;
use migration_transport::buffer::HeapMemory;
use migration_transport::send_queue::SendQueue;
use migration_transport::send_queue::SendQueueConfig;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use pal_async::task::Spawn;
use pal_async::task::Task;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::task::Poll;
use zerocopy::IntoBytes;

pub(crate) struct LoopbackIo {
    shared: Arc<Shared>,
    endpoint: Endpoint,
    tasks: futures::lock::Mutex<Tasks>,
}

struct Shared {
    queue: SendQueue,
    sink: Arc<dyn BackendSink>,
    queue_sink: Arc<QueueSink>,
    placement: Option<PlacementState>,
    guest_memory: Option<GuestMemory>,
    io_chunk: u64,
    counters: Vec<ConnectionCounters>,
    close_expected: AtomicBool,
    failed: AtomicBool,
}

#[derive(Default)]
struct Tasks {
    writers: Vec<Task<()>>,
    readers: Vec<Task<()>>,
    placer: Option<Task<()>>,
}

/// The state of a backend with a [`PlacementProfile`](crate::PlacementProfile).
struct PlacementState {
    endpoint: PlacementEndpoint,
    memory: FixedMemory,
    /// The permits for placements.
    permits: Arc<Permits>,
    max_placements: u32,
    /// Held while a frame is submitted.
    order: Mutex<()>,
}

/// A frame for a connection, and guest memory to place with its number.
type Prepared = (Option<WireFrame>, Option<(u64, Vec<(GuestRange, Vec<u8>)>)>);

fn channel_of(token: &CompletionToken) -> Option<ChannelId> {
    match *token {
        CompletionToken::Control => None,
        CompletionToken::Message { channel, .. }
        | CompletionToken::Terminal { channel }
        | CompletionToken::Placement { channel, .. } => Some(channel),
    }
}

/// Passes the events of the queue on. A frame that is dropped does not hold up
/// later frames.
struct QueueSink {
    sink: Arc<dyn BackendSink>,
    placement: Option<(Arc<PlacementLink>, Arc<Permits>)>,
    /// The placements in progress.
    ids: Mutex<HashMap<CompletionToken, u64>>,
}

impl BackendSink for QueueSink {
    fn inbound_target(
        &self,
        connection: u32,
        header: &FrameHeader,
        extensions: &ExtensionBytes,
    ) -> Result<InboundTarget, ProtocolError> {
        self.sink.inbound_target(connection, header, extensions)
    }

    fn inbound(&self, connection: u32, frame: InboundFrame) -> Result<(), ProtocolError> {
        self.sink.inbound(connection, frame)
    }

    fn on_wire(&self, token: CompletionToken) {
        self.sink.on_wire(token);
    }

    fn completed(
        &self,
        token: CompletionToken,
        kind: CompletionKind,
        result: Result<(), BackendError>,
    ) {
        let id = self.ids.lock().remove(&token);
        if let Some((id, (link, permits))) = id.zip(self.placement.as_ref()) {
            link.finish(id);
            if let CompletionToken::Placement { channel, .. } = token
                && result.is_ok()
            {
                permits.release(channel);
            }
        }
        self.sink.completed(token, kind, result);
    }

    fn closed(&self, connection: u32) {
        self.sink.closed(connection);
    }

    fn failed(&self, error: BackendError) {
        self.sink.failed(error);
    }
}

impl LoopbackIo {
    pub fn start(
        config: LoopbackConfig,
        endpoint: Endpoint,
        context: BackendContext,
    ) -> Result<Self, BackendError> {
        let placement = match endpoint.placement.clone().zip(config.placement) {
            None => None,
            Some((endpoint, profile)) => Some(PlacementState {
                endpoint,
                memory: FixedMemory::new(&context.buffer_reservations)?,
                permits: Default::default(),
                max_placements: profile.max_placements,
                order: Mutex::new(()),
            }),
        };
        let queue_sink = Arc::new(QueueSink {
            sink: context.sink.clone(),
            placement: placement.as_ref().map(|placement| {
                (
                    placement.endpoint.outgoing.clone(),
                    placement.permits.clone(),
                )
            }),
            ids: Mutex::default(),
        });
        let shared = Arc::new(Shared {
            queue: SendQueue::new(
                SendQueueConfig {
                    connections: config.connections,
                    connection_policy: config.connection_policy,
                    control_burst: context.limits.control_burst,
                    coalescing_limit: context.limits.coalescing_limit,
                },
                queue_sink.clone(),
            ),
            sink: context.sink.clone(),
            queue_sink,
            placement,
            guest_memory: context.guest_memory.clone(),
            io_chunk: context.limits.io_chunk.into(),
            counters: (0..config.connections)
                .map(|_| Default::default())
                .collect(),
            close_expected: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        });
        let mut tasks = Tasks::default();
        for connection in 0..config.connections {
            let driver = context.connection_driver(connection);
            let index = connection as usize;
            let jitter = config
                .jitter_seed
                .map(|seed| Jitter(seed.wrapping_add(connection.into()) | 1));
            tasks.writers.push(driver.spawn("loopback-writer", {
                let (shared, link) = (shared.clone(), endpoint.outgoing[index].clone());
                async move { shared.run_writer(connection, &link).await }
            }));
            tasks.readers.push(driver.spawn("loopback-reader", {
                let (shared, link) = (shared.clone(), endpoint.incoming[index].clone());
                async move { shared.run_reader(connection, &link, jitter).await }
            }));
        }
        if let Some(placement) = &shared.placement {
            let link = placement.endpoint.incoming.clone();
            let shared = shared.clone();
            let run = async move {
                let place = async {
                    if let Err(error) = link.run(shared.guest_memory.as_ref()).await {
                        shared.fail(error);
                    }
                };
                let deliver = async {
                    while let Some(held) = link.next_held().await {
                        if let Err(error) = shared.sink.inbound(held.connection, held.frame) {
                            return shared.fail(error.into());
                        }
                    }
                };
                futures::join!(place, deliver);
            };
            tasks.placer = Some(context.control_driver.spawn("loopback-placer", run));
        }
        Ok(Self {
            shared,
            endpoint,
            tasks: futures::lock::Mutex::new(tasks),
        })
    }
}

/// Runs the current task again after the other tasks that are ready.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// A sequence of pseudo-random delays.
struct Jitter(u64);

impl Jitter {
    async fn delay(&mut self) {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        for _ in 0..self.0 % 32 {
            yield_now().await;
        }
    }
}

impl Shared {
    fn fail(&self, error: BackendError) {
        if !self.failed.swap(true, Ordering::Relaxed) {
            self.sink.failed(error);
        }
    }

    async fn run_writer(&self, connection: u32, link: &Link) {
        let counters = &self.counters[connection as usize];
        while let Some(unit) = self.queue.next(connection).await {
            let frames = unit.frames().iter().map(|frame| self.wire_frame(frame));
            let frames: Vec<_> = match frames.collect() {
                Ok(frames) => frames,
                Err(error) => return self.fail(error),
            };
            // The placements hold references, so the unit completes after them.
            let pending = PendingUnit::new(unit);
            for (wire, placed) in frames {
                if let Some((id, content)) = placed {
                    let len = content.iter().map(|(range, _)| range.len);
                    counters.bytes_sent.add(len.sum());
                    let unit = pending.clone();
                    self.placement()
                        .endpoint
                        .outgoing
                        .send(Placement { id, content, unit });
                }
                if let Some(wire) = wire {
                    let len = wire.len();
                    counters.is_blocked.store(true, Ordering::Relaxed);
                    let result = link.send(wire, self.io_chunk).await;
                    counters.is_blocked.store(false, Ordering::Relaxed);
                    if result.is_err() {
                        return self.fail(BackendError::ConnectionClosed(connection));
                    }
                    counters.bytes_sent.add(len);
                    counters.frames_sent.increment();
                }
            }
            pending.done();
            // Let other connections take frames, as if this one was busy.
            yield_now().await;
        }
    }

    fn placement(&self) -> &PlacementState {
        let placement = self.placement.as_ref();
        placement.expect("the core respects the capabilities")
    }

    fn read_guest(&self, range: &GuestRange) -> Result<Vec<u8>, BackendError> {
        let memory = self.guest_memory.as_ref();
        let memory = memory.ok_or(BackendError::Unsupported("guest memory"))?;
        let mut content = vec![0; range.len as usize];
        memory.read_at(range.gpa, &mut content)?;
        Ok(content)
    }

    /// Returns the frame for the connection, if there is one, and the guest
    /// memory to place.
    fn wire_frame(&self, frame: &OutboundFrame) -> Result<Prepared, BackendError> {
        let mut payload = Vec::with_capacity(frame.header.payload_len.get() as usize);
        let mut placed = Vec::new();
        for piece in &frame.pieces {
            match piece {
                Piece::Buffer { buffer, range } => {
                    payload.extend_from_slice(&frame.buffers[*buffer][range.clone()]);
                }
                Piece::Guest(range) if frame.placement => {
                    placed.push((*range, self.read_guest(range)?));
                }
                Piece::Guest(range) => payload.extend(self.read_guest(range)?),
                Piece::Status(status) => payload.extend_from_slice(status),
            }
        }
        assert_eq!(payload.len(), frame.header.payload_len.get() as usize);
        let wire = frame.has_frame().then(|| {
            WireFrame::new(
                frame
                    .header
                    .as_bytes()
                    .try_into()
                    .expect("header has a fixed size"),
                frame.extensions.clone(),
                payload,
                frame.backend_data,
            )
        });
        Ok((
            wire,
            frame.placement.then_some((frame.backend_data, placed)),
        ))
    }

    async fn run_reader(&self, connection: u32, link: &Link, mut jitter: Option<Jitter>) {
        loop {
            if let Some(jitter) = &mut jitter {
                jitter.delay().await;
            }
            match self.receive(connection, link).await {
                Ok(true) => {}
                Ok(false) if self.close_expected.load(Ordering::Relaxed) => {
                    return self.sink.closed(connection);
                }
                Ok(false) => return self.fail(BackendError::ConnectionClosed(connection)),
                Err(error) => return self.fail(error),
            }
        }
    }

    /// Receives a frame. Returns `false` at the end of the stream.
    async fn receive(&self, connection: u32, link: &Link) -> Result<bool, BackendError> {
        let disconnected = |_| BackendError::ConnectionClosed(connection);
        let Some((header, extensions, required)) =
            link.receive_head().await.map_err(disconnected)?
        else {
            return Ok(false);
        };
        let target = self.sink.inbound_target(connection, &header, &extensions)?;
        let payload = link.receive_payload().await.map_err(disconnected)?;
        let counters = &self.counters[connection as usize];
        counters
            .bytes_received
            .add((size_of_val(&header) + extensions.as_bytes().len() + payload.len()) as u64);
        counters.frames_received.increment();
        let payload = match target {
            InboundTarget::Buffer(mut buffer) => {
                buffer[..payload.len()].copy_from_slice(&payload);
                InboundPayload::Buffer(buffer)
            }
            InboundTarget::Discard => InboundPayload::Discarded,
            InboundTarget::Staged(mut target) => {
                let prefix = target.prefix();
                let (head, mut rest) = payload.split_at(prefix.len());
                prefix.copy_from_slice(head);
                let mut staged = target.acquire().await?;
                for buffer in staged.buffers() {
                    let (content, tail) = rest.split_at(buffer.len());
                    buffer.copy_from_slice(content);
                    rest = tail;
                }
                InboundPayload::Staged(staged)
            }
            _ => return Err(BackendError::Unsupported("inbound target")),
        };
        let frame = InboundFrame {
            header,
            extensions,
            payload,
        };
        let frame = match &self.placement {
            None => Some(frame),
            Some(placement) => {
                let held = HeldFrame {
                    connection,
                    required,
                    frame,
                };
                let held = placement.endpoint.incoming.deliver_or_hold(held);
                held.map(|held| held.frame)
            }
        };
        if let Some(frame) = frame {
            self.sink.inbound(connection, frame)?;
        }
        Ok(true)
    }
}

impl Inspect for LoopbackIo {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .field("connections", inspect::iter_by_index(&self.shared.counters));
    }
}

#[async_trait]
impl BackendIo for LoopbackIo {
    fn memory(&self) -> &dyn BufferMemory {
        match &self.shared.placement {
            Some(placement) => &placement.memory,
            None => &HeapMemory,
        }
    }

    fn bind_channel(&self, binding: ChannelBinding) -> Result<(), BackendError> {
        let channel = binding.channel;
        if let Some(placement) = &self.shared.placement
            && let Some(receive) = &binding.receive
        {
            // The peer can use a receive buffer again when it is returned.
            let region = FixedRegion::of(receive).ok_or(BackendError::ResourceExhausted)?;
            let credits = placement.endpoint.incoming_credits.clone();
            region.on_release(move |_| credits.release(channel));
        }
        self.shared.queue.bind(channel);
        Ok(())
    }

    fn bind_channel_peer(
        &self,
        channel: ChannelId,
        peer: &PeerReceive,
    ) -> Result<(), BackendError> {
        if let Some(placement) = &self.shared.placement {
            let credits = &placement.endpoint.outgoing_credits;
            credits.add_channel(channel, peer.buffer_count);
            placement
                .permits
                .add_channel(channel, placement.max_placements);
        }
        Ok(())
    }

    fn unbind_channel(&self, channel: ChannelId) {
        self.shared.queue.unbind(channel);
        if let Some(placement) = &self.shared.placement {
            placement.endpoint.outgoing_credits.remove_channel(channel);
            placement.permits.remove_channel(channel);
        }
    }

    fn reserve_control(&self) -> ControlReservation {
        self.shared.queue.reserve_control()
    }

    fn submit(&self, mut frame: OutboundFrame) {
        let (Some(placement), Some(channel)) = (&self.shared.placement, channel_of(&frame.token))
        else {
            return self.shared.queue.submit(frame);
        };
        if !matches!(frame.token, CompletionToken::Terminal { .. }) {
            assert!(frame.permit.is_some(), "frame needs a permit");
        }
        // The numbers of the placements must have the order of the queue.
        let _order = placement.order.lock();
        let link = &placement.endpoint.outgoing;
        frame.backend_data = link.register(channel, frame.placement);
        if frame.placement {
            let mut ids = self.shared.queue_sink.ids.lock();
            ids.insert(frame.token, frame.backend_data);
        }
        self.shared.queue.submit(frame);
    }

    async fn acquire_send_permit(&self, channel: ChannelId) -> Result<SendPermit, BackendError> {
        let endpoint = &self.shared.placement().endpoint;
        endpoint.outgoing_credits.acquire(channel).await
    }

    async fn acquire_placement_permit(
        &self,
        channel: ChannelId,
    ) -> Result<SendPermit, BackendError> {
        self.shared.placement().permits.acquire(channel).await
    }

    async fn cut(&self, channels: &[ChannelId], scope: CutScope) -> Vec<ChannelCut> {
        self.shared.queue.cut(channels, scope).await
    }

    fn connection_stats(&self) -> Vec<ConnectionStats> {
        self.shared
            .counters
            .iter()
            .map(ConnectionCounters::stats)
            .collect()
    }

    fn expect_close(&self) {
        self.shared.close_expected.store(true, Ordering::Relaxed);
    }

    async fn shutdown(&self, flush: bool) {
        self.shared.queue.close(flush);
        let mut tasks = self.tasks.lock().await;
        while let Some(task) = tasks.writers.last_mut() {
            if flush {
                task.await;
                tasks.writers.pop();
            } else if let Some(task) = tasks.writers.pop() {
                task.cancel().await;
            }
        }
        while let Some(task) = tasks.readers.pop() {
            task.cancel().await;
        }
        self.endpoint.close();
        if let Some(placement) = &self.shared.placement {
            placement.endpoint.outgoing_credits.close();
            placement.permits.close();
            placement.endpoint.outgoing.close().await;
            placement.endpoint.incoming.close().await;
            if let Some(task) = tasks.placer.take() {
                task.await;
            }
        }
    }
}
