// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The running backend.

use crate::Endpoint;
use crate::LoopbackConfig;
use crate::link::Link;
use crate::link::WireFrame;
use async_trait::async_trait;
use guestmem::GuestMemory;
use inspect::Inspect;
use migration_transport::ChannelId;
use migration_transport::backend::BackendContext;
use migration_transport::backend::BackendError;
use migration_transport::backend::BackendIo;
use migration_transport::backend::BackendSink;
use migration_transport::backend::ChannelBinding;
use migration_transport::backend::ChannelCut;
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
use migration_transport::buffer::BufferMemory;
use migration_transport::buffer::HeapMemory;
use migration_transport::send_queue::SendQueue;
use migration_transport::send_queue::SendQueueConfig;
use pal_async::task::Spawn;
use pal_async::task::Task;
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
}

impl LoopbackIo {
    pub fn start(config: LoopbackConfig, endpoint: Endpoint, context: BackendContext) -> Self {
        let shared = Arc::new(Shared {
            queue: SendQueue::new(
                SendQueueConfig {
                    connections: config.connections,
                    connection_policy: config.connection_policy,
                    control_burst: context.limits.control_burst,
                    coalescing_limit: context.limits.coalescing_limit,
                },
                context.sink.clone(),
            ),
            sink: context.sink.clone(),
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
        Self {
            shared,
            endpoint,
            tasks: futures::lock::Mutex::new(tasks),
        }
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
            for frame in unit.frames() {
                let result = match self.wire_frame(frame) {
                    Ok(wire) => {
                        let len = wire.len();
                        counters.is_blocked.store(true, Ordering::Relaxed);
                        let result = link.send(wire, self.io_chunk).await;
                        counters.is_blocked.store(false, Ordering::Relaxed);
                        result
                            .map(|()| len)
                            .map_err(|_| BackendError::ConnectionClosed(connection))
                    }
                    Err(error) => Err(error),
                };
                match result {
                    Ok(len) => {
                        counters.bytes_sent.add(len);
                        counters.frames_sent.increment();
                    }
                    Err(error) => return self.fail(error),
                }
            }
            unit.complete();
            // Let other connections take frames, as if this one was busy.
            yield_now().await;
        }
    }

    fn wire_frame(&self, frame: &OutboundFrame) -> Result<WireFrame, BackendError> {
        let mut payload = Vec::with_capacity(frame.header.payload_len.get() as usize);
        for piece in &frame.pieces {
            match piece {
                Piece::Buffer { buffer, range } => {
                    payload.extend_from_slice(&frame.buffers[*buffer][range.clone()]);
                }
                Piece::Guest(range) => {
                    let start = payload.len();
                    payload.resize(start + range.len as usize, 0);
                    self.guest_memory
                        .as_ref()
                        .ok_or(BackendError::Unsupported("guest memory"))?
                        .read_at(range.gpa, &mut payload[start..])?;
                }
                Piece::Status(status) => payload.extend_from_slice(status),
            }
        }
        assert_eq!(payload.len(), frame.header.payload_len.get() as usize);
        Ok(WireFrame::new(
            frame
                .header
                .as_bytes()
                .try_into()
                .expect("header has a fixed size"),
            frame.extensions.clone(),
            payload,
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
        let Some((header, extensions)) = link.receive_head().await.map_err(disconnected)? else {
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
        self.sink.inbound(
            connection,
            InboundFrame {
                header,
                extensions,
                payload,
            },
        )?;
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
        &HeapMemory
    }

    fn bind_channel(&self, binding: ChannelBinding) -> Result<(), BackendError> {
        self.shared.queue.bind(binding.channel);
        Ok(())
    }

    fn bind_channel_peer(
        &self,
        _channel: ChannelId,
        _peer: &PeerReceive,
    ) -> Result<(), BackendError> {
        Ok(())
    }

    fn unbind_channel(&self, channel: ChannelId) {
        self.shared.queue.unbind(channel);
    }

    fn reserve_control(&self) -> ControlReservation {
        self.shared.queue.reserve_control()
    }

    fn submit(&self, frame: OutboundFrame) {
        self.shared.queue.submit(frame);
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
    }
}
