// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The running backend.

use crate::pace::Pace;
use crate::reader::FrameReader;
use crate::writer::FrameWriter;
use async_trait::async_trait;
use futures::FutureExt;
use inspect::Inspect;
use migration_transport::ChannelId;
use migration_transport::ConnectionPolicy;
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
use migration_transport::buffer::BufferMemory;
use migration_transport::buffer::HeapMemory;
use migration_transport::send_queue::SendQueue;
use migration_transport::send_queue::SendQueueConfig;
use pal_async::driver::SpawnDriver;
use pal_async::socket::PolledSocket;
use pal_async::socket::ReadHalf;
use pal_async::socket::WriteHalf;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use smallvec::SmallVec;
use socket2::Socket;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// How long a shutdown waits for the peer to close its connections.
const LINGER: Duration = Duration::from_secs(1);

pub(crate) struct TcpIo {
    shared: Arc<Shared>,
    counters: Vec<Arc<ConnectionCounters>>,
    driver: Arc<dyn SpawnDriver>,
    tasks: futures::lock::Mutex<Tasks>,
}

struct Shared {
    queue: SendQueue,
    sink: Arc<dyn BackendSink>,
    close_expected: AtomicBool,
    failed: AtomicBool,
}

#[derive(Default)]
struct Tasks {
    writers: Vec<Task<()>>,
    readers: Vec<Task<()>>,
}

impl TcpIo {
    pub fn start(
        sockets: Vec<Socket>,
        connection_policy: ConnectionPolicy,
        context: BackendContext,
    ) -> Result<Self, BackendError> {
        let limits = context.limits;
        let shared = Arc::new(Shared {
            queue: SendQueue::new(
                SendQueueConfig {
                    connections: sockets.len() as u32,
                    connection_policy,
                    control_burst: limits.control_burst,
                    coalescing_limit: limits.coalescing_limit,
                },
                context.sink.clone(),
            ),
            sink: context.sink.clone(),
            close_expected: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        });
        let mut tasks = Tasks::default();
        let mut counters = Vec::new();
        for (connection, socket) in (0..).zip(sockets) {
            let io_error = |error| BackendError::Io { connection, error };
            // The writer combines small frames itself.
            socket.set_tcp_nodelay(true).map_err(io_error)?;
            let driver = context.connection_driver(connection);
            let (read_half, write_half) = PolledSocket::new(&*driver, socket)
                .map_err(io_error)?
                .split();
            let pace = || Pace::new(&*driver, limits.io_chunk).map_err(io_error);
            let connection_counters = Arc::new(ConnectionCounters::default());
            let reader =
                FrameReader::new(read_half, connection, pace()?, connection_counters.clone())?;
            let writer = FrameWriter::new(
                write_half,
                connection,
                context.guest_memory.clone(),
                pace()?,
                connection_counters.clone(),
            );
            tasks.readers.push(driver.spawn("migration-tcp-reader", {
                let (shared, counters) = (shared.clone(), connection_counters.clone());
                async move { shared.run_reader(connection, reader, &counters).await }
            }));
            tasks.writers.push(driver.spawn("migration-tcp-writer", {
                let shared = shared.clone();
                async move { shared.run_writer(connection, writer).await }
            }));
            counters.push(connection_counters);
        }
        Ok(Self {
            shared,
            counters,
            driver: context.control_driver.clone(),
            tasks: futures::lock::Mutex::new(tasks),
        })
    }
}

impl Shared {
    fn fail(&self, error: BackendError) {
        if !self.failed.swap(true, Ordering::Relaxed) {
            self.sink.failed(error);
        }
    }

    async fn run_writer(&self, connection: u32, mut writer: FrameWriter<WriteHalf<Socket>>) {
        while let Some(unit) = self.queue.next(connection).await {
            if let Err(error) = writer.write(unit.frames()).await {
                drop(unit);
                return self.fail(error);
            }
            unit.complete();
        }
        if let Err(error) = writer.close() {
            self.fail(error);
        }
    }

    async fn run_reader(
        &self,
        connection: u32,
        mut reader: FrameReader<ReadHalf<Socket>>,
        counters: &ConnectionCounters,
    ) {
        loop {
            match self.receive(connection, &mut reader, counters).await {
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
    async fn receive(
        &self,
        connection: u32,
        reader: &mut FrameReader<ReadHalf<Socket>>,
        counters: &ConnectionCounters,
    ) -> Result<bool, BackendError> {
        let Some((header, extensions)) = reader.read_head().await? else {
            return Ok(false);
        };
        let target = self.sink.inbound_target(connection, &header, &extensions)?;
        let len = header.payload_len.get() as usize;
        let payload = match target {
            InboundTarget::Buffer(mut buffer) => {
                reader.read_payload(&mut buffer[..len]).await?;
                InboundPayload::Buffer(buffer)
            }
            InboundTarget::Discard => {
                reader.skip_payload(len).await?;
                InboundPayload::Discarded
            }
            InboundTarget::Staged(mut target) => {
                reader.read_payload(target.prefix()).await?;
                let mut payload = target.acquire().await?;
                {
                    let mut buffers: SmallVec<[_; 32]> = payload.buffers().collect();
                    reader.read_payload_parts(&mut buffers).await?;
                }
                InboundPayload::Staged(payload)
            }
            _ => return Err(BackendError::Unsupported("inbound target")),
        };
        counters
            .bytes_received
            .add((size_of_val(&header) + extensions.as_bytes().len() + len) as u64);
        counters.frames_received.increment();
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

impl Inspect for TcpIo {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .field("connections", inspect::iter_by_index(&self.counters));
    }
}

#[async_trait]
impl BackendIo for TcpIo {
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
        self.counters
            .iter()
            .map(|counters| counters.stats())
            .collect()
    }

    fn expect_close(&self) {
        self.shared.close_expected.store(true, Ordering::Relaxed);
    }

    async fn shutdown(&self, flush: bool) {
        self.shared.queue.close(flush);
        let mut tasks = self.tasks.lock().await;
        if flush {
            self.expect_close();
            // Tasks stay in the list while they run, because the caller can
            // give up and shut down without a flush.
            while let Some(task) = tasks.writers.last_mut() {
                task.await;
                tasks.writers.pop();
            }
            // A connection that is closed while data arrives is reset, and the
            // peer can lose the last frames. So read until the peer is done.
            let mut timer = PolledTimer::new(&*self.driver);
            let end_of_streams = async {
                while let Some(task) = tasks.readers.last_mut() {
                    task.await;
                    tasks.readers.pop();
                }
            };
            futures::select_biased! {
                () = end_of_streams.fuse() => {}
                _ = timer.sleep(LINGER).fuse() => {}
            }
        }
        while let Some(task) = tasks.writers.pop() {
            task.cancel().await;
        }
        while let Some(task) = tasks.readers.pop() {
            task.cancel().await;
        }
    }
}
