// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A minimal core that drives a backend.

use futures::FutureExt;
use guestmem::GuestMemory;
use migration_transport::ChannelId;
use migration_transport::GuestMemoryMode;
use migration_transport::ProtocolError;
use migration_transport::Threading;
use migration_transport::TrafficClass;
use migration_transport::backend::Backend;
use migration_transport::backend::BackendContext;
use migration_transport::backend::BackendDescription;
use migration_transport::backend::BackendError;
use migration_transport::backend::BackendIo;
use migration_transport::backend::BackendSink;
use migration_transport::backend::ChannelBinding;
use migration_transport::backend::CompletionKind;
use migration_transport::backend::CompletionToken;
use migration_transport::backend::ControlReservation;
use migration_transport::backend::FrameClass;
use migration_transport::backend::InboundFrame;
use migration_transport::backend::InboundPayload;
use migration_transport::backend::InboundTarget;
use migration_transport::backend::IoLimits;
use migration_transport::backend::OutboundFrame;
use migration_transport::backend::PeerReceive;
use migration_transport::backend::Piece;
use migration_transport::buffer::BufferClass;
use migration_transport::buffer::BufferPool;
use migration_transport::buffer::BufferUsage;
use migration_transport::buffer::PoolBuffer;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;
use zerocopy::FromZeros;

/// The size of the guest memory of each node.
pub const GUEST_MEMORY_SIZE: usize = 4 * 1024 * 1024;

pub const LIMITS: IoLimits = IoLimits {
    io_chunk: 1024 * 1024,
    coalescing_limit: 64 * 1024,
    control_burst: 70,
};

/// A received frame.
pub struct Received {
    pub connection: u32,
    pub header: FrameHeader,
    pub payload: Vec<u8>,
}

#[derive(Default)]
pub struct SinkState {
    pools: HashMap<ChannelId, BufferPool>,
    /// Bytes received on connection 0, including headers.
    pub connection_0_bytes: u64,
    pub received: Vec<Received>,
    pub on_wire: Vec<CompletionToken>,
    pub completed: Vec<(CompletionToken, bool)>,
    pub failures: Vec<BackendError>,
    /// The connections that the peer closed as expected.
    pub closed: Vec<u32>,
    /// Set after the shutdown. Later calls are errors.
    stopped: bool,
    wakers: Vec<Waker>,
}

#[derive(Default)]
struct Sink(Mutex<SinkState>);

impl Sink {
    fn update<T>(&self, f: impl FnOnce(&mut SinkState) -> T) -> T {
        let (result, wakers) = {
            let mut state = self.0.lock();
            assert!(!state.stopped, "backend called the sink after its shutdown");
            let result = f(&mut state);
            (result, std::mem::take(&mut state.wakers))
        };
        wakers.into_iter().for_each(Waker::wake);
        result
    }
}

impl BackendSink for Sink {
    fn inbound_target(
        &self,
        _connection: u32,
        header: &FrameHeader,
        _extensions: &ExtensionBytes,
    ) -> Result<InboundTarget, ProtocolError> {
        let channel = ChannelId(header.channel_id.get());
        // The tests never exceed the pools, like a core with receive windows.
        let pool = self.0.lock().pools[&channel].clone();
        Ok(InboundTarget::Buffer(
            pool.try_acquire().expect("receive buffer is free"),
        ))
    }

    fn inbound(&self, connection: u32, frame: InboundFrame) -> Result<(), ProtocolError> {
        let InboundPayload::Buffer(buffer) = &frame.payload else {
            panic!("frame has no payload")
        };
        let len = frame.header.payload_len.get() as usize;
        self.update(|state| {
            if connection == 0 {
                state.connection_0_bytes +=
                    (size_of::<FrameHeader>() + frame.extensions.as_bytes().len() + len) as u64;
            }
            state.received.push(Received {
                connection,
                header: frame.header,
                payload: buffer[..len].to_vec(),
            });
        });
        Ok(())
    }

    fn on_wire(&self, token: CompletionToken) {
        self.update(|state| state.on_wire.push(token));
    }

    fn completed(
        &self,
        token: CompletionToken,
        kind: CompletionKind,
        result: Result<(), BackendError>,
    ) {
        assert_eq!(kind, CompletionKind::Transmitted);
        self.update(|state| state.completed.push((token, result.is_ok())));
    }

    fn closed(&self, connection: u32) {
        self.update(|state| state.closed.push(connection));
    }

    fn failed(&self, error: BackendError) {
        self.update(|state| state.failures.push(error));
    }
}

/// A started backend with what a core needs to use it.
pub struct Node {
    pub io: Arc<dyn BackendIo>,
    pub description: BackendDescription,
    pub guest_memory: GuestMemory,
    driver: DefaultDriver,
    sink: Arc<Sink>,
    control: BufferPool,
}

fn allocate(io: &dyn BackendIo, buffer_size: u32, count: u32, usage: BufferUsage) -> BufferPool {
    let class = BufferClass {
        buffer_size,
        count,
        usage,
    };
    BufferPool::allocate(io.memory(), class).unwrap()
}

impl Node {
    pub async fn start(backend: Box<dyn Backend>, driver: &DefaultDriver) -> Self {
        let sink = Arc::new(Sink::default());
        let guest_memory = GuestMemory::allocate(GUEST_MEMORY_SIZE);
        let description = backend.description().clone();
        // Like in production, the backend does not share a thread with the user
        // of the transport.
        let (_thread, control_driver) = DefaultPool::spawn_on_thread("control");
        let io = backend
            .start(BackendContext {
                sink: sink.clone(),
                control_driver: Arc::new(control_driver),
                threading: Threading::Dedicated,
                thread_placement: Default::default(),
                guest_memory: Some(guest_memory.clone()),
                buffer_reservations: Vec::new(),
                limits: LIMITS,
            })
            .await
            .unwrap();
        let control = allocate(&*io, 4096, 1024, BufferUsage::Control);
        sink.0.lock().pools.insert(ChannelId(0), control);
        Self {
            control: allocate(&*io, 4096, 1024, BufferUsage::Control),
            io,
            description,
            guest_memory,
            driver: driver.clone(),
            sink,
        }
    }

    /// Opens a channel with `count` receive buffers of `size` bytes.
    pub fn open(&self, channel: ChannelId, class: TrafficClass, size: u32, count: u32) {
        let receive = allocate(&*self.io, size, count, BufferUsage::Receive);
        self.sink.0.lock().pools.insert(channel, receive.clone());
        self.io
            .bind_channel(ChannelBinding {
                channel,
                class,
                guest_memory: GuestMemoryMode::Buffered,
                receive: Some(receive),
                responses: None,
            })
            .unwrap();
        self.io
            .bind_channel_peer(
                channel,
                &PeerReceive {
                    buffer_size: size,
                    buffer_count: count,
                    response_buffers: 0,
                },
            )
            .unwrap();
    }

    /// Submits a message with the content `payload`.
    pub fn send(&self, channel: ChannelId, class: FrameClass, sequence: u64, payload: &[u8]) {
        let len = payload.len() as u32;
        let mut buffers = Vec::new();
        let mut pieces = Vec::new();
        if !payload.is_empty() {
            let mut buffer = allocate(&*self.io, len, 1, BufferUsage::Send)
                .try_acquire()
                .unwrap();
            buffer.copy_from_slice(payload);
            // Two pieces of one buffer.
            let middle = payload.len() / 2;
            for range in [0..middle, middle..payload.len()] {
                pieces.push(Piece::Buffer { buffer: 0, range });
            }
            buffers.push(buffer);
        }
        self.submit(channel, class, sequence, len, buffers, pieces);
    }

    /// Submits a message with explicit pieces.
    pub fn submit(
        &self,
        channel: ChannelId,
        class: FrameClass,
        sequence: u64,
        len: u32,
        buffers: Vec<PoolBuffer>,
        pieces: Vec<Piece>,
    ) {
        self.io.submit(OutboundFrame {
            header: FrameHeader {
                frame_type: FrameType::DATA,
                channel_id: channel.0.into(),
                payload_len: len.into(),
                content_len: len.into(),
                sequence: sequence.into(),
                ..FrameHeader::new_zeroed()
            },
            extensions: ExtensionBytes::new(),
            buffers: buffers.into_iter().collect(),
            pieces: pieces.into_iter().collect(),
            class,
            placement: false,
            permit: None,
            reservation: None,
            token: CompletionToken::Message { channel, sequence },
        });
    }

    /// Submits a control frame.
    pub fn send_control(&self, sequence: u64) {
        self.send_announced_control(self.io.reserve_control(), sequence);
    }

    /// Submits a control frame that was announced before.
    pub fn send_announced_control(&self, reservation: ControlReservation, sequence: u64) {
        let mut buffer = self.control.try_acquire().unwrap();
        buffer[..8].copy_from_slice(&sequence.to_le_bytes());
        self.io.submit(OutboundFrame {
            header: FrameHeader {
                frame_type: FrameType::PING,
                payload_len: 8.into(),
                content_len: 8.into(),
                sequence: sequence.into(),
                ..FrameHeader::new_zeroed()
            },
            extensions: ExtensionBytes::new(),
            buffers: [buffer].into_iter().collect(),
            pieces: [Piece::Buffer {
                buffer: 0,
                range: 0..8,
            }]
            .into_iter()
            .collect(),
            class: FrameClass::TransportControl,
            placement: false,
            permit: None,
            reservation: Some(reservation),
            token: CompletionToken::Control,
        });
    }

    /// Returns a part of the state.
    pub fn state<T>(&self, f: impl FnOnce(&mut SinkState) -> T) -> T {
        f(&mut self.sink.0.lock())
    }

    /// Waits until `condition` is true.
    #[track_caller]
    pub fn wait(&self, condition: impl Fn(&SinkState) -> bool) -> impl Future<Output = ()> {
        let location = std::panic::Location::caller();
        async move {
            let mut timer = PolledTimer::new(&self.driver);
            let wait = poll_fn(|cx| {
                let mut state = self.sink.0.lock();
                if condition(&state) {
                    return Poll::Ready(());
                }
                state.wakers.push(cx.waker().clone());
                Poll::Pending
            });
            futures::select_biased! {
                () = wait.fuse() => {}
                _ = timer.sleep(Duration::from_secs(8)).fuse() => {
                    let state = self.sink.0.lock();
                    panic!(
                        "timeout at {location}: {} received, {} completed, failures: {:?}",
                        state.received.len(),
                        state.completed.len(),
                        state.failures
                    );
                }
            }
        }
    }

    /// Shuts the backend down. Later calls of the sink cause a panic.
    pub async fn shutdown(&self, flush: bool) {
        self.io.shutdown(flush).await;
        self.sink.0.lock().stopped = true;
    }
}
