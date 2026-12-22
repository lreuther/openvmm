// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Helpers for the tests.

use futures::FutureExt;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::InstanceConfig;
use migration_transport::ReceiveConfig;
use migration_transport::Role;
use migration_transport::SetupError;
use migration_transport::Threading;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::RawFrame;
use migration_transport_loopback::RawPeer;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::capability::Capability;
use migration_transport_protocol::capability::ConnectionPolicy;
use migration_transport_protocol::capability::ControlPath;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::capability::ProtectionPolicy;
use migration_transport_protocol::capability::encode_capabilities;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::timer::PolledTimer;
use std::cell::Cell;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use zerocopy::FromZeros;

pub const INSTANCE_ID: &str = "test-instance";

/// Returns a configuration that runs all tasks on `driver`.
pub fn config(driver: &DefaultDriver, role: Role) -> InstanceConfig {
    let mut config = InstanceConfig::new(role, INSTANCE_ID);
    config.threading = Threading::OnDriver(Arc::new(driver.clone()));
    config
}

/// Fails the test if `future` takes too long.
#[track_caller]
pub fn within<T>(
    driver: &DefaultDriver,
    future: impl Future<Output = T>,
) -> impl Future<Output = T> {
    let location = std::panic::Location::caller();
    let mut timer = PolledTimer::new(driver);
    async move {
        let future = std::pin::pin!(future);
        futures::select_biased! {
            result = future.fuse() => result,
            _ = timer.sleep(Duration::from_secs(8)).fuse() => panic!("timeout at {location}"),
        }
    }
}

/// Lets all tasks run until they have nothing to do.
pub async fn idle() {
    for _ in 0..200 {
        yield_now().await;
    }
}

/// Lets each task that is ready run once.
pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

pub type SetupResult = Result<TransportInstance, SetupError>;

/// Connects two instances and returns the results of both nodes.
pub async fn try_establish(
    loopback: (LoopbackBackend, LoopbackBackend),
    source: InstanceConfig,
    destination: InstanceConfig,
) -> (SetupResult, SetupResult) {
    futures::join!(
        TransportInstance::establish(Box::new(loopback.0), source),
        TransportInstance::establish(Box::new(loopback.1), destination),
    )
}

/// Connects two instances with the default configuration.
pub async fn establish(
    driver: &DefaultDriver,
    loopback: &LoopbackConfig,
) -> (TransportInstance, TransportInstance) {
    let (source, destination) = try_establish(
        LoopbackBackend::pair(loopback),
        config(driver, Role::Source),
        config(driver, Role::Destination),
    )
    .await;
    (source.unwrap(), destination.unwrap())
}

/// Returns a key.
pub fn key(name: &str) -> ChannelKey {
    ChannelKey::new(name).unwrap()
}

/// Returns a configuration with a window of `count` messages of `size` bytes.
pub fn window(count: u32, size: u32) -> ChannelConfig {
    ChannelConfig {
        receive: ReceiveConfig::window(count, size),
        ..Default::default()
    }
}

/// Opens a channel on both nodes.
pub async fn open(
    nodes: &(TransportInstance, TransportInstance),
    name: &str,
    source: ChannelConfig,
    destination: ChannelConfig,
) -> (Channel, Channel) {
    let key = key(name);
    let (a, b) = futures::join!(
        nodes.0.open_channel(&key, source),
        nodes.1.open_channel(&key, destination),
    );
    (a.unwrap(), b.unwrap())
}

/// Returns content that depends on `seed`.
pub fn content(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as u8
    })
    .take(len)
    .collect()
}

/// Shuts both nodes down. This also checks that all channels are released.
pub async fn shut_down(driver: &DefaultDriver, nodes: (TransportInstance, TransportInstance)) {
    let (a, b) = within(driver, async {
        futures::join!(nodes.0.shutdown(), nodes.1.shutdown())
    })
    .await;
    a.unwrap();
    b.unwrap();
}

/// A handcrafted peer in the role of the destination.
pub struct Peer {
    pub raw: RawPeer,
    sequence: Cell<u64>,
}

impl Peer {
    pub fn new(raw: RawPeer) -> Self {
        Self {
            raw,
            sequence: Cell::new(0),
        }
    }

    /// Sends a control frame with the next sequence number.
    pub fn send_payload(&self, frame_type: FrameType, payload: &[u8]) {
        self.send_extended(frame_type, &ExtensionBytes::new(), payload);
    }

    /// Like [`Self::send_payload`], with extensions.
    pub fn send_extended(
        &self,
        frame_type: FrameType,
        extensions: &ExtensionBytes,
        payload: &[u8],
    ) {
        let sequence = self.sequence.get() + 1;
        self.sequence.set(sequence);
        let len = payload.len() as u32;
        let header = FrameHeader {
            frame_type,
            ext_words: extensions.words(),
            payload_len: len.into(),
            content_len: len.into(),
            sequence: sequence.into(),
            ..FrameHeader::new_zeroed()
        };
        self.raw.send(0, &header, extensions, payload);
    }

    pub fn send(&self, message: &ControlMessage<'_>) {
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        let len = message.encode(&mut payload).unwrap();
        self.send_payload(message.frame_type(), &payload[..len]);
    }

    pub fn send_hello(&self) {
        self.send(&ControlMessage::Hello {
            min_version: 1,
            max_version: 1,
            role: migration_transport_protocol::Role::Destination,
            instance_id: INSTANCE_ID,
        });
    }

    pub fn send_capabilities(&self, capabilities: &[OfferedCapability]) {
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        let len = encode_capabilities(capabilities, &mut payload).unwrap();
        self.send_payload(FrameType::CAPABILITIES, &payload[..len]);
    }

    /// Receives the next frame on connection 0.
    pub async fn receive(&self) -> Option<RawFrame> {
        self.raw.receive(0).await
    }

    /// Receives frames until one with `frame_type` arrives.
    pub async fn receive_type(&self, frame_type: FrameType) -> RawFrame {
        loop {
            let frame = self.receive().await.expect("connection is open");
            if frame.header.frame_type == frame_type {
                return frame;
            }
        }
    }
}

/// The capabilities that every node offers.
pub fn capabilities(connections: u32) -> Vec<OfferedCapability> {
    [
        (Capability::Generations, false),
        (Capability::Connections { count: connections }, true),
        (Capability::ProtectionPolicy(ProtectionPolicy::None), true),
        (
            Capability::ControlPath(ControlPath {
                send_backlog: Some(1000),
                receive_backlog: Some(1000),
                uninterrupted_unit: None,
                control_delay_limit: None,
                read_ahead: 0,
                control_buffers: 32,
                max_control_calls: 32,
                coalescing_limit: 65536,
                connection_policy: ConnectionPolicy::Shared,
            }),
            true,
        ),
    ]
    .into_iter()
    .map(|(capability, required)| OfferedCapability {
        capability,
        required,
    })
    .collect()
}

/// Returns a capability for compression.
pub fn lz4(block_size: u32, required: bool) -> OfferedCapability {
    OfferedCapability {
        capability: Capability::CompressionLz4 {
            block_size: BlockSize::new(block_size).unwrap(),
        },
        required,
    }
}

/// Connects an instance in the role of the source with a handcrafted peer.
pub async fn establish_with_peer(
    driver: &DefaultDriver,
    config: InstanceConfig,
    capabilities: &[OfferedCapability],
) -> (SetupResult, Peer) {
    establish_with_peer_over(driver, &LoopbackConfig::default(), config, capabilities).await
}

/// Like [`establish_with_peer`], over specific connections.
pub async fn establish_with_peer_over(
    driver: &DefaultDriver,
    loopback: &LoopbackConfig,
    config: InstanceConfig,
    capabilities: &[OfferedCapability],
) -> (SetupResult, Peer) {
    let (backend, raw) = LoopbackBackend::with_raw_peer(loopback);
    let peer = Peer::new(raw);
    peer.send_hello();
    peer.send_capabilities(capabilities);
    let result = within(
        driver,
        TransportInstance::establish(Box::new(backend), config),
    )
    .await;
    (result, peer)
}
