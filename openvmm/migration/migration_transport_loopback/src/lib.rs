// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! In-memory backend for tests of the live migration data transport.
//!
//! [`LoopbackBackend::pair`] returns two connected backends in one process. The
//! connections model the buffering of a network connection: each one holds a
//! limited number of bytes, and its reader consumes them in order. Tests can
//! inject faults with [`LoopbackFaults`], or play the role of the peer with
//! [`RawPeer`].

#![forbid(unsafe_code)]

mod io;
mod link;
mod placement;

use async_trait::async_trait;
use io::LoopbackIo;
use link::Link;
use link::WireFrame;
use mesh::MeshPayload;
use migration_transport::ChannelId;
use migration_transport::ConnectionPolicy;
use migration_transport::PlacementOrdering;
use migration_transport::backend::Backend;
use migration_transport::backend::BackendContext;
use migration_transport::backend::BackendDescription;
use migration_transport::backend::BackendError;
use migration_transport::backend::BackendIo;
use migration_transport::backend::BufferMemoryKind;
use migration_transport::backend::ControlPathTerms;
use migration_transport::backend::CreditOwner;
use migration_transport::backend::LinkEncryption;
use migration_transport::registry::BackendParams;
use migration_transport::registry::BackendProvider;
use migration_transport::registry::EnabledProvider;
use migration_transport::registry::ProviderError;
use migration_transport_defs::BackendHandle;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use parking_lot::Mutex;
use placement::Permits;
use placement::PlacementLink;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use zerocopy::IntoBytes;

/// The provider ID of the loopback backend.
pub const PROVIDER_ID: &str = "loopback";

/// Configuration of a pair of backends.
#[derive(Debug, Clone)]
pub struct LoopbackConfig {
    /// The number of connections.
    pub connections: u32,
    /// Which frames can use connection 0.
    pub connection_policy: ConnectionPolicy,
    /// The number of bytes that each connection holds unsent.
    pub send_backlog: u64,
    /// The number of bytes that each connection holds in flight and unread.
    pub receive_backlog: u64,
    /// Delays the frames of each connection by a pseudo-random number of
    /// executor steps, so that frames of different connections overtake each
    /// other. With a single driver, the order depends only on the seed.
    pub jitter_seed: Option<u64>,
    /// Behaves like a backend with a device that places guest memory.
    pub placement: Option<PlacementProfile>,
}

/// Properties of a backend that places guest memory directly.
///
/// Such a backend also allocates its buffer memory at setup, and limits the
/// number of messages in flight itself.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct PlacementProfile {
    /// The order of placements relative to later frames. Without an order, the
    /// backend reverses the order of placements where it can.
    pub ordering: PlacementOrdering,
    /// The maximum number of placements in progress per channel.
    pub max_placements: u32,
    /// Encryption that the backend claims to have.
    pub link_encryption: Option<LinkEncryption>,
}

impl Default for PlacementProfile {
    fn default() -> Self {
        Self {
            ordering: PlacementOrdering::OrderedWithFrames,
            max_placements: 8,
            link_encryption: None,
        }
    }
}

impl Default for LoopbackConfig {
    fn default() -> Self {
        Self {
            connections: 1,
            connection_policy: ConnectionPolicy::Shared,
            send_backlog: 256 * 1024,
            receive_backlog: 1024 * 1024,
            jitter_seed: None,
            placement: None,
        }
    }
}

/// One end of the connections. Closes them when it is dropped.
struct Endpoint {
    outgoing: Vec<Arc<Link>>,
    incoming: Vec<Arc<Link>>,
    /// Only with a [`PlacementProfile`].
    placement: Option<PlacementEndpoint>,
}

#[derive(Clone)]
struct PlacementEndpoint {
    outgoing: Arc<PlacementLink>,
    incoming: Arc<PlacementLink>,
    /// The free receive buffers of the peer.
    outgoing_credits: Arc<Permits>,
    /// The free receive buffers of this node.
    incoming_credits: Arc<Permits>,
}

impl Endpoint {
    fn pair(config: &LoopbackConfig) -> (Self, Self) {
        let links = || -> Vec<_> {
            (0..config.connections)
                .map(|_| Arc::new(Link::new(config.send_backlog + config.receive_backlog)))
                .collect()
        };
        let (forward, backward) = (links(), links());
        let placement = config.placement.as_ref().map(|profile| PlacementEndpoint {
            outgoing: Arc::new(PlacementLink::new(profile)),
            incoming: Arc::new(PlacementLink::new(profile)),
            outgoing_credits: Default::default(),
            incoming_credits: Default::default(),
        });
        let peer_placement = placement.clone().map(|local| PlacementEndpoint {
            outgoing: local.incoming,
            incoming: local.outgoing,
            outgoing_credits: local.incoming_credits,
            incoming_credits: local.outgoing_credits,
        });
        (
            Self {
                outgoing: forward.clone(),
                incoming: backward.clone(),
                placement,
            },
            Self {
                outgoing: backward,
                incoming: forward,
                placement: peer_placement,
            },
        )
    }

    fn close(&self) {
        for link in &self.outgoing {
            link.close();
        }
        for link in &self.incoming {
            link.disconnect();
        }
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.close();
    }
}

/// An in-memory backend.
pub struct LoopbackBackend {
    description: BackendDescription,
    config: LoopbackConfig,
    endpoint: Endpoint,
}

impl LoopbackBackend {
    fn new(config: &LoopbackConfig, endpoint: Endpoint) -> Self {
        Self {
            description: BackendDescription {
                connections: config.connections,
                connection_policy: config.connection_policy,
                buffered_guest_memory: true,
                direct_placement: config.placement.map(|profile| profile.ordering),
                credit_owner: match config.placement {
                    Some(_) => CreditOwner::Backend,
                    None => CreditOwner::Transport,
                },
                link_encryption: config.placement.and_then(|profile| profile.link_encryption),
                buffer_memory: match config.placement {
                    Some(_) => BufferMemoryKind::FixedAtSetup,
                    None => BufferMemoryKind::Dynamic,
                },
                max_frame_payload: u32::MAX,
                control_path: ControlPathTerms {
                    send_backlog: Some(config.send_backlog),
                    receive_backlog: Some(config.receive_backlog),
                    uninterrupted_unit: None,
                    read_ahead: 0,
                },
            },
            config: config.clone(),
            endpoint,
        }
    }

    /// Returns two connected backends.
    pub fn pair(config: &LoopbackConfig) -> (Self, Self) {
        let (a, b) = Endpoint::pair(config);
        (Self::new(config, a), Self::new(config, b))
    }

    /// Returns a backend and an endpoint on which a test sends and receives
    /// frames itself.
    pub fn with_raw_peer(config: &LoopbackConfig) -> (Self, RawPeer) {
        let (a, b) = Endpoint::pair(config);
        (Self::new(config, a), RawPeer(b))
    }

    /// Returns a handle to inject faults into the frames that this backend
    /// sends.
    pub fn faults(&self) -> LoopbackFaults {
        LoopbackFaults {
            outgoing: self.endpoint.outgoing.clone(),
            incoming: self.endpoint.incoming.clone(),
            placement: self.endpoint.placement.clone(),
        }
    }

    /// Records the control frames that this backend sends.
    pub fn record_control_frames(&self) -> ControlRecorder {
        let link = self.endpoint.outgoing[0].clone();
        link.record_control_frames();
        ControlRecorder(link)
    }

    /// Returns a handle for the provider. It is only valid in this process.
    pub fn into_handle(self) -> BackendHandle {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        PARKED.lock().get_or_insert_default().insert(id, self);
        BackendHandle::new(PROVIDER_ID, LoopbackHandle { id })
    }
}

#[async_trait]
impl Backend for LoopbackBackend {
    fn description(&self) -> &BackendDescription {
        &self.description
    }

    async fn start(
        self: Box<Self>,
        context: BackendContext,
    ) -> Result<Arc<dyn BackendIo>, BackendError> {
        Ok(Arc::new(LoopbackIo::start(
            self.config,
            self.endpoint,
            context,
        )?))
    }
}

/// A control frame that arrived.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ControlRecord {
    /// The type of the frame.
    pub frame_type: FrameType,
    /// The number of bytes that the receiver has read on the connection, up to
    /// and including the frame.
    pub end: u64,
}

/// Measures how much data the peer reads before each control frame.
pub struct ControlRecorder(Arc<Link>);

impl ControlRecorder {
    /// Returns the number of bytes that the peer has read on the first
    /// connection.
    pub fn bytes_read(&self) -> u64 {
        self.0.bytes_read()
    }

    /// Returns the control frames that arrived since the last call.
    pub fn take(&self) -> Vec<ControlRecord> {
        self.0.take_control_records()
    }
}

/// How a fault changes a frame.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Mutation {
    /// The frame is lost.
    Drop,
    /// The frame arrives twice.
    Duplicate,
    /// Changes one byte of the header.
    CorruptHeader {
        /// The offset of the byte.
        offset: usize,
        /// The value that is combined with the byte by exclusive or.
        xor: u8,
    },
    /// Changes one byte of the payload.
    CorruptPayload {
        /// The offset of the byte.
        offset: usize,
        /// The value that is combined with the byte by exclusive or.
        xor: u8,
    },
}

/// Injects faults into the connections of a [`LoopbackBackend`].
#[derive(Clone)]
pub struct LoopbackFaults {
    outgoing: Vec<Arc<Link>>,
    incoming: Vec<Arc<Link>>,
    placement: Option<PlacementEndpoint>,
}

impl LoopbackFaults {
    /// Breaks a connection in both directions. Data in flight is lost.
    pub fn disconnect(&self, connection: u32) {
        self.outgoing[connection as usize].disconnect();
        self.incoming[connection as usize].disconnect();
    }

    /// Stops the delivery of the frames that this backend sends on a
    /// connection.
    pub fn pause(&self, connection: u32) {
        self.outgoing[connection as usize].set_paused(true);
    }

    /// Continues the delivery.
    pub fn resume(&self, connection: u32) {
        self.outgoing[connection as usize].set_paused(false);
    }

    fn placements(&self) -> &PlacementEndpoint {
        let placement = self.placement.as_ref();
        placement.expect("the configuration has a placement profile")
    }

    /// Stops the placements of guest memory that this backend started.
    ///
    /// Panics without a [`PlacementProfile`].
    pub fn pause_placements(&self) {
        self.placements().outgoing.set_paused(true);
    }

    /// Continues the placements.
    pub fn resume_placements(&self) {
        self.placements().outgoing.set_paused(false);
    }

    /// Lets the next placement of this backend fail.
    pub fn fail_next_placement(&self) {
        self.placements().outgoing.fail_next();
    }

    /// Returns how many receive buffers of the peer are free, as far as this
    /// backend knows. Returns `None` if the channel does not exist.
    pub fn free_receive_buffers(&self, channel: ChannelId) -> Option<usize> {
        self.placements().outgoing_credits.available(channel)
    }

    /// Changes a frame that this backend sends on a connection. `skip` is the
    /// number of frames before it, counted from now.
    pub fn mutate(&self, connection: u32, skip: usize, mutation: Mutation) {
        self.outgoing[connection as usize].mutate(skip, mutation);
    }
}

/// A peer that a test controls.
pub struct RawPeer(Endpoint);

/// A frame that a [`RawPeer`] received.
#[derive(Debug, Clone)]
pub struct RawFrame {
    /// The header.
    pub header: FrameHeader,
    /// The extensions.
    pub extensions: ExtensionBytes,
    /// The payload.
    pub payload: Vec<u8>,
}

impl RawPeer {
    /// Sends a frame. It can have any content.
    pub fn send(
        &self,
        connection: u32,
        header: &FrameHeader,
        extensions: &ExtensionBytes,
        payload: &[u8],
    ) {
        self.0.outgoing[connection as usize].send_now(WireFrame::new(
            header
                .as_bytes()
                .try_into()
                .expect("header has a fixed size"),
            extensions.clone(),
            payload.to_vec(),
            0,
        ));
    }

    /// Receives a frame. Returns `None` when the connection is closed.
    pub async fn receive(&self, connection: u32) -> Option<RawFrame> {
        let link = &self.0.incoming[connection as usize];
        let (header, extensions, _) = link.receive_head().await.ok()??;
        let payload = link.receive_payload().await.ok()?;
        Some(RawFrame {
            header,
            extensions,
            payload,
        })
    }

    /// Closes the connections after the frames that were sent.
    pub fn close(&self) {
        for link in &self.0.outgoing {
            link.close();
        }
    }
}

static PARKED: Mutex<Option<HashMap<u64, LoopbackBackend>>> = Mutex::new(None);

#[derive(MeshPayload)]
struct LoopbackHandle {
    id: u64,
}

/// The provider of the loopback backend.
pub struct LoopbackBackendProvider;

#[async_trait]
impl BackendProvider for LoopbackBackendProvider {
    fn id(&self) -> &'static str {
        PROVIDER_ID
    }

    async fn enable(&self) -> Result<Arc<dyn EnabledProvider>, ProviderError> {
        Ok(Arc::new(EnabledLoopback))
    }
}

struct EnabledLoopback;

#[async_trait]
impl EnabledProvider for EnabledLoopback {
    fn probe(&self) -> BackendDescription {
        LoopbackBackend::pair(&LoopbackConfig::default())
            .0
            .description
    }

    async fn create(
        self: Arc<Self>,
        payload: mesh::OwnedMessage,
        params: BackendParams,
    ) -> Result<Box<dyn Backend>, ProviderError> {
        let LoopbackHandle { id } = payload.parse().map_err(ProviderError::Decode)?;
        let mut backend = PARKED
            .lock()
            .as_mut()
            .and_then(|parked| parked.remove(&id))
            .ok_or(ProviderError::InvalidHandle(
                "backend is not in this process",
            ))?;
        backend.config.connection_policy = params.connection_policy;
        backend.description.connection_policy = params.connection_policy;
        Ok(Box::new(backend))
    }
}
