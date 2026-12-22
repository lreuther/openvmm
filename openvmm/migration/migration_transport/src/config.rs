// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Configuration of instances and channels.

use crate::Role;
use crate::ServiceGuarantee;
use crate::buffer::BufferClass;
use crate::error::ChannelOpenError;
use guestmem::GuestMemory;
use inspect::Inspect;
use migration_transport_protocol::MAX_CHANNEL_KEY_LEN;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::capability::ProtectionPolicy;
use migration_transport_protocol::control::AbortScope;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::control::GuestMemoryMode;
use migration_transport_protocol::control::TrafficClass;
use migration_transport_protocol::extension::MAX_EXTENSION_DATA;
use pal_async::driver::SpawnDriver;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

const KIB: u32 = 1024;
const MIB: u32 = 1024 * KIB;

/// The maximum message size of a [`TrafficClass::Control`] channel.
pub(crate) const MAX_CONTROL_CLASS_MESSAGE: u32 = 16 * KIB;

/// Identifies an open channel of an instance.
#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChannelId(pub u32);

impl Inspect for ChannelId {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.value(self.to_string());
    }
}

impl Debug for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:#x}", self.0)
    }
}

impl Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Debug::fmt(self, f)
    }
}

/// The name under which both nodes open a channel, e.g. `mem/0`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChannelKey(Arc<str>);

impl ChannelKey {
    /// Returns a key. Fails unless `key` has 1 to 64 bytes.
    pub fn new(key: &str) -> Result<Self, ChannelOpenError> {
        if key.is_empty() || key.len() > MAX_CHANNEL_KEY_LEN {
            return Err(ChannelOpenError::InvalidConfig(
                "a channel key has 1 to 64 bytes",
            ));
        }
        Ok(Self(key.into()))
    }

    /// Returns the key.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for ChannelKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where the tasks of an instance run.
#[derive(Clone, Default)]
pub enum Threading {
    /// One thread per connection, and codec threads if they are needed.
    #[default]
    Dedicated,
    /// All tasks run on one driver, and codec work runs inline. For tests and
    /// small deployments.
    OnDriver(Arc<dyn SpawnDriver>),
}

/// The processors on which the threads of an instance run.
///
/// Has no effect with [`Threading::OnDriver`]. The lists contain the indexes of
/// logical processors. An empty list allows all processors. If a list is not
/// valid, or the platform does not support it, the thread also runs on all
/// processors, and the instance logs a warning.
///
/// On Windows, an index counts the active processors of all processor groups.
/// The processors of one thread must belong to the same group.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ThreadPlacement {
    /// The processors of each connection, by its index. The first thread also
    /// processes the control frames. Missing entries are like empty ones.
    pub connections: Vec<Vec<u32>>,
    /// The processors of the threads for compression and decompression.
    pub codec: Vec<u32>,
}

impl ThreadPlacement {
    pub(crate) fn connection(&self, connection: u32) -> Option<&[u32]> {
        self.connections.get(connection as usize).map(Vec::as_slice)
    }
}

impl Debug for Threading {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Dedicated => "Dedicated",
            Self::OnDriver(_) => "OnDriver",
        })
    }
}

/// Whether an instance offers compression.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub enum CompressionPolicy {
    /// No compression.
    #[default]
    Off,
    /// LZ4 compression, if the peer offers it with the same block size.
    Lz4 {
        /// The size of the blocks that are compressed independently.
        block_size: BlockSize,
        /// Whether setup fails if the peer does not offer it.
        required: bool,
    },
}

/// Changes the compression of a channel or of one message.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub enum CompressionOverride {
    /// Use the setting of the channel or, for a channel, of the instance.
    #[default]
    Default,
    /// Do not compress.
    Off,
    /// Compress if the instance negotiated compression.
    On,
}

/// The maximum length of a trace context, in bytes.
pub const MAX_TRACE_CONTEXT_LEN: usize = MAX_EXTENSION_DATA;

/// The configuration of an instance.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct InstanceConfig {
    /// The role of this node.
    pub role: Role,
    /// Identifies the migration attempt. Both nodes pass the same string of 1
    /// to 128 bytes. The transport does not interpret it.
    pub instance_id: String,
    /// The guest memory of the VM. It is needed to send guest memory, and to
    /// receive it with direct placement.
    pub guest_memory: Option<GuestMemory>,
    /// Whether to compress messages.
    pub compression: CompressionPolicy,
    /// The protection that this node requires.
    pub protection: ProtectionPolicy,
    /// The number of threads for compression and decompression.
    pub codec_threads: usize,
    /// Where the tasks of the instance run.
    pub threading: Threading,
    /// The processors of the threads that the instance starts.
    pub thread_placement: ThreadPlacement,
    /// The buffers for channels that a backend with
    /// [fixed buffer memory](crate::backend::BufferMemoryKind::FixedAtSetup)
    /// allocates at setup. The instance adds those that it needs itself.
    ///
    /// A channel needs buffers for each of its pools. It takes them from the
    /// reservation with the same usage whose buffers fit best.
    pub buffer_reservations: Vec<BufferClass>,
    /// How to measure the round trips of control frames under load. `None`
    /// disables the measurement.
    pub latency_probes: Option<LatencyProbes>,
    /// A trace context for the peer, e.g. the value of the W3C header
    /// `traceparent`. It has at most [`MAX_TRACE_CONTEXT_LEN`] bytes.
    ///
    /// The transport does not interpret it. The user of the peer gets it from
    /// [`NegotiatedConfig::peer_trace_context`](crate::NegotiatedConfig), and can
    /// then relate the traces of both nodes to each other.
    pub trace_context: Option<Vec<u8>>,
    /// Limits of the instance.
    pub limits: InstanceLimits,
    /// Timeouts of the instance.
    pub timeouts: InstanceTimeouts,
}

impl InstanceConfig {
    /// Returns a configuration with the default settings.
    pub fn new(role: Role, instance_id: impl Into<String>) -> Self {
        Self {
            role,
            instance_id: instance_id.into(),
            guest_memory: None,
            compression: CompressionPolicy::Off,
            protection: ProtectionPolicy::None,
            codec_threads: 2,
            threading: Threading::Dedicated,
            thread_placement: ThreadPlacement::default(),
            buffer_reservations: Vec::new(),
            latency_probes: None,
            trace_context: None,
            limits: InstanceLimits::default(),
            timeouts: InstanceTimeouts::default(),
        }
    }
}

/// How to measure the round trips of control frames.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LatencyProbes {
    /// The time between two measurements.
    pub interval: Duration,
    /// What the environment guarantees for the connection that carries control
    /// frames. The instance reports round trips that are longer than the
    /// control delay bounds allow then.
    pub service: Option<ServiceGuarantees>,
}

/// The service guarantees of both directions.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ServiceGuarantees {
    /// For data that this node sends.
    pub outbound: ServiceGuarantee,
    /// For data that this node receives.
    pub inbound: ServiceGuarantee,
}

/// Limits of an instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceLimits {
    /// The maximum number of connections.
    pub max_connections: u32,
    /// The maximum number of channels that are open at the same time.
    pub max_channels: u32,
    /// The maximum number of channels that the peer proposed and that this
    /// node has not opened.
    pub max_pending_opens: u32,
    /// The largest receive buffer of a channel, in bytes.
    pub max_message_size: u32,
    /// The maximum size of all buffers of the instance, in bytes.
    pub memory_budget: u64,
    /// The size of the pool for compressed blocks per direction, in bytes.
    pub codec_pool_bytes: u32,
    /// The number of shared buffers for control frames.
    pub control_buffers: u32,
    /// The maximum number of queued API calls that send control frames.
    pub max_control_calls: u32,
    /// The maximum number of bytes per system call.
    pub io_chunk: u32,
    /// The largest number of bytes that can be ahead of a control frame.
    /// `None` accepts any configuration.
    pub control_delay_limit: Option<u64>,
}

// The defaults are conservative. Measurements in each environment set the
// values that it uses.
impl Default for InstanceLimits {
    fn default() -> Self {
        Self {
            max_connections: 8,
            max_channels: 4096,
            max_pending_opens: 256,
            max_message_size: 16 * MIB,
            memory_budget: 256 * u64::from(MIB),
            codec_pool_bytes: 32 * MIB,
            control_buffers: 32,
            max_control_calls: 32,
            io_chunk: MIB,
            control_delay_limit: None,
        }
    }
}

/// How an instance detects that the peer or a connection does not work any more.
///
/// The transport checks several times per timeout, so it detects a failure up to
/// a quarter of the shortest of these values later.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Inspect)]
pub struct FailureDetection {
    /// The time without received data after which the instance probes the peer.
    pub ping_interval: Duration,
    /// The time without received data after which the instance fails. It must be
    /// longer than `ping_interval`.
    pub liveness: Duration,
    /// The time without progress of a connection that has data to send, or of a
    /// gap in a channel, after which the instance fails.
    ///
    /// If a connection stalls after it accepted the last message, the instance
    /// learns of it from a probe. This takes up to two `ping_interval`s more.
    pub progress: Duration,
}

impl FailureDetection {
    /// Settings for the time while the VM does not run.
    ///
    /// The instance fails after 5 seconds without data or progress. Shorter
    /// timeouts could mistake a busy computer or network for a failure. The
    /// instance detects each stall after at most 6.25 seconds, plus the round
    /// trip time.
    pub const BLACKOUT: Self = Self {
        ping_interval: Duration::from_millis(500),
        liveness: Duration::from_secs(5),
        progress: Duration::from_secs(5),
    };

    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if self.ping_interval.is_zero() || self.progress.is_zero() {
            return Err("timeouts must not be zero");
        }
        if self.liveness <= self.ping_interval {
            return Err("the liveness timeout must be longer than the ping interval");
        }
        Ok(())
    }
}

impl Default for FailureDetection {
    fn default() -> Self {
        Self {
            ping_interval: Duration::from_secs(5),
            liveness: Duration::from_secs(15),
            progress: Duration::from_secs(15),
        }
    }
}

/// Timeouts of an instance.
///
/// Operations of channels have no timeout. A caller applies one with
/// [`mesh::CancelContext`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceTimeouts {
    /// The maximum duration of the negotiation.
    pub negotiation: Duration,
    /// The initial settings to detect failures.
    pub failure_detection: FailureDetection,
    /// The maximum duration of the abort procedure.
    pub abort: Duration,
    /// The maximum duration of a graceful shutdown after all channels are
    /// closed.
    pub shutdown: Duration,
    /// The interval at which the instance computes rates and emits metrics.
    pub metrics_interval: Duration,
}

impl Default for InstanceTimeouts {
    fn default() -> Self {
        Self {
            negotiation: Duration::from_secs(15),
            failure_detection: FailureDetection::default(),
            abort: Duration::from_secs(5),
            shutdown: Duration::from_secs(5),
            metrics_interval: Duration::from_secs(1),
        }
    }
}

/// When a channel acknowledges processed messages.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct AckPolicy {
    /// Acknowledge when this many messages are processed. `None` is a quarter
    /// of the receive window.
    pub max_pending: Option<u32>,
    /// Acknowledge when the oldest processed message is this old.
    pub max_delay: Duration,
}

impl AckPolicy {
    /// Acknowledges each message as soon as it is processed.
    pub const IMMEDIATE: Self = Self {
        max_pending: Some(1),
        max_delay: Duration::ZERO,
    };
}

impl Default for AckPolicy {
    fn default() -> Self {
        Self {
            max_pending: None,
            max_delay: Duration::from_millis(1),
        }
    }
}

/// The receive side of a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ReceiveConfig {
    /// The size of each buffer, in bytes. It limits the size of the messages
    /// that the peer sends.
    pub buffer_size: u32,
    /// The number of buffers, i.e. the receive window. With 0, the peer cannot
    /// send messages or requests.
    ///
    /// The peer can use the buffer of a message again only after this node
    /// processed the message and all earlier ones, even if messages are delivered
    /// in any order.
    pub buffer_count: u32,
    /// The number of buffers for responses to requests of this node. `None` is
    /// 2 for `Control`-class channels and 0 for other channels.
    pub response_buffers: Option<u32>,
    /// Whether to deliver a message only after the previous one was processed.
    pub in_order: bool,
    /// When to acknowledge processed messages.
    pub ack: AckPolicy,
}

impl ReceiveConfig {
    /// Returns a receive side with `buffer_count` buffers of `buffer_size`
    /// bytes.
    pub fn window(buffer_count: u32, buffer_size: u32) -> Self {
        Self {
            buffer_size,
            buffer_count,
            response_buffers: None,
            in_order: false,
            ack: AckPolicy::default(),
        }
    }

    /// Returns a receive side for a channel on which the peer sends nothing.
    pub fn none() -> Self {
        Self::window(0, 0)
    }

    /// Returns the number of response buffers for a channel of `class`.
    pub(crate) fn response_buffer_count(&self, class: TrafficClass) -> u32 {
        self.response_buffers.unwrap_or(match class {
            TrafficClass::Control if self.buffer_size != 0 => 2,
            _ => 0,
        })
    }
}

/// The send side of a channel.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct SendConfig {
    /// The number of send buffers.
    pub buffer_count: u32,
    /// The size of each send buffer, in bytes. `None` is the size of the peer's
    /// receive buffers.
    ///
    /// Guest memory does not use send buffers. A channel that sends mostly
    /// guest memory needs only small buffers for its metadata.
    pub buffer_size: Option<u32>,
    /// Changes the compression of the channel.
    pub compression: CompressionOverride,
}

impl SendConfig {
    /// Returns a send side with `buffer_count` buffers.
    pub fn buffers(buffer_count: u32) -> Self {
        Self {
            buffer_count,
            buffer_size: None,
            compression: CompressionOverride::Default,
        }
    }
}

/// The configuration of a channel on one node.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ChannelConfig {
    /// The receive side of this node.
    pub receive: ReceiveConfig,
    /// The send side of this node.
    pub send: SendConfig,
    /// How the channel transfers guest memory. Equal on both nodes.
    ///
    /// [`GuestMemoryMode::DirectPlacement`] transfers the ranges of different
    /// messages in any order. Before the same range is sent again, its last
    /// transfer must be complete, or the older content can remain. Wait for this
    /// with [`SendTicket::completed`](crate::SendTicket::completed) or
    /// [`ChannelSender::flush`](crate::ChannelSender::flush). A new generation
    /// of the channel does not wait for it.
    pub guest_memory: GuestMemoryMode,
    /// The protection of the channel. Equal on both nodes.
    pub protection: ChannelProtection,
    /// The priority of the channel. Equal on both nodes.
    pub class: TrafficClass,
    /// Whether an abort affects the channel. Equal on both nodes.
    pub abort_scope: AbortScope,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            receive: ReceiveConfig::window(8, 64 * KIB),
            send: SendConfig::buffers(8),
            guest_memory: GuestMemoryMode::None,
            protection: ChannelProtection::Default,
            class: TrafficClass::Bulk,
            abort_scope: AbortScope::Affected,
        }
    }
}
