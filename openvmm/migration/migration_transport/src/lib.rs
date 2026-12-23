// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Data transport for live migration.
//!
//! The transport moves opaque messages and guest memory between the source and
//! the destination of a live migration. It knows nothing about the migration
//! itself: passes, dirty pages, ownership of the VM and recovery belong to the
//! orchestration that uses the transport.
//!
//! # Layers
//!
//! - The message layer provides instances, channels, buffers, requests and
//!   signals.
//! - The synchronization layer provides receive windows, acknowledgements,
//!   in-order delivery and generation barriers.
//! - A [backend] moves frames between the nodes, e.g. over TCP. A
//!   migration selects its backend through the [registry].
//!
//! # Trust
//!
//! The peer is not trusted. Invalid data from the peer fails the instance and
//! never causes a panic.

mod acks;
pub mod backend;
pub mod buffer;
mod channel;
mod codec;
mod config;
mod control;
mod core;
mod delay;
mod error;
mod inspection;
mod instance;
mod message;
mod metrics;
mod monitor;
mod negotiation;
mod probe;
pub mod registry;
pub mod send_queue;
mod signal;
mod stats;
mod sync;
mod threads;
mod wake;

pub use channel::ABANDONED;
pub use channel::Channel;
pub use channel::ChannelReceiver;
pub use channel::ChannelSender;
pub use channel::DependencyError;
pub use channel::GenerationRequests;
pub use channel::ReceivedMessage;
pub use channel::SendTicket;
pub use config::AckPolicy;
pub use config::ChannelConfig;
pub use config::ChannelId;
pub use config::ChannelKey;
pub use config::CompressionOverride;
pub use config::CompressionPolicy;
pub use config::FailureDetection;
pub use config::InstanceConfig;
pub use config::InstanceLimits;
pub use config::InstanceTimeouts;
pub use config::LatencyProbes;
pub use config::MAX_TRACE_CONTEXT_LEN;
pub use config::ReceiveConfig;
pub use config::SendConfig;
pub use config::ServiceGuarantees;
pub use config::ThreadPlacement;
pub use config::Threading;
pub use delay::ControlDelayBound;
pub use delay::ControlDelayBounds;
pub use delay::ServiceGuarantee;
pub use error::AbortReason;
pub use error::ChannelOpenError;
pub use error::ChannelViolation;
pub use error::FatalError;
pub use error::ProtocolError;
pub use error::SetupError;
pub use error::TransportError;
pub use instance::TransportInstance;
pub use message::GuestRange;
pub use message::Message;
pub use message::Segment;
pub use message::SendBuffer;
pub use message::SendOptions;
pub use migration_transport_defs::Role;
pub use migration_transport_protocol::block::BlockSize;
pub use migration_transport_protocol::capability::ConnectionPolicy;
pub use migration_transport_protocol::capability::PlacementOrdering;
pub use migration_transport_protocol::capability::ProtectionPolicy;
pub use migration_transport_protocol::control::AbortScope;
pub use migration_transport_protocol::control::ChannelProtection;
pub use migration_transport_protocol::control::GuestMemoryMode;
pub use migration_transport_protocol::control::RejectReason;
pub use migration_transport_protocol::control::TrafficClass;
pub use negotiation::NegotiatedConfig;
pub use negotiation::Protection;
pub use signal::Signal;
pub use signal::SignalReceiver;
pub use stats::ChannelStats;
pub use stats::CompressionStats;
pub use stats::ConnectionRates;
pub use stats::InstanceStats;
pub use stats::RoundTrips;
pub use sync::send::GenerationRequest;
