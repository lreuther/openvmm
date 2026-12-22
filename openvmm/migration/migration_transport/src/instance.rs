// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The public interface of an instance.

use crate::AbortReason;
use crate::Channel;
use crate::ChannelConfig;
use crate::ChannelId;
use crate::ChannelKey;
use crate::ChannelOpenError;
use crate::CompressionPolicy;
use crate::ConnectionRates;
use crate::ControlDelayBounds;
use crate::DependencyError;
use crate::FailureDetection;
use crate::FatalError;
use crate::InstanceConfig;
use crate::InstanceStats;
use crate::MAX_TRACE_CONTEXT_LEN;
use crate::NegotiatedConfig;
use crate::ProtectionPolicy;
use crate::SetupError;
use crate::SignalReceiver;
use crate::Threading;
use crate::TransportError;
use crate::backend::Backend;
use crate::backend::BackendContext;
use crate::backend::BackendDescription;
use crate::backend::BufferMemoryKind;
use crate::backend::IoLimits;
use crate::buffer::BufferClass;
use crate::buffer::BufferUsage;
use crate::channel::abort;
use crate::channel::generation;
use crate::channel::table;
use crate::codec;
use crate::control::MAX_FRAMES_AHEAD;
use crate::control::RESERVED_BUFFERS;
use crate::core::Core;
use crate::core::Sink;
use crate::negotiation::COALESCING_LIMIT;
use crate::stats::Rates;
use crate::threads;
use futures::FutureExt;
use inspect::Inspect;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::MAX_INSTANCE_ID_LEN;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::MAX_CONNECTIONS;
use migration_transport_protocol::control::MAX_SIGNAL_PAYLOAD;
use pal_async::timer::PolledTimer;
use std::sync::Arc;
use tracing::Instrument;

/// An instance of the transport, i.e. the connection between the two nodes for
/// one migration attempt.
///
/// Dropping it without a call of [`shutdown`](Self::shutdown) fails the
/// instance on both nodes.
pub struct TransportInstance {
    core: Arc<Core>,
}

fn validate(config: &InstanceConfig, backend: &BackendDescription) -> Result<(), SetupError> {
    let limits = &config.limits;
    let checks = [
        (
            (1..=MAX_INSTANCE_ID_LEN).contains(&config.instance_id.len()),
            "an instance ID has 1 to 128 bytes",
        ),
        (
            (1..=limits.max_connections).contains(&backend.connections),
            "the backend has too many connections",
        ),
        (
            backend.connections as usize <= MAX_CONNECTIONS,
            "the protocol does not support so many connections",
        ),
        (
            limits.max_message_size != 0 && limits.max_message_size <= backend.max_frame_payload,
            "the backend does not support the maximum message size",
        ),
        (
            limits.control_buffers != 0 && limits.max_control_calls != 0,
            "control buffers and control calls are required",
        ),
        (limits.io_chunk != 0, "the I/O size must not be zero"),
        (
            !config.timeouts.metrics_interval.is_zero()
                && config
                    .latency_probes
                    .is_none_or(|probes| !probes.interval.is_zero()),
            "intervals must not be zero",
        ),
        (
            config
                .trace_context
                .as_ref()
                .is_none_or(|context| context.len() <= MAX_TRACE_CONTEXT_LEN),
            "the trace context is too long",
        ),
        (
            config.codec_threads != 0 || config.compression == CompressionPolicy::Off,
            "compression needs a codec thread",
        ),
    ];
    config
        .timeouts
        .failure_detection
        .validate()
        .map_err(SetupError::InvalidConfig)?;
    if let CompressionPolicy::Lz4 { block_size, .. } = config.compression {
        codec::validate(config, block_size).map_err(SetupError::InvalidConfig)?;
    }
    for (is_valid, message) in checks {
        if !is_valid {
            return Err(SetupError::InvalidConfig(message));
        }
    }
    if config.protection == ProtectionPolicy::Software {
        return Err(SetupError::SoftwareEncryptionUnavailable);
    }
    Ok(())
}

/// Returns the memory that a backend must allocate at setup.
fn buffer_reservations(config: &InstanceConfig, backend: &BackendDescription) -> Vec<BufferClass> {
    if backend.buffer_memory != BufferMemoryKind::FixedAtSetup {
        return Vec::new();
    }
    let mut reservations = config.buffer_reservations.clone();
    reservations.push(BufferClass {
        buffer_size: MAX_CONTROL_PAYLOAD as u32,
        count: config.limits.control_buffers + RESERVED_BUFFERS,
        usage: BufferUsage::Control,
    });
    if let CompressionPolicy::Lz4 { block_size, .. } = config.compression {
        let (output, staging) = codec::buffer_classes(config, block_size, backend.connections);
        reservations.push(output);
        reservations.extend((0..backend.connections).map(|_| staging));
    }
    reservations
}

impl TransportInstance {
    /// Starts a backend and negotiates with the peer.
    ///
    /// Both nodes must call this function. The backend comes from the
    /// [`BackendRegistry`](crate::registry::BackendRegistry).
    pub async fn establish(
        backend: Box<dyn Backend>,
        config: InstanceConfig,
    ) -> Result<Self, SetupError> {
        validate(&config, backend.description())?;
        let driver = match &config.threading {
            Threading::OnDriver(driver) => driver.clone(),
            Threading::Dedicated => {
                threads::spawn_driver("migration-net-0", config.thread_placement.connection(0))
            }
        };
        let limits = &config.limits;
        let io_limits = IoLimits {
            io_chunk: limits.io_chunk,
            coalescing_limit: COALESCING_LIMIT,
            // The number of control frames that can be ahead of another one.
            control_burst: limits.control_buffers + limits.max_control_calls + MAX_FRAMES_AHEAD,
        };
        let core = Core::new(config, backend.description(), driver.clone())
            .map_err(SetupError::Backend)?;
        // Ends the instance if the caller drops this future.
        let instance = Self { core };
        let config = &instance.core.config;
        let buffer_reservations = buffer_reservations(config, backend.description());
        let io = backend
            .start(BackendContext {
                sink: Arc::new(Sink(Arc::downgrade(&instance.core))),
                control_driver: driver,
                threading: config.threading.clone(),
                thread_placement: config.thread_placement.clone(),
                guest_memory: config.guest_memory.clone(),
                buffer_reservations,
                limits: io_limits,
            })
            .await
            .map_err(SetupError::Backend)?;
        instance.core.start(io).map_err(SetupError::Backend)?;
        let negotiation = tracing::info_span!(parent: &instance.core.span, "negotiation");
        instance.core.wait_active().instrument(negotiation).await?;
        tracing::info!(
            instance_id = config.instance_id,
            role = ?config.role,
            negotiated = ?instance.negotiated(),
            "migration transport is active"
        );
        Ok(instance)
    }

    /// Returns the negotiated configuration.
    pub fn negotiated(&self) -> &NegotiatedConfig {
        self.core.negotiated()
    }

    /// Returns statistics of the instance and its connections.
    pub fn stats(&self) -> InstanceStats {
        let core = &self.core;
        let connections = core.io().connection_stats();
        let rates = core.connection_rates.iter().map(Rates::get);
        let (channels, buffer_memory) = table::usage(core);
        InstanceStats {
            connections: connections
                .into_iter()
                .zip(rates)
                .map(|(counters, (send_rate, receive_rate))| ConnectionRates {
                    counters,
                    send_rate,
                    receive_rate,
                })
                .collect(),
            channels,
            buffer_memory,
            control_delay_bounds: table::delay_bounds(core),
            control_round_trips: core.probes.round_trips(),
            control_delay_exceeded: core.probes.exceeded(),
            compression: core.codec.get().map(|codec| codec.stats()),
        }
    }

    /// Returns how much data can be ahead of a control frame in each direction.
    ///
    /// The bounds change when channels open and close.
    pub fn control_delay_bounds(&self) -> ControlDelayBounds {
        table::delay_bounds(&self.core)
    }

    /// Returns a receiver for the signals of the instance.
    pub fn signals(&self) -> SignalReceiver {
        SignalReceiver(self.core.signals.clone())
    }

    /// Sends a signal to the peer. It does not wait for data.
    ///
    /// Fails with [`TransportError::ResourceExhausted`] if too many control
    /// frames are queued. The peer drops signals that it does not receive fast
    /// enough.
    pub fn send_signal(&self, code: u32, payload: &[u8]) -> Result<(), TransportError> {
        if payload.len() > MAX_SIGNAL_PAYLOAD {
            return Err(TransportError::MessageTooLarge {
                size: payload.len() as u64,
                limit: MAX_SIGNAL_PAYLOAD as u64,
            });
        }
        self.core.check_active()?;
        let permit = self
            .core
            .control
            .try_admit()
            .ok_or(TransportError::ResourceExhausted("queued control frames"))?;
        self.core
            .control
            .send_call(permit, &ControlMessage::Signal { code, payload });
        Ok(())
    }

    /// Opens a channel.
    ///
    /// Completes when the peer has opened a channel with the same key. If the
    /// future is dropped, the open is withdrawn.
    pub async fn open_channel(
        &self,
        key: &ChannelKey,
        config: ChannelConfig,
    ) -> Result<Channel, ChannelOpenError> {
        table::open(&self.core, key, config).await
    }

    /// Changes how the instance detects failures, for example to detect them
    /// earlier with [`FailureDetection::BLACKOUT`] while the VM does not run.
    ///
    /// The settings apply only to this node.
    pub fn set_failure_detection(&self, detection: FailureDetection) -> Result<(), TransportError> {
        detection
            .validate()
            .map_err(TransportError::InvalidArgument)?;
        self.core.monitor.set(detection);
        Ok(())
    }

    /// Aborts the transfer on both nodes.
    ///
    /// All channels with the scope
    /// [`AbortScope::Affected`](crate::AbortScope::Affected) end, and their
    /// operations fail with [`TransportError::Aborted`]. The other channels and
    /// signals keep working, for example to agree on the recovery. Only channels
    /// with the scope [`AbortScope::Exempt`](crate::AbortScope::Exempt) can be
    /// opened from now on.
    ///
    /// The peer gets [`Signal::PeerAbort`](crate::Signal::PeerAbort). Has no
    /// effect if a node has aborted the transfer before.
    pub fn abort(&self, reason: AbortReason) {
        abort::abort(&self.core, reason, false);
    }

    /// Waits until an abort is complete on both nodes: no data of the aborted
    /// channels is in flight, and neither node sends or processes any.
    ///
    /// Waits for an abort if there was none. Also returns when the instance
    /// ends.
    pub async fn quiesced(&self) {
        abort::quiesced(&self.core).await;
    }

    /// Declares that generations of `channel` start only after the previous
    /// generation of each channel in `on` is complete. Replaces earlier
    /// dependencies of `channel`.
    ///
    /// The dependencies relate the directions in which this node sends. They
    /// can change only while no
    /// [`begin_generation`](crate::ChannelSender::begin_generation) of `channel`
    /// is pending.
    pub fn set_generation_dependencies(
        &self,
        channel: ChannelId,
        on: &[ChannelId],
    ) -> Result<(), DependencyError> {
        generation::set_dependencies(&self.core, channel, on)
    }

    /// Ends the instance gracefully.
    ///
    /// Closes the sending direction of all channels, and waits until the peer
    /// has closed the other direction. Completes when the peer has ended the
    /// instance, too. An instance also ends when the peer calls this function.
    pub async fn shutdown(self) -> Result<(), TransportError> {
        let span = tracing::info_span!(parent: &self.core.span, "shutdown");
        async {
            table::finish_all(&self.core).await;
            self.core.begin_close();
            let timeout = self.core.config.timeouts.shutdown;
            let mut timer = PolledTimer::new(&*self.core.driver);
            futures::select_biased! {
                result = self.core.wait_closed().fuse() => return result,
                _ = timer.sleep(timeout).fuse() => {}
            }
            self.core.fail(FatalError::ShutdownTimeout(timeout));
            self.core.wait_closed().await
        }
        .instrument(span)
        .await
    }
}

impl Inspect for TransportInstance {
    fn inspect(&self, req: inspect::Request<'_>) {
        self.core.inspect(req);
    }
}

impl Drop for TransportInstance {
    fn drop(&mut self) {
        // Has no effect after a shutdown.
        self.core.fail(FatalError::Dropped);
    }
}
