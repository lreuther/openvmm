// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The shared state of an instance.

use crate::ChannelId;
use crate::FatalError;
use crate::InstanceConfig;
use crate::NegotiatedConfig;
use crate::ProtocolError;
use crate::SetupError;
use crate::Signal;
use crate::TransportError;
use crate::acks::AckList;
use crate::backend::BackendDescription;
use crate::backend::BackendError;
use crate::backend::BackendIo;
use crate::backend::BackendSink;
use crate::backend::CompletionKind;
use crate::backend::CompletionToken;
use crate::backend::FrameClass;
use crate::backend::InboundFrame;
use crate::backend::InboundPayload;
use crate::backend::InboundTarget;
use crate::backend::OutboundFrame;
use crate::backend::Piece;
use crate::buffer::BufferClass;
use crate::buffer::BufferPool;
use crate::buffer::BufferUsage;
use crate::buffer::HeapMemory;
use crate::channel::ChannelShared;
use crate::channel::abort;
use crate::channel::table;
use crate::channel::table::ChannelTable;
use crate::codec::Codec;
use crate::control::Content;
use crate::control::ControlPools;
use crate::control::ControlQueue;
use crate::control::RESERVED_BUFFERS;
use crate::metrics;
use crate::monitor;
use crate::monitor::MonitorSettings;
use crate::negotiation;
use crate::negotiation::PeerHello;
use crate::negotiation::VERSIONS;
use crate::probe;
use crate::probe::Probes;
use crate::signal::SignalQueue;
use crate::stats::Rates;
use crate::wake::WakeList;
use crate::wake::register;
use futures::FutureExt;
use inspect::Inspect;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::capability::Capabilities;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::capability::encode_capabilities;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::extension::Extensions;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameKind;
use migration_transport_protocol::header::FrameType;
use migration_transport_protocol::header::HeaderContext;
use pal_async::driver::SpawnDriver;
use pal_async::task::Spawn;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::task::Waker;
use tracing::Instrument;
use tracing::Span;
use zerocopy::FromZeros;

/// The shared state of an instance.
pub(crate) struct Core {
    pub config: InstanceConfig,
    /// Exists as long as the instance.
    pub span: Span,
    pub driver: Arc<dyn SpawnDriver>,
    pub control: ControlQueue,
    pub signals: Arc<SignalQueue>,
    pub table: Mutex<ChannelTable>,
    pub acks: AckList,
    pub monitor: MonitorSettings,
    pub probes: Probes,
    pub connection_rates: Vec<Rates>,
    pub reported: metrics::Reported,
    /// Set if the nodes negotiated compression.
    pub codec: OnceLock<Arc<Codec>>,
    io: OnceLock<Arc<dyn BackendIo>>,
    offer: Vec<OfferedCapability>,
    /// Buffers into which a stream backend reads control frames.
    control_receive: BufferPool,
    received_control_frames: AtomicU64,
    negotiated: OnceLock<NegotiatedConfig>,
    state: Mutex<State>,
}

struct State {
    phase: Phase,
    /// The protocol version, after the `HELLO` of the peer arrived.
    version: Option<u32>,
    /// The trace context of the peer.
    peer_trace_context: Option<Vec<u8>>,
    setup_error: Option<SetupError>,
    error: Option<Arc<FatalError>>,
    /// No channels are opened any more. `GOODBYE` follows the last channel.
    closing: bool,
    goodbye_queued: bool,
    goodbye_received: bool,
    stop: Option<Stop>,
    wakers: Vec<Waker>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Inspect)]
enum Phase {
    Negotiating,
    Active,
    /// `GOODBYE` is queued.
    Closing,
    Closed,
}

/// How the backend shuts down.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Stop {
    /// After it sent the queued frames.
    Flush,
    Now,
}

impl Core {
    pub fn new(
        config: InstanceConfig,
        backend: &BackendDescription,
        driver: Arc<dyn SpawnDriver>,
    ) -> Result<Arc<Self>, BackendError> {
        let control_receive = BufferPool::allocate(
            &HeapMemory,
            BufferClass {
                buffer_size: MAX_CONTROL_PAYLOAD as u32,
                count: config.limits.control_buffers + RESERVED_BUFFERS,
                usage: BufferUsage::Control,
            },
        )?;
        // The first frame of the peer can arrive as soon as the backend starts,
        // and this node answers it. Its own first frame must be ahead of that.
        let control = ControlQueue::new(config.limits.max_control_calls);
        control.send_setup(&ControlMessage::Hello {
            min_version: VERSIONS.0,
            max_version: VERSIONS.1,
            role: config.role.into(),
            instance_id: &config.instance_id,
        });
        let span = tracing::info_span!(
            "migration_transport",
            instance_id = config.instance_id,
            role = ?config.role,
        );
        Ok(Arc::new(Self {
            span,
            control,
            signals: Default::default(),
            table: Mutex::new(ChannelTable::new(config.role)),
            acks: AckList::default(),
            monitor: MonitorSettings::new(config.timeouts.failure_detection),
            probes: Probes::default(),
            connection_rates: (0..backend.connections).map(|_| Rates::default()).collect(),
            reported: Default::default(),
            codec: OnceLock::new(),
            io: OnceLock::new(),
            offer: negotiation::local_capabilities(&config, backend),
            control_receive,
            received_control_frames: AtomicU64::new(0),
            negotiated: OnceLock::new(),
            state: Mutex::new(State {
                phase: Phase::Negotiating,
                version: None,
                peer_trace_context: None,
                setup_error: None,
                error: None,
                closing: false,
                goodbye_queued: false,
                goodbye_received: false,
                stop: None,
                wakers: Vec::new(),
            }),
            config,
            driver,
        }))
    }

    /// Starts to use a backend.
    pub fn start(self: &Arc<Self>, io: Arc<dyn BackendIo>) -> Result<(), BackendError> {
        let pools = ControlPools::new(&*io, self.config.limits.control_buffers)?;
        self.control.set_io(io.clone());
        let _ = self.io.set(io.clone());
        self.driver
            .spawn(
                "migration-lifecycle",
                run(self.clone(), io, Arc::new(pools)).instrument(self.span.clone()),
            )
            .detach();
        Ok(())
    }

    /// Shows the state of the lifecycle.
    pub fn inspect_lifecycle(&self, req: inspect::Request<'_>) {
        let state = self.state.lock();
        req.respond()
            .field("phase", state.phase)
            .field("closing", state.closing)
            .field("goodbye_sent", state.goodbye_queued)
            .field("goodbye_received", state.goodbye_received)
            .field("error", state.error.as_ref().map(inspect::AsDisplay));
    }

    /// Returns the backend.
    pub fn io(&self) -> &Arc<dyn BackendIo> {
        self.io.get().expect("the backend is running")
    }

    /// Runs `future` in the background.
    pub fn spawn(&self, name: &'static str, future: impl Future<Output = ()> + Send + 'static) {
        self.driver
            .spawn(name, future.instrument(self.span.clone()))
            .detach();
    }

    /// Returns the negotiated configuration. The instance must be active.
    pub fn negotiated(&self) -> &NegotiatedConfig {
        self.negotiated.get().expect("negotiation is complete")
    }

    fn update<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        let mut wakes = WakeList::new();
        let mut state = self.state.lock();
        let result = f(&mut state);
        if state.goodbye_queued && state.goodbye_received {
            state.stop.get_or_insert(Stop::Flush);
        }
        wakes.extend(state.wakers.drain(..));
        result
    }

    /// Waits until `f` returns a value.
    async fn wait<T>(&self, mut f: impl FnMut(&mut State) -> Option<T>) -> T {
        poll_fn(|cx| {
            let mut state = self.state.lock();
            if let Some(value) = f(&mut state) {
                return Poll::Ready(value);
            }
            register(&mut state.wakers, cx.waker());
            Poll::Pending
        })
        .await
    }

    /// Waits for the end of the negotiation.
    pub async fn wait_active(&self) -> Result<(), SetupError> {
        let timeout = self.config.timeouts.negotiation;
        let mut timer = PolledTimer::new(&*self.driver);
        let negotiation = self.wait(|state| {
            if let Some(error) = state.setup_error.take() {
                return Some(Err(error));
            }
            if let Some(error) = &state.error {
                return Some(Err(SetupError::Failed(error.clone())));
            }
            (state.phase != Phase::Negotiating).then_some(Ok(()))
        });
        futures::select_biased! {
            result = negotiation.fuse() => result,
            _ = timer.sleep(timeout).fuse() => Err(SetupError::Timeout(timeout)),
        }
    }

    /// Returns an error unless operations can start.
    pub fn check_active(&self) -> Result<(), TransportError> {
        if let Some(error) = self.failure() {
            return Err(error);
        }
        match self.state.lock().phase {
            Phase::Active => Ok(()),
            _ => Err(TransportError::ChannelClosed),
        }
    }

    /// Returns the error that ended the instance.
    pub fn failure(&self) -> Option<TransportError> {
        let state = self.state.lock();
        state.error.clone().map(TransportError::Failed)
    }

    /// Ends the instance with an error. Only the first error counts.
    pub fn fail(&self, error: FatalError) {
        let error = Arc::new(error);
        let is_first = self.update(|state| {
            // Dropping the instance does not interrupt a shutdown that still
            // sends the last frames.
            let is_shutting_down = matches!(*error, FatalError::Dropped) && state.stop.is_some();
            if state.error.is_some() || state.phase == Phase::Closed || is_shutting_down {
                return false;
            }
            state.error = Some(error.clone());
            true
        });
        if !is_first {
            return;
        }
        if !matches!(*error, FatalError::Dropped) {
            tracing::error!(
                instance_id = self.config.instance_id,
                error = &*error as &dyn std::error::Error,
                "migration transport failed"
            );
        }
        self.signals.send_critical(Signal::Failed {
            error: error.clone(),
        });
        self.control.close();
        table::fail(self, &TransportError::Failed(error));
        // Operations that wait for the codec find the error in their channel.
        if let Some(codec) = self.codec.get() {
            codec.close();
        }
        // This ends the codec and the backend, so all channels must know the
        // error before.
        self.update(|state| state.stop = Some(Stop::Now));
    }

    /// Ends the setup with an error. The peer still gets the frames that it
    /// needs to find the same error.
    fn fail_setup(&self, error: SetupError) {
        self.update(|state| {
            state.setup_error = Some(error);
            state.stop.get_or_insert(Stop::Flush);
        });
    }

    /// Starts to end the instance gracefully.
    pub fn begin_close(&self) {
        self.table.lock().close(TransportError::ChannelClosed);
        self.update(|state| state.closing = true);
        self.try_goodbye();
    }

    /// Queues `GOODBYE` if the instance is closing and all channels are gone.
    pub fn try_goodbye(&self) {
        {
            let mut wakes = WakeList::new();
            // Nothing can use the table between the check and the frame.
            let mut table = self.table.lock();
            let mut state = self.state.lock();
            if !state.closing || state.phase != Phase::Active || !table.begin_goodbye() {
                return;
            }
            state.phase = Phase::Closing;
            wakes.extend(state.wakers.drain(..));
            self.control.send_internal(&ControlMessage::Goodbye);
        }
        self.update(|state| state.goodbye_queued = true);
    }

    /// Waits until the backend is shut down.
    pub async fn wait_closed(&self) -> Result<(), TransportError> {
        self.wait(|state| {
            (state.phase == Phase::Closed).then(|| match &state.error {
                Some(error) => Err(TransportError::Failed(error.clone())),
                None => Ok(()),
            })
        })
        .await
    }

    fn handle_control(
        self: &Arc<Self>,
        message: ControlMessage<'_>,
        extensions: &Extensions<'_>,
    ) -> Result<(), ProtocolError> {
        let frame_type = message.frame_type();
        let unexpected = Err(ProtocolError::UnexpectedFrame(frame_type));
        let (phase, version) = {
            let state = self.state.lock();
            if state.goodbye_received {
                return unexpected;
            }
            if state.stop.is_some() || state.error.is_some() {
                return Ok(());
            }
            (state.phase, state.version)
        };
        match message {
            ControlMessage::Hello {
                min_version,
                max_version,
                role,
                instance_id,
            } if phase == Phase::Negotiating && version.is_none() => {
                self.state.lock().peer_trace_context = negotiation::trace_context(extensions);
                self.handle_hello(PeerHello {
                    versions: (min_version, max_version),
                    role,
                    instance_id,
                });
            }
            ControlMessage::Capabilities(peer) if phase == Phase::Negotiating => {
                let Some(version) = version else {
                    return unexpected;
                };
                self.handle_capabilities(version, &peer);
            }
            _ if phase == Phase::Negotiating => return unexpected,
            ControlMessage::Signal { code, payload } => self.signals.send(Signal::Peer {
                code,
                payload: payload.to_vec(),
            }),
            ControlMessage::Ping { nonce } => {
                let received = probe::receive_progress(&self.io().connection_stats());
                self.control.send_urgent(&ControlMessage::Pong {
                    nonce,
                    received: &received,
                });
            }
            ControlMessage::Pong { nonce, received } => probe::on_pong(self, nonce, received)?,
            ControlMessage::Ack(entries) => {
                for entry in entries {
                    let id = ChannelId(entry.channel.get());
                    if let Some(channel) = self.lookup(id)? {
                        channel
                            .on_ack(entry.processed_through.get())
                            .map_err(|violation| violation.on(id))?;
                    }
                }
            }
            ControlMessage::ChannelOpen {
                channel,
                key,
                receive,
                agreement,
            } => table::on_open(self, ChannelId(channel), key, receive, agreement)?,
            ControlMessage::ChannelAccept {
                channel,
                receive,
                agreement,
            } => table::on_accept(self, ChannelId(channel), receive, agreement)?,
            ControlMessage::ChannelReject { channel, reason } => {
                table::on_reject(self, ChannelId(channel), reason)?;
            }
            ControlMessage::ChannelClose {
                channel,
                mode,
                frames_transmitted,
            } => table::on_close(self, ChannelId(channel), mode, frames_transmitted)?,
            ControlMessage::ChannelError {
                channel,
                sequence,
                code,
            } => {
                let id = ChannelId(channel);
                if let Some(channel) = self.lookup(id)? {
                    channel
                        .on_error(sequence, code)
                        .map_err(|violation| violation.on(id))?;
                }
            }
            ControlMessage::Abort { code, text } => abort::on_abort(self, code, text)?,
            ControlMessage::AbortCut { last, entries } => {
                abort::on_abort_cut(self, last, entries)?;
            }
            ControlMessage::Goodbye => {
                // The peer has no more channels, so it reports nothing.
                abort::peer_reported(self);
                table::on_goodbye(self);
                self.update(|state| state.goodbye_received = true);
                self.begin_close();
            }
            _ => return unexpected,
        }
        Ok(())
    }

    /// Returns the channel that a control frame names, or `None` if it does not
    /// exist any more. Control frames of the peer can arrive that late.
    fn lookup(&self, id: ChannelId) -> Result<Option<Arc<ChannelShared>>, ProtocolError> {
        self.table
            .lock()
            .lookup(id)
            .map_err(|violation| violation.on(id))
    }

    fn handle_hello(&self, peer: PeerHello<'_>) {
        match negotiation::select_version(self.config.role, &self.config.instance_id, &peer) {
            Ok(version) => {
                self.update(|state| state.version = Some(version));
                let mut payload = [0; MAX_CONTROL_PAYLOAD];
                let len = encode_capabilities(&self.offer, &mut payload)
                    .expect("the capabilities of this node are valid");
                let message = ControlMessage::parse(FrameType::CAPABILITIES, &payload[..len])
                    .expect("the capabilities of this node are valid");
                self.control.send_setup(&message);
            }
            Err(error) => self.fail_setup(error),
        }
    }

    fn handle_capabilities(&self, version: u32, peer: &Capabilities<'_>) {
        let trace_context = self.state.lock().peer_trace_context.take();
        match negotiation::negotiate(version, trace_context, &self.offer, peer) {
            Ok(config) => {
                // Later frames can depend on the result, so it is ready before
                // the reader continues.
                if let Some(block_size) = config.compression {
                    let codec = Codec::new(&self.config, block_size, config.connections);
                    let _ = self.codec.set(Arc::new(codec));
                }
                let _ = self.negotiated.set(config);
                self.update(|state| state.phase = Phase::Active);
            }
            Err(error) => self.fail_setup(error),
        }
    }

    fn inbound_target(
        &self,
        connection: u32,
        header: &FrameHeader,
        extensions: &ExtensionBytes,
    ) -> Result<InboundTarget, ProtocolError> {
        let kind = header.validate(&HeaderContext {
            connection,
            compression: self.negotiated.get().and_then(|config| config.compression),
        })?;
        Extensions::parse(extensions.as_bytes())?;
        match kind {
            FrameKind::Control => {
                // Only the reader of connection 0 gets here.
                let expected = self.received_control_frames.fetch_add(1, Ordering::Relaxed) + 1;
                let actual = header.sequence.get();
                if actual != expected {
                    return Err(ProtocolError::ControlSequence { expected, actual });
                }
                self.control_receive
                    .try_acquire()
                    .map(InboundTarget::Buffer)
                    .ok_or(ProtocolError::LimitExceeded("control frames"))
            }
            FrameKind::Message | FrameKind::Terminal => {
                let (id, channel) = self.channel_of(header)?;
                let target = match kind {
                    FrameKind::Terminal => channel.terminal_target(header),
                    _ => channel.message_target(header),
                }
                .map_err(|violation| violation.on(id))?;
                match (target, self.codec.get()) {
                    (InboundTarget::Buffer(buffer), Some(codec)) if header.flags().compressed() => {
                        let memory = self.io().memory();
                        match codec.staging_target(memory, connection, header, buffer) {
                            Ok(target) => Ok(InboundTarget::Staged(target)),
                            Err(error) => {
                                self.fail(error.into());
                                Ok(InboundTarget::Discard)
                            }
                        }
                    }
                    (target, _) => Ok(target),
                }
            }
        }
    }

    /// Returns the channel of a data frame.
    fn channel_of(
        &self,
        header: &FrameHeader,
    ) -> Result<(ChannelId, Arc<ChannelShared>), ProtocolError> {
        let id = ChannelId(header.channel_id.get());
        let channel = self.table.lock().get(id);
        Ok((id, channel.map_err(|violation| violation.on(id))?))
    }

    fn inbound(self: &Arc<Self>, frame: InboundFrame) -> Result<(), ProtocolError> {
        let InboundFrame {
            header,
            extensions,
            payload,
        } = frame;
        match header.frame_type.kind() {
            Some(FrameKind::Message | FrameKind::Terminal) => {
                let (_, channel) = self.channel_of(&header)?;
                match payload {
                    InboundPayload::Staged(payload) => {
                        let core = self.clone();
                        let codec = self.codec.get().ok_or(ProtocolError::Decompression)?;
                        codec.decompress(payload, move |result| {
                            let payload = result.map(InboundPayload::Buffer);
                            if let Err(error) =
                                payload.and_then(|payload| channel.on_frame(&header, payload))
                            {
                                core.fail(error.into());
                            }
                        });
                        Ok(())
                    }
                    payload => channel.on_frame(&header, payload),
                }
            }
            _ => {
                let InboundPayload::Buffer(buffer) = &payload else {
                    return Err(ProtocolError::UnexpectedFrame(header.frame_type));
                };
                let payload = &buffer[..header.payload_len.get() as usize];
                let message = ControlMessage::parse(header.frame_type, payload)?;
                let extensions = Extensions::parse(extensions.as_bytes())?;
                let _entered = self.span.enter();
                self.handle_control(message, &extensions)
            }
        }
    }

    fn on_wire(&self, token: CompletionToken) {
        if let CompletionToken::Message { channel, sequence } = token
            && let Ok(channel) = self.table.lock().get(channel)
        {
            channel.on_wire(sequence);
        }
    }

    fn completed(
        &self,
        token: CompletionToken,
        kind: CompletionKind,
        result: Result<(), BackendError>,
    ) {
        let (CompletionToken::Message { channel: id, .. }
        | CompletionToken::Terminal { channel: id }
        | CompletionToken::Placement { channel: id, .. }) = token
        else {
            return;
        };
        let channel = self.table.lock().get(id);
        if let Ok(channel) = channel {
            channel.on_completed(token, result.is_ok().then_some(kind));
        }
    }
}

/// Measures the round trips of control frames, if the user wants that.
async fn run_probes(core: &Core) {
    let Some(probes) = core.config.latency_probes else {
        return;
    };
    let mut timer = PolledTimer::new(&*core.driver);
    loop {
        // One probe at a time, so that a measurement contains no other probe.
        if !core.probes.is_pending() {
            core.probes.send(core);
        }
        timer.sleep(probes.interval).await;
    }
}

/// Runs an instance until it ends, and shuts the backend down.
async fn run(core: Arc<Core>, io: Arc<dyn BackendIo>, pools: Arc<ControlPools>) {
    let mut sender = core.driver.spawn(
        "migration-control",
        send_control_frames(core.clone(), io.clone(), pools.clone()).instrument(core.span.clone()),
    );
    let ack_timer = core.driver.spawn("migration-acks", {
        let core = core.clone();
        async move { core.acks.run_timer(&core).await }
    });
    let monitor = core.driver.spawn("migration-monitor", {
        let (core, io) = (core.clone(), io.clone());
        async move {
            // The negotiation has its own timeout.
            core.wait(|state| (state.phase != Phase::Negotiating).then_some(()))
                .await;
            futures::join!(
                monitor::run(&core, &*io),
                run_probes(&core),
                metrics::run(&core, &*io),
            );
        }
        .instrument(Span::current())
    });
    let stop = core.wait(|state| state.stop).await;
    monitor.cancel().await;
    // All channels are gone, or their operations failed.
    if let Some(codec) = core.codec.get() {
        codec.close();
        codec.stopped().await;
    }
    // From now on, a backend with registered memory takes buffers back without
    // using its connections.
    pools.disable_release_hooks();
    table::disable_release_hooks(&core);
    if stop == Stop::Flush {
        core.control.finish();
        let mut timer = PolledTimer::new(&*core.driver);
        let flush = async {
            (&mut sender).await;
            io.shutdown(true).await;
        };
        futures::select_biased! {
            () = flush.fuse() => {}
            () = core.wait(|state| state.error.is_some().then_some(())).fuse() => {}
            _ = timer.sleep(core.config.timeouts.shutdown).fuse() => {
                tracing::warn!(
                    instance_id = core.config.instance_id,
                    "peer did not read the last frames in time"
                );
            }
        }
    }
    core.control.close();
    io.shutdown(false).await;
    if core.negotiated.get().is_some() {
        metrics::emit(&core, &*io);
    }
    sender.cancel().await;
    ack_timer.cancel().await;
    core.acks.clear();
    table::clear(&core);
    core.signals.close();
    core.update(|state| state.phase = Phase::Closed);
}

/// Sends the queued control frames in order.
async fn send_control_frames(core: Arc<Core>, io: Arc<dyn BackendIo>, pools: Arc<ControlPools>) {
    let mut sequence = 0u64;
    while let Some((entry, mut buffer)) = core.control.next(&pools).await {
        if entry.frame_type == FrameType::GOODBYE {
            io.expect_close();
        }
        let len = match &entry.content {
            Content::Payload(payload) => {
                buffer[..payload.len()].copy_from_slice(payload);
                payload.len()
            }
            Content::Acks => core.acks.collect(&core, &mut buffer),
        };
        if len == 0 && entry.frame_type == FrameType::ACK {
            continue;
        }
        sequence += 1;
        let extensions = if entry.frame_type == FrameType::HELLO {
            negotiation::hello_extensions(&core.config)
        } else {
            ExtensionBytes::new()
        };
        io.submit(OutboundFrame {
            header: FrameHeader {
                frame_type: entry.frame_type,
                ext_words: extensions.words(),
                payload_len: (len as u32).into(),
                content_len: (len as u32).into(),
                sequence: sequence.into(),
                ..FrameHeader::new_zeroed()
            },
            extensions,
            buffers: [buffer].into_iter().collect(),
            pieces: [Piece::Buffer {
                buffer: 0,
                range: 0..len,
            }]
            .into_iter()
            .collect(),
            class: FrameClass::TransportControl,
            placement: false,
            permit: None,
            reservation: entry.reservation,
            token: CompletionToken::Control,
            backend_data: 0,
        });
    }
}

/// Passes the events of a backend to the core.
///
/// The core owns the backend, so the backend does not own the core.
pub(crate) struct Sink(pub Weak<Core>);

impl BackendSink for Sink {
    fn inbound_target(
        &self,
        connection: u32,
        header: &FrameHeader,
        extensions: &ExtensionBytes,
    ) -> Result<InboundTarget, ProtocolError> {
        match self.0.upgrade() {
            Some(core) => core.inbound_target(connection, header, extensions),
            None => Ok(InboundTarget::Discard),
        }
    }

    fn inbound(&self, _connection: u32, frame: InboundFrame) -> Result<(), ProtocolError> {
        match self.0.upgrade() {
            Some(core) => core.inbound(frame),
            None => Ok(()),
        }
    }

    fn on_wire(&self, token: CompletionToken) {
        if let Some(core) = self.0.upgrade() {
            core.on_wire(token);
        }
    }

    fn completed(
        &self,
        token: CompletionToken,
        kind: CompletionKind,
        result: Result<(), BackendError>,
    ) {
        if let Some(core) = self.0.upgrade() {
            core.completed(token, kind, result);
        }
    }

    fn closed(&self, connection: u32) {
        // `GOODBYE` is the last frame of the first connection.
        if let Some(core) = self.0.upgrade()
            && connection == 0
            && !core.state.lock().goodbye_received
        {
            core.fail(BackendError::ConnectionClosed(connection).into());
        }
    }

    fn failed(&self, error: BackendError) {
        if let Some(core) = self.0.upgrade() {
            core.fail(error.into());
        }
    }
}
