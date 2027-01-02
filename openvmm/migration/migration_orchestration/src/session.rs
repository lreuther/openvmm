// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What both nodes have in common: setup, control messages, and errors.

use crate::protocol::CONTROL_CHANNEL;
use crate::protocol::Comparison;
use crate::protocol::ErrorDetails;
use crate::protocol::MAX_CONTENT_HEADER;
use crate::protocol::MAX_CONTROL;
use crate::protocol::MAX_MAP_BLOCK;
use crate::protocol::MAX_SETUP;
use crate::protocol::MEMORY_CHANNEL;
use crate::protocol::MEMORY_CHUNK;
use crate::protocol::MEMORY_WINDOW;
use crate::protocol::REQUEST_CHANNEL;
use crate::protocol::REQUEST_WINDOW;
use crate::protocol::SETUP_CHANNEL;
use crate::protocol::SIGNAL_ERROR;
use crate::protocol::STATE_CHUNK;
use crate::protocol::STATE_WINDOW;
use crate::protocol::URGENT_CHANNEL;
use crate::protocol::limit_items;
use crate::protocol::missing_items;
use crate::protocol::unit_channel;
use guestmem::GuestMemory;
use mesh::CancelContext;
use mesh::rpc::RpcSend;
use migration_transport::AbortReason;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelOpenError;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::CompressionPolicy;
use migration_transport::ConnectionPolicy;
use migration_transport::FailureDetection;
use migration_transport::FatalError;
use migration_transport::GuestMemoryMode;
use migration_transport::InstanceConfig;
use migration_transport::ReceiveConfig;
use migration_transport::ReceivedMessage;
use migration_transport::Role;
use migration_transport::SendConfig;
use migration_transport::SetupError;
use migration_transport::Signal;
use migration_transport::TrafficClass;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport::backend::BackendError;
use migration_transport::registry::BackendParams;
use migration_transport::registry::BackendRegistry;
use migration_transport_defs::BackendHandle;
use migration_transport_defs::ProviderPolicy;
use openvmm_defs::migration::Compression;
use openvmm_defs::migration::ControlConnection;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use openvmm_defs::migration::MigrationEvent;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MigrationReport;
use openvmm_defs::migration::MissingPages;
use openvmm_defs::migration::StartMigration;
use openvmm_defs::migration::TransferResult;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

/// How long to wait until both nodes are ready to transfer the VM. The clients
/// start the nodes independently.
const SETUP_TIMEOUT: Duration = Duration::from_mins(2);
/// How long the other node or a connection can be silent.
const PEER_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the other node can take for one step, e.g. to save the state.
const STEP_TIMEOUT: Duration = Duration::from_mins(5);
/// How long the details of an abort can take after the abort itself.
const DETAILS_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the transport can take to end.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// The names of the steps of the setup in errors.
pub const CONNECTION_STEP: &str = "connection of the nodes";
pub const NEGOTIATION_STEP: &str = "negotiation of the protocol";
pub const COMPARISON_STEP: &str = "comparison of the VMs";
pub const CHANNELS_STEP: &str = "opening of the channels";

/// The time limits of an attempt.
#[derive(Debug, Copy, Clone)]
pub struct Timeouts {
    pub setup: Duration,
    peer: Duration,
    /// How long the other node can take for one step, and what this node only does because it
    /// makes the blackout shorter.
    pub step: Duration,
}

/// The longest time until the first warning about a local operation.
const FIRST_WARNING: Duration = Duration::from_secs(5);

impl Timeouts {
    pub fn new(request: &StartMigration) -> Self {
        Self {
            setup: request.setup_timeout.unwrap_or(SETUP_TIMEOUT),
            peer: request.peer_timeout.unwrap_or(PEER_TIMEOUT),
            step: request.step_timeout.unwrap_or(STEP_TIMEOUT),
        }
    }

    /// When the first warning about a local operation follows, which has no limit.
    pub fn first_warning(&self) -> Duration {
        self.step.min(FIRST_WARNING)
    }
}

/// The transport and the events of one attempt. All operations share it.
pub struct Session {
    role: Role,
    timeouts: Timeouts,
    control_connection: ControlConnection,
    compression: Compression,
    /// Not set until the nodes are connected.
    instance: OnceLock<TransportInstance>,
    reporter: Arc<Reporter>,
    /// The transport delivers each signal once, but several operations can wait
    /// for the reason of the other node.
    peer_signals: futures::lock::Mutex<PeerSignals>,
    /// What the other node said when it ended the transfer.
    peer_reason: Mutex<Option<MigrationError>>,
}

/// Reports to the controller. The threads that send the memory share it.
pub struct Reporter {
    /// `None` after the attempt has ended.
    reports: Mutex<Option<mesh::Sender<MigrationReport>>>,
    last_progress: Mutex<Instant>,
    /// When the last content was sent or received.
    last_activity: Mutex<Instant>,
    /// Set while the destination does not have all memory, although the VM can run there.
    missing_pages: Mutex<Option<MissingPagesQuery>>,
}

/// Returns `None` if nobody needs the numbers any more.
type MissingPagesQuery = Box<dyn Fn() -> Option<MissingPages> + Send>;

impl Reporter {
    fn event(&self, kind: MigrationEventKind) {
        if let Some(reports) = &*self.reports.lock() {
            reports.send(MigrationReport::Event(MigrationEvent::now(kind)));
        }
    }

    /// Records that content was sent or received. Reports this at most once per
    /// second.
    pub fn progress(&self) {
        let now = Instant::now();
        *self.last_activity.lock() = now;
        let mut last_progress = self.last_progress.lock();
        if now.duration_since(*last_progress) >= Duration::from_secs(1) {
            *last_progress = now;
            let missing_pages = self.missing_pages.lock().as_ref().and_then(|query| query());
            self.event(missing_pages.map_or(
                MigrationEventKind::Progress,
                MigrationEventKind::MissingPages,
            ));
        }
    }
}

/// What the other node and the transport said about the end of the transfer.
#[derive(Default)]
struct PeerSignals {
    details: Option<MigrationError>,
    abort: Option<AbortReason>,
    failure: Option<MigrationError>,
    /// Nothing more follows.
    complete: bool,
}

/// Both directions of a channel.
pub struct Duplex {
    pub sender: ChannelSender,
    pub receiver: ChannelReceiver,
}

/// The channels for messages without raw content. They exist during the
/// complete attempt.
pub struct ControlChannels {
    pub control: Duplex,
    pub setup: Duplex,
}

/// The channels for the content of the VM.
pub struct DataChannels {
    pub memory: Channel,
    /// Only if the VM can run before all memory has arrived.
    pub pages: Option<PageChannels>,
    /// In the order of the units of the source.
    pub units: Vec<Channel>,
}

/// The channels for the missing pages that somebody waits for.
pub struct PageChannels {
    pub request: Channel,
    pub urgent: Channel,
}

/// Returns the channels that both nodes open after the comparison.
pub fn data_channels(units: usize, post_copy: bool) -> Vec<String> {
    let pages = [REQUEST_CHANNEL, URGENT_CHANNEL].map(String::from);
    std::iter::once(MEMORY_CHANNEL.into())
        .chain(pages.into_iter().filter(|_| post_copy))
        .chain((0..units).map(unit_channel))
        .collect()
}

impl Session {
    pub fn new(
        role: Role,
        timeouts: Timeouts,
        control_connection: ControlConnection,
        compression: Compression,
        reports: mesh::Sender<MigrationReport>,
    ) -> Self {
        Self {
            role,
            timeouts,
            control_connection,
            compression,
            instance: OnceLock::new(),
            reporter: Arc::new(Reporter {
                reports: Mutex::new(Some(reports)),
                last_progress: Mutex::new(Instant::now()),
                last_activity: Mutex::new(Instant::now()),
                missing_pages: Default::default(),
            }),
            peer_signals: Default::default(),
            peer_reason: Default::default(),
        }
    }

    pub fn event(&self, kind: MigrationEventKind) {
        self.reporter.event(kind);
    }

    /// From now on, the progress contains the missing pages. `query` must not keep the
    /// memory.
    pub fn post_copy_started(
        &self,
        missing_pages: u64,
        query: impl 'static + Fn() -> Option<MissingPages> + Send,
    ) {
        self.event(MigrationEventKind::PostCopyStarted { missing_pages });
        *self.reporter.missing_pages.lock() = Some(Box::new(query));
    }

    /// Reports the result of the transfer.
    pub fn transfer_ended(&self, result: TransferResult) {
        let query = self.reporter.missing_pages.lock().take();
        if let Some(missing_pages) = query.and_then(|query| query()) {
            self.event(MigrationEventKind::MissingPages(missing_pages));
        }
        self.event(MigrationEventKind::TransferEnded(result));
    }

    /// Sends no further reports.
    pub fn disconnect_controller(&self) {
        *self.reporter.reports.lock() = None;
    }

    /// Reports the last event. A controller that stops the VM waits for the end
    /// of the channel.
    pub fn attempt_ended(&self, kind: MigrationEventKind) {
        self.event(kind);
        self.disconnect_controller();
    }

    /// Completes when the controller knows that the processors can start.
    pub async fn processors_can_start(&self) -> Result<(), MigrationError> {
        let acknowledged = {
            let reports = self.reporter.reports.lock();
            let reports = reports.as_ref().expect("the attempt has not ended");
            reports.call(MigrationReport::ProcessorsCanStart, ())
        };
        acknowledged.await.map_err(|error| {
            self.local(Reason::Internal, "the main process does not answer")
                .with(Item::from_error("controller", &error))
        })
    }

    /// Records that content was sent or received.
    pub fn progress(&self) {
        self.reporter.progress();
    }

    pub fn reporter(&self) -> &Arc<Reporter> {
        &self.reporter
    }

    pub fn last_activity(&self) -> Instant {
        *self.reporter.last_activity.lock()
    }

    /// Returns an error that occurred on this node.
    pub fn local(&self, reason: Reason, message: &str) -> MigrationError {
        MigrationError::new(reason, Some(self.role), message)
    }

    /// Runs a step that completes only if the other node takes part in it.
    ///
    /// The transport notices if the other node is gone, but not if its
    /// orchestration does not continue.
    pub async fn step<T>(
        &self,
        name: &str,
        operation: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, MigrationError> {
        let result = CancelContext::new()
            .with_timeout(self.timeouts.step)
            .until_cancelled(operation)
            .await;
        match result {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(self.failed_step(name, error).await),
            Err(_) => Err(self.step_timed_out(name)),
        }
    }

    /// Receives content. The caller limits the time, because the source can be
    /// busy with another part of the VM.
    pub async fn receive(
        &self,
        name: &str,
        receiver: &mut ChannelReceiver,
    ) -> Result<Option<ReceivedMessage>, MigrationError> {
        match receiver.recv().await {
            Ok(message) => Ok(message),
            Err(error) => Err(self.failed_step(name, error).await),
        }
    }

    pub fn step_timed_out(&self, step: &str) -> MigrationError {
        MigrationError::new(
            Reason::PeerTimeout,
            Some(self.role.peer()),
            "the other node did not continue in time",
        )
        .with(Item::new(
            step,
            format_args!("not complete after {:?}", self.timeouts.step),
        ))
    }

    /// Returns an error for data that the other node must not send.
    pub fn invalid_data(
        &self,
        channel: &str,
        error: &(dyn std::error::Error + 'static),
    ) -> MigrationError {
        self.violation(Item::from_error(channel, error))
    }

    fn violation(&self, item: Item) -> MigrationError {
        MigrationError::new(
            Reason::ProtocolViolation,
            Some(self.role.peer()),
            "the other node sent invalid data",
        )
        .with(item)
    }

    pub fn transport(&self) -> Option<&TransportInstance> {
        self.instance.get()
    }

    pub fn timeouts(&self) -> &Timeouts {
        &self.timeouts
    }

    /// Finds the cause of a transport error.
    pub async fn failed_step(&self, name: &str, error: TransportError) -> MigrationError {
        match &error {
            TransportError::Failed(error) => return self.fatal(error),
            TransportError::Aborted { by_peer: true, .. }
            | TransportError::ChannelReset
            | TransportError::ChannelClosed
            | TransportError::PeerRejected { .. } => {
                // The other node drops its channels when it ends the transfer.
                // This can overtake its reason.
                if let Some(error) = self.peer_error().await {
                    return error;
                }
            }
            _ => {}
        }
        self.local(Reason::Internal, "the migration transport failed")
            .with(Item::from_error(name, &error))
    }

    /// Waits until the other node aborts the transfer, or the instance fails.
    async fn peer_error(&self) -> Option<MigrationError> {
        let mut signals = self.instance.get()?.signals();
        let mut known = self.peer_signals.lock().await;
        // The limit does not start again with each signal.
        let mut limit = CancelContext::new().with_timeout(match known.abort {
            None => self.timeouts.peer,
            Some(_) => DETAILS_TIMEOUT,
        });
        // An abort is urgent, so it can overtake the signal with its details.
        while !known.complete && (known.details.is_none() || known.abort.is_none()) {
            match limit.until_cancelled(signals.recv()).await {
                Ok(Some(Signal::Peer { code, payload })) if code == SIGNAL_ERROR => {
                    known.details = mesh::payload::decode::<ErrorDetails>(&payload)
                        .ok()
                        .map(ErrorDetails::into_error);
                }
                Ok(Some(Signal::PeerAbort { reason })) if known.abort.is_none() => {
                    known.abort = Some(reason);
                    limit = CancelContext::new().with_timeout(DETAILS_TIMEOUT);
                }
                Ok(Some(Signal::Failed { error })) => {
                    known.failure = Some(self.fatal(&error));
                    known.complete = true;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => known.complete = true,
            }
        }
        // The reason of the other node is more exact than the failure that
        // follows when it closes its connections.
        let reason = known.details.clone().or_else(|| {
            let AbortReason { code, text } = known.abort.clone()?;
            let peer = Some(self.role.peer());
            Some(MigrationError::new(code.into(), peer, text))
        });
        *self.peer_reason.lock() = reason.clone();
        reason.or_else(|| known.failure.clone())
    }

    /// Whether the other node ended the transfer with this error.
    pub fn is_from_peer(&self, error: &MigrationError) -> bool {
        self.peer_reason.lock().as_ref() == Some(error)
    }

    fn fatal(&self, error: &FatalError) -> MigrationError {
        let (reason, node, message) = match error {
            FatalError::Protocol(_) => (
                Reason::ProtocolViolation,
                Some(self.role.peer()),
                "the other node sent invalid data",
            ),
            FatalError::GuestMemory(_) => (
                Reason::GuestMemoryAccess,
                Some(self.role),
                "the guest memory cannot be accessed",
            ),
            _ => (
                Reason::ConnectionLost,
                None,
                "the connection to the other node was lost",
            ),
        };
        let name = match error {
            FatalError::Backend(
                BackendError::Io { connection, .. }
                | BackendError::ProgressTimeout { connection, .. }
                | BackendError::ConnectionClosed(connection),
            ) => format!("connection {connection}"),
            FatalError::GuestMemory(_) => "guest memory".into(),
            _ => "transport".into(),
        };
        MigrationError::new(reason, node, message).with(Item::from_error(name, error))
    }

    /// Connects the nodes, and opens the control channels.
    pub async fn establish(
        &self,
        id: &str,
        backend: BackendHandle,
        guest_memory: GuestMemory,
    ) -> Result<ControlChannels, MigrationError> {
        let provider = backend.provider.clone();
        let policy = ProviderPolicy::allow([&backend.provider]);
        let params =
            BackendParams::new(self.role).with_connection_policy(match self.control_connection {
                ControlConnection::Dedicated => ConnectionPolicy::DedicatedControl,
                ControlConnection::Shared => ConnectionPolicy::Shared,
            });
        let backend = BackendRegistry::global()
            .create(backend, &policy, params)
            .await
            .map_err(|error| {
                self.local(Reason::Internal, "the transport could not start")
                    .with(Item::from_error(provider, &error))
            })?;
        let mut config = InstanceConfig::new(self.role, id);
        config.guest_memory = Some(guest_memory);
        if let Compression::Lz4 { threads } = self.compression {
            // A node that does not compress cannot decompress either, so the setup fails then.
            config.compression = CompressionPolicy::Lz4 {
                block_size: migration_transport::BlockSize::DEFAULT,
                required: true,
            };
            config.codec_threads = threads as usize;
        }
        config.timeouts.negotiation = self.timeouts.setup;
        config.timeouts.failure_detection = failure_detection(self.timeouts.peer);
        config.timeouts.abort = CLOSE_TIMEOUT;
        config.timeouts.shutdown = CLOSE_TIMEOUT;
        let instance = TransportInstance::establish(backend, config)
            .await
            .map_err(|error| self.setup_error(&error))?;
        self.instance.get_or_init(|| instance);
        let (control, setup) = futures::future::try_join(
            self.open(CONTROL_CHANNEL, control_config()),
            self.open(SETUP_CHANNEL, setup_config()),
        )
        .await?;
        let duplex = |channel: Channel| {
            let (sender, receiver) = channel.split();
            Duplex { sender, receiver }
        };
        Ok(ControlChannels {
            control: duplex(control),
            setup: duplex(setup),
        })
    }

    /// Opens the channels for the content of the VM. Completes when both nodes
    /// have opened them.
    pub async fn open_data(
        &self,
        units: usize,
        post_copy: bool,
    ) -> Result<DataChannels, MigrationError> {
        let source = self.role == Role::Source;
        let keys = (0..units).map(unit_channel).collect::<Vec<_>>();
        let units = keys.iter().map(|key| self.open(key, unit_config(source)));
        let pages = async {
            if !post_copy {
                return Ok(None);
            }
            let (request, urgent) = futures::future::try_join(
                self.open(REQUEST_CHANNEL, request_config(source)),
                self.open(URGENT_CHANNEL, urgent_config(source)),
            )
            .await?;
            Ok(Some(PageChannels { request, urgent }))
        };
        let (memory, pages, units) = futures::future::try_join3(
            self.open(MEMORY_CHANNEL, memory_config(source, post_copy)),
            pages,
            futures::future::try_join_all(units),
        )
        .await?;
        Ok(DataChannels {
            memory,
            pages,
            units,
        })
    }

    async fn open(&self, key: &str, config: ChannelConfig) -> Result<Channel, MigrationError> {
        let instance = self.instance.get().expect("the nodes are connected");
        let result = async {
            let key = ChannelKey::new(key)?;
            instance.open_channel(&key, config).await
        };
        match result.await {
            Ok(channel) => Ok(channel),
            Err(ChannelOpenError::Transport(error)) => Err(self.failed_step(key, error).await),
            Err(error) => Err(incompatible(None).with(Item::from_error(key, &error))),
        }
    }

    fn setup_error(&self, error: &SetupError) -> MigrationError {
        let name = match error {
            SetupError::Failed(error) => return self.fatal(error),
            SetupError::Timeout(_) => return self.setup_timed_out(CONNECTION_STEP),
            SetupError::VersionMismatch { local, peer } => {
                let (source, destination) = match self.role {
                    Role::Source => (local, peer),
                    Role::Destination => (peer, local),
                };
                let range = |(old, new): &(u32, u32)| format!("{old} to {new}");
                return incompatible(None).with(
                    Item::from_error("transport version", error)
                        .values(range(source), range(destination)),
                );
            }
            SetupError::InstanceMismatch => "migration ID and role",
            SetupError::CapabilityMissing(_) => "transport capability",
            SetupError::ProtectionMismatch => "transport protection",
            _ => {
                return self
                    .local(Reason::Internal, "the transport could not start")
                    .with(Item::from_error("transport", error));
            }
        };
        incompatible(None).with(Item::from_error(name, error))
    }

    pub fn setup_timed_out(&self, step: &str) -> MigrationError {
        self.local(Reason::SetupTimeout, "the other node was not ready in time")
            .with(Item::new(
                step,
                format_args!("not complete after {:?}", self.timeouts.setup),
            ))
    }

    /// Tells the other node why this one ends the transfer. Does not wait.
    pub fn abort(&self, error: &MigrationError) {
        if let Some(instance) = self.instance.get() {
            let details = ErrorDetails::encode(error);
            if let Err(error) = instance.send_signal(SIGNAL_ERROR, &details) {
                tracing::warn!(
                    error = &error as &dyn std::error::Error,
                    "failed to send the details of the error"
                );
            }
            // For the logs of the transport, which shortens the text.
            instance.abort(AbortReason {
                code: error.reason as u32,
                text: error.to_string(),
            });
        }
    }

    /// Ends the transport after the other node has everything. This includes the
    /// reason of an abort.
    pub async fn close(self) {
        if let Some(instance) = self.instance.into_inner() {
            let result = CancelContext::new()
                .with_timeout(CLOSE_TIMEOUT)
                .until_cancelled(instance.shutdown())
                .await;
            if !matches!(result, Ok(Ok(()))) {
                tracing::debug!(?result, "migration transport did not end gracefully");
            }
        }
    }
}

/// Returns an error for data that the other node must not send.
pub fn violation(
    session: &Session,
    channel: &str,
    error: impl std::fmt::Display,
) -> MigrationError {
    session.violation(Item::new(channel, error))
}

pub fn incompatible(node: Option<Role>) -> MigrationError {
    MigrationError::new(Reason::Incompatible, node, "the nodes are not compatible")
}

/// Returns the error of an attempt whose nodes have different protocols. Both
/// nodes report the same one.
pub fn missing_message_types(types: &[u32]) -> MigrationError {
    limit_items(MigrationError {
        items: missing_items(types),
        ..incompatible(None)
    })
}

/// Returns the error of an attempt whose nodes have different VMs. Both nodes
/// report the same one.
pub fn different_vms(comparison: Comparison) -> MigrationError {
    limit_items(MigrationError {
        items: comparison.differences,
        omitted_items: comparison.omitted_differences,
        ..incompatible(Some(Role::Destination))
    })
}

/// Returns the error of a request to run a VM that does not wait for it.
pub fn not_waiting(role: Role) -> MigrationError {
    MigrationError::new(
        Reason::ActionNotAccepted,
        Some(role),
        "the VM does not wait for the client",
    )
}

pub fn cancelled(role: Role) -> MigrationError {
    let node = match role {
        Role::Source => "source",
        Role::Destination => "destination",
    };
    MigrationError::new(
        Reason::Cancelled,
        Some(role),
        format!("a client cancelled the migration on the {node}"),
    )
}

/// Returns the error of an attempt whose VM ran on the destination while pages were
/// missing.
pub fn pages_lost(role: Role, cause: MigrationError) -> MigrationError {
    if cause.reason == Reason::PagesLost {
        return cause;
    }
    let mut items = vec![Item::new("reason", &cause.message)];
    items.extend(cause.items);
    let message = match role {
        // The connection can fail directly after the last page.
        Role::Source => {
            "the VM ran on the destination, which did not confirm that it has all memory"
        }
        Role::Destination => "the VM is lost, because a part of its memory did not arrive",
    };
    limit_items(MigrationError {
        items,
        omitted_items: cause.omitted_items,
        ..MigrationError::new(Reason::PagesLost, cause.node, message)
    })
}

/// Returns settings with which a node fails after `timeout`.
fn failure_detection(timeout: Duration) -> FailureDetection {
    FailureDetection {
        ping_interval: (timeout / 4).max(Duration::from_millis(1)),
        liveness: timeout.max(Duration::from_millis(2)),
        progress: timeout.max(Duration::from_millis(1)),
    }
}

fn control_config() -> ChannelConfig {
    let mut receive = ReceiveConfig::window(2, MAX_CONTROL);
    receive.in_order = true;
    ChannelConfig {
        receive,
        send: SendConfig::buffers(2),
        class: TrafficClass::Control,
        ..Default::default()
    }
}

fn setup_config() -> ChannelConfig {
    let mut receive = ReceiveConfig::window(1, MAX_SETUP);
    receive.in_order = true;
    ChannelConfig {
        receive,
        send: SendConfig::buffers(1),
        ..Default::default()
    }
}

fn memory_config(source: bool, post_copy: bool) -> ChannelConfig {
    let (receive, send) = if source {
        // The guest memory itself does not need a buffer, but a list of pages does.
        let size = match post_copy {
            true => MAX_MAP_BLOCK,
            false => MAX_CONTENT_HEADER,
        };
        let mut send = SendConfig::buffers(MEMORY_WINDOW * 2);
        send.buffer_size = Some(size as u32);
        (ReceiveConfig::none(), send)
    } else {
        let size = MEMORY_CHUNK as u32 + MAX_CONTENT_HEADER as u32;
        (
            ReceiveConfig::window(MEMORY_WINDOW, size),
            SendConfig::buffers(0),
        )
    };
    ChannelConfig {
        receive,
        send,
        guest_memory: GuestMemoryMode::Buffered,
        ..Default::default()
    }
}

fn request_config(source: bool) -> ChannelConfig {
    let (receive, send) = if source {
        (
            ReceiveConfig::window(REQUEST_WINDOW, MAX_CONTENT_HEADER as u32),
            0,
        )
    } else {
        (ReceiveConfig::none(), REQUEST_WINDOW)
    };
    ChannelConfig {
        receive,
        send: SendConfig::buffers(send),
        class: TrafficClass::Control,
        ..Default::default()
    }
}

/// These pages must not wait behind the ones of the memory channel.
fn urgent_config(source: bool) -> ChannelConfig {
    let (receive, send) = if source {
        (ReceiveConfig::none(), REQUEST_WINDOW)
    } else {
        (ReceiveConfig::window(REQUEST_WINDOW, MAX_CONTROL), 0)
    };
    ChannelConfig {
        receive,
        send: SendConfig::buffers(send),
        guest_memory: GuestMemoryMode::Buffered,
        class: TrafficClass::Control,
        ..Default::default()
    }
}

fn unit_config(source: bool) -> ChannelConfig {
    let mut receive = if source {
        ReceiveConfig::none()
    } else {
        ReceiveConfig::window(STATE_WINDOW, (STATE_CHUNK + MAX_CONTENT_HEADER) as u32)
    };
    receive.in_order = true;
    ChannelConfig {
        receive,
        send: SendConfig::buffers(if source { STATE_WINDOW } else { 0 }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use migration_transport_loopback::LoopbackBackend;
    use migration_transport_loopback::LoopbackConfig;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::timer::PolledTimer;
    use test_with_tracing::test;

    const TIMEOUTS: Timeouts = Timeouts {
        setup: SETUP_TIMEOUT,
        peer: Duration::from_secs(5),
        step: STEP_TIMEOUT,
    };

    /// The other node aborts the transfer, and the connection is lost before the
    /// details arrive.
    #[async_test]
    async fn abort_is_more_exact_than_the_lost_connection(driver: DefaultDriver) {
        let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
        let faults = source.faults();
        let nodes = [Role::Source, Role::Destination].map(|role| {
            Session::new(
                role,
                TIMEOUTS,
                Default::default(),
                Default::default(),
                mesh::channel().0,
            )
        });
        let [source_node, destination_node] = &nodes;
        let memory = || GuestMemory::allocate(4096);
        let (channels, _peer) = futures::future::try_join(
            source_node.establish("test", source.into_handle(), memory()),
            destination_node.establish("test", destination.into_handle(), memory()),
        )
        .await
        .unwrap();
        let mut control = channels.control;
        destination_node.instance.get().unwrap().abort(AbortReason {
            code: Reason::Cancelled as u32,
            text: "a client cancelled".into(),
        });
        PolledTimer::new(&driver)
            .sleep(Duration::from_millis(100))
            .await;
        faults.disconnect(0);
        let error = source_node
            .step("step", control.receiver.recv())
            .await
            .unwrap_err();
        assert_eq!(error.reason, Reason::Cancelled, "{error:?}");
        assert_eq!(error.node, Some(Role::Destination));
    }

    /// Each node selects this for what it sends.
    #[async_test]
    async fn nodes_select_the_control_connection() {
        use ControlConnection::Dedicated;
        use ControlConnection::Shared;
        for (connections, source, destination, source_shares, destination_shares) in [
            (2, Dedicated, Shared, false, true),
            (2, Shared, Dedicated, true, false),
            (1, Dedicated, Dedicated, true, true),
        ] {
            let config = LoopbackConfig {
                connections,
                ..Default::default()
            };
            let backends = LoopbackBackend::pair(&config);
            let source = Session::new(
                Role::Source,
                TIMEOUTS,
                source,
                Compression::None,
                mesh::channel().0,
            );
            let destination = Session::new(
                Role::Destination,
                TIMEOUTS,
                destination,
                Compression::None,
                mesh::channel().0,
            );
            let memory = || GuestMemory::allocate(4096);
            let _channels = futures::future::try_join(
                source.establish("test", backends.0.into_handle(), memory()),
                destination.establish("test", backends.1.into_handle(), memory()),
            )
            .await
            .unwrap();
            let bounds = source.instance.get().unwrap().control_delay_bounds();
            assert_eq!(bounds.outbound.bulk_shares_connection, source_shares);
            assert_eq!(bounds.inbound.bulk_shares_connection, destination_shares);
        }
    }

    /// Both nodes must use the same algorithm, but each one selects its threads.
    #[async_test]
    async fn nodes_agree_on_the_compression() {
        let lz4 = |threads| Compression::Lz4 { threads };
        for (source, destination, compressed) in [
            (Compression::None, Compression::None, Some(false)),
            (lz4(1), lz4(3), Some(true)),
            (lz4(2), Compression::None, None),
            (Compression::None, lz4(2), None),
        ] {
            let backends = LoopbackBackend::pair(&LoopbackConfig::default());
            let session = |role, compression| {
                Session::new(
                    role,
                    TIMEOUTS,
                    Default::default(),
                    compression,
                    mesh::channel().0,
                )
            };
            let source = session(Role::Source, source);
            let destination = session(Role::Destination, destination);
            let memory = || GuestMemory::allocate(4096);
            let results = futures::future::join(
                source.establish("test", backends.0.into_handle(), memory()),
                destination.establish("test", backends.1.into_handle(), memory()),
            )
            .await;
            match compressed {
                Some(compressed) => {
                    results.0.unwrap();
                    results.1.unwrap();
                    for node in [&source, &destination] {
                        let negotiated = node.instance.get().unwrap().negotiated().compression;
                        assert_eq!(negotiated.is_some(), compressed);
                    }
                }
                None => {
                    for result in [results.0, results.1] {
                        let Err(error) = result else {
                            panic!("the setup succeeded")
                        };
                        assert_eq!(error.reason, Reason::Incompatible, "{error:?}");
                    }
                }
            }
        }
    }
}
