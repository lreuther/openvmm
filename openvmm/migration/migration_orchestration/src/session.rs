// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What both nodes have in common: setup, control messages, and errors.

use crate::protocol::CONTROL_CHANNEL;
use crate::protocol::ErrorDetails;
use crate::protocol::MAX_CONTROL;
use crate::protocol::MEMORY_CHANNEL;
use crate::protocol::MEMORY_CHUNK;
use crate::protocol::MEMORY_HEADER;
use crate::protocol::MEMORY_WINDOW;
use crate::protocol::SIGNAL_ERROR;
use crate::protocol::STATE_CHANNEL;
use crate::protocol::STATE_CHUNK;
use guestmem::GuestMemory;
use mesh::CancelContext;
use mesh::payload::Protobuf;
use migration_transport::AbortReason;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::ChannelOpenError;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::FailureDetection;
use migration_transport::FatalError;
use migration_transport::GuestMemoryMode;
use migration_transport::InstanceConfig;
use migration_transport::ReceiveConfig;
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
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use openvmm_defs::migration::MigrationEvent;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::StartMigration;
use openvmm_defs::migration::TransferResult;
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
pub const COMPARISON_STEP: &str = "comparison of the VMs";

/// The time limits of an attempt.
#[derive(Debug, Copy, Clone)]
pub struct Timeouts {
    pub setup: Duration,
    peer: Duration,
    step: Duration,
}

impl Timeouts {
    pub fn new(request: &StartMigration) -> Self {
        Self {
            setup: request.setup_timeout.unwrap_or(SETUP_TIMEOUT),
            peer: request.peer_timeout.unwrap_or(PEER_TIMEOUT),
            step: request.step_timeout.unwrap_or(STEP_TIMEOUT),
        }
    }
}

/// The transport and the events of one attempt.
pub struct Session {
    role: Role,
    timeouts: Timeouts,
    instance: Option<TransportInstance>,
    /// `None` after the transfer has ended.
    events: Option<mesh::Sender<MigrationEvent>>,
    last_progress: Instant,
}

/// The channel for the requests of the source.
pub struct Control {
    pub sender: ChannelSender,
    pub receiver: ChannelReceiver,
}

pub struct Channels {
    pub control: Control,
    pub memory: Channel,
    pub state: Channel,
}

impl Session {
    pub fn new(role: Role, timeouts: Timeouts, events: mesh::Sender<MigrationEvent>) -> Self {
        Self {
            role,
            timeouts,
            instance: None,
            events: Some(events),
            last_progress: Instant::now(),
        }
    }

    pub fn event(&self, kind: MigrationEventKind) {
        if let Some(events) = &self.events {
            events.send(MigrationEvent::now(kind));
        }
    }

    /// Reports the end of the transfer. This is the last event, so the channel
    /// closes. A controller that stops the VM waits for this.
    pub fn transfer_ended(&mut self, result: TransferResult) {
        self.event(MigrationEventKind::TransferEnded(result));
        self.events = None;
    }

    /// Reports progress at most once per second.
    pub fn progress(&mut self) {
        if self.last_progress.elapsed() >= Duration::from_secs(1) {
            self.last_progress = Instant::now();
            self.event(MigrationEventKind::Progress);
        }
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
            Err(_) => Err(MigrationError::new(
                Reason::PeerTimeout,
                Some(self.role.peer()),
                "the other node did not continue in time",
            )
            .with(Item::new(
                name,
                format_args!("not complete after {:?}", self.timeouts.step),
            ))),
        }
    }

    /// Finds the cause of a transport error.
    async fn failed_step(&self, name: &str, error: TransportError) -> MigrationError {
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
        let mut signals = self.instance.as_ref()?.signals();
        let mut details = None::<MigrationError>;
        let mut abort = None;
        let mut failure = None;
        // The limit does not start again with each signal.
        let mut limit = CancelContext::new().with_timeout(self.timeouts.peer);
        // An abort is urgent, so it can overtake the signal with its details.
        while details.is_none() || abort.is_none() {
            match limit.until_cancelled(signals.recv()).await {
                Ok(Some(Signal::Peer { code, payload })) if code == SIGNAL_ERROR => {
                    details = decode::<ErrorDetails>(&payload)
                        .ok()
                        .map(ErrorDetails::into_error);
                }
                Ok(Some(Signal::PeerAbort { reason })) if abort.is_none() => {
                    abort = Some(reason);
                    limit = CancelContext::new().with_timeout(DETAILS_TIMEOUT);
                }
                Ok(Some(Signal::Failed { error })) => {
                    failure = Some(self.fatal(&error));
                    break;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        // The reason of the other node is more exact than the failure that
        // follows when it closes its connections.
        details
            .or_else(|| {
                let reason = abort?;
                let peer = Some(self.role.peer());
                Some(MigrationError::new(reason.code.into(), peer, reason.text))
            })
            .or(failure)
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

    /// Connects the nodes, and opens the channels.
    pub async fn establish(
        &mut self,
        id: &str,
        backend: BackendHandle,
        guest_memory: GuestMemory,
    ) -> Result<Channels, MigrationError> {
        let provider = backend.provider.clone();
        let policy = ProviderPolicy::allow([&backend.provider]);
        let backend = BackendRegistry::global()
            .create(backend, &policy, BackendParams::new(self.role))
            .await
            .map_err(|error| {
                self.local(Reason::Internal, "the transport could not start")
                    .with(Item::from_error(provider, &error))
            })?;
        let mut config = InstanceConfig::new(self.role, id);
        config.guest_memory = Some(guest_memory);
        config.timeouts.negotiation = self.timeouts.setup;
        config.timeouts.failure_detection = failure_detection(self.timeouts.peer);
        config.timeouts.abort = CLOSE_TIMEOUT;
        config.timeouts.shutdown = CLOSE_TIMEOUT;
        let instance = TransportInstance::establish(backend, config)
            .await
            .map_err(|error| self.setup_error(&error))?;
        let instance = self.instance.insert(instance);
        let open = async |key: &'static str, config| {
            let result = async {
                let key = ChannelKey::new(key)?;
                instance.open_channel(&key, config).await
            };
            result.await.map_err(|error: ChannelOpenError| (key, error))
        };
        let source = self.role == Role::Source;
        let result = futures::future::try_join3(
            open(CONTROL_CHANNEL, control_config(source)),
            open(MEMORY_CHANNEL, memory_config(source)),
            open(STATE_CHANNEL, state_config(source)),
        )
        .await;
        let (control, memory, state) = match result {
            Ok(channels) => channels,
            Err((key, ChannelOpenError::Transport(error))) => {
                return Err(self.failed_step(key, error).await);
            }
            Err((key, error)) => {
                return Err(incompatible(None).with(Item::from_error(key, &error)));
            }
        };
        let (sender, receiver) = control.split();
        Ok(Channels {
            control: Control { sender, receiver },
            memory,
            state,
        })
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
        if let Some(instance) = &self.instance {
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
        if let Some(instance) = self.instance {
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

pub fn incompatible(node: Option<Role>) -> MigrationError {
    MigrationError::new(Reason::Incompatible, node, "the nodes are not compatible")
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

/// Returns settings with which a node fails after `timeout`.
fn failure_detection(timeout: Duration) -> FailureDetection {
    FailureDetection {
        ping_interval: (timeout / 4).max(Duration::from_millis(1)),
        liveness: timeout.max(Duration::from_millis(2)),
        progress: timeout.max(Duration::from_millis(1)),
    }
}

fn control_config(source: bool) -> ChannelConfig {
    let mut receive = ReceiveConfig::window(if source { 0 } else { 2 }, MAX_CONTROL);
    receive.in_order = true;
    receive.response_buffers = Some(if source { 1 } else { 0 });
    ChannelConfig {
        receive,
        send: SendConfig::buffers(2),
        class: TrafficClass::Control,
        ..Default::default()
    }
}

fn memory_config(source: bool) -> ChannelConfig {
    let (receive, send) = if source {
        let mut send = SendConfig::buffers(MEMORY_WINDOW * 2);
        send.buffer_size = Some(MEMORY_HEADER as u32);
        (ReceiveConfig::none(), send)
    } else {
        let size = MEMORY_CHUNK as u32 + MEMORY_HEADER as u32;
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

fn state_config(source: bool) -> ChannelConfig {
    let mut receive = if source {
        ReceiveConfig::none()
    } else {
        ReceiveConfig::window(8, STATE_CHUNK)
    };
    receive.in_order = true;
    ChannelConfig {
        receive,
        send: SendConfig::buffers(if source { 8 } else { 0 }),
        ..Default::default()
    }
}

pub fn encode<T: Protobuf>(value: T) -> Vec<u8> {
    mesh::payload::encode(value)
}

pub fn decode<T: Protobuf>(data: &[u8]) -> Result<T, mesh::payload::Error> {
    mesh::payload::decode(data)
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

    /// The other node aborts the transfer, and the connection is lost before the
    /// details arrive.
    #[async_test]
    async fn abort_is_more_exact_than_the_lost_connection(driver: DefaultDriver) {
        let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
        let faults = source.faults();
        let timeouts = Timeouts {
            setup: SETUP_TIMEOUT,
            peer: Duration::from_secs(5),
            step: STEP_TIMEOUT,
        };
        let mut nodes = [Role::Source, Role::Destination]
            .map(|role| Session::new(role, timeouts, mesh::channel().0));
        let [source_node, destination_node] = &mut nodes;
        let memory = || GuestMemory::allocate(4096);
        let (channels, _peer) = futures::future::try_join(
            source_node.establish("test", source.into_handle(), memory()),
            destination_node.establish("test", destination.into_handle(), memory()),
        )
        .await
        .unwrap();
        let mut control = channels.control;
        destination_node
            .instance
            .as_ref()
            .unwrap()
            .abort(AbortReason {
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
}
