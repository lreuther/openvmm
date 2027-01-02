// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The calls of the API that a migration needs.

use crate::passing::Registration;
use anyhow::Context as _;
use mesh_rpc::service::Code;
use mesh_rpc::service::Status;
use migration_transport_defs::tcp::TcpConnectionSet;
use openvmm_ttrpc_vmservice as vmservice;
use pal_async::DefaultDriver;
use pal_async::timer::PolledTimer;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::Duration;
use vmservice::MigrationEventKind;
use vmservice::MigrationFinalizeAction;
use vmservice::MigrationPhase;

/// The protocol of the management endpoint.
#[derive(Debug, Copy, Clone, PartialEq, Eq, clap::ValueEnum)]
pub enum Protocol {
    /// gRPC
    Grpc,
    /// ttrpc
    Ttrpc,
}

/// The management endpoint of an OpenVMM process.
#[derive(Debug, Clone, clap::Args)]
pub struct Endpoint {
    /// The Unix socket of the OpenVMM process, see its option --rpc
    #[clap(long, value_name = "PATH")]
    pub rpc: PathBuf,
    /// The protocol for the calls
    #[clap(long, value_enum, default_value = "grpc")]
    pub protocol: Protocol,
}

/// The time limits of an attempt. OpenVMM has a default for each of them.
#[derive(Debug, Copy, Clone, Default, clap::Args)]
pub struct Timeouts {
    /// How long to wait until both nodes are ready to transfer the VM
    #[clap(long, value_name = "MS")]
    pub setup_ms: Option<u32>,
    /// How long the other node can be silent
    #[clap(long, value_name = "MS")]
    pub peer_ms: Option<u32>,
    /// How long one step can take
    #[clap(long, value_name = "MS")]
    pub step_ms: Option<u32>,
}

/// What an attempt needs.
#[derive(Debug)]
pub struct StartParameters {
    /// Identifies the attempt on both nodes.
    pub migration_id: String,
    /// The connections.
    pub connections: TcpConnectionSet,
    /// How the node uses the first connection.
    pub control_connection: vmservice::MigrationControlConnection,
    /// How the node compresses what it sends and receives. `None`: no compression.
    pub compression: Option<vmservice::MigrationCompression>,
    /// The time limits.
    pub timeouts: Timeouts,
    /// The role of the node, with its options.
    pub role: vmservice::start_migration_request::Role,
}

/// The error of a call.
#[derive(Debug, Clone)]
pub struct CallError {
    /// The code of the RPC status. It is only a category.
    pub code: i32,
    /// The text of the RPC status.
    pub message: String,
    /// The exact cause. Calls that do not belong to the migration can fail
    /// without it.
    pub error: Option<Box<vmservice::MigrationError>>,
}

impl std::error::Error for CallError {}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.error {
            Some(error) => f.write_str(&describe_error(error)),
            None => write!(f, "{} (RPC code {})", self.message, self.code),
        }
    }
}

impl From<Status> for CallError {
    fn from(status: Status) -> Self {
        const TYPE: &str = "vmservice.MigrationError";
        let error = status.details.iter().find_map(|detail| {
            // The part in front of the name is only a convention.
            let (_, name) = detail.type_url.rsplit_once('/')?;
            (name == TYPE).then_some(())?;
            prost::Message::decode(detail.value.as_slice())
                .ok()
                .map(Box::new)
        });
        Self {
            code: status.code,
            message: status.message,
            error,
        }
    }
}

impl CallError {
    /// Whether the reply was lost, so the call may have taken effect, or still can.
    pub fn is_reply_lost(&self) -> bool {
        self.error.is_none() && self.code == Code::Unavailable as i32
    }
}

/// Describes an error completely, on several lines.
pub fn describe_error(error: &vmservice::MigrationError) -> String {
    let name = |name: &str, prefix: &str| name.trim_start_matches(prefix).to_owned();
    let mut text = format!(
        "{} [{}",
        error.message,
        name(error.reason().as_str_name(), "MIGRATION_ERROR_REASON_"),
    );
    if error.node() != vmservice::MigrationNode::Unspecified {
        let node = name(error.node().as_str_name(), "MIGRATION_NODE_");
        let _ = write!(text, ", {}", node.to_lowercase());
    }
    if error.guest_event() != vmservice::MigrationGuestEvent::Unspecified {
        let event = error.guest_event().as_str_name();
        let _ = write!(text, ", {}", name(event, "MIGRATION_GUEST_EVENT_"));
    }
    text += "]";
    for item in &error.items {
        let _ = write!(text, "\n  - {}: {}", item.name, item.error);
        if let Some(code) = item.os_error {
            let _ = write!(text, " (OS error {code})");
        }
    }
    if error.omitted_items != 0 {
        let _ = write!(text, "\n  - and {} more", error.omitted_items);
    }
    text
}

/// An OpenVMM process.
pub struct Vmm {
    driver: DefaultDriver,
    endpoint: Endpoint,
    client: mesh_rpc::Client,
}

/// How long a call can fail because the endpoint is not available.
const RECONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const RECONNECT_INTERVAL: Duration = Duration::from_millis(500);
/// How long a call waits for events. It then returns the status, and the client
/// calls again.
const EVENT_WAIT: Duration = Duration::from_secs(30);

impl Vmm {
    /// Returns an object that connects to the endpoint with the first call, and
    /// again if the connection is lost.
    pub fn new(driver: &DefaultDriver, endpoint: &Endpoint) -> Self {
        let mut builder = mesh_rpc::client::ClientBuilder::new();
        builder.retry_timeout(RECONNECT_INTERVAL);
        let dialer = mesh_rpc::client::UnixDialier::new(driver.clone(), &endpoint.rpc);
        Self {
            driver: driver.clone(),
            client: match endpoint.protocol {
                Protocol::Grpc => builder.build_grpc(driver, dialer),
                Protocol::Ttrpc => builder.build(driver, dialer),
            },
            endpoint: endpoint.clone(),
        }
    }

    /// Returns the client for all other calls.
    pub fn client(&self) -> &mesh_rpc::Client {
        &self.client
    }

    /// Fails if OpenVMM cannot migrate VMs over TCP. An older version would
    /// ignore the request to create a destination, and boot the VM.
    pub async fn check_support(&self) -> anyhow::Result<()> {
        let call = self.client.call();
        let capabilities = call.start(vmservice::Vm::CapabilitiesVm, ()).await;
        let capabilities = capabilities
            .map_err(CallError::from)
            .context("failed to query the capabilities of OpenVMM")?;
        let transports = capabilities.migration.unwrap_or_default().transports;
        anyhow::ensure!(
            transports.iter().any(|transport| transport == "tcp"),
            "this version of OpenVMM cannot migrate VMs over TCP"
        );
        Ok(())
    }

    /// Creates a stopped VM.
    pub async fn create_vm(&self, config: vmservice::VmConfig) -> Result<(), CallError> {
        self.create(config, None).await
    }

    /// Returns what the guest sees of each disk. The destination needs this.
    pub async fn disks(&self) -> Result<Vec<vmservice::DiskProperties>, CallError> {
        let disks = vmservice::properties_vm_request::PropertiesType::Disk;
        let request = vmservice::PropertiesVmRequest {
            types: vec![disks as i32],
        };
        let call = self.client.call();
        Ok(call
            .start(vmservice::Vm::PropertiesVm, request)
            .await?
            .disks)
    }

    /// Creates a VM that waits for a migration. `disks` comes from the source.
    pub async fn create_destination(
        &self,
        config: vmservice::VmConfig,
        disks: Vec<vmservice::DiskProperties>,
    ) -> Result<(), CallError> {
        let destination = vmservice::MigrationDestinationConfig { disks };
        self.create(config, Some(destination)).await
    }

    async fn create(
        &self,
        config: vmservice::VmConfig,
        migration_destination: Option<vmservice::MigrationDestinationConfig>,
    ) -> Result<(), CallError> {
        let request = vmservice::CreateVmRequest {
            config: Some(config),
            log_id: String::new(),
            migration_destination,
        };
        let call = self.client.call();
        Ok(call.start(vmservice::Vm::CreateVm, request).await?)
    }

    /// Runs a VM that was created or paused.
    pub async fn resume_vm(&self) -> Result<(), CallError> {
        Ok(self
            .client
            .call()
            .start(vmservice::Vm::ResumeVm, ())
            .await?)
    }

    /// Stops the VM and frees its resources.
    pub async fn teardown_vm(&self) -> Result<(), CallError> {
        let call = self.client.call();
        Ok(call.start(vmservice::Vm::TeardownVm, ()).await?)
    }

    /// Returns the state of the VM, with the status of its latest attempt.
    pub async fn properties(&self) -> Result<vmservice::PropertiesVmResponse, CallError> {
        let request = vmservice::PropertiesVmRequest::default();
        let call = self.client.call();
        Ok(call.start(vmservice::Vm::PropertiesVm, request).await?)
    }

    /// Passes the connections to OpenVMM, and starts an attempt.
    pub async fn start_migration(&self, parameters: StartParameters) -> anyhow::Result<()> {
        let StartParameters {
            migration_id,
            connections,
            control_connection,
            compression,
            timeouts,
            role,
        } = parameters;
        // An accepted request takes the sockets. Otherwise, they are closed
        // together with the registration.
        let mut registration = Registration::connect(&self.driver, &self.endpoint.rpc)
            .await
            .context("failed to connect for the transfer of the sockets")?;
        let mut socket_names = Vec::new();
        for (index, socket) in connections.sockets.into_iter().enumerate() {
            let name = socket_name(index)?;
            registration
                .register(&name, socket)
                .await
                .with_context(|| format!("failed to pass connection {index} to OpenVMM"))?;
            socket_names.push(name);
        }
        let request = vmservice::StartMigrationRequest {
            migration_id,
            role: Some(role),
            transport: Some(vmservice::MigrationTransport {
                backend: Some(vmservice::migration_transport::Backend::Tcp(
                    vmservice::TcpMigrationConnections {
                        token: connections.token.0.into(),
                        socket_names,
                        send_backlog_bytes: connections.terms.send_backlog,
                        receive_backlog_bytes: connections.terms.receive_backlog,
                        control_connection: control_connection as i32,
                    },
                )),
                compression,
            }),
            timeouts: Some(vmservice::MigrationTimeouts {
                setup_ms: timeouts.setup_ms,
                peer_ms: timeouts.peer_ms,
                step_ms: timeouts.step_ms,
            }),
        };
        let call = self.client.call();
        call.start(vmservice::Vm::StartMigration, request)
            .await
            .map_err(CallError::from)?;
        Ok(())
    }

    /// Cancels the transfer. Returns after it has ended on this node.
    pub async fn cancel(&self, migration_id: &str) -> Result<(), CallError> {
        let request = vmservice::CancelMigrationRequest {
            migration_id: migration_id.into(),
        };
        let call = self.client.call();
        Ok(call.start(vmservice::Vm::CancelMigration, request).await?)
    }

    /// Runs or stops the VM on this node.
    pub async fn finalize(
        &self,
        migration_id: &str,
        action: MigrationFinalizeAction,
    ) -> Result<(), CallError> {
        let request = vmservice::FinalizeMigrationRequest {
            migration_id: migration_id.into(),
            action: action as i32,
        };
        let call = self.client.call();
        Ok(call
            .start(vmservice::Vm::FinalizeMigration, request)
            .await?)
    }

    /// Returns the status of an attempt.
    pub async fn status(
        &self,
        migration_id: &str,
    ) -> Result<vmservice::MigrationStatus, CallError> {
        self.repeat(async || {
            let request = vmservice::GetMigrationStatusRequest {
                migration_id: migration_id.into(),
            };
            let call = self.client.call();
            call.start(vmservice::Vm::GetMigrationStatus, request).await
        })
        .await
    }

    /// Repeats a call without an effect until its reply arrives, but only for a limited time.
    async fn repeat<T>(&self, call: impl AsyncFn() -> Result<T, Status>) -> Result<T, CallError> {
        let mut attempts = RECONNECT_TIMEOUT.as_millis() / RECONNECT_INTERVAL.as_millis();
        loop {
            match call().await.map_err(CallError::from) {
                Err(error) if error.is_reply_lost() && attempts != 0 => {
                    attempts -= 1;
                    PolledTimer::new(&self.driver)
                        .sleep(RECONNECT_INTERVAL)
                        .await;
                }
                result => return result,
            }
        }
    }

    /// Waits for events after a sequence number. Can return without an event.
    ///
    /// No event is lost if the connection breaks, because the client continues
    /// with the sequence number.
    pub async fn wait_events(
        &self,
        migration_id: &str,
        after_sequence: u64,
    ) -> Result<vmservice::WaitMigrationEventsResponse, CallError> {
        self.repeat(async || {
            let request = vmservice::WaitMigrationEventsRequest {
                migration_id: migration_id.into(),
                after_sequence,
                max_wait_ms: EVENT_WAIT.as_millis() as u32,
            };
            let call = self.client.call();
            call.start(vmservice::Vm::WaitMigrationEvents, request)
                .await
        })
        .await
    }

    /// Returns all events until the first one of a kind. Fails if the attempt
    /// ends without it.
    pub async fn events_until(
        &self,
        migration_id: &str,
        kind: MigrationEventKind,
    ) -> anyhow::Result<Vec<vmservice::MigrationEvent>> {
        let mut events = Vec::<vmservice::MigrationEvent>::new();
        loop {
            let last = events.last().map_or(0, |event| event.sequence);
            let response = self.wait_events(migration_id, last).await?;
            events.extend(response.events);
            if let Some(index) = events.iter().position(|event| event.kind() == kind) {
                events.truncate(index + 1);
                return Ok(events);
            }
            let status = response.status.unwrap_or_default();
            anyhow::ensure!(
                status.phase() != MigrationPhase::Ended,
                "the attempt ended without {}: {}",
                kind.as_str_name(),
                status
                    .error
                    .as_ref()
                    .map(describe_error)
                    .unwrap_or_default()
            );
        }
    }
}

/// Returns a name for a socket that no other client uses.
fn socket_name(index: usize) -> anyhow::Result<String> {
    Ok(format!("migration-{}-{index}", random_id()?))
}

/// Returns a random text, e.g. for a migration ID.
pub(crate) fn random_id() -> anyhow::Result<String> {
    let bytes = random_bytes()?;
    Ok(bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    }))
}

pub(crate) fn random_bytes() -> anyhow::Result<[u8; 16]> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).context("no random numbers are available")?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn error_details_are_found_and_described() {
        let error = vmservice::MigrationError {
            reason: vmservice::MigrationErrorReason::GuestInitiated as i32,
            node: vmservice::MigrationNode::Source as i32,
            message: "the guest crashed".into(),
            guest_event: vmservice::MigrationGuestEvent::Crash as i32,
            items: vec![vmservice::MigrationErrorItem {
                name: "virtual processor 1".into(),
                error: "triple fault".into(),
                os_error: Some(5),
                ..Default::default()
            }],
            omitted_items: 2,
            ..Default::default()
        };
        let detail = |name: &str| prost_types::Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: prost::Message::encode_to_vec(&error),
        };
        let status = |details| Status {
            code: Code::Aborted as i32,
            message: "text".into(),
            details,
        };
        let details = vec![detail("other.Type"), detail("vmservice.MigrationError")];
        let found = CallError::from(status(details));
        assert_eq!(found.error.as_deref(), Some(&error));
        assert_eq!(
            found.to_string(),
            "the guest crashed [GUEST_INITIATED, source, CRASH]\n  \
             - virtual processor 1: triple fault (OS error 5)\n  \
             - and 2 more"
        );

        let without = CallError::from(status(Vec::new()));
        assert_eq!(without.error, None);
        assert_eq!(without.to_string(), "text (RPC code 10)");
    }
}
