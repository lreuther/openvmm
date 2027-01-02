// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The complete workflow of a migration, as the clients of both nodes see it.

use crate::api::CallError;
use crate::api::StartParameters;
use crate::api::Timeouts;
use crate::api::Vmm;
use crate::api::describe_error;
use crate::api::random_bytes;
use crate::cli::Print;
use crate::cli::Verdict;
use crate::decision::Decision;
use crate::decision::Outcome;
use crate::link::Link;
use crate::link::Message;
use crate::link::VERSION;
use anyhow::Context as _;
use futures::FutureExt;
use mesh::CancelContext;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use openvmm_ttrpc_vmservice as vmservice;
use pal_async::driver::Driver;
use std::net::SocketAddr;
use std::time::Duration;
use vmservice::MigrationEventKind;
use vmservice::MigrationFinalizeAction as Action;
use vmservice::MigrationPhase;
use vmservice::start_migration_request::Role;

/// How long the connections for the migration can take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

const VM_IS_LOST: &str = "the VM is lost. Start it again. Its disks are in the same state as \
                          after a power failure";

/// What the workflow needs from OpenVMM.
pub(crate) trait Node {
    async fn check_support(&self) -> anyhow::Result<()>;
    async fn disks(&self) -> Result<Vec<vmservice::DiskProperties>, CallError>;
    async fn create_destination(
        &self,
        config: vmservice::VmConfig,
        disks: Vec<vmservice::DiskProperties>,
    ) -> Result<(), CallError>;
    async fn teardown_vm(&self) -> Result<(), CallError>;
    async fn start_migration(&self, parameters: StartParameters) -> anyhow::Result<()>;
    async fn wait_events(
        &self,
        id: &str,
        after: u64,
    ) -> Result<vmservice::WaitMigrationEventsResponse, CallError>;
    async fn status(&self, id: &str) -> Result<vmservice::MigrationStatus, CallError>;
    async fn cancel(&self, id: &str) -> Result<(), CallError>;
    async fn finalize(&self, id: &str, action: Action) -> Result<(), CallError>;
}

impl Node for Vmm {
    async fn check_support(&self) -> anyhow::Result<()> {
        self.check_support().await
    }
    async fn disks(&self) -> Result<Vec<vmservice::DiskProperties>, CallError> {
        self.disks().await
    }
    async fn create_destination(
        &self,
        config: vmservice::VmConfig,
        disks: Vec<vmservice::DiskProperties>,
    ) -> Result<(), CallError> {
        self.create_destination(config, disks).await
    }
    async fn teardown_vm(&self) -> Result<(), CallError> {
        self.teardown_vm().await
    }
    async fn start_migration(&self, parameters: StartParameters) -> anyhow::Result<()> {
        self.start_migration(parameters).await
    }
    async fn wait_events(
        &self,
        id: &str,
        after: u64,
    ) -> Result<vmservice::WaitMigrationEventsResponse, CallError> {
        self.wait_events(id, after).await
    }
    async fn status(&self, id: &str) -> Result<vmservice::MigrationStatus, CallError> {
        self.status(id).await
    }
    async fn cancel(&self, id: &str) -> Result<(), CallError> {
        self.cancel(id).await
    }
    async fn finalize(&self, id: &str, action: Action) -> Result<(), CallError> {
        self.finalize(id, action).await
    }
}

/// Why a request to finalize an attempt did not succeed.
#[derive(Debug)]
enum FinalizeError {
    /// OpenVMM rejected the request, or the action failed.
    Failed(CallError),
    /// The reply was lost. The status shows the result: the attempt has ended, or OpenVMM waits
    /// for another request.
    ReplyLost(CallError),
    /// It is not known whether OpenVMM accepted the request, or still will. Another request
    /// could conflict with it.
    Undecided(String),
}

impl std::fmt::Display for FinalizeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(error) | Self::ReplyLost(error) => error.fmt(f),
            Self::Undecided(error) => f.write_str(error),
        }
    }
}

/// The events and the status of an attempt on one node.
struct Attempt<'a, N> {
    node: &'a N,
    id: &'a str,
    print: Print<'a>,
    events: Vec<vmservice::MigrationEvent>,
    status: vmservice::MigrationStatus,
}

impl<'a, N: Node> Attempt<'a, N> {
    fn new(node: &'a N, id: &'a str, print: Print<'a>) -> Self {
        Self {
            node,
            id,
            print,
            events: Vec::new(),
            status: Default::default(),
        }
    }

    /// Waits for new events, and prints them. Can return without an event. The
    /// caller can drop the future, and call the function again.
    async fn wait(&mut self) -> Result<(), CallError> {
        let last = self.events.last().map_or(0, |event| event.sequence);
        let response = self.node.wait_events(self.id, last).await?;
        for event in response.events {
            let first = self.events.first().unwrap_or(&event).time_unix_ms;
            (self.print)(&format!(
                "[{:>6} ms] {}",
                event.time_unix_ms.saturating_sub(first),
                event
                    .kind()
                    .as_str_name()
                    .trim_start_matches("MIGRATION_EVENT_KIND_"),
            ));
            self.events.push(event);
        }
        self.status = response.status.unwrap_or_default();
        Ok(())
    }

    /// Whether an event happened.
    fn has(&self, kind: MigrationEventKind) -> bool {
        self.events.iter().any(|event| event.kind() == kind)
    }

    /// Runs or stops the VM on this node.
    ///
    /// A lost reply does not show whether the request arrived. So this reads the status after
    /// each one, and repeats the request only if OpenVMM still waits for it. `self.status` is
    /// current after a failure, unless the error is [`FinalizeError::Undecided`].
    async fn finalize(&mut self, action: Action) -> Result<(), FinalizeError> {
        const ATTEMPTS: u32 = 3;
        let mut lost = None;
        for _ in 0..ATTEMPTS {
            let Err(error) = self.node.finalize(self.id, action).await else {
                return Ok(());
            };
            let has_started = match self.wait_for_action().await {
                Ok(has_started) => has_started,
                Err(status) => {
                    let text = format!("{error}\nthe status is not available: {status}");
                    return Err(FinalizeError::Undecided(text));
                }
            };
            if !error.is_reply_lost() {
                // OpenVMM can reject a repeated request because it has accepted the first one.
                return Err(match lost {
                    Some(lost) if has_started || self.has_ended() => FinalizeError::ReplyLost(lost),
                    _ => FinalizeError::Failed(error),
                });
            }
            let mut actions = self.status.allowed_actions();
            if has_started || self.has_ended() || !actions.any(|allowed| allowed == action) {
                return Err(FinalizeError::ReplyLost(error));
            }
            lost = Some(error);
        }
        let error = lost.expect("there was an attempt");
        let text = format!("{error}\n{ATTEMPTS} requests seem to be lost: {action:?}");
        Err(FinalizeError::Undecided(text))
    }

    /// Waits as long as OpenVMM executes an action. Returns whether it did. Afterwards, the
    /// attempt has ended, or it needs a request to continue.
    async fn wait_for_action(&mut self) -> Result<bool, CallError> {
        self.status = self.node.status(self.id).await?;
        let mut has_started = false;
        while self.status.pending_action() != Action::Unspecified
            || self.status.phase() == MigrationPhase::Finalizing
        {
            has_started = true;
            self.wait().await?;
        }
        Ok(has_started)
    }

    async fn wait_for_end(&mut self) -> Result<(), CallError> {
        while !self.has_ended() {
            self.wait().await?;
        }
        // The status can be newer than the events.
        let last = self.events.last().map_or(0, |event| event.sequence);
        if last < self.status.last_sequence {
            self.wait().await?;
        }
        if let Some(memory) = &self.status.post_copy {
            (self.print)(&describe_missing_memory(memory));
        }
        if let Some(time) = &self.status.blackout_time {
            (self.print)(&describe_blackout(time));
        }
        Ok(())
    }

    fn has_ended(&self) -> bool {
        self.status.phase() == MigrationPhase::Ended
    }

    fn recovery(&self) -> vmservice::MigrationRecoveryState {
        let recovery = self.status.recovery.as_ref();
        recovery.map_or_else(Default::default, |recovery| recovery.state())
    }

    /// Whether the source lost the VM, or cannot control it any more.
    fn vm_is_lost(&self) -> bool {
        if self.recovery() == vmservice::MigrationRecoveryState::Unusable {
            return true;
        }
        let reason = self.status.error.as_ref().map(|error| error.reason());
        self.has_ended()
            && matches!(
                reason,
                Some(
                    vmservice::MigrationErrorReason::WorkerTerminated
                        | vmservice::MigrationErrorReason::WorkerNotStopped
                )
            )
    }

    /// Whether the VM ran on the destination, and the node does not have, or does not
    /// know of, the complete memory.
    fn pages_are_lost(&self) -> bool {
        let error = self.status.error.as_ref();
        error.is_some_and(|error| error.reason() == vmservice::MigrationErrorReason::PagesLost)
    }

    /// Whether the VM ran on the destination, and ended before its memory was complete, for
    /// any reason.
    fn ran_without_all_memory(&self) -> bool {
        self.status.vm_has_run
            && self.status.post_copy.is_some()
            && self.status.result() != vmservice::MigrationResult::Succeeded
    }

    fn describe_failure(&self) -> String {
        match &self.status.error {
            Some(error) => describe_error(error),
            None => "the attempt ended".into(),
        }
    }

    /// Returns what happened on a destination whose attempt has ended.
    fn outcome(&self, error: String) -> Outcome {
        use vmservice::MigrationVmExecution as Execution;
        if self.pages_are_lost() || self.ran_without_all_memory() {
            return Outcome::Lost { error };
        }
        if self.has(MigrationEventKind::BlackoutEnded) {
            return Outcome::Moved;
        }
        // Only this value is a proof.
        if self.status.vm_execution() != Execution::NeverRan {
            return Outcome::Unknown { error };
        }
        // The source must not use a disk that the destination can still change.
        let unresolved = self.status.unresolved_resources.iter();
        let names = unresolved.map(|r| r.name.as_str()).collect::<Vec<_>>();
        if !names.is_empty() {
            let names = names.join(", ");
            let error = format!("{error}\nthe destination may still use {names}");
            return Outcome::Unknown { error };
        }
        Outcome::NeverRan { error }
    }
}

/// Describes why the source does not continue the VM.
pub(crate) fn describe_recovery(recovery: &vmservice::MigrationRecovery) -> Option<String> {
    use vmservice::MigrationRecoveryState as State;
    let text = match recovery.state() {
        State::Unspecified | State::Recovered => return None,
        State::Retryable => "the source could not continue the VM, but this can be repeated",
        State::Unusable => "the source lost the VM",
    };
    let error = recovery.error.as_ref();
    let error = error.map(|error| format!(": {}", describe_error(error)));
    Some(text.to_owned() + &error.unwrap_or_default())
}

/// Describes the blackout time of an attempt.
pub(crate) fn describe_blackout(time: &vmservice::MigrationBlackoutTime) -> String {
    let ms = |us| us as f64 / 1000.0;
    let mut text = format!("blackout: {:.0} ms", ms(time.duration_us));
    if time.uncertainty_us != 0 {
        text += &format!(" (± {:.1} ms)", ms(time.uncertainty_us));
    }
    text
}

/// Describes the memory that was missing when the VM could run on the destination.
pub(crate) fn describe_missing_memory(memory: &vmservice::MigrationPostCopyStatus) -> String {
    let mib = |pages| pages as f64 / 256.0;
    format!(
        "missing memory: {:.1} MiB at first, {:.1} MiB after {} ms. The VM waited for {} pages",
        mib(memory.initial_missing_pages),
        mib(memory.missing_pages),
        memory.duration_ms,
        memory.requested_pages,
    )
}

/// The options of the source.
pub(crate) struct SourceOptions {
    pub migration_id: String,
    pub connections: u32,
    pub limits: TcpStreamLimits,
    pub control_connection: vmservice::MigrationControlConnection,
    pub compression: Option<vmservice::MigrationCompression>,
    pub timeouts: Timeouts,
    pub options: vmservice::MigrationSourceOptions,
    /// How long to wait for the outcome on the destination after the transfer.
    pub outcome_timeout: Duration,
}

/// The options of the destination.
pub(crate) struct DestinationOptions {
    pub config: vmservice::VmConfig,
    pub control_connection: vmservice::MigrationControlConnection,
    pub compression: Option<vmservice::MigrationCompression>,
    pub timeouts: Timeouts,
    pub options: vmservice::MigrationDestinationOptions,
}

/// Moves the VM of a node to the node whose client listens on `address`.
pub(crate) async fn run_source(
    driver: &(impl ?Sized + Driver),
    node: &impl Node,
    address: SocketAddr,
    options: SourceOptions,
    print: Print<'_>,
) -> anyhow::Result<Verdict> {
    let id = options.migration_id.as_str();
    node.check_support().await?;
    let mut link = Link::connect(driver, address, &options.limits).await?;
    print(&format!("migration ID: {id}"));
    if let Err(error) = start_source(driver, node, address, &options, &mut link).await {
        // The other client must not wait for a source that never starts. It does
        // not matter if it already knows.
        let error_text = format!("{error:#}");
        let _ = link.send(&Message::Failed { error: error_text }).await;
        return Err(error);
    }

    let mut attempt = Attempt::new(node, id, print);
    while !attempt.has_ended() && attempt.status.phase() != MigrationPhase::AwaitingFinalize {
        let waited = attempt.wait().await;
        waited.context("OpenVMM on the source does not respond")?;
    }
    if attempt.status.error.is_some() {
        print(&attempt.describe_failure());
    }
    // If the source continues the VM, or could not, the destination does not matter. The VM
    // never had the permission to run there.
    if !attempt.status.ownership_transfer_ready && needs_repair(&attempt) {
        return Ok(Verdict::Undecided);
    }
    let outcome = if attempt.has_ended() && !attempt.vm_is_lost() {
        None
    } else {
        receive_outcome(&mut link, options.outcome_timeout, print).await
    };
    let decision = Decision::new(&attempt.status, outcome.as_ref());
    let action = match decision {
        Decision::Nothing => None,
        Decision::Stop => Some(Action::Stop),
        Decision::Resume => Some(Action::Resume),
        Decision::AskOperator if attempt.pages_are_lost() => {
            print(
                "The VM ran on the destination, and cannot continue on the source.\n\
                 Find out with \"migration_client status\" on the destination whether it still\n\
                 runs there. Then use \"migration_client finalize --action stop\" on the source",
            );
            return Ok(Verdict::Undecided);
        }
        Decision::AskOperator => {
            print(
                "The VM is stopped on the source, and it may run on the destination.\n\
                 Find out with \"migration_client status\" on the destination. Then use\n\
                 \"migration_client finalize\" on the source:\n  \
                 - with \"--action stop\", if the VM runs on the destination\n  \
                 - with \"--action resume\", if vm_execution is NeverRan there after \
                 \"--action stop\"\n    or \"cancel\" succeeded there",
            );
            return Ok(Verdict::Undecided);
        }
    };
    if let Some(action) = action {
        match attempt.finalize(action).await {
            Ok(()) => {}
            Err(FinalizeError::Undecided(error)) => {
                let action = match action {
                    Action::Resume => "resume",
                    _ => "stop",
                };
                print(&format!(
                    "{error}\n\
                     The source may still wait. Find out with \"migration_client status\" on the \
                     source.\nIf it accepts this action, use \"migration_client finalize --action \
                     {action}\" there",
                ));
                return Ok(Verdict::Undecided);
            }
            Err(_) if needs_repair(&attempt) => return Ok(Verdict::Undecided),
            // The status shows the result.
            Err(FinalizeError::ReplyLost(_)) if attempt.has_ended() => {}
            Err(_) if attempt.vm_is_lost() => {}
            Err(FinalizeError::Failed(error) | FinalizeError::ReplyLost(error)) => {
                return Err(error.into());
            }
        }
    }
    // Shows the events that the action caused.
    attempt.wait_for_end().await?;
    if matches!(outcome, Some(Outcome::Lost { .. })) {
        print(VM_IS_LOST);
        return Ok(Verdict::Lost);
    }
    let moved = matches!(outcome, Some(Outcome::Moved));
    if attempt.vm_is_lost() && !moved {
        if let Some(text) = attempt.status.recovery.as_ref().and_then(describe_recovery) {
            print(&text);
        }
        print("the source lost the VM, and it does not run on the destination");
        return Ok(Verdict::Undecided);
    }
    if moved {
        print("the VM moved to the destination");
        return Ok(Verdict::Done);
    }
    print("the VM stays on the source");
    Ok(Verdict::NotMoved)
}

/// Whether the source could not continue the VM because an external resource is missing. Prints
/// what the operator must do.
fn needs_repair<N: Node>(attempt: &Attempt<'_, N>) -> bool {
    let recovery = attempt.status.recovery.as_ref().filter(|recovery| {
        !attempt.has_ended() && recovery.state() == vmservice::MigrationRecoveryState::Retryable
    });
    let Some(text) = recovery.and_then(describe_recovery) else {
        return false;
    };
    (attempt.print)(&format!(
        "{text}\n\
         The VM is stopped, and it did not run on the destination. Repair what is missing on the\n\
         source. Then use \"migration_client finalize --action resume\" there",
    ));
    true
}

/// Prepares the destination, and starts the attempt on both nodes.
async fn start_source(
    driver: &(impl ?Sized + Driver),
    node: &impl Node,
    address: SocketAddr,
    options: &SourceOptions,
    link: &mut Link,
) -> anyhow::Result<()> {
    let token = ConnectionToken(random_bytes()?);
    let disks = node.disks().await;
    let disks = disks.context("OpenVMM on the source did not describe its disks")?;
    link.send(&Message::Offer {
        version: VERSION,
        migration_id: options.migration_id.clone(),
        token: token.0,
        connections: options.connections,
        disks: disks.iter().map(prost::Message::encode_to_vec).collect(),
    })
    .await?;
    expect(link, Message::Ready).await?;
    let connect = connect_instance(driver, address, token, options.connections, &options.limits);
    let connections = in_time(connect).await?;
    expect(link, Message::Started).await?;
    let start = node.start_migration(StartParameters {
        migration_id: options.migration_id.clone(),
        connections,
        control_connection: options.control_connection,
        compression: options.compression.clone(),
        timeouts: options.timeouts,
        role: Role::Source(options.options.clone()),
    });
    start
        .await
        .context("OpenVMM on the source did not accept the migration")
}

async fn expect(link: &mut Link, expected: Message) -> anyhow::Result<()> {
    match link.receive().await? {
        message if message == expected => Ok(()),
        Message::Failed { error } => anyhow::bail!("the destination is not ready: {error}"),
        message => anyhow::bail!("unexpected message of the other client: {message:?}"),
    }
}

/// Limits the time to establish the connections for the migration.
async fn in_time<E: std::error::Error + Send + Sync + 'static>(
    connect: impl Future<Output = Result<TcpConnectionSet, E>>,
) -> anyhow::Result<TcpConnectionSet> {
    CancelContext::new()
        .with_timeout(CONNECT_TIMEOUT)
        .until_cancelled(connect)
        .await
        .context("the connections for the migration were not established in time")?
        .context("failed to establish the connections for the migration")
}

/// Returns `None` if the client cannot learn the outcome.
async fn receive_outcome(link: &mut Link, timeout: Duration, print: Print<'_>) -> Option<Outcome> {
    let message = CancelContext::new()
        .with_timeout(timeout)
        .until_cancelled(link.receive())
        .await
        .context("the other client did not send the outcome in time")
        .flatten();
    match message {
        Ok(Message::Finished(outcome)) => {
            match &outcome {
                Outcome::Moved => {}
                Outcome::NeverRan { error }
                | Outcome::Unknown { error }
                | Outcome::Lost { error } => {
                    print(&format!("destination: {error}"));
                }
            }
            Some(outcome)
        }
        Ok(message) => {
            print(&format!(
                "unexpected message of the other client: {message:?}"
            ));
            None
        }
        Err(error) => {
            print(&format!("{error:#}"));
            None
        }
    }
}

/// Receives one VM with this configuration.
pub(crate) async fn run_destination(
    driver: &(impl ?Sized + Driver),
    node: &impl Node,
    listener: &MigrationListener,
    options: DestinationOptions,
    print: Print<'_>,
) -> anyhow::Result<Verdict> {
    node.check_support().await?;
    let mut link = Link::accept(driver, listener).await?;
    let started = start_destination(node, listener, options, &mut link);
    let id = match started.await {
        Ok(id) => id,
        Err(error) => {
            let error_text = format!("{error:#}");
            let _ = link.send(&Message::Failed { error: error_text }).await;
            return Err(error);
        }
    };
    print(&format!("migration ID: {id}"));

    let mut attempt = Attempt::new(node, &id, print);
    let outcome = finish_destination(&mut attempt, &mut link).await;
    // The source keeps the VM stopped if this message is lost.
    if let Err(error) = link.send(&Message::Finished(outcome.clone())).await {
        print(&format!("{error:#}"));
    }
    Ok(match outcome {
        Outcome::Moved => {
            print("the VM runs on the destination, unless it was paused before");
            Verdict::Done
        }
        Outcome::NeverRan { error } => {
            print(&error);
            print("the VM did not run on the destination");
            Verdict::NotMoved
        }
        Outcome::Unknown { error } => {
            print(&error);
            print(
                "The VM may run on the destination, or it can still start or use resources there.\n\
                 Find out with \"migration_client status\" on the destination. If it still waits, use\n\
                 \"migration_client finalize\" there, with \"--action resume\" or \"--action stop\".\n\
                 Do not run the VM on the source before this is clear",
            );
            Verdict::Undecided
        }
        Outcome::Lost { error } => {
            print(&error);
            print(VM_IS_LOST);
            Verdict::Lost
        }
    })
}

/// Creates the VM, and starts the attempt. Returns its ID.
async fn start_destination(
    node: &impl Node,
    listener: &MigrationListener,
    options: DestinationOptions,
    link: &mut Link,
) -> anyhow::Result<String> {
    let (migration_id, token, connections, disks) = match link.receive().await? {
        Message::Offer {
            version: VERSION,
            migration_id,
            token,
            connections,
            disks,
        } => (migration_id, ConnectionToken(token), connections, disks),
        Message::Offer { version, .. } => {
            anyhow::bail!("the other client has version {version} instead of {VERSION}")
        }
        message => anyhow::bail!("unexpected message of the other client: {message:?}"),
    };
    let disks = disks
        .iter()
        .map(|disk| prost::Message::decode(disk.as_slice()));
    let disks = disks.collect::<Result<_, _>>();
    let disks = disks.context("the other client sent an invalid disk")?;
    let create = node.create_destination(options.config, disks).await;
    create.context("OpenVMM on the destination did not create the VM")?;
    let started = async {
        link.send(&Message::Ready).await?;
        // The source client can fail before it connects.
        let connections = futures::select_biased! {
            connections = in_time(listener.accept_instance(token, connections)).fuse() => {
                connections?
            }
            message = link.receive().fuse() => match message? {
                Message::Failed { error } => anyhow::bail!("the source is not ready: {error}"),
                message => anyhow::bail!("unexpected message of the other client: {message:?}"),
            },
        };
        let start = node.start_migration(StartParameters {
            migration_id: migration_id.clone(),
            connections,
            control_connection: options.control_connection,
            compression: options.compression,
            timeouts: options.timeouts,
            role: Role::Destination(options.options),
        });
        start
            .await
            .context("OpenVMM on the destination did not accept the migration")?;
        link.send(&Message::Started).await
    };
    if let Err(error) = started.await {
        // Nobody else knows this VM.
        if let Err(teardown) = node.teardown_vm().await {
            tracing::warn!(
                error = &teardown as &dyn std::error::Error,
                "failed to remove the VM"
            );
        }
        return Err(error);
    }
    Ok(migration_id)
}

/// Runs the VM as soon as this is allowed. Returns what happened to it.
async fn finish_destination<N: Node>(attempt: &mut Attempt<'_, N>, link: &mut Link) -> Outcome {
    let mut link_works = true;
    while !attempt.has(MigrationEventKind::OwnershipTransferReady) {
        if attempt.has_ended() {
            return attempt.outcome(attempt.describe_failure());
        }
        let message = async {
            match link_works {
                true => link.receive().await,
                false => std::future::pending().await,
            }
        };
        futures::select_biased! {
            waited = attempt.wait().fuse() => if let Err(error) = waited {
                // This client did not ask OpenVMM to run the VM, and will not.
                return Outcome::NeverRan {
                    error: format!("OpenVMM on the destination does not respond: {error}"),
                };
            },
            message = message.fuse() => match message {
                // OpenVMM on the source did not accept the migration.
                Ok(Message::Failed { error }) => {
                    link_works = false;
                    (attempt.print)(&format!("the source is not ready: {error}"));
                    // The event that ends the attempt follows.
                    let _ = attempt.node.cancel(attempt.id).await;
                }
                // The nodes do not need the clients for the transfer.
                Ok(_) | Err(_) => link_works = false,
            }
        }
    }

    // A client that manages shared resources, e.g. storage leases or network
    // policies, transfers their ownership here.

    let error = match attempt.finalize(Action::Resume).await {
        Ok(()) => {
            // Shows the last events. The result is certain without them.
            let _ = attempt.wait_for_end().await;
            return Outcome::Moved;
        }
        // The VM can still start. If this client stopped it now, it could destroy a VM that
        // runs.
        Err(FinalizeError::Undecided(error)) => return Outcome::Unknown { error },
        Err(error) => error.to_string(),
    };
    // The VM did not start, and must not start later.
    if !attempt.has_ended()
        && let Err(stop) = attempt.finalize(Action::Stop).await
        && (matches!(stop, FinalizeError::Undecided(_)) || !attempt.has_ended())
    {
        return Outcome::Unknown {
            error: format!("{error}\nthe VM did not stop: {stop}"),
        };
    }
    if let Err(lost) = attempt.wait_for_end().await {
        return Outcome::Unknown {
            error: format!("OpenVMM on the destination does not respond: {lost}"),
        };
    }
    attempt.outcome(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use parking_lot::Mutex;
    use std::sync::Arc;
    use test_with_tracing::test;
    use vmservice::MigrationEventKind::*;
    use vmservice::MigrationRecoveryState;
    use vmservice::MigrationVmExecution as Execution;

    /// An OpenVMM process that behaves as the test wants.
    #[derive(Default)]
    struct FakeNode {
        create_fails: bool,
        start_fails: bool,
        /// The events after the attempt started, with the status of the last one.
        started: (Vec<MigrationEventKind>, vmservice::MigrationStatus),
        /// The result of RESUME, and what the status shows afterwards.
        resume: Option<(Result<(), CallError>, Vec<MigrationEventKind>)>,
        vm_has_run: bool,
        /// The status after RESUME, if it is not the usual one.
        resumed: Option<vmservice::MigrationStatus>,
        /// The process ends when it is asked to run the VM.
        dies: bool,
        /// The number of requests to run the VM that do not arrive.
        lost_requests: usize,
        /// After RESUME, the node executes it for a while, and then shows this.
        late: Option<(Vec<MigrationEventKind>, vmservice::MigrationStatus)>,
        state: Mutex<State>,
    }

    #[derive(Default)]
    struct State {
        calls: Vec<&'static str>,
        events: Vec<vmservice::MigrationEvent>,
        status: vmservice::MigrationStatus,
        dead: bool,
    }

    impl State {
        fn push(&mut self, kinds: &[MigrationEventKind], status: &vmservice::MigrationStatus) {
            for &kind in kinds {
                self.events.push(vmservice::MigrationEvent {
                    sequence: self.events.len() as u64 + 1,
                    kind: kind as i32,
                    time_unix_ms: 1000 + self.events.len() as u64,
                    status: None,
                });
            }
            self.status = status.clone();
            self.status.last_sequence = self.events.len() as u64;
        }
    }

    fn migration_error(message: &str) -> vmservice::MigrationError {
        vmservice::MigrationError {
            message: message.into(),
            ..Default::default()
        }
    }

    fn call_error(message: &str) -> CallError {
        CallError {
            code: 13,
            message: message.into(),
            error: Some(Box::new(migration_error(message))),
        }
    }

    fn disk() -> vmservice::DiskProperties {
        vmservice::DiskProperties {
            disk_name: "scsi0/0".into(),
            sector_count: 1 << 40,
            ..Default::default()
        }
    }

    /// The connection broke before the reply arrived.
    fn lost() -> CallError {
        CallError {
            code: 14,
            message: "unavailable".into(),
            error: None,
        }
    }

    fn status(phase: MigrationPhase) -> vmservice::MigrationStatus {
        vmservice::MigrationStatus {
            phase: phase as i32,
            ..Default::default()
        }
    }

    fn failed(phase: MigrationPhase) -> vmservice::MigrationStatus {
        let execution = match phase {
            MigrationPhase::Ended => Execution::NeverRan,
            _ => Execution::MayStart,
        };
        vmservice::MigrationStatus {
            error: Some(migration_error("transfer failed")),
            vm_execution: execution as i32,
            ..status(phase)
        }
    }

    /// The transfer is complete, and OpenVMM waits for the client.
    fn waits() -> vmservice::MigrationStatus {
        vmservice::MigrationStatus {
            allowed_actions: vec![Action::Resume as i32, Action::Stop as i32],
            ownership_transfer_ready: true,
            ..status(MigrationPhase::AwaitingFinalize)
        }
    }

    /// The source could not continue the VM.
    fn not_recovered(
        phase: MigrationPhase,
        state: MigrationRecoveryState,
    ) -> vmservice::MigrationStatus {
        vmservice::MigrationStatus {
            recovery: Some(vmservice::MigrationRecovery {
                state: state as i32,
                error: Some(migration_error("scsi0/0")),
                failures: 1,
            }),
            ..failed(phase)
        }
    }

    impl Node for FakeNode {
        async fn check_support(&self) -> anyhow::Result<()> {
            Ok(())
        }

        async fn disks(&self) -> Result<Vec<vmservice::DiskProperties>, CallError> {
            Ok(vec![disk()])
        }

        async fn create_destination(
            &self,
            _: vmservice::VmConfig,
            disks: Vec<vmservice::DiskProperties>,
        ) -> Result<(), CallError> {
            assert_eq!(disks, [disk()]);
            self.state.lock().calls.push("create");
            match self.create_fails {
                true => Err(call_error("no memory")),
                false => Ok(()),
            }
        }

        async fn teardown_vm(&self) -> Result<(), CallError> {
            self.state.lock().calls.push("teardown");
            Ok(())
        }

        async fn start_migration(&self, parameters: StartParameters) -> anyhow::Result<()> {
            assert_eq!(parameters.migration_id, "m");
            assert_eq!(parameters.connections.sockets.len(), 3);
            let mut state = self.state.lock();
            state.calls.push("start");
            anyhow::ensure!(!self.start_fails, "not accepted");
            let (events, status) = &self.started;
            state.push(events, status);
            Ok(())
        }

        async fn wait_events(
            &self,
            _: &str,
            after: u64,
        ) -> Result<vmservice::WaitMigrationEventsResponse, CallError> {
            let (response, has_late) = {
                let mut state = self.state.lock();
                if state.dead {
                    return Err(lost());
                }
                let has_late = state.status.pending_action() != Action::Unspecified;
                if has_late {
                    let (events, status) = self.late.as_ref().unwrap();
                    state.push(events, status);
                }
                let response = vmservice::WaitMigrationEventsResponse {
                    events: state.events[after as usize..].to_vec(),
                    status: Some(state.status.clone()),
                };
                (response, has_late)
            };
            // The call also ends after a time limit, if there is no event.
            if response.events.is_empty() && !has_late {
                // Only another call changes something.
                std::future::pending::<()>().await;
            }
            Ok(response)
        }

        async fn status(&self, _: &str) -> Result<vmservice::MigrationStatus, CallError> {
            let state = self.state.lock();
            match state.dead {
                true => Err(lost()),
                false => Ok(state.status.clone()),
            }
        }

        async fn cancel(&self, _: &str) -> Result<(), CallError> {
            let mut state = self.state.lock();
            state.calls.push("cancel");
            state.push(&[TransferEnded, Ended], &failed(MigrationPhase::Ended));
            Ok(())
        }

        async fn finalize(&self, _: &str, action: Action) -> Result<(), CallError> {
            let mut state = self.state.lock();
            let mut ended = status(MigrationPhase::Ended);
            ended.vm_execution = Execution::NeverRan as i32;
            if action == Action::Stop {
                state.calls.push("stop");
                if state.status.phase() != MigrationPhase::Ended {
                    state.push(&[Ended], &ended);
                }
                return Ok(());
            }
            state.calls.push("resume");
            let requests = state.calls.iter().filter(|&&call| call == "resume");
            if requests.count() <= self.lost_requests {
                return Err(lost());
            }
            state.dead = self.dies;
            let (result, events) = self.resume.clone().unwrap();
            if self.vm_has_run || events.contains(&BlackoutEnded) {
                ended.vm_has_run = true;
                ended.vm_execution = Execution::Ran as i32;
            }
            state.push(&events, self.resumed.as_ref().unwrap_or(&ended));
            if self.late.is_some() {
                state.status = status(MigrationPhase::Finalizing);
                state.status.pending_action = Action::Resume as i32;
            }
            result
        }
    }

    impl FakeNode {
        fn started(events: &[MigrationEventKind], status: vmservice::MigrationStatus) -> Self {
            Self {
                started: (events.to_vec(), status),
                ..Default::default()
            }
        }

        /// A source that waits for its client. It can continue the VM.
        fn source_waits() -> Self {
            Self {
                resume: Some((Ok(()), vec![BlackoutEnded, Ended])),
                ..Self::started(
                    &[BlackoutStarted, OwnershipTransferReady, TransferEnded],
                    waits(),
                )
            }
        }

        /// A destination that can run the VM, with the result of RESUME.
        fn destination(result: Result<(), CallError>, events: &[MigrationEventKind]) -> Self {
            Self {
                resume: Some((result, events.to_vec())),
                ..Self::started(&[SetupDone, OwnershipTransferReady, TransferEnded], waits())
            }
        }

        fn calls(&self) -> Vec<&'static str> {
            self.state.lock().calls.clone()
        }
    }

    fn listen(driver: &DefaultDriver) -> MigrationListener {
        let any = "127.0.0.1:0".parse().unwrap();
        let limits = TcpStreamLimits::default();
        MigrationListener::bind(Arc::new(driver.clone()), any, &limits).unwrap()
    }

    fn options() -> SourceOptions {
        SourceOptions {
            migration_id: "m".into(),
            connections: 3,
            limits: TcpStreamLimits::default(),
            control_connection: Default::default(),
            compression: None,
            timeouts: Timeouts::default(),
            options: Default::default(),
            outcome_timeout: Duration::from_secs(5),
        }
    }

    fn print(text: &str) {
        tracing::info!(text, "output");
    }

    /// Runs both clients.
    async fn migrate(
        driver: &DefaultDriver,
        source: &FakeNode,
        destination: &FakeNode,
    ) -> [anyhow::Result<Verdict>; 2] {
        let listener = listen(driver);
        let source = run_source(driver, source, listener.local_addr(), options(), &print);
        let options = DestinationOptions {
            config: Default::default(),
            control_connection: Default::default(),
            compression: None,
            timeouts: Timeouts::default(),
            options: Default::default(),
        };
        let destination = run_destination(driver, destination, &listener, options, &print);
        futures::future::join(source, destination).await.into()
    }

    /// Checks the verdicts, and the actions after the attempt started.
    async fn check(
        driver: &DefaultDriver,
        [source, destination]: [FakeNode; 2],
        verdicts: [Verdict; 2],
        [source_calls, destination_calls]: [&[&str]; 2],
    ) {
        let results = migrate(driver, &source, &destination).await;
        assert_eq!(results.map(Result::unwrap), verdicts);
        assert_eq!(source.calls()[1..], *source_calls);
        assert_eq!(destination.calls()[2..], *destination_calls);
    }

    #[async_test]
    async fn source_stops_only_after_the_vm_moved(driver: DefaultDriver) {
        let moved = [Verdict::Done; 2];
        let nodes = [
            FakeNode::source_waits(),
            FakeNode::destination(Ok(()), &[BlackoutEnded, Ended]),
        ];
        check(&driver, nodes, moved, [&["stop"], &["resume"]]).await;
        // The reply is lost, but the events show that the action succeeded.
        let nodes = [
            FakeNode::source_waits(),
            FakeNode::destination(Err(lost()), &[BlackoutEnded, Ended]),
        ];
        check(&driver, nodes, moved, [&["stop"], &["resume"]]).await;
        // The source did not receive the confirmation of the destination.
        let mut source = FakeNode::source_waits();
        source.started.1 = failed(MigrationPhase::AwaitingFinalize);
        let nodes = [
            source,
            FakeNode::destination(Ok(()), &[BlackoutEnded, Ended]),
        ];
        check(&driver, nodes, moved, [&["stop"], &["resume"]]).await;
    }

    #[async_test]
    async fn source_continues_if_the_vm_never_ran(driver: DefaultDriver) {
        let stays = [Verdict::NotMoved; 2];
        // The destination cannot restore the VM.
        let nodes = [
            FakeNode::source_waits(),
            FakeNode::destination(Err(call_error("restore failed")), &[Ended]),
        ];
        check(&driver, nodes, stays, [&["resume"], &["resume"]]).await;
        // It waits for another request.
        let mut destination = FakeNode::destination(Err(call_error("no disk")), &[]);
        destination.resumed = Some(waits());
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, stays, [&["resume"], &["resume", "stop"]]).await;
        // The reply is lost, and the action had no effect.
        let nodes = [
            FakeNode::source_waits(),
            FakeNode::destination(Err(lost()), &[Ended]),
        ];
        check(&driver, nodes, stays, [&["resume"], &["resume"]]).await;
        // The transfer failed on the destination after the source was ready.
        let ended = failed(MigrationPhase::Ended);
        let failed_destination = || FakeNode::started(&[TransferEnded, Ended], ended.clone());
        let nodes = [FakeNode::source_waits(), failed_destination()];
        check(&driver, nodes, stays, [&["resume"], &[]]).await;
        // The transfer failed before that, so the source continued by itself.
        let nodes = [
            FakeNode::started(&[TransferEnded, Ended], ended.clone()),
            failed_destination(),
        ];
        check(&driver, nodes, stays, [&[], &[]]).await;
    }

    #[async_test]
    async fn source_waits_without_proof(driver: DefaultDriver) {
        let undecided = [Verdict::Undecided; 2];
        // The VM ran before the action failed.
        let mut destination = FakeNode::destination(Err(call_error("failed")), &[Ended]);
        destination.vm_has_run = true;
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, undecided, [&[], &["resume"]]).await;
        // OpenVMM on the destination does not respond any more.
        let mut destination = FakeNode::destination(Err(lost()), &[]);
        destination.dies = true;
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, undecided, [&[], &["resume"]]).await;
        // An old version does not say whether the VM ran.
        let mut destination = FakeNode::destination(Err(call_error("failed")), &[Ended]);
        destination.resumed = Some(status(MigrationPhase::Ended));
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, undecided, [&[], &["resume"]]).await;
        // The VM never ran, but the destination can still write to a disk.
        let mut destination = FakeNode::destination(Err(call_error("failed")), &[Ended]);
        let mut status = failed(MigrationPhase::Ended);
        status.unresolved_resources = vec![vmservice::MigrationUnresolvedResource {
            name: "scsi0/0".into(),
            ..Default::default()
        }];
        destination.resumed = Some(status);
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, undecided, [&[], &["resume"]]).await;
    }

    /// The connection was lost before all memory had arrived.
    #[async_test]
    async fn lost_vm_runs_nowhere(driver: DefaultDriver) {
        let lost_pages = |phase| {
            let mut status = failed(phase);
            status.vm_has_run = true;
            status.vm_execution = Execution::Ran as i32;
            let error = status.error.as_mut().unwrap();
            error.reason = vmservice::MigrationErrorReason::PagesLost as i32;
            status
        };
        let source = || {
            let events = [BlackoutStarted, PostCopyStarted, TransferEnded];
            FakeNode::started(&events, lost_pages(MigrationPhase::AwaitingFinalize))
        };
        let mut destination = FakeNode::destination(
            Err(call_error("lost")),
            &[BlackoutEnded, TransferEnded, Ended],
        );
        destination.resumed = Some(lost_pages(MigrationPhase::Ended));
        let nodes = [source(), destination];
        let calls: [&[&str]; 2] = [&["stop"], &["resume"]];
        check(&driver, nodes, [Verdict::Lost; 2], calls).await;
        // The VM ended for another reason before all memory had arrived.
        let mut destination = FakeNode::destination(
            Err(call_error("the VM worker terminated")),
            &[BlackoutEnded, TransferEnded, Ended],
        );
        let mut status = failed(MigrationPhase::Ended);
        status.vm_has_run = true;
        status.vm_execution = Execution::Ran as i32;
        status.post_copy = Some(Default::default());
        destination.resumed = Some(status);
        check(&driver, [source(), destination], [Verdict::Lost; 2], calls).await;
        // The connection failed directly after the last memory.
        let nodes = [
            source(),
            FakeNode::destination(Ok(()), &[BlackoutEnded, TransferEnded, Ended]),
        ];
        check(&driver, nodes, [Verdict::Done; 2], [&["stop"], &["resume"]]).await;
    }

    #[async_test]
    async fn lost_request_is_repeated(driver: DefaultDriver) {
        let moved = [Verdict::Done; 2];
        // Also the reply to the last request can be lost.
        for reply in [Ok(()), Err(lost())] {
            let mut destination = FakeNode::destination(reply, &[BlackoutEnded, Ended]);
            destination.lost_requests = 2;
            let nodes = [FakeNode::source_waits(), destination];
            check(&driver, nodes, moved, [&["stop"], &["resume"; 3]]).await;
        }
        // The first request was only delayed, so OpenVMM rejects the second one.
        let rejected = Err(call_error("the action is not accepted now"));
        let mut destination = FakeNode::destination(rejected, &[BlackoutEnded, Ended]);
        destination.lost_requests = 1;
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, moved, [&["stop"], &["resume"; 2]]).await;

        // The source uses the same rules.
        let mut source = FakeNode::source_waits();
        source.lost_requests = 2;
        let destination = FakeNode::destination(Err(call_error("restore failed")), &[Ended]);
        let calls: [&[&str]; 2] = [&["resume"; 3], &["resume"]];
        check(
            &driver,
            [source, destination],
            [Verdict::NotMoved; 2],
            calls,
        )
        .await;
    }

    /// OpenVMM still waits for the action, so there is no event for which the client could wait.
    /// But a request can still arrive.
    #[async_test]
    async fn operator_decides_if_all_requests_are_lost(driver: DefaultDriver) {
        let mut destination = FakeNode::destination(Ok(()), &[BlackoutEnded, Ended]);
        destination.lost_requests = usize::MAX;
        let nodes = [FakeNode::source_waits(), destination];
        let undecided = [Verdict::Undecided; 2];
        check(&driver, nodes, undecided, [&[], &["resume"; 3]]).await;

        let mut source = FakeNode::source_waits();
        source.lost_requests = usize::MAX;
        let destination = FakeNode::destination(Err(call_error("restore failed")), &[Ended]);
        let verdicts = [Verdict::Undecided, Verdict::NotMoved];
        let calls: [&[&str]; 2] = [&["resume"; 3], &["resume"]];
        check(&driver, [source, destination], verdicts, calls).await;
    }

    /// The reply is lost, and OpenVMM still executes the action.
    #[async_test]
    async fn accepted_action_is_observed(driver: DefaultDriver) {
        let mut destination = FakeNode::destination(Err(lost()), &[]);
        let mut ended = status(MigrationPhase::Ended);
        ended.vm_execution = Execution::Ran as i32;
        destination.late = Some((vec![BlackoutEnded, Ended], ended));
        let nodes = [FakeNode::source_waits(), destination];
        let moved = [Verdict::Done; 2];
        check(&driver, nodes, moved, [&["stop"], &["resume"]]).await;

        // It fails, and OpenVMM waits for another request.
        let mut destination = FakeNode::destination(Err(lost()), &[]);
        let mut unavailable = waits();
        unavailable.error = Some(migration_error("a disk is not available"));
        destination.late = Some((Vec::new(), unavailable));
        let nodes = [FakeNode::source_waits(), destination];
        let stays = [Verdict::NotMoved; 2];
        check(&driver, nodes, stays, [&["resume"], &["resume", "stop"]]).await;
    }

    /// The VM did not move, but it does not run on the source either.
    #[async_test]
    async fn failed_return_is_reported(driver: DefaultDriver) {
        use MigrationRecoveryState::*;
        let ended = || FakeNode::started(&[TransferEnded, Ended], failed(MigrationPhase::Ended));
        let verdicts = [Verdict::Undecided, Verdict::NotMoved];
        // The source tried it without a request.
        for (phase, state) in [
            (MigrationPhase::AwaitingFinalize, Retryable),
            (MigrationPhase::Ended, Unusable),
        ] {
            let source = FakeNode::started(&[TransferEnded], not_recovered(phase, state));
            check(&driver, [source, ended()], verdicts, [&[], &[]]).await;
        }
        // The client asked for it.
        for (phase, state) in [
            (MigrationPhase::AwaitingFinalize, Retryable),
            (MigrationPhase::Ended, Unusable),
        ] {
            let mut source = FakeNode::source_waits();
            source.resume = Some((Err(call_error("scsi0/0")), Vec::new()));
            source.resumed = Some(not_recovered(phase, state));
            check(&driver, [source, ended()], verdicts, [&["resume"], &[]]).await;
        }
    }

    /// The VM worker of the source terminates.
    #[async_test]
    async fn lost_source_is_reported(driver: DefaultDriver) {
        let mut lost_vm = failed(MigrationPhase::Ended);
        lost_vm.error.as_mut().unwrap().reason =
            vmservice::MigrationErrorReason::WorkerTerminated as i32;
        let source = || FakeNode::started(&[TransferEnded, Ended], lost_vm.clone());
        // The destination has everything.
        let nodes = [
            source(),
            FakeNode::destination(Ok(()), &[BlackoutEnded, Ended]),
        ];
        check(&driver, nodes, [Verdict::Done; 2], [&[], &["resume"]]).await;
        let destination = FakeNode::started(&[TransferEnded, Ended], failed(MigrationPhase::Ended));
        let verdicts = [Verdict::Undecided, Verdict::NotMoved];
        check(&driver, [source(), destination], verdicts, [&[], &[]]).await;
    }

    /// The client of the destination ends before it sends the outcome.
    #[async_test]
    async fn source_waits_if_the_other_client_is_lost(driver: DefaultDriver) {
        let listener = listen(&driver);
        let source = FakeNode::source_waits();
        let destination = async {
            let mut link = Link::accept(&driver, &listener).await?;
            let Message::Offer { token, .. } = link.receive().await? else {
                panic!("unexpected message");
            };
            link.send(&Message::Ready).await?;
            let token = ConnectionToken(token);
            let connections = listener.accept_instance(token, 3).await?;
            link.send(&Message::Started).await?;
            anyhow::Ok(connections)
        };
        let address = listener.local_addr();
        let source_client = run_source(&driver, &source, address, options(), &print);
        let (verdict, connections) = futures::future::join(source_client, destination).await;
        connections.unwrap();
        assert_eq!(verdict.unwrap(), Verdict::Undecided);
        assert_eq!(source.calls(), ["start"]);
    }

    #[async_test]
    async fn both_clients_learn_why_an_attempt_cannot_start(driver: DefaultDriver) {
        // OpenVMM on the source rejects the request.
        let source = FakeNode {
            start_fails: true,
            ..Default::default()
        };
        let destination = FakeNode::started(&[], status(MigrationPhase::Setup));
        let [source_result, destination_result] = migrate(&driver, &source, &destination).await;
        let error = format!("{:#}", source_result.unwrap_err());
        assert!(error.contains("not accepted"), "{error}");
        assert_eq!(destination_result.unwrap(), Verdict::NotMoved);
        assert_eq!(destination.calls(), ["create", "start", "cancel"]);

        // The destination does not get a VM, or does not accept the attempt.
        for (create_fails, expected, calls) in [
            (true, "no memory", &["create"][..]),
            (false, "not accepted", &["create", "start", "teardown"]),
        ] {
            let source = FakeNode::source_waits();
            let destination = FakeNode {
                create_fails,
                start_fails: true,
                ..Default::default()
            };
            for result in migrate(&driver, &source, &destination).await {
                let error = format!("{:#}", result.unwrap_err());
                assert!(error.contains(expected), "{error}");
            }
            assert_eq!(source.calls(), [""; 0]);
            assert_eq!(destination.calls(), calls);
        }
    }
}
