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
    async fn cancel(&self, id: &str) -> Result<(), CallError> {
        self.cancel(id).await
    }
    async fn finalize(&self, id: &str, action: Action) -> Result<(), CallError> {
        self.finalize(id, action).await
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

    /// Runs the VM on this node. Tries again if the request did not arrive.
    async fn resume(&self) -> Result<(), CallError> {
        const ATTEMPTS: u32 = 3;
        for _ in 1..ATTEMPTS {
            match self.node.finalize(self.id, Action::Resume).await {
                Err(error) if error.is_reply_lost() => {
                    // Returns immediately, because there are events.
                    let status = self.node.wait_events(self.id, 0).await?.status;
                    let mut actions = status.iter().flat_map(|status| status.allowed_actions());
                    if !actions.any(|action| action == Action::Resume) {
                        // OpenVMM accepted it.
                        return Err(error);
                    }
                }
                result => return result,
            }
        }
        self.node.finalize(self.id, Action::Resume).await
    }

    async fn wait_for_end(&mut self) -> Result<(), CallError> {
        while !self.has_ended() {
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

    /// Whether the node lost the VM, or cannot control it any more.
    fn vm_is_lost(&self) -> bool {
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
    pub timeouts: Timeouts,
    pub options: vmservice::MigrationSourceOptions,
    /// How long to wait for the outcome on the destination after the transfer.
    pub outcome_timeout: Duration,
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
    let mut link = Link::connect(driver, address, &TcpStreamLimits::default()).await?;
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
    // If the source continues the VM, the destination does not matter.
    let outcome = if attempt.has_ended() && !attempt.vm_is_lost() {
        None
    } else {
        receive_outcome(&mut link, options.outcome_timeout, print).await
    };
    let decision = Decision::new(&attempt.status, outcome.as_ref());
    match decision {
        Decision::Nothing => {}
        Decision::Stop => node.finalize(id, Action::Stop).await?,
        Decision::Resume => node.finalize(id, Action::Resume).await?,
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
                 - with \"--action resume\", if vm_has_run is false there, and after \
                 \"--action stop\"\n    or \"cancel\" succeeded there",
            );
            return Ok(Verdict::Undecided);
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
    let limits = TcpStreamLimits::default();
    let connect = connect_instance(driver, address, token, options.connections, &limits);
    let connections = in_time(connect).await?;
    expect(link, Message::Started).await?;
    let start = node.start_migration(StartParameters {
        migration_id: options.migration_id.clone(),
        connections,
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
    config: vmservice::VmConfig,
    timeouts: Timeouts,
    options: vmservice::MigrationDestinationOptions,
    print: Print<'_>,
) -> anyhow::Result<Verdict> {
    node.check_support().await?;
    let mut link = Link::accept(driver, listener).await?;
    let started = start_destination(node, listener, config, timeouts, options, &mut link);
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
            print("the VM may have run on the destination");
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
    config: vmservice::VmConfig,
    timeouts: Timeouts,
    options: vmservice::MigrationDestinationOptions,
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
    let create = node.create_destination(config, disks).await;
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
            timeouts,
            role: Role::Destination(options),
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
            return Outcome::NeverRan {
                error: attempt.describe_failure(),
            };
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

    let error = match attempt.resume().await {
        Ok(()) => {
            // Shows the last events. The result is certain without them.
            let _ = attempt.wait_for_end().await;
            return Outcome::Moved;
        }
        Err(error) => error,
    };
    // If only the reply was lost, the action continues. Otherwise, the client has
    // to make sure that the VM cannot start later.
    if !error.is_reply_lost()
        && let Err(stop) = attempt.node.finalize(attempt.id, Action::Stop).await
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
    let error = error.to_string();
    if attempt.pages_are_lost() || attempt.ran_without_all_memory() {
        Outcome::Lost { error }
    } else if attempt.has(MigrationEventKind::BlackoutEnded) {
        Outcome::Moved
    } else if attempt.status.vm_has_run {
        Outcome::Unknown { error }
    } else {
        Outcome::NeverRan { error }
    }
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
        }
    }

    fn call_error(message: &str) -> CallError {
        CallError {
            code: 13,
            message: message.into(),
            error: Some(vmservice::MigrationError {
                message: message.into(),
                ..Default::default()
            }),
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
        vmservice::MigrationStatus {
            error: call_error("transfer failed").error,
            ..status(phase)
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
            let response = {
                let state = self.state.lock();
                if state.dead {
                    return Err(lost());
                }
                vmservice::WaitMigrationEventsResponse {
                    events: state.events[after as usize..].to_vec(),
                    status: Some(state.status.clone()),
                }
            };
            if response.events.is_empty() {
                // Only another call changes something.
                std::future::pending::<()>().await;
            }
            Ok(response)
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
            ended.vm_has_run = self.vm_has_run;
            let (result, events) = self.resume.clone().unwrap();
            state.push(&events, self.resumed.as_ref().unwrap_or(&ended));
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
                    status(MigrationPhase::AwaitingFinalize),
                )
            }
        }

        /// A destination that can run the VM, with the result of RESUME.
        fn destination(result: Result<(), CallError>, events: &[MigrationEventKind]) -> Self {
            Self {
                resume: Some((result, events.to_vec())),
                ..Self::started(
                    &[SetupDone, OwnershipTransferReady, TransferEnded],
                    status(MigrationPhase::AwaitingFinalize),
                )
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
        let config = vmservice::VmConfig::default();
        let timeouts = Timeouts::default();
        let source = run_source(driver, source, listener.local_addr(), options(), &print);
        let options = Default::default();
        let destination = run_destination(
            driver,
            destination,
            &listener,
            config,
            timeouts,
            options,
            &print,
        );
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
        check(&driver, nodes, undecided, [&[], &["resume", "stop"]]).await;
        // OpenVMM on the destination does not respond any more.
        let mut destination = FakeNode::destination(Err(lost()), &[]);
        destination.dies = true;
        let nodes = [FakeNode::source_waits(), destination];
        check(&driver, nodes, undecided, [&[], &["resume"]]).await;
    }

    /// The connection was lost before all memory had arrived.
    #[async_test]
    async fn lost_vm_runs_nowhere(driver: DefaultDriver) {
        let lost_pages = |phase| {
            let mut status = failed(phase);
            status.vm_has_run = true;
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
        let calls: [&[&str]; 2] = [&["stop"], &["resume", "stop"]];
        check(&driver, nodes, [Verdict::Lost; 2], calls).await;
        // The VM ended for another reason before all memory had arrived.
        let mut destination = FakeNode::destination(
            Err(call_error("the VM worker terminated")),
            &[BlackoutEnded, TransferEnded, Ended],
        );
        let mut status = failed(MigrationPhase::Ended);
        status.vm_has_run = true;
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
        let mut destination = FakeNode::destination(Ok(()), &[BlackoutEnded, Ended]);
        destination.started.1.allowed_actions = vec![Action::Resume as i32];
        destination.lost_requests = 2;
        let nodes = [FakeNode::source_waits(), destination];
        let calls: [&[&str]; 2] = [&["stop"], &["resume"; 3]];
        check(&driver, nodes, [Verdict::Done; 2], calls).await;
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
