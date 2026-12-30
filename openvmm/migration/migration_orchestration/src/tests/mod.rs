// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs both nodes in one process, with a VM that only consists of memory.

mod contracts;
mod memory;
mod observability;
mod other_node;
mod passes;
#[cfg(any(windows, target_os = "linux"))]
mod post_copy;
mod resources;
mod simulation;

use crate::gate::Gate;
use crate::protocol::ControlMessage;
use crate::protocol::GuestMemoryPages;
use crate::protocol::MessageType;
use crate::protocol::OwnershipTransferReady;
use crate::protocol::PROTOCOL;
use crate::protocol::PageRange;
use crate::protocol::SETUP_CHANNEL;
use crate::protocol::Selection;
use crate::protocol::StateUnitData;
use crate::protocol::VmDescription;
use crate::protocol::encode_header;
use crate::run_destination;
use crate::run_source;
use crate::session::ControlChannels;
use crate::session::DataChannels;
use crate::session::Session;
use crate::session::Timeouts;
use crate::session::data_channels;
use futures::FutureExt;
use futures::StreamExt;
use guestmem::GuestMemory;
use memory::TestMemory;
use memory_range::MemoryRange;
use mesh::CancelContext;
use mesh::rpc::RpcSend;
use migration_transport::Channel;
use migration_transport::ChannelSender;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::SendOptions;
use migration_transport_defs::Role;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackBackendProvider;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::LoopbackFaults;
use openvmm_defs::migration::BlackoutTime;
use openvmm_defs::migration::GuestEvent;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MigrationEventKind::*;
use openvmm_defs::migration::MigrationReport;
use openvmm_defs::migration::ReadinessPolicy;
use openvmm_defs::migration::ReturnResult;
use openvmm_defs::migration::StartMigration;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use openvmm_defs::migration::VmSettings;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::async_test;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use parking_lot::Mutex;
use simulation::Behavior;
use simulation::Call;
use simulation::Operation;
use simulation::State;
use simulation::VmBuilder;
use simulation::guest_error;
use simulation::unit_name;
use simulation::unit_state;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use test_with_tracing::test;
use tracing::instrument::WithSubscriber;

migration_transport::register_backend_providers! {
    LoopbackBackendProvider,
}

const RAM: u64 = 8 * 1024 * 1024;
const GAP: u64 = 1024 * 1024;

/// A VM with two RAM ranges. The second one is not aligned to a large page.
fn large_vm() -> VmBuilder {
    VmBuilder {
        ram: vec![
            MemoryRange::new(0..RAM / 2),
            MemoryRange::new(RAM / 2 + GAP..RAM + GAP),
        ],
        ..Default::default()
    }
}

struct Nodes {
    source: Node,
    destination: Node,
    faults: LoopbackFaults,
}

/// A node with its owner and its controller.
struct Node {
    role: Role,
    cancel: mesh::Cancel,
    /// The events, without the blackout time.
    events: mesh::Receiver<MigrationEventKind>,
    /// The results of [`ReturnEnded`], which `events` also contains.
    returns: futures::lock::Mutex<mesh::Receiver<ReturnResult>>,
    blackout: Arc<Mutex<Option<BlackoutTime>>>,
    memory: Arc<TestMemory>,
    units: Arc<Mutex<State>>,
    /// The controller knows that the processors can start.
    can_start: Arc<AtomicBool>,
    client: mesh::Sender<Call>,
    /// The VM exists until this is dropped.
    owner: Option<Task<()>>,
}

struct Params {
    start: StartMigrationParams,
    cancel: mesh::Cancel,
    reports: mesh::Receiver<MigrationReport>,
}

fn params(role: Role, backend: LoopbackBackend) -> Params {
    let (cancel_context, cancel) = CancelContext::new().with_cancel();
    let (send, reports) = mesh::channel();
    let start = StartMigrationParams {
        userfaultfd: None,
        request: StartMigration {
            migration_id: "test".into(),
            role,
            backend: backend.into_handle(),
            setup_timeout: Some(Duration::from_secs(5)),
            peer_timeout: None,
            step_timeout: Some(Duration::from_secs(5)),
            settings: VmSettings {
                hypervisor: "test".into(),
                hyperv_enlightenments: true,
                vmbus: true,
                serial_ports: vec![0],
                hardware: Vec::new(),
            },
            verify_memory_checksums: false,
            verify_received_pages: true,
            allow_post_copy: false,
            // Other tests set this.
            readiness: ReadinessPolicy {
                max_passes: 0,
                ..Default::default()
            },
            memory_walkers: 2,
        },
        cancel: cancel_context,
        reports: send,
    };
    Params {
        start,
        cancel,
        reports,
    }
}

impl Node {
    fn start(driver: &impl Spawn, params: Params, vm: &VmBuilder, memory: Arc<TestMemory>) -> Self {
        let Params {
            start,
            cancel,
            mut reports,
        } = params;
        let role = start.request.role;
        let (vm_with_units, units) = vm.build(role, &memory);
        let (client, requests) = mesh::channel();
        let (owner, owner_task) = vm.owner(units.clone(), requests);
        let node = match role {
            Role::Source => run_source(start, vm_with_units, owner).boxed(),
            Role::Destination => run_destination(start, vm_with_units, owner).boxed(),
        };
        // A test can thus read the log of its nodes.
        let node = node.with_current_subscriber();
        driver.spawn("node", node).detach();
        let (send, events) = mesh::channel();
        let (send_return, returns) = mesh::channel();
        let can_start = Arc::new(AtomicBool::new(false));
        let blackout = Arc::new(Mutex::new(None));
        let controller = {
            let can_start = can_start.clone();
            let blackout = blackout.clone();
            async move {
                while let Some(report) = reports.next().await {
                    match report {
                        MigrationReport::Event(mut event) => {
                            if let BlackoutEnded { time, .. } | PeerBlackoutEnded { time } =
                                &mut event.kind
                            {
                                *blackout.lock() = time.take();
                            }
                            if let ReturnEnded(result) = &event.kind {
                                send_return.send(result.clone());
                            }
                            send.send(event.kind);
                        }
                        MigrationReport::ProcessorsCanStart(rpc) => {
                            can_start.store(true, Ordering::Relaxed);
                            rpc.complete(());
                        }
                    }
                }
            }
        };
        driver.spawn("controller", controller).detach();
        Self {
            role,
            cancel,
            events,
            returns: returns.into(),
            blackout,
            memory,
            units,
            can_start,
            client,
            owner: Some(driver.spawn("owner", owner_task)),
        }
    }

    /// Returns the events up to the end of the attempt.
    async fn events(&mut self) -> Vec<MigrationEventKind> {
        (&mut self.events).collect().await
    }

    /// Returns the events up to the end of the transfer.
    async fn transfer(&mut self) -> Vec<MigrationEventKind> {
        let mut events = Vec::new();
        while !matches!(events.last(), Some(TransferEnded(_))) {
            match self.events.next().await {
                Some(event) => events.push(event),
                None => panic!("the transfer has not ended: {events:?}"),
            }
        }
        events
    }

    /// Waits until the transfer has failed on this node.
    async fn error(&mut self) -> MigrationError {
        let events = self.transfer().await;
        match events.last() {
            Some(TransferEnded(TransferResult::Ended(error))) => error.clone(),
            _ => panic!("unexpected events: {events:?}"),
        }
    }

    /// Runs the VM on this node.
    async fn resume(&self) -> Result<(), MigrationError> {
        let mut returns = self.returns.lock().await;
        // The source can have tried this by itself.
        while returns.try_recv().is_ok() {}
        self.client.call(Call::Resume, ()).await.unwrap()?;
        if self.role == Role::Destination {
            return Ok(());
        }
        match returns.next().await.expect("the source reports the result") {
            ReturnResult::Complete { .. } => Ok(()),
            ReturnResult::Retryable(error) | ReturnResult::Unusable(error) => Err(error),
        }
    }

    async fn inspect(&self) -> String {
        let mut inspection = inspect::inspect("", inspect::send(&self.client, Call::Inspect));
        inspection.resolve().await;
        inspection.results().to_string()
    }

    /// Whether the owner has the units again, and whether all of them run.
    async fn returned(&self) -> Option<bool> {
        if self.owner.is_some() {
            self.client.call(Call::Settle, ()).await.unwrap();
        }
        let state = self.units.lock();
        state.returned.then(|| {
            let running = state.running[0];
            assert!(state.running.iter().all(|&unit| unit == running));
            running
        })
    }
}

impl Nodes {
    fn start(vm: &VmBuilder) -> Self {
        Self::start_with(vm, vm, |_, _| {})
    }

    /// `change` can change the parameters of the source and of the destination.
    fn start_with(
        source_vm: &VmBuilder,
        destination_vm: &VmBuilder,
        change: impl FnOnce(&mut StartMigration, &mut StartMigration),
    ) -> Self {
        Self::start_prepared(source_vm, destination_vm, |_| {}, change)
    }

    /// `prepare` can change the memory of the source.
    fn start_prepared(
        source_vm: &VmBuilder,
        destination_vm: &VmBuilder,
        prepare: impl FnOnce(&TestMemory),
        change: impl FnOnce(&mut StartMigration, &mut StartMigration),
    ) -> Self {
        let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (source, destination) = LoopbackBackend::pair(&LoopbackConfig {
            connections: 2,
            ..Default::default()
        });
        let faults = source.faults();
        let mut source = params(Role::Source, source);
        let mut destination = params(Role::Destination, destination);
        change(&mut source.start.request, &mut destination.start.request);
        let memory = source_vm.memory();
        for ram in &source_vm.ram {
            for page in (ram.start()..ram.end()).step_by(4096) {
                memory.write(page, page ^ 0x5555);
            }
        }
        prepare(&memory);
        let empty = destination_vm.destination_memory();
        Self {
            source: Node::start(&driver, source, source_vm, memory),
            destination: Node::start(&driver, destination, destination_vm, empty),
            faults,
        }
    }
}

/// The other node, which the test controls.
struct Peer {
    session: Session,
    channels: ControlChannels,
}

impl Peer {
    async fn connect(params: StartMigrationParams, memory: GuestMemory) -> Self {
        let timeouts = Timeouts::new(&params.request);
        let StartMigration { role, backend, .. } = params.request;
        let session = Session::new(role, timeouts, mesh::channel().0);
        let channels = session.establish("test", backend, memory).await.unwrap();
        Self { session, channels }
    }
}

/// Sends a message as the other node.
async fn send(
    session: &Session,
    channels: &ControlChannels,
    message: ControlMessage,
) -> Result<(), MigrationError> {
    let channel = match message.channel() {
        SETUP_CHANNEL => &channels.setup,
        _ => &channels.control,
    };
    send_raw(session, &channel.sender, &message.encode()).await
}

async fn send_raw(
    session: &Session,
    sender: &ChannelSender,
    data: &[u8],
) -> Result<(), MigrationError> {
    let options = SendOptions::default();
    let send = sender.send(Message::new().copy(data), &options);
    session.step("send", send).await.map(|_| ())
}

/// Receives a message as the other node. Ignores requests for the time, unless
/// the test expects one.
async fn receive(
    session: &Session,
    channels: &mut ControlChannels,
    message_type: MessageType,
) -> Result<ControlMessage, MigrationError> {
    let setup = matches!(
        message_type,
        MessageType::VM_AND_FEATURE_DESCRIPTION
            | MessageType::VM_AND_FEATURE_COMPARISON
            | MessageType::FEATURE_AND_CHANNEL_SELECTION
    );
    let channel = match setup {
        true => &mut channels.setup,
        false => &mut channels.control,
    };
    loop {
        let message = session.step("receive", channel.receiver.recv()).await?;
        let message = message.expect("the channel is open");
        let content = ControlMessage::decode(message.data()).unwrap();
        message.ack();
        if content.message_type() == message_type {
            return Ok(content);
        }
        assert_eq!(
            content.message_type(),
            MessageType::CLOCK_COMPARISON_REQUEST
        );
    }
}

/// Completes the setup as the source.
async fn set_up_as_source(
    session: &Session,
    channels: &mut ControlChannels,
    description: VmDescription,
) -> Result<DataChannels, MigrationError> {
    let units = description.units.len();
    let features = description.required_features.clone();
    send(session, channels, ControlMessage::Offer(PROTOCOL.offer())).await?;
    receive(session, channels, MessageType::PROTOCOL_REPLY).await?;
    send(
        session,
        channels,
        ControlMessage::Description(Box::new(description)),
    )
    .await?;
    receive(session, channels, MessageType::VM_AND_FEATURE_COMPARISON).await?;
    let selection = Selection {
        features: features.clone(),
        channels: data_channels(units, !features.is_empty()),
    };
    send(session, channels, ControlMessage::Selection(selection)).await?;
    session.open_data(units, !features.is_empty()).await
}

/// Completes the setup as the destination.
async fn set_up_as_destination(
    session: &Session,
    channels: &mut ControlChannels,
) -> Result<DataChannels, MigrationError> {
    let offer = receive(session, channels, MessageType::PROTOCOL_OFFER).await?;
    let ControlMessage::Offer(offer) = offer else {
        unreachable!()
    };
    let (reply, _) = PROTOCOL.reply(&offer);
    send(session, channels, ControlMessage::Reply(reply)).await?;
    let description = receive(session, channels, MessageType::VM_AND_FEATURE_DESCRIPTION).await?;
    let ControlMessage::Description(description) = description else {
        unreachable!()
    };
    let comparison = ControlMessage::Comparison(Default::default());
    send(session, channels, comparison).await?;
    receive(
        session,
        channels,
        MessageType::FEATURE_AND_CHANNEL_SELECTION,
    )
    .await?;
    let post_copy = description.requires_post_copy();
    session.open_data(description.units.len(), post_copy).await
}

#[async_test]
async fn vm_moves() {
    // The client does not have to wait for the transfer.
    for early in [true, false] {
        let mut nodes = Nodes::start(&large_vm());
        let mut destination = Vec::new();
        if !early {
            destination = nodes.destination.transfer().await;
            let state = nodes.destination.units.lock();
            assert_eq!(state.restored, [true; 3]);
            assert_eq!(state.running, [false; 3]);
        }
        nodes.destination.resume().await.unwrap();
        destination.extend(nodes.destination.events().await);
        assert_eq!(nodes.destination.returned().await, Some(true));
        assert!(nodes.destination.can_start.load(Ordering::Relaxed));

        let mut expected = vec![0; (RAM / 2) as usize];
        let mut actual = expected.clone();
        for start in [0, RAM / 2 + GAP] {
            let [source, destination] = [&nodes.source, &nodes.destination];
            source
                .memory
                .guest_memory()
                .read_at(start, &mut expected)
                .unwrap();
            destination
                .memory
                .guest_memory()
                .read_at(start, &mut actual)
                .unwrap();
            assert!(expected == actual);
        }
        assert_eq!(
            destination,
            [
                SetupDone,
                OwnershipTransferReady,
                TransferEnded(TransferResult::Succeeded),
                BlackoutEnded {
                    running: true,
                    time: None
                },
                AttemptEnded,
            ]
        );

        // Only the client decides when the source ends.
        let mut source = nodes.source.transfer().await;
        source.push(nodes.source.events.next().await.unwrap());
        assert_eq!(nodes.source.returned().await, None);
        assert_eq!(nodes.source.units.lock().running, [false; 3]);
        drop(nodes.source.owner.take());
        source.extend(nodes.source.events().await);
        // The handover does not wait for the end of the memory transfer.
        let handover = source.iter().position(|e| *e == OwnershipTransferReady);
        assert!(handover.unwrap() < 5);
        source.remove(handover.unwrap());
        assert_eq!(
            source,
            [
                SetupDone,
                BlackoutStarted,
                MemoryTransferStarted,
                FirstMemoryPassDone,
                TransferEnded(TransferResult::Succeeded),
                PeerBlackoutEnded { time: None },
                AttemptEnded,
            ]
        );
    }
}

/// The client can continue the VM on the source if it does not run on the
/// destination.
#[async_test]
async fn vm_returns_after_a_success() {
    let mut nodes = Nodes::start(&VmBuilder::default());
    nodes.source.transfer().await;
    nodes.destination.transfer().await;
    drop(nodes.destination.owner.take());
    let ran = WorkerEnds {
        processors_ran: false,
    };
    assert_eq!(nodes.destination.events().await, [ran]);
    nodes.source.resume().await.unwrap();
    assert_eq!(nodes.source.returned().await, Some(true));
    assert_eq!(
        nodes.source.events().await,
        [
            BlackoutEnded {
                running: true,
                time: None
            },
            ReturnEnded(ReturnResult::Complete { running: true }),
            AttemptEnded
        ]
    );
}

/// The VM is lost if a unit does not start again. No event may say that the VM continues, and no
/// unit runs without the ones that it depends on.
#[async_test]
async fn failed_return_loses_the_vm() {
    // The source returns by itself, or because the client wants it.
    for by_itself in [true, false] {
        for (unit, processors_ran) in [(0, false), (1, false), (2, true)] {
            let failing = VmBuilder::default().with(unit, Operation::Start, Behavior::Fail);
            let mut nodes = if by_itself {
                Nodes::start(&failing.with(0, Operation::Save, Behavior::Fail))
            } else {
                let vm = VmBuilder::default().with(1, Operation::Restore, Behavior::Fail);
                Nodes::start_with(&failing, &vm, |_, _| {})
            };
            let mut events = nodes.source.transfer().await;
            let ended = events.pop().unwrap();
            let reason = match by_itself {
                true => MigrationErrorReason::SaveFailed,
                false => {
                    let error = nodes.source.resume().await.unwrap_err();
                    assert_eq!(error.items, [Item::new(unit_name(unit), "not supported")]);
                    MigrationErrorReason::RestoreFailed
                }
            };
            assert!(
                matches!(&ended, TransferEnded(TransferResult::Ended(e)) if e.reason == reason),
                "{ended:?}"
            );
            events.extend(nodes.source.events().await);
            let [
                ..,
                ReturnEnded(ReturnResult::Unusable(error)),
                WorkerEnds {
                    processors_ran: ran,
                },
            ] = events.as_slice()
            else {
                panic!("unexpected events: {events:?}");
            };
            assert_eq!(error.reason, MigrationErrorReason::Internal);
            assert_eq!(error.items, [Item::new(unit_name(unit), "not supported")]);
            assert_eq!(*ran, processors_ran);
            let returned = |e: &MigrationEventKind| {
                let complete = ReturnResult::Complete { running: true };
                matches!(e, BlackoutEnded { .. }) || *e == ReturnEnded(complete)
            };
            assert!(!events.iter().any(returned), "{events:?}");
            assert_eq!(nodes.source.returned().await, None);
            assert_eq!(unusable(&nodes.source).await, *error);
            let state = nodes.source.units.lock();
            assert_eq!(state.running, [false; 3]);
            let started = state.log.iter().filter(|(_, o)| *o == Operation::Start);
            assert!(started.map(|(unit, _)| *unit).eq(0..=unit));
        }
    }
}

/// Returns why the VM cannot run on the node.
async fn unusable(node: &Node) -> MigrationError {
    loop {
        node.returned().await;
        if let Some(error) = node.units.lock().unusable.clone() {
            return error;
        }
    }
}

/// The client allows the destination to run the VM, and does not know yet that the attempt has
/// failed. The worker must not blame the client.
#[async_test]
async fn resume_directly_after_a_failure() {
    let mut delay = Duration::ZERO;
    loop {
        let mut nodes = Nodes::start(&VmBuilder::default());
        std::thread::sleep(delay);
        nodes.destination.cancel.cancel();
        let resumed = nodes.destination.client.call(Call::Resume, ()).await;
        let result = nodes.destination.transfer().await.pop().unwrap();
        if let TransferEnded(TransferResult::Succeeded) = result {
            resumed.unwrap().unwrap();
            break;
        }
        // The controller answers when it knows the result of the transfer.
        assert!(resumed.is_err(), "{resumed:?}");
        let TransferEnded(TransferResult::Ended(error)) = result else {
            panic!("unexpected result: {result:?}");
        };
        assert_eq!(error.reason, MigrationErrorReason::Cancelled);
        delay += Duration::from_millis(1);
    }
}

/// A client cannot continue the VM on the source while the source decides by
/// itself.
#[async_test]
async fn early_resume_of_the_source_is_rejected() {
    let gate = Arc::new(Gate::default());
    let vm = VmBuilder::default().with(2, Operation::Stop, Behavior::Block(gate.clone()));
    let mut nodes = Nodes::start(&vm);
    let error = nodes.source.resume().await.unwrap_err();
    assert_eq!(error.reason, MigrationErrorReason::ActionNotAccepted);
    gate.open();
    assert_eq!(
        nodes.source.transfer().await.last(),
        Some(&TransferEnded(TransferResult::Succeeded))
    );
}

/// If the worker terminates, the controller must know whether the VM can have
/// run.
#[async_test]
async fn processors_wait_for_the_controller(driver: DefaultDriver) {
    let vm = VmBuilder::default();
    let (_thread, nodes) = DefaultPool::spawn_on_thread("nodes");
    let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
    let _source = Node::start(&nodes, params(Role::Source, source), &vm, vm.memory());
    let Params {
        start,
        cancel: _cancel,
        mut reports,
    } = params(Role::Destination, destination);
    let (built, units) = vm.build(Role::Destination, &vm.memory());
    let (client, requests) = mesh::channel();
    let (owner, owner_task) = vm.owner(units.clone(), requests);
    let _owner = nodes.spawn("owner", owner_task);
    nodes
        .spawn("destination", run_destination(start, built, owner))
        .detach();
    let resumed = client.call(Call::Resume, ());
    let acknowledge = loop {
        match reports.next().await.unwrap() {
            MigrationReport::ProcessorsCanStart(rpc) => break rpc,
            MigrationReport::Event(_) => {}
        }
    };
    PolledTimer::new(&driver)
        .sleep(Duration::from_millis(50))
        .await;
    assert_eq!(units.lock().running, [false; 3]);
    acknowledge.complete(());
    resumed.await.unwrap().unwrap();
    assert_eq!(units.lock().running, [true; 3]);
}

/// If a device does not start, the VM is only lost if a processor ran.
#[async_test]
async fn failed_start_says_whether_the_vm_ran() {
    for (unit, processors_ran) in [(1, false), (2, true)] {
        let vm = VmBuilder::default().with(unit, Operation::Start, Behavior::Fail);
        let mut nodes = Nodes::start_with(&VmBuilder::default(), &vm, |_, _| {});
        let error = nodes.destination.resume().await.unwrap_err();
        assert_eq!(error.message, "the VM cannot be started");
        assert_eq!(error.items, [Item::new(unit_name(unit), "not supported")]);
        // The result of the transfer stays a success.
        assert_eq!(
            nodes.destination.events().await[2..],
            [
                TransferEnded(TransferResult::Succeeded),
                WorkerEnds { processors_ran }
            ]
        );
        assert_eq!(nodes.destination.units.lock().running, [false; 3]);
    }
}

/// Ending the worker would lose the VM.
#[async_test]
async fn slow_start_is_not_a_failure() {
    let slow = Behavior::Delay(Duration::from_millis(300));
    let vm = VmBuilder::default().with(2, Operation::Start, slow);
    let nodes = Nodes::start_with(&VmBuilder::default(), &vm, |_, destination| {
        destination.step_timeout = Some(Duration::from_millis(100));
    });
    nodes.destination.resume().await.unwrap();
    assert_eq!(nodes.destination.returned().await, Some(true));
}

#[async_test]
async fn incompatible_vm_never_stops() {
    let source = VmBuilder::default();
    let mut destination = source.clone();
    destination.units.push(vec![]);
    destination.ram = vec![MemoryRange::new(0..8 * 4096)];
    let mut nodes = Nodes::start_with(&source, &destination, |_, destination| {
        destination.settings.vmbus = false;
    });
    let mut source = nodes.source.transfer().await;
    let destination = nodes.destination.transfer().await;
    let returned = ReturnEnded(ReturnResult::Complete { running: true });
    assert_eq!(source.remove(0), returned);
    assert_eq!(source, destination);
    let [TransferEnded(TransferResult::Ended(error))] = source.as_slice() else {
        panic!("unexpected events: {source:?}");
    };
    assert_eq!(error.reason, MigrationErrorReason::Incompatible);
    assert_eq!(error.node, Some(Role::Destination));
    // The source learns of all differences.
    let [small, large] = ["0x0-0x4000", "0x0-0x8000"];
    assert_eq!(
        error.items,
        [
            Item::new("VMBus", "true on the source, false on the destination").values(true, false),
            Item::new(
                "guest memory",
                format!("{small} on the source, {large} on the destination")
            )
            .values(small, large),
            Item::new("unit 3", "the source does not have this state unit"),
        ]
    );
    // The attempt also ends for the owner of the VM.
    assert_eq!(nodes.source.events().await, [AttemptEnded]);
    assert_eq!(nodes.source.returned().await, Some(true));
    let log = &nodes.source.units.lock().log;
    assert!(
        log.iter()
            .all(|&(_, operation)| operation == Operation::Start)
    );
}

#[async_test]
async fn both_nodes_know_what_the_guest_did() {
    let mut nodes = Nodes::start(&VmBuilder {
        halts: true,
        ..Default::default()
    });
    let source = nodes.source.error().await;
    assert_eq!(source, guest_error());
    assert_eq!(source.guest_event, Some(GuestEvent::Reset));
    assert_eq!(source, nodes.destination.error().await);
    assert_eq!(nodes.source.returned().await, Some(true));
}

/// More units than one message between the nodes can contain.
const FAILED_UNITS: usize = 200;

#[async_test]
async fn both_nodes_know_which_units_failed() {
    let mut vm = VmBuilder {
        units: vec![vec![]; FAILED_UNITS + 5],
        ..Default::default()
    };
    for unit in 0..FAILED_UNITS {
        vm = vm.with(unit, Operation::Save, Behavior::Fail);
    }
    let mut nodes = Nodes::start(&vm);
    let source = nodes.source.error().await;
    assert_eq!(source.reason, MigrationErrorReason::SaveFailed);
    let items = (0..FAILED_UNITS).map(|unit| Item::new(unit_name(unit), "not supported"));
    assert_eq!(source.items, items.collect::<Vec<_>>());
    // The other node gets as much as fits, and knows that there is more.
    let destination = nodes.destination.error().await;
    assert_eq!(destination.reason, MigrationErrorReason::SaveFailed);
    assert_eq!(destination.node, Some(Role::Source));
    assert!(destination.items.len() > 10);
    assert_eq!(destination.items, source.items[..destination.items.len()]);
    assert_eq!(
        destination.items.len() + destination.omitted_items as usize,
        FAILED_UNITS
    );
    assert_eq!(nodes.source.returned().await, Some(true));
}

/// The other units are still restored, because the error contains all of them.
#[async_test]
async fn failed_restore_ends_the_attempt_on_both_nodes() {
    let vm = VmBuilder::default()
        .with(0, Operation::Restore, Behavior::Fail)
        .with(2, Operation::Restore, Behavior::Fail);
    let mut nodes = Nodes::start_with(&VmBuilder::default(), &vm, |_, _| {});
    let error = nodes.destination.error().await;
    assert_eq!(error.reason, MigrationErrorReason::RestoreFailed);
    assert_eq!(
        error.items,
        [0, 2].map(|unit| Item::new(unit_name(unit), "not supported"))
    );
    assert_eq!(nodes.source.error().await, error);
    let ran = WorkerEnds {
        processors_ran: false,
    };
    assert_eq!(nodes.destination.events().await, [ran]);
}

/// A paused VM stays paused, whether the migration succeeds or not.
#[async_test]
async fn paused_vm_stays_paused() {
    let vm = VmBuilder {
        running: false,
        ..Default::default()
    };
    let mut nodes = Nodes::start(&vm);
    nodes.destination.resume().await.unwrap();
    assert_eq!(nodes.destination.returned().await, Some(false));
    assert!(!nodes.destination.can_start.load(Ordering::Relaxed));
    let events = nodes.destination.events().await;
    assert!(events.ends_with(&[
        BlackoutEnded {
            running: false,
            time: None
        },
        AttemptEnded
    ]));
    // Also if it returns after the handover.
    nodes.source.transfer().await;
    nodes.source.resume().await.unwrap();
    assert_eq!(nodes.source.returned().await, Some(false));
    let events = nodes.source.events().await;
    let returned = ReturnEnded(ReturnResult::Complete { running: false });
    assert!(events.contains(&returned), "{events:?}");

    let mut nodes = Nodes::start(&vm.with(1, Operation::Save, Behavior::Fail));
    let events = nodes.source.events().await;
    assert!(events.contains(&BlackoutEnded {
        running: false,
        time: None
    }));
    assert_eq!(nodes.source.returned().await, Some(false));
}

/// An operation that has started must end before the undo, because its effect is
/// unknown.
#[async_test]
async fn unit_that_blocks_is_named(driver: DefaultDriver) {
    for (operation, role, reason, error) in [
        (
            Operation::Stop,
            Role::Source,
            MigrationErrorReason::Internal,
            "the stop is not complete after 300ms",
        ),
        (
            Operation::Save,
            Role::Source,
            MigrationErrorReason::SaveFailed,
            "the save is not complete after 300ms",
        ),
        (
            Operation::Restore,
            Role::Destination,
            MigrationErrorReason::RestoreFailed,
            "the restore is not complete after 300ms",
        ),
    ] {
        let gate = Arc::new(Gate::default());
        let healthy = VmBuilder::default();
        let blocked = healthy
            .clone()
            .with(1, operation, Behavior::Block(gate.clone()));
        let on_source = role == Role::Source;
        let (source, destination) = match on_source {
            true => (&blocked, &healthy),
            false => (&healthy, &blocked),
        };
        let mut nodes = Nodes::start_with(source, destination, |source, destination| {
            let request = match on_source {
                true => source,
                false => destination,
            };
            request.step_timeout = Some(Duration::from_millis(300));
        });
        // The other node learns of the reason while the unit still blocks.
        let other = match on_source {
            true => nodes.destination.error().await,
            false => nodes.source.error().await,
        };
        assert_eq!(other.reason, reason);
        assert_eq!(other.node, Some(role));
        assert_eq!(other.items, [Item::new(unit_name(1), error)]);
        PolledTimer::new(&driver)
            .sleep(Duration::from_millis(50))
            .await;
        // The source has already given up the VM if the destination restores it.
        assert_eq!(nodes.source.returned().await, None);
        gate.open();
        let this = match on_source {
            true => nodes.source.error().await,
            false => nodes.destination.error().await,
        };
        assert_eq!(this, other);
        if !on_source {
            nodes.source.resume().await.unwrap();
        }
        assert_eq!(nodes.source.returned().await, Some(true));
    }
}

/// A client stops the VM while one unit has stopped, one stops, and one still
/// runs. No unit runs at the end.
#[async_test]
async fn units_stop_with_their_vm(driver: DefaultDriver) {
    let gate = Arc::new(Gate::default());
    let vm = VmBuilder::default().with(1, Operation::Stop, Behavior::Block(gate.clone()));
    let mut nodes = Nodes::start(&vm);
    let mut timer = PolledTimer::new(&driver);
    while nodes.source.units.lock().running != [true, true, false] {
        timer.sleep(Duration::from_millis(5)).await;
    }
    drop(nodes.source.owner.take());
    timer.sleep(Duration::from_millis(50)).await;
    assert_eq!(nodes.source.units.lock().running, [true, true, false]);
    gate.open();
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    assert_eq!(nodes.destination.error().await, error);
    assert_eq!(nodes.source.units.lock().running, [false; 3]);
}

/// Numbers that are the same in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

/// Moves VMs with many units that need different times, and sometimes fail. The
/// units check the order of their operations.
#[async_test]
async fn many_units_move_independently() {
    const UNITS: u64 = 40;
    const ROUNDS: u64 = 20;
    let mut succeeded = 0;
    for round in 1..=ROUNDS {
        let mut random = Random(round.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut vm = VmBuilder {
            units: (0..UNITS)
                .map(|unit| {
                    let count = random.below(3).min(unit);
                    (0..count).map(|_| random.below(unit) as usize).collect()
                })
                .collect(),
            ..Default::default()
        };
        for unit in 0..UNITS as usize {
            for operation in [
                Operation::Stop,
                Operation::Save,
                Operation::Restore,
                Operation::Start,
            ] {
                let delay = Duration::from_micros(random.below(3000));
                vm = vm.with(unit, operation, Behavior::Delay(delay));
            }
        }
        let failure = (round % 2 == 0).then(|| {
            let unit = random.below(UNITS) as usize;
            let operations = [Operation::Stop, Operation::Save, Operation::Restore];
            (unit, operations[random.below(3) as usize])
        });
        // Units without a state are not restored.
        let failure = failure.filter(|&(unit, operation)| {
            operation != Operation::Restore || unit_state(unit).is_some()
        });
        if let Some((unit, operation)) = failure {
            vm = vm.with(unit, operation, Behavior::Fail);
        }
        let mut nodes = Nodes::start(&vm);
        let Some((unit, operation)) = failure else {
            nodes.destination.resume().await.unwrap();
            assert_eq!(nodes.destination.returned().await, Some(true));
            assert_eq!(nodes.source.returned().await, None);
            succeeded += 1;
            continue;
        };
        let source = nodes.source.transfer().await;
        let destination = nodes.destination.transfer().await;
        for events in [&source, &destination] {
            let Some(TransferEnded(TransferResult::Ended(error))) = events.last() else {
                panic!("unexpected events: {events:?}");
            };
            let items = error.items.iter().map(|item| item.name.as_str());
            assert!(items.eq([unit_name(unit).as_str()]), "{error:?}");
        }
        if operation == Operation::Restore {
            // The source has already given up the VM.
            assert!(source.contains(&OwnershipTransferReady));
            nodes.source.resume().await.unwrap();
        }
        assert_eq!(nodes.source.returned().await, Some(true));
    }
    tracing::info!(succeeded, "finished");
    assert!(succeeded > 0 && succeeded < ROUNDS);
}

/// Returns a node with its VM, and the parameters of the other node.
fn start_one(
    driver: &impl Spawn,
    role: Role,
    vm: &VmBuilder,
    change: impl FnOnce(&mut StartMigration),
) -> (Node, Params) {
    let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
    let (this, other) = match role {
        Role::Source => (source, destination),
        Role::Destination => (destination, source),
    };
    let mut this = params(role, this);
    change(&mut this.start.request);
    let memory = match role {
        Role::Source => vm.memory(),
        Role::Destination => vm.destination_memory(),
    };
    let node = Node::start(driver, this, vm, memory);
    (node, params(role.peer(), other))
}

/// The other node is connected, but its orchestration does not continue.
#[async_test]
async fn source_does_not_wait_forever() {
    let vm = VmBuilder::default();
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (mut source, peer) = start_one(&driver, Role::Source, &vm, |source| {
        source.setup_timeout = Some(Duration::from_secs(60));
        source.step_timeout = Some(Duration::from_millis(200));
    });
    let _peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
    let error = source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::PeerTimeout);
    assert_eq!(error.node, Some(Role::Destination));
    assert_eq!(
        error.items,
        [Item::new(
            "negotiation of the protocol",
            "not complete after 200ms"
        )]
    );
    // The attempt ends for the owner of the VM.
    assert_eq!(source.returned().await, Some(true));
}

/// The error names the step that was not complete.
#[async_test]
async fn setup_timeout_names_the_step() {
    let vm = VmBuilder::default();
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    // The limit can expire at different points of the setup. If the nodes connect,
    // they must have enough time for it.
    for round in 0..12 {
        let connects = round >= 10;
        let limit = Duration::from_millis(if connects { 2000 } else { 50 });
        let (mut source, peer) = start_one(&driver, Role::Source, &vm, |source| {
            source.setup_timeout = Some(limit);
        });
        let mut _peer = None;
        let mut _params = None;
        if connects {
            _peer = Some(Peer::connect(peer.start, vm.memory().guest_memory().clone()).await);
        } else {
            _params = Some(peer);
        }
        let error = source.error().await;
        assert_eq!(error.reason, MigrationErrorReason::SetupTimeout);
        let step = match connects {
            true => "negotiation of the protocol",
            false => "connection of the nodes",
        };
        assert_eq!(
            error.items,
            [Item::new(step, format!("not complete after {limit:?}"))],
            "round {round}"
        );
    }
}

/// Receives everything that arrives on a channel, until it ends or fails.
async fn drain(channel: Channel) {
    // A channel whose sender is dropped is reset.
    let (_sender, mut receiver) = channel.split();
    while let Ok(Some(message)) = receiver.recv().await {
        message.ack();
    }
}

/// A client stops the source VM while the other node does not confirm the
/// transfer. The attempt must not outlive the VM.
#[async_test]
async fn source_ends_with_its_vm() {
    let vm = VmBuilder::default();
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (mut source, peer) = start_one(&driver, Role::Source, &vm, |_| {});
    let memory = vm.memory().guest_memory().clone();
    let destination = async move {
        let mut peer = Peer::connect(peer.start, memory).await;
        let data = set_up_as_destination(&peer.session, &mut peer.channels);
        let data = data.await.unwrap();
        drain(data.memory).await;
        futures::future::join_all(data.units.into_iter().map(drain)).await;
        // Does not answer.
        std::future::pending::<()>().await;
    };
    driver.spawn("destination", destination).detach();
    while source.events.next().await.unwrap() != OwnershipTransferReady {}
    let stopped = Instant::now();
    drop(source.owner.take());
    let error = source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    assert_eq!(error.node, Some(Role::Source));
    assert_eq!(source.events().await, [AttemptEnded]);
    // The time limits for a step and for the transport are longer.
    assert!(stopped.elapsed() < Duration::from_secs(15));
    assert_eq!(source.units.lock().running, [false; 3]);
}

/// What an invalid source sends.
#[derive(Clone)]
struct Invalid {
    /// The first page and the number of pages of each memory message.
    memory: &'static [(u64, u64)],
    /// The type and the content of the state message of the second unit.
    state: (MessageType, Vec<u8>),
    reason: MigrationErrorReason,
    /// The channel or the unit, and its error.
    error: Option<(&'static str, &'static str)>,
}

/// The destination does not trust the source.
#[async_test]
async fn invalid_data_is_rejected() {
    let valid = Invalid {
        // A page can arrive several times, and in any order.
        memory: &[(0, 1), (2, 2), (1, 1), (0, 4), (3, 1)],
        state: (MessageType::STATE_UNIT_DATA, unit_state(1).unwrap()),
        reason: MigrationErrorReason::ProtocolViolation,
        error: None,
    };
    for case in [
        valid.clone(),
        Invalid {
            memory: &[(0, 1), (2, 2)],
            error: Some(("mem/0", "the range 0x1000-0x2000 is missing")),
            ..valid.clone()
        },
        Invalid {
            memory: &[(0, 4), (3, 2)],
            error: Some((
                "mem/0",
                "the range 0x3000-0x5000 is not a part of the guest memory",
            )),
            ..valid.clone()
        },
        Invalid {
            memory: &[(u64::MAX, 1)],
            error: Some(("mem/0", "1 pages at page 0xffffffffffffffff do not exist")),
            ..valid.clone()
        },
        Invalid {
            state: (MessageType::PROTOCOL_OFFER, Vec::new()),
            error: Some(("unit/1", "unexpected message type 1")),
            ..valid.clone()
        },
        Invalid {
            state: (MessageType::STATE_UNIT_DATA, vec![7]),
            reason: MigrationErrorReason::StateInvalid,
            error: Some(("unit 1", "another state")),
            ..valid.clone()
        },
    ] {
        let vm = VmBuilder {
            units: vec![vec![]; 2],
            ..Default::default()
        };
        let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (mut destination, peer) = start_one(&driver, Role::Destination, &vm, |_| {});
        let settings = peer.start.request.settings.clone();
        let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
        let result = async {
            let Peer { session, channels } = &mut peer;
            let (described, _) = vm.build(Role::Source, &vm.memory());
            let description = VmDescription::new(&described, settings, Vec::new());
            let data = set_up_as_source(session, channels, description).await?;
            // The handover can precede the content.
            let ready = OwnershipTransferReady {
                running: true,
                ..Default::default()
            };
            let ready = ControlMessage::OwnershipTransferReady(ready);
            send(session, channels, ready).await?;
            let (memory, _receiver) = data.memory.split();
            for &(first, count) in case.memory {
                let ranges = vec![PageRange { first, count }];
                let header = GuestMemoryPages { ranges };
                let header = encode_header(MessageType::GUEST_MEMORY_PAGES, header);
                let len = count * 4096;
                let message = Message::new()
                    .copy(&header)
                    .guest_range(GuestRange { gpa: 0, len });
                let _ticket = session
                    .step("memory", memory.send(message, &SendOptions::default()))
                    .await?;
            }
            session.step("memory", memory.finish()).await?;
            let first = (MessageType::STATE_UNIT_DATA, unit_state(0).unwrap());
            for (unit, (kind, state)) in data.units.into_iter().zip([first, case.state.clone()]) {
                let (sender, _receiver) = unit.split();
                let mut message = encode_header(kind, StateUnitData {});
                message.extend(state);
                send_raw(session, &sender, &message).await?;
                session.step("state", sender.finish()).await?;
            }
            receive(session, channels, MessageType::VM_RESTORE_COMPLETE).await
        }
        .await;

        let Some((name, text)) = case.error else {
            result.unwrap();
            destination.resume().await.unwrap();
            assert_eq!(destination.returned().await, Some(true));
            continue;
        };
        // Both nodes know exactly what was wrong.
        let error = destination.error().await;
        assert_eq!(error.reason, case.reason);
        let [item] = error.items.as_slice() else {
            panic!("unexpected items: {error:?}");
        };
        assert_eq!((item.name.as_str(), item.error.as_str()), (name, text));
        assert_eq!(result.unwrap_err(), error);
    }
}

/// Each message that the state does not expect ends the attempt. Both nodes
/// know the reason.
#[async_test]
async fn invalid_messages_are_rejected() {
    let offer = || ControlMessage::Offer(PROTOCOL.offer()).encode();
    let mut unknown_field = offer();
    // Field 15 does not exist.
    unknown_field.extend([0x78, 1]);
    for (data, channel, error) in [
        // Fields that this build does not know are ignored.
        (unknown_field, "vm/control", ""),
        (vec![1, 0], "vm/control", "a message has only 2 bytes"),
        (
            vec![0xff, 0, 0, 0],
            "vm/control",
            "unknown message type 255",
        ),
        (
            ControlMessage::OwnershipTransferReady(OwnershipTransferReady {
                running: true,
                ..Default::default()
            })
            .encode(),
            "vm/control",
            "unexpected message: OwnershipTransferReady { running: true }",
        ),
        (
            ControlMessage::RestoreComplete.encode(),
            "vm/control",
            "unexpected message: VM_RESTORE_COMPLETE",
        ),
        (
            offer(),
            "vm/setup",
            "PROTOCOL_OFFER belongs to another channel",
        ),
        (
            ControlMessage::Selection(Default::default()).encode(),
            "vm/setup",
            "0 channels do not match",
        ),
    ] {
        let vm = VmBuilder::default();
        let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (mut destination, peer) = start_one(&driver, Role::Destination, &vm, |_| {});
        let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
        let sender = match channel {
            "vm/setup" => &peer.channels.setup.sender,
            _ => &peer.channels.control.sender,
        };
        send_raw(&peer.session, sender, &data).await.unwrap();
        let reply = MessageType::PROTOCOL_REPLY;
        let reply = receive(&peer.session, &mut peer.channels, reply).await;
        if error.is_empty() {
            reply.unwrap();
            continue;
        }
        let expected = destination.error().await;
        assert_eq!(expected.reason, MigrationErrorReason::ProtocolViolation);
        assert_eq!(expected.node, Some(Role::Source));
        assert_eq!(expected.items, [Item::new(channel, error)]);
        assert_eq!(reply.unwrap_err(), expected);
    }
}

/// How the test disturbs a transfer.
#[derive(Debug, Copy, Clone)]
enum Disturbance {
    CancelSource,
    CancelDestination,
    Disconnect,
    RemoveSource,
    RemoveDestination,
}

/// Disturbs the migration at many points. The VM must never be able to run on
/// both nodes, and the source must know when it has to wait for its client.
#[async_test]
async fn vm_has_one_owner(driver: DefaultDriver) {
    const ROUNDS: u32 = 50;
    let vm = large_vm();
    let mut timer = PolledTimer::new(&driver);
    let mut longest = Duration::ZERO;
    for _ in 0..3 {
        let start = Instant::now();
        let nodes = Nodes::start(&vm);
        nodes.destination.resume().await.unwrap();
        longest = longest.max(start.elapsed());
    }
    let mut outcomes = std::collections::BTreeMap::<_, u32>::new();
    for round in 0..ROUNDS {
        let disturbance = [
            Disturbance::CancelSource,
            Disturbance::CancelDestination,
            Disturbance::Disconnect,
            Disturbance::RemoveSource,
            Disturbance::RemoveDestination,
        ][round as usize % 5];
        let mut nodes = Nodes::start(&vm);
        // The client always tries to run the VM on the destination.
        let resumed = nodes.destination.client.call(Call::Resume, ());
        timer.sleep(longest * round / ROUNDS).await;
        match disturbance {
            Disturbance::CancelSource => nodes.source.cancel.cancel(),
            Disturbance::CancelDestination => nodes.destination.cancel.cancel(),
            Disturbance::Disconnect => nodes.faults.disconnect(0),
            Disturbance::RemoveSource => drop(nodes.source.owner.take()),
            Disturbance::RemoveDestination => drop(nodes.destination.owner.take()),
        }
        let source = nodes.source.transfer().await;
        let destination = nodes.destination.events().await;
        let runs = matches!(resumed.await, Ok(Ok(())));
        let ready = source.contains(&OwnershipTransferReady);
        let stopped = source.contains(&BlackoutStarted);
        let removed = matches!(disturbance, Disturbance::RemoveSource);
        let ran = match destination.last() {
            Some(AttemptEnded) => true,
            Some(WorkerEnds { processors_ran }) => *processors_ran,
            last => panic!("unexpected event: {last:?}"),
        };
        let context = format!("{disturbance:?}: {source:?} {destination:?}");
        assert!(ran || !runs, "{context}");
        assert_eq!(nodes.destination.units.lock().running, [runs; 3]);
        // Before the handover, the source continues the VM by itself.
        assert!(ready || !ran, "{context}");
        if !removed {
            let returned = nodes.source.returned().await;
            assert_eq!(returned.is_some(), !ready, "{context}");
        }
        if !ready && !removed {
            assert_eq!(nodes.source.returned().await, Some(true), "{context}");
            let ended = BlackoutEnded {
                running: true,
                time: None,
            };
            assert_eq!(source.contains(&ended), stopped, "{context}");
        }
        if removed {
            assert_eq!(nodes.source.units.lock().running, [false; 3]);
        }
        let succeeded = |events: &[MigrationEventKind]| {
            let ends = events.iter().filter(|e| matches!(e, TransferEnded(_)));
            assert_eq!(ends.count(), 1, "{context}");
            events.contains(&TransferEnded(TransferResult::Succeeded))
        };
        let source_succeeded = succeeded(&source);
        let destination_succeeded = succeeded(&destination);
        assert!(!source_succeeded || destination_succeeded, "{context}");
        assert!(!ran || destination_succeeded, "{context}");
        // After the handover, the client decides.
        if ready && !ran && !removed {
            nodes.source.resume().await.unwrap();
            assert_eq!(nodes.source.returned().await, Some(true), "{context}");
        }
        if !matches!(disturbance, Disturbance::Disconnect) {
            for events in [&source, &destination] {
                let failed = |e: &_| match e {
                    TransferEnded(TransferResult::Ended(error)) => {
                        error.reason != MigrationErrorReason::Cancelled
                    }
                    _ => false,
                };
                // A node cannot send its reason before the nodes are connected.
                let failed = events.iter().any(failed);
                assert!(!events.contains(&SetupDone) || !failed, "{context}");
            }
        }
        *outcomes
            .entry(match (runs, source_succeeded, ready, stopped) {
                (true, true, ..) => "moved",
                (true, false, ..) => "moved, the source does not know",
                (false, _, true, _) => "source waits for its client",
                (false, _, false, true) => "source continued",
                (false, _, false, false) => "source never stopped",
            })
            .or_default() += 1;
    }
    tracing::info!(?outcomes, ?longest, "outcomes");
    assert!(outcomes.len() > 2, "{outcomes:?} after {longest:?}");
}
