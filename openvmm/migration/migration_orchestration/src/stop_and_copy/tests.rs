// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs both nodes in one process, with a VM that only consists of memory.

use super::MigratedVm;
use super::protocol::Hello;
use super::protocol::Prepare;
use super::protocol::Reply;
use super::protocol::Request;
use super::run_destination;
use super::run_source;
use super::session::Session;
use super::session::Timeouts;
use super::source::request;
use futures::StreamExt;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::ReceivedMessage;
use migration_transport::SendOptions;
use migration_transport_defs::Role;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackBackendProvider;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::LoopbackFaults;
use openvmm_defs::migration::GuestEvent;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEvent;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MigrationEventKind::*;
use openvmm_defs::migration::SavedVm;
use openvmm_defs::migration::SourceRequest;
use openvmm_defs::migration::StartMigration;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use openvmm_defs::migration::VmMemory;
use openvmm_defs::migration::VmSettings;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::async_test;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use test_with_tracing::test;

migration_transport::register_backend_providers! {
    LoopbackBackendProvider,
}

const RAM: u64 = 8 * 1024 * 1024;
const GAP: u64 = 1024 * 1024;

/// The state of the source VM.
#[derive(Default)]
struct Vm {
    /// The guest halts before the VM can be stopped.
    halts: bool,
    fails_to_save: bool,
}

struct Nodes {
    source: Node,
    destination: Node,
    source_memory: GuestMemory,
    destination_memory: GuestMemory,
    /// The source continued the VM.
    continued: Arc<AtomicBool>,
    done: mesh::OneshotReceiver<Result<MigratedVm<Vec<u8>>, MigrationError>>,
    _guest_halted: mesh::OneshotSender<MigrationError>,
    faults: LoopbackFaults,
}

struct Node {
    cancel: mesh::Cancel,
    events: mesh::Receiver<MigrationEvent>,
    _task: Task<()>,
}

impl Node {
    async fn events(&mut self) -> Vec<MigrationEventKind> {
        (&mut self.events).map(|event| event.kind).collect().await
    }
}

fn params(
    role: Role,
    backend: LoopbackBackend,
) -> (
    StartMigrationParams,
    mesh::Cancel,
    mesh::Receiver<MigrationEvent>,
) {
    let (cancel_context, cancel) = CancelContext::new().with_cancel();
    let (events, receiver) = mesh::channel();
    let params = StartMigrationParams {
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
            },
        },
        cancel: cancel_context,
        events,
    };
    (params, cancel, receiver)
}

/// More units than one message between the nodes can contain.
const FAILED_UNITS: u32 = 200;

fn save_error() -> MigrationError {
    let error = MigrationError::new(
        MigrationErrorReason::SaveFailed,
        Some(Role::Source),
        "the state of the VM cannot be saved",
    );
    (0..FAILED_UNITS).fold(error, |error, unit| {
        error.with(Item::new(format!("unit {unit}"), "not supported"))
    })
}

impl Nodes {
    fn start(vm: Vm, change: impl FnOnce(&mut StartMigrationParams, &mut VmMemory)) -> Self {
        let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (source, destination) = LoopbackBackend::pair(&LoopbackConfig {
            connections: 2,
            ..Default::default()
        });
        let faults = source.faults();
        let layout = VmMemory {
            ram: vec![
                MemoryRange::new(0..RAM / 2),
                MemoryRange::new(RAM / 2 + GAP..RAM + GAP),
            ],
            processors: 1,
        };
        let source_memory = GuestMemory::allocate((RAM + GAP) as usize);
        for page in (0..RAM + GAP).step_by(4096) {
            source_memory.write_plain(page, &(page ^ 0x5555)).unwrap();
        }
        let destination_memory = GuestMemory::allocate((RAM + GAP) as usize);

        let (params_s, cancel, events) = params(Role::Source, source);
        let (owner, mut requests) = mesh::channel();
        let (guest_halted_send, guest_halted) = mesh::oneshot();
        let continued = Arc::new(AtomicBool::new(false));
        driver
            .spawn("owner", {
                let continued = continued.clone();
                async move {
                    while let Some(request) = requests.next().await {
                        match request {
                            SourceRequest::Stop(rpc) => rpc.complete(if vm.halts {
                                let reason = MigrationErrorReason::GuestInitiated;
                                let source = Some(Role::Source);
                                let mut error = MigrationError::new(reason, source, "reset");
                                error.guest_event = Some(GuestEvent::Reset);
                                Err(error)
                            } else {
                                Ok(())
                            }),
                            SourceRequest::Save(rpc) => rpc.handle_sync(|()| {
                                if vm.fails_to_save {
                                    return Err(save_error());
                                }
                                Ok(SavedVm {
                                    state: vec![7; 200_000],
                                    running: true,
                                })
                            }),
                            SourceRequest::Release(rpc) => rpc.complete(Ok(())),
                            SourceRequest::Continue(rpc) => {
                                continued.store(true, Ordering::Relaxed);
                                rpc.complete(true);
                            }
                        }
                    }
                }
            })
            .detach();
        let task = driver.spawn(
            "source",
            run_source(
                params_s,
                layout.clone(),
                source_memory.clone(),
                owner,
                guest_halted,
            ),
        );
        let source = Node {
            cancel,
            events,
            _task: task,
        };

        let (mut params_d, cancel, events) = params(Role::Destination, destination);
        let mut layout = layout;
        change(&mut params_d, &mut layout);
        let (done_send, done) = mesh::oneshot();
        let task = driver.spawn(
            "destination",
            run_destination(
                params_d,
                layout,
                destination_memory.clone(),
                |state| Ok(state.to_vec()),
                done_send,
            ),
        );
        Self {
            source,
            destination: Node {
                cancel,
                events,
                _task: task,
            },
            source_memory,
            destination_memory,
            continued,
            done,
            _guest_halted: guest_halted_send,
            faults,
        }
    }

    fn continued(&self) -> bool {
        self.continued.load(Ordering::Relaxed)
    }
}

#[async_test]
async fn vm_moves() {
    let mut nodes = Nodes::start(Vm::default(), |_, _| {});
    let vm = nodes.done.await.unwrap().unwrap();
    assert!(vm.running);
    assert_eq!(vm.state, vec![7; 200_000]);
    let mut expected = vec![0; (RAM / 2) as usize];
    let mut actual = expected.clone();
    for start in [0, RAM / 2 + GAP] {
        nodes.source_memory.read_at(start, &mut expected).unwrap();
        nodes
            .destination_memory
            .read_at(start, &mut actual)
            .unwrap();
        assert!(expected == actual);
    }
    assert_eq!(
        nodes.source.events().await,
        [
            SetupDone,
            BlackoutStarted,
            MemoryTransferStarted,
            FirstMemoryPassDone,
            OwnershipTransferReady,
            TransferEnded(TransferResult::Succeeded),
        ]
    );
    assert_eq!(
        nodes.destination.events().await,
        [
            SetupDone,
            OwnershipTransferReady,
            TransferEnded(TransferResult::Succeeded),
        ]
    );
    assert!(!nodes.continued.load(Ordering::Relaxed));
}

#[async_test]
async fn incompatible_vm_never_stops() {
    let mut nodes = Nodes::start(Vm::default(), |params, vm| {
        vm.processors = 2;
        params.request.settings.vmbus = false;
    });
    let source = nodes.source.events().await;
    let destination = nodes.destination.events().await;
    assert_eq!(source, destination);
    let [TransferEnded(TransferResult::Ended(error))] = source.as_slice() else {
        panic!("unexpected events: {source:?}");
    };
    assert_eq!(error.reason, MigrationErrorReason::Incompatible);
    assert_eq!(error.node, Some(Role::Destination));
    // The source learns of all differences.
    assert_eq!(
        error.items,
        [
            Item::new("processors", "1 on the source, 2 on the destination").values(1, 2),
            Item::new("VMBus", "true on the source, false on the destination").values(true, false),
        ]
    );
    // The attempt also ends for the owner of the VM.
    assert!(nodes.continued());
}

async fn end_of_both(vm: Vm) -> [MigrationError; 2] {
    let mut nodes = Nodes::start(vm, |_, _| {});
    let source = nodes.source.events().await;
    let destination = nodes.destination.events().await;
    assert!(nodes.continued());
    [source, destination].map(|events| match events.last() {
        Some(TransferEnded(TransferResult::Ended(error))) => error.clone(),
        _ => panic!("unexpected events: {events:?}"),
    })
}

#[async_test]
async fn both_nodes_know_what_the_guest_did() {
    let [source, destination] = end_of_both(Vm {
        halts: true,
        ..Default::default()
    })
    .await;
    assert_eq!(source.reason, MigrationErrorReason::GuestInitiated);
    assert_eq!(source.guest_event, Some(GuestEvent::Reset));
    assert_eq!(source, destination);
}

#[async_test]
async fn both_nodes_know_which_units_failed() {
    let [source, destination] = end_of_both(Vm {
        fails_to_save: true,
        ..Default::default()
    })
    .await;
    assert_eq!(source, save_error());
    // The other node gets as much as fits, and knows that there is more.
    assert_eq!(destination.reason, MigrationErrorReason::SaveFailed);
    assert_eq!(destination.node, Some(Role::Source));
    assert!(destination.items.len() > 10);
    assert_eq!(destination.items, source.items[..destination.items.len()]);
    assert_eq!(
        destination.items.len() as u32 + destination.omitted_items,
        FAILED_UNITS
    );
}

/// The other node is connected, but its orchestration does not continue.
#[async_test]
async fn source_does_not_wait_forever() {
    let vm = VmMemory {
        ram: vec![MemoryRange::new(0..4096)],
        processors: 1,
    };
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
    let (mut params_s, _cancel_s, events) = params(Role::Source, source);
    params_s.request.setup_timeout = Some(Duration::from_secs(60));
    params_s.request.step_timeout = Some(Duration::from_millis(200));
    let (owner, mut requests) = mesh::channel();
    let (_halted_send, halted) = mesh::oneshot();
    driver
        .spawn(
            "source",
            run_source(params_s, vm, GuestMemory::allocate(4096), owner, halted),
        )
        .detach();
    let (params_d, _cancel_d, _events_d) = params(Role::Destination, destination);
    let timeouts = Timeouts::new(&params_d.request);
    let mut session = Session::new(Role::Destination, timeouts, params_d.events);
    let _channels = session
        .establish(
            "test",
            params_d.request.backend,
            GuestMemory::allocate(4096),
        )
        .await
        .unwrap();
    // The attempt ends for the owner of the VM.
    let Some(SourceRequest::Continue(rpc)) = requests.next().await else {
        panic!("unexpected request");
    };
    rpc.complete(false);
    let events = events.map(|event| event.kind).collect::<Vec<_>>().await;
    let [TransferEnded(TransferResult::Ended(error))] = events.as_slice() else {
        panic!("unexpected events: {events:?}");
    };
    assert_eq!(error.reason, MigrationErrorReason::PeerTimeout);
    assert_eq!(error.node, Some(Role::Destination));
    assert_eq!(
        error.items,
        [Item::new(
            "comparison of the VMs",
            "not complete after 200ms"
        )]
    );
}

/// The error names the step that was not complete.
#[async_test]
async fn setup_timeout_names_the_step() {
    let vm = VmMemory {
        ram: vec![MemoryRange::new(0..4096)],
        processors: 1,
    };
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    // The limit can expire at different points of the setup. If the nodes connect,
    // they must have enough time for it.
    for round in 0..12 {
        let connects = round >= 10;
        let limit = Duration::from_millis(if connects { 2000 } else { 50 });
        let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
        let (mut params_s, _cancel_s, events) = params(Role::Source, source);
        params_s.request.setup_timeout = Some(limit);
        let (owner, mut requests) = mesh::channel();
        let (_halted_send, halted) = mesh::oneshot();
        let memory = GuestMemory::allocate(4096);
        driver
            .spawn(
                "source",
                run_source(params_s, vm.clone(), memory, owner, halted),
            )
            .detach();
        let (params_d, _cancel_d, _events_d) = params(Role::Destination, destination);
        let timeouts = Timeouts::new(&params_d.request);
        let mut session = Session::new(Role::Destination, timeouts, params_d.events);
        let backend = params_d.request.backend;
        let _channels = match connects {
            true => {
                let memory = GuestMemory::allocate(4096);
                Some(session.establish("test", backend, memory).await.unwrap())
            }
            false => None,
        };
        let Some(SourceRequest::Continue(rpc)) = requests.next().await else {
            panic!("unexpected request");
        };
        rpc.complete(false);
        let events = events.map(|event| event.kind).collect::<Vec<_>>().await;
        let [TransferEnded(TransferResult::Ended(error))] = events.as_slice() else {
            panic!("unexpected events: {events:?}");
        };
        assert_eq!(error.reason, MigrationErrorReason::SetupTimeout);
        let step = match connects {
            true => "comparison of the VMs",
            false => "connection of the nodes",
        };
        assert_eq!(
            error.items,
            [Item::new(step, format!("not complete after {limit:?}"))],
            "round {round}"
        );
    }
}

/// A client stops the source VM while the other node does not confirm the
/// transfer. The attempt must not outlive the VM.
#[async_test]
async fn source_ends_with_its_vm() {
    let vm = VmMemory {
        ram: vec![MemoryRange::new(0..4096)],
        processors: 1,
    };
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
    let (params_s, _cancel_s, mut events) = params(Role::Source, source);
    let (owner, mut requests) = mesh::channel();
    let (halted_send, halted) = mesh::oneshot();
    driver
        .spawn(
            "source",
            run_source(
                params_s,
                vm.clone(),
                GuestMemory::allocate(4096),
                owner,
                halted,
            ),
        )
        .detach();
    driver
        .spawn("destination", async move {
            let (params_d, _cancel_d, _events_d) = params(Role::Destination, destination);
            let timeouts = Timeouts::new(&params_d.request);
            let mut session = Session::new(Role::Destination, timeouts, params_d.events);
            let memory = GuestMemory::allocate(4096);
            let backend = params_d.request.backend;
            let channels = session.establish("test", backend, memory).await.unwrap();
            // A channel whose sender is dropped is reset.
            let mut control = channels.control;
            let (_memory, mut memory) = channels.memory.split();
            let (_state, mut state) = channels.state.split();
            let reply = async |message: ReceivedMessage| {
                let content = mesh::payload::encode(Reply {});
                let reply = Message::new().copy(&content);
                message.respond(reply, &SendOptions::default()).await
            };
            // Answers all requests except for the last one.
            reply(control.receiver.recv().await.unwrap().unwrap())
                .await
                .unwrap();
            while let Some(message) = memory.recv().await.unwrap() {
                message.ack();
            }
            while let Some(message) = state.recv().await.unwrap() {
                message.ack();
            }
            reply(control.receiver.recv().await.unwrap().unwrap())
                .await
                .unwrap();
            let _ready = control.receiver.recv().await;
            std::future::pending::<()>().await;
        })
        .detach();
    for _ in 0..3 {
        match requests.next().await.unwrap() {
            SourceRequest::Stop(rpc) | SourceRequest::Release(rpc) => rpc.complete(Ok(())),
            SourceRequest::Save(rpc) => rpc.complete(Ok(SavedVm {
                state: vec![1],
                running: true,
            })),
            SourceRequest::Continue(_) => panic!("the source is not ready"),
        }
    }
    while events.next().await.unwrap().kind != OwnershipTransferReady {}
    let stopped = Instant::now();
    drop((requests, halted_send));
    let events = events.map(|event| event.kind).collect::<Vec<_>>().await;
    let [TransferEnded(TransferResult::Ended(error))] = events.as_slice() else {
        panic!("unexpected events: {events:?}");
    };
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    assert_eq!(error.node, Some(Role::Source));
    // The limit for a step is longer.
    assert!(stopped.elapsed() < Duration::from_secs(3));
}

/// What an invalid source sends.
struct Invalid {
    /// The first page and the number of pages of each memory message.
    memory: &'static [(u64, u64)],
    /// The size of the state in the last message.
    state_size: u64,
    error: &'static str,
}

/// The destination does not trust the source.
#[async_test]
async fn invalid_data_is_rejected() {
    const VALID: Invalid = Invalid {
        memory: &[(0, 1), (2, 2), (1, 1)],
        state_size: 3,
        error: "",
    };
    for case in [
        VALID,
        Invalid {
            memory: &[(0, 1), (2, 2)],
            error: "the range 0x1000-0x2000 is missing",
            ..VALID
        },
        Invalid {
            memory: &[(0, 2), (2, 1), (0, 1)],
            error: "the range 0x3000-0x4000 is missing",
            ..VALID
        },
        Invalid {
            memory: &[(0, 2), (2, 2), (1, 1)],
            error: "more than 16384 bytes arrived",
            ..VALID
        },
        Invalid {
            memory: &[(3, 2)],
            error: "8192 bytes at 0x3000 are not a part of the guest memory",
            ..VALID
        },
        Invalid {
            memory: &[(u64::MAX / 4096, 1)],
            error: "4096 bytes at 0xfffffffffffff000 are not a part of the guest memory",
            ..VALID
        },
        Invalid {
            memory: &[(0, 0)],
            error: "0 bytes at 0x0 are not a part of the guest memory",
            ..VALID
        },
        Invalid {
            state_size: 4,
            error: "3 of 4 bytes arrived",
            ..VALID
        },
    ] {
        let vm = VmMemory {
            ram: vec![MemoryRange::new(0..4 * 4096)],
            processors: 1,
        };
        let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (source, destination) = LoopbackBackend::pair(&LoopbackConfig::default());
        let (params_d, _cancel_d, _events_d) = params(Role::Destination, destination);
        let (done_send, done) = mesh::oneshot();
        driver
            .spawn(
                "destination",
                run_destination(
                    params_d,
                    vm.clone(),
                    GuestMemory::allocate(4 * 4096),
                    |state| Ok(state.to_vec()),
                    done_send,
                ),
            )
            .detach();

        let (params_s, _cancel_s, _events_s) = params(Role::Source, source);
        let timeouts = Timeouts::new(&params_s.request);
        let mut session = Session::new(Role::Source, timeouts, params_s.events);
        let result = async {
            let backend = params_s.request.backend;
            let content = GuestMemory::allocate(4 * 4096);
            let channels = session.establish("test", backend, content).await?;
            let hello = Hello::new(&vm, params_s.request.settings);
            request(&session, &channels.control, Request::Hello(hello)).await?;
            let (memory, _receiver) = channels.memory.split();
            for &(page, count) in case.memory {
                let header = page.wrapping_mul(4096).to_le_bytes();
                let mut message = Message::new().copy(&header);
                if count != 0 {
                    let len = count * 4096;
                    message = message.guest_range(GuestRange { gpa: 0, len });
                }
                let _ticket = session
                    .step("memory", memory.send(message, &SendOptions::default()))
                    .await?;
            }
            session.step("memory", memory.finish()).await?;
            let (state, _receiver) = channels.state.split();
            let message = Message::new().copy(&[1, 2, 3]);
            let _ticket = session
                .step("state", state.send(message, &SendOptions::default()))
                .await?;
            session.step("state", state.finish()).await?;
            let prepare = Prepare {
                state_size: case.state_size,
                running: true,
            };
            request(&session, &channels.control, Request::Prepare(prepare)).await?;
            request(&session, &channels.control, Request::Ready).await
        }
        .await;

        let destination = done.await.unwrap();
        if case.error.is_empty() {
            result.unwrap();
            assert_eq!(destination.unwrap().state, [1, 2, 3]);
            continue;
        }
        // Both nodes know exactly what was wrong.
        let error = destination.unwrap_err();
        assert_eq!(error.reason, MigrationErrorReason::ProtocolViolation);
        assert_eq!(error.node, Some(Role::Source));
        let [item] = error.items.as_slice() else {
            panic!("unexpected items: {error:?}");
        };
        assert_eq!(item.error, case.error);
        assert_eq!(result.unwrap_err(), error);
    }
}

/// How the test disturbs a transfer.
#[derive(Debug, Copy, Clone)]
enum Disturbance {
    CancelSource,
    CancelDestination,
    Disconnect,
}

/// Disturbs the transfer at many points. The VM must never be able to run on
/// both nodes, and the source must know when it has to wait for its client.
#[async_test]
async fn vm_has_one_owner(driver: DefaultDriver) {
    const ROUNDS: u32 = 150;
    /// Most transfers take less time than this.
    const LONGEST_TRANSFER: Duration = Duration::from_millis(12);
    let mut timer = PolledTimer::new(&driver);
    let mut outcomes = std::collections::BTreeMap::<_, u32>::new();
    for round in 0..ROUNDS {
        let disturbance = [
            Disturbance::CancelSource,
            Disturbance::CancelDestination,
            Disturbance::Disconnect,
        ][round as usize % 3];
        let mut nodes = Nodes::start(Vm::default(), |_, _| {});
        timer.sleep(LONGEST_TRANSFER * round / ROUNDS).await;
        match disturbance {
            Disturbance::CancelSource => nodes.source.cancel.cancel(),
            Disturbance::CancelDestination => nodes.destination.cancel.cancel(),
            Disturbance::Disconnect => nodes.faults.disconnect(0),
        }
        let source = nodes.source.events().await;
        let destination = nodes.destination.events().await;
        let can_run = nodes.done.await.unwrap().is_ok();
        let continued = nodes.continued.load(Ordering::Relaxed);
        let ready = source.contains(&OwnershipTransferReady);
        let stopped = source.contains(&BlackoutStarted);

        assert!(
            !(can_run && continued),
            "two owners: {source:?} {destination:?}"
        );
        assert!(!can_run || ready);
        assert!(!(continued && ready), "{source:?}");
        assert!(continued || ready, "{source:?}");
        assert_eq!(
            source.contains(&BlackoutEnded { running: true }),
            stopped && !ready
        );
        for events in [&source, &destination] {
            let ends = events.iter().filter(|e| matches!(e, TransferEnded(_)));
            assert_eq!(ends.count(), 1, "{events:?}");
        }
        assert_eq!(
            can_run,
            destination.contains(&TransferEnded(TransferResult::Succeeded))
        );
        let source_succeeded = source.contains(&TransferEnded(TransferResult::Succeeded));
        assert!(!source_succeeded || can_run);
        if !matches!(disturbance, Disturbance::Disconnect) {
            for events in [&source, &destination] {
                let failed = |e: &_| match e {
                    TransferEnded(TransferResult::Ended(error)) => {
                        error.reason != MigrationErrorReason::Cancelled
                    }
                    _ => false,
                };
                // A node cannot send its reason before the nodes are connected.
                assert!(
                    !events.contains(&SetupDone) || !events.iter().any(failed),
                    "{disturbance:?}: {source:?} {destination:?}"
                );
            }
        }
        *outcomes
            .entry(match (can_run, source_succeeded, ready, stopped) {
                (true, true, ..) => "moved",
                (true, false, ..) => "moved, the source does not know",
                (false, _, true, _) => "source waits for its client",
                (false, _, false, true) => "source continued",
                (false, _, false, false) => "source never stopped",
            })
            .or_default() += 1;
    }
    tracing::info!(?outcomes, "outcomes");
}
