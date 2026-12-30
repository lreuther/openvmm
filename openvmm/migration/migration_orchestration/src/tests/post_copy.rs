// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The VM runs on the destination before all of its memory has arrived.
//!
//! The memory of the destination is the one of a real VM: an access to a missing page
//! waits, and the test sees its real content.

use super::simulation::ResourceOperation;
use super::simulation::Storage;
use super::simulation::resource_name;
use super::*;
use crate::protocol::EXTERNAL_RESOURCES;
use crate::protocol::MAX_CONTENT_HEADER;
use crate::protocol::POST_COPY;
use crate::protocol::ResidencyMapComplete;
use crate::protocol::ResourceDescription;
use crate::protocol::decode_memory;
use crate::protocol::decode_request;
use crate::protocol::encode_map_block;
use crate::protocol::encode_request;
use crate::session::Duplex;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use openvmm_defs::migration::NotReadyAction;
use std::collections::BTreeSet;
use std::ops::Range;
use test_with_tracing::test;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// The content that the harness gives to a page.
fn content(gpa: u64) -> u64 {
    gpa ^ 0x5555
}

/// A VM with RAM in two blocks.
fn vm() -> VmBuilder {
    VmBuilder {
        ram: vec![
            MemoryRange::new(0..32 * MIB),
            MemoryRange::new(GIB..GIB + 32 * MIB),
        ],
        closable: true,
        ..Default::default()
    }
}

/// The target cannot be reached.
fn policy() -> ReadinessPolicy {
    ReadinessPolicy {
        target_transfer: Duration::from_nanos(1),
        max_passes: 1,
        not_ready_action: NotReadyAction::PostCopy,
        ..Default::default()
    }
}

/// The guest changes the pages `rewritten` faster than the source can send them, and the
/// restore needs the pages `restored`.
fn start(
    vm: &VmBuilder,
    policy: ReadinessPolicy,
    rewritten: impl IntoIterator<Item = u64>,
    restored: impl IntoIterator<Item = u64>,
) -> Nodes {
    let prepare = |memory: &TestMemory| {
        let mut state = memory.state();
        state.rewritten = rewritten.into_iter().collect();
        state.restored = restored.into_iter().collect();
    };
    Nodes::start_prepared(vm, vm, prepare, |source, _| {
        source.readiness = policy;
        source.memory_walkers = 4;
    })
}

fn check_memory(nodes: &Nodes) {
    let [source, destination] = [&nodes.source, &nodes.destination].map(|n| n.memory.content());
    assert!(source == destination);
}

/// Returns why the transfer failed.
fn transfer_error(events: &[MigrationEventKind]) -> MigrationError {
    let error = events.iter().find_map(|event| match event {
        TransferEnded(TransferResult::Ended(error)) => Some(error.clone()),
        _ => None,
    });
    error.expect("the transfer failed")
}

/// Returns how many pages were missing.
fn missing(events: &[MigrationEventKind]) -> Option<u64> {
    events.iter().find_map(|event| match event {
        PostCopyStarted { missing_pages } => Some(*missing_pages),
        _ => None,
    })
}

#[async_test]
async fn vm_runs_before_its_memory_is_complete() {
    let changed = || (0..8192).chain(262_144..262_144 + 100).step_by(2);
    let vm = vm()
        .with(
            0,
            Operation::Restore,
            Behavior::Read(0x8000, content(0x8000)),
        )
        .with(1, Operation::Restore, Behavior::Read(GIB, content(GIB)))
        // Not missing.
        .with(1, Operation::Start, Behavior::Read(0x7000, content(0x7000)))
        .with(
            2,
            Operation::Start,
            Behavior::Read(8190 << 12, content(8190 << 12)),
        );
    let mut nodes = start(&vm, policy(), changed(), [0, 2, 3, 100_000]);
    nodes.destination.resume().await.unwrap();
    let destination = nodes.destination.events().await;
    let source = nodes.source.transfer().await;
    check_memory(&nodes);
    // The page 3 has not changed, and the last one is not RAM.
    let expected = changed().count() as u64 - 2;
    for events in [&source, &destination] {
        assert_eq!(missing(events), Some(expected));
        let position = |event| events.iter().position(|other| *other == event);
        let succeeded = position(TransferEnded(TransferResult::Succeeded));
        assert!(position(OwnershipTransferReady) < succeeded, "{events:?}");
        // The final numbers precede the result.
        let last = &events[succeeded.unwrap() - 1];
        let MissingPages(last) = last else {
            panic!("{last:?}");
        };
        assert_eq!(last.pages, 0);
        // Usually, somebody has to wait, but the pages can also arrive before.
        assert!(last.requested <= expected, "{last:?}");
    }
    let position = |event| source.iter().position(|other| *other == event).unwrap();
    let started = position(PostCopyStarted {
        missing_pages: expected,
    });
    assert!(position(BlackoutStarted) < started);
    assert!(started < position(OwnershipTransferReady));
    assert_eq!(nodes.destination.returned().await, Some(true));
    assert_eq!(nodes.source.returned().await, None);
}

/// The copies of a page from different passes, and the one that is missing at first,
/// arrive in any order.
#[async_test]
async fn latest_content_arrives() {
    let mut pages = 0;
    for round in 0..20 {
        let policy = ReadinessPolicy {
            max_passes: 1 + round % 4,
            ..policy()
        };
        let restored = (0..8192).step_by(5);
        let mut nodes = start(&vm(), policy, [], restored);
        let guest = passes::run_guest(&nodes);
        let _resumed = nodes.destination.client.call(Call::Resume, ());
        let events = nodes.destination.events().await;
        guest.join().unwrap();
        // Nothing is missing if the guest was too slow to change anything.
        pages += missing(&events).unwrap_or(0);
        nodes.source.transfer().await;
        check_memory(&nodes);
    }
    assert!(pages > 100, "{pages}");
}

/// Without a reason to do more, the VM only starts with its complete memory.
#[async_test]
async fn vm_waits_for_its_memory_if_this_is_fast() {
    for (policy, rewritten) in [
        // The target is reached.
        (
            ReadinessPolicy {
                target_transfer: Duration::from_secs(100),
                ..policy()
            },
            100,
        ),
        // Another blackout would not be shorter.
        (
            ReadinessPolicy {
                not_ready_action: NotReadyAction::StartBlackout,
                ..policy()
            },
            100,
        ),
    ] {
        let mut nodes = start(&vm(), policy, 0..rewritten, []);
        nodes.destination.resume().await.unwrap();
        assert_eq!(missing(&nodes.destination.events().await), None);
        assert_eq!(missing(&nodes.source.transfer().await), None);
        check_memory(&nodes);
    }
    // The limits of the policy.
    let policy = ReadinessPolicy {
        max_post_copy: Some(Duration::ZERO),
        ..policy()
    };
    let mut nodes = start(&vm(), policy, 0..100, []);
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::NotConverged);
    assert_eq!(nodes.source.returned().await, Some(true));
}

/// However long the start of the tracking needs, the first pass sends all memory before the VM can
/// stop. Otherwise, the complete memory would be missing.
#[async_test]
async fn slow_start_does_not_shorten_the_first_pass() {
    let gate = Arc::new(Gate::default());
    let prepare = |memory: &TestMemory| {
        let mut state = memory.state();
        state.start = Some(gate.clone());
        state.rewritten = (0..100).collect();
    };
    let vm = vm();
    let mut nodes = Nodes::start_prepared(&vm, &vm, prepare, |source, _| {
        source.readiness = policy();
    });
    let mut wait = CancelContext::new().with_timeout(Duration::from_millis(300));
    wait.cancelled().await;
    gate.open();
    nodes.destination.resume().await.unwrap();
    assert_eq!(missing(&nodes.destination.events().await), Some(100));
    assert_eq!(missing(&nodes.source.transfer().await), Some(100));
    check_memory(&nodes);
}

/// The client can require missing pages, also if nothing is missing. The passes end when
/// the target is reached.
#[async_test]
async fn client_can_force_missing_pages() {
    for rewritten in [100, 0] {
        let policy = ReadinessPolicy {
            target_transfer: Duration::from_secs(100),
            max_passes: 10,
            force_post_copy: true,
            ..policy()
        };
        let mut nodes = start(&vm(), policy, 0..rewritten, []);
        nodes.destination.resume().await.unwrap();
        let expected = Some(rewritten);
        assert_eq!(missing(&nodes.destination.events().await), expected);
        assert_eq!(missing(&nodes.source.transfer().await), expected);
        check_memory(&nodes);
        // The first pass, and the one after the VM has stopped.
        assert_eq!(nodes.source.memory.state().rest.len(), 2);
    }
}

#[async_test]
async fn paused_vm_has_no_missing_pages() {
    let vm = VmBuilder {
        running: false,
        ..vm()
    };
    let policy = ReadinessPolicy {
        target_transfer: Duration::from_secs(100),
        max_passes: 10,
        force_post_copy: true,
        ..policy()
    };
    let mut nodes = start(&vm, policy, [], []);
    // A device that has not stopped yet.
    nodes.source.memory.state().rewritten = (0..100).collect();
    nodes.destination.resume().await.unwrap();
    assert_eq!(missing(&nodes.destination.events().await), None);
    check_memory(&nodes);
    assert_eq!(nodes.source.memory.state().rest.len(), 2);
}

/// The list can be empty.
#[async_test]
async fn restore_can_need_all_changed_pages() {
    let mut nodes = start(&vm(), policy(), 0..100, 0..200);
    nodes.destination.resume().await.unwrap();
    assert_eq!(missing(&nodes.destination.events().await), Some(0));
    assert_eq!(missing(&nodes.source.transfer().await), Some(0));
    check_memory(&nodes);
}

#[async_test]
async fn node_without_support_is_not_compatible() {
    let destination = VmBuilder {
        closable: false,
        ..vm()
    };
    let mut nodes = Nodes::start_with(&vm(), &destination, |source, _| {
        source.readiness = policy();
    });
    for node in [&mut nodes.source, &mut nodes.destination] {
        let error = node.error().await;
        assert_eq!(error.reason, MigrationErrorReason::Incompatible);
        let reason = "the content of this memory cannot arrive later";
        assert_eq!(error.items, [Item::new("RAM", reason)]);
    }
    assert_eq!(nodes.source.returned().await, Some(true));
}

/// Many units wait for pages in their restore and their start.
#[async_test]
async fn many_units_wait_for_missing_pages() {
    const UNITS: usize = 40;
    let mut seed = 1_u64;
    let mut random = |limit: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) % limit
    };
    let mut vm = VmBuilder {
        units: (0..UNITS)
            .map(|unit| match unit {
                0 => vec![],
                unit if unit == UNITS - 1 => (0..unit).collect(),
                unit => vec![random(unit as u64) as usize],
            })
            .collect(),
        ..vm()
    };
    for unit in 0..UNITS {
        for operation in [Operation::Restore, Operation::Start] {
            // A unit without a state is not restored.
            if random(2) == 0 {
                let gpa = random(32 * MIB) & !7;
                let expected = match gpa % 4096 {
                    0 => content(gpa),
                    _ => 0,
                };
                vm = vm.with(unit, operation, Behavior::Read(gpa, expected));
            }
        }
    }
    for walkers in [1, 4] {
        let mut nodes = Nodes::start_prepared(
            &vm,
            &vm,
            |memory| memory.state().rewritten = memory.pages().collect(),
            |source, _| {
                source.readiness = policy();
                source.memory_walkers = walkers;
            },
        );
        nodes.destination.resume().await.unwrap();
        let events = nodes.destination.events().await;
        assert_eq!(missing(&events), Some(64 * MIB / 4096), "{events:?}");
        assert_eq!(events.last(), Some(&AttemptEnded));
        nodes.source.transfer().await;
        check_memory(&nodes);
    }
}

/// The connection is lost at any time. Exactly one node can run the VM afterwards, or it
/// is lost.
#[async_test]
async fn connection_is_lost_at_any_time() {
    let mut lost = 0;
    let mut returned = 0;
    for round in 0..60 {
        let vm = vm()
            .with(
                0,
                Operation::Restore,
                Behavior::Read(0x8000, content(0x8000)),
            )
            .with(2, Operation::Start, Behavior::Read(GIB, content(GIB)));
        let mut nodes = start(&vm, policy(), 0..262_144 + 8192, []);
        let _resumed = nodes.destination.client.call(Call::Resume, ());
        while !matches!(
            nodes.source.events.next().await,
            Some(PostCopyStarted { .. })
        ) {}
        let delay = Duration::from_micros(round * 150);
        CancelContext::new().with_timeout(delay).cancelled().await;
        nodes.faults.disconnect((round % 2) as u32);

        let destination = nodes.destination.events().await;
        let source = nodes.source.transfer().await;
        let Some(TransferEnded(source)) = source.last() else {
            unreachable!()
        };
        match destination.last() {
            // Everything had arrived.
            Some(AttemptEnded) => {
                assert_eq!(nodes.destination.returned().await, Some(true));
                check_memory(&nodes);
            }
            Some(WorkerEnds {
                processors_ran: true,
            }) => {
                let error = transfer_error(&destination);
                assert_eq!(error.reason, MigrationErrorReason::PagesLost, "{error:?}");
                lost += 1;
            }
            Some(WorkerEnds { .. }) => {
                let error = transfer_error(&destination);
                assert_ne!(error.reason, MigrationErrorReason::PagesLost, "{error:?}");
                let TransferResult::Ended(error) = source else {
                    panic!("the VM cannot run anywhere");
                };
                assert_ne!(error.reason, MigrationErrorReason::PagesLost, "{error:?}");
                if nodes.source.returned().await.is_none() {
                    nodes.source.resume().await.unwrap();
                }
                assert_eq!(nodes.source.returned().await, Some(true));
                returned += 1;
            }
            event => panic!("unexpected end: {event:?}"),
        }
    }
    tracing::info!(lost, returned, "finished");
}

fn duplex(channel: Channel) -> Duplex {
    let (sender, receiver) = channel.split();
    Duplex { sender, receiver }
}

/// A destination whose source is the test.
struct Destination {
    node: Node,
    storage: Arc<Storage>,
    peer: Peer,
    memory: Duplex,
    request: Duplex,
    urgent: Duplex,
    units: Vec<Duplex>,
    _thread: std::thread::JoinHandle<()>,
}

impl Destination {
    async fn new(vm: &VmBuilder, change: impl FnOnce(&mut StartMigration)) -> Self {
        let (thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (node, peer) = start_one(&driver, Role::Destination, vm, change);
        let settings = peer.start.request.settings.clone();
        let memory = VmBuilder {
            closable: false,
            ..vm.clone()
        }
        .memory();
        for page in memory.pages() {
            memory.write(page * 4096, content(page * 4096));
        }
        let (described, _) = vm.build(Role::Source, &memory);
        let mut features = vec![POST_COPY];
        if vm.storage.len() != 0 {
            features.push(EXTERNAL_RESOURCES);
        }
        let mut description = VmDescription::new(&described, settings, features);
        let resources = (0..vm.storage.len()).map(|index| ResourceDescription {
            name: resource_name(index),
            properties: vec![("index".into(), index.to_string())],
        });
        description.resources = resources.collect();
        let mut peer = Peer::connect(peer.start, memory.guest_memory().clone()).await;
        let data = set_up_as_source(&peer.session, &mut peer.channels, description);
        let DataChannels {
            memory,
            pages,
            units,
        } = data.await.unwrap();
        let pages = pages.unwrap();
        Self {
            node,
            storage: vm.storage.clone(),
            peer,
            memory: duplex(memory),
            request: duplex(pages.request),
            urgent: duplex(pages.urgent),
            units: units.into_iter().map(duplex).collect(),
            _thread: thread,
        }
    }

    async fn send_raw(&self, data: &[u8]) {
        let sender = &self.memory.sender;
        send_raw(&self.peer.session, sender, data).await.unwrap();
    }

    async fn send_pages(&self, channel: &Duplex, pages: Range<u64>) {
        for first in pages.clone().step_by(256) {
            let count = (pages.end - first).min(256);
            let count = if std::ptr::eq(channel, &self.urgent) {
                1
            } else {
                count
            };
            let header = encode_header(
                MessageType::GUEST_MEMORY_PAGES,
                GuestMemoryPages {
                    ranges: vec![PageRange { first, count }],
                },
            );
            let message = Message::new().copy(&header).guest_range(GuestRange {
                gpa: first * 4096,
                len: count * 4096,
            });
            let options = SendOptions::default();
            let send = channel.sender.send(message, &options);
            let _ticket = self.peer.session.step("send", send).await.unwrap();
        }
    }

    /// Sends all pages once, the list of the missing ones, and the state of the units.
    async fn send_content(&self, ram: &[MemoryRange], missing: &[Range<u64>]) {
        let mut sent_pages = 0;
        for ram in ram {
            self.send_pages(&self.memory, ram.start_4k_gpn()..ram.end_4k_gpn())
                .await;
            sent_pages += ram.page_count_4k();
        }
        let mut pages = PageBitmap::default();
        for missing in missing {
            pages.insert(missing.start as usize..missing.end as usize);
        }
        // The marker can overtake the list.
        let marker = ResidencyMapComplete {
            sent_pages,
            blocks: 1,
            missing_pages: pages.count() as u64,
        };
        let marker = encode_header(MessageType::RESIDENCY_MAP_COMPLETE, marker);
        self.send_raw(&marker).await;
        self.send_raw(&encode_map_block(Block::containing(0), &pages))
            .await;
        for (index, unit) in self.units.iter().enumerate() {
            let header = encode_header(MessageType::STATE_UNIT_DATA, StateUnitData {});
            if let Some(state) = unit_state(index) {
                // An empty state needs a message, too.
                let parts = state.chunks(64 * 1024);
                for part in parts.chain(state.is_empty().then_some(&[][..])) {
                    let data = [&header[..], part].concat();
                    send_raw(&self.peer.session, &unit.sender, &data)
                        .await
                        .unwrap();
                }
            }
            unit.sender.finish().await.unwrap();
        }
    }

    async fn send(&self, message: ControlMessage) {
        send(&self.peer.session, &self.peer.channels, message)
            .await
            .unwrap();
    }

    /// Waits for a message. Ignores others, whose order depends on the transfer.
    async fn receive(&mut self, message_type: MessageType) {
        let Peer { session, channels } = &mut self.peer;
        loop {
            let message = channels.control.receiver.recv();
            let message = session.step("receive", message).await.unwrap().unwrap();
            let content = ControlMessage::decode(message.data()).unwrap();
            message.ack();
            if content.message_type() == message_type {
                return;
            }
        }
    }

    /// Runs the VM on the destination. The answer only follows when all pages are present.
    fn resume(&self) {
        drop(self.node.client.call(Call::Resume, ()));
    }

    async fn hand_over(&self) {
        let resources = 0..self.storage.len();
        for index in resources.clone() {
            self.storage.change(index, |stored| stored.owner = None);
        }
        self.send(ControlMessage::OwnershipTransferReady(
            OwnershipTransferReady {
                running: true,
                fingerprints: resources.map(|_| vec![0]).collect(),
                ..Default::default()
            },
        ))
        .await;
    }

    /// Returns the next pages that somebody waits for.
    async fn request(&mut self) -> Vec<u64> {
        let message = self.request.receiver.recv().await.unwrap().unwrap();
        let ranges = decode_request(message.data()).unwrap();
        message.ack();
        let ranges = ranges.iter();
        ranges
            .flat_map(|range| range.start_4k_gpn()..range.end_4k_gpn())
            .collect()
    }

    async fn event(&mut self, expected: MigrationEventKind) {
        while self.node.events.next().await.expect("more events follow") != expected {}
    }
}

/// The units and the running VM get the pages that they wait for, before all others.
#[async_test]
async fn missing_pages_arrive_on_request() {
    let read = |page: u64| Behavior::Read(page * 4096, content(page * 4096));
    let vm = vm()
        .with(1, Operation::Restore, read(5))
        .with(2, Operation::Start, read(700));
    let mut destination = Destination::new(&vm, |_| {}).await;
    // The current content of a missing page is not the one of the first pass.
    destination.send_content(&vm.ram, &[5..6, 700..800]).await;
    destination
        .event(PostCopyStarted { missing_pages: 101 })
        .await;
    assert_eq!(destination.request().await, [5]);
    assert_eq!(destination.node.units.lock().restored, [true, false, false]);
    let urgent = &destination.urgent;
    destination.send_pages(urgent, 5..6).await;
    destination.hand_over().await;
    destination.receive(MessageType::VM_RESTORE_COMPLETE).await;
    destination.resume();
    assert_eq!(destination.request().await, [700]);
    assert!(destination.node.can_start.load(Ordering::Relaxed));

    // A second copy has no effect, also after a write of the VM.
    let memory = destination.node.memory.guest_memory().clone();
    memory.write_plain(5 * 4096, &7_u64).unwrap();
    destination.send_pages(&destination.memory, 5..6).await;
    destination.memory.sender.flush().await.unwrap();
    assert_eq!(memory.read_plain::<u64>(5 * 4096).unwrap(), 7);

    destination.send_pages(&destination.memory, 700..701).await;
    destination
        .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
        .await;
    assert_eq!(destination.node.returned().await, None);
    destination.send_pages(&destination.memory, 701..800).await;
    destination.memory.sender.finish().await.unwrap();
    destination.receive(MessageType::ALL_PAGES_PRESENT).await;
    let events = destination.node.events().await;
    assert_eq!(events.last(), Some(&AttemptEnded));
    // Only the first request extended the blackout.
    let last = openvmm_defs::migration::MissingPages {
        pages: 0,
        requested: 2,
        requested_in_blackout: 1,
    };
    assert!(events.contains(&MissingPages(last)), "{events:?}");
    assert_eq!(destination.node.returned().await, Some(true));
    assert_eq!(memory.read_plain::<u64>(5 * 4096).unwrap(), 7);
    for page in [4, 6, 700, 799, 4000] {
        let actual = memory.read_plain::<u64>(page * 4096).unwrap();
        assert_eq!(actual, content(page * 4096));
    }
}

/// The source sent each page before the map, so its old content is there. Nobody may see
/// it after a loss.
#[async_test]
async fn loss_of_pages_ends_the_vm() {
    // Whether the VM runs, and whether a unit waits at this time.
    for (runs, waits) in [(false, true), (true, false), (true, true)] {
        let mut vm = vm();
        if !runs {
            vm = vm.with(1, Operation::Restore, Behavior::Read(5 * 4096, 0));
        } else if waits {
            vm = vm.with(2, Operation::Start, Behavior::Read(5 * 4096, 0));
        }
        let mut destination = Destination::new(&vm, |_| {}).await;
        destination.send_content(&vm.ram, &[5..6, 700..800]).await;
        destination.hand_over().await;
        destination.resume();
        if runs && !waits {
            destination
                .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
                .await;
        } else {
            assert_eq!(destination.request().await, [5]);
        }
        let memory = destination.node.memory.guest_memory().clone();
        let start = Instant::now();
        let Destination { mut node, peer, .. } = destination;
        peer.session.abort(&crate::session::cancelled(Role::Source));
        let events = node.events().await;
        assert!(start.elapsed() < Duration::from_secs(10));
        assert_eq!(
            events.last(),
            Some(&WorkerEnds {
                processors_ran: runs
            })
        );
        let error = transfer_error(&events);
        let reason = match runs {
            true => MigrationErrorReason::PagesLost,
            false => MigrationErrorReason::Cancelled,
        };
        assert_eq!(error.reason, reason, "{error:?}");
        assert_eq!(node.units.lock().running, [false; 3]);
        // All present pages are still correct.
        for page in [4, 6, 4000] {
            let actual = memory.read_plain::<u64>(page * 4096).unwrap();
            assert_eq!(actual, content(page * 4096));
        }
        for page in [5, 700, 799] {
            memory.read_plain::<u64>(page * 4096).unwrap_err();
        }
    }
}

/// After a loss, an access to a lost page fails first. The I/O of the VM ends next. Only then the
/// resource is closed, and the client learns of the failure. Another VM can use it afterwards.
#[async_test]
async fn lost_vm_leaves_its_resources_to_another_one() {
    let io = Arc::new(Gate::default());
    let mut vm = VmBuilder {
        storage: Storage::new(1),
        ..vm()
    };
    let held = Behavior::Block(io.clone());
    let held = (Role::Destination, 0, ResourceOperation::Complete, held);
    vm.resource_behaviors.push(held);
    let mut destination = Destination::new(&vm, |_| {}).await;
    destination.send_content(&vm.ram, &[5..6, 700..800]).await;
    destination.hand_over().await;
    destination.resume();
    destination
        .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
        .await;
    // For example a device.
    let memory = destination.node.memory.guest_memory().clone();
    let access = std::thread::spawn(move || memory.read_plain::<u64>(5 * 4096));
    assert_eq!(destination.request().await, [5]);

    let Destination { mut node, peer, .. } = destination;
    peer.session.abort(&crate::session::cancelled(Role::Source));
    // This does not wait for the I/O.
    access.join().unwrap().unwrap_err();
    let mut limit = CancelContext::new().with_timeout(Duration::from_millis(100));
    let end = async { while !matches!(node.events.next().await, Some(TransferEnded(_))) {} };
    limit.until_cancelled(end).await.unwrap_err();
    assert_eq!(vm.storage.owners(), [Some(Role::Destination)]);

    io.open();
    let events = node.events().await;
    let [
        ..,
        TransferEnded(TransferResult::Ended(error)),
        WorkerEnds {
            processors_ran: true,
        },
    ] = events.as_slice()
    else {
        panic!("unexpected events: {events:?}");
    };
    assert_eq!(error.reason, MigrationErrorReason::PagesLost);
    assert_eq!(vm.storage.owners(), [None]);
    {
        let state = node.units.lock();
        assert_eq!(state.running, [false; 3]);
        let expected = [
            ResourceOperation::Complete,
            ResourceOperation::Flush,
            ResourceOperation::Release,
        ];
        let expected = expected.map(|operation| (0, operation));
        assert!(state.resource_log.ends_with(&expected));
    }

    // The client boots the VM again. It can also migrate.
    vm.storage
        .change(0, |stored| stored.owner = Some(Role::Source));
    vm.resource_behaviors.clear();
    let nodes = Nodes::start(&vm);
    nodes.destination.resume().await.unwrap();
    assert_eq!(nodes.destination.returned().await, Some(true));
    assert_eq!(vm.storage.owners(), [Some(Role::Destination)]);
}

/// Only the destination knows whether it is too late.
#[async_test]
async fn destination_decides_about_a_cancellation() {
    for runs in [false, true] {
        for by_source in [false, true] {
            let vm = vm();
            let mut destination = Destination::new(&vm, |_| {}).await;
            destination.send_content(&vm.ram, &[5..6]).await;
            destination.hand_over().await;
            destination.receive(MessageType::VM_RESTORE_COMPLETE).await;
            if runs {
                destination.resume();
                destination
                    .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
                    .await;
            }
            match by_source {
                true => destination.send(ControlMessage::CancellationRequest).await,
                false => destination.node.cancel.cancel(),
            }
            if runs {
                destination.send_pages(&destination.memory, 5..6).await;
                destination.receive(MessageType::ALL_PAGES_PRESENT).await;
                assert_eq!(destination.node.events().await.last(), Some(&AttemptEnded));
                assert_eq!(destination.node.returned().await, Some(true));
                continue;
            }
            let error = destination.node.error().await;
            assert_eq!(error.reason, MigrationErrorReason::Cancelled);
            let role = match by_source {
                true => Role::Source,
                false => Role::Destination,
            };
            assert_eq!(error.node, Some(role));
            let end = WorkerEnds {
                processors_ran: false,
            };
            assert_eq!(destination.node.events().await, [end]);
        }
    }
}

/// The connection fails while this node still processes the last pages.
#[async_test]
async fn pages_that_arrived_before_a_failure_are_used() {
    let vm = vm();
    let mut destination = Destination::new(&vm, |_| {}).await;
    // More messages than there are threads.
    destination.send_content(&vm.ram, &[0..2560]).await;
    destination.hand_over().await;
    destination.resume();
    destination
        .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
        .await;
    let installs_wait = destination.node.memory.installs_wait.clone();
    installs_wait.store(true, Ordering::Relaxed);
    destination.send_pages(&destination.memory, 0..2560).await;
    let wait = async || {
        let mut limit = CancelContext::new().with_timeout(Duration::from_millis(300));
        limit.cancelled().await;
    };
    wait().await;
    let Destination { mut node, peer, .. } = destination;
    peer.session.abort(&crate::session::cancelled(Role::Source));
    wait().await;
    installs_wait.store(false, Ordering::Relaxed);
    let events = node.events().await;
    assert!(events.contains(&TransferEnded(TransferResult::Succeeded)));
    assert_eq!(events.last(), Some(&AttemptEnded));
    assert_eq!(node.returned().await, Some(true));
}

/// The VM is removed while its pages are missing. The source must not continue it.
#[async_test]
async fn source_learns_that_a_removed_vm_ran() {
    for runs in [false, true] {
        let vm = vm();
        let mut destination = Destination::new(&vm, |_| {}).await;
        destination.send_content(&vm.ram, &[5..6]).await;
        destination.hand_over().await;
        destination.receive(MessageType::VM_RESTORE_COMPLETE).await;
        if runs {
            destination.resume();
            destination
                .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
                .await;
        }
        drop(destination.node.owner.take());
        let Peer { session, channels } = &mut destination.peer;
        let error = receive(session, channels, MessageType::ALL_PAGES_PRESENT);
        let error = error.await.err().unwrap();
        let expected = match runs {
            true => MigrationErrorReason::PagesLost,
            false => MigrationErrorReason::Cancelled,
        };
        assert_eq!(error.reason, expected, "{error:?}");
        assert_eq!(error.node, Some(Role::Destination));
    }
}

/// A slow source must learn that the VM is not lost.
#[async_test]
async fn source_learns_that_the_memory_is_complete() {
    let vm = vm();
    let mut destination = Destination::new(&vm, |_| {}).await;
    destination.send_content(&vm.ram, &[5..6]).await;
    destination.hand_over().await;
    destination.resume();
    destination
        .receive(MessageType::DESTINATION_BLACKOUT_ENDED)
        .await;
    destination.send_pages(&destination.memory, 5..6).await;
    while destination.node.events.next().await.unwrap() != TransferEnded(TransferResult::Succeeded)
    {
    }
    let mut limit = CancelContext::new().with_timeout(Duration::from_millis(1500));
    let next = limit.until_cancelled(destination.node.events.next()).await;
    assert!(next.is_err(), "{next:?}");
    destination.receive(MessageType::ALL_PAGES_PRESENT).await;
    assert_eq!(destination.node.events().await, [AttemptEnded]);
}

/// After the ownership transfer, a slow page is not a failure.
#[async_test]
async fn time_limits_do_not_end_a_running_vm() {
    let read = |page: u64| Behavior::Read(page * 4096, content(page * 4096));
    let vm = vm()
        .with(0, Operation::Restore, read(5))
        .with(2, Operation::Start, read(6));
    let mut destination = Destination::new(&vm, |destination| {
        destination.step_timeout = Some(Duration::from_millis(1000));
    })
    .await;
    destination.send_content(&vm.ram, &[5..7]).await;
    destination.hand_over().await;
    destination.resume();
    for page in [5, 6] {
        assert_eq!(destination.request().await, [page]);
        CancelContext::new()
            .with_timeout(Duration::from_millis(1500))
            .cancelled()
            .await;
        destination
            .send_pages(&destination.urgent, page..page + 1)
            .await;
    }
    destination.receive(MessageType::ALL_PAGES_PRESENT).await;
    assert_eq!(destination.node.events().await.last(), Some(&AttemptEnded));
}

/// The destination checks everything that it gets.
#[async_test]
async fn invalid_lists_are_rejected() {
    fn list(block: u64, pages: Range<usize>) -> Vec<u8> {
        let mut bitmap = PageBitmap::default();
        bitmap.insert(pages);
        encode_map_block(Block::containing(block * GIB), &bitmap)
    }
    fn marker(sent_pages: u64, blocks: u32, missing_pages: u64) -> Vec<u8> {
        let header = ResidencyMapComplete {
            sent_pages,
            blocks,
            missing_pages,
        };
        encode_header(MessageType::RESIDENCY_MAP_COMPLETE, header)
    }
    let all = 64 * MIB / 4096;
    for (messages, error) in [
        (
            vec![list(0, 8000..8193)],
            "is not a part of the guest memory",
        ),
        (vec![list(7, 0..1)], "is not a part of the guest memory"),
        (vec![list(0, 1..2), list(0, 1..2)], "already has a list"),
        (
            vec![marker(all + 5, 0, 0), marker(all + 5, 0, 0)],
            "ends twice",
        ),
        (vec![list(0, 1..2), marker(all, 1, 2)], "arrived instead of"),
        (vec![list(0, 1..2), marker(all, 0, 0)], "arrived instead of"),
        (vec![marker(all - 1, 0, 0)], "arrived instead of"),
        // The first page after the marker was never missing.
        (vec![marker(all, 0, 0), Vec::new()], "was never missing"),
        (
            vec![marker(all, 0, 0), list(0, 1..2)],
            "only missing pages can follow",
        ),
        (vec![list(0, 1..2)], "is not complete"),
    ] {
        let vm = vm();
        let mut destination = Destination::new(&vm, |_| {}).await;
        for ram in &vm.ram {
            let pages = ram.start_4k_gpn()..ram.end_4k_gpn();
            destination.send_pages(&destination.memory, pages).await;
        }
        // Some of the messages can arrive after the end of the attempt.
        let messages = async {
            for message in &messages {
                // The destination does not confirm a marker that is not complete.
                let _ = CancelContext::new()
                    .with_timeout(Duration::from_millis(200))
                    .until_cancelled(destination.memory.sender.flush())
                    .await;
                match message.is_empty() {
                    true => destination.send_pages(&destination.memory, 1..2).await,
                    false => {
                        let sender = &destination.memory.sender;
                        send_raw(&destination.peer.session, sender, message)
                            .await
                            .ok()?;
                    }
                }
            }
            destination.memory.sender.finish().await.ok()
        };
        messages.await;
        let reason = destination.node.error().await;
        assert_eq!(
            reason.reason,
            MigrationErrorReason::ProtocolViolation,
            "{reason:?} for {error}"
        );
        assert!(
            reason.items[0].error.contains(error),
            "{reason:?} for {error}"
        );
    }
}

/// Nobody has requested a page while the memory is not in use.
#[async_test]
async fn unexpected_page_is_rejected() {
    let mut destination = Destination::new(&vm(), |_| {}).await;
    destination.send_pages(&destination.urgent, 1..2).await;
    let error = destination.node.error().await;
    assert_eq!(error.reason, MigrationErrorReason::ProtocolViolation);
    assert_eq!(error.items[0].name, "mem/urgent");
}

/// A source whose destination is the test. The VM has given up the VM, and has sent its
/// memory.
struct Source {
    node: Node,
    peer: Peer,
    request: Duplex,
    urgent: Duplex,
    received: Task<BTreeSet<u64>>,
    _thread: std::thread::JoinHandle<()>,
}

impl Source {
    /// All pages of `missing` are missing.
    async fn new(missing: Range<u64>) -> Self {
        let confirms = Gate::default();
        confirms.open();
        Self::slow(missing, Arc::new(confirms)).await
    }

    /// As [`Self::new`], but the destination confirms the missing pages only after `confirms` has
    /// opened. Until then, the source can only send a few of them.
    async fn slow(missing: Range<u64>, confirms: Arc<Gate>) -> Self {
        let vm = VmBuilder {
            ram: vec![MemoryRange::new(0..4 * MIB)],
            ..Default::default()
        };
        let (thread, driver) = DefaultPool::spawn_on_thread("nodes");
        let (source, other) = LoopbackBackend::pair(&LoopbackConfig::default());
        let mut source = params(Role::Source, source);
        source.start.request.readiness = policy();
        let memory = vm.memory();
        for page in memory.pages() {
            memory.write(page * 4096, content(page * 4096));
        }
        memory.state().rewritten = missing.clone().collect();
        let mut node = Node::start(&driver, source, &vm, memory);
        let peer = params(Role::Destination, other);
        let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
        let data = set_up_as_destination(&peer.session, &mut peer.channels);
        let DataChannels {
            memory,
            pages,
            units,
        } = data.await.unwrap();
        let pages = pages.unwrap();
        let received = driver.spawn("memory", async move {
            let (_sender, mut receiver) = memory.split();
            let mut after_the_map = None::<BTreeSet<u64>>;
            while let Ok(Some(message)) = receiver.recv().await {
                match decode_memory(message.data()).unwrap() {
                    crate::protocol::MemoryContent::Pages(parts) => {
                        if let Some(pages) = &mut after_the_map {
                            let ranges = parts.iter().map(|(range, _)| range);
                            pages.extend(ranges.flat_map(|r| r.start_4k_gpn()..r.end_4k_gpn()));
                            confirms.wait().await;
                        }
                    }
                    crate::protocol::MemoryContent::MapComplete(_) => {
                        after_the_map = Some(BTreeSet::new());
                    }
                    _ => {}
                }
                message.ack();
            }
            after_the_map.unwrap_or_default()
        });
        for unit in units {
            driver.spawn("unit", drain(unit)).detach();
        }
        while node.events.next().await.unwrap() != OwnershipTransferReady {}
        receive(
            &peer.session,
            &mut peer.channels,
            MessageType::OWNERSHIP_TRANSFER_READY,
        )
        .await
        .unwrap();
        Self {
            node,
            peer,
            request: duplex(pages.request),
            urgent: duplex(pages.urgent),
            received,
            _thread: thread,
        }
    }

    async fn send(&self, message: ControlMessage) {
        let Peer { session, channels } = &self.peer;
        send(session, channels, message).await.unwrap();
    }

    async fn blackout_ended(&self) {
        self.send(ControlMessage::RestoreComplete).await;
        let ended = crate::protocol::DestinationBlackoutEnded { time: None };
        self.send(ControlMessage::BlackoutEnded(ended)).await;
    }

    async fn request(&self, pages: Range<u64>) {
        let range = MemoryRange::from_4k_gpn_range(pages);
        let data = encode_request(&[range]);
        assert!(data.len() < MAX_CONTENT_HEADER);
        send_raw(&self.peer.session, &self.request.sender, &data)
            .await
            .unwrap();
    }

    /// Requests pages, and checks the answer.
    async fn answers(&mut self, pages: Range<u64>) {
        self.request(pages.clone()).await;
        let mut received = Vec::new();
        while received.len() < pages.clone().count() {
            let message = self.urgent.receiver.recv().await.unwrap().unwrap();
            let crate::protocol::MemoryContent::Pages(parts) =
                decode_memory(message.data()).unwrap()
            else {
                panic!("unexpected message");
            };
            for (range, data) in parts {
                let first = u64::from_le_bytes(data[..8].try_into().unwrap());
                assert_eq!(first, content(range.start()));
                received.extend(range.start_4k_gpn()..range.end_4k_gpn());
            }
            message.ack();
        }
        assert!(received.into_iter().eq(pages));
    }
}

#[async_test]
async fn source_answers_each_request() {
    let mut source = Source::new(100..900).await;
    let mut answered = 0;
    for pages in [100..101, 899..900, 300..310, 100..101] {
        answered += pages.clone().count();
        source.answers(pages).await;
    }
    source.blackout_ended().await;
    // The background transfer sends all others.
    let received = (&mut source.received).await;
    // The destination can request a page before it processes the copy that it has.
    for pages in [100..101, 500..600] {
        source.answers(pages).await;
    }
    source.send(ControlMessage::AllPagesPresent).await;
    assert_eq!(
        source.node.transfer().await.last(),
        Some(&TransferEnded(TransferResult::Succeeded))
    );
    assert!(received.len() <= 800 && received.len() + answered >= 800);
}

/// A page that waits for its place in the channel is not sent. The transfer succeeds only when each
/// page is, whatever the destination says.
#[async_test]
async fn only_sent_pages_count() {
    let confirms = Arc::new(Gate::default());
    let mut source = Source::slow(100..400, confirms.clone()).await;
    source.blackout_ended().await;
    // Two messages are in transfer. The walker has claimed the rest.
    let expected = "unsent_missing_pages: 80,";
    while !source.node.inspect().await.contains(expected) {
        std::thread::yield_now();
    }
    source.send(ControlMessage::AllPagesPresent).await;
    let mut limit = CancelContext::new().with_timeout(Duration::from_millis(300));
    let events = limit.until_cancelled(source.node.transfer()).await;
    assert!(events.is_err(), "{events:?}");
    assert!(source.node.inspect().await.contains(expected));
    confirms.open();
    let events = source.node.transfer().await;
    assert_eq!(
        events.last(),
        Some(&TransferEnded(TransferResult::Succeeded))
    );
    assert_eq!((&mut source.received).await.len(), 300);

    // Nobody has claimed the last pages, so the destination cannot have them.
    let mut source = Source::slow(100..900, Arc::new(Gate::default())).await;
    source.send(ControlMessage::RestoreComplete).await;
    source.send(ControlMessage::AllPagesPresent).await;
    let error = source.node.error().await;
    assert_eq!(error.reason, MigrationErrorReason::ProtocolViolation);
}

/// The client removes the source at any time. Either the destination never runs the VM, or the
/// source keeps the VM until its last page has arrived.
#[async_test]
async fn teardown_does_not_race_with_the_ownership_transfer() {
    let [mut before, mut needed, mut after] = [0; 3];
    let mut delay = Duration::ZERO;
    while after < 3 {
        let vm = vm();
        let mut nodes = start(&vm, policy(), 0..262_144 + 8192, []);
        // The client does not wait for the ownership transfer.
        let resumed = nodes.destination.client.call(Call::Resume, ());
        CancelContext::new().with_timeout(delay).cancelled().await;
        delay += Duration::from_millis(8);
        let teardown = nodes.source.client.call(Call::PrepareTeardown, ());
        let accepted = match teardown.await.unwrap() {
            Ok(()) => true,
            Err(error) => {
                assert_eq!(error.reason, MigrationErrorReason::ActionNotAccepted);
                assert_eq!(error.items[0].name, "TeardownVM");
                false
            }
        };
        if accepted {
            drop(nodes.source.owner.take());
        }
        let source = nodes.source.transfer().await;
        let destination = nodes.destination.events().await;
        let runs = matches!(resumed.await, Ok(Ok(())));
        let handed_over = source.contains(&OwnershipTransferReady);
        assert_eq!(runs, handed_over, "{source:?} {destination:?}");
        if runs {
            assert_eq!(nodes.destination.returned().await, Some(true));
            check_memory(&nodes);
        } else {
            let ran = WorkerEnds {
                processors_ran: false,
            };
            assert_eq!(destination.last(), Some(&ran));
        }
        *match (accepted, runs) {
            (true, false) => &mut before,
            (false, true) => &mut needed,
            (true, true) => &mut after,
            (false, false) => panic!("nobody needs the source"),
        } += 1;
    }
    tracing::info!(before, needed, after, ?delay, "finished");
    assert!(before != 0 && needed != 0, "{before} {needed}");
}

/// The destination waits for a page. It does not matter whether the source knows that the VM
/// runs.
#[async_test]
async fn needed_source_rejects_its_teardown() {
    let mut source = Source::new(100..900).await;
    for runs in [false, true] {
        if runs {
            source.blackout_ended().await;
            while source.node.events.next().await.unwrap() != (PeerBlackoutEnded { time: None }) {}
        }
        let teardown = source.node.client.call(Call::PrepareTeardown, ());
        teardown.await.unwrap().unwrap_err();
        source.answers(300..301).await;
    }
    (&mut source.received).await;
    source.send(ControlMessage::AllPagesPresent).await;
    source.node.transfer().await;
    let teardown = source.node.client.call(Call::PrepareTeardown, ());
    teardown.await.unwrap().unwrap();
}

#[async_test]
async fn source_rejects_invalid_messages() {
    for (pages, error) in [
        (Some(99..100), "is not in the list of missing pages"),
        (Some(0..1 << 30), "is not in the list of missing pages"),
        (None, "unexpected message: AllPagesPresent"),
    ] {
        let mut source = Source::new(100..900).await;
        match pages {
            Some(pages) => source.request(pages).await,
            // The units are not restored.
            None => source.send(ControlMessage::AllPagesPresent).await,
        }
        let reason = source.node.error().await;
        assert_eq!(reason.reason, MigrationErrorReason::ProtocolViolation);
        assert!(reason.items[0].error.contains(error), "{reason:?}");
        source.node.resume().await.unwrap();
        assert_eq!(source.node.returned().await, Some(true));
    }
}

/// The source must not continue a VM that ran on the destination.
#[async_test]
async fn source_knows_whether_the_vm_is_lost() {
    for runs in [false, true] {
        let mut source = Source::new(100..900).await;
        if runs {
            source.blackout_ended().await;
            while source.node.events.next().await.unwrap() != (PeerBlackoutEnded { time: None }) {}
        }
        let Source { mut node, peer, .. } = source;
        // The process of the destination ends.
        drop(peer);
        let error = node.error().await;
        let resumed = node.resume().await;
        if runs {
            assert_eq!(error.reason, MigrationErrorReason::PagesLost, "{error:?}");
            let error = resumed.unwrap_err();
            assert_eq!(error.reason, MigrationErrorReason::ActionNotAccepted);
            drop(node.owner.take());
            assert_eq!(node.events().await, [AttemptEnded]);
        } else {
            assert_ne!(error.reason, MigrationErrorReason::PagesLost, "{error:?}");
            assert_eq!(error.items.last().unwrap().name, "destination");
            resumed.unwrap();
            assert_eq!(node.returned().await, Some(true));
        }
    }
}

/// The source asks the destination, and continues until it knows the answer.
#[async_test]
async fn source_does_not_cancel_alone() {
    let mut source = Source::new(100..900).await;
    source.node.cancel.cancel();
    let Peer { session, channels } = &mut source.peer;
    receive(session, channels, MessageType::CANCELLATION_REQUEST)
        .await
        .unwrap();
    source.blackout_ended().await;
    (&mut source.received).await;
    source.send(ControlMessage::AllPagesPresent).await;
    assert_eq!(
        source.node.transfer().await.last(),
        Some(&TransferEnded(TransferResult::Succeeded))
    );
}

/// The source says that it does not know whether the VM ran, unless the destination has
/// told it.
#[async_test]
async fn source_says_what_it_does_not_know() {
    let last_item = |error: &MigrationError| error.items.last().map(|item| item.name.clone());
    // The VM is removed from the source.
    let mut source = Source::new(100..900).await;
    drop(source.node.owner.take());
    let error = source.node.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    assert_eq!(last_item(&error).as_deref(), Some("destination"));
    // The destination cancels before the VM runs.
    let mut source = Source::new(100..900).await;
    let cancelled = crate::session::cancelled(Role::Destination);
    source.peer.session.abort(&cancelled);
    let error = source.node.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    assert_eq!(last_item(&error), None);
    source.node.resume().await.unwrap();
}
