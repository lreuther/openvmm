// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! External resources, which only one node may use at a time, and the preparation for the
//! blackout.
//!
//! The simulation checks in each operation that a resource is open on one node at most, and
//! that no unit runs without its resources.

use super::simulation::Behavior;
use super::simulation::Operation;
use super::simulation::ResourceOperation;
use super::simulation::ResourceOperation::*;
use super::simulation::Storage;
use super::simulation::VmBuilder;
use super::simulation::resource_name;
use super::simulation::unit_name;
use super::*;
use crate::gate::Gate;
use openvmm_defs::migration::ResourceState;
use openvmm_defs::migration::UnresolvedResource;
use std::sync::atomic::AtomicU32;
use test_with_tracing::test;
use vmcore::migration::MigrationContract;
use vmcore::migration::MigrationNode;
use vmcore::migration::MigrationPhase;
use vmcore::migration::OnPhaseFailure;
use vmcore::migration::PhaseContract;

const STEP_LIMIT: Duration = Duration::from_millis(300);

fn vm_with(resources: usize) -> VmBuilder {
    VmBuilder {
        storage: Storage::new(resources),
        ..Default::default()
    }
}

/// A VM with many units, which depend on each other.
fn complex_vm(resources: usize) -> VmBuilder {
    let units = (0..40).map(|unit| match unit {
        0 => vec![],
        39 => (0..39).collect(),
        _ => vec![unit / 2],
    });
    VmBuilder {
        units: units.collect(),
        ..vm_with(resources)
    }
}

impl VmBuilder {
    fn resource(
        mut self,
        role: Role,
        resource: usize,
        operation: ResourceOperation,
        behavior: Behavior,
    ) -> Self {
        let behavior = (role, resource, operation, behavior);
        self.resource_behaviors.push(behavior);
        self
    }
}

fn start(vm: &VmBuilder) -> Nodes {
    Nodes::start_with(vm, vm, |source, destination| {
        for request in [source, destination] {
            request.step_timeout = Some(STEP_LIMIT);
        }
    })
}

fn owned_by(vm: &VmBuilder, role: Option<Role>) -> bool {
    vm.storage.owners().iter().all(|&owner| owner == role)
}

fn item_names(error: &MigrationError) -> Vec<String> {
    error.items.iter().map(|item| item.name.clone()).collect()
}

/// The VM must run on the source, with all of its resources.
async fn runs_on_source(vm: &VmBuilder, nodes: &mut Nodes) {
    nodes.source.events().await;
    assert_eq!(nodes.source.returned().await, Some(vm.running));
    assert!(owned_by(vm, Some(Role::Source)));
}

#[async_test]
async fn resources_move_with_the_vm() {
    for (vm, early) in [
        (vm_with(1), true),
        (complex_vm(crate::protocol::MAX_RESOURCES), false),
        (
            VmBuilder {
                running: false,
                ..vm_with(2)
            },
            true,
        ),
    ] {
        let mut nodes = Nodes::start(&vm);
        if !early {
            nodes.destination.transfer().await;
            assert!(owned_by(&vm, None), "the client has not decided yet");
        }
        nodes.destination.resume().await.unwrap();
        nodes.destination.events().await;
        assert!(owned_by(&vm, Some(Role::Destination)));
        assert_eq!(nodes.destination.returned().await, Some(vm.running));

        // A resource learns that the VM runs, e.g. to announce its address.
        let mut expected = vec![MigrationPhase::MigrationEnded];
        if vm.running {
            let node = MigrationNode::Destination;
            expected.insert(0, MigrationPhase::VmResumed { node });
        }
        let phases = std::mem::take(&mut nodes.destination.units.lock().phases);
        for index in 0..vm.storage.len() {
            let name = resource_name(index);
            let phases = phases.iter().filter(|(of, _)| *of == name);
            assert!(phases.map(|(_, phase)| phase).eq(&expected), "{name}");
        }
        assert!(nodes.source.units.lock().phases.is_empty());
    }
}

/// The client can continue the VM on the source if it did not run on the destination.
#[async_test]
async fn resources_return_after_a_success() {
    let vm = vm_with(3);
    let mut nodes = Nodes::start(&vm);
    nodes.destination.transfer().await;
    nodes.source.transfer().await;
    drop(nodes.destination.owner.take());
    nodes.destination.events().await;
    nodes.source.resume().await.unwrap();
    runs_on_source(&vm, &mut nodes).await;
    let phases = &nodes.source.units.lock().phases;
    let node = MigrationNode::Source;
    for phase in [
        MigrationPhase::VmResumed { node },
        MigrationPhase::MigrationEnded,
    ] {
        assert_eq!(phases.iter().filter(|(_, p)| *p == phase).count(), 3);
    }
}

/// Each failure on the source ends the attempt, and names the resource.
#[async_test]
async fn failure_on_the_source() {
    let once = || Behavior::FailTimes(Arc::new(AtomicU32::new(1)));
    let never = || Behavior::Block(Arc::new(Gate::default()));
    // The first failure is a part of the preparation, and has no effect.
    let twice = Behavior::FailTimes(Arc::new(AtomicU32::new(2)));
    let vm = vm_with(3).resource(Role::Source, 1, Flush, twice);
    let mut nodes = Nodes::start(&vm);
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::ReleaseFailed);
    assert_eq!(item_names(&error), [resource_name(1)]);
    runs_on_source(&vm, &mut nodes).await;
    unusable(&nodes.destination).await;
    // Before the nodes are connected. The I/O of a device can need too much time.
    for (operation, behavior) in [(Read, once()), (Track, never())] {
        let vm = vm_with(3).resource(Role::Source, 1, operation, behavior);
        let mut nodes = start(&vm);
        let error = nodes.source.error().await;
        assert_eq!(error.reason, MigrationErrorReason::ResourceUnavailable);
        assert_eq!(item_names(&error), [resource_name(1)]);
        runs_on_source(&vm, &mut nodes).await;
    }
}

/// The I/O of a disk can need much time. This is not a failure, but the VM can always continue on
/// the source, where the guest gets the results later.
#[async_test]
async fn source_does_not_have_to_wait_for_its_io(driver: DefaultDriver) {
    for (operation, by_client) in [(Flush, true), (Complete, true), (Complete, false)] {
        let blocked = Behavior::Block(Arc::new(Gate::default()));
        let vm = vm_with(3).resource(Role::Source, 1, operation, blocked);
        let mut nodes = Nodes::start_with(&vm, &vm, |source, destination| {
            source.step_timeout = Some(STEP_LIMIT);
            if !by_client {
                destination.step_timeout = Some(3 * STEP_LIMIT);
            }
        });
        while nodes.source.events.next().await.unwrap() != BlackoutStarted {}
        PolledTimer::new(&driver).sleep(2 * STEP_LIMIT).await;
        assert!(nodes.source.units.lock().running.iter().all(|runs| !runs));
        if by_client {
            nodes.source.cancel.cancel();
        }
        let error = nodes.source.error().await;
        let expected = match by_client {
            true => MigrationErrorReason::Cancelled,
            // The other node waits for the content of the VM.
            false => MigrationErrorReason::PeerTimeout,
        };
        assert_eq!(error.reason, expected);
        runs_on_source(&vm, &mut nodes).await;
    }
}

/// The size of a disk must not change while it moves.
#[async_test]
async fn changed_resource_ends_the_attempt() {
    let gate = Arc::new(Gate::default());
    let vm = vm_with(2).with(0, Operation::Save, Behavior::Block(gate.clone()));
    let vm = vm.resource(Role::Source, 1, Complete, Behavior::Block(gate.clone()));
    let mut nodes = Nodes::start(&vm);
    while !matches!(nodes.source.events.next().await, Some(BlackoutStarted)) {}
    vm.storage.change(1, |stored| stored.size = 1000);
    gate.open();
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::ReleaseFailed);
    assert_eq!(item_names(&error), [resource_name(1)]);
    assert!(error.to_string().contains("1000"), "{error}");
    runs_on_source(&vm, &mut nodes).await;
}

/// The guest must not run on any node if a part of its resources is missing.
#[async_test]
async fn source_waits_if_a_resource_cannot_return() {
    let fails = Arc::new(AtomicU32::new(2));
    // One resource is closed, and then another one fails.
    let gate = Arc::new(Gate::default());
    let vm = vm_with(3)
        .resource(Role::Source, 0, Acquire, Behavior::FailTimes(fails.clone()))
        .resource(Role::Source, 1, Release, Behavior::Block(gate.clone()));
    let mut nodes = Nodes::start(&vm);
    while vm.storage.owners()[0].is_some() {
        std::thread::yield_now();
    }
    nodes.source.cancel.cancel();
    while !nodes.source.inspect().await.contains("Recovering") {
        std::thread::yield_now();
    }
    gate.open();
    let events = nodes.source.transfer().await;
    let [
        ..,
        ReturnEnded(ReturnResult::Retryable(failure)),
        TransferEnded(TransferResult::Ended(error)),
    ] = events.as_slice()
    else {
        panic!("unexpected events: {events:?}");
    };
    // The reason of the attempt does not contain what is missing.
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    assert!(error.items.is_empty(), "{error}");
    assert_eq!(failure.reason, MigrationErrorReason::ResourceUnavailable);
    assert_eq!(item_names(failure), [resource_name(0)]);
    assert!(owned_by(&vm, None), "all of them are closed again");
    assert_eq!(nodes.source.returned().await, None);

    // The client repairs the resource.
    let error = nodes.source.resume().await.unwrap_err();
    assert_eq!(error.reason, MigrationErrorReason::ResourceUnavailable);
    assert_eq!(item_names(&error), [resource_name(0)]);
    assert!(owned_by(&vm, None));
    assert_eq!(fails.load(Ordering::Relaxed), 0);
    nodes.source.resume().await.unwrap();
    runs_on_source(&vm, &mut nodes).await;
}

/// The time limit of a step must not interrupt this. A second try would believe that the resource
/// is still open.
#[async_test]
async fn closing_again_can_take_long() {
    let fails = Behavior::FailTimes(Arc::new(AtomicU32::new(1)));
    let vm = vm_with(3)
        .resource(Role::Source, 0, Acquire, fails)
        // This ends the attempt, too.
        .resource(Role::Source, 1, Release, Behavior::Delay(2 * STEP_LIMIT));
    let mut nodes = start(&vm);
    let events = nodes.source.transfer().await;
    let retryable = |e: &_| matches!(e, ReturnEnded(ReturnResult::Retryable(_)));
    assert!(events.iter().any(retryable), "{events:?}");
    assert!(owned_by(&vm, None));
    nodes.source.resume().await.unwrap();
    runs_on_source(&vm, &mut nodes).await;
}

/// As before, but the client gives up.
#[async_test]
async fn source_ends_without_its_resources() {
    let vm = vm_with(2).resource(Role::Source, 0, Acquire, Behavior::Fail);
    let mut nodes = Nodes::start(&vm);
    nodes.source.transfer().await;
    nodes.destination.transfer().await;
    nodes.source.resume().await.unwrap_err();
    drop(nodes.source.owner.take());
    nodes.source.events().await;
    assert_eq!(nodes.source.units.lock().running, [false; 3]);
    assert!(owned_by(&vm, None));
}

/// A resource that cannot be opened leaves the decision to the client.
#[async_test]
async fn destination_cannot_open_a_resource() {
    let vm = vm_with(3).resource(Role::Destination, 1, Acquire, Behavior::Fail);
    let mut nodes = start(&vm);
    nodes.source.transfer().await;
    nodes.destination.transfer().await;
    let error = nodes.destination.resume().await.unwrap_err();
    assert_eq!(error.reason, MigrationErrorReason::ResourceUnavailable);
    assert_eq!(item_names(&error), [resource_name(1)]);
    // Now, the source can use them again.
    assert!(owned_by(&vm, None));
    assert!(!nodes.destination.can_start.load(Ordering::Relaxed));
    nodes.source.resume().await.unwrap();
    runs_on_source(&vm, &mut nodes).await;
}

/// Another process can still open a resource, although this node does not need it any more. The
/// client must not learn that the source can use it before this has ended.
#[async_test]
async fn destination_waits_for_a_resource_that_opens(driver: DefaultDriver) {
    for fails in [false, true] {
        let gate = Arc::new(Gate::default());
        let blocked = Behavior::Block(gate.clone());
        let mut vm = vm_with(3).resource(Role::Destination, 1, Acquire, blocked);
        if fails {
            vm = vm.resource(Role::Destination, 1, Acquire, Behavior::Fail);
        }
        let mut nodes = Nodes::start(&vm);
        nodes.source.transfer().await;
        nodes.destination.transfer().await;
        let client = nodes.destination.client.clone();
        let mut resume = Box::pin(client.call(Call::Resume, ()));
        let mut timer = PolledTimer::new(&driver);
        while !nodes.destination.inspect().await.contains("\"open\"") {
            timer.sleep(Duration::from_millis(5)).await;
        }
        // The client removes the VM.
        drop(nodes.destination.owner.take());
        timer.sleep(Duration::from_millis(100)).await;
        assert!((&mut resume).now_or_never().is_none());
        assert_eq!(vm.storage.owners()[0], Some(Role::Destination));
        assert!(nodes.destination.events.try_recv().is_err());
        gate.open();
        resume.await.unwrap().unwrap_err();
        assert!(owned_by(&vm, None));
        nodes.source.resume().await.unwrap();
        runs_on_source(&vm, &mut nodes).await;
    }
}

/// The destination reports a failure only when the source can use the resources.
#[async_test]
async fn destination_closes_its_resources_before_the_report() {
    let delay = Behavior::Delay(Duration::from_millis(50));
    let vm = vm_with(3)
        .with(1, Operation::Start, Behavior::Fail)
        // For example a write that a device has repeated.
        .resource(Role::Destination, 2, Complete, delay);
    let mut nodes = start(&vm);
    nodes.source.transfer().await;
    nodes.destination.transfer().await;
    nodes.destination.resume().await.unwrap_err();
    assert!(owned_by(&vm, None));
    nodes.destination.events().await;
    nodes.source.resume().await.unwrap_err();
}

/// The VM ends directly after a success. The attempt still closes the resources, so it must know
/// the I/O that the units leave.
#[async_test]
async fn vm_ends_before_the_attempt() {
    let vm = vm_with(2);
    let mut nodes = start(&vm);
    nodes.source.transfer().await;
    nodes.destination.transfer().await;
    // The attempt waits for an acknowledgement of its last message.
    for connection in 0..2 {
        nodes.faults.pause(connection);
    }
    let destination = &nodes.destination;
    let resume = destination.client.call(Call::Resume, ());
    let ended = (resource_name(1), MigrationPhase::MigrationEnded);
    while !destination.units.lock().phases.contains(&ended) {
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(nodes.destination.owner.take());
    resume.await.unwrap().unwrap_err();
    nodes.destination.events().await;
    assert!(owned_by(&vm, None));
}

/// If the I/O of the destination does not end, only the end of its process can end it.
#[async_test]
async fn destination_does_not_report_an_open_resource() {
    let never = Behavior::Block(Arc::new(Gate::default()));
    let vm = vm_with(2)
        .with(2, Operation::Start, Behavior::Fail)
        .resource(Role::Destination, 1, Complete, never);
    let mut nodes = start(&vm);
    nodes.destination.transfer().await;
    // The error is the reason, and the event says that something is still in use.
    let error = nodes.destination.resume().await.unwrap_err();
    assert_eq!(item_names(&error), [unit_name(2)], "{error}");
    let resource = |index, state| UnresolvedResource {
        name: resource_name(index),
        state,
    };
    assert_eq!(
        nodes.destination.events().await,
        [
            NotClosed(vec![resource(1, ResourceState::Closing)]),
            WorkerEnds {
                processors_ran: true
            }
        ]
    );
    assert_eq!(unusable(&nodes.destination).await, error);
    assert_eq!(vm.storage.owners(), [None, Some(Role::Destination)]);
}

/// An operation does not end after the VM was removed. Nobody may believe that everything is
/// closed.
#[async_test]
async fn destination_does_not_hide_an_operation_that_hangs(driver: DefaultDriver) {
    let never = || Behavior::Block(Arc::new(Gate::default()));
    let unit = unit_name(2);
    // The first resource is open.
    let [open, other] = [0, 1].map(resource_name);
    for (vm, activity, expected) in [
        (
            vm_with(2).with(2, Operation::Start, never()),
            format!("{unit}: \"start\""),
            vec![
                (&unit, ResourceState::Unknown),
                (&open, ResourceState::InUse),
                (&other, ResourceState::InUse),
            ],
        ),
        (
            vm_with(2).resource(Role::Destination, 1, Acquire, never()),
            format!("{other}: \"open\""),
            vec![
                (&open, ResourceState::InUse),
                (&other, ResourceState::Acquiring),
            ],
        ),
    ] {
        let mut nodes = start(&vm);
        nodes.destination.transfer().await;
        let resume = nodes.destination.client.call(Call::Resume, ());
        let mut timer = PolledTimer::new(&driver);
        while !nodes.destination.inspect().await.contains(&activity) {
            timer.sleep(Duration::from_millis(5)).await;
        }
        drop(nodes.destination.owner.take());
        let events = nodes.destination.events().await;
        let [.., NotClosed(unresolved), WorkerEnds { processors_ran }] = events.as_slice() else {
            panic!("unexpected events: {events:?}");
        };
        assert_eq!(*processors_ran, expected[0].0 == &unit);
        let mut states = unresolved
            .iter()
            .map(|r| (&r.name, r.state))
            .collect::<Vec<_>>();
        states.sort_by_key(|(name, _)| *name != &unit && *name != &open);
        assert_eq!(states, expected);
        resume.await.unwrap().unwrap_err();
    }
}

/// The destination repeats the I/O that was in progress when the VM stopped. It can change its
/// buffer after the memory was sent.
#[async_test]
async fn late_io_can_change_its_buffer() {
    const BUFFER: u64 = 2 * 4096 + 5;
    for change in [BUFFER, BUFFER + 8] {
        let gate = Arc::new(Gate::default());
        let vm = vm_with(2)
            .with(1, Operation::Save, Behavior::Block(gate.clone()))
            .with(1, Operation::Save, Behavior::Write(change))
            .resource(Role::Source, 1, Complete, Behavior::Block(gate.clone()))
            .resource(Role::Source, 1, Complete, Behavior::Write(BUFFER));
        let mut nodes = Nodes::start_with(&vm, &vm, |source, _| {
            source.verify_memory_checksums = true;
        });
        while nodes.source.events.next().await.unwrap() != FirstMemoryPassDone {}
        gate.open();
        let events = nodes.destination.transfer().await;
        let succeeded = events.last() == Some(&TransferEnded(TransferResult::Succeeded));
        // The checksums still find another change in the same page.
        assert_eq!(succeeded, change == BUFFER, "{events:?}");
    }
}

#[async_test]
async fn different_resources_are_not_compatible() {
    let source = vm_with(2);
    let destination = vm_with(3);
    let mut nodes = Nodes::start(&source);
    nodes.source.transfer().await;
    let mut nodes = Nodes::start_with(&source, &destination, |_, _| {});
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Incompatible);
    assert_eq!(item_names(&error), [resource_name(2)]);
}

/// A failure at any time leaves each resource on one node at most, and the client can always
/// continue the VM on one of them.
#[async_test]
async fn cancellation_at_any_time() {
    let mut delay = Duration::ZERO;
    loop {
        let mut nodes = Nodes::start(&vm_with(4));
        std::thread::sleep(delay);
        nodes.destination.cancel.cancel();
        let events = nodes.destination.transfer().await;
        let succeeded = events.last() == Some(&TransferEnded(TransferResult::Succeeded));
        if succeeded {
            nodes.destination.resume().await.unwrap();
            break;
        }
        let events = nodes.source.transfer().await;
        if events.contains(&OwnershipTransferReady) {
            nodes.source.resume().await.unwrap();
        }
        nodes.source.events().await;
        assert_eq!(nodes.source.returned().await, Some(true));
        delay += Duration::from_micros(200);
    }
}

fn with_preparation(vm: VmBuilder, on_failure: OnPhaseFailure, behavior: Behavior) -> VmBuilder {
    let phase = MigrationPhase::PrepareForBlackout;
    let phases = [phase, MigrationPhase::MigrationEnded];
    let phases = phases.map(|phase| PhaseContract {
        phase,
        limit: Duration::from_millis(100),
        on_failure,
    });
    let contract = MigrationContract {
        phases: phases.into(),
        ..vm.contract(1)
    };
    let mut vm = vm.with(1, Operation::Phase(phase), behavior);
    vm.contracts.push((1, contract));
    vm
}

fn without_limit(mut vm: VmBuilder) -> VmBuilder {
    for (_, contract) in &mut vm.contracts {
        for phase in &mut contract.phases {
            phase.limit = Duration::from_secs(1000);
        }
    }
    vm
}

fn phases(node: &Node, unit: usize) -> Vec<MigrationPhase> {
    let state = node.units.lock();
    let phases = state.phases.iter();
    let phases = phases.filter(|(name, _)| *name == unit_name(unit));
    phases.map(|&(_, phase)| phase).collect()
}

/// Only units with the phase in their contract learn of it, and only if the VM runs.
#[async_test]
async fn units_prepare_the_blackout() {
    for running in [true, false] {
        for max_passes in [0, 2] {
            let delay = Behavior::Delay(Duration::from_millis(20));
            let vm = VmBuilder {
                running,
                ..vm_with(1)
            };
            let vm = with_preparation(vm, OnPhaseFailure::Abort, delay);
            let mut nodes = Nodes::start_with(&vm, &vm, |source, _| {
                source.readiness.max_passes = max_passes;
            });
            nodes.destination.resume().await.unwrap();
            nodes.source.transfer().await;
            let expected = [MigrationPhase::PrepareForBlackout];
            assert_eq!(phases(&nodes.source, 1), expected[..usize::from(running)]);
            assert_eq!(phases(&nodes.source, 0), []);
            // No effect of the preparation moves to the destination.
            nodes.destination.events().await;
            let expected = [MigrationPhase::MigrationEnded];
            assert_eq!(phases(&nodes.destination, 1), expected);
        }
    }
}

/// As long as a unit is not prepared, the source does not send the same few pages all the time.
/// It stops the VM as soon as the unit is prepared.
#[async_test]
async fn passes_wait_for_the_preparation() {
    const PREPARATION: Duration = Duration::from_millis(550);
    let vm = with_preparation(
        vm_with(0),
        OnPhaseFailure::Abort,
        Behavior::Delay(PREPARATION),
    );
    let vm = without_limit(vm);
    // The second pass starts when the unit is prepared, but only if the client allows it.
    for (max_passes, passes) in [(10, 2), (1, 1)] {
        let mut nodes = Nodes::start_with(&vm, &vm, |source, _| {
            source.readiness.max_passes = max_passes;
        });
        let start = Instant::now();
        nodes.destination.resume().await.unwrap();
        assert!(start.elapsed() >= PREPARATION);
        let timeline = nodes.source.inspect().await;
        let count = timeline.matches("memory pass").count();
        assert_eq!(count, passes, "{timeline}");
        nodes.source.transfer().await;
    }
}

/// The unit decides whether the VM can stop without its preparation.
#[async_test]
async fn preparation_that_fails() {
    let never = || Behavior::Block(Arc::new(Gate::default()));
    for behavior in [Behavior::Fail, never()] {
        let vm = with_preparation(vm_with(1), OnPhaseFailure::Continue, behavior.clone());
        let nodes = Nodes::start(&vm);
        nodes.destination.resume().await.unwrap();

        let vm = with_preparation(vm_with(1), OnPhaseFailure::Abort, behavior.clone());
        let mut nodes = Nodes::start(&vm);
        let events = nodes.source.transfer().await;
        let Some(TransferEnded(TransferResult::Ended(error))) = events.last() else {
            panic!("unexpected events: {events:?}");
        };
        assert_eq!(error.reason, MigrationErrorReason::PreparationTimeout);
        assert_eq!(item_names(error), [unit_name(1)]);
        assert!(!events.contains(&BlackoutStarted), "the VM never stopped");
        runs_on_source(&vm, &mut nodes).await;
        // The unit undoes what it did.
        let expected = [
            MigrationPhase::PrepareForBlackout,
            MigrationPhase::MigrationEnded,
        ];
        assert_eq!(phases(&nodes.source, 1), expected);
    }
}

#[async_test]
async fn cancellation_during_the_preparation() {
    let never = Behavior::Block(Arc::new(Gate::default()));
    let vm = with_preparation(vm_with(1), OnPhaseFailure::Continue, never);
    let vm = without_limit(vm);
    let mut nodes = Nodes::start(&vm);
    while phases(&nodes.source, 1).is_empty() {
        std::thread::yield_now();
    }
    nodes.source.cancel.cancel();
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Cancelled);
    runs_on_source(&vm, &mut nodes).await;
}

/// A client can find out which resource needs so much time.
#[async_test]
async fn inspect_shows_the_resources() {
    let gate = Arc::new(Gate::default());
    let vm = vm_with(1).resource(Role::Source, 0, Complete, Behavior::Block(gate.clone()));
    let nodes = Nodes::start(&vm);
    let expected = format!("{}: \"finish the I/O of\"", resource_name(0));
    while !nodes.source.inspect().await.contains(&expected) {
        std::thread::yield_now();
    }
    gate.open();
    nodes.destination.resume().await.unwrap();
}
