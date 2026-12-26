// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends the memory while the VM runs.

use super::*;
use openvmm_defs::migration::NotReadyAction;
use std::collections::HashSet;
use test_with_tracing::test;

const GIB: u64 = 1 << 30;

/// A VM whose memory has parts in four blocks. Three ranges are in the same block,
/// and two of them are adjacent.
fn vm() -> VmBuilder {
    const SIZE: u64 = 3 * 1024 * 1024;
    let ram = [
        0..SIZE,
        GIB..GIB + SIZE + 0x3000,
        GIB + SIZE + 0x3000..GIB + 2 * SIZE,
        GIB + 3 * SIZE..GIB + 4 * SIZE,
        2 * GIB..2 * GIB + SIZE,
        3 * GIB..3 * GIB + SIZE,
    ];
    VmBuilder {
        ram: ram.map(MemoryRange::new).into(),
        ..Default::default()
    }
}

fn policy() -> ReadinessPolicy {
    ReadinessPolicy {
        target_transfer: Duration::from_millis(50),
        ..Default::default()
    }
}

/// `prepare` can change what the memory of the source does.
fn start(
    vm: &VmBuilder,
    policy: ReadinessPolicy,
    walkers: u32,
    prepare: impl FnOnce(&TestMemory),
) -> Nodes {
    Nodes::start_prepared(vm, vm, prepare, |source, _| {
        source.readiness = policy;
        source.memory_walkers = walkers;
    })
}

/// Waits until the tracking of the source is in a state.
async fn wait_for(nodes: &Nodes, condition: impl Fn(&memory::State) -> bool) {
    while !condition(&nodes.source.memory.state()) {
        sleep(1).await;
    }
}

async fn sleep(ms: u64) {
    CancelContext::new()
        .with_timeout(Duration::from_millis(ms))
        .cancelled()
        .await;
}

fn check_memory(nodes: &Nodes) {
    let [source, destination] = [&nodes.source, &nodes.destination].map(|n| n.memory.content());
    let mut pages = nodes
        .source
        .memory
        .pages()
        .zip(source.iter().zip(&destination));
    let different = pages.find(|(_, (source, destination))| source != destination);
    assert_eq!(different, None);
}

/// A guest that changes memory until its processors stop.
pub fn run_guest(nodes: &Nodes) -> std::thread::JoinHandle<u64> {
    let (memory, units) = (nodes.source.memory.clone(), nodes.source.units.clone());
    std::thread::spawn(move || {
        let pages = memory.pages().collect::<Vec<_>>();
        let mut writes = 0;
        loop {
            // The processors cannot stop during a write.
            let state = units.lock();
            if !state.running.last().unwrap() {
                return writes;
            }
            let index = writes as usize * 101 % pages.len();
            memory.write(pages[index] * 4096, writes << 32);
            drop(state);
            writes += 1;
            std::thread::sleep(Duration::from_micros(20));
        }
    })
}

#[async_test]
async fn vm_moves_while_it_runs() {
    // More walkers than blocks do not help.
    for (walkers, threads) in [(1, 1), (2, 2), (4, 4), (8, 4)] {
        let mut nodes = start(&vm(), policy(), walkers, |_| {});
        let guest = run_guest(&nodes);
        nodes.destination.resume().await.unwrap();
        nodes.destination.events().await;
        assert!(guest.join().unwrap() > 0);
        let mut events = nodes.source.transfer().await;
        check_memory(&nodes);
        events.retain(|event| *event != Progress);
        assert_eq!(
            events[..4],
            [
                SetupDone,
                MemoryTransferStarted,
                FirstMemoryPassDone,
                BlackoutStarted,
            ]
        );
        {
            let state = nodes.source.memory.state();
            assert!(state.changed.is_some());
            // All passes use the same threads, also the final one.
            assert!(state.threads.len() >= 2);
            let all = state.threads.iter().flatten().collect::<HashSet<_>>();
            assert!((1..=threads).contains(&all.len()));
            assert!(*state.rest.last().unwrap() < state.rest[0] / 2);
        }
        // The client stops the source, which waits for the end of the tracking.
        drop(nodes.source.owner.take());
        nodes.source.events().await;
        assert!(nodes.source.memory.state().changed.is_none());
    }
}

#[async_test]
async fn paused_vm_needs_one_pass() {
    let mut nodes = start(
        &VmBuilder {
            running: false,
            ..vm()
        },
        policy(),
        2,
        |_| {},
    );
    nodes.destination.resume().await.unwrap();
    nodes.destination.events().await;
    nodes.source.transfer().await;
    check_memory(&nodes);
    let all = nodes.source.memory.pages().count();
    assert_eq!(nodes.source.memory.state().rest, [all, 0]);
}

/// The guest changes a part of the memory again directly after it was sent.
fn change_too_fast(memory: &TestMemory) {
    memory.state().rewritten = memory.pages().take(700).collect();
}

/// The target is so short that it cannot be reached.
fn impossible(max_passes: u32, not_ready_action: NotReadyAction) -> ReadinessPolicy {
    ReadinessPolicy {
        target_transfer: Duration::from_nanos(1),
        max_passes,
        not_ready_action,
        ..Default::default()
    }
}

#[async_test]
async fn vm_stops_if_the_target_cannot_be_reached() {
    // The first two passes make progress.
    for (max_passes, expected) in [(3, 3), (10, 4)] {
        let policy = impossible(max_passes, NotReadyAction::StartBlackout);
        let mut nodes = start(&vm(), policy, 2, change_too_fast);
        nodes.destination.resume().await.unwrap();
        nodes.destination.events().await;
        nodes.source.transfer().await;
        check_memory(&nodes);
        let state = nodes.source.memory.state();
        let all = nodes.source.memory.pages().count();
        assert_eq!(state.rest[0], all);
        assert_eq!(state.rest[1..], vec![700; expected]);
    }
}

#[async_test]
async fn vm_continues_if_the_target_cannot_be_reached() {
    let policy = impossible(3, NotReadyAction::Abort);
    let mut nodes = start(&vm(), policy, 2, change_too_fast);
    let events = nodes.source.events().await;
    assert!(!events.contains(&BlackoutStarted));
    assert_eq!(events.last(), Some(&AttemptEnded));
    let Some(TransferEnded(TransferResult::Ended(error))) = events.iter().rev().nth(1) else {
        panic!("unexpected events: {events:?}")
    };
    assert_eq!(error.reason, MigrationErrorReason::NotConverged);
    let items = &error.items;
    assert!(items[0].error.contains("the largest number of passes"));
    assert_eq!(items[1], Item::new("passes", 3));
    assert_eq!(items[2], Item::new("remaining memory", "3 MiB"));
    // The units never stopped, and the tracking is off.
    assert_eq!(nodes.source.returned().await, Some(true));
    let log = nodes.source.units.lock().log.clone();
    assert!(
        log.iter()
            .all(|&(_, operation)| operation == Operation::Start)
    );
    assert!(nodes.source.memory.state().changed.is_none());
    let error = nodes.destination.error().await;
    assert_eq!(error.reason, MigrationErrorReason::NotConverged);
}

/// The hypervisor only knows in which ranges the memory changed. The passes show how
/// many pages of them did.
#[async_test]
async fn estimate_learns_from_the_passes() {
    let policy = impossible(3, NotReadyAction::Abort);
    let mut nodes = start(&vm(), policy, 2, |memory| {
        change_too_fast(memory);
        memory.state().only_ranges = true;
    });
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::NotConverged);
    // 700 pages in two ranges, which have 4 MiB.
    assert_eq!(error.items[2], Item::new("remaining memory", "about 3 MiB"));
}

/// The time limit ends the running pass, or the first one before it sends
/// anything.
#[async_test]
async fn time_limit_ends_the_pass() {
    let policy = ReadinessPolicy {
        max_brownout: Some(Duration::from_millis(100)),
        ..impossible(1_000_000, NotReadyAction::StartBlackout)
    };
    for blocks in [false, true] {
        let gate = Arc::new(Gate::default());
        let mut nodes = start(&vm(), policy, 2, |memory| {
            memory.state().start = blocks.then(|| gate.clone());
        });
        let guest = run_guest(&nodes);
        if blocks {
            wait_for(&nodes, |state| state.is_starting).await;
            sleep(200).await;
            gate.open();
        }
        nodes.destination.resume().await.unwrap();
        nodes.destination.events().await;
        guest.join().unwrap();
        nodes.source.transfer().await;
        check_memory(&nodes);
        if blocks {
            let state = nodes.source.memory.state();
            let all = nodes.source.memory.pages().count();
            assert_eq!(state.rest, [all, all]);
        }
    }
}

/// The VM continues without the client, and the tracking is off at the end of the
/// attempt.
#[async_test]
async fn vm_continues_after_a_failure_of_a_pass() {
    let is_off = async |nodes: &mut Nodes, reason| {
        let events = nodes.source.events().await;
        assert!(!events.contains(&BlackoutStarted), "{events:?}");
        let error = events.iter().find_map(|event| match event {
            TransferEnded(TransferResult::Ended(error)) => Some(error.reason),
            _ => None,
        });
        assert_eq!(error, Some(reason));
        assert_eq!(nodes.source.returned().await, Some(true));
        assert!(nodes.source.memory.state().changed.is_none());
    };
    // The tracking does not start, or a query fails in the first pass or later.
    for fails_after in [0, 1, 3, 7] {
        let policy = impossible(1000, NotReadyAction::StartBlackout);
        let mut nodes = start(&vm(), policy, 2, |memory| {
            change_too_fast(memory);
            memory.state().fails_after = Some(fails_after);
        });
        let reason = match fails_after {
            0 => MigrationErrorReason::UnsupportedVm,
            _ => MigrationErrorReason::Internal,
        };
        is_off(&mut nodes, reason).await;
        assert_eq!(nodes.destination.error().await.reason, reason);
    }

    // The client cancels while the tracking starts, which nobody can interrupt.
    let gate = Arc::new(Gate::default());
    let mut nodes = start(&vm(), policy(), 2, |memory| {
        memory.state().start = Some(gate.clone());
    });
    wait_for(&nodes, |state| state.is_starting).await;
    nodes.source.cancel.cancel();
    let events = nodes.source.transfer().await;
    assert!(!events.contains(&MemoryTransferStarted));
    let end = nodes.source.events.next();
    let early = CancelContext::new()
        .with_timeout(Duration::from_millis(50))
        .until_cancelled(end)
        .await;
    assert!(early.is_err(), "{early:?}");
    gate.open();
    assert_eq!(nodes.source.events().await, [AttemptEnded]);
    let state = nodes.source.memory.state();
    assert_eq!((state.starts, state.changed.is_none()), (1, true));
}

/// The attempt ends when nothing uses the memory of the VM any more.
#[async_test]
async fn vm_is_removed_while_the_tracking_starts() {
    let gate = Arc::new(Gate::default());
    let mut nodes = start(&vm(), policy(), 2, |memory| {
        memory.state().start = Some(gate.clone());
    });
    wait_for(&nodes, |state| state.is_starting).await;
    drop(nodes.source.owner.take());
    let events = nodes.source.events().await;
    assert!(
        matches!(events.last(), Some(AttemptEnded | WorkerEnds { .. })),
        "{events:?}"
    );
    let state = nodes.source.memory.state();
    assert_eq!((state.starts, state.changed.is_none()), (1, true));
}

#[async_test]
async fn vm_continues_after_an_interrupted_pass() {
    let endless = ReadinessPolicy {
        max_passes: u32::MAX,
        ..impossible(0, NotReadyAction::StartBlackout)
    };
    for lost in [false, true] {
        let gate = Arc::new(Gate::default());
        let mut nodes = start(&vm(), endless, 2, |memory| {
            memory.state().start = Some(gate.clone());
        });
        // Without the guest, the third pass without progress would be the last one.
        let guest = run_guest(&nodes);
        gate.open();
        wait_for(&nodes, |state| state.rest.len() >= 2).await;
        if lost {
            nodes.faults.disconnect(0);
        } else {
            nodes.source.cancel.cancel();
        }
        let events = nodes.source.events().await;
        assert_eq!(events.last(), Some(&AttemptEnded));
        assert_eq!(nodes.source.returned().await, Some(true));
        assert!(nodes.source.memory.state().changed.is_none());
        nodes.source.units.lock().running.fill(false);
        guest.join().unwrap();
    }
}
