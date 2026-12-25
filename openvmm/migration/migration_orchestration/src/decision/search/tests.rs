// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Explores the cores in different environments.

use super::explore;
use super::world::Failure;
use super::world::Limits;
use super::world::Memory;
use super::world::Mistake;
use super::world::Pair;
use super::world::Setup;
use super::world::take_rows;
use std::collections::BTreeSet;
use test_with_tracing::test;

const SETUPS: [Setup; 3] = [Setup::Equal, Setup::DifferentVms, Setup::DifferentBuilds];

fn explore_all(limits: &Limits) {
    explore_setups(&SETUPS, limits);
}

fn explore_setups(setups: &[Setup], limits: &Limits) {
    let start = setups.iter().map(|&setup| Pair::new(setup, limits, None));
    let states = explore(start).unwrap();
    tracing::info!(?setups, ?limits, states, "explored");
}

/// The nodes always match. Different nodes only matter during the setup, and
/// other tests cover them.
fn explore_equal(limits: &Limits) {
    explore_setups(&SETUPS[..1], limits);
}

/// The transitions of the cores on this thread, in the form of [`EXPECTED`].
fn transitions() -> BTreeSet<String> {
    let rows = take_rows().into_iter();
    rows.map(|(node, state, event, next)| format!("{node} {state} {event} {next}"))
        .collect()
}

#[test]
fn nothing_else_happens() {
    for paused in [false, true] {
        explore_all(&Limits {
            paused,
            ..Limits::NONE
        });
    }
}

#[test]
fn one_failure() {
    explore_all(&Limits {
        failures: 1,
        loses_reports: true,
        client_can_stop: true,
        halts: true,
        ..Limits::NONE
    });
}

#[test]
fn one_failure_of_a_paused_vm() {
    explore_all(&Limits {
        failures: 1,
        loses_reports: true,
        client_can_stop: true,
        paused: true,
        ..Limits::NONE
    });
}

/// Defines one test for each combination of failures, because all combinations
/// together take too long.
macro_rules! failure_tests {
    ($check:ident, $($name:ident: [$($kind:ident),*],)*) => {
        $(#[test]
        fn $name() {
            $check(&[$(Failure::$kind),*]);
        })*
    };
}

fn two_failures(kinds: &'static [Failure]) {
    explore_equal(&Limits {
        failures: 2,
        kinds,
        loses_reports: true,
        ..Limits::NONE
    });
}

failure_tests! {
    two_failures,
    failed_connection_and_transfer: [Connection, Transfer],
    failed_connection_and_unit: [Connection, Unit],
    failed_connection_and_worker: [Connection, Worker],
    failed_transfer_and_unit: [Transfer, Unit],
    failed_transfer_and_worker: [Transfer, Worker],
    failed_unit_and_worker: [Unit, Worker],
}

#[test]
fn cancellation() {
    explore_all(&Limits {
        cancellations: 1,
        client_can_stop: true,
        halts: true,
        ..Limits::NONE
    });
}

fn cancellation_and_failure(kinds: &'static [Failure]) {
    explore_equal(&Limits {
        failures: 1,
        kinds,
        cancellations: 1,
        loses_reports: true,
        ..Limits::NONE
    });
}

failure_tests! {
    cancellation_and_failure,
    cancellation_and_failed_connection: [Connection],
    cancellation_and_failed_transfer: [Transfer],
    cancellation_and_failed_unit: [Unit],
    cancellation_and_failed_worker: [Worker],
}

/// A client can remove a VM at any time.
#[test]
fn removed_vm() {
    explore_all(&Limits {
        teardowns: 1,
        client_can_stop: true,
        halts: true,
        ..Limits::NONE
    });
}

fn removed_vm_and_failure(kinds: &'static [Failure]) {
    explore_equal(&Limits {
        failures: 1,
        kinds,
        teardowns: 1,
        ..Limits::NONE
    });
}

failure_tests! {
    removed_vm_and_failure,
    removed_vm_and_failed_connection: [Connection],
    removed_vm_and_failed_transfer: [Transfer],
    removed_vm_and_failed_unit: [Unit],
    removed_vm_and_failed_worker: [Worker],
}

/// The VM runs while its memory is sent.
const PASSES: Limits = Limits {
    memory: Memory::Passes,
    can_give_up: true,
    ..Limits::NONE
};

/// The units also need a preparation.
const PREPARED_PASSES: Limits = Limits {
    preparation: true,
    time_limit: true,
    ..PASSES
};

#[test]
fn passes_without_a_failure() {
    for paused in [false, true] {
        for memory in [Memory::Once, Memory::Passes] {
            explore_equal(&Limits {
                paused,
                memory,
                ..PREPARED_PASSES
            });
        }
    }
}

fn passes_and_failure(kinds: &'static [Failure]) {
    explore_equal(&Limits {
        failures: 1,
        kinds,
        halts: true,
        ..PASSES
    });
}

failure_tests! {
    passes_and_failure,
    passes_and_failed_connection: [Connection],
    passes_and_failed_transfer: [Transfer],
    passes_and_failed_unit: [Unit],
    passes_and_failed_worker: [Worker],
}

#[test]
fn passes_and_cancellation() {
    explore_equal(&Limits {
        cancellations: 1,
        client_can_stop: true,
        ..PASSES
    });
}

#[test]
fn passes_and_removed_vm() {
    explore_equal(&Limits {
        teardowns: 1,
        ..PASSES
    });
}

#[test]
fn mistakes_of_the_passes_are_found() {
    for (mistake, failures) in [
        (Mistake::LeavesTheTracking, 1),
        (Mistake::SendsMemoryEarly, 0),
    ] {
        let limits = Limits { failures, ..PASSES };
        let result = explore([Pair::new(Setup::Equal, &limits, Some(mistake))]);
        let violation = result.expect_err(&format!("{mistake:?} is not found"));
        tracing::info!(?mistake, ?violation, "found");
    }
}

#[test]
fn each_mistake_is_found() {
    for (mistake, failures, halts, loses_reports) in [
        (Mistake::ContinuesWhenReady, 1, false, false),
        (Mistake::AttachesEarly, 0, false, false),
        (Mistake::IgnoresClient, 0, false, false),
        (Mistake::IgnoresGuest, 0, true, false),
        (Mistake::RestoresEarly, 0, false, false),
        (Mistake::UndoesEarly, 1, false, false),
        (Mistake::StartsWithoutAcknowledgement, 1, false, true),
        (Mistake::HidesWhetherTheVmRan, 1, false, false),
        (Mistake::ClientIgnoresTheDestination, 0, false, false),
    ] {
        let limits = Limits {
            failures,
            loses_reports,
            halts,
            ..Limits::NONE
        };
        let result = explore([Pair::new(Setup::Equal, &limits, Some(mistake))]);
        let violation = result.expect_err(&format!("{mistake:?} is not found"));
        tracing::info!(?mistake, ?violation, "found");
    }
}

/// The events that can happen in each state are the ones that were checked with
/// a formal specification. A new combination needs a decision.
#[test]
fn transitions_are_the_specified_ones() {
    let any_setup = [
        // No combination of these adds a transition.
        Limits {
            failures: 1,
            kinds: &[Failure::Transfer, Failure::Unit],
            halts: true,
            ..Limits::NONE
        },
        Limits {
            failures: 1,
            kinds: &[Failure::Worker],
            ..Limits::NONE
        },
        Limits {
            cancellations: 1,
            client_can_stop: true,
            ..Limits::NONE
        },
        Limits {
            paused: true,
            ..Limits::NONE
        },
    ];
    let same_setup = [
        Limits {
            failures: 1,
            kinds: &[Failure::Transfer],
            halts: true,
            ..PASSES
        },
        Limits {
            cancellations: 1,
            ..PREPARED_PASSES
        },
        Limits {
            memory: Memory::Once,
            ..PREPARED_PASSES
        },
    ];
    let actual = std::thread::scope(|scope| {
        let any_setup = any_setup.iter().map(|limits| (&SETUPS[..], limits));
        let same_setup = same_setup.iter().map(|limits| (&SETUPS[..1], limits));
        let threads = any_setup.chain(same_setup).map(|(setups, limits)| {
            scope.spawn(move || {
                explore_setups(setups, limits);
                transitions()
            })
        });
        let threads = threads.collect::<Vec<_>>().into_iter();
        threads.flat_map(|thread| thread.join().unwrap()).collect()
    });
    let expected = expected_transitions();
    let list = |a: &BTreeSet<String>, b: &BTreeSet<String>| {
        a.difference(b).cloned().collect::<Vec<_>>().join("\n")
    };
    assert_eq!(
        actual,
        expected,
        "\nnew:\n{}\nmissing:\n{}",
        list(&actual, &expected),
        list(&expected, &actual)
    );
}

/// Each line contains the node, the state, the event, and the new state. `=`
/// means that the state does not change.
const EXPECTED: &str = "
source Protocol Reply{complete:true} Compare
source Protocol Reply{complete:false} Recovering
source Compare Comparison{equal:true} Open
source Compare Comparison{equal:false} Recovering
source Open ChannelsOpen Brownout
source Open ChannelsOpen Blackout
source Brownout PassFits =
source Brownout PassFits Blackout
source Brownout PassAbove =
source Brownout PassAbove Blackout
source Brownout PassTooLong =
source Brownout PassTooLong Recovering
source Brownout LimitReached =
source Brownout Prepared =
source Brownout Prepared Blackout
source Blackout AllStopped =
source Blackout NoGuestEvent =
source Blackout AllSaved =
source Blackout AllReleased Ready
source Ready RestoreComplete Waiting
source Waiting BlackoutEnded =
source Waiting Resume Returning
source Returning AllReturned Cleanup
source Recovering AllReturned Cleanup
source Cleanup CleanedUp Ended

destination Protocol Offer{complete:true} Compare
destination Protocol Offer{complete:false} Ended
destination Compare Description{equal:true} Select
destination Compare Description{equal:false} Ended
destination Select Selection Open
destination Open ChannelsOpen Transfer
destination Open OwnershipTransferReady =
destination Transfer OwnershipTransferReady =
destination Transfer MemoryComplete =
destination Transfer AllRestored =
destination Transfer AllAttached =
destination Transfer AllAttached Running
destination Transfer Acknowledged Running
destination Running AllStarted =
destination Running Completed Ended
destination Transfer UnitFailed Ended
destination Transfer UnitTimeout Ended
destination Running UnitFailed Ended
destination Running UnitTimeout =
";

/// The states and the events of each group that can occur together.
const EXPECTED_GROUPS: &[(&str, &[&str], &[&str], &str)] = &[
    (
        "source",
        &["Protocol", "Compare", "Open", "Brownout", "Blackout"],
        &["Failed", "Cancelled", "Halted"],
        "Recovering",
    ),
    ("source", &["Ready"], &["Failed", "Cancelled"], "Waiting"),
    (
        "source",
        &["Waiting", "Returning", "Recovering", "Cleanup"],
        &["Failed", "Cancelled"],
        "=",
    ),
    (
        "source",
        &["Returning", "Recovering", "Cleanup"],
        &["Halted"],
        "=",
    ),
    (
        "source",
        &["Recovering", "Cleanup"],
        &["ChannelsOpen", "NoGuestEvent"],
        "=",
    ),
    (
        "source",
        &["Recovering", "Cleanup"],
        &["PassFits", "PassAbove", "PassTooLong", "Prepared"],
        "=",
    ),
    (
        "source",
        &[
            "Blackout",
            "Ready",
            "Waiting",
            "Returning",
            "Recovering",
            "Cleanup",
        ],
        &["LimitReached"],
        "=",
    ),
    // The reports of the units arrive in their order, so they always precede the
    // last one.
    (
        "source",
        &["Recovering"],
        &["AllStopped", "AllSaved", "AllReleased"],
        "=",
    ),
    // The client ends the VM. The specification does not contain this event,
    // because it ends the node there.
    ("source", &["Waiting"], &["VmGone"], "Recovering"),
    (
        "source",
        &["Recovering", "Cleanup"],
        &["BlackoutEnded"],
        "=",
    ),
    ("destination", &["Transfer"], &["VmGone"], "Ended"),
    (
        "destination",
        &["Protocol", "Compare", "Select", "Open", "Transfer"],
        &["Failed", "Cancelled"],
        "Ended",
    ),
    (
        "destination",
        &["Protocol", "Compare", "Select", "Open", "Transfer"],
        &["Resume"],
        "=",
    ),
    (
        "destination",
        &["Transfer", "Running"],
        &["Failed", "Cancelled"],
        "=",
    ),
];

fn expected_transitions() -> BTreeSet<String> {
    let row = |node: &str, state: &str, event: &str, next: &str| {
        let event = event
            .replace('{', " { ")
            .replace(':', ": ")
            .replace('}', " }");
        let next = if next == "=" { state } else { next };
        format!("{node} {state} {event} {next}")
    };
    let single = EXPECTED
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            let [node, state, event, next] = line.split(' ').collect::<Vec<_>>()[..] else {
                panic!("invalid line: {line}");
            };
            row(node, state, event, next)
        });
    let groups = EXPECTED_GROUPS
        .iter()
        .flat_map(|(node, states, events, next)| {
            states.iter().flat_map(move |state| {
                events
                    .iter()
                    .map(move |event| row(node, state, event, next))
            })
        });
    single.chain(groups).collect()
}
