// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Units that keep their contract, and units that do not.

use super::*;
use test_with_tracing::test;
use vmcore::migration::MigrationContract;

fn with_contract(unit: usize, contract: MigrationContract) -> VmBuilder {
    VmBuilder {
        contracts: vec![(unit, contract)],
        ..Default::default()
    }
}

fn limited(max_state_size: u64) -> MigrationContract {
    MigrationContract {
        max_state_size,
        ..MigrationContract::saved()
    }
}

/// Otherwise, the destination would continue without a part of the state.
#[async_test]
async fn wrong_contract_ends_the_attempt() {
    let size = unit_state(2).unwrap().len() as u64;
    for (unit, contract, text) in [
        (
            2,
            MigrationContract::stateless(),
            "the unit has a saved state, although it must have none".to_owned(),
        ),
        (
            3,
            MigrationContract::saved(),
            "the unit has no saved state, although it must have one".to_owned(),
        ),
        (
            2,
            limited(size - 1),
            format!(
                "the saved state has {size} bytes, more than the limit of {} bytes",
                size - 1
            ),
        ),
    ] {
        let vm = VmBuilder {
            units: vec![vec![]; 4],
            ..with_contract(unit, contract)
        };
        let mut nodes = Nodes::start(&vm);
        let error = nodes.source.error().await;
        assert_eq!(error.reason, MigrationErrorReason::SaveFailed);
        assert_eq!(error.items, [Item::new(unit_name(unit), text)]);
        assert_eq!(nodes.source.returned().await, Some(true));
    }
}

/// The VM runs until both nodes know that the destination can restore each state.
#[async_test]
async fn different_contracts_are_found_before_the_vm_stops() {
    let source = VmBuilder::default();
    let destination = with_contract(1, limited(1000));
    let mut nodes = Nodes::start_with(&source, &destination, |_, _| {});
    let error = nodes.source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Incompatible);
    let [item] = error.items.as_slice() else {
        panic!("{error:?}");
    };
    assert_eq!(item.name, unit_name(1));
    assert_eq!(item.actual.as_deref(), Some("1000 bytes"));
    assert_eq!(nodes.source.returned().await, Some(true));
    let log = &nodes.source.units.lock().log;
    let mut operations = log.iter().map(|&(_, operation)| operation);
    assert!(operations.all(|operation| operation == Operation::Start));
}

/// Connects a source that the test controls. Returns the destination, and the channels for
/// the content.
async fn connect_source(driver: &impl Spawn, vm: &VmBuilder) -> (Node, Peer, DataChannels) {
    let (destination, peer) = start_one(driver, Role::Destination, vm, |_| {});
    let settings = peer.start.request.settings.clone();
    let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
    let (described, _) = vm.build(Role::Source, &vm.memory());
    let description = VmDescription::new(&described, settings, Vec::new());
    let Peer { session, channels } = &mut peer;
    let data = set_up_as_source(session, channels, description).await;
    (destination, peer, data.unwrap())
}

async fn send_state(peer: &Peer, unit: Channel, state: &[u8]) {
    let (sender, _receiver) = unit.split();
    let mut message = encode_header(MessageType::STATE_UNIT_DATA, StateUnitData {});
    message.extend(state);
    send_raw(&peer.session, &sender, &message).await.unwrap();
    // The other node can already have ended the attempt.
    let _ = peer.session.step("state", sender.finish()).await;
}

/// A unit that does not use the memory shortens the critical path.
#[async_test]
async fn only_units_that_use_memory_wait_for_it(driver: DefaultDriver) {
    let vm = VmBuilder {
        units: vec![vec![]; 2],
        ..with_contract(0, MigrationContract::saved_without_memory())
    };
    let (_thread, nodes) = DefaultPool::spawn_on_thread("nodes");
    let (destination, peer, data) = connect_source(&nodes, &vm).await;
    // The memory never arrives.
    for (index, unit) in data.units.into_iter().enumerate() {
        send_state(&peer, unit, &unit_state(index).unwrap()).await;
    }
    let mut timer = PolledTimer::new(&driver);
    let started = Instant::now();
    while !destination.units.lock().restored[0] {
        assert!(started.elapsed() < Duration::from_secs(5));
        timer.sleep(Duration::from_millis(1)).await;
    }
    timer.sleep(Duration::from_millis(50)).await;
    assert_eq!(destination.units.lock().restored, [true, false]);
}

/// The limit is the one of this node, because it does not trust the source.
#[async_test]
async fn state_of_a_unit_is_limited() {
    let vm = VmBuilder {
        units: vec![vec![]; 2],
        ..with_contract(1, limited(10))
    };
    let (_thread, nodes) = DefaultPool::spawn_on_thread("nodes");
    let (mut destination, peer, data) = connect_source(&nodes, &vm).await;
    let unit = data.units.into_iter().nth(1).unwrap();
    send_state(&peer, unit, &[0; 11]).await;
    let error = destination.error().await;
    assert_eq!(error.reason, MigrationErrorReason::ProtocolViolation);
    let text = "more than 10 bytes of this unit arrived";
    assert_eq!(error.items, [Item::new("unit/1", text)]);
}
