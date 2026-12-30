// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The messages of the other node are valid, but it sends them at the wrong time, too
//! often, or with too much content.

use super::*;
use crate::protocol::Comparison;
use crate::protocol::DestinationBlackoutEnded;
use test_with_tracing::test;

/// Starts a source, and completes the setup with it.
async fn connect_to_source(driver: &impl Spawn, vm: &VmBuilder) -> (Node, Peer, DataChannels) {
    let (source, peer) = start_one(driver, Role::Source, vm, |_| {});
    let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
    let data = set_up_as_destination(&peer.session, &mut peer.channels);
    let data = data.await.unwrap();
    (source, peer, data)
}

/// Runs the VM on the source again after it had given up the VM.
async fn return_to_source(source: &mut Node) {
    source.resume().await.unwrap();
    assert_eq!(source.returned().await, Some(true));
    assert_eq!(source.events().await.last(), Some(&AttemptEnded));
    assert!(source.memory.state().changed.is_none());
}

/// The destination says that it has restored the VM, but the source still sends the
/// memory. The threads still use it when the client continues the VM.
#[async_test]
async fn vm_cannot_be_restored_without_its_memory() {
    // More than the source sends without an acknowledgement.
    let vm = VmBuilder {
        ram: vec![MemoryRange::new(0..64 << 20)],
        ..Default::default()
    };
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (mut source, mut peer, data) = connect_to_source(&driver, &vm).await;
    let units = data.units.into_iter().map(drain);
    let _units = driver.spawn("units", async { futures::future::join_all(units).await });
    let ready = MessageType::OWNERSHIP_TRANSFER_READY;
    let Peer { session, channels } = &mut peer;
    receive(session, channels, ready).await.unwrap();
    send(session, channels, ControlMessage::RestoreComplete)
        .await
        .unwrap();
    let error = source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::ProtocolViolation);
    assert_eq!(error.items[0].error, "unexpected message: RestoreComplete");
    return_to_source(&mut source).await;
    drop(data.memory);
}

/// Each of these messages would become an event, which exists until the next attempt.
#[async_test]
async fn end_of_the_blackout_is_reported_once() {
    let vm = VmBuilder::default();
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (mut source, mut peer, data) = connect_to_source(&driver, &vm).await;
    let Peer { session, channels } = &mut peer;
    drain(data.memory).await;
    futures::future::join_all(data.units.into_iter().map(drain)).await;
    let ready = MessageType::OWNERSHIP_TRANSFER_READY;
    receive(session, channels, ready).await.unwrap();
    let ended = || ControlMessage::BlackoutEnded(DestinationBlackoutEnded { time: None });
    for message in [ControlMessage::RestoreComplete, ended(), ended(), ended()] {
        send(session, channels, message).await.unwrap();
    }
    // The source does not process the last ones any more, so nothing shows that they
    // had no effect.
    PolledTimer::new(&driver)
        .sleep(Duration::from_millis(100))
        .await;
    let events = source.transfer().await;
    assert_eq!(
        events.last(),
        Some(&TransferEnded(TransferResult::Succeeded))
    );
    // Afterwards, a wrong client cannot run the VM on this node, too.
    let error = source.resume().await.unwrap_err();
    assert_eq!(error.reason, MigrationErrorReason::ActionNotAccepted);
    assert_eq!(error.message, "the VM ran on the destination");
    drop(source.owner.take());
    let events = source.events().await;
    assert_eq!(source.units.lock().running, [false; 3]);
    let reports = events
        .iter()
        .filter(|event| matches!(event, PeerBlackoutEnded { .. }));
    assert_eq!(reports.count(), 1, "{events:?}");
}

#[async_test]
async fn number_of_differences_is_limited() {
    const COUNT: usize = 400_000;
    let vm = VmBuilder::default();
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (mut source, peer) = start_one(&driver, Role::Source, &vm, |_| {});
    let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
    let Peer { session, channels } = &mut peer;
    let offer = receive(session, channels, MessageType::PROTOCOL_OFFER).await;
    let Ok(ControlMessage::Offer(offer)) = offer else {
        unreachable!()
    };
    let (reply, _) = PROTOCOL.reply(&offer);
    send(session, channels, ControlMessage::Reply(reply))
        .await
        .unwrap();
    let description = MessageType::VM_AND_FEATURE_DESCRIPTION;
    receive(session, channels, description).await.unwrap();
    let comparison = Comparison {
        differences: vec![Item::new("", ""); COUNT],
        ..Default::default()
    };
    let start = Instant::now();
    send(session, channels, ControlMessage::Comparison(comparison))
        .await
        .unwrap();
    let error = source.error().await;
    assert_eq!(error.reason, MigrationErrorReason::Incompatible);
    assert_eq!(error.items.len() + error.omitted_items as usize, COUNT);
    assert!(error.items.len() <= 1000);
    assert_eq!(source.returned().await, Some(true));
    // If the time depended on the square of the number, this would take hours.
    assert!(start.elapsed() < Duration::from_secs(60));
}

/// Without the handover, the client must not wait forever for its VM.
#[async_test]
async fn destination_does_not_wait_forever_for_the_handover() {
    let vm = VmBuilder {
        units: vec![vec![]],
        ..Default::default()
    };
    let (_thread, driver) = DefaultPool::spawn_on_thread("nodes");
    let (mut destination, peer) = start_one(&driver, Role::Destination, &vm, |destination| {
        destination.step_timeout = Some(Duration::from_millis(200));
    });
    let settings = peer.start.request.settings.clone();
    let mut peer = Peer::connect(peer.start, vm.memory().guest_memory().clone()).await;
    let Peer { session, channels } = &mut peer;
    let (described, _) = vm.build(Role::Source, &vm.memory());
    let description = VmDescription::new(&described, settings, Vec::new());
    let data = set_up_as_source(session, channels, description).await;
    let mut data = data.unwrap();

    let (memory, _receiver) = data.memory.split();
    let ranges = vm.ram.iter().copied().map(Into::into).collect();
    let header = encode_header(MessageType::GUEST_MEMORY_PAGES, GuestMemoryPages { ranges });
    let message = Message::new().copy(&header);
    let message = vm.ram.iter().fold(message, |message, ram| {
        message.guest_range(GuestRange {
            gpa: ram.start(),
            len: ram.len(),
        })
    });
    let options = SendOptions::default();
    let send = memory.send(message, &options);
    let _ticket = session.step("memory", send).await.unwrap();
    session.step("memory", memory.finish()).await.unwrap();
    let (unit, _receiver) = data.units.pop().unwrap().split();
    let mut state = encode_header(MessageType::STATE_UNIT_DATA, StateUnitData {});
    state.extend(unit_state(0).unwrap());
    send_raw(session, &unit, &state).await.unwrap();
    session.step("state", unit.finish()).await.unwrap();

    let _resume = destination.client.call(Call::Resume, ());
    let error = destination.error().await;
    assert_eq!(error.reason, MigrationErrorReason::PeerTimeout);
    let item = Item::new("handover by the source", "not complete after 200ms");
    assert_eq!(error.items, [item]);
}
