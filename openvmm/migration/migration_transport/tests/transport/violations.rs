// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A peer that violates the protocol fails the instance and nothing else.

use crate::support::*;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelId;
use migration_transport::ChannelOpenError;
use migration_transport::ChannelViolation;
use migration_transport::FatalError;
use migration_transport::Message;
use migration_transport::ProtocolError;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::Signal;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_protocol::control::AbortScope;
use migration_transport_protocol::control::AckEntry;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::control::CloseMode;
use migration_transport_protocol::control::ControlError;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::GuestMemoryMode;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::control::ReceiveProgress;
use migration_transport_protocol::control::RejectReason;
use migration_transport_protocol::control::TrafficClass;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use test_with_tracing::test;
use zerocopy::FromZeros;

/// The first ID of a destination.
const PEER_CHANNEL: u32 = 0x8000_0001;

const RECEIVE: ReceiveParameters = ReceiveParameters {
    buffer_size: 100,
    buffer_count: 4,
    response_buffers: 1,
    in_order: false,
};

const AGREEMENT: ChannelAgreement = ChannelAgreement {
    guest_memory: GuestMemoryMode::None,
    protection: ChannelProtection::Default,
    class: TrafficClass::Bulk,
    abort_scope: AbortScope::Affected,
};

fn proposal(channel: u32, key: &str) -> ControlMessage<'_> {
    ControlMessage::ChannelOpen {
        channel,
        key,
        receive: RECEIVE,
        agreement: AGREEMENT,
    }
}

fn local_config() -> ChannelConfig {
    let mut config = window(4, 100);
    config.receive.response_buffers = Some(1);
    config
}

/// Connects a source with a handcrafted peer, and opens a channel.
async fn open_channel(driver: &DefaultDriver) -> (TransportInstance, Peer, Channel) {
    let (instance, peer) =
        establish_with_peer(driver, config(driver, Role::Source), &capabilities(1)).await;
    let instance = instance.unwrap();
    peer.send(&proposal(PEER_CHANNEL, "channel"));
    // The instance accepts the proposal instead of sending its own.
    idle().await;
    let channel = within(
        driver,
        instance.open_channel(&key("channel"), local_config()),
    )
    .await
    .unwrap();
    (instance, peer, channel)
}

fn data(sequence: u64, len: u32) -> FrameHeader {
    FrameHeader {
        frame_type: FrameType::DATA,
        channel_id: PEER_CHANNEL.into(),
        sequence: sequence.into(),
        payload_len: len.into(),
        content_len: len.into(),
        ..FrameHeader::new_zeroed()
    }
}

fn send_data(peer: &Peer, header: FrameHeader) {
    let payload = vec![0; header.payload_len.get() as usize];
    peer.raw.send(0, &header, &ExtensionBytes::new(), &payload);
}

/// Checks that `violate` causes an error that `is_expected` accepts.
#[track_caller]
fn check<'a>(
    driver: &'a DefaultDriver,
    violate: impl AsyncFnOnce(&TransportInstance, &Peer, &Channel) + 'a,
    is_expected: impl Fn(&FatalError) -> bool + 'a,
) -> impl Future<Output = ()> + 'a {
    let location = std::panic::Location::caller();
    async move {
        let (instance, peer, channel) = open_channel(driver).await;
        let mut signals = instance.signals();
        violate(&instance, &peer, &channel).await;
        loop {
            match within(driver, signals.recv()).await {
                Some(Signal::Failed { error }) => {
                    assert!(is_expected(&error), "{location}: {error:?}");
                    return;
                }
                Some(_) => {}
                None => panic!("{location}: instance ended without an error"),
            }
        }
    }
}

fn violation(expected: ChannelViolation) -> impl Fn(&FatalError) -> bool {
    move |error| {
        matches!(
            error,
            FatalError::Protocol(ProtocolError::Channel { violation, .. })
                if *violation == expected
        )
    }
}

#[async_test]
async fn data_frames(driver: DefaultDriver) {
    let send = |header: FrameHeader| {
        async move |_: &TransportInstance, peer: &Peer, _: &Channel| send_data(peer, header)
    };
    check(
        &driver,
        send(data(5, 0)),
        violation(ChannelViolation::OutsideWindow(5)),
    )
    .await;
    check(
        &driver,
        send(data(1, 101)),
        violation(ChannelViolation::TooLong(101)),
    )
    .await;
    check(
        &driver,
        async |_, peer, _| {
            send_data(peer, data(2, 0));
            send_data(peer, data(2, 0));
        },
        violation(ChannelViolation::Duplicate(2)),
    )
    .await;
    check(
        &driver,
        async |_, peer, _| {
            send_data(
                peer,
                FrameHeader {
                    generation: 3.into(),
                    ..data(1, 0)
                },
            );
            send_data(peer, data(2, 0));
        },
        violation(ChannelViolation::InvalidGeneration(2)),
    )
    .await;
    for channel in [1, PEER_CHANNEL + 1] {
        check(
            &driver,
            send(FrameHeader {
                channel_id: channel.into(),
                ..data(1, 0)
            }),
            violation(ChannelViolation::Unknown),
        )
        .await;
    }
    // An invalid header.
    check(
        &driver,
        send(FrameHeader {
            reserved0: 1,
            ..data(1, 0)
        }),
        |error| matches!(error, FatalError::Protocol(ProtocolError::Header(_))),
    )
    .await;
}

/// A message that arrives on two connections is a duplicate, even if none of
/// the frames is complete when the second one starts.
#[async_test]
async fn duplicate_on_another_connection(driver: DefaultDriver) {
    let loopback = LoopbackConfig {
        connections: 2,
        ..Default::default()
    };
    let (instance, peer) = establish_with_peer_over(
        &driver,
        &loopback,
        config(&driver, Role::Source),
        &capabilities(2),
    )
    .await;
    let instance = instance.unwrap();
    peer.send(&proposal(PEER_CHANNEL, "channel"));
    idle().await;
    let key = key("channel");
    let _channel = within(&driver, instance.open_channel(&key, local_config()))
        .await
        .unwrap();
    let mut signals = instance.signals();
    for connection in 0..2 {
        peer.raw
            .send(connection, &data(1, 100), &ExtensionBytes::new(), &[0; 100]);
    }
    let Some(Signal::Failed { error }) = within(&driver, signals.recv()).await else {
        panic!("unexpected signal")
    };
    assert!(violation(ChannelViolation::Duplicate(1))(&error));
}

#[async_test]
async fn terminal_frames(driver: DefaultDriver) {
    let response = |reply_to: u64, len: u32| FrameHeader {
        frame_type: FrameType::RESPONSE,
        sequence: 0.into(),
        reply_to: reply_to.into(),
        ..data(0, len)
    };
    check(
        &driver,
        async |_, peer, _| send_data(peer, response(1, 0)),
        violation(ChannelViolation::UnknownRequest(1)),
    )
    .await;
    check(
        &driver,
        async |_, peer, _| send_data(peer, response(1, 101)),
        violation(ChannelViolation::TooLong(101)),
    )
    .await;
}

#[async_test]
async fn request_has_only_one_terminal_frame(driver: DefaultDriver) {
    let (instance, peer, channel) = open_channel(&driver).await;
    let (sender, _receiver) = channel.split();
    let options = SendOptions::default();
    let request = sender.request(Message::new(), &options);
    let answer = async {
        peer.receive_type(FrameType::REQUEST).await;
        let status = FrameHeader {
            frame_type: FrameType::REQUEST_STATUS,
            sequence: 0.into(),
            reply_to: 1.into(),
            ..data(0, 4)
        };
        send_data(&peer, status);
        send_data(&peer, status);
    };
    let mut signals = instance.signals();
    let (_result, ()) = within(&driver, async { futures::join!(request, answer) }).await;
    let Some(Signal::Failed { error }) = within(&driver, signals.recv()).await else {
        panic!("unexpected signal")
    };
    assert!(violation(ChannelViolation::UnknownRequest(1))(&error));
}

#[async_test]
async fn acknowledgements(driver: DefaultDriver) {
    let ack = |channel: u32, processed_through: u64| {
        [AckEntry {
            channel: channel.into(),
            reserved: 0.into(),
            processed_through: processed_through.into(),
        }]
    };
    // Nothing was sent.
    check(
        &driver,
        async |_, peer, _| peer.send(&ControlMessage::Ack(&ack(PEER_CHANNEL, 1))),
        violation(ChannelViolation::InvalidAck(1)),
    )
    .await;
    check(
        &driver,
        async |_, peer, _| peer.send(&ControlMessage::Ack(&ack(7, 0))),
        violation(ChannelViolation::Unknown),
    )
    .await;
    check(
        &driver,
        async |_, peer, _| {
            peer.send(&ControlMessage::ChannelError {
                channel: PEER_CHANNEL,
                sequence: 1,
                code: 1,
            });
        },
        violation(ChannelViolation::InvalidAck(1)),
    )
    .await;
}

/// The peer must report on each connection.
#[async_test]
async fn probe_answers(driver: DefaultDriver) {
    for count in [0, 2] {
        let received = vec![
            ReceiveProgress {
                frames: 9.into(),
                activity: 9.into(),
            };
            count
        ];
        check(
            &driver,
            async |_, peer, _| {
                peer.send(&ControlMessage::Pong {
                    nonce: 1,
                    received: &received,
                });
            },
            |error| {
                matches!(
                    error,
                    FatalError::Protocol(ProtocolError::Control(ControlError::InvalidValue {
                        field: "connection count",
                        ..
                    }))
                )
            },
        )
        .await;
    }
}

#[async_test]
async fn proposals(driver: DefaultDriver) {
    let invalid = || violation(ChannelViolation::InvalidProposal);
    // A used ID, an ID of this node, and a key that is open.
    for (channel, name) in [
        (PEER_CHANNEL, "other"),
        (1, "other"),
        (PEER_CHANNEL + 1, "channel"),
    ] {
        check(
            &driver,
            async |_, peer, _| peer.send(&proposal(channel, name)),
            invalid(),
        )
        .await;
    }
    // The same key twice.
    check(
        &driver,
        async |_, peer, _| {
            peer.send(&proposal(PEER_CHANNEL + 1, "other"));
            peer.send(&proposal(PEER_CHANNEL + 2, "other"));
        },
        invalid(),
    )
    .await;
    // Answers to proposals that do not exist.
    for answer in [
        ControlMessage::ChannelAccept {
            channel: PEER_CHANNEL,
            receive: RECEIVE,
            agreement: AGREEMENT,
        },
        ControlMessage::ChannelReject {
            channel: 1,
            reason: RejectReason::Limit,
        },
    ] {
        check(&driver, async |_, peer, _| peer.send(&answer), invalid()).await;
    }
    // Too many proposals.
    check(
        &driver,
        async |_, peer, _| {
            for i in 1..=257 {
                peer.send(&proposal(PEER_CHANNEL + i, &format!("{i}")));
            }
        },
        |error| matches!(error, FatalError::Protocol(ProtocolError::LimitExceeded(_))),
    )
    .await;
}

#[async_test]
async fn closes(driver: DefaultDriver) {
    let close = |mode, frames_transmitted| ControlMessage::ChannelClose {
        channel: PEER_CHANNEL,
        mode,
        frames_transmitted,
    };
    // Counts that do not match the received messages.
    for (mode, count) in [
        (CloseMode::Graceful, 1),
        (CloseMode::Reset, 5),
        (CloseMode::Reset, u64::MAX),
    ] {
        check(
            &driver,
            async |_, peer, _| peer.send(&close(mode, count)),
            violation(ChannelViolation::InvalidCount(count)),
        )
        .await;
    }
    // Messages after the end.
    check(
        &driver,
        async |_, peer, _| {
            peer.send(&close(CloseMode::Graceful, 0));
            send_data(peer, data(1, 0));
        },
        violation(ChannelViolation::InvalidState),
    )
    .await;
    check(
        &driver,
        async |_, peer, _| {
            peer.send(&close(CloseMode::Graceful, 0));
            peer.send(&close(CloseMode::Graceful, 0));
        },
        violation(ChannelViolation::InvalidState),
    )
    .await;
}

#[async_test]
async fn peer_can_reject_a_proposal(driver: DefaultDriver) {
    let (instance, peer) =
        establish_with_peer(&driver, config(&driver, Role::Source), &capabilities(1)).await;
    let instance = instance.unwrap();
    for (channel, reason) in [(1, RejectReason::Limit), (2, RejectReason::Mismatch)] {
        let name = key("channel");
        let open = instance.open_channel(&name, local_config());
        let reject = async {
            peer.receive_type(FrameType::CHANNEL_OPEN).await;
            peer.send(&ControlMessage::ChannelReject { channel, reason });
        };
        let (result, ()) = within(&driver, async { futures::join!(open, reject) }).await;
        match (reason, result) {
            (RejectReason::Limit, Err(ChannelOpenError::Rejected(RejectReason::Limit)))
            | (RejectReason::Mismatch, Err(ChannelOpenError::Mismatch)) => {}
            (_, result) => panic!("{result:?}"),
        }
    }
    // The ID is not valid any more.
    let mut signals = instance.signals();
    send_data(
        &peer,
        FrameHeader {
            channel_id: ChannelId(1).0.into(),
            ..data(1, 0)
        },
    );
    let Some(Signal::Failed { error }) = within(&driver, signals.recv()).await else {
        panic!("unexpected signal")
    };
    assert!(violation(ChannelViolation::Unknown)(&error));
}

/// An open ends even if the answer of the peer is invalid.
#[async_test]
async fn invalid_answer_ends_the_open(driver: DefaultDriver) {
    let accept = ControlMessage::ChannelAccept {
        channel: 1,
        receive: RECEIVE,
        agreement: ChannelAgreement {
            class: TrafficClass::Control,
            ..AGREEMENT
        },
    };
    let reject = ControlMessage::ChannelReject {
        channel: 1,
        reason: RejectReason::Crossed,
    };
    let close = ControlMessage::ChannelClose {
        channel: 1,
        mode: CloseMode::Reset,
        frames_transmitted: 0,
    };
    for answer in [accept, reject, close] {
        let (instance, peer) =
            establish_with_peer(&driver, config(&driver, Role::Source), &capabilities(1)).await;
        let instance = instance.unwrap();
        let name = key("channel");
        let open = instance.open_channel(&name, local_config());
        let answer = async {
            peer.receive_type(FrameType::CHANNEL_OPEN).await;
            peer.send(&answer);
        };
        let (result, ()) = within(&driver, async { futures::join!(open, answer) }).await;
        assert!(matches!(
            result,
            Err(ChannelOpenError::Transport(TransportError::Failed(_)))
        ));
    }
}
