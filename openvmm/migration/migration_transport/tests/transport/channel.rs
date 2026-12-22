// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Channels: opening, sending, receiving and closing.

use crate::support::*;
use futures::FutureExt;
use guestmem::GuestMemory;
use migration_transport::ABANDONED;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelOpenError;
use migration_transport::ChannelProtection;
use migration_transport::GuestMemoryMode;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::ReceiveConfig;
use migration_transport::Role;
use migration_transport::SendConfig;
use migration_transport::SendOptions;
use migration_transport::Signal;
use migration_transport::TrafficClass;
use migration_transport::TransportError;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use pal_async::DefaultDriver;
use pal_async::async_test;
use std::pin::pin;
use test_with_tracing::test;

const KIB: usize = 1024;

fn options() -> SendOptions {
    SendOptions::default()
}

/// Sends a message and ignores its ticket.
async fn send(channel: &migration_transport::ChannelSender, data: &[u8]) {
    let _ticket = channel
        .send(Message::new().copy(data), &options())
        .await
        .unwrap();
}

#[async_test]
async fn both_nodes_can_open_first(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = ChannelConfig::default();
    for (name, first, second) in [
        ("source-first", &nodes.0, &nodes.1),
        ("destination-first", &nodes.1, &nodes.0),
    ] {
        let key = key(name);
        let mut early = pin!(first.open_channel(&key, config));
        // Let the proposal arrive before the other node opens the channel.
        assert!(early.as_mut().now_or_never().is_none());
        idle().await;
        assert!(early.as_mut().now_or_never().is_none());
        let (a, b) = within(&driver, async {
            futures::join!(early, second.open_channel(&key, config))
        })
        .await;
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(a.id(), b.id());
        assert_eq!(a.key(), &key);
    }
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn crossing_opens_use_one_channel(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    for i in 0..10 {
        // Both proposals are sent before either one arrives.
        let (a, b) = within(
            &driver,
            open(
                &nodes,
                &format!("channel/{i}"),
                ChannelConfig::default(),
                ChannelConfig::default(),
            ),
        )
        .await;
        assert_eq!(a.id(), b.id());
        // The proposal of the source wins.
        assert!(a.id().0 < 1 << 31);
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        send(&sender, b"data").await;
        let message = within(&driver, receiver.recv()).await.unwrap().unwrap();
        assert_eq!(message.data(), b"data");
        message.ack();
        within(&driver, sender.finish()).await.unwrap();
    }
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn different_properties_fail_on_both_nodes(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let key = key("channel");
    let other = ChannelConfig {
        protection: ChannelProtection::OptOut,
        ..Default::default()
    };
    // Crossing opens.
    let (a, b) = within(&driver, async {
        futures::join!(
            nodes.0.open_channel(&key, ChannelConfig::default()),
            nodes.1.open_channel(&key, other),
        )
    })
    .await;
    assert!(matches!(a, Err(ChannelOpenError::Mismatch)), "{a:?}");
    assert!(matches!(b, Err(ChannelOpenError::Mismatch)), "{b:?}");

    // One after the other. The key is free again.
    {
        let mut early = pin!(nodes.1.open_channel(&key, other));
        assert!(early.as_mut().now_or_never().is_none());
        idle().await;
        assert!(early.as_mut().now_or_never().is_none());
        let late = nodes.0.open_channel(&key, ChannelConfig::default()).await;
        assert!(matches!(late, Err(ChannelOpenError::Mismatch)));
        let early = within(&driver, early).await;
        assert!(matches!(early, Err(ChannelOpenError::Mismatch)));
    }
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn invalid_configurations_are_rejected(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let open = |config| nodes.0.open_channel(&key("channel"), config).now_or_never();
    for config in [
        window(1, 16 * 1024 * 1024 + 1),
        window(1, 0),
        ChannelConfig {
            class: TrafficClass::Control,
            ..window(1, 16 * 1024 + 1)
        },
        // The backend cannot place guest memory.
        ChannelConfig {
            guest_memory: GuestMemoryMode::DirectPlacement,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            open(config),
            Some(Err(ChannelOpenError::InvalidConfig(_)))
        ));
    }
    // More than the memory budget of 256 MiB.
    assert!(matches!(
        open(window(17, 16 * 1024 * 1024)),
        Some(Err(ChannelOpenError::ResourceExhausted))
    ));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn memory_and_keys_are_available_again_after_a_close(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    // Each channel needs 128 MiB on each node, so two of them do not fit.
    let config = window(8, 8 * 1024 * 1024);
    for i in 0..5 {
        let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
        assert!(matches!(
            nodes.0.open_channel(&key("channel"), config).await,
            Err(ChannelOpenError::KeyInUse | ChannelOpenError::ResourceExhausted)
        ));
        if i % 2 == 0 {
            let (a, b) = within(&driver, async { futures::join!(a.close(), b.close()) }).await;
            a.unwrap();
            b.unwrap();
        } else {
            drop(a);
            // The other node learns of the reset.
            let (_sender, mut receiver) = b.split();
            assert!(matches!(
                within(&driver, receiver.recv()).await,
                Err(TransportError::ChannelReset)
            ));
        }
        // Give both nodes time to release the memory.
        idle().await;
    }
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn cancelled_open_is_withdrawn(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let key = key("channel");
    let config = ChannelConfig::default();
    let open_and_close = async || {
        let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
        assert_eq!(a.id(), b.id());
        let (a, b) = within(&driver, async { futures::join!(a.close(), b.close()) }).await;
        a.unwrap();
        b.unwrap();
    };
    for steps in [0, 1, 2, 5, 10, 50] {
        {
            // Cancel while the proposal is queued, in flight, or pending.
            let mut cancelled = pin!(nodes.1.open_channel(&key, config));
            assert!(cancelled.as_mut().now_or_never().is_none());
            for _ in 0..steps {
                yield_now().await;
            }
        }
        // The same node can use the key again at once.
        let mut again = pin!(nodes.1.open_channel(&key, config));
        assert!(again.as_mut().now_or_never().is_none());
        idle().await;
        let a = within(&driver, nodes.0.open_channel(&key, config))
            .await
            .unwrap();
        let b = within(&driver, again).await.unwrap();
        assert_eq!(a.id(), b.id());
        let (a, b) = within(&driver, async { futures::join!(a.close(), b.close()) }).await;
        a.unwrap();
        b.unwrap();
    }

    // Cancel while the peer accepts. The peer gets a channel that is reset.
    for steps in 0..20 {
        {
            let mut accepted = pin!(nodes.0.open_channel(&key, config));
            let mut cancelled = pin!(nodes.1.open_channel(&key, config));
            for _ in 0..steps {
                if accepted.as_mut().now_or_never().is_some()
                    || cancelled.as_mut().now_or_never().is_some()
                {
                    break;
                }
                yield_now().await;
            }
        }
        idle().await;
        open_and_close().await;
    }
    shut_down(&driver, nodes).await;
}

/// The peer never answers a proposal if it shuts down.
#[async_test]
async fn shutdown_of_the_peer_ends_pending_opens(driver: DefaultDriver) {
    for steps in 0..40 {
        for cancel in [false, true] {
            let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
            let key = key("channel");
            let mut open = Box::pin(nodes.0.open_channel(&key, ChannelConfig::default()));
            assert!(open.as_mut().now_or_never().is_none());
            for _ in 0..steps {
                yield_now().await;
            }
            let mut shutdown = pin!(nodes.1.shutdown());
            assert!(shutdown.as_mut().now_or_never().is_none());
            if cancel {
                drop(open);
            } else {
                let result = within(&driver, open).await;
                assert!(matches!(
                    result,
                    Err(ChannelOpenError::Transport(TransportError::ChannelClosed))
                ));
            }
            let (a, b) = within(&driver, async {
                futures::join!(nodes.0.shutdown(), shutdown)
            })
            .await;
            assert!(a.is_ok() && b.is_ok(), "{steps} steps: {a:?} {b:?}");
        }
    }
}

#[async_test]
async fn messages_to_a_withdrawn_channel_are_answered(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let key = key("channel");
    let mut config = window(4, 100);
    config.receive.response_buffers = Some(1);
    let options = options();
    let mut withdrawn = Box::pin(nodes.1.open_channel(&key, config));
    assert!(withdrawn.as_mut().now_or_never().is_none());
    idle().await;
    let channel = within(&driver, nodes.0.open_channel(&key, config))
        .await
        .unwrap();
    let (sender, _receiver) = channel.split();
    let mut request = pin!(sender.request(Message::new(), &options));
    assert!(request.as_mut().now_or_never().is_none());
    // The request arrives, but the user of the peer never gets the channel.
    idle().await;
    drop(withdrawn);
    assert!(matches!(
        within(&driver, request).await,
        Err(TransportError::PeerRejected {
            code: ABANDONED,
            ..
        })
    ));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn message_combines_segments(driver: DefaultDriver) {
    let memory = GuestMemory::allocate(1024 * KIB);
    let data = content(1, 1024 * KIB);
    memory.write_at(0, &data).unwrap();
    let mut source = config(&driver, Role::Source);
    source.guest_memory = Some(memory);
    // The destination only receives, so it needs no guest memory.
    let destination = config(&driver, Role::Destination);
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
    let nodes = (a.unwrap(), b.unwrap());

    let guest = ChannelConfig {
        guest_memory: GuestMemoryMode::Buffered,
        send: SendConfig {
            buffer_size: Some(4096),
            ..SendConfig::buffers(2)
        },
        ..window(4, 256 * KIB as u32)
    };
    let (a, b) = within(&driver, open(&nodes, "mem/0", guest, guest)).await;
    let ((sender, _a), (other_sender, mut receiver)) = (a.split(), b.split());
    let range = GuestRange { gpa: 0, len: 1 };
    assert!(matches!(
        other_sender
            .send(Message::new().guest_range(range), &options())
            .await,
        Err(TransportError::InvalidArgument(_))
    ));

    let mut buffer = within(&driver, sender.alloc()).await.unwrap();
    assert_eq!(buffer.len(), 4096);
    buffer[..3].copy_from_slice(b"abc");
    buffer.truncate(3);
    let message = Message::new()
        .copy(b"12")
        .guest_range(GuestRange { gpa: 5, len: 70000 })
        .buffer(buffer)
        .copy(b"")
        .copy(b"345")
        .guest_ranges([
            GuestRange { gpa: 0, len: 1 },
            GuestRange {
                gpa: 1024 * KIB as u64 - 1,
                len: 1,
            },
        ]);
    let ticket = sender.send(message, &options()).await.unwrap();
    let received = within(&driver, receiver.recv()).await.unwrap().unwrap();
    let expected = [
        b"12",
        &data[5..70005],
        b"abc",
        b"345",
        &data[..1],
        &data[1024 * KIB - 1..],
    ]
    .concat();
    assert!(received.data() == expected);
    assert_eq!(received.sequence(), 1);
    assert!(!received.is_request());
    received.ack();
    within(&driver, ticket.completed()).await.unwrap();

    // Ranges outside of the guest memory.
    for (gpa, len) in [
        (0, 0),
        (1024 * KIB as u64, 1),
        (1024 * KIB as u64 - 1, 2),
        (u64::MAX, 2),
        (1, u64::MAX),
    ] {
        let message = Message::new().guest_range(GuestRange { gpa, len });
        assert!(matches!(
            sender.send(message, &options()).await,
            Err(TransportError::InvalidArgument(_))
        ));
    }
    // More than a send buffer, although the peer would accept it.
    assert!(matches!(
        sender
            .send(Message::new().copy(&[0; 4097]), &options())
            .await,
        Err(TransportError::MessageTooLarge {
            size: 4097,
            limit: 4096
        })
    ));
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn message_must_fit_the_receive_buffer_of_the_peer(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let (a, b) = within(
        &driver,
        open(&nodes, "channel", window(4, 100), window(4, 50)),
    )
    .await;
    let ((to_b, mut from_b), (to_a, mut from_a)) = (a.split(), b.split());
    assert_eq!(
        (to_b.max_message_size(), to_a.max_message_size()),
        (50, 100)
    );
    for (sender, receiver, limit) in [(&to_b, &mut from_a, 50), (&to_a, &mut from_b, 100)] {
        let data = content(limit as u64, limit + 1);
        assert!(matches!(
            sender.send(Message::new().copy(&data), &options()).await,
            Err(TransportError::MessageTooLarge { .. })
        ));
        for len in [limit, 0] {
            send(sender, &data[..len]).await;
            let message = within(&driver, receiver.recv()).await.unwrap().unwrap();
            assert_eq!(message.data(), &data[..len]);
            message.ack();
        }
    }
    // A send buffer of another channel.
    let (other, _peer) = within(
        &driver,
        open(&nodes, "other", window(4, 100), window(4, 50)),
    )
    .await;
    let (other, _other) = other.split();
    let buffer = other.alloc().await.unwrap();
    assert!(matches!(
        to_b.send(Message::new().buffer(buffer), &options()).await,
        Err(TransportError::InvalidArgument(_))
    ));
    drop(nodes);
}

#[async_test]
async fn unidirectional_channel_accepts_nothing_in_the_other_direction(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let sending = ChannelConfig {
        receive: ReceiveConfig::none(),
        ..Default::default()
    };
    let (a, b) = within(
        &driver,
        open(&nodes, "state/0", sending, ChannelConfig::default()),
    )
    .await;
    let ((to_b, _from_b), (to_a, mut from_a)) = (a.split(), b.split());
    assert!(matches!(
        to_a.send(Message::new().copy(b"x"), &options()).await,
        Err(TransportError::InvalidArgument(_))
    ));
    assert!(matches!(
        to_a.request(Message::new(), &options()).await,
        Err(TransportError::InvalidArgument(_))
    ));
    send(&to_b, b"x").await;
    within(&driver, from_a.recv()).await.unwrap().unwrap().ack();
    within(&driver, async {
        futures::join!(to_a.finish(), to_b.finish())
    })
    .await
    .0
    .unwrap();
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn slow_consumer_delays_only_its_channel(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(2, 1000);
    let (slow_a, slow_b) = within(&driver, open(&nodes, "slow", config, config)).await;
    let (fast_a, fast_b) = within(&driver, open(&nodes, "fast", config, config)).await;
    let ((slow_tx, _s1), (_s2, mut slow_rx)) = (slow_a.split(), slow_b.split());
    let ((fast_tx, _f1), (_f2, mut fast_rx)) = (fast_a.split(), fast_b.split());

    // Fill the window of the slow channel.
    let data = content(1, 1000);
    send(&slow_tx, &data).await;
    send(&slow_tx, &data).await;
    let options = options();
    let mut waiting = pin!(slow_tx.send(Message::new().copy(&data), &options));
    assert!(waiting.as_mut().now_or_never().is_none());

    for i in 0..50 {
        let data = content(i, 1000);
        within(&driver, send(&fast_tx, &data)).await;
        let message = within(&driver, fast_rx.recv()).await.unwrap().unwrap();
        assert_eq!(message.data(), data);
        message.ack();
    }
    assert!(waiting.as_mut().now_or_never().is_none());

    // The credit returns when the first message is processed, not before.
    let first = within(&driver, slow_rx.recv()).await.unwrap().unwrap();
    let second = within(&driver, slow_rx.recv()).await.unwrap().unwrap();
    second.ack_now();
    idle().await;
    assert!(waiting.as_mut().now_or_never().is_none());
    first.ack();
    let _ticket = within(&driver, waiting).await.unwrap();
    within(&driver, slow_rx.recv())
        .await
        .unwrap()
        .unwrap()
        .ack();
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn send_buffers_apply_back_pressure(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = ChannelConfig {
        send: SendConfig::buffers(2),
        ..window(8, 100)
    };
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let first = sender.alloc().await.unwrap();
    let _second = sender.alloc().await.unwrap();
    let mut third = pin!(sender.alloc());
    assert!(third.as_mut().now_or_never().is_none());
    // The buffer returns when the backend has sent the message, although the
    // peer has not processed it.
    let ticket = sender
        .send(Message::new().buffer(first), &options())
        .await
        .unwrap();
    within(&driver, third).await.unwrap();
    within(&driver, receiver.recv())
        .await
        .unwrap()
        .unwrap()
        .ack();
    within(&driver, ticket.completed()).await.unwrap();
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn cancelled_send_uses_no_sequence_number(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(1, 100);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    send(&sender, b"1").await;
    let options = options();
    let mut cancelled = Box::pin(sender.send(Message::new().copy(b"cancelled"), &options));
    let mut next = pin!(sender.send(Message::new().copy(b"2"), &options));
    assert!(cancelled.as_mut().now_or_never().is_none());
    assert!(next.as_mut().now_or_never().is_none());
    drop(cancelled);
    let first = within(&driver, receiver.recv()).await.unwrap().unwrap();
    first.ack_now();
    let ticket = within(&driver, next).await.unwrap();
    assert_eq!(ticket.sequence(), Some(2));
    let second = within(&driver, receiver.recv()).await.unwrap().unwrap();
    assert_eq!((second.sequence(), second.data()), (2, &b"2"[..]));
    second.ack();
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn flush_and_finish_wait_until_messages_are_processed(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(4, 100);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    send(&sender, b"1").await;
    send(&sender, b"2").await;
    let mut flush = pin!(sender.flush());
    assert!(flush.as_mut().now_or_never().is_none());
    // A later message does not count.
    send(&sender, b"3").await;
    let first = within(&driver, receiver.recv()).await.unwrap().unwrap();
    let second = within(&driver, receiver.recv()).await.unwrap().unwrap();
    first.ack_now();
    idle().await;
    assert!(flush.as_mut().now_or_never().is_none());
    second.ack_now();
    within(&driver, flush).await.unwrap();

    let mut finish = pin!(sender.finish());
    assert!(finish.as_mut().now_or_never().is_none());
    assert!(matches!(
        sender.send(Message::new(), &options()).await,
        Err(TransportError::ChannelClosed)
    ));
    let third = within(&driver, receiver.recv()).await.unwrap().unwrap();
    assert!(receiver.recv().now_or_never().is_none());
    third.ack();
    within(&driver, finish).await.unwrap();
    assert!(within(&driver, receiver.recv()).await.unwrap().is_none());
    // Both can be repeated.
    within(&driver, sender.finish()).await.unwrap();
    assert!(receiver.recv().await.unwrap().is_none());
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn rejected_message_fails_its_direction(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let mut signals = nodes.0.signals();
    let config = window(4, 100);
    for (i, code) in [7, ABANDONED].into_iter().enumerate() {
        let (a, b) = within(&driver, open(&nodes, &format!("{i}"), config, config)).await;
        let ((to_b, mut from_b), (to_a, mut from_a)) = (a.split(), b.split());
        let mut tickets = Vec::new();
        for _ in 0..3 {
            let ticket = to_b.send(Message::new().copy(b"x"), &options()).await;
            tickets.push(ticket.unwrap());
        }
        let mut tickets = tickets.into_iter();
        within(&driver, from_a.recv()).await.unwrap().unwrap().ack();
        let second = within(&driver, from_a.recv()).await.unwrap().unwrap();
        if code == ABANDONED {
            drop(second);
        } else {
            second.reject(code);
        }
        // Messages before the rejected one are processed.
        within(&driver, tickets.next().unwrap().completed())
            .await
            .unwrap();
        for ticket in tickets {
            assert!(matches!(
                within(&driver, ticket.completed()).await,
                Err(TransportError::PeerRejected { code: c, sequence: 2 }) if c == code
            ));
        }
        assert!(matches!(
            within(&driver, signals.recv()).await,
            Some(Signal::ChannelRejected { code: c, .. }) if c == code
        ));
        assert!(matches!(
            to_b.send(Message::new(), &options()).await,
            Err(TransportError::PeerRejected { .. })
        ));
        assert!(matches!(
            from_a.recv().await,
            Err(TransportError::ChannelReset)
        ));
        // The other direction works.
        send(&to_a, b"y").await;
        let message = within(&driver, from_b.recv()).await.unwrap().unwrap();
        assert_eq!(message.data(), b"y");
        message.ack();
        within(&driver, to_a.finish()).await.unwrap();
        assert!(within(&driver, from_b.recv()).await.unwrap().is_none());
    }
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn dropping_the_receiver_rejects_messages(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(4, 100);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, receiver)) = (a.split(), b.split());
    // One message arrives before the drop, and one afterwards.
    let ticket = sender.send(Message::new(), &options()).await.unwrap();
    idle().await;
    drop(receiver);
    let late = sender.send(Message::new(), &options()).await;
    for ticket in [Some(ticket), late.ok()].into_iter().flatten() {
        assert!(matches!(
            within(&driver, ticket.completed()).await,
            Err(TransportError::PeerRejected {
                code: ABANDONED,
                ..
            })
        ));
    }
    drop(sender);
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn dropping_the_sender_resets_the_channel(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(32, 100 * KIB as u32);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, mut from_b), (to_a, mut receiver)) = (a.split(), b.split());
    let clone = sender.clone();
    let mut tickets = Vec::new();
    let options = options();
    for i in 0..32 {
        let data = content(i, 100 * KIB);
        let mut send = pin!(sender.send(Message::new().copy(&data), &options));
        match send.as_mut().now_or_never() {
            Some(ticket) => tickets.push(ticket.unwrap()),
            None => break,
        }
    }
    assert!(!tickets.is_empty());
    drop(sender);
    // A clone keeps the direction open.
    let held = within(&driver, receiver.recv()).await.unwrap().unwrap();
    drop(clone);
    for ticket in tickets {
        assert!(matches!(
            ticket.completed().await,
            Err(TransportError::ChannelReset)
        ));
    }
    // Messages that were already delivered stay valid.
    let result = within(&driver, async {
        loop {
            match receiver.recv().await {
                Ok(message) => message.unwrap().ack(),
                Err(error) => return error,
            }
        }
    })
    .await;
    assert!(matches!(result, TransportError::ChannelReset));
    assert!(held.data() == content(0, 100 * KIB));
    held.ack();
    // The reset ends both directions.
    assert!(matches!(
        within(&driver, from_b.recv()).await,
        Err(TransportError::ChannelReset)
    ));
    assert!(matches!(
        to_a.send(Message::new(), &options).await,
        Err(TransportError::ChannelReset)
    ));
    shut_down(&driver, nodes).await;
}

/// Sends messages on several connections with random delays.
async fn transfer(driver: &DefaultDriver, seed: u64, in_order: bool, ack_in_reverse: bool) {
    const MESSAGES: u64 = 300;
    let loopback = LoopbackConfig {
        connections: 4,
        jitter_seed: Some(seed),
        ..Default::default()
    };
    let nodes = within(driver, establish(driver, &loopback)).await;
    // The messages are too large to share a unit, so all connections are used.
    let mut config = window(16, 100_000);
    config.receive.in_order = in_order;
    let (a, b) = within(driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let len = |i: u64| 65_000 + (i * 97 % 35_000) as usize;
    let send = async {
        for i in 1..=MESSAGES {
            let data = content(i, len(i));
            let _ticket = sender
                .send(Message::new().copy(&data), &options())
                .await
                .unwrap();
        }
        sender.finish().await.unwrap();
    };
    let receive = async {
        let mut sequences = Vec::new();
        let mut held = Vec::new();
        while let Some(message) = receiver.recv().await.unwrap() {
            let sequence = message.sequence();
            assert!(message.data() == content(sequence, len(sequence)));
            sequences.push(sequence);
            held.push(message);
            if !ack_in_reverse || held.len() == 8 || sequences.len() as u64 > MESSAGES - 16 {
                while let Some(message) = held.pop() {
                    message.ack();
                }
            }
        }
        sequences
    };
    let ((), mut sequences) = within(driver, async { futures::join!(send, receive) }).await;
    let is_sorted = sequences.is_sorted();
    assert_eq!(is_sorted, in_order, "seed {seed}");
    sequences.sort_unstable();
    assert!(sequences.into_iter().eq(1..=MESSAGES));
    shut_down(driver, nodes).await;
}

#[async_test]
async fn connections_deliver_in_order_if_requested(driver: DefaultDriver) {
    for seed in 1..=5 {
        transfer(&driver, seed, true, false).await;
    }
}

#[async_test]
async fn unordered_messages_can_be_processed_in_any_order(driver: DefaultDriver) {
    for seed in 1..=5 {
        transfer(&driver, seed, false, true).await;
    }
}

#[async_test]
async fn many_threads_share_a_channel(driver: DefaultDriver) {
    const SENDERS: u64 = 8;
    const MESSAGES: u64 = 200;
    let mut configs = [
        config(&driver, Role::Source),
        config(&driver, Role::Destination),
    ];
    for config in &mut configs {
        config.threading = Default::default();
    }
    let [source, destination] = configs;
    let pair = LoopbackBackend::pair(&LoopbackConfig {
        connections: 3,
        ..Default::default()
    });
    let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
    let nodes = (a.unwrap(), b.unwrap());
    let config = window(16, 1000);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());

    let (settle, settled) = std::sync::mpsc::channel::<migration_transport::ReceivedMessage>();
    std::thread::scope(|scope| {
        for thread in 0..SENDERS {
            let sender = sender.clone();
            scope.spawn(move || {
                futures::executor::block_on(async {
                    let mut last = 0;
                    for i in 0..MESSAGES {
                        let data = [thread, i].map(u64::to_le_bytes).concat();
                        let ticket = sender
                            .send(Message::new().copy(&data), &options())
                            .await
                            .unwrap();
                        // A thread that awaits its sends keeps their order.
                        let sequence = ticket.sequence().unwrap();
                        assert!(sequence > last);
                        last = sequence;
                        if i % 10 == 0 {
                            ticket.completed().await.unwrap();
                        }
                    }
                });
            });
        }
        // Another thread settles the messages.
        scope.spawn(move || {
            for message in settled {
                message.ack();
            }
        });
        let mut next = [0; SENDERS as usize];
        futures::executor::block_on(async {
            let mut messages: Vec<_> = Vec::new();
            for _ in 0..SENDERS * MESSAGES {
                let message = receiver.recv().await.unwrap().unwrap();
                let (thread, i) = message.data().split_at(8);
                messages.push((
                    message.sequence(),
                    u64::from_le_bytes(thread.try_into().unwrap()),
                    u64::from_le_bytes(i.try_into().unwrap()),
                ));
                settle.send(message).unwrap();
            }
            messages.sort_unstable();
            for (_, thread, i) in messages {
                assert_eq!(std::mem::replace(&mut next[thread as usize], i + 1), i);
            }
        });
        drop(settle);
    });
    shut_down(&driver, nodes).await;
}

#[async_test]
async fn failure_ends_all_operations(driver: DefaultDriver) {
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let faults = pair.0.faults();
    let (a, b) = within(
        &driver,
        try_establish(
            pair,
            config(&driver, Role::Source),
            config(&driver, Role::Destination),
        ),
    )
    .await;
    let nodes = (a.unwrap(), b.unwrap());
    let config = ChannelConfig {
        receive: ReceiveConfig {
            response_buffers: Some(1),
            ..ReceiveConfig::window(2, 100)
        },
        send: SendConfig::buffers(2),
        ..Default::default()
    };
    let (a, b): (Channel, Channel) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, mut from_b), (_to_a, mut receiver)) = (a.split(), b.split());
    let options = options();
    let key = key("never");

    let ticket = sender.send(Message::new(), &options).await.unwrap();
    let held = within(&driver, receiver.recv()).await.unwrap().unwrap();
    let request = sender.request(Message::new(), &options);
    let waiting = sender.send(Message::new(), &options);
    let flush = sender.flush();
    let finish_later = async {
        yield_now().await;
        sender.finish().await
    };
    let open = nodes.0.open_channel(&key, config);
    let fail = async {
        idle().await;
        faults.disconnect(0);
    };
    let is_failed = |error: TransportError| {
        matches!(
            error,
            TransportError::Failed(_) | TransportError::ChannelClosed
        )
    };
    let (request, waiting, flush, finish, open, ticket, received, ()) = within(&driver, async {
        futures::join!(
            request,
            waiting,
            flush,
            finish_later,
            open,
            ticket.completed(),
            from_b.recv(),
            fail,
        )
    })
    .await;
    assert!(is_failed(request.err().unwrap()));
    assert!(is_failed(waiting.err().unwrap()));
    assert!(is_failed(flush.err().unwrap()));
    assert!(is_failed(finish.err().unwrap()));
    assert!(is_failed(ticket.err().unwrap()));
    assert!(is_failed(received.err().unwrap()));
    assert!(matches!(
        open,
        Err(ChannelOpenError::Transport(TransportError::Failed(_)))
    ));
    // Buffers that the user holds stay valid.
    drop(nodes);
    assert_eq!(held.data(), b"");
    held.ack();
}

#[async_test]
async fn shutdown_waits_for_messages_in_flight(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let config = window(4, 100);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let ticket = sender.send(Message::new(), &options()).await.unwrap();
    let (source, destination) = nodes;
    let mut shutdown = pin!(source.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    assert!(matches!(
        sender.send(Message::new(), &options()).await,
        Err(TransportError::ChannelClosed)
    ));
    idle().await;
    assert!(shutdown.as_mut().now_or_never().is_none());
    let receive = async {
        receiver.recv().await.unwrap().unwrap().ack();
        assert!(receiver.recv().await.unwrap().is_none());
    };
    let (a, b, ()) = within(&driver, async {
        futures::join!(shutdown, destination.shutdown(), receive)
    })
    .await;
    a.unwrap();
    b.unwrap();
    ticket.completed().await.unwrap();
}
