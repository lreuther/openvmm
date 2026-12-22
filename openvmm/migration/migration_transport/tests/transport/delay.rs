// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the control delay bound.

use crate::support::*;
use futures::FutureExt;
use migration_transport::AbortReason;
use migration_transport::ChannelConfig;
use migration_transport::ChannelOpenError;
use migration_transport::ConnectionPolicy;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::RejectReason;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::SetupError;
use migration_transport::TrafficClass;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_protocol::control::AbortScope;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::GuestMemoryMode;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::task::Spawn;
use std::sync::Arc;
use test_with_tracing::test;

const KIB: u32 = 1024;

/// Sizes of the control queue and the kernel buffers with the default settings.
const FIXED: u64 = 309_120 + (256 + 1024) * 1024;

fn limited(driver: &DefaultDriver, role: Role, limit: Option<u64>) -> InstanceConfig {
    let mut config = config(driver, role);
    config.limits.control_delay_limit = limit;
    config
}

fn control_class(size: u32) -> ChannelConfig {
    ChannelConfig {
        class: TrafficClass::Control,
        ..window(2, size)
    }
}

/// Both nodes compute the same bounds, and update them with the channels.
#[async_test]
async fn nodes_agree_on_the_bounds(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let check = |to_b: u64, to_a: u64| {
        let (a, b) = (
            nodes.0.control_delay_bounds(),
            nodes.1.control_delay_bounds(),
        );
        assert_eq!(a.outbound, b.inbound);
        assert_eq!(a.inbound, b.outbound);
        assert_eq!(a.outbound.total_bytes(), Some(FIXED + to_b));
        assert_eq!(a.inbound.total_bytes(), Some(FIXED + to_a));
    };
    let coalesced = 64 * 1024;
    let frame = |size: u32| u64::from(size) + 320;
    check(coalesced, coalesced);

    let (small, large) = (100 * KIB, 300 * KIB);
    let first = within(
        &driver,
        open(&nodes, "a", window(2, small), window(2, large)),
    )
    .await;
    check(frame(large), frame(small));
    let bounds = nodes.0.control_delay_bounds();
    assert_eq!(bounds.outbound.largest_channel, Some(first.0.id()));

    let second = within(
        &driver,
        open(&nodes, "b", control_class(KIB), control_class(16 * KIB)),
    )
    .await;
    check(frame(large) + frame(16 * KIB), frame(small) + frame(KIB));
    drop(first);
    idle().await;
    check(coalesced + frame(16 * KIB), coalesced + frame(KIB));
    drop(second);
    idle().await;
    check(coalesced, coalesced);
    shut_down(&driver, nodes).await;
}

/// The smaller limit of both nodes applies to both of them, already at setup.
#[async_test]
async fn setup_fails_if_the_limit_cannot_be_met(driver: DefaultDriver) {
    let minimum = FIXED + 64 * 1024;
    for (limits, is_valid) in [
        ((Some(minimum), None), true),
        ((None, Some(minimum - 1)), false),
        ((Some(u64::MAX - 1), Some(minimum - 1)), false),
    ] {
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let source = limited(&driver, Role::Source, limits.0);
        let destination = limited(&driver, Role::Destination, limits.1);
        let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
        for result in [a, b] {
            match result {
                Ok(_) => assert!(is_valid),
                Err(SetupError::ControlDelayLimit { bound, limit }) => {
                    assert!(!is_valid);
                    assert_eq!((bound, limit), (Some(minimum), minimum - 1));
                }
                Err(error) => panic!("{error:?}"),
            }
        }
    }
}

fn proposal(channel: u32, buffer_size: u32) -> ControlMessage<'static> {
    ControlMessage::ChannelOpen {
        channel,
        key: "channel",
        receive: receive(buffer_size),
        agreement: AGREEMENT,
    }
}

const AGREEMENT: ChannelAgreement = ChannelAgreement {
    guest_memory: GuestMemoryMode::None,
    protection: ChannelProtection::Default,
    class: TrafficClass::Bulk,
    abort_scope: AbortScope::Affected,
};

fn receive(buffer_size: u32) -> ReceiveParameters {
    ReceiveParameters {
        buffer_size,
        buffer_count: 1,
        response_buffers: 0,
        in_order: false,
    }
}

#[async_test]
async fn channels_must_not_exceed_the_limit(driver: DefaultDriver) {
    // The peer has backlogs of 1000 bytes, and the loopback backend its
    // defaults.
    let size = 100 * KIB;
    let limit = 309_120 + 1000 + 1024 * 1024 + u64::from(size) + 320;
    let config = limited(&driver, Role::Source, Some(limit));
    let (instance, peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let instance = instance.unwrap();
    let key = key("channel");

    // The receive buffers of this node. The peer does not learn of the attempt.
    let result = instance.open_channel(&key, window(1, size + 1)).await;
    assert!(
        matches!(
            result,
            Err(ChannelOpenError::ControlDelayLimit { bound: Some(bound), limit: actual })
                if (bound, actual) == (limit + 1, limit)
        ),
        "{result:?}"
    );

    // The receive buffers of the peer. A limit applies to each direction.
    let outbound_limit = limit - (1024 * 1024 - 256 * 1024);
    let bounds = instance.control_delay_bounds();
    assert!(bounds.outbound.total_bytes().unwrap() < outbound_limit);
    let too_large = (limit - (309_120 + 256 * 1024 + 1000 + 320)) as u32 + 1;
    peer.send(&proposal(0x8000_0001, too_large));
    idle().await;
    assert!(matches!(
        instance.open_channel(&key, window(1, size)).await,
        Err(ChannelOpenError::ControlDelayLimit { .. })
    ));
    let frame = within(&driver, peer.receive_type(FrameType::CHANNEL_REJECT)).await;
    assert_eq!(
        ControlMessage::parse(FrameType::CHANNEL_REJECT, &frame.payload).unwrap(),
        ControlMessage::ChannelReject {
            channel: 0x8000_0001,
            reason: RejectReason::DelayLimit,
        }
    );

    // The peer accepts a channel with buffers that are too large.
    let mut open = Box::pin(instance.open_channel(&key, window(1, size)));
    assert!(open.as_mut().now_or_never().is_none());
    let frame = within(&driver, peer.receive_type(FrameType::CHANNEL_OPEN)).await;
    let Ok(ControlMessage::ChannelOpen { channel, .. }) =
        ControlMessage::parse(FrameType::CHANNEL_OPEN, &frame.payload)
    else {
        panic!("invalid frame")
    };
    peer.send(&ControlMessage::ChannelAccept {
        channel,
        receive: receive(too_large),
        agreement: AGREEMENT,
    });
    assert!(matches!(
        within(&driver, open).await,
        Err(ChannelOpenError::ControlDelayLimit { .. })
    ));
    within(&driver, peer.receive_type(FrameType::CHANNEL_CLOSE)).await;

    // The largest size that is allowed.
    peer.send(&proposal(0x8000_0002, too_large - 1));
    idle().await;
    let channel = instance.open_channel(&key, window(1, size)).await.unwrap();
    let bounds = instance.control_delay_bounds();
    assert_eq!(bounds.outbound.total_bytes(), Some(limit));
    assert_eq!(bounds.inbound.total_bytes(), Some(limit));
    drop(channel);
}

/// Bulk channels do not count if they never use the connection for control
/// frames.
#[async_test]
async fn dedicated_connection_has_no_limit_for_bulk_channels(driver: DefaultDriver) {
    let pair = LoopbackBackend::pair(&LoopbackConfig {
        connections: 2,
        connection_policy: ConnectionPolicy::DedicatedControl,
        ..Default::default()
    });
    let limit = Some(FIXED + 64 * 1024 + 16 * 1024 + 320);
    let (a, b) = within(
        &driver,
        try_establish(
            pair,
            limited(&driver, Role::Source, limit),
            limited(&driver, Role::Destination, limit),
        ),
    )
    .await;
    let nodes = (a.unwrap(), b.unwrap());
    let bulk = window(1, 16 * 1024 * KIB);
    let _bulk = within(&driver, open(&nodes, "bulk", bulk, bulk)).await;
    let control = control_class(16 * KIB);
    let _control = within(&driver, open(&nodes, "control", control, control)).await;
    let bounds = nodes.0.control_delay_bounds();
    assert_eq!(bounds.outbound.total_bytes(), limit);
    assert_eq!(bounds.outbound.bulk_bytes(), Some(0));
}

struct Dice(u64);

impl Dice {
    /// Returns a number between `min` and `max`.
    fn roll(&mut self, min: u64, max: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        min + (self.0 >> 16) % (max - min + 1)
    }
}

/// With any configuration and load, the peer never reads more bytes than the
/// bound between the request for a control frame and its end.
#[async_test]
async fn control_frames_never_wait_longer_than_the_bound(driver: DefaultDriver) {
    // Some of these cases exceed the bound if a writer does not hold back other
    // frames while a control frame waits for a buffer.
    const SEEDS: std::ops::Range<u64> = 60..100;
    let mut shares = Vec::new();
    for seed in SEEDS {
        // The channels keep the executor busy, so it does not run this function
        // while they transfer. The case needs a task.
        let case = measure_control_frames(driver.clone(), seed);
        shares.append(&mut driver.spawn("case", case).await);
    }
    // The load is high enough to come close to the bound.
    assert!(shares.len() > 1000);
    let largest = shares.into_iter().fold(0.0, f64::max);
    assert!(largest > 0.5, "{largest}");
}

/// Returns, for each control frame, the share of the bound that it needed.
async fn measure_control_frames(driver: DefaultDriver, seed: u64) -> Vec<f64> {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let loopback = LoopbackConfig {
        connections: dice.roll(1, 3) as u32,
        connection_policy: if dice.roll(0, 3) == 0 {
            ConnectionPolicy::DedicatedControl
        } else {
            ConnectionPolicy::Shared
        },
        send_backlog: dice.roll(1, 256) * 1024,
        receive_backlog: dice.roll(1, 512) * 1024,
        jitter_seed: (dice.roll(0, 1) == 0).then_some(seed),
        placement: None,
    };
    let pair = LoopbackBackend::pair(&loopback);
    let recorder = pair.0.record_control_frames();
    let mut configs = [Role::Source, Role::Destination].map(|role| config(&driver, role));
    for config in &mut configs {
        config.limits.control_buffers = dice.roll(1, 8) as u32;
        config.limits.max_control_calls = dice.roll(1, 8) as u32;
        config.limits.io_chunk = dice.roll(1, 256) as u32 * 1024;
    }
    let [source, destination] = configs;
    let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
    let nodes = (Arc::new(a.unwrap()), Arc::new(b.unwrap()));

    // All channels transfer as much as they can in both directions, and
    // cause many acknowledgements.
    let mut tasks = Vec::new();
    for i in 0..dice.roll(1, 5) {
        let mut size = || dice.roll(1, 512) as u32 * KIB;
        let mut configs = [window(4, size()), window(4, size())];
        if dice.roll(0, 2) == 0 {
            configs = configs.map(|_| control_class(16 * KIB));
        }
        for config in &mut configs {
            config.receive.ack.max_pending = Some(1);
        }
        let key = key(&format!("{i}"));
        let (a, b) = within(&driver, async {
            futures::join!(
                nodes.0.open_channel(&key, configs[0]),
                nodes.1.open_channel(&key, configs[1]),
            )
        })
        .await;
        for channel in [a.unwrap(), b.unwrap()] {
            let (sender, mut receiver) = channel.split();
            tasks.push(driver.spawn("send", async move {
                let content = vec![1; sender.max_message_size()];
                let options = SendOptions::default();
                while let Ok(_ticket) = sender.send(Message::new().copy(&content), &options).await {
                }
            }));
            tasks.push(driver.spawn("receive", async move {
                while let Ok(Some(message)) = receiver.recv().await {
                    message.ack_now();
                }
            }));
        }
    }

    let bound = nodes
        .0
        .control_delay_bounds()
        .outbound
        .total_bytes()
        .unwrap();
    let mut starts = Vec::new();
    for _ in 0..60 {
        for _ in 0..dice.roll(0, 40) {
            yield_now().await;
        }
        for _ in 0..dice.roll(1, 10) {
            let start = recorder.bytes_read();
            match nodes.0.send_signal(1, &[0; 4000]) {
                Ok(()) => starts.push(start),
                Err(TransportError::ResourceExhausted(_)) => break,
                Err(error) => panic!("{error:?}"),
            }
        }
    }
    let abort = recorder.bytes_read();
    nodes.0.abort(AbortReason {
        code: 1,
        text: String::new(),
    });
    within(&driver, async {
        futures::join!(nodes.0.quiesced(), nodes.1.quiesced())
    })
    .await;
    for task in tasks {
        task.await;
    }

    let records = recorder.take();
    let ends = |frame_type| {
        records
            .iter()
            .filter(move |record| record.frame_type == frame_type)
            .map(|record| record.end)
    };
    assert_eq!(ends(FrameType::SIGNAL).count(), starts.len());
    assert_eq!(ends(FrameType::ABORT).count(), 1);
    let signals = starts.iter().copied().zip(ends(FrameType::SIGNAL));
    let shares = signals
        .chain([(abort, ends(FrameType::ABORT).next().unwrap())])
        .map(|(start, end)| {
            let ahead = end - start;
            assert!(
                ahead <= bound,
                "seed {seed}: {ahead} of {bound} bytes, {loopback:?}"
            );
            ahead as f64 / bound as f64
        })
        .collect();
    let node = |node: Arc<TransportInstance>| Arc::into_inner(node).unwrap();
    shut_down(&driver, (node(nodes.0), node(nodes.1))).await;
    shares
}
