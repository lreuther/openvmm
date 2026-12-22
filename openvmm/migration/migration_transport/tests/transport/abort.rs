// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the abort of a transfer.

use crate::support::*;
use futures::FutureExt;
use migration_transport::AbortReason;
use migration_transport::AbortScope;
use migration_transport::Channel;
use migration_transport::ChannelConfig;
use migration_transport::ChannelOpenError;
use migration_transport::FatalError;
use migration_transport::Message;
use migration_transport::ProtocolError;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::Signal;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_protocol::control::AbortCutEntry;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::GuestMemoryMode;
use migration_transport_protocol::control::MAX_ABORT_CUT_ENTRIES;
use migration_transport_protocol::control::MAX_ACK_ENTRIES;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::control::TrafficClass;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::task::Spawn;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use test_with_tracing::test;
use zerocopy::FromZeros;

fn reason(code: u32) -> AbortReason {
    AbortReason {
        code,
        text: format!("reason {code}"),
    }
}

fn affected() -> ChannelConfig {
    let mut config = window(4, 100);
    config.receive.response_buffers = Some(1);
    config
}

fn exempt() -> ChannelConfig {
    ChannelConfig {
        abort_scope: AbortScope::Exempt,
        ..affected()
    }
}

fn is_aborted<T>(result: &Result<T, TransportError>, code: u32, by_peer: bool) -> bool {
    matches!(
        result,
        Err(TransportError::Aborted { by_peer: actual, reason })
            if *actual == by_peer && reason.code == code
    )
}

/// All pending and later operations of the affected channels fail on both
/// nodes. Other channels and signals keep working.
#[async_test]
async fn abort_ends_all_operations_of_affected_channels(driver: DefaultDriver) {
    let nodes = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let options = SendOptions::default();
    let (a, b) = within(&driver, open(&nodes, "affected", affected(), affected())).await;
    let (other, _other_peer) = within(&driver, open(&nodes, "other", affected(), affected())).await;
    let (keep_a, keep_b) = within(&driver, open(&nodes, "exempt", exempt(), exempt())).await;
    let ((to_b, mut from_b), (to_a, mut from_a)) = (a.split(), b.split());
    nodes
        .0
        .set_generation_dependencies(other.id(), &[to_b.id()])
        .unwrap();
    let (other_sender, _other_receiver) = other.split();

    // The peer holds a message and a request.
    let ticket = to_b.send(Message::new(), &options).await.unwrap();
    let mut request = pin!(to_b.request(Message::new(), &options));
    assert!(request.as_mut().now_or_never().is_none());
    let held = within(&driver, from_a.recv()).await.unwrap().unwrap();
    let held_request = within(&driver, from_a.recv()).await.unwrap().unwrap();
    assert!(held_request.is_request());
    for _ in 0..2 {
        let _ticket = to_b.send(Message::new(), &options).await.unwrap();
    }
    let mut send = pin!(to_b.send(Message::new(), &options));
    let mut flush = pin!(to_b.flush());
    let mut recv = pin!(from_b.recv());
    let mut barrier = pin!(other_sender.begin_generation(1));
    let key_c = key("unopened");
    let mut opening = Box::pin(nodes.0.open_channel(&key_c, affected()));
    assert!(send.as_mut().now_or_never().is_none());
    assert!(flush.as_mut().now_or_never().is_none());
    assert!(recv.as_mut().now_or_never().is_none());
    assert!(barrier.as_mut().now_or_never().is_none());
    assert!(opening.as_mut().now_or_never().is_none());
    let mut quiesced = Box::pin(nodes.0.quiesced());
    assert!(quiesced.as_mut().now_or_never().is_none());

    nodes.0.abort(reason(7));
    // Only the first abort counts.
    nodes.0.abort(reason(8));
    assert!(is_aborted(&ticket.completed().await, 7, false));
    assert!(is_aborted(&request.await, 7, false));
    assert!(is_aborted(&send.await, 7, false));
    assert!(is_aborted(&flush.await, 7, false));
    assert!(is_aborted(&recv.await, 7, false));
    assert!(is_aborted(&barrier.await, 7, false));
    assert!(matches!(
        opening.await,
        Err(ChannelOpenError::Transport(TransportError::Aborted { .. }))
    ));
    assert!(is_aborted(&to_b.finish().await, 7, false));
    assert!(is_aborted(&to_b.begin_generation(1).await, 7, false));

    let Some(Signal::PeerAbort { reason: received }) =
        within(&driver, nodes.1.signals().recv()).await
    else {
        panic!("unexpected signal")
    };
    assert_eq!(received, reason(7));
    // The messages that arrived were not delivered.
    assert!(is_aborted(&from_a.recv().await, 7, true));
    assert!(is_aborted(
        &to_a.send(Message::new(), &options).await,
        7,
        true
    ));
    // The peer can still hold its messages. They have no effect any more.
    within(&driver, async {
        futures::join!(quiesced, nodes.1.quiesced())
    })
    .await;
    held.ack();
    assert!(is_aborted(
        &held_request.respond(Message::new(), &options).await,
        7,
        true
    ));
    nodes.1.abort(reason(9));

    // Affected channels cannot be opened any more, but their keys are free.
    for node in [&nodes.0, &nodes.1] {
        assert!(matches!(
            node.open_channel(&key("affected"), affected()).await,
            Err(ChannelOpenError::Transport(TransportError::Aborted { .. }))
        ));
    }
    let recovery = within(&driver, open(&nodes, "affected", exempt(), exempt())).await;
    for (a, b) in [(keep_a, keep_b), recovery] {
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let ticket = sender.send(Message::new(), &options).await.unwrap();
        within(&driver, receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .ack_now();
        within(&driver, ticket.completed()).await.unwrap();
    }
    nodes.1.send_signal(3, b"recover").unwrap();
    assert!(matches!(
        within(&driver, nodes.0.signals().recv()).await,
        Some(Signal::PeerAbort { .. })
    ));
    assert!(matches!(
        within(&driver, nodes.0.signals().recv()).await,
        Some(Signal::Peer { code: 3, .. })
    ));
    shut_down(&driver, nodes).await;
}

/// Pseudo-random decisions.
struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    /// Returns a number below `n`.
    fn roll(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % n
    }

    async fn wait(&mut self, max_steps: u64) {
        for _ in 0..self.roll(max_steps) {
            yield_now().await;
        }
    }
}

/// Uses a channel in a random way until it ends.
async fn use_channel(channel: Channel, mut dice: Dice, sent: &AtomicU64) {
    let (sender, mut receiver) = channel.split();
    let mut held = Vec::new();
    for _ in 0..dice.roll(20) {
        let options = SendOptions::default();
        match dice.roll(8) {
            0..3 => {
                if sender
                    .send(Message::new().copy(b"x"), &options)
                    .await
                    .is_err()
                {
                    return;
                }
                sent.fetch_add(1, Ordering::Relaxed);
            }
            3 => {
                let mut request = pin!(sender.request(Message::new(), &options));
                // Give up at some point.
                for _ in 0..dice.roll(100) {
                    if request.as_mut().now_or_never().is_some() {
                        break;
                    }
                    yield_now().await;
                }
            }
            4..6 => match receiver.recv().now_or_never() {
                Some(Ok(Some(message))) if dice.roll(4) == 0 => held.push(message),
                Some(Ok(Some(message))) => message.ack(),
                Some(Ok(None) | Err(_)) => return,
                None => {}
            },
            _ => dice.wait(30).await,
        }
    }
    // The channel closes here, or it is reset.
    held.clear();
    if dice.roll(2) == 0 {
        let drain = async {
            while let Ok(Some(message)) = receiver.recv().await {
                message.ack();
            }
        };
        let _ = futures::join!(sender.finish(), drain);
    }
}

/// Channels open, close and transfer in all possible ways while one or both
/// nodes abort. Both nodes always reach a state without frames in flight.
#[async_test]
async fn abort_always_completes(driver: DefaultDriver) {
    const CASES: u64 = 300;
    const MEMORY: u32 = 1024 * 1024;
    const KEYS: [&str; 5] = ["a", "b", "c", "d", "e"];
    let sent = Arc::new(AtomicU64::new(0));
    for seed in 0..CASES {
        let mut dice = Dice::new(seed);
        let loopback = LoopbackConfig {
            connections: 1 + dice.roll(3) as u32,
            jitter_seed: (dice.roll(2) == 0).then_some(seed),
            ..Default::default()
        };
        let config = |role| {
            let mut config = config(&driver, role);
            config.limits.memory_budget = MEMORY.into();
            config
        };
        let (a, b) = within(
            &driver,
            try_establish(
                LoopbackBackend::pair(&loopback),
                config(Role::Source),
                config(Role::Destination),
            ),
        )
        .await;
        let nodes = (Arc::new(a.unwrap()), Arc::new(b.unwrap()));
        let mut tasks = Vec::new();
        for (i, name) in KEYS.into_iter().enumerate() {
            let config = if i == 4 { exempt() } else { affected() };
            for node in [&nodes.0, &nodes.1] {
                // Sometimes, only one node opens the channel.
                if dice.roll(6) == 0 {
                    continue;
                }
                let (node, mut dice, sent) =
                    (node.clone(), Dice::new(dice.roll(u64::MAX)), sent.clone());
                tasks.push(driver.spawn("user", async move {
                    dice.wait(150).await;
                    let key = key(name);
                    let mut open = Box::pin(node.open_channel(&key, config));
                    if dice.roll(5) == 0 {
                        // Cancel the open at some point.
                        for _ in 0..dice.roll(60) {
                            if let Some(result) = open.as_mut().now_or_never() {
                                drop(result);
                                return;
                            }
                            yield_now().await;
                        }
                        return;
                    }
                    if let Ok(channel) = open.await {
                        use_channel(channel, dice, &sent).await;
                    }
                }));
            }
        }
        dice.wait(300).await;
        let aborting = dice.roll(3);
        if aborting != 1 {
            nodes.0.abort(reason(1));
        }
        if aborting != 0 {
            dice.wait(20).await;
            nodes.1.abort(reason(2));
        }
        within(&driver, async {
            futures::join!(nodes.0.quiesced(), nodes.1.quiesced())
        })
        .await;
        for task in tasks {
            // An open of the exempt channel can wait for the peer.
            task.cancel().await;
        }
        // All memory is available again when the exempt channel is closed, too.
        let all = ChannelConfig {
            abort_scope: AbortScope::Exempt,
            ..window(1, MEMORY)
        };
        let node = |node: Arc<TransportInstance>| Arc::into_inner(node).expect("tasks are gone");
        let nodes = (node(nodes.0), node(nodes.1));
        within(&driver, async {
            while let Some(result) = nodes.0.open_channel(&key("all"), all).now_or_never() {
                assert!(matches!(result, Err(ChannelOpenError::ResourceExhausted)));
                yield_now().await;
            }
        })
        .await;
        let (a, b) = within(&driver, async {
            futures::join!(nodes.0.shutdown(), nodes.1.shutdown())
        })
        .await;
        assert!(a.is_ok() && b.is_ok(), "seed {seed}: {a:?} {b:?}");
    }
    // The test is not trivial.
    assert!(sent.load(Ordering::Relaxed) > CASES);
}

/// An abort and a graceful end can cross.
#[async_test]
async fn abort_crosses_the_shutdown(driver: DefaultDriver) {
    for steps in 0..60 {
        let (a, b) = within(&driver, establish(&driver, &LoopbackConfig::default())).await;
        let mut shutdown = pin!(a.shutdown());
        assert!(shutdown.as_mut().now_or_never().is_none());
        for _ in 0..steps {
            yield_now().await;
        }
        b.abort(reason(1));
        within(&driver, b.quiesced()).await;
        let (a, b) = within(&driver, async { futures::join!(shutdown, b.shutdown()) }).await;
        assert!(a.is_ok() && b.is_ok(), "{steps} steps: {a:?} {b:?}");
    }
}

const PEER_CHANNEL: u32 = 0x8000_0001;

fn proposal(scope: AbortScope) -> ControlMessage<'static> {
    ControlMessage::ChannelOpen {
        channel: PEER_CHANNEL,
        key: "channel",
        receive: ReceiveParameters {
            buffer_size: 100,
            buffer_count: 4,
            response_buffers: 1,
            in_order: false,
        },
        agreement: ChannelAgreement {
            guest_memory: GuestMemoryMode::None,
            protection: ChannelProtection::Default,
            class: TrafficClass::Bulk,
            abort_scope: scope,
        },
    }
}

fn cut(channel: u32, data: u64, terminal: u64) -> AbortCutEntry {
    AbortCutEntry {
        channel: channel.into(),
        reserved: 0.into(),
        data_frames: data.into(),
        terminal_frames: terminal.into(),
    }
}

const ABORT: ControlMessage<'_> = ControlMessage::Abort { code: 1, text: "" };

/// The peer must send a correct report exactly once.
#[async_test]
async fn invalid_reports_fail_the_instance(driver: DefaultDriver) {
    let report = |last, entries: &[AbortCutEntry]| (last, entries.to_vec());
    // The frames after `ABORT`, and whether they are valid. The peer sent one
    // message and has received no request.
    let cases = [
        (
            AbortScope::Affected,
            vec![report(true, &[cut(PEER_CHANNEL, 1, 0)])],
            true,
        ),
        (
            AbortScope::Affected,
            vec![report(false, &[cut(PEER_CHANNEL, 1, 0)]), report(true, &[])],
            true,
        ),
        // Nothing follows the last report.
        (
            AbortScope::Affected,
            vec![report(true, &[]), report(true, &[])],
            false,
        ),
        // The same channel twice.
        (
            AbortScope::Affected,
            vec![report(
                true,
                &[cut(PEER_CHANNEL, 2, 0), cut(PEER_CHANNEL, 2, 0)],
            )],
            false,
        ),
        // Fewer messages than arrived, or more than the window allows.
        (
            AbortScope::Affected,
            vec![report(true, &[cut(PEER_CHANNEL, 0, 0)])],
            false,
        ),
        (
            AbortScope::Affected,
            vec![report(true, &[cut(PEER_CHANNEL, 5, 0)])],
            false,
        ),
        // An answer without a request.
        (
            AbortScope::Affected,
            vec![report(true, &[cut(PEER_CHANNEL, 1, 1)])],
            false,
        ),
        // A channel that never existed, or that is not aborted.
        (
            AbortScope::Affected,
            vec![report(true, &[cut(PEER_CHANNEL + 1, 0, 0)])],
            false,
        ),
        (
            AbortScope::Exempt,
            vec![report(true, &[cut(PEER_CHANNEL, 1, 0)])],
            false,
        ),
    ];
    for (i, (scope, reports, is_valid)) in cases.into_iter().enumerate() {
        let (instance, peer) =
            establish_with_peer(&driver, config(&driver, Role::Source), &capabilities(1)).await;
        let instance = instance.unwrap();
        peer.send(&proposal(scope));
        idle().await;
        let config = ChannelConfig {
            abort_scope: scope,
            ..affected()
        };
        let _channel = within(&driver, instance.open_channel(&key("channel"), config))
            .await
            .unwrap();
        let data = FrameHeader {
            frame_type: FrameType::DATA,
            channel_id: PEER_CHANNEL.into(),
            sequence: 1.into(),
            ..FrameHeader::new_zeroed()
        };
        peer.raw.send(0, &data, &ExtensionBytes::new(), &[]);
        let mut signals = instance.signals();
        peer.send(&ABORT);
        for (last, entries) in &reports {
            peer.send(&ControlMessage::AbortCut {
                last: *last,
                entries,
            });
        }
        assert!(matches!(
            within(&driver, signals.recv()).await,
            Some(Signal::PeerAbort { .. })
        ));
        if is_valid {
            within(&driver, instance.quiesced()).await;
            assert!(signals.recv().now_or_never().is_none(), "case {i}");
        } else {
            let signal = within(&driver, signals.recv()).await;
            let Some(Signal::Failed { error }) = signal else {
                panic!("case {i}: {signal:?}")
            };
            assert!(
                matches!(*error, FatalError::Protocol(_)),
                "case {i}: {error:?}"
            );
            // The wait ends with the instance.
            within(&driver, instance.quiesced()).await;
        }
    }
}

#[async_test]
async fn report_follows_one_abort(driver: DefaultDriver) {
    let last = ControlMessage::AbortCut {
        last: true,
        entries: &[],
    };
    for (messages, frame_type) in [
        (vec![last], FrameType::ABORT_CUT),
        (vec![ABORT, ABORT], FrameType::ABORT),
    ] {
        let (instance, peer) =
            establish_with_peer(&driver, config(&driver, Role::Source), &capabilities(1)).await;
        let instance = instance.unwrap();
        let mut signals = instance.signals();
        for message in &messages {
            peer.send(message);
        }
        let error = loop {
            match within(&driver, signals.recv()).await {
                Some(Signal::Failed { error }) => break error,
                Some(Signal::PeerAbort { .. }) => {}
                signal => panic!("{signal:?}"),
            }
        };
        assert!(matches!(
            &*error,
            FatalError::Protocol(ProtocolError::UnexpectedFrame(actual)) if *actual == frame_type
        ));
    }
}

/// The acknowledgements of all channels, and the report of an abort, do not fit
/// into one frame.
#[async_test]
async fn reports_of_many_channels_need_several_frames(driver: DefaultDriver) {
    const COUNT: usize = MAX_ACK_ENTRIES + 10;
    const { assert!(COUNT > MAX_ABORT_CUT_ENTRIES) };
    let configs = [Role::Source, Role::Destination].map(|role| {
        let mut config = config(&driver, role);
        config.limits.max_channels = COUNT as u32;
        config
    });
    let [a, b] = configs;
    let pair = LoopbackBackend::pair(&LoopbackConfig::default());
    let (a, b) = within(&driver, try_establish(pair, a, b)).await;
    let nodes = (a.unwrap(), b.unwrap());
    let options = SendOptions::default();
    let (mut senders, mut receivers, mut unused) = (Vec::new(), Vec::new(), Vec::new());
    for index in 0..COUNT {
        let mut config = window(4, 16);
        // Only this test decides when the acknowledgements are sent.
        config.receive.ack.max_pending = Some(4);
        config.receive.ack.max_delay = Duration::from_millis(1);
        let key = format!("{index}");
        let (a, b) = within(&driver, open(&nodes, &key, config, config)).await;
        let ((sender, x), (y, receiver)) = (a.split(), b.split());
        senders.push(sender);
        receivers.push(receiver);
        unused.push((x, y));
    }
    let mut messages = Vec::new();
    for (sender, receiver) in senders.iter().zip(&mut receivers) {
        let _ticket = within(&driver, sender.send(Message::new(), &options))
            .await
            .unwrap();
        messages.push(within(&driver, receiver.recv()).await.unwrap().unwrap());
    }
    messages.into_iter().for_each(|message| message.ack());
    for sender in &senders {
        within(&driver, sender.flush()).await.unwrap();
    }

    let mut tickets = Vec::new();
    for sender in &senders {
        let send = sender.send(Message::new(), &options);
        tickets.push(within(&driver, send).await.unwrap());
    }
    nodes.0.abort(reason(1));
    for ticket in tickets {
        assert!(is_aborted(
            &within(&driver, ticket.completed()).await,
            1,
            false
        ));
    }
    // The channels end only after both reports are complete.
    drop((senders, receivers, unused));
    shut_down(&driver, nodes).await;
}
