// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The test cases.

use crate::BackendPair;
use crate::PairParams;
use crate::node::GUEST_MEMORY_SIZE;
use crate::node::LIMITS;
use crate::node::Node;
use migration_transport::ChannelId;
use migration_transport::ConnectionPolicy;
use migration_transport::GuestRange;
use migration_transport::TrafficClass;
use migration_transport::backend::CompletionToken;
use migration_transport::backend::CutScope;
use migration_transport::backend::FrameClass;
use migration_transport::backend::Piece;
use pal_async::DefaultDriver;
use std::collections::HashSet;

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const A: ChannelId = ChannelId(1);
const B: ChannelId = ChannelId(2);

/// Returns content that differs for each channel and sequence number.
fn content(channel: ChannelId, sequence: u64, len: usize) -> Vec<u8> {
    let mut state = (u64::from(channel.0) << 32 | sequence).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut content = Vec::with_capacity(len + 8);
    while content.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        content.extend_from_slice(&state.to_le_bytes());
    }
    content.truncate(len);
    content
}

async fn start(
    driver: &DefaultDriver,
    factory: &impl AsyncFn(PairParams) -> BackendPair,
    connections: u32,
    connection_policy: ConnectionPolicy,
) -> (Node, Node) {
    let (a, b) = factory(PairParams {
        connections,
        connection_policy,
    })
    .await;
    (Node::start(a, driver).await, Node::start(b, driver).await)
}

async fn stop(a: Node, b: Node) {
    for node in [&a, &b] {
        assert!(node.state(|state| state.failures.is_empty()));
        node.io.expect_close();
    }
    futures::join!(a.shutdown(false), b.shutdown(false));
}

/// Frames of all sizes arrive with the right content in both directions, and
/// their buffers and tokens come back.
pub async fn delivers_frames_of_all_sizes(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    let sizes = [
        0,
        1,
        4095,
        4096,
        4097,
        64 * KIB - 64,
        64 * KIB,
        MIB + 1,
        16 * MIB,
    ];
    let (a, b) = start(driver, &factory, 1, ConnectionPolicy::Shared).await;
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, 16 * MIB as u32, sizes.len() as u32);
        node.open(B, TrafficClass::Bulk, 3 * MIB as u32, 1);
    }
    for node in [&a, &b] {
        for (sequence, size) in (1..).zip(sizes) {
            node.send(A, FrameClass::Bulk, sequence, &content(A, sequence, size));
        }
        // Guest memory at odd addresses between buffer pieces.
        let data = content(B, 1, GUEST_MEMORY_SIZE);
        node.guest_memory.write_at(0, &data).unwrap();
        let ranges = [(3, 5000), (2 * MIB, MIB), (4095, 1)];
        node.submit(
            B,
            FrameClass::Bulk,
            1,
            (MIB + 5001) as u32,
            Vec::new(),
            ranges
                .map(|(gpa, len)| {
                    Piece::Guest(GuestRange {
                        gpa: gpa as u64,
                        len: len as u64,
                    })
                })
                .into(),
        );
    }
    for node in [&a, &b] {
        let count = sizes.len() + 1;
        node.wait(|state| state.received.len() == count && state.completed.len() == count)
            .await;
        node.state(|state| {
            for frame in &state.received {
                let sequence = frame.header.sequence.get();
                let expected = if frame.header.channel_id.get() == A.0 {
                    content(A, sequence, sizes[sequence as usize - 1])
                } else {
                    let data = content(B, 1, GUEST_MEMORY_SIZE);
                    [&data[3..5003], &data[2 * MIB..3 * MIB], &data[4095..4096]].concat()
                };
                assert!(frame.payload == expected, "wrong content");
            }
            assert!(state.completed.iter().all(|(_, transmitted)| *transmitted));
            assert_eq!(state.on_wire.len(), count);
        });
    }
    stop(a, b).await;
}

/// Each message of many channels arrives exactly once, over all connections.
pub async fn delivers_messages_of_many_channels_exactly_once(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const CHANNELS: u32 = 20;
    const MESSAGES: u64 = 50;
    let (a, b) = start(driver, &factory, 4, ConnectionPolicy::Shared).await;
    for channel in (1..=CHANNELS).map(ChannelId) {
        for node in [&a, &b] {
            node.open(
                channel,
                TrafficClass::Bulk,
                64 * KIB as u32,
                MESSAGES as u32,
            );
        }
    }
    let len = |sequence: u64| (sequence as usize * 1237) % (64 * KIB);
    for sequence in 1..=MESSAGES {
        for channel in (1..=CHANNELS).map(ChannelId) {
            let content = content(channel, sequence, len(sequence));
            a.send(channel, FrameClass::Bulk, sequence, &content);
        }
    }
    let count = CHANNELS as usize * MESSAGES as usize;
    b.wait(|state| state.received.len() == count).await;
    a.wait(|state| state.completed.len() == count).await;
    b.state(|state| {
        let mut messages = HashSet::new();
        for frame in &state.received {
            let channel = ChannelId(frame.header.channel_id.get());
            let sequence = frame.header.sequence.get();
            assert!(messages.insert((channel, sequence)));
            assert!(frame.payload == content(channel, sequence, len(sequence)));
        }
        assert_eq!(messages.len(), count);
    });
    let stats = b.io.connection_stats();
    assert_eq!(
        stats.iter().map(|s| s.frames_received).sum::<u64>(),
        count as u64
    );
    stop(a, b).await;
}

/// Control frames arrive in order on connection 0 while bulk frames use all
/// connections.
pub async fn delivers_control_frames_in_order(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const FRAMES: u64 = 500;
    let (a, b) = start(driver, &factory, 3, ConnectionPolicy::Shared).await;
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, 32 * KIB as u32, FRAMES as u32);
    }
    for sequence in 1..=FRAMES {
        a.send(
            A,
            FrameClass::Bulk,
            sequence,
            &content(A, sequence, 32 * KIB),
        );
        a.send_control(sequence);
    }
    b.wait(|state| state.received.len() == 2 * FRAMES as usize)
        .await;
    b.state(|state| {
        let control: Vec<_> = state
            .received
            .iter()
            .filter(|frame| frame.header.channel_id.get() == 0)
            .map(|frame| (frame.connection, frame.payload.clone()))
            .collect();
        let expected: Vec<_> = (1..=FRAMES)
            .map(|sequence| (0, sequence.to_le_bytes().to_vec()))
            .collect();
        assert_eq!(control, expected);
    });
    stop(a, b).await;
}

/// The bytes ahead of a control frame stay within the terms that the backends
/// report.
pub async fn control_frames_overtake_bulk_frames(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const SIZE: usize = MIB;
    const FRAMES: u64 = 64;
    let (a, b) = start(driver, &factory, 1, ConnectionPolicy::Shared).await;
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, SIZE as u32, FRAMES as u32);
    }
    let payload = content(A, 1, SIZE);
    for sequence in 1..=FRAMES {
        a.send(A, FrameClass::Bulk, sequence, &payload);
    }
    // Announce a control frame while bulk frames are in flight. From now on, the
    // connection finishes only its current unit.
    a.wait(|state| !state.completed.is_empty()).await;
    let reservation = a.io.reserve_control();
    let sent = a.io.connection_stats()[0].bytes_sent;
    let received = b.io.connection_stats()[0].bytes_received;
    a.send_announced_control(reservation, 1);
    b.wait(|state| state.received.len() == FRAMES as usize + 1)
        .await;

    let frame = SIZE as u64 + 64;
    let before = b.state(|state| {
        let position = state
            .received
            .iter()
            .position(|frame| frame.header.channel_id.get() == 0)
            .unwrap();
        position as u64 * frame
    });
    let unit = frame.max(LIMITS.coalescing_limit.into());
    assert!(
        before <= sent + unit,
        "{before} bytes before the control frame, {sent} bytes sent"
    );
    let (send, receive) = (a.description.control_path, b.description.control_path);
    if let (Some(send_backlog), Some(receive_backlog)) =
        (send.send_backlog, receive.receive_backlog)
    {
        // The receiver counts complete frames, so it can have read a part of
        // one more.
        let bound = unit + frame + send_backlog + receive_backlog + u64::from(receive.read_ahead);
        assert!(
            before.saturating_sub(received) <= bound,
            "{before} bytes before the control frame, {received} bytes received"
        );
    }
    stop(a, b).await;
}

/// With a dedicated connection, bulk frames use only the other connections.
pub async fn dedicated_connection_carries_no_bulk_frames(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const FRAMES: u64 = 40;
    let (a, b) = start(driver, &factory, 2, ConnectionPolicy::DedicatedControl).await;
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, 64 * KIB as u32, FRAMES as u32);
        node.open(B, TrafficClass::Control, 16 * KIB as u32, FRAMES as u32);
    }
    for sequence in 1..=FRAMES {
        a.send(
            A,
            FrameClass::Bulk,
            sequence,
            &content(A, sequence, 64 * KIB),
        );
        a.send(
            B,
            FrameClass::ControlChannel,
            sequence,
            &content(B, sequence, 100),
        );
        a.send_control(sequence);
    }
    b.wait(|state| state.received.len() == 3 * FRAMES as usize)
        .await;
    b.state(|state| {
        for frame in &state.received {
            let is_bulk = frame.header.channel_id.get() == A.0;
            assert_eq!(frame.connection == 0, !is_bulk);
        }
    });
    stop(a, b).await;
}

/// A cut reports exactly the frames that the peer receives, and leaves other
/// channels alone.
pub async fn cut_counts_transmitted_frames(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const FRAMES: u64 = 40;
    let (a, b) = start(driver, &factory, 2, ConnectionPolicy::Shared).await;
    for node in [&a, &b] {
        for channel in [A, B] {
            node.open(channel, TrafficClass::Bulk, MIB as u32, FRAMES as u32 + 1);
        }
    }
    let payload = content(A, 1, MIB);
    for sequence in 1..=FRAMES {
        a.send(A, FrameClass::Bulk, sequence, &payload);
        a.send(B, FrameClass::Bulk, sequence, &payload);
    }
    a.wait(|state| state.completed.len() >= 4).await;
    let cut = a.io.cut(&[A], CutScope::All).await;
    assert_eq!(cut.len(), 1);
    assert_eq!((cut[0].channel, cut[0].terminal_frames), (A, 0));
    a.send(A, FrameClass::Bulk, FRAMES + 1, &payload);

    // All frames of the channel are completed when the cut returns.
    a.state(|state| {
        let completed = |transmitted| {
            state
                .completed
                .iter()
                .filter(|(token, t)| {
                    matches!(token, CompletionToken::Message { channel, .. } if *channel == A)
                        && *t == transmitted
                })
                .count() as u64
        };
        assert_eq!(completed(true), cut[0].data_frames);
        assert_eq!(completed(false), FRAMES + 1 - cut[0].data_frames);
    });
    a.io.unbind_channel(A);

    let expected = FRAMES + cut[0].data_frames;
    b.wait(|state| state.received.len() as u64 >= expected)
        .await;
    a.wait(|state| state.completed.len() as u64 == 2 * FRAMES + 1)
        .await;
    b.state(|state| {
        let received = |channel: ChannelId| {
            state
                .received
                .iter()
                .filter(|frame| frame.header.channel_id.get() == channel.0)
                .count() as u64
        };
        assert_eq!((received(A), received(B)), (cut[0].data_frames, FRAMES));
    });
    stop(a, b).await;
}

/// A backend reports once that its peer is gone.
pub async fn reports_a_lost_peer(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    let (a, b) = start(driver, &factory, 2, ConnectionPolicy::Shared).await;
    a.open(A, TrafficClass::Bulk, MIB as u32, 8);
    b.shutdown(false).await;
    a.wait(|state| !state.failures.is_empty()).await;
    for sequence in 1..=8 {
        a.send(A, FrameClass::Bulk, sequence, &content(A, sequence, MIB));
    }
    a.shutdown(false).await;
    a.state(|state| {
        assert_eq!(state.failures.len(), 1);
        assert_eq!(state.completed.len(), 8);
    });
}

/// A shutdown completes all frames, although the peer reads nothing.
pub async fn shutdown_completes_all_frames(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const FRAMES: u64 = 64;
    let (a, b) = start(driver, &factory, 2, ConnectionPolicy::Shared).await;
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, MIB as u32, FRAMES as u32);
    }
    b.io.expect_close();
    let payload = content(A, 1, MIB);
    for sequence in 1..=FRAMES {
        a.send(A, FrameClass::Bulk, sequence, &payload);
    }
    a.shutdown(false).await;
    a.state(|state| {
        let mut tokens = HashSet::new();
        for (token, _) in &state.completed {
            assert!(tokens.insert(*token));
        }
        assert_eq!(tokens.len() as u64, FRAMES);
        assert!(state.failures.is_empty());
    });
    b.shutdown(false).await;
}

/// A shutdown with `flush` delivers all queued frames, and the peer accepts the
/// end of the connections that it expects.
pub async fn flush_delivers_queued_frames(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const FRAMES: u64 = 32;
    let (a, b) = start(driver, &factory, 2, ConnectionPolicy::Shared).await;
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, MIB as u32, FRAMES as u32);
        node.io.expect_close();
    }
    let payload = content(A, 1, MIB);
    for sequence in 1..=FRAMES {
        a.send(A, FrameClass::Bulk, sequence, &payload);
    }
    a.send_control(1);
    // The shutdown can wait for the peer to close its end, too.
    futures::join!(a.shutdown(true), async {
        b.wait(|state| state.received.len() as u64 == FRAMES + 1)
            .await;
        b.wait(|state| state.closed.len() == 2).await;
        b.shutdown(true).await;
    });
    a.state(|state| assert!(state.completed.iter().all(|(_, transmitted)| *transmitted)));
    b.state(|state| {
        assert!(state.failures.is_empty());
        state.closed.sort();
        assert_eq!(state.closed, [0, 1]);
    });
}
