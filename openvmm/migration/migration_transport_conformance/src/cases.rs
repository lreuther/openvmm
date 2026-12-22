// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The test cases.

use crate::BackendPair;
use crate::PairParams;
use crate::node::Buffers;
use crate::node::GUEST_MEMORY_SIZE;
use crate::node::LIMITS;
use crate::node::Node;
use crate::node::allocate;
use crate::node::first_bytes;
use futures::FutureExt;
use migration_transport::ChannelId;
use migration_transport::ConnectionPolicy;
use migration_transport::GuestRange;
use migration_transport::PlacementOrdering;
use migration_transport::TrafficClass;
use migration_transport::backend::BackendError;
use migration_transport::backend::BufferMemoryKind;
use migration_transport::backend::CompletionToken;
use migration_transport::backend::CreditOwner;
use migration_transport::backend::CutScope;
use migration_transport::backend::FrameClass;
use migration_transport::backend::Piece;
use migration_transport::buffer::BufferClass;
use migration_transport::buffer::BufferPool;
use migration_transport::buffer::BufferUsage;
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
    buffers: Buffers<'_>,
) -> (Node, Node) {
    let (a, b) = factory(PairParams {
        connections,
        connection_policy,
    })
    .await;
    (
        Node::start(a, driver, buffers).await,
        Node::start(b, driver, buffers).await,
    )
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
    let buffers = Buffers {
        receive: &[(16 * MIB, 9), (3 * MIB, 1)],
        send: &[(64 * KIB, 8), (16 * MIB, 2)],
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 1, policy, buffers).await;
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

/// A payload that the sink does not want does not affect the frames after it.
pub async fn skips_discarded_payloads(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    let sizes = [0, 1, 4096, 64 * KIB - 64, 3, MIB + 1, 7];
    let buffers = Buffers {
        receive: &[(2 * MIB, 2 * sizes.len() as u32)],
        send: &[(2 * MIB, 2 * sizes.len() as u32)],
    };
    let (a, b) = start(driver, &factory, 1, ConnectionPolicy::Shared, buffers).await;
    for node in [&a, &b] {
        for channel in [A, B] {
            node.open(
                channel,
                TrafficClass::Bulk,
                2 * MIB as u32,
                sizes.len() as u32,
            );
        }
    }
    b.state(|state| state.discarded.insert(B));
    for (sequence, size) in (1..).zip(sizes) {
        a.send(B, FrameClass::Bulk, sequence, &content(B, sequence, size));
        a.send(A, FrameClass::Bulk, sequence, &content(A, sequence, 1000));
    }
    b.wait(|state| state.received.len() == 2 * sizes.len())
        .await;
    b.state(|state| {
        for frame in &state.received {
            let sequence = frame.header.sequence.get();
            if frame.header.channel_id.get() == A.0 {
                assert!(frame.payload == content(A, sequence, 1000), "wrong content");
            } else {
                let len = frame.header.payload_len.get() as usize;
                assert_eq!(len, sizes[sequence as usize - 1]);
            }
        }
    });
    stop(a, b).await;
}

/// Each message of many channels arrives exactly once, over all connections.
pub async fn delivers_messages_of_many_channels_exactly_once(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const CHANNELS: u32 = 20;
    const MESSAGES: u64 = 50;
    let buffers = [(64 * KIB, 1000)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 4, policy, buffers).await;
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
    let buffers = [(32 * KIB, 500)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 3, policy, buffers).await;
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
    let buffers = [(MIB, 64)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 1, policy, buffers).await;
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
    let buffers = Buffers {
        receive: &[(64 * KIB, 40), (16 * KIB, 40)],
        send: &[(64 * KIB, 40), (100, 40)],
    };
    let policy = ConnectionPolicy::DedicatedControl;
    let (a, b) = start(driver, &factory, 2, policy, buffers).await;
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
    let buffers = [(MIB, 82)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 2, policy, buffers).await;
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
    let buffers = [(MIB, 8)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 2, policy, buffers).await;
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
    let buffers = [(MIB, 64)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 2, policy, buffers).await;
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
    let buffers = [(MIB, 32)];
    let buffers = Buffers {
        receive: &buffers,
        send: &buffers,
    };
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 2, policy, buffers).await;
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

const PLACEMENT_BUFFERS: Buffers<'_> = Buffers {
    receive: &[(4096, 16)],
    send: &[(4096, 16)],
};

fn pages(first: u64, count: u64) -> GuestRange {
    GuestRange {
        gpa: first * 4096,
        len: count * 4096,
    }
}

/// Guest memory is visible at the same address of the peer when the backend
/// reports the placement. The peer gets no frame.
///
/// Does nothing if the backend does not support direct placement.
pub async fn places_guest_memory(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 2, policy, PLACEMENT_BUFFERS).await;
    if a.description.direct_placement.is_none() {
        return stop(a, b).await;
    }
    for node in [&a, &b] {
        node.open_direct(A, 4096, 4);
    }
    let data = content(A, 1, GUEST_MEMORY_SIZE);
    a.guest_memory.write_at(0, &data).unwrap();
    const COUNT: u64 = 40;
    for id in 1..=COUNT {
        // More placements than the backend has permits. Some have two parts.
        let page = (id - 1) * 8;
        a.place(A, 0, id, &[pages(page, 3), pages(page + 4, 2)])
            .await;
    }
    for id in 1..=COUNT {
        let token = CompletionToken::Placement { channel: A, id };
        a.wait(|state| state.placed.contains(&token)).await;
        let page = (id as usize - 1) * 8;
        let mut placed = vec![0; 8 * 4096];
        b.guest_memory
            .read_at(page as u64 * 4096, &mut placed)
            .unwrap();
        let mut expected = data[page * 4096..][..8 * 4096].to_vec();
        for page in [3, 6, 7] {
            expected[page * 4096..][..4096].fill(0);
        }
        assert!(placed == expected, "placement {id}");
    }
    b.state(|state| assert!(state.received.is_empty()));
    a.state(|state| assert_eq!(state.completed.len(), COUNT as usize));
    stop(a, b).await;
}

/// A frame arrives after its own guest memory. If the backend has an order, it
/// also arrives after all earlier placements of its channel.
///
/// Does nothing if the backend does not support direct placement.
pub async fn delivers_frames_after_their_placements(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    const ROUNDS: u64 = 16;
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 3, policy, PLACEMENT_BUFFERS).await;
    let Some(ordering) = a.description.direct_placement else {
        return stop(a, b).await;
    };
    for node in [&a, &b] {
        node.open_direct(A, 4096, ROUNDS as u32);
    }
    a.guest_memory.fill_at(0, 1, GUEST_MEMORY_SIZE).unwrap();
    // Large placements, so that the frames could overtake them.
    for round in 0..ROUNDS {
        a.place(A, 0, round + 1, &[pages(round * 64, 32)]).await;
        a.place(A, round + 1, 0, &[pages(round * 64 + 32, 32)])
            .await;
    }
    b.wait(|state| state.received.len() as u64 == ROUNDS).await;
    a.wait(|state| state.placed.len() as u64 == 2 * ROUNDS)
        .await;
    b.state(|state| {
        for frame in &state.received {
            assert!(frame.payload.is_empty());
            let round = frame.header.sequence.get() - 1;
            let own = round * 64 + 32..round * 64 + 64;
            let before = 0..round * 64 + 64;
            let is_visible = |pages: std::ops::Range<u64>| {
                let pages = pages.start as usize..pages.end as usize;
                frame.pages[pages].iter().all(|&byte| byte == 1)
            };
            assert!(is_visible(own));
            assert!(ordering == PlacementOrdering::Unordered || is_visible(before));
        }
    });
    let expected = first_bytes(&a.guest_memory);
    assert!(
        first_bytes(&b.guest_memory)[..64 * ROUNDS as usize] == expected[..64 * ROUNDS as usize]
    );
    stop(a, b).await;
}

/// The backend gives out one permit for each free receive buffer of the peer,
/// independently for each channel.
///
/// Does nothing if the transport counts the credits.
pub async fn permits_match_the_receive_buffers(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 2, policy, PLACEMENT_BUFFERS).await;
    if a.description.credit_owner == CreditOwner::Transport {
        return stop(a, b).await;
    }
    for node in [&a, &b] {
        node.open(A, TrafficClass::Bulk, 4096, 3);
        node.open(B, TrafficClass::Bulk, 4096, 2);
    }
    let acquire = |channel| Box::pin(a.io.acquire_send_permit(channel));
    let mut permits: Vec<_> = (0..3)
        .map(|_| acquire(A).now_or_never().unwrap().unwrap())
        .collect();
    let mut waiting = acquire(A);
    assert!(waiting.as_mut().now_or_never().is_none());
    assert!(acquire(B).now_or_never().is_some());
    // An unused permit returns. So does the place of a canceled wait.
    permits.pop();
    let permit = waiting.await.unwrap();
    drop(permit);
    let mut canceled = acquire(A);
    let _granted = canceled.as_mut().now_or_never();
    drop((canceled, _granted, permits));
    // A used one returns when the peer has returned the buffer.
    for sequence in 1..=30 {
        let permit = acquire(A).await.unwrap();
        drop(permit);
        a.send(A, FrameClass::Bulk, sequence, &content(A, sequence, 100));
        b.wait(|state| state.received.len() as u64 == sequence)
            .await;
    }
    // None is lost, and none is added.
    let mut permits = Vec::new();
    for _ in 0..3 {
        permits.push(acquire(A).await.unwrap());
    }
    assert!(acquire(A).now_or_never().is_none());
    // The end of the backend ends the wait.
    let waiting = acquire(A);
    for node in [&a, &b] {
        node.io.expect_close();
    }
    let stop = async { futures::join!(a.shutdown(false), b.shutdown(false)) };
    let (result, _) = futures::join!(waiting, stop);
    assert!(result.is_err());
}

/// Fixed buffer memory is limited, is used again, and stays valid after the
/// backend is gone.
///
/// Does nothing if the backend allocates memory when it is needed.
pub async fn fixed_buffer_memory_is_used_again(
    driver: &DefaultDriver,
    factory: impl AsyncFn(PairParams) -> BackendPair,
) {
    let policy = ConnectionPolicy::Shared;
    let (a, b) = start(driver, &factory, 1, policy, PLACEMENT_BUFFERS).await;
    if a.description.buffer_memory == BufferMemoryKind::Dynamic {
        return stop(a, b).await;
    }
    let receive = |count| {
        let class = BufferClass {
            buffer_size: 4096,
            count,
            usage: BufferUsage::Receive,
        };
        BufferPool::allocate(a.io.memory(), class)
    };
    for _ in 0..3 {
        let pool = receive(16).unwrap();
        assert!(matches!(receive(1), Err(BackendError::ResourceExhausted)));
        drop(pool);
    }
    let pool = allocate(&*a.io, 100, 1, BufferUsage::Send);
    let mut lease = pool.try_acquire().unwrap();
    lease.fill(7);
    pool.disable_release_hook();
    stop(a, b).await;
    drop(pool);
    assert!(lease.iter().all(|&byte| byte == 7));
}
