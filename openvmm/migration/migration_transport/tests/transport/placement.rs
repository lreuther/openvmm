// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for backends that place guest memory directly, allocate their buffer
//! memory at setup, and limit the messages in flight.

use crate::support::*;
use futures::FutureExt;
use guestmem::GuestMemory;
use migration_transport::AbortReason;
use migration_transport::ChannelConfig;
use migration_transport::ChannelOpenError;
use migration_transport::ChannelViolation;
use migration_transport::FatalError;
use migration_transport::GuestMemoryMode;
use migration_transport::GuestRange;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::PlacementOrdering;
use migration_transport::Protection;
use migration_transport::ProtectionPolicy;
use migration_transport::ProtocolError;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::SetupError;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport::backend::LinkEncryption;
use migration_transport::buffer::BufferClass;
use migration_transport::buffer::BufferUsage;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::LoopbackFaults;
use migration_transport_loopback::PlacementProfile;
use migration_transport_protocol::capability::LinkCoverage;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameFlags;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use test_with_tracing::test;
use zerocopy::FromZeros;

const MEMORY: usize = 256 * 1024;
const BUFFER: u32 = 4096;

struct Nodes {
    nodes: (TransportInstance, TransportInstance),
    /// The faults of the source.
    faults: LoopbackFaults,
    source: GuestMemory,
    destination: GuestMemory,
}

fn reservations(count: u32) -> Vec<BufferClass> {
    [
        BufferUsage::Send,
        BufferUsage::Receive,
        BufferUsage::Response,
        BufferUsage::Terminal,
    ]
    .map(|usage| BufferClass {
        buffer_size: BUFFER,
        count,
        usage,
    })
    .to_vec()
}

fn loopback(connections: u32, placement: PlacementProfile) -> LoopbackConfig {
    LoopbackConfig {
        connections,
        placement: Some(placement),
        ..Default::default()
    }
}

async fn establish_placing(
    driver: &DefaultDriver,
    loopback: &LoopbackConfig,
    change: impl Fn(&mut InstanceConfig),
) -> Nodes {
    let memory = || GuestMemory::allocate(MEMORY);
    let (source, destination) = (memory(), memory());
    source.write_at(0, &content(1, MEMORY)).unwrap();
    let pair = LoopbackBackend::pair(loopback);
    let faults = pair.0.faults();
    let config = |role, memory: &GuestMemory| {
        let mut config = config(driver, role);
        config.guest_memory = Some(memory.clone());
        config.buffer_reservations = reservations(64);
        change(&mut config);
        config
    };
    let configs = (
        config(Role::Source, &source),
        config(Role::Destination, &destination),
    );
    let (a, b) = within(driver, try_establish(pair, configs.0, configs.1)).await;
    Nodes {
        nodes: (a.unwrap(), b.unwrap()),
        faults,
        source,
        destination,
    }
}

fn direct(window_size: u32) -> ChannelConfig {
    ChannelConfig {
        guest_memory: GuestMemoryMode::DirectPlacement,
        ..window(window_size, BUFFER)
    }
}

fn range(page: u64, pages: u64) -> GuestRange {
    GuestRange {
        gpa: page * 4096,
        len: pages * 4096,
    }
}

impl Nodes {
    fn is_placed(&self, range: GuestRange) -> bool {
        let read = |memory: &GuestMemory| {
            let mut content = vec![0; range.len as usize];
            memory.read_at(range.gpa, &mut content).unwrap();
            content
        };
        read(&self.source) == read(&self.destination)
    }
}

/// The peer gets the memory without a message. A ticket completes when it is
/// visible there.
#[async_test]
async fn guest_memory_is_placed_without_a_message(driver: DefaultDriver) {
    for ordering in [
        PlacementOrdering::OrderedWithFrames,
        PlacementOrdering::Unordered,
    ] {
        let profile = PlacementProfile {
            ordering,
            ..Default::default()
        };
        let nodes = establish_placing(&driver, &loopback(2, profile), |_| {}).await;
        assert_eq!(nodes.nodes.0.negotiated().direct_placement, Some(ordering));
        assert!(nodes.nodes.0.negotiated().backend_credits);
        // The receive window does not limit placements.
        let config = direct(1);
        let (a, b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let options = SendOptions::default();
        let mut tickets = Vec::new();
        for i in 0..5 {
            let message = Message::new()
                .guest_range(range(i * 8, 2))
                .guest_range(range(i * 8 + 4, 1));
            let ticket = within(&driver, sender.send(message, &options))
                .await
                .unwrap();
            assert_eq!(ticket.sequence(), None);
            tickets.push((i, ticket));
        }
        for (i, ticket) in tickets {
            within(&driver, ticket.completed()).await.unwrap();
            assert!(nodes.is_placed(range(i * 8, 2)) && nodes.is_placed(range(i * 8 + 4, 1)));
            assert!(!nodes.is_placed(range(i * 8 + 2, 1)));
        }
        let stats = sender.stats();
        assert_eq!(
            (stats.messages_sent, stats.content_bytes_sent),
            (5, 5 * 3 * 4096)
        );
        assert_eq!(stats.outstanding, 0);
        assert!(receiver.recv().now_or_never().is_none());
        within(&driver, sender.finish()).await.unwrap();
        assert!(within(&driver, receiver.recv()).await.unwrap().is_none());
        drop((sender, _a, _b, receiver));
        shut_down(&driver, nodes.nodes).await;
    }
}

/// A message arrives after its own guest memory. With an ordering, the later
/// messages of the channel do, too.
#[async_test]
async fn frames_follow_their_placements(driver: DefaultDriver) {
    for ordering in [
        PlacementOrdering::OrderedWithFrames,
        PlacementOrdering::Unordered,
    ] {
        let profile = PlacementProfile {
            ordering,
            ..Default::default()
        };
        let nodes = establish_placing(&driver, &loopback(3, profile), |_| {}).await;
        let config = direct(4);
        let (a, b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let (c, d) = within(&driver, open(&nodes.nodes, "other", config, config)).await;
        let ((other_sender, _c), (_d, mut other_receiver)) = (c.split(), d.split());
        let options = SendOptions::default();
        let pages = range(3, 2);
        let message = || Message::new().copy(b"with memory").guest_range(pages);

        nodes.faults.pause_placements();
        let ticket = sender.send(message(), &options).await.unwrap();
        assert_eq!(ticket.sequence(), Some(1));
        let _ticket = sender
            .send(Message::new().copy(b"later"), &options)
            .await
            .unwrap();
        let _ticket = other_sender
            .send(Message::new().copy(b"other"), &options)
            .await
            .unwrap();
        let other = within(&driver, other_receiver.recv()).await.unwrap();
        assert_eq!(other.unwrap().data(), b"other");
        idle().await;
        if ordering == PlacementOrdering::OrderedWithFrames {
            assert!(receiver.recv().now_or_never().is_none());
        } else {
            let later = within(&driver, receiver.recv()).await.unwrap().unwrap();
            assert_eq!(later.data(), b"later");
            later.ack();
            assert!(receiver.recv().now_or_never().is_none());
        }
        assert!(!nodes.is_placed(pages));
        nodes.faults.resume_placements();
        let first = within(&driver, receiver.recv()).await.unwrap().unwrap();
        assert!(nodes.is_placed(pages));
        // The guest memory is not part of the message.
        assert_eq!((first.sequence(), first.data()), (1, &b"with memory"[..]));
        first.ack();
        if ordering == PlacementOrdering::OrderedWithFrames {
            within(&driver, receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .ack();
        }
        within(&driver, ticket.completed()).await.unwrap();

        drop((other_sender, _c, _d, other_receiver));
        drop((sender, _a, _b, receiver));
        shut_down(&driver, nodes.nodes).await;
    }
}

#[async_test]
async fn requests_place_memory_and_responses_do_not(driver: DefaultDriver) {
    let nodes = establish_placing(&driver, &loopback(1, Default::default()), |_| {}).await;
    let mut config = direct(2);
    config.receive.response_buffers = Some(1);
    let (a, b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = SendOptions::default();
    let request = sender.request(Message::new().guest_range(range(10, 1)), &options);
    let respond = async {
        let request = receiver.recv().await.unwrap().unwrap();
        assert!(nodes.is_placed(range(10, 1)));
        assert!(request.data().is_empty());
        let response = Message::new().guest_range(range(11, 1));
        request.respond(response, &options).await
    };
    let (request, respond) = within(&driver, async { futures::join!(request, respond) }).await;
    assert!(matches!(respond, Err(TransportError::InvalidArgument(_))));
    assert!(matches!(request, Err(TransportError::PeerRejected { .. })));
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes.nodes).await;
}

/// Flush, finish and the start of a dependent generation wait for guest memory
/// that is not visible yet.
#[async_test]
async fn barriers_wait_for_placements(driver: DefaultDriver) {
    let nodes = establish_placing(&driver, &loopback(1, Default::default()), |_| {}).await;
    let config = direct(2);
    let (a, _b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
    let (c, _d) = within(&driver, open(&nodes.nodes, "state", config, config)).await;
    let ((memory, _a), (state, _c)) = (a.split(), c.split());
    let dependencies = [memory.id()];
    let source = &nodes.nodes.0;
    source
        .set_generation_dependencies(state.id(), &dependencies)
        .unwrap();
    let options = SendOptions::default();
    let place = |page| Message::new().guest_range(range(page, 1));

    nodes.faults.pause_placements();
    let _ticket = memory.send(place(0), &options).await.unwrap();
    memory.end_generation(0).unwrap();
    // This placement belongs to the next generation.
    let mut next = Box::pin(memory.send(place(1), &options));
    assert!(next.as_mut().now_or_never().is_none());
    let mut flush = Box::pin(memory.flush());
    let mut barrier = Box::pin(state.begin_generation(1));
    for _ in 0..3 {
        idle().await;
        assert!(flush.as_mut().now_or_never().is_none());
        assert!(barrier.as_mut().now_or_never().is_none());
    }
    nodes.faults.resume_placements();
    within(&driver, async { futures::try_join!(flush, barrier) })
        .await
        .unwrap();
    assert!(nodes.is_placed(range(0, 1)) && !nodes.is_placed(range(1, 1)));

    memory.begin_generation(1).await.unwrap();
    nodes.faults.pause_placements();
    let _ticket = within(&driver, next).await.unwrap();
    let mut finish = Box::pin(memory.finish());
    idle().await;
    assert!(finish.as_mut().now_or_never().is_none());
    nodes.faults.resume_placements();
    within(&driver, finish).await.unwrap();
    assert!(nodes.is_placed(range(1, 1)));
    drop((memory, state, _a, _b, _c, _d));
    shut_down(&driver, nodes.nodes).await;
}

/// The backend limits the placements in progress. Permits that are not used
/// return.
#[async_test]
async fn placement_permits_limit_the_placements(driver: DefaultDriver) {
    let profile = PlacementProfile {
        max_placements: 2,
        ..Default::default()
    };
    let nodes = establish_placing(&driver, &loopback(1, profile), |_| {}).await;
    let config = direct(1);
    let (a, _b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
    let (sender, _a) = a.split();
    let options = SendOptions::default();
    let send = |page| sender.send(Message::new().guest_range(range(page, 1)), &options);
    nodes.faults.pause_placements();
    for page in 0..2 {
        let _ticket = send(page).now_or_never().unwrap().unwrap();
    }
    let mut waiting: Vec<_> = (2..5).map(|page| Box::pin(send(page))).collect();
    for send in &mut waiting {
        idle().await;
        assert!(send.as_mut().now_or_never().is_none());
    }
    drop(waiting.remove(0));
    nodes.faults.resume_placements();
    for send in waiting {
        let _ticket = within(&driver, send).await.unwrap();
    }
    within(&driver, sender.flush()).await.unwrap();
    assert!(!nodes.is_placed(range(2, 1)));
    assert!(nodes.is_placed(range(3, 2)));

    // A wait for a permit ends with the channel.
    nodes.faults.pause_placements();
    for page in 5..7 {
        let _ticket = send(page).now_or_never().unwrap().unwrap();
    }
    let mut waiting = Box::pin(send(7));
    assert!(waiting.as_mut().now_or_never().is_none());
    let mut finish = Box::pin(sender.finish());
    assert!(finish.as_mut().now_or_never().is_none());
    assert!(matches!(
        waiting.now_or_never(),
        Some(Err(TransportError::ChannelClosed))
    ));
    nodes.faults.resume_placements();
    within(&driver, finish).await.unwrap();
    drop((sender, _a, _b));
    shut_down(&driver, nodes.nodes).await;
}

/// Each message needs a free receive buffer of the peer. The backend learns
/// when a buffer is free again, exactly once for each message.
#[async_test]
async fn send_permits_follow_the_receive_buffers(driver: DefaultDriver) {
    let nodes = establish_placing(&driver, &loopback(1, Default::default()), |_| {}).await;
    let config = direct(3);
    let (a, b) = within(&driver, open(&nodes.nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = SendOptions::default();
    let free = || nodes.faults.free_receive_buffers(sender.id()).unwrap();
    for round in 0..20 {
        assert_eq!(free(), 3);
        let mut messages = Vec::new();
        for i in 0..3 {
            let _ticket = sender.send(Message::new(), &options).await.unwrap();
            assert_eq!(free(), 2 - i);
            messages.push(within(&driver, receiver.recv()).await.unwrap().unwrap());
        }
        let mut waiting = Box::pin(sender.send(Message::new(), &options));
        assert!(waiting.as_mut().now_or_never().is_none());
        // The window counts, too: the first message holds it back.
        let first = messages.remove(0);
        for message in messages {
            message.ack_now();
        }
        idle().await;
        assert_eq!(free(), 2);
        assert!(waiting.as_mut().now_or_never().is_none());
        if round % 2 == 0 {
            first.ack_now();
            let _ticket = within(&driver, waiting).await.unwrap();
            let last = within(&driver, receiver.recv()).await.unwrap();
            last.unwrap().ack_now();
        } else {
            // A canceled send returns its permit.
            drop(waiting);
            first.ack_now();
        }
        within(&driver, sender.flush()).await.unwrap();
    }
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes.nodes).await;
}

/// An abort completes after the placements in progress, so that the memory of
/// the destination does not change any more.
#[async_test]
async fn an_abort_waits_for_placements(driver: DefaultDriver) {
    let nodes = establish_placing(&driver, &loopback(2, Default::default()), |_| {}).await;
    let config = direct(2);
    let (a, _b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
    let (sender, _a) = a.split();
    let options = SendOptions::default();
    nodes.faults.pause_placements();
    let mut tickets = Vec::new();
    for page in 0..4 {
        let message = Message::new().guest_range(range(page, 1));
        tickets.push(sender.send(message, &options).await.unwrap());
    }
    idle().await;
    let (source, destination) = &nodes.nodes;
    source.abort(AbortReason {
        code: 1,
        text: String::new(),
    });
    for ticket in tickets {
        let result = within(&driver, ticket.completed()).await;
        assert!(matches!(result, Err(TransportError::Aborted { .. })));
    }
    let mut quiesced =
        Box::pin(async { futures::join!(source.quiesced(), destination.quiesced()) });
    idle().await;
    assert!(quiesced.as_mut().now_or_never().is_none());
    nodes.faults.resume_placements();
    within(&driver, quiesced).await;
    drop((sender, _a, _b));
    shut_down(&driver, nodes.nodes).await;
}

#[async_test]
async fn a_failed_placement_fails_the_instances(driver: DefaultDriver) {
    let nodes = establish_placing(&driver, &loopback(1, Default::default()), |_| {}).await;
    let config = direct(2);
    let (a, b) = within(&driver, open(&nodes.nodes, "memory", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    nodes.faults.fail_next_placement();
    let message = Message::new().guest_range(range(0, 1));
    let ticket = sender.send(message, &SendOptions::default()).await.unwrap();
    let result = within(&driver, ticket.completed()).await;
    assert!(
        matches!(result, Err(TransportError::Failed(_))),
        "{result:?}"
    );
    let result = within(&driver, receiver.recv()).await;
    assert!(matches!(result, Err(TransportError::Failed(_))));
    assert!(!nodes.is_placed(range(0, 1)));
}

/// The buffers of a channel come from the memory that exists since the setup.
#[async_test]
async fn channels_share_fixed_buffer_memory(driver: DefaultDriver) {
    let nodes = establish_placing(&driver, &loopback(1, Default::default()), |config| {
        config.buffer_reservations = reservations(10);
        // Used up by one channel.
        config.buffer_reservations[1].count = 4;
    })
    .await;
    let config = direct(4);
    let second = key("second");
    for _ in 0..3 {
        let first = within(&driver, open(&nodes.nodes, "first", config, config)).await;
        let result = nodes.nodes.0.open_channel(&second, config);
        assert!(matches!(
            within(&driver, result).await,
            Err(ChannelOpenError::ResourceExhausted)
        ));
        let (a, b) = first;
        within(&driver, async { futures::try_join!(a.close(), b.close()) })
            .await
            .unwrap();
        idle().await;
    }
    shut_down(&driver, nodes.nodes).await;
}

/// Compression and fixed memory work together.
#[async_test]
async fn compressed_messages_use_fixed_memory(driver: DefaultDriver) {
    const LEN: usize = 64 * 1024;
    let nodes = establish_placing(&driver, &loopback(2, Default::default()), |config| {
        config.compression = migration_transport::CompressionPolicy::Lz4 {
            block_size: migration_transport::BlockSize::MIN,
            required: true,
        };
        config.limits.max_message_size = LEN as u32;
        config.limits.codec_pool_bytes = 256 * 1024;
        for class in &mut config.buffer_reservations {
            class.buffer_size = LEN as u32;
        }
    })
    .await;
    let config = ChannelConfig {
        guest_memory: GuestMemoryMode::DirectPlacement,
        ..window(4, LEN as u32)
    };
    let (a, b) = within(&driver, open(&nodes.nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    let options = SendOptions::default();
    let content = vec![5; LEN];
    let send = async {
        for i in 0..20 {
            // A message that places memory is not compressed.
            let mut message = Message::new().copy(&content);
            if i % 4 == 0 {
                message = message.guest_range(range(i, 1));
            }
            let _ticket = sender.send(message, &options).await.unwrap();
        }
    };
    let receive = async {
        for _ in 0..20 {
            let message = receiver.recv().await.unwrap().unwrap();
            assert!(message.data() == content);
            message.ack();
        }
    };
    within(&driver, async { futures::join!(send, receive) }).await;
    let stats = nodes.nodes.0.stats().compression.unwrap();
    assert_eq!(stats.content_bytes, 15 * LEN as u64);
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes.nodes).await;
}

/// Each combination of policies has one result, and no node gets less than it
/// requires.
#[async_test]
async fn link_encryption_can_satisfy_a_policy(driver: DefaultDriver) {
    use ProtectionPolicy::*;
    let all = LinkCoverage::new()
        .with_frames(true)
        .with_placed_data(true)
        .with_negotiation(true);
    let partial = [
        all.with_frames(false),
        all.with_placed_data(false),
        all.with_negotiation(false),
    ];
    let mut cases = vec![
        (None, None, Some(all), Ok(Protection::None)),
        (
            SoftwareOrLink,
            SoftwareOrLink,
            Some(all),
            Ok(Protection::Link),
        ),
        (SoftwareOrLink, SoftwareOrLink, Option::None, Err(true)),
        (SoftwareOrLink, None, Some(all), Err(false)),
        (None, SoftwareOrLink, Some(all), Err(false)),
    ];
    cases.extend(
        partial.map(|coverage| (SoftwareOrLink, SoftwareOrLink, Some(coverage), Err(true))),
    );
    for (source, destination, coverage, expected) in cases {
        let profile = PlacementProfile {
            link_encryption: coverage.map(|coverage| LinkEncryption {
                mechanism: 7,
                coverage,
            }),
            ..Default::default()
        };
        let pair = LoopbackBackend::pair(&loopback(1, profile));
        let config = |role, policy| {
            let mut config = config(&driver, role);
            config.protection = policy;
            config
        };
        let (a, b) = within(
            &driver,
            try_establish(
                pair,
                config(Role::Source, source),
                config(Role::Destination, destination),
            ),
        )
        .await;
        match expected {
            Ok(protection) => {
                let nodes = (a.unwrap(), b.unwrap());
                for node in [&nodes.0, &nodes.1] {
                    assert_eq!(node.negotiated().protection, protection);
                }
                shut_down(&driver, nodes).await;
            }
            Err(is_unavailable) => {
                for error in [a.err().unwrap(), b.err().unwrap()] {
                    let matches = if is_unavailable {
                        matches!(error, SetupError::SoftwareEncryptionUnavailable)
                    } else {
                        matches!(error, SetupError::ProtectionMismatch)
                    };
                    assert!(matches, "{source:?} {destination:?}: {error:?}");
                }
            }
        }
    }
}

/// A peer cannot claim to have placed memory on another channel.
#[async_test]
async fn a_placed_frame_needs_direct_placement(driver: DefaultDriver) {
    const CHANNEL: u32 = 0x8000_0001;
    let source = config(&driver, Role::Source);
    let (instance, peer) = establish_with_peer(&driver, source, &capabilities(1)).await;
    let instance = instance.unwrap();
    let config = window(1, 100);
    peer.send(&ControlMessage::ChannelOpen {
        channel: CHANNEL,
        key: "channel",
        receive: ReceiveParameters {
            buffer_size: 0,
            buffer_count: 0,
            response_buffers: 0,
            in_order: false,
        },
        agreement: ChannelAgreement {
            guest_memory: config.guest_memory,
            protection: config.protection,
            class: config.class,
            abort_scope: config.abort_scope,
        },
    });
    idle().await;
    let key = key("channel");
    let channel = within(&driver, instance.open_channel(&key, config)).await;
    let (_sender, mut receiver) = channel.unwrap().split();
    let header = FrameHeader {
        frame_type: FrameType::DATA,
        flags: FrameFlags::new().with_placed(true).into_bits().into(),
        channel_id: CHANNEL.into(),
        sequence: 1.into(),
        ..FrameHeader::new_zeroed()
    };
    peer.raw.send(0, &header, &ExtensionBytes::new(), &[]);
    let Err(TransportError::Failed(error)) = within(&driver, receiver.recv()).await else {
        panic!("the frame was accepted");
    };
    assert!(matches!(
        &*error,
        FatalError::Protocol(ProtocolError::Channel {
            violation: ChannelViolation::PlacementNotAllowed,
            ..
        })
    ));
}
