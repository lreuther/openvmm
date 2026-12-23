// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for compressed messages.

use crate::support::*;
use futures::FutureExt;
use guestmem::GuestMemory;
use migration_transport::ChannelConfig;
use migration_transport::ChannelProtection;
use migration_transport::ChannelViolation;
use migration_transport::CompressionOverride;
use migration_transport::CompressionPolicy;
use migration_transport::FatalError;
use migration_transport::GuestMemoryMode;
use migration_transport::GuestRange;
use migration_transport::InstanceConfig;
use migration_transport::Message;
use migration_transport::ProtocolError;
use migration_transport::Role;
use migration_transport::SendOptions;
use migration_transport::SetupError;
use migration_transport::Threading;
use migration_transport::TrafficClass;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::LoopbackFaults;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameFlags;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use pal_async::timer::PolledTimer;
use std::time::Duration;
use test_with_tracing::test;
use zerocopy::FromZeros;

const BLOCK: usize = 16 * 1024;
const MESSAGE: usize = 8 * BLOCK;

fn compressing(driver: &DefaultDriver, role: Role) -> InstanceConfig {
    let mut config = config(driver, role);
    config.compression = CompressionPolicy::Lz4 {
        block_size: BlockSize::new(BLOCK as u32).unwrap(),
        required: true,
    };
    config.limits.max_message_size = MESSAGE as u32;
    config.limits.codec_pool_bytes = 1024 * 1024;
    config
}

type Nodes = (TransportInstance, TransportInstance);

async fn establish_compressing(
    driver: &DefaultDriver,
    connections: u32,
    change: impl Fn(&mut InstanceConfig),
) -> (Nodes, LoopbackFaults) {
    let loopback = LoopbackConfig {
        connections,
        jitter_seed: Some(1),
        ..Default::default()
    };
    let pair = LoopbackBackend::pair(&loopback);
    let faults = pair.0.faults();
    let [a, b] = [Role::Source, Role::Destination].map(|role| {
        let mut config = compressing(driver, role);
        change(&mut config);
        config
    });
    let (a, b) = within(driver, try_establish(pair, a, b)).await;
    ((a.unwrap(), b.unwrap()), faults)
}

/// Returns content whose blocks shrink to about a half.
fn half(len: usize) -> Vec<u8> {
    let mut content = content(3, len);
    for block in content.chunks_mut(BLOCK) {
        block[BLOCK / 2..].fill(0);
    }
    content
}

/// Returns content of which about a half of the blocks can be compressed.
fn mixed(seed: u64, len: usize) -> Vec<u8> {
    let mut content = content(seed, len);
    for part in content.chunks_mut(2 * BLOCK) {
        let half = part.len() / 2;
        part[..half].fill(seed as u8);
    }
    content
}

#[async_test]
async fn messages_requests_and_guest_memory_are_compressed(driver: DefaultDriver) {
    for dedicated in [false, true] {
        let memory = GuestMemory::allocate(MESSAGE);
        memory.write_at(0, &mixed(9, MESSAGE)).unwrap();
        let (nodes, _) = establish_compressing(&driver, 2, |config| {
            if dedicated {
                config.threading = Threading::Dedicated;
            }
            config.guest_memory = Some(memory.clone());
        })
        .await;
        let mut config = window(4, MESSAGE as u32);
        config.receive.in_order = true;
        config.receive.response_buffers = Some(1);
        config.guest_memory = GuestMemoryMode::Buffered;
        let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let options = SendOptions::default();
        let head = [7; 100];
        let guest = GuestRange {
            gpa: 50,
            len: (MESSAGE - 100) as u64,
        };
        let send = async {
            for i in 0..20 {
                let content = mixed(i, MESSAGE - i as usize * 1000);
                let message = Message::new().copy(&content);
                if i % 2 == 0 {
                    let _ticket = sender.send(message, &options).await.unwrap();
                } else {
                    let response = sender.request(message, &options).await.unwrap();
                    assert!(response.data() == mixed(i + 100, MESSAGE));
                    response.ack();
                }
            }
            let message = Message::new().copy(&head).guest_range(guest);
            let _ticket = sender.send(message, &options).await.unwrap();
        };
        let receive = async {
            for i in 0..20 {
                let message = receiver.recv().await.unwrap().unwrap();
                assert!(message.data() == mixed(i, MESSAGE - i as usize * 1000));
                if message.is_request() {
                    let content = mixed(i + 100, MESSAGE);
                    let response = Message::new().copy(&content);
                    message.respond(response, &options).await.unwrap();
                } else {
                    message.ack();
                }
            }
            let message = receiver.recv().await.unwrap().unwrap();
            assert_eq!(message.data()[..100], head);
            assert!(message.data()[100..] == mixed(9, MESSAGE)[50..MESSAGE - 50]);
            message.ack();
        };
        within(&driver, async { futures::join!(send, receive) }).await;
        for (node, messages) in [(&nodes.0, 21), (&nodes.1, 10)] {
            let stats = node.stats().compression.unwrap();
            assert!(stats.lz4_blocks >= messages && stats.raw_blocks >= messages);
            assert!(stats.encoded_bytes < stats.content_bytes * 3 / 4);
        }
        let stats = sender.stats();
        assert!(stats.wire_bytes_sent < stats.content_bytes_sent * 3 / 4);
        drop((sender, _a, _b, receiver));
        shut_down(&driver, nodes).await;
    }
}

/// The options of a message override those of its channel, which override the
/// ones of the instance. Some channels are never compressed.
#[async_test]
async fn compression_can_be_overridden(driver: DefaultDriver) {
    use CompressionOverride::Default as Inherit;
    use CompressionOverride::Off;
    use CompressionOverride::On;
    let (nodes, _) = establish_compressing(&driver, 1, |_| {}).await;
    let base = window(1, BLOCK as u32);
    let control = ChannelConfig {
        class: TrafficClass::Control,
        ..base
    };
    let opt_out = ChannelConfig {
        protection: ChannelProtection::OptOut,
        ..base
    };
    let content = vec![1; BLOCK];
    let small = vec![1; 1000];
    for (i, (mut config, channel, message, content, expected)) in [
        (base, Inherit, Inherit, &content, true),
        (base, Inherit, Off, &content, false),
        (base, Off, Inherit, &content, false),
        (base, Off, On, &content, true),
        (base, On, Off, &content, false),
        // Small messages are only compressed on request.
        (base, Inherit, Inherit, &small, false),
        (base, On, Inherit, &small, true),
        (base, Inherit, On, &small, true),
        (control, On, On, &content, false),
        (opt_out, On, On, &content, false),
    ]
    .into_iter()
    .enumerate()
    {
        config.send.compression = channel;
        let (a, b) = within(&driver, open(&nodes, &format!("{i}"), config, config)).await;
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let options = SendOptions::default().with_compression(message);
        let before = nodes.0.stats().compression.unwrap();
        let send = sender.send(Message::new().copy(content), &options);
        let _ticket = send.await.unwrap();
        let received = within(&driver, receiver.recv()).await.unwrap().unwrap();
        assert_eq!(received.data(), content);
        received.ack();
        let after = nodes.0.stats().compression.unwrap();
        assert_eq!(after != before, expected, "case {i}");
    }
    shut_down(&driver, nodes).await;
}

/// Compression needs the agreement of both nodes.
#[async_test]
async fn compression_is_negotiated(driver: DefaultDriver) {
    for required in [false, true] {
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let mut source = compressing(&driver, Role::Source);
        source.compression = CompressionPolicy::Lz4 {
            block_size: BlockSize::DEFAULT,
            required,
        };
        let destination = compressing(&driver, Role::Destination);
        let mut other = destination.clone();
        other.compression = CompressionPolicy::Off;
        let (a, b) = within(&driver, try_establish(pair, source, other)).await;
        if required {
            assert!(a.is_err() && b.is_err());
            continue;
        }
        let nodes = (a.unwrap(), b.unwrap());
        assert_eq!(nodes.0.negotiated().compression, None);
        assert!(nodes.0.stats().compression.is_none());
        // The options have no effect.
        let config = window(1, BLOCK as u32);
        let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let options = SendOptions::default().with_compression(CompressionOverride::On);
        let message = Message::new().copy(&[1; BLOCK]);
        let _ticket = sender.send(message, &options).await.unwrap();
        let received = within(&driver, receiver.recv()).await.unwrap().unwrap();
        assert_eq!(received.data(), [1; BLOCK]);
        received.ack();
        drop((sender, _a, _b, receiver));
        shut_down(&driver, nodes).await;
    }
    let mut config = compressing(&driver, Role::Source);
    config.limits.codec_pool_bytes = MESSAGE as u32;
    let backend = LoopbackBackend::pair(&LoopbackConfig::default()).0;
    assert!(matches!(
        TransportInstance::establish(Box::new(backend), config).await,
        Err(SetupError::InvalidConfig(_))
    ));
}

/// While a message waits for codec memory, its generation can end. It then
/// belongs to the next one.
#[async_test]
async fn a_generation_can_end_during_the_wait_for_memory(driver: DefaultDriver) {
    let (nodes, faults) = establish_compressing(&driver, 1, |config| {
        // One message of the maximum size.
        config.limits.codec_pool_bytes = 9 * 20 * 1024;
    })
    .await;
    let config = window(64, MESSAGE as u32);
    let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
    idle().await;
    faults.pause(0);
    let options = SendOptions::default();
    let content = half(MESSAGE);
    let message = || Message::new().copy(&content);
    let mut count = 0;
    let mut waiting = loop {
        let mut send = Box::pin(sender.send(message(), &options));
        idle().await;
        match send.as_mut().now_or_never() {
            Some(ticket) => drop(ticket.unwrap()),
            None => break send,
        }
        count += 1;
    };
    assert!((1..64).contains(&count), "{count}");
    sender.end_generation(0).unwrap();
    // A canceled send returns what it has.
    let mut canceled = Box::pin(sender.send(message(), &options));
    assert!(canceled.as_mut().now_or_never().is_none());
    drop(canceled);
    let begin = sender.begin_generation(1);
    let resume = async {
        assert!(waiting.as_mut().now_or_never().is_none());
        faults.resume(0);
        for _ in 0..count {
            let message = receiver.recv().await.unwrap().unwrap();
            assert_eq!(message.generation(), 0);
            message.ack();
        }
    };
    within(&driver, async { futures::join!(begin, resume) })
        .await
        .0
        .unwrap();
    let _ticket = within(&driver, waiting).await.unwrap();
    let last = within(&driver, receiver.recv()).await.unwrap().unwrap();
    assert_eq!((last.generation(), last.sequence()), (1, count + 1));
    last.ack();
    drop((sender, _a, _b, receiver));
    shut_down(&driver, nodes).await;
}

/// A wait for codec memory ends when the channel ends, although a stalled
/// connection holds the memory.
#[async_test]
async fn a_wait_for_memory_ends_with_the_channel(driver: DefaultDriver) {
    let (nodes, faults) = establish_compressing(&driver, 1, |config| {
        config.limits.codec_pool_bytes = 9 * 20 * 1024;
    })
    .await;
    let config = window(64, MESSAGE as u32);
    let (a, _b) = within(&driver, open(&nodes, "channel", config, config)).await;
    let (sender, _receiver) = a.split();
    idle().await;
    faults.pause(0);
    let options = SendOptions::default();
    let content = half(MESSAGE);
    let mut waiting = loop {
        let mut send = Box::pin(sender.send(Message::new().copy(&content), &options));
        idle().await;
        match send.as_mut().now_or_never() {
            Some(ticket) => drop(ticket.unwrap()),
            None => break send,
        }
    };
    let mut finish = Box::pin(sender.finish());
    assert!(finish.as_mut().now_or_never().is_none());
    assert!(matches!(
        waiting.as_mut().now_or_never(),
        Some(Err(TransportError::ChannelClosed))
    ));
}

/// Nodes with work in all stages of the codec can fail at any time.
#[async_test]
async fn a_failure_ends_all_work(driver: DefaultDriver) {
    for delay in [0, 1, 3, 10] {
        let (nodes, faults) = establish_compressing(&driver, 2, |config| {
            config.threading = Threading::Dedicated;
            config.codec_threads = 3;
        })
        .await;
        let config = window(16, MESSAGE as u32);
        let (a, b) = within(&driver, open(&nodes, "channel", config, config)).await;
        let ((sender, _a), (_b, mut receiver)) = (a.split(), b.split());
        let content = mixed(1, MESSAGE);
        let send = async {
            loop {
                let message = Message::new().copy(&content);
                if let Err(error) = sender.send(message, &SendOptions::default()).await {
                    return error;
                }
            }
        };
        let receive = async {
            loop {
                match receiver.recv().await {
                    Ok(message) => {
                        let message = message.unwrap();
                        assert!(message.data() == content);
                        message.ack();
                    }
                    Err(error) => return error,
                }
            }
        };
        let fail = async {
            let mut timer = PolledTimer::new(&driver);
            timer.sleep(Duration::from_millis(delay)).await;
            faults.disconnect(1);
        };
        let (a, b, ()) = within(&driver, async { futures::join!(send, receive, fail) }).await;
        for error in [a, b] {
            assert!(matches!(error, TransportError::Failed(_)), "{error:?}");
        }
        drop((sender, _a, _b, receiver));
        let results = within(&driver, async {
            futures::join!(nodes.0.shutdown(), nodes.1.shutdown())
        });
        let (a, b) = results.await;
        assert!(a.is_err() && b.is_err());
    }
}

/// Sends a compressed frame as a handcrafted peer, and returns the result of the
/// receiver. The payload is valid before `change`.
async fn receive_compressed(
    driver: &DefaultDriver,
    config: ChannelConfig,
    change: impl FnOnce(&mut Vec<u8>),
) -> Result<Vec<u8>, TransportError> {
    const CHANNEL: u32 = 0x8000_0001;
    let mut capabilities = capabilities(1);
    capabilities.insert(0, lz4(BLOCK as u32, true));
    let source = compressing(driver, Role::Source);
    let (instance, peer) = establish_with_peer(driver, source, &capabilities).await;
    let instance = instance.unwrap();
    peer.send(&ControlMessage::ChannelOpen {
        channel: CHANNEL,
        key: "channel",
        receive: ReceiveParameters {
            buffer_size: 100,
            buffer_count: 1,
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
    // The instance accepts the proposal instead of sending its own.
    idle().await;
    let key = key("channel");
    let channel = within(driver, instance.open_channel(&key, config)).await;
    let (_sender, mut receiver) = channel.unwrap().split();
    // The header, an entry for an uncompressed block, and the block.
    let mut payload: Vec<_> = [100, BLOCK as u32, 1, 0, 1, 100]
        .iter()
        .flat_map(|word: &u32| word.to_le_bytes())
        .chain([5; 100])
        .collect();
    change(&mut payload);
    let header = FrameHeader {
        frame_type: FrameType::DATA,
        flags: FrameFlags::new().with_compressed(true).into_bits().into(),
        channel_id: CHANNEL.into(),
        payload_len: (payload.len() as u32).into(),
        content_len: 100.into(),
        sequence: 1.into(),
        ..FrameHeader::new_zeroed()
    };
    let extensions = ExtensionBytes::new();
    peer.raw.send(0, &header, &extensions, &payload);
    let message = within(driver, receiver.recv()).await?.unwrap();
    let content = message.data().to_vec();
    message.ack();
    Ok(content)
}

#[async_test]
async fn invalid_compressed_frames_fail_the_instance(driver: DefaultDriver) {
    let config = window(1, BLOCK as u32);
    let result = receive_compressed(&driver, config, |_| {}).await;
    assert_eq!(result.unwrap(), [5; 100]);

    let error =
        async |config, change: fn(&mut Vec<u8>)| match receive_compressed(&driver, config, change)
            .await
        {
            Err(TransportError::Failed(error)) => error,
            result => panic!("{result:?}"),
        };
    let result = error(config, |payload| payload[8] = 2).await;
    assert!(matches!(
        &*result,
        FatalError::Protocol(ProtocolError::Block(_))
    ));
    // The block claims to be compressed, but it is not.
    let result = error(config, |payload| {
        payload[16] = 2;
        payload[20] = 99;
        payload.pop();
    })
    .await;
    assert!(matches!(
        &*result,
        FatalError::Protocol(ProtocolError::Decompression)
    ));
    let control = ChannelConfig {
        class: TrafficClass::Control,
        ..config
    };
    let opt_out = ChannelConfig {
        protection: ChannelProtection::OptOut,
        ..config
    };
    for config in [control, opt_out] {
        let result = error(config, |_| {}).await;
        assert!(matches!(
            &*result,
            FatalError::Protocol(ProtocolError::Channel {
                violation: ChannelViolation::CompressionNotAllowed,
                ..
            })
        ));
    }
}
