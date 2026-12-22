// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends arbitrary compressed payloads to an instance.
//!
//! A simple decoder decides whether a payload is valid. The instance must
//! deliver exactly the valid ones, with the same content.

#![cfg_attr(all(target_os = "linux", target_env = "gnu"), no_main)]

use arbitrary::Arbitrary;
use migration_transport::BlockSize;
use migration_transport::ChannelConfig;
use migration_transport::ChannelKey;
use migration_transport::CompressionPolicy;
use migration_transport::ConnectionPolicy;
use migration_transport::InstanceConfig;
use migration_transport::ReceiveConfig;
use migration_transport::Role;
use migration_transport::Threading;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::RawPeer;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::capability::Capability;
use migration_transport_protocol::capability::ControlPath;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::capability::ProtectionPolicy;
use migration_transport_protocol::capability::encode_capabilities;
use migration_transport_protocol::control::AbortScope;
use migration_transport_protocol::control::ChannelAgreement;
use migration_transport_protocol::control::ChannelProtection;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::control::GuestMemoryMode;
use migration_transport_protocol::control::ReceiveParameters;
use migration_transport_protocol::control::TrafficClass;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameFlags;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use std::sync::Arc;
use xtask_fuzz::fuzz_target;
use zerocopy::FromZeros;

const BLOCK_SIZE: usize = BlockSize::MIN.get() as usize;

/// The size of the receive buffer.
const MAX_CONTENT: usize = 3 * BLOCK_SIZE;

const CHANNEL: u32 = 1 << 31 | 1;

#[derive(Debug, Arbitrary)]
struct Input<'a> {
    content_len: u16,
    blocks: Vec<Block<'a>>,
    /// Replaces a byte of the payload.
    change: Option<(u16, u8)>,
}

#[derive(Debug, Arbitrary)]
enum Block<'a> {
    Zero,
    /// Repeats the bytes until the block is full.
    Raw(&'a [u8]),
    /// Compresses the repeated bytes.
    Compressed(&'a [u8]),
    /// Not necessarily valid.
    Lz4(&'a [u8]),
}

/// Returns the payload of a frame. It is valid for most inputs.
fn encode(input: &Input<'_>, content_len: usize) -> Vec<u8> {
    let count = content_len.div_ceil(BLOCK_SIZE);
    let mut payload = Vec::new();
    for value in [content_len, BLOCK_SIZE, count, 0] {
        payload.extend_from_slice(&(value as u32).to_le_bytes());
    }
    let mut encoded = Vec::new();
    for i in 0..count {
        let len = BLOCK_SIZE.min(content_len - i * BLOCK_SIZE);
        let repeat = |bytes: &[u8]| -> Vec<u8> {
            let bytes = if bytes.is_empty() { &[1] } else { bytes };
            bytes.iter().copied().cycle().take(len).collect()
        };
        let (kind, block) = match input.blocks.get(i) {
            None | Some(Block::Zero) => (3, vec![]),
            Some(Block::Raw(bytes)) => (1, repeat(bytes)),
            Some(Block::Compressed(bytes)) => (2, lz4_flex::block::compress(&repeat(bytes))),
            Some(Block::Lz4(bytes)) => (2, bytes.to_vec()),
        };
        payload.extend_from_slice(&[kind, 0, 0, 0]);
        payload.extend_from_slice(&(block.len() as u32).to_le_bytes());
        encoded.extend(block);
    }
    payload.extend(encoded);
    if let Some((position, value)) = input.change {
        let index = position as usize % payload.len();
        payload[index] = value;
    }
    payload
}

/// Returns the content of a payload, or `None` if it is invalid.
fn decode(payload: &[u8], content_len: usize) -> Option<Vec<u8>> {
    let word = |position: usize| {
        let bytes = payload.get(position..position + 4)?;
        Some(u32::from_le_bytes(bytes.try_into().ok()?) as usize)
    };
    let count = content_len.div_ceil(BLOCK_SIZE);
    let head = [word(0)?, word(4)?, word(8)?, word(12)?];
    if head != [content_len, BLOCK_SIZE, count, 0] {
        return None;
    }
    let mut content = Vec::new();
    let mut rest = &payload[16 + 8 * count..];
    for i in 0..count {
        let len = BLOCK_SIZE.min(content_len - i * BLOCK_SIZE);
        let encoded_len = word(16 + 8 * i + 4)?;
        let (encoded, tail) = rest.split_at_checked(encoded_len)?;
        rest = tail;
        match word(16 + 8 * i)? {
            1 if encoded.len() == len => content.extend_from_slice(encoded),
            2 if !encoded.is_empty() && encoded.len() < len => {
                let block = lz4_flex::block::decompress(encoded, len).ok()?;
                if block.len() != len {
                    return None;
                }
                content.extend(block);
            }
            3 if encoded.is_empty() => content.resize(content.len() + len, 0),
            _ => return None,
        }
    }
    rest.is_empty().then_some(content)
}

fn send_control(raw: &RawPeer, sequence: u64, frame_type: FrameType, payload: &[u8]) {
    let len = payload.len() as u32;
    let header = FrameHeader {
        frame_type,
        payload_len: len.into(),
        content_len: len.into(),
        sequence: sequence.into(),
        ..FrameHeader::new_zeroed()
    };
    raw.send(0, &header, &ExtensionBytes::new(), payload);
}

/// Sends the frames that establish the instance and open a channel.
fn setup(raw: &RawPeer) {
    let send = |sequence, message: ControlMessage<'_>| {
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        let len = message.encode(&mut payload).unwrap();
        send_control(raw, sequence, message.frame_type(), &payload[..len]);
    };
    send(
        1,
        ControlMessage::Hello {
            min_version: 1,
            max_version: 1,
            role: migration_transport_protocol::Role::Destination,
            instance_id: "fuzz",
        },
    );
    let capabilities = [
        Capability::CompressionLz4 {
            block_size: BlockSize::MIN,
        },
        Capability::Generations,
        Capability::Connections { count: 1 },
        Capability::ProtectionPolicy(ProtectionPolicy::None),
        Capability::ControlPath(ControlPath {
            send_backlog: None,
            receive_backlog: None,
            uninterrupted_unit: None,
            control_delay_limit: None,
            read_ahead: 0,
            control_buffers: 1,
            max_control_calls: 1,
            coalescing_limit: 0,
            connection_policy: ConnectionPolicy::Shared,
        }),
    ]
    .map(|capability| OfferedCapability {
        capability,
        required: true,
    });
    let mut payload = [0; MAX_CONTROL_PAYLOAD];
    let len = encode_capabilities(&capabilities, &mut payload).unwrap();
    send_control(raw, 2, FrameType::CAPABILITIES, &payload[..len]);
    send(
        3,
        ControlMessage::ChannelOpen {
            channel: CHANNEL,
            key: "channel",
            receive: ReceiveParameters {
                buffer_size: 0,
                buffer_count: 0,
                response_buffers: 0,
                in_order: false,
            },
            agreement: ChannelAgreement {
                guest_memory: GuestMemoryMode::None,
                protection: ChannelProtection::Default,
                class: TrafficClass::Bulk,
                abort_scope: AbortScope::Affected,
            },
        },
    );
}

async fn run_case(driver: DefaultDriver, input: Input<'_>) {
    let content_len = input.content_len as usize % MAX_CONTENT + 1;
    let payload = encode(&input, content_len);
    let expected = decode(&payload, content_len);

    let (backend, raw) = LoopbackBackend::with_raw_peer(&LoopbackConfig::default());
    setup(&raw);
    let mut config = InstanceConfig::new(Role::Source, "fuzz");
    config.threading = Threading::OnDriver(Arc::new(driver.clone()));
    config.limits.max_message_size = MAX_CONTENT as u32;
    config.limits.codec_pool_bytes = 4 * 20 * 1024;
    config.compression = CompressionPolicy::Lz4 {
        block_size: BlockSize::MIN,
        required: true,
    };
    let instance = TransportInstance::establish(Box::new(backend), config)
        .await
        .unwrap();
    let config = ChannelConfig {
        receive: ReceiveConfig::window(1, MAX_CONTENT as u32),
        ..Default::default()
    };
    let key = ChannelKey::new("channel").unwrap();
    let channel = instance.open_channel(&key, config).await.unwrap();
    let (_sender, mut receiver) = channel.split();

    raw.send(
        0,
        &FrameHeader {
            frame_type: FrameType::DATA,
            flags: FrameFlags::new().with_compressed(true).into_bits().into(),
            channel_id: CHANNEL.into(),
            payload_len: (payload.len() as u32).into(),
            content_len: (content_len as u32).into(),
            sequence: 1.into(),
            ..FrameHeader::new_zeroed()
        },
        &ExtensionBytes::new(),
        &payload,
    );
    let result = receiver.recv().await;
    match (result, expected) {
        (Ok(Some(message)), Some(expected)) => {
            assert!(message.data() == expected);
            message.ack();
        }
        (Err(_), None) => {}
        (result, expected) => panic!("{} != {}", result.is_ok(), expected.is_some()),
    }
}

fn do_fuzz(input: Input<'_>) {
    DefaultPool::run_with(async |driver| run_case(driver, input).await)
}

fuzz_target!(|input: Input<'_>| {
    xtask_fuzz::init_tracing_if_repro();
    do_fuzz(input)
});
