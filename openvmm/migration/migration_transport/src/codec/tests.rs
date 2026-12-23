// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the codec without an instance.

use super::*;
use crate::ProtocolError;
use crate::Role;
use crate::backend::CompletionToken;
use crate::backend::FrameClass;
use crate::backend::OutboundFrame;
use crate::backend::Piece;
use crate::buffer::HeapMemory;
use crate::message::GuestRange;
use futures::FutureExt;
use guestmem::GuestMemory;
use migration_transport_protocol::block::BlockEntry;
use migration_transport_protocol::block::BlockKind;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use test_with_tracing::test;
use zerocopy::FromZeros;

const KIB: usize = 1024;

fn codec(driver: Option<&DefaultDriver>, block_size: usize, pool_bytes: usize) -> Arc<Codec> {
    let mut config = InstanceConfig::new(Role::Source, "test");
    if let Some(driver) = driver {
        config.threading = Threading::OnDriver(Arc::new(driver.clone()));
    }
    config.limits.codec_pool_bytes = pool_bytes as u32;
    config.limits.max_message_size = 128 * KIB as u32;
    let block_size = BlockSize::new(block_size as u32).unwrap();
    Arc::new(Codec::new(&config, block_size, 2))
}

/// Returns bytes without repetitions.
fn random(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 32) as u8
    })
    .take(len)
    .collect()
}

/// Returns bytes that compress well.
fn text(len: usize) -> Vec<u8> {
    let words = b"the quick brown fox jumps over the lazy dog and ";
    (0..len)
        .map(|i| words[(i * i / 1000) % words.len()])
        .collect()
}

fn frame(buffers: &[&[u8]], pieces: Vec<Piece>) -> OutboundFrame {
    let len = pieces.iter().map(|piece| match piece {
        Piece::Buffer { range, .. } => range.len(),
        Piece::Guest(range) => range.len as usize,
        Piece::Status(status) => status.len(),
    });
    let len = len.sum::<usize>() as u32;
    let buffers = buffers.iter().map(|content| {
        let class = BufferClass {
            buffer_size: content.len() as u32,
            count: 1,
            usage: BufferUsage::Send,
        };
        let pool = BufferPool::allocate(&HeapMemory, class).unwrap();
        let mut buffer = pool.try_acquire().unwrap();
        buffer.copy_from_slice(content);
        buffer
    });
    OutboundFrame {
        header: FrameHeader {
            frame_type: FrameType::DATA,
            payload_len: len.into(),
            content_len: len.into(),
            ..FrameHeader::new_zeroed()
        },
        extensions: ExtensionBytes::new(),
        buffers: buffers.collect(),
        pieces: pieces.into_iter().collect(),
        class: FrameClass::Bulk,
        placement: false,
        permit: None,
        reservation: None,
        token: CompletionToken::Control,
        backend_data: 0,
    }
}

fn payload(frame: &OutboundFrame, memory: &GuestMemory) -> Vec<u8> {
    let mut payload = Vec::new();
    for piece in &frame.pieces {
        match piece {
            Piece::Buffer { buffer, range } => {
                payload.extend_from_slice(&frame.buffers[*buffer][range.clone()]);
            }
            Piece::Guest(range) => {
                let start = payload.len();
                payload.resize(start + range.len as usize, 0);
                memory.read_at(range.gpa, &mut payload[start..]).unwrap();
            }
            Piece::Status(_) => unreachable!(),
        }
    }
    payload
}

async fn compress(
    codec: &Arc<Codec>,
    memory: &GuestMemory,
    frame: OutboundFrame,
) -> Result<OutboundFrame, BackendError> {
    let content_len = frame.header.content_len.get();
    let slots = codec
        .acquire_output(&HeapMemory, content_len)
        .await
        .unwrap();
    let (send, recv) = mesh::oneshot();
    codec.compress(frame, Some(memory), slots, |result| send.send(result));
    recv.await.unwrap()
}

fn receive_buffer(len: usize) -> PoolBuffer {
    let class = BufferClass {
        buffer_size: len as u32,
        count: 1,
        usage: BufferUsage::Receive,
    };
    let pool = BufferPool::allocate(&HeapMemory, class).unwrap();
    let mut buffer = pool.try_acquire().unwrap();
    // The codec must overwrite all of it.
    buffer.fill(0xee);
    buffer
}

/// Reads `payload` like a backend, and returns the content.
async fn decompress(
    codec: &Codec,
    connection: u32,
    header: &FrameHeader,
    payload: &[u8],
) -> Result<Vec<u8>, BackendError> {
    let len = header.content_len.get() as usize;
    let mut target =
        codec.staging_target(&HeapMemory, connection, header, receive_buffer(len + 10))?;
    let prefix = target.prefix();
    let (head, mut rest) = payload.split_at(prefix.len());
    prefix.copy_from_slice(head);
    let mut staged = target.acquire().await?;
    for buffer in staged.buffers() {
        let (content, tail) = rest.split_at(buffer.len());
        buffer.copy_from_slice(content);
        rest = tail;
    }
    assert!(rest.is_empty());
    let (send, recv) = mesh::oneshot();
    codec.decompress(staged, |result| send.send(result));
    let buffer = recv.await.unwrap()?;
    assert_eq!(buffer[len..], [0xee; 10]);
    Ok(buffer[..len].to_vec())
}

/// All kinds of blocks, from all kinds of memory, have the same content after a
/// round trip.
#[async_test]
async fn content_is_restored(driver: DefaultDriver) {
    let memory = GuestMemory::allocate(256 * KIB);
    let guest = [random(64 * KIB, 7), vec![0; 64 * KIB], text(128 * KIB)].concat();
    memory.write_at(0, &guest).unwrap();
    let buffer = [text(50 * KIB), vec![0; 20 * KIB], random(50 * KIB, 5)].concat();
    let buffer_piece = |range| Piece::Buffer { buffer: 0, range };
    let guest_piece = |gpa: usize, len: usize| {
        Piece::Guest(GuestRange {
            gpa: gpa as u64,
            len: len as u64,
        })
    };
    let payloads = [
        vec![buffer_piece(0..1)],
        vec![buffer_piece(0..120 * KIB)],
        vec![buffer_piece(1..64 * KIB + 1)],
        vec![guest_piece(0, 128 * KIB)],
        vec![guest_piece(100 * KIB, 128 * KIB)],
        vec![
            buffer_piece(10..5000),
            guest_piece(60 * KIB, 8 * KIB),
            guest_piece(200 * KIB, 50 * KIB),
            buffer_piece(60 * KIB..100 * KIB),
            guest_piece(1, 1),
        ],
        (0..32).map(|i| guest_piece(i * 8 * KIB, 4 * KIB)).collect(),
    ];
    for block_size in [16 * KIB, 64 * KIB, 128 * KIB] {
        for driver in [Some(&driver), None] {
            let codec = codec(driver, block_size, 1024 * KIB);
            for pieces in &payloads {
                let original = frame(&[&buffer], pieces.clone());
                let content = payload(&original, &memory);
                let compressed = compress(&codec, &memory, original).await.unwrap();
                let header = compressed.header;
                assert!(header.flags().compressed());
                assert_eq!(header.content_len.get() as usize, content.len());
                let payload = payload(&compressed, &memory);
                assert_eq!(header.payload_len.get() as usize, payload.len());
                let result = decompress(&codec, 1, &header, &payload).await.unwrap();
                assert!(result == content);
            }
            let stats = codec.stats();
            assert!(stats.lz4_blocks > 0 && stats.raw_blocks > 0);
            assert!(stats.zero_blocks > 0 || block_size != 16 * KIB);
            assert!(stats.encoded_bytes < stats.content_bytes);
        }
    }
}

/// Blocks that do not shrink are sent from their original memory, so they need
/// no slot while they wait for a connection.
#[async_test]
async fn blocks_that_do_not_shrink_are_not_copied(driver: DefaultDriver) {
    let memory = GuestMemory::allocate(128 * KIB);
    memory.write_at(0, &random(64 * KIB, 1)).unwrap();
    memory.write_at(64 * KIB as u64, &text(64 * KIB)).unwrap();
    let codec = codec(Some(&driver), 64 * KIB, 1024 * KIB);
    let range = GuestRange {
        gpa: 0,
        len: 128 * KIB as u64,
    };
    let frame = compress(&codec, &memory, frame(&[], vec![Piece::Guest(range)]))
        .await
        .unwrap();
    let raw = GuestRange {
        gpa: 0,
        len: 64 * KIB as u64,
    };
    assert_eq!(frame.pieces.len(), 3);
    assert_eq!(frame.pieces[1], Piece::Guest(raw));
    // The block table and the other block.
    assert_eq!(frame.buffers.len(), 2);
}

/// A page that the guest changes during the compression has no effect on other
/// pages, even if they have the same content.
#[async_test]
async fn concurrent_writes_do_not_affect_other_pages(_driver: DefaultDriver) {
    const PAGE: usize = 4 * KIB;
    let memory = GuestMemory::allocate(64 * KIB);
    let contents = [random(PAGE, 1), random(PAGE, 2)];
    for page in 1..16 {
        memory.write_at((page * PAGE) as u64, &contents[0]).unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false));
    let guest = std::thread::spawn({
        let (memory, stop, contents) = (memory.clone(), stop.clone(), contents.clone());
        move || {
            while !stop.load(Ordering::Relaxed) {
                for content in &contents {
                    memory.write_at(0, content).unwrap();
                }
            }
        }
    });
    let codec = codec(None, 64 * KIB, 1024 * KIB);
    let range = GuestRange {
        gpa: 0,
        len: 64 * KIB as u64,
    };
    for _ in 0..500 {
        let frame = compress(&codec, &memory, frame(&[], vec![Piece::Guest(range)]))
            .await
            .unwrap();
        let payload = payload(&frame, &memory);
        let content = decompress(&codec, 0, &frame.header, &payload)
            .await
            .unwrap();
        for page in content.chunks(PAGE).skip(1) {
            assert!(page == contents[0]);
        }
    }
    stop.store(true, Ordering::Relaxed);
    guest.join().unwrap();
    assert_eq!(codec.stats().lz4_blocks, 500);
}

#[async_test]
async fn unreadable_guest_memory_is_an_error(driver: DefaultDriver) {
    let memory = GuestMemory::allocate(4 * KIB);
    let codec = codec(Some(&driver), 64 * KIB, 1024 * KIB);
    let range = GuestRange {
        gpa: 0,
        len: 8 * KIB as u64,
    };
    let result = compress(&codec, &memory, frame(&[], vec![Piece::Guest(range)])).await;
    assert!(matches!(result, Err(BackendError::GuestMemory(_))));
    // The slots are back.
    let slots = codec.acquire_output(&HeapMemory, 128 * KIB as u32);
    assert!(slots.now_or_never().is_some());
}

#[async_test]
async fn invalid_blocks_are_errors(driver: DefaultDriver) {
    let content = text(100 * KIB);
    let codec = codec(Some(&driver), 64 * KIB, 1024 * KIB);
    let memory = GuestMemory::empty();
    let original = frame(
        &[&content],
        vec![Piece::Buffer {
            buffer: 0,
            range: 0..content.len(),
        }],
    );
    let frame = compress(&codec, &memory, original).await.unwrap();
    let valid = payload(&frame, &memory);
    let table = 16 + 2 * size_of::<BlockEntry>();
    // Each changed byte of the blocks either changes the content or is an error,
    // and never causes a panic.
    let mut errors = 0;
    for i in (table..valid.len()).step_by(97) {
        let mut payload = valid.clone();
        payload[i] ^= 0xff;
        match decompress(&codec, 0, &frame.header, &payload).await {
            Ok(result) => assert_eq!(result.len(), content.len()),
            Err(BackendError::Protocol(ProtocolError::Decompression)) => errors += 1,
            Err(error) => panic!("{error:?}"),
        }
    }
    assert!(errors > 0);
    // The table is checked before any memory is used.
    let mut payload = valid.clone();
    payload[16] = 0xff;
    let result = decompress(&codec, 0, &frame.header, &payload).await;
    assert!(matches!(
        result,
        Err(BackendError::Protocol(ProtocolError::Block(_)))
    ));
    // An encoded block with too little content.
    assert!(!decompress::decode(BlockKind::Lz4, &[0x10, 1], &mut [0; 2]));
}

/// A connection waits only for frames that it received itself.
#[async_test]
async fn connections_do_not_share_staging_memory(driver: DefaultDriver) {
    // Each connection has room for the largest frame only.
    let codec = codec(Some(&driver), 64 * KIB, 64 * KIB);
    let content = text(128 * KIB);
    let memory = GuestMemory::empty();
    let original = frame(
        &[&content],
        vec![Piece::Buffer {
            buffer: 0,
            range: 0..content.len(),
        }],
    );
    let frame = compress(&codec, &memory, original).await.unwrap();
    let payload = payload(&frame, &memory);
    let target = |connection| {
        let buffer = receive_buffer(content.len());
        let mut target = codec
            .staging_target(&HeapMemory, connection, &frame.header, buffer)
            .unwrap();
        let prefix = target.prefix();
        prefix.copy_from_slice(&payload[..prefix.len()]);
        target
    };
    let first = target(0).acquire().await.unwrap();
    let mut waiting = Box::pin(target(0).acquire());
    assert!(waiting.as_mut().now_or_never().is_none());
    assert!(target(1).acquire().now_or_never().is_some());
    drop(first);
    assert!(waiting.now_or_never().unwrap().is_ok());
}

/// A closed codec fails all waits, and never reports an incomplete frame.
#[async_test]
async fn a_closed_codec_completes_nothing(driver: DefaultDriver) {
    let content = text(128 * KIB);
    let pieces = vec![Piece::Buffer {
        buffer: 0,
        range: 0..content.len(),
    }];
    let codec = codec(Some(&driver), 64 * KIB, 216 * KIB);
    let memory = GuestMemory::empty();
    let len = content.len() as u32;
    let slots = codec.acquire_output(&HeapMemory, len).await.unwrap();
    let mut waiting = Box::pin(codec.acquire_output(&HeapMemory, len));
    assert!(waiting.as_mut().now_or_never().is_none());
    let mut staged = {
        let entries = [BlockEntry::new(BlockKind::Zero, 0); 2];
        let header = FrameHeader {
            payload_len: 32.into(),
            content_len: len.into(),
            ..FrameHeader::new_zeroed()
        };
        let buffer = receive_buffer(content.len());
        let mut target = codec
            .staging_target(&HeapMemory, 0, &header, buffer)
            .unwrap();
        let head = migration_transport_protocol::block::CompressionHeader::new(
            len,
            BlockSize::new(64 * KIB as u32).unwrap(),
        );
        use zerocopy::IntoBytes;
        let prefix = [head.as_bytes(), entries.as_bytes()].concat();
        target.prefix().copy_from_slice(&prefix);
        target.acquire().await.unwrap()
    };
    assert_eq!(staged.buffers().count(), 0);

    codec.close();
    assert!(waiting.await.is_err());
    codec.compress(frame(&[&content], pieces), Some(&memory), slots, |_| {
        panic!("frame is reported")
    });
    codec.decompress(staged, |_| panic!("frame is reported"));
    assert!(codec.acquire_output(&HeapMemory, len).await.is_err());
    codec.stopped().await;
}

#[test]
fn pools_must_hold_the_largest_message() {
    let mut config = InstanceConfig::new(Role::Source, "test");
    let size = |bytes| BlockSize::new(bytes).unwrap();
    for (message, pool, block, valid) in [
        // The defaults of the design: 257 slots of 72 KiB.
        (16 << 20, 257 * (72 << 10), 64 << 10, true),
        (16 << 20, 257 * (72 << 10) - 1, 64 << 10, false),
        (64 << 20, u32::MAX, 16 << 10, false),
        (1, 32 << 20, 4 << 20, true),
    ] {
        config.limits.max_message_size = message;
        config.limits.codec_pool_bytes = pool;
        assert_eq!(validate(&config, size(block)).is_ok(), valid, "{message}");
    }
}
