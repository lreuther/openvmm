// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Decompresses received frames.

use super::Codec;
use super::split::Block;
use super::split::SplitBuffer;
use super::workers::Direction;
use super::workers::Job;
use crate::ProtocolError;
use crate::backend::BackendError;
use crate::buffer::BufferPool;
use crate::buffer::PoolBuffer;
use crate::buffer::PoolClosed;
use migration_transport_protocol::block::BlockKind;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::block::BlockTable;
use migration_transport_protocol::header::FrameHeader;
use parking_lot::Mutex;
use std::fmt;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

/// Memory for the payload of a compressed frame.
///
/// The backend reads the first part of the payload into [`Self::prefix`], gets
/// the memory for the rest from [`Self::acquire`], and passes it to the core in
/// [`InboundPayload::Staged`](crate::backend::InboundPayload::Staged).
pub struct StagingTarget {
    prefix: Vec<u8>,
    content_len: u32,
    payload_len: u32,
    block_size: BlockSize,
    /// Receives the content after decompression.
    buffer: PoolBuffer,
    slots: BufferPool,
}

impl Debug for StagingTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagingTarget")
            .field("content_len", &self.content_len)
            .field("payload_len", &self.payload_len)
            .finish_non_exhaustive()
    }
}

impl StagingTarget {
    /// Returns the memory for the start of the payload.
    pub fn prefix(&mut self) -> &mut [u8] {
        &mut self.prefix
    }

    /// Waits for memory for the rest of the payload.
    ///
    /// The backend must have filled [`Self::prefix`]. Fails if its content is
    /// not valid. The wait only depends on earlier frames of the same
    /// connection, which are being decompressed.
    pub async fn acquire(self) -> Result<StagedPayload, BackendError> {
        let table = BlockTable::parse(
            &self.prefix,
            self.content_len,
            self.payload_len,
            self.block_size,
        )
        .map_err(ProtocolError::from)?;
        let is_encoded = |kind| kind == BlockKind::Lz4;
        let count = table
            .blocks()
            .filter(|block| is_encoded(block.kind))
            .count();
        let slots = self.slots.acquire_many(count).await;
        let mut slots = slots
            .map_err(|PoolClosed| BackendError::Aborted)?
            .into_iter();
        let blocks = table.blocks().map(|block| StagedBlock {
            kind: block.kind,
            content: block.content,
            encoded_len: block.encoded.len(),
            slot: is_encoded(block.kind)
                .then(|| slots.next().expect("each encoded block has a slot")),
        });
        Ok(StagedPayload {
            blocks: blocks.collect(),
            block_size: self.block_size,
            content_len: self.content_len as usize,
            buffer: self.buffer,
        })
    }
}

struct StagedBlock {
    kind: BlockKind,
    content: Range<usize>,
    encoded_len: usize,
    /// The memory for a compressed block. Other blocks need none.
    slot: Option<PoolBuffer>,
}

/// The encoded blocks of a received frame.
pub struct StagedPayload {
    blocks: Vec<StagedBlock>,
    block_size: BlockSize,
    content_len: usize,
    /// Contains the blocks that are not compressed, at their final place.
    buffer: PoolBuffer,
}

impl Debug for StagedPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedPayload")
            .field("content_len", &self.content_len)
            .field("blocks", &self.blocks.len())
            .finish_non_exhaustive()
    }
}

impl StagedPayload {
    /// Returns the memory for the rest of the payload, in order.
    pub fn buffers(&mut self) -> impl Iterator<Item = &mut [u8]> {
        let mut rest = &mut self.buffer[..];
        let mut position = 0;
        self.blocks.iter_mut().filter_map(move |block| {
            // The blocks are in order of their content.
            let (_, tail) = std::mem::take(&mut rest).split_at_mut(block.content.start - position);
            let (content, tail) = tail.split_at_mut(block.content.len());
            (rest, position) = (tail, block.content.end);
            match (&mut block.slot, block.kind) {
                (Some(slot), _) => Some(&mut slot[..block.encoded_len]),
                (None, BlockKind::Raw) => Some(content),
                (None, _) => None,
            }
        })
    }
}

/// Processes a decompressed frame, or an error.
type Done = Box<dyn FnOnce(Result<PoolBuffer, ProtocolError>) + Send>;

/// A frame that is being decompressed. The job that drops the last reference
/// completes it.
struct Task {
    buffer: SplitBuffer<PoolBuffer>,
    state: Mutex<State>,
}

struct State {
    /// The number of blocks that are not at their place yet.
    missing: usize,
    is_invalid: bool,
    done: Done,
}

impl Task {
    fn complete(self) {
        let state = self.state.into_inner();
        if state.missing != 0 {
            // The codec was closed, and dropped some of the jobs.
            return;
        }
        let result = if state.is_invalid {
            Err(ProtocolError::Decompression)
        } else {
            let buffer = self.buffer.join();
            Ok(buffer.expect("all jobs dropped their blocks"))
        };
        (state.done)(result);
    }
}

/// Decodes a block. Returns `false` if the content is invalid.
pub(super) fn decode(kind: BlockKind, encoded: &[u8], content: &mut [u8]) -> bool {
    match kind {
        // The content is already at its place.
        BlockKind::Raw => true,
        BlockKind::Zero => {
            content.fill(0);
            true
        }
        BlockKind::Lz4 => {
            lz4_flex::block::decompress_into(encoded, content).is_ok_and(|len| len == content.len())
        }
    }
}

impl Codec {
    /// Returns the target for the payload of a compressed frame on
    /// `connection`. `buffer` receives the content.
    pub fn staging_target(
        &self,
        memory: &dyn crate::buffer::BufferMemory,
        connection: u32,
        header: &FrameHeader,
        buffer: PoolBuffer,
    ) -> Result<StagingTarget, BackendError> {
        let content_len = header.content_len.get();
        assert!(content_len as usize <= buffer.len());
        Ok(StagingTarget {
            prefix: vec![0; self.block_size.prefix_len(content_len) as usize],
            content_len,
            payload_len: header.payload_len.get(),
            block_size: self.block_size,
            buffer,
            slots: self.staging[connection as usize].get(memory)?,
        })
    }

    /// Decompresses a frame, and calls `done` afterwards.
    ///
    /// If the codec is closed, `done` can be dropped.
    pub fn decompress(
        &self,
        payload: StagedPayload,
        done: impl FnOnce(Result<PoolBuffer, ProtocolError>) + Send + 'static,
    ) {
        let block_size = payload.block_size.get() as usize;
        let (buffer, outputs) = SplitBuffer::new(payload.buffer, payload.content_len, block_size);
        let task = Arc::new(Task {
            buffer,
            state: Mutex::new(State {
                missing: payload
                    .blocks
                    .iter()
                    .filter(|block| block.kind != BlockKind::Raw)
                    .count(),
                is_invalid: false,
                done: Box::new(done),
            }),
        });
        let blocks = payload.blocks.into_iter().zip(outputs);
        let jobs = blocks
            .filter(|(block, _)| block.kind != BlockKind::Raw)
            .map(|(block, mut output)| -> Job {
                let task = task.clone();
                Box::new(move |_| {
                    let encoded = block.slot.as_ref();
                    let encoded = encoded.map_or(&[][..], |slot| &slot[..block.encoded_len]);
                    let is_valid = decode(block.kind, encoded, &mut output);
                    drop::<Block<_>>(output);
                    {
                        let mut state = task.state.lock();
                        state.missing -= 1;
                        state.is_invalid |= !is_valid;
                    }
                    if let Some(task) = Arc::into_inner(task) {
                        task.complete();
                    }
                })
            });
        self.workers.run(Direction::Decompress, jobs.collect());
        // The jobs can be done already, and some frames need none.
        if let Some(task) = Arc::into_inner(task) {
            task.complete();
        }
    }
}
