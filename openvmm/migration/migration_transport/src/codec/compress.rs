// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Compresses frames to send.

use super::Codec;
use super::OutputSlots;
use super::Scratch;
use super::workers::Direction;
use super::workers::Job;
use crate::backend::BackendError;
use crate::backend::OutboundFrame;
use crate::backend::Piece;
use crate::buffer::AlignedBuffer;
use crate::buffer::PoolBuffer;
use crate::message::GuestRange;
use guestmem::GuestMemory;
use lz4_flex::block::compress_into_with_table;
use migration_transport_protocol::block::BlockEntry;
use migration_transport_protocol::block::BlockKind;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::block::CompressionHeader;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::ops::Range;
use std::sync::Arc;
use zerocopy::IntoBytes;

/// A block must shrink by this fraction. Otherwise, the time to decompress it is
/// not worth it.
const MIN_SAVING: usize = 32;

/// Processes a compressed frame, or an error.
type Done = Box<dyn FnOnce(Result<OutboundFrame, BackendError>) + Send>;

enum Encoded {
    /// The block is sent from its original memory.
    Raw,
    Zero,
    Lz4 {
        slot: PoolBuffer,
        len: usize,
    },
}

/// A frame that is being compressed. The job that drops the last reference
/// completes it.
struct Task {
    frame: OutboundFrame,
    guest_memory: Option<GuestMemory>,
    block_size: BlockSize,
    prefix: PoolBuffer,
    state: Mutex<State>,
}

struct State {
    /// The results of the jobs that ran.
    blocks: Vec<Option<Encoded>>,
    error: Option<BackendError>,
    done: Done,
}

impl Codec {
    /// Compresses the payload of `frame`, and calls `done` afterwards.
    ///
    /// The slots must be those for the content of the frame. If the codec is
    /// closed, `done` is dropped.
    pub fn compress(
        self: &Arc<Self>,
        frame: OutboundFrame,
        guest_memory: Option<&GuestMemory>,
        mut slots: OutputSlots,
        done: impl FnOnce(Result<OutboundFrame, BackendError>) + Send + 'static,
    ) {
        let content_len = frame.header.content_len.get();
        let count = self.block_size.block_count(content_len) as usize;
        let prefix = slots.pop().expect("frame has a slot for its block table");
        assert_eq!(slots.len(), count);
        let task = Arc::new(Task {
            frame,
            guest_memory: guest_memory.cloned(),
            block_size: self.block_size,
            prefix,
            state: Mutex::new(State {
                blocks: (0..count).map(|_| None).collect(),
                error: None,
                done: Box::new(done),
            }),
        });
        let jobs = slots.into_iter().enumerate().map(|(index, slot)| -> Job {
            let (codec, task) = (self.clone(), task.clone());
            Box::new(move |scratch: &mut Scratch| {
                task.compress(index, slot, scratch);
                if let Some(task) = Arc::into_inner(task) {
                    task.complete(&codec);
                }
            })
        });
        self.workers.run(Direction::Compress, jobs.collect());
        // The jobs can be done already.
        if let Some(task) = Arc::into_inner(task) {
            task.complete(self);
        }
    }
}

/// Returns the parts of the pieces of a payload that cover `range`.
fn pieces_in(pieces: &[Piece], range: Range<u64>) -> impl Iterator<Item = Piece> {
    let mut start = 0;
    pieces.iter().filter_map(move |piece| {
        let len = match piece {
            Piece::Buffer { range, .. } => range.len() as u64,
            Piece::Guest(range) => range.len,
            Piece::Status(status) => status.len() as u64,
        };
        let from = range.start.max(start) - start;
        let to = range.end.min(start + len).saturating_sub(start);
        start += len;
        if from >= to {
            return None;
        }
        Some(match piece {
            Piece::Buffer { buffer, range } => Piece::Buffer {
                buffer: *buffer,
                range: range.start + from as usize..range.start + to as usize,
            },
            Piece::Guest(range) => Piece::Guest(GuestRange {
                gpa: range.gpa + from,
                len: to - from,
            }),
            // It is never compressed.
            Piece::Status(status) => Piece::Status(*status),
        })
    })
}

fn is_zero(bytes: &[u8]) -> bool {
    // Few blocks with data get beyond the first part. The compiler vectorizes
    // the comparison of a part.
    bytes
        .chunks(256)
        .all(|part| part.iter().fold(0, |bits, byte| bits | byte) == 0)
}

impl Task {
    fn content(&self, index: usize) -> Range<u64> {
        let block_size = u64::from(self.block_size.get());
        let start = index as u64 * block_size;
        start..(start + block_size).min(self.frame.header.content_len.get().into())
    }

    /// Returns the content of a block, which does not change any more.
    ///
    /// Guest memory is always copied. Otherwise, the guest could change bytes
    /// after the encoder has found that other bytes are equal to them. The
    /// result would then be wrong even for pages that the guest did not change.
    fn read<'a>(
        &'a self,
        index: usize,
        copy: &'a mut Option<AlignedBuffer>,
    ) -> Result<&'a [u8], BackendError> {
        let range = self.content(index);
        let len = (range.end - range.start) as usize;
        let mut pieces = pieces_in(&self.frame.pieces, range).peekable();
        if let Some(Piece::Buffer { buffer, range }) = pieces.peek()
            && range.len() == len
        {
            return Ok(&self.frame.buffers[*buffer][range.clone()]);
        }
        let copy = match copy {
            Some(copy) => copy,
            copy => copy.insert(AlignedBuffer::new(self.block_size.get() as usize)?),
        };
        let content = &mut copy.as_mut_bytes()[..len];
        let mut rest = &mut *content;
        for piece in pieces {
            match piece {
                Piece::Buffer { buffer, range } => {
                    let (target, tail) = rest.split_at_mut(range.len());
                    target.copy_from_slice(&self.frame.buffers[buffer][range]);
                    rest = tail;
                }
                Piece::Guest(range) => {
                    let (target, tail) = rest.split_at_mut(range.len as usize);
                    let memory = self.guest_memory.as_ref();
                    let memory = memory.ok_or(BackendError::Unsupported("guest memory"))?;
                    memory.read_at(range.gpa, target)?;
                    rest = tail;
                }
                Piece::Status(_) => return Err(BackendError::Unsupported("compressed status")),
            }
        }
        assert!(rest.is_empty(), "pieces cover the content");
        Ok(content)
    }

    fn compress(&self, index: usize, mut slot: PoolBuffer, scratch: &mut Scratch) {
        let result = self.read(index, &mut scratch.block).map(|content| {
            if is_zero(content) {
                return Encoded::Zero;
            }
            let len = compress_into_with_table(content, &mut slot, &mut scratch.table)
                .expect("slots have room for the worst case");
            let limit = content.len() - content.len().div_ceil(MIN_SAVING);
            if len <= limit {
                Encoded::Lz4 { slot, len }
            } else {
                Encoded::Raw
            }
        });
        let mut state = self.state.lock();
        match result {
            Ok(block) => state.blocks[index] = Some(block),
            Err(error) => {
                state.error.get_or_insert(error);
            }
        }
    }

    /// Builds the frame from the encoded blocks.
    fn complete(self, codec: &Codec) {
        let State {
            blocks,
            error,
            done,
        } = self.state.into_inner();
        if let Some(error) = error {
            return done(Err(error));
        }
        let Some(blocks) = blocks.into_iter().collect::<Option<Vec<_>>>() else {
            // The codec was closed, and dropped some of the jobs.
            return;
        };
        let mut frame = self.frame;
        let content_len = frame.header.content_len.get();
        let block_size = u64::from(self.block_size.get());
        let original = std::mem::take(&mut frame.pieces);
        let mut pieces = SmallVec::<[Piece; 4]>::new();
        let mut entries = Vec::with_capacity(blocks.len());

        let prefix_len = self.block_size.prefix_len(content_len) as usize;
        pieces.push(Piece::Buffer {
            buffer: frame.buffers.len(),
            range: 0..prefix_len,
        });
        frame.buffers.push(self.prefix);
        let prefix_index = frame.buffers.len() - 1;
        let mut encoded_len = 0;
        for (index, block) in blocks.into_iter().enumerate() {
            let start = index as u64 * block_size;
            let content = start..(start + block_size).min(content_len.into());
            let (kind, len) = match block {
                Encoded::Zero => {
                    codec.counters.zero_blocks.increment();
                    (BlockKind::Zero, 0)
                }
                Encoded::Raw => {
                    codec.counters.raw_blocks.increment();
                    let len = (content.end - content.start) as u32;
                    pieces.extend(pieces_in(&original, content));
                    (BlockKind::Raw, len)
                }
                Encoded::Lz4 { slot, len } => {
                    codec.counters.lz4_blocks.increment();
                    pieces.push(Piece::Buffer {
                        buffer: frame.buffers.len(),
                        range: 0..len,
                    });
                    frame.buffers.push(slot);
                    (BlockKind::Lz4, len as u32)
                }
            };
            encoded_len += len;
            entries.push(BlockEntry::new(kind, len));
        }
        let header = CompressionHeader::new(content_len, self.block_size);
        let (head, table) =
            frame.buffers[prefix_index][..prefix_len].split_at_mut(size_of_val(&header));
        head.copy_from_slice(header.as_bytes());
        table.copy_from_slice(entries.as_bytes());

        frame.pieces = pieces;
        frame.header.payload_len = (prefix_len as u32 + encoded_len).into();
        frame.header.flags = frame
            .header
            .flags()
            .with_compressed(true)
            .into_bits()
            .into();
        codec.counters.content_bytes.add(content_len.into());
        codec.counters.encoded_bytes.add(encoded_len.into());
        done(Ok(frame));
    }
}
