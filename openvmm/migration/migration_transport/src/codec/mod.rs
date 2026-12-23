// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Compression of messages.
//!
//! A frame is compressed after it has its sequence number, and before the
//! backend gets it. Its content is divided into blocks, which the codec threads
//! process independently. Frames can therefore overtake each other here, like
//! they can on different connections, and the receiver restores the order.
//!
//! The memory for encoded blocks comes from pools of block slots. A frame takes
//! all its slots at once, and only when it has everything else that it needs, so
//! that frames with slots never wait for anything but the codec and the backend.

mod compress;
mod decompress;
mod split;
mod workers;

#[cfg(test)]
mod tests;

pub use decompress::StagedPayload;
pub use decompress::StagingTarget;

use crate::CompressionStats;
use crate::InstanceConfig;
use crate::Threading;
use crate::backend::BackendError;
use crate::buffer::AlignedBuffer;
use crate::buffer::BufferClass;
use crate::buffer::BufferMemory;
use crate::buffer::BufferPool;
use crate::buffer::BufferUsage;
use crate::buffer::PoolBuffer;
use crate::buffer::PoolClosed;
use inspect::Inspect;
use inspect_counters::SharedCounter;
use lz4_flex::block::CompressTable;
use lz4_flex::block::get_maximum_output_size;
use migration_transport_protocol::block::BlockSize;
use parking_lot::Mutex;
use smallvec::SmallVec;
use workers::Workers;

const PAGE_SIZE: u32 = 4096;

/// The memory of a codec thread.
#[derive(Default)]
struct Scratch {
    /// Holds a copy of the block that is compressed.
    block: Option<AlignedBuffer>,
    table: CompressTable,
}

/// A pool of block slots. The memory is allocated when it is first needed,
/// because most nodes use only one direction.
struct SlotPool {
    class: BufferClass,
    pool: Mutex<PoolState>,
}

enum PoolState {
    Unused,
    Allocated(BufferPool),
    Closed,
}

impl SlotPool {
    fn new(class: BufferClass) -> Self {
        Self {
            class,
            pool: Mutex::new(PoolState::Unused),
        }
    }

    fn get(&self, memory: &dyn BufferMemory) -> Result<BufferPool, BackendError> {
        let mut state = self.pool.lock();
        match &*state {
            PoolState::Allocated(pool) => Ok(pool.clone()),
            PoolState::Closed => Err(BackendError::Aborted),
            PoolState::Unused => {
                let pool = BufferPool::allocate(memory, self.class)?;
                *state = PoolState::Allocated(pool.clone());
                Ok(pool)
            }
        }
    }

    fn close(&self) {
        let previous = std::mem::replace(&mut *self.pool.lock(), PoolState::Closed);
        if let PoolState::Allocated(pool) = previous {
            pool.close();
            // The backend can deregister the memory from now on.
            pool.disable_release_hook();
        }
    }
}

impl Inspect for SlotPool {
    fn inspect(&self, req: inspect::Request<'_>) {
        let available = match &*self.pool.lock() {
            PoolState::Allocated(pool) => Some(pool.available()),
            PoolState::Unused | PoolState::Closed => None,
        };
        req.respond()
            .field("slot_size", self.class.buffer_size)
            .field("count", self.class.count)
            .field("available", available);
    }
}

/// Counts what [`CompressionStats`] reports.
#[derive(Debug, Default, Inspect)]
pub(crate) struct CodecCounters {
    pub content_bytes: SharedCounter,
    pub encoded_bytes: SharedCounter,
    pub lz4_blocks: SharedCounter,
    pub raw_blocks: SharedCounter,
    pub zero_blocks: SharedCounter,
}

/// The slots that a frame needs for its compressed form.
pub(crate) type OutputSlots = SmallVec<[PoolBuffer; 1]>;

/// The codec of an instance that negotiated compression.
pub(crate) struct Codec {
    block_size: BlockSize,
    output: SlotPool,
    /// One pool per connection, so that a reader waits only for frames that it
    /// has read itself.
    staging: Vec<SlotPool>,
    workers: Workers,
    counters: CodecCounters,
}

/// Returns the number of slots for the largest frame: one per block, and one for
/// the header and the block table.
fn slots_per_frame(max_message_size: u32, block_size: BlockSize) -> u32 {
    block_size.block_count(max_message_size) + 1
}

/// Returns the size of the slots for blocks to send. The encoder needs room for
/// its worst case.
fn output_slot_size(block_size: BlockSize) -> u32 {
    (get_maximum_output_size(block_size.get() as usize) as u32).next_multiple_of(PAGE_SIZE)
}

/// Checks that the largest message fits into the pools.
pub(crate) fn validate(config: &InstanceConfig, block_size: BlockSize) -> Result<(), &'static str> {
    let limits = &config.limits;
    let slot_size = output_slot_size(block_size);
    let is_valid = limits.codec_pool_bytes / slot_size
        >= slots_per_frame(limits.max_message_size, block_size)
        && block_size.prefix_len(limits.max_message_size) <= slot_size.into();
    if is_valid {
        Ok(())
    } else {
        Err("the codec pool is too small for the largest message")
    }
}

/// Returns the memory for blocks to send, and for received blocks of one
/// connection.
pub(crate) fn buffer_classes(
    config: &InstanceConfig,
    block_size: BlockSize,
    connections: u32,
) -> (BufferClass, BufferClass) {
    let limits = &config.limits;
    let largest = slots_per_frame(limits.max_message_size, block_size);
    let class = |buffer_size, bytes: u32, usage| BufferClass {
        buffer_size,
        count: (bytes / buffer_size).max(largest),
        usage,
    };
    (
        class(
            output_slot_size(block_size),
            limits.codec_pool_bytes,
            BufferUsage::CodecOutput,
        ),
        class(
            block_size.get(),
            limits.codec_pool_bytes / connections,
            BufferUsage::CodecStaging,
        ),
    )
}

impl Codec {
    pub fn new(config: &InstanceConfig, block_size: BlockSize, connections: u32) -> Self {
        let (output, staging) = buffer_classes(config, block_size, connections);
        let threads = match config.threading {
            Threading::Dedicated => config.codec_threads,
            Threading::OnDriver(_) => 0,
        };
        Self {
            block_size,
            output: SlotPool::new(output),
            staging: (0..connections).map(|_| SlotPool::new(staging)).collect(),
            workers: Workers::new(threads, &config.thread_placement.codec),
            counters: CodecCounters::default(),
        }
    }

    pub fn stats(&self) -> CompressionStats {
        let counters = &self.counters;
        CompressionStats {
            content_bytes: counters.content_bytes.get(),
            encoded_bytes: counters.encoded_bytes.get(),
            lz4_blocks: counters.lz4_blocks.get(),
            raw_blocks: counters.raw_blocks.get(),
            zero_blocks: counters.zero_blocks.get(),
        }
    }

    /// Waits for the slots of a frame with `content_len` bytes.
    pub async fn acquire_output(
        &self,
        memory: &dyn BufferMemory,
        content_len: u32,
    ) -> Result<OutputSlots, BackendError> {
        let pool = self.output.get(memory)?;
        let count = slots_per_frame(content_len, self.block_size) as usize;
        pool.acquire_many(count)
            .await
            .map_err(|PoolClosed| BackendError::Aborted)
    }

    /// Allocates the memory to receive compressed frames.
    ///
    /// This can take many milliseconds. A reader must not do it, because control
    /// frames wait behind the frame that it reads.
    pub fn prepare_receive(&self, memory: &dyn BufferMemory) -> Result<(), BackendError> {
        for pool in &self.staging {
            pool.get(memory)?;
        }
        Ok(())
    }

    /// Fails all waits for slots, and drops the work that has not started.
    pub fn close(&self) {
        self.output.close();
        self.staging.iter().for_each(SlotPool::close);
        self.workers.close();
    }

    /// Waits until no thread works on a frame. The codec must be closed.
    pub async fn stopped(&self) {
        self.workers.stopped().await;
    }
}

impl Inspect for Codec {
    fn inspect(&self, req: inspect::Request<'_>) {
        req.respond()
            .field("block_size", self.block_size.get())
            .field("queued_jobs", self.workers.queued())
            .field("output", &self.output)
            .field("staging", inspect::iter_by_index(&self.staging))
            .field("sent", &self.counters);
    }
}
