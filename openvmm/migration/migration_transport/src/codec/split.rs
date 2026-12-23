// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Splits a buffer into blocks that several threads fill at the same time.
//!
//! Safe code can only do this with scoped threads. The codec threads exist as
//! long as the instance, so this module shares the ownership of the buffer. It
//! contains all `unsafe` code of the crate.

// UNSAFETY: Creating disjoint mutable slices that share the ownership of a
// buffer.
#![expect(unsafe_code)]

use std::ops::Deref;
use std::ops::DerefMut;
use std::ptr::NonNull;
use std::sync::Arc;

/// Memory with an owner. `B` must return the same memory each time.
pub(crate) trait SplitMemory: DerefMut<Target = [u8]> + Send + Sync {}

impl SplitMemory for crate::buffer::PoolBuffer {}

/// A buffer whose content belongs to its [`Block`]s.
pub(crate) struct SplitBuffer<B>(Arc<B>);

/// A part of a [`SplitBuffer`]. It has exclusive access to its bytes.
pub(crate) struct Block<B> {
    // Invariant: as long as a block exists, nothing but the blocks accesses the
    // content of the buffer, and the blocks do not overlap.
    start: NonNull<u8>,
    len: usize,
    /// Keeps the memory alive. The block never accesses it.
    _buffer: Arc<B>,
}

// SAFETY: a block is like a `&mut [u8]` for its bytes, which can be sent to
// another thread. Its owner can be dropped on any thread, because `B` is `Send`
// and `Sync`.
unsafe impl<B: Send + Sync> Send for Block<B> {}

// SAFETY: a shared block permits only to read its bytes. `B` is `Sync`.
unsafe impl<B: Send + Sync> Sync for Block<B> {}

impl<B: SplitMemory> SplitBuffer<B> {
    /// Splits the first `len` bytes of `buffer` into blocks of `block_size`
    /// bytes. The last one can be smaller.
    ///
    /// Panics if `buffer` is smaller than `len`.
    pub fn new(buffer: B, len: usize, block_size: usize) -> (Self, Vec<Block<B>>) {
        let mut buffer = Arc::new(buffer);
        // The buffer is at its final place now. Moving it later could invalidate
        // the pointers.
        let memory = Arc::get_mut(&mut buffer).expect("there is one reference");
        let start = NonNull::from(&mut memory[..len]).cast::<u8>();
        let blocks = (0..len)
            .step_by(block_size)
            .map(|offset| Block {
                // SAFETY: `offset` is inside the first `len` bytes.
                start: unsafe { start.add(offset) },
                len: block_size.min(len - offset),
                _buffer: buffer.clone(),
            })
            .collect();
        (Self(buffer), blocks)
    }

    /// Returns the buffer, or `None` if some of its blocks still exist.
    pub fn join(self) -> Option<B> {
        // This synchronizes with the threads that dropped their blocks.
        Arc::into_inner(self.0)
    }
}

impl<B> Deref for Block<B> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the memory is valid as long as `_buffer` exists. By the
        // invariant, nothing else writes to it while `self` is borrowed.
        unsafe { std::slice::from_raw_parts(self.start.as_ptr(), self.len) }
    }
}

impl<B> DerefMut for Block<B> {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: the memory is valid as long as `_buffer` exists. By the
        // invariant, nothing else accesses it while `self` is borrowed.
        unsafe { std::slice::from_raw_parts_mut(self.start.as_ptr(), self.len) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    impl SplitMemory for Vec<u8> {}

    #[test]
    fn threads_fill_the_blocks() {
        for (len, expected) in [
            (0, vec![]),
            (1, vec![1]),
            (100, vec![100]),
            (101, vec![100, 1]),
            (1000, vec![100; 10]),
        ] {
            let (buffer, blocks) = SplitBuffer::new(vec![0xffu8; 1000], len, 100);
            let sizes = blocks.iter().map(|block| block.len());
            assert_eq!(sizes.collect::<Vec<_>>(), expected);
            let threads = blocks.into_iter().enumerate().map(|(i, mut block)| {
                std::thread::spawn(move || {
                    assert!(block.iter().all(|&byte| byte == 0xff));
                    block.fill(i as u8);
                })
            });
            for thread in threads.collect::<Vec<_>>() {
                thread.join().unwrap();
            }
            let buffer = buffer.join().unwrap();
            for (i, &byte) in buffer.iter().enumerate() {
                assert_eq!(byte, if i < len { (i / 100) as u8 } else { 0xff });
            }
        }
    }

    #[test]
    fn a_buffer_is_joined_only_without_blocks() {
        let (buffer, mut blocks) = SplitBuffer::new(vec![0u8; 10], 10, 5);
        blocks.pop();
        assert!(buffer.join().is_none());
        // The remaining block keeps the memory alive.
        blocks[0].fill(1);
        assert_eq!(*blocks[0], [1; 5]);
    }
}
