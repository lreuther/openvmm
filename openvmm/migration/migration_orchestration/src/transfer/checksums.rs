// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Checksums of the guest memory, which find changes that were not transferred.
//!
//! An I/O that the destination repeats can change its buffer at any time, so the checksums do
//! not contain these bytes.

use super::memory::chunks;
use crate::protocol::MAX_CHECKSUMS;
use crate::protocol::MEMORY_CHUNK;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use memory_range::MemoryRange;
use std::future::poll_fn;
use std::hash::DefaultHasher;
use std::hash::Hasher;
use std::ops::Range;
use std::task::Poll;

/// Returns the checksum of a range of at most [`MEMORY_CHUNK`] bytes, without the `ignored`
/// ones.
///
/// The algorithm is not a part of the protocol. Both nodes must have the same
/// build anyway.
pub async fn calculate(
    guest_memory: &GuestMemory,
    range: MemoryRange,
    ignored: &[Range<u64>],
) -> Result<u64, GuestMemoryError> {
    assert!(range.len() <= MEMORY_CHUNK);
    let mut content = vec![0; range.len() as usize];
    guest_memory.read_at(range.start(), &mut content)?;
    for bytes in ignored {
        let bytes = bytes.start - range.start()..bytes.end - range.start();
        content[bytes.start as usize..bytes.end as usize].fill(0);
    }
    let mut hasher = DefaultHasher::new();
    hasher.write(&content);
    // The thread also handles the events of the attempt.
    let mut yielded = false;
    poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
    Ok(hasher.finish())
}

/// Sorts the ranges, and combines the ones that overlap or are adjacent.
pub fn merge(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
    ranges.retain(|range| range.start < range.end);
    ranges.sort_unstable_by_key(|range| range.start);
    let mut merged = Vec::<Range<u64>>::new();
    for range in ranges {
        match merged.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

/// Returns the parts of `ranges` in a range of the memory. `ranges` is the result of [`merge`].
pub fn overlaps(ranges: &[Range<u64>], memory: MemoryRange) -> Vec<Range<u64>> {
    let first = ranges.partition_point(|range| range.end <= memory.start());
    let ranges = ranges[first..].iter();
    let ranges = ranges.take_while(|range| range.start < memory.end());
    ranges
        .map(|range| range.start.max(memory.start())..range.end.min(memory.end()))
        .collect()
}

/// Divides the memory into ranges that need a checksum, together with the bytes that it must
/// ignore. Returns the content of each message.
pub fn messages(
    ram: &[MemoryRange],
    ignored: &[Range<u64>],
) -> Vec<Vec<(MemoryRange, Vec<Range<u64>>)>> {
    let mut messages = vec![Vec::new()];
    let mut size = 0;
    for range in ram.iter().copied().flat_map(chunks) {
        let mut parts = vec![range];
        while let Some(range) = parts.pop() {
            let mut ignored = overlaps(ignored, range);
            if 1 + ignored.len() > MAX_CHECKSUMS {
                let pages = range.page_count_4k();
                if pages > 1 {
                    let middle = range.start_4k_gpn() + pages / 2;
                    let ends = [range.start_4k_gpn()..middle, middle..range.end_4k_gpn()];
                    parts.extend(ends.map(MemoryRange::from_4k_gpn_range).into_iter().rev());
                    continue;
                }
                // The buffers of a disk are larger than this.
                ignored = vec![range.start()..range.end()];
            }
            if size + 1 + ignored.len() > MAX_CHECKSUMS {
                messages.push(Vec::new());
                size = 0;
            }
            size += 1 + ignored.len();
            messages
                .last_mut()
                .expect("not empty")
                .push((range, ignored));
        }
    }
    messages
}

#[cfg(test)]
mod tests {
    use super::*;
    use pal_async::async_test;
    use test_with_tracing::test;

    #[async_test]
    async fn only_ignored_bytes_can_be_different() {
        let range = MemoryRange::new(0..8192);
        let memory = GuestMemory::allocate(8192);
        let ignored = merge(vec![4090..4100, 7..8, 4095..5000, 9..9]);
        assert_eq!(ignored, [7..8, 4090..5000]);
        let expected = calculate(&memory, range, &ignored).await.unwrap();
        for (address, matters) in [
            (6, true),
            (7, false),
            (8, true),
            (4089, true),
            (4090, false),
            (4999, false),
            (5000, true),
        ] {
            memory.write_at(address, &[1]).unwrap();
            let actual = calculate(&memory, range, &ignored).await.unwrap();
            assert_eq!(actual != expected, matters, "{address}");
            memory.write_at(address, &[0]).unwrap();
        }
    }

    /// The messages have a limit, and contain all of the memory.
    #[test]
    fn many_buffers_need_many_messages() {
        let ram = [
            MemoryRange::new(0..3 * MEMORY_CHUNK),
            MemoryRange::new(4 * MEMORY_CHUNK..4 * MEMORY_CHUNK + 8192),
        ];
        // Many small buffers in a few pages, and one that continues in the next range.
        let buffers = (0..2000).map(|index| 4096 + index * 32..4096 + index * 32 + 8);
        let large = MEMORY_CHUNK - 100..MEMORY_CHUNK + 100;
        let ignored = merge(buffers.chain([large]).collect());
        let messages = messages(&ram, &ignored);
        for message in &messages {
            let size = message.iter().map(|(_, ignored)| 1 + ignored.len());
            assert!(size.sum::<usize>() <= MAX_CHECKSUMS);
        }
        let ranges = messages.iter().flatten().map(|(range, _)| *range);
        assert!(memory_range::flatten_ranges(ranges).eq(ram));
        // No other byte is ignored.
        let parts = messages.iter().flatten().flat_map(|(_, ignored)| ignored);
        assert_eq!(merge(parts.cloned().collect()), ignored);
    }
}
