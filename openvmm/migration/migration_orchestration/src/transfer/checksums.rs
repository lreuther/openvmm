// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Checksums of the guest memory, which find changes that were not transferred.

use crate::protocol::MEMORY_CHUNK;
use guestmem::GuestMemory;
use guestmem::GuestMemoryError;
use memory_range::MemoryRange;
use std::future::poll_fn;
use std::hash::DefaultHasher;
use std::hash::Hasher;
use std::task::Poll;

/// Returns the checksum of a range of at most [`MEMORY_CHUNK`] bytes.
///
/// The algorithm is not a part of the protocol. Both nodes must have the same
/// build anyway.
pub async fn checksum(
    guest_memory: &GuestMemory,
    range: MemoryRange,
) -> Result<u64, GuestMemoryError> {
    assert!(range.len() <= MEMORY_CHUNK);
    let mut content = vec![0; range.len() as usize];
    guest_memory.read_at(range.start(), &mut content)?;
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
