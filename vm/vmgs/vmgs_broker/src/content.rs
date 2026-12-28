// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The content of a VMGS file that a live migration copies to another node.
//!
//! The nodes of a migration can share the VMGS file. If they do not, the destination creates its
//! own file with this content, before the source closes its one.

use disk_backend::Disk;
use disk_backend::DiskError;
use guestmem::GuestMemory;
use mesh::payload::Protobuf;
use scsi_buffers::OwnedRequestBuffers;
use thiserror::Error;
use vmcore::save_restore::SavedStateRoot;

/// The largest file that a migration copies. The VM is stopped in this time.
pub const MAX_CONTENT_SIZE: u64 = 64 * 1024 * 1024;

/// The data in one request to the disk.
const CHUNK: usize = 1024 * 1024;
/// The unit in which the content is searched for zeros.
const BLOCK: usize = 4096;

/// The content of a VMGS file. It does not contain the format of the disk image.
///
/// It can come from another node, so it has no lists whose items need more memory than their
/// encoding.
#[derive(Protobuf, SavedStateRoot)]
#[mesh(package = "vmgs.content")]
pub struct VmgsContent {
    /// The size of the disk in bytes.
    #[mesh(1)]
    size: u64,
    /// A bit for each [`BLOCK`] that `data` contains. The others contain only zeros, because
    /// most of a file was never used.
    #[mesh(2)]
    used_blocks: Vec<u8>,
    /// The content of the used blocks. The last one of the disk can be smaller.
    #[mesh(3)]
    data: Vec<u8>,
}

/// The content of a VMGS file cannot be copied.
#[derive(Debug, Error)]
pub enum ContentError {
    /// The file is too large.
    #[error("the VMGS file has {0} bytes, and only {MAX_CONTENT_SIZE} can be copied")]
    TooLarge(u64),
    /// The other node sent something that does not fit.
    #[error("the content of the VMGS file is not valid")]
    Invalid,
    /// The new file does not have the size that was requested.
    #[error("the new VMGS file has {actual} bytes instead of {expected}")]
    DifferentSize {
        /// The size of the content.
        expected: u64,
        /// The size of the disk.
        actual: u64,
    },
    /// The disk cannot be read or written.
    #[error("cannot access the VMGS file")]
    Disk(#[source] DiskError),
}

fn check_size(size: u64) -> Result<u64, ContentError> {
    match size {
        0..=MAX_CONTENT_SIZE => Ok(size),
        _ => Err(ContentError::TooLarge(size)),
    }
}

fn disk_size(disk: &Disk) -> u64 {
    (disk.sector_count()).saturating_mul(disk.sector_size().into())
}

/// Checks whether a migration can copy the content of a disk.
pub fn check_disk(disk: &Disk) -> Result<(), ContentError> {
    check_size(disk_size(disk)).map(drop)
}

impl VmgsContent {
    /// Reads a complete disk.
    pub async fn read(disk: &Disk) -> Result<Self, ContentError> {
        let size = check_size(disk_size(disk))?;
        let memory = GuestMemory::allocate(CHUNK);
        let mut chunk = vec![0; CHUNK];
        let mut content = Self {
            size,
            used_blocks: vec![0; size.div_ceil(BLOCK as u64).div_ceil(8) as usize],
            data: Vec::new(),
        };
        for start in (0..size).step_by(CHUNK) {
            let chunk = &mut chunk[..(size - start).min(CHUNK as u64) as usize];
            let buffers = OwnedRequestBuffers::linear(0, chunk.len(), true);
            let sector = start / u64::from(disk.sector_size());
            disk.read_vectored(&buffers.buffer(&memory), sector)
                .await
                .map_err(ContentError::Disk)?;
            (memory.read_at(0, chunk)).expect("the buffer is large enough");
            let first = start as usize / BLOCK;
            for (index, block) in (first..).zip(chunk.chunks(BLOCK)) {
                if block.iter().any(|&byte| byte != 0) {
                    content.used_blocks[index / 8] |= 1 << (index % 8);
                    content.data.extend_from_slice(block);
                }
            }
        }
        Ok(content)
    }

    /// Returns the size that the new disk needs.
    pub fn size(&self) -> Result<u64, ContentError> {
        check_size(self.size)
    }

    /// Writes the content to a new disk, which contains only zeros.
    pub async fn write(&self, disk: &Disk) -> Result<(), ContentError> {
        let actual = disk_size(disk);
        if actual != self.size {
            return Err(ContentError::DifferentSize {
                expected: self.size,
                actual,
            });
        }
        let sector_size = u64::from(disk.sector_size());
        let memory = GuestMemory::allocate(CHUNK);
        let mut data = self.data.as_slice();
        let is_used = |index: &usize| self.used_blocks[index / 8] >> (index % 8) & 1 != 0;
        let mut used = (0..self.used_blocks.len() * 8).filter(is_used).peekable();
        while let Some(first) = used.next() {
            let mut count = 1;
            while count < CHUNK / BLOCK && used.next_if_eq(&(first + count)).is_some() {
                count += 1;
            }
            let start = first as u64 * BLOCK as u64;
            let len = self.size.saturating_sub(start);
            let len = len.min((count * BLOCK) as u64) as usize;
            let part = data.split_off(..len);
            let part = part.filter(|part| !part.is_empty());
            let part = part.ok_or(ContentError::Invalid)?;
            if !(len as u64).is_multiple_of(sector_size) {
                return Err(ContentError::Invalid);
            }
            (memory.write_at(0, part)).expect("the buffer is large enough");
            let buffers = OwnedRequestBuffers::linear(0, len, false);
            disk.write_vectored(&buffers.buffer(&memory), start / sector_size, false)
                .await
                .map_err(ContentError::Disk)?;
        }
        if !data.is_empty() {
            return Err(ContentError::Invalid);
        }
        // The guest relies on what it has stored, also after a failure of this host.
        disk.sync_cache().await.map_err(ContentError::Disk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use disk_hook::HookDisk;
    use pal_async::async_test;
    use test_with_tracing::test;

    async fn read(disk: &Disk) -> Vec<u8> {
        let size = disk_size(disk) as usize;
        let memory = GuestMemory::allocate(size);
        let buffers = OwnedRequestBuffers::linear(0, size, true);
        let read = disk.read_vectored(&buffers.buffer(&memory), 0).await;
        read.unwrap();
        let mut content = vec![0; size];
        memory.read_at(0, &mut content).unwrap();
        content
    }

    #[async_test]
    async fn unused_blocks_are_not_copied() {
        // The last block is not complete.
        let size = 3 * CHUNK + 512;
        let disk = || HookDisk::new(size as u64, 512).into_disk();
        let source = disk();
        let memory = GuestMemory::allocate(512);
        memory.fill_at(0, 7, 512).unwrap();
        let used = [0, 3, 255, 256, 700, 3 * CHUNK / BLOCK];
        for block in used {
            let buffers = OwnedRequestBuffers::linear(0, 512, false);
            let sector = (block * BLOCK / 512) as u64;
            source
                .write_vectored(&buffers.buffer(&memory), sector, false)
                .await
                .unwrap();
        }
        let content = VmgsContent::read(&source).await.unwrap();
        assert_eq!(content.data.len(), 5 * BLOCK + 512);

        let destination = disk();
        content.write(&destination).await.unwrap();
        let expected = read(&source).await;
        assert_eq!(expected.iter().filter(|&&byte| byte == 7).count(), 6 * 512);
        assert!(read(&destination).await == expected);
    }

    /// The content comes from another node.
    #[async_test]
    async fn invalid_content_is_rejected() {
        let size = 2 * BLOCK as u64 + 512;
        let disk = HookDisk::new(size, 512).into_disk();
        let content = |blocks: &[u8], data| VmgsContent {
            size,
            used_blocks: blocks.into(),
            data: vec![7; data],
        };
        content(&[0b111], 2 * BLOCK + 512)
            .write(&disk)
            .await
            .unwrap();
        for (blocks, data) in [
            (&[0b111][..], 3 * BLOCK),
            (&[0b111], 2 * BLOCK),
            (&[0b1], BLOCK - 512),
            (&[0b1], 2 * BLOCK),
            (&[0b1000], 0),
            (&[0b1000], BLOCK),
            (&[0, 0, 0, 0xff], 8 * BLOCK),
            (&[], 1),
        ] {
            let result = content(blocks, data).write(&disk).await;
            assert!(matches!(result, Err(ContentError::Invalid)), "{blocks:?}");
        }
        let other = HookDisk::new(size + 512, 512).into_disk();
        let error = content(&[], 0).write(&other).await.unwrap_err();
        assert!(matches!(error, ContentError::DifferentSize { .. }));
        let content = VmgsContent {
            size: MAX_CONTENT_SIZE + 512,
            used_blocks: Vec::new(),
            data: Vec::new(),
        };
        content.size().unwrap_err();
    }
}
