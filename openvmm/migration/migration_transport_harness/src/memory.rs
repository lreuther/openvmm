// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Synthetic guest memory.

use anyhow::Context;
use guestmem::GuestMemory;
use serde::Deserialize;
use serde::Serialize;
use std::fmt;
use std::fmt::Display;
use std::io::Read;
use std::path::PathBuf;
use std::str::FromStr;

pub const PAGE_SIZE: usize = 4096;

/// The unit in which threads process memory.
const BLOCK_SIZE: usize = 1024 * 1024;

/// The initial content of the guest memory of the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fill {
    /// All bytes are zero.
    Zero,
    /// Pseudo-random bytes, which cannot be compressed.
    Random,
    /// A mix of 40% zero pages, 40% pages with small numbers, and 20%
    /// pseudo-random pages.
    Mixed,
    /// The content of a file, e.g. a memory image. It is repeated if the memory
    /// is larger.
    File(PathBuf),
}

impl FromStr for Fill {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "zero" => Self::Zero,
            "random" => Self::Random,
            "mixed" => Self::Mixed,
            path => Self::File(path.into()),
        })
    }
}

impl Display for Fill {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero => f.pad("zero"),
            Self::Random => f.pad("random"),
            Self::Mixed => f.pad("mixed"),
            Self::File(path) => path.display().fmt(f),
        }
    }
}

/// A pseudo-random sequence.
pub struct Random(u64);

impl Random {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
}

/// Fills a page. The content depends only on the arguments.
fn fill_page(fill: &Fill, page: u64, target: &mut [u8]) {
    let mut random = Random::new(page);
    let words = target.chunks_exact_mut(8);
    match (fill, page % 10) {
        (Fill::Random, _) | (Fill::Mixed, 8..) => {
            words.for_each(|word| word.copy_from_slice(&random.next().to_le_bytes()));
        }
        (Fill::Mixed, 4..) => {
            words.for_each(|word| word.copy_from_slice(&(random.next() >> 52).to_le_bytes()));
        }
        _ => target.fill(0),
    }
}

/// Calls `f` for all blocks of the memory, on several threads. Returns the sum
/// of the results.
fn for_each_block(
    size: usize,
    f: impl Fn(usize, &mut [u8]) -> anyhow::Result<u64> + Sync,
) -> anyhow::Result<u64> {
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(16));
    std::thread::scope(|scope| {
        let f = &f;
        let workers: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    let mut block = vec![0; BLOCK_SIZE];
                    (thread * BLOCK_SIZE..size)
                        .step_by(threads * BLOCK_SIZE)
                        .try_fold(0u64, |sum, start| {
                            let len = BLOCK_SIZE.min(size - start);
                            anyhow::Ok(sum.wrapping_add(f(start, &mut block[..len])?))
                        })
                })
            })
            .collect();
        workers.into_iter().try_fold(0u64, |sum, worker| {
            let result = worker.join().expect("worker does not panic");
            Ok(sum.wrapping_add(result?))
        })
    })
}

/// Allocates guest memory. Every page is present afterwards, so page faults do
/// not affect the measurement.
pub fn allocate(size: usize, fill: &Fill) -> anyhow::Result<GuestMemory> {
    let memory = GuestMemory::allocate(size);
    if let Fill::File(path) = fill {
        let mut image = Vec::new();
        fs_err::File::open(path)?
            .take(size as u64)
            .read_to_end(&mut image)
            .with_context(|| format!("failed to read {}", path.display()))?;
        anyhow::ensure!(!image.is_empty(), "{} is empty", path.display());
        for start in (0..size).step_by(image.len()) {
            memory.write_at(start as u64, &image[..image.len().min(size - start)])?;
        }
        return Ok(memory);
    }
    for_each_block(size, |start, block| {
        for (i, page) in block.chunks_mut(PAGE_SIZE).enumerate() {
            fill_page(fill, (start / PAGE_SIZE + i) as u64, page);
        }
        memory.write_at(start as u64, block)?;
        Ok(0)
    })?;
    Ok(memory)
}

/// Returns a checksum. It covers the content and the position of each word.
pub fn checksum(memory: &GuestMemory, size: usize) -> anyhow::Result<u64> {
    for_each_block(size, |start, block| {
        memory.read_at(start as u64, block)?;
        let pages = block.chunks(PAGE_SIZE).enumerate().map(|(i, page)| {
            let seed = (start / PAGE_SIZE + i) as u64 + 1;
            page.chunks_exact(8).fold(seed, |sum, word| {
                let word = u64::from_le_bytes(word.try_into().expect("word has 8 bytes"));
                (sum ^ word)
                    .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    .rotate_left(29)
            })
        });
        Ok(pages.fold(0, u64::wrapping_add))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn checksum_detects_changes_and_moves() {
        const SIZE: usize = 3 * BLOCK_SIZE + 2 * PAGE_SIZE;
        let memory = allocate(SIZE, &Fill::Mixed).unwrap();
        let original = checksum(&memory, SIZE).unwrap();
        assert_eq!(
            checksum(&allocate(SIZE, &Fill::Mixed).unwrap(), SIZE).unwrap(),
            original
        );

        let mut page = [0; PAGE_SIZE];
        let last = (SIZE - PAGE_SIZE) as u64;
        memory.read_at(last, &mut page).unwrap();
        page[17] ^= 1;
        memory.write_at(last, &page).unwrap();
        assert_ne!(checksum(&memory, SIZE).unwrap(), original);
        page[17] ^= 1;
        memory.write_at(last, &page).unwrap();
        assert_eq!(checksum(&memory, SIZE).unwrap(), original);

        // Exchange two pages.
        let mut pages = [[0; PAGE_SIZE]; 2];
        for (gpa, page) in [5, 9].into_iter().zip(&mut pages) {
            memory.read_at(gpa * PAGE_SIZE as u64, page).unwrap();
        }
        for (gpa, page) in [9, 5].into_iter().zip(&pages) {
            memory.write_at(gpa * PAGE_SIZE as u64, page).unwrap();
        }
        assert_ne!(checksum(&memory, SIZE).unwrap(), original);
    }
}
