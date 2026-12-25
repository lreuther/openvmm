// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A set that several threads change.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// A bitmap whose bits several threads set and take.
///
/// Whoever takes a bit also sees everything that happened before it was set.
#[derive(Debug)]
pub struct AtomicBitmap(Box<[AtomicU64]>);

impl AtomicBitmap {
    /// Creates an empty bitmap with space for `bits`, rounded up to 64.
    pub fn new(bits: usize) -> Self {
        Self((0..bits.div_ceil(64)).map(|_| AtomicU64::new(0)).collect())
    }

    /// Adds a bit.
    pub fn set(&self, bit: usize) {
        self.set_word(bit / 64, 1 << (bit % 64));
    }

    /// Adds bits to the ones from `word * 64` on.
    pub fn set_word(&self, word: usize, bits: u64) {
        self.0[word].fetch_or(bits, Ordering::Release);
    }

    /// Returns whether a bit is set.
    pub fn contains(&self, bit: usize) -> bool {
        self.word(bit / 64) & (1 << (bit % 64)) != 0
    }

    /// Returns the bits from `word * 64` on.
    pub fn word(&self, word: usize) -> u64 {
        self.0[word].load(Ordering::Acquire)
    }

    /// Removes a bit. Returns whether it was set.
    pub fn take(&self, bit: usize) -> bool {
        self.0[bit / 64].fetch_and(!(1 << (bit % 64)), Ordering::AcqRel) & (1 << (bit % 64)) != 0
    }

    /// Removes and returns the bits from `word * 64` on.
    pub fn take_word(&self, word: usize) -> u64 {
        self.0[word].swap(0, Ordering::AcqRel)
    }

    /// Returns the number of bits that are set.
    pub fn count(&self) -> u64 {
        let words = self.0.iter();
        words
            .map(|word| u64::from(word.load(Ordering::Relaxed).count_ones()))
            .sum()
    }
}
