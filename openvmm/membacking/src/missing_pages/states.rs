// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The states of the pages and windows while pages can be missing.
//!
//! Two facts decide whether an access succeeds: whether the page has its content,
//! and whether the window around it is open. Different threads change them, and
//! none of them may wait for another one. These orders make sure that each present
//! page is opened, and that no missing page is:
//!
//! | Installer of a page | Whoever opens the window |
//! | --- | --- |
//! | 1. Claim the page. Drop the copy if somebody else did | 1. Touch the window. Only the first one opens it |
//! | 2. Write the content | 2. Fence |
//! | 3. Remove the page from the missing ones | 3. Read the missing pages |
//! | 4. Fence | 4. Open all others |
//! | 5. Open the page if the window is touched | |
//!
//! With the fences, at least one of them sees what the other one did. Both can open
//! the same page, which has no effect. A claim is never revoked, so a late copy
//! cannot replace what the VM has written.

use guestmem::page_bitmap::BLOCK_PAGES;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use guestmem::page_bitmap::RANGE_PAGES;
use guestmem::page_bitmap::RANGE_WORDS;
use std::sync::OnceLock;

/// The words with the pages of a block.
const PAGE_WORDS: usize = BLOCK_PAGES / 64;
/// The words with the windows of a block.
const WINDOW_WORDS: usize = BLOCK_PAGES / RANGE_PAGES / 64;

/// 64 bits that several threads change. The model test uses another type.
pub(crate) trait Word: Sized {
    fn zero() -> Self;
    fn load(&self) -> u64;
    /// Sets bits, and returns the previous ones.
    fn set(&self, bits: u64) -> u64;
    /// Clears bits, and returns the previous ones.
    fn clear(&self, bits: u64) -> u64;
    /// Orders all previous stores of this thread before all following loads.
    fn fence();
}

macro_rules! impl_word {
    ($atomic:ty, $fence:path) => {
        impl Word for $atomic {
            fn zero() -> Self {
                Self::new(0)
            }

            fn load(&self) -> u64 {
                self.load(Ordering::Acquire)
            }

            fn set(&self, bits: u64) -> u64 {
                self.fetch_or(bits, Ordering::AcqRel)
            }

            fn clear(&self, bits: u64) -> u64 {
                self.fetch_and(!bits, Ordering::AcqRel)
            }

            fn fence() {
                $fence(Ordering::SeqCst);
            }
        }
    };
}

/// The states of all pages and windows.
#[derive(Debug)]
pub(crate) struct PageStates<W> {
    blocks: Box<[BlockStates<W>]>,
}

#[derive(Debug)]
struct BlockStates<W> {
    /// The windows that somebody opens, or has opened.
    touched: [W; WINDOW_WORDS],
    /// Only set for a block with missing pages.
    pages: OnceLock<MissingStates<W>>,
}

/// A page is missing, then missing and claimed, then only claimed. All others were
/// never listed.
#[derive(Debug)]
struct MissingStates<W> {
    missing: Box<[W]>,
    claimed: Box<[W]>,
    requested: Box<[W]>,
}

/// The pages of a word that an installer got.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) struct Claim {
    /// This installer must write these pages.
    pub claimed: u64,
    /// These pages were never missing.
    pub unlisted: u64,
}

impl<W: Word> PageStates<W> {
    /// Returns the states for `pages` pages. All windows are closed.
    pub fn new(pages: usize) -> Self {
        let blocks = (0..pages.div_ceil(BLOCK_PAGES)).map(|_| BlockStates {
            touched: std::array::from_fn(|_| W::zero()),
            pages: OnceLock::new(),
        });
        Self {
            blocks: blocks.collect(),
        }
    }

    /// Adds the missing pages of a block. Fails if the block already has some.
    pub fn list(&self, block: Block, pages: &PageBitmap) -> Result<(), AlreadyListed> {
        let words = || (0..PAGE_WORDS).map(|_| W::zero()).collect::<Box<[_]>>();
        let states = MissingStates {
            missing: words(),
            claimed: words(),
            requested: words(),
        };
        for (word, bits) in pages.words() {
            states.missing[word].set(bits);
        }
        let block = &self.blocks[block.index()];
        block.pages.set(states).map_err(|_| AlreadyListed)
    }

    fn pages(&self, block: Block) -> Option<&MissingStates<W>> {
        self.blocks.get(block.index())?.pages.get()
    }

    /// Returns the missing pages of a word.
    pub fn missing(&self, block: Block, word: usize) -> u64 {
        self.pages(block)
            .map_or(0, |pages| pages.missing[word].load())
    }

    /// Returns the pages of a word that were missing, and have their content now.
    pub fn arrived(&self, block: Block, word: usize) -> u64 {
        self.pages(block).map_or(0, |pages| {
            pages.claimed[word].load() & !pages.missing[word].load()
        })
    }

    /// Takes pages for an installation. This must precede the write.
    pub fn claim(&self, block: Block, word: usize, bits: u64) -> Claim {
        let Some(pages) = self.pages(block) else {
            return Claim {
                claimed: 0,
                unlisted: bits,
            };
        };
        // A page is claimed before it stops to be missing. So the opposite order
        // finds each listed page in at least one of the words.
        let missing = pages.missing[word].load();
        let before = pages.claimed[word].load();
        let listed = bits & (missing | before);
        let claimed = listed & !pages.claimed[word].set(listed);
        Claim {
            claimed,
            unlisted: bits & !listed,
        }
    }

    /// Records that claimed pages have their content. Returns whether the caller
    /// must open them.
    pub fn installed(&self, block: Block, word: usize, bits: u64) -> bool {
        let pages = self.pages(block).expect("the pages are claimed");
        pages.missing[word].clear(bits);
        W::fence();
        self.is_touched(block, word / RANGE_WORDS)
    }

    /// Records that somebody needs a window. The caller must open it if this returns
    /// `true`. The caller must read the missing pages only after this.
    pub fn touch(&self, block: Block, window: usize) -> bool {
        let bit = 1 << (window % 64);
        let first = self.blocks[block.index()].touched[window / 64].set(bit) & bit == 0;
        W::fence();
        first
    }

    pub fn is_touched(&self, block: Block, window: usize) -> bool {
        let touched = self.blocks[block.index()].touched[window / 64].load();
        touched & (1 << (window % 64)) != 0
    }

    /// Returns whether this is the first request for a missing page.
    pub fn request(&self, block: Block, page: usize) -> bool {
        let bit = 1 << (page % 64);
        self.pages(block)
            .is_some_and(|pages| pages.requested[page / 64].set(bit) & bit == 0)
    }
}

/// A block has two lists of missing pages.
#[derive(Debug, thiserror::Error)]
#[error("the block already has a list of missing pages")]
pub struct AlreadyListed;
