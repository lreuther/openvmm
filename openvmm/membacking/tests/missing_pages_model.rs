// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Checks the order of the operations on missing pages with `loom`.
//!
//! These tests need their own process, because `loom` replaces the signal handler
//! that other tests of this crate need.

// xtask-fmt allow-target-arch dependency
#![cfg(target_arch = "x86_64")]

#[path = "../src/missing_pages/states.rs"]
#[macro_use]
#[expect(dead_code, reason = "the models do not use everything")]
mod states;

use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use loom::sync::Arc;
use loom::sync::atomic::AtomicU64;
use loom::sync::atomic::Ordering;
use loom::sync::atomic::fence;
use loom::thread;
use states::PageStates;
use states::Word;

impl_word!(AtomicU64, fence);

/// One missing page in one window.
struct Model {
    states: PageStates<AtomicU64>,
    content: AtomicU64,
    /// Whether an access to the page succeeds.
    open: AtomicU64,
}

const NEW: u64 = 1;
/// What the VM writes after the installation.
const CHANGED: u64 = 2;

fn block() -> Block {
    Block::containing(0)
}

impl Model {
    fn new() -> Self {
        let states = PageStates::new(1);
        let mut pages = PageBitmap::default();
        pages.insert(0..1);
        states.list(block(), &pages).unwrap();
        Self {
            states,
            content: AtomicU64::new(0),
            open: AtomicU64::new(0),
        }
    }

    fn install(&self) {
        if self.states.claim(block(), 0, 1).claimed != 0 {
            self.content.store(NEW, Ordering::Relaxed);
            if self.states.installed(block(), 0, 1) {
                self.open.store(1, Ordering::Release);
            }
        }
    }

    fn open_window(&self) {
        if self.states.touch(block(), 0) && self.states.missing(block(), 0) == 0 {
            self.open.store(1, Ordering::Release);
        }
    }
}

fn check(test: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(test);
}

fn race(install: fn(&Model), open: fn(&Model)) {
    check(move || {
        let model = Arc::new(Model::new());
        let installer = {
            let model = model.clone();
            thread::spawn(move || install(&model))
        };
        open(&model);
        let seen = (model.open.load(Ordering::Acquire) != 0)
            .then(|| model.content.load(Ordering::Relaxed));
        // A panic while the other thread runs would abort the process.
        installer.join().unwrap();
        assert_ne!(seen, Some(0), "old content is visible");
        let open = model.open.load(Ordering::Acquire);
        assert_eq!(open, 1, "nobody opened the page");
    });
}

#[test]
fn loom_present_page_is_opened() {
    race(Model::install, Model::open_window);
}

#[test]
#[should_panic(expected = "nobody opened the page")]
fn loom_finds_a_window_that_is_read_too_early() {
    race(
        |model| {
            let touched = model.states.is_touched(block(), 0);
            model.states.claim(block(), 0, 1);
            model.content.store(NEW, Ordering::Relaxed);
            model.states.installed(block(), 0, 1);
            if touched {
                model.open.store(1, Ordering::Release);
            }
        },
        Model::open_window,
    );
}

#[test]
#[should_panic(expected = "old content is visible")]
fn loom_finds_a_window_that_opens_missing_pages() {
    race(Model::install, |model| {
        model.states.touch(block(), 0);
        model.open.store(1, Ordering::Release);
    });
}

/// Two copies of a page arrive, and the VM changes it as soon as it is present.
fn two_copies(install: fn(&Model)) {
    check(move || {
        let model = Arc::new(Model::new());
        model.states.touch(block(), 0);
        let installers = [(); 2].map(|()| {
            let model = model.clone();
            thread::spawn(move || install(&model))
        });
        let changed = model.open.load(Ordering::Acquire) != 0;
        if changed {
            model.content.store(CHANGED, Ordering::Relaxed);
        }
        for installer in installers {
            installer.join().unwrap();
        }
        let expected = if changed { CHANGED } else { NEW };
        let content = model.content.load(Ordering::Relaxed);
        assert_eq!(content, expected, "a write of the VM is lost");
    });
}

#[test]
fn loom_late_copy_is_dropped() {
    two_copies(Model::install);
}

#[test]
#[should_panic(expected = "a write of the VM is lost")]
fn loom_finds_a_write_before_the_claim() {
    two_copies(|model| {
        model.content.store(NEW, Ordering::Relaxed);
        model.install();
    });
}
