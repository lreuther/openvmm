// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Checks the memory orderings of the write log with `loom`.
//!
//! These tests need their own process. `loom` replaces the signal handler that other
//! tests of this crate need, because they cause faults.

// xtask-fmt allow-target-arch dependency
#![cfg(target_arch = "x86_64")]

#[path = "../src/write_log/bits.rs"]
#[macro_use]
#[expect(dead_code, reason = "the models do not use everything")]
mod bits;

use bits::LogBits;
use bits::Word;
use guestmem::page_bitmap;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use loom::sync::Arc;
use loom::sync::Mutex;
use loom::sync::atomic::AtomicBool;
use loom::sync::atomic::AtomicU64;
use loom::sync::atomic::Ordering;
use loom::sync::atomic::fence;
use loom::thread;

impl_word!(AtomicU64);

/// One page, which each writer writes once.
struct Model {
    content: [AtomicU64; 2],
    bits: LogBits<AtomicU64>,
    on: AtomicBool,
}

impl Model {
    fn new(on: bool) -> Self {
        Self {
            content: [0; 2].map(AtomicU64::new),
            bits: LogBits::with(1, |count| (0..count).map(|_| AtomicU64::new(0)).collect()),
            on: AtomicBool::new(on),
        }
    }

    fn write(&self, writer: usize) {
        self.content[writer].store(1, Ordering::Relaxed);
    }

    fn mark(&self) {
        if self.on.load(Ordering::Acquire) {
            self.bits.mark(0..1);
        }
    }

    fn read(&self) -> [u64; 2] {
        self.content
            .each_ref()
            .map(|content| content.load(Ordering::Relaxed))
    }

    /// Updates the copy if the page is marked.
    fn collect(&self, copy: &mut [u64; 2]) {
        let mut pages = PageBitmap::default();
        self.bits.take(Block::containing(0), &mut pages);
        if !pages.is_empty() {
            *copy = self.read();
        }
    }
}

/// `loom` runs the test with all interleavings of the threads that have few
/// involuntary switches, and with all values that the memory model allows.
fn check(test: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(test);
}

fn two_writers(write: fn(&Model, usize)) {
    check(move || {
        let model = Arc::new(Model::new(true));
        let writers = [0, 1].map(|writer| {
            let model = model.clone();
            thread::spawn(move || write(&model, writer))
        });
        let mut copy = [0; 2];
        model.collect(&mut copy);
        for writer in writers {
            writer.join().unwrap();
        }
        model.collect(&mut copy);
        assert_eq!(copy, [1; 2], "a write is missing");
    });
}

#[test]
fn loom_no_write_is_lost() {
    two_writers(|model, writer| {
        model.write(writer);
        model.mark();
    });
}

#[test]
#[should_panic(expected = "a write is missing")]
fn loom_finds_a_mark_before_the_write() {
    two_writers(|model, writer| {
        model.mark();
        model.write(writer);
    });
}

/// A lock ends during the final query. `leave` is the end of the lock in the
/// list.
fn end_of_lock(end: fn(&Model, leave: &dyn Fn())) {
    check(move || {
        let model = Arc::new(Model::new(true));
        let held = Arc::new(Mutex::new(true));
        model.write(0);
        let lock = {
            let (model, held) = (model.clone(), held.clone());
            thread::spawn(move || end(&model, &|| *held.lock().unwrap() = false))
        };
        let mut copy = [0; 2];
        if *held.lock().unwrap() {
            copy = model.read();
        }
        model.collect(&mut copy);
        lock.join().unwrap();
        assert_eq!(copy, [1, 0], "a write is missing");
    });
}

#[test]
fn loom_end_of_a_lock_is_not_missed() {
    end_of_lock(|model, leave| {
        model.mark();
        leave();
    });
}

#[test]
#[should_panic(expected = "a write is missing")]
fn loom_finds_a_lock_that_leaves_too_early() {
    end_of_lock(|model, leave| {
        leave();
        model.mark();
    });
}

/// The log starts while a thread writes. A light and a heavy fence have the same
/// effect as two `SeqCst` fences.
fn start(write: fn(&Model)) {
    check(move || {
        let model = Arc::new(Model::new(false));
        let writer = {
            let model = model.clone();
            thread::spawn(move || write(&model))
        };
        model.on.store(true, Ordering::Release);
        fence(Ordering::SeqCst);
        let mut copy = model.read();
        writer.join().unwrap();
        model.collect(&mut copy);
        assert_eq!(copy, [1, 0], "a write is missing");
    });
}

#[test]
fn loom_start_misses_no_write() {
    start(|model| {
        model.write(0);
        fence(Ordering::SeqCst);
        model.mark();
    });
}

#[test]
#[should_panic(expected = "a write is missing")]
fn loom_finds_a_missing_fence() {
    start(|model| {
        model.write(0);
        model.mark();
    });
}

#[test]
#[should_panic(expected = "a write is missing")]
fn loom_finds_a_check_before_the_write() {
    start(|model| {
        let on = model.on.load(Ordering::Acquire);
        fence(Ordering::SeqCst);
        model.write(0);
        if on {
            model.bits.mark(0..1);
        }
    });
}
