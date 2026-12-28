// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A request to the backend that can outlive the wait for its result.

use disk_backend::DiskError;
use futures::future::BoxFuture;
use guestmem::ranges::PagedRange;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

pub type Result = std::result::Result<(), DiskError>;

/// The guest memory of a request.
pub struct Buffer {
    gpns: Vec<u64>,
    offset: usize,
    len: usize,
}

impl Buffer {
    pub fn new(range: PagedRange<'_>) -> Self {
        Self {
            gpns: range.gpns().to_vec(),
            offset: range.offset(),
            len: range.len(),
        }
    }

    pub fn range(&self) -> PagedRange<'_> {
        PagedRange::new(self.offset, self.len, &self.gpns).expect("copied from a valid range")
    }

    /// Returns the guest physical addresses. An invalid address belongs to no memory.
    fn addresses(&self) -> impl Iterator<Item = Range<u64>> {
        let ranges = self.range().ranges();
        ranges.filter_map(|range| range.ok().map(|range| range.start..range.end))
    }
}

/// A request that the backend executes.
///
/// Both the device and the migration can wait for it. Each of them can stop to wait at any time.
pub struct Io {
    state: Mutex<State>,
    waiting: Arc<Waiting>,
    /// The memory that the request changes.
    destination: Option<Arc<Buffer>>,
}

struct State {
    /// `None` when the request is complete.
    future: Option<BoxFuture<'static, Result>>,
    result: Option<Result>,
}

/// Whoever waits for a request. The backend knows only one waker, so it gets the one of this
/// object, which wakes all of them.
#[derive(Default)]
struct Waiting {
    /// Waits for the result.
    device: Mutex<Option<Waker>>,
    /// Waits for the end.
    migration: Mutex<Option<Waker>>,
}

impl Wake for Waiting {
    fn wake(self: Arc<Self>) {
        for waiting in [&self.device, &self.migration] {
            let waker = waiting.lock().take();
            waker.into_iter().for_each(Waker::wake);
        }
    }
}

impl Io {
    pub fn new(future: BoxFuture<'static, Result>, destination: Option<Arc<Buffer>>) -> Self {
        Self {
            state: Mutex::new(State {
                future: Some(future),
                result: None,
            }),
            waiting: Arc::default(),
            destination,
        }
    }

    pub fn is_complete(&self) -> bool {
        self.state.lock().future.is_none()
    }

    /// Returns the addresses that the request can change.
    pub fn changed_memory(&self) -> Vec<Range<u64>> {
        let destination = self.destination.iter();
        destination.flat_map(|buffer| buffer.addresses()).collect()
    }

    /// Waits for the result, which only one caller gets.
    pub fn poll_result(&self, cx: &mut Context<'_>) -> Poll<Result> {
        let mut state = self.state.lock();
        if let Some(result) = state.result.take() {
            return Poll::Ready(result);
        }
        *self.waiting.device.lock() = Some(cx.waker().clone());
        self.poll_backend(&mut state).map(|()| {
            let result = state.result.take();
            result.expect("the result is taken once")
        })
    }

    /// Waits for the end of the request, and keeps its result.
    pub fn poll_end(&self, cx: &mut Context<'_>) -> Poll<()> {
        *self.waiting.migration.lock() = Some(cx.waker().clone());
        self.poll_backend(&mut self.state.lock())
    }

    fn poll_backend(&self, state: &mut State) -> Poll<()> {
        let Some(future) = &mut state.future else {
            return Poll::Ready(());
        };
        let waker = self.waiting.clone().into();
        let result = std::task::ready!(future.as_mut().poll(&mut Context::from_waker(&waker)));
        state.future = None;
        state.result = Some(result);
        // The other one does not know yet that the request is complete.
        waker.wake();
        Poll::Ready(())
    }
}
