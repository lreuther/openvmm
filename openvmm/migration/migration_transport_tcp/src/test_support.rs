// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Streams and content for unit tests.

use crate::raw_send::SendSlice;
use crate::writer::Stream;
use futures::AsyncRead;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use std::io;
use std::io::IoSliceMut;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use zerocopy::FromZeros;

pub fn header(payload_len: u32, sequence: u64) -> FrameHeader {
    FrameHeader {
        frame_type: FrameType::DATA,
        channel_id: 1.into(),
        payload_len: payload_len.into(),
        content_len: payload_len.into(),
        sequence: sequence.into(),
        ..FrameHeader::new_zeroed()
    }
}

pub fn content(len: usize, seed: usize) -> Vec<u8> {
    (0..len).map(|i| ((i * 31 + seed) % 251) as u8).collect()
}

/// A stream whose calls transfer given numbers of bytes. Every second call
/// waits once.
pub struct Script {
    pub data: Vec<u8>,
    pub calls: u64,
    /// The largest number of bytes that a call offered.
    pub largest_call: usize,
    pub blocked: bool,
    /// The number of locked pages, and its value during each send.
    pub locked: Option<Arc<AtomicUsize>>,
    pub lock_history: Vec<usize>,
    sizes: Vec<usize>,
    position: usize,
    waited: bool,
}

impl Script {
    pub fn new(data: &[u8], sizes: &[usize]) -> Self {
        Self {
            data: data.to_vec(),
            calls: 0,
            largest_call: 0,
            blocked: false,
            locked: None,
            lock_history: Vec::new(),
            sizes: sizes.to_vec(),
            position: 0,
            waited: false,
        }
    }

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.blocked {
            return Poll::Pending;
        }
        if self.calls % 2 == 1 && !std::mem::replace(&mut self.waited, true) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.waited = false;
        Poll::Ready(())
    }

    /// Returns the number of bytes that the next call transfers.
    fn next_size(&mut self, len: usize) -> usize {
        self.largest_call = self.largest_call.max(len);
        let size = self.sizes[self.calls as usize % self.sizes.len()];
        self.calls += 1;
        size.min(len)
    }
}

impl AsyncRead for Script {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_read_vectored(cx, &mut [IoSliceMut::new(buf)])
    }

    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let rest = this.data.len() - this.position;
        std::task::ready!(this.poll_ready(cx));
        let n = this
            .next_size(buffers.iter().map(|buffer| buffer.len()).sum())
            .min(rest);
        let mut content = &this.data[this.position..][..n];
        for buffer in buffers {
            let (now, later) = content.split_at(buffer.len().min(content.len()));
            buffer[..now.len()].copy_from_slice(now);
            content = later;
        }
        this.position += n;
        Poll::Ready(Ok(n))
    }
}

impl Stream for Script {
    fn poll_send_with<R>(
        &mut self,
        cx: &mut Context<'_>,
        mut f: impl FnMut(&mut Self) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        if self.poll_ready(cx).is_pending() {
            return Poll::Pending;
        }
        Poll::Ready(f(self))
    }

    fn send(&mut self, slices: &[SendSlice<'_>]) -> io::Result<usize> {
        let locked = self
            .locked
            .iter()
            .map(|locked| locked.load(Ordering::Relaxed));
        self.lock_history.extend(locked);
        let mut content = slices
            .iter()
            .flat_map(|slice| slice.to_vec())
            .collect::<Vec<_>>();
        content.truncate(self.next_size(content.len()));
        self.data.extend_from_slice(&content);
        Ok(content.len())
    }

    fn close(&mut self) -> io::Result<()> {
        Ok(())
    }
}
