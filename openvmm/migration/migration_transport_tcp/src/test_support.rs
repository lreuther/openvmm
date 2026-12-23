// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Streams and content for unit tests.

use futures::AsyncRead;
use futures::AsyncWrite;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameType;
use std::io;
use std::io::IoSlice;
use std::pin::Pin;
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
            sizes: sizes.to_vec(),
            position: 0,
            waited: false,
        }
    }

    fn poll_call(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<usize> {
        self.largest_call = self.largest_call.max(len);
        if self.blocked {
            return Poll::Pending;
        }
        if self.calls % 2 == 1 && !std::mem::replace(&mut self.waited, true) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.waited = false;
        let size = self.sizes[self.calls as usize % self.sizes.len()];
        self.calls += 1;
        Poll::Ready(size.min(len))
    }
}

impl AsyncRead for Script {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let rest = this.data.len() - this.position;
        let n = std::task::ready!(this.poll_call(cx, buf.len())).min(rest);
        buf[..n].copy_from_slice(&this.data[this.position..][..n]);
        this.position += n;
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Script {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let len = slices.iter().map(|slice| slice.len()).sum();
        let n = std::task::ready!(this.poll_call(cx, len));
        let end = this.data.len() + n;
        for slice in slices {
            let rest = end - this.data.len();
            this.data.extend_from_slice(&slice[..slice.len().min(rest)]);
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
