// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! What the gRPC client and server have in common.

use futures::AsyncRead;
use futures::AsyncWrite;
use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

/// The size of the header in front of each message: a flag for compression, and
/// the length.
pub const MESSAGE_HEADER_SIZE: usize = 5;

/// The names of the headers and trailers.
pub const STATUS: &str = "grpc-status";
pub const MESSAGE: &str = "grpc-message";
pub const STATUS_DETAILS: &str = "grpc-status-details-bin";
pub const TIMEOUT: &str = "grpc-timeout";

/// Returns `data` as an uncompressed message.
pub fn frame_message(data: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(MESSAGE_HEADER_SIZE + data.len());
    frame.push(0);
    frame.extend(&(data.len() as u32).to_be_bytes());
    frame.extend(data);
    frame
}

/// Provides the I/O traits that `h2` needs.
pub struct Compat<T>(pub T);

impl<T: AsyncRead + Unpin> tokio::io::AsyncRead for Compat<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = Pin::new(&mut self.get_mut().0);
        let n = ready!(stream.poll_read(cx, buf.initialize_unfilled()))?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl<T: AsyncWrite + Unpin> tokio::io::AsyncWrite for Compat<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_close(cx)
    }
}
