// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Reads frames from a byte stream.

use crate::pace::Pace;
use futures::AsyncRead;
use migration_transport::ProtocolError;
use migration_transport::backend::BackendError;
use migration_transport::backend::ConnectionCounters;
use migration_transport::buffer::AlignedBuffer;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::header::FRAME_HEADER_SIZE;
use migration_transport_protocol::header::FrameHeader;
use smallvec::SmallVec;
use std::future::poll_fn;
use std::io::IoSliceMut;
use std::pin::Pin;
use std::sync::Arc;
use zerocopy::FromBytes;

/// The number of bytes that the reader holds unparsed.
pub(crate) const READ_AHEAD: usize = 64 * 1024;

/// The maximum number of buffers per system call. All platforms accept more.
const MAX_SLICES: usize = 256;

/// Payloads up to this size are always copied out of the read-ahead buffer.
const SMALL_PAYLOAD: usize = 4096;

/// Splits a stream into frames.
///
/// Small frames go through the read-ahead buffer, so that one system call reads
/// many of them. Large payloads are read directly into their target.
pub(crate) struct FrameReader<R> {
    stream: R,
    connection: u32,
    pace: Pace,
    counters: Arc<ConnectionCounters>,
    buffer: AlignedBuffer,
    start: usize,
    end: usize,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub fn new(
        stream: R,
        connection: u32,
        pace: Pace,
        counters: Arc<ConnectionCounters>,
    ) -> Result<Self, BackendError> {
        Ok(Self {
            stream,
            connection,
            pace,
            counters,
            buffer: AlignedBuffer::new(READ_AHEAD)?,
            start: 0,
            end: 0,
        })
    }

    /// Reads the header and the extensions of the next frame. Returns `None` at
    /// the end of the stream.
    ///
    /// Checks only what is necessary to find the payload.
    pub async fn read_head(
        &mut self,
    ) -> Result<Option<(FrameHeader, ExtensionBytes)>, BackendError> {
        if !self.fill(FRAME_HEADER_SIZE).await? {
            return Ok(None);
        }
        let header = FrameHeader::read_from_bytes(self.take(FRAME_HEADER_SIZE))
            .expect("header has a fixed size");
        let mut extensions =
            ExtensionBytes::for_receive(header.ext_words).map_err(ProtocolError::from)?;
        let len = extensions.as_bytes().len();
        self.require(len).await?;
        extensions.as_mut_bytes().copy_from_slice(self.take(len));
        Ok(Some((header, extensions)))
    }

    /// Reads a payload into `target`.
    pub async fn read_payload(&mut self, target: &mut [u8]) -> Result<(), BackendError> {
        self.read_payload_parts(&mut [target]).await
    }

    /// Reads a payload into several buffers. Their content is not defined
    /// afterwards.
    pub async fn read_payload_parts(
        &mut self,
        targets: &mut [&mut [u8]],
    ) -> Result<(), BackendError> {
        let len: usize = targets.iter().map(|target| target.len()).sum();
        if len <= SMALL_PAYLOAD {
            self.require(len).await?;
        }
        for target in &mut *targets {
            let buffered = target.len().min(self.end - self.start);
            let (copied, rest) = std::mem::take(target).split_at_mut(buffered);
            copied.copy_from_slice(self.take(buffered));
            *target = rest;
        }
        let mut first = 0;
        loop {
            // Skip the buffers that are full.
            first += targets[first..].iter().take_while(|t| t.is_empty()).count();
            if first == targets.len() {
                return Ok(());
            }
            let mut left = self.pace.limit();
            let mut slices: SmallVec<[IoSliceMut<'_>; 16]> = targets[first..]
                .iter_mut()
                .take(MAX_SLICES)
                .map_while(|target| {
                    let len = target.len().min(left);
                    left -= len;
                    (len != 0).then(|| IoSliceMut::new(&mut target[..len]))
                })
                .collect();
            let mut n = self.read_stream(&mut slices).await?;
            drop(slices);
            for target in &mut targets[first..] {
                let len = target.len().min(n);
                *target = &mut std::mem::take(target)[len..];
                n -= len;
            }
        }
    }

    /// Skips a payload.
    pub async fn skip_payload(&mut self, mut len: usize) -> Result<(), BackendError> {
        while len != 0 {
            self.require(1).await?;
            let n = len.min(self.end - self.start);
            self.take(n);
            len -= n;
        }
        Ok(())
    }

    /// Removes bytes from the read-ahead buffer.
    fn take(&mut self, len: usize) -> &[u8] {
        let start = self.start;
        self.start += len;
        assert!(self.start <= self.end);
        &self.buffer.as_bytes()[start..start + len]
    }

    /// Reads until the read-ahead buffer contains `len` bytes.
    async fn require(&mut self, len: usize) -> Result<(), BackendError> {
        if self.end - self.start < len && !self.fill(len).await? {
            return Err(self.closed());
        }
        Ok(())
    }

    /// Like [`Self::require`], but returns `false` if the stream ends before
    /// the first byte.
    async fn fill(&mut self, len: usize) -> Result<bool, BackendError> {
        while self.end - self.start < len {
            if self.start == self.end {
                (self.start, self.end) = (0, 0);
            } else if READ_AHEAD - self.start < len {
                // Fewer than `len` bytes move, so this is cheap.
                self.buffer
                    .as_mut_bytes()
                    .copy_within(self.start..self.end, 0);
                (self.start, self.end) = (0, self.end - self.start);
            }
            let limit = self.pace.limit().min(READ_AHEAD - self.end);
            let target = &mut self.buffer.as_mut_bytes()[self.end..][..limit];
            let target = &mut [IoSliceMut::new(target)];
            let result =
                read_some(&mut self.stream, target, &self.counters, self.connection).await?;
            match result {
                None if self.start == self.end => return Ok(false),
                None => return Err(self.closed()),
                Some((n, blocked)) => {
                    self.end += n;
                    self.pace.transferred(n, blocked).await;
                }
            }
        }
        Ok(true)
    }

    async fn read_stream(&mut self, targets: &mut [IoSliceMut<'_>]) -> Result<usize, BackendError> {
        let (n, blocked) = read_some(&mut self.stream, targets, &self.counters, self.connection)
            .await?
            .ok_or_else(|| self.closed())?;
        self.pace.transferred(n, blocked).await;
        Ok(n)
    }

    fn closed(&self) -> BackendError {
        BackendError::ConnectionClosed(self.connection)
    }
}

/// Reads at least one byte. Returns the number of bytes and whether the task
/// had to wait, or `None` at the end of the stream.
async fn read_some(
    stream: &mut (impl AsyncRead + Unpin),
    targets: &mut [IoSliceMut<'_>],
    counters: &ConnectionCounters,
    connection: u32,
) -> Result<Option<(usize, bool)>, BackendError> {
    let mut blocked = false;
    let n = poll_fn(|cx| {
        let result = Pin::new(&mut *stream).poll_read_vectored(cx, targets);
        blocked |= result.is_pending();
        result
    })
    .await
    .map_err(|error| BackendError::Io { connection, error })?;
    counters.receive_calls.increment();
    Ok((n != 0).then_some((n, blocked)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Script;
    use crate::test_support::content;
    use crate::test_support::header;
    use migration_transport_protocol::extension::Extension;
    use migration_transport_protocol::extension::ExtensionError;
    use migration_transport_protocol::extension::ExtensionType;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use test_with_tracing::test;
    use zerocopy::IntoBytes;

    fn reader(driver: &DefaultDriver, stream: Script) -> FrameReader<Script> {
        let pace = Pace::new(driver, 1024 * 1024).unwrap();
        FrameReader::new(stream, 3, pace, Default::default()).unwrap()
    }

    /// Frames are the same, however the stream is divided into reads.
    #[async_test]
    async fn reads_frames_in_any_division(driver: DefaultDriver) {
        let lens = [0, 1, 4095, 4096, 4097, 70_000, 0, 65_536, 200_000, 3, 63];
        let mut stream = Vec::new();
        for (i, &len) in lens.iter().enumerate() {
            let mut extensions = ExtensionBytes::new();
            for _ in 0..i % 4 {
                extensions
                    .push(Extension {
                        extension_type: ExtensionType(0x7000),
                        data: &[i as u8; 20],
                    })
                    .unwrap();
            }
            let mut header = header(len as u32, i as u64 + 1);
            header.ext_words = extensions.words();
            stream.extend_from_slice(header.as_bytes());
            stream.extend_from_slice(extensions.as_bytes());
            stream.extend_from_slice(&content(len, i));
        }
        for sizes in [
            vec![usize::MAX],
            vec![1000],
            vec![1, 63, 64, 65, 4096, 100_000],
            vec![65_535, 1],
        ] {
            let mut reader = reader(&driver, Script::new(&stream, &sizes));
            for (i, &len) in lens.iter().enumerate() {
                let (header, extensions) = reader.read_head().await.unwrap().unwrap();
                assert_eq!(header.sequence.get(), i as u64 + 1);
                assert_eq!(extensions.words(), header.ext_words);
                assert_eq!(header.payload_len.get(), len as u32);
                if i % 5 == 3 {
                    reader.skip_payload(len).await.unwrap();
                } else {
                    let mut target = vec![0; len];
                    reader.read_payload(&mut target).await.unwrap();
                    assert!(target == content(len, i), "frame {i} with {sizes:?}");
                }
            }
            assert!(reader.read_head().await.unwrap().is_none());
        }
    }

    #[async_test]
    async fn stream_must_not_end_inside_a_frame(driver: DefaultDriver) {
        let mut stream = Vec::new();
        let mut header = header(10_000, 1);
        header.ext_words = 2;
        stream.extend_from_slice(header.as_bytes());
        stream.resize(64 + 16 + 10_000, 0);
        for len in [1, 63, 64, 79, 80, 81, 10_079] {
            let mut reader = reader(&driver, Script::new(&stream[..len], &[7000]));
            let result = async {
                let (header, _) = reader.read_head().await?.expect("stream is not empty");
                let mut target = vec![0; header.payload_len.get() as usize];
                reader.read_payload(&mut target).await
            }
            .await;
            assert!(
                matches!(result, Err(BackendError::ConnectionClosed(3))),
                "{len} bytes: {result:?}"
            );
        }
    }

    #[async_test]
    async fn oversized_extensions_are_rejected(driver: DefaultDriver) {
        let mut header = header(0, 1);
        header.ext_words = 33;
        // The reader does not wait for the extensions.
        let mut reader = reader(&driver, Script::new(header.as_bytes(), &[64]));
        assert!(matches!(
            reader.read_head().await,
            Err(BackendError::Protocol(ProtocolError::Extension(
                ExtensionError::TooLong
            )))
        ));
    }
}
