// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Writes frames to a byte stream.

use crate::pace::Pace;
use futures::AsyncWrite;
use futures::AsyncWriteExt;
use guestmem::GuestMemory;
use migration_transport::GuestRange;
use migration_transport::backend::BackendError;
use migration_transport::backend::ConnectionCounters;
use migration_transport::backend::OutboundFrame;
use migration_transport::backend::Piece;
use migration_transport::buffer::AlignedBuffer;
use pal_async::driver::Driver;
use pal_async::timer::Instant;
use pal_async::timer::PolledTimer;
use smallvec::SmallVec;
use std::future::poll_fn;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use zerocopy::IntoBytes;

/// The number of bytes of guest memory that are copied at a time. The copy and
/// the send of this amount stay in the cache.
const COPY_SIZE: usize = 256 * 1024;

/// The maximum number of buffers per system call. All platforms accept more.
const MAX_SLICES: usize = 256;

/// Sends frames over a stream.
pub(crate) struct FrameWriter<W> {
    stream: W,
    connection: u32,
    guest_memory: Option<GuestMemory>,
    /// Holds copies of guest memory. Allocated when it is needed.
    copy: Option<AlignedBuffer>,
    pace: Pace,
    timer: PolledTimer,
    progress_timeout: Duration,
    counters: Arc<ConnectionCounters>,
}

/// A contiguous part of a frame.
enum Segment<'a> {
    Bytes(&'a [u8]),
    Guest(GuestRange),
}

fn segments(frame: &OutboundFrame) -> impl Iterator<Item = Segment<'_>> {
    let head = [frame.header.as_bytes(), frame.extensions.as_bytes()].map(Segment::Bytes);
    let payload = frame.pieces.iter().map(|piece| match piece {
        Piece::Buffer { buffer, range } => Segment::Bytes(&frame.buffers[*buffer][range.clone()]),
        Piece::Guest(range) => Segment::Guest(*range),
        Piece::Status(status) => Segment::Bytes(status),
    });
    head.into_iter()
        .chain(payload)
        .filter(|segment| match segment {
            Segment::Bytes(bytes) => !bytes.is_empty(),
            Segment::Guest(range) => range.len != 0,
        })
}

impl<W: AsyncWrite + Unpin> FrameWriter<W> {
    pub fn new(
        stream: W,
        connection: u32,
        driver: &(impl ?Sized + Driver),
        guest_memory: Option<GuestMemory>,
        pace: Pace,
        progress_timeout: Duration,
        counters: Arc<ConnectionCounters>,
    ) -> Self {
        Self {
            stream,
            connection,
            guest_memory,
            copy: None,
            pace,
            timer: PolledTimer::new(driver),
            progress_timeout,
            counters,
        }
    }

    /// Writes frames completely, with as few system calls as possible.
    pub async fn write(&mut self, frames: &[OutboundFrame]) -> Result<(), BackendError> {
        let mut segments = frames.iter().flat_map(segments);
        let mut next = segments.next();
        while next.is_some() {
            // Collect the parts of one system call.
            let limit = self.pace.limit();
            let mut slices = SmallVec::<[IoSlice<'_>; 16]>::new();
            let mut len = 0;
            let mut copy: &mut [u8] = &mut [];
            if frames.iter().any(has_guest_memory) {
                if self.copy.is_none() {
                    self.copy = Some(AlignedBuffer::new(COPY_SIZE)?);
                }
                copy = self
                    .copy
                    .as_mut()
                    .expect("buffer is allocated")
                    .as_mut_bytes();
            }
            while len < limit && slices.len() < MAX_SLICES {
                let (slice, rest) = match next.take() {
                    None => break,
                    Some(Segment::Bytes(bytes)) => {
                        let (now, rest) = bytes.split_at(bytes.len().min(limit - len));
                        (now, (!rest.is_empty()).then_some(Segment::Bytes(rest)))
                    }
                    Some(Segment::Guest(range)) => {
                        let n = range.len.min(copy.len().min(limit - len) as u64);
                        if n == 0 {
                            next = Some(Segment::Guest(range));
                            break;
                        }
                        let (now, free) = std::mem::take(&mut copy).split_at_mut(n as usize);
                        copy = free;
                        self.guest_memory
                            .as_ref()
                            .ok_or(BackendError::Unsupported("guest memory"))?
                            .read_at(range.gpa, now)?;
                        let rest = GuestRange {
                            gpa: range.gpa + n,
                            len: range.len - n,
                        };
                        (&*now, (rest.len != 0).then_some(Segment::Guest(rest)))
                    }
                };
                len += slice.len();
                slices.push(IoSlice::new(slice));
                next = rest.or_else(|| segments.next());
            }

            let mut remaining = &mut slices[..];
            while !remaining.is_empty() {
                let (n, blocked) = write_some(
                    &mut self.stream,
                    remaining,
                    &mut self.timer,
                    self.progress_timeout,
                    &self.counters,
                    self.connection,
                )
                .await?;
                IoSlice::advance_slices(&mut remaining, n);
                self.pace.transferred(n, blocked).await;
            }
        }
        self.counters.frames_sent.add(frames.len() as u64);
        Ok(())
    }

    /// Tells the peer that no more frames follow.
    pub async fn close(&mut self) -> Result<(), BackendError> {
        self.stream.close().await.map_err(|error| BackendError::Io {
            connection: self.connection,
            error,
        })
    }
}

fn has_guest_memory(frame: &OutboundFrame) -> bool {
    frame
        .pieces
        .iter()
        .any(|piece| matches!(piece, Piece::Guest(_)))
}

/// Writes at least one byte. Returns the number of bytes and whether the task
/// had to wait.
async fn write_some(
    stream: &mut (impl AsyncWrite + Unpin),
    slices: &[IoSlice<'_>],
    timer: &mut PolledTimer,
    timeout: Duration,
    counters: &ConnectionCounters,
    connection: u32,
) -> Result<(usize, bool), BackendError> {
    let mut blocked_since = None;
    let result = poll_fn(|cx| {
        if let Poll::Ready(result) = Pin::new(&mut *stream).poll_write_vectored(cx, slices) {
            return Poll::Ready(result.map_err(|error| BackendError::Io { connection, error }));
        }
        let start = *blocked_since.get_or_insert_with(Instant::now);
        timer.poll_until(cx, start + timeout).map(|_| {
            Err(BackendError::ProgressTimeout {
                connection,
                timeout,
            })
        })
    })
    .await;
    if let Some(start) = blocked_since {
        let blocked = Instant::now().saturating_sub(start);
        counters.write_blocked_ns.add(blocked.as_nanos() as u64);
    }
    let n = result?;
    if n == 0 {
        return Err(BackendError::ConnectionClosed(connection));
    }
    counters.send_calls.increment();
    counters.bytes_sent.add(n as u64);
    Ok((n, blocked_since.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Script;
    use crate::test_support::content;
    use crate::test_support::header;
    use migration_transport::backend::CompletionToken;
    use migration_transport::backend::FrameClass;
    use migration_transport::buffer::BufferClass;
    use migration_transport::buffer::BufferPool;
    use migration_transport::buffer::BufferUsage;
    use migration_transport::buffer::HeapMemory;
    use migration_transport_protocol::extension::ExtensionBytes;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use test_with_tracing::test;

    fn frame(buffer: &[u8], pieces: Vec<Piece>) -> OutboundFrame {
        let len = pieces.iter().map(|piece| match piece {
            Piece::Buffer { range, .. } => range.len(),
            Piece::Guest(range) => range.len as usize,
            Piece::Status(status) => status.len(),
        });
        let class = BufferClass {
            buffer_size: buffer.len() as u32,
            count: 1,
            usage: BufferUsage::Send,
        };
        let pool = BufferPool::allocate(&HeapMemory, class).unwrap();
        let mut pool_buffer = pool.try_acquire().unwrap();
        pool_buffer.copy_from_slice(buffer);
        OutboundFrame {
            header: header(len.sum::<usize>() as u32, 1),
            extensions: ExtensionBytes::new(),
            buffers: [pool_buffer].into_iter().collect(),
            pieces: pieces.into_iter().collect(),
            class: FrameClass::Bulk,
            placement: false,
            permit: None,
            reservation: None,
            token: CompletionToken::Control,
        }
    }

    fn writer(
        driver: &DefaultDriver,
        stream: Script,
        guest_memory: &GuestMemory,
        chunk: u32,
    ) -> FrameWriter<Script> {
        FrameWriter::new(
            stream,
            2,
            driver,
            Some(guest_memory.clone()),
            Pace::new(driver, chunk).unwrap(),
            Duration::from_millis(50),
            Default::default(),
        )
    }

    /// The stream contains the frames, however many bytes each call accepts.
    #[async_test]
    async fn partial_writes_continue_at_the_right_byte(driver: DefaultDriver) {
        const GUEST_SIZE: usize = 1024 * 1024;
        let guest_memory = GuestMemory::allocate(GUEST_SIZE);
        let guest = content(GUEST_SIZE, 1);
        guest_memory.write_at(0, &guest).unwrap();
        let buffer = content(100_000, 2);

        let guest_piece = |gpa: usize, len: usize| {
            Piece::Guest(GuestRange {
                gpa: gpa as u64,
                len: len as u64,
            })
        };
        let buffer_piece = |range| Piece::Buffer { buffer: 0, range };
        // More guest ranges than fit into a system call or the copy buffer.
        let pages: Vec<_> = (0..200).map(|i| guest_piece(i * 5000 + 1, 4096)).collect();
        let frames = [
            frame(&buffer, vec![]),
            frame(
                &buffer,
                vec![
                    buffer_piece(10..99_000),
                    guest_piece(4000, 700_000),
                    buffer_piece(5..5),
                    Piece::Status([1, 2, 3, 4]),
                    buffer_piece(0..1),
                ],
            ),
            frame(&buffer, pages),
        ];
        let mut expected = Vec::new();
        for frame in &frames {
            expected.extend_from_slice(frame.header.as_bytes());
            for piece in &frame.pieces {
                match piece {
                    Piece::Buffer { range, .. } => {
                        expected.extend_from_slice(&buffer[range.clone()]);
                    }
                    Piece::Guest(range) => expected
                        .extend_from_slice(&guest[range.gpa as usize..][..range.len as usize]),
                    Piece::Status(status) => expected.extend_from_slice(status),
                }
            }
        }

        for (chunk, sizes) in [
            (1024 * 1024, vec![usize::MAX]),
            (1024 * 1024, vec![1, 63, 65, 4096, 70_000]),
            (100_000, vec![usize::MAX]),
            (100_000, vec![99_999, 1, 30_000]),
        ] {
            let stream = Script::new(&[], &sizes);
            let mut writer = writer(&driver, stream, &guest_memory, chunk);
            writer.write(&frames).await.unwrap();
            let stats = writer.counters.stats();
            assert_eq!(stats.bytes_sent, expected.len() as u64);
            assert_eq!(stats.frames_sent, frames.len() as u64);
            assert_eq!(stats.send_calls, writer.stream.calls);
            assert!(writer.stream.largest_call <= chunk as usize);
            assert!(writer.stream.data == expected, "{chunk} {sizes:?}");
        }
    }

    #[async_test]
    async fn blocked_connection_fails_after_the_timeout(driver: DefaultDriver) {
        let guest_memory = GuestMemory::empty();
        let mut stream = Script::new(&[], &[usize::MAX]);
        stream.blocked = true;
        let mut writer = writer(&driver, stream, &guest_memory, 1024 * 1024);
        let result = writer.write(&[frame(&[1], vec![])]).await;
        assert!(matches!(
            result,
            Err(BackendError::ProgressTimeout { connection: 2, .. })
        ));
        assert!(writer.counters.stats().write_blocked >= Duration::from_millis(50));
    }

    #[async_test]
    async fn invalid_guest_memory_is_an_error(driver: DefaultDriver) {
        let guest_memory = GuestMemory::allocate(4096);
        let range = GuestRange { gpa: 4000, len: 97 };
        let mut writer = writer(
            &driver,
            Script::new(&[], &[usize::MAX]),
            &guest_memory,
            1024 * 1024,
        );
        assert!(matches!(
            writer.write(&[frame(&[], vec![Piece::Guest(range)])]).await,
            Err(BackendError::GuestMemory(_))
        ));
    }
}
