// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Writes frames to a byte stream.

use crate::pace::Pace;
use crate::raw_send;
use crate::raw_send::LockedGuestMemory;
use crate::raw_send::SendSlice;
use guestmem::GuestMemory;
use guestmem::ranges::PagedRange;
use migration_transport::GuestRange;
use migration_transport::backend::BackendError;
use migration_transport::backend::ConnectionCounters;
use migration_transport::backend::OutboundFrame;
use migration_transport::backend::Piece;
use migration_transport::buffer::AlignedBuffer;
use pal_async::socket::WriteHalf;
use pal_async::timer::Instant;
use smallvec::SmallVec;
use socket2::Socket;
use std::future::poll_fn;
use std::io;
use std::net::Shutdown;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use zerocopy::IntoBytes;

/// The number of bytes of guest memory that are copied at a time, if they cannot
/// be locked. The copy and the send of this amount stay in the cache.
const COPY_SIZE: usize = 256 * 1024;

/// The maximum number of buffers per system call. All platforms accept more.
const MAX_SLICES: usize = 256;

const PAGE_SIZE: u64 = 4096;

/// A connection to which frames are written.
pub(crate) trait Stream {
    /// Calls `f` when the stream accepts data. If `f` returns `WouldBlock`, it
    /// is called again later.
    fn poll_send_with<R>(
        &mut self,
        cx: &mut Context<'_>,
        f: impl FnMut(&mut Self) -> io::Result<R>,
    ) -> Poll<io::Result<R>>;

    /// Sends as much as the stream accepts now.
    fn send(&mut self, slices: &[SendSlice<'_>]) -> io::Result<usize>;

    /// Tells the peer that no more data follows.
    fn close(&mut self) -> io::Result<()>;
}

impl Stream for WriteHalf<Socket> {
    fn poll_send_with<R>(
        &mut self,
        cx: &mut Context<'_>,
        f: impl FnMut(&mut Self) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.poll_io(cx, f)
    }

    fn send(&mut self, slices: &[SendSlice<'_>]) -> io::Result<usize> {
        raw_send::send(self.get(), slices)
    }

    fn close(&mut self) -> io::Result<()> {
        self.get().shutdown(Shutdown::Write)
    }
}

/// Sends frames over a stream.
///
/// The kernel copies guest memory directly from the pages of the guest. They are
/// only locked during the system call. If that is not possible, the writer
/// copies the content first.
pub(crate) struct FrameWriter<W> {
    stream: W,
    connection: u32,
    source: GuestSource,
    pace: Pace,
    counters: Arc<ConnectionCounters>,
}

/// Prepares guest memory for a system call.
struct GuestSource {
    memory: Option<GuestMemory>,
    /// The page numbers of the current system call.
    gpns: Vec<u64>,
    /// Holds copies of guest memory. Allocated when it is needed.
    copy: Option<AlignedBuffer>,
}

/// A contiguous part of a frame.
#[derive(Copy, Clone)]
enum Segment<'a> {
    Bytes(&'a [u8]),
    Guest(GuestRange),
}

impl Segment<'_> {
    fn len(&self) -> u64 {
        match self {
            Segment::Bytes(bytes) => bytes.len() as u64,
            Segment::Guest(range) => range.len,
        }
    }

    /// Splits after `n` bytes.
    fn split_at(self, n: u64) -> (Self, Self) {
        match self {
            Segment::Bytes(bytes) => {
                let (first, rest) = bytes.split_at(n as usize);
                (Segment::Bytes(first), Segment::Bytes(rest))
            }
            Segment::Guest(GuestRange { gpa, len }) => (
                Segment::Guest(GuestRange { gpa, len: n }),
                Segment::Guest(GuestRange {
                    gpa: gpa + n,
                    len: len - n,
                }),
            ),
        }
    }
}

fn segments(frame: &OutboundFrame) -> impl Iterator<Item = Segment<'_>> + Clone {
    let head = [frame.header.as_bytes(), frame.extensions.as_bytes()].map(Segment::Bytes);
    let payload = frame.pieces.iter().map(move |piece| match piece {
        Piece::Buffer { buffer, range } => Segment::Bytes(&frame.buffers[*buffer][range.clone()]),
        Piece::Guest(range) => Segment::Guest(*range),
        Piece::Status(status) => Segment::Bytes(status),
    });
    head.into_iter()
        .chain(payload)
        .filter(|segment| segment.len() != 0)
}

/// The data that is not sent yet.
struct Cursor<'a, I> {
    next: Option<Segment<'a>>,
    rest: I,
}

impl<'a, I: Iterator<Item = Segment<'a>> + Clone> Cursor<'a, I> {
    fn new(mut segments: I) -> Self {
        Self {
            next: segments.next(),
            rest: segments,
        }
    }

    /// Returns the next segments, with at most `limit` bytes.
    fn batch(&self, limit: u64) -> SmallVec<[Segment<'a>; 16]> {
        let mut left = limit;
        self.next
            .into_iter()
            .chain(self.rest.clone())
            .take(MAX_SLICES)
            .map_while(|segment| {
                let n = segment.len().min(left);
                left -= n;
                (n != 0).then(|| segment.split_at(n).0)
            })
            .collect()
    }

    fn advance(&mut self, mut n: u64) {
        while let Some(segment) = self.next {
            if n < segment.len() {
                self.next = Some(segment.split_at(n).1);
                return;
            }
            n -= segment.len();
            self.next = self.rest.next();
        }
    }
}

/// A part of a system call, after consecutive guest ranges are combined.
enum Part<'a> {
    Bytes(&'a [u8]),
    Pages(PageRun),
}

/// Guest memory that is contiguous except at page boundaries.
struct PageRun {
    /// The offset in the first page.
    offset: usize,
    len: usize,
    /// The indexes of the page numbers.
    gpns: Range<usize>,
}

/// Combines the guest ranges of `segments`, so that each lock covers as many
/// pages as possible. Replaces `gpns` with the numbers of all pages.
fn combine<'a>(segments: &[Segment<'a>], gpns: &mut Vec<u64>) -> SmallVec<[Part<'a>; 16]> {
    gpns.clear();
    let mut parts = SmallVec::new();
    for segment in segments {
        let &GuestRange { gpa, len } = match segment {
            Segment::Bytes(bytes) => {
                parts.push(Part::Bytes(bytes));
                continue;
            }
            Segment::Guest(range) => range,
        };
        let first = gpns.len();
        // Invalid ranges are detected when the pages are locked.
        gpns.extend(gpa / PAGE_SIZE..=gpa.saturating_add(len - 1) / PAGE_SIZE);
        let offset = (gpa % PAGE_SIZE) as usize;
        match parts.last_mut() {
            Some(Part::Pages(run))
                if offset == 0 && (run.offset + run.len).is_multiple_of(PAGE_SIZE as usize) =>
            {
                run.len += len as usize;
                run.gpns.end = gpns.len();
            }
            _ => parts.push(Part::Pages(PageRun {
                offset,
                len: len as usize,
                gpns: first..gpns.len(),
            })),
        }
    }
    parts
}

type Slices<'a> = SmallVec<[SendSlice<'a>; 32]>;

impl GuestSource {
    /// Calls `send` with the content of `segments`.
    ///
    /// The content can end earlier if guest memory has to be copied. Also
    /// returns the number of copied bytes.
    fn with_slices<R>(
        &mut self,
        segments: &[Segment<'_>],
        send: impl FnOnce(&[SendSlice<'_>]) -> R,
    ) -> Result<(R, u64), BackendError> {
        let parts = combine(segments, &mut self.gpns);
        let runs = parts.iter().filter_map(|part| match part {
            Part::Bytes(_) => None,
            Part::Pages(run) => Some(run),
        });
        let locks: Option<SmallVec<[_; 1]>> = runs
            .map(|run| {
                let memory = self.memory.as_ref().filter(|m| m.supports_kernel_lock())?;
                let range = PagedRange::new(run.offset, run.len, &self.gpns[run.gpns.clone()])?;
                LockedGuestMemory::new(memory, range).ok()
            })
            .collect();
        if let Some(locks) = &locks {
            let mut slices = Slices::new();
            let mut locks = locks.iter();
            for part in &parts {
                match part {
                    Part::Bytes(bytes) => slices.push(SendSlice::from_bytes(bytes)),
                    Part::Pages(_) => {
                        let lock = locks.next().expect("all pages are locked");
                        slices.extend_from_slice(lock.slices());
                    }
                }
            }
            return Ok((send(&slices), 0));
        }

        let memory = self
            .memory
            .as_ref()
            .ok_or(BackendError::Unsupported("guest memory"))?;
        let copy = match &mut self.copy {
            Some(copy) => copy,
            copy => copy.insert(AlignedBuffer::new(COPY_SIZE)?),
        };
        let mut free = copy.as_mut_bytes();
        let mut slices = Slices::new();
        for segment in segments {
            match segment {
                Segment::Bytes(bytes) => slices.push(SendSlice::from_bytes(bytes)),
                Segment::Guest(range) => {
                    let n = range.len.min(free.len() as u64);
                    let (now, rest) = std::mem::take(&mut free).split_at_mut(n as usize);
                    free = rest;
                    memory.read_at(range.gpa, now)?;
                    slices.push(SendSlice::from_bytes(now));
                    if n < range.len {
                        break;
                    }
                }
            }
        }
        let copied = (COPY_SIZE - free.len()) as u64;
        Ok((send(&slices), copied))
    }
}

impl<W: Stream> FrameWriter<W> {
    pub fn new(
        stream: W,
        connection: u32,
        guest_memory: Option<GuestMemory>,
        pace: Pace,
        counters: Arc<ConnectionCounters>,
    ) -> Self {
        Self {
            stream,
            connection,
            source: GuestSource {
                memory: guest_memory,
                gpns: Vec::new(),
                copy: None,
            },
            pace,
            counters,
        }
    }

    /// Writes frames completely, with as few system calls as possible.
    pub async fn write(&mut self, frames: &[OutboundFrame]) -> Result<(), BackendError> {
        let mut cursor = Cursor::new(frames.iter().flat_map(segments));
        loop {
            let batch = cursor.batch(self.pace.limit() as u64);
            if batch.is_empty() {
                break;
            }
            let (n, blocked) = self.write_some(&batch).await?;
            cursor.advance(n as u64);
            self.pace.transferred(n, blocked).await;
        }
        self.counters.frames_sent.add(frames.len() as u64);
        Ok(())
    }

    /// Writes at least one byte. Returns the number of bytes and whether the
    /// task had to wait.
    async fn write_some(
        &mut self,
        segments: &[Segment<'_>],
    ) -> Result<(usize, bool), BackendError> {
        let Self {
            stream,
            connection,
            source,
            counters,
            ..
        } = self;
        let mut blocked_since = None;
        let result = poll_fn(|cx| {
            let result = stream.poll_send_with(cx, |stream| {
                match source.with_slices(segments, |slices| stream.send(slices)) {
                    Ok((Ok(n), copied)) => {
                        counters.guest_bytes_copied.add(copied.min(n as u64));
                        Ok(Ok(n))
                    }
                    Ok((Err(error), _)) => Err(error),
                    Err(error) => Ok(Err(error)),
                }
            });
            if result.is_pending() && blocked_since.is_none() {
                blocked_since = Some(Instant::now());
                counters.is_blocked.store(true, Ordering::Relaxed);
            }
            result
        })
        .await;
        if let Some(start) = blocked_since {
            let blocked = Instant::now().saturating_sub(start);
            counters.write_blocked_ns.add(blocked.as_nanos() as u64);
            counters.is_blocked.store(false, Ordering::Relaxed);
        }
        let connection = *connection;
        let n = result.map_err(|error| BackendError::Io { connection, error })??;
        if n == 0 {
            return Err(BackendError::ConnectionClosed(connection));
        }
        counters.send_calls.increment();
        counters.bytes_sent.add(n as u64);
        Ok((n, blocked_since.is_some()))
    }

    /// Tells the peer that no more frames follow.
    pub fn close(&mut self) -> Result<(), BackendError> {
        self.stream.close().map_err(|error| BackendError::Io {
            connection: self.connection,
            error,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw_send::test_memory;
    use crate::test_support::Script;
    use crate::test_support::content;
    use crate::test_support::header;
    use futures::FutureExt;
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
            backend_data: 0,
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
            Some(guest_memory.clone()),
            Pace::new(driver, chunk).unwrap(),
            Default::default(),
        )
    }

    /// The stream contains the frames, however many bytes each call accepts.
    #[async_test]
    async fn partial_writes_continue_at_the_right_byte(driver: DefaultDriver) {
        const GUEST_SIZE: usize = 1024 * 1024;
        let guest = content(GUEST_SIZE, 1);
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
        let aligned = [
            (100, 4096 - 100),
            (3 * 4096, 2 * 4096),
            (9 * 4096, 4096),
            (4096, 10),
            (4106, 4086),
            (2 * 4096, 5000),
            (8 * 4096, 1),
        ]
        .map(|(gpa, len)| guest_piece(gpa, len))
        .to_vec();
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
            // Ranges that can and cannot be combined.
            frame(&buffer, aligned),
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
            for lockable in [true, false] {
                let (guest_memory, _) = test_memory::allocate(GUEST_SIZE, lockable);
                guest_memory.write_at(0, &guest).unwrap();
                let stream = Script::new(&[], &sizes);
                let mut writer = writer(&driver, stream, &guest_memory, chunk);
                writer.write(&frames).await.unwrap();
                let stats = writer.counters.stats();
                assert_eq!(stats.bytes_sent, expected.len() as u64);
                assert_eq!(stats.frames_sent, frames.len() as u64);
                assert_eq!(stats.send_calls, writer.stream.calls);
                assert_eq!(stats.guest_bytes_copied == 0, lockable);
                assert!(writer.stream.largest_call <= chunk as usize);
                assert!(writer.stream.data == expected, "{chunk} {sizes:?}");
            }
        }
    }

    /// Pages are locked only during the system call, because a connection can
    /// be blocked for a long time.
    #[async_test]
    async fn a_blocked_connection_locks_no_pages(driver: DefaultDriver) {
        let (guest_memory, locked) = test_memory::allocate(0x10000, true);
        let range = GuestRange {
            gpa: 0,
            len: 0x10000,
        };
        let stream = Script::new(&[], &[0x1000]);
        let mut writer = writer(&driver, stream, &guest_memory, 1024 * 1024);
        let frames = [frame(&[], vec![Piece::Guest(range)])];
        writer.stream.locked = Some(locked.clone());
        writer.write(&frames).await.unwrap();
        // The header is in the first call.
        assert_eq!(writer.stream.lock_history.first(), Some(&16));
        assert_eq!(writer.stream.lock_history.last(), Some(&1));
        writer.stream.blocked = true;
        assert!(writer.write(&frames).now_or_never().is_none());
        assert_eq!(locked.load(Ordering::Relaxed), 0);
    }

    #[async_test]
    async fn blocked_connection_is_reported(driver: DefaultDriver) {
        let guest_memory = GuestMemory::empty();
        let mut stream = Script::new(&[], &[usize::MAX]);
        stream.blocked = true;
        let mut writer = writer(&driver, stream, &guest_memory, 1024 * 1024);
        let counters = writer.counters.clone();
        let frames = [frame(&[1], vec![])];
        assert!(!counters.stats().is_blocked);
        let mut write = Box::pin(writer.write(&frames));
        assert!((&mut write).now_or_never().is_none());
        assert!(counters.stats().is_blocked);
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
