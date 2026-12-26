// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The threads that find and send the changed memory.
//!
//! A query of the changes blocks, so each walker is a thread. The same threads do
//! all passes, also the final one. So the blackout does not have to create them,
//! and the passes before it measure what they can do.
//!
//! Each walker takes the next chunk of the memory, until none is left. It queries a
//! block directly before it sends the pages. A page that it does not send, for any
//! reason, counts as changed again.

use super::page_service::MissingList;
use crate::protocol::GuestMemoryPages;
use crate::protocol::InvalidContent;
use crate::protocol::MessageType;
use crate::protocol::encode_header;
use crate::protocol::encode_map_block;
use crate::session::Reporter;
use crate::vm::CollectedPages;
use crate::vm::MemoryChanges;
use crate::vm::TrackingError;
use futures::executor::block_on;
use futures::future::join_all;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use memory_range::MemoryRange;
use memory_range::overlapping_ranges;
use memory_range::subtract_ranges;
use mesh::CancelContext;
use migration_transport::ChannelSender;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::SendOptions;
use migration_transport::SendTicket;
use migration_transport::TransportError;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

/// The chunks for each walker, so that all of them end at about the same time.
const CHUNKS_PER_WALKER: usize = 16;
/// The largest number of blocks in a chunk.
const MAX_CHUNK: usize = 4;

/// The threads of an attempt.
pub struct Walkers {
    threads: Vec<Walker>,
    chunks: Arc<[Box<[Block]>]>,
}

struct Walker {
    jobs: mpsc::Sender<Job>,
    thread: JoinHandle<()>,
}

type Job = Box<dyn FnOnce() + Send>;

/// The walkers that send missing pages while the VM runs on the destination.
const MISSING_PAGES_WALKERS: usize = 4;
/// The largest number of missing pages in a message, and the number of messages in
/// transfer. All walkers together have at most 4 MiB in transfer, so that a page that the
/// VM waits for does not wait behind more.
const MISSING_PAGES_GROUP: usize = 128;
const MISSING_PAGES_MESSAGES: usize = 2;

/// Which changed pages a pass sends.
pub enum PassKind {
    /// The changes of the running VM.
    Changes,
    /// All others. The VM has stopped.
    Final,
    /// Of the pages in `Final`, only the ones that the restore needs. The others are
    /// missing at first.
    Restore(RestorePages),
}

/// The result of a pass that leaves pages for later.
pub struct RestorePages {
    /// The memory that the restore of the VM accesses, in ascending order.
    ranges: Vec<MemoryRange>,
    /// The memory that is missing although it has not changed, for tests.
    unchanged: Vec<MemoryRange>,
    missing: Mutex<Vec<(Block, PageBitmap)>>,
}

impl RestorePages {
    pub fn new(ranges: Vec<MemoryRange>, unchanged: Vec<MemoryRange>) -> Self {
        Self {
            ranges,
            unchanged,
            missing: Default::default(),
        }
    }
}

/// What all walkers of a pass share.
pub struct Pass {
    pub changes: Arc<dyn MemoryChanges>,
    pub sender: ChannelSender,
    pub reporter: Arc<Reporter>,
    /// How long the other node can block a message.
    pub timeout: Duration,
    pub kind: PassKind,
    chunks: Arc<[Box<[Block]>]>,
    /// The next chunk that nobody has taken.
    next: AtomicUsize,
    stopped: AtomicBool,
}

/// What the walkers of a pass did.
#[derive(Debug, Copy, Clone, Default)]
pub struct PassResult {
    /// The pages that were sent.
    pub pages: u64,
    /// The time that all walkers together needed for the queries.
    pub query: Duration,
    /// The pass ended early, so a part of the memory was not visited.
    pub interrupted: bool,
}

/// Why a pass failed.
#[derive(Debug)]
pub enum PassError {
    Tracking(TrackingError),
    Transport(TransportError),
    Timeout,
    /// The other node sent an invalid request.
    InvalidRequest(InvalidContent),
    /// The other node requested memory that it already has.
    NeverMissing(MemoryRange),
}

impl Walkers {
    /// Creates `count` threads, but not more than there is work for.
    pub fn new(count: usize, ram: &[MemoryRange]) -> io::Result<Self> {
        let mut blocks = ram
            .iter()
            .copied()
            .flat_map(Block::covering)
            .collect::<Vec<_>>();
        // Two ranges can be in the same block, which only one walker may process.
        blocks.dedup();
        let count = count.min(blocks.len()).max(1);
        let chunk = (blocks.len() / (CHUNKS_PER_WALKER * count)).clamp(1, MAX_CHUNK);
        let threads = (0..count).map(|index| {
            let (jobs, queue) = mpsc::channel::<Job>();
            let thread = std::thread::Builder::new()
                .name(format!("migration-walker-{index}"))
                .spawn(move || queue.into_iter().for_each(|job| job()))?;
            Ok(Walker { jobs, thread })
        });
        Ok(Self {
            threads: threads.collect::<io::Result<_>>()?,
            chunks: blocks.chunks(chunk).map(Into::into).collect(),
        })
    }

    /// Returns the number of threads.
    pub fn count(&self) -> usize {
        self.threads.len()
    }

    /// Runs `work` on a thread, after everything that it does already. If the
    /// future is dropped, the thread continues.
    async fn run_on<T: 'static + Send>(
        &self,
        thread: usize,
        work: impl 'static + FnOnce() -> T + Send,
    ) -> T {
        let (send, result) = mesh::oneshot();
        let job = Box::new(move || send.send(work()));
        self.threads[thread]
            .jobs
            .send(job)
            .expect("the thread exists");
        result.await.expect("the thread did not panic")
    }

    /// Runs `work` on one of the threads.
    pub async fn run<T: 'static + Send>(&self, work: impl 'static + FnOnce() -> T + Send) -> T {
        self.run_on(0, work).await
    }

    /// Waits until all threads have completed their work.
    pub async fn idle(&self) {
        join_all((0..self.count()).map(|index| self.run_on(index, || ()))).await;
    }

    /// Returns a pass over the complete memory.
    pub fn pass(
        &self,
        changes: Arc<dyn MemoryChanges>,
        sender: ChannelSender,
        reporter: Arc<Reporter>,
        timeout: Duration,
        kind: PassKind,
    ) -> Arc<Pass> {
        Arc::new(Pass {
            changes,
            sender,
            reporter,
            timeout,
            kind,
            chunks: self.chunks.clone(),
            next: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
        })
    }

    /// Runs a pass with all threads. All of them are idle when this returns.
    ///
    /// If the future is dropped, they end the pass soon. The next pass waits for
    /// this.
    pub async fn run_pass(&self, pass: &Arc<Pass>) -> Result<PassResult, PassError> {
        struct StopOnDrop<'a>(&'a Pass);
        impl Drop for StopOnDrop<'_> {
            fn drop(&mut self) {
                self.0.stop();
            }
        }
        let _guard = StopOnDrop(pass);
        let threads = (0..self.count()).map(|index| {
            let pass = pass.clone();
            self.run_on(index, move || pass.walk())
        });
        let mut total = PassResult::default();
        for result in join_all(threads).await {
            let PassResult {
                pages,
                query,
                interrupted,
            } = result?;
            total.pages += pages;
            total.query += query;
            total.interrupted |= interrupted;
        }
        Ok(total)
    }

    /// Sends all missing pages that nobody else sends. If the future is dropped, the
    /// threads end this soon.
    ///
    /// There is no time limit, because the VM can already run on the destination.
    pub async fn send_missing_pages(
        &self,
        list: &Arc<MissingList>,
        sender: &ChannelSender,
        reporter: &Arc<Reporter>,
    ) -> Result<(), PassError> {
        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let stopped = StopOnDrop(Default::default());
        while list.unsent() != 0 {
            let threads = (0..self.count().min(MISSING_PAGES_WALKERS)).map(|index| {
                let list = list.clone();
                let sender = sender.clone();
                let reporter = reporter.clone();
                let stopped = stopped.0.clone();
                self.run_on(index, move || {
                    walk_missing_pages(&list, &sender, &reporter, &stopped)
                        // The other walkers do not have to continue after a failure.
                        .inspect_err(|_| stopped.store(true, Ordering::Relaxed))
                })
            });
            for result in join_all(threads).await {
                result?;
            }
        }
        Ok(())
    }

    /// Ends all threads, which must be idle.
    pub fn end(self) {
        for Walker { jobs, thread } in self.threads {
            drop(jobs);
            // The pass has already reported a panic.
            let _ = thread.join();
        }
    }
}

impl Pass {
    /// Ends the pass early. The rest of the pages counts as changed.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    fn walk(&self) -> Result<PassResult, PassError> {
        let mut result = PassResult::default();
        while let Some(chunk) = self.chunks.get(self.next.fetch_add(1, Ordering::Relaxed)) {
            for &block in chunk {
                if self.is_stopped() {
                    result.interrupted = true;
                    return Ok(result);
                }
                // The other walkers do not have to continue after a failure.
                self.send_block(block, &mut result)
                    .inspect_err(|_| self.stop())?;
            }
        }
        Ok(result)
    }

    fn send_block(&self, block: Block, result: &mut PassResult) -> Result<(), PassError> {
        let start = Instant::now();
        let collected = match self.kind {
            PassKind::Changes => self.changes.collect(block),
            PassKind::Final | PassKind::Restore(_) => self.changes.collect_final(block),
        };
        result.query += start.elapsed();
        let mut collected = collected.map_err(PassError::Tracking)?;
        if let PassKind::Restore(restore) = &self.kind {
            return self.send_restore_pages(block, &mut *collected, restore, result);
        }
        while let Some(group) = collected.next_group() {
            if self.is_stopped() {
                result.interrupted = true;
                return Ok(());
            }
            self.send(&group)?;
            collected.accepted(&group);
            result.pages += group.iter().map(MemoryRange::page_count_4k).sum::<u64>();
            self.reporter.progress();
        }
        Ok(())
    }

    /// Sends the pages of a block that the restore needs, and the list of the others.
    fn send_restore_pages(
        &self,
        block: Block,
        collected: &mut dyn CollectedPages,
        restore: &RestorePages,
        result: &mut PassResult,
    ) -> Result<(), PassError> {
        let needed = restore.ranges.iter().copied();
        let needed = needed.filter(|range| range.overlaps(&block.range()));
        let needed = needed.collect::<Vec<_>>();
        let mut missing = PageBitmap::default();
        while let Some(group) = collected.next_group() {
            let now = overlapping_ranges(group.iter().copied(), needed.iter().copied());
            let now = now.collect::<Vec<_>>();
            for range in subtract_ranges(group.iter().copied(), needed.iter().copied()) {
                missing.insert(block.pages(range));
            }
            if !now.is_empty() {
                self.send(&now)?;
                result.pages += now.iter().map(MemoryRange::page_count_4k).sum::<u64>();
                self.reporter.progress();
            }
            // Somebody sends the others, too. Otherwise, they would count as changed.
            collected.accepted(&group);
        }
        let unchanged = overlapping_ranges(restore.unchanged.iter().copied(), [block.range()]);
        for range in subtract_ranges(unchanged, needed.iter().copied()) {
            missing.insert(block.pages(range));
        }
        if !missing.is_empty() {
            let message = encode_map_block(block, &missing);
            let options = SendOptions::default();
            let send = self.sender.send(Message::new().copy(&message), &options);
            self.until_timeout(async { send.await.map_err(PassError::Transport) })?;
            self.reporter.progress();
            restore.missing.lock().push((block, missing));
        }
        Ok(())
    }

    /// Returns the pages that a pass has left for later. Only after its end.
    pub fn take_missing_pages(&self) -> Vec<(Block, PageBitmap)> {
        match &self.kind {
            PassKind::Restore(restore) => std::mem::take(&mut *restore.missing.lock()),
            PassKind::Changes | PassKind::Final => Vec::new(),
        }
    }

    /// Completes when the message has its place in the channel.
    fn send(&self, group: &[MemoryRange]) -> Result<(), PassError> {
        self.until_timeout(send_pages(&self.sender, group))
    }

    fn until_timeout(
        &self,
        send: impl Future<Output = Result<SendTicket, PassError>>,
    ) -> Result<(), PassError> {
        let mut limit = CancelContext::new().with_timeout(self.timeout);
        match block_on(limit.until_cancelled(send)) {
            Ok(sent) => sent.map(|_ticket| ()),
            Err(_) => Err(PassError::Timeout),
        }
    }
}

/// Sends pages in one message. Completes when it has its place in the channel. The
/// content is read at some time during this.
pub async fn send_pages(
    sender: &ChannelSender,
    group: &[MemoryRange],
) -> Result<SendTicket, PassError> {
    let header = GuestMemoryPages {
        ranges: group.iter().copied().map(Into::into).collect(),
    };
    let header = encode_header(MessageType::GUEST_MEMORY_PAGES, header);
    let message = Message::new().copy(&header);
    let message = group.iter().fold(message, |message, range| {
        message.guest_range(GuestRange {
            gpa: range.start(),
            len: range.len(),
        })
    });
    let sent = sender.send(message, &SendOptions::default()).await;
    sent.map_err(PassError::Transport)
}

fn walk_missing_pages(
    list: &MissingList,
    sender: &ChannelSender,
    reporter: &Reporter,
    stopped: &AtomicBool,
) -> Result<(), PassError> {
    let mut position = None;
    let mut sent = VecDeque::new();
    while !stopped.load(Ordering::Relaxed)
        && let Some(group) = list.next_group(&mut position, MISSING_PAGES_GROUP)
    {
        while sent.len() >= MISSING_PAGES_MESSAGES {
            let first = sent.pop_front().map(SendTicket::completed);
            let first = first.expect("the queue is not empty");
            block_on(first).map_err(PassError::Transport)?;
        }
        if list.repeats {
            sent.push_back(block_on(send_pages(sender, &group))?);
        }
        sent.push_back(block_on(send_pages(sender, &group))?);
        reporter.progress();
    }
    Ok(())
}
