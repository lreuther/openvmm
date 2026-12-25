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

use crate::protocol::GuestMemoryPages;
use crate::protocol::MessageType;
use crate::protocol::encode_header;
use crate::session::Reporter;
use crate::vm::MemoryChanges;
use crate::vm::TrackingError;
use futures::executor::block_on;
use futures::future::join_all;
use guestmem::page_bitmap::Block;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_transport::ChannelSender;
use migration_transport::GuestRange;
use migration_transport::Message;
use migration_transport::SendOptions;
use migration_transport::TransportError;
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

/// What all walkers of a pass share.
pub struct Pass {
    pub changes: Arc<dyn MemoryChanges>,
    pub sender: ChannelSender,
    pub reporter: Arc<Reporter>,
    /// How long the other node can block a message.
    pub timeout: Duration,
    /// The VM has stopped.
    pub is_final: bool,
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
        is_final: bool,
    ) -> Arc<Pass> {
        Arc::new(Pass {
            changes,
            sender,
            reporter,
            timeout,
            is_final,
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
        let collected = match self.is_final {
            false => self.changes.collect(block),
            true => self.changes.collect_final(block),
        };
        result.query += start.elapsed();
        let mut collected = collected.map_err(PassError::Tracking)?;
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

    /// Completes when the message has its place in the channel. The content is read
    /// at some time during this.
    fn send(&self, group: &[MemoryRange]) -> Result<(), PassError> {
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
        let options = SendOptions::default();
        let send = self.sender.send(message, &options);
        let sent = block_on(
            CancelContext::new()
                .with_timeout(self.timeout)
                .until_cancelled(send),
        );
        match sent {
            Ok(Ok(_ticket)) => Ok(()),
            Ok(Err(error)) => Err(PassError::Transport(error)),
            Err(_) => Err(PassError::Timeout),
        }
    }
}
