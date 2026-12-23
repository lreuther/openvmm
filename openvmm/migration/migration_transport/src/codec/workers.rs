// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The threads that compress and decompress blocks.

use super::Scratch;
use crate::wake::WakeList;
use crate::wake::register;
use parking_lot::Condvar;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::task::Waker;

/// Work on one block. It never waits for anything but short locks.
pub(super) type Job = Box<dyn FnOnce(&mut Scratch) + Send>;

/// Which jobs a thread takes first.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) enum Direction {
    /// A connection can wait for the memory of these jobs, so they go first.
    Decompress,
    Compress,
}

/// Runs jobs, on threads or on the caller.
pub(super) struct Workers {
    /// One queue per thread. Empty if the caller runs the jobs.
    queues: Vec<Arc<Queue>>,
    next: AtomicUsize,
    /// The number of threads that run, and who waits for their end.
    running: Arc<Mutex<(usize, Vec<Waker>)>>,
    /// The memory for jobs that run on the caller.
    scratch: Mutex<Vec<Scratch>>,
    stopped: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct Queue {
    state: Mutex<QueueState>,
    changed: Condvar,
}

#[derive(Default)]
struct QueueState {
    decompress: VecDeque<Job>,
    compress: VecDeque<Job>,
    closed: bool,
}

impl Queue {
    /// Waits for a job. Returns `None` when the queue is closed.
    fn next(&self) -> Option<Job> {
        let mut state = self.state.lock();
        loop {
            if state.closed {
                return None;
            }
            let state_ref = &mut *state;
            let job = state_ref.decompress.pop_front();
            if let Some(job) = job.or_else(|| state_ref.compress.pop_front()) {
                return Some(job);
            }
            self.changed.wait(&mut state);
        }
    }
}

impl Workers {
    /// Starts `threads` threads. Without any, the caller runs the jobs.
    pub fn new(threads: usize, processors: &[u32]) -> Self {
        let running = Arc::new(Mutex::new((threads, Vec::new())));
        let queues = (0..threads).map(|i| {
            let queue = Arc::new(Queue::default());
            std::thread::Builder::new()
                // Linux shows only the first 15 characters.
                .name(format!("migration-codec-{i}"))
                .spawn({
                    let (queue, running) = (queue.clone(), running.clone());
                    let processors = processors.to_vec();
                    move || {
                        crate::threads::restrict_current_thread(&processors);
                        // The thread allocates its memory itself, so that it is
                        // close to its processor.
                        let mut scratch = Scratch::default();
                        while let Some(job) = queue.next() {
                            job(&mut scratch);
                        }
                        let mut wakes = WakeList::new();
                        let mut running = running.lock();
                        running.0 -= 1;
                        wakes.extend(running.1.drain(..));
                    }
                })
                .expect("the system can start a thread");
            queue
        });
        Self {
            queues: queues.collect(),
            next: AtomicUsize::new(0),
            running,
            scratch: Mutex::default(),
            stopped: false.into(),
        }
    }

    /// Runs the jobs of a frame. They are distributed evenly to the threads.
    pub fn run(&self, direction: Direction, mut jobs: Vec<Job>) {
        if self.stopped.load(Ordering::Relaxed) {
            return;
        }
        let threads = self.queues.len();
        if threads == 0 {
            // The lock is not held while the jobs run.
            let mut scratch = self.scratch.lock().pop().unwrap_or_default();
            for job in jobs {
                job(&mut scratch);
            }
            self.scratch.lock().push(scratch);
            return;
        }
        let start = self.next.fetch_add(jobs.len(), Ordering::Relaxed);
        for i in 0..threads.min(jobs.len()) {
            // Waking a thread can take longer than the work on a block, so each
            // thread gets all its jobs at once.
            let count = jobs.len().div_ceil(threads - i);
            let part = jobs.split_off(jobs.len() - count);
            let queue = &self.queues[(start + i) % threads];
            let mut state = queue.state.lock();
            if state.closed {
                // The remaining jobs are dropped without the lock.
                drop(state);
                return;
            }
            match direction {
                Direction::Decompress => &mut state.decompress,
                Direction::Compress => &mut state.compress,
            }
            .extend(part);
            queue.changed.notify_one();
        }
    }

    /// Returns the number of jobs that wait.
    pub fn queued(&self) -> usize {
        let queued = self.queues.iter().map(|queue| {
            let state = queue.state.lock();
            state.decompress.len() + state.compress.len()
        });
        queued.sum()
    }

    /// Drops all jobs that have not started, and those that are added later.
    pub fn close(&self) {
        self.stopped.store(true, Ordering::Relaxed);
        for queue in &self.queues {
            let _jobs = {
                let mut state = queue.state.lock();
                state.closed = true;
                (
                    std::mem::take(&mut state.decompress),
                    std::mem::take(&mut state.compress),
                )
            };
            queue.changed.notify_one();
        }
    }

    /// Waits until all threads ended. The queues must be closed.
    pub async fn stopped(&self) {
        poll_fn(|cx| {
            let mut running = self.running.lock();
            if running.0 == 0 {
                return Poll::Ready(());
            }
            register(&mut running.1, cx.waker());
            Poll::Pending
        })
        .await;
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pal_async::async_test;
    use std::sync::mpsc;
    use test_with_tracing::test;

    /// A waiting reader must not wait for the compression of a backlog.
    #[async_test]
    async fn decompression_goes_first() {
        let workers = Workers::new(1, &[]);
        let (done, order) = mpsc::channel();
        let (start, started) = mpsc::channel::<()>();
        // The first job holds the thread until all others are queued.
        workers.run(
            Direction::Compress,
            vec![Box::new(move |_| started.recv().unwrap())],
        );
        for (name, direction) in [
            ("c1", Direction::Compress),
            ("c2", Direction::Compress),
            ("d1", Direction::Decompress),
            ("d2", Direction::Decompress),
        ] {
            let done = done.clone();
            let job = move |_: &mut Scratch| done.send(name).unwrap();
            workers.run(direction, vec![Box::new(job)]);
        }
        drop(done);
        start.send(()).unwrap();
        let order: Vec<_> = order.into_iter().collect();
        assert_eq!(order, ["d1", "d2", "c1", "c2"]);
        workers.close();
        workers.stopped().await;
    }

    /// All jobs of a frame run, and all threads get a part of them.
    #[async_test]
    async fn jobs_are_distributed() {
        for (threads, count) in [(0, 3), (1, 3), (3, 1), (3, 3), (3, 64), (4, 7)] {
            let workers = Workers::new(threads, &[]);
            let (done, results) = mpsc::channel();
            let jobs = (0..count).map(|i| -> Job {
                let done = done.clone();
                Box::new(move |_| done.send((i, std::thread::current().id())).unwrap())
            });
            workers.run(Direction::Compress, jobs.collect());
            drop(done);
            let mut results: Vec<_> = results.into_iter().collect();
            results.sort_by_key(|(i, _)| *i);
            assert!(results.iter().map(|(i, _)| *i).eq(0..count));
            let used: std::collections::HashSet<_> =
                results.iter().map(|(_, thread)| *thread).collect();
            assert_eq!(used.len(), threads.clamp(1, count as usize));
        }
    }

    #[async_test]
    async fn closed_workers_drop_their_jobs() {
        for threads in [0, 2] {
            let workers = Workers::new(threads, &[]);
            let (blocked, release) = (Arc::new(()), Arc::new(Mutex::new(())));
            let guard = release.lock();
            if threads != 0 {
                for _ in 0..10 {
                    let (blocked, release) = (blocked.clone(), release.clone());
                    let job = move |_: &mut Scratch| {
                        let _blocked = blocked;
                        drop(release.lock());
                    };
                    workers.run(Direction::Compress, vec![Box::new(job)]);
                }
            }
            workers.close();
            workers.run(Direction::Compress, vec![Box::new(|_| panic!("job runs"))]);
            drop(guard);
            workers.stopped().await;
            assert_eq!(Arc::strong_count(&blocked), 1);
            assert_eq!(workers.queued(), 0);
        }
    }
}
