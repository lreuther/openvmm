// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Limits how long a connection occupies its thread.

use pal_async::driver::Driver;
use pal_async::wait::PolledWait;
use pal_event::Event;
use std::io;

/// Transfers below this size cost more in system calls than they save in
/// latency.
const MIN_TRANSFER: usize = 64 * 1024;

/// Lets other work of the thread run after a number of bytes.
///
/// The executor looks for I/O events and expired timers only when no task is
/// ready. A task that only reschedules itself would therefore starve the
/// sockets of the thread. Waiting for an event of the operating system lets the
/// executor look for all events first.
pub(crate) struct Pace {
    event: PolledWait<Event>,
    chunk: usize,
    used: usize,
}

impl Pace {
    /// `chunk` is the maximum number of bytes between two waits.
    pub fn new(driver: &(impl ?Sized + Driver), chunk: u32) -> io::Result<Self> {
        Ok(Self {
            event: PolledWait::new(driver, Event::new())?,
            chunk: chunk.max(1) as usize,
            used: 0,
        })
    }

    /// Returns the maximum size of the next transfer.
    pub fn limit(&self) -> usize {
        self.chunk - self.used
    }

    /// Counts a transfer and waits if other work is due.
    ///
    /// `blocked` tells that the transfer waited for the socket. Then the other
    /// work had its turn already.
    pub async fn transferred(&mut self, bytes: usize, blocked: bool) {
        if blocked {
            self.used = 0;
        }
        self.used += bytes;
        if self.used + MIN_TRANSFER > self.chunk {
            self.used = 0;
            self.event.get().signal();
            self.event
                .wait()
                .await
                .expect("waiting for an event cannot fail");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::AsyncReadExt;
    use futures::FutureExt;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::socket::PolledSocket;
    use pal_async::task::Spawn;
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use test_with_tracing::test;
    use unix_socket::UnixStream;

    /// A task that transfers without end does not keep other sockets of its
    /// thread from making progress.
    #[async_test]
    async fn other_sockets_make_progress(driver: DefaultDriver) {
        let done = Arc::new(AtomicBool::new(false));
        let mut pace = Pace::new(&driver, 1024 * 1024).unwrap();
        let busy = driver.spawn("busy", {
            let done = done.clone();
            async move {
                while !done.load(Ordering::Relaxed) {
                    pace.transferred(pace.limit(), false).await;
                }
            }
        });

        let (mut a, b) = UnixStream::pair().unwrap();
        let mut b = PolledSocket::new(&driver, b).unwrap();
        let mut buf = [0];
        let mut read = b.read(&mut buf);
        assert!((&mut read).now_or_never().is_none());
        a.write_all(&[7]).unwrap();
        assert_eq!(read.await.unwrap(), 1);
        done.store(true, Ordering::Relaxed);
        busy.await;
    }

    #[async_test]
    async fn waits_after_the_chunk(driver: DefaultDriver) {
        let mut pace = Pace::new(&driver, 1024 * 1024).unwrap();
        assert_eq!(pace.limit(), 1024 * 1024);
        assert!(pace.transferred(900_000, false).now_or_never().is_some());
        assert_eq!(pace.limit(), 1024 * 1024 - 900_000);
        // A transfer that waited for the socket starts a new chunk.
        assert!(pace.transferred(900_000, true).now_or_never().is_some());
        assert!(pace.transferred(100_000, false).now_or_never().is_none());
    }

    #[async_test]
    async fn small_chunks_wait_after_each_transfer(driver: DefaultDriver) {
        let mut pace = Pace::new(&driver, 1000).unwrap();
        assert_eq!(pace.limit(), 1000);
        assert!(pace.transferred(1, false).now_or_never().is_none());
        assert_eq!(pace.limit(), 1000);
    }
}
