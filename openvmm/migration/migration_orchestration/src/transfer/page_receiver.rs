// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Receives the guest memory if the VM can run before all of it has arrived.
//!
//! At first, this works like the normal transfer: the passes arrive, and nobody uses the
//! memory. At the start of the blackout, the source can send a list of missing pages.
//! When this list and all other memory have arrived, the restore can start. The missing
//! pages follow. If somebody needs one of them, this node requests it.
//!
//! All of this happens on own threads, which make progress while everybody else waits for
//! a missing page. They must not wait for a unit or a decision, and must not use the
//! guest memory in the normal way.

use super::memory::STEP;
use super::memory::memory_error;
use super::page_waits::EarlyRequests;
use super::page_waits::LongestWait;
use super::page_waits::PageWaits;
use super::received_pages::ReceivedPages;
use crate::gate::Gate;
use crate::protocol::InvalidContent;
use crate::protocol::MAX_REQUEST_RANGES;
use crate::protocol::MEMORY_CHANNEL;
use crate::protocol::MemoryContent;
use crate::protocol::ResidencyMapComplete;
use crate::protocol::URGENT_CHANNEL;
use crate::protocol::decode_memory;
use crate::protocol::encode_request;
use crate::session::PageChannels;
use crate::session::Reporter;
use crate::session::Session;
use crate::session::violation;
use crate::vm::ClosedMemory;
use crate::vm::InstalledPages;
use crate::vm::MissingPages;
use crate::vm::MissingPagesError;
use futures::FutureExt;
use futures::executor::block_on;
use guestmem::GuestMemoryError;
use inspect::Inspect;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_transport::Channel;
use migration_transport::Message;
use migration_transport::ReceivedMessage;
use migration_transport::SendOptions;
use migration_transport::TransportError;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use parking_lot::Mutex;
use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;
use std::time::Instant;

/// The threads that write the memory.
const WRITERS: usize = 4;
/// After this time, the log contains who waits.
const LONG_WAIT: Duration = Duration::from_secs(1);

/// What happened to the memory. The events arrive in their order.
#[derive(Debug)]
pub enum PageEvent {
    /// The memory is complete, except for the pages that are known to be missing.
    MapComplete,
    /// The memory is complete.
    MemoryComplete,
    Failed(ReceiveError),
}

/// Why the memory cannot arrive.
#[derive(Debug)]
pub enum ReceiveError {
    Transport(TransportError),
    /// The other node sent an invalid message.
    Content(&'static str, InvalidContent),
    /// The other node sent something that is not possible now.
    Violation(&'static str, String),
    /// The other node sent missing pages that do not fit to the others.
    Pages(Box<dyn std::error::Error + Send + Sync>),
    Memory(MemoryRange, GuestMemoryError),
    Local(Box<dyn std::error::Error + Send + Sync>),
}

impl From<MissingPagesError> for ReceiveError {
    fn from(error: MissingPagesError) -> Self {
        match error {
            MissingPagesError::Invalid(error) => Self::Pages(error),
            MissingPagesError::Failed(error) => Self::Local(error),
        }
    }
}

impl ReceiveError {
    pub async fn into_error(self, session: &Session) -> MigrationError {
        match self {
            Self::Transport(error) => session.failed_step(STEP, error).await,
            Self::Content(channel, error) => session.invalid_data(channel, &error),
            Self::Violation(channel, error) => violation(session, channel, error),
            Self::Pages(error) => session.invalid_data(MEMORY_CHANNEL, &*error),
            Self::Memory(range, error) => {
                memory_error(session, "the guest memory cannot be written", range, &error)
            }
            Self::Local(error) => session
                .local(
                    MigrationErrorReason::GuestMemoryAccess,
                    "missing guest memory cannot be handled",
                )
                .with(MigrationErrorItem::from_error("guest memory", &*error)),
        }
    }
}

/// The threads that receive the memory. Dropping this ends them.
pub struct PageReceiver {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

struct Shared {
    pages: Arc<dyn MissingPages>,
    /// Two adjacent ranges are one here, because the source can send them together.
    ram: Vec<MemoryRange>,
    reporter: Arc<Reporter>,
    events: mesh::Sender<PageEvent>,
    stop: Gate,
    /// An error was reported.
    reported: AtomicBool,
    /// What arrives cannot be trusted, or used, any more.
    failed: AtomicBool,
    /// The threads that receive pages.
    readers: AtomicUsize,
    /// Everything that has arrived is processed, and nothing follows.
    drained: Arc<Gate>,
    /// The memory is in use, so only missing pages can arrive.
    active: AtomicBool,
    progress: Mutex<Progress>,
    /// The missing pages at the start.
    missing_at_start: AtomicU64,
    /// The missing pages that have arrived.
    installed: AtomicU64,
    /// The pages that somebody waited for.
    requested: AtomicU64,
    waits: PageWaits,
    /// When the memory could be used.
    start: OnceLock<Instant>,
    /// What arrived on each channel since then, also if it was present already.
    background: AtomicU64,
    urgent: AtomicU64,
}

/// What has arrived before the memory is in use. The messages arrive in any order.
#[derive(Default)]
struct Progress {
    received: ResidencyMapComplete,
    /// What the source has sent.
    expected: Option<ResidencyMapComplete>,
    /// This message completes when the memory is in use. The source does not send missing
    /// pages before.
    marker: Option<ReceivedMessage>,
    /// If set, checks that each page arrived, or is known to be missing.
    verify: Option<ReceivedPages>,
}

impl Drop for PageReceiver {
    fn drop(&mut self) {
        self.shared.stop.open();
        for thread in self.threads.drain(..) {
            // The thread has already reported a panic.
            let _ = thread.join();
        }
    }
}

impl PageReceiver {
    /// Starts all threads. If `verify` is set, checks that each page arrives.
    pub fn start(
        memory: ClosedMemory,
        ram: &[MemoryRange],
        verify: bool,
        channel: Channel,
        channels: PageChannels,
        reporter: Arc<Reporter>,
        events: mesh::Sender<PageEvent>,
    ) -> io::Result<Self> {
        let ClosedMemory { pages, requests } = memory;
        let ram = memory_range::flatten_ranges(ram.iter().copied()).collect::<Vec<_>>();
        let progress = Progress {
            verify: verify.then(|| ReceivedPages::new(&ram)),
            ..Default::default()
        };
        let shared = Arc::new(Shared {
            pages,
            ram,
            reporter,
            events,
            stop: Gate::default(),
            reported: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            readers: AtomicUsize::new(2),
            drained: Default::default(),
            active: AtomicBool::new(false),
            progress: Mutex::new(progress),
            missing_at_start: AtomicU64::new(0),
            installed: AtomicU64::new(0),
            requested: AtomicU64::new(0),
            waits: PageWaits::default(),
            start: OnceLock::new(),
            background: AtomicU64::new(0),
            urgent: AtomicU64::new(0),
        });
        let mut receiver = Self {
            shared: shared.clone(),
            threads: Vec::new(),
        };
        let mut writers = Vec::new();
        let (queue, messages) = mpsc::channel();
        let messages = Arc::new(Mutex::new(messages));
        for index in 0..WRITERS {
            let (shared, messages) = (shared.clone(), messages.clone());
            let name = format!("migration-write-{index}");
            let writer = std::thread::Builder::new().name(name);
            writers.push(writer.spawn(move || shared.write_messages(&messages))?);
        }
        receiver.spawn("migration-memory", {
            let shared = shared.clone();
            move || shared.receive_memory(channel, queue, writers)
        })?;
        let PageChannels { request, urgent } = channels;
        receiver.spawn("migration-urgent", {
            let shared = shared.clone();
            move || {
                shared.run(shared.receive_urgent(urgent));
                shared.reader_ends();
            }
        })?;
        receiver.spawn("migration-pages", move || {
            shared.run(shared.send_requests(requests, request));
        })?;
        Ok(receiver)
    }

    fn spawn(&mut self, name: &str, run: impl 'static + FnOnce() + Send) -> io::Result<()> {
        let thread = std::thread::Builder::new().name(name.into()).spawn(run)?;
        self.threads.push(thread);
        Ok(())
    }

    /// Completes when all pages that arrived before the end of the connection are in use, or if
    /// no page is added for the time `limit`.
    pub fn drained(&self, limit: Duration) -> impl 'static + Future<Output = ()> + Send {
        let drained = self.shared.drained.clone();
        let shared = Arc::downgrade(&self.shared);
        async move {
            let installed = || {
                let shared = shared.upgrade();
                shared.map(|shared| shared.installed.load(Ordering::Relaxed))
            };
            let mut last = installed();
            loop {
                let mut context = CancelContext::new().with_timeout(limit);
                if context.until_cancelled(drained.wait()).await.is_ok() {
                    return;
                }
                let now = installed();
                if now == last {
                    return;
                }
                last = now;
            }
        }
    }

    /// The missing pages will never arrive. The result completes when nobody waits for
    /// them any more. After an error, somebody can still wait.
    pub fn give_up(&self) -> mesh::OneshotReceiver<Result<(), MissingPagesError>> {
        let (send, done) = mesh::oneshot();
        let pages = self.shared.pages.clone();
        // This can take long, and must not depend on anything else.
        let thread = std::thread::Builder::new().name("migration-give-up".into());
        let started = thread.spawn(move || send.send(pages.give_up()));
        if let Err(error) = started {
            tracing::error!(
                error = &error as &dyn std::error::Error,
                "no thread for lost guest memory"
            );
            // The end of the receiver reports that this failed.
            let _ = self.shared.pages.give_up();
        }
        done
    }

    /// Returns how many pages were missing when the memory could be used. Some of them can
    /// already have arrived.
    pub fn missing_at_start(&self) -> u64 {
        self.shared.missing_at_start.load(Ordering::Relaxed)
    }

    /// The processors are about to run. The waits before this have extended the blackout.
    pub fn processors_run(&self) {
        let EarlyRequests { pages, ranges } = self.shared.waits.processors_run();
        if pages != 0 {
            let ranges = ranges.iter().map(MemoryRange::to_string);
            tracing::warn!(
                pages,
                ranges = ranges.collect::<Vec<_>>().join(", "),
                "the restore waited for memory that the source did not send early enough"
            );
        }
    }

    /// Returns what is missing now.
    pub fn missing_pages(&self) -> openvmm_defs::migration::MissingPages {
        self.shared.missing_pages()
    }

    /// Returns a function for the progress of the missing pages.
    pub fn missing_pages_query(
        &self,
    ) -> impl 'static + Fn() -> Option<openvmm_defs::migration::MissingPages> + Send {
        let shared = Arc::downgrade(&self.shared);
        move || Some(shared.upgrade()?.missing_pages())
    }
}

impl Inspect for PageReceiver {
    /// Only reads numbers, because this must also answer while units wait for a page.
    fn inspect(&self, req: inspect::Request<'_>) {
        let missing = self.shared.missing_pages();
        req.respond()
            .field("active", self.shared.active.load(Ordering::Relaxed))
            .field(
                "missing_at_start",
                self.shared.missing_at_start.load(Ordering::Relaxed),
            )
            .field("missing", missing.pages)
            .field("requested", missing.requested)
            .field("requested_in_blackout", missing.requested_in_blackout)
            .field("wait_times", self.shared.waits.times());
    }
}

impl Shared {
    fn missing_pages(&self) -> openvmm_defs::migration::MissingPages {
        let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let installed = count(&self.installed);
        openvmm_defs::migration::MissingPages {
            pages: count(&self.missing_at_start).saturating_sub(installed),
            requested: count(&self.requested),
            requested_in_blackout: self.waits.early_pages(),
        }
    }

    fn fail(&self, error: ReceiveError) {
        // If the connection is lost, the messages that arrived before are still valid.
        if !matches!(error, ReceiveError::Transport(_)) {
            self.failed.store(true, Ordering::Relaxed);
        }
        // Everything else is a consequence of the first error.
        if !self.reported.swap(true, Ordering::Relaxed) {
            self.events.send(PageEvent::Failed(error));
        }
    }

    fn reader_ends(&self) {
        if self.readers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drained.open();
        }
    }

    /// Runs the work of a thread until it completes, or until all threads end.
    fn run(&self, work: impl Future<Output = Result<(), ReceiveError>>) {
        let result = block_on(async {
            futures::select_biased! {
                () = pin!(self.stop.wait().fuse()) => Ok(()),
                result = pin!(work.fuse()) => result,
            }
        });
        if let Err(error) = result {
            self.fail(error);
        }
    }

    /// Distributes the messages of the memory channel.
    fn receive_memory(
        &self,
        channel: Channel,
        queue: mpsc::Sender<ReceivedMessage>,
        writers: Vec<JoinHandle<()>>,
    ) {
        // Dropping one direction would reset the channel.
        let (_sender, mut receiver) = channel.split();
        self.run(async {
            let result = loop {
                match receiver.recv().await {
                    // The writers exist until the queue is dropped.
                    Ok(Some(message)) => drop(queue.send(message)),
                    Ok(None) => break Ok(()),
                    Err(error) => break Err(ReceiveError::Transport(error)),
                }
            };
            // This precedes an error, because the last missing pages can have arrived.
            drop(queue);
            for writer in writers {
                let _ = writer.join();
            }
            result?;
            match self.failed.load(Ordering::Relaxed) {
                true => Ok(()),
                false => self.end_of_memory(),
            }
        });
        self.reader_ends();
    }

    fn write_messages(&self, messages: &Mutex<mpsc::Receiver<ReceivedMessage>>) {
        loop {
            let message = messages.lock().recv();
            let Ok(message) = message else {
                return;
            };
            if self.failed.load(Ordering::Relaxed) {
                continue;
            }
            // Dropping a message without an answer resets the channel. The reader must not
            // report this before the reason is known.
            let mut message = Some(message);
            if let Err(error) = self.write(&mut message) {
                self.fail(error);
            }
        }
    }

    /// Handles a message of the memory channel. Leaves the message if this fails.
    fn write(&self, message: &mut Option<ReceivedMessage>) -> Result<(), ReceiveError> {
        let invalid = |error| ReceiveError::Content(MEMORY_CHANNEL, error);
        let unexpected =
            |error: &str| Err(ReceiveError::Violation(MEMORY_CHANNEL, error.to_owned()));
        let data = message.as_ref().map_or(&[][..], ReceivedMessage::data);
        let content = decode_memory(data).map_err(invalid)?;
        // The source knows that the memory is in use before it sends missing pages.
        let active = self.active.load(Ordering::Acquire);
        match content {
            MemoryContent::Pages(parts) if active => {
                self.install(MEMORY_CHANNEL, &parts)?;
            }
            MemoryContent::Pages(parts) => {
                for (range, content) in &parts {
                    self.check_ram(MEMORY_CHANNEL, range)?;
                    let view = self.pages.install_view();
                    view.write_at(range.start(), content)
                        .map_err(|error| ReceiveError::Memory(*range, error))?;
                }
                let mut progress = self.progress.lock();
                for (range, _) in &parts {
                    progress.received.sent_pages += range.page_count_4k();
                    if let Some(verify) = &mut progress.verify {
                        verify.insert(*range);
                    }
                }
                self.check_progress(&mut progress)?;
            }
            _ if active => return unexpected("only missing pages can follow"),
            MemoryContent::Checksums(_) => {
                return unexpected("checksums are not possible with missing pages");
            }
            MemoryContent::MissingPages(block, pages) => {
                self.pages.set_missing(block, &pages)?;
                let mut progress = self.progress.lock();
                progress.received.blocks += 1;
                progress.received.missing_pages += pages.count() as u64;
                if let Some(verify) = &mut progress.verify {
                    for run in pages.runs() {
                        let start = block.range().start_4k_gpn();
                        let pages = start + run.start as u64..start + run.end as u64;
                        verify.insert(MemoryRange::from_4k_gpn_range(pages));
                    }
                }
                self.check_progress(&mut progress)?;
            }
            MemoryContent::MapComplete(expected) => {
                let mut progress = self.progress.lock();
                if progress.expected.replace(expected).is_some() {
                    return unexpected("the list of the missing pages ends twice");
                }
                progress.marker = message.take();
                self.check_progress(&mut progress)?;
            }
        }
        if let Some(message) = message.take() {
            message.ack();
        }
        self.reporter.progress();
        Ok(())
    }

    fn check_ram(&self, channel: &'static str, range: &MemoryRange) -> Result<(), ReceiveError> {
        if self.ram.iter().any(|ram| ram.contains(range)) {
            return Ok(());
        }
        let error = format!("the range {range} is not a part of the guest memory");
        Err(ReceiveError::Violation(channel, error))
    }

    /// Lets the VM use the memory if everything has arrived that must precede this.
    fn check_progress(&self, progress: &mut Progress) -> Result<(), ReceiveError> {
        let Some(expected) = progress.expected else {
            return Ok(());
        };
        let received = progress.received;
        if received == expected {
            return self.activate(progress);
        }
        let too_many = received.sent_pages > expected.sent_pages
            || received.blocks > expected.blocks
            || received.missing_pages > expected.missing_pages
            || received.blocks == expected.blocks
                && received.missing_pages != expected.missing_pages;
        if too_many {
            let error = format!("{received:?} arrived instead of {expected:?}");
            return Err(ReceiveError::Violation(MEMORY_CHANNEL, error));
        }
        Ok(())
    }

    fn activate(&self, progress: &mut Progress) -> Result<(), ReceiveError> {
        if let Some(range) = progress.verify.take().and_then(|verify| verify.missing()) {
            let error = format!("the range {range} is missing");
            return Err(ReceiveError::Violation(MEMORY_CHANNEL, error));
        }
        let missing = progress.received.missing_pages;
        self.missing_at_start.store(missing, Ordering::Relaxed);
        let _ = self.start.set(Instant::now());
        self.pages.activate()?;
        self.active.store(true, Ordering::Release);
        // The lock keeps the order of the events, because it is still held.
        if progress.marker.is_some() {
            self.events.send(PageEvent::MapComplete);
        }
        if missing == 0 {
            self.events.send(PageEvent::MemoryComplete);
        }
        if let Some(marker) = progress.marker.take() {
            marker.ack();
        }
        Ok(())
    }

    /// The source has closed the memory channel, and all of its messages are processed.
    fn end_of_memory(&self) -> Result<(), ReceiveError> {
        if self.active.load(Ordering::Acquire) {
            // The last pages can still arrive on the other channel.
            return Ok(());
        }
        let mut progress = self.progress.lock();
        if progress.expected.is_some() || progress.received.blocks != 0 {
            let error = "the list of the missing pages is not complete".into();
            return Err(ReceiveError::Violation(MEMORY_CHANNEL, error));
        }
        // A normal blackout.
        self.activate(&mut progress)
    }

    fn install(
        &self,
        channel: &'static str,
        parts: &[(MemoryRange, &[u8])],
    ) -> Result<(), ReceiveError> {
        for &(range, content) in parts {
            self.check_ram(channel, &range)?;
            let InstalledPages {
                installed,
                complete,
            } = self.pages.install(range, content)?;
            self.installed.fetch_add(installed, Ordering::Relaxed);
            let arrived = match channel {
                URGENT_CHANNEL => &self.urgent,
                _ => &self.background,
            };
            arrived.fetch_add(range.page_count_4k(), Ordering::Relaxed);
            // Without a request, the lock would only slow down the other threads.
            if self.requested.load(Ordering::Relaxed) != 0 {
                self.waits.arrived(&range, Instant::now());
            }
            if complete {
                self.log_statistics();
                // The first event must precede this.
                let _progress = self.progress.lock();
                self.events.send(PageEvent::MemoryComplete);
            }
        }
        Ok(())
    }

    /// All missing pages have arrived.
    fn log_statistics(&self) {
        let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
        tracing::info!(
            missing = count(&self.missing_at_start),
            duration = ?self.start.get().map(Instant::elapsed),
            background = count(&self.background),
            urgent = count(&self.urgent),
            requested = count(&self.requested),
            requested_in_blackout = self.waits.early_pages(),
            wait_times = ?self.waits.times(),
            "all missing pages have arrived"
        );
    }

    /// Installs the pages that somebody waits for.
    async fn receive_urgent(&self, channel: Channel) -> Result<(), ReceiveError> {
        let (_sender, mut receiver) = channel.split();
        while let Some(message) = receiver.recv().await.map_err(ReceiveError::Transport)? {
            let content = decode_memory(message.data())
                .map_err(|error| ReceiveError::Content(URGENT_CHANNEL, error))?;
            match content {
                MemoryContent::Pages(parts) if self.active.load(Ordering::Acquire) => {
                    self.install(URGENT_CHANNEL, &parts)?;
                }
                _ => {
                    let error = "nobody has requested this".into();
                    return Err(ReceiveError::Violation(URGENT_CHANNEL, error));
                }
            }
            message.ack();
            self.reporter.progress();
        }
        Ok(())
    }

    /// Requests the pages that somebody waits for.
    async fn send_requests(
        &self,
        mut requests: mesh::Receiver<MemoryRange>,
        channel: Channel,
    ) -> Result<(), ReceiveError> {
        let (sender, _receiver) = channel.split();
        let mut last_check = Instant::now();
        loop {
            // Also if there are always new requests.
            if last_check.elapsed() >= LONG_WAIT {
                self.check_waits();
                last_check = Instant::now();
            }
            let mut limit = CancelContext::new().with_timeout(LONG_WAIT);
            let first = match limit.until_cancelled(requests.recv()).await {
                Ok(Ok(first)) => first,
                // No page is missing, or they are lost.
                Ok(Err(_)) => return Ok(()),
                Err(_) => continue,
            };
            // While the last message was sent, others can have started to wait.
            let mut ranges = vec![first];
            while ranges.len() < MAX_REQUEST_RANGES
                && let Ok(range) = requests.try_recv()
            {
                ranges.push(range);
            }
            self.waits.requested(&ranges, Instant::now());
            let pages = ranges.iter().map(MemoryRange::page_count_4k).sum();
            self.requested.fetch_add(pages, Ordering::Relaxed);
            let data = encode_request(&ranges);
            let message = Message::new().copy(&data);
            let sent = sender.send(message, &SendOptions::default()).await;
            let _ticket = sent.map_err(ReceiveError::Transport)?;
        }
    }

    /// Explains why the VM does not make progress.
    fn check_waits(&self) {
        let longest = self.waits.longest(Instant::now());
        if let Some(LongestWait { gpa, time, pages }) = longest.filter(|wait| wait.time > LONG_WAIT)
        {
            tracelimit::warn_ratelimited!(
                gpa = format_args!("{gpa:#x}"),
                ?time,
                pages,
                missing = self.missing_pages().pages,
                "the VM or a device waits for guest memory that has not arrived"
            );
        }
    }
}
