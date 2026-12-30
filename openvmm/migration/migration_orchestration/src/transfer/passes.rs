// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends the memory of the source in passes.
//!
//! Between two passes, the destination writes everything that it has received.
//! Otherwise, an old copy of a page could replace a newer one.

use super::checksums::calculate;
use super::checksums::messages;
use super::checksums::overlaps;
use super::memory::STEP;
use super::memory::memory_error;
use super::page_service::MissingList;
use super::page_service::PageService;
use super::walkers::Pass;
use super::walkers::PassError;
use super::walkers::PassKind;
use super::walkers::PassResult;
use super::walkers::RestorePages;
use super::walkers::Walkers;
use crate::decision::readiness::Assessment;
use crate::decision::readiness::PassReport;
use crate::decision::readiness::Readiness;
use crate::decision::source::SourceEvent;
use crate::gate::Gate;
use crate::protocol::Checksum;
use crate::protocol::GuestMemoryChecksums;
use crate::protocol::IgnoredBytes;
use crate::protocol::MessageType;
use crate::protocol::REQUEST_CHANNEL;
use crate::protocol::ResidencyMapComplete;
use crate::protocol::encode_header;
use crate::session::PageChannels;
use crate::session::Session;
use crate::session::violation;
use crate::test_switches::TestSwitches;
use crate::timeline::Timeline;
use crate::vm::MemoryChanges;
use crate::vm::MemoryTracking;
use crate::vm::PassEstimate;
use crate::vm::TrackingError;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_transport::Channel;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::Message;
use migration_transport::SendOptions;
use migration_transport::SendTicket;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MissingPages;
use openvmm_defs::migration::ReadinessPolicy;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::FinalQuery;
use vmcore::migration::PendingIoAfterStop;

/// How often the source looks whether a pass is useful, as long as the units are not prepared.
const PACE: Duration = Duration::from_millis(100);

/// The memory of the source, and everything that sends it.
///
/// The operations run one after the other. Only [`units_prepared`](Self::units_prepared) can
/// happen at any time. A pass always visits all memory, unless the attempt ends.
pub struct MemorySource<'a> {
    session: &'a Session,
    timeline: &'a Timeline,
    ram: &'a [MemoryRange],
    guest_memory: &'a GuestMemory,
    tracking: Arc<dyn MemoryTracking>,
    max_walkers: usize,
    channel: OnceLock<(ChannelSender, ChannelReceiver)>,
    walkers: Mutex<Option<Arc<Walkers>>>,
    /// Set by the thread that starts the tracking, also if nobody waits for this
    /// any more.
    changes: Arc<Mutex<Option<Arc<dyn MemoryChanges>>>>,
    /// Only if the VM can run on the destination before all memory has arrived.
    page_channels: Mutex<Option<PageChannels>>,
    /// The memory that the destination does not have at the end of the blackout.
    missing: OnceLock<Missing>,
    switches: TestSwitches,
    started: Gate,
    /// The next pass must not wait any more.
    hurry: Gate,
    is_sent: AtomicBool,
    /// The VM can change its memory again.
    vm_returns: AtomicBool,
    state: Mutex<State>,
}

/// The memory that follows when the VM can run on the destination.
struct Missing {
    list: Arc<MissingList>,
    /// The end of the list that the destination has.
    marker: Mutex<Option<SendTicket>>,
    /// Drops its result if it ends without an error.
    service: Mutex<Option<PageService>>,
}

/// The progress while the VM runs.
struct State {
    readiness: Readiness,
    /// What the next pass has to do.
    expected: PassEstimate,
    /// The number of the current pass, or of the last one.
    number: u32,
    /// The pages that all passes have sent. A page counts each time.
    sent_pages: u64,
    phase: Phase,
    /// The latest result.
    last: Option<Assessment>,
    /// When the last pass had ended.
    last_pass: Instant,
}

/// What the walkers do.
enum Phase {
    /// The tracking starts, or the next pass is not useful yet.
    Starting,
    Pass,
    Other,
}

impl<'a> MemorySource<'a> {
    pub fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        ram: &'a [MemoryRange],
        guest_memory: &'a GuestMemory,
        tracking: Arc<dyn MemoryTracking>,
        policy: ReadinessPolicy,
        walkers: u32,
    ) -> Self {
        // Without the capabilities, there is only the final pass.
        let capabilities = tracking
            .capabilities()
            .unwrap_or(DirtyTrackingCapabilities {
                processors: false,
                devices: false,
                parallel_queries: false,
                final_query: FinalQuery::Ranges,
            });
        let size = ram.iter().map(MemoryRange::len).sum();
        Self {
            session,
            timeline,
            ram,
            guest_memory,
            tracking,
            max_walkers: walkers as usize,
            channel: OnceLock::new(),
            walkers: Default::default(),
            changes: Default::default(),
            page_channels: Default::default(),
            missing: OnceLock::new(),
            switches: TestSwitches::from_environment(),
            started: Default::default(),
            hurry: Default::default(),
            is_sent: AtomicBool::new(false),
            vm_returns: AtomicBool::new(false),
            state: Mutex::new(State {
                readiness: Readiness::new(policy, capabilities, walkers, size),
                expected: PassEstimate::default(),
                number: 0,
                sent_pages: 0,
                phase: Phase::Starting,
                last: None,
                last_pass: Instant::now(),
            }),
        }
    }

    /// Sets the channels, as soon as they are open.
    pub fn open(&self, channel: Channel, pages: Option<PageChannels>) {
        let result = self.channel.set(channel.split());
        assert!(result.is_ok(), "the channel opens once");
        *self.page_channels.lock() = pages;
    }

    fn sender(&self) -> &ChannelSender {
        &self.channel.get().expect("the channel is open").0
    }

    fn walkers(&self) -> Arc<Walkers> {
        let walkers = self.walkers.lock();
        walkers.clone().expect("the walkers exist")
    }

    fn changes(&self) -> Arc<dyn MemoryChanges> {
        let changes = self.changes.lock();
        changes.clone().expect("the tracking has started")
    }

    /// Starts to track the changes. If the VM does not run any more when its memory
    /// is sent, the final pass contains everything.
    pub async fn start(&self, vm_runs: bool) -> Result<(), MigrationError> {
        let walkers = Walkers::new(self.max_walkers, self.ram).map_err(|error| {
            self.session
                .local(
                    MigrationErrorReason::Internal,
                    "the threads for the memory cannot be created",
                )
                .with(MigrationErrorItem::from_error("thread", &error))
        })?;
        let walkers = Arc::new(walkers);
        *self.walkers.lock() = Some(walkers.clone());
        let tracking = self.tracking.clone();
        let changes = self.changes.clone();
        let start = walkers.run(move || {
            *changes.lock() = Some(tracking.start(vm_runs)?.into());
            Ok(())
        });
        self.timeline
            .time("start the tracking of the memory", start)
            .await?;
        self.started.open();
        Ok(())
    }

    /// Starts the tracking, and then the first pass.
    pub async fn first_pass(&self) -> Result<SourceEvent, MigrationError> {
        self.start(true).await?;
        self.session
            .event(MigrationEventKind::MemoryTransferStarted);
        // The queries of this pass find these changes, too. Otherwise, the next one
        // would send them again.
        self.state.lock().expected = self.refresh().await?;
        let event = self.pass(false).await?;
        self.session.event(MigrationEventKind::FirstMemoryPassDone);
        Ok(event)
    }

    /// Sends the memory that has changed. Completes when the destination has written
    /// it, and says how much is left.
    pub async fn pass(&self, paced: bool) -> Result<SourceEvent, MigrationError> {
        if paced {
            let wait = self.wait_for_changes();
            self.timeline.time("wait for changes", wait).await?;
        }
        let start = Instant::now();
        let pass = self.new_pass(PassKind::Changes);
        let (number, expected) = {
            let mut state = self.state.lock();
            state.phase = Phase::Pass;
            state.number += 1;
            (state.number, state.expected)
        };
        let sent = async {
            let result = self.run(&pass).await?;
            self.state.lock().phase = Phase::Other;
            self.session.step(STEP, self.sender().flush()).await?;
            Ok(result)
        };
        let name = format!("memory pass {number}");
        let PassResult { pages, query } = self.timeline.time(&name, sent).await?;
        let duration = start.elapsed();
        let start = Instant::now();
        let next = self
            .timeline
            .time("search for changed memory", self.refresh())
            .await?;
        let refresh = start.elapsed();
        let mut state = self.state.lock();
        state.expected = next;
        state.sent_pages += pages;
        let result = state.readiness.pass_done(&PassReport {
            pages,
            duration,
            query,
            expected,
            refresh,
            next,
        });
        state.last = Some(result);
        state.last_pass = Instant::now();
        tracing::info!(
            number,
            sent_mib = pages >> 8,
            ?duration,
            ?refresh,
            rest_mib = result.rest >> 20,
            exact = result.exact,
            transfer_time = ?result.time,
            without_progress = state.readiness.without_progress(),
            limit = result.limit,
            "memory pass done"
        );
        Ok(SourceEvent::PassDone {
            estimate: result.estimate,
            limit: result.limit,
        })
    }

    /// Estimates again how long the rest needs, because the VM has changed its memory since the
    /// last pass.
    pub async fn estimate(&self) -> Result<SourceEvent, MigrationError> {
        let start = Instant::now();
        let next = self
            .timeline
            .time("search for changed memory", self.refresh())
            .await?;
        let refresh = start.elapsed();
        let mut state = self.state.lock();
        let waited = state.last_pass.elapsed();
        let result = state.readiness.assess(&next, refresh, waited);
        state.expected = next;
        state.last = Some(result);
        tracing::info!(
            ?waited,
            rest_mib = result.rest >> 20,
            exact = result.exact,
            transfer_time = ?result.time,
            "the units are prepared after the last memory pass"
        );
        Ok(SourceEvent::Estimated(result.estimate))
    }

    /// Waits until a pass is useful, or until nothing prevents the end of the last one.
    ///
    /// The units are not prepared yet. Until then, passes without a pause would only use the
    /// network and the processors, and there would be none left at the end.
    async fn wait_for_changes(&self) -> Result<(), MigrationError> {
        self.state.lock().phase = Phase::Starting;
        loop {
            let mut limit = CancelContext::new().with_timeout(PACE);
            let hurry = limit.until_cancelled(self.hurry.wait()).await.is_ok();
            let expected = self.refresh().await?;
            let mut state = self.state.lock();
            state.expected = expected;
            if hurry || state.readiness.is_paced_pass_useful(&expected) {
                return Ok(());
            }
        }
    }

    /// All units are prepared, so the next pass can be the last one.
    pub fn units_prepared(&self) {
        self.hurry.open();
    }

    /// Returns why the source did not stop the VM.
    pub fn not_converged(&self) -> MigrationError {
        let state = self.state.lock();
        let last = state.last.expect("a pass has ended");
        let mut error = self.session.local(
            MigrationErrorReason::NotConverged,
            "the VM would have to stop for too long",
        );
        error.items = state.readiness.describe(&last);
        error
    }

    /// Sends everything that nobody has sent yet, after the VM has stopped.
    /// Completes when the destination has written it.
    ///
    /// If `state_saved` is set, checksums of the memory follow after it has completed. Nothing
    /// may change the memory from then on. The checksums do not contain the bytes that it
    /// returns.
    pub async fn final_pass(
        &self,
        pending_io: PendingIoAfterStop,
        state_saved: Option<impl Future<Output = Vec<Range<u64>>>>,
    ) -> Result<(), MigrationError> {
        self.started.wait().await;
        // Whether the VM never ran during the transfer.
        let only_pass = self.state.lock().number == 0;
        if only_pass {
            self.session
                .event(MigrationEventKind::MemoryTransferStarted);
        }
        let start = Instant::now();
        let sent = async {
            let changes = self.changes();
            let begin = move || changes.begin_final(pending_io);
            let prepared = self.walkers().run(begin).await;
            prepared.map_err(|error| self.tracking_failed(error))?;
            let refresh = start.elapsed();
            let result = self.run(&self.new_pass(PassKind::Final)).await?;
            self.session.step(STEP, self.sender().flush()).await?;
            Ok((refresh, result))
        };
        let (refresh, PassResult { pages, query }) =
            self.timeline.time("send the memory", sent).await?;
        tracing::info!(
            sent_mib = pages >> 8,
            duration = ?start.elapsed(),
            // The searches in the blackout: before the pass, and by all threads.
            ?refresh,
            ?query,
            "the memory is complete"
        );
        if only_pass {
            self.session.event(MigrationEventKind::FirstMemoryPassDone);
        }
        if let Some(state_saved) = state_saved {
            let ignored = state_saved.await;
            self.timeline
                .time("send the checksums", self.send_checksums(&ignored))
                .await?;
        }
        self.is_sent.store(true, Ordering::Relaxed);
        self.session.step(STEP, self.sender().finish()).await
    }

    /// Sends the pages that the restore of the VM needs, after the VM has stopped, and a
    /// list of the other ones that changed. These are missing on the destination at first.
    ///
    /// All passes before are complete, so the destination cannot confuse their pages with
    /// the current ones.
    pub async fn send_missing_list(
        &self,
        pending_io: PendingIoAfterStop,
    ) -> Result<SourceEvent, MigrationError> {
        let start = Instant::now();
        let sent = async {
            let changes = self.changes();
            let prepare = move || {
                changes.begin_final(pending_io)?;
                changes.restore_pages()
            };
            let restore = self.walkers().run(prepare).await;
            let mut restore = restore.map_err(|error| self.tracking_failed(error))?;
            if self.switches.no_restore_pages {
                restore.clear();
            }
            let unchanged = match self.switches.all_pages_missing {
                true => self.ram.to_vec(),
                false => Vec::new(),
            };
            let pass = PassKind::Restore(RestorePages::new(restore, unchanged));
            let pass = self.new_pass(pass);
            let result = self.run(&pass).await?;
            let blocks = pass.take_missing_pages();
            let header = ResidencyMapComplete {
                sent_pages: self.state.lock().sent_pages + result.pages,
                blocks: blocks.len() as u32,
                missing_pages: blocks.iter().map(|(_, pages)| pages.count() as u64).sum(),
            };
            let data = encode_header(MessageType::RESIDENCY_MAP_COMPLETE, header);
            let message = Message::new().copy(&data);
            let options = SendOptions::default();
            let marker = self.sender().send(message, &options);
            let marker = self.session.step(STEP, marker).await?;
            Ok((result, blocks, marker))
        };
        let sent = self.timeline.time("send the missing list", sent);
        let (PassResult { pages, query }, blocks, marker) = sent.await?;
        let mut list = MissingList::new(blocks);
        list.repeats = self.switches.repeated_pages;
        let missing = Missing {
            list: Arc::new(list),
            marker: Mutex::new(Some(marker)),
            service: Default::default(),
        };
        tracing::info!(
            restore_pages = pages,
            missing_pages = missing.list.unsent(),
            duration = ?start.elapsed(),
            ?query,
            "the rest of the memory is missing at first"
        );
        assert!(self.missing.set(missing).is_ok(), "only once");
        Ok(SourceEvent::MapSent)
    }

    fn missing(&self) -> &Missing {
        self.missing.get().expect("the list is sent")
    }

    /// Returns the list of the missing pages, if this blackout has one.
    fn missing_list(&self) -> Option<&MissingList> {
        Some(&self.missing.get()?.list)
    }

    /// Returns what nobody has sent yet, if this blackout has missing pages.
    pub fn missing_pages(&self) -> MissingPages {
        let list = self.missing_list();
        list.map_or_else(MissingPages::default, MissingList::progress)
    }

    /// Returns a function for the progress of the missing pages.
    pub fn missing_pages_query(&self) -> impl 'static + Fn() -> Option<MissingPages> + Send {
        let list = Arc::downgrade(&self.missing().list);
        move || Some(list.upgrade()?.progress())
    }

    /// See [`Readiness::set_installation_rate`].
    pub fn set_installation_rate(&self, rate: u64) {
        self.state.lock().readiness.set_installation_rate(rate);
    }

    /// Sends the missing pages in the background. Completes when the destination has
    /// written them. There is no time limit, because the VM can already run there.
    pub async fn send_missing_pages(
        &self,
        ignored: impl Future<Output = Vec<Range<u64>>>,
    ) -> Result<(), MigrationError> {
        let Missing { list, marker, .. } = self.missing();
        let marker = marker.lock().take().expect("only once");
        // The destination could mistake an earlier page for one of the others.
        let sent = async {
            marker.completed().await.map_err(PassError::Transport)?;
            let walkers = self.walkers();
            let reporter = self.session.reporter();
            let sender = self.sender();
            walkers.send_missing_pages(list, sender, reporter).await?;
            sender.finish().await.map_err(PassError::Transport)
        };
        let sent = self.timeline.time("send the missing pages", sent).await;
        if let Err(error) = sent {
            return Err(self.pass_failed(error).await);
        }
        self.check_late_changes(&ignored.await).await;
        Ok(())
    }

    /// Answers the requests of the destination for missing pages, until the attempt ends.
    pub async fn serve_requests(&self) -> Result<(), MigrationError> {
        let Missing { list, service, .. } = self.missing();
        let channels = self.page_channels.lock().take();
        let channels = channels.expect("the nodes have agreed on this");
        let (send, failed) = mesh::oneshot();
        let started = PageService::start(list.clone(), channels, send).map_err(|error| {
            self.session
                .local(
                    MigrationErrorReason::Internal,
                    "the thread for the missing pages cannot be created",
                )
                .with(MigrationErrorItem::from_error("thread", &error))
        })?;
        *service.lock() = Some(started);
        match failed.await {
            Ok(error) => Err(self.pass_failed(error).await),
            // The destination has closed its channel.
            Err(_) => Ok(()),
        }
    }

    /// Whether each missing page was sent.
    pub fn missing_pages_are_sent(&self) -> bool {
        self.missing_list().is_some_and(|list| list.unsent() == 0)
    }

    /// Whether the destination can have received all missing pages. It can be so fast that
    /// [`Self::missing_pages_are_sent`] does not know yet that the last ones were sent.
    pub fn missing_pages_can_be_present(&self) -> bool {
        self.missing_list().is_some_and(MissingList::all_claimed)
    }

    /// Waits until each missing page was sent.
    pub async fn all_missing_pages_sent(&self) {
        self.missing().list.all_sent().await;
    }

    /// Whether the destination can have received everything.
    pub fn is_sent(&self) -> bool {
        self.is_sent.load(Ordering::Relaxed)
    }

    /// The threads continue if the future is dropped. Completes when all threads
    /// have ended, and the tracking is off. The VM can run.
    pub async fn clean_up(&self) {
        self.state.lock().phase = Phase::Other;
        if let Some(missing) = self.missing.get() {
            drop(missing.service.lock().take());
        }
        let walkers = self.walkers.lock().take();
        let changes = self.changes.clone();
        let Some(walkers) = walkers else {
            return;
        };
        let walkers = Arc::into_inner(walkers).expect("no operation is running");
        let ended = async {
            // The start of the tracking and an interrupted pass have ended after this.
            walkers.idle().await;
            let end = move || {
                if let Some(changes) = changes.lock().take() {
                    assert_eq!(Arc::strong_count(&changes), 1, "the drop ends the tracking");
                }
            };
            walkers.run(end).await;
            walkers.end();
        };
        self.timeline
            .time("end the tracking of the memory", ended)
            .await;
    }

    /// The VM can run on this node again, before the end of the tracking.
    pub fn vm_returns(&self) {
        self.vm_returns.store(true, Ordering::Relaxed);
    }

    /// The VM will be removed. This has to wait for [`Self::clean_up`], because the
    /// threads and the tracking keep the partition and its memory alive.
    pub fn vm_ends(&self) {
        self.tracking.vm_ends();
    }

    pub fn inspect(&self, resp: &mut inspect::Response<'_>) {
        let state = self.state.lock();
        let walkers = self.walkers.lock();
        let phase = match state.phase {
            Phase::Starting => "starting",
            Phase::Pass => "sending",
            Phase::Other => "waiting",
        };
        resp.field("pass", state.number)
            .field("phase", phase)
            .field("walkers", walkers.as_ref().map(|walkers| walkers.count()));
        if let Some(last) = &state.last {
            resp.field("rest_bytes", last.rest)
                .field("rest_is_exact", last.exact)
                .field("bytes_per_second", last.throughput.map(|rate| rate as u64))
                .display_debug("transfer_time", &last.time);
        }
        if let Some(list) = self.missing_list() {
            resp.field("unsent_missing_pages", list.unsent())
                .field("requested_pages", list.requested());
        }
    }

    fn new_pass(&self, kind: PassKind) -> Arc<Pass> {
        self.walkers().pass(
            self.changes(),
            self.sender().clone(),
            self.session.reporter().clone(),
            self.session.timeouts().step,
            kind,
        )
    }

    async fn run(&self, pass: &Arc<Pass>) -> Result<PassResult, MigrationError> {
        match self.walkers().run_pass(pass).await {
            Ok(result) => Ok(result),
            Err(error) => Err(self.pass_failed(error).await),
        }
    }

    async fn pass_failed(&self, error: PassError) -> MigrationError {
        match error {
            PassError::Tracking(error) => self.tracking_failed(error),
            PassError::Transport(error) => self.session.failed_step(STEP, error).await,
            PassError::Timeout => self.session.step_timed_out(STEP),
            PassError::InvalidRequest(error) => self.session.invalid_data(REQUEST_CHANNEL, &error),
            PassError::NeverMissing(range) => {
                let error = format!("the range {range} is not in the list of missing pages");
                violation(self.session, REQUEST_CHANNEL, error)
            }
        }
    }

    async fn refresh(&self) -> Result<PassEstimate, MigrationError> {
        let changes = self.changes();
        let result = self.walkers().run(move || changes.refresh()).await;
        result.map_err(|error| self.tracking_failed(error))
    }

    fn tracking_failed(&self, error: TrackingError) -> MigrationError {
        self.session
            .local(
                MigrationErrorReason::Internal,
                "the changes of the guest memory are not known",
            )
            .with(MigrationErrorItem::from_error("tracking", error.as_ref()))
    }

    /// Reports changes of the memory after the final pass, which the destination does
    /// not have. This finds only a part of them.
    ///
    /// The changes of the `ignored` bytes do not matter. The tracking only knows pages, so
    /// another change in the same page is not found.
    pub async fn check_late_changes(&self, ignored: &[Range<u64>]) {
        let changes = self.changes();
        let mut late = self.walkers().run(move || changes.late_changes()).await;
        late.retain(|range| {
            let mut pages = range.start_4k_gpn()..range.end_4k_gpn();
            pages.any(|page| {
                overlaps(ignored, MemoryRange::from_4k_gpn_range(page..page + 1)).is_empty()
            })
        });
        if !late.is_empty() && !self.vm_returns.load(Ordering::Relaxed) {
            tracing::error!(
                ranges = ?late,
                "this process changed guest memory after the VM had stopped"
            );
        }
    }

    async fn send_checksums(&self, ignored: &[Range<u64>]) -> Result<(), MigrationError> {
        for ranges in messages(self.ram, ignored) {
            let mut checksums = Vec::new();
            for (range, ignored) in ranges {
                let checksum = calculate(self.guest_memory, range, &ignored).await;
                let ignored = ignored.iter().map(|bytes| IgnoredBytes {
                    start: (bytes.start - range.start()) as u32,
                    len: (bytes.end - bytes.start) as u32,
                });
                checksums.push(Checksum {
                    range: range.into(),
                    ignored: ignored.collect(),
                    checksum: checksum.map_err(|error| {
                        let message = "the guest memory cannot be read";
                        memory_error(self.session, message, range, &error)
                    })?,
                });
            }
            let header = GuestMemoryChecksums { checksums };
            let header = encode_header(MessageType::GUEST_MEMORY_CHECKSUMS, header);
            let message = Message::new().copy(&header);
            let options = SendOptions::default();
            let send = self.sender().send(message, &options);
            let _ticket = self.session.step(STEP, send).await?;
            self.session.progress();
        }
        Ok(())
    }
}
