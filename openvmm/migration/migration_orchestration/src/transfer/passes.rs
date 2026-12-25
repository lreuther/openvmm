// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sends the memory of the source in passes.
//!
//! Between two passes, the destination writes everything that it has received.
//! Otherwise, an old copy of a page could replace a newer one.

use super::checksums::checksum;
use super::memory::STEP;
use super::memory::chunks;
use super::memory::memory_error;
use super::walkers::Pass;
use super::walkers::PassError;
use super::walkers::PassResult;
use super::walkers::Walkers;
use crate::decision::readiness::Assessment;
use crate::decision::readiness::PassReport;
use crate::decision::readiness::Readiness;
use crate::decision::source::SourceEvent;
use crate::gate::Gate;
use crate::protocol::Checksum;
use crate::protocol::GuestMemoryChecksums;
use crate::protocol::MAX_CHECKSUMS;
use crate::protocol::MessageType;
use crate::protocol::encode_header;
use crate::session::Session;
use crate::timeline::Timeline;
use crate::vm::MemoryChanges;
use crate::vm::MemoryTracking;
use crate::vm::PassEstimate;
use crate::vm::TrackingError;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use migration_transport::Channel;
use migration_transport::ChannelReceiver;
use migration_transport::ChannelSender;
use migration_transport::Message;
use migration_transport::SendOptions;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::ReadinessPolicy;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Instant;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::FinalQuery;

/// The memory of the source, and everything that sends it.
///
/// The operations run one after the other. Only [`end_pass`](Self::end_pass) can
/// happen at any time.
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
    started: Gate,
    is_sent: AtomicBool,
    /// The VM can change its memory again.
    vm_returns: AtomicBool,
    state: Mutex<State>,
}

/// The progress while the VM runs.
struct State {
    readiness: Readiness,
    /// What the next pass has to do.
    expected: PassEstimate,
    /// The number of the current pass, or of the last one.
    number: u32,
    phase: Phase,
    /// The result of the last pass.
    last: Option<Assessment>,
}

/// What the walkers do.
enum Phase {
    /// The first pass includes the start of the tracking, and can end before it
    /// sends anything.
    Starting {
        ends: bool,
    },
    Pass(Arc<Pass>),
    /// Nothing that could end early.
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
            started: Default::default(),
            is_sent: AtomicBool::new(false),
            vm_returns: AtomicBool::new(false),
            state: Mutex::new(State {
                readiness: Readiness::new(policy, capabilities, walkers, size),
                expected: PassEstimate::default(),
                number: 0,
                phase: Phase::Starting { ends: false },
                last: None,
            }),
        }
    }

    /// Sets the channel, as soon as it is open.
    pub fn open(&self, channel: Channel) {
        let result = self.channel.set(channel.split());
        assert!(result.is_ok(), "the channel opens once");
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
        // PHASE 3: a paced pass waits until there are enough changes.
        let start = Instant::now();
        let pass = self.new_pass(false);
        let (number, expected) = {
            let mut state = self.state.lock();
            if let Phase::Starting { ends: true } = state.phase {
                pass.stop();
            }
            state.phase = Phase::Pass(pass.clone());
            state.number += 1;
            (state.number, state.expected)
        };
        let sent = async {
            let result = self.run(&pass).await?;
            // The rest is short, and the next pass is not affected.
            self.state.lock().phase = Phase::Other;
            self.session.step(STEP, self.sender().flush()).await?;
            Ok(result)
        };
        let name = format!("memory pass {number}");
        let PassResult {
            pages,
            query,
            interrupted,
        } = self.timeline.time(&name, sent).await?;
        let duration = start.elapsed();
        let start = Instant::now();
        let next = self
            .timeline
            .time("search for changed memory", self.refresh())
            .await?;
        let refresh = start.elapsed();
        let mut state = self.state.lock();
        state.expected = next;
        let result = state.readiness.pass_done(&PassReport {
            pages,
            duration,
            query,
            expected,
            refresh,
            next,
            paced,
            interrupted,
        });
        state.last = Some(result);
        tracing::info!(
            number,
            sent_mib = pages >> 8,
            ?duration,
            ?refresh,
            rest_mib = result.rest >> 20,
            exact = result.exact,
            transfer_time = ?result.time,
            limit = result.limit,
            "memory pass done"
        );
        Ok(SourceEvent::PassDone {
            estimate: result.estimate,
            limit: result.limit,
        })
    }

    /// Ends the running pass. The pages that are not sent belong to the next one.
    pub fn end_pass(&self) {
        let mut state = self.state.lock();
        state.readiness.time_expired();
        match &mut state.phase {
            Phase::Starting { ends } => *ends = true,
            Phase::Pass(pass) => pass.stop(),
            Phase::Other => {}
        }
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
    /// If `state_saved` is set, checksums of the memory follow after it has
    /// opened. Nothing may change the memory from then on.
    pub async fn final_pass(&self, state_saved: Option<&Gate>) -> Result<(), MigrationError> {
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
            let prepared = self.walkers().run(move || changes.begin_final()).await;
            prepared.map_err(|error| self.tracking_failed(error))?;
            let refresh = start.elapsed();
            let result = self.run(&self.new_pass(true)).await?;
            self.session.step(STEP, self.sender().flush()).await?;
            Ok((refresh, result))
        };
        let (refresh, PassResult { pages, query, .. }) =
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
            state_saved.wait().await;
            self.timeline
                .time("send the checksums", self.send_checksums())
                .await?;
        }
        self.is_sent.store(true, Ordering::Relaxed);
        self.session.step(STEP, self.sender().finish()).await
    }

    /// Whether the destination can have received everything.
    pub fn is_sent(&self) -> bool {
        self.is_sent.load(Ordering::Relaxed)
    }

    /// The threads continue if the future is dropped. Completes when all threads
    /// have ended, and the tracking is off. The VM can run.
    pub async fn clean_up(&self) {
        self.state.lock().phase = Phase::Other;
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
            Phase::Starting { .. } => "starting",
            Phase::Pass(_) => "sending",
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
    }

    fn new_pass(&self, is_final: bool) -> Arc<Pass> {
        self.walkers().pass(
            self.changes(),
            self.sender().clone(),
            self.session.reporter().clone(),
            self.session.timeouts().step,
            is_final,
        )
    }

    async fn run(&self, pass: &Arc<Pass>) -> Result<PassResult, MigrationError> {
        match self.walkers().run_pass(pass).await {
            Ok(result) => Ok(result),
            Err(PassError::Tracking(error)) => Err(self.tracking_failed(error)),
            Err(PassError::Transport(error)) => Err(self.session.failed_step(STEP, error).await),
            Err(PassError::Timeout) => Err(self.session.step_timed_out(STEP)),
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
    pub async fn check_late_changes(&self) {
        let changes = self.changes();
        let late = self.walkers().run(move || changes.late_changes()).await;
        if !late.is_empty() && !self.vm_returns.load(Ordering::Relaxed) {
            tracing::error!(
                ranges = ?late,
                "this process changed guest memory after the VM had stopped"
            );
        }
    }

    async fn send_checksums(&self) -> Result<(), MigrationError> {
        let ranges = self.ram.iter().copied().flat_map(chunks);
        let ranges = ranges.collect::<Vec<_>>();
        for ranges in ranges.chunks(MAX_CHECKSUMS) {
            let mut checksums = Vec::new();
            for &range in ranges {
                let checksum = checksum(self.guest_memory, range).await;
                checksums.push(Checksum {
                    range: range.into(),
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
