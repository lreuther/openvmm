// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the operations of the source.

use super::FirstError;
use super::Limits;
use super::Operations;
use super::UnitTasks;
use super::link::Inbox;
use super::link::link;
use crate::clock::CLOCK_REQUESTS;
use crate::clock::HostTime;
use crate::decision::Outcome;
use crate::decision::Participants;
use crate::decision::source::FromDestination;
use crate::decision::source::Preparation;
use crate::decision::source::Source;
use crate::decision::source::SourceAction;
use crate::decision::source::SourceEvent;
use crate::decision::source::SourceWait;
use crate::decision::source::ToDestination;
use crate::protocol::CONTROL_CHANNEL;
use crate::protocol::ClockReply;
use crate::protocol::ClockRequest;
use crate::protocol::ControlMessage;
use crate::protocol::DestinationBlackoutEnded;
use crate::protocol::EXTERNAL_RESOURCES;
use crate::protocol::MessageSet;
use crate::protocol::OwnershipTransferReady;
use crate::protocol::POST_COPY;
use crate::protocol::PROTOCOL;
use crate::protocol::ReplyError;
use crate::protocol::ResourceDescription;
use crate::protocol::Selection;
use crate::protocol::VmDescription;
use crate::session::CHANNELS_STEP;
use crate::session::COMPARISON_STEP;
use crate::session::ControlChannels;
use crate::session::DataChannels;
use crate::session::NEGOTIATION_STEP;
use crate::session::Session;
use crate::session::Timeouts;
use crate::session::cancelled;
use crate::session::data_channels;
use crate::session::different_vms;
use crate::session::missing_message_types;
use crate::session::not_waiting;
use crate::session::pages_lost;
use crate::session::violation;
use crate::timeline::Timeline;
use crate::transfer::passes::MemorySource;
use crate::transfer::units::Report;
use crate::transfer::units::Return;
use crate::transfer::units::SourceTasks;
use crate::vm::Owner;
use crate::vm::OwnerEvent;
use crate::vm::OwnerRequest;
use crate::vm::Vm;
use futures::FutureExt;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use mesh::rpc::RpcSend;
use migration_transport::Channel;
use migration_transport::Role;
use migration_transport_defs::BackendHandle;
use openvmm_defs::migration::BlackoutTime;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::NotReadyAction;
use openvmm_defs::migration::ReturnResult;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use parking_lot::Mutex;
use std::time::Duration;
use vmcore::migration::PendingIoAfterStop;

/// Runs the source until the attempt has ended.
///
/// This happens when the VM continues on this node, or when it ends. After the
/// ownership transfer, only the client decides about this.
pub async fn run_source(params: StartMigrationParams, vm: Vm, owner: Owner) {
    let StartMigrationParams {
        request,
        mut cancel,
        reports,
        userfaultfd: _,
    } = params;
    let mut policy = request.readiness;
    let post_copy = policy.not_ready_action == NotReadyAction::PostCopy;
    if post_copy && !vm.running {
        // The memory of this VM does not change, so nothing would have to be missing.
        policy.not_ready_action = NotReadyAction::StartBlackout;
    }
    let features = [
        (post_copy, POST_COPY),
        (!vm.resources.is_empty(), EXTERNAL_RESOURCES),
    ];
    let features = features.into_iter().filter(|(used, _)| *used);
    let features = features.map(|(_, feature)| feature).collect();
    let description = VmDescription::new(&vm, request.settings.clone(), features);
    let Vm {
        ram,
        guest_memory,
        units,
        resources,
        running,
        memory_tracking,
        ..
    } = vm;
    let Owner {
        requests: owner,
        events: mut owner_events,
    } = owner;
    let source = SourceIo {
        session: Session::new(
            Role::Source,
            Timeouts::new(&request),
            request.control_connection,
            request.compression,
            reports,
        ),
        owner,
        timeline: Timeline::default(),
        description,
        resources: Default::default(),
        ram,
        guest_memory: guest_memory.clone(),
        running,
        stopped: Default::default(),
        blackout_warning: policy.blackout_warning,
        peer_blackout: Default::default(),
        installation_rate: Default::default(),
        message_types: Default::default(),
        units: Default::default(),
        error: Default::default(),
        return_error: Default::default(),
    };
    let memory = MemorySource::new(
        &source.session,
        &source.timeline,
        &source.ram,
        &source.guest_memory,
        memory_tracking,
        policy,
        request.memory_walkers,
    );
    let (reports, mut unit_reports) = mesh::channel();
    let session = &source.session;
    let timeline = &source.timeline;
    let tasks = SourceTasks::new(session, timeline, reports, &units, resources, running);
    let participants = Participants {
        units: units.len(),
        resources: tasks.resources(),
    };
    let preparation = match tasks.needs_preparation() {
        true => Preparation::Necessary,
        false => Preparation::Done,
    };
    let mut core = Source::new(participants, policy.max_passes != 0, preparation);
    let repeats = PendingIoAfterStop::RepeatedAfterRestore;
    let pending_io = match units.iter().any(|unit| unit.contract.pending_io == repeats) {
        true => repeats,
        false => PendingIoAfterStop::None,
    };
    let mut unit_tasks = UnitTasks::new();
    for (index, unit) in units.into_iter().enumerate() {
        unit_tasks.start(tasks.run(index, unit, {
            let source = &source;
            move || source.unit_channel(index)
        }));
    }
    for index in 0..participants.resources {
        unit_tasks.start(tasks.run_resource(index));
    }
    let mut limits = Limits::new(&source.session);
    let mut operations = Operations::new();
    operations.start(async {
        // This can block, for example on a network file system.
        let resources = tasks.describe_resources().await?;
        *source.resources.lock() = resources;
        source
            .connect(request.migration_id, request.backend, guest_memory)
            .await
    });
    let mut outbox = None;
    let mut transferred = false;
    // The destination asks for the clock after the selection.
    let mut clock_replies = 0;
    let mut peer_blackout_ended = false;
    let mut handed_over = false;
    let mut vm_is_gone = false;
    // Completes only once.
    let mut cancelled_or_never = Box::pin(cancel.cancelled().fuse());
    loop {
        let completed = futures::select_biased! {
            // A message of the destination can be an answer to what the tasks did.
            report = unit_reports.recv().fuse() => match report.expect("the tasks exist") {
                Report::Step(step) => Completed::Event(SourceEvent::Unit(step)),
                Report::TransferFailed(error)
                | Report::UnitFailed(error) => source.failed(error),
                Report::ResourcesReopened => Completed::Event(SourceEvent::ResourcesReopened),
                Report::ReopenFailed(error) => {
                    tracing::error!(
                        error = &error as &dyn std::error::Error,
                        "the VM cannot continue on the source"
                    );
                    *source.return_error.lock() = Some(error);
                    Completed::Event(SourceEvent::ReopenFailed)
                }
                Report::ReturnFailed(error) => {
                    tracing::error!(
                        error = &error as &dyn std::error::Error,
                        "the VM is lost on the source"
                    );
                    *source.return_error.lock() = Some(error);
                    Completed::Event(SourceEvent::ReturnFailed)
                }
            },
            result = operations.next().fuse() => match result {
                Ok(completed) => completed,
                Err(error) => source.failed(error),
            },
            event = async {
                match vm_is_gone {
                    true => std::future::pending().await,
                    false => owner_events.recv().await,
                }
            }.fuse() => match event {
                Ok(OwnerEvent::Halted(error)) => {
                    source.error.record(error);
                    Completed::Event(SourceEvent::Halted)
                }
                Ok(OwnerEvent::Inspect(deferred)) => {
                    deferred.respond(|resp| {
                        resp.display_debug("state", &core)
                            .field("timeline", &source.timeline)
                            .field("transport", source.session.transport())
                            .child("memory", |req| memory.inspect(&mut req.respond()));
                        tasks.inspect(resp);
                    });
                    continue;
                }
                Ok(OwnerEvent::Resume(rpc)) => {
                    if !core.accepts_resume() {
                        rpc.complete(Err(match core.ran_on_destination() {
                            true => {
                                let message = "the VM ran on the destination";
                                let reason = MigrationErrorReason::ActionNotAccepted;
                                source.session.local(reason, message)
                            }
                            false => not_waiting(Role::Source),
                        }));
                        continue;
                    }
                    rpc.complete(Ok(()));
                    Completed::Event(SourceEvent::Resume)
                }
                Ok(OwnerEvent::PrepareTeardown(rpc)) if core.is_needed() => {
                    let message = "the VM on the destination needs the memory of this node";
                    let item = MigrationErrorItem::new(
                        "TeardownVM",
                        "possible when the transfer has ended. Quit removes both VMs",
                    );
                    let reason = MigrationErrorReason::ActionNotAccepted;
                    rpc.complete(Err(source.session.local(reason, message).with(item)));
                    continue;
                }
                event @ (Ok(OwnerEvent::PrepareTeardown(_)) | Err(_)) => {
                    // From now on, this node cannot give up the VM. The owner relies on it.
                    if let Ok(OwnerEvent::PrepareTeardown(rpc)) = event {
                        rpc.complete(Ok(()));
                    }
                    // The VM ends while an attempt is active only if a client
                    // wants this.
                    vm_is_gone = true;
                    memory.vm_ends();
                    source.error.record(cancelled(Role::Source));
                    Completed::Event(SourceEvent::VmGone)
                }
            },
            _ = cancelled_or_never => {
                if !core.is_needed() {
                    source.error.record(cancelled(Role::Source));
                }
                Completed::Event(SourceEvent::Cancelled)
            }
            error = limits.expired(&source.session).fuse() => source.failed(error),
            never = unit_tasks.run().fuse() => match never {},
        };
        let event = match completed {
            Completed::Nothing => continue,
            Completed::Connected(channels) => {
                let (inbox, sender, sending) = link(channels);
                sender.send(ControlMessage::Offer(PROTOCOL.offer()));
                outbox = Some(sender);
                operations.start(source.receive(inbox));
                operations.start(async {
                    sending.run(&source.session).await?;
                    Ok(Completed::Nothing)
                });
                limits.wait_for(core.waits_for().map(step_name));
                continue;
            }
            Completed::Transferred => {
                transferred = true;
                // The destination needs this time to restore the units.
                limits.wait_for(core.waits_for().map(step_name));
                continue;
            }
            Completed::Message(ControlMessage::ClockRequest(ClockRequest { number }), inbox)
                if clock_replies != 0 =>
            {
                clock_replies -= 1;
                let time = HostTime::now();
                let reply = ControlMessage::ClockReply(ClockReply { number, time });
                outbox
                    .as_ref()
                    .expect("the nodes are connected")
                    .send(reply);
                operations.start(source.receive(inbox));
                continue;
            }
            Completed::Message(message @ ControlMessage::AllPagesPresent, inbox)
                if !memory.missing_pages_are_sent() && memory.missing_pages_can_be_present() =>
            {
                // The answer can overtake the thread that has sent the last page.
                operations.start(async {
                    memory.all_missing_pages_sent().await;
                    Ok(Completed::Message(message, inbox))
                });
                continue;
            }
            Completed::Message(message, inbox) => match source.interpret(message) {
                Ok((message, error)) => {
                    let possible = match message {
                        // The destination cannot have the complete memory yet.
                        FromDestination::RestoreComplete => core.is_post_copy() || memory.is_sent(),
                        FromDestination::AllPagesPresent => memory.missing_pages_are_sent(),
                        FromDestination::Comparison { .. } => {
                            memory.set_installation_rate(source.installation_rate());
                            true
                        }
                        // Each of these messages becomes an event, so there is only one.
                        FromDestination::BlackoutEnded => {
                            !std::mem::replace(&mut peer_blackout_ended, true)
                        }
                        _ => true,
                    };
                    if possible && core.expects(message) {
                        if let Some(error) = error {
                            source.error.record(error);
                        }
                        operations.start(source.receive(inbox));
                        SourceEvent::Peer(message)
                    } else {
                        let error = format!("unexpected message: {message:?}");
                        let error = violation(&source.session, CONTROL_CHANNEL, error);
                        source.error.record(error);
                        SourceEvent::Failed
                    }
                }
                Err(error) => {
                    source.error.record(error);
                    SourceEvent::Failed
                }
            },
            Completed::Event(event) => event,
        };
        tracing::debug!(?event, "source");
        for action in core.handle(event) {
            tracing::debug!(?action, "source");
            let session = &source.session;
            match action {
                SourceAction::Send(message) => {
                    let outbox = outbox.as_ref().expect("the nodes are connected");
                    outbox.send(source.message(message, || tasks.fingerprints()));
                }
                // The tasks of the units end their operations first.
                SourceAction::Abort => {
                    operations.clear();
                    tasks.abort();
                    limits.setup_done();
                    session.abort(&source.error.get());
                }
                SourceAction::ReportSetupDone => {
                    limits.setup_done();
                    session.event(MigrationEventKind::SetupDone);
                }
                SourceAction::ReportBlackoutStarted => {
                    session.event(MigrationEventKind::BlackoutStarted)
                }
                SourceAction::ReportOwnershipTransferReady => {
                    source.describe_handover();
                    handed_over = true;
                    session.event(MigrationEventKind::OwnershipTransferReady);
                }
                SourceAction::ReportPeerBlackoutEnded => {
                    let time = *source.peer_blackout.lock();
                    source.check_blackout(time, HostTime::now());
                    session.event(MigrationEventKind::PeerBlackoutEnded { time });
                }
                SourceAction::ReportBlackoutEnded => {
                    let running = source.running;
                    let time = source.blackout(tasks.processors_started());
                    session.event(MigrationEventKind::BlackoutEnded { running, time });
                }
                SourceAction::ReportReturned => {
                    let running = source.running;
                    source.return_ended(ReturnResult::Complete { running });
                }
                SourceAction::ReportCannotReturn => {
                    source.return_ended(ReturnResult::Retryable(source.return_error()));
                }
                SourceAction::ReportUnusable => {
                    source.return_ended(ReturnResult::Unusable(source.return_error()));
                }
                SourceAction::OpenChannels => {
                    clock_replies = CLOCK_REQUESTS;
                    operations.start(source.open_channels(&memory));
                }
                SourceAction::StartTracking { passes: true } => {
                    operations.start(async { Ok(Completed::Event(memory.first_pass().await?)) });
                }
                SourceAction::StartTracking { passes: false } => operations.start(async {
                    memory.start(false).await?;
                    Ok(Completed::Nothing)
                }),
                SourceAction::StartPass { paced } => {
                    let memory = &memory;
                    operations
                        .start(async move { Ok(Completed::Event(memory.pass(paced).await?)) });
                }
                SourceAction::Estimate => {
                    operations.start(async { Ok(Completed::Event(memory.estimate().await?)) });
                }
                SourceAction::Prepare => {
                    tasks.prepare_allowed.open();
                    operations.start(async {
                        tasks.all_prepared().await;
                        memory.units_prepared();
                        Ok(Completed::Event(SourceEvent::Prepared))
                    });
                }
                SourceAction::ReportNotConverged => source.error.record(memory.not_converged()),
                SourceAction::AllowStop => {
                    *source.stopped.lock() = source.running.then(HostTime::now);
                    tasks.stop_allowed.open();
                }
                SourceAction::CheckGuest => operations.start(source.check_guest()),
                SourceAction::SendMemory { post_copy } => {
                    tasks.units_stopped.open();
                    match post_copy {
                        true => operations.start(async {
                            let sent = memory.send_missing_list(pending_io);
                            Ok(Completed::Event(sent.await?))
                        }),
                        false => operations.start(async {
                            let verify = request.verify_memory_checksums;
                            let saved = async {
                                tasks.state_saved.wait().await;
                                tasks.changed_by_pending_io().await
                            };
                            memory
                                .final_pass(pending_io, verify.then_some(saved))
                                .await?;
                            tasks.all_sent().await;
                            // All units have saved their state.
                            let ignored = tasks.changed_by_pending_io().await;
                            memory.check_late_changes(&ignored).await;
                            Ok(Completed::Transferred)
                        }),
                    }
                }
                SourceAction::ReportPostCopyStarted => {
                    let pages = memory.missing_pages().pages;
                    session.post_copy_started(pages, memory.missing_pages_query());
                    operations.start(async {
                        let ignored = tasks.changed_by_pending_io();
                        memory.send_missing_pages(ignored).await?;
                        Ok(Completed::Nothing)
                    });
                    operations.start(async {
                        memory.serve_requests().await?;
                        Ok(Completed::Nothing)
                    });
                }
                SourceAction::AllowRelease => tasks.state_saved.open(),
                SourceAction::Finish(outcome) => {
                    source.finish(outcome, core.is_post_copy() && handed_over);
                }
                SourceAction::ReopenResources => operations.start(async {
                    tasks.reopen_resources().await;
                    Ok(Completed::Nothing)
                }),
                SourceAction::StartUnits => {
                    memory.vm_returns();
                    tasks.end(Return::Original);
                }
                SourceAction::StopUnits => tasks.end(Return::Stopped),
                SourceAction::ReturnUnits => {
                    unit_tasks = UnitTasks::new();
                    source.owner.send(OwnerRequest::UnitsReturned);
                }
                SourceAction::CleanUp => {
                    // After a success, the source can still wait for the last
                    // acknowledgements.
                    operations.clear();
                    operations.start(async {
                        memory.clean_up().await;
                        Ok(Completed::Event(SourceEvent::CleanedUp))
                    });
                }
                SourceAction::End => {
                    drop((operations, unit_tasks));
                    drop((tasks, memory));
                    source
                        .session
                        .attempt_ended(MigrationEventKind::AttemptEnded);
                    source.session.close().await;
                    return;
                }
                SourceAction::EndWorker => {
                    let processors_ran = tasks.processors_ran();
                    drop((operations, unit_tasks));
                    drop((tasks, memory));
                    source
                        .session
                        .attempt_ended(MigrationEventKind::WorkerEnds { processors_ran });
                    let error = source.return_error();
                    source.session.close().await;
                    source.owner.send(OwnerRequest::Unusable(error));
                    return;
                }
            }
        }
        // While the content is on its way, each part of it has its own limit.
        let wait = core.waits_for();
        limits.wait_for(match wait {
            Some(SourceWait::Restore) if !transferred => None,
            wait => wait.map(step_name),
        });
    }
}

/// The name of a step in errors.
fn step_name(wait: SourceWait) -> &'static str {
    match wait {
        SourceWait::Negotiation => NEGOTIATION_STEP,
        SourceWait::Comparison => COMPARISON_STEP,
        SourceWait::Channels => CHANNELS_STEP,
        SourceWait::Restore => "restore of the VM",
    }
}

/// The result of an operation.
enum Completed {
    Nothing,
    Connected(ControlChannels),
    /// The destination has received the memory and the state of all units.
    Transferred,
    Message(ControlMessage, Inbox),
    Event(SourceEvent),
}

struct SourceIo {
    session: Session,
    timeline: Timeline,
    owner: mesh::Sender<OwnerRequest>,
    /// Without the external resources.
    description: VmDescription,
    /// The external resources, before the nodes are connected.
    resources: Mutex<Vec<ResourceDescription>>,
    ram: Vec<MemoryRange>,
    guest_memory: GuestMemory,
    /// Whether the VM ran before the migration.
    running: bool,
    /// The time directly before the first virtual processor stopped.
    stopped: Mutex<Option<HostTime>>,
    blackout_warning: Duration,
    peer_blackout: Mutex<Option<BlackoutTime>>,
    installation_rate: Mutex<u64>,
    /// The message types that both nodes know, after the negotiation.
    message_types: Mutex<Option<MessageSet>>,
    /// The channels, until somebody uses them.
    units: Mutex<Vec<Option<Channel>>>,
    error: FirstError,
    /// Why the VM cannot continue on this node, after the last try.
    return_error: Mutex<Option<MigrationError>>,
}

impl SourceIo {
    fn failed(&self, error: MigrationError) -> Completed {
        let event = match error.reason {
            // Only the destination knows this.
            MigrationErrorReason::PagesLost => SourceEvent::PagesLost,
            _ => SourceEvent::Failed,
        };
        self.error.record(error);
        Completed::Event(event)
    }

    fn return_ended(&self, result: ReturnResult) {
        self.session.event(MigrationEventKind::ReturnEnded(result));
    }

    fn return_error(&self) -> MigrationError {
        let error = self.return_error.lock().clone();
        error.expect("the VM could not return")
    }

    /// See [`Comparison::installation_rate`](crate::protocol::Comparison).
    fn installation_rate(&self) -> u64 {
        *self.installation_rate.lock()
    }

    async fn connect(
        &self,
        id: String,
        backend: BackendHandle,
        guest_memory: GuestMemory,
    ) -> Result<Completed, MigrationError> {
        let channels = self.session.establish(&id, backend, guest_memory).await?;
        Ok(Completed::Connected(channels))
    }

    async fn receive(&self, mut inbox: Inbox) -> Result<Completed, MigrationError> {
        let message = inbox.next(&self.session).await?;
        Ok(Completed::Message(message, inbox))
    }

    /// Checks the content of a message. Also returns the error that it means for
    /// the attempt.
    fn interpret(
        &self,
        message: ControlMessage,
    ) -> Result<(FromDestination, Option<MigrationError>), MigrationError> {
        let kind = message.message_type();
        let message_types = self.message_types.lock().clone();
        if message_types.is_some_and(|types| !types.contains(kind)) {
            let error = format!("{kind:?} is not a part of the negotiated protocol");
            return Err(violation(&self.session, message.channel(), error));
        }
        Ok(match message {
            ControlMessage::Reply(reply) => match PROTOCOL.accept(&reply) {
                Ok(message_types) => {
                    *self.message_types.lock() = Some(message_types);
                    (FromDestination::Reply { complete: true }, None)
                }
                Err(ReplyError::Missing(types)) => (
                    FromDestination::Reply { complete: false },
                    Some(missing_message_types(&types)),
                ),
                Err(error) => return Err(self.session.invalid_data(CONTROL_CHANNEL, &error)),
            },
            ControlMessage::Comparison(comparison) => {
                let equal =
                    comparison.differences.is_empty() && comparison.omitted_differences == 0;
                *self.installation_rate.lock() = comparison.installation_rate;
                let error = (!equal).then(|| different_vms(comparison));
                (FromDestination::Comparison { equal }, error)
            }
            ControlMessage::RestoreComplete => (FromDestination::RestoreComplete, None),
            ControlMessage::AllPagesPresent => (FromDestination::AllPagesPresent, None),
            ControlMessage::BlackoutEnded(DestinationBlackoutEnded { time }) => {
                *self.peer_blackout.lock() = time;
                (FromDestination::BlackoutEnded, None)
            }
            message => {
                let error = format!("unexpected message: {kind:?}");
                return Err(violation(&self.session, message.channel(), error));
            }
        })
    }

    fn message(
        &self,
        message: ToDestination,
        fingerprints: impl FnOnce() -> Vec<Vec<u8>>,
    ) -> ControlMessage {
        match message {
            ToDestination::Description => ControlMessage::Description(Box::new(VmDescription {
                resources: self.resources.lock().clone(),
                ..self.description.clone()
            })),
            ToDestination::Selection => ControlMessage::Selection(Selection {
                features: self.description.required_features.clone(),
                channels: data_channels(
                    self.description.units.len(),
                    self.description.requires_post_copy(),
                ),
            }),
            ToDestination::CancellationRequest => ControlMessage::CancellationRequest,
            ToDestination::OwnershipTransferReady => {
                ControlMessage::OwnershipTransferReady(OwnershipTransferReady {
                    running: self.running,
                    stopped: *self.stopped.lock(),
                    blackout_warning_ms: self.blackout_warning.as_millis() as u64,
                    fingerprints: fingerprints(),
                })
            }
        }
    }

    async fn open_channels(&self, source: &MemorySource<'_>) -> Result<Completed, MigrationError> {
        let units = self.description.units.len();
        let post_copy = self.description.requires_post_copy();
        let DataChannels {
            memory,
            pages,
            units,
        } = self.session.open_data(units, post_copy).await?;
        source.open(memory, pages);
        *self.units.lock() = units.into_iter().map(Some).collect();
        Ok(Completed::Event(SourceEvent::ChannelsOpen))
    }

    fn unit_channel(&self, index: usize) -> Channel {
        let channel = self.units.lock()[index].take();
        channel.expect("the channels are open")
    }

    async fn check_guest(&self) -> Result<Completed, MigrationError> {
        match self.owner.call(OwnerRequest::CheckGuest, ()).await {
            Ok(Ok(())) => Ok(Completed::Event(SourceEvent::NoGuestEvent)),
            Ok(Err(error)) => {
                self.error.record(error);
                Ok(Completed::Event(SourceEvent::Halted))
            }
            // The VM ends. The end of the events of the owner reports this.
            Err(_) => std::future::pending().await,
        }
    }

    /// The part of the blackout until the source has given up the VM.
    fn describe_handover(&self) {
        if let Some(stopped) = *self.stopped.lock() {
            let now = HostTime::now();
            tracing::info!(
                duration = ?now.since(stopped),
                critical_path = self.timeline.critical_path(stopped, now),
                "the source has released the VM"
            );
        }
    }

    /// Returns the blackout time if the VM continues on this node.
    fn blackout(&self, started: Option<HostTime>) -> Option<BlackoutTime> {
        let (stopped, started) = (*self.stopped.lock()).zip(started)?;
        let time = BlackoutTime {
            duration_us: started.since(stopped).as_micros() as u64,
            uncertainty_us: 0,
        };
        self.check_blackout(Some(time), started);
        Some(time)
    }

    /// Writes a warning if the blackout that ended at `end` was too long.
    fn check_blackout(&self, time: Option<BlackoutTime>, end: HostTime) {
        if let Some((time, stopped)) = time.zip(*self.stopped.lock()) {
            self.timeline
                .check_blackout(time, self.blackout_warning, stopped, end);
        }
    }

    /// Reports the result of the transfer. `could_run`: the VM could run on the
    /// destination before the end of the transfer.
    fn finish(&self, outcome: Outcome, could_run: bool) {
        let result = match outcome {
            Outcome::Succeeded => TransferResult::Succeeded,
            Outcome::Failed | Outcome::Lost => {
                let mut error = self.error.get();
                // The destination would have said so.
                let knows = self.session.is_from_peer(&error);
                if outcome == Outcome::Lost {
                    error = pages_lost(Role::Source, error);
                } else if could_run && !knows {
                    let text = "this node does not know whether the VM ran there";
                    error = error.with(MigrationErrorItem::new("destination", text));
                }
                tracing::warn!(
                    error = &error as &dyn std::error::Error,
                    reason = ?error.reason,
                    "migration ended without success on the source"
                );
                TransferResult::Ended(error)
            }
        };
        self.session.transfer_ended(result);
    }
}
