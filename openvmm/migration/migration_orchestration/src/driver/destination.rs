// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the operations of the destination.

use super::FirstError;
use super::Limits;
use super::Operations;
use super::UnitTasks;
use super::link::Inbox;
use super::link::Outbox;
use super::link::link;
use crate::clock::ClockComparison;
use crate::clock::HostTime;
use crate::decision::Outcome;
use crate::decision::Participants;
use crate::decision::destination::Destination;
use crate::decision::destination::DestinationAction;
use crate::decision::destination::DestinationEvent;
use crate::decision::destination::DestinationWait;
use crate::decision::destination::FromSource;
use crate::decision::destination::ToSource;
use crate::protocol::CONTROL_CHANNEL;
use crate::protocol::ClockRequest;
use crate::protocol::Comparison;
use crate::protocol::ControlMessage;
use crate::protocol::DestinationBlackoutEnded;
use crate::protocol::MessageSet;
use crate::protocol::OwnershipTransferReady;
use crate::protocol::POST_COPY;
use crate::protocol::PROTOCOL;
use crate::protocol::PostCopySupport;
use crate::protocol::ProtocolReply;
use crate::protocol::Selection;
use crate::protocol::VmDescription;
use crate::session::CHANNELS_STEP;
use crate::session::COMPARISON_STEP;
use crate::session::ControlChannels;
use crate::session::DataChannels;
use crate::session::NEGOTIATION_STEP;
use crate::session::PageChannels;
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
use crate::transfer::memory::MemoryDestination;
use crate::transfer::page_receiver::PageEvent;
use crate::transfer::page_receiver::PageReceiver;
use crate::transfer::units::DestinationTasks;
use crate::transfer::units::Report;
use crate::vm::ClosableMemory;
use crate::vm::ClosedMemory;
use crate::vm::Owner;
use crate::vm::OwnerEvent;
use crate::vm::OwnerRequest;
use crate::vm::Vm;
use futures::FutureExt;
use guestmem::GuestMemory;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_transport::Channel;
use migration_transport::Role;
use migration_transport_defs::BackendHandle;
use openvmm_defs::migration::BlackoutTime;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MissingPages;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use parking_lot::Mutex;
use std::time::Duration;
use vmcore::migration::MAX_FINGERPRINT;
use vmcore::migration::ResourceFingerprint;

/// How long the operations of the units can take after a failure. Afterwards,
/// the VM ends anyway.
const UNITS_TIMEOUT: Duration = Duration::from_secs(5);

/// How long it can take to use what arrived before the connection was lost.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How long it can take until nobody waits for the missing pages of a VM that is lost.
const GIVE_UP_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the end of an attempt waits until the source knows that the VM runs. The source
/// does not need this information if it had sent everything before the VM started.
const NOTIFY_TIMEOUT: Duration = Duration::from_secs(1);

/// Runs the destination until the VM stays on this node, or until it cannot run
/// here.
pub async fn run_destination(params: StartMigrationParams, vm: Vm, owner: Owner) {
    let StartMigrationParams {
        request,
        mut cancel,
        reports,
        // The VM worker has used it for `closable_memory`.
        userfaultfd: _,
    } = params;
    let Owner {
        requests: owner,
        events: mut owner_events,
    } = owner;
    let description = VmDescription::new(&vm, request.settings.clone(), Vec::new());
    let Vm {
        ram,
        guest_memory,
        units,
        resources,
        closable_memory,
        ..
    } = vm;
    let (closable_memory, post_copy) = match closable_memory {
        Ok(memory) => {
            let installation_rate = memory.installation_rate();
            (
                Some(memory),
                PostCopySupport::Supported { installation_rate },
            )
        }
        Err(reasons) => (None, PostCopySupport::NotSupported(reasons)),
    };
    let destination = DestinationIo {
        session: Session::new(Role::Destination, Timeouts::new(&request), reports),
        timeline: Timeline::default(),
        clocks: Default::default(),
        guest_memory: guest_memory.clone(),
        description: Mutex::new(description),
        ram,
        verify_pages: request.verify_received_pages,
        post_copy,
        closable_memory: Mutex::new(closable_memory),
        closed_memory: Default::default(),
        message_types: Default::default(),
        reply: Default::default(),
        comparison: Default::default(),
        required_features: Default::default(),
        positions: Default::default(),
        resource_positions: Default::default(),
        channels: Default::default(),
        handover: Default::default(),
        blackout: Default::default(),
        error: Default::default(),
        still_open: Default::default(),
    };
    let (reports, mut unit_reports) = mesh::channel();
    let session = &destination.session;
    let timeline = &destination.timeline;
    let tasks = DestinationTasks::new(session, timeline, reports, &units, resources);
    let participants = Participants {
        units: units.len(),
        resources: tasks.resources(),
    };
    let mut core = Destination::new(participants);
    let mut units = Some(units);
    let mut unit_tasks = UnitTasks::new();
    let mut limits = Limits::new(&destination.session);
    let mut operations = Operations::new();
    operations.start(async {
        destination.description.lock().resources = tasks.describe_resources().await?;
        destination
            .connect(request.migration_id, request.backend, guest_memory)
            .await
    });
    let mut outbox = None;
    let mut transferred = false;
    let mut vm_is_gone = false;
    let mut resume = None;
    let (page_events, mut page_reports) = mesh::channel();
    // Only if the VM can run before all of its memory has arrived.
    let mut page_receiver = None::<PageReceiver>;
    let mut memory_start = HostTime::now();
    let mut gave_up = None;
    let mut uses_the_rest = false;
    let mut cancelled_or_never = Box::pin(cancel.cancelled().fuse());
    loop {
        let completed = futures::select_biased! {
            report = unit_reports.recv().fuse() => match report.expect("the tasks exist") {
                Report::Step(step) => Completed::Event(DestinationEvent::Unit(step)),
                Report::TransferFailed(error) => Completed::Failed(error),
                Report::UnitFailed(error) => {
                    destination.unit_failed(error, DestinationEvent::UnitFailed)
                }
                Report::UnitTimeout(error) if core.ignores_unit_limits() => {
                    tracing::warn!(
                        error = &error as &dyn std::error::Error,
                        "a state unit is slow, and can wait for missing guest memory"
                    );
                    continue;
                }
                Report::UnitTimeout(error) => {
                    destination.unit_failed(error, DestinationEvent::UnitTimeout)
                }
                Report::ResourcesReopened | Report::ReopenFailed(_) | Report::ReturnFailed(_) => {
                    unreachable!("only the source does this")
                }
            },
            // The last page can arrive directly before the connection is lost.
            event = page_reports.recv().fuse() => match event.expect("the sender exists") {
                PageEvent::MapComplete => {
                    destination.timeline.record("receive the memory", memory_start);
                    Completed::Event(DestinationEvent::MapComplete)
                }
                PageEvent::MemoryComplete => {
                    if core.expects_complete_memory() {
                        destination.timeline.record("receive the memory", memory_start);
                    }
                    Completed::Event(DestinationEvent::MemoryComplete)
                }
                PageEvent::Failed(error) => {
                    let session = &destination.session;
                    operations.start(async move { Err(error.into_error(session).await) });
                    continue;
                }
            },
            result = operations.next().fuse() => match result {
                Ok(completed) => completed,
                Err(error) => Completed::Failed(error),
            },
            event = async {
                match vm_is_gone {
                    true => std::future::pending().await,
                    false => owner_events.recv().await,
                }
            }.fuse() => match event {
                Ok(OwnerEvent::Inspect(deferred)) => {
                    deferred.respond(|resp| {
                        resp.display_debug("state", &core)
                            .display_debug("clocks", &destination.clocks.lock())
                            .field("timeline", &destination.timeline)
                            .field("transport", destination.session.transport())
                            .field("missing_pages", &page_receiver);
                        tasks.inspect(resp);
                    });
                    continue;
                }
                Ok(OwnerEvent::Resume(rpc)) => {
                    if core.is_closing() && resume.is_none() {
                        // The client could not know the failure. It learns the reason as if the
                        // request had arrived earlier.
                        resume = Some(rpc);
                        continue;
                    }
                    if !core.accepts_resume() {
                        rpc.complete(Err(not_waiting(Role::Destination)));
                        continue;
                    }
                    resume = Some(rpc);
                    Completed::Event(DestinationEvent::Resume)
                }
                Ok(OwnerEvent::Halted(_)) => continue,
                Err(_) => {
                    vm_is_gone = true;
                    destination.error.record(cancelled(Role::Destination));
                    Completed::Event(DestinationEvent::VmGone)
                }
            },
            _ = cancelled_or_never => {
                if core.accepts_cancellation() {
                    destination.error.record(cancelled(Role::Destination));
                }
                Completed::Event(DestinationEvent::Cancelled)
            }
            error = limits.expired(&destination.session).fuse() => Completed::Failed(error),
            never = unit_tasks.run().fuse() => match never {},
        };
        let event = match completed {
            Completed::Nothing => continue,
            Completed::Connected(channels) => {
                let (inbox, sender, sending) = link(channels);
                outbox = Some(sender);
                operations.start(destination.receive(inbox));
                operations.start(async {
                    sending.run(&destination.session).await?;
                    Ok(Completed::Nothing)
                });
                limits.wait_for(core.waits_for().map(step_name));
                continue;
            }
            Completed::Transferred => {
                transferred = true;
                limits.wait_for((!core.source_is_ready()).then_some(HANDOVER_STEP));
                continue;
            }
            Completed::Message(ControlMessage::ClockReply(reply), inbox)
                if destination.clocks.lock().reply(reply.number, reply.time) =>
            {
                if let Some(outbox) = &outbox {
                    destination.request_clock(outbox);
                }
                operations.start(destination.receive(inbox));
                continue;
            }
            Completed::Message(message, inbox) => {
                let result = destination.interpret(message);
                match result {
                    Ok((message, error)) if core.expects(message) => {
                        let too_late = message == FromSource::CancellationRequest
                            && !core.accepts_cancellation();
                        if let Some(error) = error.filter(|_| !too_late) {
                            destination.error.record(error);
                        }
                        operations.start(destination.receive(inbox));
                        DestinationEvent::Peer(message)
                    }
                    result => {
                        let error = result.map_or_else(
                            |error| error,
                            |(message, _)| {
                                let error = format!("unexpected message: {message:?}");
                                violation(&destination.session, CONTROL_CHANNEL, error)
                            },
                        );
                        let vm_ran = core.runs_before_the_end() && tasks.processors_ran();
                        destination.transfer_failed(core.result(), vm_ran, error)
                    }
                }
            }
            Completed::Failed(error) => {
                let vm_ran = core.runs_before_the_end() && tasks.processors_ran();
                if let (true, Some(receiver)) = (vm_ran, &page_receiver) {
                    // The last pages can have arrived. Then the VM is not lost.
                    if !std::mem::replace(&mut uses_the_rest, true) {
                        let drained = receiver.drained();
                        operations.start(async move {
                            let mut limit = CancelContext::new().with_timeout(DRAIN_TIMEOUT);
                            let _ = limit.until_cancelled(drained).await;
                            Ok(Completed::Lost(error))
                        });
                    }
                    continue;
                }
                destination.transfer_failed(core.result(), vm_ran, error)
            }
            Completed::Lost(error) => {
                let vm_ran = core.runs_before_the_end() && tasks.processors_ran();
                destination.transfer_failed(core.result(), vm_ran, error)
            }
            Completed::Event(event) => event,
        };
        tracing::debug!(?event, "destination");
        let vm_ran = core.runs_before_the_end() && tasks.processors_ran();
        for action in core.handle(event) {
            tracing::debug!(?action, "destination");
            let session = &destination.session;
            match action {
                DestinationAction::Send(message) => {
                    let outbox = outbox.as_ref().expect("the nodes are connected");
                    outbox.send(destination.message(message));
                }
                DestinationAction::Abort => {
                    operations.clear();
                    limits.setup_done();
                    outbox = None;
                    let error = destination.error.get();
                    // Whatever the reason is, the source must not continue the VM.
                    session.abort(&match vm_ran {
                        true => pages_lost(Role::Destination, error),
                        false => error,
                    });
                }
                DestinationAction::ReportSetupDone => {
                    limits.setup_done();
                    session.event(MigrationEventKind::SetupDone);
                }
                DestinationAction::ReportOwnershipTransferReady => {
                    session.event(MigrationEventKind::OwnershipTransferReady)
                }
                DestinationAction::OpenChannels => {
                    destination.request_clock(outbox.as_ref().expect("the nodes are connected"));
                    operations.start(destination.open_channels());
                }
                DestinationAction::Receive => {
                    let channels = destination.channels.lock().take();
                    let DataChannels {
                        memory,
                        pages,
                        units: channels,
                    } = channels.expect("they are open");
                    memory_start = HostTime::now();
                    match pages {
                        None => operations.start(destination.receive_memory(memory)),
                        Some(pages) => {
                            let events = page_events.clone();
                            match destination.receive_pages(memory, pages, events) {
                                Ok(receiver) => page_receiver = Some(receiver),
                                Err(error) => operations.start(async { Err(error) }),
                            }
                        }
                    }
                    operations.start(async {
                        tasks.all_received().await;
                        Ok(Completed::Transferred)
                    });
                    // The channels have the order of the source.
                    let positions = destination.positions.lock().clone();
                    let mut units = units
                        .take()
                        .expect("only once")
                        .into_iter()
                        .map(Some)
                        .collect::<Vec<_>>();
                    for (position, (index, channel)) in
                        positions.into_iter().zip(channels).enumerate()
                    {
                        let unit = units[index].take().expect("each unit is matched once");
                        unit_tasks.start(tasks.run(index, unit, position, channel));
                    }
                    for index in 0..participants.resources {
                        unit_tasks.start(tasks.run_resource(index));
                    }
                }
                DestinationAction::AllowRestore => tasks.memory_complete.open(),
                DestinationAction::SourceIsReady => {
                    let fingerprints =
                        std::mem::take(&mut destination.handover.lock().fingerprints);
                    let positions = destination.resource_positions.lock().clone();
                    for (index, fingerprint) in positions.into_iter().zip(fingerprints) {
                        let fingerprint = ResourceFingerprint::new(fingerprint);
                        tasks.set_fingerprint(index, fingerprint.expect("checked before"));
                    }
                    tasks.source_ready.open();
                }
                DestinationAction::AllowAttach => tasks.resumed.open(),
                DestinationAction::ReportProcessorsCanStart => operations.start(async {
                    destination.session.processors_can_start().await?;
                    Ok(Completed::Event(DestinationEvent::Acknowledged))
                }),
                DestinationAction::AllowStart => {
                    if let Some(receiver) = &page_receiver {
                        receiver.processors_run();
                    }
                    tasks.allow_start(destination.handover.lock().running);
                }
                DestinationAction::ReportBlackoutEnded => {
                    let running = destination.handover.lock().running;
                    let time = destination.end_blackout(tasks.processors_started());
                    session.event(MigrationEventKind::BlackoutEnded { running, time });
                }
                DestinationAction::ReportPostCopyStarted => {
                    let receiver = page_receiver.as_ref().expect("it sent the event");
                    let pages = receiver.missing_at_start();
                    tracing::info!(pages, "the VM can use its memory, but pages are missing");
                    session.post_copy_started(pages, receiver.missing_pages_query());
                }
                DestinationAction::GiveUp => {
                    let receiver = page_receiver.as_ref().expect("pages are missing");
                    let MissingPages {
                        pages, requested, ..
                    } = receiver.missing_pages();
                    tracing::warn!(pages, requested, "the missing pages will not arrive");
                    gave_up = Some(receiver.give_up());
                }
                DestinationAction::Finish(outcome) => {
                    if destination.still_open.lock().is_empty() {
                        destination.finish(outcome);
                    }
                }
                DestinationAction::Complete => {
                    tasks.migration_ended.open();
                    let tasks = &tasks;
                    let sent = outbox.as_ref().map(|outbox| outbox.settled());
                    let receiver = page_receiver.as_ref();
                    let limit = match receiver.is_some_and(|r| r.missing_at_start() != 0) {
                        // Without this knowledge, the source reports that the VM is lost.
                        true => session.timeouts().step.max(NOTIFY_TIMEOUT),
                        false => NOTIFY_TIMEOUT,
                    };
                    operations.start(async move {
                        if let Some(sent) = sent {
                            let mut limit = CancelContext::new().with_timeout(limit);
                            let _ = limit.until_cancelled(sent).await;
                        }
                        let mut limit = CancelContext::new().with_timeout(UNITS_TIMEOUT);
                        if limit.until_cancelled(tasks.all_left()).await.is_err() {
                            tracing::error!("a part of the VM does not notice the end");
                        }
                        Ok(Completed::Event(DestinationEvent::Completed))
                    });
                }
                DestinationAction::End => {
                    // Until now, the VM could end, and this node had to close all of them.
                    tasks.give_back_resources().await;
                    drop((operations, unit_tasks));
                    drop(tasks);
                    // All pages are present.
                    drop(page_receiver);
                    owner.send(OwnerRequest::UnitsReturned);
                    let session = destination.session;
                    session.attempt_ended(MigrationEventKind::AttemptEnded);
                    resume.take().expect("the client waits").complete(Ok(()));
                    session.close().await;
                    return;
                }
                DestinationAction::Close => {
                    tasks.end();
                    let gave_up = gave_up.take();
                    // Without this, no task did start.
                    let tasks_exist = units.is_none();
                    let tasks = &tasks;
                    let still_open = &destination.still_open;
                    operations.start(async move {
                        if let Some(gave_up) = gave_up {
                            // Until then, a unit can wait for a page.
                            let ended = CancelContext::new()
                                .with_timeout(GIVE_UP_TIMEOUT)
                                .until_cancelled(gave_up)
                                .await;
                            if ended.is_err() {
                                tracing::error!("accesses to lost guest memory do not end");
                            }
                        }
                        if tasks_exist {
                            let ended = CancelContext::new()
                                .with_timeout(UNITS_TIMEOUT)
                                .until_cancelled(tasks.all_stopped())
                                .await;
                            if ended.is_err() {
                                tracing::error!("a state unit does not answer any more");
                            }
                            *still_open.lock() = tasks.close_resources(ended.is_ok()).await;
                        }
                        Ok(Completed::Event(DestinationEvent::Closed))
                    });
                }
                DestinationAction::EndWorker => {
                    let mut error = destination.error.get();
                    let still_open = std::mem::take(&mut *destination.still_open.lock());
                    if !still_open.is_empty() {
                        // The other node must not use them. The controller learns of the end of
                        // the attempt only from the end of the worker.
                        session.disconnect_controller();
                        drop(resume.take());
                        error.items.extend(still_open);
                        tracing::error!(
                            error = &error as &dyn std::error::Error,
                            "external resources can still be in use"
                        );
                    }
                    session.attempt_ended(MigrationEventKind::WorkerEnds {
                        processors_ran: tasks.processors_ran(),
                    });
                    if core.result() == Some(Outcome::Succeeded) {
                        // The controller learns of any other failure from the
                        // result of the transfer.
                        if let Some(rpc) = resume.take() {
                            rpc.complete(Err(error.clone()));
                        }
                    }
                    // The worker ends afterwards, so the other node must know the
                    // reason before.
                    if let Some(outbox) = &outbox {
                        let limit = session.timeouts().step;
                        operations.run_until(outbox.flushed(), limit).await;
                    }
                    drop((operations, unit_tasks));
                    drop(tasks);
                    drop(page_receiver);
                    destination.session.close().await;
                    owner.send(OwnerRequest::Unusable(error));
                    return;
                }
            }
        }
        let wait = core.waits_for();
        limits.wait_for(match wait {
            Some(DestinationWait::Content) if transferred => {
                (!core.source_is_ready()).then_some(HANDOVER_STEP)
            }
            wait => wait.map(step_name),
        });
    }
}

/// The source has sent everything, so it does not need long for this.
const HANDOVER_STEP: &str = "handover by the source";

/// The name of a step in errors.
fn step_name(wait: DestinationWait) -> &'static str {
    match wait {
        DestinationWait::Negotiation => NEGOTIATION_STEP,
        DestinationWait::Comparison => COMPARISON_STEP,
        DestinationWait::Channels => CHANNELS_STEP,
        DestinationWait::Content => "transfer of the memory and the state",
    }
}

/// The result of an operation.
enum Completed {
    Nothing,
    Connected(ControlChannels),
    /// The memory and the state of all units have arrived.
    Transferred,
    Message(ControlMessage, Inbox),
    /// A step of the transfer failed.
    Failed(MigrationError),
    /// As `Failed`, after everything that had arrived before was used.
    Lost(MigrationError),
    Event(DestinationEvent),
}

struct DestinationIo {
    session: Session,
    timeline: Timeline,
    clocks: Mutex<ClockComparison>,
    guest_memory: GuestMemory,
    /// Contains the external resources before the nodes are connected.
    description: Mutex<VmDescription>,
    ram: Vec<MemoryRange>,
    verify_pages: bool,
    /// Whether the VM can run before all of its memory has arrived.
    post_copy: PostCopySupport,
    /// The memory, until somebody closes it.
    closable_memory: Mutex<Option<Box<dyn ClosableMemory>>>,
    closed_memory: Mutex<Option<ClosedMemory>>,
    /// The message types that both nodes know, after the negotiation.
    message_types: Mutex<Option<MessageSet>>,
    reply: Mutex<Option<ProtocolReply>>,
    comparison: Mutex<Comparison>,
    /// The features that the source needs, and this node supports.
    required_features: Mutex<Vec<u32>>,
    /// The position of each unit of the source in the units of this node.
    positions: Mutex<Vec<usize>>,
    /// The position of each external resource of the source in the ones of this node.
    resource_positions: Mutex<Vec<usize>>,
    channels: Mutex<Option<DataChannels>>,
    /// What the source said about the VM when it was ready.
    handover: Mutex<OwnershipTransferReady>,
    blackout: Mutex<Option<BlackoutTime>>,
    error: FirstError,
    /// The external resources that could not be closed after a failure.
    still_open: Mutex<Vec<MigrationErrorItem>>,
}

impl DestinationIo {
    /// A failure of a transfer step after the end of the transfer is late. It is
    /// not the reason if the VM cannot run.
    ///
    /// `vm_ran`: the VM ran before the end of the transfer, so it is lost.
    fn transfer_failed(
        &self,
        result: Option<Outcome>,
        vm_ran: bool,
        error: MigrationError,
    ) -> DestinationEvent {
        if result.is_none() {
            self.error.record(match vm_ran {
                true => pages_lost(Role::Destination, error),
                false => error,
            });
        }
        DestinationEvent::Failed
    }

    fn unit_failed(&self, error: MigrationError, event: DestinationEvent) -> Completed {
        tracing::warn!(
            error = &error as &dyn std::error::Error,
            ?event,
            "the state units have a problem"
        );
        self.error.record(error);
        Completed::Event(event)
    }

    /// Reports the result of the transfer.
    fn finish(&self, outcome: Outcome) {
        let result = match outcome {
            Outcome::Succeeded => TransferResult::Succeeded,
            Outcome::Lost => unreachable!("only the source needs this"),
            Outcome::Failed => {
                let error = self.error.get();
                tracing::warn!(
                    error = &error as &dyn std::error::Error,
                    reason = ?error.reason,
                    "migration ended without the VM"
                );
                TransferResult::Ended(error)
            }
        };
        self.session.transfer_ended(result);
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
    ) -> Result<(FromSource, Option<MigrationError>), MigrationError> {
        let kind = message.message_type();
        let channel = message.channel();
        let invalid = |error: String| Err(violation(&self.session, channel, error));
        let message_types = self.message_types.lock().clone();
        if message_types.is_some_and(|types| !types.contains(kind)) {
            return invalid(format!("{kind:?} is not a part of the negotiated protocol"));
        }
        Ok(match message {
            ControlMessage::Offer(offer) => {
                let (reply, message_types) = PROTOCOL.reply(&offer);
                let complete = reply.missing_types.is_empty();
                let error = (!complete).then(|| missing_message_types(&reply.missing_types));
                *self.message_types.lock() = Some(message_types);
                *self.reply.lock() = Some(reply);
                (FromSource::Offer { complete }, error)
            }
            ControlMessage::Description(description) => {
                let own = self.description.lock();
                let comparison = description.compare(&own, &self.post_copy);
                let positions = description.match_units(&own);
                let resources = description.match_resources(&own);
                let equal =
                    comparison.differences.is_empty() && positions.is_some() && resources.is_some();
                *self.positions.lock() = positions.unwrap_or_default();
                *self.resource_positions.lock() = resources.unwrap_or_default();
                let error = (!equal).then(|| different_vms(comparison.clone()));
                *self.comparison.lock() = comparison;
                *self.required_features.lock() = description.required_features;
                (FromSource::Description { equal }, error)
            }
            ControlMessage::Selection(Selection { features, channels }) => {
                let optional = &self.comparison.lock().optional_features;
                let required = self.required_features.lock();
                let known = |f| optional.contains(f) || required.contains(f);
                if let Some(feature) = features.iter().find(|&f| !known(f)) {
                    return invalid(format!("the feature {feature} is not supported"));
                }
                if let Some(feature) = required.iter().find(|&f| !features.contains(f)) {
                    return invalid(format!("the required feature {feature} is not selected"));
                }
                let post_copy = required.contains(&POST_COPY);
                if channels != data_channels(self.description.lock().units.len(), post_copy) {
                    return invalid(format!("{} channels do not match", channels.len()));
                }
                (FromSource::Selection, None)
            }
            ControlMessage::OwnershipTransferReady(handover) => {
                let expected = self.resource_positions.lock().len();
                let fingerprints = &handover.fingerprints;
                if fingerprints.len() != expected {
                    let count = fingerprints.len();
                    return invalid(format!("{count} fingerprints for {expected} resources"));
                }
                if fingerprints.iter().any(|f| f.len() > MAX_FINGERPRINT) {
                    return invalid("a fingerprint is too long".into());
                }
                let running = handover.running;
                *self.handover.lock() = handover;
                (FromSource::OwnershipTransferReady { running }, None)
            }
            ControlMessage::CancellationRequest => (
                FromSource::CancellationRequest,
                Some(cancelled(Role::Source)),
            ),
            _ => return invalid(format!("unexpected message: {kind:?}")),
        })
    }

    fn message(&self, message: ToSource) -> ControlMessage {
        match message {
            ToSource::Reply => {
                let reply = self.reply.lock().take().expect("the offer is there");
                ControlMessage::Reply(reply)
            }
            ToSource::Comparison => ControlMessage::Comparison(self.comparison.lock().clone()),
            ToSource::RestoreComplete => ControlMessage::RestoreComplete,
            ToSource::AllPagesPresent => ControlMessage::AllPagesPresent,
            ToSource::BlackoutEnded => ControlMessage::BlackoutEnded(DestinationBlackoutEnded {
                time: *self.blackout.lock(),
            }),
        }
    }

    async fn open_channels(&self) -> Result<Completed, MigrationError> {
        let post_copy = self.required_features.lock().contains(&POST_COPY);
        let memory = self.closable_memory.lock().take();
        if post_copy {
            // This precedes the first page, because nothing could be closed later.
            let memory = memory.expect("the feature is supported").close().await?;
            *self.closed_memory.lock() = Some(memory);
        }
        let units = self.description.lock().units.len();
        let channels = self.session.open_data(units, post_copy).await?;
        *self.channels.lock() = Some(channels);
        Ok(Completed::Event(DestinationEvent::ChannelsOpen))
    }

    async fn receive_memory(&self, channel: Channel) -> Result<Completed, MigrationError> {
        let transfer = MemoryDestination {
            session: &self.session,
            timeline: &self.timeline,
            ram: &self.ram,
            guest_memory: &self.guest_memory,
        };
        transfer.receive(channel, self.verify_pages).await?;
        Ok(Completed::Event(DestinationEvent::MemoryComplete))
    }

    /// As [`Self::receive_memory`], if pages can be missing for some time.
    fn receive_pages(
        &self,
        memory: Channel,
        pages: PageChannels,
        events: mesh::Sender<PageEvent>,
    ) -> Result<PageReceiver, MigrationError> {
        let closed = self.closed_memory.lock().take().expect("only once");
        let reporter = self.session.reporter().clone();
        let verify = self.verify_pages;
        PageReceiver::start(closed, &self.ram, verify, memory, pages, reporter, events).map_err(
            |error| {
                self.session
                    .local(
                        MigrationErrorReason::Internal,
                        "the threads for the memory cannot be created",
                    )
                    .with(MigrationErrorItem::from_error("thread", &error))
            },
        )
    }

    /// Asks for the time of the source, unless this happened often enough.
    fn request_clock(&self, outbox: &Outbox) {
        if let Some(number) = self.clocks.lock().next_request() {
            outbox.send(ControlMessage::ClockRequest(ClockRequest { number }));
        }
    }

    /// Calculates the blackout time after the VM runs.
    fn end_blackout(&self, started: Option<HostTime>) -> Option<BlackoutTime> {
        let (stopped, limit) = {
            let handover = self.handover.lock();
            let limit = Duration::from_millis(handover.blackout_warning_ms);
            (handover.stopped, limit)
        };
        let (stopped, started) = stopped.zip(started)?;
        let time = self.clocks.lock().blackout(stopped, started)?;
        *self.blackout.lock() = Some(time);
        let start = started.microseconds_before(time.duration_us);
        tracing::info!(
            duration_us = time.duration_us,
            uncertainty_us = time.uncertainty_us,
            critical_path = self.timeline.critical_path(start, started),
            "the VM runs on this node"
        );
        self.timeline.check_blackout(time, limit, start, started);
        Some(time)
    }
}
