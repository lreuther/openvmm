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
use crate::protocol::PROTOCOL;
use crate::protocol::ProtocolReply;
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
use crate::session::violation;
use crate::timeline::Timeline;
use crate::transfer::memory::MemoryDestination;
use crate::transfer::units::DestinationTasks;
use crate::transfer::units::Report;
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
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::TransferResult;
use parking_lot::Mutex;
use std::time::Duration;

/// How long the operations of the units can take after a failure. Afterwards,
/// the VM ends anyway.
const UNITS_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the end of an attempt waits until the source knows that the VM runs.
const NOTIFY_TIMEOUT: Duration = Duration::from_secs(1);

/// Runs the destination until the VM stays on this node, or until it cannot run
/// here.
pub async fn run_destination(params: StartMigrationParams, vm: Vm, owner: Owner) {
    let StartMigrationParams {
        request,
        mut cancel,
        reports,
    } = params;
    let Owner {
        requests: owner,
        events: mut owner_events,
    } = owner;
    let description = VmDescription::new(&vm, request.settings.clone());
    let Vm {
        ram,
        guest_memory,
        units,
        ..
    } = vm;
    let destination = DestinationIo {
        session: Session::new(Role::Destination, Timeouts::new(&request), reports),
        timeline: Timeline::default(),
        clocks: Default::default(),
        guest_memory: guest_memory.clone(),
        description,
        ram,
        verify_pages: request.verify_received_pages,
        message_types: Default::default(),
        reply: Default::default(),
        comparison: Default::default(),
        positions: Default::default(),
        channels: Default::default(),
        handover: Default::default(),
        blackout: Default::default(),
        error: Default::default(),
    };
    let mut core = Destination::new(units.len());
    let (reports, mut unit_reports) = mesh::channel();
    let names = units.iter().map(|unit| unit.name.clone()).collect();
    let tasks = DestinationTasks::new(&destination.session, &destination.timeline, reports, names);
    let mut units = Some(units);
    let mut unit_tasks = UnitTasks::new();
    let mut limits = Limits::new(&destination.session);
    let mut operations = Operations::new();
    operations.start(destination.connect(request.migration_id, request.backend, guest_memory));
    let mut outbox = None;
    let mut transferred = false;
    let mut vm_is_gone = false;
    let mut resume = None;
    let mut cancelled_or_never = Box::pin(cancel.cancelled().fuse());
    loop {
        let completed = futures::select_biased! {
            report = unit_reports.recv().fuse() => match report.expect("the tasks exist") {
                Report::Step(step) => Completed::Event(DestinationEvent::Unit(step)),
                Report::TransferFailed(error) => Completed::Failed(error),
                Report::UnitFailed(error) => {
                    destination.unit_failed(error, DestinationEvent::UnitFailed)
                }
                Report::UnitTimeout(error) => {
                    destination.unit_failed(error, DestinationEvent::UnitTimeout)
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
                            .field("transport", destination.session.transport());
                        tasks.inspect(resp);
                    });
                    continue;
                }
                Ok(OwnerEvent::Resume(rpc)) => {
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
                if core.result().is_none() {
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
                        if let Some(error) = error {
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
                        destination.transfer_failed(core.result(), error)
                    }
                }
            }
            Completed::Failed(error) => destination.transfer_failed(core.result(), error),
            Completed::Event(event) => event,
        };
        tracing::debug!(?event, "destination");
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
                    outbox = None;
                    session.abort(&destination.error.get());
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
                        units: channels,
                    } = channels.expect("they are open");
                    operations.start(destination.receive_memory(memory));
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
                }
                DestinationAction::AllowRestore => tasks.memory_complete.open(),
                DestinationAction::SourceIsReady => tasks.source_ready.open(),
                DestinationAction::AllowAttach => tasks.resumed.open(),
                DestinationAction::ReportProcessorsCanStart => operations.start(async {
                    destination.session.processors_can_start().await?;
                    Ok(Completed::Event(DestinationEvent::Acknowledged))
                }),
                DestinationAction::AllowStart => {
                    tasks.allow_start(destination.handover.lock().running);
                }
                DestinationAction::ReportBlackoutEnded => {
                    let running = destination.handover.lock().running;
                    let time = destination.end_blackout(tasks.processors_started());
                    session.event(MigrationEventKind::BlackoutEnded { running, time });
                }
                DestinationAction::ReportPostCopyStarted | DestinationAction::GiveUp => {
                    unreachable!("no page is missing")
                }
                DestinationAction::Finish(outcome) => destination.finish(outcome),
                DestinationAction::Complete => {
                    let sent = outbox.as_ref().map(|outbox| outbox.flushed());
                    operations.start(async {
                        let _ = CancelContext::new()
                            .with_timeout(NOTIFY_TIMEOUT)
                            .until_cancelled(async {
                                if let Some(sent) = sent {
                                    sent.await
                                }
                            })
                            .await;
                        Ok(Completed::Event(DestinationEvent::Completed))
                    });
                }
                DestinationAction::End => {
                    drop((operations, unit_tasks));
                    drop(tasks);
                    owner.send(OwnerRequest::UnitsReturned);
                    let session = destination.session;
                    session.attempt_ended(MigrationEventKind::AttemptEnded);
                    resume.take().expect("the client waits").complete(Ok(()));
                    session.close().await;
                    return;
                }
                DestinationAction::EndWorker => {
                    tasks.end();
                    let ended = CancelContext::new()
                        .with_timeout(UNITS_TIMEOUT)
                        .until_cancelled(unit_tasks.ended())
                        .await;
                    if ended.is_err() {
                        tracing::error!("a state unit does not answer any more");
                    }
                    session.attempt_ended(MigrationEventKind::WorkerEnds {
                        processors_ran: tasks.processors_ran(),
                    });
                    let error = destination.error.get();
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
    Event(DestinationEvent),
}

struct DestinationIo {
    session: Session,
    timeline: Timeline,
    clocks: Mutex<ClockComparison>,
    guest_memory: GuestMemory,
    description: VmDescription,
    ram: Vec<MemoryRange>,
    verify_pages: bool,
    /// The message types that both nodes know, after the negotiation.
    message_types: Mutex<Option<MessageSet>>,
    reply: Mutex<Option<ProtocolReply>>,
    comparison: Mutex<Comparison>,
    /// The position of each unit of the source in the units of this node.
    positions: Mutex<Vec<usize>>,
    channels: Mutex<Option<DataChannels>>,
    /// What the source said about the VM when it was ready.
    handover: Mutex<OwnershipTransferReady>,
    blackout: Mutex<Option<BlackoutTime>>,
    error: FirstError,
}

impl DestinationIo {
    /// A failure of a transfer step after the end of the transfer is late. It is
    /// not the reason if the VM cannot run.
    fn transfer_failed(&self, result: Option<Outcome>, error: MigrationError) -> DestinationEvent {
        if result.is_none() {
            self.error.record(error);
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
        self.session
            .event(MigrationEventKind::TransferEnded(result));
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
                let comparison = description.compare(&self.description);
                let positions = description.match_units(&self.description);
                let equal = comparison.differences.is_empty() && positions.is_some();
                *self.positions.lock() = positions.unwrap_or_default();
                let error = (!equal).then(|| different_vms(comparison.clone()));
                *self.comparison.lock() = comparison;
                (FromSource::Description { equal }, error)
            }
            ControlMessage::Selection(Selection { features, channels }) => {
                let supported = &self.comparison.lock().optional_features;
                if let Some(feature) = features.iter().find(|&f| !supported.contains(f)) {
                    return invalid(format!("the feature {feature} is not supported"));
                }
                if channels != data_channels(self.description.units.len()) {
                    return invalid(format!("{} channels do not match", channels.len()));
                }
                (FromSource::Selection, None)
            }
            ControlMessage::OwnershipTransferReady(handover) => {
                let running = handover.running;
                *self.handover.lock() = handover;
                (FromSource::OwnershipTransferReady { running }, None)
            }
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
            ToSource::AllPagesPresent => unreachable!("no page is missing"),
            ToSource::BlackoutEnded => ControlMessage::BlackoutEnded(DestinationBlackoutEnded {
                time: *self.blackout.lock(),
            }),
        }
    }

    async fn open_channels(&self) -> Result<Completed, MigrationError> {
        let channels = self.session.open_data(self.description.units.len()).await?;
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
