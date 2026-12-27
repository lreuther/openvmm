// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The decisions of the destination.

use super::Outcome;
use super::Participants;
use crate::transfer::units::UnitStep;

/// A message of the source. The driver keeps its content.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum FromSource {
    /// Both nodes know all required message types, or not.
    Offer {
        complete: bool,
    },
    /// Both nodes have the same VM, or not.
    Description {
        equal: bool,
    },
    Selection,
    /// The source has released the VM.
    OwnershipTransferReady {
        /// Whether the VM ran before the migration.
        running: bool,
    },
    /// A client cancelled the migration on the source after the ownership transfer.
    /// Only this node knows whether the VM can already run.
    CancellationRequest,
}

/// A message to the source. The driver adds its content.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum ToSource {
    Reply,
    Comparison,
    /// All units are restored. Without missing pages, the transfer has ended.
    RestoreComplete,
    BlackoutEnded,
    /// The missing pages have arrived, so the transfer has ended.
    AllPagesPresent,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum DestinationEvent {
    /// A valid message. The state must expect it, see [`Destination::expects`].
    Peer(FromSource),
    ChannelsOpen,
    /// The memory is complete, except for the pages that are known to be missing. They
    /// follow, and an access to one of them waits for it.
    MapComplete,
    /// The memory is complete.
    MemoryComplete,
    /// The task of a unit or a resource did a step.
    Unit(UnitStep),
    /// The controller knows that the processors can start.
    Acknowledged,
    /// The client wants to run the VM on this node, see
    /// [`Destination::accepts_resume`].
    Resume,
    Cancelled,
    /// A step of the transfer failed, the other node aborted, or the connection
    /// is lost. This can be reported late.
    Failed,
    /// A unit could not be restored or started, or a resource could not be opened.
    UnitFailed,
    /// An operation of a unit needs more time than its limit.
    UnitTimeout,
    /// The VM ends, because a client wants this.
    VmGone,
    /// The other node knows that the VM runs, or needs too much time.
    Completed,
    /// All units have stopped, and all resources are closed.
    Closed,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum DestinationAction {
    Send(ToSource),
    OpenChannels,
    /// Start the tasks of the units, and receive the memory.
    Receive,
    /// The units may use the guest memory.
    AllowRestore,
    /// The source does not use the resources of the VM any more.
    SourceIsReady,
    /// The client wants to run the VM here, so the units may open resources.
    AllowAttach,
    /// Tell the controller that the processors can start, and wait for its
    /// acknowledgement.
    ReportProcessorsCanStart,
    /// The units may start, if the VM ran before.
    AllowStart,
    ReportSetupDone,
    ReportOwnershipTransferReady,
    /// The VM can run while pages are missing.
    ReportPostCopyStarted,
    ReportBlackoutEnded,
    /// End the transfer, and tell the other node why.
    Abort,
    /// The missing pages will never arrive. Let all accesses to them fail, so that no
    /// unit waits any more.
    GiveUp,
    /// Report the result of the transfer.
    Finish(Outcome),
    /// Wait until the other node has all messages, but not for long.
    Complete,
    /// Give the units to the owner, answer the client, and end the attempt.
    End,
    /// The VM cannot run here. Stop the units that were started, and then close all
    /// resources. The other node must not use them before that.
    Close,
    /// Tell the controller whether a processor ran, and end the worker.
    EndWorker,
}

/// What the destination waits for from the source.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum DestinationWait {
    Negotiation,
    Comparison,
    Channels,
    /// Starts again with each content.
    Content,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum State {
    /// Waits for the offer.
    Protocol,
    /// Waits for the description.
    Compare,
    /// Waits for the selection.
    Select,
    /// The channels open.
    Open,
    /// The content arrives, and the units are restored and attached. The
    /// transfer ends in this state.
    Transfer,
    /// The units start. Only from here on, a processor can run. If pages are missing,
    /// the transfer ends in this state.
    Running,
    /// The VM cannot run here. The units stop, and the resources are closed. Only then,
    /// the client learns of the failure.
    Closing,
    Ended,
}

/// How much of the memory has arrived.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Memory {
    /// Nobody can use it.
    Incomplete,
    /// Everybody can use it, and waits at the missing pages.
    PagesMissing,
    Complete,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Destination {
    state: State,
    /// The number of all tasks, and of the ones that did each step.
    participants: Participants,
    restored: usize,
    attached: usize,
    started: usize,
    memory: Memory,
    /// Some of the memory follows after the restore.
    post_copy: bool,
    /// Whether the VM ran before, after the source is ready.
    source_ready: Option<bool>,
    resumed: bool,
    /// The source knows that all units are restored.
    restore_reported: bool,
    /// The controller knows that the processors can start, or will know it.
    processors_can_start: bool,
    blackout_ended: bool,
    result: Option<Outcome>,
}

impl Destination {
    pub fn new(participants: Participants) -> Self {
        assert_ne!(participants.units, 0, "each VM has units");
        Self {
            state: State::Protocol,
            participants,
            restored: 0,
            attached: 0,
            started: 0,
            memory: Memory::Incomplete,
            post_copy: false,
            source_ready: None,
            resumed: false,
            restore_reported: false,
            processors_can_start: false,
            blackout_ended: false,
            result: None,
        }
    }

    #[cfg(test)]
    pub fn state(&self) -> State {
        self.state
    }

    pub fn result(&self) -> Option<Outcome> {
        self.result
    }

    pub fn waits_for(&self) -> Option<DestinationWait> {
        match self.state {
            State::Protocol => Some(DestinationWait::Negotiation),
            State::Compare | State::Select => Some(DestinationWait::Comparison),
            State::Open => Some(DestinationWait::Channels),
            // A limit must not end the attempt when the VM can run here.
            State::Transfer if self.waits_for_pages() => None,
            State::Transfer if self.result.is_none() => Some(DestinationWait::Content),
            State::Transfer | State::Running | State::Closing | State::Ended => None,
        }
    }

    /// Whether the source has given up the VM, while pages are missing.
    fn waits_for_pages(&self) -> bool {
        self.memory == Memory::PagesMissing && self.source_is_ready()
    }

    /// Whether an operation of a unit that takes long is not a failure, because it can
    /// wait for a missing page.
    pub fn ignores_unit_limits(&self) -> bool {
        self.waits_for_pages()
    }

    /// Whether the VM can run on this node, and the transfer has not ended.
    pub fn runs_before_the_end(&self) -> bool {
        self.state == State::Running && self.result.is_none()
    }

    /// Whether the units can use the memory only when it is complete.
    pub fn expects_complete_memory(&self) -> bool {
        self.memory == Memory::Incomplete
    }

    /// Whether a cancellation can still end the attempt.
    pub fn accepts_cancellation(&self) -> bool {
        self.result.is_none() && !self.processors_can_start && self.state != State::Closing
    }

    /// Whether the source has given up the VM.
    pub fn source_is_ready(&self) -> bool {
        self.source_ready.is_some()
    }

    /// Whether the client may run the VM on this node. It does not have to wait
    /// for the end of the transfer.
    pub fn accepts_resume(&self) -> bool {
        !self.resumed && !matches!(self.state, State::Running | State::Closing | State::Ended)
    }

    /// Whether the attempt has failed, but not ended.
    pub fn is_closing(&self) -> bool {
        self.state == State::Closing
    }

    /// Whether the source may send `message` now. Everything else is a violation
    /// of the protocol, and must become [`DestinationEvent::Failed`].
    pub fn expects(&self, message: FromSource) -> bool {
        match message {
            FromSource::Offer { .. } => self.state == State::Protocol,
            FromSource::Description { .. } => self.state == State::Compare,
            FromSource::Selection => self.state == State::Select,
            // The channels do not open at the same time on both nodes. A small VM
            // can be ready before this node has processed that they are open.
            FromSource::OwnershipTransferReady { .. } => {
                matches!(self.state, State::Open | State::Transfer) && self.source_ready.is_none()
            }
            // This can be too late.
            FromSource::CancellationRequest => self.source_is_ready(),
        }
    }

    pub fn handle(&mut self, event: DestinationEvent) -> Vec<DestinationAction> {
        use DestinationAction as Action;
        use DestinationEvent as Event;
        let succeeded = self.result == Some(Outcome::Succeeded);
        let (state, actions) = match (self.state, event) {
            (State::Protocol, Event::Peer(FromSource::Offer { complete })) => {
                let mut actions = vec![Action::Send(ToSource::Reply)];
                if complete {
                    (State::Compare, actions)
                } else {
                    actions.extend([self.finish(Outcome::Failed), Action::EndWorker]);
                    (State::Ended, actions)
                }
            }
            (State::Compare, Event::Peer(FromSource::Description { equal })) => {
                let mut actions = vec![Action::Send(ToSource::Comparison)];
                if equal {
                    (State::Select, actions)
                } else {
                    actions.extend([self.finish(Outcome::Failed), Action::EndWorker]);
                    (State::Ended, actions)
                }
            }
            (State::Select, Event::Peer(FromSource::Selection)) => {
                (State::Open, vec![Action::OpenChannels])
            }
            (State::Open, Event::ChannelsOpen) => (
                State::Transfer,
                vec![Action::ReportSetupDone, Action::Receive],
            ),
            (
                State::Open | State::Transfer,
                Event::Peer(FromSource::OwnershipTransferReady { running }),
            ) => {
                self.source_ready = Some(running);
                let mut actions = vec![Action::ReportOwnershipTransferReady, Action::SourceIsReady];
                actions.extend(self.check());
                (self.state, actions)
            }
            (State::Transfer, Event::MapComplete) => {
                self.memory = Memory::PagesMissing;
                self.post_copy = true;
                let mut actions = vec![Action::ReportPostCopyStarted, Action::AllowRestore];
                actions.extend(self.check());
                (State::Transfer, actions)
            }
            (State::Transfer | State::Running, Event::MemoryComplete) => {
                let mut actions = Vec::new();
                if self.memory == Memory::Incomplete {
                    actions.push(Action::AllowRestore);
                }
                self.memory = Memory::Complete;
                actions.extend(self.check());
                (self.state, actions)
            }
            (State::Transfer, Event::Unit(UnitStep::Restored)) => {
                self.restored += 1;
                (State::Transfer, self.check())
            }
            (
                State::Protocol | State::Compare | State::Select | State::Open | State::Transfer,
                Event::Resume,
            ) => {
                self.resumed = true;
                (self.state, vec![Action::AllowAttach])
            }
            (State::Transfer, Event::Unit(UnitStep::Attached)) => {
                self.attached += 1;
                match self.source_ready {
                    _ if self.attached != self.participants.count() => {
                        (State::Transfer, Vec::new())
                    }
                    Some(true) => {
                        self.processors_can_start = true;
                        (State::Transfer, vec![Action::ReportProcessorsCanStart])
                    }
                    // No unit starts.
                    Some(false) => {
                        let mut actions = vec![Action::AllowStart, Action::ReportBlackoutEnded];
                        self.end_blackout(&mut actions);
                        (State::Running, actions)
                    }
                    None => unreachable!("the units wait for the source"),
                }
            }
            // If the worker terminates from here on, the controller assumes that
            // the VM ran.
            (State::Transfer, Event::Acknowledged) => (State::Running, vec![Action::AllowStart]),
            (State::Running, Event::Unit(UnitStep::Started)) => {
                self.started += 1;
                if self.started != self.participants.units {
                    return Vec::new();
                }
                let mut actions = vec![
                    Action::ReportBlackoutEnded,
                    Action::Send(ToSource::BlackoutEnded),
                ];
                self.end_blackout(&mut actions);
                (State::Running, actions)
            }
            (State::Running, Event::Completed) => (State::Ended, vec![Action::End]),

            // The controller thinks that the VM runs here, so a cancellation is too late.
            (
                State::Transfer | State::Running,
                Event::Cancelled | Event::Peer(FromSource::CancellationRequest),
            ) if self.processors_can_start => return Vec::new(),
            // The unit can wait for a missing page.
            (State::Transfer, Event::UnitTimeout) if self.waits_for_pages() => return Vec::new(),
            (
                State::Protocol | State::Compare | State::Select | State::Open | State::Transfer,
                Event::Cancelled
                | Event::Peer(FromSource::CancellationRequest)
                | Event::Failed
                | Event::UnitFailed
                | Event::UnitTimeout
                | Event::VmGone,
            ) if !succeeded => (State::Closing, self.fail()),
            // The driver knows whether a processor ran. If not, the VM can continue on the
            // source.
            (State::Running, Event::Failed | Event::UnitFailed | Event::VmGone) if !succeeded => {
                (State::Closing, self.fail())
            }
            // The transfer stays a success, but the VM cannot run here.
            (State::Transfer, Event::UnitFailed | Event::UnitTimeout | Event::VmGone)
            | (State::Running, Event::UnitFailed | Event::VmGone) => {
                (State::Closing, vec![Action::Close])
            }
            (State::Closing, Event::Closed) => {
                let mut actions = Vec::new();
                if self.result.is_none() {
                    actions.push(self.finish(Outcome::Failed));
                }
                actions.push(Action::EndWorker);
                (State::Ended, actions)
            }
            // The attempt has already failed.
            (State::Closing, _) => return Vec::new(),
            // The result is final, so these events are late or have no meaning.
            // Ending the worker would lose the VM.
            (
                State::Transfer | State::Running,
                Event::Cancelled | Event::Peer(FromSource::CancellationRequest) | Event::Failed,
            )
            | (State::Running, Event::UnitTimeout) => return Vec::new(),
            (state, event) => panic!("unexpected {event:?} in {state:?}"),
        };
        self.state = state;
        actions
    }

    fn finish(&mut self, outcome: Outcome) -> DestinationAction {
        assert_eq!(self.result, None, "the result is final");
        self.result = Some(outcome);
        DestinationAction::Finish(outcome)
    }

    /// Ends the transfer without a success.
    fn fail(&mut self) -> Vec<DestinationAction> {
        let mut actions = vec![DestinationAction::Abort];
        // Otherwise, a unit could wait forever.
        if self.memory == Memory::PagesMissing {
            actions.push(DestinationAction::GiveUp);
        }
        actions.push(DestinationAction::Close);
        actions
    }

    /// The transfer succeeds when the memory is complete, all units are
    /// restored, and the source is ready.
    fn check(&mut self) -> Vec<DestinationAction> {
        let mut actions = Vec::new();
        let restored =
            self.memory != Memory::Incomplete && self.restored == self.participants.units;
        if !restored || !self.source_is_ready() {
            return actions;
        }
        if !std::mem::replace(&mut self.restore_reported, true) {
            actions.push(DestinationAction::Send(ToSource::RestoreComplete));
        }
        if self.memory == Memory::Complete && self.result.is_none() {
            if self.post_copy {
                actions.push(DestinationAction::Send(ToSource::AllPagesPresent));
            }
            actions.push(self.finish(Outcome::Succeeded));
            if self.blackout_ended {
                actions.push(DestinationAction::Complete);
            }
        }
        actions
    }

    /// The attempt ends after the blackout and the transfer.
    fn end_blackout(&mut self, actions: &mut Vec<DestinationAction>) {
        self.blackout_ended = true;
        if self.result == Some(Outcome::Succeeded) {
            actions.push(DestinationAction::Complete);
        }
    }
}
