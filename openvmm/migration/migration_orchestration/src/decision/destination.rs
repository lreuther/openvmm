// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The decisions of the destination.

use super::Outcome;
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
}

/// A message to the source. The driver adds its content.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum ToSource {
    Reply,
    Comparison,
    RestoreComplete,
    BlackoutEnded,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum DestinationEvent {
    /// A valid message. The state must expect it, see [`Destination::expects`].
    Peer(FromSource),
    ChannelsOpen,
    /// The memory is complete.
    MemoryComplete,
    /// The task of a unit did a step.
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
    /// A unit could not be restored, attached, or started.
    UnitFailed,
    /// An operation of a unit needs more time than its limit.
    UnitTimeout,
    /// The VM ends, because a client wants this.
    VmGone,
    /// The other node knows that the VM runs, or needs too much time.
    Completed,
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
    ReportBlackoutEnded,
    /// End the transfer, and tell the other node why.
    Abort,
    /// Report the result of the transfer.
    Finish(Outcome),
    /// Wait until the other node has all messages, but not for long.
    Complete,
    /// Give the units to the owner, answer the client, and end the attempt.
    End,
    /// The VM cannot run here. Stop the units that were started, tell the
    /// controller whether a processor ran, and end the worker.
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
    /// The units start. Only from here on, a processor can run.
    Running,
    Ended,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Destination {
    state: State,
    /// The number of all units, and of the ones that did each step.
    units: usize,
    restored: usize,
    attached: usize,
    started: usize,
    memory_complete: bool,
    /// Whether the VM ran before, after the source is ready.
    source_ready: Option<bool>,
    resumed: bool,
    result: Option<Outcome>,
}

impl Destination {
    pub fn new(units: usize) -> Self {
        assert_ne!(units, 0, "each VM has units");
        Self {
            state: State::Protocol,
            units,
            restored: 0,
            attached: 0,
            started: 0,
            memory_complete: false,
            source_ready: None,
            resumed: false,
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
            State::Transfer if self.result.is_none() => Some(DestinationWait::Content),
            State::Transfer | State::Running | State::Ended => None,
        }
    }

    /// Whether the source has given up the VM.
    pub fn source_is_ready(&self) -> bool {
        self.source_ready.is_some()
    }

    /// Whether the client may run the VM on this node. It does not have to wait
    /// for the end of the transfer.
    pub fn accepts_resume(&self) -> bool {
        !self.resumed && !matches!(self.state, State::Running | State::Ended)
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
            (State::Transfer, Event::MemoryComplete) => {
                self.memory_complete = true;
                let mut actions = vec![Action::AllowRestore];
                actions.extend(self.check());
                (State::Transfer, actions)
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
                    _ if self.attached != self.units => (State::Transfer, Vec::new()),
                    Some(true) => (State::Transfer, vec![Action::ReportProcessorsCanStart]),
                    // No unit starts.
                    Some(false) => (
                        State::Running,
                        vec![
                            Action::AllowStart,
                            Action::ReportBlackoutEnded,
                            Action::Complete,
                        ],
                    ),
                    None => unreachable!("the units wait for the source"),
                }
            }
            // If the worker terminates from here on, the controller assumes that
            // the VM ran.
            (State::Transfer, Event::Acknowledged) => (State::Running, vec![Action::AllowStart]),
            (State::Running, Event::Unit(UnitStep::Started)) => {
                self.started += 1;
                if self.started != self.units {
                    return Vec::new();
                }
                let actions = vec![
                    Action::ReportBlackoutEnded,
                    Action::Send(ToSource::BlackoutEnded),
                    Action::Complete,
                ];
                (State::Running, actions)
            }
            (State::Running, Event::Completed) => (State::Ended, vec![Action::End]),

            (
                State::Protocol | State::Compare | State::Select | State::Open | State::Transfer,
                Event::Cancelled
                | Event::Failed
                | Event::UnitFailed
                | Event::UnitTimeout
                | Event::VmGone,
            ) if !succeeded => (
                State::Ended,
                vec![
                    Action::Abort,
                    self.finish(Outcome::Failed),
                    Action::EndWorker,
                ],
            ),
            // The transfer stays a success, but the VM cannot run here.
            (State::Transfer, Event::UnitFailed | Event::UnitTimeout | Event::VmGone)
            | (State::Running, Event::UnitFailed | Event::VmGone) => {
                (State::Ended, vec![Action::EndWorker])
            }
            // The result is final, so these events are late or have no meaning.
            // Ending the worker would lose the VM.
            (State::Transfer | State::Running, Event::Cancelled | Event::Failed)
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

    /// The transfer succeeds when the memory is complete, all units are
    /// restored, and the source is ready.
    fn check(&mut self) -> Vec<DestinationAction> {
        let complete = self.memory_complete && self.restored == self.units;
        if !complete || self.source_ready.is_none() || self.result.is_some() {
            return Vec::new();
        }
        vec![
            DestinationAction::Send(ToSource::RestoreComplete),
            self.finish(Outcome::Succeeded),
        ]
    }
}
