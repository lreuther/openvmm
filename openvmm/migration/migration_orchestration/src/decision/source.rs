// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The decisions of the source.

use super::Outcome;
use super::Participants;
use crate::transfer::units::UnitStep;

/// A message of the destination. The driver keeps its content.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum FromDestination {
    /// Both nodes know all required message types, or not.
    Reply { complete: bool },
    /// Both nodes have the same VM, or not.
    Comparison { equal: bool },
    /// The destination has restored the VM.
    RestoreComplete,
    /// The VM runs on the destination.
    BlackoutEnded,
    /// The destination has restored the VM, and all missing pages have arrived.
    AllPagesPresent,
}

/// How long the blackout would take if the VM stopped now.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Estimate {
    /// The target is reached.
    Fits,
    /// The target is reached. But the policy requires that the VM runs on the destination
    /// before all of its memory has arrived.
    FitsPostCopy,
    /// Above the target.
    Above,
    /// Above the target. But the VM can run on the destination before all of its memory
    /// has arrived, and the policy allows this after the last pass.
    PostCopy,
    /// So long that the policy wants to end the attempt after the last pass.
    TooLong,
}

/// A message to the destination. The driver adds its content.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum ToDestination {
    Description,
    Selection,
    OwnershipTransferReady,
    /// Only the destination knows whether the VM can already run there.
    CancellationRequest,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum SourceEvent {
    /// A valid message. The state must expect it, see [`Source::expects`].
    Peer(FromDestination),
    ChannelsOpen,
    /// A pass has visited all memory while the VM runs, and the destination has written
    /// what it sent.
    PassDone {
        estimate: Estimate,
        /// The policy does not allow another pass.
        limit: bool,
    },
    /// The result of [`SourceAction::Estimate`].
    Estimated(Estimate),
    /// All units and resources have done what is possible before the blackout.
    Prepared,
    /// The task of a unit or a resource did a step.
    Unit(UnitStep),
    /// No operation of the transfer is in progress any more, and all resources are open
    /// on this node.
    ResourcesReopened,
    /// A resource cannot be opened again. All resources are closed.
    ReopenFailed,
    /// A unit did not start again. All units are stopped, and the VM is lost.
    ReturnFailed,
    /// The guest did not change its power state before the VM stopped.
    NoGuestEvent,
    /// The list of the missing pages is sent, and all other memory. The missing pages
    /// follow.
    MapSent,
    /// The guest changed its power state.
    Halted,
    /// The client wants to run the VM on this node, see
    /// [`Source::accepts_resume`].
    Resume,
    Cancelled,
    /// Any operation failed, the other node aborted, or the connection is lost.
    Failed,
    /// As `Failed`. The other node said that the VM ran there, and is lost.
    PagesLost,
    /// The VM ends, because a client wants this.
    VmGone,
    /// The attempt left nothing behind.
    CleanedUp,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum SourceAction {
    Send(ToDestination),
    OpenChannels,
    /// Track all changes of the memory. If `passes` is set, start the first pass as
    /// soon as this has started.
    StartTracking {
        passes: bool,
    },
    /// Send the memory that has changed, while the VM runs. Between two passes,
    /// the destination must write everything.
    StartPass {
        /// The VM can only stop when the units are prepared, so do not hurry.
        paced: bool,
    },
    /// Find out how long the blackout would take now. The last pass was some time ago, and
    /// there is no other one.
    Estimate,
    /// Prepare the units for the blackout.
    Prepare,
    /// The policy ends the attempt, because the blackout would take too long.
    ReportNotConverged,
    /// The units may stop.
    AllowStop,
    /// Ask the owner of the VM whether the guest changed its power state.
    CheckGuest,
    /// Nothing changes the guest memory any more. Send what has changed.
    SendMemory {
        /// Only send what the restore needs, and a list of the missing pages. Then send
        /// these pages.
        post_copy: bool,
    },
    /// The state of all units is saved, so they may release their resources.
    AllowRelease,
    ReportSetupDone,
    ReportBlackoutStarted,
    ReportOwnershipTransferReady,
    /// The VM can run on the destination while pages are missing.
    ReportPostCopyStarted,
    /// The VM runs on the other node.
    ReportPeerBlackoutEnded,
    /// The units have the state from before the migration.
    ReportBlackoutEnded,
    /// The VM continues on this node. The controller relies only on this.
    ReportReturned,
    /// The VM cannot continue on this node now. The client can try again.
    ReportCannotReturn,
    /// The VM is lost.
    ReportUnusable,
    /// End the transfer, and tell the other node why.
    Abort,
    /// Report the result of the transfer.
    Finish(Outcome),
    /// Wait until no operation of the transfer is in progress any more. Then open all
    /// resources again that are closed. No unit starts before all of them are open.
    ReopenResources,
    /// Return the units to the state from before the migration.
    StartUnits,
    /// Stop all units, because the VM ends.
    StopUnits,
    /// Return the control of the units to the owner.
    ReturnUnits,
    /// End everything that the attempt started. The VM can already run.
    CleanUp,
    /// The attempt is over.
    End,
    /// The attempt is over, and the VM does not exist any more.
    EndWorker,
}

/// What the source waits for from the destination.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum SourceWait {
    Negotiation,
    Comparison,
    Channels,
    /// Starts when everything is sent.
    Restore,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum State {
    /// The offer is sent.
    Protocol,
    /// The description is sent.
    Compare,
    /// The channels open.
    Open,
    /// The VM runs, while the passes send its memory.
    Brownout,
    /// The units stop, save their state, and release their resources. The memory
    /// follows after the last unit has stopped.
    Blackout,
    /// The destination may run the VM. This node never continues it without the
    /// client. The transfer can still be in progress.
    Ready,
    /// The transfer has ended. Only the client decides. This also happens before the
    /// ownership transfer, if this node cannot open its resources again.
    Waiting,
    /// The client continues the VM on this node.
    Returning,
    /// The attempt failed, or the VM ends. The units return.
    Recovering,
    /// The owner controls the units, or the VM is lost. The rest of the attempt ends.
    Cleanup,
    Ended,
}

/// What the units need before they can stop.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Preparation {
    /// This only starts when the blackout would be short enough, because it can
    /// slow down the VM.
    Necessary,
    InProgress,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Source {
    state: State,
    /// The memory is sent while the VM runs.
    passes: bool,
    preparation: Preparation,
    /// There is no other pass.
    limit: bool,
    /// No pass is left, and the units are not prepared yet.
    waits_for_preparation: bool,
    /// The number of all tasks, and of the ones that did each step.
    participants: Participants,
    stopped: usize,
    saved: usize,
    released: usize,
    returned: usize,
    no_guest_event: bool,
    /// The units were allowed to stop.
    blackout: bool,
    /// Some of the memory follows after the blackout. Set at its start.
    post_copy: bool,
    map_sent: bool,
    /// The destination has restored all units.
    restored: bool,
    /// The VM ran on the destination, as far as this node knows.
    ran_on_destination: bool,
    result: Option<Outcome>,
    vm_is_gone: bool,
    /// A unit did not start again.
    is_lost: bool,
}

impl Source {
    /// Returns the core of an attempt whose offer is sent as soon as the nodes
    /// are connected. Without `passes`, the VM stops before its memory is sent.
    pub fn new(participants: Participants, passes: bool, preparation: Preparation) -> Self {
        assert_ne!(participants.units, 0, "each VM has units");
        Self {
            state: State::Protocol,
            passes,
            preparation,
            limit: false,
            waits_for_preparation: false,
            participants,
            stopped: 0,
            saved: 0,
            released: 0,
            returned: 0,
            no_guest_event: false,
            blackout: false,
            post_copy: false,
            map_sent: false,
            restored: false,
            ran_on_destination: false,
            result: None,
            vm_is_gone: false,
            is_lost: false,
        }
    }

    #[cfg(test)]
    pub fn state(&self) -> State {
        self.state
    }

    pub fn waits_for(&self) -> Option<SourceWait> {
        match self.state {
            State::Protocol => Some(SourceWait::Negotiation),
            State::Compare => Some(SourceWait::Comparison),
            State::Open => Some(SourceWait::Channels),
            // The VM can already run on the destination, so a limit must not end the
            // attempt.
            State::Ready if self.post_copy => None,
            State::Ready => Some(SourceWait::Restore),
            State::Brownout
            | State::Blackout
            | State::Waiting
            | State::Returning
            | State::Recovering
            | State::Cleanup
            | State::Ended => None,
        }
    }

    /// Whether the client may continue the VM on this node. Never after the destination has said
    /// that the VM ran there. Without this message, only the client can find out.
    pub fn accepts_resume(&self) -> bool {
        self.state == State::Waiting && !self.ran_on_destination
    }

    /// Whether the VM ran on the destination, as far as this node knows.
    pub fn ran_on_destination(&self) -> bool {
        self.ran_on_destination
    }

    /// Whether the VM can run on the destination before all of its memory has arrived.
    pub fn is_post_copy(&self) -> bool {
        self.post_copy
    }

    /// Whether the VM can run on the destination, which still needs the memory of this node.
    /// The destination then decides about a cancellation, and the VM must stay here.
    pub fn is_needed(&self) -> bool {
        self.state == State::Ready && self.post_copy
    }

    /// Whether the destination may send `message` now. Everything else is a
    /// violation of the protocol, and must become [`SourceEvent::Failed`].
    pub fn expects(&self, message: FromDestination) -> bool {
        match message {
            FromDestination::Reply { .. } => self.state == State::Protocol,
            FromDestination::Comparison { .. } => self.state == State::Compare,
            FromDestination::RestoreComplete => self.state == State::Ready && !self.restored,
            FromDestination::AllPagesPresent => {
                self.state == State::Ready && self.post_copy && self.restored
            }
            // Only if a client runs the VM on both nodes, the message can arrive
            // after the state `Waiting`.
            FromDestination::BlackoutEnded => match self.state {
                State::Ready => self.post_copy && self.restored,
                State::Waiting | State::Returning | State::Recovering | State::Cleanup => true,
                _ => false,
            },
        }
    }

    pub fn handle(&mut self, event: SourceEvent) -> Vec<SourceAction> {
        use SourceAction as Action;
        use SourceEvent as Event;
        self.vm_is_gone |= event == Event::VmGone;
        let recover = || {
            let actions = vec![Action::Abort, Action::ReopenResources];
            (State::Recovering, actions)
        };
        let (state, actions) = match (self.state, event) {
            (State::Protocol, Event::Peer(FromDestination::Reply { complete: true })) => (
                State::Compare,
                vec![Action::Send(ToDestination::Description)],
            ),
            (State::Protocol, Event::Peer(FromDestination::Reply { complete: false })) => recover(),
            (State::Compare, Event::Peer(FromDestination::Comparison { equal: true })) => (
                State::Open,
                vec![Action::Send(ToDestination::Selection), Action::OpenChannels],
            ),
            (State::Compare, Event::Peer(FromDestination::Comparison { equal: false })) => {
                recover()
            }
            (State::Open, Event::ChannelsOpen) => {
                let passes = self.passes;
                let mut actions = vec![Action::ReportSetupDone, Action::StartTracking { passes }];
                let state = if passes {
                    State::Brownout
                } else if self.preparation == Preparation::Done {
                    self.stop(&mut actions)
                } else {
                    self.prepare(&mut actions);
                    State::Brownout
                };
                (state, actions)
            }
            (State::Brownout, Event::PassDone { estimate, limit }) => {
                self.limit |= limit;
                return self.decide(estimate);
            }
            (State::Brownout, Event::Estimated(estimate)) => return self.decide(estimate),
            (State::Brownout, Event::Prepared) => {
                self.preparation = Preparation::Done;
                let mut actions = Vec::new();
                let state = if !self.passes {
                    self.stop(&mut actions)
                } else {
                    if std::mem::take(&mut self.waits_for_preparation) {
                        actions.push(Action::Estimate);
                    }
                    // Otherwise, the end of the running pass decides.
                    State::Brownout
                };
                (state, actions)
            }
            (
                State::Blackout,
                Event::Unit(UnitStep::Stopped | UnitStep::Saved | UnitStep::Released)
                | Event::NoGuestEvent
                | Event::MapSent,
            ) => self.blackout_event(event),
            (
                State::Protocol
                | State::Compare
                | State::Open
                | State::Brownout
                | State::Blackout,
                Event::Halted | Event::Cancelled | Event::Failed | Event::PagesLost,
            ) => recover(),

            // The handover. From here on, the destination could run the VM.
            (State::Ready, Event::Peer(FromDestination::RestoreComplete)) => {
                self.restored = true;
                match self.post_copy {
                    true => return Vec::new(),
                    false => (State::Waiting, vec![self.finish(Outcome::Succeeded)]),
                }
            }
            (State::Ready, Event::Peer(FromDestination::BlackoutEnded)) => {
                self.ran_on_destination = true;
                (State::Ready, vec![Action::ReportPeerBlackoutEnded])
            }
            (State::Ready, Event::Peer(FromDestination::AllPagesPresent)) => {
                (State::Waiting, vec![self.finish(Outcome::Succeeded)])
            }
            (State::Ready, Event::Cancelled) if self.is_needed() => (
                State::Ready,
                vec![Action::Send(ToDestination::CancellationRequest)],
            ),
            (State::Ready, Event::Cancelled | Event::Failed | Event::PagesLost) => {
                self.ran_on_destination |= event == Event::PagesLost;
                (State::Waiting, vec![Action::Abort, self.fail()])
            }
            (State::Waiting, Event::Peer(FromDestination::BlackoutEnded)) => {
                self.ran_on_destination = true;
                (State::Waiting, vec![Action::ReportPeerBlackoutEnded])
            }
            (State::Waiting, Event::Resume) => {
                (State::Returning, vec![Action::ReopenResources])
            }

            (
                State::Returning | State::Recovering,
                Event::ResourcesReopened | Event::ReopenFailed,
            ) if self.vm_is_gone => (State::Recovering, vec![Action::StopUnits]),
            (State::Returning | State::Recovering, Event::ResourcesReopened) => {
                (self.state, vec![Action::StartUnits])
            }
            // No node can run the VM. The client can repair the resource, and try again.
            (State::Returning | State::Recovering, Event::ReopenFailed) => {
                let mut actions = vec![Action::ReportCannotReturn];
                if self.result.is_none() {
                    actions.push(self.finish(Outcome::Failed));
                }
                (State::Waiting, actions)
            }
            (State::Returning | State::Recovering, Event::ReturnFailed) => {
                self.is_lost = true;
                let mut actions = vec![Action::ReportUnusable];
                if self.result.is_none() {
                    actions.push(self.finish(Outcome::Failed));
                }
                actions.push(Action::CleanUp);
                (State::Cleanup, actions)
            }

            (State::Returning, Event::Unit(UnitStep::Returned)) => {
                self.returned += 1;
                if self.returned != self.participants.units {
                    return Vec::new();
                }
                let actions = vec![
                    Action::ReturnUnits,
                    Action::ReportBlackoutEnded,
                    Action::ReportReturned,
                    Action::CleanUp,
                ];
                (State::Cleanup, actions)
            }
            (State::Recovering, Event::Unit(UnitStep::Returned)) => {
                self.returned += 1;
                if self.returned != self.participants.units {
                    return Vec::new();
                }
                let mut actions = vec![Action::ReturnUnits];
                if !self.vm_is_gone {
                    if self.blackout {
                        actions.push(Action::ReportBlackoutEnded);
                    }
                    actions.push(Action::ReportReturned);
                }
                if self.result.is_none() {
                    actions.push(self.finish(Outcome::Failed));
                }
                actions.push(Action::CleanUp);
                (State::Cleanup, actions)
            }
            (State::Cleanup, Event::CleanedUp) => {
                let end = match self.is_lost {
                    true => Action::EndWorker,
                    false => Action::End,
                };
                (State::Ended, vec![end])
            }

            // The VM can end in each state.
            (
                State::Protocol
                | State::Compare
                | State::Open
                | State::Brownout
                | State::Blackout,
                Event::VmGone,
            ) => (
                State::Recovering,
                vec![Action::Abort, Action::StopUnits],
            ),
            (State::Ready, Event::VmGone) => (
                State::Recovering,
                vec![Action::Abort, self.fail(), Action::StopUnits],
            ),
            (State::Waiting, Event::VmGone) => (State::Recovering, vec![Action::StopUnits]),
            (State::Returning | State::Recovering | State::Cleanup, Event::VmGone) => {
                return Vec::new();
            }

            // Late events have no effect. The attempt has already changed its
            // direction, or its result is final.
            (
                State::Recovering | State::Returning | State::Cleanup | State::Waiting,
                Event::Failed | Event::PagesLost | Event::Cancelled,
            )
            // The owner of the VM handles this as soon as it controls the units.
            | (State::Recovering | State::Returning | State::Cleanup, Event::Halted)
            | (
                State::Recovering | State::Cleanup,
                Event::ChannelsOpen
                | Event::PassDone { .. }
                | Event::Estimated(_)
                | Event::Prepared
                | Event::NoGuestEvent
                | Event::MapSent,
            )
            | (
                State::Recovering,
                Event::Unit(UnitStep::Stopped | UnitStep::Saved | UnitStep::Released),
            )
            | (
                State::Returning | State::Recovering | State::Cleanup,
                Event::Peer(FromDestination::BlackoutEnded),
            ) => return Vec::new(),
            (state, event) => panic!("unexpected {event:?} in {state:?}"),
        };
        self.state = state;
        actions
    }

    /// Decides what follows a complete pass, or an estimate after the last one.
    fn decide(&mut self, estimate: Estimate) -> Vec<SourceAction> {
        let mut actions = Vec::new();
        let fits = matches!(estimate, Estimate::Fits | Estimate::FitsPostCopy);
        self.state = if !fits && !self.limit {
            actions.push(SourceAction::StartPass { paced: false });
            State::Brownout
        } else if estimate == Estimate::TooLong {
            actions.extend([
                SourceAction::ReportNotConverged,
                SourceAction::Abort,
                SourceAction::ReopenResources,
            ]);
            State::Recovering
        } else if self.preparation == Preparation::Done {
            self.post_copy = matches!(estimate, Estimate::PostCopy | Estimate::FitsPostCopy);
            self.stop(&mut actions)
        } else {
            self.prepare(&mut actions);
            self.waits_for_preparation = self.limit;
            if !self.limit {
                actions.push(SourceAction::StartPass { paced: true });
            }
            State::Brownout
        };
        actions
    }

    fn prepare(&mut self, actions: &mut Vec<SourceAction>) {
        if self.preparation == Preparation::Necessary {
            self.preparation = Preparation::InProgress;
            actions.push(SourceAction::Prepare);
        }
    }

    /// Starts the blackout.
    fn stop(&mut self, actions: &mut Vec<SourceAction>) -> State {
        self.blackout = true;
        actions.extend([SourceAction::ReportBlackoutStarted, SourceAction::AllowStop]);
        State::Blackout
    }

    fn finish(&mut self, outcome: Outcome) -> SourceAction {
        assert_eq!(self.result, None, "the result is final");
        self.result = Some(outcome);
        SourceAction::Finish(outcome)
    }

    /// The transfer failed after the ownership transfer.
    fn fail(&mut self) -> SourceAction {
        self.finish(match self.ran_on_destination {
            true => Outcome::Lost,
            false => Outcome::Failed,
        })
    }

    /// Whether the state of all units is saved, and the guest did not halt. The
    /// destination also knows which pages are missing.
    fn state_saved(&self) -> bool {
        self.saved == self.participants.units
            && self.no_guest_event
            && (self.map_sent || !self.post_copy)
    }

    fn blackout_event(&mut self, event: SourceEvent) -> (State, Vec<SourceAction>) {
        let mut actions = Vec::new();
        let was_saved = self.state_saved();
        match event {
            SourceEvent::Unit(UnitStep::Stopped) => {
                self.stopped += 1;
                if self.stopped == self.participants.units {
                    actions.push(SourceAction::CheckGuest);
                }
            }
            SourceEvent::Unit(UnitStep::Saved) => self.saved += 1,
            SourceEvent::Unit(UnitStep::Released) => self.released += 1,
            SourceEvent::NoGuestEvent => {
                self.no_guest_event = true;
                let post_copy = self.post_copy;
                actions.push(SourceAction::SendMemory { post_copy });
            }
            SourceEvent::MapSent => {
                self.map_sent = true;
                actions.push(SourceAction::ReportPostCopyStarted);
            }
            event => unreachable!("{event:?}"),
        }
        if self.state_saved() && !was_saved {
            actions.push(SourceAction::AllowRelease);
        }
        if self.released == self.participants.count() {
            actions.push(SourceAction::ReportOwnershipTransferReady);
            actions.push(SourceAction::Send(ToDestination::OwnershipTransferReady));
            return (State::Ready, actions);
        }
        (State::Blackout, actions)
    }
}
