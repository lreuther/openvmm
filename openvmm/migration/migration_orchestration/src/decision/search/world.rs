// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Two nodes, their connection, the controller of the destination, and a client
//! that wants to move the VM.
//!
//! The VM has two units: a device, and the processors, which depend on it. The device can
//! have an external resource, for example a disk. A write is in progress when the VM stops.

use super::Step;
use super::World;
use crate::decision::Outcome;
use crate::decision::Participants;
use crate::decision::destination::Destination;
use crate::decision::destination::DestinationAction;
use crate::decision::destination::DestinationEvent;
use crate::decision::destination::FromSource;
use crate::decision::destination::State as DestinationState;
use crate::decision::destination::ToSource;
use crate::decision::source::Estimate;
use crate::decision::source::FromDestination;
use crate::decision::source::Preparation;
use crate::decision::source::Source;
use crate::decision::source::SourceAction;
use crate::decision::source::SourceEvent;
use crate::decision::source::SourceWait;
use crate::decision::source::State as SourceState;
use crate::decision::source::ToDestination;
use crate::transfer::units::UnitStep;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::hash::Hash;
use std::hash::Hasher;

/// After this number of passes, the limit is reached.
const MAX_PASSES: u8 = 2;

const DEVICE: usize = 0;
const PROCESSORS: usize = 1;
const UNITS: usize = 2;

/// What the nodes find during the setup.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Setup {
    Equal,
    DifferentVms,
    DifferentBuilds,
}

/// A deliberate error, which the search must find.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Mistake {
    /// The source continues the VM by itself after the ownership transfer.
    ContinuesWhenReady,
    /// The destination does not wait until the source is ready.
    AttachesEarly,
    /// The destination does not wait for the client.
    IgnoresClient,
    /// The guest is not asked whether it has halted.
    IgnoresGuest,
    /// The units are restored before the memory is complete.
    RestoresEarly,
    /// The source starts the units before the operations of the transfer have ended.
    UndoesEarly,
    /// The processors start before the controller knows it.
    StartsWithoutAcknowledgement,
    /// The worker does not tell the controller whether the VM ran.
    HidesWhetherTheVmRan,
    /// The client resumes the source although the VM can run on the destination.
    ClientIgnoresTheDestination,
    /// The source ends the attempt while the tracking is on.
    LeavesTheTracking,
    /// The last pass does not wait until the VM has stopped.
    SendsMemoryEarly,
    /// The destination does not notice that pages are missing.
    IgnoresMissingPages,
    /// The accesses to missing pages wait forever after a failure.
    KeepsUnitsWaiting,
    /// The source ends the attempt instead of asking the destination.
    CancelsWithoutAsking,
    /// The attempt ends if the missing pages need too long.
    LimitsTheMissingPages,
    /// The source closes the resource as soon as the units may stop.
    ReleasesEarly,
    /// The source closes the resource while a write is in progress.
    IgnoresOldWrites,
    /// The source starts the units before the resource is open again.
    StartsWithoutResource,
    /// The destination closes the resource before the units have stopped.
    ClosesEarly,
    /// The client learns of a failure while the resource is still open.
    ReportsBeforeClosing,
    /// The source reports that the VM returned, although a unit did not start.
    IgnoresFailedStart,
    /// The destination does not wait until another process has opened the resource.
    DropsTheOpening,
    /// The API decides about the teardown of the source with an old status.
    TeardownWithOldStatus,
}

/// How the source sends the memory.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Transfer {
    /// While the VM is stopped.
    Once,
    /// Also while the VM runs.
    Passes,
    /// As `Passes`, but some of it follows when the VM runs on the destination.
    PostCopy,
}

/// A kind of failure.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Failure {
    Connection,
    /// An operation that does not belong to a unit.
    Transfer,
    Unit,
    /// The resource cannot be opened or closed.
    Resource,
    /// The process of a worker terminates.
    Worker,
}

/// What can happen in addition to a successful migration.
#[derive(Debug, Clone)]
pub struct Limits {
    pub failures: u8,
    /// The kinds of failures that can happen.
    pub kinds: &'static [Failure],
    pub cancellations: u8,
    /// The client removes a VM.
    pub teardowns: u8,
    /// The reports of a worker can be lost if its process terminates.
    pub loses_reports: bool,
    pub paused: bool,
    /// The device has an external resource.
    pub resource: bool,
    /// The client can stop the destination instead of running the VM there.
    pub client_can_stop: bool,
    /// The guest can change its power state.
    pub halts: bool,
    pub memory: Transfer,
    /// The units need a preparation.
    pub preparation: bool,
    /// The policy can end the attempt after a pass.
    pub can_give_up: bool,
}

impl Limits {
    /// Nothing else happens.
    pub const NONE: Self = Self {
        failures: 0,
        kinds: &[
            Failure::Connection,
            Failure::Transfer,
            Failure::Unit,
            Failure::Resource,
            Failure::Worker,
        ],
        cancellations: 0,
        teardowns: 0,
        loses_reports: false,
        paused: false,
        resource: false,
        client_can_stop: false,
        halts: false,
        memory: Transfer::Once,
        preparation: false,
        can_give_up: false,
    };
}

/// A transition of a core: the node, the state, the event, and the new state.
pub type Row = (&'static str, String, String, String);

thread_local! {
    /// All transitions of both cores that can happen.
    static ROWS: RefCell<BTreeSet<Row>> = const { RefCell::new(BTreeSet::new()) };
}

pub fn take_rows() -> BTreeSet<Row> {
    ROWS.take()
}

/// The events of a node that can wait at the same time, in any order.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Waiting {
    ChannelsOpen,
    MapComplete,
    MemoryComplete,
    NoGuestEvent,
    MapSent,
    /// The answer of the owner of the VM.
    GuestHalted,
    Halted,
    Resume,
    Cancelled,
    Failed,
    UnitFailed,
    Acknowledged,
    VmGone,
    CleanedUp,
    Completed,
    PassFits,
    PassFitsPostCopy,
    PassIsAbove,
    PassNeedsPostCopy,
    PassIsTooLong,
    EstimateFits,
    EstimateFitsPostCopy,
    EstimateIsAbove,
    EstimateNeedsPostCopy,
    EstimateIsTooLong,
    Prepared,
}

const EVENTS: [Waiting; 26] = [
    Waiting::ChannelsOpen,
    Waiting::MapComplete,
    Waiting::MemoryComplete,
    Waiting::NoGuestEvent,
    Waiting::MapSent,
    Waiting::GuestHalted,
    Waiting::Halted,
    Waiting::Resume,
    Waiting::Cancelled,
    Waiting::Failed,
    Waiting::UnitFailed,
    Waiting::Acknowledged,
    Waiting::VmGone,
    Waiting::CleanedUp,
    Waiting::Completed,
    Waiting::PassFits,
    Waiting::PassFitsPostCopy,
    Waiting::PassIsAbove,
    Waiting::PassNeedsPostCopy,
    Waiting::PassIsTooLong,
    Waiting::EstimateFits,
    Waiting::EstimateFitsPostCopy,
    Waiting::EstimateIsAbove,
    Waiting::EstimateNeedsPostCopy,
    Waiting::EstimateIsTooLong,
    Waiting::Prepared,
];

/// A set of events. It needs no memory allocation, because the search copies it
/// often.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, Hash)]
struct Events(u32);

impl Events {
    fn insert(&mut self, event: Waiting) {
        self.0 |= 1 << event as u32;
    }

    fn remove(&mut self, event: Waiting) {
        self.0 &= !(1 << event as u32);
    }

    fn clear(&mut self) {
        self.0 = 0;
    }

    fn iter(self) -> impl Iterator<Item = Waiting> {
        let events = EVENTS.into_iter();
        events.filter(move |&event| self.0 & (1 << event as u32) != 0)
    }
}

/// A short queue without a memory allocation.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
struct Queue<T>([Option<T>; 4]);

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self([const { None }; 4])
    }
}

impl<T: Copy + PartialEq> Queue<T> {
    fn len(&self) -> usize {
        self.0.iter().flatten().count()
    }

    fn front(&self) -> Option<T> {
        self.0[0]
    }

    fn contains(&self, item: T) -> bool {
        self.0.contains(&Some(item))
    }

    fn push_back(&mut self, item: T) {
        let len = self.len();
        self.0[len] = Some(item);
    }

    fn extend(&mut self, item: Option<T>) {
        if let Some(item) = item {
            self.push_back(item);
        }
    }

    fn pop_front(&mut self) {
        self.0.rotate_left(1);
        self.0[3] = None;
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    fn truncate(&mut self, len: usize) {
        self.0[len..].fill(None);
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Operation {
    None,
    Stop,
    Start,
    /// The restore or the start waits for a missing page.
    WaitsForPage,
    Failed,
}

/// How far the task of a unit is. The first group belongs to the source.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Stage {
    Original,
    Stopped,
    Saved,
    Released,
    Returned,

    Waiting,
    Restored,
    Attached,
    Started,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
struct Unit {
    stage: Stage,
    /// The operation that is in progress. It cannot be interrupted.
    operation: Operation,
    running: bool,
}

impl Unit {
    fn uses_resource(&self) -> bool {
        let starts = match self.operation {
            Operation::Start => true,
            Operation::WaitsForPage => self.stage == Stage::Attached,
            Operation::None | Operation::Stop | Operation::Failed => false,
        };
        self.running || starts
    }
}

/// The resource of the device on a node.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Resource {
    /// The device has none.
    None,
    Closed,
    /// Nobody tries to open it again.
    CannotOpen,
    Opening,
    Open,
    Closing,
}

impl Resource {
    /// Whether the other node must not use it.
    fn is_used(self) -> bool {
        matches!(self, Self::Opening | Self::Open | Self::Closing)
    }

    /// Whether the units can run.
    fn is_usable(self) -> bool {
        matches!(self, Self::None | Self::Open)
    }

    /// The state after the end of the process.
    fn without_process(self) -> Self {
        match self {
            Self::None => Self::None,
            _ => Self::Closed,
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Life {
    Alive,
    /// The attempt has ended. The VM can still exist on this node.
    Ended,
    /// The worker and the VM do not exist any more.
    Gone,
    Terminated,
}

/// The tracking of the changes. Its start and its end take time, and an abort does
/// not interrupt them.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Tracking {
    Off,
    Starting,
    On,
    Ending,
}

/// What the walkers do.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Walkers {
    Idle,
    /// The first pass follows the start of the tracking.
    WaitForTracking,
    Pass,
    /// The destination writes the rest of the pass.
    Flush,
    /// With missing pages, this only sends the list of them, and the other memory.
    FinalPass,
    MissingPages,
}

/// The memory that a node has sent or received.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Memory {
    Incomplete,
    /// Everything, except for the pages that are known to be missing.
    PagesMissing,
    Complete,
}

/// What the tasks of the source report, in this order.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum Report {
    /// A step that all tasks did. The reports of single tasks have no effect.
    Step(UnitStep),
    ResourcesReopened,
    ReopenFailed,
    ReturnFailed,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SourceNode {
    core: Source,
    life: Life,
    waiting: Events,
    /// What the tasks report.
    reports: Queue<Report>,
    units: [Unit; UNITS],
    resource: Resource,
    /// A write of the guest is in progress.
    writes: bool,
    reopens: bool,
    opens: bool,
    stop_allowed: bool,
    release_allowed: bool,
    tracking: Tracking,
    walkers: Walkers,
    passes: u8,
    /// No pass is left, so the source only estimates what is left.
    estimates: bool,
    final_pass_allowed: bool,
    /// The final pass leaves pages for later.
    post_copy: bool,
    prepares: bool,
    cleans_up: bool,
    /// `Some(true)`: all units stop.
    returns: Option<bool>,
    /// A unit did not start again, so all units stop.
    start_failed: bool,
    aborted: bool,
    checks_guest: bool,
    owner_has_units: bool,
    result: Option<Outcome>,
    /// The source knows that the VM runs on the destination.
    knows_blackout: bool,
    connection_is_lost: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DestinationNode {
    core: Destination,
    life: Life,
    waiting: Events,
    /// The steps that all tasks did.
    reports: Queue<UnitStep>,
    units: [Unit; UNITS],
    resource: Resource,
    writes: bool,
    opens: bool,
    receives: bool,
    restore_allowed: bool,
    source_is_ready: bool,
    resumed: bool,
    start_allowed: bool,
    /// The units stop, and the resource is closed. The core ignores all other events, so
    /// they do not exist any more.
    closes: bool,
    completes: bool,
    connection_is_lost: bool,
    memory: Memory,
    /// All accesses to missing pages fail.
    gave_up: bool,
    /// What the controller still has to process.
    to_controller: Queue<ToController>,
    cancelled: bool,
    /// The worker reported that the processors can start.
    can_start: bool,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
enum ToController {
    Succeeded,
    Failed,
    CanStart,
    Resumed,
    WorkerEnds { ran: bool },
}

/// What the controller of the destination tells the client.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Status {
    succeeded: bool,
    failed: bool,
    vm_has_run: bool,
    resumed: bool,
    ended: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Client {
    resumed_destination: bool,
    stopped_destination: bool,
    resumed_source: bool,
    stopped_source: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pair {
    mistake: Option<Mistake>,
    setup: Setup,
    paused: bool,
    source: SourceNode,
    destination: DestinationNode,
    status: Status,
    client: Client,
    connected: bool,
    to_destination: Queue<FromSource>,
    to_source: Queue<FromDestination>,
    memory_sent: Memory,
    states_sent: [bool; UNITS],
    guest_halted: bool,
    /// The processors of the destination ran.
    ran: bool,
    /// The VM was removed, or its processors failed to start.
    loss_has_cause: bool,
    /// The source was removed in a way that must not cost a VM on the destination.
    torn_down: bool,
    /// Something failed, so the VM can be lost.
    failed: bool,
    client_can_stop: bool,
    loses_reports: bool,
    halts: bool,
    can_give_up: bool,
    transfer: Transfer,
    failures: u8,
    kinds: &'static [Failure],
    cancellations: u8,
    teardowns: u8,
}

/// Uses only the fields that differ most often. This makes the search faster.
impl Hash for Pair {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let Self {
            source,
            destination,
            status,
            client,
            ..
        } = self;
        let mut bits = Bits(0);
        bits.add(source.waiting.0.into(), 32);
        bits.add(destination.waiting.0.into(), 32);
        state.write_u64(bits.0);
        let mut bits = Bits(0);
        bits.add(source.core.state() as u64, 4);
        bits.add(destination.core.state() as u64, 3);
        for unit in source.units.iter().chain(&destination.units) {
            bits.add(unit.stage as u64, 4);
            bits.add(unit.operation as u64, 3);
        }
        bits.add(self.memory_sent as u64, 2);
        bits.add(destination.memory as u64, 2);
        state.write_u64(bits.0);
        let mut bits = Bits(0);
        bits.add(source.tracking as u64, 2);
        bits.add(source.walkers as u64, 3);
        bits.add(source.passes.into(), 2);
        for len in [
            source.reports.len(),
            destination.reports.len(),
            destination.to_controller.len(),
            self.to_destination.len(),
            self.to_source.len(),
        ] {
            bits.add(len as u64, 3);
        }
        for count in [self.failures, self.cancellations, self.teardowns] {
            bits.add(count.into(), 2);
        }
        bits.add(self.setup as u64, 2);
        for resource in [source.resource, destination.resource] {
            bits.add(resource as u64, 3);
        }
        bits.add(source.life as u64, 2);
        bits.add(destination.life as u64, 2);
        for flag in [
            self.connected,
            self.guest_halted,
            self.ran,
            destination.gave_up,
            source.checks_guest,
            source.result == Some(Outcome::Succeeded),
            source.connection_is_lost,
            destination.connection_is_lost,
            destination.core.result() == Some(Outcome::Succeeded),
            destination.source_is_ready,
            destination.resumed,
            destination.closes,
            source.writes,
            source.reopens,
            destination.writes,
            status.failed,
            status.succeeded,
            status.vm_has_run,
            status.resumed,
            status.ended,
            client.resumed_destination,
            client.stopped_destination,
            client.resumed_source,
            client.stopped_source,
        ] {
            bits.add(flag.into(), 1);
        }
        state.write_u64(bits.0);
    }
}

struct Bits(u64);

impl Bits {
    fn add(&mut self, value: u64, bits: u32) {
        self.0 = self.0 << bits | value;
    }
}

/// Adds a transition with its name. The flag means that it happens without help
/// from outside.
type Add<'a> = dyn FnMut(&dyn Fn() -> String, bool, Pair) + 'a;

impl Pair {
    pub fn new(setup: Setup, limits: &Limits, mistake: Option<Mistake>) -> Self {
        let units = |stage, running| {
            [Unit {
                stage,
                operation: Operation::None,
                running,
            }; UNITS]
        };
        let participants = Participants {
            units: UNITS,
            resources: limits.resource.into(),
        };
        let resource = |state| match limits.resource {
            true => state,
            false => Resource::None,
        };
        Self {
            mistake,
            setup,
            paused: limits.paused,
            source: SourceNode {
                core: Source::new(
                    participants,
                    limits.memory != Transfer::Once,
                    match limits.preparation {
                        true => Preparation::Necessary,
                        false => Preparation::Done,
                    },
                ),
                life: Life::Alive,
                waiting: Events::default(),
                reports: Queue::default(),
                units: units(Stage::Original, !limits.paused),
                resource: resource(Resource::Open),
                writes: limits.resource && !limits.paused,
                reopens: false,
                opens: false,
                stop_allowed: false,
                release_allowed: false,
                tracking: Tracking::Off,
                walkers: Walkers::Idle,
                // Other tests cover the passes. This reduces the number of states.
                passes: match limits.memory {
                    Transfer::PostCopy => MAX_PASSES - 1,
                    _ => 0,
                },
                estimates: false,
                final_pass_allowed: false,
                post_copy: false,
                prepares: false,
                cleans_up: false,
                returns: None,
                start_failed: false,
                aborted: false,
                checks_guest: false,
                owner_has_units: false,
                result: None,
                knows_blackout: false,
                connection_is_lost: false,
            },
            destination: DestinationNode {
                core: Destination::new(participants),
                life: Life::Alive,
                waiting: Events::default(),
                reports: Queue::default(),
                units: units(Stage::Waiting, false),
                resource: resource(Resource::Closed),
                writes: false,
                opens: false,
                receives: false,
                restore_allowed: false,
                source_is_ready: false,
                resumed: false,
                start_allowed: false,
                closes: false,
                completes: false,
                connection_is_lost: false,
                memory: Memory::Incomplete,
                gave_up: false,
                to_controller: Queue::default(),
                cancelled: false,
                can_start: false,
            },
            status: Status::default(),
            client: Client::default(),
            connected: true,
            to_destination: Queue([
                Some(FromSource::Offer {
                    complete: setup != Setup::DifferentBuilds,
                }),
                None,
                None,
                None,
            ]),
            to_source: Queue::default(),
            memory_sent: Memory::Incomplete,
            states_sent: [false; UNITS],
            guest_halted: false,
            ran: false,
            loss_has_cause: false,
            torn_down: false,
            failed: false,
            client_can_stop: limits.client_can_stop,
            loses_reports: limits.loses_reports,
            halts: limits.halts,
            can_give_up: limits.can_give_up,
            transfer: limits.memory,
            failures: limits.failures,
            kinds: limits.kinds,
            cancellations: limits.cancellations,
            teardowns: limits.teardowns,
        }
    }

    fn change(&self, change: impl FnOnce(&mut Self)) -> Self {
        let mut next = self.clone();
        change(&mut next);
        next.forget();
        next
    }

    /// Removes what has no effect any more. This reduces the number of states.
    fn forget(&mut self) {
        let Self {
            source,
            destination,
            ..
        } = self;
        if source.life != Life::Alive {
            source.waiting.clear();
            source.reports.clear();
            source.opens = false;
            source.stop_allowed = false;
            source.release_allowed = false;
            source.aborted = true;
            source.checks_guest = false;
            source.walkers = Walkers::Idle;
            source.passes = 0;
            source.final_pass_allowed = false;
            source.prepares = false;
            source.estimates = false;
            source.cleans_up = false;
            source.reopens = false;
            source.writes = false;
            source.connection_is_lost = true;
            self.connected = false;
            self.to_source.clear();
        }
        if matches!(source.life, Life::Gone | Life::Terminated) {
            source.units = [Unit {
                stage: Stage::Original,
                operation: Operation::None,
                running: false,
            }; UNITS];
            source.resource = source.resource.without_process();
            source.owner_has_units = false;
            source.tracking = Tracking::Off;
        }
        if destination.life != Life::Alive {
            destination.writes = false;
        }
        if destination.life != Life::Alive || destination.closes {
            destination.waiting.clear();
            destination.reports.clear();
            destination.opens = false;
            destination.completes = false;
            destination.connection_is_lost = true;
            self.connected &= destination.life == Life::Alive;
            self.to_destination.clear();
        }
        if matches!(destination.life, Life::Gone | Life::Terminated) {
            destination.units = [Unit {
                stage: Stage::Waiting,
                operation: Operation::None,
                running: false,
            }; UNITS];
            let late = destination.resource == Resource::Opening
                && self.mistake == Some(Mistake::DropsTheOpening);
            if !late {
                destination.resource = destination.resource.without_process();
            }
            destination.closes = false;
            destination.receives = false;
            destination.restore_allowed = false;
            destination.source_is_ready = false;
            destination.resumed = false;
            destination.start_allowed = false;
        }
        if !self.connected {
            // Nothing new arrives.
            if !destination.receives {
                self.memory_sent = Memory::Incomplete;
            }
            source.opens = false;
        }
        // The failures that follow cannot change anything.
        if matches!(
            self.source.life,
            Life::Gone | Life::Terminated | Life::Ended
        ) && matches!(self.destination.life, Life::Gone | Life::Terminated)
        {
            self.failures = 0;
            self.cancellations = 0;
            self.teardowns = 0;
        }
    }

    fn has(&self, mistake: Mistake) -> bool {
        self.mistake == Some(mistake)
    }

    fn runs_on_source(&self) -> bool {
        matches!(self.source.life, Life::Alive | Life::Ended)
            && self.source.units[PROCESSORS].running
    }

    fn runs_on_destination(&self) -> bool {
        matches!(self.destination.life, Life::Alive | Life::Ended)
            && self.destination.units[PROCESSORS].running
    }

    /// Handles an event, and records the transition.
    fn source_event(&mut self, event: SourceEvent) {
        let label = match event {
            SourceEvent::Peer(message) => format!("{message:?}"),
            SourceEvent::Unit(step) => format!("All{step:?}"),
            SourceEvent::PassDone { estimate, .. } => format!("Pass{estimate:?}"),
            SourceEvent::Estimated(estimate) => format!("Estimate{estimate:?}"),
            event => format!("{event:?}"),
        };
        let state = self.source.core.state();
        if let SourceEvent::Unit(step) = event {
            for _ in 1..participants(step, self.source.resource) {
                let actions = self.source.core.handle(event);
                assert!(actions.is_empty(), "only the last task matters");
            }
        }
        let actions = self.source.core.handle(event);
        record("source", state, label, self.source.core.state());
        for action in actions {
            let source = &mut self.source;
            match action {
                SourceAction::Send(message) => {
                    let message = match message {
                        ToDestination::Description => FromSource::Description {
                            equal: self.setup != Setup::DifferentVms,
                        },
                        ToDestination::Selection => FromSource::Selection,
                        ToDestination::OwnershipTransferReady => {
                            FromSource::OwnershipTransferReady {
                                running: !self.paused,
                            }
                        }
                        ToDestination::CancellationRequest => FromSource::CancellationRequest,
                    };
                    if message == FromSource::CancellationRequest
                        && self.mistake == Some(Mistake::CancelsWithoutAsking)
                    {
                        self.connected = false;
                    }
                    if self.connected {
                        self.to_destination.push_back(message);
                    }
                }
                SourceAction::OpenChannels => source.opens = true,
                SourceAction::AllowStop => source.stop_allowed = true,
                SourceAction::CheckGuest => source.checks_guest = true,
                SourceAction::StartTracking { passes } => {
                    source.tracking = Tracking::Starting;
                    if passes {
                        source.walkers = Walkers::WaitForTracking;
                    }
                }
                SourceAction::StartPass { .. } => {
                    assert_eq!(source.walkers, Walkers::Idle);
                    assert!(
                        source.passes < MAX_PASSES,
                        "the policy allows no other pass"
                    );
                    source.walkers = Walkers::Pass;
                }
                SourceAction::Estimate => {
                    assert_eq!(source.walkers, Walkers::Idle);
                    source.estimates = true;
                }
                SourceAction::Prepare => source.prepares = true,
                SourceAction::SendMemory { post_copy } => {
                    source.final_pass_allowed = true;
                    source.post_copy = post_copy;
                }
                SourceAction::AllowRelease => source.release_allowed = true,
                SourceAction::Abort => {
                    source.aborted = true;
                    source.connection_is_lost = true;
                    self.connected = false;
                    self.to_source.clear();
                    let ready = state == SourceState::Ready;
                    if ready && self.mistake == Some(Mistake::ContinuesWhenReady) {
                        source.units[PROCESSORS].running = true;
                    }
                }
                SourceAction::Finish(outcome) => {
                    assert!(source.result.replace(outcome).is_none());
                }
                SourceAction::ReopenResources => {
                    source.aborted = true;
                    source.reopens = true;
                    if self.mistake == Some(Mistake::StartsWithoutResource) {
                        source.reports.push_back(Report::ResourcesReopened);
                    }
                }
                SourceAction::StartUnits => source.returns = Some(false),
                SourceAction::StopUnits => source.returns = Some(true),
                SourceAction::ReturnUnits => {
                    source.owner_has_units = true;
                }
                SourceAction::CleanUp => source.cleans_up = true,
                SourceAction::End => {
                    source.life = match source.units[PROCESSORS].running || self.paused {
                        // The VM still exists.
                        true if source.returns == Some(false) => Life::Ended,
                        _ => Life::Gone,
                    };
                    source.waiting.clear();
                    self.connected = false;
                    self.to_source.clear();
                }
                // The client can try again, unless it has removed the VM.
                SourceAction::ReportCannotReturn => {
                    self.client.resumed_source = self.client.stopped_source;
                }
                SourceAction::ReportUnusable => {
                    assert!(!source.units.iter().any(|unit| unit.running));
                }
                SourceAction::EndWorker => {
                    source.life = Life::Gone;
                    self.connected = false;
                    self.to_source.clear();
                }
                SourceAction::ReportPeerBlackoutEnded => source.knows_blackout = true,
                SourceAction::ReportSetupDone
                | SourceAction::ReportNotConverged
                | SourceAction::ReportBlackoutStarted
                | SourceAction::ReportOwnershipTransferReady
                | SourceAction::ReportPostCopyStarted
                | SourceAction::ReportBlackoutEnded
                | SourceAction::ReportReturned => {}
            }
        }
    }

    fn destination_event(&mut self, event: DestinationEvent) {
        let label = match event {
            DestinationEvent::Peer(FromSource::OwnershipTransferReady { .. }) => {
                "OwnershipTransferReady".into()
            }
            DestinationEvent::Peer(message) => format!("{message:?}"),
            DestinationEvent::Unit(step) => format!("All{step:?}"),
            event => format!("{event:?}"),
        };
        let state = self.destination.core.state();
        if let DestinationEvent::Unit(step) = event {
            for _ in 1..participants(step, self.destination.resource) {
                let actions = self.destination.core.handle(event);
                assert!(actions.is_empty(), "only the last task matters");
            }
        }
        let actions = self.destination.core.handle(event);
        record("destination", state, label, self.destination.core.state());
        for action in actions {
            let destination = &mut self.destination;
            match action {
                DestinationAction::Send(message) => {
                    let message = match message {
                        ToSource::Reply => FromDestination::Reply {
                            complete: self.setup != Setup::DifferentBuilds,
                        },
                        ToSource::Comparison => FromDestination::Comparison {
                            equal: self.setup != Setup::DifferentVms,
                        },
                        ToSource::RestoreComplete => FromDestination::RestoreComplete,
                        ToSource::BlackoutEnded => FromDestination::BlackoutEnded,
                        ToSource::AllPagesPresent => FromDestination::AllPagesPresent,
                    };
                    if self.connected {
                        self.to_source.push_back(message);
                    }
                }
                DestinationAction::OpenChannels => destination.opens = true,
                DestinationAction::Receive => destination.receives = true,
                DestinationAction::AllowRestore => destination.restore_allowed = true,
                DestinationAction::SourceIsReady => destination.source_is_ready = true,
                DestinationAction::AllowAttach => destination.resumed = true,
                DestinationAction::ReportProcessorsCanStart => {
                    destination.can_start = true;
                    destination.to_controller.push_back(ToController::CanStart);
                    if self.mistake == Some(Mistake::StartsWithoutAcknowledgement) {
                        destination.waiting.insert(Waiting::Acknowledged);
                    }
                }
                DestinationAction::AllowStart => destination.start_allowed = true,
                DestinationAction::Finish(outcome) => {
                    if outcome == Outcome::Succeeded {
                        destination.to_controller.push_back(ToController::Succeeded);
                    } else if self.mistake != Some(Mistake::ReportsBeforeClosing) {
                        destination.to_controller.push_back(ToController::Failed);
                    }
                }
                DestinationAction::Complete => destination.completes = true,
                DestinationAction::End => {
                    destination.life = Life::Ended;
                    destination.waiting.clear();
                    destination.to_controller.push_back(ToController::Resumed);
                }
                DestinationAction::Abort => {
                    destination.cancelled = matches!(
                        event,
                        DestinationEvent::Cancelled
                            | DestinationEvent::Peer(FromSource::CancellationRequest)
                    );
                    destination.connection_is_lost = true;
                    self.connected = false;
                    self.to_destination.clear();
                }
                DestinationAction::GiveUp => {
                    destination.gave_up = self.mistake != Some(Mistake::KeepsUnitsWaiting);
                }
                DestinationAction::Close => {
                    destination.closes = true;
                    destination.connection_is_lost = true;
                    self.connected = false;
                    self.to_destination.clear();
                    if self.mistake == Some(Mistake::ReportsBeforeClosing) {
                        destination.to_controller.push_back(ToController::Failed);
                    }
                }
                DestinationAction::EndWorker => {
                    destination.life = Life::Gone;
                    if self.mistake != Some(Mistake::HidesWhetherTheVmRan) {
                        let report = ToController::WorkerEnds { ran: self.ran };
                        destination.to_controller.push_back(report);
                    }
                    self.connected = false;
                    self.to_destination.clear();
                }
                DestinationAction::ReportSetupDone
                | DestinationAction::ReportOwnershipTransferReady
                | DestinationAction::ReportPostCopyStarted
                | DestinationAction::ReportBlackoutEnded => {}
            }
        }
    }

    /// The next step of the task of a unit of the source.
    fn source_unit(&self, index: usize) -> Option<Self> {
        let source = &self.source;
        let unit = source.units[index];
        let other = source.units[1 - index];
        let next = |unit: Unit, report: Option<UnitStep>| {
            Some(self.change(|next| {
                next.source.units[index] = unit;
                // The last task reports the step.
                let last = other.stage >= unit.stage
                    && (unit.stage != Stage::Released || !source.resource.is_used());
                let report = report.filter(|_| last).map(Report::Step);
                next.source.reports.extend(report);
            }))
        };
        let done = |stage, running| Unit {
            stage,
            operation: Operation::None,
            running,
        };
        match unit.operation {
            // The task did not wait for the end of its operation.
            Operation::Stop if unit.stage == Stage::Returned => {
                return next(done(Stage::Returned, false), None);
            }
            Operation::Stop if self.has(Mistake::UndoesEarly) && source.returns.is_some() => {
                let stage = Stage::Returned;
                return next(Unit { stage, ..unit }, Some(UnitStep::Returned));
            }
            Operation::Stop => return next(done(Stage::Stopped, false), Some(UnitStep::Stopped)),
            Operation::Start => return next(done(Stage::Returned, true), Some(UnitStep::Returned)),
            Operation::None | Operation::WaitsForPage | Operation::Failed => {}
        }
        if source.start_failed {
            return None;
        }
        if let Some(stops) = source.returns {
            // No operation of the transfer is in progress any more.
            if other.operation == Operation::Stop && other.stage != Stage::Returned
                || unit.stage == Stage::Returned
            {
                return None;
            }
            // The first unit is the device, unless all units stop.
            let first = if stops { PROCESSORS } else { DEVICE };
            if index != first && other.stage != Stage::Returned {
                return None;
            }
            let starts = !stops && !self.paused && !unit.running;
            return if starts {
                let operation = Operation::Start;
                next(Unit { operation, ..unit }, None)
            } else {
                let running = unit.running && !stops;
                next(done(Stage::Returned, running), Some(UnitStep::Returned))
            };
        }
        if source.aborted || unit.operation == Operation::Failed {
            return None;
        }
        let all_stopped = [unit, other]
            .iter()
            .all(|unit| unit.stage >= Stage::Stopped);
        let dependents = index == PROCESSORS || other.stage >= Stage::Stopped;
        match unit.stage {
            Stage::Original if source.stop_allowed && dependents => {
                let operation = Operation::Stop;
                next(Unit { operation, ..unit }, None)
            }
            Stage::Stopped if all_stopped => {
                let next = next(done(Stage::Saved, false), Some(UnitStep::Saved));
                next.map(|next| next.change(|next| next.states_sent[index] = next.connected))
            }
            Stage::Saved if source.release_allowed => {
                next(done(Stage::Released, false), Some(UnitStep::Released))
            }
            _ => None,
        }
    }

    /// The next step of the task of a unit of the destination.
    fn destination_unit(&self, index: usize) -> Option<Self> {
        let destination = &self.destination;
        let unit = destination.units[index];
        let other = destination.units[1 - index];
        let next = |unit: Unit, report: Option<UnitStep>| {
            Some(self.change(|next| {
                next.destination.units[index] = unit;
                let last = other.stage >= unit.stage
                    && (unit.stage != Stage::Attached || destination.resource.is_usable());
                next.destination.reports.extend(report.filter(|_| last));
            }))
        };
        let done = |stage, running| Unit {
            stage,
            operation: Operation::None,
            running,
        };
        match unit.operation {
            Operation::Start => {
                let next = next(done(Stage::Started, true), Some(UnitStep::Started))?;
                return Some(next.change(|next| {
                    next.destination.writes |=
                        index == DEVICE && destination.resource != Resource::None;
                }));
            }
            Operation::WaitsForPage if destination.gave_up => {
                let operation = Operation::Failed;
                return next(Unit { operation, ..unit }, None);
            }
            Operation::WaitsForPage if destination.memory != Memory::Complete => return None,
            Operation::WaitsForPage => {
                return match unit.stage {
                    Stage::Attached => next(done(Stage::Started, true), Some(UnitStep::Started)),
                    _ => next(done(Stage::Restored, false), Some(UnitStep::Restored)),
                };
            }
            Operation::None | Operation::Stop | Operation::Failed => {}
        }
        if destination.closes || unit.operation == Operation::Failed || !destination.receives {
            return None;
        }
        let dependency = |stage| index == DEVICE || other.stage >= stage;
        match unit.stage {
            Stage::Waiting if self.states_sent[index] && dependency(Stage::Restored) => {
                let memory = destination.restore_allowed || self.has(Mistake::RestoresEarly);
                memory.then(|| next(done(Stage::Restored, false), Some(UnitStep::Restored)))?
            }
            Stage::Restored => {
                let ready = destination.source_is_ready || self.has(Mistake::AttachesEarly);
                let resumed = destination.resumed || self.has(Mistake::IgnoresClient);
                (ready && resumed)
                    .then(|| next(done(Stage::Attached, false), Some(UnitStep::Attached)))?
            }
            Stage::Attached
                if destination.start_allowed && !self.paused && dependency(Stage::Started) =>
            {
                let operation = Operation::Start;
                let next = next(Unit { operation, ..unit }, None)?;
                Some(next.change(|next| next.ran |= index == PROCESSORS))
            }
            _ => None,
        }
    }

    /// The next step of the task of the resource of the source.
    fn source_resource(&self) -> Option<Self> {
        let source = &self.source;
        let transfer_ended = source.resource != Resource::Closing
            && !(source.units.iter()).any(|unit| unit.operation == Operation::Stop);
        if source.reopens && (transfer_ended || self.has(Mistake::UndoesEarly)) {
            return Some(self.change(|next| match source.resource {
                Resource::Closed => next.source.resource = Resource::Opening,
                Resource::None | Resource::Open | Resource::Opening | Resource::Closing => {
                    next.source.resource = match source.resource {
                        Resource::Opening => Resource::Open,
                        resource => resource,
                    };
                    next.source.reopens = false;
                    if !self.has(Mistake::StartsWithoutResource) {
                        next.source.reports.push_back(Report::ResourcesReopened);
                    }
                }
                Resource::CannotOpen => unreachable!("the client can always try again"),
            }));
        }
        match source.resource {
            Resource::Open if !source.aborted => {
                let allowed = match self.has(Mistake::ReleasesEarly) {
                    true => source.stop_allowed,
                    false => source.release_allowed,
                };
                let idle = !source.writes || self.has(Mistake::IgnoresOldWrites);
                (allowed && idle)
                    .then(|| self.change(|next| next.source.resource = Resource::Closing))
            }
            Resource::Closing => Some(self.change(|next| {
                next.source.resource = Resource::Closed;
                let last = (source.units.iter()).all(|unit| unit.stage >= Stage::Released);
                let last = last && source.returns.is_none();
                let report = last.then_some(Report::Step(UnitStep::Released));
                next.source.reports.extend(report);
            })),
            _ => None,
        }
    }

    /// The next step of the task of the resource of the destination.
    fn destination_resource(&self) -> Option<Self> {
        let destination = &self.destination;
        let change = |resource| Some(self.change(|next| next.destination.resource = resource));
        match destination.resource {
            Resource::Closed if destination.receives && !destination.closes => {
                let ready = destination.source_is_ready || self.has(Mistake::AttachesEarly);
                let resumed = destination.resumed || self.has(Mistake::IgnoresClient);
                (ready && resumed).then(|| change(Resource::Opening))?
            }
            Resource::Opening => {
                let last = (destination.units.iter()).all(|unit| unit.stage >= Stage::Attached);
                let next = change(Resource::Open)?;
                Some(next.change(|next| {
                    let report = last.then_some(UnitStep::Attached);
                    next.destination.reports.extend(report);
                }))
            }
            Resource::Open if destination.closes => {
                let stopped = !destination.units.iter().any(|unit| unit.uses_resource());
                (stopped && !destination.writes || self.has(Mistake::ClosesEarly))
                    .then(|| change(Resource::Closing))?
            }
            Resource::Closing => change(Resource::Closed),
            _ => None,
        }
    }

    fn source_steps(&self, add: &mut Add<'_>) {
        let source = &self.source;
        if source.life != Life::Alive {
            return;
        }
        if let Some(next) = self.source_resource() {
            add(&|| "source: the resource".into(), true, next);
        }
        if source.writes {
            let next = self.change(|next| next.source.writes = false);
            add(&|| "source: the write ends".into(), true, next);
        }
        for index in 0..UNITS {
            if let Some(next) = self.source_unit(index) {
                add(&|| format!("source: unit {index}"), true, next);
            }
        }
        let runs = |unit: &Unit| unit.running || unit.operation == Operation::Failed;
        if source.start_failed && source.units.iter().any(runs) {
            let next = self.change(|next| {
                for unit in &mut next.source.units {
                    unit.operation = Operation::None;
                    unit.running = false;
                }
                next.source.writes = false;
                next.source.reports.push_back(Report::ReturnFailed);
            });
            add(&|| "source: the units stop again".into(), true, next);
        }
        if let Some(report) = source.reports.front() {
            let next = self.change(|next| {
                next.source.reports.pop_front();
                next.source_event(match report {
                    Report::Step(step) => SourceEvent::Unit(step),
                    Report::ResourcesReopened => SourceEvent::ResourcesReopened,
                    Report::ReopenFailed => SourceEvent::ReopenFailed,
                    Report::ReturnFailed => SourceEvent::ReturnFailed,
                });
            });
            add(&|| format!("source: a task reports {report:?}"), true, next);
        }
        if let Some(message) = self.to_source.front() {
            assert!(source.core.expects(message), "unexpected {message:?}");
            let next = self.change(|next| {
                next.to_source.pop_front();
                next.source_event(SourceEvent::Peer(message));
            });
            add(&|| format!("source: {message:?}"), true, next);
        } else if !self.connected && !source.connection_is_lost {
            // The other node can say why, but this does not always arrive.
            let other = &self.destination.core;
            let lost = self.ran
                && matches!(
                    other.state(),
                    DestinationState::Closing | DestinationState::Ended
                )
                && other.result() != Some(Outcome::Succeeded);
            let reasons = [(SourceEvent::Failed, true), (SourceEvent::PagesLost, lost)];
            for (event, _) in reasons.into_iter().filter(|(_, possible)| *possible) {
                let next = self.change(|next| {
                    next.source.connection_is_lost = true;
                    next.source_event(event);
                });
                add(
                    &|| format!("source: the connection is lost, {event:?}"),
                    true,
                    next,
                );
            }
        }
        let pass = |estimate| SourceEvent::PassDone {
            estimate,
            limit: source.passes == MAX_PASSES,
        };
        for waiting in source.waiting.iter() {
            let event = match waiting {
                Waiting::ChannelsOpen => SourceEvent::ChannelsOpen,
                Waiting::NoGuestEvent => SourceEvent::NoGuestEvent,
                Waiting::MapSent => SourceEvent::MapSent,
                Waiting::GuestHalted | Waiting::Halted => SourceEvent::Halted,
                Waiting::Resume => SourceEvent::Resume,
                Waiting::Cancelled => SourceEvent::Cancelled,
                Waiting::Failed => SourceEvent::Failed,
                Waiting::VmGone => SourceEvent::VmGone,
                Waiting::CleanedUp => SourceEvent::CleanedUp,
                Waiting::PassFits => pass(Estimate::Fits),
                Waiting::PassFitsPostCopy => pass(Estimate::FitsPostCopy),
                Waiting::PassIsAbove => pass(Estimate::Above),
                Waiting::PassNeedsPostCopy => pass(Estimate::PostCopy),
                Waiting::PassIsTooLong => pass(Estimate::TooLong),
                Waiting::EstimateFits => SourceEvent::Estimated(Estimate::Fits),
                Waiting::EstimateFitsPostCopy => SourceEvent::Estimated(Estimate::FitsPostCopy),
                Waiting::EstimateIsAbove => SourceEvent::Estimated(Estimate::Above),
                Waiting::EstimateNeedsPostCopy => SourceEvent::Estimated(Estimate::PostCopy),
                Waiting::EstimateIsTooLong => SourceEvent::Estimated(Estimate::TooLong),
                Waiting::Prepared => SourceEvent::Prepared,
                waiting => unreachable!("{waiting:?}"),
            };
            let next = self.change(|next| {
                next.source.waiting.remove(waiting);
                if event != SourceEvent::Resume || source.core.accepts_resume() {
                    next.source_event(event);
                }
            });
            add(&|| format!("source: {event:?}"), true, next);
        }
        if source.opens && self.destination.opens && self.connected && !source.aborted {
            let next = self.change(|next| {
                next.source.opens = false;
                next.destination.opens = false;
                next.source.waiting.insert(Waiting::ChannelsOpen);
                next.destination.waiting.insert(Waiting::ChannelsOpen);
            });
            add(&|| "the channels open".into(), true, next);
        }
        if source.checks_guest {
            let next = self.change(|next| {
                next.source.checks_guest = false;
                let halted = self.guest_halted && !self.has(Mistake::IgnoresGuest);
                next.source.waiting.insert(match halted {
                    true => Waiting::GuestHalted,
                    false => Waiting::NoGuestEvent,
                });
            });
            add(&|| "source: the owner knows the guest".into(), true, next);
        }
        if source.prepares {
            let next = self.change(|next| {
                next.source.prepares = false;
                if source.returns.is_none() {
                    next.source.waiting.insert(Waiting::Prepared);
                }
            });
            add(&|| "source: the units are prepared".into(), true, next);
        }
        self.memory_steps(add);
    }

    /// Returns the possible results of an estimate, in the order of [`Estimate`]. The flag
    /// means that the result needs no help from outside.
    fn estimates(&self, results: [Waiting; 5]) -> impl Iterator<Item = (Waiting, bool)> + use<> {
        let post_copy = self.transfer == Transfer::PostCopy;
        let possible = [true, post_copy, !post_copy, post_copy, self.can_give_up];
        // The policy wants to end the attempt only if the guest changes too much memory.
        let inside = [true, true, true, true, false];
        let results = results.into_iter().zip(possible).zip(inside);
        results.filter_map(|((result, possible), inside)| possible.then_some((result, inside)))
    }

    /// The tracking of the changes, and the walkers.
    fn memory_steps(&self, add: &mut Add<'_>) {
        let source = &self.source;
        let ends = source.aborted || !self.connected;
        match source.tracking {
            Tracking::Off | Tracking::On => {}
            Tracking::Starting => {
                let next = self.change(|next| {
                    next.source.tracking = Tracking::On;
                    if source.walkers == Walkers::WaitForTracking {
                        next.source.walkers = match source.aborted {
                            true => Walkers::Idle,
                            false => Walkers::Pass,
                        };
                    }
                });
                add(&|| "source: the tracking has started".into(), true, next);
            }
            Tracking::Ending => {
                let next = self.change(|next| next.source.tracking = Tracking::Off);
                add(&|| "source: the tracking has ended".into(), true, next);
            }
        }
        match source.walkers {
            Walkers::Idle | Walkers::WaitForTracking => {}
            // The loss of the connection is a failure of its own.
            _ if ends => {
                let next = self.change(|next| next.source.walkers = Walkers::Idle);
                add(&|| "source: the walkers end".into(), true, next);
            }
            Walkers::Pass => {
                let next = self.change(|next| next.source.walkers = Walkers::Flush);
                add(&|| "source: the walkers are idle".into(), true, next);
            }
            Walkers::Flush => {
                for (result, inside) in self.estimates([
                    Waiting::PassFits,
                    Waiting::PassFitsPostCopy,
                    Waiting::PassIsAbove,
                    Waiting::PassNeedsPostCopy,
                    Waiting::PassIsTooLong,
                ]) {
                    let next = self.change(|next| {
                        next.source.walkers = Walkers::Idle;
                        next.source.waiting.insert(result);
                        next.source.passes += 1;
                    });
                    add(&|| format!("source: {result:?}"), inside, next);
                }
            }
            Walkers::FinalPass if source.post_copy => {
                let next = self.change(|next| {
                    next.source.walkers = Walkers::MissingPages;
                    next.source.waiting.insert(Waiting::MapSent);
                    next.memory_sent = Memory::PagesMissing;
                });
                add(&|| "source: the map is sent".into(), true, next);
            }
            Walkers::FinalPass | Walkers::MissingPages => {
                let next = self.change(|next| {
                    next.source.walkers = Walkers::Idle;
                    next.memory_sent = Memory::Complete;
                });
                add(&|| "source: the memory is sent".into(), true, next);
            }
        }
        if source.estimates {
            for (result, inside) in self.estimates([
                Waiting::EstimateFits,
                Waiting::EstimateFitsPostCopy,
                Waiting::EstimateIsAbove,
                Waiting::EstimateNeedsPostCopy,
                Waiting::EstimateIsTooLong,
            ]) {
                let next = self.change(|next| {
                    next.source.estimates = false;
                    if !source.aborted {
                        next.source.waiting.insert(result);
                    }
                });
                add(&|| format!("source: {result:?}"), inside, next);
            }
        }
        let allowed = match self.has(Mistake::SendsMemoryEarly) {
            true => source.stop_allowed,
            false => source.final_pass_allowed,
        };
        let sent = self.memory_sent != Memory::Incomplete || source.walkers == Walkers::FinalPass;
        if allowed && !sent && !ends && source.tracking == Tracking::On {
            let next = self.change(|next| {
                next.source.final_pass_allowed = false;
                next.source.walkers = Walkers::FinalPass;
            });
            add(&|| "source: the final pass starts".into(), true, next);
        }
        if source.cleans_up {
            let next = match source.tracking {
                Tracking::On if !self.has(Mistake::LeavesTheTracking) => {
                    // The walkers use the tracking.
                    (source.walkers == Walkers::Idle)
                        .then(|| self.change(|next| next.source.tracking = Tracking::Ending))
                }
                Tracking::On | Tracking::Off => Some(self.change(|next| {
                    next.source.cleans_up = false;
                    next.source.waiting.insert(Waiting::CleanedUp);
                })),
                Tracking::Starting | Tracking::Ending => None,
            };
            if let Some(next) = next {
                add(&|| "source: cleans up".into(), true, next);
            }
        }
    }

    fn destination_steps(&self, add: &mut Add<'_>) {
        let destination = &self.destination;
        if destination.life != Life::Alive {
            return;
        }
        for index in 0..UNITS {
            if let Some(next) = self.destination_unit(index) {
                add(&|| format!("destination: unit {index}"), true, next);
            }
            if self.needs_memory(index)
                && destination.memory == Memory::PagesMissing
                && !destination.gave_up
            {
                let next = self.change(|next| {
                    next.destination.units[index].operation = Operation::WaitsForPage;
                });
                let name = || format!("destination: unit {index} waits for a page");
                add(&name, true, next);
            }
        }
        if let Some(next) = self.destination_resource() {
            add(&|| "destination: the resource".into(), true, next);
        }
        if destination.writes {
            let next = self.change(|next| next.destination.writes = false);
            add(&|| "destination: the write ends".into(), true, next);
        }
        if destination.closes {
            let active =
                |unit: &Unit| matches!(unit.operation, Operation::Start | Operation::WaitsForPage);
            if destination.units.iter().any(active) {
                return;
            }
            if destination.units.iter().any(|unit| unit.running) {
                let next = self.change(|next| {
                    let units = next.destination.units.iter_mut();
                    units.for_each(|unit| unit.running = false);
                });
                add(&|| "destination: the units stop".into(), true, next);
            } else if !destination.resource.is_used()
                || destination.resource == Resource::Opening && self.has(Mistake::DropsTheOpening)
            {
                let next = self.change(|next| next.destination_event(DestinationEvent::Closed));
                add(&|| "destination: everything is closed".into(), true, next);
            }
            return;
        }
        if let Some(step) = destination.reports.front() {
            let next = self.change(|next| {
                next.destination.reports.pop_front();
                next.destination_event(DestinationEvent::Unit(step));
            });
            add(
                &|| format!("destination: a task reports {step:?}"),
                true,
                next,
            );
        }
        if let Some(message) = self.to_destination.front() {
            assert!(destination.core.expects(message), "unexpected {message:?}");
            let next = self.change(|next| {
                next.to_destination.pop_front();
                next.destination_event(DestinationEvent::Peer(message));
            });
            add(&|| format!("destination: {message:?}"), true, next);
        } else if !self.connected && !destination.connection_is_lost {
            let next = self.change(|next| {
                next.destination.connection_is_lost = true;
                next.destination_event(DestinationEvent::Failed);
            });
            add(&|| "destination: the connection is lost".into(), true, next);
        }
        // The receiver of the memory reports its steps in their order.
        let map_waits = (destination.waiting.iter()).any(|event| event == Waiting::MapComplete);
        for waiting in destination.waiting.iter() {
            if waiting == Waiting::MemoryComplete && map_waits {
                continue;
            }
            let event = match waiting {
                Waiting::ChannelsOpen => DestinationEvent::ChannelsOpen,
                Waiting::MapComplete => DestinationEvent::MapComplete,
                Waiting::MemoryComplete => DestinationEvent::MemoryComplete,
                Waiting::Resume => DestinationEvent::Resume,
                Waiting::Cancelled => DestinationEvent::Cancelled,
                Waiting::Failed => DestinationEvent::Failed,
                Waiting::UnitFailed => DestinationEvent::UnitFailed,
                Waiting::Acknowledged => DestinationEvent::Acknowledged,
                Waiting::VmGone => DestinationEvent::VmGone,
                Waiting::Completed => DestinationEvent::Completed,
                waiting => unreachable!("{waiting:?}"),
            };
            let next = self.change(|next| {
                next.destination.waiting.remove(waiting);
                if event != DestinationEvent::Resume || destination.core.accepts_resume() {
                    next.destination_event(event);
                }
            });
            add(&|| format!("destination: {event:?}"), true, next);
        }
        if self.memory_sent > destination.memory && destination.receives && !destination.gave_up {
            // The missing pages follow the map.
            let map = self.source.post_copy && destination.memory == Memory::Incomplete;
            let next = self.change(|next| {
                let (memory, event) = match map && !self.has(Mistake::IgnoresMissingPages) {
                    true => (Memory::PagesMissing, Waiting::MapComplete),
                    false => (Memory::Complete, Waiting::MemoryComplete),
                };
                next.destination.memory = match map {
                    true => Memory::PagesMissing,
                    false => memory,
                };
                next.destination.waiting.insert(event);
            });
            add(&|| "destination: the memory is written".into(), true, next);
        }
        // Without a connection, the limit ends the wait.
        let told = !self.to_source.contains(FromDestination::BlackoutEnded);
        if destination.completes && (told || !self.connected) {
            let next = self.change(|next| {
                next.destination.completes = false;
                next.destination.waiting.insert(Waiting::Completed);
            });
            add(
                &|| "destination: the source knows the end".into(),
                true,
                next,
            );
        }
    }

    fn controller_steps(&self, add: &mut Add<'_>) {
        let destination = &self.destination;
        if let Some(report) = destination.to_controller.front() {
            let next = self.change(|next| {
                next.destination.to_controller.pop_front();
                match report {
                    ToController::Succeeded => next.status.succeeded = true,
                    ToController::Failed => next.status.failed = true,
                    ToController::CanStart => {
                        next.status.vm_has_run = true;
                        let destination = &mut next.destination;
                        if destination.life == Life::Alive
                            && !destination.closes
                            && !next.has(Mistake::StartsWithoutAcknowledgement)
                        {
                            next.destination.waiting.insert(Waiting::Acknowledged);
                        }
                    }
                    ToController::Resumed => next.status.resumed = true,
                    ToController::WorkerEnds { ran } => next.status.vm_has_run = ran,
                }
            });
            add(&|| format!("controller: {report:?}"), true, next);
        } else if matches!(destination.life, Life::Gone | Life::Terminated) && !self.status.ended {
            let next = self.change(|next| next.status.ended = true);
            add(&|| "controller: the worker has ended".into(), true, next);
        }
    }

    fn client_steps(&self, add: &mut Add<'_>) {
        let Self {
            source,
            destination,
            status,
            client,
            ..
        } = self;
        let destination_exists = destination.life == Life::Alive && !destination.closes;
        let undecided = !client.resumed_destination && !client.stopped_destination;
        if undecided && !status.ended && destination_exists {
            let next = self.change(|next| {
                next.client.resumed_destination = true;
                next.destination.waiting.insert(Waiting::Resume);
            });
            add(&|| "client: RESUME on the destination".into(), true, next);
        }
        let stops = self.client_can_stop || client.resumed_source;
        if stops && status.succeeded && !client.resumed_destination && destination_exists {
            let next = self.change(|next| {
                next.client.stopped_destination = true;
                next.destination.waiting.insert(Waiting::VmGone);
            });
            // A client that resumed the source does this at some time.
            add(
                &|| "client: STOP on the destination".into(),
                client.resumed_source,
                next,
            );
        }
        if source.core.state() != SourceState::Waiting
            || source.life != Life::Alive
            || client.resumed_source
            || client.stopped_source
        {
            return;
        }
        let did_not_run = (status.failed || status.ended) && !status.vm_has_run
            || !client.resumed_destination && source.result == Some(Outcome::Failed);
        if did_not_run || self.has(Mistake::ClientIgnoresTheDestination) {
            let next = self.change(|next| {
                next.client.resumed_source = true;
                next.client.stopped_destination |= !client.resumed_destination;
                next.source.waiting.insert(Waiting::Resume);
            });
            add(&|| "client: RESUME on the source".into(), true, next);
        }
        if status.resumed || status.ended && status.vm_has_run {
            let next = self.change(|next| {
                next.client.stopped_source = true;
                next.source.waiting.insert(Waiting::VmGone);
            });
            add(&|| "client: STOP on the source".into(), true, next);
        }
    }

    /// What does not have to happen.
    fn disturbances(&self, add: &mut Add<'_>) {
        let source_exists = self.source.life == Life::Alive;
        let destination_exists = self.destination.life == Life::Alive && !self.destination.closes;
        if self.halts && self.runs_on_source() && source_exists && !self.guest_halted {
            let next = self.change(|next| {
                next.guest_halted = true;
                if !next.source.owner_has_units {
                    next.source.waiting.insert(Waiting::Halted);
                }
            });
            add(&|| "guest: halts".into(), false, next);
        }
        if self.cancellations != 0 {
            let cancelled = self.change(|next| next.cancellations -= 1);
            if source_exists {
                let next = cancelled.change(|next| {
                    next.source.waiting.insert(Waiting::Cancelled);
                });
                add(&|| "client: cancels on the source".into(), false, next);
            }
            if destination_exists {
                let next = cancelled.change(|next| {
                    next.destination.waiting.insert(Waiting::Cancelled);
                });
                add(&|| "client: cancels on the destination".into(), false, next);
            }
        }
        if self.teardowns != 0 {
            let removed = self.change(|next| {
                next.teardowns -= 1;
                next.loss_has_cause = true;
            });
            if source_exists {
                let next = removed.change(|next| {
                    next.client.stopped_source = true;
                    next.source.waiting.insert(Waiting::VmGone);
                });
                add(&|| "client: removes the source".into(), false, next);
            }
            if source_exists
                && (!self.source.core.is_needed() || self.has(Mistake::TeardownWithOldStatus))
            {
                let next = removed.change(|next| {
                    next.client.stopped_source = true;
                    next.torn_down = true;
                    next.source_event(SourceEvent::VmGone);
                });
                add(&|| "client: TeardownVM on the source".into(), false, next);
            }
            if destination_exists {
                let next = removed.change(|next| {
                    next.client.stopped_destination = true;
                    next.destination.waiting.insert(Waiting::VmGone);
                });
                add(&|| "client: removes the destination".into(), false, next);
            }
        }
        if self.failures != 0 {
            self.change(|next| {
                next.failures -= 1;
                // Only this check needs it.
                next.failed = next.torn_down || next.teardowns != 0;
            })
            .failures(source_exists, destination_exists, add);
        }
    }

    /// Whether an operation of a unit of the destination accesses the memory.
    fn needs_memory(&self, index: usize) -> bool {
        let destination = &self.destination;
        let unit = destination.units[index];
        let restores = unit.stage == Stage::Waiting
            && unit.operation == Operation::None
            && destination.receives
            && !destination.closes
            && self.states_sent[index]
            && destination.restore_allowed;
        restores || unit.operation == Operation::Start
    }

    fn failures(&self, source_exists: bool, destination_exists: bool, add: &mut Add<'_>) {
        let can = |kind| self.kinds.contains(&kind);
        // If pages are missing, each failure can cost the VM.
        let post_copy = self.transfer == Transfer::PostCopy;
        if self.connected && can(Failure::Connection) {
            let next = self.change(|next| {
                next.connected = false;
                next.loss_has_cause |= post_copy;
            });
            add(&|| "the connection is lost".into(), false, next);
        }
        if source_exists && self.source.returns.is_none() {
            if can(Failure::Transfer) {
                let next = self.change(|next| {
                    next.source.waiting.insert(Waiting::Failed);
                    next.loss_has_cause |= post_copy;
                });
                add(&|| "the source fails".into(), false, next);
            }
            let limited = match self.has(Mistake::LimitsTheMissingPages) {
                true => self.source.core.state() == SourceState::Ready,
                false => self.source.core.waits_for() == Some(SourceWait::Restore),
            };
            if limited && post_copy && can(Failure::Transfer) {
                let next = self.change(|next| next.source.waiting.insert(Waiting::Failed));
                add(&|| "the source does not wait longer".into(), false, next);
            }
            if self.source.tracking == Tracking::Starting && can(Failure::Transfer) {
                let next = self.change(|next| {
                    next.source.tracking = Tracking::Off;
                    next.source.walkers = Walkers::Idle;
                    next.source.waiting.insert(Waiting::Failed);
                });
                add(&|| "the tracking cannot start".into(), false, next);
            }
            for index in 0..UNITS {
                let unit = self.source.units[index];
                let saves = unit.stage == Stage::Stopped && unit.operation == Operation::None;
                if saves && can(Failure::Unit) {
                    let next = self.change(|next| {
                        next.source.units[index].operation = Operation::Failed;
                        next.source.waiting.insert(Waiting::Failed);
                    });
                    add(&|| format!("source: unit {index} fails"), false, next);
                }
            }
        }
        for index in 0..UNITS {
            let starts = self.source.units[index].operation == Operation::Start;
            if source_exists && starts && can(Failure::Unit) {
                let next = self.change(|next| {
                    let source = &mut next.source;
                    if self.has(Mistake::IgnoresFailedStart) {
                        source.units[index].operation = Operation::None;
                        source.units[index].stage = Stage::Returned;
                        let last = source.units.iter().all(|u| u.stage == Stage::Returned);
                        let report = last.then_some(Report::Step(UnitStep::Returned));
                        source.reports.extend(report);
                        return;
                    }
                    source.units[index].operation = Operation::Failed;
                    source.start_failed = true;
                    next.loss_has_cause = true;
                });
                add(
                    &|| format!("source: unit {index} does not start"),
                    false,
                    next,
                );
            }
        }
        if can(Failure::Resource) {
            self.resource_failures(source_exists, add);
        }
        if source_exists && can(Failure::Worker) {
            let next = self.change(|next| next.source.life = Life::Terminated);
            add(&|| "the source terminates".into(), false, next);
        }
        if destination_exists {
            if self.destination.core.result().is_none() && can(Failure::Transfer) {
                let next = self.change(|next| {
                    next.destination.waiting.insert(Waiting::Failed);
                    next.loss_has_cause |= post_copy;
                });
                add(&|| "the destination fails".into(), false, next);
            }
            for index in 0..UNITS {
                let operation = self.destination.units[index].operation;
                let starts = operation == Operation::Start;
                let waits = operation == Operation::WaitsForPage;
                if (self.needs_memory(index) || waits) && can(Failure::Unit) {
                    let next = self.change(|next| {
                        let destination = &mut next.destination;
                        destination.units[index].operation = Operation::Failed;
                        destination.waiting.insert(Waiting::UnitFailed);
                        next.loss_has_cause |= index == PROCESSORS && starts || post_copy;
                    });
                    add(&|| format!("destination: unit {index} fails"), false, next);
                }
            }
        }
        if self.destination.life == Life::Alive && can(Failure::Worker) {
            let reports = self.destination.to_controller.len();
            let first = if self.loses_reports { 0 } else { reports };
            for kept in first..=reports {
                let next = self.change(|next| {
                    next.destination.life = Life::Terminated;
                    next.destination.to_controller.truncate(kept);
                    next.connected = false;
                });
                add(&|| "the destination terminates".into(), false, next);
            }
        }
    }

    fn resource_failures(&self, source_exists: bool, add: &mut Add<'_>) {
        let source = &self.source;
        if source_exists && source.resource == Resource::Closing {
            let next = self.change(|next| {
                next.source.resource = Resource::Open;
                // Its task has ended.
                next.source.release_allowed = false;
                next.source.waiting.insert(Waiting::Failed);
            });
            add(
                &|| "source: the resource cannot be closed".into(),
                false,
                next,
            );
        }
        if source_exists && source.resource == Resource::Opening {
            let next = self.change(|next| {
                next.source.resource = Resource::Closed;
                next.source.reopens = false;
                next.source.reports.push_back(Report::ReopenFailed);
            });
            add(
                &|| "source: the resource cannot be opened".into(),
                false,
                next,
            );
        }
        if self.destination.resource == Resource::Opening {
            let next = self.change(|next| {
                next.destination.resource = Resource::CannotOpen;
                next.destination.waiting.insert(Waiting::UnitFailed);
            });
            add(
                &|| "destination: the resource cannot be opened".into(),
                false,
                next,
            );
        }
    }
}

/// How many tasks do a step.
fn participants(step: UnitStep, resource: Resource) -> usize {
    let resources =
        matches!(step, UnitStep::Released | UnitStep::Attached) && resource != Resource::None;
    UNITS + usize::from(resources)
}

fn record(
    node: &'static str,
    state: impl std::fmt::Debug,
    event: String,
    next: impl std::fmt::Debug,
) {
    let row = (node, format!("{state:?}"), event, format!("{next:?}"));
    ROWS.with_borrow_mut(|rows| rows.insert(row));
}

impl World for Pair {
    fn steps(&self, with_names: bool) -> Vec<Step<Self>> {
        let mut steps = Vec::new();
        let mut add = |name: &dyn Fn() -> String, inside, next| {
            let name = if with_names { name() } else { String::new() };
            steps.push(Step { name, inside, next });
        };
        self.source_steps(&mut add);
        self.destination_steps(&mut add);
        self.controller_steps(&mut add);
        self.client_steps(&mut add);
        self.disturbances(&mut add);
        steps
    }

    fn check(&self) -> Result<(), String> {
        let Self {
            source,
            destination,
            status,
            client,
            ran,
            ..
        } = self;
        let source_terminated = source.life == Life::Terminated;
        let destination_terminated = destination.life == Life::Terminated;
        let fails = |condition: bool, error: &str| match condition {
            true => Err(error.to_owned()),
            false => Ok(()),
        };
        fails(
            self.runs_on_source() && (self.runs_on_destination() || *ran),
            "the VM runs on both nodes",
        )?;
        fails(
            source.resource.is_used() && destination.resource.is_used(),
            "both nodes use the resource",
        )?;
        let uses = |units: &[Unit]| units.iter().any(|unit| unit.uses_resource());
        fails(
            !source.resource.is_usable() && uses(&source.units)
                || !destination.resource.is_usable() && uses(&destination.units),
            "a unit runs without its resource",
        )?;
        fails(
            source.writes && uses(&destination.units) || destination.writes && uses(&source.units),
            "an old write can follow a new one",
        )?;
        fails(*ran && self.guest_halted, "a halted guest was migrated")?;
        fails(
            *ran && !client.resumed_destination,
            "the client did not want this",
        )?;
        fails(
            *ran && self.setup != Setup::Equal,
            "the nodes are not compatible",
        )?;
        fails(
            destination.units.iter().any(|u| u.stage != Stage::Waiting)
                && destination.memory == Memory::Incomplete,
            "a unit was restored before the memory",
        )?;
        fails(
            source.result == Some(Outcome::Succeeded)
                && destination.life == Life::Alive
                && destination.memory != Memory::Complete,
            "the transfer succeeded, but pages are missing",
        )?;
        fails(
            destination.life == Life::Ended && destination.memory != Memory::Complete,
            "the attempt has ended, but pages are missing",
        )?;
        fails(
            *ran && source.core.state() < SourceState::Ready && !source_terminated,
            "the source did not release the VM",
        )?;
        fails(
            status.ended && *ran && !status.vm_has_run,
            "the client does not know that the VM ran",
        )?;
        fails(
            status.ended
                && status.vm_has_run
                && !*ran
                && !(destination_terminated && destination.can_start),
            "the client believes that the VM ran",
        )?;
        fails(
            destination.cancelled && *ran,
            "the VM ran after a cancellation",
        )?;
        fails(
            matches!(source.walkers, Walkers::FinalPass | Walkers::MissingPages)
                && source
                    .units
                    .iter()
                    .any(|unit| unit.running || unit.stage == Stage::Original)
                && source.returns.is_none(),
            "the memory can still change",
        )?;
        fails(
            source.life == Life::Ended
                && (source.tracking != Tracking::Off || source.walkers != Walkers::Idle),
            "the tracking is still on",
        )?;
        fails(
            matches!(
                source.walkers,
                Walkers::Pass | Walkers::Flush | Walkers::FinalPass
            ) && source.tracking != Tracking::On,
            "a walker does not see all changes",
        )?;
        fails(
            self.paused && (self.runs_on_source() || self.runs_on_destination()),
            "a paused VM runs",
        )?;
        fails(
            self.paused && status.resumed && status.vm_has_run,
            "a paused VM ran",
        )?;
        // The VM continues in the state from before the migration.
        let returned = source.owner_has_units && source.returns == Some(false);
        fails(
            returned && source.units.iter().any(|unit| unit.running == self.paused),
            "a unit has another state than before",
        )?;
        let source_lost = matches!(source.life, Life::Gone | Life::Terminated);
        let has_cause = self.loss_has_cause
            || source_terminated
            || destination_terminated && (destination.can_start || status.resumed);
        fails(
            source_lost && status.ended && !has_cause,
            "the VM is lost without a reason",
        )?;
        fails(
            self.torn_down && *ran && destination.memory != Memory::Complete && !self.failed,
            "the teardown of the source ended the VM of the destination",
        )
    }

    fn is_end(&self) -> bool {
        match self.source.life {
            Life::Alive => false,
            // The VM continues on the source.
            Life::Ended => self.status.ended,
            Life::Gone | Life::Terminated => self.status.ended || self.status.resumed,
        }
    }

    fn succeeded(&self) -> bool {
        if self.setup != Setup::Equal {
            return self.source.life == Life::Ended && !self.ran;
        }
        self.status.resumed
            && self.source.result == Some(Outcome::Succeeded)
            && (self.paused || self.source.knows_blackout)
            && self.destination.core.state() == DestinationState::Ended
            && self.destination.resource.is_usable()
    }
}
