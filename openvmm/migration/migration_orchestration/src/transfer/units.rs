// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Moves the state units. Each unit has its own task and its own channel.
//!
//! The comments with the mark `PHASE 3` show where a unit will release and open
//! its external resources. The units have no functions for this yet.

use crate::clock::HostTime;
use crate::gate::Gate;
use crate::gate::all_open;
use crate::gate::gates;
use crate::protocol::MAX_STATE;
use crate::protocol::MessageType;
use crate::protocol::STATE_CHUNK;
use crate::protocol::StateUnitData;
use crate::protocol::decode_state;
use crate::protocol::encode_header;
use crate::protocol::unit_channel;
use crate::session::Session;
use crate::session::violation;
use crate::timeline::Timeline;
use crate::vm::Unit;
use crate::vm::UnitError;
use futures::FutureExt;
use mesh::CancelContext;
use migration_transport::Channel;
use migration_transport::Message;
use migration_transport::SendOptions;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use parking_lot::Mutex;
use std::pin::pin;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use thiserror::Error;
use vmcore::migration::MigrationContract;
use vmcore::migration::SaveSupport;

/// The name of the transfer in errors.
const STEP: &str = "transfer of the state";

/// If a unit fails, how long to wait for errors of the other units.
const OTHER_UNITS: Duration = Duration::from_secs(1);

/// What a unit did.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UnitStep {
    /// The source has stopped the unit.
    Stopped,
    /// The state of the unit is final.
    Saved,
    /// The unit has no external resources any more.
    Released,
    /// The unit has the state that it needs after the attempt.
    Returned,
    /// The destination has restored the unit.
    Restored,
    /// The unit has its external resources, and can start.
    Attached,
    /// The unit runs.
    Started,
}

/// What a task reports. The reports of all tasks arrive in their order.
#[derive(Debug)]
pub enum Report {
    Step(UnitStep),
    /// The transfer of the state failed.
    TransferFailed(MigrationError),
    UnitFailed(MigrationError),
    /// An operation needs more time than its limit. It can still end.
    UnitTimeout(MigrationError),
    /// All external resources are open again on the source.
    ResourcesReopened,
}

/// The result of a task. It has reported its error, or the attempt ends for
/// another reason.
#[derive(Debug)]
struct Ended;

/// An operation that each unit performs.
struct Operation {
    name: &'static str,
    /// The error of the attempt if the operation fails.
    reason: Reason,
    message: &'static str,
    /// Whether the other units continue after a failure. The error then contains
    /// all units that failed.
    independent: bool,
    /// Opens for each unit when its operation has ended. If the units are
    /// independent, this includes a failure.
    ended: Vec<Gate>,
    failed: Mutex<Vec<(usize, Item)>>,
}

impl Operation {
    fn new(name: &'static str, reason: Reason, message: &'static str, units: usize) -> Self {
        Self {
            name,
            reason,
            message,
            independent: true,
            ended: gates(units),
            failed: Mutex::default(),
        }
    }

    /// Each unit needs the success of others.
    fn dependent(mut self) -> Self {
        self.independent = false;
        self
    }

    async fn all_ended(&self) {
        all_open(&self.ended).await;
    }
}

/// How the units leave an attempt.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Return {
    /// The VM continues in the state from before the migration.
    Original,
    /// The VM does not exist any more.
    Stopped,
}

/// A unit does not keep its contract.
#[derive(Debug, Error)]
enum ContractViolation {
    #[error("the unit has no saved state, although it must have one")]
    MissingState,
    #[error("the unit has a saved state, although it must have none")]
    UnexpectedState,
    #[error("the saved state has {size} bytes, more than the limit of {limit} bytes")]
    StateTooLarge { size: u64, limit: u64 },
}

impl From<ContractViolation> for UnitError {
    fn from(error: ContractViolation) -> Self {
        Self::Failed(error.into())
    }
}

/// Checks that a unit has a saved state only if its contract says so. Otherwise, the other
/// node would silently ignore a missing state.
fn check_state(
    contract: &MigrationContract,
    state: Option<&[u8]>,
) -> Result<(), ContractViolation> {
    let limit = contract.max_state_size;
    match (&contract.save, state.map(|state| state.len() as u64)) {
        (SaveSupport::Yes { .. }, None) => Err(ContractViolation::MissingState),
        (SaveSupport::Yes { .. }, Some(size)) if size > limit => {
            Err(ContractViolation::StateTooLarge { size, limit })
        }
        (SaveSupport::Yes { .. }, Some(_)) => Ok(()),
        (_, None) => Ok(()),
        (_, Some(_)) => Err(ContractViolation::UnexpectedState),
    }
}

/// What the tasks of both nodes have in common.
struct Tasks<'a> {
    session: &'a Session,
    timeline: &'a Timeline,
    /// The name of each unit, and what its task does.
    activities: Vec<(String, Mutex<&'static str>)>,
    /// When the unit with the virtual processors started.
    processors_started: OnceLock<HostTime>,
    /// Opens when the transfer ends early. The tasks end their current
    /// operation, and wait for nothing else.
    aborted: Gate,
    reports: mesh::Sender<Report>,
    /// Open when the task of each unit does nothing for the transfer any more.
    transfer_ended: Vec<Gate>,
    direction: OnceLock<Return>,
    returning: Gate,
    returned: Vec<Gate>,
    /// A unit could not return to the state that it needs.
    lost: AtomicBool,
}

impl<'a> Tasks<'a> {
    fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        reports: mesh::Sender<Report>,
        names: Vec<String>,
    ) -> Self {
        let units = names.len();
        let activities = names.into_iter();
        Self {
            session,
            timeline,
            activities: activities
                .map(|name| (name, Mutex::new("waits for the start")))
                .collect(),
            processors_started: OnceLock::new(),
            aborted: Gate::default(),
            reports,
            transfer_ended: gates(units),
            direction: OnceLock::new(),
            returning: Gate::default(),
            returned: gates(units),
            lost: AtomicBool::new(false),
        }
    }

    fn report(&self, step: UnitStep) {
        self.reports.send(Report::Step(step));
    }

    /// Waits for something. `activity` describes what the unit waits for.
    async fn unless_aborted<T>(
        &self,
        index: usize,
        activity: &'static str,
        future: impl Future<Output = T>,
    ) -> Result<T, Ended> {
        *self.activities[index].1.lock() = activity;
        futures::select_biased! {
            () = pin!(self.aborted.wait().fuse()) => Err(Ended),
            result = pin!(future.fuse()) => Ok(result),
        }
    }

    /// Runs an operation of a unit to its end, because its effect would be
    /// unknown otherwise.
    async fn run<T>(
        &self,
        operation: &Operation,
        index: usize,
        name: &str,
        future: impl Future<Output = Result<T, UnitError>>,
    ) -> Result<T, Ended> {
        *self.activities[index].1.lock() = operation.name;
        let label = format!("{} {name}", operation.name);
        let mut future = pin!(self.timeline.time(&label, future));
        let limit = self.session.timeouts().step;
        let result = CancelContext::new()
            .with_timeout(limit)
            .until_cancelled(&mut future)
            .await;
        let result = match result {
            Ok(result) => result,
            Err(_) => {
                let error = format!("the {} is not complete after {limit:?}", operation.name);
                let error = self
                    .session
                    .local(operation.reason, operation.message)
                    .with(Item::new(name, error));
                self.reports.send(Report::UnitTimeout(error));
                future.await
            }
        };
        let (reason, error) = match result {
            Ok(value) => {
                operation.ended[index].open();
                return Ok(value);
            }
            Err(UnitError::InvalidState(error)) => (Reason::StateInvalid, error),
            Err(UnitError::Failed(error)) => (operation.reason, error),
        };
        let item = Item::from_error(name, &*error);
        operation.failed.lock().push((index, item));
        let others = async {
            if operation.independent {
                operation.ended[index].open();
                let _ = CancelContext::new()
                    .with_timeout(OTHER_UNITS)
                    .until_cancelled(operation.all_ended())
                    .await;
            }
        };
        self.unless_aborted(index, "failed", others).await?;
        let mut failed = std::mem::take(&mut *operation.failed.lock());
        if !failed.is_empty() {
            failed.sort_by_key(|&(index, _)| index);
            let mut error = self.session.local(reason, operation.message);
            error.items = failed.into_iter().map(|(_, item)| item).collect();
            self.reports.send(Report::UnitFailed(error));
        }
        Err(Ended)
    }

    /// Waits until nothing of the transfer is in progress, and until it is known
    /// what happens to the units.
    async fn transfer_ended(&self, index: usize) -> Return {
        self.transfer_ended[index].open();
        *self.activities[index].1.lock() = "waits for the end of the attempt";
        self.returning.wait().await;
        all_open(&self.transfer_ended).await;
        *self.direction.get().expect("the gate is open")
    }

    /// Brings a unit into the state that it needs after the attempt. No unit
    /// starts before all operations of the transfer have ended.
    async fn give_back(&self, index: usize, unit: &mut Unit, starts: bool) {
        let operation = if starts {
            // PHASE 3: the unit opens its external resources again.
            for &dependency in &unit.dependencies {
                self.returned[dependency].wait().await;
            }
            unit.control.start()
        } else {
            for &dependent in &unit.dependents {
                self.returned[dependent].wait().await;
            }
            unit.control.stop()
        };
        let mut operation = operation;
        let limit = self.session.timeouts().step;
        let mut limit = CancelContext::new().with_timeout(limit);
        let result = match limit.until_cancelled(&mut operation).await {
            Ok(result) => result,
            Err(_) => {
                // Nothing else can bring the VM back.
                tracing::error!(unit = unit.name, starts, "a unit does not answer");
                operation.await
            }
        };
        if starts && unit.processors && result.is_ok() {
            let _ = self.processors_started.set(HostTime::now());
        }
        if let Err(error) = result {
            tracing::error!(
                unit = unit.name,
                starts,
                error = &error as &dyn std::error::Error,
                "a unit cannot return to its state from before the migration"
            );
            self.lost.store(true, Ordering::Relaxed);
        }
        *self.activities[index].1.lock() = if starts { "runs" } else { "stopped" };
        self.returned[index].open();
    }

    fn inspect_units(&self, resp: &mut inspect::Response<'_>) {
        resp.child("units", |req| {
            let mut resp = req.respond();
            for (name, activity) in &self.activities {
                resp.field(name, *activity.lock());
            }
        });
    }

    fn end(&self, direction: Return) {
        let _ = self.direction.set(direction);
        self.returning.open();
    }
}

/// The tasks of the source.
pub struct SourceTasks<'a> {
    tasks: Tasks<'a>,
    /// Whether the VM ran before the migration.
    running: bool,
    /// Opens when the units may stop.
    pub stop_allowed: Gate,
    /// Opens when the state of all units is saved, and the guest did not halt.
    pub state_saved: Gate,
    stop: Operation,
    save: Operation,
    /// Open when the destination has received the state of each unit.
    sent: Vec<Gate>,
}

impl<'a> SourceTasks<'a> {
    pub fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        reports: mesh::Sender<Report>,
        names: Vec<String>,
        running: bool,
    ) -> Self {
        let units = names.len();
        Self {
            tasks: Tasks::new(session, timeline, reports, names),
            running,
            stop_allowed: Gate::default(),
            state_saved: Gate::default(),
            // A unit must not stop before the ones that depend on it.
            stop: Operation::new("stop", Reason::Internal, "the VM cannot be stopped", units)
                .dependent(),
            save: Operation::new(
                "save",
                Reason::SaveFailed,
                "the state of the VM cannot be saved",
                units,
            ),
            sent: gates(units),
        }
    }

    /// Ends the transfer. The units keep their current state.
    pub fn abort(&self) {
        self.tasks.aborted.open();
    }

    /// Brings all units into the state that they need after the attempt.
    pub fn end(&self, direction: Return) {
        self.abort();
        self.tasks.end(direction);
    }

    /// When the virtual processors ran again on this node.
    pub fn processors_started(&self) -> Option<HostTime> {
        self.tasks.processors_started.get().copied()
    }

    pub fn inspect(&self, resp: &mut inspect::Response<'_>) {
        self.tasks.inspect_units(resp);
    }

    /// Ends the transfer. When no unit does anything for it any more, opens the external
    /// resources again.
    pub async fn reopen_resources(&self) {
        // After a success, a unit can still wait for an acknowledgement.
        self.abort();
        all_open(&self.tasks.transfer_ended).await;
        // PHASE 3: external resources. The report follows the ones of the transfer.
        self.tasks.reports.send(Report::ResourcesReopened);
    }

    /// Whether the VM can continue after all units have returned.
    pub fn usable(&self) -> bool {
        !self.tasks.lost.load(Ordering::Relaxed)
    }

    /// Waits until the destination has received the state of all units.
    pub async fn all_sent(&self) {
        all_open(&self.sent).await;
    }

    /// Moves a unit through the blackout. `channel` returns its channel, which is
    /// open when the units may stop.
    pub async fn run(&self, index: usize, mut unit: Unit, channel: impl FnOnce() -> Channel) {
        let _ = self.transfer(index, &mut unit, channel).await;
        match self.tasks.transfer_ended(index).await {
            Return::Original if self.running => {
                self.tasks.give_back(index, &mut unit, true).await;
            }
            // The VM was paused, so each unit was already stopped.
            Return::Original => {}
            Return::Stopped => self.tasks.give_back(index, &mut unit, false).await,
        }
        self.tasks.report(UnitStep::Returned);
    }

    async fn transfer(
        &self,
        index: usize,
        unit: &mut Unit,
        channel: impl FnOnce() -> Channel,
    ) -> Result<(), Ended> {
        let tasks = &self.tasks;
        // PHASE 3: the unit prepares its stop while the VM runs.
        let blackout = self.stop_allowed.wait();
        tasks
            .unless_aborted(index, "waits for the blackout", blackout)
            .await?;
        for &dependent in &unit.dependents {
            let stopped = self.stop.ended[dependent].wait();
            tasks
                .unless_aborted(index, "waits until its dependents stop", stopped)
                .await?;
        }
        tasks
            .run(&self.stop, index, &unit.name, unit.control.stop())
            .await?;
        tasks.report(UnitStep::Stopped);
        // A unit that still runs can change this one, e.g. with an interrupt.
        let stopped = self.stop.all_ended();
        tasks
            .unless_aborted(index, "waits until all units stop", stopped)
            .await?;
        let save = async {
            let state = unit.control.save().await?;
            check_state(&unit.contract, state.as_deref())?;
            Ok(state)
        };
        let state = tasks.run(&self.save, index, &unit.name, save).await?;
        tasks.report(UnitStep::Saved);
        let send = async {
            let label = format!("send the state of {}", unit.name);
            let sent = self.send(channel(), state);
            let sent = tasks.timeline.time(&label, sent);
            let sent = tasks.unless_aborted(index, "sends its state", sent);
            if let Err(error) = sent.await? {
                tasks.reports.send(Report::TransferFailed(error));
                return Err(Ended);
            }
            self.sent[index].open();
            Ok(())
        };
        let release = async {
            // PHASE 3: the unit ends its outstanding I/O.
            let saved = self.state_saved.wait();
            tasks
                .unless_aborted(index, "waits until all units are saved", saved)
                .await?;
            // PHASE 3: the unit closes its external resources.
            tasks.report(UnitStep::Released);
            Ok(())
        };
        futures::future::try_join(send, release).await?;
        Ok(())
    }

    /// Sends the state. A unit without a state sends nothing.
    async fn send(&self, channel: Channel, state: Option<Vec<u8>>) -> Result<(), MigrationError> {
        let session = self.tasks.session;
        let (sender, _receiver) = channel.split();
        let header = encode_header(MessageType::STATE_UNIT_DATA, StateUnitData {});
        if let Some(state) = &state {
            // An empty state needs a message, too.
            let mut parts = state.chunks(STATE_CHUNK);
            let mut next = Some(parts.next().unwrap_or_default());
            while let Some(part) = next {
                let message = Message::new().copy(&header).copy(part);
                let _ticket = session
                    .step(STEP, sender.send(message, &SendOptions::default()))
                    .await?;
                session.progress();
                next = parts.next();
            }
        }
        session.step(STEP, sender.finish()).await
    }
}

/// The tasks of the destination.
pub struct DestinationTasks<'a> {
    tasks: Tasks<'a>,
    /// Opens when the memory is complete.
    pub memory_complete: Gate,
    /// Opens when the source does not use the resources of the VM any more.
    pub source_ready: Gate,
    /// Opens when the client wants to run the VM on this node.
    pub resumed: Gate,
    start_allowed: Gate,
    /// Whether the VM ran before, after `start_allowed` has opened.
    running: AtomicBool,
    restore: Operation,
    start: Operation,
    /// Open when the state of each unit has arrived.
    received: Vec<Gate>,
    /// The received bytes of all units.
    received_bytes: AtomicU64,
    /// The start of the processors was called.
    processors_ran: AtomicBool,
}

impl<'a> DestinationTasks<'a> {
    pub fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        reports: mesh::Sender<Report>,
        names: Vec<String>,
    ) -> Self {
        let units = names.len();
        Self {
            tasks: Tasks::new(session, timeline, reports, names),
            memory_complete: Gate::default(),
            source_ready: Gate::default(),
            resumed: Gate::default(),
            start_allowed: Gate::default(),
            running: AtomicBool::new(false),
            restore: Operation::new(
                "restore",
                Reason::RestoreFailed,
                "the state of the VM cannot be restored",
                units,
            ),
            // A unit must not start before the ones that it depends on.
            start: Operation::new("start", Reason::Internal, "the VM cannot be started", units)
                .dependent(),
            received: gates(units),
            received_bytes: AtomicU64::new(0),
            processors_ran: AtomicBool::new(false),
        }
    }

    /// Lets the units start, if the VM ran before.
    pub fn allow_start(&self, running: bool) {
        self.running.store(running, Ordering::Relaxed);
        self.start_allowed.open();
    }

    /// Ends the transfer, and stops all units that were started.
    pub fn end(&self) {
        self.tasks.aborted.open();
        self.tasks.end(Return::Stopped);
    }

    /// Waits until all units have stopped, after [`Self::end`].
    pub async fn all_returned(&self) {
        all_open(&self.tasks.returned).await;
    }

    /// When the virtual processors ran on this node.
    pub fn processors_started(&self) -> Option<HostTime> {
        self.tasks.processors_started.get().copied()
    }

    pub fn inspect(&self, resp: &mut inspect::Response<'_>) {
        self.tasks.inspect_units(resp);
    }

    /// Whether a processor of the VM can have run on this node.
    pub fn processors_ran(&self) -> bool {
        self.processors_ran.load(Ordering::Relaxed)
    }

    /// Waits until the memory and the state of all units have arrived.
    pub async fn all_received(&self) {
        all_open(&self.received).await;
        self.memory_complete.wait().await;
    }

    /// Moves a unit from its state to the running VM. `position` is its position
    /// on the source.
    pub async fn run(&self, index: usize, mut unit: Unit, position: usize, channel: Channel) {
        let _ = self.transfer(index, &mut unit, position, channel).await;
        self.tasks.transfer_ended(index).await;
        self.tasks.give_back(index, &mut unit, false).await;
    }

    async fn transfer(
        &self,
        index: usize,
        unit: &mut Unit,
        position: usize,
        channel: Channel,
    ) -> Result<(), Ended> {
        let tasks = &self.tasks;
        // The channel never waits for anything else, so that the nodes cannot
        // block each other.
        let label = format!("receive the state of {}", unit.name);
        let limit = unit.contract.max_state_size;
        let state = self.receive(position, channel, limit);
        let state = tasks.timeline.time(&label, state);
        let state = tasks.unless_aborted(index, "receives its state", state);
        let state = match state.await? {
            Ok(state) => state,
            Err(error) => {
                tasks.reports.send(Report::TransferFailed(error));
                return Err(Ended);
            }
        };
        self.received[index].open();
        if unit.contract.restore_uses_memory {
            let memory = self.memory_complete.wait();
            tasks
                .unless_aborted(index, "waits for the memory", memory)
                .await?;
        }
        for &dependency in &unit.dependencies {
            let restored = self.restore.ended[dependency].wait();
            tasks
                .unless_aborted(index, "waits until its dependencies are restored", restored)
                .await?;
        }
        let restore = async {
            check_state(&unit.contract, state.as_deref())
                .map_err(|error| UnitError::InvalidState(error.into()))?;
            match state {
                Some(state) => unit.control.restore(state).await,
                None => Ok(()),
            }
        };
        tasks.run(&self.restore, index, &unit.name, restore).await?;
        tasks.report(UnitStep::Restored);
        let source = self.source_ready.wait();
        tasks
            .unless_aborted(index, "waits for the source", source)
            .await?;
        let client = self.resumed.wait();
        tasks
            .unless_aborted(index, "waits for the client", client)
            .await?;
        // PHASE 3: the unit opens its external resources.
        tasks.report(UnitStep::Attached);
        let others = self.start_allowed.wait();
        tasks
            .unless_aborted(index, "waits until all units can start", others)
            .await?;
        if self.running.load(Ordering::Relaxed) {
            for &dependency in &unit.dependencies {
                let started = self.start.ended[dependency].wait();
                tasks
                    .unless_aborted(index, "waits until its dependencies run", started)
                    .await?;
            }
            if unit.processors {
                self.processors_ran.store(true, Ordering::Relaxed);
            }
            tasks
                .run(&self.start, index, &unit.name, unit.control.start())
                .await?;
            if unit.processors {
                let _ = tasks.processors_started.set(HostTime::now());
            }
            tasks.report(UnitStep::Started);
        }
        Ok(())
    }

    /// Returns `None` if the unit has no state.
    async fn receive(
        &self,
        position: usize,
        channel: Channel,
        limit: u64,
    ) -> Result<Option<Vec<u8>>, MigrationError> {
        let session = self.tasks.session;
        let key = unit_channel(position);
        let (_sender, mut receiver) = channel.split();
        let mut state = None::<Vec<u8>>;
        while let Some(message) = session.receive(STEP, &mut receiver).await? {
            let part =
                decode_state(message.data()).map_err(|error| session.invalid_data(&key, &error))?;
            let size = part.len() as u64;
            if self.received_bytes.fetch_add(size, Ordering::Relaxed) + size > MAX_STATE {
                let error = format!("more than {MAX_STATE} bytes of all units arrived");
                return Err(violation(session, &key, error));
            }
            let state = state.get_or_insert_default();
            if state.len() as u64 + size > limit {
                let error = format!("more than {limit} bytes of this unit arrived");
                return Err(violation(session, &key, error));
            }
            state.extend_from_slice(part);
            message.ack();
            session.progress();
        }
        Ok(state)
    }
}
