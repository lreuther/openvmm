// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Moves the state units and the external resources.
//!
//! Each unit has its own task and its own channel, and each external resource has its own
//! task. No task of a resource waits for a unit, or the other way round. Only the gates
//! connect them.

mod resources;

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
use resources::Resource;
use std::ops::Range;
use std::pin::pin;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use thiserror::Error;
use vmcore::migration::ExternalResource;
use vmcore::migration::MigrationContract;
use vmcore::migration::MigrationNode;
use vmcore::migration::MigrationPhase;
use vmcore::migration::OnPhaseFailure;
use vmcore::migration::PhaseCompletion;
use vmcore::migration::PhaseCompletionReport;
use vmcore::migration::PhaseFailure;
use vmcore::migration::SaveSupport;

/// The name of the transfer in errors.
const STEP: &str = "transfer of the state";

const PREPARE: MigrationPhase = MigrationPhase::PrepareForBlackout;

/// If a unit fails, how long to wait for errors of the other units.
const OTHER_UNITS: Duration = Duration::from_secs(1);

/// What a unit or an external resource did.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UnitStep {
    /// The source has stopped the unit.
    Stopped,
    /// The state of the unit is final.
    Saved,
    /// The unit does not need its external resources any more, or a resource is closed.
    Released,
    /// The unit has the state that it needs after the attempt.
    Returned,
    /// The destination has restored the unit.
    Restored,
    /// The unit can start, or a resource is open.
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
    /// All external resources are open again on the source.
    ResourcesReopened,
    /// One of them cannot be opened. All are closed.
    ReopenFailed(MigrationError),
    /// A unit did not start again on the source. All units are stopped.
    ReturnFailed(MigrationError),
}

/// The result of a task. It has reported its error, or the attempt ends for
/// another reason.
#[derive(Debug)]
struct Ended;

/// An operation that each unit, or each external resource, performs.
///
/// It has no time limit: if nobody waited for its end, its effect would be unknown.
struct Operation {
    name: &'static str,
    /// The first task that performs it.
    first: usize,
    /// The error of the attempt if the operation fails.
    reason: Reason,
    message: &'static str,
    /// Whether the other units continue after a failure. The error then contains
    /// all units that failed.
    independent: bool,
    /// Whether the end of the transfer interrupts the operation. Only if it changes nothing, for
    /// example because it only waits.
    interruptible: bool,
    /// Opens for each unit when its operation has ended. If the units are
    /// independent, this includes a failure.
    ended: Vec<Gate>,
    failed: Mutex<Vec<(usize, Item)>>,
}

impl Operation {
    fn new(name: &'static str, reason: Reason, message: &'static str, tasks: Range<usize>) -> Self {
        Self {
            name,
            first: tasks.start,
            reason,
            message,
            independent: true,
            interruptible: false,
            ended: gates(tasks.len()),
            failed: Mutex::default(),
        }
    }

    /// Each unit needs the success of others.
    fn dependent(mut self) -> Self {
        self.independent = false;
        self
    }

    fn interruptible(mut self) -> Self {
        self.interruptible = true;
        self
    }

    /// The end of the operation of a task.
    fn ended(&self, index: usize) -> &Gate {
        &self.ended[index - self.first]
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

/// What the tasks of both nodes have in common. The tasks of the resources follow the ones of
/// the units.
struct Tasks<'a> {
    session: &'a Session,
    timeline: &'a Timeline,
    /// The name of each unit and each resource, and what its task does.
    activities: Vec<(String, Mutex<&'static str>)>,
    resources: Vec<Resource>,
    /// When the unit with the virtual processors started.
    processors_started: OnceLock<HostTime>,
    /// The start of the processors was called, after the VM had stopped on the source.
    processors_ran: AtomicBool,
    /// Opens when the transfer ends early. The tasks end their current
    /// operation, and wait for nothing else.
    aborted: Gate,
    reports: mesh::Sender<Report>,
    /// Open when each task does nothing for the transfer any more.
    transfer_ended: Vec<Gate>,
    direction: OnceLock<Return>,
    returning: Gate,
    /// Open when the start of each unit has ended, so that the VM continues on the source. This
    /// includes a failure.
    returned: Vec<Gate>,
    /// The units that did not start again on the source.
    not_returned: Mutex<Vec<Item>>,
    /// Open when each unit has stopped, because the VM does not run on this node any more.
    stopped: Vec<Gate>,
    /// Open when each unit and each resource knows that the attempt is over.
    left: Vec<Gate>,
}

impl<'a> Tasks<'a> {
    fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        reports: mesh::Sender<Report>,
        units: &[Unit],
        resources: Vec<Box<dyn ExternalResource>>,
        open: bool,
    ) -> Self {
        let names = units.iter().map(|unit| unit.name.clone());
        let resource_names = resources.iter().map(|r| r.resource_name().to_owned());
        let activities = names
            .chain(resource_names)
            .map(|name| (name, Mutex::new("waits for the start")))
            .collect::<Vec<_>>();
        let tasks = activities.len();
        let resources = resources.into_iter();
        Self {
            session,
            timeline,
            activities,
            resources: resources.map(|r| Resource::new(r, open)).collect(),
            processors_started: OnceLock::new(),
            processors_ran: AtomicBool::new(false),
            aborted: Gate::default(),
            reports,
            transfer_ended: gates(tasks),
            direction: OnceLock::new(),
            returning: Gate::default(),
            returned: gates(units.len()),
            not_returned: Mutex::default(),
            stopped: gates(units.len()),
            left: gates(tasks),
        }
    }

    fn units(&self) -> Range<usize> {
        0..self.returned.len()
    }

    /// The tasks of the resources.
    fn resources(&self) -> Range<usize> {
        self.returned.len()..self.activities.len()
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
        self.until_aborted(future).await
    }

    async fn until_aborted<T>(&self, future: impl Future<Output = T>) -> Result<T, Ended> {
        futures::select_biased! {
            () = pin!(self.aborted.wait().fuse()) => Err(Ended),
            result = pin!(future.fuse()) => Ok(result),
        }
    }

    /// Runs an operation of a unit or a resource.
    async fn run<T>(
        &self,
        operation: &Operation,
        index: usize,
        name: &str,
        future: impl Future<Output = Result<T, UnitError>>,
    ) -> Result<T, Ended> {
        *self.activities[index].1.lock() = operation.name;
        let label = format!("{} {name}", operation.name);
        let result = self.timeline.time(&label, future);
        let result = self.until_end(operation.name, name, result);
        let result = match operation.interruptible {
            true => self.until_aborted(result).await?,
            false => result.await,
        };
        let (reason, error) = match result {
            Ok(value) => {
                operation.ended(index).open();
                return Ok(value);
            }
            Err(UnitError::InvalidState(error)) => (Reason::StateInvalid, error),
            Err(UnitError::Failed(error)) => (operation.reason, error),
        };
        let item = Item::from_error(name, &*error);
        operation.failed.lock().push((index, item));
        let others = async {
            if operation.independent {
                operation.ended(index).open();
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

    /// Starts a unit again, because the VM continues on the source. No unit starts before all
    /// operations of the transfer have ended.
    ///
    /// After a failure, no other unit starts: the VM is lost, and a dependent of the failed unit
    /// must not run without it.
    async fn start_again(&self, index: usize, unit: &mut Unit, vm_was_stopped: bool) {
        for &dependency in &unit.dependencies {
            self.returned[dependency].wait().await;
        }
        if self.not_returned.lock().is_empty() {
            if unit.processors && vm_was_stopped {
                self.processors_ran.store(true, Ordering::Relaxed);
            }
            let start = unit.control.start();
            match self.until_end("start again", &unit.name, start).await {
                Ok(()) => {
                    if unit.processors {
                        let _ = self.processors_started.set(HostTime::now());
                    }
                    *self.activities[index].1.lock() = "runs";
                }
                Err(UnitError::Failed(error) | UnitError::InvalidState(error)) => {
                    tracing::error!(
                        unit = unit.name,
                        error = error.as_ref() as &dyn std::error::Error,
                        "a unit cannot start again"
                    );
                    let item = Item::from_error(&unit.name, &*error);
                    self.not_returned.lock().push(item);
                }
            }
        }
        self.returned[index].open();
    }

    /// Stops a unit, because the VM does not run on this node any more.
    async fn stop(&self, index: usize, unit: &mut Unit) {
        for &dependent in &unit.dependents {
            self.stopped[dependent].wait().await;
        }
        let stop = unit.control.stop();
        if let Err(error) = self.until_end("stop at the end", &unit.name, stop).await {
            tracing::error!(
                unit = unit.name,
                error = &error as &dyn std::error::Error,
                "a unit cannot be stopped"
            );
        }
        *self.activities[index].1.lock() = "stopped";
        self.stopped[index].open();
    }

    /// Whether `future` completes in time. The caller must know what this means.
    async fn within(limit: Duration, future: impl Future<Output = ()>) -> bool {
        let mut context = CancelContext::new().with_timeout(limit);
        context.until_cancelled(future).await.is_ok()
    }

    /// Runs a local operation to its end. Writes warnings if this needs much time, but does
    /// nothing else then.
    ///
    /// `name` is the unit or the resource.
    async fn until_end<T>(
        &self,
        operation: &str,
        name: &str,
        future: impl Future<Output = T>,
    ) -> T {
        let mut future = pin!(future);
        let start = Instant::now();
        let first_warning = self.session.timeouts().first_warning();
        let mut threshold = first_warning;
        loop {
            let rest = threshold.saturating_sub(start.elapsed());
            let mut context = CancelContext::new().with_timeout(rest);
            let result = context.until_cancelled(&mut future).await;
            let elapsed = start.elapsed();
            match result {
                Ok(result) => {
                    if threshold != first_warning {
                        tracing::warn!(operation, name, ?elapsed, "a slow operation has ended");
                    }
                    return result;
                }
                Err(_) => {
                    tracing::warn!(
                        operation,
                        name,
                        ?elapsed,
                        transfer_ended = self.aborted.is_open(),
                        "an operation needs much time"
                    );
                    threshold = threshold.saturating_mul(2);
                }
            }
        }
    }

    /// Tells a unit about a phase, if its contract contains this phase.
    async fn enter_phase(&self, unit: &mut Unit, phase: MigrationPhase) -> Option<PhaseCompletion> {
        unit.contract.phase(phase)?;
        let (report, completion) = PhaseCompletionReport::new();
        match unit.control.enter_migration_phase(phase, report).await {
            Ok(()) => Some(completion),
            Err(error) => {
                phase_failed(&unit.name, phase, &error);
                None
            }
        }
    }

    /// Tells a unit that the VM runs on `node`, and then that the attempt is over.
    async fn unit_leaves(&self, index: usize, unit: &mut Unit, resumed: Option<MigrationNode>) {
        let mut resumed_completion = None;
        if let Some(node) = resumed {
            let phase = MigrationPhase::VmResumed { node };
            resumed_completion = self.enter_phase(unit, phase).await.map(|c| (phase, c));
        }
        self.enter_phase(unit, MigrationPhase::MigrationEnded).await;
        self.leave(index, resumed_completion);
    }

    fn leave(&self, index: usize, resumed: Option<(MigrationPhase, PhaseCompletion)>) {
        // Nobody waits for this phase.
        if let Some((phase, completion)) = resumed
            && let Some(Err(error @ PhaseFailure::Failed(_))) = completion.wait().now_or_never()
        {
            phase_failed(&self.activities[index].0, phase, &error);
        }
        self.left[index].open();
    }

    fn inspect(&self, resp: &mut inspect::Response<'_>) {
        for (name, tasks) in [("units", self.units()), ("resources", self.resources())] {
            resp.child(name, |req| {
                let mut resp = req.respond();
                for (name, activity) in &self.activities[tasks] {
                    resp.field(name, *activity.lock());
                }
            });
        }
    }

    fn end(&self, direction: Return) {
        let _ = self.direction.set(direction);
        self.returning.open();
    }
}

/// Nothing waits for most phases, but a failure must not be silent.
fn phase_failed(name: &str, phase: MigrationPhase, error: &(dyn std::error::Error + 'static)) {
    tracing::warn!(
        name,
        ?phase,
        error,
        "a part of the VM did not handle a phase of the migration"
    );
}

/// The tasks of the source.
pub struct SourceTasks<'a> {
    tasks: Tasks<'a>,
    /// Whether the VM ran before the migration.
    running: bool,
    /// Opens when the units prepare their stop, while the VM runs. Without this, no unit does
    /// so before `stop_allowed`.
    pub prepare_allowed: Gate,
    /// Open when each unit and each resource is prepared.
    prepared: Vec<Gate>,
    /// Opens when the units may stop.
    pub stop_allowed: Gate,
    /// Opens when all units have stopped, and the guest did not halt. Nobody uses the external
    /// resources any more.
    pub units_stopped: Gate,
    /// Opens when the state of all units is saved, and the guest did not halt.
    pub state_saved: Gate,
    stop: Operation,
    save: Operation,
    /// All operations of a resource, except for its end.
    finish: Operation,
    close: Operation,
    /// Open when the destination has received the state of each unit.
    sent: Vec<Gate>,
}

impl<'a> SourceTasks<'a> {
    pub fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        reports: mesh::Sender<Report>,
        units: &[Unit],
        resources: Vec<Box<dyn ExternalResource>>,
        running: bool,
    ) -> Self {
        let prepares = units
            .iter()
            .map(|unit| unit.contract.phase(PREPARE).is_some());
        let prepares = prepares.chain(resources.iter().map(|resource| resource.caches_writes()));
        let prepares = prepares.collect::<Vec<_>>();
        let tasks = Tasks::new(session, timeline, reports, units, resources, true);
        let prepared = gates(tasks.activities.len());
        for (gate, prepares) in prepared.iter().zip(prepares) {
            if !prepares {
                gate.open();
            }
        }
        const CANNOT_CLOSE: &str = "an external resource of the VM cannot be closed";
        let (units, resources) = (tasks.units(), tasks.resources());
        Self {
            tasks,
            running,
            prepare_allowed: Gate::default(),
            prepared,
            stop_allowed: Gate::default(),
            units_stopped: Gate::default(),
            state_saved: Gate::default(),
            // A unit must not stop before the ones that depend on it.
            stop: Operation::new(
                "stop",
                Reason::Internal,
                "the VM cannot be stopped",
                units.clone(),
            )
            .dependent(),
            save: Operation::new(
                "save",
                Reason::SaveFailed,
                "the state of the VM cannot be saved",
                units.clone(),
            ),
            finish: Operation::new(
                "finish the I/O of",
                Reason::ReleaseFailed,
                CANNOT_CLOSE,
                resources.clone(),
            )
            .interruptible(),
            close: Operation::new("close", Reason::ReleaseFailed, CANNOT_CLOSE, resources),
            sent: gates(units.len()),
        }
    }

    /// Whether a unit or a resource can do something that makes the blackout shorter.
    pub fn needs_preparation(&self) -> bool {
        self.running && self.prepared.iter().any(|prepared| !prepared.is_open())
    }

    /// Waits until all units and resources are prepared, or can do no more.
    pub async fn all_prepared(&self) {
        all_open(&self.prepared).await;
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
        self.tasks.inspect(resp);
    }

    /// Whether a processor can have run on this node after the VM had stopped.
    pub fn processors_ran(&self) -> bool {
        self.tasks.processors_ran.load(Ordering::Relaxed)
    }

    /// Waits until the destination has received the state of all units.
    pub async fn all_sent(&self) {
        all_open(&self.sent).await;
    }

    /// Moves a unit through the blackout. `channel` returns its channel, which is
    /// open when the units may stop.
    pub async fn run(&self, index: usize, mut unit: Unit, channel: impl FnOnce() -> Channel) {
        let _ = self.transfer(index, &mut unit, channel).await;
        let tasks = &self.tasks;
        match tasks.transfer_ended(index).await {
            Return::Original => {
                match self.running {
                    true => {
                        let vm_was_stopped = self.stop_allowed.is_open();
                        tasks.start_again(index, &mut unit, vm_was_stopped).await;
                    }
                    // Each unit was already stopped.
                    false => tasks.returned[index].open(),
                }
                if !self.all_returned().await {
                    tasks.stop(index, &mut unit).await;
                    all_open(&tasks.stopped).await;
                    if index == 0 {
                        tasks.reports.send(Report::ReturnFailed(self.lost()));
                    }
                    return;
                }
                tasks.unit_leaves(index, &mut unit, self.resumed()).await;
            }
            Return::Stopped => {
                tasks.stop(index, &mut unit).await;
                tasks.left[index].open();
            }
        }
        // The owner of the VM gets the resources together with the units.
        all_open(&tasks.left).await;
        tasks.report(UnitStep::Returned);
    }

    /// Waits until the start of all units has ended. Returns whether the VM is in the state from
    /// before the migration.
    async fn all_returned(&self) -> bool {
        all_open(&self.tasks.returned).await;
        self.tasks.not_returned.lock().is_empty()
    }

    /// Returns why the VM is lost.
    fn lost(&self) -> MigrationError {
        let message = "the VM cannot start again on the source";
        let mut error = self.tasks.session.local(Reason::Internal, message);
        error.items = self.tasks.not_returned.lock().clone();
        error
    }

    /// Whether the processors run again after an interruption.
    fn resumed(&self) -> Option<MigrationNode> {
        (self.running && self.stop_allowed.is_open()).then_some(MigrationNode::Source)
    }

    /// Lets a unit prepare its stop while the VM runs, if this has an advantage.
    async fn prepare(&self, index: usize, unit: &mut Unit) -> Result<(), Ended> {
        let Some(contract) = unit.contract.phase(PREPARE).cloned() else {
            return Ok(());
        };
        if !self.starts_preparation(index).await? {
            return Ok(());
        }
        let tasks = &self.tasks;
        let name = unit.name.clone();
        let error = |reason, item| {
            let message = "a part of the VM is not prepared for its stop";
            tasks.session.local(reason, message).with(item)
        };
        let allowed = self.preparation_limit(contract.limit);
        let deadline = Instant::now() + allowed;
        let late = || {
            let text = format!("not complete after {allowed:?}");
            error(Reason::PreparationTimeout, Item::new(&name, text))
        };
        let limit = || {
            let rest = deadline.saturating_duration_since(Instant::now());
            CancelContext::new().with_timeout(rest)
        };
        let (report, completion) = PhaseCompletionReport::new();
        let result = {
            let mut entered = pin!(unit.control.enter_migration_phase(PREPARE, report));
            match limit().until_cancelled(&mut entered).await {
                Ok(result) => result,
                Err(_) => {
                    // The unit does not answer any more, so it could not be stopped either.
                    tasks.reports.send(Report::UnitFailed(late()));
                    let _ = entered.await;
                    return Err(Ended);
                }
            }
        };
        let result = match result {
            Ok(()) => match tasks
                .until_aborted(limit().until_cancelled(completion.wait()))
                .await?
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(failure)) => {
                    let item = Item::from_error(&name, &failure);
                    Err(error(Reason::PreparationTimeout, item))
                }
                Err(_) => Err(late()),
            },
            Err(failure) => Err(error(Reason::Internal, Item::from_error(&name, &failure))),
        };
        match (result, contract.on_failure) {
            (Ok(()), _) => {}
            (Err(error), OnPhaseFailure::Continue) => phase_failed(&name, PREPARE, &error),
            (Err(error), OnPhaseFailure::Abort) => {
                tasks.reports.send(Report::UnitFailed(error));
                return Err(Ended);
            }
        }
        self.prepared[index].open();
        Ok(())
    }

    /// The destination waits for the content of the VM meanwhile, and has a similar limit.
    fn preparation_limit(&self, limit: Duration) -> Duration {
        limit.min(self.tasks.session.timeouts().step / 2)
    }

    /// Waits until the preparation starts. Returns `false` if the blackout starts without it.
    async fn starts_preparation(&self, index: usize) -> Result<bool, Ended> {
        let either = async {
            futures::select_biased! {
                () = pin!(self.prepare_allowed.wait().fuse()) => true,
                () = pin!(self.stop_allowed.wait().fuse()) => false,
            }
        };
        self.tasks.unless_aborted(index, "runs", either).await
    }

    async fn transfer(
        &self,
        index: usize,
        unit: &mut Unit,
        channel: impl FnOnce() -> Channel,
    ) -> Result<(), Ended> {
        let tasks = &self.tasks;
        self.prepare(index, unit).await?;
        let blackout = self.stop_allowed.wait();
        tasks
            .unless_aborted(index, "waits for the blackout", blackout)
            .await?;
        for &dependent in &unit.dependents {
            let stopped = self.stop.ended(dependent).wait();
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
            let saved = self.state_saved.wait();
            tasks
                .unless_aborted(index, "waits until all units are saved", saved)
                .await?;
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
    /// Opens when the virtual processors run.
    processors_run: Gate,
    /// Opens when the transfer has succeeded, and the VM is in its state from before.
    pub migration_ended: Gate,
    restore: Operation,
    open: Operation,
    start: Operation,
    /// Open when the state of each unit has arrived.
    received: Vec<Gate>,
    /// The received bytes of all units.
    received_bytes: AtomicU64,
}

impl<'a> DestinationTasks<'a> {
    pub fn new(
        session: &'a Session,
        timeline: &'a Timeline,
        reports: mesh::Sender<Report>,
        units: &[Unit],
        resources: Vec<Box<dyn ExternalResource>>,
    ) -> Self {
        let tasks = Tasks::new(session, timeline, reports, units, resources, false);
        let (units, resources) = (tasks.units(), tasks.resources());
        Self {
            tasks,
            memory_complete: Gate::default(),
            source_ready: Gate::default(),
            resumed: Gate::default(),
            start_allowed: Gate::default(),
            running: AtomicBool::new(false),
            processors_run: Gate::default(),
            migration_ended: Gate::default(),
            restore: Operation::new(
                "restore",
                Reason::RestoreFailed,
                "the state of the VM cannot be restored",
                units.clone(),
            ),
            open: Operation::new(
                "open",
                Reason::ResourceUnavailable,
                "an external resource of the VM cannot be opened",
                resources,
            ),
            // A unit must not start before the ones that it depends on.
            start: Operation::new(
                "start",
                Reason::Internal,
                "the VM cannot be started",
                units.clone(),
            )
            .dependent(),
            received: gates(units.len()),
            received_bytes: AtomicU64::new(0),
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

    /// Waits until all units and resources know that the migration has ended.
    pub async fn all_left(&self) {
        all_open(&self.tasks.left).await;
    }

    /// When the virtual processors ran on this node.
    pub fn processors_started(&self) -> Option<HostTime> {
        self.tasks.processors_started.get().copied()
    }

    pub fn inspect(&self, resp: &mut inspect::Response<'_>) {
        self.tasks.inspect(resp);
    }

    /// Whether a processor of the VM can have run on this node.
    pub fn processors_ran(&self) -> bool {
        self.tasks.processors_ran.load(Ordering::Relaxed)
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
        self.tasks.stop(index, &mut unit).await;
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
            let restored = self.restore.ended(dependency).wait();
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
        tasks.report(UnitStep::Attached);
        let others = self.start_allowed.wait();
        tasks
            .unless_aborted(index, "waits until all units can start", others)
            .await?;
        if self.running.load(Ordering::Relaxed) {
            for &dependency in &unit.dependencies {
                let started = self.start.ended(dependency).wait();
                tasks
                    .unless_aborted(index, "waits until its dependencies run", started)
                    .await?;
            }
            if unit.processors {
                tasks.processors_ran.store(true, Ordering::Relaxed);
            }
            tasks
                .run(&self.start, index, &unit.name, unit.control.start())
                .await?;
            if unit.processors {
                let _ = tasks.processors_started.set(HostTime::now());
                self.processors_run.open();
            }
            tasks.report(UnitStep::Started);
        }
        let resumed = self.resumed(index).await?;
        let resumed = match resumed {
            Some(phase) => tasks.enter_phase(unit, phase).await.map(|c| (phase, c)),
            None => None,
        };
        let ended = self.migration_ended.wait();
        tasks.unless_aborted(index, "runs", ended).await?;
        tasks
            .enter_phase(unit, MigrationPhase::MigrationEnded)
            .await;
        tasks.leave(index, resumed);
        Ok(())
    }

    /// Waits until the processors run. Returns `None` if the VM stays paused.
    async fn resumed(&self, index: usize) -> Result<Option<MigrationPhase>, Ended> {
        let allowed = self.start_allowed.wait();
        let tasks = &self.tasks;
        tasks
            .unless_aborted(index, "waits until all units can start", allowed)
            .await?;
        if !self.running.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let run = self.processors_run.wait();
        tasks
            .unless_aborted(index, "waits until the processors run", run)
            .await?;
        let node = MigrationNode::Destination;
        Ok(Some(MigrationPhase::VmResumed { node }))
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
