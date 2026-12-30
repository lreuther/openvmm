// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The external resources, for example the disks of the VM.
//!
//! The source closes them after all units have stopped, and the destination opens them when the
//! client wants to run the VM there. If the VM returns to the source, all of them must be open
//! before the first unit starts.

use super::DestinationTasks;
use super::Ended;
use super::Operation;
use super::PREPARE;
use super::Report;
use super::Return;
use super::SourceTasks;
use super::Tasks;
use super::UnitStep;
use super::phase_failed;
use crate::gate::all_open;
use crate::protocol::MAX_RESOURCES;
use crate::protocol::ResourceDescription;
use crate::transfer::checksums::merge;
use crate::vm::UnitError;
use futures::future::join_all;
use mesh::CancelContext;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use openvmm_defs::migration::ResourceState;
use openvmm_defs::migration::UnresolvedResource;
use parking_lot::Mutex;
use std::ops::Range;
use std::time::Duration;
use thiserror::Error;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletion;
use vmcore::migration::PhaseCompletionReport;
use vmcore::migration::ResourceFingerprint;
use vmcore::migration::ResourceProperties;

/// How long the units of a VM that has failed can take to stop. Nothing else is in progress then.
const STOP_LIMIT: Duration = Duration::from_secs(5);

/// How long the source waits for cached writes while the VM runs. The rest follows in the
/// blackout.
const FLUSH_LIMIT: Duration = Duration::from_secs(5);

/// An external resource. Its operations never overlap.
pub(super) struct Resource {
    /// `None` after the attempt.
    resource: futures::lock::Mutex<Option<Box<dyn ExternalResource>>>,
    state: Mutex<State>,
}

struct State {
    /// This node can use the resource.
    open: bool,
    /// Somebody opens the resource for this node.
    opening: bool,
    /// What this node must find when it opens the resource. Not known before the last owner
    /// has closed it.
    expected: Option<ExpectedContent>,
    /// The properties at the start of the attempt.
    properties: ResourceProperties,
    /// The addresses that the I/O can change that was in progress when the units stopped.
    changed_memory: Vec<Range<u64>>,
}

/// Why a resource does not continue.
#[derive(Debug, Error)]
enum ResourceError {
    #[error("not complete after {0:?}")]
    Late(Duration),
    #[error("the resource changed during the migration, from {0} to {1}")]
    Changed(String, String),
}

impl Resource {
    pub fn new(resource: Box<dyn ExternalResource>, open: bool) -> Self {
        Self {
            resource: futures::lock::Mutex::new(Some(resource)),
            state: Mutex::new(State {
                open,
                opening: false,
                expected: None,
                properties: Default::default(),
                changed_memory: Vec::new(),
            }),
        }
    }

    async fn get(
        &self,
    ) -> futures::lock::MappedMutexGuard<
        '_,
        Option<Box<dyn ExternalResource>>,
        Box<dyn ExternalResource>,
    > {
        let guard = self.resource.lock().await;
        futures::lock::MutexGuard::map(guard, |resource| {
            resource.as_mut().expect("the attempt has not ended")
        })
    }

    fn is_open(&self) -> bool {
        self.state.lock().open
    }

    /// Completes all I/O, and closes the resource. No unit runs.
    ///
    /// If this is dropped, the resource can still be open.
    async fn close(&self) {
        let mut resource = self.get().await;
        resource.complete_pending_io().await;
        if let Err(error) = resource.flush_cached_writes().await {
            // The guest gets the same error when it wants to be sure that its data is stored.
            tracing::error!(
                resource = resource.resource_name(),
                error = error.as_ref() as &dyn std::error::Error,
                "cached writes of an external resource can be lost"
            );
        }
        self.release(&mut **resource).await;
    }

    async fn release(&self, resource: &mut dyn ExternalResource) {
        let fingerprint = resource.release_ownership().await;
        let mut state = self.state.lock();
        state.expected = Some(ExpectedContent::AtLeast(fingerprint));
        state.open = false;
    }

    /// Opens the resource. Has no effect if it is open.
    ///
    /// If this is dropped, another process can still open it.
    async fn open(&self) -> anyhow::Result<()> {
        if self.is_open() {
            return Ok(());
        }
        let mut resource = self.get().await;
        let expected = self.state.lock().expected.clone();
        let expected = expected.expect("its last owner has closed it");
        self.state.lock().opening = true;
        let opened = resource.acquire_ownership(&expected).await;
        let mut state = self.state.lock();
        state.opening = false;
        state.open = opened.is_ok();
        opened
    }

    /// Returns whether this node can still use the resource, although no unit needs it.
    fn unresolved(&self) -> Option<ResourceState> {
        match &*self.state.lock() {
            State { opening: true, .. } => Some(ResourceState::Acquiring),
            State { open: true, .. } => Some(ResourceState::InUse),
            _ => None,
        }
    }

    /// Ends the use by this attempt.
    async fn give_back(&self) {
        let resource = self.resource.lock().await.take();
        // The next operation of the resource can be a new attempt, so this must not fail.
        if let Some(mut resource) = resource
            && let Err(error) = resource.set_io_tracking(false).await
        {
            tracing::error!(
                resource = resource.resource_name(),
                error = error.as_ref() as &dyn std::error::Error,
                "a resource does not stop to track its I/O"
            );
        }
    }

    /// Tells the resource about a phase.
    async fn enter_phase(&self, phase: MigrationPhase) -> PhaseCompletion {
        let (report, completion) = PhaseCompletionReport::new();
        let mut resource = self.get().await;
        resource.enter_migration_phase(phase, report).await;
        completion
    }
}

fn failed(error: anyhow::Error) -> UnitError {
    UnitError::Failed(error.into())
}

/// Runs an operation that can be dropped before its end.
async fn limited<T>(
    limit: Duration,
    operation: impl Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    let mut context = CancelContext::new().with_timeout(limit);
    match context.until_cancelled(operation).await {
        Ok(result) => result,
        Err(_) => Err(ResourceError::Late(limit).into()),
    }
}

impl Tasks<'_> {
    /// Returns the name of the resource of a task.
    fn resource(&self, index: usize) -> (&str, &Resource) {
        let resource = &self.resources[index - self.resources().start];
        (&self.activities[index].0, resource)
    }

    /// Runs an operation for each resource. Returns the errors of all of them.
    async fn for_all<'b, F: Future<Output = anyhow::Result<()>>>(
        &'b self,
        operation: &'static str,
        future: impl Fn(&'b Resource) -> F,
    ) -> Vec<Item> {
        let results = self.resources().map(|index| {
            let (name, resource) = self.resource(index);
            *self.activities[index].1.lock() = operation;
            let operation = self.until_end(operation, name, future(resource));
            async move {
                let error = operation.await.err()?;
                Some(Item::from_error(name, error.as_ref()))
            }
        });
        let results = results.collect::<Vec<_>>();
        join_all(results).await.into_iter().flatten().collect()
    }

    /// Reads what both nodes have to compare, and lets the resources prepare for the stop of the
    /// units.
    async fn describe_resources(&self) -> Result<Vec<ResourceDescription>, MigrationError> {
        let names = self.activities[self.resources()].iter();
        let mut names = names.map(|(name, _)| name).collect::<Vec<_>>();
        names.sort_unstable();
        if let Some(two) = names.windows(2).find(|two| two[0] == two[1]) {
            let message = "two external resources of the VM have the same name";
            let error = self.session.local(Reason::UnsupportedVm, message);
            return Err(error.with(Item::new(two[0], "not unique")));
        }
        if names.len() > MAX_RESOURCES {
            let message = "the VM has too many external resources";
            let error = self.session.local(Reason::UnsupportedVm, message);
            let text = format!("{} instead of at most {MAX_RESOURCES}", names.len());
            let item = Item::new("resources", text).values(MAX_RESOURCES, names.len());
            return Err(error.with(item));
        }
        // The VM still runs, so nothing depends on the end of this.
        let limit = self.session.timeouts().step;
        let read = self.for_all("prepare", |resource| {
            limited(limit, async {
                let mut guard = resource.get().await;
                guard.set_io_tracking(true).await?;
                let properties = guard.read_properties().await?;
                resource.state.lock().properties = properties;
                Ok(())
            })
        });
        let errors = read.await;
        if !errors.is_empty() {
            let message = "the external resources of the VM cannot be read";
            let mut error = self.session.local(Reason::ResourceUnavailable, message);
            error.items = errors;
            return Err(error);
        }
        let descriptions = self.resources().map(|index| {
            let (name, resource) = self.resource(index);
            ResourceDescription {
                name: name.into(),
                properties: resource.state.lock().properties.fixed.clone(),
            }
        });
        Ok(descriptions.collect())
    }

    /// Runs an operation of a resource.
    async fn run_resource<T>(
        &self,
        operation: &Operation,
        index: usize,
        future: impl Future<Output = anyhow::Result<T>>,
    ) -> Result<T, Ended> {
        let name = self.activities[index].0.clone();
        let future = async { future.await.map_err(failed) };
        self.run(operation, index, &name, future).await
    }

    /// Tells a resource that the VM runs on a node, and then that the attempt is over.
    async fn resource_leaves(&self, index: usize, resumed: Option<MigrationPhase>) {
        let resource = self.resource(index).1;
        let resumed = match resumed {
            Some(phase) => Some((phase, resource.enter_phase(phase).await)),
            None => None,
        };
        resource.enter_phase(MigrationPhase::MigrationEnded).await;
        resource.give_back().await;
        self.leave(index, resumed);
    }
}

impl SourceTasks<'_> {
    pub fn resources(&self) -> usize {
        self.tasks.resources.len()
    }

    /// Reads what the destination has to compare.
    pub async fn describe_resources(&self) -> Result<Vec<ResourceDescription>, MigrationError> {
        self.tasks.describe_resources().await
    }

    /// What the destination must find, in the order of the description.
    pub fn fingerprints(&self) -> Vec<Vec<u8>> {
        let resources = self.tasks.resources.iter();
        let fingerprints = resources.map(|resource| match &resource.state.lock().expected {
            Some(ExpectedContent::AtLeast(fingerprint)) => fingerprint.as_bytes().to_vec(),
            _ => unreachable!("this node has closed all of them"),
        });
        fingerprints.collect()
    }

    /// Waits until no I/O can change the memory any more. Returns the addresses that can have
    /// changed since the units stopped.
    pub async fn changed_by_pending_io(&self) -> Vec<Range<u64>> {
        self.finish.all_ended().await;
        let resources = self.tasks.resources.iter();
        let changed = resources.flat_map(|r| r.state.lock().changed_memory.clone());
        merge(changed.collect())
    }

    /// Moves a resource through the blackout.
    pub async fn run_resource(&self, index: usize) {
        let tasks = &self.tasks;
        let index = tasks.resources().start + index;
        let _ = self.transfer_resource(index).await;
        match tasks.transfer_ended(index).await {
            Return::Original => {
                if !self.all_returned().await {
                    // The end of the worker closes it.
                    return;
                }
                let node = self.resumed();
                let phase = node.map(|node| MigrationPhase::VmResumed { node });
                tasks.resource_leaves(index, phase).await;
            }
            Return::Stopped => {
                tasks.resource(index).1.give_back().await;
                tasks.left[index].open();
            }
        }
    }

    async fn transfer_resource(&self, index: usize) -> Result<(), Ended> {
        let tasks = &self.tasks;
        let (name, resource) = tasks.resource(index);
        if !self.prepared[index].is_open() && self.starts_preparation(index).await? {
            let flush = async { resource.get().await.flush_cached_writes().await };
            let limit = self.preparation_limit(FLUSH_LIMIT);
            let flush = tasks.until_aborted(limited(limit, flush));
            // This only makes the blackout shorter.
            if let Err(error) = flush.await? {
                phase_failed(name, PREPARE, error.as_ref());
            }
            self.prepared[index].open();
        }
        // A resource does not know which units use it.
        let stopped = self.units_stopped.wait();
        tasks.unless_aborted(index, "is in use", stopped).await?;
        let finish = async {
            let mut resource_guard = resource.get().await;
            let changed_memory = resource_guard.complete_pending_io().await;
            resource.state.lock().changed_memory = changed_memory;
            resource_guard.flush_cached_writes().await?;
            let properties = resource_guard.read_properties().await?;
            let expected = resource.state.lock().properties.clone();
            if properties != expected {
                let [expected, actual] = [expected, properties].map(|p| format!("{p:?}"));
                return Err(ResourceError::Changed(expected, actual).into());
            }
            Ok(())
        };
        tasks.run_resource(&self.finish, index, finish).await?;
        let saved = self.state_saved.wait();
        tasks
            .unless_aborted(index, "waits until all units are saved", saved)
            .await?;
        let close = async {
            resource.release(&mut **resource.get().await).await;
            Ok(())
        };
        tasks.run_resource(&self.close, index, close).await?;
        tasks.report(UnitStep::Released);
        Ok(())
    }

    /// Ends the transfer. When no task does anything for it any more, opens all closed
    /// resources again. If this is not possible, closes all of them.
    pub async fn reopen_resources(&self) {
        let tasks = &self.tasks;
        // After a success, a unit can still wait for an acknowledgement.
        self.abort();
        all_open(&tasks.transfer_ended).await;
        let errors = tasks.for_all("open again", Resource::open).await;
        // This follows the reports of the transfer.
        if errors.is_empty() {
            tasks.reports.send(Report::ResourcesReopened);
            return;
        }
        // No unit has used them.
        let close = tasks.for_all("close again", |resource| async {
            if resource.is_open() {
                resource.close().await;
            }
            Ok(())
        });
        close.await;
        let message = "an external resource of the VM cannot be opened again";
        let mut error = tasks.session.local(Reason::ResourceUnavailable, message);
        error.items = errors;
        tasks.reports.send(Report::ReopenFailed(error));
    }
}

impl DestinationTasks<'_> {
    pub fn resources(&self) -> usize {
        self.tasks.resources.len()
    }

    /// Reads what the destination compares with the source.
    pub async fn describe_resources(&self) -> Result<Vec<ResourceDescription>, MigrationError> {
        self.tasks.describe_resources().await
    }

    /// Sets what the source has left in a resource.
    pub fn set_fingerprint(&self, index: usize, fingerprint: ResourceFingerprint) {
        let expected = ExpectedContent::Exactly(fingerprint);
        self.tasks.resources[index].state.lock().expected = Some(expected);
    }

    /// Opens a resource, and keeps it until the end of the attempt.
    pub async fn run_resource(&self, index: usize) {
        let index = self.tasks.resources().start + index;
        let _ = self.transfer_resource(index).await;
        self.tasks.transfer_ended(index).await;
    }

    async fn transfer_resource(&self, index: usize) -> Result<(), Ended> {
        let tasks = &self.tasks;
        let resource = tasks.resource(index).1;
        let source = self.source_ready.wait();
        tasks
            .unless_aborted(index, "waits for the source", source)
            .await?;
        let client = self.resumed.wait();
        tasks
            .unless_aborted(index, "waits for the client", client)
            .await?;
        tasks
            .run_resource(&self.open, index, resource.open())
            .await?;
        tasks.report(UnitStep::Attached);
        let resumed = match self.resumed(index).await? {
            Some(phase) => Some((phase, resource.enter_phase(phase).await)),
            None => None,
        };
        let ended = self.migration_ended.wait();
        tasks.unless_aborted(index, "is in use", ended).await?;
        resource.enter_phase(MigrationPhase::MigrationEnded).await;
        tasks.leave(index, resumed);
        Ok(())
    }

    /// Ends the use of all resources, because the VM stays here.
    pub async fn give_back_resources(&self) {
        join_all(self.tasks.resources.iter().map(Resource::give_back)).await;
    }

    /// After [`Self::end`], waits until all units have stopped, and then closes all resources.
    ///
    /// Returns what can still be in use after the time limits, for example because a write does
    /// not end. The other node must not use this before the process of this node has ended.
    pub async fn clean_up(&self) -> Vec<UnresolvedResource> {
        let tasks = &self.tasks;
        let limit = tasks.session.timeouts().step;
        // An operation that has started must end first, because it can open a resource.
        let ended = Tasks::within(limit, all_open(&tasks.transfer_ended)).await;
        let stopped = all_open(&tasks.stopped);
        let units_stopped = ended && Tasks::within(STOP_LIMIT, stopped).await;
        let unresolved = |index: usize, state| UnresolvedResource {
            name: tasks.activities[index].0.clone(),
            state,
        };
        // The other units only wait for these.
        let unit_ended = match ended {
            true => &tasks.stopped,
            false => &tasks.transfer_ended,
        };
        let units = tasks.units().filter(|&unit| !unit_ended[unit].is_open());
        let units = units.map(|unit| unresolved(unit, ResourceState::Unknown));
        let mut result = units.collect::<Vec<_>>();
        let resources = tasks.resources().map(async |index| {
            let (name, resource) = tasks.resource(index);
            if !units_stopped {
                return resource.unresolved().map(|state| unresolved(index, state));
            }
            if !resource.is_open() {
                return None;
            }
            *tasks.activities[index].1.lock() = "closes";
            let close = tasks.until_end("close at the end", name, resource.close());
            let closed = Tasks::within(limit, close).await;
            (!closed).then(|| unresolved(index, ResourceState::Closing))
        });
        result.extend(join_all(resources).await.into_iter().flatten());
        result
    }
}
