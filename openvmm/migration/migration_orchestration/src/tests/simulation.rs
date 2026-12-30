// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A VM that consists of memory, simulated state units, and simulated external resources.

use super::memory::TestMemory;
use crate::Owner;
use crate::OwnerEvent;
use crate::OwnerRequest;
use crate::Unit;
use crate::UnitControl;
use crate::UnitError;
use crate::Vm;
use futures::FutureExt;
use futures::future::BoxFuture;
use memory_range::MemoryRange;
use mesh::CancelContext;
use mesh::rpc::Rpc;
use migration_transport_defs::Role;
use openvmm_defs::migration::GuestEvent;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::PrepareTeardownRpc;
use openvmm_defs::migration::ResumeMigratedVmRpc;
use parking_lot::Mutex;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;
use std::time::Duration;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::MigrationContract;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletionReport;
use vmcore::migration::ResourceFingerprint;
use vmcore::migration::ResourceProperties;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Operation {
    Stop,
    Save,
    Restore,
    Start,
    /// The report about a phase. Only [`Behavior::Fail`], [`Behavior::Delay`], and
    /// [`Behavior::Block`] have an effect.
    Phase(MigrationPhase),
}

/// An operation of an external resource.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum ResourceOperation {
    Track,
    Read,
    Flush,
    Complete,
    Release,
    Acquire,
}

/// What a unit or a resource does in addition to an operation.
#[derive(Debug, Clone)]
pub enum Behavior {
    Fail,
    /// Fails as long as the number is not 0, and decreases it.
    FailTimes(Arc<AtomicU32>),
    /// Performs the operation later.
    Delay(Duration),
    /// Performs the operation when the test allows it.
    Block(Arc<crate::gate::Gate>),
    /// Writes to this guest physical address.
    Write(u64),
    /// Reads this value from an address. The thread of the nodes does not wait for it.
    Read(u64, u64),
}

/// The state of the units, which the test can see at any time.
#[derive(Debug, Default)]
pub struct State {
    pub running: Vec<bool>,
    pub restored: Vec<bool>,
    /// All completed operations.
    pub log: Vec<(usize, Operation)>,
    /// The external resources that are open on this node.
    pub open: Vec<bool>,
    /// All completed operations of the external resources.
    pub resource_log: Vec<(usize, ResourceOperation)>,
    /// The phases that the units and the resources entered.
    pub phases: Vec<(String, MigrationPhase)>,
    /// The attempt does not use the resources any more.
    pub resources_dropped: usize,
    /// A resource tracks its I/O, although no attempt needs this any more.
    pub still_tracks_io: bool,
    /// The owner controls the units again.
    pub returned: bool,
    /// Why the VM cannot run on this node.
    pub unusable: Option<MigrationError>,
}

/// A call of the client.
pub enum Call {
    /// Runs the VM on this node.
    Resume(ResumeMigratedVmRpc),
    PrepareTeardown(PrepareTeardownRpc),
    Inspect(inspect::Deferred),
    /// Completes after the owner has processed everything before.
    Settle(Rpc<(), ()>),
}

/// Creates a VM.
#[derive(Clone)]
pub struct VmBuilder {
    /// The dependencies of each unit, which have lower indices.
    pub units: Vec<Vec<usize>>,
    pub running: bool,
    pub behaviors: Vec<(usize, Operation, Behavior)>,
    /// The units whose contract does not follow from their state.
    pub contracts: Vec<(usize, MigrationContract)>,
    /// The external resources. All clones of the builder refer to the same ones.
    pub storage: Arc<Storage>,
    pub resource_behaviors: Vec<(Role, usize, ResourceOperation, Behavior)>,
    /// The guest changes its power state before the VM can stop.
    pub halts: bool,
    pub ram: Vec<MemoryRange>,
    /// The memory of the destination can wait for its content.
    pub closable: bool,
}

impl Default for VmBuilder {
    fn default() -> Self {
        Self {
            // For example a bus, its device, and the processors.
            units: vec![vec![], vec![0], vec![0, 1]],
            running: true,
            behaviors: Vec::new(),
            contracts: Vec::new(),
            storage: Storage::new(0),
            resource_behaviors: Vec::new(),
            halts: false,
            ram: vec![MemoryRange::new(0..4 * 4096)],
            closable: false,
        }
    }
}

/// What both nodes can use, but not at the same time.
#[derive(Debug, Default)]
pub struct Storage(Mutex<Vec<Stored>>);

#[derive(Debug, Clone, Default)]
pub struct Stored {
    /// The node that uses it.
    pub owner: Option<Role>,
    /// How often an owner has changed it.
    pub version: u8,
    pub size: u64,
}

impl Storage {
    /// The source uses all of the resources.
    pub fn new(resources: usize) -> Arc<Self> {
        let stored = Stored {
            owner: Some(Role::Source),
            ..Default::default()
        };
        Arc::new(Self(Mutex::new(vec![stored; resources])))
    }

    pub fn len(&self) -> usize {
        self.0.lock().len()
    }

    pub fn owners(&self) -> Vec<Option<Role>> {
        self.0.lock().iter().map(|stored| stored.owner).collect()
    }

    pub fn change(&self, index: usize, change: impl FnOnce(&mut Stored)) {
        change(&mut self.0.lock()[index]);
    }
}

pub fn resource_name(index: usize) -> String {
    format!("resource {index:03}")
}

struct SimulatedResource {
    index: usize,
    name: String,
    role: Role,
    storage: Arc<Storage>,
    behaviors: Vec<(ResourceOperation, Behavior)>,
    memory: Arc<TestMemory>,
    state: Arc<Mutex<State>>,
    tracks_io: bool,
}

struct SimulatedUnit {
    index: usize,
    /// The report about a phase whose goal is not reached.
    pending_phase: Option<PhaseCompletionReport>,
    dependencies: Vec<usize>,
    dependents: Vec<usize>,
    behaviors: Vec<(Operation, Behavior)>,
    memory: Arc<TestMemory>,
    state: Arc<Mutex<State>>,
}

pub fn unit_name(index: usize) -> String {
    format!("unit {index}")
}

/// Some units have no state. Others need more than one message.
pub fn unit_state(index: usize) -> Option<Vec<u8>> {
    let size = [0, 1, 1000, 200_000][index % 4];
    (index % 5 != 3).then(|| vec![index as u8; size])
}

impl VmBuilder {
    pub fn contract(&self, unit: usize) -> MigrationContract {
        let contract = self.contracts.iter().find(|(index, _)| *index == unit);
        match contract {
            Some((_, contract)) => contract.clone(),
            None if unit_state(unit).is_some() => MigrationContract::saved(),
            None => MigrationContract::stateless(),
        }
    }

    pub fn with(mut self, unit: usize, operation: Operation, behavior: Behavior) -> Self {
        self.behaviors.push((unit, operation, behavior));
        self
    }

    pub fn memory(&self) -> Arc<TestMemory> {
        TestMemory::new(&self.ram)
    }

    pub fn destination_memory(&self) -> Arc<TestMemory> {
        #[cfg(any(windows, target_os = "linux"))]
        if self.closable {
            return TestMemory::closable(&self.ram);
        }
        self.memory()
    }

    /// Returns the VM and the state of its units. The units of a destination are
    /// always stopped.
    pub fn build(&self, role: Role, memory: &Arc<TestMemory>) -> (Vm, Arc<Mutex<State>>) {
        let count = self.units.len();
        let running = self.running && role == Role::Source;
        let state = Arc::new(Mutex::new(State {
            running: vec![running; count],
            restored: vec![false; count],
            open: vec![role == Role::Source; self.storage.len()],
            ..Default::default()
        }));
        // The orchestration must not depend on the order.
        let resources = (0..self.storage.len()).map(|index| {
            let behaviors = self.resource_behaviors.iter();
            let behaviors =
                behaviors.filter(|(node, resource, ..)| *node == role && *resource == index);
            Box::new(SimulatedResource {
                index,
                name: resource_name(index),
                role,
                storage: self.storage.clone(),
                behaviors: behaviors
                    .map(|(_, _, operation, behavior)| (*operation, behavior.clone()))
                    .collect(),
                memory: memory.clone(),
                state: state.clone(),
                tracks_io: false,
            }) as Box<dyn ExternalResource>
        });
        let mut resources = resources.collect::<Vec<_>>();
        if role == Role::Destination {
            resources.reverse();
        }
        let units = self
            .units
            .iter()
            .enumerate()
            .map(|(index, dependencies)| {
                let dependents = (0..count).filter(|&other| self.units[other].contains(&index));
                let dependents = dependents.collect::<Vec<_>>();
                let behaviors = self.behaviors.iter();
                let behaviors = behaviors
                    .filter(|(unit, ..)| *unit == index)
                    .map(|(_, operation, behavior)| (*operation, behavior.clone()));
                Unit {
                    name: unit_name(index),
                    dependencies: dependencies.clone(),
                    dependents: dependents.clone(),
                    processors: index == count - 1,
                    contract: self.contract(index),
                    control: Box::new(SimulatedUnit {
                        index,
                        pending_phase: None,
                        dependencies: dependencies.clone(),
                        dependents,
                        behaviors: behaviors.collect(),
                        memory: memory.clone(),
                        state: state.clone(),
                    }),
                }
            })
            .collect();
        let vm = Vm {
            ram: self.ram.clone(),
            guest_memory: memory.guest_memory().clone(),
            processors: 1,
            units,
            resources,
            running,
            memory_tracking: Arc::new(memory.clone()),
            closable_memory: memory.take_closable().ok_or_else(|| {
                let reason = "the content of this memory cannot arrive later";
                vec![MigrationErrorItem::new("RAM", reason)]
            }),
        };
        (vm, state)
    }

    /// Returns the connection to the owner, and a future that answers requests.
    /// The VM exists until the future is dropped. The client uses `client`.
    pub fn owner(
        &self,
        state: Arc<Mutex<State>>,
        mut client: mesh::Receiver<Call>,
    ) -> (Owner, impl 'static + Send + Future<Output = ()>) {
        let (requests, mut recv) = mesh::channel();
        let (send, events) = mesh::channel::<OwnerEvent>();
        let halts = self.halts;
        let owner = async move {
            let mut attempt_ended = false;
            loop {
                let request = futures::select_biased! {
                    request = async {
                        match attempt_ended {
                            true => std::future::pending().await,
                            false => recv.recv().await,
                        }
                    }.fuse() => request,
                    call = client.recv().fuse() => {
                        match call {
                            Ok(Call::Resume(rpc)) => send.send(OwnerEvent::Resume(rpc)),
                            Ok(Call::PrepareTeardown(rpc)) => {
                                send.send(OwnerEvent::PrepareTeardown(rpc));
                            }
                            Ok(Call::Inspect(request)) => {
                                send.send(OwnerEvent::Inspect(request));
                            }
                            Ok(Call::Settle(rpc)) => rpc.complete(()),
                            Err(_) => std::future::pending().await,
                        }
                        continue;
                    }
                };
                match request {
                    Ok(OwnerRequest::CheckGuest(rpc)) => {
                        let running = &state.lock().running;
                        assert!(!running.contains(&true), "the VM still runs");
                        rpc.complete(if halts { Err(guest_error()) } else { Ok(()) });
                    }
                    Ok(OwnerRequest::UnitsReturned) => {
                        let mut state = state.lock();
                        assert_eq!(state.resources_dropped, state.open.len());
                        assert!(!state.still_tracks_io);
                        state.returned = true;
                    }
                    Ok(OwnerRequest::Unusable(error)) => state.lock().unusable = Some(error),
                    Err(_) => attempt_ended = true,
                }
            }
        };
        (Owner { requests, events }, owner)
    }
}

pub fn guest_error() -> MigrationError {
    let reason = MigrationErrorReason::GuestInitiated;
    let mut error = MigrationError::new(reason, Some(Role::Source), "reset");
    error.guest_event = Some(GuestEvent::Reset);
    error
}

impl SimulatedUnit {
    async fn run(&mut self, operation: Operation) -> Result<(), UnitError> {
        let mut result = Ok(());
        for (at, behavior) in &self.behaviors {
            match behavior {
                _ if *at != operation => {}
                Behavior::Fail => result = Err(UnitError::Failed("not supported".into())),
                Behavior::FailTimes(_) => unreachable!("only for resources"),
                Behavior::Delay(delay) => {
                    CancelContext::new().with_timeout(*delay).cancelled().await;
                }
                Behavior::Block(gate) => gate.wait().await,
                Behavior::Write(gpa) => self.memory.write(*gpa, 1),
                &Behavior::Read(gpa, expected) => {
                    let memory = self.memory.guest_memory().clone();
                    let (send, value) = mesh::oneshot();
                    std::thread::spawn(move || send.send(memory.read_plain::<u64>(gpa)));
                    match value.await.unwrap() {
                        Ok(value) => assert_eq!(value, expected, "address {gpa:#x}"),
                        Err(error) => result = Err(UnitError::Failed(error.into())),
                    }
                }
            }
        }
        let mut state = self.state.lock();
        let index = self.index;
        assert!(!state.returned, "nobody else controls the units");
        match operation {
            Operation::Stop => {
                for &dependent in &self.dependents {
                    assert!(!state.running[dependent], "{dependent} depends on {index}");
                }
                state.running[index] = false;
            }
            Operation::Save => assert!(!state.running.contains(&true), "a unit still runs"),
            Operation::Restore => {
                assert!(!state.running[index]);
                assert!(!state.restored[index], "each unit is restored once");
                for &dependency in &self.dependencies {
                    let restored = state.restored[dependency];
                    assert!(restored || unit_state(dependency).is_none());
                }
                // Also if it fails, because the other units continue.
                state.restored[index] = true;
            }
            Operation::Start => {
                for &dependency in &self.dependencies {
                    assert!(state.running[dependency], "{index} depends on {dependency}");
                }
                assert!(!state.open.contains(&false), "a unit needs all resources");
                state.running[index] = result.is_ok();
            }
            Operation::Phase(_) => unreachable!("not a request with a result"),
        }
        state.log.push((index, operation));
        result
    }
}

impl UnitControl for SimulatedUnit {
    fn stop(&mut self) -> BoxFuture<'_, Result<(), UnitError>> {
        self.run(Operation::Stop).boxed()
    }

    fn save(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, UnitError>> {
        async {
            self.run(Operation::Save).await?;
            Ok(unit_state(self.index))
        }
        .boxed()
    }

    fn restore(&mut self, state: Vec<u8>) -> BoxFuture<'_, Result<(), UnitError>> {
        async move {
            if Some(state) != unit_state(self.index) {
                return Err(UnitError::InvalidState("another state".into()));
            }
            self.run(Operation::Restore).await
        }
        .boxed()
    }

    fn start(&mut self) -> BoxFuture<'_, Result<(), UnitError>> {
        self.run(Operation::Start).boxed()
    }

    fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) -> BoxFuture<'_, Result<(), UnitError>> {
        let name = unit_name(self.index);
        self.state.lock().phases.push((name, phase));
        // The new phase replaces the old one.
        self.pending_phase = None;
        let behavior = self.behaviors.iter();
        let mut behavior = behavior.filter(|(at, _)| *at == Operation::Phase(phase));
        match behavior.next().map(|(_, behavior)| behavior.clone()) {
            Some(Behavior::Fail) => report.report_failure("not supported"),
            Some(Behavior::Delay(delay)) => {
                std::thread::spawn(move || {
                    std::thread::sleep(delay);
                    report.report_success();
                });
            }
            // The unit never reaches the goal.
            Some(Behavior::Block(_)) => self.pending_phase = Some(report),
            _ => report.report_success(),
        }
        std::future::ready(Ok(())).boxed()
    }
}

impl SimulatedResource {
    async fn run(&mut self, operation: ResourceOperation) -> anyhow::Result<()> {
        for (at, behavior) in &self.behaviors {
            match behavior {
                _ if *at != operation => {}
                Behavior::Fail => anyhow::bail!("not supported"),
                Behavior::FailTimes(times) => {
                    let less = |times: u32| times.checked_sub(1);
                    let failed = times.fetch_update(Ordering::Relaxed, Ordering::Relaxed, less);
                    anyhow::ensure!(failed.is_err(), "not available");
                }
                Behavior::Delay(delay) => {
                    CancelContext::new().with_timeout(*delay).cancelled().await;
                }
                Behavior::Block(gate) => gate.wait().await,
                // The result belongs to the operation, see below.
                Behavior::Write(gpa) => self.memory.write(*gpa, 1),
                Behavior::Read(..) => unreachable!("only for units"),
            }
        }
        let mut state = self.state.lock();
        assert!(!state.returned, "nobody else uses the resources");
        let stopped = !state.running.contains(&true);
        let index = self.index;
        let mut storage = self.storage.0.lock();
        let owner = &mut storage[index].owner;
        match operation {
            ResourceOperation::Read | ResourceOperation::Flush => {}
            ResourceOperation::Track => {}
            ResourceOperation::Complete => {
                assert!(stopped, "a unit can still start new I/O");
                assert!(self.tracks_io, "the resource does not know all I/O");
            }
            ResourceOperation::Release => {
                assert!(stopped, "a unit needs the resource");
                assert_eq!(owner.take(), Some(self.role));
                storage[index].version += 1;
                state.open[index] = false;
            }
            ResourceOperation::Acquire => {
                assert!(stopped);
                assert_eq!(owner.replace(self.role), None, "both nodes use {index}");
                state.open[index] = true;
            }
        }
        state.resource_log.push((index, operation));
        Ok(())
    }
}

impl Drop for SimulatedResource {
    fn drop(&mut self) {
        let mut state = self.state.lock();
        state.resources_dropped += 1;
        // The resources of a VM that ends disappear with it.
        state.still_tracks_io |= self.tracks_io;
    }
}

#[async_trait::async_trait]
impl ExternalResource for SimulatedResource {
    fn resource_name(&self) -> &str {
        &self.name
    }

    async fn set_io_tracking(&mut self, enabled: bool) -> anyhow::Result<()> {
        if !enabled {
            self.tracks_io = false;
            return Ok(());
        }
        // The first limit can end this.
        self.tracks_io = true;
        self.run(ResourceOperation::Track).await
    }

    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
        self.run(ResourceOperation::Read).await?;
        let size = self.storage.0.lock()[self.index].size;
        Ok(ResourceProperties {
            fixed: vec![("index".into(), self.index.to_string())],
            storage_size: self.state.lock().open[self.index].then_some(size),
        })
    }

    fn caches_writes(&self) -> bool {
        true
    }

    async fn flush_cached_writes(&mut self) -> anyhow::Result<()> {
        self.run(ResourceOperation::Flush).await
    }

    async fn complete_pending_io(&mut self) -> Vec<Range<u64>> {
        let completed = self.run(ResourceOperation::Complete).await;
        completed.expect("this cannot fail");
        let writes = self.behaviors.iter().filter_map(|behavior| match behavior {
            (ResourceOperation::Complete, Behavior::Write(gpa)) => Some(*gpa..*gpa + 8),
            _ => None,
        });
        writes.collect()
    }

    async fn release_ownership(&mut self) -> ResourceFingerprint {
        let released = self.run(ResourceOperation::Release).await;
        released.expect("this cannot fail");
        let version = self.storage.0.lock()[self.index].version;
        ResourceFingerprint::new(vec![version]).unwrap()
    }

    async fn acquire_ownership(&mut self, expected: &ExpectedContent) -> anyhow::Result<()> {
        let version = self.storage.0.lock()[self.index].version;
        let expected = match expected {
            ExpectedContent::Exactly(fingerprint) => fingerprint.as_bytes() == [version],
            ExpectedContent::AtLeast(fingerprint) => *fingerprint.as_bytes() <= [version][..],
        };
        anyhow::ensure!(expected, "it was changed");
        self.run(ResourceOperation::Acquire).await
    }

    async fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) {
        self.state.lock().phases.push((self.name.clone(), phase));
        report.report_success();
    }
}
