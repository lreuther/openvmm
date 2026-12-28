// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A VM that consists of memory and simulated state units.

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
use openvmm_defs::migration::ResumeMigratedVmRpc;
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;
use vmcore::migration::MigrationContract;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum Operation {
    Stop,
    Save,
    Restore,
    Start,
}

/// What a unit does in addition to an operation.
#[derive(Debug, Clone)]
pub enum Behavior {
    Fail,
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
    /// The owner controls the units again.
    pub returned: bool,
    /// Why the VM cannot run on the destination.
    pub unusable: Option<MigrationError>,
}

/// A call of the client.
pub enum Call {
    /// Runs the VM on this node.
    Resume(ResumeMigratedVmRpc),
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
            halts: false,
            ram: vec![MemoryRange::new(0..4 * 4096)],
            closable: false,
        }
    }
}

struct SimulatedUnit {
    index: usize,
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
            ..Default::default()
        }));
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
                    Ok(OwnerRequest::UnitsReturned) => state.lock().returned = true,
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
                state.running[index] = true;
            }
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
}
