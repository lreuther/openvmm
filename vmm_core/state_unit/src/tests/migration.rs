// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests for the control of single units during a migration.

use crate::MigrationSession;
use crate::SpawnedUnit;
use crate::StateUnit;
use crate::StateUnits;
use crate::UnitControl;
use crate::UnitError;
use crate::run_unit;
use futures::FutureExt;
use inspect::InspectMut;
use mesh::payload::Protobuf;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::async_test;
use parking_lot::Mutex;
use std::pin::pin;
use std::sync::Arc;
use test_with_tracing::test;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletionReport;
use vmcore::migration::PhaseFailure;
use vmcore::save_restore::RestoreError;
use vmcore::save_restore::SaveError;
use vmcore::save_restore::SavedStateBlob;
use vmcore::save_restore::SavedStateRoot;

#[derive(Protobuf, SavedStateRoot)]
#[mesh(package = "test")]
struct SavedState {
    #[mesh(1)]
    unit: String,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Operation {
    Start,
    Stop,
    Save,
    Restore,
}

const OPERATIONS: [Operation; 4] = [
    Operation::Start,
    Operation::Stop,
    Operation::Save,
    Operation::Restore,
];

/// What a unit does instead of an operation.
enum Fault {
    Fail,
    Panic,
    /// Performs the operation after the channel has closed.
    Block(mesh::OneshotReceiver<()>),
}

type Log = Arc<Mutex<Vec<(&'static str, Operation)>>>;

struct SimulatedUnit {
    name: &'static str,
    fault: Option<(Operation, Fault)>,
    log: Log,
    /// The report about a phase whose goal is not reached.
    phase: Option<PhaseCompletionReport>,
}

impl SimulatedUnit {
    async fn run(&mut self, operation: Operation) -> anyhow::Result<()> {
        match self.fault.take_if(|(at, _)| *at == operation) {
            None => {}
            Some((_, Fault::Fail)) => anyhow::bail!("injected failure"),
            Some((_, Fault::Panic)) => panic!("injected panic"),
            Some((_, Fault::Block(closed))) => assert!(closed.await.is_err()),
        }
        self.log.lock().push((self.name, operation));
        Ok(())
    }
}

impl StateUnit for SimulatedUnit {
    async fn start(&mut self) {
        self.run(Operation::Start).await.unwrap();
    }

    async fn stop(&mut self) {
        self.run(Operation::Stop).await.unwrap();
    }

    async fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn save(&mut self) -> Result<Option<SavedStateBlob>, SaveError> {
        self.run(Operation::Save).await.map_err(SaveError::Other)?;
        let unit = self.name.to_owned();
        Ok(Some(SavedStateBlob::new(SavedState { unit })))
    }

    async fn restore(&mut self, state: SavedStateBlob) -> Result<(), RestoreError> {
        assert_eq!(state.parse::<SavedState>()?.unit, self.name);
        self.run(Operation::Restore)
            .await
            .map_err(RestoreError::Other)
    }

    async fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) {
        self.phase = None;
        match phase {
            MigrationPhase::PrepareForBlackout => self.phase = Some(report),
            _ => report.report_success(),
        }
    }
}

impl InspectMut for SimulatedUnit {
    fn inspect_mut(&mut self, req: inspect::Request<'_>) {
        req.respond();
    }
}

struct TestVm {
    units: StateUnits,
    /// `bus`, then `device`, which depends on it.
    _handles: [SpawnedUnit<SimulatedUnit>; 2],
    log: Log,
}

impl TestVm {
    fn new(driver: &DefaultDriver) -> Self {
        Self::with_fault(driver, None)
    }

    /// The fault applies to the unit `device`.
    fn with_fault(driver: &DefaultDriver, fault: Option<(Operation, Fault)>) -> Self {
        let units = StateUnits::new();
        let log = Log::default();
        let unit = |name, fault| SimulatedUnit {
            name,
            fault,
            log: log.clone(),
            phase: None,
        };
        let bus = units
            .add("bus")
            .spawn(driver, |recv| run_unit(unit("bus", None), recv))
            .unwrap();
        let device = units
            .add("device")
            .depends_on(bus.handle())
            .spawn(driver, |recv| run_unit(unit("device", fault), recv))
            .unwrap();
        Self {
            units,
            _handles: [bus, device],
            log,
        }
    }

    fn session(&mut self) -> (MigrationSession, UnitControl, UnitControl) {
        let session = self.units.migration_session();
        let [bus, device] = session.units().try_into().unwrap();
        (session, bus, device)
    }

    fn take_log(&self) -> Vec<(&'static str, Operation)> {
        std::mem::take(&mut self.log.lock())
    }
}

async fn run(unit: &mut UnitControl, operation: Operation) -> Result<(), UnitError> {
    match operation {
        Operation::Start => unit.start().await,
        Operation::Stop => unit.stop().await,
        Operation::Save => unit.save().await.map(|state| assert!(state.is_some())),
        Operation::Restore => {
            let unit_name = unit.info().name.to_string();
            let state = SavedStateBlob::new(SavedState { unit: unit_name });
            unit.restore(state).await
        }
    }
}

/// Brings a stopped unit into the state that `operation` needs.
async fn prepare(unit: &mut UnitControl, operation: Operation) {
    if operation == Operation::Stop {
        unit.start().await.unwrap();
    }
}

#[async_test]
async fn units_change_their_state_independently(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    vm.units.start().await;
    let (session, mut bus, mut device) = vm.session();
    assert_eq!(bus.info().dependents, [1]);
    assert_eq!(bus.info().dependencies, []);
    assert_eq!(device.info().dependencies, [0]);
    assert_eq!(device.info().dependents, []);
    vm.take_log();

    device.stop().await.unwrap();
    // Has no effect.
    device.stop().await.unwrap();
    let state: SavedState = device.save().await.unwrap().unwrap().parse().unwrap();
    assert_eq!(state.unit, "device");
    // The other unit still runs, so the units cannot be returned yet, and only
    // the stopped unit can be saved.
    assert!(matches!(
        bus.save().await,
        Err(UnitError::WrongState { op: "save", .. })
    ));
    bus.stop().await.unwrap();
    bus.start().await.unwrap();
    bus.start().await.unwrap();
    device.start().await.unwrap();
    assert_eq!(
        vm.take_log(),
        [
            ("device", Operation::Stop),
            ("device", Operation::Save),
            ("bus", Operation::Stop),
            ("bus", Operation::Start),
            ("device", Operation::Start),
        ]
    );

    session.end().unwrap();
    assert!(matches!(bus.stop().await, Err(UnitError::SessionEnded)));
    vm.units.stop().await;
    assert!(!vm.units.is_running());
}

#[async_test]
async fn stopped_units_return_as_stopped(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    vm.units.start().await;
    let (session, mut bus, mut device) = vm.session();
    device.stop().await.unwrap();
    bus.stop().await.unwrap();
    session.end().unwrap();
    assert!(!vm.units.is_running());
    // The next session gets the same units, but no permission to restore them.
    let (session, mut bus, _device) = vm.session();
    assert!(matches!(
        run(&mut bus, Operation::Restore).await,
        Err(UnitError::RestoreRequiresReset)
    ));
    session.end().unwrap();
    vm.units.reset().await.unwrap();
    let (_session, mut bus, _device) = vm.session();
    run(&mut bus, Operation::Restore).await.unwrap();
}

#[async_test]
async fn units_with_different_states_cannot_return(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    let (session, mut bus, _device) = vm.session();
    bus.start().await.unwrap();
    let error = session.end().unwrap_err().to_string();
    assert!(error.contains("bus: Running"), "{error}");
    assert!(error.contains("device: Stopped"), "{error}");
}

#[async_test]
async fn each_unit_can_be_restored_once(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    let (session, mut bus, mut device) = vm.session();
    run(&mut bus, Operation::Restore).await.unwrap();
    assert!(matches!(
        run(&mut bus, Operation::Restore).await,
        Err(UnitError::RestoreRequiresReset)
    ));
    // The permission of the other unit is independent.
    run(&mut device, Operation::Restore).await.unwrap();
    session.end().unwrap();
    let state = vm.units.save().await.unwrap();
    assert!(vm.units.restore(state).await.is_err());
}

#[async_test]
async fn a_failed_operation_leaves_the_unit_stopped(driver: DefaultDriver) {
    for operation in [Operation::Save, Operation::Restore] {
        let mut vm = TestVm::with_fault(&driver, Some((operation, Fault::Fail)));
        let (session, _bus, mut device) = vm.session();
        match run(&mut device, operation).await {
            Err(UnitError::Failed(error)) => assert!(error.to_string().contains("injected")),
            result => panic!("{operation:?}: {result:?}"),
        }
        session.end().unwrap();
        vm.units.start().await;
    }
}

/// The task of the unit ends in the middle of an operation.
#[async_test]
async fn a_unit_that_panics_is_gone() {
    for operation in OPERATIONS {
        // The panic ends the thread of the units, but not the one of the test.
        let (_thread, units) = DefaultPool::spawn_on_thread("units");
        let mut vm = TestVm::with_fault(&units, Some((operation, Fault::Panic)));
        let (session, _bus, mut device) = vm.session();
        prepare(&mut device, operation).await;
        let result = run(&mut device, operation).await;
        assert!(
            matches!(result, Err(UnitError::Gone(Some(_)))),
            "{operation:?}: {result:?}"
        );
        // Its state is unknown, so the VM cannot continue.
        assert!(matches!(
            device.start().await,
            Err(UnitError::WrongState { .. })
        ));
        assert!(session.end().is_err());
    }
}

#[async_test]
async fn a_unit_that_blocks_does_not_block_others(driver: DefaultDriver) {
    for operation in OPERATIONS {
        let (unblock, blocked) = mesh::oneshot();
        let mut vm = TestVm::with_fault(&driver, Some((operation, Fault::Block(blocked))));
        let (session, mut bus, mut device) = vm.session();
        prepare(&mut device, operation).await;
        {
            let mut blocked = pin!(run(&mut device, operation));
            assert!(blocked.as_mut().now_or_never().is_none());
            run(&mut bus, Operation::Start).await.unwrap();
            run(&mut bus, Operation::Stop).await.unwrap();
            assert!(blocked.as_mut().now_or_never().is_none());
            drop(unblock);
            blocked.await.unwrap();
        }
        // The undo can follow after the end of the operation.
        device.stop().await.unwrap();
        session.end().unwrap();
    }
}

/// A unit that does not reach the goal of a phase still handles all requests.
#[async_test]
async fn a_new_phase_replaces_the_old_one(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    vm.units.start().await;
    let (session, mut bus, mut device) = vm.session();
    let (report, prepared) = PhaseCompletionReport::new();
    let phase = MigrationPhase::PrepareForBlackout;
    device.enter_migration_phase(phase, report).await.unwrap();
    let mut prepared = pin!(prepared.wait());
    assert!(prepared.as_mut().now_or_never().is_none());
    device.stop().await.unwrap();
    assert!(prepared.as_mut().now_or_never().is_none());

    let (report, ended) = PhaseCompletionReport::new();
    let phase = MigrationPhase::MigrationEnded;
    device.enter_migration_phase(phase, report).await.unwrap();
    ended.wait().await.unwrap();
    assert!(matches!(prepared.await, Err(PhaseFailure::Replaced)));
    bus.stop().await.unwrap();
    session.end().unwrap();
}

#[async_test]
async fn a_removed_unit_is_gone(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    let extra = vm
        .units
        .add("extra")
        .spawn(&driver, async |mut recv| while recv.recv().await.is_ok() {})
        .unwrap();
    let session = vm.units.migration_session();
    let mut control = session.units().pop().unwrap();
    assert_eq!(control.info().name.as_ref(), "extra");
    extra.remove().await;
    assert!(matches!(control.start().await, Err(UnitError::Gone(None))));
    session.end().unwrap();
}

#[async_test]
#[should_panic(expected = "a migration controls the units on their own")]
async fn no_other_operation_during_a_session(driver: DefaultDriver) {
    let mut vm = TestVm::new(&driver);
    let _session = vm.units.migration_session();
    vm.units.start().await;
}
