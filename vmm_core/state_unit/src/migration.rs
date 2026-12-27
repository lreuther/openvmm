// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Control of single units during a live migration.
//!
//! The operations of [`StateUnits`] include all units, and end when the last
//! one is done. A migration moves each unit through the blackout as soon as this
//! unit is ready, so it needs access to single units.

use super::Inner;
use super::State;
use super::StateRequest;
use super::StateUnits;
use super::state_change;
use mesh::error::RemoteError;
use mesh::rpc::Rpc;
use mesh::rpc::RpcError;
use parking_lot::Mutex;
use std::fmt::Debug;
use std::sync::Arc;
use thiserror::Error;
use vmcore::migration::MigrationContract;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletionReport;
use vmcore::save_restore::SavedStateBlob;

/// Controls each unit of a [`StateUnits`] on its own.
///
/// While the session exists, the set of units is fixed, and `StateUnits` allows
/// no operation except for inspect and the removal of units. The session does
/// not borrow `StateUnits`, so the owner of the VM and the migration can run on
/// different threads.
///
/// Dropping the session does not end it, because the units can have any state
/// then. Such a VM can only be destroyed.
#[must_use]
#[derive(Debug)]
pub struct MigrationSession {
    inner: Arc<Mutex<Inner>>,
    id: u64,
}

/// Controls one unit during a [`MigrationSession`].
///
/// The caller is responsible for the order of the units, which follows from
/// [`UnitInfo`].
///
/// A unit handles one request at a time. The caller must drive each operation
/// to its end, also if it is no longer interested in the result: the state of
/// the unit is unknown before, so all other operations fail.
#[derive(Debug)]
pub struct UnitControl {
    inner: Arc<Mutex<Inner>>,
    session: u64,
    id: u64,
    info: UnitInfo,
}

/// Describes a unit during a [`MigrationSession`].
///
/// Other units are identified by their index in the result of
/// [`MigrationSession::units`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitInfo {
    /// The name, which also identifies the unit in the saved state.
    pub name: Arc<str>,
    /// The units that must be restored and started before this one.
    pub dependencies: Vec<usize>,
    /// The units that must be stopped before this one.
    pub dependents: Vec<usize>,
    /// How the unit behaves in a migration.
    pub contract: MigrationContract,
}

/// The reason why an operation on a single unit failed.
#[derive(Debug, Error)]
pub enum UnitError {
    /// The unit was removed, or its task or process has ended.
    #[error("the unit is gone")]
    Gone(#[source] Option<RpcError>),
    /// The unit reported an error.
    #[error(transparent)]
    Failed(RemoteError),
    /// The state of the unit does not allow the operation.
    #[error("cannot {op} a unit in the state {state}")]
    WrongState {
        /// The rejected operation.
        op: &'static str,
        /// The state of the unit.
        state: String,
    },
    /// The unit can only be restored once after its construction or a reset.
    #[error("the unit was already restored or started")]
    RestoreRequiresReset,
    /// The session has ended.
    #[error("the migration session has ended")]
    SessionEnded,
}

/// Some units run and others do not, so the VM cannot continue.
#[derive(Debug, Error)]
#[error("the units have different states: {}", .0.join(", "))]
pub struct DifferentStates(Vec<String>);

impl StateUnits {
    /// Returns the name and the contract of each unit, in the order of their construction.
    pub fn migration_contracts(&self) -> Vec<(String, MigrationContract)> {
        let inner = self.inner.lock();
        let units = inner.units.values();
        units
            .map(|unit| (unit.name.to_string(), unit.migration_contract.clone()))
            .collect()
    }

    /// Starts to control each unit on its own.
    ///
    /// The units can run or be stopped.
    ///
    /// Panics if a session exists already.
    pub fn migration_session(&mut self) -> MigrationSession {
        let mut inner = self.inner.lock();
        inner.assert_no_session();
        let id = inner.next_session;
        inner.next_session += 1;
        inner.session = Some(id);
        let restore_allowed = inner.restore_allowed;
        for unit in inner.units.values_mut() {
            unit.restore_allowed = restore_allowed;
        }
        MigrationSession {
            inner: self.inner.clone(),
            id,
        }
    }
}

impl MigrationSession {
    /// Returns all units, in the order of their construction.
    pub fn units(&self) -> Vec<UnitControl> {
        let inner = self.inner.lock();
        let index = |id: &u64| {
            let mut ids = inner.units.keys();
            ids.position(|other| other == id).expect("unit exists")
        };
        let units = inner.units.iter().map(|(&id, unit)| UnitControl {
            inner: self.inner.clone(),
            session: self.id,
            id,
            info: UnitInfo {
                name: unit.name.clone(),
                dependencies: unit.dependencies.iter().map(index).collect(),
                dependents: unit.dependents.iter().map(index).collect(),
                contract: unit.migration_contract.clone(),
            },
        });
        units.collect()
    }

    /// Returns all units to the control of [`StateUnits`].
    ///
    /// Either all units must run, or all must be stopped. Otherwise, the VM can
    /// only be destroyed.
    pub fn end(self) -> Result<(), DifferentStates> {
        let mut inner = self.inner.lock();
        let has_state = |state| inner.units.values().all(|unit| unit.state == state);
        let running = match (has_state(State::Running), has_state(State::Stopped)) {
            // There are no units.
            (true, true) => inner.running,
            (true, false) => true,
            (false, true) => false,
            (false, false) => {
                let units = inner.units.values();
                return Err(DifferentStates(
                    units
                        .map(|unit| format!("{}: {:?}", unit.name, unit.state))
                        .collect(),
                ));
            }
        };
        inner.running = running;
        inner.session = None;
        Ok(())
    }
}

impl UnitControl {
    /// Returns the name and the dependencies of the unit.
    pub fn info(&self) -> &UnitInfo {
        &self.info
    }

    /// Stops the unit. Has no effect if it is stopped already.
    pub async fn stop(&mut self) -> Result<(), UnitError> {
        let transition = Transition {
            op: "stop",
            from: State::Running,
            interim: State::Stopping,
            to: State::Stopped,
        };
        self.run(transition, StateRequest::Stop, ()).await?;
        Ok(())
    }

    /// Returns the state of the stopped unit, or `None` if it has none.
    pub async fn save(&mut self) -> Result<Option<SavedStateBlob>, UnitError> {
        let transition = Transition {
            op: "save",
            from: State::Stopped,
            interim: State::Saving,
            to: State::Stopped,
        };
        let state = self.run(transition, StateRequest::Save, ()).await?;
        state
            .transpose()
            .map_err(UnitError::Failed)
            .map(Option::flatten)
    }

    /// Restores the state of the stopped unit.
    ///
    /// Only possible once after the construction or a reset, and before the
    /// first start. A failed attempt counts, too.
    pub async fn restore(&mut self, state: SavedStateBlob) -> Result<(), UnitError> {
        let transition = Transition {
            op: "restore",
            from: State::Stopped,
            interim: State::Restoring,
            to: State::Stopped,
        };
        let result = self.run(transition, StateRequest::Restore, state).await?;
        result.transpose().map_err(UnitError::Failed)?;
        Ok(())
    }

    /// Starts the unit. Has no effect if it runs already.
    pub async fn start(&mut self) -> Result<(), UnitError> {
        let transition = Transition {
            op: "start",
            from: State::Stopped,
            interim: State::Starting,
            to: State::Running,
        };
        self.run(transition, StateRequest::Start, ()).await?;
        Ok(())
    }

    /// Enters a phase of the migration. The unit can run or be stopped. It has not reached
    /// the goal of the phase yet when this returns.
    pub async fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) -> Result<(), UnitError> {
        let change = {
            let mut inner = self.lock()?;
            let Some(unit) = inner.units.get_mut(&self.id) else {
                return Err(UnitError::Gone(None));
            };
            if !matches!(unit.state, State::Running | State::Stopped) {
                return Err(UnitError::WrongState {
                    op: "change the migration phase of",
                    state: format!("{:?}", unit.state),
                });
            }
            let request = StateRequest::EnterMigrationPhase;
            state_change(unit.name.clone(), unit, request, Some((phase, report)))
        };
        change
            .await
            .map_err(|err| UnitError::Gone(Some(err.source)))?;
        Ok(())
    }

    /// Returns `None` if the unit is in the final state already.
    async fn run<I: 'static, R: 'static + Send>(
        &mut self,
        transition: Transition,
        request: impl FnOnce(Rpc<I, R>) -> StateRequest,
        input: I,
    ) -> Result<Option<R>, UnitError> {
        let Transition {
            op,
            from,
            interim,
            to,
        } = transition;
        let change = {
            let mut inner = self.lock()?;
            let Some(unit) = inner.units.get_mut(&self.id) else {
                return Err(UnitError::Gone(None));
            };
            if unit.state == to && from != to {
                return Ok(None);
            }
            if unit.state != from {
                return Err(UnitError::WrongState {
                    op,
                    state: format!("{:?}", unit.state),
                });
            }
            if interim == State::Restoring && !unit.restore_allowed {
                return Err(UnitError::RestoreRequiresReset);
            }
            unit.state = interim;
            let change = state_change(unit.name.clone(), unit, request, Some(input));
            if matches!(interim, State::Restoring | State::Starting) {
                unit.restore_allowed = false;
                inner.restore_allowed = false;
            }
            change
        };
        // If the unit is gone, it keeps the interim state, because its real one
        // is unknown.
        let result = change
            .await
            .map_err(|err| UnitError::Gone(Some(err.source)))?;
        if let Some(unit) = self.inner.lock().units.get_mut(&self.id) {
            unit.state = to;
        }
        Ok(result)
    }

    fn lock(&self) -> Result<parking_lot::MutexGuard<'_, Inner>, UnitError> {
        let inner = self.inner.lock();
        if inner.session != Some(self.session) {
            return Err(UnitError::SessionEnded);
        }
        Ok(inner)
    }
}

struct Transition {
    op: &'static str,
    from: State,
    interim: State,
    to: State,
}
