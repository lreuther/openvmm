// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Live migration in the VM worker.
//!
//! The orchestration runs on its own thread, because it copies guest memory.
//! The loop that owns the VM stays responsive.

use super::*;
use mesh::CancelContext;
use mesh::TryRecvError;
use mesh::rpc::Rpc;
use migration_orchestration::MigratedVm;
use migration_transport_defs::Role;
use openvmm_defs::migration::GuestEvent;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationEvent;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::ResumeMigratedVmRpc;
use openvmm_defs::migration::SavedVm;
use openvmm_defs::migration::SourceRequest;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::migration::VmMemory;
use state_unit::StateTransitionError;
use std::time::Duration;
use tracing::Instrument as _;

/// How long a VM that stops waits for its migration. A node that still reacts
/// needs less.
const END_TIMEOUT: Duration = Duration::from_secs(5);

/// The VM in the VM worker.
pub(super) enum WorkerVm {
    /// All devices exist. The VM runs or is stopped.
    Loaded(Box<LoadedVm>),
    /// Memory and partition exist, but no device.
    Destination(Box<DestinationVm>),
}

/// A VM that waits for its state from another node.
pub(super) struct DestinationVm {
    pub vm: InitializedVm,
    pub notify: mesh::Sender<HaltReason>,
}

/// An orchestration that runs on its own thread.
struct Orchestration {
    /// Closes when the orchestration has ended.
    ended: mesh::OneshotReceiver<()>,
}

impl Orchestration {
    /// All log entries of the orchestration contain the migration ID, so that
    /// the logs of both nodes can be matched.
    fn spawn(id: &str, role: Role, future: impl 'static + Future<Output = ()> + Send) -> Self {
        let (_thread, driver) = DefaultPool::spawn_on_thread("migration");
        let span = tracing::info_span!("migration", id, ?role);
        let (send, ended) = mesh::oneshot();
        let future = async move {
            future.await;
            drop(send);
        };
        driver.spawn("migration", future.instrument(span)).detach();
        Self { ended }
    }

    /// Waits until the orchestration has ended.
    ///
    /// The guest memory must exist until then. Otherwise, the orchestration can
    /// fail to access it, and reports this instead of the reason why the VM
    /// stops. The process must exist, too, because the other node learns the
    /// reason only from the orchestration.
    async fn wait(self) {
        let result = CancelContext::new()
            .with_timeout(END_TIMEOUT)
            .until_cancelled(self.ended)
            .await;
        if result.is_err() {
            tracing::warn!("stopping the VM, although its migration has not ended");
        }
    }
}

fn vm_memory(layout: &MemoryLayout, topology: &ProcessorTopology) -> VmMemory {
    VmMemory {
        ram: layout.ram().iter().map(|ram| ram.range).collect(),
        processors: topology.vp_count(),
    }
}

fn rejected(reason: MigrationErrorReason, role: Role, message: &str) -> MigrationError {
    MigrationError::new(reason, Some(role), message)
}

fn not_waiting(role: Role) -> MigrationError {
    rejected(
        MigrationErrorReason::ActionNotAccepted,
        role,
        "the VM does not wait for the client",
    )
}

/// Returns an error with an item for each state unit that failed. If no unit
/// failed, the item has `name`.
fn state_error(
    reason: MigrationErrorReason,
    role: Role,
    message: &str,
    name: &str,
    error: &anyhow::Error,
) -> MigrationError {
    let mut result = MigrationError::new(reason, Some(role), message);
    if let Some(error) = find_unit_errors(error) {
        let units = error.unit_errors();
        result
            .items
            .extend(units.map(|(name, error)| MigrationErrorItem::new(name, error)));
    }
    if result.items.is_empty() {
        result = result.with(MigrationErrorItem::new(name, error));
    }
    result
}

fn find_unit_errors(error: &anyhow::Error) -> Option<&StateTransitionError> {
    error.chain().find_map(|error| error.downcast_ref())
}

/// Describes how the guest changed its power state.
fn guest_error(reason: &HaltReason) -> MigrationError {
    let (event, message, vp) = match *reason {
        HaltReason::PowerOff => (GuestEvent::Shutdown, "the guest shut down", None),
        HaltReason::Reset => (GuestEvent::Reset, "the guest reset the VM", None),
        HaltReason::Hibernate => (GuestEvent::Hibernate, "the guest hibernated", None),
        HaltReason::TripleFault { vp, .. } => (
            GuestEvent::Crash,
            "the guest crashed",
            Some((vp, "triple fault")),
        ),
        HaltReason::Watchdog => (
            GuestEvent::WatchdogTimeout,
            "the watchdog of the guest expired",
            None,
        ),
        HaltReason::DebugBreak { vp } => (
            GuestEvent::DebugStop,
            "a debugger stopped the guest",
            vp.map(|vp| (vp, "breakpoint")),
        ),
        HaltReason::SingleStep { vp } => (
            GuestEvent::DebugStop,
            "a debugger stopped the guest",
            Some((vp, "single step")),
        ),
        HaltReason::HwBreakpoint { vp, .. } => (
            GuestEvent::DebugStop,
            "a debugger stopped the guest",
            Some((vp, "hardware breakpoint")),
        ),
    };
    let mut error = rejected(MigrationErrorReason::GuestInitiated, Role::Source, message);
    error.guest_event = Some(event);
    if let Some((vp, text)) = vp {
        let name = format!("virtual processor {vp}");
        error = error.with(MigrationErrorItem::new(name, text));
    }
    error
}

impl DestinationVm {
    /// Waits for the state and for the request to run the VM. Returns `None` if
    /// the worker must stop.
    pub async fn wait(
        self,
        rpc: &mut mesh::Receiver<VmRpc>,
        worker_rpc: &mut mesh::Receiver<WorkerRpc<RestartState>>,
    ) -> anyhow::Result<Option<LoadedVm>> {
        type Received = Result<MigratedVm<SavedState>, MigrationError>;
        enum Event {
            WorkerRpc(Result<WorkerRpc<RestartState>, mesh::RecvError>),
            VmRpc(Result<VmRpc, mesh::RecvError>),
            Received(Result<Received, mesh::RecvError>),
        }

        let mut attempt: Option<(mesh::OneshotReceiver<Received>, _)> = None;
        let mut orchestration = None;
        let mut received: Option<MigratedVm<SavedState>> = None;
        loop {
            let a = rpc.recv().map(Event::VmRpc);
            let b = worker_rpc.recv().map(Event::WorkerRpc);
            let c = async {
                match &mut attempt {
                    Some((recv, _)) if received.is_none() => Event::Received(recv.await),
                    _ => std::future::pending().await,
                }
            };
            match (a, b, c).race().await {
                Event::Received(result) => {
                    received = Some(
                        result
                            .context("migration thread failed")?
                            .context("migration failed")?,
                    );
                }
                Event::VmRpc(Ok(VmRpc::StartMigration(rpc))) => {
                    rpc.handle_sync(|mut params| {
                        check_start(Role::Destination, params.request.role, attempt.is_some())?;
                        let id = params.request.migration_id.clone();
                        let (send, recv) = mesh::oneshot();
                        attempt = Some((recv, params.events.clone()));
                        let (context, cancel) = params.cancel.with_cancel();
                        params.cancel = context;
                        let running = Orchestration::spawn(
                            &id,
                            Role::Destination,
                            migration_orchestration::run_destination(
                                *params,
                                vm_memory(&self.vm.mem_layout, &self.vm.processor_topology),
                                self.vm.gm.clone(),
                                |state| {
                                    mesh::payload::decode::<ProtobufMessage>(state)
                                        .and_then(|message| message.parse())
                                        .map_err(|error| {
                                            MigrationErrorItem::from_error("saved state", &error)
                                        })
                                },
                                send,
                            ),
                        );
                        orchestration = Some((running, cancel));
                        Ok(())
                    });
                }
                Event::VmRpc(Ok(VmRpc::ResumeMigratedVm(rpc))) => {
                    let (Some((_, events)), Some(vm)) = (&attempt, received.take()) else {
                        rpc.complete(Err(not_waiting(Role::Destination)));
                        continue;
                    };
                    return self.load(rpc, vm, events).await.map(Some);
                }
                Event::VmRpc(Ok(VmRpc::QueryMemory(rpc))) => rpc.handle_failable_sync(|()| {
                    anyhow::Ok(super::super::memory::fixed_memory_state(&self.vm.cfg.numa))
                }),
                Event::VmRpc(Ok(_)) => tracing::warn!("rejected an operation on a migrating VM"),
                Event::WorkerRpc(Ok(WorkerRpc::Inspect(deferred))) => deferred.respond(|resp| {
                    resp.field("memory", &self.vm.memory_manager)
                        .field("memory_layout", &self.vm.mem_layout);
                }),
                Event::WorkerRpc(Ok(WorkerRpc::Restart(rpc))) => {
                    let error = anyhow::anyhow!("the VM waits for a migration");
                    rpc.complete(Err(RemoteError::new(error)));
                }
                Event::WorkerRpc(Ok(WorkerRpc::Stop) | Err(_)) | Event::VmRpc(Err(_)) => {
                    if let Some((orchestration, mut cancel)) = orchestration {
                        cancel.cancel();
                        orchestration.wait().await;
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// Creates the devices, restores the state, and runs the VM.
    async fn load(
        self,
        rpc: ResumeMigratedVmRpc,
        migrated: MigratedVm<SavedState>,
        events: &mesh::Sender<MigrationEvent>,
    ) -> anyhow::Result<LoadedVm> {
        let MigratedVm { state, running } = migrated;
        let mut vm = match self.vm.load(Some(state), self.notify).await {
            Ok(vm) => vm,
            Err(error) => {
                let (reason, message) = if find_unit_errors(&error).is_some() {
                    (
                        MigrationErrorReason::RestoreFailed,
                        "the state of the VM cannot be restored",
                    )
                } else {
                    (
                        MigrationErrorReason::DeviceSetupFailed,
                        "the devices of the VM cannot be created",
                    )
                };
                let role = Role::Destination;
                rpc.complete(Err(state_error(reason, role, message, "devices", &error)));
                return Err(error);
            }
        };
        if running {
            vm.resume().await;
        }
        events.send(MigrationEvent::now(MigrationEventKind::BlackoutEnded {
            running,
        }));
        rpc.complete(Ok(()));
        Ok(vm)
    }
}

/// Checks a request to start an attempt.
fn check_start(expected: Role, role: Role, active: bool) -> Result<(), MigrationError> {
    if role != expected {
        let item = MigrationErrorItem::new("role", format_args!("the VM is a {expected:?}"));
        return Err(rejected(
            MigrationErrorReason::RoleMismatch,
            expected,
            "the role does not match the VM",
        )
        .with(item));
    }
    if active {
        return Err(rejected(
            MigrationErrorReason::MigrationActive,
            role,
            "the VM already has an attempt",
        ));
    }
    Ok(())
}

/// The attempt of a source, in the loop that owns the VM.
pub(super) struct SourceAttempt {
    requests: mesh::Receiver<SourceRequest>,
    events: mesh::Sender<MigrationEvent>,
    /// Tells the orchestration that the guest changed its power state.
    halted: Option<mesh::OneshotSender<MigrationError>>,
    was_running: bool,
}

/// What the loop knows about migrations.
#[derive(Default)]
pub(super) struct SourceMigration {
    attempt: Option<SourceAttempt>,
    /// The orchestration of the latest attempt. It can still tell the other node
    /// the result after the attempt.
    orchestration: Option<Orchestration>,
    /// The guest has changed its power state, and waits for a reset.
    guest_halted: Option<MigrationError>,
}

impl SourceMigration {
    /// Returns the next request. Never returns if there is none.
    pub async fn next(&mut self) -> SourceRequest {
        if let Some(attempt) = &mut self.attempt {
            if let Ok(request) = attempt.requests.recv().await {
                return request;
            }
        }
        std::future::pending().await
    }

    /// Returns whether `rpc` must be rejected.
    pub fn conflicts_with(&self, rpc: &VmRpc) -> bool {
        self.attempt.is_some()
            && !matches!(
                rpc,
                VmRpc::QueryMemory(_) | VmRpc::StartMigration(_) | VmRpc::ResumeMigratedVm(_)
            )
    }

    pub fn is_active(&self) -> bool {
        self.attempt.is_some()
    }

    pub fn guest_halted(&mut self, reason: &HaltReason) {
        let error = guest_error(reason);
        if let Some(halted) = self.attempt.as_mut().and_then(|a| a.halted.take()) {
            halted.send(error.clone());
        }
        self.guest_halted.get_or_insert(error);
    }

    pub fn guest_restarted(&mut self) {
        self.guest_halted = None;
    }

    pub fn start(
        &mut self,
        vm: &LoadedVm,
        params: StartMigrationParams,
    ) -> Result<(), MigrationError> {
        check_start(Role::Source, params.request.role, self.attempt.is_some())?;
        if let Some(error) = &self.guest_halted {
            return Err(error.clone());
        }
        let (send, requests) = mesh::channel();
        let (halted, guest_halted) = mesh::oneshot();
        self.attempt = Some(SourceAttempt {
            requests,
            events: params.events.clone(),
            halted: Some(halted),
            was_running: false,
        });
        let id = params.request.migration_id.clone();
        self.orchestration = Some(Orchestration::spawn(
            &id,
            Role::Source,
            migration_orchestration::run_source(
                params,
                vm_memory(&vm.inner.mem_layout, &vm.inner.processor_topology),
                vm.inner.gm.clone(),
                send,
                guest_halted,
            ),
        ));
        Ok(())
    }

    /// Ends the attempt, because the VM stops. The memory of the VM must still
    /// exist.
    pub async fn end(self) {
        // The orchestration ends when nobody owns the VM any more.
        drop(self.attempt);
        if let Some(orchestration) = self.orchestration {
            orchestration.wait().await;
        }
    }

    /// Handles a request of the orchestration.
    pub async fn handle(&mut self, vm: &mut LoadedVm, request: SourceRequest) {
        match request {
            SourceRequest::Stop(rpc) => rpc.complete(self.stop(vm).await),
            SourceRequest::Save(rpc) => {
                let running = self.attempt.as_ref().is_some_and(|a| a.was_running);
                rpc.handle(async |()| {
                    let state = vm.save().await.map_err(|error| {
                        state_error(
                            MigrationErrorReason::SaveFailed,
                            Role::Source,
                            "the state of the VM cannot be saved",
                            "virtual machine",
                            &error,
                        )
                    })?;
                    Ok(SavedVm {
                        state: mesh::payload::encode(ProtobufMessage::new(state)),
                        running,
                    })
                })
                .await
            }
            // The supported VMs have no external resources.
            SourceRequest::Release(rpc) => rpc.complete(Ok(())),
            SourceRequest::Continue(rpc) => {
                let running = self.continue_vm(vm).await;
                rpc.complete(running);
            }
        }
    }

    async fn stop(&mut self, vm: &mut LoadedVm) -> Result<(), MigrationError> {
        let was_running = vm.pause().await;
        if let Some(attempt) = &mut self.attempt {
            attempt.was_running = was_running;
        }
        // Stopping the VM reports all power events of the guest.
        while let Ok(reason) = vm.inner.halt_recv.try_recv() {
            self.guest_halted
                .get_or_insert_with(|| guest_error(&reason));
            vm.inner.client_notify_send.send(reason);
        }
        match &self.guest_halted {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    /// Ends the attempt. The devices still have their state, because the VM did
    /// not run after it was stopped. Returns whether the VM runs.
    async fn continue_vm(&mut self, vm: &mut LoadedVm) -> bool {
        let was_running = self.attempt.take().is_some_and(|a| a.was_running);
        if was_running {
            vm.resume().await;
        }
        was_running
    }

    /// Runs the VM on this node after the transfer, because the client wants
    /// this.
    pub async fn resume(&mut self, vm: &mut LoadedVm, rpc: Rpc<(), Result<(), MigrationError>>) {
        // The orchestration drops its sender before it reports the end of the
        // transfer.
        let waiting = self.attempt.as_mut().and_then(|attempt| {
            let ended = matches!(attempt.requests.try_recv(), Err(TryRecvError::Closed));
            ended.then(|| attempt.events.clone())
        });
        let Some(events) = waiting else {
            rpc.complete(Err(not_waiting(Role::Source)));
            return;
        };
        let running = self.continue_vm(vm).await;
        events.send(MigrationEvent::now(MigrationEventKind::BlackoutEnded {
            running,
        }));
        rpc.complete(Ok(()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use inspect::InspectMut;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use state_unit::StateUnit;
    use state_unit::StateUnits;
    use state_unit::run_unit;
    use test_with_tracing::test;
    use vmcore::save_restore::RestoreError;
    use vmcore::save_restore::SaveError;
    use vmcore::save_restore::SavedStateBlob;

    #[derive(InspectMut)]
    struct NoSave {
        fails: bool,
    }

    impl StateUnit for NoSave {
        async fn start(&mut self) {}
        async fn stop(&mut self) {}
        async fn reset(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
        async fn save(&mut self) -> Result<Option<SavedStateBlob>, SaveError> {
            match self.fails {
                true => Err(SaveError::NotSupported),
                false => Ok(None),
            }
        }
        async fn restore(&mut self, _: SavedStateBlob) -> Result<(), RestoreError> {
            Ok(())
        }
    }

    /// The error passes through several layers on its way to the client.
    #[async_test]
    async fn error_names_each_failed_unit(driver: DefaultDriver) {
        let mut units = StateUnits::new();
        let _units = [("ioapic", true), ("pit", false), ("serial", true)].map(|(name, fails)| {
            units
                .add(name)
                .spawn(&driver, |recv| run_unit(NoSave { fails }, recv))
                .unwrap()
        });
        let error = units.save().await.err().expect("two units fail");
        let error = anyhow::Error::from(error).context("cannot save");
        let mut error = state_error(
            MigrationErrorReason::SaveFailed,
            Role::Source,
            "the state of the VM cannot be saved",
            "virtual machine",
            &error,
        );
        error.items.sort_by(|a, b| a.name.cmp(&b.name));
        let text = SaveError::NotSupported.to_string();
        assert_eq!(
            error.items,
            ["ioapic", "serial"].map(|name| MigrationErrorItem::new(name, &text))
        );

        // An error that does not come from a unit keeps all of its causes.
        let error = anyhow::anyhow!("cause").context("effect");
        let error = state_error(
            MigrationErrorReason::DeviceSetupFailed,
            Role::Destination,
            "the devices of the VM cannot be created",
            "devices",
            &error,
        );
        assert_eq!(
            error.items,
            [MigrationErrorItem::new("devices", "effect: cause")]
        );
    }

    #[test]
    fn guest_events_are_reported_with_their_processor() {
        for (reason, event, processor) in [
            (HaltReason::PowerOff, GuestEvent::Shutdown, None),
            (HaltReason::Reset, GuestEvent::Reset, None),
            (HaltReason::Hibernate, GuestEvent::Hibernate, None),
            (HaltReason::Watchdog, GuestEvent::WatchdogTimeout, None),
            (
                HaltReason::TripleFault {
                    vp: 3,
                    registers: None,
                },
                GuestEvent::Crash,
                Some("virtual processor 3"),
            ),
            (
                HaltReason::DebugBreak { vp: None },
                GuestEvent::DebugStop,
                None,
            ),
            (
                HaltReason::SingleStep { vp: 1 },
                GuestEvent::DebugStop,
                Some("virtual processor 1"),
            ),
        ] {
            let error = guest_error(&reason);
            assert_eq!(error.reason, MigrationErrorReason::GuestInitiated);
            assert_eq!(error.guest_event, Some(event));
            let items = error.items.iter().map(|item| item.name.as_str());
            assert!(items.eq(processor), "{reason:?}: {:?}", error.items);
        }
    }
}
