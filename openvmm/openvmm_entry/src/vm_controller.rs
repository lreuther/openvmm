// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! VM controller task that owns exclusive resources (worker handles,
//! DiagInspector, vtl2_settings) and exposes them to the REPL via mesh RPC.

pub(crate) mod migration;

use crate::DiagInspector;
use crate::cli_args::GuestPowerAction;
use crate::meshworker::VmmMesh;
use anyhow::Context;
use futures::FutureExt;
use futures::StreamExt;
use futures_concurrency::stream::Merge;
use get_resources::ged::GuestServicingFlags;
use guid::Guid;
use inspect::InspectMut;
use mesh::CancelContext;
use mesh::rpc::Rpc;
use mesh::rpc::RpcError;
use mesh::rpc::RpcSend;
use mesh_worker::WorkerEvent;
use mesh_worker::WorkerHandle;
use migration::ActiveMigration;
use migration::MigrationUpdate;
use migration::Step;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::MigrationReport;
use openvmm_defs::migration::PrepareTeardownRpc;
use openvmm_defs::migration::StartMigration;
use openvmm_defs::migration::StartMigrationParams;
use openvmm_defs::rpc::VmRpc;
use sandbox::profiles::SandboxRole;
use std::path::Path;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use vmm_core_defs::HaltReason;

/// Limits the time to stop a VM worker.
pub(crate) struct StopLimits {
    /// How long the worker can take to stop.
    stop: Duration,
    /// How long its process can take to end afterwards.
    end_of_process: Duration,
}

impl Default for StopLimits {
    fn default() -> Self {
        Self {
            stop: Duration::from_mins(2),
            end_of_process: Duration::from_secs(30),
        }
    }
}

/// Inspection target: host-side workers or the paravisor.
#[derive(Clone, Copy, mesh::MeshPayload)]
pub enum InspectTarget {
    Host,
    Paravisor,
}

/// RPC enum for operations requiring exclusive resources.
///
/// All variants derive `MeshPayload` so the boundary is cross-process
/// remotable in the future.
#[derive(mesh::MeshPayload)]
pub enum VmControllerRpc {
    /// Restart the VM worker.
    Restart(Rpc<(), Result<(), mesh::error::RemoteError>>),
    /// Restart the VNC worker.
    RestartVnc(Rpc<(), Result<(), mesh::error::RemoteError>>),
    /// Deferred inspection (commands and tab-completion).
    Inspect(InspectTarget, inspect::Deferred),
    /// Query current VTL2 settings (returned as protobuf-encoded bytes).
    GetVtl2Settings(Rpc<(), Option<Vec<u8>>>),
    /// Add a VTL0 SCSI disk backed by a VTL2 storage device.
    AddVtl0ScsiDisk(Rpc<AddVtl0ScsiDiskParams, Result<(), mesh::error::RemoteError>>),
    /// Remove a VTL0 SCSI disk.
    RemoveVtl0ScsiDisk(Rpc<RemoveVtl0ScsiDiskParams, Result<(), mesh::error::RemoteError>>),
    /// Remove a VTL0 SCSI disk by NVMe namespace ID.
    RemoveVtl0ScsiDiskByNvmeNsid(
        Rpc<RemoveVtl0ScsiDiskByNvmeNsidParams, Result<Option<u32>, mesh::error::RemoteError>>,
    ),
    /// Save a VM snapshot to a directory. Returns the generated snapshot ID.
    SaveSnapshot(Rpc<String, Result<Guid, mesh::error::RemoteError>>),
    /// Dump VM state (VP registers + memory) to a `.vmrs` file.
    DumpState(Rpc<String, Result<(), mesh::error::RemoteError>>),
    /// Service (update) the VTL2 firmware.
    ServiceVtl2(Rpc<ServiceVtl2Params, Result<u64, mesh::error::RemoteError>>),
    /// Starts a migration attempt. Completes when the worker accepted it.
    StartMigration(Rpc<Box<StartMigration>, Result<(), MigrationError>>),
    /// Cancels the transfer. The updates report the result.
    CancelMigration,
    /// Runs the VM on this node as soon as the transfer allows it. The updates
    /// report the result.
    ResumeMigratedVm,
    /// Asks the worker whether the VM can be removed now. The worker answers. [`Self::Quit`] must
    /// follow if it accepts.
    PrepareTeardown(PrepareTeardownRpc),
    /// Stop the VM and quit.
    Quit,
}

#[derive(mesh::MeshPayload)]
pub struct AddVtl0ScsiDiskParams {
    pub controller_guid: Guid,
    pub lun: u32,
    pub device_type: i32,
    pub device_path: Guid,
    pub sub_device_path: u32,
}

#[derive(mesh::MeshPayload)]
pub struct RemoveVtl0ScsiDiskParams {
    pub controller_guid: Guid,
    pub lun: u32,
}

#[derive(mesh::MeshPayload)]
pub struct RemoveVtl0ScsiDiskByNvmeNsidParams {
    pub controller_guid: Guid,
    pub nvme_controller_guid: Guid,
    pub nsid: u32,
}

#[derive(mesh::MeshPayload)]
pub struct ServiceVtl2Params {
    pub user_mode_only: bool,
    pub igvm: Option<String>,
    pub nvme_keepalive: bool,
    pub mana_keepalive: bool,
}

/// Events sent from the VmController to the REPL.
#[derive(mesh::MeshPayload)]
pub enum VmControllerEvent {
    /// The VM worker stopped (normally or with error).
    WorkerStopped { error: Option<String> },
    /// The VNC worker stopped or failed.
    VncWorkerStopped { error: Option<String> },
    /// The guest halted.
    GuestHalt(String),
    /// The controller requests that the process exit with this code, because the
    /// guest drove a power event the user opted into exiting on.
    ExitRequested { code: i32 },
    /// The migration attempt changed.
    Migration(MigrationUpdate),
}

/// Owns exclusive VM resources and services RPCs from the REPL.
pub struct VmController {
    pub(crate) mesh: VmmMesh,
    pub(crate) vm_worker: WorkerHandle,
    pub(crate) vnc_worker: Option<WorkerHandle>,
    pub(crate) gdb_worker: Option<WorkerHandle>,
    pub(crate) diag_inspector: Option<DiagInspector>,
    pub(crate) vtl2_settings: Option<vtl2_settings_proto::Vtl2Settings>,
    pub(crate) ged_rpc: Option<mesh::Sender<get_resources::ged::GuestEmulationRequest>>,
    pub(crate) vm_rpc: mesh::Sender<VmRpc>,
    pub(crate) paravisor_diag: Option<Arc<diag_client::DiagClient>>,
    pub(crate) igvm_path: Option<PathBuf>,
    pub(crate) memory_backing_file: Option<PathBuf>,
    pub(crate) memory: u64,
    pub(crate) processors: u32,
    pub(crate) log_file: Option<PathBuf>,
    pub(crate) crash_dump_path: Option<PathBuf>,
    pub(crate) guest_power_actions: GuestPowerActions,
    /// The process of the VM worker, if it has its own.
    pub(crate) vm_process: Option<i32>,
    pub(crate) migration: Option<ActiveMigration>,
    /// Set when the VM takes part in a migration. Its client must not wait
    /// forever for a worker that hangs.
    pub(crate) stop_limits: Option<StopLimits>,
}

/// The action to take for each guest power event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GuestPowerActions {
    /// Guest powered off or hibernated.
    pub(crate) shutdown: GuestPowerAction,
    /// Guest requested a reset.
    pub(crate) reset: GuestPowerAction,
    /// Guest triple-faulted.
    pub(crate) crash: GuestPowerAction,
    /// Guest watchdog timer expired.
    pub(crate) watchdog: GuestPowerAction,
}

impl Default for GuestPowerActions {
    /// The historical behavior: a guest reset and a watchdog timeout reboot in
    /// place; a power-off or crash keeps the stopped VM.
    fn default() -> Self {
        Self {
            shutdown: GuestPowerAction::Halt,
            reset: GuestPowerAction::Reset,
            crash: GuestPowerAction::Halt,
            watchdog: GuestPowerAction::Reset,
        }
    }
}

/// Forwards a report of the worker to the RPC server.
fn forward(report: MigrationReport, event_send: &mesh::Sender<VmControllerEvent>) {
    match report {
        MigrationReport::Event(event) => {
            event_send.send(VmControllerEvent::Migration(MigrationUpdate::Event(event)));
        }
        MigrationReport::ProcessorsCanStart(rpc) => {
            // The status must contain this before a processor can run. If the
            // worker terminates later, it is unknown whether the VM ran.
            let update = MigrationUpdate::ProcessorsCanStart;
            event_send.send(VmControllerEvent::Migration(update));
            rpc.complete(());
        }
    }
}

/// Decide what to do for a guest halt, given the per-event actions.
fn action_for(reason: &HaltReason, actions: &GuestPowerActions) -> GuestPowerAction {
    match reason {
        HaltReason::PowerOff | HaltReason::Hibernate => actions.shutdown,
        HaltReason::Reset => actions.reset,
        HaltReason::TripleFault { .. } => actions.crash,
        HaltReason::Watchdog => actions.watchdog,
        // Any other halt reason keeps the stopped VM for inspection.
        _ => GuestPowerAction::Halt,
    }
}

impl VmController {
    /// Run the controller, processing RPCs and worker events until the VM
    /// stops or the caller (REPL or ttrpc server) sends Quit.
    pub async fn run(
        mut self,
        mut rpc_recv: mesh::Receiver<VmControllerRpc>,
        event_send: mesh::Sender<VmControllerEvent>,
        mut notify_recv: mesh::Receiver<HaltReason>,
    ) {
        enum Event {
            Rpc(VmControllerRpc),
            RpcClosed,
            Worker(WorkerEvent),
            VncWorker(WorkerEvent),
            Halt(HaltReason),
            Migration(MigrationReport),
            Resumed(Result<Result<(), MigrationError>, RpcError>),
            WorkerIsLate(Duration),
        }

        let mut quit = false;
        // How long the worker did not end by itself.
        let mut late = None;
        let mut rpc_closed = false;
        // The guest halted during a migration that has ended now.
        let mut deferred_halt = None;
        loop {
            let event = if let Some(reason) = deferred_halt.take() {
                Event::Halt(reason)
            } else {
                let rpc = pin!(async {
                    if rpc_closed {
                        std::future::pending().await
                    } else {
                        match rpc_recv.next().await {
                            Some(msg) => Event::Rpc(msg),
                            None => Event::RpcClosed,
                        }
                    }
                });
                let vm = (&mut self.vm_worker).map(Event::Worker);
                let vnc = futures::stream::iter(self.vnc_worker.as_mut())
                    .flatten()
                    .map(Event::VncWorker);
                let halt = (&mut notify_recv).map(Event::Halt);
                let end = self.migration.as_ref().and_then(|m| m.expected_end());
                let worker_is_late = pin!(async {
                    let Some((start, limit)) = end else {
                        return std::future::pending().await;
                    };
                    let rest = limit.saturating_sub(start.elapsed());
                    CancelContext::new().with_timeout(rest).cancelled().await;
                    Event::WorkerIsLate(limit)
                });
                let (events, resume) = match &mut self.migration {
                    Some(migration) => (Some(&mut migration.reports), migration.resume.as_mut()),
                    None => (None, None),
                };
                let events = futures::stream::iter(events)
                    .flatten()
                    .map(Event::Migration);
                let resume = pin!(async {
                    match resume {
                        Some(resume) => Event::Resumed(resume.await),
                        None => std::future::pending().await,
                    }
                });

                (
                    rpc.into_stream(),
                    vm,
                    vnc,
                    halt,
                    events,
                    resume.into_stream(),
                    worker_is_late.into_stream(),
                )
                    .merge()
                    .next()
                    .await
                    .unwrap()
            };

            match event {
                Event::Rpc(rpc) => {
                    self.handle_rpc(rpc, &mut quit, &event_send).await;
                    if quit && self.stop_limits.is_some() {
                        // Do not wait here, because the worker might not react.
                        break;
                    }
                }
                Event::RpcClosed => {
                    // Controller RPC channel closed (REPL/ttrpc disconnected).
                    // Stop the VM.
                    tracing::info!("controller RPC channel closed, stopping VM");
                    self.vm_worker.stop();
                    quit = true;
                    rpc_closed = true;
                }
                Event::Migration(report) => {
                    deferred_halt = self.handle_migration_report(report, &event_send);
                }
                Event::WorkerIsLate(limit) => {
                    tracing::error!(?limit, "the VM is lost, but its worker does not end");
                    late = Some(limit);
                    break;
                }
                Event::Resumed(result) => {
                    // The reports that precede this say whether the VM ran.
                    while let Some(migration) = &mut self.migration
                        && let Ok(report) = migration.reports.try_recv()
                    {
                        let halt = self.handle_migration_report(report, &event_send);
                        deferred_halt = deferred_halt.or(halt);
                    }
                    if let Some(migration) = &mut self.migration {
                        migration.resume = None;
                        match result {
                            // The worker also sends an event.
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => {
                                migration.resume_failed();
                                event_send.send(VmControllerEvent::Migration(
                                    MigrationUpdate::ResumeFailed(error),
                                ));
                            }
                            // The end of the worker follows.
                            Err(_) => {}
                        }
                    }
                }
                Event::Worker(event) => match event {
                    WorkerEvent::Stopped => {
                        self.finish_migration(&event_send, None).await;
                        if quit {
                            tracing::info!("vm stopped");
                        } else {
                            tracing::error!("vm worker unexpectedly stopped");
                        }
                        event_send.send(VmControllerEvent::WorkerStopped { error: None });
                        break;
                    }
                    WorkerEvent::Failed(err) => {
                        tracing::error!(error = &err as &dyn std::error::Error, "vm worker failed");
                        let mut item = MigrationErrorItem::from_error("VM worker", &err);
                        if let Some(pid) = self.vm_process {
                            // The log contains the exit code of the process.
                            item.error = format!("process {pid}: {}", item.error);
                        }
                        self.finish_migration(&event_send, Some(item)).await;
                        event_send.send(VmControllerEvent::WorkerStopped {
                            error: Some(format!("{err:#}")),
                        });
                        break;
                    }
                    WorkerEvent::RestartFailed(err) => {
                        tracing::error!(
                            error = &err as &dyn std::error::Error,
                            "vm worker restart failed"
                        );
                    }
                    WorkerEvent::Started => {
                        tracing::info!("vm worker restarted");
                    }
                },
                Event::VncWorker(event) => match event {
                    WorkerEvent::Stopped => {
                        tracing::error!("vnc unexpectedly stopped");
                        event_send.send(VmControllerEvent::VncWorkerStopped { error: None });
                    }
                    WorkerEvent::Failed(err) => {
                        tracing::error!(
                            error = &err as &dyn std::error::Error,
                            "vnc worker failed"
                        );
                        event_send.send(VmControllerEvent::VncWorkerStopped {
                            error: Some(format!("{err:#}")),
                        });
                    }
                    WorkerEvent::RestartFailed(err) => {
                        tracing::error!(
                            error = &err as &dyn std::error::Error,
                            "vnc worker restart failed"
                        );
                    }
                    WorkerEvent::Started => {
                        tracing::info!("vnc worker restarted");
                    }
                },
                Event::Halt(reason) if self.migration.as_ref().is_some_and(|m| m.controls_vm()) => {
                    // The worker ends the attempt. The action follows then.
                    tracing::info!(?reason, "guest halted during a migration");
                    if let Some(migration) = &mut self.migration {
                        migration.deferred_halt = Some(reason);
                    }
                }
                Event::Halt(reason) => {
                    tracing::info!(?reason, "guest halted");
                    // On a guest crash, write a `.vmrs` dump (if configured)
                    // before applying the crash action, since a `Reset` action
                    // would wipe the guest state we want to capture.
                    if matches!(&reason, HaltReason::TripleFault { .. }) {
                        if let Some(path) = self.crash_dump_path.clone() {
                            tracing::info!(path = %path.display(), "dumping VM state on guest crash");
                            match self.handle_dump_state(&path).await {
                                Ok(()) => tracing::info!(
                                    path = %path.display(),
                                    "VM state dumped to VMRS file on guest crash"
                                ),
                                Err(err) => tracing::error!(
                                    error = err.as_ref() as &dyn std::error::Error,
                                    path = %path.display(),
                                    "failed to write VM crash dump"
                                ),
                            }
                        }
                    }
                    let action = action_for(&reason, &self.guest_power_actions);
                    match action {
                        GuestPowerAction::Exit(code) => {
                            // The VM worker's teardown deadlocks once the guest vCPUs
                            // are parked, so don't stop it here; signal the runner to
                            // exit instead.
                            tracing::info!(exit_code = code, "requesting exit on guest halt");
                            event_send.send(VmControllerEvent::ExitRequested {
                                code: i32::from(code),
                            });
                            return;
                        }
                        GuestPowerAction::Reset => {
                            // Reboot the VM in place.
                            tracing::info!("resetting VM on guest power event");
                            if let Err(err) = self.vm_rpc.call_failable(VmRpc::Reset, ()).await {
                                tracing::error!(
                                    error = &err as &dyn std::error::Error,
                                    "failed to reset VM on guest power event; keeping it stopped"
                                );
                                event_send
                                    .send(VmControllerEvent::GuestHalt(format!("{reason:?}")));
                            }
                        }
                        GuestPowerAction::Halt => {
                            event_send.send(VmControllerEvent::GuestHalt(format!("{reason:?}")));
                        }
                    }
                }
            }
        }

        // Ensure all workers are cleaned up before shutting down the mesh.
        self.vm_worker.stop();
        if let Some(limits) = self.stop_limits.take() {
            if let Err(error) = self.stop_worker_in_time(&limits, late).await {
                tracing::error!(
                    error = &error as &dyn std::error::Error,
                    "VM worker did not stop"
                );
                event_send.send(VmControllerEvent::Migration(MigrationUpdate::StopFailed(
                    error,
                )));
                // This ends the process on Windows.
                return;
            }
            let error = late.map(|_| "ended by OpenVMM, because it did not end by itself");
            let item = error.map(|error| MigrationErrorItem::new("VM worker", error));
            self.finish_migration(&event_send, item).await;
            if let Some(error) = error {
                let error = Some(error.into());
                event_send.send(VmControllerEvent::WorkerStopped { error });
            }
        } else if let Err(err) = self.vm_worker.join().await {
            tracing::error!(
                error = err.as_ref() as &dyn std::error::Error,
                "vm worker join failed"
            );
        }

        if let Some(mut vnc) = self.vnc_worker.take() {
            vnc.stop();
            if let Err(err) = vnc.join().await {
                tracing::error!(
                    error = err.as_ref() as &dyn std::error::Error,
                    "vnc worker join failed"
                );
            }
        }

        if let Some(mut gdb) = self.gdb_worker.take() {
            gdb.stop();
            if let Err(err) = gdb.join().await {
                tracing::error!(
                    error = err.as_ref() as &dyn std::error::Error,
                    "gdb worker join failed"
                );
            }
        }

        self.mesh.shutdown().await;
        if self.vm_process.is_some() {
            event_send.send(VmControllerEvent::Migration(MigrationUpdate::ProcessEnded));
        }
    }

    /// Waits until the VM worker stopped, and lets its process crash if that
    /// takes too long. `late`: how long the worker did not end already.
    async fn stop_worker_in_time(
        &mut self,
        limits: &StopLimits,
        late: Option<Duration>,
    ) -> Result<(), MigrationError> {
        let mut error = MigrationError::new(
            MigrationErrorReason::WorkerNotStopped,
            self.migration.as_ref().map(|migration| migration.role()),
            "the VM worker did not stop",
        );
        let stop = late.unwrap_or(limits.stop);
        let rest = late.map_or(stop, |_| Duration::ZERO);
        for (step, limit, rest) in [
            ("stop", stop, rest),
            (
                "end of the process",
                limits.end_of_process,
                limits.end_of_process,
            ),
        ] {
            if step != "stop" {
                let Some(pid) = self.vm_process else { break };
                tracing::error!(pid, "the VM worker does not stop, ending its process");
                self.mesh.crash(pid);
            }
            let join = CancelContext::new()
                .with_timeout(rest)
                .until_cancelled(self.vm_worker.join())
                .await;
            if let Ok(result) = join {
                if let Err(err) = result {
                    tracing::error!(
                        error = err.as_ref() as &dyn std::error::Error,
                        "vm worker join failed"
                    );
                }
                return Ok(());
            }
            error = error.with(MigrationErrorItem::new(
                step,
                format_args!("not complete after {limit:?}"),
            ));
        }
        Err(error)
    }

    async fn start_migration(&mut self, request: StartMigration) -> Result<(), MigrationError> {
        let (cancel_context, cancel) = CancelContext::new().with_cancel();
        let (send, reports) = mesh::channel();
        let role = request.role;
        let userfaultfd = match request.allow_post_copy {
            true => migration::open_userfaultfd(),
            false => None,
        };
        self.vm_rpc
            .call(
                VmRpc::StartMigration,
                Box::new(StartMigrationParams {
                    request,
                    cancel: cancel_context,
                    reports: send,
                    userfaultfd,
                }),
            )
            .await
            .map_err(|error| {
                MigrationError::new(
                    MigrationErrorReason::WorkerTerminated,
                    Some(role),
                    "the VM worker did not process the request",
                )
                .with(MigrationErrorItem::from_error("VM worker", &error))
            })??;
        self.migration = Some(ActiveMigration::new(role, cancel, reports));
        self.stop_limits.get_or_insert_default();
        Ok(())
    }

    /// Forwards a report. Returns the guest power event that waited until the
    /// attempt does not control the VM any more.
    fn handle_migration_report(
        &mut self,
        report: MigrationReport,
        event_send: &mesh::Sender<VmControllerEvent>,
    ) -> Option<HaltReason> {
        let step = match &report {
            MigrationReport::Event(event) => {
                let limits = self.stop_limits.as_ref().expect("set for the attempt");
                self.migration.as_mut()?.event(&event.kind, limits)
            }
            MigrationReport::ProcessorsCanStart(_) => Step::None,
        };
        forward(report, event_send);
        match step {
            Step::End => self.migration.take()?.deferred_halt,
            Step::Returned => self.migration.as_mut()?.deferred_halt.take(),
            Step::Resume | Step::None => None,
        }
    }

    fn perform(&mut self, step: Step, event_send: &mesh::Sender<VmControllerEvent>) {
        if let (Some(migration), Step::Resume) = (&mut self.migration, step) {
            event_send.send(VmControllerEvent::Migration(MigrationUpdate::Resuming));
            migration.resuming(self.vm_rpc.call(VmRpc::ResumeMigratedVm, ()));
        }
    }

    /// Reports the end of the worker after all of its events.
    async fn finish_migration(
        &mut self,
        event_send: &mesh::Sender<VmControllerEvent>,
        error: Option<MigrationErrorItem>,
    ) {
        if let Some(mut migration) = self.migration.take() {
            while let Some(report) = migration.reports.next().await {
                forward(report, event_send);
            }
            // The worker ends directly after it failed to run the VM. Its reply
            // is the only proof that the VM did not run.
            if let Some(resume) = migration.resume.take()
                && let Ok(Err(error)) = resume.await
            {
                event_send.send(VmControllerEvent::Migration(MigrationUpdate::ResumeFailed(
                    error,
                )));
            }
            event_send.send(VmControllerEvent::Migration(MigrationUpdate::WorkerEnded(
                error,
            )));
        }
    }

    async fn handle_rpc(
        &mut self,
        rpc: VmControllerRpc,
        quit: &mut bool,
        event_send: &mesh::Sender<VmControllerEvent>,
    ) {
        match rpc {
            VmControllerRpc::StartMigration(req) => {
                let (request, req) = req.split();
                let result = self.start_migration(*request).await;
                req.complete(result);
            }
            VmControllerRpc::CancelMigration => {
                if let Some(migration) = &mut self.migration {
                    migration.cancel.cancel();
                }
            }
            // The controller must not wait for a worker that possibly hangs.
            VmControllerRpc::PrepareTeardown(rpc) => {
                self.vm_rpc.send(VmRpc::PrepareTeardown(rpc));
            }
            VmControllerRpc::ResumeMigratedVm => {
                if let Some(migration) = &mut self.migration {
                    let step = migration.request_resume();
                    self.perform(step, event_send);
                }
            }
            VmControllerRpc::Restart(req) => {
                let result = self.handle_restart().await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::RestartVnc(req) => {
                let result = self.handle_restart_vnc().await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::Inspect(target, deferred) => {
                self.handle_inspect(target, deferred);
            }
            VmControllerRpc::GetVtl2Settings(req) => {
                let bytes = self
                    .vtl2_settings
                    .as_ref()
                    .map(prost::Message::encode_to_vec);
                req.complete(bytes);
            }
            VmControllerRpc::AddVtl0ScsiDisk(req) => {
                let (params, req) = req.split();
                let result = self.handle_add_vtl0_scsi_disk(params).await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::RemoveVtl0ScsiDisk(req) => {
                let (params, req) = req.split();
                let result = self.handle_remove_vtl0_scsi_disk(params).await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::RemoveVtl0ScsiDiskByNvmeNsid(req) => {
                let (params, req) = req.split();
                let result = self.handle_remove_vtl0_scsi_disk_by_nvme_nsid(params).await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::SaveSnapshot(req) => {
                let (dir, req) = req.split();
                let result = self.handle_save_snapshot(Path::new(&dir)).await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::DumpState(req) => {
                let (path, req) = req.split();
                let result = self.handle_dump_state(Path::new(&path)).await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::ServiceVtl2(req) => {
                let (params, req) = req.split();
                let result = self.handle_service_vtl2(params).await;
                req.complete(result.map_err(mesh::error::RemoteError::new));
            }
            VmControllerRpc::Quit => {
                tracing::info!("quitting");
                if let Some(migration) = &mut self.migration {
                    migration.cancel.cancel();
                }
                self.vm_worker.stop();
                *quit = true;
            }
        }
    }

    async fn handle_restart(&mut self) -> anyhow::Result<()> {
        let vm_host = self
            .mesh
            .make_worker_host(SandboxRole::Vm, self.log_file.clone())
            .await
            .context("spawning vm process failed")?;
        self.vm_worker.restart(&vm_host);
        Ok(())
    }

    async fn handle_restart_vnc(&mut self) -> anyhow::Result<()> {
        if let Some(vnc) = &mut self.vnc_worker {
            let vnc_host = self
                .mesh
                .make_host("vnc", None)
                .await
                .context("spawning vnc process failed")?;
            vnc.restart(&vnc_host);
            Ok(())
        } else {
            anyhow::bail!("no VNC server running")
        }
    }

    fn handle_inspect(&mut self, target: InspectTarget, deferred: inspect::Deferred) {
        let obj = inspect::adhoc_mut(|req| match target {
            InspectTarget::Host => {
                let mut resp = req.respond();
                resp.field("mesh", &self.mesh)
                    .field("vm", &self.vm_worker)
                    .field("vnc", self.vnc_worker.as_ref())
                    .field("gdb", self.gdb_worker.as_ref());
            }
            InspectTarget::Paravisor => {
                if let Some(inspector) = &mut self.diag_inspector {
                    inspector.inspect_mut(req);
                }
            }
        });
        deferred.inspect(obj);
    }

    async fn handle_save_snapshot(&self, dir: &Path) -> anyhow::Result<Guid> {
        let memory_file_path = self
            .memory_backing_file
            .as_ref()
            .context("save-snapshot requires --memory-backing-file")?;

        // Reject an existing destination before touching the VM, so a rejected
        // save leaves the VM running. This check is best-effort: the
        // destination could still be created before the snapshot is written.
        // `write_snapshot` claims it atomically with `create_dir` and never
        // overwrites existing data, so in that case the save just fails later,
        // with the VM paused.
        openvmm_helpers::snapshot::check_snapshot_destination(dir)?;

        // Pause the VM.
        self.vm_rpc
            .call(VmRpc::Pause, ())
            .await
            .context("failed to pause VM")?;

        // Get device state via existing VmRpc::Save.
        let saved_state_msg = self
            .vm_rpc
            .call_failable(VmRpc::Save, ())
            .await
            .context("failed to save state")?;

        // Serialize the ProtobufMessage to bytes for writing to disk.
        let saved_state_bytes = mesh::payload::encode(saved_state_msg);

        // Open for write: Windows FlushFileBuffers requires write access.
        let memory_file = fs_err::OpenOptions::new()
            .write(true)
            .open(memory_file_path)?;
        memory_file
            .sync_all()
            .context("failed to fsync memory backing file")?;

        // Build manifest.
        let snapshot_id = Guid::new_random();
        let manifest = openvmm_helpers::snapshot::SnapshotManifest {
            created_at: std::time::SystemTime::now().into(),
            openvmm_version: env!("CARGO_PKG_VERSION").to_string(),
            memory_size_bytes: self.memory,
            vp_count: self.processors,
            page_size: crate::system_page_size(),
            architecture: crate::GUEST_ARCH.to_string(),
            snapshot_id,
            ..Default::default()
        };

        // Write snapshot directory.
        openvmm_helpers::snapshot::write_snapshot(
            dir,
            &manifest,
            &saved_state_bytes,
            memory_file_path,
        )?;

        // VM stays paused. Do NOT resume.
        Ok(snapshot_id)
    }

    async fn handle_dump_state(&self, path: &Path) -> anyhow::Result<()> {
        // Write to a temporary file in the same directory, then rename into
        // place so readers never see a partially-written dump.
        let parent = path.parent().unwrap_or(Path::new("."));
        let tmp_file = tempfile::NamedTempFile::new_in(parent)
            .context("failed to create temp file for dump")?;

        // Dump state to the temp file (worker pauses, collects VP state +
        // streams memory, then resumes).
        self.vm_rpc
            .call_failable(VmRpc::DumpState, tmp_file.as_file().try_clone()?)
            .await
            .context("failed to dump state")?;

        // Persist the temp file to the final path.
        tmp_file.persist(path).map_err(|e| {
            anyhow::anyhow!(
                "failed to rename temp file to {}: {}",
                path.display(),
                e.error
            )
        })?;

        Ok(())
    }

    async fn handle_service_vtl2(&self, params: ServiceVtl2Params) -> anyhow::Result<u64> {
        let start;
        if params.user_mode_only {
            start = Instant::now();
            self.paravisor_diag
                .as_ref()
                .context("no paravisor diagnostics client")?
                .restart()
                .await?;
        } else {
            let igvm = params
                .igvm
                .map(PathBuf::from)
                .or_else(|| self.igvm_path.clone())
                .context("no igvm file loaded")?;
            let file = fs_err::File::open(igvm)?;
            start = Instant::now();
            let ged_rpc = self.ged_rpc.as_ref().context("no GED")?;
            openvmm_helpers::underhill::save_underhill(
                &self.vm_rpc,
                ged_rpc,
                GuestServicingFlags {
                    nvme_keepalive: params.nvme_keepalive,
                    mana_keepalive: params.mana_keepalive,
                },
                file.into(),
            )
            .await?;
            openvmm_helpers::underhill::restore_underhill(&self.vm_rpc, ged_rpc).await?;
        }
        let elapsed = Instant::now() - start;
        Ok(elapsed.as_millis() as u64)
    }

    async fn modify_vtl2_settings(
        &mut self,
        f: impl FnOnce(&mut vtl2_settings_proto::Vtl2Settings),
    ) -> anyhow::Result<()> {
        let mut settings_copy = self
            .vtl2_settings
            .clone()
            .context("vtl2 settings not configured")?;

        f(&mut settings_copy);

        let ged_rpc = self.ged_rpc.as_ref().context("no GED configured")?;

        ged_rpc
            .call_failable(
                get_resources::ged::GuestEmulationRequest::ModifyVtl2Settings,
                prost::Message::encode_to_vec(&settings_copy),
            )
            .await?;

        self.vtl2_settings = Some(settings_copy);
        Ok(())
    }

    async fn handle_add_vtl0_scsi_disk(
        &mut self,
        params: AddVtl0ScsiDiskParams,
    ) -> anyhow::Result<()> {
        let mut not_found = false;
        self.modify_vtl2_settings(|settings| {
            let dynamic = settings.dynamic.get_or_insert_default();

            let scsi_controller = dynamic.storage_controllers.iter_mut().find(|c| {
                c.instance_id == params.controller_guid.to_string()
                    && c.protocol
                        == vtl2_settings_proto::storage_controller::StorageProtocol::Scsi as i32
            });

            let Some(scsi_controller) = scsi_controller else {
                not_found = true;
                return;
            };

            scsi_controller.luns.push(vtl2_settings_proto::Lun {
                location: params.lun,
                device_id: Guid::new_random().to_string(),
                vendor_id: "OpenVMM".to_string(),
                product_id: "Disk".to_string(),
                product_revision_level: "1.0".to_string(),
                serial_number: "0".to_string(),
                model_number: "1".to_string(),
                physical_devices: Some(vtl2_settings_proto::PhysicalDevices {
                    r#type: vtl2_settings_proto::physical_devices::BackingType::Single.into(),
                    device: Some(vtl2_settings_proto::PhysicalDevice {
                        device_type: params.device_type,
                        device_path: params.device_path.to_string(),
                        sub_device_path: params.sub_device_path,
                    }),
                    devices: Vec::new(),
                }),
                is_dvd: false,
                ..Default::default()
            });
        })
        .await?;

        if not_found {
            anyhow::bail!("SCSI controller {} not found", params.controller_guid);
        }
        Ok(())
    }

    async fn handle_remove_vtl0_scsi_disk(
        &mut self,
        params: RemoveVtl0ScsiDiskParams,
    ) -> anyhow::Result<()> {
        self.modify_vtl2_settings(|settings| {
            let dynamic = settings.dynamic.as_mut();
            if let Some(dynamic) = dynamic {
                if let Some(scsi_controller) = dynamic.storage_controllers.iter_mut().find(|c| {
                    c.instance_id == params.controller_guid.to_string()
                        && c.protocol
                            == vtl2_settings_proto::storage_controller::StorageProtocol::Scsi as i32
                }) {
                    scsi_controller.luns.retain(|l| l.location != params.lun);
                }
            }
        })
        .await
    }

    async fn handle_remove_vtl0_scsi_disk_by_nvme_nsid(
        &mut self,
        params: RemoveVtl0ScsiDiskByNvmeNsidParams,
    ) -> anyhow::Result<Option<u32>> {
        let mut removed_lun = None;
        self.modify_vtl2_settings(|settings| {
            let dynamic = settings.dynamic.as_mut();
            if let Some(dynamic) = dynamic {
                if let Some(scsi_controller) = dynamic.storage_controllers.iter_mut().find(|c| {
                    c.instance_id == params.controller_guid.to_string()
                        && c.protocol
                            == vtl2_settings_proto::storage_controller::StorageProtocol::Scsi as i32
                }) {
                    let nvme_controller_str = params.nvme_controller_guid.to_string();
                    scsi_controller.luns.retain(|l| {
                        let dominated_by_nsid = l.physical_devices.as_ref().is_some_and(|pd| {
                            pd.device.as_ref().is_some_and(|d| {
                                d.device_type
                                    == vtl2_settings_proto::physical_device::DeviceType::Nvme as i32
                                    && d.device_path == nvme_controller_str
                                    && d.sub_device_path == params.nsid
                            })
                        });
                        if dominated_by_nsid {
                            removed_lun = Some(l.location);
                            false
                        } else {
                            true
                        }
                    });
                }
            }
        })
        .await?;
        Ok(removed_lun)
    }
}
