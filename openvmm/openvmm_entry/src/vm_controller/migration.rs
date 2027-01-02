// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The active migration attempt in the VM controller.
//!
//! The controller performs the operations that need the VM worker, and forwards
//! what happens to the RPC server in one ordered stream. The RPC server derives
//! the status from it.

use super::StopLimits;
use mesh::rpc::PendingRpc;
use migration_transport_defs::Role;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationEvent;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MigrationReport;
use openvmm_defs::migration::ReturnResult;
use openvmm_defs::migration::TransferResult;
use std::fs::File;
use std::time::Duration;
use std::time::Instant;
use vmm_core_defs::HaltReason;

/// What happened to the migration attempt.
#[derive(Debug, mesh::MeshPayload)]
pub enum MigrationUpdate {
    /// An event of the VM worker.
    Event(MigrationEvent),
    /// The worker was asked to run the VM. The transfer can still be in progress.
    Resuming,
    /// The virtual processors can run on this node from now on.
    ProcessorsCanStart,
    /// The VM could not run on the destination, or the source did not accept the request.
    ResumeFailed(MigrationError),
    /// The worker, and with it the VM, does not exist any more. Contains its
    /// error, if it failed.
    WorkerEnded(Option<MigrationErrorItem>),
    /// The process of the worker does not exist any more. This does not happen if the worker
    /// shares the process with this one.
    ProcessEnded,
    /// The worker did not stop.
    StopFailed(MigrationError),
}

/// What the controller has to do next.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) enum Step {
    None,
    /// Ask the worker to run the VM.
    Resume,
    /// The VM is under the control of its owner again, but the attempt has not
    /// ended.
    Returned,
    /// The attempt is over, and the VM stays.
    End,
}

/// Opens the device that lets accesses to missing memory wait. Only Linux needs it.
#[cfg(target_os = "linux")]
pub(super) fn open_userfaultfd() -> Option<Result<File, MigrationErrorItem>> {
    let device = userfaultfd::Device::open();
    Some(match device {
        Ok(device) => Ok(device.into()),
        Err(error) => Err(MigrationErrorItem::from_error("userfaultfd", &error)),
    })
}

#[cfg(not(target_os = "linux"))]
pub(super) fn open_userfaultfd() -> Option<Result<File, MigrationErrorItem>> {
    None
}

/// Returns whether accesses to missing memory can wait on this host.
#[cfg(target_os = "linux")]
pub(crate) fn can_wait_for_memory() -> bool {
    // The kernel can be too old, although it has the device.
    userfaultfd::Device::open()
        .and_then(|device| device.create())
        .is_ok()
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn can_wait_for_memory() -> bool {
    cfg!(windows)
}

pub(crate) struct ActiveMigration {
    role: Role,
    pub(super) cancel: mesh::Cancel,
    pub(super) reports: mesh::Receiver<MigrationReport>,
    /// Whether the transfer succeeded, after it ended.
    transferred: Option<bool>,
    /// The VM continues on the source, so the attempt does not control it any more.
    returned: bool,
    /// The worker was asked to run the VM.
    resuming: bool,
    /// Destination: completes when the worker runs the VM, or cannot run it. Source: completes
    /// when the worker accepts the request, or not. The reports contain the result.
    pub(super) resume: Option<PendingRpc<Result<(), MigrationError>>>,
    /// The guest changed its power state during the transfer.
    pub(super) deferred_halt: Option<HaltReason>,
    /// The VM is lost, so the worker must end within this time.
    expected_end: Option<(Instant, Duration)>,
}

impl ActiveMigration {
    pub(super) fn new(
        role: Role,
        cancel: mesh::Cancel,
        reports: mesh::Receiver<MigrationReport>,
    ) -> Self {
        Self {
            role,
            cancel,
            reports,
            transferred: None,
            returned: false,
            resuming: false,
            resume: None,
            deferred_halt: None,
            expected_end: None,
        }
    }

    pub(super) fn expected_end(&self) -> Option<(Instant, Duration)> {
        self.expected_end
    }

    pub(super) fn role(&self) -> Role {
        self.role
    }

    /// Whether a power event of the guest must wait for the attempt.
    pub(super) fn controls_vm(&self) -> bool {
        // The client learns the result of the transfer before the action.
        !self.returned || self.transferred.is_none()
    }

    /// Records that the worker was asked to run the VM.
    pub(super) fn resuming(&mut self, reply: PendingRpc<Result<(), MigrationError>>) {
        self.resuming = true;
        self.resume = Some(reply);
    }

    pub(super) fn resume_failed(&mut self) {
        self.resuming = false;
    }

    /// Records an event of the worker.
    pub(super) fn event(&mut self, event: &MigrationEventKind, limits: &StopLimits) -> Step {
        match event {
            MigrationEventKind::WorkerEnds { .. } => {
                self.expected_end
                    .get_or_insert((Instant::now(), limits.stop));
            }
            // The normal end of the worker probably hangs, too.
            MigrationEventKind::NotClosed(_) => {
                self.expected_end = Some((Instant::now(), limits.end_of_process));
            }
            MigrationEventKind::TransferEnded(result) => {
                self.transferred = Some(*result == TransferResult::Succeeded);
            }
            MigrationEventKind::ReturnEnded(result) => match result {
                ReturnResult::Complete { .. } => self.returned = true,
                // The client can try this again.
                ReturnResult::Retryable(_) => self.resuming = false,
                // The end of the worker follows.
                ReturnResult::Unusable(_) => {}
            },
            MigrationEventKind::AttemptEnded => return Step::End,
            _ => {}
        }
        match self.controls_vm() {
            true => Step::None,
            false => Step::Returned,
        }
    }

    /// The client wants to run the VM on this node.
    pub(super) fn request_resume(&mut self) -> Step {
        match (self.role, self.transferred) {
            _ if self.resuming => Step::None,
            // The worker waits for the end of the transfer.
            (Role::Source, Some(_)) | (Role::Destination, None | Some(true)) => Step::Resume,
            _ => Step::None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meshworker::VmmMesh;
    use crate::meshworker::WorkerMode;
    use crate::vm_controller::GuestPowerActions;
    use crate::vm_controller::StopLimits;
    use crate::vm_controller::VmController;
    use crate::vm_controller::VmControllerEvent;
    use crate::vm_controller::VmControllerRpc;
    use futures::StreamExt;
    use mesh::rpc::RpcSend;
    use mesh_worker::Worker;
    use mesh_worker::WorkerId;
    use mesh_worker::WorkerRpc;
    use migration_transport_defs::tcp;
    use openvmm_defs::migration::GuestEvent;
    use openvmm_defs::migration::MigrationErrorReason;
    use openvmm_defs::migration::ResourceState;
    use openvmm_defs::migration::ResumeMigratedVmRpc;
    use openvmm_defs::migration::StartMigration;
    use openvmm_defs::migration::StartMigrationParams;
    use openvmm_defs::migration::UnresolvedResource;
    use openvmm_defs::migration::VmSettings;
    use openvmm_defs::rpc::VmRpc;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::task::Spawn;
    use pal_async::task::Task;
    use test_with_tracing::test;

    /// A VM worker without a VM. The test handles the messages for the VM.
    struct FakeWorker(FakeWorkerParameters);

    struct FakeWorkerParameters {
        hangs: bool,
        /// The worker terminates when this is dropped.
        alive: mesh::OneshotReceiver<()>,
    }

    impl Worker for FakeWorker {
        type Parameters = FakeWorkerParameters;
        type State = ();
        const ID: WorkerId<Self::Parameters> = WorkerId::new("fake_vm");

        fn new(parameters: Self::Parameters) -> anyhow::Result<Self> {
            Ok(Self(parameters))
        }

        fn restart((): ()) -> anyhow::Result<Self> {
            unreachable!()
        }

        fn run(self, mut recv: mesh::Receiver<WorkerRpc<()>>) -> anyhow::Result<()> {
            let FakeWorkerParameters { hangs, alive } = self.0;
            futures::executor::block_on(async {
                let stop = async {
                    while !matches!(recv.next().await, Some(WorkerRpc::Stop) | None) {}
                    if hangs {
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                };
                let terminate = async {
                    let _ = alive.await;
                    anyhow::bail!("the worker crashed")
                };
                futures::future::select(Box::pin(stop), Box::pin(terminate))
                    .await
                    .factor_first()
                    .0
            })
        }
    }

    struct Fixture {
        controller: mesh::Sender<VmControllerRpc>,
        updates: mesh::Receiver<VmControllerEvent>,
        /// What the controller sends to the VM.
        vm: mesh::Receiver<VmRpc>,
        halt: mesh::Sender<HaltReason>,
        alive: mesh::OneshotSender<()>,
        task: Task<()>,
    }

    /// The process of the worker does not exist, so the controller cannot
    /// terminate it.
    const FAKE_PROCESS: i32 = -1;

    impl Fixture {
        async fn new(driver: &DefaultDriver, hangs: bool, vm_process: Option<i32>) -> Self {
            let (alive, recv) = mesh::oneshot();
            let parameters = FakeWorkerParameters { hangs, alive: recv };
            let vm_worker = mesh_worker::launch_local_worker::<FakeWorker>(parameters)
                .await
                .unwrap();
            let (vm_rpc, vm) = mesh::channel();
            let controller = VmController {
                mesh: VmmMesh::new(driver, WorkerMode::SingleProcess, None).unwrap(),
                vm_worker,
                vnc_worker: None,
                gdb_worker: None,
                diag_inspector: None,
                vtl2_settings: None,
                ged_rpc: None,
                vm_rpc,
                paravisor_diag: None,
                igvm_path: None,
                memory_backing_file: None,
                memory: 0,
                processors: 1,
                log_file: None,
                crash_dump_path: None,
                guest_power_actions: GuestPowerActions::default(),
                vm_process,
                migration: None,
                stop_limits: Some(StopLimits {
                    stop: Duration::from_millis(100),
                    end_of_process: Duration::from_millis(50),
                }),
            };
            let (send, recv) = mesh::channel();
            let (updates_send, updates) = mesh::channel();
            let (halt, halt_recv) = mesh::channel();
            let task = driver.spawn("controller", controller.run(recv, updates_send, halt_recv));
            Self {
                controller: send,
                updates,
                vm,
                halt,
                alive,
                task,
            }
        }

        /// Starts an attempt. Returns what the orchestration gets.
        async fn start(&mut self, role: Role) -> Box<StartMigrationParams> {
            let request = StartMigration {
                migration_id: "m".into(),
                role,
                backend: tcp::TcpConnectionSet {
                    role,
                    token: tcp::ConnectionToken([0; 16]),
                    sockets: Vec::new(),
                    terms: tcp::TcpStreamTerms {
                        send_backlog: None,
                        receive_backlog: None,
                    },
                }
                .into(),
                control_connection: Default::default(),
                compression: Default::default(),
                setup_timeout: None,
                peer_timeout: None,
                step_timeout: None,
                verify_memory_checksums: false,
                verify_received_pages: true,
                allow_post_copy: false,
                readiness: Default::default(),
                memory_walkers: 4,
                settings: VmSettings {
                    hypervisor: "test".into(),
                    hyperv_enlightenments: true,
                    vmbus: true,
                    serial_ports: Vec::new(),
                    hardware: Vec::new(),
                },
            };
            let reply = self
                .controller
                .call(VmControllerRpc::StartMigration, Box::new(request));
            let Some(VmRpc::StartMigration(rpc)) = self.vm.next().await else {
                panic!("unexpected request");
            };
            let (params, rpc) = rpc.split();
            rpc.complete(Ok(()));
            reply.await.unwrap().unwrap();
            params
        }

        async fn update(&mut self) -> MigrationUpdate {
            match self.updates.next().await {
                Some(VmControllerEvent::Migration(update)) => update,
                _ => panic!("not an update"),
            }
        }

        /// Sends an event of the worker, and waits until it was forwarded.
        async fn event(&mut self, params: &StartMigrationParams, kind: MigrationEventKind) {
            let event = MigrationEvent::now(kind.clone());
            params.reports.send(MigrationReport::Event(event));
            let update = self.update().await;
            assert!(
                matches!(&update, MigrationUpdate::Event(event) if event.kind == kind),
                "{update:?}"
            );
        }

        /// Waits until the controller has processed all previous messages.
        async fn settle(&self) {
            let settings = self
                .controller
                .call(VmControllerRpc::GetVtl2Settings, ())
                .await;
            assert!(settings.unwrap().is_none());
        }

        async fn expect_resume(&mut self) -> ResumeMigratedVmRpc {
            let update = self.update().await;
            assert!(matches!(update, MigrationUpdate::Resuming), "{update:?}");
            match self.vm.next().await {
                Some(VmRpc::ResumeMigratedVm(rpc)) => rpc,
                _ => panic!("unexpected request"),
            }
        }
    }

    fn failure(reason: MigrationErrorReason) -> TransferResult {
        TransferResult::Ended(MigrationError::new(reason, None, "failed"))
    }

    #[async_test]
    async fn early_resume_reaches_the_worker_at_once(driver: DefaultDriver) {
        let mut test = Fixture::new(&driver, false, None).await;
        let params = test.start(Role::Destination).await;
        test.controller.send(VmControllerRpc::ResumeMigratedVm);
        let rpc = test.expect_resume().await;
        test.event(&params, MigrationEventKind::SetupDone).await;
        test.event(&params, MigrationEventKind::OwnershipTransferReady)
            .await;
        let succeeded = MigrationEventKind::TransferEnded(TransferResult::Succeeded);
        test.event(&params, succeeded).await;
        // The status contains this before the worker continues.
        let acknowledged = params.reports.call(MigrationReport::ProcessorsCanStart, ());
        let update = test.update().await;
        assert!(matches!(update, MigrationUpdate::ProcessorsCanStart));
        acknowledged.await.unwrap();
        test.event(
            &params,
            MigrationEventKind::BlackoutEnded {
                running: true,
                time: None,
            },
        )
        .await;
        // The attempt still waits until the source knows the end.
        test.halt.send(HaltReason::PowerOff);
        test.settle().await;
        assert!(test.updates.try_recv().is_err());
        test.event(&params, MigrationEventKind::AttemptEnded).await;
        rpc.complete(Ok(()));
        let update = test.updates.next().await;
        assert!(matches!(update, Some(VmControllerEvent::GuestHalt(_))));

        // The attempt is over, so guest power events take effect immediately.
        test.halt.send(HaltReason::PowerOff);
        let update = test.updates.next().await;
        assert!(matches!(update, Some(VmControllerEvent::GuestHalt(_))));
        test.controller.send(VmControllerRpc::Quit);
        test.task.await;
    }

    #[async_test]
    async fn failed_transfer_never_resumes_the_destination(driver: DefaultDriver) {
        let mut test = Fixture::new(&driver, false, None).await;
        let params = test.start(Role::Destination).await;
        let failed = MigrationEventKind::TransferEnded(failure(MigrationErrorReason::SaveFailed));
        test.event(&params, failed).await;
        test.controller.send(VmControllerRpc::ResumeMigratedVm);
        test.settle().await;
        assert!(test.vm.try_recv().is_err());

        // The worker reports its events before it ends.
        let event = MigrationEvent::now(MigrationEventKind::WorkerEnds {
            processors_ran: false,
        });
        params.reports.send(MigrationReport::Event(event));
        drop((params, test.alive));
        let mut updates = Vec::new();
        while let Some(update) = test.updates.next().await {
            updates.push(update);
        }
        let [
            VmControllerEvent::Migration(MigrationUpdate::Event(_)),
            VmControllerEvent::Migration(MigrationUpdate::WorkerEnded(Some(item))),
            VmControllerEvent::WorkerStopped { error: Some(_) },
        ] = updates.as_slice()
        else {
            panic!("unexpected updates");
        };
        assert_eq!(item.name, "VM worker");
        assert!(item.error.contains("the worker crashed"), "{item:?}");
        test.task.await;
    }

    #[async_test]
    async fn source_can_try_to_resume_again(driver: DefaultDriver) {
        let error =
            MigrationError::new(MigrationErrorReason::ResourceUnavailable, None, "no access");
        let retryable = MigrationEventKind::ReturnEnded(ReturnResult::Retryable(error));
        for (waits, reply_is_first) in [
            (MigrationEventKind::OwnershipTransferReady, true),
            (MigrationEventKind::OwnershipTransferReady, false),
            (retryable.clone(), true),
        ] {
            let mut test = Fixture::new(&driver, false, None).await;
            let params = test.start(Role::Source).await;
            test.halt.send(HaltReason::Reset);
            // Why the source does not continue the VM by itself.
            test.event(&params, waits).await;
            let lost = failure(MigrationErrorReason::ConnectionLost);
            test.event(&params, MigrationEventKind::TransferEnded(lost))
                .await;

            // The worker rejects a request that it does not expect.
            test.controller.send(VmControllerRpc::ResumeMigratedVm);
            let error =
                MigrationError::new(MigrationErrorReason::ActionNotAccepted, None, "too early");
            test.expect_resume().await.complete(Err(error.clone()));
            let update = test.update().await;
            assert!(
                matches!(&update, MigrationUpdate::ResumeFailed(e) if *e == error),
                "{update:?}"
            );

            let blackout_ended = MigrationEventKind::BlackoutEnded {
                running: true,
                time: None,
            };
            let complete =
                MigrationEventKind::ReturnEnded(ReturnResult::Complete { running: true });
            for events in [vec![retryable.clone()], vec![blackout_ended, complete]] {
                test.controller.send(VmControllerRpc::ResumeMigratedVm);
                let mut rpc = Some(test.expect_resume().await);
                if reply_is_first {
                    rpc.take().unwrap().complete(Ok(()));
                    test.settle().await;
                }
                for event in events {
                    // The VM does not run yet.
                    assert!(test.vm.try_recv().is_err());
                    test.event(&params, event).await;
                }
                if let Some(rpc) = rpc {
                    rpc.complete(Ok(()));
                }
            }
            // Now, the VM continues.
            let Some(VmRpc::Reset(rpc)) = test.vm.next().await else {
                panic!("unexpected request");
            };
            rpc.complete(Ok(()));
            test.event(&params, MigrationEventKind::AttemptEnded).await;
            // A new attempt is possible.
            test.start(Role::Source).await;
            test.controller.send(VmControllerRpc::Quit);
            test.task.await;
        }
    }

    /// The worker of a destination ends directly after it could not run the VM.
    #[async_test]
    async fn failed_resume_is_reported_before_the_end(driver: DefaultDriver) {
        let mut test = Fixture::new(&driver, false, None).await;
        let params = test.start(Role::Destination).await;
        let succeeded = MigrationEventKind::TransferEnded(TransferResult::Succeeded);
        test.event(&params, succeeded).await;
        test.controller.send(VmControllerRpc::ResumeMigratedVm);
        let rpc = test.expect_resume().await;
        let error = MigrationError::new(MigrationErrorReason::RestoreFailed, None, "invalid");
        // The client must know whether the VM ran as soon as it learns of the failure.
        let ends = MigrationEvent::now(MigrationEventKind::WorkerEnds {
            processors_ran: false,
        });
        params.reports.send(MigrationReport::Event(ends.clone()));
        rpc.complete(Err(error.clone()));
        drop((params, test.alive));
        // The controller uses this thread, so it sees both messages together.
        std::thread::sleep(Duration::from_millis(100));

        let mut updates = Vec::new();
        while let Some(update) = test.updates.next().await {
            if let VmControllerEvent::Migration(update) = update {
                updates.push(update);
            }
        }
        assert!(
            matches!(
                updates.as_slice(),
                [
                    MigrationUpdate::Event(event),
                    MigrationUpdate::ResumeFailed(e),
                    MigrationUpdate::WorkerEnded(Some(_))
                ] if *e == error && *event == ends
            ),
            "{updates:?}"
        );
    }

    #[async_test]
    async fn guest_power_action_waits_for_the_attempt(driver: DefaultDriver) {
        let mut test = Fixture::new(&driver, false, None).await;
        let params = test.start(Role::Source).await;
        test.halt.send(HaltReason::Reset);
        test.event(&params, MigrationEventKind::SetupDone).await;
        test.settle().await;
        assert!(test.vm.try_recv().is_err());

        let returned = ReturnResult::Complete { running: true };
        test.event(&params, MigrationEventKind::ReturnEnded(returned))
            .await;
        // The client learns the reason first.
        test.settle().await;
        assert!(test.vm.try_recv().is_err());
        let mut error = MigrationError::new(MigrationErrorReason::GuestInitiated, None, "reset");
        error.guest_event = Some(GuestEvent::Reset);
        let ended = MigrationEventKind::TransferEnded(TransferResult::Ended(error));
        test.event(&params, ended).await;
        // It does not wait for the end of the attempt, because the VM runs.
        let Some(VmRpc::Reset(rpc)) = test.vm.next().await else {
            panic!("unexpected request");
        };
        rpc.complete(Ok(()));
        test.event(&params, MigrationEventKind::AttemptEnded).await;
        test.controller.send(VmControllerRpc::Quit);
        test.task.await;
    }

    #[async_test]
    async fn cancellation_reaches_the_orchestration(driver: DefaultDriver) {
        for request in [VmControllerRpc::CancelMigration, VmControllerRpc::Quit] {
            let mut test = Fixture::new(&driver, false, None).await;
            let mut params = test.start(Role::Source).await;
            test.controller.send(request);
            params.cancel.cancelled().await;
        }
    }

    /// The VM is lost, and nobody else would end its worker.
    #[async_test]
    async fn late_end_of_the_worker_is_noticed(driver: DefaultDriver) {
        let resource = UnresolvedResource {
            name: "disk".into(),
            state: ResourceState::Closing,
        };
        let not_closed = || MigrationEventKind::NotClosed(vec![resource.clone()]);
        let ends = || MigrationEventKind::WorkerEnds {
            processors_ran: false,
        };
        for (events, process, expected) in [
            (vec![ends()], None, "100ms"),
            (vec![not_closed(), ends()], None, "50ms"),
            (vec![not_closed(), ends()], Some(FAKE_PROCESS), "50ms"),
        ] {
            let mut test = Fixture::new(&driver, true, process).await;
            let params = test.start(Role::Destination).await;
            for event in events {
                test.event(&params, event).await;
            }
            let MigrationUpdate::StopFailed(error) = test.update().await else {
                panic!("unexpected update");
            };
            assert_eq!(error.items.len(), 1 + usize::from(process.is_some()));
            let text = format!("not complete after {expected}");
            assert_eq!(error.items[0], MigrationErrorItem::new("stop", text));
            test.task.await;
        }
        // The worker ends in time.
        let mut test = Fixture::new(&driver, false, Some(FAKE_PROCESS)).await;
        let params = test.start(Role::Destination).await;
        test.event(&params, not_closed()).await;
        drop((params, test.alive));
        let updates = test.updates.collect::<Vec<_>>().await;
        // Only the last one proves that nothing uses the resource any more.
        assert!(matches!(
            updates.as_slice(),
            [
                VmControllerEvent::Migration(MigrationUpdate::WorkerEnded(Some(_))),
                VmControllerEvent::WorkerStopped { .. },
                VmControllerEvent::Migration(MigrationUpdate::ProcessEnded),
            ]
        ));
        test.task.await;
    }

    #[async_test]
    async fn stop_of_a_hung_worker_ends(driver: DefaultDriver) {
        for (process, steps) in [
            (None, &["stop"][..]),
            (Some(FAKE_PROCESS), &["stop", "end of the process"]),
        ] {
            let mut test = Fixture::new(&driver, true, process).await;
            let _params = test.start(Role::Source).await;
            test.controller.send(VmControllerRpc::Quit);
            let MigrationUpdate::StopFailed(error) = test.update().await else {
                panic!("unexpected update");
            };
            assert_eq!(error.reason, MigrationErrorReason::WorkerNotStopped);
            let names = error.items.iter().map(|item| item.name.as_str());
            assert!(names.eq(steps.iter().copied()), "{error:?}");
            assert!(error.items[0].error.contains("100ms"), "{error:?}");
            test.task.await;
            assert!(test.updates.next().await.is_none());
        }
    }
}
