// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Live migration in the VM worker.
//!
//! The orchestration runs on its own thread, because it copies guest memory.
//! The loop that owns the VM stays responsive.

mod post_copy;

use super::*;
use futures::future::BoxFuture;
use guestmem::page_bitmap::Block;
use membacking::ChangeTrackingError;
use memory_range::MemoryRange;
use mesh::CancelContext;
use migration_orchestration::ClosableMemory;
use migration_orchestration::Inventory;
use migration_orchestration::Owner;
use migration_orchestration::OwnerEvent;
use migration_orchestration::OwnerRequest;
use migration_orchestration::PassEstimate;
use migration_orchestration::TrackingError;
use migration_orchestration::Unit;
use migration_orchestration::UnitError;
use migration_orchestration::Vm;
use migration_transport_defs::Role;
use openvmm_defs::migration::GuestEvent;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::MigrationErrorReason;
use openvmm_defs::migration::NotReadyAction;
use openvmm_defs::migration::PrepareTeardownRpc;
use openvmm_defs::migration::ResumeMigratedVmRpc;
use openvmm_defs::migration::StartMigrationParams;
use state_unit::MigrationSession;
use state_unit::UnitControl;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tracing::Instrument as _;
use virt::dirty_tracking::DirtyTrackingCapabilities;
use virt::dirty_tracking::RefreshDetail;
use vm_resource::ResourceName;
use vmcore::migration::PendingIoAfterStop;
use vmcore::save_restore::SavedStateBlob;

/// How long a VM that stops waits for its migration. A node that still reacts
/// needs less.
const END_TIMEOUT: Duration = Duration::from_secs(5);

/// An orchestration that runs on its own thread.
struct Orchestration {
    /// The VM ends if this is dropped. It must therefore exist longer than the
    /// attempt: after the units have returned, the VM can run while the tracking of
    /// its memory still ends.
    events: mesh::Sender<OwnerEvent>,
    /// Closes when the orchestration has ended.
    ended: mesh::OneshotReceiver<()>,
}

impl Orchestration {
    /// All log entries of the orchestration contain the migration ID, so that
    /// the logs of both nodes can be matched.
    fn spawn(
        id: &str,
        role: Role,
        events: mesh::Sender<OwnerEvent>,
        future: impl 'static + Future<Output = ()> + Send,
    ) -> Self {
        let (_thread, driver) = DefaultPool::spawn_on_thread("migration");
        let span = tracing::info_span!("migration", id, ?role);
        let (send, ended) = mesh::oneshot();
        let future = async move {
            future.await;
            drop(send);
        };
        driver.spawn("migration", future.instrument(span)).detach();
        Self { events, ended }
    }

    /// The VM ends. Waits until the orchestration has ended.
    ///
    /// The guest memory must exist until then. Otherwise, the orchestration can
    /// fail to access it, and reports this instead of the reason why the VM
    /// stops. The process must exist, too, because the other node learns the
    /// reason only from the orchestration.
    async fn end(self) {
        drop(self.events);
        let result = CancelContext::new()
            .with_timeout(END_TIMEOUT)
            .until_cancelled(self.ended)
            .await;
        if result.is_err() {
            tracing::warn!("stopping the VM, although its migration has not ended");
        }
    }
}

/// A state unit that the orchestration controls.
struct MigratedUnit(UnitControl);

fn failed(error: state_unit::UnitError) -> UnitError {
    UnitError::Failed(error.into())
}

impl migration_orchestration::UnitControl for MigratedUnit {
    fn stop(&mut self) -> BoxFuture<'_, Result<(), UnitError>> {
        Box::pin(async { self.0.stop().await.map_err(failed) })
    }

    fn save(&mut self) -> BoxFuture<'_, Result<Option<Vec<u8>>, UnitError>> {
        Box::pin(async {
            let state = self.0.save().await.map_err(failed)?;
            Ok(state.map(mesh::payload::encode))
        })
    }

    fn restore(&mut self, state: Vec<u8>) -> BoxFuture<'_, Result<(), UnitError>> {
        Box::pin(async move {
            let state = mesh::payload::decode::<SavedStateBlob>(&state)
                .map_err(|error| UnitError::InvalidState(error.into()))?;
            self.0.restore(state).await.map_err(failed)
        })
    }

    fn start(&mut self) -> BoxFuture<'_, Result<(), UnitError>> {
        Box::pin(async { self.0.start().await.map_err(failed) })
    }

    fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) -> BoxFuture<'_, Result<(), UnitError>> {
        Box::pin(async move {
            let entered = self.0.enter_migration_phase(phase, report);
            entered.await.map_err(failed)
        })
    }
}

/// Finds the changes of the guest memory for the orchestration.
struct MemoryTracking {
    changes: membacking::ChangeTracking,
    partition: Arc<dyn HvlitePartition>,
}

struct MemoryChanges {
    changes: membacking::ChangeTracker,
    partition: Arc<dyn HvlitePartition>,
}

struct CollectedPages<'a>(membacking::CollectedPages<'a>);

/// The ranges in the log if somebody changes memory too late.
const MAX_LATE_CHANGES: usize = 16;

impl migration_orchestration::MemoryTracking for MemoryTracking {
    fn capabilities(&self) -> Option<DirtyTrackingCapabilities> {
        self.changes.hypervisor()
    }

    fn start(
        &self,
        vm_runs: bool,
    ) -> Result<Box<dyn migration_orchestration::MemoryChanges>, MigrationError> {
        let started = match vm_runs {
            true => self.changes.start(),
            false => self.changes.start_without_vm(),
        };
        let changes = started.map_err(|error| {
            let reason = match &error {
                ChangeTrackingError::Untracked(_) | ChangeTrackingError::NotSupported => {
                    MigrationErrorReason::UnsupportedVm
                }
                _ => MigrationErrorReason::Internal,
            };
            let message = "the changes of the guest memory cannot be tracked";
            rejected(reason, Role::Source, message)
                .with(MigrationErrorItem::from_error("tracking", &error))
        })?;
        Ok(Box::new(MemoryChanges {
            changes,
            partition: self.partition.clone(),
        }))
    }

    fn vm_ends(&self) {
        self.changes.vm_ends();
    }
}

impl migration_orchestration::MemoryChanges for MemoryChanges {
    fn refresh(&self) -> Result<PassEstimate, TrackingError> {
        let membacking::PassEstimate {
            hypervisor,
            marked_pages,
            held_pages,
        } = self.changes.refresh(RefreshDetail::Ranges)?;
        Ok(PassEstimate {
            hypervisor,
            marked_pages,
            held_pages,
        })
    }

    fn collect(
        &self,
        block: Block,
    ) -> Result<Box<dyn migration_orchestration::CollectedPages + '_>, TrackingError> {
        Ok(Box::new(CollectedPages(self.changes.collect(block)?)))
    }

    fn begin_final(&self, pending_io: PendingIoAfterStop) -> Result<(), TrackingError> {
        self.changes.begin_final(pending_io)?;
        Ok(())
    }

    fn collect_final(
        &self,
        block: Block,
    ) -> Result<Box<dyn migration_orchestration::CollectedPages + '_>, TrackingError> {
        Ok(Box::new(CollectedPages(self.changes.collect_final(block)?)))
    }

    fn restore_pages(&self) -> Result<Vec<MemoryRange>, TrackingError> {
        let hypervisor = self.partition.hypervisor_accessed_pages()?;
        Ok(self.changes.restore_pages(hypervisor))
    }

    fn late_changes(&self) -> Vec<MemoryRange> {
        self.changes.late_changes(MAX_LATE_CHANGES)
    }
}

impl migration_orchestration::CollectedPages for CollectedPages<'_> {
    fn next_group(&self) -> Option<Vec<MemoryRange>> {
        self.0.next_group()
    }

    fn accepted(&mut self, group: &[MemoryRange]) {
        self.0.accepted(group);
    }
}

/// Returns everything that the VM consists of. A migration needs to know who
/// writes the guest memory.
///
/// The patterns name all fields, so that a new one does not compile until
/// somebody decides about it.
fn inventory(vm: &LoadedVm, hypervisor: ResourceName) -> Inventory {
    let inner = &vm.inner;
    let mut components = inner.resolver.resolved();
    components.push(hypervisor);
    let membacking::RamProperties {
        existing,
        hugepages,
        reclaimable,
    } = inner.memory_manager.ram_properties();
    let HypervisorConfig {
        with_hv: _,
        with_vtl2,
        with_isolation,
        nested_virt,
    } = &inner.hypervisor_cfg;
    let BaseChipsetManifest {
        with_generic_cmos_rtc: _,
        with_generic_isa_floppy,
        with_generic_pci_bus,
        with_generic_psp,
        with_hyperv_firmware_pcat,
        with_hyperv_framebuffer,
        with_hyperv_ide,
        with_hyperv_vga,
        with_piix4_cmos_rtc,
        with_piix4_pci_bus,
        with_underhill_vga_proxy,
        with_winbond_super_io_and_floppy_stub,
        with_winbond_super_io_and_floppy_full,
    } = inner.chipset_cfg;
    let (generation_1, igvm, no_firmware) = match inner.load_mode {
        LoadMode::Linux { .. } | LoadMode::Uefi { .. } => (false, false, false),
        LoadMode::Pcat { .. } => (true, false, false),
        LoadMode::Igvm { .. } => (false, true, false),
        LoadMode::None => (false, false, true),
    };
    let floppy = with_generic_isa_floppy
        || with_winbond_super_io_and_floppy_stub
        || with_winbond_super_io_and_floppy_full;
    let video = with_hyperv_framebuffer || with_hyperv_vga || with_underhill_vga_proxy;
    let pci = with_generic_pci_bus || with_piix4_pci_bus;
    let unsupported = [
        (
            existing,
            "RAM",
            "in a file or an object that others can write, e.g. after RestoreVM",
        ),
        (hugepages, "RAM", "huge pages are not tested"),
        (reclaimable, "RAM", "its size can change"),
        (with_vtl2.is_some(), "VTL2", "has its own page table"),
        (
            with_isolation.is_some(),
            "isolation",
            "the guest controls the access to its memory",
        ),
        (*nested_virt, "nested virtualization", "not tested"),
        (
            generation_1 || with_hyperv_firmware_pcat,
            "PCAT firmware",
            "VMs of generation 1 are not supported",
        ),
        (igvm, "IGVM", "not supported"),
        (
            no_firmware,
            "firmware",
            "a VM without firmware is not tested",
        ),
        (video, "video", "the video memory would be lost"),
        (with_hyperv_ide, "IDE controller", "not supported"),
        (floppy, "floppy controller", "not supported"),
        (pci, "PCI bus", "changes the mapping of the RAM"),
        (
            with_piix4_cmos_rtc,
            "PIIX4 real-time clock",
            "not supported",
        ),
        (with_generic_psp, "security processor", "not tested"),
    ];
    let unsupported = unsupported.into_iter().filter(|&(used, ..)| used);
    let unsupported = unsupported.map(|(_, name, reason)| MigrationErrorItem::new(name, reason));
    let rejected = inner.external_resources.rejected().into_iter();
    let rejected = rejected.map(|(name, reason)| MigrationErrorItem::new(name, reason));
    Inventory {
        components,
        units: vm.state_units.migration_contracts(),
        unsupported: unsupported.chain(rejected).collect(),
        untracked: inner.memory_manager.untracked_access().users(),
    }
}

/// Gives the control of all units to the orchestration.
fn hand_over(
    vm: &mut LoadedVm,
    closable_memory: Result<Box<dyn ClosableMemory>, Vec<MigrationErrorItem>>,
) -> (MigrationSession, Vm) {
    let session = vm.state_units.migration_session();
    vm.inner.migrates.store(true, Ordering::Relaxed);
    let units = session.units().into_iter().map(|unit| Unit {
        name: unit.info().name.to_string(),
        dependencies: unit.info().dependencies.clone(),
        dependents: unit.info().dependents.clone(),
        processors: *unit.info().name == *PARTITION_UNIT,
        contract: unit.info().contract.clone(),
        control: Box::new(MigratedUnit(unit)),
    });
    let resources = vm.inner.external_resources.borrow_all().into_iter();
    let ram = ram(vm);
    let tracking = vm
        .inner
        .memory_manager
        .change_tracking(ram.clone(), vm.inner.partition.dirty_tracking());
    let migrated = Vm {
        ram,
        guest_memory: vm.inner.gm.clone(),
        processors: vm.inner.processor_topology.vp_count(),
        units: units.collect(),
        resources: resources.map(|r| Box::new(r) as _).collect(),
        running: vm.running,
        memory_tracking: Arc::new(MemoryTracking {
            changes: tracking,
            partition: vm.inner.partition.clone(),
        }),
        closable_memory,
    };
    (session, migrated)
}

/// Returns the names and the values of what the client only knows in parts: where the guest finds
/// its devices. The state units do not contain this.
fn address_map(
    chipset: &ChipsetMmioRanges,
    virtio: &[VirtioMmioResource],
    bridges: &[PcieHostBridge],
) -> Vec<(String, String)> {
    let mut items = vec![(
        "chipset MMIO".into(),
        format!("{}, {}", chipset.low, chipset.high),
    )];
    items.extend(virtio.iter().enumerate().map(|(index, device)| {
        let value = format!("{:#x}, interrupt {}", device.base, device.gsi);
        (format!("virtio device {index}"), value)
    }));
    items.extend(bridges.iter().map(|bridge| {
        let value = format!(
            "configuration space {}, low MMIO {}, high MMIO {}",
            bridge.ecam_range, bridge.low_mmio, bridge.high_mmio
        );
        (format!("PCIe host bridge {}", bridge.index), value)
    }));
    items
}

fn ram(vm: &LoadedVm) -> Vec<MemoryRange> {
    let ram = vm.inner.mem_layout.ram().iter().map(|ram| ram.range);
    ram.collect()
}

/// Takes the control of all units back. Fails if the VM cannot continue, because
/// the units have different states.
fn take_back(vm: &mut LoadedVm, session: MigrationSession) -> anyhow::Result<()> {
    vm.inner.migrates.store(false, Ordering::Relaxed);
    session.end().context("the VM is not usable any more")?;
    vm.running = vm.state_units.is_running();
    Ok(())
}

fn rejected(reason: MigrationErrorReason, role: Role, message: &str) -> MigrationError {
    MigrationError::new(reason, Some(role), message)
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

/// What the loop that owns the VM knows about migrations.
pub(super) struct Migration {
    /// A destination waits for its state, and becomes a source when it has the
    /// VM.
    role: Role,
    attempt: Option<Attempt>,
    /// The orchestration of the latest attempt. After the attempt, it can still end
    /// the tracking of the memory, and tell the other node the result.
    orchestration: Option<Orchestration>,
    /// The guest has changed its power state, and waits for a reset.
    guest_halted: Option<MigrationError>,
    /// The units have different states after an attempt.
    units_differ: bool,
    hypervisor: ResourceName,
}

/// An attempt that controls the state units.
struct Attempt {
    session: MigrationSession,
    requests: mesh::Receiver<OwnerRequest>,
}

impl Migration {
    /// The VM can be migrated to another node, or it waits for its state from
    /// another node.
    pub fn new(role: Role, hypervisor: ResourceName) -> Self {
        Self {
            role,
            hypervisor,
            attempt: None,
            orchestration: None,
            guest_halted: None,
            units_differ: false,
        }
    }

    /// Returns the next request of the orchestration. Never returns if there is
    /// none.
    pub async fn next(&mut self) -> OwnerRequest {
        if let Some(attempt) = &mut self.attempt {
            if let Ok(request) = attempt.requests.recv().await {
                return request;
            }
        }
        std::future::pending().await
    }

    /// Handles all requests that the orchestration has already sent. This must
    /// precede each message of the controller, because the message can be the
    /// consequence of a result of the orchestration. Returns an error if the VM
    /// is unusable.
    pub fn catch_up(&mut self, vm: &mut LoadedVm) -> anyhow::Result<()> {
        while let Some(attempt) = &mut self.attempt
            && let Ok(request) = attempt.requests.try_recv()
        {
            self.handle(vm, request)?;
        }
        Ok(())
    }

    /// Returns whether `rpc` must be rejected.
    pub fn conflicts_with(&self, rpc: &VmRpc) -> bool {
        self.is_active()
            && !matches!(
                rpc,
                VmRpc::QueryMemory(_)
                    | VmRpc::QueryDisks(_)
                    | VmRpc::StartMigration(_)
                    | VmRpc::ResumeMigratedVm(_)
                    | VmRpc::PrepareTeardown(_)
            )
    }

    pub fn is_active(&self) -> bool {
        self.attempt.is_some() || self.role == Role::Destination
    }

    /// Returns the connection to the orchestration while it controls the units.
    fn events(&self) -> Option<&mesh::Sender<OwnerEvent>> {
        self.attempt.as_ref()?;
        Some(&self.orchestration.as_ref()?.events)
    }

    pub fn guest_halted(&mut self, reason: &HaltReason) {
        let error = guest_error(reason);
        // The guest of a destination runs only after the migration.
        if let (Some(events), Role::Source) = (self.events(), self.role) {
            events.send(OwnerEvent::Halted(error.clone()));
        }
        self.guest_halted.get_or_insert(error);
    }

    pub fn guest_restarted(&mut self) {
        self.guest_halted = None;
    }

    pub fn start(
        &mut self,
        vm: &mut LoadedVm,
        mut params: StartMigrationParams,
    ) -> Result<(), MigrationError> {
        let role = self.role;
        let StartMigrationParams {
            request,
            userfaultfd,
            ..
        } = &mut params;
        check_start(role, request.role, self.attempt.is_some())?;
        let inventory = inventory(vm, self.hypervisor.clone());
        let cannot_wait = inventory.cannot_wait();
        inventory.check(role)?;
        let closable_memory = match role {
            Role::Source => {
                let post_copy = request.readiness.not_ready_action == NotReadyAction::PostCopy;
                if post_copy && !cannot_wait.is_empty() {
                    let message = "the VM needs all of its memory when it starts";
                    let mut error = rejected(MigrationErrorReason::UnsupportedVm, role, message);
                    error.items = cannot_wait;
                    return Err(error);
                }
                Err(Vec::new())
            }
            Role::Destination if request.allow_post_copy => {
                post_copy::closable_memory(vm, ram(vm), userfaultfd.take(), cannot_wait)
            }
            Role::Destination => Err(vec![MigrationErrorItem::new(
                "destination.allow_post_copy",
                "the client of the destination does not allow this",
            )]),
        };
        if let Some(error) = &self.guest_halted {
            return Err(error.clone());
        }
        // The devices cannot change any more until the end of the attempt.
        vm.ensure_acpi_pcie_slots_idle_for_save().map_err(|error| {
            rejected(
                MigrationErrorReason::DevicesChanged,
                role,
                "the devices of the VM cannot be saved",
            )
            .with(MigrationErrorItem::new("PCIe slots", error))
        })?;
        let passes = params.request.readiness.max_passes;
        if role == Role::Source && passes != 0 && vm.inner.partition.dirty_tracking().is_none() {
            let item = MigrationErrorItem::new(
                "source.readiness.max_passes",
                "the hypervisor of this host does not find the memory that a VM changes. \
                 0 stops the VM before its memory is sent",
            );
            return Err(rejected(
                MigrationErrorReason::UnsupportedVm,
                role,
                "the memory cannot be sent while the VM runs",
            )
            .with(item.values("0", passes)));
        }
        params.request.settings.hardware.extend(address_map(
            &vm.inner.chipset_mmio,
            &vm.inner.virtio_mmio_devices,
            &vm.inner.pcie_host_bridges,
        ));
        let id = params.request.migration_id.clone();
        let (request_send, requests) = mesh::channel();
        let (events, event_recv) = mesh::channel();
        let (session, vm) = hand_over(vm, closable_memory);
        let owner = Owner {
            requests: request_send,
            events: event_recv,
        };
        self.attempt = Some(Attempt { session, requests });
        self.orchestration = Some(match role {
            Role::Source => {
                let source = migration_orchestration::run_source(params, vm, owner);
                Orchestration::spawn(&id, role, events, source)
            }
            Role::Destination => {
                let destination = migration_orchestration::run_destination(params, vm, owner);
                Orchestration::spawn(&id, role, events, destination)
            }
        });
        Ok(())
    }

    /// Runs the VM on this node, because the client wants this. The orchestration
    /// answers.
    pub fn resume(&mut self, rpc: ResumeMigratedVmRpc) {
        match self.events() {
            Some(events) => events.send(OwnerEvent::Resume(rpc)),
            None => rpc.complete(Err(rejected(
                MigrationErrorReason::ActionNotAccepted,
                self.role,
                "the VM does not wait for the client",
            ))),
        }
    }

    /// Lets the orchestration decide whether the VM can be removed now. Nobody else knows whether
    /// the other node can run the VM.
    pub fn prepare_teardown(&mut self, rpc: PrepareTeardownRpc) {
        match self.events() {
            Some(events) => events.send(OwnerEvent::PrepareTeardown(rpc)),
            None => rpc.complete(Ok(())),
        }
    }

    /// Shows the attempt, also while the units are in transition.
    pub fn inspect(&self, resp: &mut inspect::Response<'_>) {
        if let Some(events) = self.events() {
            let request = inspect::send(events, OwnerEvent::Inspect);
            resp.field("migration", request);
        }
    }

    /// Handles a request of the orchestration. Returns an error if the VM is
    /// unusable.
    pub fn handle(&mut self, vm: &mut LoadedVm, request: OwnerRequest) -> anyhow::Result<()> {
        match request {
            OwnerRequest::CheckGuest(rpc) => rpc.complete(self.check_guest(vm)),
            OwnerRequest::UnitsReturned => {
                if let Some(attempt) = self.attempt.take() {
                    take_back(vm, attempt.session).inspect_err(|_| self.units_differ = true)?;
                    vm.paused_on = (!vm.running).then_some(match self.role {
                        Role::Source => MigrationNode::Source,
                        Role::Destination => MigrationNode::Destination,
                    });
                }
                // The VM can be migrated again.
                self.role = Role::Source;
            }
            OwnerRequest::Unusable(error) => {
                return Err(anyhow::Error::from(error).context("migration failed"));
            }
        }
        Ok(())
    }

    /// Returns an error if the guest changed its power state before the VM
    /// stopped. Stopping the VM reports all events of the guest.
    fn check_guest(&mut self, vm: &mut LoadedVm) -> Result<(), MigrationError> {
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

    /// Ends the attempt, because the VM stops. The memory of the VM must still
    /// exist. Returns whether the units can be stopped.
    pub async fn end(self, vm: &mut LoadedVm) -> bool {
        let session = self.attempt.map(|attempt| attempt.session);
        if let Some(orchestration) = self.orchestration {
            orchestration.end().await;
        }
        match session.map(|session| take_back(vm, session)) {
            Some(Err(error)) => {
                tracing::warn!(
                    error = error.as_ref() as &dyn std::error::Error,
                    "stopping the VM, although its units are not stopped"
                );
                false
            }
            _ => !self.units_differ,
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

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
