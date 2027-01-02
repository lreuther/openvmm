// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The migration calls of the VM service.

use super::Code;
use super::ResourceRegistry;
use super::Status;
use super::guest_hardware;
use super::host_resources;
use super::host_resources::Openings;
use crate::vm_controller::migration::MigrationUpdate;
use anyhow::Context as _;
use mesh::payload::Timestamp;
use migration_transport_defs::BackendHandle;
use migration_transport_defs::Role;
use migration_transport_defs::tcp;
use openvmm_defs::migration::BlackoutTime;
use openvmm_defs::migration::Compression;
use openvmm_defs::migration::ControlConnection;
use openvmm_defs::migration::DEFAULT_COMPRESSION_THREADS;
use openvmm_defs::migration::DEFAULT_MEMORY_WALKERS;
use openvmm_defs::migration::MigrationError;
use openvmm_defs::migration::MigrationErrorItem as Item;
use openvmm_defs::migration::MigrationErrorReason as Reason;
use openvmm_defs::migration::MigrationEvent;
use openvmm_defs::migration::MigrationEventKind;
use openvmm_defs::migration::MissingPages;
use openvmm_defs::migration::NotReadyAction;
use openvmm_defs::migration::ReadinessPolicy;
use openvmm_defs::migration::ResourceState;
use openvmm_defs::migration::ReturnResult;
use openvmm_defs::migration::StartMigration;
use openvmm_defs::migration::TransferResult;
use openvmm_defs::migration::UnresolvedResource;
use openvmm_defs::migration::VmSettings;
use openvmm_ttrpc_vmservice as vmservice;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use vmservice::MigrationEventKind as Kind;
use vmservice::MigrationFinalizeAction as Action;
use vmservice::MigrationPhase as Phase;
use vmservice::MigrationRecoveryState as Recovery;
use vmservice::MigrationResourceState as ApiResourceState;
use vmservice::MigrationResult as Outcome;
use vmservice::MigrationVmExecution as Execution;
use vmservice::MigrationWorkerState as WorkerState;

const MAX_ID_LEN: usize = 128;
const MAX_CONNECTIONS: usize = 8;
const MAX_WAITERS: usize = 16;
const MAX_MEMORY_WALKERS: u32 = 64;
const MAX_COMPRESSION_THREADS: u32 = 64;
const MAX_WAIT: Duration = Duration::from_secs(60);

/// An error of a call. The details of the RPC status contain it completely.
#[derive(Debug, Clone)]
pub(super) struct CallError {
    error: MigrationError,
    /// The phase of the attempt.
    phase: Phase,
    facts: Facts,
}

/// What a node knows about its VM.
#[derive(Debug, Clone, Default)]
struct Facts {
    execution: Execution,
    worker: WorkerState,
    unresolved: Vec<vmservice::MigrationUnresolvedResource>,
}

impl std::error::Error for CallError {}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}

impl From<MigrationError> for CallError {
    fn from(error: MigrationError) -> Self {
        Self {
            error,
            phase: Phase::Unspecified,
            facts: Facts::default(),
        }
    }
}

impl CallError {
    pub fn status(&self) -> Status {
        let Facts {
            execution,
            worker,
            unresolved,
        } = self.facts.clone();
        let details = vmservice::MigrationError {
            vm_execution: execution as i32,
            worker_state: worker as i32,
            unresolved_resources: unresolved,
            ..to_proto(&self.error, self.phase)
        };
        Status {
            code: code(self.error.reason).into(),
            message: self.to_string(),
            details: Vec::new(),
        }
        .with_detail("vmservice.MigrationError", &details)
    }
}

/// Returns the code of the RPC status. It is only a category, because gRPC
/// defines the codes. The details contain the reason.
fn code(reason: Reason) -> Code {
    match reason {
        Reason::MissingField | Reason::InvalidValue | Reason::SocketNotUsable => {
            Code::InvalidArgument
        }
        Reason::MigrationIdInUse => Code::AlreadyExists,
        Reason::MigrationIdUnknown => Code::NotFound,
        Reason::NotSupported => Code::Unimplemented,
        Reason::TooManyWaiters => Code::ResourceExhausted,
        Reason::NoVm
        | Reason::InvalidVmState
        | Reason::UnsupportedVm
        | Reason::ChangePending
        | Reason::RoleMismatch
        | Reason::MigrationActive
        | Reason::WaitingForMigration
        | Reason::ActionNotAccepted
        | Reason::TransferCompleted
        | Reason::StopPending => Code::FailedPrecondition,
        Reason::Cancelled => Code::Cancelled,
        Reason::Incompatible
        | Reason::PagesLost
        | Reason::SetupTimeout
        | Reason::ConnectionLost
        | Reason::ProtocolViolation
        | Reason::SaveFailed
        | Reason::ReleaseFailed
        | Reason::StateInvalid
        | Reason::PeerTimeout
        | Reason::GuestInitiated
        | Reason::GuestMemoryAccess
        | Reason::NotConverged
        | Reason::PreparationTimeout => Code::Aborted,
        Reason::ResourceUnavailable
        | Reason::RestoreFailed
        | Reason::DeviceSetupFailed
        | Reason::WorkerTerminated
        | Reason::WorkerNotStopped
        | Reason::Internal
        | Reason::Unspecified => Code::Internal,
    }
}

fn node(role: Role) -> vmservice::MigrationNode {
    match role {
        Role::Source => vmservice::MigrationNode::Source,
        Role::Destination => vmservice::MigrationNode::Destination,
    }
}

/// Returns the error without what the node knows about its VM.
fn to_proto(error: &MigrationError, phase: Phase) -> vmservice::MigrationError {
    vmservice::MigrationError {
        reason: error.reason as i32,
        node: error.node.map_or(0, |role| node(role) as i32),
        phase: phase as i32,
        message: error.message.clone(),
        items: error
            .items
            .iter()
            .map(|item| vmservice::MigrationErrorItem {
                name: item.name.clone(),
                error: item.error.clone(),
                expected: item.expected.clone(),
                actual: item.actual.clone(),
                os_error: item.os_error,
            })
            .collect(),
        omitted_items: error.omitted_items,
        guest_event: error.guest_event.map_or(0, |event| event as i32),
        vm_execution: Execution::Unspecified as i32,
        worker_state: WorkerState::Unspecified as i32,
        unresolved_resources: Vec::new(),
    }
}

/// Returns the error of a rejected call.
pub(super) fn rejected(reason: Reason, message: &str) -> MigrationError {
    MigrationError::new(reason, None, message)
}

pub(super) fn no_vm() -> MigrationError {
    rejected(Reason::NoVm, "this process has no VM")
}

/// Describes a field with an invalid value.
fn invalid(field: &str, expected: &str, actual: impl std::fmt::Display) -> Item {
    Item::new(field, format_args!("{actual} instead of {expected}")).values(expected, &actual)
}

pub(super) fn missing(field: &str) -> CallError {
    rejected(Reason::MissingField, "the request is incomplete")
        .with(Item::new(field, "not set, or not known to this version"))
        .into()
}

/// The controller of the VM ended before it processed a request.
pub(super) fn worker_gone(role: Role, error: &mesh::rpc::RpcError) -> MigrationError {
    MigrationError::new(
        Reason::WorkerTerminated,
        Some(role),
        "the VM worker did not process the request",
    )
    .with(Item::from_error("VM worker", error))
}

/// Fails if this build does not support migration.
fn check_supported() -> Result<(), MigrationError> {
    if IS_SUPPORTED {
        return Ok(());
    }
    let platform = format!("{} on {}", std::env::consts::ARCH, std::env::consts::OS);
    let item = Item::new("platform", format_args!("not supported: {platform}"))
        .values("x86_64 on windows or linux", platform);
    Err(rejected(Reason::NotSupported, "migration is not supported").with(item))
}

/// Whether this build supports migration. Saving and restoring a VM is not tested
/// on other platforms.
const IS_SUPPORTED: bool = cfg!(all(
    guest_arch = "x86_64",
    any(windows, target_os = "linux")
));

/// Returns what this build supports on this host.
pub(super) fn capabilities() -> Option<vmservice::MigrationCapabilities> {
    IS_SUPPORTED.then(|| vmservice::MigrationCapabilities {
        transports: vec![tcp::PROVIDER_ID.into()],
        memory_passes: openvmm_helpers::hypervisor::finds_changed_memory(),
        post_copy: openvmm_helpers::hypervisor::supports_missing_pages()
            && crate::vm_controller::migration::can_wait_for_memory(),
    })
}

/// Checks whether a VM can migrate, and returns the settings that must be equal
/// on both nodes.
///
/// The patterns name all fields, so that a new one does not compile until
/// somebody decides about it.
///
/// `hypervisor` is the ID of the backend, or why there is none.
pub(super) fn vm_settings(
    config: &vmservice::VmConfig,
    hypervisor: Result<String, Item>,
) -> Result<VmSettings, MigrationError> {
    check_supported()?;
    let vmservice::VmConfig {
        memory_config,
        processor_config: _,
        devices_config,
        serial_config,
        boot_config,
        windows_options: _,
        hvsocket_config,
        numa_config,
        // `unsupported_pcie` checks it.
        pcie: _,
        guest_power_actions: _,
        // `guest_hardware` compares it.
        smbios_config: _,
        crash_dump_path: _,
        iommufds,
        disable_vmbus,
        disable_hv,
        isolation_config,
        nested_virt,
        vmgs,
        guest_watchdog: _,
    } = config;
    let vmservice::DevicesConfig {
        scsi_disks: _,
        vpmem_disks,
        // `unsupported_adapters` checks them.
        nic_config: _,
        windows_device,
        virtiofs_config,
        virtio_consoles,
    } = &devices_config.clone().unwrap_or_default();
    let isolated = isolation_config.as_ref().is_some_and(|config| {
        !matches!(
            config.isolation_type,
            Some(vmservice::isolation_config::IsolationType::None(_))
        )
    });
    use vmservice::vm_config::BootConfig;
    let supported_boot = matches!(
        boot_config,
        Some(BootConfig::DirectBoot(_) | BootConfig::Uefi(_))
    );
    let backing_file = memory_config
        .as_ref()
        .and_then(|config| config.backing_file_path.as_deref())
        .is_some_and(|path| !path.is_empty());
    // A destination does not use this, but its client learns now that the value is wrong.
    let unknown_provision_condition = vmgs.as_ref().is_some_and(|vmgs| {
        let condition = vmgs.provision_condition;
        vmservice::vmgs_config::ProvisionCondition::from_i32(condition).is_none()
    });
    let unknown_storage = host_resources::vmgs_location(config).is_err();
    let mut error = rejected(Reason::UnsupportedVm, "the VM cannot migrate");
    for (used, field, name) in [
        (!supported_boot, "boot_config", "only direct boot and UEFI"),
        (memory_config.is_none(), "memory_config", "a missing value"),
        (
            backing_file,
            "memory_config.backing_file_path",
            "a backing file",
        ),
        (numa_config.is_some(), "numa_config", "NUMA"),
        (
            !vpmem_disks.is_empty(),
            "devices_config.vpmem_disks",
            "persistent memory",
        ),
        (
            !windows_device.is_empty(),
            "devices_config.windows_device",
            "assigned devices",
        ),
        (
            !virtiofs_config.is_empty(),
            "devices_config.virtiofs_config",
            "file shares",
        ),
        (
            !virtio_consoles.is_empty(),
            "devices_config.virtio_consoles",
            "virtio consoles",
        ),
        (hvsocket_config.is_some(), "hvsocket_config", "hvsocket"),
        (!iommufds.is_empty(), "iommufds", "iommufd contexts"),
        (isolated, "isolation_config", "isolation"),
        (*nested_virt, "nested_virt", "nested virtualization"),
        (
            vmgs.is_some() && host_resources::vmgs_file(config).is_none(),
            "vmgs.backend",
            "a VMGS file without a path",
        ),
        (
            unknown_provision_condition,
            "vmgs.provision_condition",
            "an unknown value",
        ),
        (unknown_storage, "vmgs.storage", "an unknown value"),
    ] {
        if used {
            let text = match field {
                "boot_config" => format!("supported: {name}"),
                _ => format!("not supported: {name}"),
            };
            error = error.with(Item::new(field, text));
        }
    }
    error.items.extend(unsupported_pcie(config));
    error.items.extend(unsupported_adapters(config));
    if !error.items.is_empty() {
        return Err(error);
    }
    let mut serial_ports = serial_config
        .iter()
        .flat_map(|config| &config.ports)
        .map(|port| port.port)
        .collect::<Vec<_>>();
    serial_ports.sort_unstable();
    let hypervisor = hypervisor
        .map_err(|item| rejected(Reason::NotSupported, "no hypervisor is available").with(item))?;
    Ok(VmSettings {
        hypervisor,
        hyperv_enlightenments: !disable_hv,
        vmbus: !disable_vmbus,
        serial_ports,
        hardware: guest_hardware::describe(config),
    })
}

/// Adds what is only known after the creation of the VM.
pub(super) fn with_blockers(
    settings: Result<VmSettings, MigrationError>,
    blockers: Vec<Item>,
) -> Result<VmSettings, MigrationError> {
    if blockers.is_empty() {
        return settings;
    }
    let mut error = match settings {
        Err(error) => error,
        Ok(_) => rejected(Reason::UnsupportedVm, "the VM cannot migrate"),
    };
    // The configuration can already contain the reason.
    let known = |item: &Item| error.items.iter().any(|known| known.name == item.name);
    let blockers = blockers.into_iter().filter(|item| !known(item));
    let blockers = blockers.collect::<Vec<_>>();
    error.items.extend(blockers);
    Err(error)
}

/// Returns the network adapters that cannot migrate.
fn unsupported_adapters(config: &vmservice::VmConfig) -> Vec<Item> {
    use vmservice::nic_backend::Kind;
    use vmservice::tap_backend::Source;
    let mut items = Vec::new();
    for (name, backend) in host_resources::network_adapters(config) {
        let text = match backend {
            Some(Kind::Dio(_)) => continue,
            Some(Kind::Tap(tap)) => match tap.source {
                Some(Source::Name(_)) => continue,
                // OpenVMM cannot open it again.
                _ => "a TAP device that the client has opened",
            },
            Some(Kind::Consomme(_)) => {
                "a user-mode network, because its connections belong to this node"
            }
            None => "a missing backend",
        };
        items.push(Item::new(name, format_args!("not supported: {text}")));
    }
    // These have no PCIe port, but use the virtual PCI bus.
    if cfg!(not(target_os = "linux")) && !config.disable_vmbus {
        let adapters = config.devices_config.iter().flat_map(|c| &c.nic_config);
        let adapters = adapters.filter(|n| n.frontend == vmservice::NicFrontend::Virtio as i32);
        items.extend(adapters.map(|nic| {
            let text = "not supported: a virtio adapter that has no PCIe port";
            Item::new(host_resources::net_name(&nic.nic_id), text)
        }));
    }
    items
}

fn is_network_adapter(device: &vmservice::PcieDeviceKind) -> bool {
    use vmservice::pcie_device_kind::Kind;
    use vmservice::virtio_device::Kind as Virtio;
    matches!(
        device.kind,
        Some(Kind::Virtio(vmservice::VirtioDevice {
            kind: Some(Virtio::Net(_))
        }))
    )
}

/// Returns the parts of the PCIe topology that cannot migrate, except for its network adapters.
fn unsupported_pcie(config: &vmservice::VmConfig) -> Vec<Item> {
    use vmservice::file_disk::Source;
    let mut items = Vec::new();
    let mut reject = |field: String, text: &str| {
        items.push(Item::new(field, format_args!("not supported: {text}")));
    };
    let vmservice::PcieTopologyConfig {
        root_complexes,
        generic_initiators,
    } = &config.pcie.clone().unwrap_or_default();
    if !generic_initiators.is_empty() {
        reject("pcie.generic_initiators".into(), "NUMA");
    }
    for complex in root_complexes {
        if complex.iommu.is_some() {
            reject(format!("pcie.{}.iommu", complex.name), "an IOMMU");
        }
        if complex.node.is_some() {
            reject(format!("pcie.{}.node", complex.name), "NUMA");
        }
    }
    for (port, device) in host_resources::pcie_devices(config) {
        let text = match host_resources::file_disk(device) {
            None if is_network_adapter(device) => continue,
            None => "this device, or its backend",
            Some((_, file)) => match &file.source {
                Some(Source::Path(_)) => continue,
                // OpenVMM cannot open it again.
                _ => "a disk that the client has opened",
            },
        };
        reject(host_resources::pcie_name(port), text);
    }
    items
}

/// Returns the options of the source and of the destination. The ones of the
/// other node do not matter.
fn options(
    request: &vmservice::StartMigrationRequest,
) -> (
    vmservice::MigrationSourceOptions,
    vmservice::MigrationDestinationOptions,
) {
    use vmservice::start_migration_request::Role;
    match &request.role {
        Some(Role::Source(source)) => (source.clone(), Default::default()),
        Some(Role::Destination(destination)) => (Default::default(), destination.clone()),
        None => Default::default(),
    }
}

/// The role that a request asks for.
pub(super) fn role(request: &vmservice::StartMigrationRequest) -> Result<Role, CallError> {
    match &request.role {
        Some(vmservice::start_migration_request::Role::Source(_)) => Ok(Role::Source),
        Some(vmservice::start_migration_request::Role::Destination(_)) => Ok(Role::Destination),
        None => Err(missing("role")),
    }
}

/// Checks a request, and takes its sockets. Takes either all sockets or none.
pub(super) fn parse_start(
    request: vmservice::StartMigrationRequest,
    settings: VmSettings,
    registry: &ResourceRegistry,
) -> Result<StartMigration, CallError> {
    let role = role(&request)?;
    let (source, destination) = options(&request);
    let Some(vmservice::MigrationTransport {
        backend: Some(vmservice::migration_transport::Backend::Tcp(connections)),
        compression,
    }) = request.transport
    else {
        return Err(missing("transport.backend"));
    };
    let id = request.migration_id;
    let timeouts = request.timeouts.unwrap_or_default();

    // Report all invalid values, not only the first one.
    let mut error = rejected(Reason::InvalidValue, "the request contains invalid values");
    if id.is_empty() || id.len() > MAX_ID_LEN {
        let actual = format!("{} bytes", id.len());
        error
            .items
            .push(invalid("migration_id", "1 to 128 bytes", actual));
    }
    let mut timeout = |field: &str, value: Option<u32>| {
        if value == Some(0) {
            error.items.push(invalid(field, "1 or more", 0));
        }
        value.map(|ms| Duration::from_millis(ms.into()))
    };
    let setup_timeout = timeout("timeouts.setup_ms", timeouts.setup_ms);
    let peer_timeout = timeout("timeouts.peer_ms", timeouts.peer_ms);
    let step_timeout = timeout("timeouts.step_ms", timeouts.step_ms);
    let token = <[u8; 16]>::try_from(connections.token.as_slice()).unwrap_or_else(|_| {
        let actual = format!("{} bytes", connections.token.len());
        error
            .items
            .push(invalid("transport.tcp.token", "16 bytes", actual));
        [0; 16]
    });
    let names = connections.socket_names.len();
    if !(1..=MAX_CONNECTIONS).contains(&names) {
        let actual = format!("{names} names");
        error.items.push(invalid(
            "transport.tcp.socket_names",
            "1 to 8 names",
            actual,
        ));
    }
    let policy = source.readiness.clone().unwrap_or_default();
    let readiness = readiness(&policy, &mut error)?;
    let control_connection = control_connection(connections.control_connection)?;
    let compression = self::compression(&compression.unwrap_or_default(), &mut error)?;
    if readiness.not_ready_action == NotReadyAction::PostCopy {
        // The checksums need the complete memory in the blackout, and only memory that the
        // destination had before can be missing.
        if source.verify_memory_checksums {
            let field = "source.verify_memory_checksums";
            error
                .items
                .push(invalid(field, "false with POST_COPY", true));
        }
        if readiness.max_passes == 0 {
            let field = "source.readiness.max_passes";
            error
                .items
                .push(invalid(field, "1 or more with POST_COPY", 0));
        }
    } else {
        if let Some(max) = policy.max_post_copy_ms {
            let field = "source.readiness.max_post_copy_ms";
            let expected = "no value without POST_COPY";
            error.items.push(invalid(field, expected, max));
        }
        if policy.force_post_copy {
            let field = "source.readiness.force_post_copy";
            error
                .items
                .push(invalid(field, "false without POST_COPY", true));
        }
    }
    let memory_walkers = source.memory_walkers.unwrap_or(DEFAULT_MEMORY_WALKERS);
    if !(1..=MAX_MEMORY_WALKERS).contains(&memory_walkers) {
        let field = "source.memory_walkers";
        error.items.push(invalid(field, "1 to 64", memory_walkers));
    }
    if !error.items.is_empty() {
        return Err(error.into());
    }
    Ok(StartMigration {
        migration_id: id,
        role,
        backend: tcp_backend(connections, token, role, registry)?,
        control_connection,
        compression,
        setup_timeout,
        peer_timeout,
        step_timeout,
        settings,
        verify_memory_checksums: source.verify_memory_checksums,
        verify_received_pages: destination.verify_received_pages.unwrap_or(true),
        allow_post_copy: destination.allow_post_copy,
        readiness,
        memory_walkers,
    })
}

fn control_connection(value: i32) -> Result<ControlConnection, CallError> {
    use vmservice::MigrationControlConnection as Control;
    match Control::from_i32(value) {
        Some(Control::Unspecified) => Ok(ControlConnection::default()),
        Some(Control::Dedicated) => Ok(ControlConnection::Dedicated),
        Some(Control::Shared) => Ok(ControlConnection::Shared),
        None => {
            let field = "transport.tcp.control_connection";
            let message = "the use of the first connection is not supported";
            let item = Item::new(field, "not known to this version");
            Err(rejected(Reason::NotSupported, message).with(item).into())
        }
    }
}

/// Returns the compression of a request. Adds the invalid values to `error`.
fn compression(
    compression: &vmservice::MigrationCompression,
    error: &mut MigrationError,
) -> Result<Compression, CallError> {
    use vmservice::MigrationCompressionAlgorithm as Algorithm;
    let lz4 = match Algorithm::from_i32(compression.algorithm) {
        Some(Algorithm::Unspecified | Algorithm::None) => false,
        Some(Algorithm::Lz4) => true,
        None => {
            let field = "transport.compression.algorithm";
            let message = "the compression algorithm is not supported";
            let item = Item::new(field, "not known to this version");
            return Err(rejected(Reason::NotSupported, message).with(item).into());
        }
    };
    let field = "transport.compression.threads";
    if !lz4 {
        if let Some(threads) = compression.threads {
            let expected = "no value without an algorithm";
            error.items.push(invalid(field, expected, threads));
        }
        return Ok(Compression::None);
    }
    let threads = compression.threads.unwrap_or(DEFAULT_COMPRESSION_THREADS);
    if !(1..=MAX_COMPRESSION_THREADS).contains(&threads) {
        error.items.push(invalid(field, "1 to 64", threads));
    }
    Ok(Compression::Lz4 { threads })
}

/// Returns the policy of a request. Adds the invalid values to `error`.
fn readiness(
    policy: &vmservice::MigrationReadinessPolicy,
    error: &mut MigrationError,
) -> Result<ReadinessPolicy, CallError> {
    use vmservice::MigrationNotReadyAction as Action;
    let default = ReadinessPolicy::default();
    let mut duration = |field: &str, value: Option<u32>| {
        if value == Some(0) {
            let field = format!("source.readiness.{field}");
            error.items.push(invalid(&field, "1 or more", 0));
        }
        value.map(|ms| Duration::from_millis(ms.into()))
    };
    let target_transfer = duration("target_transfer_ms", policy.target_transfer_ms)
        .unwrap_or(default.target_transfer);
    let blackout_warning = duration("blackout_warning_ms", policy.blackout_warning_ms)
        .unwrap_or(default.blackout_warning);
    let max_post_copy = duration("max_post_copy_ms", policy.max_post_copy_ms);
    let max_transfer = policy
        .max_transfer_ms
        .map(|ms| Duration::from_millis(ms.into()));
    if let Some(max_transfer) = max_transfer.filter(|&max| max < target_transfer) {
        let expected = format!("at least the target, {}", target_transfer.as_millis());
        let field = "source.readiness.max_transfer_ms";
        let actual = max_transfer.as_millis();
        error.items.push(invalid(field, &expected, actual));
    }
    let field = "source.readiness.not_ready_action";
    let not_ready_action = match Action::from_i32(policy.not_ready_action) {
        Some(Action::Unspecified) => default.not_ready_action,
        Some(Action::StartBlackout) => NotReadyAction::StartBlackout,
        Some(Action::Abort) => NotReadyAction::Abort,
        Some(Action::PostCopy) => NotReadyAction::PostCopy,
        None => {
            let message = "the action is not supported";
            let item = Item::new(field, "not known to this version");
            return Err(rejected(Reason::NotSupported, message).with(item).into());
        }
    };
    Ok(ReadinessPolicy {
        target_transfer,
        max_passes: policy.max_passes.unwrap_or(default.max_passes),
        not_ready_action,
        max_transfer,
        max_post_copy,
        force_post_copy: policy.force_post_copy,
        blackout_warning,
    })
}

fn tcp_backend(
    connections: vmservice::TcpMigrationConnections,
    token: [u8; 16],
    role: Role,
    registry: &ResourceRegistry,
) -> Result<BackendHandle, CallError> {
    let vmservice::TcpMigrationConnections {
        token: _,
        socket_names,
        send_backlog_bytes,
        receive_backlog_bytes,
        control_connection: _,
    } = connections;
    let sockets = registry
        .take_all(&socket_names, check_socket)
        .map_err(|errors| {
            let mut error = rejected(Reason::SocketNotUsable, "the sockets cannot be used");
            error.items = errors
                .into_iter()
                .map(|(name, error)| Item::from_error(name, error.as_ref()))
                .collect();
            error
        })?
        .into_iter()
        .map(into_socket)
        .collect();
    Ok(tcp::TcpConnectionSet {
        role,
        token: tcp::ConnectionToken(token),
        sockets,
        terms: tcp::TcpStreamTerms {
            send_backlog: send_backlog_bytes,
            receive_backlog: receive_backlog_bytes,
        },
    }
    .into())
}

#[cfg(unix)]
type PassedResource = std::os::fd::OwnedFd;
#[cfg(windows)]
type PassedResource = std::os::windows::io::OwnedHandle;

fn into_socket(resource: PassedResource) -> socket2::Socket {
    cfg_select! {
        unix => socket2::Socket::from(resource),
        windows => pal::windows::socket::into_socket(resource)
            .expect("checked before")
            .into(),
    }
}

/// Checks that a resource is a connected TCP socket.
fn check_socket(resource: &PassedResource) -> anyhow::Result<()> {
    let check = |socket: socket2::SockRef<'_>| {
        anyhow::ensure!(
            socket.r#type().context("not a socket")? == socket2::Type::STREAM,
            "not a stream socket"
        );
        let peer = socket.peer_addr().context("not connected")?;
        anyhow::ensure!(peer.as_socket().is_some(), "not a TCP socket");
        Ok(())
    };
    cfg_select! {
        unix => check(socket2::SockRef::from(resource)),
        windows => check(socket2::SockRef::from(&pal::windows::socket::as_socket(resource)?)),
    }
}

type Response = mesh::OneshotSender<anyhow::Result<()>>;

/// The latest attempt. It stays available after the VM is gone.
pub(super) struct Attempt {
    pub role: Role,
    /// Without the resources that are not resolved.
    status: vmservice::MigrationStatus,
    /// What this process opens for the worker. This can outlive the worker.
    openings: Openings,
    /// What the worker could not close after a failure.
    not_closed: Vec<UnresolvedResource>,
    events: Vec<vmservice::MigrationEvent>,
    /// The worker was asked to run the VM, and the result is unknown.
    resuming: bool,
    /// This process stops the VM.
    stopping: bool,
    /// The call that ended the attempt on this node.
    ended_by: Option<&'static str>,
    /// The worker does not exist any more, and the VM neither.
    vm_is_gone: bool,
    /// The VM could not run on this node.
    resume_failed: bool,
    /// The destination has reported this to the source.
    ran_on_destination: bool,
    /// Why the VM does not run on the source, after the latest try.
    return_error: Option<MigrationError>,
    /// The worker did not stop. This process is not usable any more.
    stop_error: Option<MigrationError>,
    /// The policy of the source allows post-copy.
    uses_post_copy: bool,
    /// Set if the VM can run on the destination before all of its memory has arrived.
    post_copy_start: Option<Timestamp>,
    /// The calls that wait for the next event.
    waiters: BTreeMap<u64, mesh::OneshotSender<()>>,
    next_waiter: u64,
    cancels: Vec<Response>,
    resume: Option<Response>,
}

/// How an update changes the VM.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) enum VmChange {
    Stopped,
    Continues { running: bool },
}

impl Attempt {
    pub fn new(id: String, role: Role, uses_post_copy: bool, openings: Openings) -> Self {
        let mut attempt = Self {
            role,
            uses_post_copy,
            openings,
            not_closed: Vec::new(),
            status: vmservice::MigrationStatus {
                migration_id: id,
                phase: Phase::Setup as i32,
                ..Default::default()
            },
            events: Vec::new(),
            resuming: false,
            stopping: false,
            ended_by: None,
            vm_is_gone: false,
            resume_failed: false,
            ran_on_destination: false,
            return_error: None,
            stop_error: None,
            post_copy_start: None,
            waiters: BTreeMap::new(),
            next_waiter: 0,
            cancels: Vec::new(),
            resume: None,
        };
        attempt.status.last_progress_unix_ms = unix_ms(SystemTime::now().into());
        attempt.status.worker_state = WorkerState::Active as i32;
        if role == Role::Destination {
            attempt.set_execution(Execution::MayStart);
        }
        attempt.set_actions();
        attempt
    }

    pub fn id(&self) -> &str {
        &self.status.migration_id
    }

    pub fn status(&self) -> vmservice::MigrationStatus {
        vmservice::MigrationStatus {
            unresolved_resources: self.unresolved_resources(),
            ..self.status.clone()
        }
    }

    /// Returns what this node can still use, although the attempt does not need it any more, or
    /// does not have it yet.
    fn unresolved_resources(&self) -> Vec<vmservice::MigrationUnresolvedResource> {
        let openings = self.openings.names();
        let not_closed = self.not_closed.iter();
        let not_closed = not_closed
            .filter(|resource| !openings.contains(&resource.name))
            .map(|resource| {
                let state = match resource.state {
                    ResourceState::Acquiring => ApiResourceState::Acquiring,
                    ResourceState::InUse => ApiResourceState::InUse,
                    ResourceState::Closing => ApiResourceState::Closing,
                    ResourceState::Unknown => ApiResourceState::Unknown,
                };
                (resource.name.clone(), state)
            });
        let openings = openings.iter();
        let openings = openings.map(|name| (name.clone(), ApiResourceState::Acquiring));
        let resources = openings.chain(not_closed);
        let resources = resources.map(|(name, state)| vmservice::MigrationUnresolvedResource {
            node: node(self.role) as i32,
            name,
            state: state as i32,
        });
        resources.collect()
    }

    fn set_execution(&mut self, execution: Execution) {
        self.status.vm_execution = execution as i32;
        self.status.vm_has_run = matches!(execution, Execution::Ran | Execution::Unknown);
    }

    fn set_worker(&mut self, state: WorkerState) {
        self.status.worker_state = state as i32;
    }

    /// The worker of the VM does not exist any more, also after the end of the attempt.
    pub fn worker_stopped(&mut self) {
        if self.stop_error.is_none() {
            self.set_worker(WorkerState::Stopped);
            if self.status.vm_execution() == Execution::MayStart {
                self.set_execution(Execution::NeverRan);
            }
        }
    }

    /// Fails if this node can still use a resource of the VM, after its worker has ended.
    pub fn check_released(&self) -> Result<(), CallError> {
        let unresolved = self.unresolved_resources();
        if unresolved.is_empty() {
            return Ok(());
        }
        let message = "external resources of the VM can still be in use";
        let mut error = rejected(Reason::ReleaseFailed, message);
        error.items = (unresolved.into_iter())
            .map(|resource| Item::new(resource.name, "not closed yet"))
            .collect();
        Err(self.call_error(error))
    }

    pub fn is_ended(&self) -> bool {
        self.phase() == Phase::Ended
    }

    /// Whether the worker of the VM has ended.
    pub fn vm_is_gone(&self) -> bool {
        self.vm_is_gone
    }

    /// Whether the VM can have run on this node.
    pub fn vm_has_run(&self) -> bool {
        self.status.vm_has_run
    }

    /// Records that a client resumed a VM that stayed paused after the attempt.
    pub fn vm_resumed(&mut self) {
        self.set_execution(Execution::Ran);
    }

    /// Whether the VM is stopped until the client decides.
    pub fn waits(&self) -> bool {
        matches!(self.phase(), Phase::AwaitingFinalize | Phase::Finalizing)
    }

    fn phase(&self) -> Phase {
        self.status.phase()
    }

    fn transfer_ended(&self) -> bool {
        self.status.result() != Outcome::Unspecified
    }

    /// Returns `error` with the role and the phase of the attempt.
    fn call_error(&self, mut error: MigrationError) -> CallError {
        error.node.get_or_insert(self.role);
        CallError {
            error,
            phase: self.phase(),
            facts: Facts {
                execution: self.status.vm_execution(),
                worker: self.status.worker_state(),
                unresolved: self.unresolved_resources(),
            },
        }
    }

    /// Fails if an operation would interfere with the attempt.
    pub fn check_ended(&self) -> Result<(), CallError> {
        if self.is_ended() {
            return Ok(());
        }
        let item = Item::new("migration_id", format_args!("{} is active", self.id()));
        let error = rejected(Reason::MigrationActive, "a migration of the VM is active");
        Err(self.call_error(error.with(item)))
    }

    /// Fails if the worker of the VM did not stop.
    pub fn check_stopped(&self) -> Result<(), CallError> {
        match &self.stop_error {
            Some(error) => Err(self.call_error(error.clone())),
            None => Ok(()),
        }
    }

    /// Whether only the worker knows if this node must keep the VM, because the destination can
    /// run it, and still needs its memory. The status can be older than the decision of the
    /// worker.
    pub fn worker_decides_about_teardown(&self) -> bool {
        self.role == Role::Source && self.uses_post_copy && !self.transfer_ended()
    }

    /// Returns why the VM cannot be removed. `error` is the answer of the worker. Without one, the
    /// worker does not react.
    pub fn teardown_error(&self, error: Option<MigrationError>) -> CallError {
        self.call_error(error.unwrap_or_else(|| {
            let message = "the VM worker does not say whether the destination needs this VM";
            let item = Item::new(
                "TeardownVM",
                "no answer. Try again, or use Quit, which can also end the VM on the destination",
            );
            rejected(Reason::ActionNotAccepted, message).with(item)
        }))
    }

    pub fn check_accepts(&self, action: Action) -> Result<(), CallError> {
        if self.status.allowed_actions.contains(&(action as i32)) {
            return Ok(());
        }
        let name = |action| match action {
            Action::Unspecified => "none",
            Action::Resume => "RESUME",
            Action::Stop => "STOP",
        };
        let accepted = self.status.allowed_actions().map(name).collect::<Vec<_>>();
        let accepted = match accepted.as_slice() {
            [] => "none".into(),
            accepted => accepted.join(", "),
        };
        let mut text = format!("{} instead of {accepted}", name(action));
        if self.status.pending_action() != Action::Unspecified {
            text += &format!(
                ", because {} is pending",
                name(self.status.pending_action())
            );
        }
        let item = Item::new("action", text).values(accepted, name(action));
        let error = rejected(Reason::ActionNotAccepted, "the action is not accepted now");
        Err(self.call_error(error.with(item)))
    }

    fn set_actions(&mut self) {
        let pending = self.status.pending_action() != Action::Unspecified;
        let actions: &[Action] = match (self.role, self.phase()) {
            _ if pending => &[],
            (Role::Source, Phase::AwaitingFinalize)
                if self.ran_on_destination || self.pages_are_lost() =>
            {
                &[Action::Stop]
            }
            (_, Phase::AwaitingFinalize) => &[Action::Resume, Action::Stop],
            (
                Role::Destination,
                Phase::Setup | Phase::Transfer | Phase::Blackout | Phase::PostCopy,
            ) if self.transfer_ended() => &[Action::Stop],
            (Role::Destination, Phase::Setup | Phase::Transfer | Phase::Blackout) => {
                &[Action::Resume]
            }
            _ => &[],
        };
        self.status.allowed_actions = actions.iter().map(|&action| action as i32).collect();
    }

    /// Accepts RESUME. `response` is completed when the VM runs, or cannot run.
    pub fn resume(&mut self, response: Response) {
        self.status.pending_action = Action::Resume as i32;
        self.resume = Some(response);
        self.set_actions();
    }

    /// Accepts STOP, or the teardown of the VM.
    pub fn stop(&mut self, call: &'static str) {
        self.set_worker(WorkerState::Stopping);
        if !self.is_ended() {
            self.stopping = true;
            self.ended_by = Some(call);
            if self.phase() == Phase::AwaitingFinalize {
                self.status.phase = Phase::Finalizing as i32;
            }
            self.status.pending_action = Action::Stop as i32;
            self.set_actions();
        }
    }

    fn pages_are_lost(&self) -> bool {
        let error = self.status.error.as_ref();
        error.is_some_and(|error| error.reason() == vmservice::MigrationErrorReason::PagesLost)
    }

    /// Completes `response` when the transfer has ended. Returns whether the
    /// transfer must be cancelled.
    pub fn cancel(&mut self, response: Response) -> bool {
        if let Err(error) = self.check_stopped() {
            response.send(Err(error.into()));
            return false;
        }
        self.cancels.push(response);
        if self.transfer_ended() || self.phase() == Phase::PostCopy {
            self.complete_cancels();
            return false;
        }
        self.ended_by.get_or_insert("CancelMigration");
        true
    }

    fn complete_cancels(&mut self) {
        let result = if !self.transfer_ended() {
            let message = "the VM already runs on the destination";
            Err(self.call_error(rejected(Reason::TransferCompleted, message)))
        } else if self.status.result() == Outcome::Succeeded {
            let error = rejected(
                Reason::TransferCompleted,
                "the transfer is already complete",
            );
            Err(self.call_error(error))
        } else if self.role == Role::Destination && self.status.vm_has_run {
            // Success would mean that the VM never ran here. The worker reports at its end
            // whether it did.
            if !self.is_ended() {
                return;
            }
            let message = "the VM ran on the destination before the transfer failed";
            Err(self.call_error(rejected(Reason::TransferCompleted, message)))
        } else if let (Role::Destination, Err(error)) = (self.role, self.check_released()) {
            Err(error)
        } else if let Some(error) = &self.return_error {
            // The transfer is cancelled, but the VM does not run.
            Err(self.call_error(error.clone()))
        } else {
            Ok(())
        };
        for response in self.cancels.drain(..) {
            response.send(result.clone().map_err(Into::into));
        }
    }

    fn recovery(&self) -> Recovery {
        let recovery = self.status.recovery.as_ref();
        recovery.map_or(Recovery::Unspecified, |recovery| recovery.state())
    }

    fn fail_resume(&mut self, error: &MigrationError) {
        self.status.pending_action = Action::Unspecified as i32;
        if let Some(response) = self.resume.take() {
            response.send(Err(self.call_error(error.clone()).into()));
        }
    }

    /// Records the reason why the attempt failed. Later errors are consequences of it.
    fn set_error(&mut self, error: &MigrationError) {
        let error = to_proto(error, self.phase());
        self.status.error.get_or_insert(error);
    }

    fn set_blackout_time(&mut self, time: Option<BlackoutTime>) {
        self.status.blackout_time = time.map(|time| {
            let BlackoutTime {
                duration_us,
                uncertainty_us,
            } = time;
            vmservice::MigrationBlackoutTime {
                duration_us,
                uncertainty_us,
            }
        });
    }

    fn push(&mut self, kind: Kind, time: Timestamp) {
        self.set_actions();
        self.status.last_sequence += 1;
        self.events.push(vmservice::MigrationEvent {
            sequence: self.status.last_sequence,
            kind: kind as i32,
            time_unix_ms: unix_ms(time),
            status: Some(self.status()),
        });
        // The record is complete before anybody learns of it.
        for waiter in std::mem::take(&mut self.waiters).into_values() {
            waiter.send(());
        }
    }

    /// Ends the attempt. No call may wait for it afterwards.
    fn end(&mut self, time: Timestamp) {
        if self.resume.is_some() {
            let error = self.ended_by_client();
            self.fail_resume(&error);
        }
        self.status.phase = Phase::Ended as i32;
        self.status.pending_action = Action::Unspecified as i32;
        self.push(Kind::Ended, time);
        self.complete_cancels();
    }

    /// Records what happened.
    pub fn apply(&mut self, update: MigrationUpdate) -> Option<VmChange> {
        // This matters for the VM, also after the attempt.
        if let MigrationUpdate::StopFailed(error) = update {
            self.stop_failed(error);
            return None;
        }
        if let MigrationUpdate::ProcessEnded = update {
            // The operating system has closed everything.
            self.not_closed.clear();
            return None;
        }
        if self.is_ended() {
            return None;
        }
        match update {
            MigrationUpdate::Event(event) => return self.apply_event(event),
            MigrationUpdate::Resuming => {
                self.resuming = true;
                self.resume_failed = false;
                if self.transfer_ended() {
                    self.status.phase = Phase::Finalizing as i32;
                }
                self.set_actions();
            }
            // If the worker terminates later, nobody knows whether they ran.
            MigrationUpdate::ProcessorsCanStart => self.set_execution(Execution::Unknown),
            MigrationUpdate::ResumeFailed(error) => {
                self.resuming = false;
                self.resume_failed = true;
                // The source only rejected the request.
                if self.role == Role::Destination {
                    self.set_error(&error);
                }
                self.fail_resume(&error);
                self.status.phase = Phase::AwaitingFinalize as i32;
                self.set_actions();
            }
            MigrationUpdate::WorkerEnded(item) => self.worker_ended(item),
            MigrationUpdate::StopFailed(_) | MigrationUpdate::ProcessEnded => {
                unreachable!("handled above")
            }
        }
        None
    }

    /// The worker still exists, so this node cannot give any guarantee.
    fn stop_failed(&mut self, mut error: MigrationError) {
        error.node.get_or_insert(self.role);
        self.stop_error = Some(error.clone());
        self.set_worker(WorkerState::Unknown);
        if self.is_ended() {
            return;
        }
        let time = SystemTime::now().into();
        if self.can_run_on_source() {
            self.set_execution(Execution::Unknown);
        }
        for response in std::mem::take(&mut self.cancels) {
            response.send(Err(self.call_error(error.clone()).into()));
        }
        self.fail_resume(&error);
        if self.transfer_ended() {
            self.set_error(&error);
        } else {
            self.transfer_ended_with(TransferResult::Ended(error), time);
        }
        if !self.is_ended() {
            self.end(time);
        }
    }

    fn apply_event(&mut self, event: MigrationEvent) -> Option<VmChange> {
        let MigrationEvent { time, kind } = event;
        self.status.last_progress_unix_ms = unix_ms(time);
        let kind = match kind {
            MigrationEventKind::Progress => return None,
            MigrationEventKind::PostCopyStarted { missing_pages } => {
                self.post_copy_start = Some(time);
                self.status.post_copy = Some(vmservice::MigrationPostCopyStatus {
                    initial_missing_pages: missing_pages,
                    missing_pages,
                    ..Default::default()
                });
                Kind::PostCopyStarted
            }
            MigrationEventKind::MissingPages(MissingPages {
                pages,
                requested,
                requested_in_blackout,
            }) => {
                let start = self.post_copy_start.map_or(0, unix_ms);
                if let Some(status) = &mut self.status.post_copy {
                    status.missing_pages = pages;
                    status.requested_pages = requested;
                    status.requested_pages_in_blackout = requested_in_blackout;
                    status.duration_ms = unix_ms(time).saturating_sub(start);
                }
                return None;
            }
            MigrationEventKind::SetupDone => {
                self.status.phase = Phase::Transfer as i32;
                Kind::SetupDone
            }
            MigrationEventKind::MemoryTransferStarted => Kind::MemoryTransferStarted,
            MigrationEventKind::FirstMemoryPassDone => Kind::FirstMemoryPassDone,
            MigrationEventKind::BlackoutStarted => {
                self.status.phase = Phase::Blackout as i32;
                self.set_execution(Execution::MayStart);
                self.push(Kind::BlackoutStarted, time);
                return Some(VmChange::Stopped);
            }
            MigrationEventKind::OwnershipTransferReady => {
                self.status.ownership_transfer_ready = true;
                Kind::OwnershipTransferReady
            }
            MigrationEventKind::ReturnEnded(result) => return self.return_ended(result),
            // The end of the transfer follows, and describes the reason.
            MigrationEventKind::NotClosed(resources) => {
                self.not_closed = resources;
                return None;
            }
            MigrationEventKind::TransferEnded(result) => {
                let failed = matches!(result, TransferResult::Ended(_));
                if failed && self.role == Role::Destination {
                    // The worker has stopped the VM before it reports this.
                    self.set_worker(WorkerState::Stopping);
                    if self.status.vm_execution() == Execution::MayStart {
                        self.set_execution(Execution::NeverRan);
                    }
                }
                self.transfer_ended_with(result, time);
                return None;
            }
            MigrationEventKind::BlackoutEnded {
                running,
                time: blackout,
            } => {
                if running {
                    self.set_execution(Execution::Ran);
                }
                self.set_blackout_time(blackout);
                if self.role == Role::Destination {
                    self.vm_runs_on_destination();
                }
                self.push(Kind::BlackoutEnded, time);
                // The source reports separately whether the VM continues.
                let is_destination = self.role == Role::Destination;
                return is_destination.then_some(VmChange::Continues { running });
            }
            MigrationEventKind::PeerBlackoutEnded { time: blackout } => {
                self.ran_on_destination = true;
                self.set_blackout_time(blackout);
                self.vm_runs_on_destination();
                Kind::PeerBlackoutEnded
            }
            MigrationEventKind::AttemptEnded => {
                let response = self.resume.take();
                self.resuming = false;
                self.end(time);
                if let Some(response) = response {
                    response.send(Ok(()));
                }
                return None;
            }
            // The worker knows more than this process. It can have failed after
            // it reported that the processors can start.
            MigrationEventKind::WorkerEnds { processors_ran } => {
                self.set_execution(match processors_ran {
                    true => Execution::Ran,
                    false => Execution::NeverRan,
                });
                self.set_worker(WorkerState::Stopping);
                return None;
            }
        };
        self.push(kind, time);
        None
    }

    /// The source has tried to continue the VM. Its end of the transfer can follow.
    fn return_ended(&mut self, result: ReturnResult) -> Option<VmChange> {
        self.resuming = false;
        if !matches!(result, ReturnResult::Complete { .. }) {
            self.status.recovery.get_or_insert_default().failures += 1;
        }
        match result {
            ReturnResult::Complete { running } => {
                let recovery = self.status.recovery.get_or_insert_default();
                recovery.state = Recovery::Recovered as i32;
                self.return_error = None;
                if let Some(response) = self.resume.take() {
                    response.send(Ok(()));
                }
                return Some(VmChange::Continues { running });
            }
            ReturnResult::Retryable(error) => {
                self.return_failed(Recovery::Retryable, error);
                if self.transfer_ended() {
                    self.status.phase = Phase::AwaitingFinalize as i32;
                }
            }
            ReturnResult::Unusable(error) => {
                // The worker knows this, and says it at its end.
                self.set_execution(Execution::Unknown);
                self.set_worker(WorkerState::Unusable);
                self.return_failed(Recovery::Unusable, error);
            }
        }
        self.set_actions();
        None
    }

    /// The VM does not continue on the source.
    fn return_failed(&mut self, state: Recovery, error: MigrationError) {
        let api_error = to_proto(&error, self.phase());
        let recovery = self.status.recovery.get_or_insert_default();
        recovery.state = state as i32;
        recovery.error = Some(api_error);
        self.fail_resume(&error);
        self.return_error = Some(error);
    }

    /// A part of the memory can still be missing there. From now on, nothing can end the
    /// transfer.
    fn vm_runs_on_destination(&mut self) {
        if self.post_copy_start.is_some() && !self.transfer_ended() {
            self.status.phase = Phase::PostCopy as i32;
            self.complete_cancels();
        }
    }

    fn transfer_ended_with(&mut self, result: TransferResult, time: Timestamp) {
        let (outcome, error) = match result {
            TransferResult::Succeeded => (Outcome::Succeeded, None),
            TransferResult::Ended(mut error) => {
                let outcome = match error.reason {
                    Reason::Cancelled => Outcome::Cancelled,
                    Reason::GuestInitiated => Outcome::GuestInitiated,
                    _ => Outcome::Failed,
                };
                if error.reason == Reason::Cancelled
                    && error.node == Some(self.role)
                    && let Some(call) = self.ended_by
                {
                    error = error.with(Item::new(call, "called on this node"));
                }
                (outcome, Some(error))
            }
        };
        if let Some(error) = &error {
            self.set_error(error);
        }
        self.status.result = outcome as i32;
        let decided_by_client = match self.recovery() {
            Recovery::Unspecified => self.status.ownership_transfer_ready,
            recovery => recovery == Recovery::Retryable,
        };
        let waits = error.is_none() || self.role == Role::Source && decided_by_client;
        if waits {
            self.status.phase = match self.resuming {
                true => Phase::Finalizing,
                false => Phase::AwaitingFinalize,
            } as i32;
        } else if let Some(error) = &error {
            self.resuming = false;
            self.fail_resume(error);
        }
        self.push(Kind::TransferEnded, time);
        self.complete_cancels();
    }

    /// Whether the worker of a source was about to run the VM. Nobody knows
    /// whether it did if it terminates.
    ///
    /// Before the ownership transfer, the source does this by itself.
    fn can_run_on_source(&self) -> bool {
        let by_itself = self.status.vm_execution() == Execution::MayStart
            && !self.status.ownership_transfer_ready
            && self.recovery() == Recovery::Unspecified;
        self.role == Role::Source && (self.resuming || by_itself)
    }

    /// Returns the error of an attempt that ends because a client stops the VM.
    fn ended_by_client(&self) -> MigrationError {
        let message = "a client ended the VM";
        MigrationError::new(Reason::Cancelled, Some(self.role), message)
    }

    fn worker_ended(&mut self, item: Option<Item>) {
        let time = SystemTime::now().into();
        self.vm_is_gone = true;
        // An operation can still be in progress in its process.
        for resource in &mut self.not_closed {
            resource.state = ResourceState::Unknown;
        }
        if self.can_run_on_source() {
            self.set_execution(Execution::Unknown);
        }
        self.worker_stopped();
        // A worker that failed did so before this process could stop it.
        if self.stopping && item.is_none() {
            if !self.transfer_ended() {
                let error = self.ended_by_client();
                self.transfer_ended_with(TransferResult::Ended(error), time);
            }
        } else if !self.ends_by_design() {
            let item = item.unwrap_or_else(|| Item::new("VM worker", "it ended without an error"));
            let error = MigrationError::new(
                Reason::WorkerTerminated,
                Some(self.role),
                "the VM worker terminated",
            )
            .with(item);
            if self.role == Role::Source && self.recovery() != Recovery::Recovered {
                if self.resuming {
                    self.status.recovery.get_or_insert_default().failures += 1;
                }
                self.return_failed(Recovery::Unusable, error.clone());
            }
            if self.transfer_ended() {
                self.set_error(&error);
                self.fail_resume(&error);
            } else {
                self.transfer_ended_with(TransferResult::Ended(error), time);
            }
        }
        if !self.is_ended() {
            self.end(time);
        }
    }

    /// Whether the worker ends because of an error that was already reported. A
    /// destination does this if it does not get the VM, or cannot run it. A source does this if
    /// the VM is lost.
    fn ends_by_design(&self) -> bool {
        let failed = self.transfer_ended() && self.status.result() != Outcome::Succeeded;
        self.recovery() == Recovery::Unusable
            || self.role == Role::Destination && (failed || self.resume_failed)
    }

    /// Wakes all calls that wait for events, because the server ends.
    pub fn close(&mut self) {
        self.waiters.clear();
    }

    fn events_after(&self, sequence: u64) -> Vec<vmservice::MigrationEvent> {
        // The sequence numbers start at 1 and have no gaps.
        let skip = usize::try_from(sequence).unwrap_or(usize::MAX);
        self.events.iter().skip(skip).cloned().collect()
    }
}

/// Waits for events after a sequence number.
pub(super) fn wait_events(
    attempt: Arc<Mutex<Attempt>>,
    request: &vmservice::WaitMigrationEventsRequest,
    ctx: mesh::CancelContext,
) -> anyhow::Result<
    impl Future<Output = anyhow::Result<vmservice::WaitMigrationEventsResponse>> + use<>,
> {
    let after = request.after_sequence;
    let wait = Duration::from_millis(request.max_wait_ms.into()).min(MAX_WAIT);
    let waiter = {
        let mut attempt = attempt.lock();
        if attempt.events_after(after).is_empty() && !attempt.is_ended() && !wait.is_zero() {
            if attempt.waiters.len() >= MAX_WAITERS {
                let item = Item::new("WaitMigrationEvents", "16 calls wait already");
                let error = rejected(Reason::TooManyWaiters, "too many calls wait");
                return Err(attempt.call_error(error.with(item)).into());
            }
            let id = attempt.next_waiter;
            attempt.next_waiter += 1;
            let (send, recv) = mesh::oneshot();
            attempt.waiters.insert(id, send);
            Some((id, recv))
        } else {
            None
        }
    };
    let mut ctx = ctx.with_timeout(wait);
    Ok(async move {
        let mut id = None;
        if let Some((waiter, changed)) = waiter {
            id = Some(waiter);
            let _ = ctx.until_cancelled(changed).await;
        }
        let mut attempt = attempt.lock();
        // Nothing happened if the call is still registered.
        if let Some(id) = id {
            attempt.waiters.remove(&id);
        }
        Ok(vmservice::WaitMigrationEventsResponse {
            events: attempt.events_after(after),
            status: Some(attempt.status()),
        })
    })
}

fn unix_ms(time: Timestamp) -> u64 {
    SystemTime::try_from(time)
        .ok()
        .and_then(|time| time.duration_since(SystemTime::UNIX_EPOCH).ok())
        .map_or(0, |time| time.as_millis() as u64)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::ttrpc::current_vm::CurrentVm;
    use crate::vm_controller::VmControllerEvent;
    use crate::vm_controller::VmControllerRpc;
    use futures::FutureExt;
    use futures::StreamExt;
    use openvmm_defs::migration::GuestEvent;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::task::Spawn;
    use pal_async::task::Task;
    use std::collections::BTreeSet;
    use test_with_tracing::test;

    #[test]
    fn values_match_the_api() {
        for value in 0..1000 {
            let reason = Reason::from(value);
            let api = vmservice::MigrationErrorReason::from_i32(value as i32).unwrap_or_default();
            assert_eq!(format!("{reason:?}"), format!("{api:?}"));
            let event = GuestEvent::from(value);
            let api = vmservice::MigrationGuestEvent::from_i32(value as i32).unwrap_or_default();
            assert_eq!(format!("{event:?}"), format!("{api:?}"));
        }
    }

    /// A configuration that can migrate.
    pub(in crate::ttrpc) fn supported_config() -> vmservice::VmConfig {
        vmservice::VmConfig {
            memory_config: Some(Default::default()),
            boot_config: Some(vmservice::vm_config::BootConfig::DirectBoot(
                Default::default(),
            )),
            serial_config: Some(vmservice::SerialConfig {
                ports: [1, 0]
                    .map(|port| vmservice::serial_config::Config {
                        port,
                        ..Default::default()
                    })
                    .into(),
            }),
            ..Default::default()
        }
    }

    fn item_names(error: &MigrationError) -> Vec<&str> {
        error.items.iter().map(|item| item.name.as_str()).collect()
    }

    #[test]
    fn each_unsupported_setting_is_reported() {
        type Change = fn(&mut vmservice::VmConfig);
        fn devices(config: &mut vmservice::VmConfig) -> &mut vmservice::DevicesConfig {
            config.devices_config.get_or_insert_default()
        }
        fn vmgs(source: vmservice::file_disk::Source) -> vmservice::VmgsConfig {
            let file = vmservice::FileDisk {
                source: Some(source),
                ..Default::default()
            };
            vmservice::VmgsConfig {
                backend: Some(vmservice::DiskBackend {
                    kind: Some(vmservice::disk_backend::Kind::File(file)),
                }),
                ..Default::default()
            }
        }
        let changes: &[(&str, Change)] = &[
            ("boot_config", |c| c.boot_config = None),
            ("memory_config", |c| c.memory_config = None),
            ("memory_config.backing_file_path", |c| {
                let memory = c.memory_config.as_mut().unwrap();
                memory.backing_file_path = Some("file".into());
            }),
            ("numa_config", |c| c.numa_config = Some(Default::default())),
            ("devices_config.vpmem_disks", |c| {
                devices(c).vpmem_disks.push(Default::default());
            }),
            ("net/user-mode", |c| {
                devices(c).nic_config.push(vmservice::NicConfig {
                    nic_id: "user-mode".into(),
                    backend: Some(vmservice::nic_config::Backend::Consomme(Default::default())),
                    ..Default::default()
                });
            }),
            ("devices_config.windows_device", |c| {
                devices(c).windows_device.push(Default::default());
            }),
            ("devices_config.virtiofs_config", |c| {
                devices(c).virtiofs_config.push(Default::default());
            }),
            ("devices_config.virtio_consoles", |c| {
                devices(c).virtio_consoles.push(Default::default());
            }),
            ("hvsocket_config", |c| {
                c.hvsocket_config = Some(Default::default());
            }),
            ("pcie.generic_initiators", |c| {
                let pcie = c.pcie.get_or_insert_default();
                pcie.generic_initiators.push(Default::default());
            }),
            ("iommufds", |c| c.iommufds.push(Default::default())),
            ("isolation_config", |c| {
                use vmservice::isolation_config::IsolationType;
                c.isolation_config = Some(vmservice::IsolationConfig {
                    isolation_type: Some(IsolationType::Snp(Default::default())),
                });
            }),
            ("nested_virt", |c| c.nested_virt = true),
            ("vmgs.backend", |c| c.vmgs = Some(Default::default())),
            ("vmgs.backend", |c| {
                let source = vmservice::file_disk::Source::ResourceName("name".into());
                c.vmgs = Some(vmgs(source));
            }),
            ("vmgs.provision_condition", |c| {
                let source = vmservice::file_disk::Source::Path("file".into());
                c.vmgs = Some(vmservice::VmgsConfig {
                    provision_condition: 100,
                    ..vmgs(source)
                });
            }),
        ];
        if check_supported().is_err() {
            return;
        }
        for (name, change) in changes {
            let mut config = supported_config();
            change(&mut config);
            let error = vm_settings(&config, Ok("test".into())).unwrap_err();
            assert_eq!(error.reason, Reason::UnsupportedVm, "{name}");
            assert_eq!(item_names(&error), [*name]);
        }
        // All of them are reported together.
        let mut config = supported_config();
        let changes = changes.iter().filter(|(name, _)| *name != "memory_config");
        let mut names = BTreeSet::new();
        for (name, change) in changes {
            change(&mut config);
            names.insert(*name);
        }
        // The last VMGS file has a path.
        names.remove("vmgs.backend");
        let error = vm_settings(&config, Ok("test".into())).unwrap_err();
        assert_eq!(
            item_names(&error).into_iter().collect::<BTreeSet<_>>(),
            names
        );

        let settings = vm_settings(&supported_config(), Ok("test".into())).unwrap();
        assert_eq!(settings.serial_ports, [0, 1]);
        assert_eq!(settings.hypervisor, "test");
        let none = Err(Item::new("hypervisor", "not found"));
        let error = vm_settings(&supported_config(), none).unwrap_err();
        assert_eq!(error.reason, Reason::NotSupported);
    }

    /// Only files that OpenVMM can open again can move.
    #[test]
    fn unsupported_pcie_devices_are_reported() {
        use vmservice::disk_backend::Kind as Backend;
        use vmservice::file_disk::Source;
        use vmservice::virtio_device::Kind;
        let disk = |backend| {
            Kind::Blk(vmservice::VirtioBlk {
                backend: Some(vmservice::DiskBackend {
                    kind: Some(backend),
                }),
                ..Default::default()
            })
        };
        let file = |source| {
            disk(Backend::File(vmservice::FileDisk {
                source: Some(source),
                ..Default::default()
            }))
        };
        let port = |name: &str, kind| {
            let kind = vmservice::pcie_device_kind::Kind::Virtio(vmservice::VirtioDevice {
                kind: Some(kind),
            });
            vmservice::PciePort {
                name: name.into(),
                attached: Some(vmservice::PcieAttachment {
                    kind: Some(vmservice::pcie_attachment::Kind::Device(
                        vmservice::PcieDeviceKind { kind: Some(kind) },
                    )),
                }),
                ..Default::default()
            }
        };
        let topology = vmservice::PcieTopologyConfig {
            root_complexes: vec![vmservice::PcieRootComplex {
                name: "rc".into(),
                iommu: Some(Default::default()),
                root_ports: vec![
                    port("path", file(Source::Path("disk".into()))),
                    port("handle", file(Source::ResourceName("disk".into()))),
                    port("memory", disk(Backend::Memory(Default::default()))),
                    port("other", Kind::Rng(Default::default())),
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let items = unsupported_pcie(&vmservice::VmConfig {
            pcie: Some(topology),
            ..Default::default()
        });
        let mut names = items.iter().map(|i| i.name.as_str()).collect::<Vec<_>>();
        names.sort_unstable();
        assert_eq!(
            names,
            ["pcie.rc.iommu", "pcie/handle", "pcie/memory", "pcie/other"]
        );
    }

    #[test]
    fn status_of_a_call_contains_the_complete_error() {
        let mut error = MigrationError::new(
            Reason::GuestInitiated,
            Some(Role::Source),
            "the guest crashed",
        );
        error.guest_event = Some(GuestEvent::Crash);
        error.omitted_items = 2;
        let error = error.with(Item {
            name: "virtual processor 1".into(),
            error: "triple fault".into(),
            expected: Some("a".into()),
            actual: Some("b".into()),
            os_error: Some(5),
        });
        let status = CallError {
            error,
            phase: Phase::Transfer,
            facts: Facts {
                execution: Execution::Ran,
                worker: WorkerState::Active,
                unresolved: Vec::new(),
            },
        }
        .status();
        assert_eq!(status.code, Code::Aborted as i32);
        assert_eq!(
            status.message,
            "the guest crashed: virtual processor 1: triple fault; and 2 more"
        );
        assert_eq!(
            decode_details(&status),
            vmservice::MigrationError {
                reason: vmservice::MigrationErrorReason::GuestInitiated as i32,
                node: vmservice::MigrationNode::Source as i32,
                phase: Phase::Transfer as i32,
                message: "the guest crashed".into(),
                items: vec![vmservice::MigrationErrorItem {
                    name: "virtual processor 1".into(),
                    error: "triple fault".into(),
                    expected: Some("a".into()),
                    actual: Some("b".into()),
                    os_error: Some(5),
                }],
                omitted_items: 2,
                guest_event: vmservice::MigrationGuestEvent::Crash as i32,
                vm_execution: Execution::Ran as i32,
                worker_state: WorkerState::Active as i32,
                unresolved_resources: Vec::new(),
            }
        );
    }

    fn decode_details(status: &Status) -> vmservice::MigrationError {
        let [detail] = status.details.as_slice() else {
            panic!("unexpected details: {status:?}");
        };
        assert_eq!(
            detail.type_url,
            "type.googleapis.com/vmservice.MigrationError"
        );
        prost::Message::decode(detail.value.as_slice()).unwrap()
    }

    use MigrationEventKind as Event;

    fn update(kind: Event) -> MigrationUpdate {
        MigrationUpdate::Event(MigrationEvent::now(kind))
    }

    fn ended(reason: Reason, node: Option<Role>) -> MigrationUpdate {
        let error = MigrationError::new(reason, node, "failed");
        update(Event::TransferEnded(TransferResult::Ended(error)))
    }

    /// The VM continues on the source.
    fn returned(running: bool) -> MigrationUpdate {
        update(Event::ReturnEnded(ReturnResult::Complete { running }))
    }

    fn succeeded() -> MigrationUpdate {
        update(Event::TransferEnded(TransferResult::Succeeded))
    }

    fn new_attempt(role: Role) -> Attempt {
        Attempt::new("m".into(), role, false, Openings::default())
    }

    fn attempt(role: Role, updates: impl IntoIterator<Item = MigrationUpdate>) -> Attempt {
        let mut attempt = new_attempt(role);
        for update in updates {
            attempt.apply(update);
        }
        attempt
    }

    /// A source that waits for the client.
    fn source_waits(result: MigrationUpdate) -> Attempt {
        attempt(
            Role::Source,
            [
                update(Event::SetupDone),
                update(Event::BlackoutStarted),
                update(Event::OwnershipTransferReady),
                result,
            ],
        )
    }

    fn kinds(attempt: &Attempt) -> Vec<Kind> {
        attempt.events.iter().map(|event| event.kind()).collect()
    }

    fn reason(attempt: &Attempt) -> Option<vmservice::MigrationErrorReason> {
        attempt.status.error.as_ref().map(|error| error.reason())
    }

    /// The error of a completed call.
    fn call_error(reply: mesh::OneshotReceiver<anyhow::Result<()>>) -> MigrationError {
        let result = futures::executor::block_on(reply).unwrap();
        let error = result.unwrap_err();
        error.downcast_ref::<CallError>().unwrap().error.clone()
    }

    #[test]
    fn status_follows_the_events() {
        const BOTH: &[Action] = &[Action::Resume, Action::Stop];
        const RESUME: &[Action] = &[Action::Resume];
        type Steps = Vec<(MigrationUpdate, Phase, &'static [Action], Option<VmChange>)>;
        let running = VmChange::Continues { running: true };
        let source: Steps = vec![
            (update(Event::SetupDone), Phase::Transfer, &[], None),
            (
                update(Event::BlackoutStarted),
                Phase::Blackout,
                &[],
                Some(VmChange::Stopped),
            ),
            (
                update(Event::MemoryTransferStarted),
                Phase::Blackout,
                &[],
                None,
            ),
            (update(Event::Progress), Phase::Blackout, &[], None),
            (
                update(Event::FirstMemoryPassDone),
                Phase::Blackout,
                &[],
                None,
            ),
            (
                update(Event::OwnershipTransferReady),
                Phase::Blackout,
                &[],
                None,
            ),
            (succeeded(), Phase::AwaitingFinalize, BOTH, None),
            (MigrationUpdate::Resuming, Phase::Finalizing, &[], None),
            (
                update(Event::BlackoutEnded {
                    running: true,
                    time: None,
                }),
                Phase::Finalizing,
                &[],
                None,
            ),
            (returned(true), Phase::Finalizing, &[], Some(running)),
            (update(Event::AttemptEnded), Phase::Ended, &[], None),
        ];
        let destination: Steps = vec![
            (update(Event::SetupDone), Phase::Transfer, RESUME, None),
            (
                update(Event::OwnershipTransferReady),
                Phase::Transfer,
                RESUME,
                None,
            ),
            (succeeded(), Phase::AwaitingFinalize, BOTH, None),
            (MigrationUpdate::Resuming, Phase::Finalizing, &[], None),
            (
                update(Event::BlackoutEnded {
                    running: true,
                    time: None,
                }),
                Phase::Finalizing,
                &[],
                Some(running),
            ),
            (update(Event::AttemptEnded), Phase::Ended, &[], None),
        ];
        for (role, steps) in [(Role::Source, source), (Role::Destination, destination)] {
            let mut attempt = new_attempt(role);
            assert_eq!(attempt.phase(), Phase::Setup);
            assert_eq!(
                attempt.status.allowed_actions().collect::<Vec<_>>(),
                match role {
                    Role::Source => &[],
                    Role::Destination => RESUME,
                }
            );
            for (update, phase, actions, change) in steps {
                let text = format!("{role:?} {update:?}");
                assert_eq!(attempt.apply(update), change, "{text}");
                assert_eq!(attempt.phase(), phase, "{text}");
                let allowed = attempt.status.allowed_actions().collect::<Vec<_>>();
                assert_eq!(allowed, actions, "{text}");
            }
            assert_eq!(attempt.status.result(), Outcome::Succeeded);
            assert!(attempt.status.vm_has_run);
            assert!(attempt.status.ownership_transfer_ready);
            assert_eq!(reason(&attempt), None);
            assert_eq!(
                kinds(&attempt)[kinds(&attempt).len() - 3..],
                [Kind::TransferEnded, Kind::BlackoutEnded, Kind::Ended]
            );
            // Each event contains the status directly after it.
            for (index, event) in attempt.events.iter().enumerate() {
                assert_eq!(event.sequence, index as u64 + 1);
                let status = event.status.as_ref().unwrap();
                assert_eq!(status.last_sequence, event.sequence);
            }
            assert_eq!(attempt.events_after(attempt.status.last_sequence), []);
            assert_eq!(attempt.events_after(1).len(), attempt.events.len() - 1);
            assert_eq!(attempt.events_after(u64::MAX), []);
        }
    }

    /// The time of the event does not matter for the order of the events.
    fn update_after(kind: Event, ms: u64) -> MigrationUpdate {
        let time = SystemTime::now() + Duration::from_millis(ms);
        MigrationUpdate::Event(MigrationEvent {
            time: time.into(),
            kind,
        })
    }

    /// The VM can use its memory on the destination, but a part of it is missing.
    fn post_copy(role: Role) -> Attempt {
        let mut updates = vec![
            update(Event::SetupDone),
            update(Event::PostCopyStarted { missing_pages: 100 }),
            update(Event::OwnershipTransferReady),
        ];
        if role == Role::Source {
            updates.insert(1, update(Event::BlackoutStarted));
        }
        attempt(role, updates)
    }

    /// The VM runs on the destination.
    fn blackout_ended(role: Role) -> MigrationUpdate {
        let time = None;
        update(match role {
            Role::Source => Event::PeerBlackoutEnded { time },
            Role::Destination => Event::BlackoutEnded {
                running: true,
                time,
            },
        })
    }

    #[test]
    fn vm_can_run_before_its_memory_is_complete() {
        for role in [Role::Source, Role::Destination] {
            let mut attempt = post_copy(role);
            let mut status = vmservice::MigrationPostCopyStatus {
                initial_missing_pages: 100,
                missing_pages: 100,
                ..Default::default()
            };
            assert_eq!(attempt.status.post_copy, Some(status.clone()));
            assert_ne!(attempt.phase(), Phase::PostCopy);
            attempt.apply(blackout_ended(role));
            assert_eq!(attempt.phase(), Phase::PostCopy);
            assert_eq!(attempt.status.allowed_actions().count(), 0);
            let events = attempt.events.len();
            for (pages, requested) in [(60, 2), (0, 3)] {
                let progress = Event::MissingPages(MissingPages {
                    pages,
                    requested,
                    requested_in_blackout: 1,
                });
                attempt.apply(update_after(progress, 1000));
                status.missing_pages = pages;
                status.requested_pages = requested;
                status.requested_pages_in_blackout = 1;
                let current = attempt.status.post_copy.clone().unwrap();
                assert!((900..60_000).contains(&current.duration_ms));
                status.duration_ms = current.duration_ms;
                assert_eq!(current, status);
            }
            // The client only gets events for a change of the phase.
            assert_eq!(attempt.events.len(), events);
            attempt.apply(succeeded());
            assert_eq!(attempt.phase(), Phase::AwaitingFinalize);
            assert_eq!(attempt.status.result(), Outcome::Succeeded);
            assert_eq!(attempt.status.post_copy, Some(status));
            assert!(kinds(&attempt).contains(&Kind::PostCopyStarted));
        }
        // The last page arrives before the VM runs.
        let mut fast = post_copy(Role::Destination);
        fast.apply(MigrationUpdate::Resuming);
        fast.apply(succeeded());
        fast.apply(blackout_ended(Role::Destination));
        assert_eq!(fast.phase(), Phase::Finalizing);
    }

    /// The nodes have to finish the transfer after the VM runs on the destination.
    #[test]
    fn running_vm_is_not_cancelled() {
        for role in [Role::Source, Role::Destination] {
            let mut attempt = post_copy(role);
            let (send, early) = mesh::oneshot();
            // Only the destination knows whether this is too late.
            assert!(attempt.cancel(send));
            attempt.apply(blackout_ended(role));
            let (send, late) = mesh::oneshot();
            assert!(!attempt.cancel(send));
            for reply in [early, late] {
                let error = call_error(reply);
                assert_eq!(error.reason, Reason::TransferCompleted);
                assert_eq!(error.message, "the VM already runs on the destination");
            }
            assert_eq!(attempt.phase(), Phase::PostCopy);
        }
    }

    /// If a cancellation succeeds on the destination, the client can continue the VM on the
    /// source.
    #[test]
    fn cancellation_does_not_hide_that_the_vm_ran() {
        for ran in [false, true] {
            // The other units still start, so the client does not know that the VM runs.
            let mut destination = post_copy(Role::Destination);
            destination.apply(MigrationUpdate::Resuming);
            destination.apply(MigrationUpdate::ProcessorsCanStart);
            let (send, mut early) = mesh::oneshot();
            assert!(destination.cancel(send));
            destination.apply(ended(Reason::ConnectionLost, None));
            assert!((&mut early).now_or_never().is_none());
            let (send, late) = mesh::oneshot();
            assert!(!destination.cancel(send));
            destination.apply(update(Event::WorkerEnds {
                processors_ran: ran,
            }));
            let item = Item::new("VM worker", "failed");
            destination.apply(MigrationUpdate::WorkerEnded(Some(item)));
            for reply in [early, late] {
                match ran {
                    true => assert_eq!(call_error(reply).reason, Reason::TransferCompleted),
                    false => futures::executor::block_on(reply).unwrap().unwrap(),
                }
            }
        }
    }

    #[test]
    fn lost_vm_cannot_continue_on_the_source() {
        let mut source = post_copy(Role::Source);
        source.apply(blackout_ended(Role::Source));
        source.apply(ended(Reason::PagesLost, None));
        assert_eq!(source.status.result(), Outcome::Failed);
        let actions = source.status.allowed_actions().collect::<Vec<_>>();
        assert_eq!(actions, [Action::Stop]);

        let mut destination = post_copy(Role::Destination);
        let (send, resume) = mesh::oneshot();
        destination.resume(send);
        destination.apply(MigrationUpdate::Resuming);
        destination.apply(blackout_ended(Role::Destination));
        destination.apply(ended(Reason::PagesLost, None));
        assert_eq!(call_error(resume).reason, Reason::PagesLost);
        // The client does not have to wait for the end of the worker.
        destination.check_accepts(Action::Stop).unwrap();
        let end = Event::WorkerEnds {
            processors_ran: true,
        };
        destination.apply(update(end));
        let item = Item::new("VM worker", "failed");
        destination.apply(MigrationUpdate::WorkerEnded(Some(item)));
        assert_eq!(destination.phase(), Phase::Ended);
        assert!(destination.status.vm_has_run);
        let expected = vmservice::MigrationErrorReason::PagesLost;
        assert_eq!(reason(&destination), Some(expected));
    }

    #[test]
    fn status_contains_the_blackout_time() {
        let time = Some(BlackoutTime {
            duration_us: 5,
            uncertainty_us: 1,
        });
        let expected = Some(vmservice::MigrationBlackoutTime {
            duration_us: 5,
            uncertainty_us: 1,
        });
        // The VM runs on the destination.
        let mut source = source_waits(succeeded());
        source.check_accepts(Action::Resume).unwrap();
        assert_eq!(
            source.apply(update(Event::PeerBlackoutEnded { time })),
            None
        );
        assert_eq!(source.status.blackout_time, expected);
        assert!(!source.status.vm_has_run);
        assert_eq!(source.phase(), Phase::AwaitingFinalize);
        assert_eq!(kinds(&source).last(), Some(&Kind::PeerBlackoutEnded));
        // From now on, this node cannot run it.
        source.check_accepts(Action::Resume).unwrap_err();
        source.check_accepts(Action::Stop).unwrap();
        // The VM runs on this node.
        let running = true;
        let ended = update(Event::BlackoutEnded { running, time });
        let destination = attempt(Role::Destination, [succeeded(), ended]);
        assert_eq!(destination.status.blackout_time, expected);
    }

    /// Before the source is ready, it continues by itself. Afterwards, it waits.
    #[test]
    fn failure_of_the_source_depends_on_its_readiness() {
        let before = attempt(
            Role::Source,
            [
                update(Event::SetupDone),
                update(Event::BlackoutStarted),
                update(Event::BlackoutEnded {
                    running: true,
                    time: None,
                }),
                returned(true),
                ended(Reason::ConnectionLost, None),
                update(Event::AttemptEnded),
            ],
        );
        assert_eq!(before.phase(), Phase::Ended);
        assert_eq!(kinds(&before).last(), Some(&Kind::Ended));
        assert!(before.check_accepts(Action::Resume).is_err());

        let after = source_waits(ended(Reason::ConnectionLost, None));
        // The VM cannot continue without its external resources, so the client decides.
        let cannot_return = attempt(
            Role::Source,
            [
                update(Event::SetupDone),
                update(Event::BlackoutStarted),
                update(Event::ReturnEnded(ReturnResult::Retryable(
                    MigrationError::new(Reason::ResourceUnavailable, None, "no access"),
                ))),
                ended(Reason::ConnectionLost, None),
            ],
        );
        assert!(!cannot_return.status.ownership_transfer_ready);
        for attempt in [&after, &cannot_return] {
            assert_eq!(attempt.phase(), Phase::AwaitingFinalize);
            attempt.check_accepts(Action::Resume).unwrap();
            attempt.check_accepts(Action::Stop).unwrap();
        }
        for attempt in [&before, &after, &cannot_return] {
            assert_eq!(attempt.status.result(), Outcome::Failed);
            assert_eq!(
                reason(attempt),
                Some(vmservice::MigrationErrorReason::ConnectionLost)
            );
        }
    }

    #[test]
    fn waiting_resume_fails_with_the_transfer() {
        for (failure, cancelled) in [
            (ended(Reason::SaveFailed, Some(Role::Source)), false),
            (ended(Reason::Cancelled, Some(Role::Destination)), true),
        ] {
            let mut attempt = attempt(Role::Destination, [update(Event::SetupDone)]);
            let (send, resume) = mesh::oneshot();
            attempt.resume(send);
            assert_eq!(attempt.status.pending_action(), Action::Resume);
            // A second one is not accepted.
            let error = attempt.check_accepts(Action::Resume).unwrap_err().error;
            assert_eq!(error.reason, Reason::ActionNotAccepted);
            assert_eq!(
                error.items[0].error,
                "RESUME instead of none, because RESUME is pending"
            );
            let cancel = cancelled.then(|| {
                let (send, cancel) = mesh::oneshot();
                assert!(attempt.cancel(send));
                cancel
            });

            attempt.apply(failure);
            let error = call_error(resume);
            assert_eq!(attempt.status.pending_action(), Action::Unspecified);
            assert!(!attempt.status.vm_has_run);
            if let Some(cancel) = cancel {
                // Only the node on which a client cancelled knows the call.
                assert_eq!(error.reason, Reason::Cancelled);
                assert_eq!(item_names(&error), ["CancelMigration"]);
                assert_eq!(attempt.status.result(), Outcome::Cancelled);
                futures::executor::block_on(cancel).unwrap().unwrap();
            } else {
                assert_eq!(error.reason, Reason::SaveFailed);
                assert_eq!(attempt.status.result(), Outcome::Failed);
            }
        }
    }

    #[test]
    fn cancellation_fails_after_success() {
        let mut attempt = source_waits(succeeded());
        let (send, cancel) = mesh::oneshot();
        assert!(!attempt.cancel(send));
        assert_eq!(call_error(cancel).reason, Reason::TransferCompleted);
    }

    #[test]
    fn failed_resume_can_be_repeated() {
        let mut attempt = source_waits(succeeded());
        let error = MigrationError::new(Reason::ResourceUnavailable, None, "no access");
        for failure in [
            MigrationUpdate::ResumeFailed(error.clone()),
            update(Event::ReturnEnded(ReturnResult::Retryable(error.clone()))),
        ] {
            let (send, resume) = mesh::oneshot();
            attempt.resume(send);
            attempt.apply(MigrationUpdate::Resuming);
            attempt.apply(failure);
            assert_eq!(call_error(resume).reason, error.reason);
            assert_eq!(attempt.phase(), Phase::AwaitingFinalize);
            assert!(!attempt.status.vm_has_run);
            attempt.check_accepts(Action::Resume).unwrap();
        }
    }

    /// Only one report of the worker is the result of RESUME. The blackout time is no proof.
    #[test]
    fn resume_of_the_source_completes_with_its_result() {
        let gone = || MigrationUpdate::WorkerEnded(Some(Item::new("VM worker", "crashed")));
        let blackout_ended = || {
            update(Event::BlackoutEnded {
                running: true,
                time: None,
            })
        };
        let start = |blackout_ended| {
            let mut attempt = source_waits(ended(Reason::ConnectionLost, None));
            let (send, mut resume) = mesh::oneshot();
            attempt.resume(send);
            attempt.apply(MigrationUpdate::Resuming);
            assert_eq!(attempt.apply(blackout_ended), None);
            assert!((&mut resume).now_or_never().is_none());
            (attempt, resume)
        };

        // A later failure changes nothing.
        let (mut attempt, resume) = start(blackout_ended());
        attempt.apply(returned(true));
        futures::executor::block_on(resume).unwrap().unwrap();
        attempt.apply(gone());

        // The worker terminates before it knows the result.
        let (mut attempt, resume) = start(blackout_ended());
        attempt.apply(gone());
        assert_eq!(call_error(resume).reason, Reason::WorkerTerminated);
        assert!(attempt.status.vm_has_run);

        // A unit does not start. The worker ends because of this.
        for processors_ran in [false, true] {
            let (mut attempt, resume) = start(update(Event::Progress));
            let error = MigrationError::new(Reason::Internal, None, "a unit does not start");
            let lost = update(Event::ReturnEnded(ReturnResult::Unusable(error)));
            assert_eq!(attempt.apply(lost), None);
            assert_eq!(call_error(resume).reason, Reason::Internal);
            assert_eq!(attempt.status.allowed_actions().count(), 0);
            assert!(attempt.status.vm_has_run, "nobody knows this yet");
            attempt.apply(update(Event::WorkerEnds { processors_ran }));
            attempt.apply(gone());
            assert_eq!(attempt.phase(), Phase::Ended);
            assert_eq!(attempt.status.vm_has_run, processors_ran);
            // The reason of the attempt stays.
            let expected = vmservice::MigrationErrorReason::ConnectionLost;
            assert_eq!(reason(&attempt), Some(expected));
            let expected = vmservice::MigrationErrorReason::Internal;
            assert_eq!(recovery(&attempt), (Recovery::Unusable, Some(expected), 1));
        }
    }

    /// Returns the state, the reason of the latest failure, and the number of failures.
    fn recovery(attempt: &Attempt) -> (Recovery, Option<vmservice::MigrationErrorReason>, u32) {
        let recovery = attempt.status.recovery.as_ref().unwrap();
        let reason = recovery.error.as_ref().map(|error| error.reason());
        (recovery.state(), reason, recovery.failures)
    }

    /// The client cancels the transfer, but the source cannot open its resources again.
    #[test]
    fn cancellation_fails_if_the_source_cannot_continue() {
        use vmservice::MigrationErrorReason::Cancelled;
        use vmservice::MigrationErrorReason::ResourceUnavailable;
        let retryable = |name: &str| {
            let error = MigrationError::new(Reason::ResourceUnavailable, None, "no access");
            let error = error.with(Item::new(name, "locked"));
            update(Event::ReturnEnded(ReturnResult::Retryable(error)))
        };
        let mut attempt = attempt(Role::Source, [update(Event::SetupDone)]);
        attempt.apply(update(Event::BlackoutStarted));
        let (send, cancel) = mesh::oneshot();
        assert!(attempt.cancel(send));
        attempt.apply(retryable("disk 0"));
        attempt.apply(ended(Reason::Cancelled, Some(Role::Source)));
        assert_eq!(item_names(&call_error(cancel)), ["disk 0"]);
        assert_eq!(attempt.phase(), Phase::AwaitingFinalize);
        let expected = (Recovery::Retryable, Some(ResourceUnavailable), 1);
        assert_eq!(recovery(&attempt), expected);

        for (result, failures) in [(retryable("disk 1"), 2), (returned(true), 2)] {
            let (send, resume) = mesh::oneshot();
            attempt.resume(send);
            attempt.apply(MigrationUpdate::Resuming);
            let succeeds = attempt.apply(result).is_some();
            let (send, cancel) = mesh::oneshot();
            assert!(!attempt.cancel(send));
            let state = if succeeds {
                futures::executor::block_on(resume).unwrap().unwrap();
                futures::executor::block_on(cancel).unwrap().unwrap();
                Recovery::Recovered
            } else {
                assert_eq!(item_names(&call_error(resume)), ["disk 1"]);
                assert_eq!(item_names(&call_error(cancel)), ["disk 1"]);
                Recovery::Retryable
            };
            let expected = (state, Some(ResourceUnavailable), failures);
            assert_eq!(recovery(&attempt), expected);
            assert_eq!(reason(&attempt), Some(Cancelled));
            assert_eq!(attempt.status.result(), Outcome::Cancelled);
        }
    }

    /// The source tries to continue the VM by itself, and loses it.
    #[test]
    fn lost_vm_does_not_wait_for_the_client() {
        let error = MigrationError::new(Reason::Internal, None, "a unit does not start");
        let attempt = attempt(
            Role::Source,
            [
                update(Event::SetupDone),
                update(Event::BlackoutStarted),
                update(Event::ReturnEnded(ReturnResult::Unusable(error))),
                ended(Reason::SaveFailed, None),
            ],
        );
        assert_eq!(attempt.status.allowed_actions().count(), 0);
        let expected = vmservice::MigrationErrorReason::SaveFailed;
        assert_eq!(reason(&attempt), Some(expected));
        let expected = vmservice::MigrationErrorReason::Internal;
        assert_eq!(recovery(&attempt), (Recovery::Unusable, Some(expected), 1));
    }

    /// The worker can terminate in each phase.
    #[test]
    fn end_of_the_worker_ends_the_attempt() {
        use vmservice::MigrationErrorReason::WorkerTerminated;
        let gone = || Some(Item::new("VM worker", "crashed"));

        // During the transfer.
        let mut transfer = attempt(Role::Source, [update(Event::SetupDone)]);
        transfer.apply(MigrationUpdate::WorkerEnded(gone()));
        assert_eq!(transfer.status.result(), Outcome::Failed);
        assert_eq!(reason(&transfer), Some(WorkerTerminated));
        assert_eq!(
            kinds(&transfer),
            [Kind::SetupDone, Kind::TransferEnded, Kind::Ended]
        );

        // The worker of a destination ends after each failure. The error of the
        // transfer stays.
        let mut failed = attempt(Role::Destination, [ended(Reason::SaveFailed, None)]);
        failed.apply(MigrationUpdate::WorkerEnded(gone()));
        assert_eq!(failed.phase(), Phase::Ended);
        assert_eq!(
            reason(&failed),
            Some(vmservice::MigrationErrorReason::SaveFailed)
        );

        // While it waits for the client.
        let mut waiting = source_waits(succeeded());
        waiting.apply(MigrationUpdate::WorkerEnded(gone()));
        assert_eq!(waiting.status.result(), Outcome::Succeeded);
        assert_eq!(reason(&waiting), Some(WorkerTerminated));

        // While it runs the VM on the source. Nobody knows whether the VM ran.
        let mut returning = source_waits(succeeded());
        returning.apply(MigrationUpdate::Resuming);
        returning.apply(MigrationUpdate::WorkerEnded(gone()));
        assert!(returning.status.vm_has_run);
    }

    /// The client must know exactly whether it can continue the VM on the source.
    /// It can ask for the VM before the end of the transfer.
    #[test]
    fn destination_knows_whether_the_vm_ran() {
        let gone = || Some(Item::new("VM worker", "crashed"));
        let ends = |processors_ran| update(Event::WorkerEnds { processors_ran });
        let can_start = || MigrationUpdate::ProcessorsCanStart;
        type Case = (Vec<MigrationUpdate>, Option<Item>, Reason, bool);
        let cases: Vec<Case> = vec![
            // The worker terminates before and after its report.
            (vec![], gone(), Reason::WorkerTerminated, false),
            (vec![succeeded()], gone(), Reason::WorkerTerminated, false),
            (
                vec![succeeded(), can_start()],
                gone(),
                Reason::WorkerTerminated,
                true,
            ),
            // The worker ends by itself, and knows whether the VM ran.
            (
                vec![ended(Reason::SaveFailed, None), ends(false)],
                gone(),
                Reason::SaveFailed,
                false,
            ),
            (
                vec![
                    succeeded(),
                    can_start(),
                    ends(false),
                    MigrationUpdate::ResumeFailed(MigrationError::new(
                        Reason::Internal,
                        None,
                        "a device does not start",
                    )),
                ],
                gone(),
                Reason::Internal,
                false,
            ),
            (
                vec![succeeded(), can_start(), ends(true)],
                None,
                Reason::Cancelled,
                true,
            ),
        ];
        for (index, (updates, item, expected, ran)) in cases.into_iter().enumerate() {
            let mut resuming = attempt(Role::Destination, [update(Event::SetupDone)]);
            let (send, resume) = mesh::oneshot();
            resuming.resume(send);
            resuming.apply(MigrationUpdate::Resuming);
            // The transfer is still in progress.
            assert_eq!(resuming.phase(), Phase::Transfer);
            for update in updates {
                resuming.apply(update);
            }
            if item.is_none() {
                resuming.stop("TeardownVM");
            }
            resuming.apply(MigrationUpdate::WorkerEnded(item));
            assert_eq!(resuming.phase(), Phase::Ended);
            assert_eq!(resuming.status.vm_has_run, ran, "case {index}");
            assert_eq!(call_error(resume).reason, expected, "case {index}");
        }
    }

    /// The client must not confuse "not yet" or "not known" with "never".
    #[test]
    fn execution_is_never_only_missing() {
        use Execution::*;
        let gone = || MigrationUpdate::WorkerEnded(Some(Item::new("VM worker", "crashed")));
        let hangs = || {
            let error = MigrationError::new(Reason::WorkerNotStopped, None, "did not stop");
            MigrationUpdate::StopFailed(error)
        };
        let ends = |processors_ran| update(Event::WorkerEnds { processors_ran });
        let can_start = || MigrationUpdate::ProcessorsCanStart;
        let runs = |running| {
            update(Event::BlackoutEnded {
                running,
                time: None,
            })
        };
        let failed = || ended(Reason::SaveFailed, None);
        let stops = || update(Event::BlackoutStarted);
        let ready = || update(Event::OwnershipTransferReady);
        let retryable = || {
            let error = MigrationError::new(Reason::ResourceUnavailable, None, "no access");
            update(Event::ReturnEnded(ReturnResult::Retryable(error)))
        };
        type Case = (Role, Vec<MigrationUpdate>, Execution, WorkerState);
        let cases: Vec<Case> = vec![
            // Not yet.
            (Role::Destination, vec![], MayStart, WorkerState::Active),
            (
                Role::Destination,
                vec![succeeded()],
                MayStart,
                WorkerState::Active,
            ),
            // Also if nobody knows what a hung worker does.
            (
                Role::Destination,
                vec![hangs()],
                MayStart,
                WorkerState::Unknown,
            ),
            // The worker has stopped the VM.
            (
                Role::Destination,
                vec![failed()],
                NeverRan,
                WorkerState::Stopping,
            ),
            (
                Role::Destination,
                vec![succeeded(), can_start(), ends(false)],
                NeverRan,
                WorkerState::Stopping,
            ),
            // It terminates before and after it asks for permission.
            (
                Role::Destination,
                vec![succeeded(), gone()],
                NeverRan,
                WorkerState::Stopped,
            ),
            (
                Role::Destination,
                vec![succeeded(), can_start()],
                Unknown,
                WorkerState::Active,
            ),
            (
                Role::Destination,
                vec![succeeded(), can_start(), gone()],
                Unknown,
                WorkerState::Stopped,
            ),
            // The VM is lost after it ran.
            (
                Role::Destination,
                vec![can_start(), runs(true), ended(Reason::PagesLost, None)],
                Ran,
                WorkerState::Stopping,
            ),
            (
                Role::Destination,
                vec![can_start(), runs(true), hangs()],
                Ran,
                WorkerState::Unknown,
            ),
            // A paused VM can run later.
            (
                Role::Destination,
                vec![succeeded(), runs(false), update(Event::AttemptEnded)],
                MayStart,
                WorkerState::Active,
            ),
            // The VM did not stop.
            (Role::Source, vec![], Unspecified, WorkerState::Active),
            // Until the ownership transfer, the source continues the VM by itself.
            (Role::Source, vec![stops()], MayStart, WorkerState::Active),
            (
                Role::Source,
                vec![stops(), gone()],
                Unknown,
                WorkerState::Stopped,
            ),
            (
                Role::Source,
                vec![stops(), ready(), failed(), gone()],
                NeverRan,
                WorkerState::Stopped,
            ),
            (
                Role::Source,
                vec![stops(), retryable(), failed(), gone()],
                NeverRan,
                WorkerState::Stopped,
            ),
            (
                Role::Source,
                vec![
                    stops(),
                    ready(),
                    failed(),
                    MigrationUpdate::Resuming,
                    gone(),
                ],
                Unknown,
                WorkerState::Stopped,
            ),
        ];
        for (index, (role, updates, execution, worker)) in cases.into_iter().enumerate() {
            let attempt = attempt(role, updates);
            let status = attempt.status();
            assert_eq!(status.vm_execution(), execution, "case {index}");
            assert_eq!(status.worker_state(), worker, "case {index}");
            let has_run = matches!(execution, Ran | Unknown);
            assert_eq!(status.vm_has_run, has_run, "case {index}");
            // A failed call contains the same.
            let error = attempt.call_error(no_vm());
            let error = decode_details(&error.status());
            assert_eq!(error.vm_execution(), execution, "case {index}");
            assert_eq!(error.worker_state(), worker, "case {index}");
            // The status contains newer values than its error.
            if let Some(error) = status.error {
                assert_eq!(error.vm_execution(), Unspecified);
            }
        }
    }

    /// This process can still open a disk after its worker is gone.
    #[test]
    fn late_opening_is_not_hidden() {
        let openings = Openings::default();
        let mut attempt = Attempt::new("m".into(), Role::Destination, false, openings.clone());
        let mut opening = Some(openings.start_for_test("scsi0/1"));
        attempt.apply(update(Event::SetupDone));
        let gone = MigrationUpdate::WorkerEnded(Some(Item::new("VM worker", "crashed")));
        attempt.apply(gone);
        for released in [false, true] {
            if released {
                opening.take();
            }
            let unresolved = match released {
                true => vec![],
                false => vec![vmservice::MigrationUnresolvedResource {
                    node: vmservice::MigrationNode::Destination as i32,
                    name: "scsi0/1".into(),
                    state: ApiResourceState::Acquiring as i32,
                }],
            };
            assert_eq!(attempt.status().unresolved_resources, unresolved);
            assert_eq!(attempt.status().vm_execution(), Execution::NeverRan);
            let (send, cancel) = mesh::oneshot();
            assert!(!attempt.cancel(send));
            let result = futures::executor::block_on(cancel).unwrap();
            assert_eq!(result.is_ok(), released);
            assert_eq!(attempt.check_released().is_ok(), released);
            if let Err(error) = result {
                let error = error.downcast_ref::<CallError>().unwrap();
                assert_eq!(error.error.reason, Reason::ReleaseFailed);
                assert_eq!(item_names(&error.error), ["scsi0/1"]);
                let details = decode_details(&error.status());
                assert_eq!(details.unresolved_resources, unresolved);
            }
        }
    }

    /// The destination cannot close a disk after a failure.
    #[test]
    fn incomplete_cleanup_is_not_hidden() {
        let resource = |name: &str, state| UnresolvedResource {
            name: name.into(),
            state,
        };
        let not_closed = Event::NotClosed(vec![
            resource("disk 0", ResourceState::Closing),
            resource("disk 1", ResourceState::InUse),
        ]);
        let states = |attempt: &Attempt| {
            let resources = attempt.status().unresolved_resources;
            let states = resources.iter().map(|r| (r.name.clone(), r.state()));
            states.collect::<Vec<_>>()
        };
        let expected = |states: [ApiResourceState; 2]| {
            let names = ["disk 0".to_string(), "disk 1".to_string()];
            names.into_iter().zip(states).collect::<Vec<_>>()
        };
        for cancelled in [false, true] {
            let mut attempt = attempt(Role::Destination, [update(Event::SetupDone)]);
            let (send, reply) = mesh::oneshot();
            if cancelled {
                assert!(attempt.cancel(send));
            } else {
                attempt.resume(send);
                attempt.apply(MigrationUpdate::Resuming);
            }
            attempt.apply(update(not_closed.clone()));
            attempt.apply(ended(Reason::SaveFailed, None));
            let expected_states = [ApiResourceState::Closing, ApiResourceState::InUse];
            assert_eq!(states(&attempt), expected(expected_states));
            let error = futures::executor::block_on(reply).unwrap().unwrap_err();
            let error = error.downcast_ref::<CallError>().unwrap();
            assert_eq!(
                error.error.reason,
                match cancelled {
                    true => Reason::ReleaseFailed,
                    false => Reason::SaveFailed,
                }
            );
            let details = decode_details(&error.status());
            assert_eq!(details.unresolved_resources.len(), 2);
            assert_eq!(details.vm_execution(), Execution::NeverRan);

            // The end of the worker is no proof, but the end of its process is.
            attempt.apply(MigrationUpdate::WorkerEnded(None));
            let unknown = [ApiResourceState::Unknown; 2];
            assert_eq!(states(&attempt), expected(unknown));
            attempt.check_released().unwrap_err();
            attempt.apply(MigrationUpdate::ProcessEnded);
            assert_eq!(states(&attempt), []);
            attempt.check_released().unwrap();
            let expected = vmservice::MigrationErrorReason::SaveFailed;
            assert_eq!(reason(&attempt), Some(expected));
        }
    }

    /// The client stops the VM directly after it could not run.
    #[test]
    fn failed_resume_keeps_its_error() {
        let mut attempt = attempt(Role::Destination, [succeeded()]);
        let (send, resume) = mesh::oneshot();
        attempt.resume(send);
        attempt.apply(MigrationUpdate::Resuming);
        let error = MigrationError::new(Reason::RestoreFailed, None, "invalid")
            .with(Item::new("ioapic", "unknown mode"));
        attempt.apply(MigrationUpdate::ResumeFailed(error));
        assert_eq!(item_names(&call_error(resume)), ["ioapic"]);
        attempt.stop("FinalizeMigration");
        assert!(!attempt.vm_is_gone());
        let item = Item::new("VM worker", "restore failed");
        attempt.apply(MigrationUpdate::WorkerEnded(Some(item)));
        assert!(attempt.vm_is_gone());
        assert_eq!(attempt.phase(), Phase::Ended);
        assert!(!attempt.status.vm_has_run);
        assert_eq!(
            reason(&attempt),
            Some(vmservice::MigrationErrorReason::RestoreFailed)
        );
    }

    /// The older error stays the reason of the attempt.
    #[test]
    fn end_of_a_waiting_source_is_visible() {
        let mut attempt = source_waits(ended(Reason::ConnectionLost, None));
        let item = Item::new("VM worker", "crashed");
        attempt.apply(MigrationUpdate::WorkerEnded(Some(item)));
        assert_eq!(attempt.status.result(), Outcome::Failed);
        let expected = vmservice::MigrationErrorReason::ConnectionLost;
        assert_eq!(reason(&attempt), Some(expected));
        let expected = vmservice::MigrationErrorReason::WorkerTerminated;
        assert_eq!(recovery(&attempt), (Recovery::Unusable, Some(expected), 0));
    }

    #[test]
    fn hung_worker_completes_all_calls() {
        let error = || MigrationError::new(Reason::WorkerNotStopped, None, "did not stop");
        let mut attempt = attempt(Role::Destination, [update(Event::SetupDone)]);
        let (send, resume) = mesh::oneshot();
        attempt.resume(send);
        let (send, cancel) = mesh::oneshot();
        assert!(attempt.cancel(send));
        attempt.stop("Quit");
        attempt.apply(MigrationUpdate::StopFailed(error()));
        // The worker still exists, so a cancellation must not be a proof.
        for reply in [resume, cancel] {
            assert_eq!(call_error(reply).reason, Reason::WorkerNotStopped);
        }
        assert_eq!(kinds(&attempt).last(), Some(&Kind::Ended));
        assert_eq!(attempt.status.result(), Outcome::Failed);
        let (send, cancel) = mesh::oneshot();
        assert!(!attempt.cancel(send));
        assert_eq!(call_error(cancel).reason, Reason::WorkerNotStopped);

        // Also after the end of the attempt.
        let mut moved = source_waits(succeeded());
        moved.apply(MigrationUpdate::Resuming);
        moved.apply(update(Event::BlackoutEnded {
            running: false,
            time: None,
        }));
        moved.apply(returned(false));
        moved.check_stopped().unwrap();
        // The VM was paused, and runs later.
        assert!(!moved.status.vm_has_run);
        moved.vm_resumed();
        assert!(moved.status.vm_has_run);
        moved.apply(MigrationUpdate::StopFailed(error()));
        moved.check_stopped().unwrap_err();
    }

    #[async_test]
    async fn number_of_waiting_calls_is_limited() {
        let attempt = Arc::new(Mutex::new(new_attempt(Role::Source)));
        let wait = |after_sequence, max_wait_ms| {
            let request = vmservice::WaitMigrationEventsRequest {
                migration_id: "m".into(),
                after_sequence,
                max_wait_ms,
            };
            wait_events(attempt.clone(), &request, mesh::CancelContext::new())
        };
        // Calls that end without an event leave nothing behind.
        for _ in 0..3 {
            let calls = (0..MAX_WAITERS).map(|_| wait(0, 1).unwrap());
            for response in futures::future::join_all(calls).await {
                assert!(response.unwrap().events.is_empty());
            }
            assert!(attempt.lock().waiters.is_empty());
        }

        let calls = (0..MAX_WAITERS)
            .map(|_| wait(0, 60_000).unwrap())
            .collect::<Vec<_>>();
        let error = wait(0, 60_000).err().unwrap();
        let error = error.downcast_ref::<CallError>().unwrap();
        assert_eq!(error.error.reason, Reason::TooManyWaiters);
        // A call that does not wait is always possible.
        wait(0, 0).unwrap().await.unwrap();
        attempt.lock().apply(update(Event::SetupDone));
        for response in futures::future::join_all(calls).await {
            let events = response.unwrap().events;
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kind(), Kind::SetupDone);
        }
        // An event that exists already is returned immediately.
        assert_eq!(wait(0, 60_000).unwrap().await.unwrap().events.len(), 1);
    }

    /// The RPC server, with a controller that the test plays.
    struct Server {
        client: mesh_rpc::Client,
        registry: ResourceRegistry,
        requests: mesh::Receiver<VmControllerRpc>,
        updates: mesh::Sender<VmControllerEvent>,
        /// The requests to the SCSI controller of the VM.
        scsi: mesh::Receiver<storvsp_resources::ScsiControllerRequest>,
        /// The other requests to the worker.
        vm_requests: mesh::Receiver<openvmm_defs::rpc::VmRpc>,
        settings: host_resources::HostSettings,
        task: Task<()>,
        _worker: mesh::Sender<mesh_worker::WorkerRpc<()>>,
        _dir: tempfile::TempDir,
    }

    impl Server {
        fn new(driver: &DefaultDriver, is_destination: bool) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("rpc.sock");
            let listener = unix_socket::UnixListener::bind(&path).unwrap();
            let (controller, requests) = mesh::channel();
            let (updates, events) = mesh::channel();
            let (worker, worker_recv) = mesh::channel();
            let mut service = crate::ttrpc::tests::service(driver.clone(), None);
            service.vm_controller = Some(controller);
            service.vm_controller_events = Some(events);
            service.is_destination = is_destination;
            let hypervisor = Ok("test".into());
            let settings = host_resources::HostSettings::default();
            let config = vmservice::VmConfig {
                serial_config: None,
                ..supported_config()
            };
            service.current_vm = CurrentVm::new(config, hypervisor, settings.clone());
            let (scsi_rpc, scsi) = mesh::channel();
            let (worker_rpc, vm_requests) = mesh::channel();
            let vm = Arc::get_mut(service.vm.as_mut().unwrap()).unwrap();
            vm.scsi_rpc = Some(scsi_rpc);
            vm.worker_rpc = worker_rpc;
            let registry = service.registry.clone();
            let task = driver.spawn("service", async move {
                service.run(listener, worker_recv).await.unwrap();
            });
            let dialer = mesh_rpc::client::UnixDialier::new(driver.clone(), path);
            Self {
                client: mesh_rpc::Client::new(driver, dialer),
                registry,
                requests,
                updates,
                scsi,
                vm_requests,
                settings,
                task,
                _worker: worker,
                _dir: dir,
            }
        }

        fn update(&self, update: MigrationUpdate) {
            self.updates.send(VmControllerEvent::Migration(update));
        }

        /// A valid request that names the socket "a".
        fn request(&self, role: Role) -> vmservice::StartMigrationRequest {
            use vmservice::start_migration_request::Role as Options;
            vmservice::StartMigrationRequest {
                migration_id: "m".into(),
                role: Some(match role {
                    Role::Source => Options::Source(Default::default()),
                    Role::Destination => Options::Destination(Default::default()),
                }),
                transport: Some(vmservice::MigrationTransport {
                    backend: Some(vmservice::migration_transport::Backend::Tcp(
                        vmservice::TcpMigrationConnections {
                            token: vec![1; 16],
                            socket_names: vec!["a".into()],
                            ..Default::default()
                        },
                    )),
                    compression: None,
                }),
                timeouts: None,
            }
        }

        fn start(&self, request: vmservice::StartMigrationRequest) -> mesh_rpc::client::Call<()> {
            self.client
                .call()
                .start(vmservice::Vm::StartMigration, request)
        }

        /// Starts an attempt. Returns the other ends of its connections.
        async fn start_valid(&mut self, role: Role) -> std::net::TcpStream {
            let request = self.request(role);
            self.start_accepted(request, role).await.1
        }

        /// Starts an attempt that the VM accepts. Returns the internal request,
        /// and the other ends of its connections.
        async fn start_accepted(
            &mut self,
            request: vmservice::StartMigrationRequest,
            role: Role,
        ) -> (StartMigration, std::net::TcpStream) {
            let (socket, peer) = connection();
            self.registry.register("a".into(), socket.into()).unwrap();
            let call = self.start(request);
            let Some(VmControllerRpc::StartMigration(rpc)) = self.requests.next().await else {
                panic!("unexpected request");
            };
            let (request, rpc) = rpc.split();
            assert_eq!(request.migration_id, "m");
            assert_eq!(request.role, role);
            rpc.complete(Ok(()));
            call.await.unwrap();
            (*request, peer)
        }

        fn finalize(&self, action: Action) -> mesh_rpc::client::Call<()> {
            self.client.call().start(
                vmservice::Vm::FinalizeMigration,
                vmservice::FinalizeMigrationRequest {
                    migration_id: "m".into(),
                    action: action as i32,
                },
            )
        }

        async fn status(&self) -> vmservice::MigrationStatus {
            let request = vmservice::GetMigrationStatusRequest {
                migration_id: "m".into(),
            };
            let call = self.client.call();
            let status = call.start(vmservice::Vm::GetMigrationStatus, request);
            status.await.unwrap()
        }

        async fn vm_state(&self) -> vmservice::VmState {
            let request = vmservice::PropertiesVmRequest::default();
            let call = self.client.call();
            let properties = call.start(vmservice::Vm::PropertiesVm, request);
            properties.await.unwrap().state()
        }

        /// Waits for the request to stop the VM.
        async fn expect_quit(&mut self) {
            loop {
                match self.requests.next().await {
                    Some(VmControllerRpc::Quit) => break,
                    Some(_) => {}
                    None => panic!("the controller must not end"),
                }
            }
        }
    }

    fn connection() -> (Passed, std::net::TcpStream) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        (Passed(listener.accept().unwrap().0.into()), peer)
    }

    /// A socket that a client passes to the server.
    struct Passed(socket2::Socket);

    impl From<Passed> for PassedResource {
        fn from(Passed(socket): Passed) -> Self {
            cfg_select! {
                unix => socket.into(),
                // Like the server, which duplicates each handle that it gets.
                windows => pal::windows::duplicate_raw_handle(
                    std::os::windows::io::AsRawSocket::as_raw_socket(&socket) as _,
                )
                .unwrap(),
            }
        }
    }

    /// Checks the code, the reason, and the items of a failed call.
    fn check_failed<T: std::fmt::Debug>(
        result: Result<T, Status>,
        code: Code,
        reason: vmservice::MigrationErrorReason,
        items: &[&str],
    ) {
        let status = result.unwrap_err();
        assert_eq!(status.code, code as i32, "{status:?}");
        let error = decode_details(&status);
        assert_eq!(error.reason(), reason, "{error:?}");
        let names = error.items.iter().map(|item| item.name.as_str());
        assert!(names.eq(items.iter().copied()), "{error:?}");
        assert!(status.message.starts_with(&error.message), "{status:?}");
    }

    #[async_test]
    async fn quit_completes_all_waiting_calls(driver: DefaultDriver) {
        let mut server = Server::new(&driver, true);
        let _peer = server.start_valid(Role::Destination).await;
        let resume = server.finalize(Action::Resume);
        let request = server.requests.next().await;
        assert!(matches!(request, Some(VmControllerRpc::ResumeMigratedVm)));
        let events = server.client.call().start(
            vmservice::Vm::WaitMigrationEvents,
            vmservice::WaitMigrationEventsRequest {
                migration_id: "m".into(),
                after_sequence: 0,
                max_wait_ms: 60_000,
            },
        );
        let quit = server.client.call().start(vmservice::Vm::Quit, ());
        server.expect_quit().await;
        server.update(MigrationUpdate::WorkerEnded(None));
        drop(server.updates);

        check_failed(
            resume.await,
            Code::Cancelled,
            vmservice::MigrationErrorReason::Cancelled,
            &["Quit"],
        );
        let events = events.await.unwrap().events;
        assert_eq!(events[0].kind(), Kind::TransferEnded);
        quit.await.unwrap();
        server.task.await;
    }

    /// The destination needs the memory of the source until the end of the transfer.
    /// The worker decides whether the VM can be removed. The status can be too old for this.
    #[async_test]
    async fn source_keeps_the_vm_while_pages_are_missing(driver: DefaultDriver) {
        let mut server = Server::new(&driver, false);
        let mut request = server.request(Role::Source);
        let Some(vmservice::start_migration_request::Role::Source(options)) = &mut request.role
        else {
            unreachable!()
        };
        options.readiness = Some(vmservice::MigrationReadinessPolicy {
            not_ready_action: vmservice::MigrationNotReadyAction::PostCopy as i32,
            ..Default::default()
        });
        let _peer = server.start_accepted(request, Role::Source).await;
        // The worker is always ahead of the status.
        for event in [None, Some(Event::BlackoutStarted)] {
            if let Some(event) = event {
                server.update(update(event));
            }
            let teardown = server.client.call().start(vmservice::Vm::TeardownVm, ());
            let Some(VmControllerRpc::PrepareTeardown(rpc)) = server.requests.next().await else {
                panic!("unexpected request");
            };
            let error = MigrationError::new(Reason::ActionNotAccepted, None, "still needed");
            rpc.complete(Err(error.with(Item::new("TeardownVM", "later"))));
            check_failed(
                teardown.await,
                Code::FailedPrecondition,
                vmservice::MigrationErrorReason::ActionNotAccepted,
                &["TeardownVM"],
            );
        }
        assert!(server.requests.try_recv().is_err());
        assert_eq!(server.status().await.pending_action(), Action::Unspecified);
        // After the end of the transfer, nobody needs the VM.
        server.update(succeeded());
        while server.status().await.phase() != Phase::AwaitingFinalize {}
        let teardown = server.client.call().start(vmservice::Vm::TeardownVm, ());
        server.expect_quit().await;
        server.update(MigrationUpdate::WorkerEnded(None));
        server.updates = mesh::channel().0;
        teardown.await.unwrap();
    }

    #[async_test]
    async fn stop_completes_all_waiting_calls(driver: DefaultDriver) {
        let mut server = Server::new(&driver, false);
        let _peer = server.start_valid(Role::Source).await;
        for event in [Event::BlackoutStarted, Event::OwnershipTransferReady] {
            server.update(update(event));
        }
        server.update(succeeded());
        while server.status().await.phase() != Phase::AwaitingFinalize {}
        assert_eq!(server.vm_state().await, vmservice::VmState::Paused);

        let wait_vm = server.client.call().start(vmservice::Vm::WaitVm, ());
        let stop = server.finalize(Action::Stop);
        server.expect_quit().await;
        // The service is responsive while the VM stops.
        let status = server.status().await;
        assert_eq!(status.phase(), Phase::Finalizing);
        assert_eq!(status.pending_action(), Action::Stop);
        let create = server.client.call().start(
            vmservice::Vm::CreateVm,
            vmservice::CreateVmRequest {
                config: Some(supported_config()),
                ..Default::default()
            },
        );
        check_failed(
            create.await,
            Code::FailedPrecondition,
            vmservice::MigrationErrorReason::StopPending,
            &[],
        );
        server.update(MigrationUpdate::WorkerEnded(None));
        // The controller ends.
        server.updates = mesh::channel().0;

        stop.await.unwrap();
        assert!(wait_vm.await.unwrap_err().message.contains("VM torn down"));
        assert_eq!(server.vm_state().await, vmservice::VmState::Uninitialized);
        // The status stays available, and the action has no effect any more.
        assert_eq!(server.status().await.phase(), Phase::Ended);
        server.finalize(Action::Stop).await.unwrap();
    }

    #[async_test]
    async fn teardown_joins_a_pending_stop(driver: DefaultDriver) {
        let mut service = crate::ttrpc::tests::service(driver, None);
        let (controller, mut requests) = mesh::channel();
        let (updates, events) = mesh::channel();
        service.vm_controller = Some(controller);
        service.vm_controller_events = Some(events);
        service.attempt = Some(Arc::new(Mutex::new(source_waits(succeeded()))));
        let ctx = mesh::CancelContext::new;

        let request = vmservice::FinalizeMigrationRequest {
            migration_id: "m".into(),
            action: Action::Stop as i32,
        };
        let (send, stop) = mesh::oneshot();
        let stop_request = vmservice::Vm::FinalizeMigration(request, send);
        service.handle(ctx(), stop_request).await;
        assert!(matches!(requests.try_recv(), Ok(VmControllerRpc::Quit)));

        let ended = MigrationUpdate::WorkerEnded(None);
        updates.send(VmControllerEvent::Migration(ended));
        drop(updates);
        let (send, teardown) = mesh::oneshot();
        service
            .handle(ctx(), vmservice::Vm::TeardownVm((), send))
            .await;
        teardown.await.unwrap().unwrap();
        stop.await.unwrap().unwrap();
        // There is no VM any more.
        let (send, teardown) = mesh::oneshot();
        service
            .handle(ctx(), vmservice::Vm::TeardownVm((), send))
            .await;
        teardown.await.unwrap().unwrap_err();
    }

    /// The VM took part in a migration earlier, and its worker hangs now.
    #[async_test]
    async fn teardown_reports_a_hung_worker(driver: DefaultDriver) {
        let mut server = Server::new(&driver, true);
        let _peer = server.start_valid(Role::Destination).await;
        server.update(succeeded());
        while server.status().await.phase() != Phase::AwaitingFinalize {}
        let resume = server.finalize(Action::Resume);
        while !matches!(
            server.requests.next().await,
            Some(VmControllerRpc::ResumeMigratedVm)
        ) {}
        server.update(MigrationUpdate::Resuming);
        server.update(update(Event::BlackoutEnded {
            running: true,
            time: None,
        }));
        server.update(update(Event::AttemptEnded));
        resume.await.unwrap();

        let teardown = server.client.call().start(vmservice::Vm::TeardownVm, ());
        server.expect_quit().await;
        let error = MigrationError::new(Reason::WorkerNotStopped, None, "did not stop")
            .with(Item::new("stop", "not complete after 120s"));
        server.update(MigrationUpdate::StopFailed(error));
        server.updates = mesh::channel().0;
        let reason = vmservice::MigrationErrorReason::WorkerNotStopped;
        check_failed(teardown.await, Code::Internal, reason, &["stop"]);
        let request = vmservice::CreateVmRequest {
            config: Some(supported_config()),
            ..Default::default()
        };
        let create = server.client.call().start(vmservice::Vm::CreateVm, request);
        check_failed(create.await, Code::Internal, reason, &["stop"]);
    }

    /// The file is deleted if the VM never ran here, and only after its process has ended. The
    /// guest can also have stored something before all of its devices were ready.
    #[async_test]
    async fn vmgs_file_disappears_with_a_vm_that_did_not_arrive(driver: DefaultDriver) {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("guest.vmgs");
        let source = vmservice::file_disk::Source::Path(path.to_str().unwrap().into());
        let file = vmservice::disk_backend::Kind::File(vmservice::FileDisk {
            source: Some(source),
            ..Default::default()
        });
        let config = vmservice::VmConfig {
            vmgs: Some(vmservice::VmgsConfig {
                backend: Some(vmservice::DiskBackend { kind: Some(file) }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let can_start = || MigrationUpdate::ProcessorsCanStart;
        let never_ran = Event::WorkerEnds {
            processors_ran: false,
        };
        for (updates, stays) in [
            (vec![], false),
            (vec![can_start()], true),
            (vec![can_start(), update(never_ran)], false),
        ] {
            let mut service = crate::ttrpc::tests::service(driver.clone(), None);
            service.vm = None;
            service.new_vmgs = host_resources::HostResources::new(&config)
                .new_vmgs()
                .unwrap();
            let mut attempt = new_attempt(Role::Destination);
            attempt.apply(MigrationUpdate::Resuming);
            for update in updates {
                attempt.apply(update);
            }
            let failed = Item::new("VM worker", "failed");
            attempt.apply(MigrationUpdate::WorkerEnded(Some(failed)));
            service.attempt = Some(Arc::new(Mutex::new(attempt)));
            let (end, ended) = mesh::oneshot::<()>();
            let process = async move { drop(ended.await) };
            service.controller_task = Some(driver.spawn("controller", process));

            let request = vmservice::FinalizeMigrationRequest {
                migration_id: "m".into(),
                action: Action::Stop as i32,
            };
            let (send, mut stop) = mesh::oneshot();
            let request = vmservice::Vm::FinalizeMigration(request, send);
            service.handle(mesh::CancelContext::new(), request).await;
            assert!((&mut stop).now_or_never().is_none());
            assert!(path.exists());
            end.send(());
            service.finish_stop("the process has ended").await;
            stop.await.unwrap().unwrap();
            assert_eq!(path.exists(), stays);
            if stays {
                std::fs::remove_file(&path).unwrap();
            }
        }
    }

    #[async_test]
    async fn stop_reports_a_hung_worker(driver: DefaultDriver) {
        let mut server = Server::new(&driver, false);
        let _peer = server.start_valid(Role::Source).await;
        server.update(update(Event::OwnershipTransferReady));
        server.update(succeeded());
        while server.status().await.phase() != Phase::AwaitingFinalize {}
        let stop = server.finalize(Action::Stop);
        server.expect_quit().await;
        let error = MigrationError::new(Reason::WorkerNotStopped, None, "did not stop")
            .with(Item::new("stop", "not complete after 120s"));
        server.update(MigrationUpdate::StopFailed(error));
        let create = || {
            server.client.call().start(
                vmservice::Vm::CreateVm,
                vmservice::CreateVmRequest {
                    config: Some(supported_config()),
                    ..Default::default()
                },
            )
        };
        let reason = vmservice::MigrationErrorReason::WorkerNotStopped;
        check_failed(stop.await, Code::Internal, reason, &["stop"]);
        // This process does not accept another VM, and says why.
        check_failed(create().await, Code::Internal, reason, &["stop"]);
        check_failed(
            server.finalize(Action::Stop).await,
            Code::Internal,
            reason,
            &["stop"],
        );
        let status = server.status().await;
        assert_eq!(status.phase(), Phase::Ended);
        assert_eq!(status.error.unwrap().reason(), reason);
    }

    /// The guest can shut down until the VM stops. This ends the attempt.
    #[async_test]
    async fn shutdown_is_rejected_only_while_the_vm_waits(driver: DefaultDriver) {
        use vmservice::MigrationErrorReason as Api;
        let shutdown = |server: &Server| {
            let request = vmservice::ShutdownVmRequest::default();
            let call = server.client.call();
            call.start(vmservice::Vm::ShutdownVm, request)
        };
        let code = Code::FailedPrecondition;
        let mut server = Server::new(&driver, false);
        let _peer = server.start_valid(Role::Source).await;
        // Fails for another reason, because this VM has no device for it.
        let status = shutdown(&server).await.unwrap_err();
        assert!(status.details.is_empty(), "{status:?}");
        server.update(update(Event::OwnershipTransferReady));
        server.update(succeeded());
        while server.status().await.phase() != Phase::AwaitingFinalize {}
        let items = &["migration_id"];
        check_failed(shutdown(&server).await, code, Api::MigrationActive, items);

        let server = Server::new(&driver, true);
        check_failed(shutdown(&server).await, code, Api::WaitingForMigration, &[]);
    }

    #[async_test]
    async fn calls_that_interfere_are_rejected(driver: DefaultDriver) {
        use vmservice::MigrationErrorReason as Api;
        let mut server = Server::new(&driver, true);
        let pause = |server: &Server| server.client.call().start(vmservice::Vm::PauseVm, ());
        let modify = |server: &Server| {
            let request = vmservice::ModifyResourceRequest::default();
            let call = server.client.call();
            call.start(vmservice::Vm::ModifyResource, request)
        };
        let code = Code::FailedPrecondition;
        check_failed(pause(&server).await, code, Api::WaitingForMigration, &[]);
        check_failed(modify(&server).await, code, Api::WaitingForMigration, &[]);
        let _peer = server.start_valid(Role::Destination).await;
        let active = &["migration_id"];
        check_failed(pause(&server).await, code, Api::MigrationActive, active);
        check_failed(modify(&server).await, code, Api::MigrationActive, active);

        // The VM is a normal VM after the migration.
        server.update(succeeded());
        while server.status().await.phase() != Phase::AwaitingFinalize {}
        let resume = server.finalize(Action::Resume);
        let request = server.requests.next().await;
        assert!(matches!(request, Some(VmControllerRpc::ResumeMigratedVm)));
        server.update(MigrationUpdate::Resuming);
        server.update(update(Event::BlackoutEnded {
            running: true,
            time: None,
        }));
        server.update(update(Event::AttemptEnded));
        resume.await.unwrap();
        assert_eq!(server.vm_state().await, vmservice::VmState::Running);
        let status = modify(&server).await.unwrap_err();
        assert!(status.details.is_empty(), "{status:?}");
    }

    /// The configuration must not change during an attempt, and an attempt needs the current one.
    /// Earlier changes do not matter.
    #[async_test]
    async fn changes_and_attempts_exclude_each_other(driver: DefaultDriver) {
        use openvmm_defs::rpc::VmRpc;
        use storvsp_resources::ScsiControllerRequest;
        use vmservice::MigrationErrorReason as Api;
        use vmservice::ModifyType;
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file().set_len(4096).unwrap();
        let path = file.path().to_str().unwrap().to_owned();
        let modify = |server: &Server, kind: ModifyType, lun| {
            let disk = vmservice::ScsiDisk {
                lun,
                host_path: path.clone(),
                ..Default::default()
            };
            let request = vmservice::ModifyResourceRequest {
                r#type: kind as i32,
                resource: Some(vmservice::modify_resource_request::Resource::ScsiDisk(disk)),
            };
            let call = server.client.call();
            call.start(vmservice::Vm::ModifyResource, request)
        };
        let mut server = Server::new(&driver, false);
        let failed = |error: &str| Err(mesh::error::RemoteError::new(anyhow::anyhow!("{error}")));
        let code = Code::FailedPrecondition;

        // The worker rejects the disk, or has it.
        for succeeds in [false, true] {
            let call = modify(&server, ModifyType::Add, 7);
            let Some(ScsiControllerRequest::AddDevice(rpc)) = server.scsi.next().await else {
                panic!("unexpected request");
            };
            let start = server.start(server.request(Role::Source)).await;
            check_failed(start, code, Api::ChangePending, &["ModifyResource"]);
            assert!(server.requests.try_recv().is_err());
            rpc.complete(if succeeds { Ok(()) } else { failed("in use") });
            assert_eq!(call.await.is_ok(), succeeds);
            let expected = succeeds.then_some("scsi0/7");
            assert!(server.settings.names().iter().eq(expected));
        }

        // The status of a removal is not needed to migrate.
        let request = vmservice::RemovePcieDeviceRequest {
            port_name: "p".into(),
            mode: vmservice::PcieRemovalMode::Surprise as i32,
            request_id: guid::Guid::new_random().to_string(),
        };
        let call = server.client.call();
        let call = call.start(vmservice::Vm::RemovePcieDevice, request);
        call.await.unwrap();
        let start = server.start(server.request(Role::Source)).await;
        check_failed(start, code, Api::ChangePending, &["RemovePcieDevice"]);
        let Some(VmRpc::RemovePcieDevice(rpc)) = server.vm_requests.next().await else {
            panic!("unexpected request");
        };
        rpc.complete(failed("no device"));

        // This fails before the worker gets a request, and changes nothing.
        let call = server.client.call();
        let request = vmservice::ModifyResourceRequest::default();
        let call = call.start(vmservice::Vm::ModifyResource, request);
        call.await.unwrap_err();

        let _peer = server.start_valid(Role::Source).await;
        let call = modify(&server, ModifyType::Remove, 7);
        check_failed(call.await, code, Api::MigrationActive, &["migration_id"]);
        assert!(server.scsi.try_recv().is_err());

        // The VM continues on the source, and can change again.
        server.update(returned(true));
        server.update(ended(Reason::ConnectionLost, None));
        server.update(update(Event::AttemptEnded));
        while server.status().await.phase() != Phase::Ended {}
        let call = modify(&server, ModifyType::Remove, 7);
        let Some(ScsiControllerRequest::RemoveDevice(rpc)) = server.scsi.next().await else {
            panic!("unexpected request");
        };
        rpc.complete(Ok(()));
        call.await.unwrap();
        assert!(server.settings.names().is_empty());
        let mut request = server.request(Role::Source);
        request.migration_id = "n".into();
        let (socket, _peer) = connection();
        server.registry.register("a".into(), socket.into()).unwrap();
        let start = server.start(request);
        let Some(VmControllerRpc::StartMigration(rpc)) = server.requests.next().await else {
            panic!("unexpected request");
        };
        rpc.complete(Ok(()));
        start.await.unwrap();
    }

    #[async_test]
    async fn options_have_defaults(driver: DefaultDriver) {
        use vmservice::MigrationDestinationOptions;
        use vmservice::MigrationSourceOptions;
        use vmservice::start_migration_request::Role as Options;
        let source = |verify_memory_checksums| {
            Options::Source(MigrationSourceOptions {
                verify_memory_checksums,
                ..Default::default()
            })
        };
        let destination = |verify_received_pages, allow_post_copy| {
            Options::Destination(MigrationDestinationOptions {
                verify_received_pages,
                allow_post_copy,
            })
        };
        for (options, checksums, pages, post_copy) in [
            (source(false), false, true, false),
            (source(true), true, true, false),
            (destination(None, false), false, true, false),
            (destination(Some(false), true), false, false, true),
            (destination(Some(true), false), false, true, false),
        ] {
            let role = match options {
                Options::Source(_) => Role::Source,
                Options::Destination(_) => Role::Destination,
            };
            let mut server = Server::new(&driver, role == Role::Destination);
            let mut request = server.request(role);
            request.role = Some(options);
            let (request, _peer) = server.start_accepted(request, role).await;
            assert_eq!(request.verify_memory_checksums, checksums);
            assert_eq!(request.verify_received_pages, pages);
            assert_eq!(request.allow_post_copy, post_copy);
        }
    }

    fn tcp(
        request: &mut vmservice::StartMigrationRequest,
    ) -> &mut vmservice::TcpMigrationConnections {
        match request.transport.as_mut().unwrap().backend.as_mut() {
            Some(vmservice::migration_transport::Backend::Tcp(tcp)) => tcp,
            None => unreachable!(),
        }
    }

    #[async_test]
    async fn control_connection_is_dedicated_by_default(driver: DefaultDriver) {
        use vmservice::MigrationControlConnection as Control;
        for (value, expected) in [
            (Control::Unspecified, ControlConnection::Dedicated),
            (Control::Dedicated, ControlConnection::Dedicated),
            (Control::Shared, ControlConnection::Shared),
        ] {
            let mut server = Server::new(&driver, false);
            let mut request = server.request(Role::Source);
            tcp(&mut request).control_connection = value as i32;
            let (request, _peer) = server.start_accepted(request, Role::Source).await;
            assert_eq!(request.control_connection, expected);
        }
    }

    /// Each node selects its own number of threads.
    #[async_test]
    async fn compression_is_off_by_default(driver: DefaultDriver) {
        use vmservice::MigrationCompressionAlgorithm as Algorithm;
        for (role, algorithm, threads, expected) in [
            (Role::Source, None, None, Compression::None),
            (
                Role::Source,
                Some(Algorithm::Unspecified),
                None,
                Compression::None,
            ),
            (
                Role::Destination,
                Some(Algorithm::None),
                None,
                Compression::None,
            ),
            (
                Role::Source,
                Some(Algorithm::Lz4),
                None,
                Compression::Lz4 { threads: 2 },
            ),
            (
                Role::Destination,
                Some(Algorithm::Lz4),
                Some(1),
                Compression::Lz4 { threads: 1 },
            ),
            (
                Role::Source,
                Some(Algorithm::Lz4),
                Some(64),
                Compression::Lz4 { threads: 64 },
            ),
        ] {
            let mut server = Server::new(&driver, role == Role::Destination);
            let mut request = server.request(role);
            request.transport.as_mut().unwrap().compression =
                algorithm.map(|algorithm| vmservice::MigrationCompression {
                    algorithm: algorithm as i32,
                    threads,
                });
            let (request, _peer) = server.start_accepted(request, role).await;
            assert_eq!(request.compression, expected);
        }
    }

    /// The policy of the source has a default for each field.
    #[async_test]
    async fn source_uses_the_policy_of_the_client(driver: DefaultDriver) {
        use vmservice::MigrationNotReadyAction as Action;
        use vmservice::MigrationReadinessPolicy;
        use vmservice::start_migration_request::Role as Options;
        let ms = Duration::from_millis;
        let default = ReadinessPolicy {
            target_transfer: ms(200),
            max_passes: 10,
            not_ready_action: NotReadyAction::StartBlackout,
            max_transfer: None,
            max_post_copy: None,
            force_post_copy: false,
            blackout_warning: ms(8000),
        };
        let all = MigrationReadinessPolicy {
            target_transfer_ms: Some(100),
            max_passes: Some(0),
            not_ready_action: Action::Abort as i32,
            max_transfer_ms: Some(100),
            blackout_warning_ms: Some(50),
            max_post_copy_ms: None,
            force_post_copy: false,
        };
        let expected = ReadinessPolicy {
            target_transfer: ms(100),
            max_passes: 0,
            not_ready_action: NotReadyAction::Abort,
            max_transfer: Some(ms(100)),
            max_post_copy: None,
            force_post_copy: false,
            blackout_warning: ms(50),
        };
        let post_copy = MigrationReadinessPolicy {
            not_ready_action: Action::PostCopy as i32,
            max_post_copy_ms: Some(500),
            force_post_copy: true,
            ..Default::default()
        };
        let with_post_copy = ReadinessPolicy {
            not_ready_action: NotReadyAction::PostCopy,
            max_post_copy: Some(ms(500)),
            force_post_copy: true,
            ..default
        };
        let explicit = MigrationReadinessPolicy {
            not_ready_action: Action::StartBlackout as i32,
            ..Default::default()
        };
        for (readiness, memory_walkers, policy, walkers) in [
            (None, None, default, 4),
            (Some(Default::default()), Some(1), default, 1),
            (Some(explicit), Some(64), default, 64),
            (Some(all), None, expected, 4),
            (Some(post_copy), None, with_post_copy, 4),
        ] {
            let mut server = Server::new(&driver, false);
            let mut request = server.request(Role::Source);
            request.role = Some(Options::Source(vmservice::MigrationSourceOptions {
                readiness,
                memory_walkers,
                ..Default::default()
            }));
            let (request, _peer) = server.start_accepted(request, Role::Source).await;
            assert_eq!(request.readiness, policy);
            assert_eq!(request.memory_walkers, walkers);
        }
    }

    #[async_test]
    async fn invalid_requests_change_nothing(driver: DefaultDriver) {
        use vmservice::MigrationErrorReason as Api;
        type Change = fn(&mut vmservice::StartMigrationRequest);
        let mut server = Server::new(&driver, false);
        let (socket, _peer) = connection();
        server.registry.register("a".into(), socket.into()).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let listener = Passed(listener.into());
        server
            .registry
            .register("listener".into(), listener.into())
            .unwrap();
        fn source(
            request: &mut vmservice::StartMigrationRequest,
        ) -> &mut vmservice::MigrationSourceOptions {
            match request.role.as_mut() {
                Some(vmservice::start_migration_request::Role::Source(source)) => source,
                _ => unreachable!(),
            }
        }
        fn compression(
            request: &mut vmservice::StartMigrationRequest,
            algorithm: vmservice::MigrationCompressionAlgorithm,
            threads: u32,
        ) {
            request.transport.as_mut().unwrap().compression =
                Some(vmservice::MigrationCompression {
                    algorithm: algorithm as i32,
                    threads: Some(threads),
                });
        }
        use vmservice::MigrationCompressionAlgorithm as Algorithm;
        let cases: &[(Change, Api, &[&str])] = &[
            (|r| r.role = None, Api::MissingField, &["role"]),
            (
                |r| {
                    compression(r, Algorithm::Lz4, 0);
                    source(r).memory_walkers = Some(0);
                },
                Api::InvalidValue,
                &["transport.compression.threads", "source.memory_walkers"],
            ),
            (
                |r| compression(r, Algorithm::Lz4, 65),
                Api::InvalidValue,
                &["transport.compression.threads"],
            ),
            (
                // Threads need an algorithm.
                |r| compression(r, Algorithm::Unspecified, 2),
                Api::InvalidValue,
                &["transport.compression.threads"],
            ),
            (
                |r| {
                    source(r).memory_walkers = Some(0);
                    source(r).readiness = Some(vmservice::MigrationReadinessPolicy {
                        target_transfer_ms: Some(0),
                        blackout_warning_ms: Some(0),
                        ..Default::default()
                    });
                },
                Api::InvalidValue,
                &[
                    "source.readiness.target_transfer_ms",
                    "source.readiness.blackout_warning_ms",
                    "source.memory_walkers",
                ],
            ),
            (
                |r| {
                    source(r).memory_walkers = Some(65);
                    source(r).readiness = Some(vmservice::MigrationReadinessPolicy {
                        // The default target is larger.
                        max_transfer_ms: Some(199),
                        // Only for another action.
                        max_post_copy_ms: Some(1000),
                        force_post_copy: true,
                        ..Default::default()
                    });
                },
                Api::InvalidValue,
                &[
                    "source.readiness.max_transfer_ms",
                    "source.readiness.max_post_copy_ms",
                    "source.readiness.force_post_copy",
                    "source.memory_walkers",
                ],
            ),
            (
                |r| {
                    source(r).verify_memory_checksums = true;
                    source(r).readiness = Some(vmservice::MigrationReadinessPolicy {
                        not_ready_action: vmservice::MigrationNotReadyAction::PostCopy as i32,
                        max_passes: Some(0),
                        max_post_copy_ms: Some(0),
                        ..Default::default()
                    });
                },
                Api::InvalidValue,
                &[
                    "source.readiness.max_post_copy_ms",
                    "source.verify_memory_checksums",
                    "source.readiness.max_passes",
                ],
            ),
            (
                |r| r.transport = None,
                Api::MissingField,
                &["transport.backend"],
            ),
            (
                |r| r.migration_id = "x".repeat(MAX_ID_LEN + 1),
                Api::InvalidValue,
                &["migration_id"],
            ),
            (
                |r| {
                    r.migration_id = String::new();
                    r.timeouts = Some(vmservice::MigrationTimeouts {
                        setup_ms: Some(0),
                        peer_ms: Some(0),
                        step_ms: Some(0),
                    });
                    tcp(r).token = vec![1; 15];
                    tcp(r).socket_names = Vec::new();
                },
                Api::InvalidValue,
                &[
                    "migration_id",
                    "timeouts.setup_ms",
                    "timeouts.peer_ms",
                    "timeouts.step_ms",
                    "transport.tcp.token",
                    "transport.tcp.socket_names",
                ],
            ),
            (
                |r| tcp(r).socket_names = vec!["a".into(), "b".into(), "listener".into()],
                Api::SocketNotUsable,
                &["b", "listener"],
            ),
        ];
        for (change, reason, items) in cases {
            let mut request = server.request(Role::Source);
            change(&mut request);
            let result = server.start(request).await;
            check_failed(result, Code::InvalidArgument, *reason, items);
        }
        let mut newer = server.request(Role::Source);
        source(&mut newer).readiness = Some(vmservice::MigrationReadinessPolicy {
            not_ready_action: 1000,
            ..Default::default()
        });
        check_failed(
            server.start(newer).await,
            Code::Unimplemented,
            Api::NotSupported,
            &["source.readiness.not_ready_action"],
        );
        let mut newer = server.request(Role::Source);
        newer.transport.as_mut().unwrap().compression = Some(vmservice::MigrationCompression {
            algorithm: 1000,
            threads: None,
        });
        check_failed(
            server.start(newer).await,
            Code::Unimplemented,
            Api::NotSupported,
            &["transport.compression.algorithm"],
        );
        let mut newer = server.request(Role::Source);
        tcp(&mut newer).control_connection = 1000;
        check_failed(
            server.start(newer).await,
            Code::Unimplemented,
            Api::NotSupported,
            &["transport.tcp.control_connection"],
        );
        check_failed(
            server.start(server.request(Role::Destination)).await,
            Code::FailedPrecondition,
            Api::RoleMismatch,
            &["role"],
        );
        assert!(server.requests.try_recv().is_err());

        // The socket is still registered.
        let call = server.start(server.request(Role::Source));
        let Some(VmControllerRpc::StartMigration(rpc)) = server.requests.next().await else {
            panic!("unexpected request");
        };
        rpc.complete(Ok(()));
        call.await.unwrap();
        check_failed(
            server.start(server.request(Role::Source)).await,
            Code::AlreadyExists,
            Api::MigrationIdInUse,
            &["migration_id"],
        );
        let mut other = server.request(Role::Source);
        other.migration_id = "n".into();
        check_failed(
            server.start(other).await,
            Code::FailedPrecondition,
            Api::MigrationActive,
            &["migration_id"],
        );
        check_failed(
            server.finalize(Action::Unspecified).await,
            Code::InvalidArgument,
            Api::MissingField,
            &["action"],
        );
        check_failed(
            server.finalize(Action::Stop).await,
            Code::FailedPrecondition,
            Api::ActionNotAccepted,
            &["action"],
        );
        let unknown = vmservice::CancelMigrationRequest {
            migration_id: "x".into(),
        };
        let call = server.client.call();
        check_failed(
            call.start(vmservice::Vm::CancelMigration, unknown).await,
            Code::NotFound,
            Api::MigrationIdUnknown,
            &["migration_id"],
        );
    }
}
