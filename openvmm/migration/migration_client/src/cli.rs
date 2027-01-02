// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The commands of the application.

use crate::api::Endpoint;
use crate::api::Timeouts;
use crate::api::Vmm;
use crate::api::describe_error;
use crate::api::random_id;
use crate::workflow;
use crate::workflow::DestinationOptions;
use crate::workflow::SourceOptions;
use anyhow::Context as _;
use clap::Parser;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_tcp::establish::MigrationListener;
use openvmm_ttrpc_vmservice as vmservice;
use pal_async::DefaultDriver;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use vmservice::MigrationControlConnection;
use vmservice::MigrationFinalizeAction;
use vmservice::MigrationNotReadyAction;

/// Migrates a VM between two OpenVMM processes
///
/// Run "destination" on one node, and then "source" on the other one. Both
/// OpenVMM processes must run with the option --rpc.
///
/// The connections between the nodes are neither authenticated nor encrypted.
/// Use this application only in a protected network.
#[derive(Debug, Parser)]
#[clap(after_help = "Exit codes:\n  \
    0  the command succeeded, or the VM moved\n  \
    1  the command failed. \"status\" shows the state of the VM\n  \
    3  the VM did not move, and stays on the source\n  \
    4  an operator must act. The output contains what to do\n  \
    5  the VM is lost. Only possible with \"--not-ready post-copy\"")]
pub struct Cli {
    #[clap(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Create and start a VM that can migrate
    CreateVm {
        #[clap(flatten)]
        endpoint: Endpoint,
        #[clap(flatten)]
        vm: VmOptions,
        /// Do not start the VM
        #[clap(long)]
        paused: bool,
    },
    /// Receive a VM, and run it
    Destination {
        #[clap(flatten)]
        endpoint: Endpoint,
        /// The address for the connections of the source
        #[clap(long, value_name = "ADDRESS:PORT")]
        listen: SocketAddr,
        // The options must be equal to the ones of the source VM, except for the
        // paths of the files and of the serial socket.
        #[clap(flatten)]
        vm: VmOptions,
        #[clap(flatten)]
        tcp: TcpOptions,
        #[clap(flatten)]
        compression: CompressionOptions,
        #[clap(flatten)]
        timeouts: Timeouts,
        /// Do not check that each page of the guest memory arrives
        #[clap(long)]
        no_verify_pages: bool,
        /// Let the source use "--not-ready post-copy". If a node or the connection fails
        /// before all memory has arrived, the VM is lost
        #[clap(long)]
        allow_post_copy: bool,
    },
    /// Move the VM of this node
    Source {
        #[clap(flatten)]
        endpoint: Endpoint,
        /// The address on which the client of the destination listens
        #[clap(long, value_name = "ADDRESS:PORT")]
        connect: SocketAddr,
        /// The number of TCP connections for the migration. By default, the first one
        /// carries only control messages if there are several
        #[clap(long, default_value = "3", value_parser = clap::value_parser!(u32).range(1..=8))]
        connections: u32,
        #[clap(flatten)]
        tcp: TcpOptions,
        #[clap(flatten)]
        compression: CompressionOptions,
        /// Identifies the migration. The default is random
        #[clap(long)]
        id: Option<String>,
        #[clap(flatten)]
        timeouts: Timeouts,
        /// How long to wait for the other client after the transfer, before an
        /// operator must decide
        #[clap(long, value_name = "SECONDS", default_value = "120")]
        outcome_timeout: u64,
        /// Compare checksums of the guest memory. This extends the blackout
        #[clap(long)]
        verify_checksums: bool,
        #[clap(flatten)]
        memory: MemoryOptions,
    },
    /// Show the state of the VM and of its latest migration
    Status {
        #[clap(flatten)]
        endpoint: Endpoint,
    },
    /// Cancel the transfer
    Cancel {
        #[clap(flatten)]
        endpoint: Endpoint,
        /// The migration. The default is the latest one
        #[clap(long)]
        id: Option<String>,
    },
    /// Run or stop the VM after the transfer
    ///
    /// Never resume the VM on the source if it ran on the destination.
    Finalize {
        #[clap(flatten)]
        endpoint: Endpoint,
        /// The migration. The default is the latest one
        #[clap(long)]
        id: Option<String>,
        /// What to do with the VM on this node
        #[clap(long, value_enum)]
        action: Action,
    },
}

/// How this node uses the TCP connections. The other node can have other settings
#[derive(Debug, Clone, clap::Args)]
struct TcpOptions {
    /// How this node uses the first connection for what it sends
    #[clap(long, value_enum, default_value_t = ControlConnection::Dedicated)]
    control_connection: ControlConnection,
    /// Use a receive buffer with a fixed size for each connection, in MiB. By default,
    /// Linux adapts the size
    #[clap(long, value_name = "MIB", value_parser = clap::value_parser!(u32).range(1..=1024))]
    receive_buffer: Option<u32>,
}

#[derive(Debug, Copy, Clone, clap::ValueEnum)]
enum ControlConnection {
    /// Only for control messages, if there are several connections
    Dedicated,
    /// Also for the content of the VM
    Shared,
}

impl TcpOptions {
    fn control_connection(&self) -> MigrationControlConnection {
        match self.control_connection {
            ControlConnection::Dedicated => MigrationControlConnection::Dedicated,
            ControlConnection::Shared => MigrationControlConnection::Shared,
        }
    }

    fn limits(&self) -> TcpStreamLimits {
        let mut limits = TcpStreamLimits::default();
        if let Some(size) = self.receive_buffer {
            limits.receive_buffer = Some(size * 1024 * 1024);
        }
        limits
    }
}

/// Compression of what the nodes send. Both nodes must use the same algorithm
#[derive(Debug, Clone, clap::Args)]
struct CompressionOptions {
    /// Compress with LZ4. Both nodes must use this option
    #[clap(long)]
    compress: bool,
    /// The threads of this node that compress and decompress. The default is the one of
    /// OpenVMM
    #[clap(
        long,
        value_name = "COUNT",
        requires = "compress",
        value_parser = clap::value_parser!(u32).range(1..=64)
    )]
    codec_threads: Option<u32>,
}

impl CompressionOptions {
    fn compression(&self) -> Option<vmservice::MigrationCompression> {
        self.compress.then_some(vmservice::MigrationCompression {
            algorithm: vmservice::MigrationCompressionAlgorithm::Lz4 as i32,
            threads: self.codec_threads,
        })
    }
}

/// How the source sends the memory. The defaults are the ones of OpenVMM
#[derive(Debug, Clone, clap::Args)]
struct MemoryOptions {
    /// Stop the VM when the rest of its memory needs at most this time
    #[clap(long, value_name = "MS")]
    target_ms: Option<u32>,
    /// The largest number of passes over the memory while the VM runs. 0 stops the
    /// VM first
    #[clap(long, value_name = "COUNT")]
    max_passes: Option<u32>,
    /// What happens if the target is not reached after the last pass
    #[clap(long, value_enum)]
    not_ready: Option<NotReady>,
    /// Do not stop the VM if the rest of its memory needs more than this time. With
    /// "--not-ready post-copy", only the part counts that the restore needs
    #[clap(long, value_name = "MS")]
    max_transfer_ms: Option<u32>,
    /// With "--not-ready post-copy": do not stop the VM if memory would be missing on
    /// the destination for more than this time
    #[clap(long, value_name = "MS")]
    max_post_copy_ms: Option<u32>,
    /// With "--not-ready post-copy": always run the VM before all of its memory has
    /// arrived, also if the target is reached, or if this has no advantage
    #[clap(long)]
    force_post_copy: bool,
    /// Write a warning to the log of both nodes if the VM did not run for longer than
    /// this time
    #[clap(long, value_name = "MS")]
    blackout_warning_ms: Option<u32>,
    /// The number of threads that send the memory
    #[clap(long, value_name = "COUNT")]
    memory_walkers: Option<u32>,
}

#[derive(Debug, Copy, Clone, clap::ValueEnum)]
enum NotReady {
    /// Stop the VM anyway
    StartBlackout,
    /// Continue the VM on this node
    Abort,
    /// Run the VM on the destination before all of its memory has arrived. If a node or
    /// the connection fails before that, the VM is lost
    PostCopy,
}

impl MemoryOptions {
    fn policy(&self) -> vmservice::MigrationReadinessPolicy {
        let action = match self.not_ready {
            None => MigrationNotReadyAction::Unspecified,
            Some(NotReady::StartBlackout) => MigrationNotReadyAction::StartBlackout,
            Some(NotReady::Abort) => MigrationNotReadyAction::Abort,
            Some(NotReady::PostCopy) => MigrationNotReadyAction::PostCopy,
        };
        vmservice::MigrationReadinessPolicy {
            target_transfer_ms: self.target_ms,
            max_passes: self.max_passes,
            not_ready_action: action as i32,
            max_transfer_ms: self.max_transfer_ms,
            blackout_warning_ms: self.blackout_warning_ms,
            max_post_copy_ms: self.max_post_copy_ms,
            force_post_copy: self.force_post_copy,
        }
    }
}

#[derive(Debug, Copy, Clone, clap::ValueEnum)]
enum Action {
    /// Run the VM
    Resume,
    /// Stop the VM
    Stop,
}

/// The configuration of the VM
#[derive(Debug, Clone, clap::Args)]
struct VmOptions {
    /// The Linux kernel, an uncompressed image
    #[clap(long, value_name = "FILE")]
    kernel: PathBuf,
    /// The initial RAM disk
    #[clap(long, value_name = "FILE")]
    initrd: PathBuf,
    /// The command line of the kernel
    #[clap(long, default_value = "console=ttyS0 panic=-1")]
    cmdline: String,
    /// The memory size in MiB
    #[clap(long, value_name = "MIB", default_value = "256")]
    memory: u64,
    /// The number of virtual processors
    #[clap(long, value_name = "COUNT", default_value = "1")]
    processors: u32,
    /// The Unix socket of the serial console, which OpenVMM creates. A destination does this
    /// only when the VM starts
    #[clap(long, value_name = "PATH")]
    serial: Option<PathBuf>,
    /// Connect to an existing socket instead, so that the first output is not lost
    #[clap(long, requires = "serial")]
    serial_connect: bool,
    /// The file of a SCSI disk, which both nodes must be able to open. Can be used several times
    #[clap(long, value_name = "FILE")]
    disk: Vec<PathBuf>,
    /// A Linux TAP device for a VMBus network adapter. It must exist on both nodes. Can be
    /// used several times
    #[clap(long, value_name = "NAME")]
    tap: Vec<String>,
}

impl VmOptions {
    fn config(&self) -> anyhow::Result<vmservice::VmConfig> {
        // OpenVMM can have another working directory.
        let absolute = |path: &Path| {
            let path = std::path::absolute(path)?;
            let text = path.to_str().context("the path is not valid Unicode")?;
            anyhow::Ok(text.to_owned())
        };
        let serial = self.serial.as_deref().map(absolute).transpose()?;
        let disks = (0..).zip(&self.disk).map(|(lun, path)| {
            anyhow::Ok(vmservice::ScsiDisk {
                lun,
                host_path: absolute(path)?,
                exclusive_lock: true,
                ..Default::default()
            })
        });
        let scsi_disks = disks.collect::<anyhow::Result<_>>()?;
        anyhow::ensure!(self.tap.len() <= 255, "too many network adapters");
        // The ID and the MAC address of an adapter depend only on its position, so that they
        // are equal on both nodes.
        let nic_config = self
            .tap
            .iter()
            .zip(1u8..=255)
            .map(|(name, index)| vmservice::NicConfig {
                nic_id: format!("00000001-0000-0000-0000-{index:012x}"),
                mac_address: format!("00-15-5D-00-00-{index:02X}"),
                backend: Some(vmservice::nic_config::Backend::Tap(vmservice::TapBackend {
                    source: Some(vmservice::tap_backend::Source::Name(name.clone())),
                })),
                frontend: vmservice::NicFrontend::Vmbus as i32,
                ..Default::default()
            });
        Ok(vmservice::VmConfig {
            memory_config: Some(vmservice::MemoryConfig {
                memory_mb: self.memory,
                ..Default::default()
            }),
            processor_config: Some(vmservice::ProcessorConfig {
                processor_count: self.processors,
                ..Default::default()
            }),
            boot_config: Some(vmservice::vm_config::BootConfig::DirectBoot(
                vmservice::DirectBoot {
                    kernel_path: absolute(&self.kernel)?,
                    initrd_path: absolute(&self.initrd)?,
                    kernel_cmdline: self.cmdline.clone(),
                },
            )),
            serial_config: serial.map(|socket_path| vmservice::SerialConfig {
                ports: vec![vmservice::serial_config::Config {
                    port: 0,
                    socket_path,
                    connect: self.serial_connect,
                }],
            }),
            devices_config: Some(vmservice::DevicesConfig {
                scsi_disks,
                nic_config: nic_config.collect(),
                ..Default::default()
            }),
            ..Default::default()
        })
    }
}

/// Receives the output, which can have several lines.
pub type Print<'a> = &'a (dyn Fn(&str) + Send + Sync);

/// The result of a command that did not fail.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The command succeeded. For a migration, the VM moved.
    Done,
    /// The VM did not move, and stays on the source.
    NotMoved,
    /// An operator must decide where the VM runs, or repair a node.
    Undecided,
    /// The VM cannot continue on any node.
    Lost,
}

impl Verdict {
    /// Returns the exit code of the application. A failed command has the
    /// code 1, and an invalid command line the code 2.
    pub fn exit_code(self) -> u8 {
        match self {
            Self::Done => 0,
            Self::NotMoved => 3,
            Self::Undecided => 4,
            Self::Lost => 5,
        }
    }
}

/// Executes a command.
pub async fn run(driver: &DefaultDriver, cli: Cli, print: Print<'_>) -> anyhow::Result<Verdict> {
    match cli.command {
        Command::CreateVm {
            endpoint,
            vm,
            paused,
        } => {
            let vmm = Vmm::new(driver, &endpoint);
            vmm.create_vm(vm.config()?).await?;
            if !paused {
                vmm.resume_vm().await?;
            }
            Ok(Verdict::Done)
        }
        Command::Destination {
            endpoint,
            listen,
            vm,
            tcp,
            compression,
            timeouts,
            no_verify_pages,
            allow_post_copy,
        } => {
            let vmm = Vmm::new(driver, &endpoint);
            let limits = tcp.limits();
            let listener = MigrationListener::bind(Arc::new(driver.clone()), listen, &limits)?;
            print(&format!("listening on {}", listener.local_addr()));
            let options = DestinationOptions {
                config: vm.config()?,
                control_connection: tcp.control_connection(),
                compression: compression.compression(),
                timeouts,
                options: vmservice::MigrationDestinationOptions {
                    verify_received_pages: no_verify_pages.then_some(false),
                    allow_post_copy,
                },
            };
            workflow::run_destination(driver, &vmm, &listener, options, print).await
        }
        Command::Source {
            endpoint,
            connect,
            connections,
            tcp,
            compression,
            id,
            timeouts,
            outcome_timeout,
            verify_checksums,
            memory,
        } => {
            let vmm = Vmm::new(driver, &endpoint);
            let options = SourceOptions {
                migration_id: match id {
                    Some(id) => id,
                    None => random_id()?,
                },
                connections,
                limits: tcp.limits(),
                control_connection: tcp.control_connection(),
                compression: compression.compression(),
                timeouts,
                options: vmservice::MigrationSourceOptions {
                    verify_memory_checksums: verify_checksums,
                    readiness: Some(memory.policy()),
                    memory_walkers: memory.memory_walkers,
                },
                outcome_timeout: Duration::from_secs(outcome_timeout),
            };
            workflow::run_source(driver, &vmm, connect, options, print).await
        }
        Command::Status { endpoint } => {
            let properties = Vmm::new(driver, &endpoint).properties().await?;
            print(&describe_status(&properties));
            Ok(Verdict::Done)
        }
        Command::Cancel { endpoint, id } => {
            let vmm = Vmm::new(driver, &endpoint);
            vmm.cancel(&latest_unless(&vmm, id).await?).await?;
            print("the transfer is cancelled");
            Ok(Verdict::Done)
        }
        Command::Finalize {
            endpoint,
            id,
            action,
        } => {
            let vmm = Vmm::new(driver, &endpoint);
            let id = latest_unless(&vmm, id).await?;
            let (action, text) = match action {
                Action::Resume => (MigrationFinalizeAction::Resume, "the VM continues"),
                Action::Stop => (MigrationFinalizeAction::Stop, "the VM is stopped"),
            };
            vmm.finalize(&id, action).await?;
            print(text);
            Ok(Verdict::Done)
        }
    }
}

/// Returns `id`, or the ID of the latest migration.
async fn latest_unless(vmm: &Vmm, id: Option<String>) -> anyhow::Result<String> {
    match id {
        Some(id) => Ok(id),
        None => {
            let migration = vmm.properties().await?.migration;
            let migration = migration.context("this OpenVMM process has no migration")?;
            Ok(migration.migration_id)
        }
    }
}

fn describe_status(properties: &vmservice::PropertiesVmResponse) -> String {
    let mut text = format!("VM: {:?}", properties.state());
    let Some(status) = &properties.migration else {
        return text + "\nmigration: none";
    };
    let actions = status
        .allowed_actions()
        .map(|action| format!("{action:?}"))
        .collect::<Vec<_>>();
    for (name, value) in [
        ("migration", status.migration_id.clone()),
        ("phase", format!("{:?}", status.phase())),
        ("result", format!("{:?}", status.result())),
        ("accepted actions", actions.join(", ")),
        ("pending action", format!("{:?}", status.pending_action())),
        (
            "ownership_transfer_ready",
            status.ownership_transfer_ready.to_string(),
        ),
        ("vm_execution", format!("{:?}", status.vm_execution())),
        ("worker_state", format!("{:?}", status.worker_state())),
    ] {
        text += &format!("\n{name}: {value}");
    }
    for resource in &status.unresolved_resources {
        text += &format!("\nunresolved: {}, {:?}", resource.name, resource.state());
    }
    if let Some(memory) = &status.post_copy {
        text += &format!("\n{}", workflow::describe_missing_memory(memory));
    }
    if let Some(time) = &status.blackout_time {
        text += &format!("\n{}", workflow::describe_blackout(time));
    }
    if let Some(error) = &status.error {
        text += &format!("\nerror: {}", describe_error(error));
    }
    let recovery = status.recovery.as_ref();
    if let Some(recovery) = recovery.and_then(workflow::describe_recovery) {
        text += &format!("\n{recovery}");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use test_with_tracing::test;

    #[test]
    fn command_line_is_valid() {
        Cli::command().debug_assert();
        let source = ["client", "source", "--rpc", "a", "--connect", "[::1]:1"];
        for (connections, valid) in [("0", false), ("1", true), ("8", true), ("9", false)] {
            let connections = ["--connections", connections];
            let arguments = source.iter().chain(&connections);
            assert_eq!(Cli::try_parse_from(arguments).is_ok(), valid);
        }
    }

    #[test]
    fn tcp_options_change_the_defaults() {
        const MIB: u32 = 1024 * 1024;
        use MigrationControlConnection::Dedicated;
        use MigrationControlConnection::Shared;
        let default = TcpStreamLimits::default().receive_buffer;
        for (arguments, connections, control, receive_buffer) in [
            ("", 3, Dedicated, default),
            ("--connections 1", 1, Dedicated, default),
            (
                "--connections 2 --control-connection shared --receive-buffer 4",
                2,
                Shared,
                Some(4 * MIB),
            ),
            ("--receive-buffer 1024", 3, Dedicated, Some(1024 * MIB)),
        ] {
            let source = ["client", "source", "--rpc", "a", "--connect", "[::1]:1"];
            let arguments = source.into_iter().chain(arguments.split_whitespace());
            let Command::Source {
                connections: count,
                tcp,
                ..
            } = Cli::parse_from(arguments).command
            else {
                unreachable!()
            };
            assert_eq!(count, connections);
            assert_eq!(tcp.control_connection(), control);
            assert_eq!(tcp.limits().receive_buffer, receive_buffer);
        }
    }

    #[test]
    fn both_nodes_can_compress() {
        use vmservice::MigrationCompression;
        use vmservice::MigrationCompressionAlgorithm::Lz4;
        let source = ["client", "source", "--rpc", "a", "--connect", "[::1]:1"];
        let destination = [
            "client",
            "destination",
            "--rpc",
            "a",
            "--listen",
            "[::1]:1",
            "--kernel",
            "k",
            "--initrd",
            "i",
        ];
        let lz4 = |threads| {
            Some(MigrationCompression {
                algorithm: Lz4 as i32,
                threads,
            })
        };
        for (arguments, expected) in [
            ("", Some(None)),
            ("--compress", Some(lz4(None))),
            ("--compress --codec-threads 1", Some(lz4(Some(1)))),
            ("--compress --codec-threads 64", Some(lz4(Some(64)))),
            ("--codec-threads 4", None),
            ("--compress --codec-threads 0", None),
            ("--compress --codec-threads 65", None),
        ] {
            for command in [&source[..], &destination[..]] {
                let all = command.iter().copied().chain(arguments.split_whitespace());
                let compression = Cli::try_parse_from(all).ok().map(|cli| match cli.command {
                    Command::Source { compression, .. }
                    | Command::Destination { compression, .. } => compression.compression(),
                    _ => unreachable!(),
                });
                assert_eq!(compression, expected, "{arguments:?}");
            }
        }
    }

    #[test]
    fn each_tap_adds_a_vmbus_adapter() {
        let nics = |taps: &[&str]| {
            let vm = [
                "client",
                "create-vm",
                "--rpc",
                "a",
                "--kernel",
                "k",
                "--initrd",
                "i",
            ];
            let taps = taps.iter().flat_map(|name| ["--tap", name]);
            let Command::CreateVm { vm, .. } = Cli::parse_from(vm.into_iter().chain(taps)).command
            else {
                unreachable!()
            };
            vm.config().unwrap().devices_config.unwrap().nic_config
        };
        assert!(nics(&[]).is_empty());
        let nics = nics(&["tap-a", "tap-b"]);
        let tap = |name: &str| {
            Some(vmservice::nic_config::Backend::Tap(vmservice::TapBackend {
                source: Some(vmservice::tap_backend::Source::Name(name.into())),
            }))
        };
        let expected = [
            (
                "00000001-0000-0000-0000-000000000001",
                "00-15-5D-00-00-01",
                "tap-a",
            ),
            (
                "00000001-0000-0000-0000-000000000002",
                "00-15-5D-00-00-02",
                "tap-b",
            ),
        ];
        assert_eq!(nics.len(), expected.len());
        for (nic, (id, mac, name)) in nics.iter().zip(expected) {
            assert_eq!(nic.nic_id, id);
            assert_eq!(nic.mac_address, mac);
            assert_eq!(nic.backend, tap(name));
            assert_eq!(nic.frontend(), vmservice::NicFrontend::Vmbus);
        }
    }
}
