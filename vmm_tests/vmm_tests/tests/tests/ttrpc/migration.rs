// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Integration tests for live migration.
//!
//! Each test runs two `openvmm --rpc` processes and moves a Linux guest between
//! them. The tests use the library of the sample client `migration_client`:
//! either its commands, which perform the complete workflow, or its functions
//! for single calls.
//!
//! The guest prints a counter. After a migration, the counter must continue
//! without a gap and without a repetition. A failed migration must leave the
//! guest running on exactly one node, and both nodes must report the exact
//! cause.

use super::LaunchOptions;
use super::launch_openvmm_with;
use anyhow::Context as _;
use clap::Parser;
use futures::AsyncReadExt;
use futures::AsyncWriteExt;
use migration_client::Cli;
use migration_client::Endpoint;
use migration_client::Protocol;
use migration_client::StartParameters;
use migration_client::Timeouts;
use migration_client::Verdict;
use migration_client::Vmm;
use migration_client::describe_error;
use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use openvmm_ttrpc_vmservice as vmservice;
use pal_async::DefaultDriver;
use pal_async::DefaultPool;
use pal_async::socket::PolledSocket;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use parking_lot::Condvar;
use parking_lot::Mutex;
use petri::ResolvedArtifact;
use petri::TestChild;
use petri_artifacts_common::tags::MachineArch;
use petri_artifacts_vmm_test::artifacts;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use unix_socket::UnixListener;
use vmservice::MigrationErrorReason as Reason;
use vmservice::MigrationEventKind as Event;
use vmservice::MigrationFinalizeAction as Action;
use vmservice::MigrationNode;
use vmservice::MigrationPhase as Phase;
use vmservice::MigrationResult as Outcome;
use vmservice::start_migration_request::Role;
use vmservice::uefi::initial_variables::SecureBootTemplate;

/// The first process of the guest.
const INIT: &str = r#"#!/bin/busybox sh
/bin/busybox mount -t devtmpfs dev /dev
/bin/busybox mkdir -p /sys
/bin/busybox mount -t sysfs sysfs /sys
/bin/busybox stty -echo < /dev/console
/bin/busybox mkdir -p /tmp
/bin/busybox mount -t tmpfs tmpfs /tmp
/bin/busybox dd if=/dev/urandom of=/tmp/data bs=1M count=32 2> /dev/null

# Changes four files all the time. A file gets new content only after a check that
# it still has the old one. The checksum is the one of the data, not of the file.
write_load() {
    for i in 0 1 2 3; do echo > /tmp/load.$i; done
    for i in 0 1 2 3; do /bin/busybox md5sum < /tmp/load.$i > /tmp/sum.$i; done
    while true; do
        for i in 0 1 2 3; do
            sum=$(/bin/busybox md5sum < /tmp/load.$i)
            [ "$sum" = "$(/bin/busybox cat /tmp/sum.$i)" ] || echo "load error: file $i"
            /bin/busybox dd if=/dev/urandom bs=64k count=64 2> /dev/null |
                /bin/busybox tee /tmp/load.$i | /bin/busybox md5sum > /tmp/sum.$i
        done
        echo "load done"
    done
}

# Changes memory much faster.
fast_load() {
    while true; do /bin/busybox cat /tmp/data > /tmp/copy; done
}

# Writes new data to a part of a disk, and checks that it is there. Nothing uses the cache
# of the guest.
disk_load() {
    file=/tmp/disk.$1.$2
    while true; do
        /bin/busybox dd if=/dev/urandom of=$file bs=256k count=4 2> /dev/null
        /bin/busybox dd if=$file of=/dev/$1 bs=1M seek=$2 oflag=direct 2> /dev/null
        /bin/busybox dd if=/dev/$1 bs=1M skip=$2 count=1 iflag=direct 2> /dev/null |
            /bin/busybox cmp -s - $file || echo "disk error: $1, part $2"
        echo "disk done"
    done
}

disk_loads() {
    for disk in $(cd /sys/block; echo [sv]d*); do
        [ "$(/bin/busybox cat /sys/block/$disk/ro)" = 1 ] && continue
        for part in 0 1 2 3; do disk_load $disk $part & done
    done
}

# Describes all disks. The guest reads the values of a SCSI disk again before.
disk_info() {
    for disk in $(cd /sys/block; echo [sv]d*); do
        path=/sys/block/$disk
        [ -e $path/device/rescan ] && echo 1 > $path/device/rescan
        id=$(/bin/busybox cat $path/device/vpd_pg83 $path/serial 2> /dev/null | /bin/busybox md5sum)
        block=$(/bin/busybox cat $path/queue/physical_block_size)
        echo "disk $disk $(/bin/busybox cat $path/size) $(/bin/busybox cat $path/ro) $block $id"
    done
    echo "disk end"
}

# Stops using the last virtio disk. Linux cannot remove a virtio device that has disappeared, and
# would never use its slot again.
release_disk() {
    for disk in /sys/block/vd*; do :; done
    device=$(/bin/busybox readlink -f $disk/device/..)
    echo ${device##*/} > /sys/bus/pci/drivers/virtio-pci/unbind
}

# Uses all network adapters. The last byte of its address is the number of an adapter. The guest
# knows the address of the host, so it has no reason to send anything.
net_up() {
    /bin/busybox mkdir -p /proc
    /bin/busybox mount -t proc proc /proc
    echo 1 > /proc/sys/net/ipv6/conf/all/disable_ipv6
    for path in /sys/class/net/eth*; do
        dev=${path##*/}
        i=$(/bin/busybox cut -d: -f6 $path/address)
        i=${i#0}
        /bin/busybox ip link set $dev up
        /bin/busybox ip addr add 10.0.$i.2/24 dev $dev
        /bin/busybox arp -i $dev -s 10.0.$i.1 02:00:00:00:00:01
        # A single server would refuse connections if all adapters start at the same time.
        /bin/busybox nc -lk -s 10.0.$i.2 -p 5000 -e /bin/busybox cat &
    done
    echo "net up"
}

# Writes to the second serial port all the time, as soon as somebody is connected.
second_port() {
    exec > /dev/ttyS1
    /bin/busybox stty clocal < /dev/ttyS1
    while true; do
        echo "second port"
        /bin/busybox sleep 0.05
    done
}

# Gets the addresses of all network adapters from the network.
dhcp() {
    /bin/busybox printf '%s\n' '#!/bin/busybox sh' '[ "$1" = bound ] || exit 0' \
        '/bin/busybox ip addr add $ip/$mask dev $interface' \
        'echo $router > /tmp/gateway.$interface' \
        'echo "address of $interface: $ip"' > /tmp/dhcp
    /bin/busybox chmod +x /tmp/dhcp
    for path in /sys/class/net/eth*; do
        dev=${path##*/}
        /bin/busybox ip link set $dev up
        /bin/busybox udhcpc -q -n -i $dev -s /tmp/dhcp > /tmp/dhcp.log 2>&1
        /bin/busybox grep "address of" /tmp/dhcp.log
    done
    echo "network end"
}

# Sends packets to the gateway with each network adapter. The firewall of a host usually blocks a
# ping, but not this.
gateway() {
    for path in /sys/class/net/eth*; do
        dev=${path##*/}
        gateway=$(/bin/busybox cat /tmp/gateway.$dev)
        /bin/busybox arping -I $dev -c 5 $gateway
    done
    echo "network end"
}

(while read command; do
    case $command in
        dhcp) dhcp ;;
        gateway) gateway ;;
        second-port) second_port & ;;
        net-up) net_up ;;
        disk-load) disk_loads ;;
        disk-info) disk_info ;;
        release-disk) release_disk ;;
        checksum) echo "checksum $(/bin/busybox md5sum < /tmp/data)" ;;
        write-load) write_load & ;;
        fast-load) fast_load & ;;
        reset) /bin/busybox reboot -f ;;
        shutdown) /bin/busybox poweroff -f ;;
    esac
done) < /dev/console &
echo "guest ready"
i=0
while true; do
    echo "tick $i;"
    i=$((i + 1))
    /bin/busybox sleep 0.05
done
"#;

const MEMORY_MB: u64 = 256;
const PROCESSORS: u32 = 2;
/// After this number of bytes, a stalled transfer has sent a part of the guest
/// memory.
const STALL_AFTER: u64 = MEMORY_MB * 1024 * 1024 / 4;
/// After this number of bytes, a stalled transfer has started, but the source is
/// not ready for the ownership transfer.
const STALL_EARLY_AFTER: u64 = 8 * 1024;
/// No step of a test takes that long.
const STEP_TIMEOUT: Duration = Duration::from_mins(1);
const TEST_TIMEOUT: Duration = Duration::from_mins(4);
const MULTI_PROCESS: &[&str] = &["--multi-process"];
/// The migration ID of tests that do not use the client commands.
const ID: &str = "test";

/// The source stops the VM before it sends the memory. Most tests use this, because
/// the disturbance then always meets a stopped VM.
fn stop_first() -> vmservice::MigrationSourceOptions {
    vmservice::MigrationSourceOptions {
        readiness: Some(vmservice::MigrationReadinessPolicy {
            max_passes: Some(0),
            ..Default::default()
        }),
        ..Default::default()
    }
}

struct Artifacts {
    openvmm: ResolvedArtifact,
    guest: GuestArtifacts,
}

#[derive(Clone)]
enum GuestArtifacts {
    /// A kernel and an initrd.
    Linux([ResolvedArtifact; 2]),
    /// The firmware, and the boot disk.
    Uefi([ResolvedArtifact; 2]),
}

fn require(resolver: &petri::ArtifactResolver<'_>) -> Option<Artifacts> {
    require_guest(resolver, || {
        GuestArtifacts::Linux([
            resolver
                .require(artifacts::loadable::LINUX_DIRECT_TEST_KERNEL_NATIVE)
                .erase(),
            resolver
                .require(artifacts::loadable::LINUX_DIRECT_TEST_INITRD_NATIVE)
                .erase(),
        ])
    })
}

fn require_guest(
    resolver: &petri::ArtifactResolver<'_>,
    guest: impl FnOnce() -> GuestArtifacts,
) -> Option<Artifacts> {
    // Live migration is not supported on other architectures yet.
    (MachineArch::host() == MachineArch::X86_64).then(|| Artifacts {
        openvmm: resolver.require(artifacts::OPENVMM_NATIVE).erase(),
        guest: guest(),
    })
}

/// Defines a test that gets two OpenVMM processes. A guest runs on the source. The last
/// parameter contains the test switches of the migration.
macro_rules! lab_test {
    ($name:ident, $protocol:expr, $arguments:expr) => {
        lab_test!($name, $protocol, $arguments, "");
    };
    ($name:ident, $protocol:expr, $arguments:expr, $switches:expr) => {
        lab_test!($name, $protocol, $arguments, $switches, |_| Ok(
            Devices::default()
        ));
    };
    ($name:ident, $protocol:expr, $arguments:expr, $switches:expr, $devices:expr) => {
        lab_test!($name, $protocol, $arguments, $switches, $devices, require);
    };
    (
        $name:ident, $protocol:expr, $arguments:expr, $switches:expr, $devices:expr,
        $require:expr
    ) => {
        petri::multitest!(vec![
            petri::SimpleTest::new_sync(stringify!($name), $require, |params, artifacts| {
                let launch = Launch {
                    protocol: $protocol,
                    arguments: $arguments,
                    switches: $switches,
                    devices: $devices,
                };
                run_test(params, artifacts, launch, $name)
            })
            .into()
        ]);
    };
}

mod all_devices;
mod changes;
mod disks;
mod network;
mod passes;
mod post_copy;
mod serial;
#[cfg(windows)]
mod switch;
mod uefi;

/// How the OpenVMM processes of a test run.
#[derive(Copy, Clone)]
struct Launch {
    protocol: Protocol,
    arguments: &'static [&'static str],
    /// Separated by commas.
    switches: &'static str,
    /// Creates the devices of the guest with files in a folder that both nodes use.
    devices: fn(&Path) -> anyhow::Result<Devices>,
}

/// The devices of a guest, except for its console.
#[derive(Default, Clone)]
struct Devices {
    scsi_disks: Vec<vmservice::ScsiDisk>,
    /// Disks that the sample client adds. A test cannot use it for other devices.
    client_disks: Vec<PathBuf>,
    /// The names of the ports, and the devices.
    pcie: Vec<(&'static str, vmservice::virtio_device::Kind)>,
    /// The ports whose device can change while the guest runs. The ones without a device are
    /// empty.
    hotplug_ports: &'static [&'static str],
    vmgs: Option<PathBuf>,
    /// A folder with the VMGS files of the nodes, if each of them has its own one.
    local_vmgs: Option<PathBuf>,
    network: Option<Arc<network::Network>>,
    #[cfg(windows)]
    ports: Option<Arc<switch::Ports>>,
    /// A serial port whose socket OpenVMM creates.
    second_port: bool,
}

impl Devices {
    /// Whether the sample client can create the VM.
    fn fits_client(&self) -> bool {
        let Self {
            scsi_disks,
            client_disks: _,
            pcie,
            hotplug_ports,
            vmgs,
            local_vmgs,
            network,
            #[cfg(windows)]
            ports,
            second_port,
        } = self;
        #[cfg(windows)]
        if ports.is_some() {
            return false;
        }
        scsi_disks.is_empty()
            && pcie.is_empty()
            && hotplug_ports.is_empty()
            && vmgs.is_none()
            && local_vmgs.is_none()
            && network.is_none()
            && !second_port
    }

    /// Adds the devices to the configuration of a VM on a node.
    fn add_to(&self, config: &mut vmservice::VmConfig, node: &Node) {
        let Self {
            scsi_disks,
            client_disks: _,
            mut pcie,
            hotplug_ports,
            vmgs,
            local_vmgs,
            network,
            #[cfg(windows)]
            ports,
            second_port,
        } = self.clone();
        if second_port {
            let ports = &mut config.serial_config.get_or_insert_default().ports;
            ports.push(vmservice::serial_config::Config {
                port: 1,
                socket_path: node.second_port().display().to_string(),
                connect: false,
            });
        }
        let mut nic_config = Vec::new();
        if network.is_some() {
            let (adapters, on_port) = network::adapters(node.computer);
            nic_config = adapters;
            pcie.push(on_port);
        }
        #[cfg(windows)]
        if let Some(ports) = ports {
            let (adapters, on_port) = ports.adapters(node.computer);
            nic_config = adapters;
            pcie.push(on_port);
        }
        let storage = match local_vmgs.is_some() {
            true => vmservice::vmgs_config::Storage::Local,
            false => vmservice::vmgs_config::Storage::Unspecified,
        };
        let local = local_vmgs.map(|folder| uefi::local_vmgs(&folder, node.computer));
        if let Some(path) = vmgs.or(local) {
            // It stores its state in the file.
            config.guest_watchdog = true;
            let source = vmservice::file_disk::Source::Path(path.display().to_string());
            let file = vmservice::disk_backend::Kind::File(vmservice::FileDisk {
                source: Some(source),
                ..Default::default()
            });
            config.vmgs = Some(vmservice::VmgsConfig {
                backend: Some(vmservice::DiskBackend { kind: Some(file) }),
                storage: storage as i32,
                ..Default::default()
            });
        }
        if !scsi_disks.is_empty() || !nic_config.is_empty() {
            config.devices_config = Some(vmservice::DevicesConfig {
                scsi_disks,
                nic_config,
                ..Default::default()
            });
        }
        let free = hotplug_ports.iter();
        let free = free.filter(|port| pcie.iter().all(|(name, _)| name != *port));
        let free = free.map(|&name| (name, None)).collect::<Vec<_>>();
        let pcie = pcie.into_iter().map(|(name, device)| (name, Some(device)));
        let pcie = pcie.chain(free).collect::<Vec<_>>();
        if !pcie.is_empty() {
            let ports = pcie.into_iter().map(|(name, device)| {
                let device = device.map(super::virtio_device);
                super::pcie_root_port(
                    name,
                    hotplug_ports.contains(&name),
                    device.map(super::attachment_device),
                )
            });
            config.pcie = Some(vmservice::PcieTopologyConfig {
                root_complexes: vec![vmservice::PcieRootComplex {
                    name: "rc0".into(),
                    end_bus: 255,
                    low_mmio: 64 << 20,
                    high_mmio: 1 << 30,
                    root_ports: ports.collect(),
                    ..Default::default()
                }],
                ..Default::default()
            });
        }
    }
}

fn run_test(
    params: petri::PetriTestParams<'_>,
    artifacts: Artifacts,
    launch: Launch,
    test: impl AsyncFnOnce(Lab) -> anyhow::Result<()> + Send,
) -> anyhow::Result<()> {
    let log_source = params.log_source;
    let run = || {
        DefaultPool::run_with(async |driver| {
            let test = async {
                let lab = Lab::new(log_source, &driver, &artifacts, launch).await;
                if let Err(error) = &lab
                    && let Some(error) = error.downcast_ref::<network::NoNetwork>()
                {
                    tracing::warn!(%error, "skips the test");
                    return Ok(());
                }
                test(lab?).await
            };
            mesh::CancelContext::new()
                .with_timeout(TEST_TIMEOUT)
                .until_cancelled(test)
                .await
                .context("the test takes too long")?
        })
    };
    // Some tests run both clients in one task, which needs more stack than the
    // main thread has on Windows.
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("test".into())
            .stack_size(8 * 1024 * 1024)
            .spawn_scoped(scope, run)?
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// The console of the guest on one node.
#[derive(Default)]
struct Console {
    text: Arc<Mutex<String>>,
    /// The input for the guest, and the task that serves the console.
    connection: Mutex<Option<(mesh::Sender<String>, Task<()>)>>,
}

impl Console {
    fn text(&self) -> String {
        self.text.lock().clone()
    }

    fn command(&self, command: &str) -> anyhow::Result<()> {
        let connection = self.connection.lock();
        let (input, _) = connection.as_ref().context("no console")?;
        input.send(format!("{command}\n"));
        Ok(())
    }
}

/// Returns the values of the counter. Fails if a character is missing.
fn ticks(text: &str) -> anyhow::Result<Vec<u64>> {
    let mut parts = text.split("tick ").skip(1).peekable();
    let mut ticks = Vec::new();
    while let Some(part) = parts.next() {
        match part.split_once(';') {
            Some((value, _)) => ticks.push(value.parse().with_context(|| format!("{part:?}"))?),
            // The last line can be incomplete.
            None => anyhow::ensure!(parts.peek().is_none(), "invalid line: {part:?}"),
        }
    }
    Ok(ticks)
}

/// An OpenVMM process.
struct Node {
    name: &'static str,
    /// The first name, which does not change when the nodes swap their roles.
    computer: &'static str,
    child: TestChild,
    _stderr: Task<anyhow::Result<()>>,
    endpoint: Endpoint,
    vmm: Vmm,
    console: Console,
}

impl Node {
    fn serial_path(&self) -> PathBuf {
        self.endpoint.rpc.with_extension("com1")
    }

    /// Returns the process of the VM worker, with `--multi-process`.
    fn worker_process(&self) -> anyhow::Result<u32> {
        let parent = self.child.get().id();
        let children = if cfg!(windows) {
            // An unrelated process can have a parent that ended, and had the same ID.
            let filter = format!("ParentProcessId={parent} and Name='openvmm.exe'");
            let script = format!("(Get-CimInstance Win32_Process -Filter \"{filter}\").ProcessId");
            let output = Command::new("powershell")
                .args(["-NoProfile", "-Command", &script])
                .output()?;
            String::from_utf8(output.stdout)?
        } else {
            std::fs::read_dir(format!("/proc/{parent}/task"))?
                .map(|task| std::fs::read_to_string(task?.path().join("children")))
                .collect::<Result<_, _>>()?
        };
        let children = children.split_whitespace().collect::<Vec<_>>();
        let [worker] = children.as_slice() else {
            anyhow::bail!("unexpected child processes: {children:?}");
        };
        Ok(worker.parse()?)
    }

    fn terminate_worker(&self) -> anyhow::Result<()> {
        let process = self.worker_process()?.to_string();
        let mut command = if cfg!(windows) {
            let mut command = Command::new("taskkill");
            command.args(["/F", "/PID", &process]);
            command
        } else {
            let mut command = Command::new("kill");
            command.args(["-9", &process]);
            command
        };
        anyhow::ensure!(command.output()?.status.success(), "the worker still runs");
        Ok(())
    }

    /// Waits until the attempt ended on this node, and checks its status.
    async fn check_failed(
        &self,
        result: Outcome,
        reason: Reason,
        node: MigrationNode,
        items: &[&str],
    ) -> anyhow::Result<vmservice::MigrationError> {
        self.vmm.events_until(ID, Event::Ended).await?;
        let status = self.vmm.status(ID).await?;
        let error = status.error.clone().context("no error")?;
        tracing::info!(node = self.name, error = describe_error(&error), "failed");
        anyhow::ensure!(status.result() == result, "{status:?}");
        anyhow::ensure!(error.reason() == reason, "{error:?}");
        anyhow::ensure!(error.node() == node, "{error:?}");
        let names = error.items.iter().map(|item| item.name.as_str());
        anyhow::ensure!(names.eq(items.iter().copied()), "{error:?}");
        anyhow::ensure!(!status.vm_has_run || self.name == "source", "{status:?}");
        Ok(error)
    }

    /// Waits until a RESUME of another call waits for the transfer.
    async fn wait_for_pending_resume(&self, lab: &Lab, id: &str) -> anyhow::Result<()> {
        loop {
            let status = self.vmm.status(id).await?;
            if status.pending_action() == Action::Resume {
                return Ok(());
            }
            anyhow::ensure!(status.phase() != Phase::Ended, "{status:?}");
            PolledTimer::new(&lab.driver)
                .sleep(Duration::from_millis(20))
                .await;
        }
    }

    async fn vm_state(&self) -> anyhow::Result<vmservice::VmState> {
        Ok(self.vmm.properties().await?.state())
    }

    async fn inspect(&self, path: &str) -> anyhow::Result<String> {
        let request = inspect_proto::InspectRequest {
            path: path.into(),
            depth: 1,
        };
        let response = self.vmm.client().call();
        let response = response.start(inspect_proto::InspectService::Inspect, request);
        let response = response.await.map_err(migration_client::CallError::from)?;
        Ok(response.result.to_string())
    }
}

/// Which node a test disturbs.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum On {
    Source,
    Destination,
}

/// What a VM boots.
enum Guest {
    Linux {
        kernel: PathBuf,
        initrd: PathBuf,
    },
    Uefi {
        firmware: PathBuf,
        variables: PathBuf,
    },
}

/// Two OpenVMM processes.
struct Lab {
    driver: DefaultDriver,
    log_source: petri::PetriLogSource,
    source: Node,
    destination: Node,
    guest: Guest,
    /// The options of the source for direct calls.
    options: vmservice::MigrationSourceOptions,
    /// The options of the source for the client.
    client_options: &'static [&'static str],
    /// The options of the destination for the client.
    destination_client_options: &'static [&'static str],
    /// The bytes that the relay of the client commands forwards before it stalls.
    stall_after: u64,
    /// The guest can run on the destination before all of its memory has arrived.
    allow_post_copy: bool,
    devices: Devices,
    dir: tempfile::TempDir,
}

impl Lab {
    /// Starts the processes, and a guest on the source.
    async fn new(
        log_source: &petri::PetriLogSource,
        driver: &DefaultDriver,
        Artifacts { openvmm, guest }: &Artifacts,
        Launch {
            protocol,
            arguments,
            switches,
            devices,
        }: Launch,
    ) -> anyhow::Result<Self> {
        let dir = tempfile::tempdir()?;
        let mut devices = devices(dir.path())?;
        let guest = match guest {
            GuestArtifacts::Linux([kernel, initrd]) => {
                let data = initrd_cpio::inject_into_initrd(
                    &std::fs::read(initrd.get())?,
                    "migration-test-init",
                    INIT.as_bytes(),
                    0o100755,
                )?;
                let initrd = dir.path().join("initrd");
                std::fs::write(&initrd, data)?;
                Guest::Linux {
                    kernel: kernel.get().into(),
                    initrd,
                }
            }
            GuestArtifacts::Uefi([firmware, disk]) => {
                devices.scsi_disks.push(vmservice::ScsiDisk {
                    lun: 63,
                    host_path: disk.get().display().to_string(),
                    read_only: true,
                    ..Default::default()
                });
                let variables = dir.path().join("variables.json");
                std::fs::write(&variables, uefi::VARIABLES)?;
                Guest::Uefi {
                    firmware: firmware.get().into(),
                    variables,
                }
            }
        };
        let prefix = devices.network.as_ref().map(|network| network.prefix());
        let prefix = prefix.unwrap_or_default();
        let launch = async |name: &'static str| {
            let endpoint = Endpoint {
                rpc: dir.path().join(format!("{name}.sock")),
                protocol,
            };
            let (child, _, stderr) = launch_openvmm_with(
                driver,
                log_source,
                openvmm,
                &endpoint.rpc,
                &dir.path().join(format!("{name}.pid")),
                LaunchOptions {
                    log_file: name,
                    transport: "auto",
                    arguments,
                    environment: &[("OPENVMM_MIGRATION_TEST", switches)],
                    prefix: &prefix,
                },
            )
            .await?;
            anyhow::Ok(Node {
                name,
                computer: name,
                child,
                _stderr: stderr,
                vmm: Vmm::new(driver, &endpoint),
                endpoint,
                console: Console::default(),
            })
        };
        let lab = Self {
            driver: driver.clone(),
            log_source: log_source.clone(),
            source: launch("source").await?,
            destination: launch("destination").await?,
            guest,
            options: stop_first(),
            client_options: &["--max-passes", "0"],
            destination_client_options: &[],
            stall_after: STALL_AFTER,
            allow_post_copy: false,
            devices,
            dir,
        };
        lab.boot().await?;
        Ok(lab)
    }

    /// Creates and starts a guest on the source.
    async fn boot(&self) -> anyhow::Result<()> {
        self.open_console(&self.source)?;
        if self.devices.fits_client() {
            let arguments = self.vm_arguments(&self.source);
            let created = self.command(&self.source, "create-vm", arguments).await?;
            anyhow::ensure!(created == Verdict::Done);
        } else {
            let source = &self.source.vmm;
            source.create_vm(self.vm_config(&self.source)).await?;
            source.resume_vm().await?;
        }
        self.wait_for_ticks(&self.source, 5).await
    }

    fn node(&self, on: On) -> &Node {
        match on {
            On::Source => &self.source,
            On::Destination => &self.destination,
        }
    }

    /// The guest moved, so the nodes have the other role in the next migration.
    fn swap(&mut self) {
        std::mem::swap(&mut self.source, &mut self.destination);
        std::mem::swap(&mut self.source.name, &mut self.destination.name);
    }

    /// Executes a command of the sample client.
    async fn command(
        &self,
        node: &Node,
        command: &str,
        arguments: Vec<String>,
    ) -> anyhow::Result<Verdict> {
        self.command_with(node, command, arguments, |_| {}).await
    }

    async fn command_with(
        &self,
        node: &Node,
        command: &str,
        arguments: Vec<String>,
        print: impl Fn(&str) + Send + Sync,
    ) -> anyhow::Result<Verdict> {
        let protocol = match node.endpoint.protocol {
            Protocol::Grpc => "grpc",
            Protocol::Ttrpc => "ttrpc",
        };
        let endpoint = node.endpoint.rpc.to_str().context("invalid path")?;
        let arguments = ["migration_client", command, "--rpc", endpoint]
            .into_iter()
            .chain(["--protocol", protocol])
            .map(String::from)
            .chain(arguments);
        let cli = Cli::try_parse_from(arguments)?;
        let log = self.log_source.log_file(&format!("client-{}", node.name))?;
        let result = migration_client::run(&self.driver, cli, &|text| {
            for line in text.lines() {
                log.write_entry(line);
            }
            print(text);
        })
        .await;
        log.write_entry(format!("{command}: {result:?}"));
        result
    }

    /// The options of the client for the VM.
    fn vm_arguments(&self, node: &Node) -> Vec<String> {
        let Guest::Linux { kernel, initrd } = &self.guest else {
            unreachable!("the client only supports Linux");
        };
        [
            ("--kernel", kernel.display().to_string()),
            ("--initrd", initrd.display().to_string()),
            ("--cmdline", Self::cmdline()),
            ("--memory", MEMORY_MB.to_string()),
            ("--processors", PROCESSORS.to_string()),
            ("--serial", node.serial_path().display().to_string()),
        ]
        .into_iter()
        .flat_map(|(name, value)| [name.into(), value])
        .chain(["--serial-connect".into()])
        .chain(
            self.devices
                .client_disks
                .iter()
                .flat_map(|path| ["--disk".into(), path.display().to_string()]),
        )
        .collect()
    }

    fn cmdline() -> String {
        // Messages of the kernel would interrupt the lines of the counter.
        "console=ttyS0 quiet loglevel=1 rdinit=/migration-test-init panic=-1".into()
    }

    /// The same configuration for a direct call.
    fn vm_config(&self, node: &Node) -> vmservice::VmConfig {
        let mut config = vmservice::VmConfig {
            memory_config: Some(vmservice::MemoryConfig {
                memory_mb: MEMORY_MB,
                ..Default::default()
            }),
            processor_config: Some(vmservice::ProcessorConfig {
                processor_count: PROCESSORS,
                ..Default::default()
            }),
            boot_config: Some(match &self.guest {
                Guest::Linux { kernel, initrd } => {
                    vmservice::vm_config::BootConfig::DirectBoot(vmservice::DirectBoot {
                        kernel_path: kernel.display().to_string(),
                        initrd_path: initrd.display().to_string(),
                        kernel_cmdline: Self::cmdline(),
                    })
                }
                Guest::Uefi {
                    firmware,
                    variables,
                } => vmservice::vm_config::BootConfig::Uefi(vmservice::Uefi {
                    firmware_path: firmware.display().to_string(),
                    initial_variables: Some(vmservice::uefi::InitialVariables {
                        secure_boot_template: SecureBootTemplate::MicrosoftWindows as i32,
                        custom_uefi_json_path: Some(variables.display().to_string()),
                    }),
                    secure_boot_enabled: false,
                }),
            }),
            serial_config: Some(vmservice::SerialConfig {
                ports: vec![vmservice::serial_config::Config {
                    port: 0,
                    socket_path: node.serial_path().display().to_string(),
                    connect: true,
                }],
            }),
            ..Default::default()
        };
        self.devices.add_to(&mut config, node);
        config
    }

    /// Opens the console of a node, before its VM exists. OpenVMM connects to it as soon as the VM
    /// can run there, and again if the VM returns, so no output is lost.
    fn open_console(&self, node: &Node) -> anyhow::Result<()> {
        let path = node.serial_path();
        let _ = std::fs::remove_file(&path);
        let mut listener = PolledSocket::new(&self.driver, UnixListener::bind(&path)?)?;
        let text = node.console.text.clone();
        text.lock().clear();
        let log = self.log_source.log_file(&format!("guest-{}", node.name))?;
        let (send, mut commands) = mesh::channel::<String>();
        let driver = self.driver.clone();
        let task = self.driver.spawn("console", async move {
            while let Ok((stream, _)) = listener.accept().await {
                let Ok(stream) = PolledSocket::new(&driver, stream) else {
                    break;
                };
                let (mut output, mut input) = stream.split();
                let read = async {
                    let mut data = [0; 4096];
                    while let Ok(len @ 1..) = output.read(&mut data).await {
                        let new = String::from_utf8_lossy(&data[..len]);
                        log.write_entry(new.trim_end());
                        text.lock().push_str(&new);
                    }
                };
                let write = async {
                    while let Ok(command) = commands.recv().await {
                        if input.write_all(command.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                    // The other direction can still have data.
                    std::future::pending::<()>().await
                };
                futures::future::select(std::pin::pin!(read), std::pin::pin!(write)).await;
            }
        });
        *node.console.connection.lock() = Some((send, task));
        Ok(())
    }

    /// Waits until `condition` returns a value.
    async fn poll<T>(
        &self,
        name: &str,
        mut condition: impl FnMut() -> anyhow::Result<Option<T>>,
    ) -> anyhow::Result<T> {
        let start = Instant::now();
        let mut timer = PolledTimer::new(&self.driver);
        loop {
            if let Some(value) = condition()? {
                return Ok(value);
            }
            anyhow::ensure!(start.elapsed() < STEP_TIMEOUT, "timed out: {name}");
            timer.sleep(Duration::from_millis(20)).await;
        }
    }

    /// Waits until the guest printed more values on this node.
    async fn wait_for_ticks(&self, node: &Node, count: usize) -> anyhow::Result<()> {
        let before = ticks(&node.console.text())?.len();
        self.poll(&format!("the guest runs on the {}", node.name), || {
            Ok((ticks(&node.console.text())?.len() >= before + count).then_some(()))
        })
        .await
    }

    /// Checks that the guest runs on the destination, and that it continued
    /// where it stopped on the source.
    async fn check_moved(&self) -> anyhow::Result<()> {
        self.wait_for_ticks(&self.destination, 10).await?;
        // One line can be split between the consoles.
        let text = self.source.console.text() + &self.destination.console.text();
        check_counter(&text)?;
        let state = self.destination.vm_state().await?;
        anyhow::ensure!(state == vmservice::VmState::Running, "{state:?}");
        Ok(())
    }

    /// Checks that the guest runs on the source, and never ran on the
    /// destination.
    async fn check_stayed(&self) -> anyhow::Result<()> {
        self.wait_for_ticks(&self.source, 10).await?;
        check_counter(&self.source.console.text())?;
        let destination = self.destination.console.text();
        anyhow::ensure!(ticks(&destination)?.is_empty(), "the guest runs twice");
        let state = self.source.vm_state().await?;
        anyhow::ensure!(state == vmservice::VmState::Running, "{state:?}");
        Ok(())
    }

    /// Waits until the guest has booted again, because this is the configured action
    /// for a reset. The next checks use only the output of this boot.
    async fn second_boot(&self) -> anyhow::Result<()> {
        let console = &self.source.console;
        self.poll("the guest boots again", || {
            let text = console.text();
            Ok((text.matches("guest ready").count() == 2).then_some(()))
        })
        .await?;
        let mut text = console.text.lock();
        let start = text.rfind("guest ready").context("no output")?;
        text.drain(..start);
        Ok(())
    }

    /// Returns the checksum of a file in the memory of the guest.
    async fn checksum(&self, node: &Node) -> anyhow::Result<String> {
        let checksums = || {
            let text = node.console.text();
            let last = text.rsplit_once("checksum ");
            let checksum = last.and_then(|(_, part)| part.get(..32));
            (
                text.matches("checksum ").count(),
                checksum.map(String::from),
            )
        };
        let (before, _) = checksums();
        node.console.command("checksum")?;
        self.poll("checksum", || {
            let (count, checksum) = checksums();
            Ok(checksum.filter(|_| count > before))
        })
        .await
    }

    /// Creates a VM on the destination that waits for a migration.
    async fn create_destination(&self) -> anyhow::Result<()> {
        let config = self.vm_config(&self.destination);
        let disks = match self.devices.fits_client() {
            true => Vec::new(),
            false => self.source.vmm.disks().await?,
        };
        self.open_console(&self.destination)?;
        self.destination
            .vmm
            .create_destination(config, disks)
            .await?;
        Ok(())
    }

    /// Establishes the connections of an attempt, for the source and for the
    /// destination.
    async fn connect(&self, relay: bool) -> anyhow::Result<Connections> {
        let limits = TcpStreamLimits::default();
        let any = "127.0.0.1:0".parse()?;
        let listener = MigrationListener::bind(Arc::new(self.driver.clone()), any, &limits)?;
        let mut address = listener.local_addr();
        let relay = relay.then(|| Relay::new(address)).transpose()?;
        if let Some(relay) = &relay {
            address = relay.address;
        }
        let token = ConnectionToken([7; 16]);
        let (source, destination) = futures::future::try_join(
            connect_instance(&self.driver, address, token, 2, &limits),
            listener.accept_instance(token, 2),
        )
        .await?;
        Ok(Connections {
            source,
            destination,
            relay,
        })
    }

    async fn start(
        &self,
        node: &Node,
        connections: TcpConnectionSet,
        timeouts: Timeouts,
    ) -> anyhow::Result<()> {
        self.start_as(ID, node, connections, timeouts).await
    }

    async fn start_as(
        &self,
        id: &str,
        node: &Node,
        connections: TcpConnectionSet,
        timeouts: Timeouts,
    ) -> anyhow::Result<()> {
        let role = match connections.role {
            migration_transport_defs::Role::Source => Role::Source(self.options.clone()),
            migration_transport_defs::Role::Destination => {
                Role::Destination(vmservice::MigrationDestinationOptions {
                    allow_post_copy: self.allow_post_copy,
                    ..Default::default()
                })
            }
        };
        let parameters = StartParameters {
            migration_id: id.into(),
            connections,
            control_connection: Default::default(),
            compression: None,
            timeouts,
            role,
        };
        node.vmm.start_migration(parameters).await
    }

    /// Creates the destination, and starts an attempt that completes.
    async fn start_both(&self) -> anyhow::Result<()> {
        self.create_destination().await?;
        let connections = self.connect(false).await?;
        let timeouts = Timeouts::default();
        self.start(&self.destination, connections.destination, timeouts)
            .await?;
        self.start(&self.source, connections.source, timeouts).await
    }

    /// Runs the guest on the source after a failed transfer. The source has
    /// already given up the VM, so only the client can decide this.
    async fn return_to_source(&self) -> anyhow::Result<()> {
        let source = &self.source.vmm;
        source.events_until(ID, Event::TransferEnded).await?;
        let status = source.status(ID).await?;
        anyhow::ensure!(status.phase() == Phase::AwaitingFinalize, "{status:?}");
        anyhow::ensure!(status.ownership_transfer_ready, "{status:?}");
        let destination = self.destination.vmm.status(ID).await?;
        anyhow::ensure!(!destination.vm_has_run, "{destination:?}");
        source.finalize(ID, Action::Resume).await?;
        Ok(())
    }

    /// Creates the destination, and starts an attempt that stalls while it
    /// transfers the memory. The source has stopped the VM, and given it up.
    async fn start_stalled(&self, timeouts: Timeouts) -> anyhow::Result<Relay> {
        let relay = self.start_relay(timeouts).await?;
        let source = &self.source.vmm;
        source
            .events_until(ID, Event::OwnershipTransferReady)
            .await?;
        let status = source.status(ID).await?;
        anyhow::ensure!(status.phase() == Phase::Blackout, "{status:?}");
        Ok(relay)
    }

    /// Creates the destination, and starts an attempt. Returns when its transfer
    /// stalls.
    async fn start_relay(&self, timeouts: Timeouts) -> anyhow::Result<Relay> {
        self.create_destination().await?;
        let connections = self.connect(true).await?;
        self.start(&self.destination, connections.destination, timeouts)
            .await?;
        self.start(&self.source, connections.source, timeouts)
            .await?;
        let relay = connections.relay.context("no relay")?;
        self.wait_until_stalled(&relay).await?;
        Ok(relay)
    }

    /// Moves the guest with the commands of the client. The transfer stalls
    /// until `disturb` lets the relay between the nodes continue.
    async fn run_clients(
        &self,
        disturb: impl AsyncFnOnce(&Relay) -> anyhow::Result<()>,
    ) -> anyhow::Result<[Verdict; 2]> {
        let (relay_send, relay) = mesh::oneshot::<Relay>();
        let (address_send, address) = mesh::oneshot::<SocketAddr>();
        let address_send = Mutex::new(Some(address_send));
        let destination = self.destination_command(&address_send);
        let source = async {
            let relay = Relay::with_budget(address.await?, self.stall_after)?;
            let mut arguments = vec!["--connect".into(), relay.address.to_string()];
            arguments.extend(self.client_options.iter().map(|&s| s.into()));
            relay_send.send(relay);
            self.command(&self.source, "source", arguments).await
        };
        let disturb = async {
            let relay = relay.await?;
            // Before the guest prints something.
            self.open_console(&self.destination)?;
            self.wait_until_stalled(&relay).await?;
            disturb(&relay).await
        };
        let (source, destination, ()) =
            futures::future::try_join3(source, destination, disturb).await?;
        Ok([source, destination])
    }

    /// Runs the client of the destination, and sends its address.
    async fn destination_command(
        &self,
        address: &Mutex<Option<mesh::OneshotSender<SocketAddr>>>,
    ) -> anyhow::Result<Verdict> {
        let mut arguments = self.vm_arguments(&self.destination);
        arguments.extend(["--listen".into(), "127.0.0.1:0".into()]);
        if self.allow_post_copy {
            arguments.push("--allow-post-copy".into());
        }
        arguments.extend(self.destination_client_options.iter().map(|&s| s.into()));
        let print = |text: &str| {
            if let Some(text) = text.strip_prefix("listening on ")
                && let Some(address) = address.lock().take()
            {
                address.send(text.parse().unwrap());
            }
        };
        self.command_with(&self.destination, "destination", arguments, print)
            .await
    }

    async fn wait_until_stalled(&self, relay: &Relay) -> anyhow::Result<()> {
        self.poll("stalled transfer", || Ok(relay.is_stalled().then_some(())))
            .await
    }

    /// Ends both processes, which must not have crashed.
    async fn quit(mut self) -> anyhow::Result<()> {
        for node in [&mut self.source, &mut self.destination] {
            let _ = node
                .vmm
                .client()
                .call()
                .start(vmservice::Vm::Quit, ())
                .await;
            let status = mesh::CancelContext::new()
                .with_timeout(STEP_TIMEOUT)
                .until_cancelled(node.child.wait())
                .await
                .with_context(|| format!("the {} does not end", node.name))??;
            anyhow::ensure!(status.success(), "{}: {status}", node.name);
        }
        Ok(())
    }
}

fn check_counter(text: &str) -> anyhow::Result<()> {
    let ticks = ticks(text)?;
    for (expected, &actual) in ticks.iter().enumerate() {
        anyhow::ensure!(
            expected as u64 == actual,
            "the counter shows {actual} instead of {expected}"
        );
    }
    Ok(())
}

struct Connections {
    source: TcpConnectionSet,
    destination: TcpConnectionSet,
    relay: Option<Relay>,
}

/// Forwards TCP connections. After a number of bytes, nothing arrives any more
/// until the test continues, not even the end of a connection.
struct Relay {
    address: SocketAddr,
    gate: Arc<Gate>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
}

struct Gate {
    /// The remaining bytes. `None` is unlimited.
    budget: Mutex<Option<u64>>,
    changed: Condvar,
    slow: AtomicBool,
}

impl Gate {
    /// Takes bytes from the budget. Waits if it is used up.
    fn pass(&self, len: u64) {
        let mut budget = self.budget.lock();
        if let Some(bytes) = &mut *budget {
            *bytes = bytes.saturating_sub(len);
        }
        self.changed
            .wait_while(&mut budget, |budget| *budget == Some(0));
        drop(budget);
        if self.slow.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

impl Relay {
    fn new(target: SocketAddr) -> anyhow::Result<Self> {
        Self::with_budget(target, STALL_AFTER)
    }

    fn with_budget(target: SocketAddr, bytes: u64) -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let gate = Arc::new(Gate {
            budget: Mutex::new(Some(bytes)),
            changed: Condvar::new(),
            slow: AtomicBool::new(false),
        });
        let streams = Arc::new(Mutex::new(Vec::new()));
        // The threads end with their connections, or with the process of the
        // test.
        std::thread::spawn({
            let gate = gate.clone();
            let streams = streams.clone();
            move || {
                while let Ok((source, _)) = listener.accept() {
                    let Ok(destination) = TcpStream::connect(target) else {
                        continue;
                    };
                    for (from, to) in [(&source, &destination), (&destination, &source)] {
                        let (from, to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                        let gate = gate.clone();
                        std::thread::spawn(move || forward(from, to, &gate));
                    }
                    streams.lock().extend([source, destination]);
                }
            }
        });
        Ok(Self {
            address,
            gate,
            streams,
        })
    }

    fn is_stalled(&self) -> bool {
        *self.gate.budget.lock() == Some(0)
    }

    /// Forwards the data so slowly that the transfer takes at least one second,
    /// but without a pause.
    fn slow_down(&self) {
        self.gate.slow.store(true, Ordering::Relaxed);
        self.forward_all();
    }

    /// Stalls again after this number of bytes.
    fn stall_after(&self, bytes: u64) {
        *self.gate.budget.lock() = Some(bytes);
    }

    /// Closes all connections.
    fn disconnect(&self) {
        self.disconnect_after(0);
    }

    /// Closes all connections after the first ones. The clients of both nodes use the
    /// first one to talk to each other.
    fn disconnect_after(&self, count: usize) {
        for stream in self.streams.lock().iter().skip(count * 2) {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
        self.forward_all();
    }

    /// Forwards everything from now on.
    fn proceed(&self) {
        self.gate.slow.store(false, Ordering::Relaxed);
        self.forward_all();
    }

    fn forward_all(&self) {
        *self.gate.budget.lock() = None;
        self.gate.changed.notify_all();
    }
}

fn forward(mut from: TcpStream, mut to: TcpStream, gate: &Gate) {
    use std::io::Read;
    use std::io::Write;

    let mut data = vec![0; 256 * 1024];
    let _ = to.set_nodelay(true);
    while let Ok(len @ 1..) = from.read(&mut data) {
        gate.pass(len as u64);
        if to.write_all(&data[..len]).is_err() {
            break;
        }
    }
    // The other end must not learn of this while the relay is stalled.
    gate.pass(0);
    let _ = to.shutdown(std::net::Shutdown::Both);
    let _ = from.shutdown(std::net::Shutdown::Both);
}

// ----- The commands of the client -----

/// The client moves the guest, and then moves it back.
async fn move_and_return(mut lab: Lab) -> anyhow::Result<()> {
    let checksum = lab.checksum(&lab.source).await?;
    let mut history = String::new();
    for _ in 0..2 {
        let verdicts = lab.run_clients(async |relay| {
            relay.proceed();
            Ok(())
        });
        assert_eq!(verdicts.await?, [Verdict::Done; 2]);
        lab.wait_for_ticks(&lab.destination, 10).await?;
        assert_eq!(lab.checksum(&lab.destination).await?, checksum);
        assert_eq!(
            lab.source.vm_state().await?,
            vmservice::VmState::Uninitialized
        );
        history += &lab.source.console.text();
        lab.swap();
    }
    check_counter(&(history + &lab.source.console.text()))?;
    lab.quit().await
}

lab_test!(migration_client_moves_vm, Protocol::Grpc, &[]);
async fn migration_client_moves_vm(lab: Lab) -> anyhow::Result<()> {
    move_and_return(lab).await
}

lab_test!(
    migration_client_moves_vm_multi_process,
    Protocol::Ttrpc,
    MULTI_PROCESS
);
async fn migration_client_moves_vm_multi_process(lab: Lab) -> anyhow::Result<()> {
    move_and_return(lab).await
}

lab_test!(migration_client_uses_one_connection, Protocol::Grpc, &[]);
async fn migration_client_uses_one_connection(mut lab: Lab) -> anyhow::Result<()> {
    lab.client_options = &["--max-passes", "0", "--connections", "1"];
    move_and_return(lab).await
}

lab_test!(migration_client_compresses, Protocol::Grpc, &[]);
/// Each node uses its own number of threads.
async fn migration_client_compresses(mut lab: Lab) -> anyhow::Result<()> {
    lab.client_options = &["--max-passes", "0", "--compress", "--codec-threads", "1"];
    lab.destination_client_options = &["--compress", "--codec-threads", "3"];
    // The compressed memory is smaller than the default budget.
    lab.stall_after = STALL_EARLY_AFTER;
    move_and_return(lab).await
}

lab_test!(migration_client_cancels, Protocol::Grpc, MULTI_PROCESS);
/// An operator cancels the transfer.
async fn migration_client_cancels(lab: Lab) -> anyhow::Result<()> {
    let verdicts = lab.run_clients(async |relay| {
        let cancelled = lab.command(&lab.source, "cancel", Vec::new()).await?;
        assert_eq!(cancelled, Verdict::Done);
        relay.proceed();
        Ok(())
    });
    assert_eq!(verdicts.await?, [Verdict::NotMoved; 2]);
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(migration_client_keeps_vm, Protocol::Grpc, MULTI_PROCESS);
/// The VM worker of the destination terminates during the transfer.
async fn migration_client_keeps_vm(lab: Lab) -> anyhow::Result<()> {
    let verdicts = lab.run_clients(async |relay| {
        lab.destination.terminate_worker()?;
        relay.proceed();
        Ok(())
    });
    assert_eq!(verdicts.await?, [Verdict::NotMoved; 2]);
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(
    migration_client_asks_operator,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The client of the destination ends during the transfer, before it can ask for
/// the VM. The source client does not know what happened then, so an operator
/// completes the migration.
async fn migration_client_asks_operator(lab: Lab) -> anyhow::Result<()> {
    let (address_send, address) = mesh::oneshot::<SocketAddr>();
    let address_send = Mutex::new(Some(address_send));
    let (relay_send, relay) = mesh::oneshot::<Relay>();
    let destination = async {
        let client = std::pin::pin!(lab.destination_command(&address_send));
        let stalled = std::pin::pin!(async {
            let relay = relay.await?;
            lab.open_console(&lab.destination)?;
            lab.wait_until_stalled(&relay).await?;
            anyhow::Ok(relay)
        });
        match futures::future::select(client, stalled).await {
            futures::future::Either::Left(_) => anyhow::bail!("the client ended too early"),
            // This drops the client.
            futures::future::Either::Right((relay, _)) => relay,
        }
    };
    let destination = async {
        let relay = destination.await?;
        relay.proceed();
        Ok(relay)
    };
    let source = async {
        let relay = Relay::with_budget(address.await?, STALL_EARLY_AFTER)?;
        let mut arguments = vec!["--connect".into(), relay.address.to_string()];
        arguments.extend(lab.client_options.iter().map(|&s| s.into()));
        relay_send.send(relay);
        lab.command(&lab.source, "source", arguments).await
    };
    let (verdict, _relay) = futures::future::try_join(source, destination).await?;
    assert_eq!(verdict, Verdict::Undecided);

    // OpenVMM does not need the clients for the transfer. The guest waits.
    let status = lab.destination.vmm.properties().await?.migration;
    let status = status.context("no migration")?;
    assert_eq!(status.phase(), Phase::AwaitingFinalize, "{status:?}");
    assert!(ticks(&lab.destination.console.text())?.is_empty());
    for (node, action) in [(&lab.destination, "resume"), (&lab.source, "stop")] {
        let arguments = vec!["--action".into(), action.into()];
        let done = lab.command(node, "finalize", arguments).await?;
        assert_eq!(done, Verdict::Done);
    }
    lab.check_moved().await?;
    lab.quit().await
}

// ----- Single calls -----

lab_test!(migration_early_resume, Protocol::Grpc, MULTI_PROCESS);
/// The client asks the destination to run the VM before the source even starts.
async fn migration_early_resume(lab: Lab) -> anyhow::Result<()> {
    lab.create_destination().await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    let destination = &lab.destination.vmm;
    let resume = async { anyhow::Ok(destination.finalize(ID, Action::Resume).await?) };
    let source = async {
        lab.destination.wait_for_pending_resume(&lab, ID).await?;
        let again = destination.finalize(ID, Action::Resume).await;
        check_rejected(again, Reason::ActionNotAccepted, &["action"])?;
        lab.start(&lab.source, connections.source, timeouts).await
    };
    futures::future::try_join(resume, source).await?;
    lab.source
        .vmm
        .events_until(ID, Event::TransferEnded)
        .await?;
    lab.check_moved().await?;
    // The source keeps the stopped VM until the client decides.
    let status = lab.source.vmm.status(ID).await?;
    assert_eq!(status.phase(), Phase::AwaitingFinalize);
    assert!(!status.vm_has_run);
    assert_eq!(lab.source.vm_state().await?, vmservice::VmState::Paused);
    check_rejected(
        lab.source.vmm.resume_vm().await,
        Reason::MigrationActive,
        &["migration_id"],
    )?;
    check_rejected(
        lab.source.vmm.cancel(ID).await,
        Reason::TransferCompleted,
        &[],
    )?;
    lab.source.vmm.finalize(ID, Action::Stop).await?;
    lab.quit().await
}

lab_test!(migration_compares_memory, Protocol::Ttrpc, MULTI_PROCESS);
/// The nodes compare the complete memory before the guest runs again. Both know
/// how long it did not run.
async fn migration_compares_memory(lab: Lab) -> anyhow::Result<()> {
    lab.create_destination().await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    let (source, destination) = (&lab.source.vmm, &lab.destination.vmm);
    let parameters = StartParameters {
        migration_id: ID.into(),
        connections: connections.source,
        control_connection: Default::default(),
        compression: None,
        timeouts,
        role: Role::Source(vmservice::MigrationSourceOptions {
            verify_memory_checksums: true,
            ..stop_first()
        }),
    };
    source.start_migration(parameters).await?;
    destination.finalize(ID, Action::Resume).await?;
    source.events_until(ID, Event::PeerBlackoutEnded).await?;
    let time = source.status(ID).await?.blackout_time;
    assert_eq!(destination.status(ID).await?.blackout_time, time);
    let time = time.context("no blackout time")?;
    anyhow::ensure!(time.uncertainty_us < time.duration_us, "{time:?}");
    lab.check_moved().await?;
    // The attempt exists on the source until the client decides.
    let units = lab.source.inspect("vm/migration/units").await?;
    let activity = "partition: \"waits for the end of the attempt\"";
    anyhow::ensure!(units.contains(activity), "{units}");
    source.finalize(ID, Action::Stop).await?;
    lab.quit().await
}

lab_test!(migration_returns_to_source, Protocol::Ttrpc, MULTI_PROCESS);
/// The client returns to the source, although the destination could run the VM.
/// The next attempt succeeds.
async fn migration_returns_to_source(lab: Lab) -> anyhow::Result<()> {
    lab.start_both().await?;
    let (source, destination) = (&lab.source.vmm, &lab.destination.vmm);
    source.events_until(ID, Event::TransferEnded).await?;
    source.finalize(ID, Action::Resume).await?;
    lab.check_stayed().await?;
    destination.events_until(ID, Event::TransferEnded).await?;
    destination.finalize(ID, Action::Stop).await?;
    assert!(!destination.status(ID).await?.vm_has_run);

    let verdicts = lab.run_clients(async |relay| {
        relay.proceed();
        Ok(())
    });
    assert_eq!(verdicts.await?, [Verdict::Done; 2]);
    lab.check_moved().await?;
    lab.quit().await
}

lab_test!(migration_keeps_vm_paused, Protocol::Grpc, MULTI_PROCESS);
/// A paused VM stays paused.
async fn migration_keeps_vm_paused(lab: Lab) -> anyhow::Result<()> {
    let pause = lab.source.vmm.client().call();
    let pause = pause.start(vmservice::Vm::PauseVm, ());
    pause.await.map_err(migration_client::CallError::from)?;
    lab.start_both().await?;
    let destination = &lab.destination.vmm;
    destination.finalize(ID, Action::Resume).await?;
    assert_eq!(
        lab.destination.vm_state().await?,
        vmservice::VmState::Paused
    );
    PolledTimer::new(&lab.driver)
        .sleep(Duration::from_millis(300))
        .await;
    assert!(ticks(&lab.destination.console.text())?.is_empty());
    // The status tells whether the source may continue the VM.
    assert!(!destination.status(ID).await?.vm_has_run);
    destination.resume_vm().await?;
    assert!(destination.status(ID).await?.vm_has_run);
    lab.check_moved().await?;
    lab.quit().await
}

/// Cancels a transfer that is in progress, with and without a RESUME that waits.
async fn cancel(lab: Lab, on: On) -> anyhow::Result<()> {
    let relay = lab.start_stalled(Timeouts::default()).await?;
    let destination = &lab.destination.vmm;
    let resume = async { Ok(destination.finalize(ID, Action::Resume).await) };
    let cancel = async {
        lab.destination.wait_for_pending_resume(&lab, ID).await?;
        lab.node(on).vmm.cancel(ID).await?;
        relay.proceed();
        anyhow::Ok(())
    };
    let (resumed, ()) = futures::future::try_join(resume, cancel).await?;
    let items = |node| match node == on {
        // Only this node knows the call.
        true => &["CancelMigration"][..],
        false => &[],
    };
    check_rejected(resumed, Reason::Cancelled, items(On::Destination))?;
    lab.return_to_source().await?;
    let cancelled_by = match on {
        On::Source => MigrationNode::Source,
        On::Destination => MigrationNode::Destination,
    };
    for node in [On::Source, On::Destination] {
        lab.node(node)
            .check_failed(
                Outcome::Cancelled,
                Reason::Cancelled,
                cancelled_by,
                items(node),
            )
            .await?;
        // This has no effect any more, but does not fail.
        lab.node(node).vmm.cancel(ID).await?;
    }
    lab.destination.vmm.finalize(ID, Action::Stop).await?;
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(migration_cancel_on_source, Protocol::Grpc, MULTI_PROCESS);
async fn migration_cancel_on_source(lab: Lab) -> anyhow::Result<()> {
    cancel(lab, On::Source).await
}

lab_test!(
    migration_cancel_on_destination,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_cancel_on_destination(lab: Lab) -> anyhow::Result<()> {
    cancel(lab, On::Destination).await
}

/// The VM worker terminates during the transfer.
async fn terminate_during_transfer(lab: Lab, on: On) -> anyhow::Result<()> {
    let relay = lab.start_stalled(Timeouts::default()).await?;
    lab.node(on).terminate_worker()?;
    relay.proceed();
    let (role, other) = match on {
        On::Source => (MigrationNode::Source, &lab.destination),
        On::Destination => (MigrationNode::Destination, &lab.source),
    };
    lab.node(on)
        .check_failed(
            Outcome::Failed,
            Reason::WorkerTerminated,
            role,
            &["VM worker"],
        )
        .await?;
    if on == On::Destination {
        lab.return_to_source().await?;
    }
    // The name of the item depends on the connection that failed first.
    other.vmm.events_until(ID, Event::Ended).await?;
    let error = other.vmm.status(ID).await?.error.context("no error")?;
    anyhow::ensure!(error.reason() == Reason::ConnectionLost, "{error:?}");
    anyhow::ensure!(error.items.len() == 1, "{error:?}");
    // Has no effect, because the VM is gone.
    lab.node(on).vmm.finalize(ID, Action::Stop).await?;
    match on {
        // The VM is lost.
        On::Source => assert!(ticks(&lab.destination.console.text())?.is_empty()),
        On::Destination => lab.check_stayed().await?,
    }
    lab.quit().await
}

lab_test!(
    migration_source_terminates_during_transfer,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_source_terminates_during_transfer(lab: Lab) -> anyhow::Result<()> {
    terminate_during_transfer(lab, On::Source).await
}

lab_test!(
    migration_destination_terminates_during_transfer,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_destination_terminates_during_transfer(lab: Lab) -> anyhow::Result<()> {
    terminate_during_transfer(lab, On::Destination).await
}

/// The VM worker terminates after the transfer. The other node has the VM.
async fn terminate_after_transfer(lab: Lab, on: On) -> anyhow::Result<()> {
    lab.start_both().await?;
    for node in [&lab.source, &lab.destination] {
        node.vmm.events_until(ID, Event::TransferEnded).await?;
    }
    lab.node(on).terminate_worker()?;
    let (role, other) = match on {
        On::Source => (MigrationNode::Source, &lab.destination),
        On::Destination => (MigrationNode::Destination, &lab.source),
    };
    lab.node(on)
        .check_failed(
            Outcome::Succeeded,
            Reason::WorkerTerminated,
            role,
            &["VM worker"],
        )
        .await?;
    other.vmm.finalize(ID, Action::Resume).await?;
    match on {
        On::Source => lab.check_moved().await?,
        On::Destination => lab.check_stayed().await?,
    }
    lab.quit().await
}

lab_test!(
    migration_source_terminates_after_transfer,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_source_terminates_after_transfer(lab: Lab) -> anyhow::Result<()> {
    terminate_after_transfer(lab, On::Source).await
}

lab_test!(
    migration_destination_terminates_after_transfer,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_destination_terminates_after_transfer(lab: Lab) -> anyhow::Result<()> {
    terminate_after_transfer(lab, On::Destination).await
}

lab_test!(
    migration_connection_is_silent,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The connections stay open, but nothing arrives any more.
async fn migration_connection_is_silent(lab: Lab) -> anyhow::Result<()> {
    let timeouts = Timeouts {
        peer_ms: Some(2000),
        ..Default::default()
    };
    let _relay = lab.start_stalled(timeouts).await?;
    lab.return_to_source().await?;
    for node in [&lab.source, &lab.destination] {
        node.vmm.events_until(ID, Event::Ended).await?;
        let error = node.vmm.status(ID).await?.error.context("no error")?;
        anyhow::ensure!(error.reason() == Reason::ConnectionLost, "{error:?}");
        let [item] = error.items.as_slice() else {
            anyhow::bail!("{error:?}");
        };
        // The error contains the limit.
        anyhow::ensure!(item.error.contains("2s"), "{item:?}");
    }
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(migration_of_different_vms, Protocol::Grpc, MULTI_PROCESS);
/// The guest never stops if the nodes have different VMs.
async fn migration_of_different_vms(lab: Lab) -> anyhow::Result<()> {
    let mut config = lab.vm_config(&lab.destination);
    config.processor_config = Some(vmservice::ProcessorConfig {
        processor_count: PROCESSORS + 1,
        ..Default::default()
    });
    config.memory_config = Some(vmservice::MemoryConfig {
        memory_mb: MEMORY_MB * 2,
        ..Default::default()
    });
    config.serial_config = None;
    lab.destination
        .vmm
        .create_destination(config, Vec::new())
        .await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    for node in [&lab.source, &lab.destination] {
        let error = node
            .check_failed(
                Outcome::Failed,
                Reason::Incompatible,
                MigrationNode::Destination,
                &["processors", "guest memory", "serial ports", "serial/0"],
            )
            .await?;
        let [processors, ..] = error.items.as_slice() else {
            unreachable!()
        };
        assert_eq!(processors.expected.as_deref(), Some("2"));
        assert_eq!(processors.actual.as_deref(), Some("3"));
    }
    let events = lab.source.vmm.wait_events(ID, 0).await?.events;
    assert!(events.iter().all(|e| e.kind() != Event::BlackoutStarted));
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(
    migration_of_different_address_maps,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The guest would look for its devices at the wrong addresses.
async fn migration_of_different_address_maps(lab: Lab) -> anyhow::Result<()> {
    let mut config = lab.vm_config(&lab.destination);
    let memory = config.memory_config.as_mut().context("no memory")?;
    memory.low_mmio_gap_in_mb = 512;
    lab.destination
        .vmm
        .create_destination(config, Vec::new())
        .await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    for node in [&lab.source, &lab.destination] {
        node.check_failed(
            Outcome::Failed,
            Reason::Incompatible,
            MigrationNode::Destination,
            &["chipset MMIO"],
        )
        .await?;
    }
    lab.check_stayed().await?;
    lab.quit().await
}

/// The guest changes its power state before the VM stops.
async fn guest_ends_attempt(
    lab: &Lab,
    command: &str,
    guest_event: vmservice::MigrationGuestEvent,
) -> anyhow::Result<()> {
    // The destination starts too late.
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.source, connections.source, timeouts).await?;
    lab.source.console.command(command)?;
    let error = lab
        .source
        .check_failed(
            Outcome::GuestInitiated,
            Reason::GuestInitiated,
            MigrationNode::Source,
            &[],
        )
        .await?;
    assert_eq!(error.guest_event(), guest_event);
    Ok(())
}

lab_test!(migration_guest_resets, Protocol::Grpc, MULTI_PROCESS);
async fn migration_guest_resets(lab: Lab) -> anyhow::Result<()> {
    guest_ends_attempt(&lab, "reset", vmservice::MigrationGuestEvent::Reset).await?;
    lab.second_boot().await?;
    let verdicts = lab.run_clients(async |relay| {
        relay.proceed();
        Ok(())
    });
    assert_eq!(verdicts.await?, [Verdict::Done; 2]);
    lab.check_moved().await?;
    lab.quit().await
}

lab_test!(migration_guest_shuts_down, Protocol::Grpc, MULTI_PROCESS);
async fn migration_guest_shuts_down(lab: Lab) -> anyhow::Result<()> {
    guest_ends_attempt(&lab, "shutdown", vmservice::MigrationGuestEvent::Shutdown).await?;
    // The halted VM cannot migrate.
    let state = lab.source.vm_state().await?;
    assert_eq!(state, vmservice::VmState::Halted);
    let parameters = StartParameters {
        migration_id: "next".into(),
        connections: lab.connect(false).await?.source,
        control_connection: Default::default(),
        compression: None,
        timeouts: Timeouts::default(),
        role: Role::Source(stop_first()),
    };
    check_start_rejected(
        lab.source.vmm.start_migration(parameters).await,
        Reason::InvalidVmState,
        &["VM state"],
    )?;
    lab.quit().await
}

lab_test!(
    migration_destination_terminates_before_start,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The VM worker terminates while the client waits for RESUME. The client knows
/// that the guest did not run, and continues it on the source.
async fn migration_destination_terminates_before_start(lab: Lab) -> anyhow::Result<()> {
    let relay = lab.start_stalled(Timeouts::default()).await?;
    let destination = &lab.destination.vmm;
    let resume = async { Ok(destination.finalize(ID, Action::Resume).await) };
    let terminate = async {
        lab.destination.wait_for_pending_resume(&lab, ID).await?;
        lab.destination.terminate_worker()?;
        relay.proceed();
        anyhow::Ok(())
    };
    let (resumed, ()) = futures::future::try_join(resume, terminate).await?;
    check_rejected(resumed, Reason::WorkerTerminated, &["VM worker"])?;
    destination.events_until(ID, Event::Ended).await?;
    lab.return_to_source().await?;
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(
    migration_destination_terminates_after_start,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// The guest is lost if the VM worker terminates after it started the guest. The
/// client must not continue it on the source.
async fn migration_destination_terminates_after_start(lab: Lab) -> anyhow::Result<()> {
    lab.start_both().await?;
    let destination = &lab.destination.vmm;
    destination.finalize(ID, Action::Resume).await?;
    lab.destination.terminate_worker()?;
    lab.source
        .vmm
        .events_until(ID, Event::TransferEnded)
        .await?;
    let status = destination.status(ID).await?;
    anyhow::ensure!(status.vm_has_run, "{status:?}");
    lab.source.vmm.finalize(ID, Action::Stop).await?;
    lab.quit().await
}

lab_test!(
    migration_failure_keeps_vm_paused,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// A paused VM stays paused if the migration fails before or after the ownership
/// transfer.
async fn migration_failure_keeps_vm_paused(lab: Lab) -> anyhow::Result<()> {
    let source = &lab.source.vmm;
    let pause = source.client().call().start(vmservice::Vm::PauseVm, ());
    pause.await.map_err(migration_client::CallError::from)?;
    // The destination never starts.
    let connections = lab.connect(false).await?;
    let parameters = StartParameters {
        migration_id: "early".into(),
        connections: connections.source,
        control_connection: Default::default(),
        compression: None,
        timeouts: Timeouts::default(),
        role: Role::Source(stop_first()),
    };
    source.start_migration(parameters).await?;
    source.cancel("early").await?;
    source.events_until("early", Event::Ended).await?;
    assert_eq!(lab.source.vm_state().await?, vmservice::VmState::Paused);

    let relay = lab.start_stalled(Timeouts::default()).await?;
    source.cancel(ID).await?;
    relay.proceed();
    lab.return_to_source().await?;
    source.events_until(ID, Event::Ended).await?;
    assert!(!source.status(ID).await?.vm_has_run);
    let text = lab.source.console.text();
    PolledTimer::new(&lab.driver)
        .sleep(Duration::from_millis(300))
        .await;
    assert_eq!(lab.source.console.text(), text);
    assert_eq!(lab.source.vm_state().await?, vmservice::VmState::Paused);
    source.resume_vm().await?;
    lab.check_stayed().await?;
    lab.quit().await
}

/// The VM is removed while the migration uses its memory all the time. This must
/// not look like a failure to access the memory.
async fn remove_during_transfer(lab: Lab, on: On) -> anyhow::Result<()> {
    let relay = lab.start_stalled(Timeouts::default()).await?;
    relay.slow_down();
    lab.node(on).vmm.teardown_vm().await?;
    if on == On::Destination {
        lab.return_to_source().await?;
    }
    let role = match on {
        On::Source => MigrationNode::Source,
        On::Destination => MigrationNode::Destination,
    };
    for node in [On::Source, On::Destination] {
        // Only this node knows the call.
        let items = match node == on {
            true => &["TeardownVM"][..],
            false => &[],
        };
        lab.node(node)
            .check_failed(Outcome::Cancelled, Reason::Cancelled, role, items)
            .await?;
    }
    if on == On::Destination {
        lab.check_stayed().await?;
    }
    lab.quit().await
}

lab_test!(
    migration_source_is_removed_during_transfer,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_source_is_removed_during_transfer(lab: Lab) -> anyhow::Result<()> {
    remove_during_transfer(lab, On::Source).await
}

lab_test!(
    migration_destination_is_removed_during_transfer,
    Protocol::Grpc,
    MULTI_PROCESS
);
async fn migration_destination_is_removed_during_transfer(lab: Lab) -> anyhow::Result<()> {
    remove_during_transfer(lab, On::Destination).await
}

lab_test!(migration_vm_is_removed, Protocol::Grpc, &[]);
/// `TeardownVM` and `Quit` work during a migration.
async fn migration_vm_is_removed(lab: Lab) -> anyhow::Result<()> {
    let relay = lab.start_stalled(Timeouts::default()).await?;
    lab.destination.vmm.teardown_vm().await?;
    relay.proceed();
    lab.return_to_source().await?;
    for (node, items) in [(&lab.destination, &["TeardownVM"][..]), (&lab.source, &[])] {
        node.check_failed(
            Outcome::Cancelled,
            Reason::Cancelled,
            MigrationNode::Destination,
            items,
        )
        .await?;
    }
    lab.check_stayed().await?;

    // A call that waits for the transfer does not delay the end of the process.
    lab.create_destination().await?;
    let connections = lab.connect(false).await?;
    // The source does not start, but its connections stay open.
    let _source = connections.source;
    let parameters = StartParameters {
        migration_id: "next".into(),
        connections: connections.destination,
        control_connection: Default::default(),
        compression: None,
        timeouts: Timeouts::default(),
        role: Role::Destination(Default::default()),
    };
    let destination = &lab.destination.vmm;
    destination.start_migration(parameters).await?;
    let resume = async { anyhow::Ok(destination.finalize("next", Action::Resume).await) };
    let quit = async {
        lab.destination
            .wait_for_pending_resume(&lab, "next")
            .await?;
        let call = destination.client().call();
        let quit = call.start(vmservice::Vm::Quit, ());
        quit.await.map_err(migration_client::CallError::from)?;
        anyhow::Ok(())
    };
    let (resumed, ()) = futures::future::try_join(resume, quit).await?;
    check_rejected(resumed, Reason::Cancelled, &["Quit"])?;
    lab.quit().await
}

lab_test!(
    migration_requests_are_rejected,
    Protocol::Grpc,
    MULTI_PROCESS
);
/// A request that cannot succeed has no effect on the guest.
async fn migration_requests_are_rejected(lab: Lab) -> anyhow::Result<()> {
    let mut config = lab.vm_config(&lab.destination);
    config.nested_virt = true;
    config.numa_config = Some(Default::default());
    check_rejected(
        lab.destination
            .vmm
            .create_destination(config, Vec::new())
            .await,
        Reason::UnsupportedVm,
        &["numa_config", "nested_virt"],
    )?;

    // OpenVMM checks the sockets that it received.
    let mut connections = lab.connect(false).await?;
    connections.source.sockets[1] = TcpListener::bind("127.0.0.1:0")?.into();
    let rejected = lab.start(&lab.source, connections.source, Timeouts::default());
    let error = rejected.await.unwrap_err();
    let error = error.downcast_ref::<migration_client::CallError>();
    let error = error.and_then(|error| error.error.clone());
    let error = error.context("not rejected")?;
    assert_eq!(error.reason(), Reason::SocketNotUsable);
    let [item] = error.items.as_slice() else {
        anyhow::bail!("{error:?}");
    };
    assert!(
        item.name.ends_with("-1") && item.os_error.is_some(),
        "{item:?}"
    );
    lab.check_stayed().await?;

    // The other node never starts.
    let timeouts = Timeouts {
        setup_ms: Some(500),
        ..Default::default()
    };
    let connections = lab.connect(false).await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    lab.source
        .check_failed(
            Outcome::Failed,
            Reason::SetupTimeout,
            MigrationNode::Source,
            &["connection of the nodes"],
        )
        .await?;
    lab.check_stayed().await?;
    lab.quit().await
}

lab_test!(migration_of_restored_vm, Protocol::Grpc, MULTI_PROCESS);
/// The memory of a restored VM is in a file. The configuration does not show
/// this, so the VM worker rejects the request.
async fn migration_of_restored_vm(lab: Lab) -> anyhow::Result<()> {
    // This node has no VM yet.
    let node = &lab.destination;
    let call = || node.vmm.client().call();
    let error = migration_client::CallError::from;
    let dir = tempfile::tempdir()?;
    let path = |name| dir.path().join(name).to_str().unwrap().to_owned();
    let snapshot = path("snapshot");
    let config = lab.vm_config(node);
    let mut with_file = config.clone();
    with_file.memory_config.as_mut().unwrap().backing_file_path = Some(path("memory"));
    lab.open_console(node)?;
    node.vmm.create_vm(with_file).await?;
    node.vmm.resume_vm().await?;
    let save = vmservice::SaveVmRequest {
        destination_dir: snapshot.clone(),
    };
    let saved = call().start(vmservice::Vm::SaveVm, save).await;
    saved.map_err(error)?;
    node.vmm.teardown_vm().await?;
    let restore = vmservice::RestoreVmRequest {
        source_dir: snapshot,
        config: Some(config),
        resume: true,
        kind: vmservice::RestoreKind::SameVm as i32,
        ..Default::default()
    };
    let restored = call().start(vmservice::Vm::RestoreVm, restore).await;
    restored.map_err(error)?;

    let connections = lab.connect(false).await?;
    let parameters = StartParameters {
        migration_id: ID.into(),
        connections: connections.source,
        control_connection: Default::default(),
        compression: None,
        timeouts: Timeouts::default(),
        role: Role::Source(stop_first()),
    };
    let started = node.vmm.start_migration(parameters).await;
    check_start_rejected(started, Reason::UnsupportedVm, &["RAM"])?;
    // The VM is not affected.
    assert_eq!(
        lab.destination.vm_state().await?,
        vmservice::VmState::Running
    );
    node.vmm.teardown_vm().await?;
    lab.quit().await
}

/// Checks the reason of a rejected call, and the parts that it names.
fn check_rejected<T: std::fmt::Debug>(
    result: Result<T, migration_client::CallError>,
    reason: Reason,
    items: &[&str],
) -> anyhow::Result<()> {
    let error = result.err().context("the call succeeded")?;
    let error = error.error.with_context(|| error.message.clone())?;
    anyhow::ensure!(error.reason() == reason, "{error:?}");
    let names = error.items.iter().map(|item| item.name.as_str());
    anyhow::ensure!(names.eq(items.iter().copied()), "{error:?}");
    Ok(())
}

fn check_start_rejected(
    result: anyhow::Result<()>,
    reason: Reason,
    items: &[&str],
) -> anyhow::Result<()> {
    let error = result.err().context("the call succeeded")?;
    check_rejected(Err::<(), _>(error.downcast()?), reason, items)
}
