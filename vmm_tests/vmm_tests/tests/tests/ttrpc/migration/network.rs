// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with network adapters.
//!
//! Both nodes run in their own network, which needs no privileges. As in a data center, each
//! node has a switch for its VMs, and another switch connects the nodes and the test:
//!
//! ```text
//!                test (10.0.N.1)
//!                       |
//!                  switch "core"
//!                 /             \
//!     switch "source"        switch "destination"
//!        |  |  |                 |  |  |
//!   source1 .. source3     destination1 .. destination3
//! ```
//!
//! The guest has the address 10.0.N.2 on its adapter N. It never sends anything by itself, so
//! only the host can tell the switches where the guest is.

// The networks of other systems need privileges.
#![cfg_attr(not(target_os = "linux"), expect(dead_code))]

use super::*;
use std::io::BufRead;
use std::io::BufReader;
use std::process::Child;
use std::process::Stdio;
use thiserror::Error;

const TOPOLOGY: &str = r#"set -e
echo 1 > /proc/sys/net/ipv6/conf/all/disable_ipv6
echo 1 > /proc/sys/net/ipv6/conf/default/disable_ipv6
ip link set lo up
ip link add core address 02:00:00:00:00:01 type bridge
for node in source destination; do
    ip link add sw-$node type bridge
    ip link add to-$node type veth peer name up-$node
    ip link set to-$node master core
    ip link set up-$node master sw-$node
    for i in 1 2 3; do
        ip tuntap add $node$i mode tap vnet_hdr
        ip link set $node$i master sw-$node
        ip link set $node$i up
    done
    for link in sw-$node to-$node up-$node; do ip link set $link up; done
done
ip link set core up
for i in 1 2 3; do
    ip addr add 10.0.$i.1/24 dev core
    ip neigh add 10.0.$i.2 lladdr 00:15:5d:00:00:0$i dev core nud permanent
done
echo ready
read end
"#;

/// Exchanges data with an adapter, and checks each copy that the guest returns.
const LOAD: &str = r#"
exec 2>&1
size=$(stat -c %s "$2")
while exec 3<> /dev/tcp/10.0.$1.2/5000; do
    cat "$2" >&3 &
    head -c $size <&3 | cmp - "$2" || echo "error: adapter $1"
    wait
    exec 3>&-
    echo "done $1"
done
echo "error: adapter $1 does not answer"
"#;

const ADAPTERS: std::ops::RangeInclusive<u32> = 1..=3;

/// This computer cannot run a test.
#[derive(Debug, Error)]
#[error("cannot create a network: {0}")]
pub struct NoNetwork(pub String);

/// A network that ends when this is dropped.
pub struct Network {
    /// Keeps the network until its input ends.
    owner: Child,
    data: PathBuf,
}

impl Drop for Network {
    fn drop(&mut self) {
        let _ = self.owner.kill();
        let _ = self.owner.wait();
    }
}

impl Network {
    fn new(folder: &Path) -> anyhow::Result<Self> {
        let mut command = Command::new("unshare");
        command
            .args(["--user", "--map-root-user", "--net", "bash", "-c", TOPOLOGY])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut owner = command
            .spawn()
            .map_err(|error| NoNetwork(error.to_string()))?;
        let mut line = String::new();
        BufReader::new(owner.stdout.take().context("no output")?).read_line(&mut line)?;
        if line != "ready\n" {
            let output = owner.wait_with_output()?;
            return Err(NoNetwork(String::from_utf8_lossy(&output.stderr).into()).into());
        }
        let data = folder.join("data");
        let content = (0..1 << 20).flat_map(u32::to_le_bytes);
        std::fs::write(&data, content.collect::<Vec<_>>())?;
        Ok(Self { owner, data })
    }

    /// The beginning of a command that runs in the network.
    pub fn prefix(&self) -> Vec<String> {
        let target = self.owner.id().to_string();
        let enter = ["nsenter", "--user", "--net", "--preserve-credentials"];
        let enter = enter.into_iter().map(String::from);
        enter.chain(["--target".into(), target]).collect()
    }

    fn command(&self, script: &str) -> Command {
        let prefix = self.prefix();
        let mut command = Command::new(&prefix[0]);
        command.args(&prefix[1..]).args(["bash", "-c", script]);
        command
    }

    fn run(&self, script: &str) -> anyhow::Result<String> {
        let output = self.command(script).output()?;
        let error = String::from_utf8_lossy(&output.stderr);
        anyhow::ensure!(output.status.success(), "{script}: {error}");
        Ok(String::from_utf8(output.stdout)?)
    }

    /// Returns the node to which the switch sends the packets for each adapter.
    fn locations(&self) -> anyhow::Result<Vec<String>> {
        let entries = self.run("bridge fdb show br core")?;
        let location = |adapter| {
            let address = format!("00:15:5d:00:00:0{adapter} dev to-");
            let mut lines = entries.lines();
            let entry = lines.find_map(|line| line.strip_prefix(&address));
            let node = entry.and_then(|entry| entry.split(' ').next());
            node.unwrap_or("unknown").to_owned()
        };
        Ok(ADAPTERS.map(location).collect())
    }

    /// Checks that the guest answers each packet of the host.
    fn check_answers(&self) -> anyhow::Result<()> {
        for adapter in ADAPTERS {
            // Ends with an error if some answers do not arrive in time.
            let ping = format!("ping -n -q -i 0.01 -c 50 -w 2 10.0.{adapter}.2");
            self.run(&ping).context("no answer")?;
        }
        Ok(())
    }
}

/// The network traffic of all adapters.
pub(super) struct Load(Vec<(Child, PathBuf)>);

impl Drop for Load {
    fn drop(&mut self) {
        for (child, _) in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn mac_address(adapter: u32) -> String {
    format!("00-15-5D-00-00-0{adapter}")
}

fn tap(name: String) -> vmservice::nic_backend::Kind {
    vmservice::nic_backend::Kind::Tap(vmservice::TapBackend {
        source: Some(vmservice::tap_backend::Source::Name(name)),
    })
}

fn nic(adapter: u32, frontend: vmservice::NicFrontend, tap: String) -> vmservice::NicConfig {
    vmservice::NicConfig {
        nic_id: format!("{adapter:08X}-0000-0000-0000-000000000000"),
        mac_address: mac_address(adapter),
        backend: Some(vmservice::nic_config::Backend::Tap(vmservice::TapBackend {
            source: Some(vmservice::tap_backend::Source::Name(tap)),
        })),
        frontend: frontend as i32,
        ..Default::default()
    }
}

/// Returns an adapter of each type: VMBus, virtio without a PCIe port, and virtio with one.
pub fn adapters(
    node: &str,
) -> (
    Vec<vmservice::NicConfig>,
    (&'static str, vmservice::virtio_device::Kind),
) {
    let [first, second, third] = [1, 2, 3].map(|adapter| format!("{node}{adapter}"));
    let on_port = vmservice::VirtioNet {
        backend: Some(vmservice::NicBackend {
            kind: Some(tap(third)),
        }),
        mac_address: mac_address(3),
        ..Default::default()
    };
    (
        vec![
            nic(1, vmservice::NicFrontend::Vmbus, first),
            nic(2, vmservice::NicFrontend::Virtio, second),
        ],
        ("net0", vmservice::virtio_device::Kind::Net(on_port)),
    )
}

pub(super) fn network(folder: &Path) -> anyhow::Result<Devices> {
    Ok(Devices {
        network: Some(Arc::new(Network::new(folder)?)),
        ..Default::default()
    })
}

impl Lab {
    fn network(&self) -> &Network {
        self.devices.network.as_ref().expect("the test has one")
    }

    /// Waits until the guest uses its adapters.
    pub(super) async fn start_network(&self) -> anyhow::Result<()> {
        self.source.console.command("net-up")?;
        let console = &self.source.console;
        self.poll("the guest uses the network", || {
            Ok(console.text().contains("net up").then_some(()))
        })
        .await?;
        self.network().check_answers()?;
        self.check_locations("source")
    }

    /// Checks to which node the switch sends the packets for the guest.
    fn check_locations(&self, node: &str) -> anyhow::Result<()> {
        let locations = self.network().locations()?;
        anyhow::ensure!(locations.iter().all(|at| at == node), "{locations:?}");
        Ok(())
    }

    pub(super) fn start_network_load(&self) -> anyhow::Result<Load> {
        let network = self.network();
        let load = ADAPTERS.map(|adapter| {
            let output = self.dir.path().join(format!("load{adapter}"));
            let child = network
                .command(LOAD)
                .args(["load", &adapter.to_string()])
                .arg(&network.data)
                .stdout(std::fs::File::create(&output)?)
                .spawn()?;
            anyhow::Ok((child, output))
        });
        Ok(Load(load.collect::<anyhow::Result<_>>()?))
    }

    /// Waits until each adapter has transferred its data several times.
    pub(super) async fn check_network_load(&self, load: &Load) -> anyhow::Result<()> {
        for (adapter, (_, output)) in ADAPTERS.zip(&load.0) {
            let read = || -> anyhow::Result<_> {
                let text = std::fs::read_to_string(output)?;
                anyhow::ensure!(!text.contains("error"), "{text}");
                Ok(text.matches("done").count())
            };
            let before = read()?;
            let name = format!("adapter {adapter} works");
            let works = self.poll(&name, || Ok((read()? >= before + 5).then_some(())));
            works.await?;
        }
        Ok(())
    }

    /// Moves the guest to the other node and back. Its connections stay open.
    pub(super) async fn move_with_network(mut self) -> anyhow::Result<()> {
        self.start_network().await?;
        let load = self.start_network_load()?;
        self.check_network_load(&load).await?;
        let mut history = String::new();
        for id in ["there", "back"] {
            self.move_as(id).await?;
            self.check_network_load(&load).await?;
            history += &self.source.console.text();
            self.swap();
        }
        check_counter(&(history + &self.source.console.text()))?;
        drop(load);
        self.network().check_answers()?;
        self.quit().await
    }

    /// Waits until the switch sends the packets for the guest to a node, although the guest
    /// sends nothing.
    async fn wait_for_announcement(&self, node: &str) -> anyhow::Result<()> {
        self.poll("the announcement", || {
            let locations = self.network().locations()?;
            Ok(locations.iter().all(|at| at == node).then_some(()))
        })
        .await?;
        self.network().check_answers()
    }
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network
);
async fn migration_network(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_network().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network_single_process,
    Protocol::Ttrpc,
    &[],
    "",
    network
);
async fn migration_network_single_process(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_network().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network_sandbox,
    Protocol::Grpc,
    &["--multi-process", "--sandbox"],
    "",
    network
);
/// The VM worker cannot open the TAP devices itself.
async fn migration_network_sandbox(lab: Lab) -> anyhow::Result<()> {
    lab.move_with_network().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network_passes,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network
);
/// The guest runs during the transfer, and both nodes compare their complete memory.
async fn migration_network_passes(lab: Lab) -> anyhow::Result<()> {
    lab.with_passes().await?.move_with_network().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_post_copy_network,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network
);
/// The adapters write to memory that has not arrived yet.
async fn migration_post_copy_network(lab: Lab) -> anyhow::Result<()> {
    lab.with_post_copy().await?.move_with_network().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network_silent_guest,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network
);
/// The guest only answers, so nobody could reach it after a migration without the help of the
/// host.
async fn migration_network_silent_guest(mut lab: Lab) -> anyhow::Result<()> {
    lab.start_network().await?;
    lab.move_as("there").await?;
    lab.wait_for_announcement("destination").await?;
    lab.swap();

    // Nobody may announce a VM before it runs.
    let call = lab.source.vmm.client().call();
    let pause = call.start(vmservice::Vm::PauseVm, ());
    pause.await.map_err(migration_client::CallError::from)?;
    lab.move_as("back").await?;
    PolledTimer::new(&lab.driver)
        .sleep(Duration::from_millis(500))
        .await;
    lab.check_locations("destination")?;
    lab.destination.vmm.resume_vm().await?;
    lab.wait_for_announcement("source").await?;
    lab.quit().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network_returns,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network
);
/// The source closes its network, and opens it again.
async fn migration_network_returns(lab: Lab) -> anyhow::Result<()> {
    lab.start_network().await?;
    let load = lab.start_network_load()?;
    lab.check_network_load(&load).await?;

    // Somebody has removed a network of the destination. OpenVMM could create another one, but
    // nobody would find the guest there.
    let relay = lab.start_stalled(Timeouts::default()).await?;
    lab.network().run("ip link delete destination3")?;
    relay.proceed();
    let destination = &lab.destination.vmm;
    let error = destination.finalize(ID, Action::Resume).await;
    check_rejected(error, Reason::ResourceUnavailable, &["pcie/net0"])?;
    let links = lab.network().run("ip link show type tun")?;
    anyhow::ensure!(!links.contains("destination3"), "{links}");
    lab.return_to_source().await?;
    lab.check_stayed().await?;
    lab.check_network_load(&load).await?;
    drop(load);

    // It can still migrate.
    destination.finalize(ID, Action::Stop).await?;
    lab.network().run(
        "ip tuntap add destination3 mode tap vnet_hdr
        ip link set destination3 master sw-destination up",
    )?;
    lab.move_as("again").await?;
    lab.wait_for_announcement("destination").await?;
    lab.quit().await
}

#[cfg(target_os = "linux")]
lab_test!(
    migration_network_requirements,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    network
);
async fn migration_network_requirements(lab: Lab) -> anyhow::Result<()> {
    const NAME: &str = "net/00000001-0000-0000-0000-000000000000";
    let destination = &lab.destination.vmm;
    let with = |change: &dyn Fn(&mut vmservice::NicConfig)| {
        let mut config = lab.vm_config(&lab.destination);
        change(&mut config.devices_config.as_mut().unwrap().nic_config[0]);
        config
    };

    // OpenVMM cannot open these again.
    let consomme = vmservice::nic_config::Backend::Consomme(Default::default());
    let registered = vmservice::nic_config::Backend::Tap(vmservice::TapBackend {
        source: Some(vmservice::tap_backend::Source::FdName("tap".into())),
    });
    for backend in [consomme, registered] {
        let config = with(&|nic| nic.backend = Some(backend.clone()));
        let error = destination.create_destination(config, Vec::new()).await;
        check_rejected(error, Reason::UnsupportedVm, &[NAME])?;
    }

    // OpenVMM creates a missing TAP device, which ends together with the VM.
    let temporary = with(&|nic| {
        *nic = self::nic(1, vmservice::NicFrontend::Vmbus, "temporary".into());
    });
    let error = destination.create_destination(temporary.clone(), Vec::new());
    check_rejected(error.await, Reason::UnsupportedVm, &[NAME])?;
    lab.open_console(&lab.destination)?;
    destination.create_vm(temporary).await?;
    let connections = lab.connect(false).await?;
    let start = lab.start(&lab.destination, connections.source, Timeouts::default());
    check_start_rejected(start.await, Reason::UnsupportedVm, &[NAME])?;
    destination.teardown_vm().await?;

    // The guest knows the address.
    let config = with(&|nic| nic.mac_address = "00-15-5D-00-00-09".into());
    destination.create_destination(config, Vec::new()).await?;
    let connections = lab.connect(false).await?;
    let timeouts = Timeouts::default();
    lab.start(&lab.destination, connections.destination, timeouts)
        .await?;
    lab.start(&lab.source, connections.source, timeouts).await?;
    lab.source.vmm.events_until(ID, Event::Ended).await?;
    let error = lab.source.vmm.status(ID).await?.error.context("no error")?;
    assert_eq!(error.reason(), Reason::Incompatible, "{error:?}");
    let items = error.items.iter().map(|item| item.name.as_str());
    let items = items.collect::<Vec<_>>();
    anyhow::ensure!(
        matches!(items.as_slice(), [item] if item.contains(NAME)),
        "{items:?}"
    );
    lab.check_stayed().await?;
    lab.quit().await
}
