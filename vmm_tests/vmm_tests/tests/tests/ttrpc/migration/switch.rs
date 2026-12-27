// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with network adapters on a Hyper-V switch.
//!
//! Each node has its own ports. The guest gets its addresses from the switch, and must be able to
//! reach the gateway on both nodes. Only an administrator can create ports, so other users skip
//! these tests.

use super::network::NoNetwork;
use super::*;
use guid::Guid;
use vmswitch::kernel::SwitchPort;
use vmswitch::kernel::SwitchPortId;

/// The ports for both adapters of the guest, on both nodes.
pub struct Ports {
    switch: Guid,
    /// The computer, the ID, and what keeps the port.
    ports: Vec<(&'static str, Guid, SwitchPort)>,
}

impl Ports {
    fn new() -> anyhow::Result<Self> {
        let switch = petri::openvmm::find_switch();
        let switch = switch.ok_or_else(|| NoNetwork("no Hyper-V switch".into()))?;
        let mut ports = Vec::new();
        for computer in ["source", "source", "destination", "destination"] {
            let port = Guid::new_random();
            let id = SwitchPortId { switch, port };
            let created = SwitchPort::new(&id);
            let created = created.map_err(|error| NoNetwork(format!("switch port: {error}")))?;
            ports.push((computer, port, created));
        }
        Ok(Self { switch, ports })
    }

    /// Returns an adapter for VMBus, and one with a PCIe port.
    pub fn adapters(
        &self,
        computer: &str,
    ) -> (
        Vec<vmservice::NicConfig>,
        (&'static str, vmservice::virtio_device::Kind),
    ) {
        let ports = self.ports.iter().filter(|(of, ..)| *of == computer);
        let ports = ports.map(|(_, port, _)| vmservice::DioBackend {
            switch_id: self.switch.to_string(),
            port_id: port.to_string(),
        });
        let [vmbus, virtio] = <[_; 2]>::try_from(ports.collect::<Vec<_>>()).unwrap();
        let on_vmbus = vmservice::NicConfig {
            nic_id: "00000001-0000-0000-0000-000000000000".into(),
            mac_address: "00-15-5D-F0-00-01".into(),
            backend: Some(vmservice::nic_config::Backend::Dio(vmbus)),
            ..Default::default()
        };
        let on_port = vmservice::VirtioNet {
            backend: Some(vmservice::NicBackend {
                kind: Some(vmservice::nic_backend::Kind::Dio(virtio)),
            }),
            mac_address: "00-15-5D-F0-00-02".into(),
            ..Default::default()
        };
        (
            vec![on_vmbus],
            ("net0", vmservice::virtio_device::Kind::Net(on_port)),
        )
    }
}

fn ports(_: &Path) -> anyhow::Result<Devices> {
    Ok(Devices {
        ports: Some(Arc::new(Ports::new()?)),
        ..Default::default()
    })
}

impl Lab {
    /// Runs a command of the guest until its last line, and returns its output.
    async fn network_command(&self, node: &Node, command: &str) -> anyhow::Result<String> {
        let start = node.console.text().len();
        node.console.command(command)?;
        self.poll(command, || {
            let text = node.console.text();
            let text = &text[start..];
            Ok(text.contains("network end").then(|| text.to_owned()))
        })
        .await
    }

    /// Checks that both adapters reach the gateway.
    async fn check_gateway(&self, node: &Node) -> anyhow::Result<()> {
        let text = self.network_command(node, "gateway").await?;
        let answers = text.matches("Received 5 response").count();
        anyhow::ensure!(answers == 2, "{text}");
        Ok(())
    }
}

lab_test!(
    migration_switch_ports,
    Protocol::Grpc,
    MULTI_PROCESS,
    "",
    ports
);
async fn migration_switch_ports(mut lab: Lab) -> anyhow::Result<()> {
    let text = lab.network_command(&lab.source, "dhcp").await?;
    anyhow::ensure!(text.matches("address of").count() == 2, "{text}");
    lab.check_gateway(&lab.source).await?;
    for id in ["there", "back"] {
        lab.move_as(id).await?;
        lab.check_gateway(&lab.destination).await?;
        lab.swap();
    }
    lab.quit().await
}
