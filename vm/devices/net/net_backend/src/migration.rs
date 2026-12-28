// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The side of a network endpoint that belongs to a migration.
//!
//! Only one node can use a TAP interface or the port of a switch at a time, so a live migration
//! closes it on the source, and opens it on the destination. The device uses the same
//! [`DisconnectableEndpoint`] all the time. Packets that wait in the backend get lost.
//!
//! The network learns the new location of the VM from a frame that the host sends. A guest that
//! only waits for packets would not be reachable otherwise.

use crate::DisconnectableEndpoint;
use crate::DisconnectableEndpointControl;
use crate::DisconnectableQueues;
use crate::Endpoint;
use crate::EndpointProperties;
use crate::MultiQueueSupport;
use crate::TxOffloadSupport;
use async_trait::async_trait;
use net_backend_resources::mac_address::MacAddress;
use pal_async::task::Spawn;
use pal_async::task::Task;
use pal_async::timer::PolledTimer;
use std::sync::Arc;
use std::time::Duration;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::ExternalResources;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletionReport;
use vmcore::migration::ResourceFingerprint;
use vmcore::migration::ResourceProperties;
use vmcore::vm_task::VmTaskDriver;

/// Opens the backend of a network endpoint again.
#[async_trait]
pub trait OpenEndpoint: Send + Sync {
    /// Opens the backend, which must exist. If this is dropped, the backend is closed.
    async fn open(&self) -> anyhow::Result<Box<dyn Endpoint>>;
}

/// Everything that a migration needs to move a network endpoint.
pub struct EndpointMigration<'a> {
    /// Identifies the adapter on both nodes.
    pub name: String,
    /// The address of the adapter, which the host announces after a migration.
    pub mac_address: MacAddress,
    /// Opens the backend again.
    pub opener: Box<dyn OpenEndpoint>,
    /// Sends the announcements.
    pub driver: VmTaskDriver,
    /// The migration finds the endpoint here.
    pub resources: &'a ExternalResources,
}

impl DisconnectableEndpoint {
    /// Returns an endpoint that a migration can move, and connects it to its backend.
    pub fn new_movable(migration: EndpointMigration<'_>, backend: Box<dyn Endpoint>) -> Self {
        let properties = EndpointProperties::new(&*backend);
        Self::movable(migration, properties, Some(backend))
    }

    /// Returns an endpoint that a migration moves to this node later. The backend must have
    /// these properties then.
    pub fn new_moving(migration: EndpointMigration<'_>, properties: EndpointProperties) -> Self {
        Self::movable(migration, properties, None)
    }

    fn movable(
        migration: EndpointMigration<'_>,
        properties: EndpointProperties,
        backend: Option<Box<dyn Endpoint>>,
    ) -> Self {
        let EndpointMigration {
            name,
            mac_address,
            opener,
            driver,
            resources,
        } = migration;
        let (mut endpoint, mut control) = Self::with_properties(properties.clone());
        if let Some(backend) = backend {
            let connected = control.connect(backend);
            connected.expect("it has its own properties");
        }
        let resource = EndpointResource {
            name,
            mac_address,
            opener,
            driver,
            properties,
            control,
            announcement: None,
        };
        endpoint._registration = Some(resources.register(Box::new(resource)));
        endpoint
    }
}

/// How long to wait before each announcement. A single one could get lost, and a switch can need
/// some time until it forwards the frames of a new port.
const ANNOUNCEMENTS: [Duration; 5] = [
    Duration::ZERO,
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(100),
    Duration::from_millis(100),
];

/// Lets a migration close and open the backend of an endpoint.
struct EndpointResource {
    name: String,
    mac_address: MacAddress,
    opener: Box<dyn OpenEndpoint>,
    driver: VmTaskDriver,
    properties: EndpointProperties,
    control: DisconnectableEndpointControl,
    /// Tells the network where the VM is.
    announcement: Option<Task<()>>,
}

impl EndpointResource {
    /// Returns what the guest or the device knows of an endpoint.
    fn fixed(&self, properties: &EndpointProperties) -> Vec<(String, String)> {
        let EndpointProperties {
            is_ordered,
            tx_offload_support,
            multiqueue_support,
            // These only affect the performance.
            tx_fast_completions: _,
            link_speed: _,
        } = properties;
        let TxOffloadSupport {
            ipv4_header,
            tcp,
            udp,
            tso,
            uso,
        } = *tx_offload_support;
        let MultiQueueSupport {
            max_queues,
            indirection_table_size,
        } = multiqueue_support;
        let offloads = [
            ("ipv4_header", ipv4_header),
            ("tcp", tcp),
            ("udp", udp),
            ("tso", tso),
            ("uso", uso),
        ];
        let offloads = offloads.iter().filter(|(_, supported)| *supported);
        let offloads = offloads.map(|(name, _)| *name).collect::<Vec<_>>();
        let fixed = [
            ("MAC address", self.mac_address.to_string()),
            ("transmit offloads", offloads.join(" ")),
            ("queues", max_queues.to_string()),
            ("RSS table", indirection_table_size.to_string()),
            ("ordered completions", is_ordered.to_string()),
        ];
        fixed.map(|(name, value)| (name.into(), value)).into()
    }

    async fn end_announcement(&mut self) {
        if let Some(announcement) = self.announcement.take() {
            announcement.cancel().await;
        }
    }
}

#[async_trait]
impl ExternalResource for EndpointResource {
    fn resource_name(&self) -> &str {
        &self.name
    }

    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
        Ok(ResourceProperties {
            fixed: self.fixed(&self.properties),
            storage_size: None,
        })
    }

    async fn release_ownership(&mut self) -> ResourceFingerprint {
        self.end_announcement().await;
        self.control.disconnect_stopped().await;
        // A network has no content.
        ResourceFingerprint::default()
    }

    async fn acquire_ownership(&mut self, _expected: &ExpectedContent) -> anyhow::Result<()> {
        let mut backend = self.opener.open().await?;
        let expected = self.fixed(&self.properties).into_iter();
        let actual = self.fixed(&EndpointProperties::new(&*backend));
        let changed = expected.zip(actual).find(|(old, new)| old != new);
        if let Some(((name, old), (_, new))) = changed {
            backend.stop().await;
            anyhow::bail!("the network backend has another value of `{name}`: {new}, not {old}");
        }
        self.control.connect(backend)
    }

    async fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) {
        match phase {
            // An earlier announcement would be wrong if the VM does not start.
            MigrationPhase::VmResumed { .. } => {
                self.end_announcement().await;
                let announce = Announcement {
                    name: self.name.clone(),
                    frame: announcement(self.mac_address),
                    queues: self.control.queues().clone(),
                    timer: PolledTimer::new(&self.driver),
                };
                let task = self
                    .driver
                    .spawn("announce-network-address", announce.run());
                self.announcement = Some(task);
            }
            // The announcement continues after the attempt.
            MigrationPhase::MigrationEnded | MigrationPhase::PrepareForBlackout => {}
        }
        report.report_success();
    }
}

/// Tells the network where the VM is.
struct Announcement {
    name: String,
    frame: [u8; 60],
    queues: Arc<DisconnectableQueues>,
    timer: PolledTimer,
}

impl Announcement {
    async fn run(mut self) {
        for delay in ANNOUNCEMENTS {
            self.timer.sleep(delay).await;
            // This waits until the guest uses the adapter.
            if let Err(error) = self.queues.send_host_frame(&self.frame).await {
                tracing::warn!(
                    adapter = self.name,
                    error = error.as_ref() as &dyn std::error::Error,
                    "cannot announce the address of a network adapter"
                );
            }
        }
    }
}

/// Returns a RARP request for the address itself, as other hypervisors use it. In contrast to
/// ARP, it does not need the IP address of the guest.
fn announcement(address: MacAddress) -> [u8; 60] {
    let address = address.to_bytes();
    let parts = [
        // Ethernet: to all nodes, from the adapter, RARP.
        &[0xff; 6][..],
        &address,
        &[0x80, 0x35],
        // Ethernet and IPv4, the sizes of their addresses, "request reverse".
        &[0, 1, 8, 0, 6, 4, 0, 3],
        // The sender and the target, each without an IP address.
        &address,
        &[0; 4],
        &address,
    ]
    .concat();
    let mut frame = [0; 60];
    frame[..parts.len()].copy_from_slice(&parts);
    frame
}

#[cfg(test)]
mod tests;
