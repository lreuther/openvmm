// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Negotiation of the protocol version and the capabilities.
//!
//! Both nodes send the same information and apply the same rules, so they get
//! the same result without another round trip.

use crate::CompressionPolicy;
use crate::ConnectionPolicy;
use crate::InstanceConfig;
use crate::PlacementOrdering;
use crate::ProtectionPolicy;
use crate::Role;
use crate::SetupError;
use crate::backend::BackendDescription;
use crate::backend::CreditOwner;
use crate::delay;
use crate::delay::ChannelTerms;
use crate::delay::ControlDelayBound;
use inspect::Inspect;
use migration_transport_protocol::PROTOCOL_VERSION;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::capability::Capabilities;
use migration_transport_protocol::capability::Capability;
use migration_transport_protocol::capability::CapabilityId;
use migration_transport_protocol::capability::ControlPath;
use migration_transport_protocol::capability::LinkCoverage;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::extension::Extension;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::extension::ExtensionType;
use migration_transport_protocol::extension::Extensions;

/// The size up to which small frames are sent as one unit.
pub(crate) const COALESCING_LIMIT: u32 = 64 * 1024;

/// The oldest and the newest protocol version of this node.
pub(crate) const VERSIONS: (u32, u32) = (PROTOCOL_VERSION, PROTOCOL_VERSION);

/// The protection of an instance.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Protection {
    /// The transport does not protect the data.
    None,
    /// The backend encrypts all data.
    Link,
}

/// The result of the negotiation. It does not change while the instance exists.
#[derive(Debug, Clone, PartialEq, Eq, Inspect)]
#[non_exhaustive]
pub struct NegotiatedConfig {
    /// The protocol version.
    pub version: u32,
    /// The number of connections.
    pub connections: u32,
    /// The block size for compression, or `None` without compression.
    #[inspect(with = "|x| x.map(|size| size.get())")]
    pub compression: Option<BlockSize>,
    /// The protection.
    #[inspect(debug)]
    pub protection: Protection,
    /// The order of directly placed guest memory, or `None` if it cannot be
    /// placed.
    #[inspect(with = "|x| x.map(inspect::AsDebug)")]
    pub direct_placement: Option<PlacementOrdering>,
    /// Whether the backend limits the number of messages in flight.
    pub backend_credits: bool,
    /// The [trace context](InstanceConfig::trace_context) of the peer, if it
    /// sent one. It can have any content.
    #[inspect(with = "|x| x.as_ref().map(|x| x.escape_ascii().to_string())")]
    pub peer_trace_context: Option<Vec<u8>>,
    #[inspect(skip)]
    pub(crate) local_control_path: ControlPath,
    #[inspect(skip)]
    pub(crate) peer_control_path: ControlPath,
}

impl NegotiatedConfig {
    /// Returns the bound for control frames of this node.
    pub(crate) fn outbound_delay(
        &self,
        channels: impl IntoIterator<Item = ChannelTerms>,
    ) -> ControlDelayBound {
        let (local, peer) = (&self.local_control_path, &self.peer_control_path);
        delay::bound(local, peer, self.compression, channels)
    }

    /// Returns the bound for control frames of the peer.
    pub(crate) fn inbound_delay(
        &self,
        channels: impl IntoIterator<Item = ChannelTerms>,
    ) -> ControlDelayBound {
        let (local, peer) = (&self.local_control_path, &self.peer_control_path);
        delay::bound(peer, local, self.compression, channels)
    }

    /// Returns the limit for both bounds, if there is one.
    pub(crate) fn delay_limit(&self) -> Option<u64> {
        let limits = [&self.local_control_path, &self.peer_control_path];
        limits
            .into_iter()
            .filter_map(|path| path.control_delay_limit)
            .min()
    }
}

/// Returns the capabilities that this node offers, in the order of their IDs.
pub(crate) fn local_capabilities(
    config: &InstanceConfig,
    backend: &BackendDescription,
) -> Vec<OfferedCapability> {
    let mut capabilities = Vec::new();
    let mut offer = |capability, required| {
        capabilities.push(OfferedCapability {
            capability,
            required,
        });
    };
    if let CompressionPolicy::Lz4 {
        block_size,
        required,
    } = config.compression
    {
        offer(Capability::CompressionLz4 { block_size }, required);
    }
    offer(Capability::Generations, false);
    if let Some(ordering) = backend.direct_placement {
        offer(Capability::DirectPlacement { ordering }, false);
    }
    if backend.credit_owner == CreditOwner::Backend {
        offer(Capability::BackendCredits, true);
    }
    if let Some(link) = backend.link_encryption {
        offer(
            Capability::LinkEncryption {
                mechanism: link.mechanism,
                coverage: link.coverage,
            },
            false,
        );
    }
    offer(
        Capability::Connections {
            count: backend.connections,
        },
        true,
    );
    offer(Capability::TraceContext, false);
    offer(Capability::ProtectionPolicy(config.protection), true);
    offer(Capability::ControlPath(control_path(config, backend)), true);
    capabilities
}

/// Returns the terms of this node for the control delay bound.
pub(crate) fn control_path(config: &InstanceConfig, backend: &BackendDescription) -> ControlPath {
    let terms = &backend.control_path;
    ControlPath {
        send_backlog: terms.send_backlog,
        receive_backlog: terms.receive_backlog,
        uninterrupted_unit: terms.uninterrupted_unit,
        control_delay_limit: config.limits.control_delay_limit,
        read_ahead: terms.read_ahead,
        control_buffers: config.limits.control_buffers,
        max_control_calls: config.limits.max_control_calls,
        coalescing_limit: COALESCING_LIMIT,
        connection_policy: if backend.connections > 1 {
            backend.connection_policy
        } else {
            ConnectionPolicy::Shared
        },
    }
}

/// What the peer sent in its `HELLO` frame.
pub(crate) struct PeerHello<'a> {
    pub versions: (u32, u32),
    pub role: migration_transport_protocol::Role,
    pub instance_id: &'a str,
}

/// Returns the extensions of the `HELLO` frame.
pub(crate) fn hello_extensions(config: &InstanceConfig) -> ExtensionBytes {
    let mut extensions = ExtensionBytes::new();
    if let Some(data) = &config.trace_context {
        extensions
            .push(Extension {
                extension_type: ExtensionType::TRACE_CONTEXT,
                data,
            })
            .expect("the length was checked");
    }
    extensions
}

/// Returns the trace context in the extensions of a `HELLO` frame.
pub(crate) fn trace_context(extensions: &Extensions<'_>) -> Option<Vec<u8>> {
    extensions
        .iter()
        .find(|extension| extension.extension_type == ExtensionType::TRACE_CONTEXT)
        .map(|extension| extension.data.to_vec())
}

/// Returns the highest common version.
pub(crate) fn select_version(
    role: Role,
    instance_id: &str,
    peer: &PeerHello<'_>,
) -> Result<u32, SetupError> {
    let version = VERSIONS.1.min(peer.versions.1);
    if version < VERSIONS.0.max(peer.versions.0) {
        return Err(SetupError::VersionMismatch {
            local: VERSIONS,
            peer: peer.versions,
        });
    }
    if peer.role != role.peer().into() || peer.instance_id != instance_id {
        return Err(SetupError::InstanceMismatch);
    }
    Ok(version)
}

/// Combines a capability of both nodes. Returns `None` if the parameters are
/// not compatible.
fn combine(local: Capability, peer: Capability) -> Option<Capability> {
    match (local, peer) {
        (
            Capability::DirectPlacement { ordering: local },
            Capability::DirectPlacement { ordering: peer },
        ) => Some(Capability::DirectPlacement {
            // The weaker guarantee holds on both nodes.
            ordering: if local == peer {
                local
            } else {
                PlacementOrdering::Unordered
            },
        }),
        (
            Capability::LinkEncryption {
                mechanism,
                coverage,
            },
            Capability::LinkEncryption {
                mechanism: peer_mechanism,
                coverage: peer_coverage,
            },
        ) => (mechanism == peer_mechanism).then(|| Capability::LinkEncryption {
            mechanism,
            coverage: LinkCoverage::from_bits(coverage.into_bits() & peer_coverage.into_bits()),
        }),
        // Each node sends its own value.
        (Capability::ProtectionPolicy(_), Capability::ProtectionPolicy(_))
        | (Capability::ControlPath(_), Capability::ControlPath(_)) => Some(peer),
        _ => (local == peer).then_some(local),
    }
}

/// Replaced by the values of the nodes. Both must send them.
const NO_CONTROL_PATH: ControlPath = ControlPath {
    send_backlog: None,
    receive_backlog: None,
    uninterrupted_unit: None,
    control_delay_limit: None,
    read_ahead: 0,
    control_buffers: 0,
    max_control_calls: 0,
    coalescing_limit: 0,
    connection_policy: ConnectionPolicy::Shared,
};

/// Computes the configuration from the capabilities of both nodes.
/// `trace_context` is the one in the `HELLO` frame of the peer.
pub(crate) fn negotiate(
    version: u32,
    trace_context: Option<Vec<u8>>,
    local: &[OfferedCapability],
    peer: &Capabilities<'_>,
) -> Result<NegotiatedConfig, SetupError> {
    let mut common = Vec::new();
    for entry in peer.iter() {
        let combined = local
            .iter()
            .find(|offered| offered.capability.id() == entry.id)
            .and_then(|offered| combine(offered.capability, entry.capability?));
        match combined {
            Some(capability) => common.push(capability),
            None if entry.required => return Err(SetupError::CapabilityMissing(entry.id)),
            None => {}
        }
    }
    for offered in local {
        let id = offered.capability.id();
        if offered.required && !common.iter().any(|capability| capability.id() == id) {
            return Err(SetupError::CapabilityMissing(id));
        }
    }

    let mut config = NegotiatedConfig {
        version,
        connections: 0,
        compression: None,
        protection: Protection::None,
        direct_placement: None,
        backend_credits: false,
        peer_trace_context: None,
        local_control_path: NO_CONTROL_PATH,
        peer_control_path: NO_CONTROL_PATH,
    };
    let mut peer_policy = None;
    let mut link = None;
    for capability in common {
        match capability {
            Capability::CompressionLz4 { block_size } => config.compression = Some(block_size),
            Capability::DirectPlacement { ordering } => config.direct_placement = Some(ordering),
            Capability::BackendCredits => config.backend_credits = true,
            Capability::LinkEncryption { coverage, .. } => link = Some(coverage),
            Capability::Connections { count } => config.connections = count,
            Capability::ProtectionPolicy(policy) => peer_policy = Some(policy),
            Capability::ControlPath(path) => config.peer_control_path = path,
            Capability::TraceContext => config.peer_trace_context = trace_context.clone(),
            Capability::Generations => {}
        }
    }
    let mut local_policy = None;
    for offered in local {
        match offered.capability {
            Capability::ProtectionPolicy(policy) => local_policy = Some(policy),
            Capability::ControlPath(path) => config.local_control_path = path,
            _ => {}
        }
    }
    let missing = SetupError::CapabilityMissing(CapabilityId::PROTECTION_POLICY);
    let (local_policy, peer_policy) = local_policy.zip(peer_policy).ok_or(missing)?;
    config.protection = select_protection(local_policy, peer_policy, link)?;
    if let Some(limit) = config.delay_limit() {
        // The channels are checked when they open.
        for bound in [config.outbound_delay([]), config.inbound_delay([])] {
            delay::check(&bound, limit)
                .map_err(|bound| SetupError::ControlDelayLimit { bound, limit })?;
        }
    }
    Ok(config)
}

/// Selects the protection. The result is the same on both nodes, and a node
/// never gets less than it requires.
fn select_protection(
    local: ProtectionPolicy,
    peer: ProtectionPolicy,
    link: Option<LinkCoverage>,
) -> Result<Protection, SetupError> {
    use ProtectionPolicy::*;
    match (local, peer) {
        (None, None) => Ok(Protection::None),
        (None, _) | (_, None) => Err(SetupError::ProtectionMismatch),
        (SoftwareOrLink, SoftwareOrLink)
            if link.is_some_and(|coverage| {
                coverage.frames() && coverage.placed_data() && coverage.negotiation()
            }) =>
        {
            Ok(Protection::Link)
        }
        _ => Err(SetupError::SoftwareEncryptionUnavailable),
    }
}
