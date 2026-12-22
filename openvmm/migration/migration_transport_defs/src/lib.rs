// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Types that a management process shares with the process that runs the live
//! migration data transport.
//!
//! The management process establishes and authenticates the connections. It then
//! sends them over mesh in a [`BackendHandle`], together with the
//! [`ProviderPolicy`] of the environment. This crate does not depend on the
//! transport itself, so that the management process does not need it.

#![forbid(unsafe_code)]

pub mod tcp;

use mesh::MeshPayload;
use mesh::OwnedMessage;

/// The role of a node in a migration.
#[derive(Debug, Copy, Clone, PartialEq, Eq, MeshPayload)]
pub enum Role {
    /// The node that the VM leaves.
    Source,
    /// The node that the VM moves to.
    Destination,
}

impl Role {
    /// Returns the role of the peer.
    pub fn peer(self) -> Self {
        match self {
            Self::Source => Self::Destination,
            Self::Destination => Self::Source,
        }
    }
}

impl From<Role> for migration_transport_protocol::Role {
    fn from(role: Role) -> Self {
        match role {
            Role::Source => Self::Source,
            Role::Destination => Self::Destination,
        }
    }
}

/// Names a backend provider and carries what it needs to create a backend, such
/// as connected sockets.
#[derive(Debug, MeshPayload)]
pub struct BackendHandle {
    /// The ID of the provider, e.g. [`tcp::PROVIDER_ID`].
    pub provider: String,
    /// The resources of the backend. The provider defines the type.
    pub payload: OwnedMessage,
}

impl BackendHandle {
    /// Returns a handle for `provider`.
    pub fn new(provider: impl Into<String>, payload: impl MeshPayload + Send + 'static) -> Self {
        Self {
            provider: provider.into(),
            payload: OwnedMessage::new(payload),
        }
    }
}

/// The backend providers that the environment allows for a migration.
#[derive(Debug, Clone, Default, PartialEq, Eq, MeshPayload)]
pub struct ProviderPolicy {
    /// The IDs of the allowed providers.
    pub allowed: Vec<String>,
}

impl ProviderPolicy {
    /// Returns a policy that allows only `providers`.
    pub fn allow(providers: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            allowed: providers.into_iter().map(Into::into).collect(),
        }
    }

    /// Returns whether the policy allows `provider`.
    pub fn allows(&self, provider: &str) -> bool {
        self.allowed.iter().any(|allowed| allowed == provider)
    }
}
