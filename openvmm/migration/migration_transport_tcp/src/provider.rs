// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Creates backends from the sockets in a handle.

use crate::TcpBackend;
use crate::describe;
use async_trait::async_trait;
use migration_transport::ConnectionPolicy;
use migration_transport::backend::Backend;
use migration_transport::backend::BackendDescription;
use migration_transport::registry::BackendParams;
use migration_transport::registry::BackendProvider;
use migration_transport::registry::EnabledProvider;
use migration_transport::registry::ProviderError;
use migration_transport_defs::tcp::PROVIDER_ID;
use migration_transport_defs::tcp::TcpConnectionSet;
use migration_transport_defs::tcp::TcpStreamTerms;
use std::sync::Arc;

/// The provider of the TCP backend.
///
/// The payload of its handles is a [`TcpConnectionSet`].
pub struct TcpBackendProvider;

#[async_trait]
impl BackendProvider for TcpBackendProvider {
    fn id(&self) -> &'static str {
        PROVIDER_ID
    }

    async fn enable(&self) -> Result<Arc<dyn EnabledProvider>, ProviderError> {
        Ok(Arc::new(EnabledTcp))
    }
}

struct EnabledTcp;

#[async_trait]
impl EnabledProvider for EnabledTcp {
    fn probe(&self) -> BackendDescription {
        // The real values depend on the sockets.
        let terms = TcpStreamTerms {
            send_backlog: None,
            receive_backlog: None,
        };
        describe(1, terms, ConnectionPolicy::Shared)
    }

    async fn create(
        self: Arc<Self>,
        payload: mesh::OwnedMessage,
        params: BackendParams,
    ) -> Result<Box<dyn Backend>, ProviderError> {
        let connections: TcpConnectionSet = payload.parse().map_err(ProviderError::Decode)?;
        if params.role != connections.role {
            return Err(ProviderError::InvalidHandle(
                "connections belong to the other role",
            ));
        }
        if connections.sockets.is_empty() {
            return Err(ProviderError::InvalidHandle("no connections"));
        }
        Ok(Box::new(TcpBackend::new(
            connections.sockets,
            connections.terms,
            params.connection_policy,
        )))
    }
}
